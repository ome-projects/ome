package fakeclient

import (
	"context"
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/apimachinery/pkg/util/managedfields"
	clientgoapplyconfigurations "k8s.io/client-go/applyconfigurations"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

var (
	podResource   = schema.GroupVersionResource{Group: "", Version: "v1", Resource: "pods"}
	serviceGVR    = schema.GroupVersionResource{Group: "ome.io", Version: "v1beta1", Resource: "inferenceservices"}
	testNamespace = "example"
	testManager   = "example-manager"
)

func trackerTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, v1beta1.AddToScheme} {
		if err := add(s); err != nil {
			t.Fatalf("fakeclient: register types: %v", err)
		}
	}
	return s
}

// The library tracker needs a converter for built-in types and one for custom resources.
func libraryConverters(t *testing.T) managedfields.TypeConverter {
	t.Helper()
	s := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(s); err != nil {
		t.Fatalf("fakeclient: register built-in types: %v", err)
	}
	return orderedTypeConverter{upstreams: []managedfields.TypeConverter{
		clientgoapplyconfigurations.NewTypeConverter(s),
		managedfields.NewDeducedTypeConverter(),
	}}
}

func driveTrackerWrites(t *testing.T, tracker clienttesting.ObjectTracker) map[string]string {
	t.Helper()
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "pod-a", Labels: map[string]string{"app": "a"}}}
	if err := tracker.Create(podResource, pod, testNamespace, metav1.CreateOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: create pod: %v", err)
	}
	states := map[string]string{"create pod": storedJSON(t, tracker, podResource, "pod-a")}
	pod.Labels["app"] = "b"
	if err := tracker.Update(podResource, pod, testNamespace, metav1.UpdateOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: update pod: %v", err)
	}
	states["update pod"] = storedJSON(t, tracker, podResource, "pod-a")
	patched := pod.DeepCopy()
	patched.Annotations = map[string]string{"example.com/note": "kept"}
	if err := tracker.Patch(podResource, patched, testNamespace, metav1.PatchOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: patch pod: %v", err)
	}
	states["patch pod"] = storedJSON(t, tracker, podResource, "pod-a")
	// An apply input always carries its type, as the unstructured apply
	// configuration the fake client builds does.
	applied := &corev1.Pod{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Pod"}, ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "pod-b", Labels: map[string]string{"app": "c"}}}
	if err := tracker.Apply(podResource, applied, testNamespace, metav1.PatchOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: apply pod: %v", err)
	}
	states["apply pod"] = storedJSON(t, tracker, podResource, "pod-b")
	applied.Labels["app"] = "d"
	if err := tracker.Apply(podResource, applied, testNamespace, metav1.PatchOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: apply pod again: %v", err)
	}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "service-a"}}
	if err := tracker.Create(serviceGVR, isvc, testNamespace, metav1.CreateOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: create service: %v", err)
	}
	states["create service"] = storedJSON(t, tracker, serviceGVR, "service-a")
	isvc.Annotations = map[string]string{"example.com/note": "kept"}
	if err := tracker.Update(serviceGVR, isvc, testNamespace, metav1.UpdateOptions{FieldManager: testManager}); err != nil {
		t.Fatalf("fakeclient: update service: %v", err)
	}
	if err := tracker.Delete(podResource, testNamespace, "pod-a"); err != nil {
		t.Fatalf("fakeclient: delete pod: %v", err)
	}
	return states
}

// storedJSON reads one stored object back and renders it with its managed
// fields entries, the entry clocks cleared so two runs at different seconds
// still read the same.
func storedJSON(t *testing.T, tracker clienttesting.ObjectTracker, gvr schema.GroupVersionResource, name string) string {
	t.Helper()
	obj, err := tracker.Get(gvr, testNamespace, name)
	if err != nil {
		t.Fatalf("fakeclient: read %s/%s: %v", gvr.Resource, name, err)
	}
	stored := obj.DeepCopyObject()
	accessor, err := meta.Accessor(stored)
	if err != nil {
		t.Fatalf("fakeclient: read %s/%s metadata: %v", gvr.Resource, name, err)
	}
	entries := accessor.GetManagedFields()
	for i := range entries {
		entries[i].Time = nil
	}
	accessor.SetManagedFields(entries)
	raw, err := json.Marshal(stored)
	if err != nil {
		t.Fatalf("fakeclient: render %s/%s: %v", gvr.Resource, name, err)
	}
	return string(raw)
}

// Each write must store the same fields and ownership as the library tracker.
func TestManagedFieldsTrackerMatchesLibraryTracker(t *testing.T) {
	scheme := trackerTestScheme(t)
	decoder := serializer.NewCodecFactory(scheme).UniversalDecoder()
	library := clienttesting.NewFieldManagedObjectTracker(scheme, decoder, libraryConverters(t))
	ours := NewManagedFieldsTracker(scheme)

	wantStates := driveTrackerWrites(t, library)
	gotStates := driveTrackerWrites(t, ours)
	for write, want := range wantStates {
		if got := gotStates[write]; got != want {
			t.Errorf("after %s, stored object differs:\nlibrary: %s\nours: %s", write, want, got)
		}
	}

	// The comparison below proves nothing when neither side wrote entries.
	kept, err := library.Get(podResource, testNamespace, "pod-b")
	if err != nil {
		t.Fatalf("fakeclient: read pod-b: %v", err)
	}
	keptAccessor, err := meta.Accessor(kept)
	if err != nil {
		t.Fatalf("fakeclient: read pod-b metadata: %v", err)
	}
	if len(keptAccessor.GetManagedFields()) == 0 {
		t.Fatal("fakeclient: library tracker wrote no managed fields entries")
	}

	for _, read := range []struct {
		gvr  schema.GroupVersionResource
		name string
	}{
		{podResource, "pod-b"},
		{serviceGVR, "service-a"},
	} {
		want := storedJSON(t, library, read.gvr, read.name)
		got := storedJSON(t, ours, read.gvr, read.name)
		if got != want {
			t.Fatalf("fakeclient: stored %s/%s differs:\nlibrary: %s\nours:    %s", read.gvr.Resource, read.name, want, got)
		}
	}
	if _, err := ours.Get(podResource, testNamespace, "pod-a"); err == nil {
		t.Fatal("fakeclient: deleted pod-a still reads back")
	}
}

// TestManagedFieldsTrackerSurvivesStatusWrite writes one status through a
// fake client built on each tracker and requires the same managed fields
// entries back, so a replay that reads them sees no change.
func TestManagedFieldsTrackerSurvivesStatusWrite(t *testing.T) {
	ctx := context.Background()
	scheme := trackerTestScheme(t)
	build := func(tracker clienttesting.ObjectTracker) client.Client {
		builder := fake.NewClientBuilder().WithScheme(scheme).
			WithStatusSubresource(&v1beta1.InferenceService{}).
			WithReturnManagedFields().
			WithObjects(&v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: testNamespace, Name: "service-a"}})
		if tracker != nil {
			builder = builder.WithObjectTracker(tracker)
		}
		return builder.Build()
	}
	library := build(nil)
	ours := build(NewManagedFieldsTracker(scheme))

	writeStatus := func(t *testing.T, cli client.Client) string {
		t.Helper()
		isvc := &v1beta1.InferenceService{}
		if err := cli.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "service-a"}, isvc); err != nil {
			t.Fatalf("fakeclient: read service: %v", err)
		}
		isvc.Status.ObservedGeneration = 2
		if err := cli.Status().Update(ctx, isvc); err != nil {
			t.Fatalf("fakeclient: write status: %v", err)
		}
		after := &v1beta1.InferenceService{}
		if err := cli.Get(ctx, client.ObjectKey{Namespace: testNamespace, Name: "service-a"}, after); err != nil {
			t.Fatalf("fakeclient: read service after status write: %v", err)
		}
		if len(after.ManagedFields) == 0 {
			t.Fatal("fakeclient: no managed fields entries after the status write")
		}
		for i := range after.ManagedFields {
			after.ManagedFields[i].Time = nil
		}
		raw, err := json.Marshal(after)
		if err != nil {
			t.Fatalf("fakeclient: render service: %v", err)
		}
		return string(raw)
	}

	if got, want := writeStatus(t, ours), writeStatus(t, library); got != want {
		t.Fatalf("fakeclient: service after status write differs:\nlibrary: %s\nours:    %s", want, got)
	}
}
