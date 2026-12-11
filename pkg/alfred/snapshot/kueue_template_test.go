package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// admittedToleration is the toleration flavor A gives the pods Kueue admits
// to it, and the taint flavor B carries.
var admittedToleration = corev1.Toleration{Key: "pool", Operator: corev1.TolerationOpEqual, Value: "b", Effect: corev1.TaintEffectNoSchedule}

// controllerRevision is an OME ControllerRevision recording the given leader
// and worker templates, in the data shape OME writes.
func controllerRevision(t *testing.T, name string, leader, worker *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"podSpec": leader, "podMeta": nil, "workerPodSpec": worker})
	if err != nil {
		t.Fatal(err)
	}
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name}, Data: runtime.RawExtension{Raw: raw}}
}

// queuedTPUInstance is an OMENative Instance running revision rev-a whose one
// 4-chip TPU pod names LocalQueue lq. Kueue admitted the pod to flavor A, so
// the running pod carries A's toleration, which its template does not.
func queuedTPUInstance() *omeNativeFixture {
	f := newOMENativeFixture()
	pod := f.pods[0]
	pod.Labels[constants.KueueQueueLabelKey] = "lq"
	pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
		Limits: corev1.ResourceList{constants.GoogleTPUResourceType: resource.MustParse("4")},
	}}}
	pod.Spec.Tolerations = []corev1.Toleration{admittedToleration}
	return f
}

// twoPoolKueue is ClusterQueue cq with no room in flavor a, which tolerates
// its taint for the pods it admits, and 8 chips in flavor b, which is tainted
// and tolerates nothing.
func twoPoolKueue() []runtime.Object {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	cq := reserving(clusterQueue("cq", "", flavor("a", quota(tpu, "4", "", "")), flavor("b", quota(tpu, "8", "", ""))), "a", tpu, "4")
	a := resourceFlavor("a")
	a.Spec.Tolerations = []corev1.Toleration{admittedToleration}
	b := resourceFlavor("b")
	b.Spec.NodeTaints = []corev1.Taint{{Key: "pool", Value: "b", Effect: corev1.TaintEffectNoSchedule}}
	return []runtime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, localQueue("lq", "cq"), &cq, a, b}
}

func buildWithKueue(t *testing.T, f *omeNativeFixture, reader func(client.WithWatch) client.Reader, extra ...runtime.Object) *ClusterSnapshot {
	t.Helper()
	c := kueueScheme(t).WithRuntimeObjects(append(f.runtimeObjects(), extra...)...).Build()
	var kueueReader client.Reader = c
	if reader != nil {
		kueueReader = reader(c)
	}
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: kueueReader})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func onlyInstance(t *testing.T, snap *ClusterSnapshot) *Instance {
	t.Helper()
	comp := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "svc"}].Components[v1beta1.EngineComponent]
	if comp == nil || len(comp.Instances) != 1 || comp.Instances[0].RunningRevision != "rev-a" {
		t.Fatalf("component = %+v, want one Instance on rev-a", comp)
	}
	return comp.Instances[0]
}

// TestTPUHeadroomReadsTheReplacementTemplate: the replacement renders from the
// revision its Instance runs, not from the running pod, which carries the
// toleration Kueue added when it admitted the pod to flavor A. Only the room
// in flavor B could admit the replacement, and its template does not tolerate
// B's taint, so there is none, unless the template itself declares the
// toleration.
func TestTPUHeadroomReadsTheReplacementTemplate(t *testing.T) {
	for _, tt := range []struct {
		name     string
		template corev1.PodSpec
		want     int64
	}{
		{"the template lacks the toleration Kueue added to the running pod", corev1.PodSpec{}, 0},
		{"the template declares it", corev1.PodSpec{Tolerations: []corev1.Toleration{admittedToleration}}, 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snap := buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", &tt.template, nil))...)
			inst := onlyInstance(t, snap)
			tmpl, resolved := snap.Kueue.Template("prod", inst.RunningRevision)
			if !resolved {
				t.Fatalf("Templates = %+v, want rev-a resolved", snap.Kueue.Templates)
			}
			queue, _, _ := snap.Kueue.ClusterQueue("prod", "lq")
			if got := snap.Kueue.TPUHeadroom(queue, inst.Pods, tmpl, ""); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestBuildReadsTheRunningRevisionsTemplates: the snapshot keeps the
// scheduling of both templates of the revision a queued TPU Instance runs,
// and a revision it cannot read stays unresolved.
func TestBuildReadsTheRunningRevisionsTemplates(t *testing.T) {
	leader := &corev1.PodSpec{
		NodeSelector: map[string]string{"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
		Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: requiredAffinity("zone", corev1.NodeSelectorOpIn, "a"),
		}},
		Tolerations: []corev1.Toleration{{Key: "google.com/tpu", Operator: corev1.TolerationOpExists}},
	}
	worker := &corev1.PodSpec{Tolerations: []corev1.Toleration{admittedToleration}}
	snap := buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", leader, worker))...)
	tmpl, resolved := snap.Kueue.Template("prod", onlyInstance(t, snap).RunningRevision)
	if !resolved || tmpl.Leader.NodeSelector["cloud.google.com/gke-tpu-accelerator"] != "tpu7x" ||
		tmpl.Leader.RequiredNodeAffinity == nil || len(tmpl.Leader.Tolerations) != 1 ||
		tmpl.Worker == nil || len(tmpl.Worker.Tolerations) != 1 || tmpl.For(v1beta1.RunnerNameWorker) != tmpl.Worker ||
		tmpl.For(v1beta1.RunnerNameLeader) != &tmpl.Leader {
		t.Fatalf("template = %+v, resolved %v; want both templates' scheduling", tmpl, resolved)
	}

	forbidden := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*appsv1.ControllerRevision); ok {
					return errors.New("controllerrevisions is forbidden")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	for name, build := range map[string]func() *ClusterSnapshot{
		"revision missing": func() *ClusterSnapshot { return buildWithKueue(t, queuedTPUInstance(), nil, twoPoolKueue()...) },
		"revision unreadable": func() *ClusterSnapshot {
			return buildWithKueue(t, queuedTPUInstance(), forbidden, append(twoPoolKueue(), controllerRevision(t, "rev-a", leader, nil))...)
		},
		"revision records no template": func() *ClusterSnapshot {
			return buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", nil, nil))...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			snap := build()
			name := types.NamespacedName{Namespace: "prod", Name: onlyInstance(t, snap).RunningRevision}
			if _, resolved := snap.Kueue.Template(name.Namespace, name.Name); resolved || snap.Kueue.Templates[name].Error == "" {
				t.Fatalf("Templates = %+v, want rev-a unresolved with its error", snap.Kueue.Templates)
			}
			if _, _, resolved := snap.Kueue.ClusterQueue("prod", "lq"); !resolved {
				t.Fatal("an unreadable revision must leave the queues resolved")
			}
		})
	}
}

// TestBuildReadsTemplatesOnlyForQueuedInstances: an Instance whose pods name
// no queue needs no quota, so its revision is not read.
func TestBuildReadsTemplatesOnlyForQueuedInstances(t *testing.T) {
	f := queuedTPUInstance()
	delete(f.pods[0].Labels, constants.KueueQueueLabelKey)
	gets := 0
	counting := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				gets++
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	// Another TPU pod names a queue, so Kueue is read.
	snap := buildWithKueue(t, f, counting, append(twoPoolKueue(), queuedTPUPod("svc-t-engine-0", "lq"), controllerRevision(t, "rev-a", &corev1.PodSpec{}, nil))...)
	if gets != 0 || len(snap.Kueue.Templates) != 0 || snap.Kueue.Error != "" {
		t.Fatalf("gets = %d, Templates = %+v, error %q; want no revision read", gets, snap.Kueue.Templates, snap.Kueue.Error)
	}
}
