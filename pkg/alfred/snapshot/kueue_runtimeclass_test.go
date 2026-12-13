package snapshot

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// runtimeClass is a live RuntimeClass whose scheduling adds the given node
// selector and tolerations to the pods that name it.
func runtimeClass(name string, selector map[string]string, tolerations ...corev1.Toleration) *nodev1.RuntimeClass {
	rc := &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}, Handler: "runc"}
	if selector != nil || tolerations != nil {
		rc.Scheduling = &nodev1.Scheduling{NodeSelector: selector, Tolerations: tolerations}
	}
	return rc
}

// generationKueue is ClusterQueue cq with no room in flavor tpu7x and 64
// chips in flavor other, each flavor labelling its own accelerator.
func generationKueue() []runtime.Object {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	cq := reserving(clusterQueue("cq", "", flavor("tpu7x", quota(tpu, "4", "", "")), flavor("other", quota(tpu, "64", "", ""))), "tpu7x", tpu, "4")
	tpu7x := resourceFlavor("tpu7x")
	tpu7x.Spec.NodeLabels = map[string]string{acceleratorLabel: "tpu7x"}
	other := resourceFlavor("other")
	other.Spec.NodeLabels = map[string]string{acceleratorLabel: "other"}
	return []runtime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, localQueue("lq", "cq"), &cq, tpu7x, other}
}

func named(class string) *string { return &class }

// TestTPUHeadroomAppliesTheRuntimeClass: Kubernetes adds a RuntimeClass's
// node selector and tolerations to a pod when it is created, before Kueue
// assigns it a flavor, so the replacement's flavors are those its template
// and its template's RuntimeClass allow together.
func TestTPUHeadroomAppliesTheRuntimeClass(t *testing.T) {
	for _, tt := range []struct {
		name     string
		template corev1.PodSpec
		objects  []runtime.Object
		want     int64
	}{
		{"no RuntimeClass: any generation's room counts", corev1.PodSpec{}, generationKueue(), 64},
		{"a RuntimeClass selects a full generation", corev1.PodSpec{RuntimeClassName: named("tpu")},
			append(generationKueue(), runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"})), 0},
		{"a RuntimeClass without scheduling changes nothing", corev1.PodSpec{RuntimeClassName: named("plain")},
			append(generationKueue(), runtimeClass("plain", nil)), 64},
		{"a RuntimeClass tolerates a tainted flavor", corev1.PodSpec{RuntimeClassName: named("pool-b")},
			append(twoPoolKueue(), runtimeClass("pool-b", nil, admittedToleration)), 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snap := buildWithKueue(t, queuedTPUInstance(), nil, append(tt.objects, controllerRevision(t, "rev-a", &tt.template, nil))...)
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

// TestBuildAppliesEachTemplatesRuntimeClass: a gang's worker template names
// its own RuntimeClass, which applies to it alone.
func TestBuildAppliesEachTemplatesRuntimeClass(t *testing.T) {
	leader := &corev1.PodSpec{}
	worker := &corev1.PodSpec{RuntimeClassName: named("pool-b")}
	snap := buildWithKueue(t, queuedTPUInstance(), nil,
		append(twoPoolKueue(), runtimeClass("pool-b", map[string]string{"pool": "b"}, admittedToleration), controllerRevision(t, "rev-a", leader, worker))...)
	tmpl, resolved := snap.Kueue.Template("prod", onlyInstance(t, snap).RunningRevision)
	if !resolved {
		t.Fatalf("Templates = %+v, want rev-a resolved", snap.Kueue.Templates)
	}
	w := tmpl.For(v1beta1.RunnerNameWorker)
	if len(w.Tolerations) != 1 || w.NodeSelector["pool"] != "b" {
		t.Fatalf("worker scheduling = %+v, want the RuntimeClass's selector and toleration", w)
	}
	if l := tmpl.For(v1beta1.RunnerNameLeader); len(l.Tolerations) != 0 || len(l.NodeSelector) != 0 {
		t.Fatalf("leader scheduling = %+v, want none", l)
	}
}

// TestBuildLeavesAnUnresolvableRuntimeClassUnresolved: a RuntimeClass that
// cannot be read, or that conflicts with the template's node selector, so
// that Kubernetes would refuse the pod, leaves the template unresolved.
func TestBuildLeavesAnUnresolvableRuntimeClassUnresolved(t *testing.T) {
	forbidden := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*nodev1.RuntimeClass); ok {
					return errors.New("runtimeclasses is forbidden")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	tpu := runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"})
	for _, tt := range []struct {
		name     string
		reader   func(client.WithWatch) client.Reader
		template corev1.PodSpec
		objects  []runtime.Object
	}{
		{"RuntimeClass missing", nil, corev1.PodSpec{RuntimeClassName: named("tpu")}, nil},
		{"RuntimeClass unreadable", forbidden, corev1.PodSpec{RuntimeClassName: named("tpu")}, []runtime.Object{tpu}},
		{"selector conflicts with the RuntimeClass", nil,
			corev1.PodSpec{RuntimeClassName: named("tpu"), NodeSelector: map[string]string{acceleratorLabel: "other"}}, []runtime.Object{tpu}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objects := append(append(generationKueue(), tt.objects...), controllerRevision(t, "rev-a", &tt.template, nil))
			snap := buildWithKueue(t, queuedTPUInstance(), tt.reader, objects...)
			name := types.NamespacedName{Namespace: "prod", Name: onlyInstance(t, snap).RunningRevision}
			if _, resolved := snap.Kueue.Template(name.Namespace, name.Name); resolved || snap.Kueue.Templates[name].Error == "" {
				t.Fatalf("Templates = %+v, want rev-a unresolved with its error", snap.Kueue.Templates)
			}
		})
	}
}

// TestReadTemplatesReadsEachRuntimeClassOnce: revisions that name the same
// RuntimeClass share one read of it within a snapshot.
func TestReadTemplatesReadsEachRuntimeClassOnce(t *testing.T) {
	spec := &corev1.PodSpec{RuntimeClassName: named("tpu")}
	c := kueueScheme(t).WithRuntimeObjects(runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"}),
		controllerRevision(t, "rev-a", spec, spec), controllerRevision(t, "rev-b", spec, nil)).Build()
	gets := 0
	counting := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*nodev1.RuntimeClass); ok {
				gets++
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	classes := newRuntimeClassReader(counting)
	for _, rev := range []string{"rev-a", "rev-b"} {
		tmpl := readTemplate(context.Background(), counting, classes, types.NamespacedName{Namespace: "prod", Name: rev})
		if tmpl.Error != "" || tmpl.Leader.NodeSelector[acceleratorLabel] != "tpu7x" {
			t.Fatalf("%s: template = %+v, want the RuntimeClass's selector", rev, tmpl)
		}
	}
	if gets != 1 {
		t.Fatalf("RuntimeClass read %d times, want once", gets)
	}
}
