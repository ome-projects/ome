package inferencereplica

import (
	"context"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The cache still lists all four healthy pods when the API reader sees the loss.
type scaleDownPodCache struct {
	client.Client
	pods client.Reader
}

func TestScaleDownKeepsTheGroupWithItsOwnServingMembers(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*corev1.Pod)
	}{
		{"a worker runs another revision", func(p *corev1.Pod) {
			p.Labels[query.LabelRevisionHash] = "bbbbbbbb"
		}},
		{"a worker belongs to an earlier group at this index", func(p *corev1.Pod) {
			p.Labels[query.LabelInstanceIncarnation] = "1"
		}},
		{"an extra worker cannot fill the missing worker's slot", func(p *corev1.Pod) {
			p.Name = strings.TrimSuffix(p.Name, "-0") + "-1"
			p.Labels[query.LabelPodOrdinal] = "1"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ir := baselineIR("model-engine", "default", 1)
			ir.Finalizers = []string{TeardownFinalizer}
			template := ir.Spec.Runners[0].Template
			ir.Spec.Runners = []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template},
			}
			rev := targetRevisionNameFor(t, ir)
			ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 2, RunningRevision: rev, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 1},
				{Index: 1, Incarnation: 2, RunningRevision: rev, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 2},
			}
			objects := []client.Object{ir}
			for index := range int32(2) {
				for _, runner := range ir.Spec.Runners {
					pod := podForIR(ir, index, string(runner.Name), 0, true, true)
					pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(rev).Hash()
					pod.Labels[query.LabelInstanceIncarnation] = "2"
					if index == 0 && runner.Name == v1beta1.RunnerNameWorker {
						test.change(pod)
					}
					objects = append(objects, pod)
				}
			}
			r, base := newReconciler(t, objects...)
			r.APIReader = base
			r.GangSchedulingAvailable = true
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
				t.Fatal(err)
			}
			if got := admittedVictims(t, base, ir); !slices.Equal(got, []int32{0}) {
				t.Errorf("OME chose groups %v for deletion, want only group 0", got)
			}
		})
	}
}

func (c scaleDownPodCache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return c.pods.List(ctx, list, opts...)
	}
	return c.Client.List(ctx, list, opts...)
}

func TestScaleDownKeepsTheGangWithTwoServingPods(t *testing.T) {
	for _, test := range []struct {
		name   string
		runner v1beta1.RunnerName
		change func(*corev1.Pod)
	}{
		{"a failed leader still reports Ready", v1beta1.RunnerNameLeader, func(p *corev1.Pod) {
			p.Status.Phase = corev1.PodFailed
		}},
		{"a worker belongs to another replica", v1beta1.RunnerNameWorker, func(p *corev1.Pod) {
			p.OwnerReferences[0].UID = "other-replica"
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ir := baselineIR("model-engine", "default", 1)
			ir.Finalizers = []string{TeardownFinalizer}
			template := ir.Spec.Runners[0].Template
			ir.Spec.Runners = []v1beta1.Runner{
				{Name: v1beta1.RunnerNameLeader, Size: 1, Template: template},
				{Name: v1beta1.RunnerNameWorker, Size: 1, Template: template},
			}
			rows := []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 2},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 2, ServingPodCount: 1},
			}
			ir.Status.InstanceStatuses = rows
			objects := []client.Object{ir}
			var cachedPods []client.Object
			for _, row := range rows {
				for _, runner := range ir.Spec.Runners {
					pod := podForIR(ir, row.Index, string(runner.Name), 0, true, true)
					cachedPods = append(cachedPods, pod.DeepCopy())
					if row.Index == 0 && runner.Name == test.runner {
						test.change(pod)
					}
					objects = append(objects, pod)
				}
			}
			r, base := newReconciler(t, objects...)
			_, cached := newReconciler(t, cachedPods...)
			r.Client = scaleDownPodCache{Client: base, pods: cached}
			reader := &teardownListReader{Reader: base}
			r.APIReader = reader
			r.GangSchedulingAvailable = true
			if _, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(ir)}); err != nil {
				t.Fatal(err)
			}
			if got := admittedVictims(t, base, ir); !slices.Equal(got, []int32{0}) {
				t.Errorf("OME chose gangs %v for deletion, want only gang 0", got)
			}
			if reader.podLists != 1 {
				t.Errorf("scale-down listed pods %d times, want once", reader.podLists)
			}
		})
	}
}
