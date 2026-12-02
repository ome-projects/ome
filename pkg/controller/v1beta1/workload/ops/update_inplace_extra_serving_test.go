package ops

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestInPlaceUpdateKeepsTheOnlyServingReplacement(t *testing.T) {
	ctx := context.Background()
	roll := newLabelRoll(t, nil, nil, nil, &metav1.ObjectMeta{Annotations: map[string]string{"example.com/version": "3"}})
	source := roll.livePod(t)
	extra := source.DeepCopy()
	extra.Name = query.PodName(roll.isvc.Name, roll.plan.Component, 0, workload.RunnerDefault, 1)
	extra.ResourceVersion = ""
	extra.UID = "replacement"
	extra.Labels[query.LabelPodOrdinal] = "1"
	if err := roll.c.Create(ctx, extra); err != nil {
		t.Fatal(err)
	}
	source.Status.Conditions = nil
	if err := roll.c.Status().Update(ctx, source); err != nil {
		t.Fatal(err)
	}
	input := fixture.ReconcileInput(roll.isvc, roll.c, roll.plan.Component)
	if err := input.MutateInstance(ctx, 0, func(row *workload.InstanceStatus) bool {
		row.Phase = workload.InstancePhaseFailed
		return true
	}); err != nil {
		t.Fatal(err)
	}
	input = fixture.ReconcileInput(roll.isvc, roll.c, roll.plan.Component)
	if _, err := Update(ctx, fixture.Deps(roll.c), input, roll.plan, roll.plan.Instances[0], roll.target, roll.spec); err != nil {
		t.Fatal(err)
	}
	got := &corev1.Pod{}
	if err := roll.c.Get(ctx, client.ObjectKeyFromObject(extra), got); err != nil {
		t.Fatal(err)
	}
	if got.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(got) {
		t.Errorf("the only Ready replacement %s left service during an update configured to keep serving", extra.Name)
	}
}
