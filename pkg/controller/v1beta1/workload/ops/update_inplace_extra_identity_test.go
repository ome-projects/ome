package ops

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestInPlaceDeleteNamesTheFailedPodFromTheLiveStatus(t *testing.T) {
	ctx := context.Background()
	fixture.ResetExpectations(t)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	active := surgePodAtOrdinal(isvc, 0, 1, 1, true, true)
	active.UID = "serving"
	extra := surgePodAtOrdinal(isvc, 0, 1, 0, false, false)
	extra.UID = "failed"
	var deleted string
	var options client.DeleteOptions
	c := fixture.FakeClientWithInterceptors(t, interceptor.Funcs{
		Delete: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			deleted = obj.GetName()
			options.ApplyOptions(opts)
			return cl.Delete(ctx, obj, opts...)
		},
	}, isvc, ir, active, extra)
	spec := fixture.PodSpecWithImage("test:v1")
	fixture.SeedRunningRevisionWithMeta(t, c, isvc, workload.ComponentEngine, 0, spec, nil)
	target := fixture.EnsureTargetRevisionWithMeta(t, c, isvc, spec, &metav1.ObjectMeta{
		Annotations: map[string]string{"example.com/version": "3"},
	})
	input := fixture.ReconcileInput(isvc, c, workload.ComponentEngine)
	input.AbandonedReplacementGrace = 4 * time.Second
	if err := input.MutateInstance(ctx, 0, func(row *workload.InstanceStatus) bool {
		row.Phase = workload.InstancePhaseUpdating
		row.ActiveOrdinal = 1
		row.TargetRevision = target.Name
		row.Operation = &workload.InstanceOperation{
			Type: workload.InstanceOperationUpdate, Step: workload.UpdateStepInPlace,
			TargetRevision: target.Name, Strategy: workload.UpdateStrategyInPlaceIfPossible,
		}
		return true
	}); err != nil {
		t.Fatal(err)
	}
	// The failed pod already has the corrected label. Its name still identifies it.
	if err := c.Get(ctx, client.ObjectKeyFromObject(extra), extra); err != nil {
		t.Fatal(err)
	}
	extra.Labels[query.LabelRevisionHash] = query.RevisionOf(target).Hash()
	if err := c.Update(ctx, extra); err != nil {
		t.Fatal(err)
	}
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	if _, err := Update(ctx, fixture.Deps(c), input, plan, plan.Instances[0], target, spec); err != nil {
		t.Fatal(err)
	}
	if deleted != extra.Name {
		t.Fatalf("requested deletion of %q, want the failed pod %q", deleted, extra.Name)
	}
	pre := options.Preconditions
	if pre == nil || pre.UID == nil || *pre.UID != extra.UID || pre.ResourceVersion == nil || *pre.ResourceVersion != extra.ResourceVersion {
		t.Errorf("delete must match the UID and resource version of %s", extra.Name)
	}
	if options.GracePeriodSeconds == nil || *options.GracePeriodSeconds != int64(input.AbandonedReplacementGrace.Seconds()) {
		t.Errorf("delete of %s must use the configured grace for a pod that never served", extra.Name)
	}
}
