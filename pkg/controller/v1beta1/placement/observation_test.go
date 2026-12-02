package placement

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestBackendHoldPreservesAcceptedAllocation(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity} {
		t.Run(string(mode), func(t *testing.T) {
			f := newBackendFixture(t, mode)
			f.source.Status.Placement = plannedTestSource().Status.Placement
			if err := f.reconciler.Status().Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			member := DeriveISVC(f.source, "", "")
			member.Spec.Engine.MinReplicas = ptr.To(2)
			worker := f.workers["member-a"]
			if err := worker.Create(t.Context(), member); err != nil {
				t.Fatal(err)
			}
			before := member.DeepCopy()
			accepted := f.source.Status.Placement.DeepCopy()
			f.source.Spec.Placement.Split.Replicas = ptr.To[int32](4)
			f.source.Generation++
			if err := f.reconciler.Update(t.Context(), f.source); err != nil {
				t.Fatal(err)
			}
			for name := range f.workers {
				f.runtimeMode(t, name, constants.RawDeployment)
			}
			got := f.reconcile(t)
			if diff := cmp.Diff(accepted.Plan, got.Status.Placement.Plan); diff != "" {
				t.Fatalf("accepted plan (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(accepted.Candidates[0].Allocation, got.Status.Placement.Candidates[0].Allocation); diff != "" {
				t.Fatalf("accepted floor (-want +got):\n%s", diff)
			}
			stored := &v1beta1.InferenceService{}
			if err := worker.Get(t.Context(), client.ObjectKeyFromObject(member), stored); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(before, stored); diff != "" {
				t.Fatalf("held member (-want +got):\n%s", diff)
			}
		})
	}
}
