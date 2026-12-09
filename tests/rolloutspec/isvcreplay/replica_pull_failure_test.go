package isvcreplay_test

import (
	"context"
	"strings"
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestOnlyAWaitingPodCanSpendThePullFailureGrace(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*replay.Scenario)
		want string
	}{
		{"grace absent", func(s *replay.Scenario) { s.Initial.Config.PodFailureGrace = nil }, "positive pod failure grace"},
		{"grace zero", func(s *replay.Scenario) { s.Initial.Config.PodFailureGrace.Duration = 0 }, "positive pod failure grace"},
		{"running container", func(s *replay.Scenario) { s.Timeline[2].Events[0].Args.ContainerWaiting = "" }, "has not waited"},
		{"different reason", func(s *replay.Scenario) { s.Timeline[2].Events[0].Args.ContainerWaiting = "ErrImagePull" }, "has not waited"},
		{"one second early", func(s *replay.Scenario) { s.Timeline[4].Events[0].Args.Duration = "54s" }, "has not waited"},
		{"younger sibling", func(s *replay.Scenario) { s.Timeline[4].Events[1].Args.Index = ptr.To(int32(1)) }, "has not waited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := operationScenario(t, "sibling-failures")
			sc.Timeline = sc.Timeline[:5]
			tc.edit(sc)
			_, err := replay.Run(context.Background(), sc, replay.Options{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("pull failure returned %v, want %q", err, tc.want)
			}
		})
	}
}

func TestAServingSourceKeepsItsPublishedPhase(t *testing.T) {
	sc := operationScenario(t, "sibling-failures")
	sc.Timeline = sc.Timeline[:6]
	sibling := &sc.Timeline[5].Events[1]
	sibling.ID = "member.failed"
	views := operationViews(t, sc)
	row := memberRow(views[5], memberInstance{v1beta1.EngineComponent, *sibling.Args.Index})
	if row == nil || row.Phase != v1beta1.OMENativeInstanceReady || row.ServingPodCount != 1 || row.LastFailure == nil {
		t.Fatalf("the sibling's old engine should serve after its replacement failed: %+v", row)
	}
}
