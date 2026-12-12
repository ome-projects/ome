package isvcreplay_test

import (
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// The walk supplies the pod starts. OME must save the same status changes and group decisions when a write needs a retry.
func TestGenFaultGroupsConflictsPreserveTheRoll(t *testing.T) {
	for _, name := range serviceEndsGenFaultGroups {
		t.Run(name, func(t *testing.T) {
			scenario := scenarioNamed(t, name).scenario
			clean := *scenario
			clean.Timeline = slices.Clone(scenario.Timeline)
			var refused int
			for i, tick := range scenario.Timeline {
				events := slices.DeleteFunc(slices.Clone(tick.Events), func(e replay.TimelineEvent) bool {
					return e.ID == "api.conflict"
				})
				refused += len(tick.Events) - len(events)
				clean.Timeline[i].Events = events
			}
			if refused == 0 {
				return
			}
			want := strings.Split(runScenario(t, &clean), "\n")
			got := strings.Split(runScenario(t, scenario), "\n")
			got = slices.DeleteFunc(got, func(line string) bool {
				_, detail, _ := strings.Cut(line, " ")
				return strings.HasPrefix(detail, "apply api.conflict ") || strings.HasPrefix(detail, "isvc status-conflict ")
			})
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("a status conflict changed the roll (-clean +conflict):\n%s", diff)
			}
		})
	}
}
