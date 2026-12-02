package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestPausedResizeWaitsForTheParentToResume(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	walk := e.workloadWalk()
	walk.Timeline[1].Events = append(walk.Timeline[1].Events, instance.TimelineEvent{ID: "spec.pauseTrue"})
	walk.Timeline = append(walk.Timeline, instance.Tick{Tick: 3}, instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "spec.unpause"}}})
	native := e.workloadViews(t, walk)
	s := strings.Replace(e.serviceWalk(), "      - replica.scale:", "      - spec.pause\n      - replica.scale:", 1)
	views := recreateViews(t, s+"  - tick: 3\n  - tick: 4\n    events: [spec.unpause]\n")
	for i := range views {
		got, want := e.serviceReading(t, views[i]), workloadReading(native[i])
		if got != want {
			t.Errorf("tick %d: service %+v, workload %+v", views[i].Tick, got, want)
		}
	}
}
