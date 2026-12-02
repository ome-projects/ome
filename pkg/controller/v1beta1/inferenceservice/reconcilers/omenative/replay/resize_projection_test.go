package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestResizeWaitsForTheReplicasImage(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	imageEdit := "      - spec.revision[new]: {component: decoder, image: " + heldImage + "}\n"
	for _, projected := range []bool{false, true} {
		walk := e.workloadWalk()
		s := e.serviceWalk()
		if projected {
			s = strings.Replace(s, "  - tick: 2", "    events:\n"+imageEdit+"  - tick: 2", 1)
			walk.Timeline[1].Events = append(walk.Timeline[1].Events, instance.TimelineEvent{ID: "spec.revision", Args: instance.EventArgs{Image: heldImage}})
		} else {
			s = strings.Replace(s, "      - replica.scale:", imageEdit+"      - replica.scale:", 1)
		}
		var v TickView
		trace, err := runWalk(t, s, func(view TickView) { v = view })
		if err != nil {
			t.Fatal(err)
		}
		wantLines(t, trace, "apply spec.revision[new] component=decoder image="+heldImage+" projection=after-projection")
		pods := query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode]
		want := e.workloadViews(t, walk)[1].Pods[e.decode]
		if len(want) != 1 || len(pods) != 1 {
			t.Fatalf("projected=%t: service has %d new pods, workload has %d", projected, len(pods), len(want))
		}
		if got, image := pods[0].Spec.Containers[0].Image, want[0].Spec.Containers[0].Image; got != image {
			t.Errorf("projected=%t: service pod requests %s, workload requests %s", projected, got, image)
		}
	}
}
