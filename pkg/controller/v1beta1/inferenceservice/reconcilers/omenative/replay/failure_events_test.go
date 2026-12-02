package replay

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestSiblingsReferenceTheSpentAttemptOfTheirRevision(t *testing.T) {
	const startSibling = "member.surgePodCreated: {component: engine, index: 1}"
	const first = "member.failed: {component: engine, index: 0, reason: ImagePullBackOff}"
	const second = "member.failed: {component: engine, index: 1, reason: ImagePullBackOff, recordedAttempt: 1}"
	opening := strings.TrimSuffix(singlePodSurgeWalk, "  - tick: 3\n    events:\n")
	opening += "      - member.capacityLost[oldRevision]: {component: engine}\n"
	walk := withRecreateTicks(opening, []string{startSibling, first}, []string{second})
	view := lastTick(t, walk)
	ir := view.Replicas[v1beta1.EngineComponent]
	if len(ir.Status.RetryBlocks) != 1 || ir.Status.RetryBlocks[0].AttemptsStarted != 1 {
		t.Fatalf("two failed Instances should have one spent attempt: %+v", ir.Status.RetryBlocks)
	}
	for _, row := range recreateRows(t, ir) {
		if row.Phase != v1beta1.OMENativeInstanceFailed || row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" {
			t.Errorf("Instance %d did not publish its own failure: %+v", row.Index, row)
		}
	}

	for _, tc := range []struct {
		name  string
		first []string
		next  string
		want  string
	}{
		{"started after the failure", []string{first, startSibling}, second, "no open attempt"},
		{"missing failure", []string{startSibling}, second, "no recorded attempt"},
		{"wrong number", []string{startSibling, first}, strings.Replace(second, "recordedAttempt: 1", "recordedAttempt: 2", 1), "no recorded attempt"},
		{"same Instance", []string{first}, strings.Replace(second, "index: 1", "index: 0", 1), "already supplied"},
		{"next revision", []string{startSibling, first, "spec.revision[new]: {component: engine, image: registry.example.com/runtime:v3}"}, second, "no recorded attempt"},
		{"uncounted", []string{startSibling, first}, strings.Replace(second, "recordedAttempt:", "unrecorded: true, recordedAttempt:", 1), "uncounted failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := runWalk(t, withRecreateTicks(opening, tc.first, []string{tc.next}), nil)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("invalid sibling observation returned %v, want %q", err, tc.want)
			}
		})
	}
}
