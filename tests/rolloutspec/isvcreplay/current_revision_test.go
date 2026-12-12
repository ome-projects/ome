package isvcreplay_test

import (
	"fmt"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TestPublishedCurrentRevisionFollowsTheEngine reads the shared replay of
// every scenario and re-decides each member's current revision after every pass the way the
// replica controller decides it: status.CurrentRevisionFor over the rows
// the member published, the revision their live pods carry, the member's
// retry record and the pair it published before. The published current
// revision must be that answer, with the controller's one allowance: the
// promotion is written after the rows that earn it, so one publication may
// show the rows Ready on the update revision beside the previous current
// revision, and the next publication that changes anything carries it.
func TestPublishedCurrentRevisionFollowsTheEngine(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, _ loaded, r *observedReplay) {
		for _, problem := range r.revision {
			t.Error(problem)
		}
	})
}

// newCurrentRevisionWatch is the watch the shared replay carries for this
// gate; it starts with no publication seen.
func newCurrentRevisionWatch() *currentRevisionWatch {
	return &currentRevisionWatch{last: map[v1beta1.ComponentType]memberPublication{}}
}

// memberPublication is what one member published after a pass, as the
// next decision reads it: the pair, the revision it records the current
// revision cleared from, and whether a promotion the rows earned is still
// to be written.
type memberPublication struct {
	uid         k8stypes.UID
	status      v1beta1.InferenceReplicaStatus
	clearedFrom string
	pending     bool
}

// currentRevisionWatch holds the last publication of every member.
type currentRevisionWatch struct {
	last map[v1beta1.ComponentType]memberPublication
}

// observe checks every member's published current revision against the
// engine's rule and returns one line per disagreement.
func (w *currentRevisionWatch) observe(view replay.TickView) []string {
	var out []string
	for c, rep := range view.Replicas {
		if rep == nil {
			continue
		}
		now := memberPublication{uid: rep.UID, status: rep.Status, clearedFrom: clearedFromRevisionOf(&rep.Status)}
		prev, seen := w.last[c]
		if seen && prev.uid != rep.UID {
			// An object the pass created anew: the controller's pair write
			// over its empty status names no current revision, and its rows
			// decide from there.
			prev = memberPublication{uid: rep.UID}
		}
		switch {
		case !seen || rep.Status.UpdateRevision == "":
			// The first publication: the base the next one is decided from.
		case equality.Semantic.DeepEqual(prev.status, rep.Status):
			// No publication landed; a promotion still to be written stays so.
			now.pending = prev.pending
		default:
			problem, pending := checkPublishedCurrent(view.Tick, c, rep, prev, view)
			now.pending = pending
			if problem != "" {
				out = append(out, problem)
			}
		}
		w.last[c] = now
	}
	return out
}

// checkPublishedCurrent decides the current revision the engine would have
// published for rep and compares. It reports whether the publication leaves
// a promotion the rows earned for the next write.
func checkPublishedCurrent(tick int, c v1beta1.ComponentType, rep *v1beta1.InferenceReplica, prev memberPublication, view replay.TickView) (string, bool) {
	rows := v1beta1convert.InstanceStatusSliceToWorkload(rep.Status.InstanceStatuses)
	blocks := make([]workloadtypes.RetryBlock, 0, len(rep.Status.RetryBlocks))
	for _, b := range rep.Status.RetryBlocks {
		blocks = append(blocks, workloadtypes.RetryBlock{TargetRevision: b.TargetRevision, State: workloadtypes.RetryBlockState(b.State), AttemptsStarted: b.AttemptsStarted})
	}
	pods := workloadstatus.PodRevisionsByInstance(query.BucketPodsByInstanceIdx(view.Pods[c]))
	update := rep.Status.UpdateRevision
	recorded, clearedFrom := prev.status.CurrentRevision, prev.clearedFrom
	if prev.pending {
		// The promotion the previous publication left for the controller's
		// tail landed before this one.
		recorded, clearedFrom = prev.status.UpdateRevision, ""
	}
	want := workloadstatus.CurrentRevisionFor(rows, recorded, update, blocks, clearedFrom, pods)
	got := rep.Status.CurrentRevision
	switch {
	case got == want:
		return "", false
	case want == update && got == recorded && prev.status.UpdateRevision == update && !prev.pending:
		// The rows earned the promotion in this publication; the controller
		// writes it after the rows, so the next publication carries it.
		return "", true
	}
	return fmt.Sprintf("current revision tick %d: %s publishes current=%q; the engine's rule over its rows, pods and record gives %q (decided from: current=%q update=%q clearedFrom=%q, promotion pending=%t)",
		tick, c, got, want, recorded, prev.status.UpdateRevision, clearedFrom, prev.pending), false
}

// clearedFromRevisionOf names the revision a published status records the
// current revision cleared from, as the replica controller reads it: the
// update revision while the current revision is empty and the
// CurrentRevisionWithdrawn condition is True, "" otherwise.
func clearedFromRevisionOf(st *v1beta1.InferenceReplicaStatus) string {
	if st.CurrentRevision != "" || !apimeta.IsStatusConditionTrue(st.Conditions, inferencereplica.InferenceReplicaConditionCurrentRevisionWithdrawn) {
		return ""
	}
	return st.UpdateRevision
}
