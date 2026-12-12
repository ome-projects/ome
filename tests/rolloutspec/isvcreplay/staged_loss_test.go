package isvcreplay_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The three events describe one deleted pod. Its UID and revision come from the API on the delete tick.
type stagedLoss struct {
	key                    instanceKey
	deleted, gone, rebuilt lossEvent
	uid                    types.UID
	previous               map[types.UID]bool
	hash, target, credit   string
	promoted, updating     bool
	returned               bool
}

type lossEvent struct {
	tick, pos int
}

// A single-pod loss can be followed from the delete through removal to a fresh pod on the same Instance.
func walkLoss(s *replay.Scenario) *stagedLoss {
	if s == nil {
		return nil
	}
	for _, c := range pairingSides {
		if s.Initial.Service.Components[string(c)].Workers != 0 {
			return nil
		}
	}
	for at, tick := range s.Timeline {
		for pos, ev := range tick.Events {
			if ev.ID == "member.capacityLost" && ev.Args.GracePeriodSeconds != nil && ev.Args.Index != nil &&
				!rollOrderedTheDeparture(s.Timeline, at, pos) {
				return matchLoss(s.Timeline, at, pos, ev)
			}
		}
	}
	return nil
}

func matchLoss(ticks []replay.Tick, at, pos int, deleted replay.TimelineEvent) *stagedLoss {
	loss := &stagedLoss{
		key:     instanceKey{side: v1beta1.ComponentType(deleted.Args.Component), index: *deleted.Args.Index},
		deleted: lossEvent{ticks[at].Tick, pos},
	}
	for i := at; i < len(ticks); i++ {
		for j, ev := range ticks[i].Events {
			if i == at && j <= pos {
				continue
			}
			where := lossEvent{ticks[i].Tick, j}
			switch loss.nextStep(deleted, ev) {
			case "gone":
				if i == at || loss.gone != (lossEvent{}) {
					return nil
				}
				loss.gone = where
			case "rebuilt":
				if loss.gone.tick == 0 || loss.gone.tick == where.tick {
					return nil
				}
				loss.rebuilt = where
				return loss
			case "other":
				return nil
			}
		}
	}
	return nil
}

// A different pod, another update or a different target cannot complete this deletion.
func (l *stagedLoss) nextStep(deleted, ev replay.TimelineEvent) string {
	if ev.ID == "member.capacityLost" && ev.Args.Component == deleted.Args.Component &&
		(ev.Args.Index == nil || *ev.Args.Index == l.key.index) {
		if ev.Args.Index != nil && ev.Args.Gone && ev.Args.GracePeriodSeconds == nil &&
			ev.Variant == deleted.Variant && ev.Args.Image == deleted.Args.Image &&
			ev.Args.Runner == nil && ev.Args.Ordinal == nil && deleted.Args.Runner == nil && deleted.Args.Ordinal == nil {
			return "gone"
		}
		return "other"
	}
	step := recreateStepFor(deleted, ev)
	switch {
	case step == "":
		return ""
	case step == "member.surgePodCreated" && ev.Args.Index != nil && ev.Args.Replacement == nil:
		return "rebuilt"
	default:
		return "other"
	}
}

func (l *stagedLoss) covers(tick, pos int) bool {
	at := lossEvent{tick, pos}
	return l != nil && (at == l.deleted || at == l.gone)
}

func (l *stagedLoss) active(c v1beta1.ComponentType, index int32) bool {
	return l != nil && l.uid != "" && l.key == (instanceKey{side: c, index: index})
}

// Read the pod that received the delete and require a different UID when the replacement appears.
func (l *stagedLoss) observe(view replay.TickView) bool {
	if l == nil || view.Tick < l.deleted.tick {
		return true
	}
	for _, side := range pairingSides {
		if ir := view.Replicas[side]; ir != nil && multiPodSide(ir) {
			return false
		}
	}
	pods := l.pods(view)
	if view.Tick == l.deleted.tick {
		if !l.observeDelete(pods, targetOf(view, l.key.side)) {
			return false
		}
	}
	if l.uid == "" || l.target != targetOf(view, l.key.side) {
		return false
	}
	present := slices.ContainsFunc(pods, func(p *corev1.Pod) bool { return p.UID == l.uid })
	if present != (view.Tick < l.gone.tick) {
		return false
	}
	if view.Tick <= l.rebuilt.tick && slices.ContainsFunc(pods, l.replacement) != (view.Tick == l.rebuilt.tick) {
		return false
	}
	return l.readRow(view.Replicas[l.key.side])
}

func multiPodSide(ir *v1beta1.InferenceReplica) bool {
	var pods int32
	for _, runner := range ir.Spec.Runners {
		pods += runner.Size
	}
	return pods > 1
}

func (l *stagedLoss) pods(view replay.TickView) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, pod := range view.Pods[l.key.side] {
		if index, ok := query.InstanceIdxFromLabels(pod); ok && index == l.key.index {
			pods = append(pods, pod)
		}
	}
	return pods
}

func (l *stagedLoss) observeDelete(pods []*corev1.Pod, target string) bool {
	l.previous = map[types.UID]bool{}
	for _, pod := range pods {
		l.previous[pod.UID] = true
		if pod.DeletionTimestamp == nil {
			continue
		}
		if l.uid != "" {
			return false
		}
		l.uid, l.hash = pod.UID, pod.Labels[query.LabelRevisionHash]
	}
	l.target, l.credit = target, l.hash
	return l.uid != "" && l.hash != "" && target != ""
}

func (l *stagedLoss) replacement(pod *corev1.Pod) bool {
	hash := pod.Labels[query.LabelRevisionHash]
	return pod.UID != "" && !l.previous[pod.UID] && pod.DeletionTimestamp == nil && (hash == l.target || hash == l.hash)
}

func lossRows(ir *v1beta1.InferenceReplica) ([]v1beta1.OMENativeInstanceStatus, error) {
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(max(ir.Status.Replicas, 0)))
	return rows, err
}

func (p *twoSidesPicture) readRunning(side v1beta1.ComponentType, ir *v1beta1.InferenceReplica) bool {
	rows, err := lossRows(ir)
	if err != nil {
		return false
	}
	if p.running == nil {
		p.running = map[v1beta1.ComponentType]map[int32]string{}
	}
	p.running[side] = runningOnRevision(rows, ir.Status.UpdateRevision)
	return true
}

func runningOnRevision(rows []v1beta1.OMENativeInstanceStatus, revision string) map[int32]string {
	running := map[int32]string{}
	target := revisionHash(revision)
	for _, row := range rows {
		if row.RunningRevision == revision || row.RunningRevision == target {
			running[row.Index] = target
		}
	}
	return running
}

func (l *stagedLoss) readRow(ir *v1beta1.InferenceReplica) bool {
	rows, err := lossRows(ir)
	if err != nil {
		return false
	}
	for _, row := range rows {
		if row.Index != l.key.index {
			continue
		}
		l.readAttempt(row, ir.Status.UpdateRevision, ir.Status.RetryBlocks)
		return true
	}
	return false
}

// A completed repair can fill its batch place while the controller keeps its retry on the replica.
func (l *stagedLoss) readAttempt(row v1beta1.OMENativeInstanceStatus, revision string, retries []v1beta1.RetryBlock) {
	l.promoted, l.updating = batchRowAttempt(row, revision, l.target, retries)
}

// An Instance's update counts from the accepted target until it runs that version.
// A failed attempt keeps its place while the replica has a retry record for the same revision.
func batchRowAttempt(row v1beta1.OMENativeInstanceStatus, revision, target string, retries []v1beta1.RetryBlock) (promoted, started bool) {
	op := row.Operation
	matches := func(ref string) bool { return ref != "" && (ref == revision || ref == target) }
	update := op != nil && op.Type == v1beta1.InstanceOperationUpdate
	if update && (op.Step == workloadtypes.UpdateStepGangSurgeTarget || op.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
		return false, false
	}
	if update && op.TargetRevision != "" && !matches(op.TargetRevision) {
		return false, false
	}
	toward := matches(row.TargetRevision) || (update && matches(op.TargetRevision))
	if matches(row.RunningRevision) {
		return true, false
	}
	if !toward || (op != nil && !update) {
		return false, false
	}
	return false, !batchAttemptEnded(row) || slices.ContainsFunc(retries, func(block v1beta1.RetryBlock) bool {
		return block.TargetRevision == revision
	})
}

func batchAttemptEnded(row v1beta1.OMENativeInstanceStatus) bool {
	return v1beta1convert.InstanceStatusToWorkload(row).Phase == workloadtypes.InstancePhaseFailed ||
		(row.Operation != nil && row.Operation.Step == workloadtypes.UpdateStepParked)
}

// Each case lists the loss events that both readers must set aside.
var stagedLossCases = []struct {
	name     string
	timeline string
	want     map[int]bool
}{
	{name: "a delete with grace then gone then rebuilt", want: map[int]bool{},
		timeline: `  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 60}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "a delete with grace of a new pod then gone then rebuilt", want: map[int]bool{},
		timeline: `  - tick: 1
    events:
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 60}
  - tick: 2
    events:
      - member.capacityLost: {component: engine, index: 0, gone: true}
  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "a delete with grace and no rebuild", want: map[int]bool{1: true, 2: true},
		timeline: `  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 60}
  - tick: 2
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
`},
	{name: "a loss with no delete", want: map[int]bool{1: true},
		timeline: `  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
	{name: "two deletes without a removal", want: map[int]bool{1: true, 3: true},
		timeline: `  - tick: 1
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 60}
  - tick: 2
    events:
      - member.surgePodCreated: {component: engine, index: 0}
  - tick: 3
    events:
      - member.capacityLost: {component: engine, index: 0, gracePeriodSeconds: 60}
  - tick: 4
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`},
}

// Both readers require the delete, removal and replacement to describe the same loss.
func TestStagedLossIsExcused(t *testing.T) {
	for _, kase := range stagedLossCases {
		s := orderedDepartureWalk(t, kase.name, kase.timeline)
		if got := batchOrderFaultTicks(s); !maps.Equal(got, kase.want) {
			t.Errorf("%s: the batch-order reading calls ticks %v the walk's own fault, want %v", kase.name, got, kase.want)
		}
		if got := ownFaultTicks(s); !maps.Equal(got, kase.want) {
			t.Errorf("%s: the two-sides readings call ticks %v the walk's own fault, want %v", kase.name, got, kase.want)
		}
	}
}

// A pod loss excuses only the missing Instance. The version and partner checks include
// the closing tick, even when a fault excuses it. The other checks stop before that tick.
func TestStagedLossControls(t *testing.T) {
	for _, tc := range []struct {
		suffix    string
		ticks     []int
		aside     int
		sideTicks []int
		sideAside int
	}{
		{"roll-breaks-ratio-past-the-loss", []int{2, 3, 4, 5, 6, 7, 8, 9}, 0, []int{2, 3, 4, 5, 6, 7, 8, 9, 10}, 0},
		{"then-second-loss-without-grace", []int{2, 3, 4, 5, 6}, 3, []int{2, 3, 4, 5, 6}, 4},
		{"rebuild-never-comes", []int{2}, 11, []int{2}, 11},
	} {
		walk := "prefill-decode-two-two-staged-loss-" + tc.suffix
		order := batchOrderReplay(t, walk, nil, nil)
		if !slices.Equal(order.read, tc.ticks) || order.aside != tc.aside {
			t.Errorf("%s: batch order read %v, set aside %d, want %v and %d", walk, order.read, order.aside, tc.ticks, tc.aside)
		}
		two := replayTwoSides(t, walk, nil)
		for _, result := range two.results {
			want, wantAside := tc.ticks, tc.aside
			if result.reading == readingVersionRatio || result.reading == readingStrandedPartner {
				want, wantAside = tc.sideTicks, tc.sideAside
			}
			if !slices.Equal(result.applied, want) || result.aside != wantAside {
				t.Errorf("%s: %s read %v, set aside %d, want %v and %d", walk, result.reading, result.applied, result.aside, want, wantAside)
			}
		}
		if walk == lossRatioWalk && !stagedLossFinds(two.result(readingVersionRatio),
			versionRatioClass(pastItsAllowance, versionNew, v1beta1.DecoderComponent)) {
			t.Errorf("%s: the two new decoders exceeded their allowance", walk)
		}
	}
}

func TestLossNeedsTheSameRemovalAndCreate(t *testing.T) {
	lost := "member.capacityLost[oldRevision]: {component: engine, index: 0, gracePeriodSeconds: 60}"
	gone := "member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}"
	create := "member.surgePodCreated: {component: engine, index: 0}"
	for _, tc := range []struct {
		name   string
		events []string
		faults map[int]bool
	}{
		{"pod still listed", []string{lost, create}, map[int]bool{1: true}},
		{"different revision gone", []string{lost, strings.Replace(gone, "[oldRevision]", "", 1), create}, map[int]bool{1: true, 2: true}},
		{"another index rebuilt", []string{lost, gone, strings.Replace(create, "index: 0", "index: 1", 1)}, map[int]bool{1: true, 2: true}},
		{"another row rebuilt", []string{lost, gone, strings.Replace(create, "index: 0", "index: 0, replacement: 1", 1)}, map[int]bool{1: true, 2: true}},
		{"another target", []string{lost, gone, "spec.revision[new]: {component: engine, image: runner:v3}", create}, map[int]bool{1: true, 2: true}},
		{"another pod gone", []string{lost, gone, create, gone, create}, map[int]bool{4: true}},
		{"second delete", []string{lost, gone, create, lost, gone, create}, map[int]bool{4: true, 5: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ticks strings.Builder
			for i, event := range tc.events {
				fmt.Fprintf(&ticks, "  - tick: %d\n    events:\n      - %s\n", i+1, event)
			}
			s := orderedDepartureWalk(t, tc.name, ticks.String())
			for _, got := range []map[int]bool{ownFaultTicks(s), batchOrderFaultTicks(s)} {
				if !maps.Equal(got, tc.faults) {
					t.Errorf("unaccounted losses at %v, want %v", got, tc.faults)
				}
			}
		})
	}
}

const lossRatioWalk = "prefill-decode-two-two-staged-loss-roll-breaks-ratio-past-the-loss"

func TestPartialGangLossNeedsItsOwnReading(t *testing.T) {
	s := orderedDepartureWalk(t, "one worker lost", stagedLossCases[0].timeline)
	side := s.Initial.Service.Components["engine"]
	side.Workers = 1
	s.Initial.Service.Components["engine"] = side
	worker := "worker"
	s.Timeline[0].Events[0].Args.Runner = &worker
	s.Timeline[1].Events[0].Args.Runner = &worker
	want := map[int]bool{1: true, 2: true}
	for _, got := range []map[int]bool{ownFaultTicks(s), batchOrderFaultTicks(s)} {
		if !maps.Equal(got, want) {
			t.Errorf("losing one of two pods set aside %v, want %v", got, want)
		}
	}
}

func lossWalkCopy(t *testing.T) *replay.Scenario {
	t.Helper()
	s := *scenarioNamed(t, lossRatioWalk).scenario
	s.Timeline = slices.Clone(s.Timeline)
	for i := range s.Timeline {
		s.Timeline[i].Events = slices.Clone(s.Timeline[i].Events)
	}
	return &s
}

func checkLossPictures(t *testing.T, s *replay.Scenario, change func(replay.TickView) replay.TickView,
	check func(replay.TickView, *twoSidesPicture, *batchOrderWatch)) {
	t.Helper()
	two, order := newTwoSidesWatch(s), newBatchOrderWatch(s)
	seen := 0
	_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(view replay.TickView) {
		if change != nil {
			view = change(view)
		}
		two.observe(view)
		order.observe(view)
		clockCopy := *two
		if p, ok := clockCopy.picture(view); ok {
			check(view, p, order)
			seen++
		}
	}})
	if err != nil || seen != len(s.Timeline) {
		t.Fatalf("read %d of %d passes: %v", seen, len(s.Timeline), err)
	}
}

func TestLossCreditStartsAtTheDelete(t *testing.T) {
	side := v1beta1.EngineComponent
	change := func(v replay.TickView) replay.TickView {
		if v.Tick == 2 {
			v.Pods = maps.Clone(v.Pods)
			v.Pods[side] = slices.DeleteFunc(slices.Clone(v.Pods[side]), func(p *corev1.Pod) bool {
				i, ok := query.InstanceIdxFromLabels(p)
				return ok && i == 0
			})
		}
		return v
	}
	checkLossPictures(t, lossWalkCopy(t), change, func(v replay.TickView, p *twoSidesPicture, order *batchOrderWatch) {
		if v.Tick != 2 {
			return
		}
		if got := p.inRotation(side, versionOld); got != 1 {
			t.Errorf("one prefill serves before the delete, counted %d", got)
		}
		if _, read := order.placed[side][0]; !read {
			t.Error("the batch check skipped prefill 0 before the delete")
		}
	})
}

func TestLossReadsTheRevisionOfTheDeletedPod(t *testing.T) {
	s := lossWalkCopy(t)
	side := v1beta1.EngineComponent
	for _, tick := range s.Timeline {
		for i := range tick.Events {
			ev := &tick.Events[i]
			if ev.ID == "member.capacityLost" && ev.Args.Component == string(side) && *ev.Args.Index == 0 {
				ev.Variant, ev.Args.Image = "", s.Initial.Service.Components[string(side)].Image
			}
		}
	}
	checkLossPictures(t, s, nil, func(v replay.TickView, p *twoSidesPicture, order *batchOrderWatch) {
		if v.Tick != 4 {
			return
		}
		old, starts := p.inRotation(side, versionOld), p.started(side)
		running := p.inRotationOn(side, targetOf(v, side), p.desired[side])
		if old != 2 || starts != 0 || running != 0 {
			t.Errorf("after the old pod disappears: old %d, new starts %d, new running %d, want 2, 0, 0", old, starts, running)
		}
		if _, read := order.placed[side][0]; read {
			t.Error("the batch check charged the lost old pod as an ordinary start")
		}
	})
}

func TestLossFollowsThePublishedUpdate(t *testing.T) {
	s := lossWalkCopy(t)
	side := v1beta1.EngineComponent
	var before *v1beta1.InferenceReplica
	change := func(v replay.TickView) replay.TickView {
		switch v.Tick {
		case 4:
			before = v.Replicas[side].DeepCopy()
		case 7:
			v.Replicas = maps.Clone(v.Replicas)
			v.Replicas[side] = before
		}
		return v
	}
	checkLossPictures(t, s, change, func(v replay.TickView, _ *twoSidesPicture, order *batchOrderWatch) {
		if v.Tick != 7 {
			return
		}
		sides, _ := batchOrderSidesOf(v)
		for _, next := range sides {
			if next.component == side && order.repairPlaces(next) != 0 {
				t.Error("a pod with no published update took a batch place")
			}
		}
	})
}

func TestLossWithAnOpenUpdateFillsABatchPlace(t *testing.T) {
	side := v1beta1.EngineComponent
	change := func(v replay.TickView) replay.TickView {
		if v.Tick == 8 {
			v.Pods = maps.Clone(v.Pods)
			v.Pods[side] = nil
		}
		return v
	}
	// The replacement appears on its creation pass. Its pod list can arrive late on the next pass.
	s := lossWalkCopy(t)
	s.Timeline = slices.Insert(s.Timeline, 7, replay.Tick{Tick: 8})
	for i := 8; i < len(s.Timeline); i++ {
		s.Timeline[i].Tick++
	}
	checkLossPictures(t, s, change, func(v replay.TickView, _ *twoSidesPicture, order *batchOrderWatch) {
		if v.Tick != 8 {
			return
		}
		sides, _ := batchOrderSidesOf(v)
		for _, next := range sides {
			if next.component == side && order.repairPlaces(next) != 1 {
				t.Error("the published repair needs one batch place while the pod list is empty")
			}
		}
	})
}

func TestLossFollowsTheReplacementVersion(t *testing.T) {
	side := v1beta1.EngineComponent
	change := func(v replay.TickView) replay.TickView {
		if v.Tick == 9 {
			v.Pods = maps.Clone(v.Pods)
			v.Pods[side] = nil
		}
		return v
	}
	checkLossPictures(t, lossWalkCopy(t), change, func(v replay.TickView, p *twoSidesPicture, _ *batchOrderWatch) {
		if v.Tick != 9 {
			return
		}
		if old, fresh, starts := p.inRotation(side, versionOld), p.inRotation(side, versionNew), p.started(side); old != 0 || fresh != 1 || starts != 1 {
			t.Errorf("prefill 0 last served version 2: old %d, new %d, new starts %d, want 0, 1, 1", old, fresh, starts)
		}
		if got := p.inRotationOn(side, targetOf(v, side), p.desired[side]); got != 1 {
			t.Errorf("one published row runs version 2 with its pod absent, counted %d", got)
		}
	})
}

func TestLossReadsThePartnerRunningRevision(t *testing.T) {
	side := v1beta1.DecoderComponent
	var starting *v1beta1.InferenceReplica
	change := func(v replay.TickView) replay.TickView {
		switch v.Tick {
		case 4:
			starting = v.Replicas[side].DeepCopy()
		case 5:
			v.Replicas = maps.Clone(v.Replicas)
			v.Replicas[side] = starting
		}
		return v
	}
	checkLossPictures(t, lossWalkCopy(t), change, func(v replay.TickView, p *twoSidesPicture, _ *batchOrderWatch) {
		if v.Tick != 5 {
			return
		}
		running := p.inRotationOn(side, targetOf(v, side), p.desired[side])
		if serving := p.inRotation(side, versionNew); serving != 2 || running != 0 {
			t.Errorf("2 new decoders serve before their rows move: counted %d serving, %d running", serving, running)
		}
	})
}

func TestLossEndsWhenTheOldPodReturns(t *testing.T) {
	side := v1beta1.EngineComponent
	var original *corev1.Pod
	change := func(v replay.TickView) replay.TickView {
		v.Pods = maps.Clone(v.Pods)
		v.Pods[side] = slices.Clone(v.Pods[side])
		for i, pod := range v.Pods[side] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || index != 0 {
				continue
			}
			switch v.Tick {
			case 2:
				original = pod.DeepCopy()
			case 7:
				replacement := original.DeepCopy()
				replacement.UID = pod.UID
				v.Pods[side][i] = replacement
			}
		}
		return v
	}
	checkLossPictures(t, lossWalkCopy(t), change, func(v replay.TickView, _ *twoSidesPicture, order *batchOrderWatch) {
		if v.Tick == 8 {
			if _, counted := order.placed[side][0]; !counted {
				t.Error("the ordinary start after the old replacement served needs its own batch check")
			}
		}
	})
}

func TestLossRequiresAFreshPodUID(t *testing.T) {
	side := v1beta1.EngineComponent
	var deletedUID types.UID
	change := func(v replay.TickView) replay.TickView {
		v.Pods = maps.Clone(v.Pods)
		v.Pods[side] = slices.Clone(v.Pods[side])
		for i, pod := range v.Pods[side] {
			index, ok := query.InstanceIdxFromLabels(pod)
			if !ok || index != 0 {
				continue
			}
			switch v.Tick {
			case 3:
				deletedUID = pod.UID
			case 7:
				replacement := pod.DeepCopy()
				replacement.UID = deletedUID
				v.Pods[side][i] = replacement
			}
		}
		return v
	}
	order := batchOrderReplay(t, lossRatioWalk, nil, change)
	two := replayTwoSides(t, lossRatioWalk, func(_ *twoSidesWatch, v replay.TickView) replay.TickView { return change(v) })
	lastRead := []int{2, 3, 4, 5, 6}
	if deletedUID == "" || !slices.Equal(order.read, lastRead) {
		t.Errorf("reusing the deleted UID left the batch check reading ticks %v, want %v", order.read, lastRead)
	}
	for _, r := range two.results {
		if !slices.Equal(r.applied, lastRead) {
			t.Errorf("reusing the deleted UID left %s reading ticks %v, want %v", r.reading, r.applied, lastRead)
		}
	}
}

func TestTakenNewStaysBegunOnASurgingSide(t *testing.T) {
	side := v1beta1.EngineComponent
	loss := &stagedLoss{key: instanceKey{side: side}, uid: "pod-a", hash: "v2", target: "v2"}
	started := func(inst batchOrderInstance) []int32 {
		w := &batchOrderWatch{loss: loss, atPush: map[v1beta1.ComponentType]int32{side: 1},
			served: map[v1beta1.ComponentType]map[int32]bool{side: {}},
			placed: map[v1beta1.ComponentType]map[int32]batchOrderPlaced{side: {}}}
		ss := &batchOrderSide{component: side, desired: 1, kind: batchOrderSurges, instances: map[int32]batchOrderInstance{0: inst}, marks: []int32{1}}
		w.readLossOnSide(ss, w.served[side])
		w.countTheStarts(ss, []*batchOrderSide{ss}, false)
		return ss.started
	}
	if got := started(batchOrderInstance{}); len(got) != 0 {
		t.Errorf("without an update the missing pod started %v, want none", got)
	}
	loss.updating = true
	if got := started(batchOrderInstance{}); !slices.Equal(got, []int32{0}) {
		t.Errorf("the published update started %v, want [0]", got)
	}
	if got := started(batchOrderInstance{oldPods: 1, oldServing: 1}); len(got) != 0 {
		t.Errorf("after the old version returns, started %v, want none", got)
	}
	loss = nil
	if got := started(batchOrderInstance{}); len(got) != 0 {
		t.Errorf("an empty Instance with no loss started %v, want none", got)
	}
}

func TestLossCountsAnEndedAttemptWithItsRetry(t *testing.T) {
	loss := stagedLoss{target: "v2"}
	row := v1beta1.OMENativeInstanceStatus{RunningRevision: "v1", TargetRevision: "v2", Phase: v1beta1.OMENativeInstanceFailed}
	for _, tc := range []struct {
		target string
		counts bool
	}{{"", false}, {"svc-engine-v3", false}, {"svc-engine-v2", true}} {
		loss.readAttempt(row, "svc-engine-v2", []v1beta1.RetryBlock{{TargetRevision: tc.target}})
		if loss.updating != tc.counts || loss.promoted {
			t.Errorf("failed update with retry for %q: counts %v, promoted %v, want %v and false", tc.target, loss.updating, loss.promoted, tc.counts)
		}
	}
}

// stagedLossFinds reports a finding of the class among the result's.
func stagedLossFinds(result *twoSidesResult, class string) bool {
	for _, f := range result.findings {
		if f.class == class {
			return true
		}
	}
	return false
}
