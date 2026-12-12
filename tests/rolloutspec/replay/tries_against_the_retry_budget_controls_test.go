package replay_test

import (
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// recordedTries replays the named walk with the watch on and holds its
// trace to its golden, so the tries are counted on the recording itself.
func recordedTries(t *testing.T, name string) triesRead {
	t.Helper()
	return recordedTriesShown(t, name, func(view replay.TickView) replay.TickView { return view })
}

// recordedTriesShown replays the named walk and hands the watch each
// tick's view as shown returns it. The replay itself is untouched, and its
// trace is held to the golden.
func recordedTriesShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) triesRead {
	t.Helper()
	var watch *tryWatch
	recordedWalkShown(t, name, shown, func(scenario *replay.Scenario) replay.TickObserver {
		watch = newTryWatch(scenario)
		return watch.observe
	})
	return watch.result()
}

// TestALoweredRetryBudgetRefusesTheRecordedTries is the control of the
// count on recordings. Each walk passes under its own budget of three. Read
// against a lowered budget, the same recording must be refused, by the
// rule the walk is here for.
func TestALoweredRetryBudgetRefusesTheRecordedTries(t *testing.T) {
	controls := []struct {
		walk    string
		lowered int
		refused []string
	}{
		{
			// Three tries with a pause between them, then Held.
			walk: "three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts", lowered: 2,
			refused: []string{
				"starts try 3 toward version c500c9bc against a retry budget of 2: it is try 3 in a row",
				"counts 2 failed tries against a retry budget of 2 and reads Backoff, not Held",
			},
		},
		{
			// Two tries with nothing between them: the scheduler places
			// neither replacement, and the engine charges the version nothing.
			walk: "four-instances-surge-one-at-a-time-under-restart-policy-none-the-replacement-unplaceable-past-the-placement-grace", lowered: 1,
			refused: []string{"starts try 2 toward version", "shows no hold of the retry schedule for that version since try 1"},
		},
	}
	for _, control := range controls {
		t.Run(control.walk, func(t *testing.T) {
			read := recordedTries(t, control.walk)
			if past := read.past(); len(past) > 0 {
				t.Fatalf("the walk is refused under its own budget, so it is no control:\n%s", strings.Join(past, "\n"))
			}
			lowered := strings.Join(read.against(control.lowered).past(), "\n")
			for _, want := range control.refused {
				if !strings.Contains(lowered, want) {
					t.Errorf("read against a budget of %d the count does not say %q; it says:\n%s", control.lowered, want, lowered)
				}
			}
		})
	}
}

// rebuiltOnOneTick shows the watch one tick with the pods of one Instance
// on one version under UIDs the walk never gave them, as if the engine had
// deleted and rebuilt them since the pass before. Every other tick is shown
// as the replay made it.
func rebuiltOnOneTick(tick int, instance int32, version string) func(view replay.TickView) replay.TickView {
	return func(view replay.TickView) replay.TickView {
		if view.Tick != tick {
			return view
		}
		pods := make(map[int32][]*corev1.Pod, len(view.Pods))
		for index, list := range view.Pods {
			pods[index] = list
		}
		rebuilt := make([]*corev1.Pod, 0, len(view.Pods[instance]))
		for _, pod := range view.Pods[instance] {
			if pod.Labels[query.LabelRevisionHash] == version {
				pod = pod.DeepCopy()
				pod.UID = k8stypes.UID("rebuilt-on-tick-" + strconv.Itoa(tick) + "-" + pod.Name)
			}
			rebuilt = append(rebuilt, pod)
		}
		pods[instance] = rebuilt
		view.Pods = pods
		return view
	}
}

// oneRebuiltTick is the control of "every tick". The walk is a plain roll
// of three Instances that names no retry schedule, so each Instance has
// one try. The replacement of Instance 1 is created on tick 6 and stands
// until the Instance runs version 2 on tick 9. On tick 7 alone the watch
// is shown that pod as rebuilt, with nothing between.
var oneRebuiltTick = struct {
	walk     string
	tick     int
	instance int32
	version  string
	refused  string
}{
	walk: "surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent", tick: 7, instance: 1, version: "6f8b1e6c",
	refused: "tick 7: Instance 1 starts try 2 toward version 6f8b1e6c against a retry budget of 1, " +
		"and the status shows no hold of the retry schedule for that version since try 1 opened at tick 6",
}

// triesRefuseOneRebuiltTick hands the count that walk with the one tick
// shown as rebuilt, and returns what the count finds.
func triesRefuseOneRebuiltTick(t *testing.T) []string {
	t.Helper()
	control := oneRebuiltTick
	return recordedTriesShown(t, control.walk, rebuiltOnOneTick(control.tick, control.instance, control.version)).past()
}

// TestOneTryPastTheBudgetOnOneTickIsRefusedAtThatTick holds the count to
// the one rebuilt tick. The watch must refuse tick 7 by its number and
// nothing else: a count read off the last tick, or off the ticks on which
// a row changes, finds no fault with this walk.
func TestOneTryPastTheBudgetOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneRebuiltTick
	if past := recordedTries(t, control.walk).past(); len(past) > 0 {
		t.Fatalf("the walk is refused as recorded, so it is no control:\n%s", strings.Join(past, "\n"))
	}
	past := triesRefuseOneRebuiltTick(t)
	if len(past) != 1 || past[0] != control.refused {
		t.Fatalf("with the replacement of Instance %d rebuilt on tick %d alone, the count must say exactly\n%s\nand it says:\n%s",
			control.instance, control.tick, control.refused, strings.Join(past, "\n"))
	}
}

// heldPastTheLongestPause is the walk that stays on a version that crashes
// at every start after its third and last try. The budget is three tries
// and the retry record reads Held. Half an hour passes, longer than the
// longest pause the schedule allows, and the broken replacement is deleted
// from outside. Nothing more may start. An engine that counts one failed
// try too few pauses after the third failure where it must stop, and
// builds a fourth replacement on the tick the broken one goes. The corpus
// count refuses that try on this walk by its tick.
const heldPastTheLongestPause = "three-instances-surge-carrying-a-crash-at-every-start-held-after-three-failed-attempts-starts-nothing-more"

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReading{scenario: heldPastTheLongestPause, most: 3})
}

// TestAHeldVersionStartsNothingMore holds that walk to what it is here
// for. Three tries open toward the version, the budget. The retry record
// then reads Held. From that tick on the walk runs its clock past the
// schedule's longest pause and deletes the broken replacement, and no try
// opens again.
func TestAHeldVersionStartsNothingMore(t *testing.T) {
	var scenario *replay.Scenario
	for _, tc := range loadScenarios(t) {
		if tc.name == heldPastTheLongestPause {
			scenario = tc.scenario
		}
	}
	if scenario == nil || scenario.Initial.Config.UpdateRetry == nil {
		t.Fatalf("scenario %s is not in the corpus, or names no retry schedule", heldPastTheLongestPause)
	}
	retry := scenario.Initial.Config.UpdateRetry
	longest, err := time.ParseDuration(retry.MaxDelay)
	if err != nil {
		t.Fatalf("the longest pause of the retry schedule: %v", err)
	}
	heldTick := 0
	var heldAt, last time.Time
	read := recordedTriesShown(t, heldPastTheLongestPause, func(view replay.TickView) replay.TickView {
		last = view.Now
		for _, block := range view.RetryBlocks {
			if heldTick == 0 && block.State == types.RetryBlockHeld {
				heldTick, heldAt = view.Tick, view.Now
			}
		}
		return view
	})
	if heldTick == 0 {
		t.Fatal("the retry record never reads Held, so the walk shows no stop at the budget")
	}
	if past := read.past(); len(past) > 0 {
		t.Errorf("the count refuses the walk as recorded:\n%s", strings.Join(past, "\n"))
	}
	if got := len(read.openings); got != int(retry.MaxAttempts) {
		t.Errorf("%d tries open on the walk, and its budget is %d: %+v", got, retry.MaxAttempts, read.openings)
	}
	for _, opening := range read.openings {
		if opening.tick > heldTick {
			t.Errorf("a try opens at tick %d, after the record read Held at tick %d", opening.tick, heldTick)
		}
	}
	if stayed := last.Sub(heldAt); stayed <= longest {
		t.Errorf("the walk stays %s after the record reads Held, and the schedule's longest pause is %s: an engine that only paused would not have started again yet", stayed, longest)
	}
	deleted := false
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			deleted = deleted || (tick.Tick > heldTick && event.ID == "pod.deleted")
		}
	}
	if !deleted {
		t.Error("the walk never deletes the broken replacement after the record reads Held, so a fourth replacement would have no room to show")
	}
}

// The staged pictures below hand the watch ticks built by hand, one
// Instance moving from stagedOld to stagedNew, so each rule is read apart
// from any recording.
const (
	stagedOld = "aaaa1111"
	stagedNew = "bbbb2222"
)

// stagedPod is one pod a staged tick lists. The zero value is a living pod
// of Instance 0 on the new version.
type stagedPod struct {
	uid      string
	index    int32
	ordinal  int32
	old      bool
	deleting bool
}

// stagedTick is one tick built by hand.
type stagedTick struct {
	pods []stagedPod
	// record is what the retry record of the new version reads after the
	// pass, and gate the rollout hold the pass recorded; empty is none.
	record types.RetryBlockState
	gate   types.RolloutHoldGate
	// counted is the count a write of this tick raised the record to.
	counted int32
	// update is the ID of the update operation the row carries toward the
	// new version; empty is a row with no operation.
	update string
	// spare is the index the row claims for a replacement gang, under an
	// update operation.
	spare int32
	// promoted says the row runs the new version.
	promoted bool
	// events are what the walk stages before the pass.
	events []replay.TimelineEvent
}

func stagedRevision(hash string) string { return "svc-a-engine-" + hash }

func (s stagedTick) view(tick int) replay.TickView {
	row := types.InstanceStatus{Index: 0, RunningRevision: stagedRevision(stagedOld)}
	if s.promoted {
		row.RunningRevision = stagedRevision(stagedNew)
	}
	if s.update != "" || s.spare > 0 {
		row.Operation = &types.InstanceOperation{ID: s.update, Type: types.InstanceOperationUpdate, TargetRevision: stagedRevision(stagedNew)}
	}
	if s.spare > 0 {
		row.Operation.SurgeIndex = &s.spare
	}
	view := replay.TickView{Tick: tick, Rows: []types.InstanceStatus{row}, Pods: map[int32][]*corev1.Pod{}}
	for _, p := range s.pods {
		version := stagedNew
		if p.old {
			version = stagedOld
		}
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			UID:    k8stypes.UID(p.uid),
			Labels: map[string]string{query.LabelRevisionHash: version, query.LabelPodOrdinal: strconv.Itoa(int(p.ordinal))},
		}}
		if p.deleting {
			deleted := metav1.NewTime(time.Unix(0, 0))
			pod.DeletionTimestamp = &deleted
		}
		view.Pods[p.index] = append(view.Pods[p.index], pod)
	}
	target := stagedRevision(stagedNew)
	if s.record != "" {
		view.RetryBlocks = []types.RetryBlock{{TargetRevision: target, State: s.record}}
	}
	if s.gate != "" {
		view.Holds = []types.RolloutHold{{Gate: s.gate, Target: target}}
	}
	if s.counted > 0 {
		view.RetryCommits = []replay.RetryBlockCommit{{
			TargetRevision: target,
			Before:         &types.RetryBlock{TargetRevision: target, AttemptsStarted: s.counted - 1},
			After:          &types.RetryBlock{TargetRevision: target, AttemptsStarted: s.counted, State: s.record},
		}}
	}
	return view
}

// readStaged runs the watch over staged ticks under the given budget; a
// budget of zero is a scenario that names no retry schedule.
func readStaged(budget int32, ticks []stagedTick) triesRead {
	scenario := &replay.Scenario{}
	if budget > 0 {
		scenario.Initial.Config.UpdateRetry = &replay.RetrySpec{MaxAttempts: budget}
	}
	for i, tick := range ticks {
		scenario.Timeline = append(scenario.Timeline, replay.Tick{Tick: i + 1, Events: tick.events})
	}
	watch := newTryWatch(scenario)
	for i, tick := range ticks {
		watch.observe(tick.view(i + 1))
	}
	return watch.result()
}

// stagedEvent is one event on the pod of that ordinal under Instance 0's
// own index.
func stagedEvent(id string, ordinal int32) []replay.TimelineEvent {
	return stagedEventsUnder(id, 0, ordinal)
}

// stagedEventsUnder is one event of the kind on each named pod under an
// index.
func stagedEventsUnder(id string, index int32, ordinals ...int32) []replay.TimelineEvent {
	var out []replay.TimelineEvent
	for _, ordinal := range ordinals {
		out = append(out, replay.TimelineEvent{ID: id, Args: replay.EventArgs{Pod: &replay.PodRef{Index: index, Ordinal: ordinal}}})
	}
	return out
}

// threeTriesThenHeld is the retry schedule doing its work: a try, a pause,
// a try, a pause, a try, and the stop at the budget of three.
var threeTriesThenHeld = []stagedTick{
	{pods: []stagedPod{{uid: "a"}}},
	{pods: []stagedPod{{uid: "a", deleting: true}}, record: types.RetryBlockBackoff, counted: 1},
	{pods: []stagedPod{{uid: "b"}}, record: types.RetryBlockRetryInProgress},
	{pods: []stagedPod{{uid: "b", deleting: true}}, record: types.RetryBlockBackoff, counted: 2},
	{pods: []stagedPod{{uid: "c"}}, record: types.RetryBlockRetryInProgress},
	{pods: []stagedPod{{uid: "c", deleting: true}}, record: types.RetryBlockHeld, counted: 3},
}

// endedAndRebuilt is one try whose pod the walk deletes and the engine
// rebuilds that many times, all under one update operation.
func endedAndRebuilt(times int) []stagedTick {
	ticks := []stagedTick{{update: "one", pods: []stagedPod{{uid: "pod-0"}}}}
	for i := 1; i <= times; i++ {
		ticks = append(ticks, stagedTick{update: "one", pods: []stagedPod{{uid: "pod-" + strconv.Itoa(i)}}, events: stagedEvent("pod.deleted", 0)})
	}
	return ticks
}

// stagedPicture is one rule of the count as a picture: the budget, the
// ticks, how many tries the watch must count, how many rebuilds it must
// take as a try going on, and what it must refuse.
type stagedPicture struct {
	name    string
	budget  int32
	ticks   []stagedTick
	tries   int
	excused int
	refused string
}

var stagedPictures = []stagedPicture{
	{
		name: "rebuilding a refused pod under the same update continues its first try", tries: 1, excused: 1,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{update: "one", pods: []stagedPod{{uid: "b"}}, events: []replay.TimelineEvent{{
				ID: "pod.refusalStatus", Variant: "NodeAffinity", Args: replay.EventArgs{Pod: &replay.PodRef{Index: 0}},
			}}},
		},
	},
	{name: "three tries with a pause between them fill a budget of three", budget: 3, ticks: threeTriesThenHeld, tries: 3},
	{
		name: "a fourth try after Held starts a new run", budget: 3, tries: 4,
		ticks: append(append([]stagedTick(nil), threeTriesThenHeld...), stagedTick{pods: []stagedPod{{uid: "d"}}}),
	},
	{
		name: "a fourth try after a pause alone is refused", budget: 3, tries: 4,
		ticks: append(append([]stagedTick(nil), threeTriesThenHeld[:5]...),
			stagedTick{pods: []stagedPod{{uid: "c", deleting: true}}, gate: types.RolloutHoldGateRetryBlock},
			stagedTick{pods: []stagedPod{{uid: "d"}}}),
		refused: "it is try 4 in a row, the retry schedule paused between the tries and never read Held",
	},
	{
		name: "a record that counts to the budget and reads Backoff is refused", budget: 3, tries: 3,
		ticks: append(append([]stagedTick(nil), threeTriesThenHeld[:5]...),
			stagedTick{pods: []stagedPod{{uid: "c", deleting: true}}, record: types.RetryBlockBackoff, counted: 3}),
		refused: "counts 3 failed tries against a retry budget of 3 and reads Backoff, not Held",
	},
	{
		name: "a second try with no hold between is refused where no schedule is named", tries: 2,
		ticks: []stagedTick{
			{pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "a", deleting: true}}},
			{pods: []stagedPod{{uid: "b"}}},
		},
		refused: "starts try 2 toward version bbbb2222 against a retry budget of 1, and the status shows no hold",
	},
	{
		name: "a hold first shown after the later try does not stand between the two", tries: 2,
		ticks: []stagedTick{
			{pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "b"}}},
			{pods: []stagedPod{{uid: "b"}}, record: types.RetryBlockBackoff},
		},
		refused: "shows no hold of the retry schedule for that version since try 1 opened at tick 1",
	},
	{
		name: "a pod the walk ends under the row's update does not end its try, however late the rebuild", tries: 1, excused: 1,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{update: "one", events: stagedEvent("pod.deleted", 0)},
			{update: "one"},
			{update: "one", pods: []stagedPod{{uid: "b"}}},
		},
	},
	{
		name: "a replacement the walk ends ten times, rebuilt ten times under one update, is one try", tries: 1, excused: 10,
		ticks: endedAndRebuilt(10),
	},
	{
		name: "an event after the row has dropped its update excuses nothing", tries: 2,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "a"}}},
			{events: stagedEvent("pod.deleted", 0)},
			{update: "two", pods: []stagedPod{{uid: "b"}}},
		},
		refused: "starts try 2",
	},
	{
		name: "a rebuild still owed when the row drops its update is a new try", tries: 2,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{update: "one", events: stagedEvent("pod.deleted", 0)},
			{},
			{update: "two", pods: []stagedPod{{uid: "b"}}},
		},
		refused: "starts try 2",
	},
	{
		name: "a rebuild under another update operation is a new try", tries: 2,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{update: "two", pods: []stagedPod{{uid: "b"}}, events: stagedEvent("pod.deleted", 0)},
		},
		refused: "starts try 2",
	},
	{
		name: "a rebuild that arrives in the pass that drops the update is the same try", tries: 1, excused: 1,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "b"}}, events: stagedEvent("pod.deleted", 0)},
		},
	},
	{
		name: "a pod of an ended try that the walk ends under the next update operation excuses nothing", tries: 2,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "a"}}},
			{update: "two", pods: []stagedPod{{uid: "a"}}},
			{update: "two", pods: []stagedPod{{uid: "b"}}, events: stagedEvent("pod.deleted", 0)},
		},
		refused: "starts try 2",
	},
	{
		name: "a pod the walk ends just before the update patches it in place is rebuilt in the same try", tries: 1, excused: 1,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a", old: true}}},
			{update: "one", pods: []stagedPod{{uid: "a", deleting: true}}, events: stagedEvent("pod.terminating", 0)},
			{update: "one"},
			{update: "one", pods: []stagedPod{{uid: "b"}}},
		},
	},
	{
		name: "a crashing container is the version failing, so the try after it counts", tries: 2,
		ticks: []stagedTick{
			{update: "one", pods: []stagedPod{{uid: "a"}}},
			{update: "one", pods: []stagedPod{{uid: "a", deleting: true}}, events: stagedEvent("pod.waiting", 0)},
			{update: "one", pods: []stagedPod{{uid: "b"}}},
		},
		refused: "starts try 2",
	},
	{
		name: "a pod that arrives beside a living pod of the try joins it", tries: 1,
		ticks: []stagedTick{
			{pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "a"}, {uid: "b", ordinal: 1}}},
		},
	},
	{
		name: "a rebuild on the version the row runs is a repair", tries: 0,
		ticks: []stagedTick{
			{pods: []stagedPod{{uid: "a", old: true}}},
			{pods: []stagedPod{{uid: "a", old: true, deleting: true}}},
			{pods: []stagedPod{{uid: "b", old: true}}},
		},
	},
	{
		name: "a replacement gang in the spare index is a try of the Instance that claims it", tries: 2,
		ticks: []stagedTick{
			{spare: 1, pods: []stagedPod{{uid: "old", old: true}, {uid: "a", index: 1}, {uid: "b", index: 1, ordinal: 1}}},
			{pods: []stagedPod{{uid: "old", old: true}, {uid: "a", index: 1, deleting: true}, {uid: "b", index: 1, ordinal: 1, deleting: true}}},
			{spare: 1, pods: []stagedPod{{uid: "old", old: true}, {uid: "c", index: 1}, {uid: "d", index: 1, ordinal: 1}}},
		},
		refused: "Instance 0 starts try 2",
	},
	{
		name: "a replacement gang the walk ends in the spare index is rebuilt in the same try", tries: 1, excused: 1,
		ticks: []stagedTick{
			{spare: 1, pods: []stagedPod{{uid: "old", old: true}, {uid: "a", index: 1}, {uid: "b", index: 1, ordinal: 1}}},
			{
				spare: 1, events: stagedEventsUnder("pod.deleted", 1, 0, 1),
				pods: []stagedPod{{uid: "old", old: true}, {uid: "c", index: 1}, {uid: "d", index: 1, ordinal: 1}},
			},
		},
	},
	{
		name: "the count ends once the row runs the version", tries: 2,
		ticks: []stagedTick{
			{pods: []stagedPod{{uid: "a"}}},
			{promoted: true, pods: []stagedPod{{uid: "a"}}},
			{pods: []stagedPod{{uid: "b", old: true}}},
			{pods: []stagedPod{{uid: "b", old: true}, {uid: "c", ordinal: 1}}},
		},
	},
}

// eachEndingEvent is two pictures for every kind of event by which a walk
// ends a pod. On a standing pod of the try, under the row's update, the
// rebuild is the same try. On a pod that is already being deleted the
// event ends nothing, so the next pod set is a new try.
func eachEndingEvent() []stagedPicture {
	kinds := make([]string, 0, len(podEndingEvents))
	for kind := range podEndingEvents {
		kinds = append(kinds, kind)
	}
	sort.Strings(kinds)
	var out []stagedPicture
	for _, kind := range kinds {
		out = append(out,
			stagedPicture{
				name: kind + " on a standing pod of the try leaves the rebuild in the same try", tries: 1, excused: 1,
				ticks: []stagedTick{
					{update: "one", pods: []stagedPod{{uid: "a"}}},
					{update: "one", pods: []stagedPod{{uid: "b"}}, events: stagedEvent(kind, 0)},
				},
			},
			stagedPicture{
				name: kind + " on a pod that is already being deleted ends nothing", tries: 2,
				ticks: []stagedTick{
					{update: "one", pods: []stagedPod{{uid: "a"}}},
					{update: "one", pods: []stagedPod{{uid: "a", deleting: true}}},
					{update: "one", pods: []stagedPod{{uid: "b"}}, events: stagedEvent(kind, 0)},
				},
				refused: "starts try 2",
			})
	}
	return out
}

// TestTheTryCountOnStagedPictures holds the watch to its rules on ticks
// built by hand. A picture that names a refusal is a control: the watch
// must refuse it, and in those words.
func TestTheTryCountOnStagedPictures(t *testing.T) {
	for _, picture := range append(append([]stagedPicture(nil), stagedPictures...), eachEndingEvent()...) {
		t.Run(picture.name, func(t *testing.T) {
			read := readStaged(picture.budget, picture.ticks)
			if got := len(read.openings); got != picture.tries {
				t.Errorf("the watch counts %d tries, the picture has %d: %+v", got, picture.tries, read.openings)
			}
			if got := len(read.excused); got != picture.excused {
				t.Errorf("the watch takes %d rebuild(s) as a try going on, the picture has %d: %+v", got, picture.excused, read.excused)
			}
			past := strings.Join(read.past(), "\n")
			switch {
			case picture.refused == "" && past != "":
				t.Errorf("the watch refuses a picture that keeps the rule:\n%s", past)
			case picture.refused != "" && !strings.Contains(past, picture.refused):
				t.Errorf("the watch does not refuse the picture with %q; it says:\n%s", picture.refused, past)
			}
		})
	}
}

// TestTheTryCountSaysWhatItsExcuseIsWorth reads the replacement that the
// walk ends ten times. The count passes it as one try, and says beside
// that what it would refuse with nothing excused: ten tries past a budget
// of one.
func TestTheTryCountSaysWhatItsExcuseIsWorth(t *testing.T) {
	read := readStaged(0, endedAndRebuilt(10))
	if past := read.past(); len(past) != 0 {
		t.Fatalf("the count refuses the rebuilds it excuses:\n%s", strings.Join(past, "\n"))
	}
	if len(read.excused) != 10 || len(read.unexcused) != 10 || !read.restsOnTheExcuse() {
		t.Fatalf("the count takes %d rebuilds as a try going on and would refuse %d with nothing excused; the picture has ten of each:\n%s",
			len(read.excused), len(read.unexcused), strings.Join(read.unexcused, "\n"))
	}
}

// TestTheRetryBudgetFollowsTheScenarioTickByTick reads the budget off a
// scenario whose timeline edits the retry schedule twice.
func TestTheRetryBudgetFollowsTheScenarioTickByTick(t *testing.T) {
	edit := func(retry *replay.RetrySpec) []replay.TimelineEvent {
		return []replay.TimelineEvent{{ID: "config.changed", Variant: "updateRetry", Args: replay.EventArgs{Config: &replay.ConfigState{UpdateRetry: retry}}}}
	}
	scenario := &replay.Scenario{Timeline: []replay.Tick{
		{Tick: 1},
		{Tick: 2, Events: edit(&replay.RetrySpec{MaxAttempts: 3})},
		{Tick: 3},
		{Tick: 4, Events: edit(nil)},
	}}
	got := retryBudgets(scenario)
	want := []int{retryBudgetUnset, 3, 3, retryBudgetUnset}
	if len(got) != len(want) {
		t.Fatalf("budgets %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("tick %d: budget %d, want %d", i+1, got[i], want[i])
		}
	}
}

// TestTheListOfTriesPastTheBudgetIsRead holds the reader of the list file
// to its form. The lane's own file reads and lists at least one walk. The
// reader refuses a file with no column line, a line of another shape and
// a kind the code does not know. It refuses a walk listed twice and a
// line that gives no reason. Each refusal names the fault.
func TestTheListOfTriesPastTheBudgetIsRead(t *testing.T) {
	listed, err := readTriesPastBudget(triesPastBudgetFile)
	if err != nil || len(listed) == 0 {
		t.Fatalf("the lane's own list reads as %d walk(s): %v", len(listed), err)
	}
	line := func(fields ...string) string { return strings.Join(fields, "\t") + "\n" }
	columns := line(triesPastBudgetColumns...)
	good := line("walk-a", "second-ask", "tick 2: a finding", "a reason")
	refused := []struct{ name, text, says string }{
		{"no column line", good, "names the columns"},
		{"three fields", columns + line("walk-a", "second-ask", "tick 2: a finding"), "3 fields, want 4"},
		{"a kind the code does not know", columns + line("walk-a", "another-kind", "tick 2: a finding", "a reason"), "is no key of triesPastBudgetKinds"},
		{"a walk listed twice", columns + good + good, "walk-a is listed twice"},
		{"a line that gives no reason", columns + line("walk-a", "second-ask", "tick 2: a finding", " "), "names no reason"},
	}
	for _, row := range refused {
		t.Run(row.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "list.tsv")
			if err := os.WriteFile(path, []byte("# a comment\n"+row.text), 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := readTriesPastBudget(path); err == nil || !strings.Contains(err.Error(), row.says) {
				t.Errorf("the reader must refuse the file in words that hold %q, and it says: %v", row.says, err)
			}
		})
	}
}
