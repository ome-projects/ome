package replay_test

import (
	"os"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// roomControlWalk is the walk the controls break. Two gangs of a leader and
// one worker roll under SurgeThenDrain while a taint stands on every node.
// The first replacement gang is created on tick 3, told "no node" on tick 4
// and placed on tick 6, when the taint leaves. It reports Ready on tick 7.
// The second replacement gang is created on tick 11 and reports Ready on
// tick 12 with its placing left unsaid.
const roomControlWalk = "two-gangs-surge-one-at-a-time-under-restart-policy-none-the-replacement-gang-unplaceable-until-the-taint-is-removed"

// roomControl is the control walk parsed afresh, so that a control may
// change its events, and a copy of the room it declares.
func roomControl(t *testing.T) (*replay.Scenario, roomSpec) {
	t.Helper()
	i := slices.IndexFunc(loadScenarios(t), func(tc loaded) bool { return tc.name == roomControlWalk })
	if i < 0 {
		t.Fatalf("the control walk %s is not in the corpus: pick another walk that declares its room", roomControlWalk)
	}
	data, err := os.ReadFile(loadScenarios(t)[i].path)
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse(data, vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	declared, err := roomDeclarations()
	if err != nil {
		t.Fatal(err)
	}
	j := slices.IndexFunc(declared, func(file roomFile) bool { return file.Scenario == roomControlWalk })
	if j < 0 {
		t.Fatalf("the control walk %s declares no room under %s/", roomControlWalk, roomDir)
	}
	room := declared[j].Room
	room.Others = slices.Clone(room.Others)
	return scenario, room
}

// roomGangPods names the leader and the worker of the gang at an index of
// the control walk.
func roomGangPods(index int32) [2]string {
	opts := replay.DefaultOptions()
	return [2]string{
		query.PodName(opts.OwnerName, opts.Component, index, replay.RunnerLeader, 0),
		query.PodName(opts.OwnerName, opts.Component, index, replay.RunnerWorker, 0),
	}
}

// withoutEvents takes every event of one id off one tick.
func withoutEvents(scenario *replay.Scenario, tick int, id string) {
	scenario.Timeline[tick-1].Events = slices.DeleteFunc(scenario.Timeline[tick-1].Events, func(event replay.TimelineEvent) bool {
		return event.ID == id
	})
}

// bothOf is one finding of a class on each pod of a gang, on one tick.
func bothOf(tick, class string, gang [2]string) []string {
	return []string{tick + " " + class + " " + gang[0], tick + " " + class + " " + gang[1]}
}

// roomLie is one way the control walk or its declaration can lie about
// room, and what the count must then refuse: the tick, the class and the
// pod of each finding, in order. first and second are the leader and the
// worker of the first and of the second replacement gang.
type roomLie struct {
	name    string
	tell    func(scenario *replay.Scenario, room *roomSpec)
	refused func(first, second [2]string) []string
}

// roomLies are the lies the count must catch.
var roomLies = []roomLie{
	{
		// A second cause holds all the room from tick 10 until tick 14. The
		// second replacement gang reports Ready on tick 12 all the same.
		name: "a pod Ready with no room",
		tell: func(_ *replay.Scenario, room *roomSpec) {
			room.Others = append(room.Others, roomAll("a second taint on every node", 10, 14))
		},
		refused: func(_, second [2]string) []string { return bothOf("12", roomReadyWithNoRoom, second) },
	},
	{
		// The lane has the four places of the settled pods and no more. The
		// first replacement gang is staged placed on tick 6, and the second
		// reports Ready on tick 12.
		name: "a pod staged placed with no room",
		tell: func(_ *replay.Scenario, room *roomSpec) {
			places := int32(4)
			room.Places = &places
		},
		refused: func(first, second [2]string) []string {
			return append(bothOf("6", roomPlacedWithNoRoom, first), bothOf("12", roomReadyWithNoRoom, second)...)
		},
	},
	{
		// The taint leaves on tick 7, and the walk places the gang on tick 6.
		name: "room given back at a later tick than the walk uses it",
		tell: func(_ *replay.Scenario, room *roomSpec) {
			room.Others[0].Until = 7
		},
		refused: func(first, _ [2]string) []string { return bothOf("6", roomPlacedWithNoRoom, first) },
	},
	{
		// Nothing ever places the first replacement gang. It was told "no
		// node" on tick 4 and reports Ready on tick 7 all the same. The room
		// came back on tick 6, so the gang also stands beside a free place.
		name: "a walk that lets a refused gang report Ready without a place",
		tell: func(scenario *replay.Scenario, _ *roomSpec) {
			withoutEvents(scenario, 6, "pod.scheduled")
		},
		refused: func(first, _ [2]string) []string {
			return append(bothOf("7", roomRunsAfterNoNode, first), bothOf("8", roomWaitsBesideAFreePlace, first)...)
		},
	},
	{
		// Nothing ever tells the first replacement gang "no node". It stands
		// under the taint with no word at the pass after its create, and the
		// walk places it on tick 6 as if it had never waited.
		name: "a waiting gang that is never told no node",
		tell: func(scenario *replay.Scenario, _ *roomSpec) {
			withoutEvents(scenario, 4, "pod.unschedulable")
		},
		refused: func(first, _ [2]string) []string { return bothOf("4", roomNoRoomAndNoWord, first) },
	},
}

// TestTheRoomCountRefusesAWalkThatLies proves that the count of the room
// refuses what it must. The control walk as it stands shows nothing. Each
// lie changes the walk or its declaration in one way, and the count must
// name the tick, the class and the pod of each finding, and nothing else.
// The lane's driver runs every one of these walks without a complaint.
func TestTheRoomCountRefusesAWalkThatLies(t *testing.T) {
	t.Run("the walk as it stands shows nothing", func(t *testing.T) {
		scenario, room := roomControl(t)
		read := readRoom(scenario, room)
		if read.err != nil {
			t.Fatal(read.err)
		}
		if says := read.says(); len(says) > 0 {
			t.Fatalf("the walk is refused as it stands, so it is no control:\n%s", strings.Join(says, "\n"))
		}
		if read.waited == 0 || read.told == 0 || read.placed == 0 || read.unsaid == 0 {
			t.Fatalf("the walk shows %d pod(s) with no room, %d pod-ticks under \"no node\", %d placing(s) and %d of them unsaid: "+
				"pick a walk that shows all four", read.waited, read.told, read.placed, read.unsaid)
		}
	})
	for _, lie := range roomLies {
		t.Run(lie.name, func(t *testing.T) {
			scenario, room := roomControl(t)
			lie.tell(scenario, &room)
			if problems := room.problems(len(scenario.Timeline)); len(problems) > 0 {
				t.Fatalf("the lie is no declaration:\n%s", strings.Join(problems, "\n"))
			}
			read := readRoom(scenario, room)
			if read.err != nil {
				t.Fatalf("the lane's driver refuses the walk, so the count is not what catches it: %v", read.err)
			}
			want := lie.refused(roomGangPods(2), roomGangPods(0))
			if got := read.names(); !slices.Equal(got, want) {
				t.Fatalf("the count must find exactly\n%s\nand it finds:\n%s\nin words:\n%s",
					strings.Join(want, "\n"), strings.Join(got, "\n"), strings.Join(read.says(), "\n"))
			}
			t.Log(strings.Join(read.says(), "\n"))
		})
	}
}

// The staged pictures below hand the count ticks built by hand, so each
// rule is read apart from any recording.

// roomStagedPod is a pod built by hand: Pending, with no node and no word
// of the scheduler, until the changes say otherwise.
func roomStagedPod(name string, changes ...func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: k8stypes.UID("uid-" + name)},
		Status:     corev1.PodStatus{Phase: corev1.PodPending},
	}
	for _, change := range changes {
		change(pod)
	}
	return pod
}

// roomOnNode places the pod by the scheduler's word.
func roomOnNode(pod *corev1.Pod) {
	pod.Spec.NodeName = "node-" + pod.Name
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionTrue})
}

// roomRefused gives the pod the scheduler's word "no node".
func roomRefused(pod *corev1.Pod) {
	pod.Status.Conditions = append(pod.Status.Conditions,
		corev1.PodCondition{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable})
}

// roomReportsReady has the pod report Running and Ready.
func roomReportsReady(pod *corev1.Pod) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
}

// roomSchedulingGate keeps the pod from the scheduler.
func roomSchedulingGate(pod *corev1.Pod) {
	pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
}

// roomBeingDeleted puts a delete in flight on the pod.
func roomBeingDeleted(pod *corev1.Pod) {
	deleted := metav1.NewTime(waitStart)
	pod.DeletionTimestamp = &deleted
}

// roomTerminalPhase ends the pod.
func roomTerminalPhase(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed }

// roomServingGate turns the pod's serving gate on.
func roomServingGate(pod *corev1.Pod) {
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue})
}

// roomShare is an other that takes a number of places. A zero until says
// that it stays to the end.
func roomShare(who string, places int32, from, until int) roomOther {
	return roomOther{Who: who, Takes: intstr.FromInt32(places), From: &from, Until: until}
}

// roomAll is an other that takes all the room.
func roomAll(who string, from, until int) roomOther {
	return roomOther{Who: who, Takes: intstr.FromString(roomTakesAll), From: &from, Until: until}
}

// roomOf is a declaration: the places, zero for no number, and the others.
func roomOf(places int32, others ...roomOther) roomSpec {
	room := roomSpec{Others: others}
	if places > 0 {
		room.Places = &places
	}
	return room
}

// roomWhole is a declaration of that many places whose gangs are placed
// whole.
func roomWhole(places int32) roomSpec {
	room := roomOf(places)
	room.Gang = roomGangWhole
	return room
}

// roomStagedTick is one tick built by hand: the pods of each Instance and
// the pods in the endpoints.
type roomStagedTick struct {
	pods   map[int32][]*corev1.Pod
	routed []string
}

// roomTickOf is a tick whose pods all belong to Instance 0.
func roomTickOf(pods ...*corev1.Pod) roomStagedTick {
	return roomStagedTick{pods: map[int32][]*corev1.Pod{0: pods}}
}

// roomGangs is a tick with a settled pod as Instance 0 and a gang of a
// leader and a worker as Instance 1.
func roomGangs(settled, leader, worker *corev1.Pod) roomStagedTick {
	return roomStagedTick{pods: map[int32][]*corev1.Pod{0: {settled}, 1: {leader, worker}}}
}

// readStagedRoom runs the count over staged ticks.
func readStagedRoom(room roomSpec, ticks []roomStagedTick) roomRead {
	watch := newRoomWatch(&replay.Scenario{}, room)
	for i, tick := range ticks {
		routed := map[string]string{}
		for _, name := range tick.routed {
			routed[name] = "a-service"
		}
		watch.observe(replay.TickView{Tick: i + 1, Pods: tick.pods, Routed: routed})
	}
	return watch.finish()
}

// roomPicture is one rule of the count as a picture: the declared room, the
// ticks, and the findings the count must make, each as tick, class and
// subject.
type roomPicture struct {
	name    string
	room    roomSpec
	ticks   []roomStagedTick
	refused []string
}

// roomCast are the pods the pictures share. Pods a and b are settled on
// their nodes. Pod c is the new pod: with no word of the scheduler, told
// "no node", or placed. The leader and the worker are a gang told "no node".
type roomCast struct {
	a, b                    *corev1.Pod
	waiting, refused, onto  *corev1.Pod
	leader, worker, leaving *corev1.Pod
}

func newRoomCast() roomCast {
	return roomCast{
		a:       roomStagedPod("a", roomOnNode, roomReportsReady),
		b:       roomStagedPod("b", roomOnNode, roomReportsReady),
		waiting: roomStagedPod("c"),
		refused: roomStagedPod("c", roomRefused),
		onto:    roomStagedPod("c", roomOnNode),
		leader:  roomStagedPod("leader", roomRefused),
		worker:  roomStagedPod("worker", roomRefused),
		leaving: roomStagedPod("b", roomOnNode, roomReportsReady, roomBeingDeleted),
	}
}

// roomPicturesOfPlaces are the rules of a declared number of places.
func roomPicturesOfPlaces(c roomCast) []roomPicture {
	settled := roomTickOf(c.a, c.b)
	competitor := "a competing pod"
	return []roomPicture{
		{name: "two pods on two places are held and nothing is refused", room: roomOf(2), ticks: []roomStagedTick{settled, settled}},
		{
			name: "a third pod staged placed on two places is refused on that tick",
			room: roomOf(2), ticks: []roomStagedTick{settled, roomTickOf(c.a, c.b, c.onto)},
			refused: []string{"2 " + roomPlacedWithNoRoom + " c"},
		},
		{
			name: "a third pod that reports Ready with no word of the scheduler is refused on that tick",
			room: roomOf(2), ticks: []roomStagedTick{settled, roomTickOf(c.a, c.b, roomStagedPod("c", roomReportsReady))},
			refused: []string{"2 " + roomReadyWithNoRoom + " c"},
		},
		{
			name:  "a pod waits while an other holds the last place, is told no node, and is placed on the tick the other leaves",
			room:  roomOf(3, roomShare(competitor, 1, 1, 4)),
			ticks: []roomStagedTick{settled, roomTickOf(c.a, c.b, c.waiting), roomTickOf(c.a, c.b, c.refused), roomTickOf(c.a, c.b, c.onto)},
		},
		{
			name: "the same pod placed one tick before the other leaves is refused on that tick",
			room: roomOf(3, roomShare(competitor, 1, 1, 5)),
			ticks: []roomStagedTick{
				settled, roomTickOf(c.a, c.b, c.waiting), roomTickOf(c.a, c.b, c.refused), roomTickOf(c.a, c.b, c.onto), roomTickOf(c.a, c.b, c.onto),
			},
			refused: []string{"4 " + roomPlacedWithNoRoom + " c"},
		},
		{
			name:    "an other that arrives where no place is free is refused on that tick",
			room:    roomOf(2, roomShare(competitor, 1, 2, 0)),
			ticks:   []roomStagedTick{settled, settled},
			refused: []string{"2 " + roomOthersTakeHeldRoom + " the others"},
		},
		{
			name:    "a number of places that is never used up holds nothing",
			room:    roomOf(10),
			ticks:   []roomStagedTick{settled, settled},
			refused: []string{"1 " + roomHoldsNothing + " the walk"},
		},
		{
			name:    "a pod being deleted holds its place until it is gone",
			room:    roomOf(2),
			ticks:   []roomStagedTick{settled, roomTickOf(c.a, c.leaving, c.onto)},
			refused: []string{"2 " + roomPlacedWithNoRoom + " c"},
		},
		{
			name:  "the new pod placed once the deleted pod is gone is held",
			room:  roomOf(2),
			ticks: []roomStagedTick{settled, roomTickOf(c.a, c.leaving, c.refused), roomTickOf(c.a, c.onto)},
		},
		{
			name:  "a pod in a terminal phase holds no place",
			room:  roomOf(2),
			ticks: []roomStagedTick{settled, roomTickOf(c.a, roomStagedPod("b", roomOnNode, roomTerminalPhase), c.onto)},
		},
	}
}

// roomPicturesOfWords are the rules of the scheduler's word and of an other
// that takes all the room.
func roomPicturesOfWords(c roomCast) []roomPicture {
	settled := roomTickOf(c.a, c.b)
	taint := "a taint on every node"
	beside := roomTickOf(c.a, c.b, roomStagedPod("d"))
	gated := roomTickOf(c.a, c.b, roomStagedPod("d", roomSchedulingGate))
	return []roomPicture{
		{
			name:    "a pod told no node that reports Ready is refused on that tick",
			room:    roomOf(3, roomShare("a competing pod", 1, 1, 0)),
			ticks:   []roomStagedTick{settled, roomTickOf(c.a, c.b, c.refused), roomTickOf(c.a, c.b, roomStagedPod("c", roomRefused, roomReportsReady))},
			refused: []string{"3 " + roomRunsAfterNoNode + " c"},
		},
		{
			name:    "a pod with no room and no word of the scheduler is refused on its second tick",
			room:    roomOf(2),
			ticks:   []roomStagedTick{settled, roomTickOf(c.a, c.b, c.waiting), roomTickOf(c.a, c.b, c.waiting)},
			refused: []string{"3 " + roomNoRoomAndNoWord + " c"},
		},
		{
			name:    "a tick with room between two ticks with none does not clear the count of ticks with no word",
			room:    roomOf(0, roomAll(taint, 1, 3), roomAll(taint, 4, 0)),
			ticks:   []roomStagedTick{roomTickOf(c.a), roomTickOf(c.a, c.waiting), roomTickOf(c.a, c.waiting), roomTickOf(c.a, c.waiting)},
			refused: []string{"4 " + roomNoRoomAndNoWord + " c"},
		},
		{
			name:    "a tick with no room between ticks beside a free place does not clear the count of those ticks",
			room:    roomOf(0, roomAll(taint, 3, 4)),
			ticks:   []roomStagedTick{roomTickOf(c.a), roomTickOf(c.a, c.waiting), roomTickOf(c.a, c.refused), roomTickOf(c.a, c.refused), roomTickOf(c.a, c.refused)},
			refused: []string{"5 " + roomWaitsBesideAFreePlace + " c"},
		},
		{
			name:    "a pod beside a free place is refused on its third tick",
			room:    roomOf(3),
			ticks:   []roomStagedTick{roomTickOf(c.a, c.b, c.onto), beside, beside, beside},
			refused: []string{"4 " + roomWaitsBesideAFreePlace + " d"},
		},
		{
			name:  "a scheduling gate is a reason to wait beside a free place",
			room:  roomOf(3),
			ticks: []roomStagedTick{roomTickOf(c.a, c.b, c.onto), gated, gated, gated},
		},
		{
			name:    "an other that takes all the room while no pod waits holds nothing",
			room:    roomOf(0, roomAll(taint, 1, 0)),
			ticks:   []roomStagedTick{settled, settled},
			refused: []string{"1 " + roomHoldsNothing + " the walk"},
		},
		{
			name:    "while an other takes all the room, a pod that leaves frees nothing",
			room:    roomOf(0, roomAll(taint, 1, 0)),
			ticks:   []roomStagedTick{settled, roomTickOf(c.a, c.refused), roomTickOf(c.a, c.onto)},
			refused: []string{"3 " + roomPlacedWithNoRoom + " c"},
		},
		{
			name:  "a pod placed on the tick an other arrives was placed before it",
			room:  roomOf(0, roomAll(taint, 2, 0)),
			ticks: []roomStagedTick{roomTickOf(c.a), roomTickOf(c.a, c.onto), roomTickOf(c.a, c.onto, roomStagedPod("d", roomRefused))},
		},
		{
			name:  "a pod placed on the tick an other leaves takes the room it frees",
			room:  roomOf(0, roomAll(taint, 1, 3)),
			ticks: []roomStagedTick{roomTickOf(c.a), roomTickOf(c.a, c.refused), roomTickOf(c.a, c.onto)},
		},
		{
			name:    "a pod with no place that stands in the endpoints is refused on that tick",
			room:    roomOf(0, roomAll(taint, 1, 0)),
			ticks:   []roomStagedTick{roomTickOf(c.a), {pods: map[int32][]*corev1.Pod{0: {c.a, c.waiting}}, routed: []string{"c"}}},
			refused: []string{"2 " + roomServesWithNoPlace + " c"},
		},
		{
			name:    "a pod told no node that keeps a serving gate is refused on that tick",
			room:    roomOf(0, roomAll(taint, 1, 0)),
			ticks:   []roomStagedTick{roomTickOf(c.a), roomTickOf(c.a, roomStagedPod("c", roomRefused, roomServingGate))},
			refused: []string{"2 " + roomRunsAfterNoNode + " c"},
		},
	}
}

// roomPicturesOfGangs are the rules that differ between a scheduler that
// places a gang whole and one that places pods one by one. The lane has two
// places. One settled pod holds the first, and a gang of two waits.
func roomPicturesOfGangs(c roomCast) []roomPicture {
	full := roomTickOf(c.a, c.b)
	waits := roomGangs(c.a, c.leader, c.worker)
	leaderPlaced := roomGangs(c.a, roomStagedPod("leader", roomOnNode), c.worker)
	return []roomPicture{
		{
			name: "placed whole, a gang of two beside one free place has no room and waits under its word",
			room: roomWhole(2), ticks: []roomStagedTick{full, waits, waits, waits},
		},
		{
			name: "placed one by one, the same gang stands beside a free place and is refused on its third tick",
			room: roomOf(2), ticks: []roomStagedTick{full, waits, waits, waits},
			refused: []string{"4 " + roomWaitsBesideAFreePlace + " leader", "4 " + roomWaitsBesideAFreePlace + " worker"},
		},
		{
			name: "placed whole, a leader that takes the one free place while its worker has no room is refused",
			room: roomWhole(2), ticks: []roomStagedTick{waits, leaderPlaced},
			refused: []string{"2 " + roomGangPlacedInPart + " Instance 1"},
		},
		{
			name: "placed one by one, the same leader takes the free place and its worker waits under its word",
			room: roomOf(2), ticks: []roomStagedTick{waits, leaderPlaced},
		},
	}
}

// roomPicturesOfAGangThatHears are the rules of a gang whose pods hear "no
// node" one after another. The lane has one place, and a settled pod holds
// it. A gang of two is created with no room.
func roomPicturesOfAGangThatHears(c roomCast) []roomPicture {
	created := roomGangs(c.a, roomStagedPod("leader"), roomStagedPod("worker"))
	workerHears := roomGangs(c.a, roomStagedPod("leader"), c.worker)
	bothHeard := roomGangs(c.a, c.leader, c.worker)
	beside := func(other *corev1.Pod) roomStagedTick {
		return roomStagedTick{pods: map[int32][]*corev1.Pod{0: {c.a}, 1: {roomStagedPod("leader")}, 2: {other}}}
	}
	return []roomPicture{
		{
			name: "the worker hears a tick before its leader, and that tick is not charged to the leader",
			room: roomOf(1), ticks: []roomStagedTick{created, workerHears, bothHeard},
		},
		{
			name: "a leader with no word on the tick after its worker heard is refused",
			room: roomOf(1), ticks: []roomStagedTick{created, workerHears, workerHears},
			refused: []string{"3 " + roomNoRoomAndNoWord + " leader"},
		},
		{
			name: "a pod of another gang that hears does not answer for this gang",
			room: roomOf(1), ticks: []roomStagedTick{beside(roomStagedPod("d")), beside(roomStagedPod("d", roomRefused))},
			refused: []string{"2 " + roomNoRoomAndNoWord + " leader"},
		},
	}
}

// TestTheRoomCountOnStagedPictures holds the count to its rules on ticks
// built by hand. A picture that names a finding is a control: the count
// must make it, on that tick, in that class and of that subject.
func TestTheRoomCountOnStagedPictures(t *testing.T) {
	cast := newRoomCast()
	pictures := slices.Concat(roomPicturesOfPlaces(cast), roomPicturesOfWords(cast), roomPicturesOfGangs(cast), roomPicturesOfAGangThatHears(cast))
	for _, picture := range pictures {
		t.Run(picture.name, func(t *testing.T) {
			if problems := picture.room.problems(len(picture.ticks)); len(problems) > 0 {
				t.Fatalf("the picture's room is no declaration:\n%s", strings.Join(problems, "\n"))
			}
			read := readStagedRoom(picture.room, picture.ticks)
			if got := read.names(); !slices.Equal(got, picture.refused) {
				t.Errorf("the count must find exactly\n%s\nand it finds:\n%s\nin words:\n%s",
					strings.Join(picture.refused, "\n"), strings.Join(got, "\n"), strings.Join(read.says(), "\n"))
			}
		})
	}
}

// TestARoomDeclarationWithAMistakeIsRefused holds the reading of a
// declaration: each mistake is named before any tick is read.
func TestARoomDeclarationWithAMistakeIsRefused(t *testing.T) {
	taint := "a taint on every node"
	unsaid := roomAll(taint, 1, 0)
	unsaid.From = nil
	first := 1
	mistakes := []struct {
		name string
		room roomSpec
		says string
	}{
		{"neither places nor an other", roomSpec{}, "declares no room"},
		{"no place at all", roomSpec{Places: new(int32)}, "at least one place"},
		{"an unknown way to place a gang", roomSpec{Places: roomOf(2).Places, Gang: "half"}, "gang is"},
		{"an other with no name", roomOf(2, roomShare(" ", 1, 1, 0)), "does not say who"},
		{"a share that is no number and not all", roomOf(2, roomOther{Who: "a pod", Takes: intstr.FromString("most"), From: &first}), "write a number of places"},
		{"a share of no place", roomOf(2, roomShare("a pod", 0, 1, 0)), "takes at least one"},
		{"a number of places taken from no number", roomOf(0, roomShare("a pod", 1, 1, 0)), "names no places"},
		{"an other with no first tick", roomOf(0, unsaid), "does not say from which tick"},
		{"an other that arrives after the walk", roomOf(0, roomAll(taint, 9, 0)), "the walk has ticks 1 to 4"},
		{"an other that leaves before it arrives", roomOf(0, roomAll(taint, 3, 2)), "leaves on tick 2"},
	}
	for _, mistake := range mistakes {
		t.Run(mistake.name, func(t *testing.T) {
			problems := mistake.room.problems(4)
			if len(problems) != 1 || !strings.Contains(problems[0], mistake.says) {
				t.Fatalf("the reading must name one problem that says %q, and it names:\n%s", mistake.says, strings.Join(problems, "\n"))
			}
		})
	}
}
