package replay_test

import (
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A walk about scheduling room declares its room, and this file counts the
// room again from the pods on every tick.
//
// The story. Two gangs of a leader and one worker serve version 1 on a
// cluster whose spare CPU is taken, and the user pushes version 2. A new pod
// can be placed only where an old pod left. A walk of this lane holds no
// cluster. It says by hand what the scheduler told each pod: "no node" on one
// tick (pod.unschedulable) and "placed" on a later one (pod.scheduled). A
// word written by hand can be wrong. The lane lets a pod report Ready whose
// last word was "no node", so a walk can pass while it shows a roll that no
// cluster would allow.
//
// The declaration. A walk whose story is "there is no room for the new pod"
// has a file room/<walk>.yaml in this directory. It says how many pods the
// lane can hold at once (places), and who else takes room, how much, and on
// which ticks (others). README.md in this directory gives the form.
//
// The count, read after every tick's events and pass:
//
//   - A pod of the service holds a place from the tick it carries a node
//     until it is gone. A pod being deleted still holds its place. A pod in a
//     terminal phase holds none.
//   - The lane lets a walk leave a placing unsaid. A pod with no word of the
//     scheduler that reports Running or Ready is therefore taken as placed on
//     that tick, and it needs a free place like any other.
//   - An other holds its share from the tick `from` up to the tick before
//     `until`. Within one tick the order is fixed: the others that leave go
//     first, then the tick's pods are placed, then the others that arrive
//     come. An other that takes "all" leaves no place free, whatever the
//     service gives up meanwhile.
//
// What the count refuses is listed beside the class names below.

// roomDir holds one declaration per walk: room/<walk>.yaml.
const roomDir = "room"

// roomTakesAll is the share of an other that leaves no place free.
const roomTakesAll = "all"

// roomGangWhole is the word for a scheduler that places a gang whole or not
// at all.
const roomGangWhole = "whole"

// How far the scheduler's word may trail the room, in ticks. A walk can
// stage a word no earlier than the tick after the pass that created the pod,
// and a cluster's scheduler answers within a second. So a pod may stand with
// no room and no word on one tick, whatever time the walk's clock puts
// before the next. A scheduler answers the pods of one gang one after
// another, and a walk may give each answer its own tick. So a tick on which
// another pod of the same Instance first hears "no node" is not charged to
// a pod still to hear. A walk may leave a placing unsaid until the pod runs,
// so a pod may stand beside a free place on two ticks. Both counts run over
// the pod's whole life: room that opens or closes in between clears neither.
const (
	roomWordWithin  = 1
	roomPlaceWithin = 2
)

// The classes of finding, each with what the count saw.
const (
	// A pod is staged placed on a tick with no free place for it.
	roomPlacedWithNoRoom = "placed-with-no-room"
	// A pod with no word of the scheduler reports Running or Ready on a
	// tick with no free place for it.
	roomReadyWithNoRoom = "ready-with-no-room"
	// A pod whose last word is "no node" reports Running or Ready, keeps
	// its serving gate or stands in the endpoints.
	roomRunsAfterNoNode = "runs-after-no-node"
	// A pod with no place and no word of the scheduler keeps a serving gate
	// or stands in the endpoints.
	roomServesWithNoPlace = "serves-with-no-place"
	// A pod has no place and no room on more ticks than the word may trail,
	// and the walk stages no "no node" on it.
	roomNoRoomAndNoWord = "no-room-and-no-word"
	// A pod stands without a place beside a free one on more ticks than a
	// placing may trail, with no scheduling gate on it.
	roomWaitsBesideAFreePlace = "waits-beside-a-free-place"
	// The declaration lets an other take a place that a pod holds, or starts
	// the walk with more pods than places.
	roomOthersTakeHeldRoom = "others-take-room-that-is-not-free"
	// Some members of a gang take places while the rest have no room, and
	// the declaration says a gang is placed whole.
	roomGangPlacedInPart = "gang-placed-in-part"
	// On no tick does the declared room keep a pod waiting, and on none is
	// a declared number of places used up, so the declaration holds nothing.
	roomHoldsNothing = "room-holds-nothing"
)

// roomFile is one declaration file.
type roomFile struct {
	// Scenario names the walk. It is the file's name.
	Scenario string   `json:"scenario"`
	Room     roomSpec `json:"room"`
}

// roomSpec is the room a walk declares.
type roomSpec struct {
	// Places is how many pods the lane can hold at once: the service's pods
	// and the others' shares together. One place holds one pod. A walk whose
	// case leaves the cluster's spare room alone names no number, and then
	// only an other that takes "all" leaves a pod without room.
	Places *int32 `json:"places,omitempty"`
	// Gang is "whole" when the scheduler places a gang whole or not at all.
	// Left out, pods are placed one by one.
	Gang string `json:"gang,omitempty"`
	// Others are the things that are not the service and take room.
	Others []roomOther `json:"others,omitempty"`
}

// roomOther is something that is not the service and holds room for a while.
type roomOther struct {
	// Who says what it is, in words.
	Who string `json:"who"`
	// Takes is its share: a number of places, or "all".
	Takes intstr.IntOrString `json:"takes"`
	// From is the tick it arrives on, after the pods that tick places. Zero
	// says that it stands when the walk starts.
	From *int `json:"from"`
	// Until is the tick it leaves on, before the pods that tick places.
	// Left out, it stays to the end of the walk.
	Until int `json:"until,omitempty"`
}

func (o roomOther) all() bool { return o.Takes.Type == intstr.String }

// stands reports whether the other holds its share at the end of the tick.
func (o roomOther) stands(tick int) bool {
	return o.From != nil && tick >= *o.From && (o.Until == 0 || tick < o.Until)
}

// arrives reports whether the tick is the one the other arrives on.
func (o roomOther) arrives(tick int) bool { return o.From != nil && tick == *o.From }

// span says in words when the other holds its share.
func (o roomOther) span() string {
	from := 0
	if o.From != nil {
		from = *o.From
	}
	if o.Until == 0 {
		return fmt.Sprintf("from tick %d to the end of the walk", from)
	}
	return fmt.Sprintf("from tick %d until tick %d", from, o.Until)
}

// problems says what is wrong with one other of a walk of that many ticks.
// numbered reports whether the declaration names a number of places.
func (o roomOther) problems(at string, ticks int, numbered bool) []string {
	var out []string
	if strings.TrimSpace(o.Who) == "" {
		out = append(out, at+" does not say who takes the room")
	}
	switch {
	case o.all() && o.Takes.StrVal != roomTakesAll:
		out = append(out, fmt.Sprintf("%s takes %q: write a number of places or %q", at, o.Takes.StrVal, roomTakesAll))
	case !o.all() && o.Takes.IntVal < 1:
		out = append(out, fmt.Sprintf("%s takes %d place(s): an other takes at least one", at, o.Takes.IntVal))
	case !o.all() && !numbered:
		out = append(out, at+" takes a number of places and the declaration names no places to take them from")
	}
	if o.From == nil {
		return append(out, at+" does not say from which tick it holds its share: write the tick, or 0 when it stands as the walk starts")
	}
	if *o.From < 0 || *o.From > ticks {
		out = append(out, fmt.Sprintf("%s arrives on tick %d, and the walk has ticks 1 to %d", at, *o.From, ticks))
	}
	if o.Until != 0 && (o.Until <= max(*o.From, 1) || o.Until > ticks) {
		out = append(out, fmt.Sprintf("%s leaves on tick %d: it must hold its share on a tick first and leave by tick %d, or stay to the end", at, o.Until, ticks))
	}
	return out
}

// problems says what is wrong with a declaration of a walk of that many
// ticks, before any tick is read.
func (r roomSpec) problems(ticks int) []string {
	var out []string
	if r.Places == nil && len(r.Others) == 0 {
		out = append(out, "it names neither places nor an other, so it declares no room")
	}
	if r.Places != nil && *r.Places < 1 {
		out = append(out, fmt.Sprintf("places is %d, and a lane has at least one place", *r.Places))
	}
	if r.Gang != "" && r.Gang != roomGangWhole {
		out = append(out, fmt.Sprintf("gang is %q: write %q, or leave it out when pods are placed one by one", r.Gang, roomGangWhole))
	}
	for i, other := range r.Others {
		out = append(out, other.problems(fmt.Sprintf("others[%d]", i), ticks, r.Places != nil)...)
	}
	return out
}

// roomDeclarations reads every declaration under room/, in walk order.
func roomDeclarations() ([]roomFile, error) {
	paths, err := filepath.Glob(filepath.Join(roomDir, "*.yaml"))
	if err != nil {
		return nil, fmt.Errorf("glob %s: %w", roomDir, err)
	}
	slices.Sort(paths)
	out := make([]roomFile, 0, len(paths))
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		var file roomFile
		if err := yaml.UnmarshalStrict(data, &file); err != nil {
			return nil, fmt.Errorf("%s: %w", path, err)
		}
		if base := strings.TrimSuffix(filepath.Base(path), ".yaml"); base != file.Scenario {
			return nil, fmt.Errorf("%s: declares the room of %q; the file name is the walk's name", path, file.Scenario)
		}
		out = append(out, file)
	}
	return out, nil
}

// roomPod is what the count reads of one pod on one tick.
type roomPod struct {
	// key is the pod's name and UID: a pod built again under its old name
	// is another pod.
	key, name string
	instance  int32
	// node is the node the pod carries, empty when it carries none.
	node string
	// refused: the scheduler's last word on the pod is "no node".
	refused bool
	// gated: a scheduling gate keeps the pod from the scheduler.
	gated bool
	// runs: the pod reports Running or Ready.
	runs bool
	// serves: the pod's serving gate is on. routed: it is in the endpoints.
	serves, routed bool
	// leaving: a delete is in flight. ended: the pod is in a terminal phase.
	leaving, ended bool
}

func roomPodOf(instance int32, pod *corev1.Pod, routed map[string]string) roomPod {
	p := roomPod{
		key:      pod.Name + "/" + string(pod.UID),
		name:     pod.Name,
		instance: instance,
		node:     pod.Spec.NodeName,
		gated:    len(pod.Spec.SchedulingGates) > 0,
		runs:     pod.Status.Phase == corev1.PodRunning || podreadiness.IsPodReady(pod),
		serves:   podreadiness.IsServing(pod),
		routed:   routed[pod.Name] != "",
		leaving:  pod.DeletionTimestamp != nil,
		ended:    pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed,
	}
	for _, cond := range pod.Status.Conditions {
		if cond.Type != corev1.PodScheduled || cond.Status != corev1.ConditionFalse {
			continue
		}
		switch cond.Reason {
		case corev1.PodReasonUnschedulable:
			p.refused = true
		case corev1.PodReasonSchedulingGated:
			p.gated = true
		}
	}
	return p
}

// holds reports a pod on a place: it carries a node, or the walk left its
// placing unsaid and it runs.
func (p roomPod) holds() bool {
	return !p.ended && (p.node != "" || (p.runs && !p.refused && !p.gated))
}

// waits reports a pod the scheduler still has to place.
func (p roomPod) waits() bool {
	return !p.holds() && !p.ended && !p.leaving && !p.gated
}

// took says how the pod came to its place, as a class and in words.
func (p roomPod) took() (class, words string) {
	if p.node != "" {
		return roomPlacedWithNoRoom, "is staged placed on " + p.node
	}
	return roomReadyWithNoRoom, "reports Running or Ready with no word of the scheduler, which this lane takes as placed"
}

// shows lists what a pod without a place shows that only a placed pod can.
func (p roomPod) shows() string {
	var parts []string
	if p.runs {
		parts = append(parts, "reports Running or Ready")
	}
	if p.serves {
		parts = append(parts, "keeps its serving gate")
	}
	if p.routed {
		parts = append(parts, "stands in the endpoints")
	}
	return strings.Join(parts, ", ")
}

// roomFinding is one thing the count refuses, on the tick it first shows.
// subject is the pod, or what else the finding is about.
type roomFinding struct {
	tick           int
	class, subject string
	says           string
}

func (f roomFinding) String() string {
	return fmt.Sprintf("tick %d: %s: %s", f.tick, f.class, f.says)
}

// roomRead is what the count read off one walk.
type roomRead struct {
	found []roomFinding
	// ticks are the ticks read, and full those on which the declared room
	// held the walk: its number of places was used up, or a pod waited with
	// no room.
	ticks, full int
	// most is the most places held on one tick, on tick mostTick.
	most     int32
	mostTick int
	// placed counts the pods that took a place during the walk, and unsaid
	// those of them the walk staged no placing for. waited counts the pods
	// that stood with no room on some tick, and told the ticks such a pod
	// carried the word "no node".
	placed, unsaid, waited, told int
	// longestWithoutWord is the most ticks one pod stood with no room and no
	// word. longestBesideRoom is the most one pod stood beside a free place.
	longestWithoutWord, longestBesideRoom int
	err                                   error
}

// says are the findings as sentences, in the order the count made them.
func (r roomRead) says() []string {
	out := make([]string, 0, len(r.found))
	for _, finding := range r.found {
		out = append(out, finding.String())
	}
	return out
}

// names are the findings as tick, class and subject, in the same order.
func (r roomRead) names() []string {
	out := make([]string, 0, len(r.found))
	for _, finding := range r.found {
		out = append(out, fmt.Sprintf("%d %s %s", finding.tick, finding.class, finding.subject))
	}
	return out
}

// roomTick is one tick as the count reads it, before any rule.
type roomTick struct {
	tick int
	pods []roomPod
	// newly are the pods that took a place on this tick.
	newly []roomPod
	// shares are the places the others hold by number, and arrived those of
	// them that arrived on this tick. takesAll is the other that leaves no
	// place free.
	shares, arrived int32
	takesAll        *roomOther
	// held are the places the service's pods hold. numbered reports a
	// declared number of places, free the places left of it and over how
	// far the tick stands above it.
	held, free, over int32
	numbered         bool
	// count says the tick's numbers in words, and noRoom why a waiting pod
	// has no room.
	count, noRoom string
	// waiting counts the pods of each Instance that wait for a place.
	waiting map[int32]int32
}

// hasRoom reports whether that many waiting pods fit on this tick.
func (t *roomTick) hasRoom(need int32) bool {
	return t.takesAll == nil && (!t.numbered || t.free >= need)
}

// roomWatch counts the room of one walk, tick by tick.
type roomWatch struct {
	room roomSpec
	// wordWithin and placeWithin are the ticks the scheduler's word may
	// trail the room.
	wordWithin, placeWithin int
	// seeded names the pods the walk starts with on a place.
	seeded map[string]bool
	// before is each pod as the tick before showed it. It is nil before the
	// first tick.
	before map[string]roomPod
	// withoutWord and besideRoom count, per pod, every tick it has stood with
	// no room and no word, and every tick it has stood beside a free place.
	withoutWord, besideRoom map[string]int
	// waited are the pods seen with no room, and said the findings made.
	waited, said map[string]bool
	// overBy is how far the tick before stood over the places.
	overBy int32
	read   roomRead
}

func newRoomWatch(scenario *replay.Scenario, room roomSpec) *roomWatch {
	w := &roomWatch{
		room: room, wordWithin: roomWordWithin, placeWithin: roomPlaceWithin,
		seeded: map[string]bool{}, withoutWord: map[string]int{}, besideRoom: map[string]int{},
		waited: map[string]bool{}, said: map[string]bool{},
	}
	opts := replay.DefaultOptions()
	for _, seed := range scenario.Initial.Pods {
		ended := seed.Phase == string(corev1.PodSucceeded) || seed.Phase == string(corev1.PodFailed)
		if ended || (seed.Node == "" && !seed.Ready && !seed.ContainersReady && seed.Phase != string(corev1.PodRunning)) {
			continue
		}
		runner := seed.Runner
		if runner == "" {
			runner = replay.DefaultRunner
		}
		w.seeded[query.PodName(opts.OwnerName, opts.Component, seed.Index, runner, seed.Ordinal)] = true
	}
	return w
}

// find notes a finding once per class and key.
func (w *roomWatch) find(tick int, class, key, subject, says string) {
	if w.said[class+" "+key] {
		return
	}
	w.said[class+" "+key] = true
	w.read.found = append(w.read.found, roomFinding{tick: tick, class: class, subject: subject, says: says})
}

// heldBefore reports whether the pod stood on a place before this tick.
func (w *roomWatch) heldBefore(p roomPod) bool {
	if w.before == nil {
		return w.seeded[p.name]
	}
	before, seen := w.before[p.key]
	return seen && before.holds()
}

// readOthers works out the others' shares on the tick.
func (w *roomWatch) readOthers(t *roomTick) {
	for i := range w.room.Others {
		other := &w.room.Others[i]
		switch {
		case !other.stands(t.tick):
		case other.all():
			// An other that arrived on this tick came after the tick's
			// placings, so one that stood before is the one that refuses
			// them.
			if t.takesAll == nil || t.takesAll.arrives(t.tick) {
				t.takesAll = other
			}
		default:
			t.shares += other.Takes.IntVal
			if other.arrives(t.tick) {
				t.arrived += other.Takes.IntVal
			}
		}
	}
}

// readTick works out the tick's pods, places and others.
func (w *roomWatch) readTick(view replay.TickView) *roomTick {
	t := &roomTick{tick: view.Tick, numbered: w.room.Places != nil, waiting: map[int32]int32{}}
	for _, instance := range slices.Sorted(maps.Keys(view.Pods)) {
		for _, pod := range view.Pods[instance] {
			t.pods = append(t.pods, roomPodOf(instance, pod, view.Routed))
		}
	}
	slices.SortFunc(t.pods, func(a, b roomPod) int { return strings.Compare(a.key, b.key) })
	w.readOthers(t)
	for _, p := range t.pods {
		switch {
		case p.waits():
			t.waiting[p.instance]++
		case p.holds():
			t.held++
			if !w.heldBefore(p) {
				t.newly = append(t.newly, p)
			}
		}
	}
	taken := t.shares + t.held
	if taken > w.read.most {
		w.read.most, w.read.mostTick = taken, t.tick
	}
	t.count = fmt.Sprintf("the others hold %d place(s) and the service's pods %d", t.shares, t.held)
	if t.numbered {
		t.free = *w.room.Places - taken
		t.over = max(-t.free, 0)
		t.count += fmt.Sprintf(", and the lane has %d", *w.room.Places)
	}
	t.noRoom = t.count
	if t.takesAll != nil {
		t.noRoom = fmt.Sprintf("%s holds all the room, %s", t.takesAll.Who, t.takesAll.span())
	}
	return t
}

// holdPlacings holds each pod that took a place on this tick to a free
// place. The others that arrived on this tick came after it.
func (w *roomWatch) holdPlacings(t *roomTick) {
	w.read.placed += len(t.newly)
	arrivalAlone := t.arrived > 0 && t.over <= t.arrived
	for _, p := range t.newly {
		class, how := p.took()
		if p.node == "" {
			w.read.unsaid++
		}
		switch {
		case t.takesAll != nil && !t.takesAll.arrives(t.tick):
			w.find(t.tick, class, p.key, p.name, fmt.Sprintf("pod %s %s while %s", p.name, how, t.noRoom))
		case t.over > 0 && !arrivalAlone:
			w.find(t.tick, class, p.key, p.name, fmt.Sprintf("pod %s %s and no place is free for it: %s", p.name, how, t.count))
		}
	}
	switch {
	case t.over > w.overBy && arrivalAlone:
		w.find(t.tick, roomOthersTakeHeldRoom, fmt.Sprint(t.tick), "the others",
			fmt.Sprintf("the others that arrive on this tick take %d place(s) and %d are free: %s", t.arrived, t.arrived-t.over, t.count))
	case t.over > w.overBy && len(t.newly) == 0:
		w.find(t.tick, roomOthersTakeHeldRoom, fmt.Sprint(t.tick), "the walk",
			fmt.Sprintf("the lane holds %d more than it has and no pod took a place on this tick: %s", t.over, t.count))
	}
	w.overBy = t.over
}

// holdUnplaced holds each pod without a place to showing nothing that only
// a placed pod can.
func (w *roomWatch) holdUnplaced(t *roomTick) {
	for _, p := range t.pods {
		if p.holds() || p.ended || p.shows() == "" {
			continue
		}
		if p.refused {
			w.find(t.tick, roomRunsAfterNoNode, p.key, p.name, fmt.Sprintf("pod %s %s while the scheduler's last word on it is \"no node\"", p.name, p.shows()))
			continue
		}
		w.find(t.tick, roomServesWithNoPlace, p.key, p.name, fmt.Sprintf("pod %s %s and has no place", p.name, p.shows()))
	}
}

// besideAFreePlace counts a tick a waiting pod stood beside a free place.
func (w *roomWatch) besideAFreePlace(t *roomTick, p roomPod) {
	w.besideRoom[p.key]++
	w.read.longestBesideRoom = max(w.read.longestBesideRoom, w.besideRoom[p.key])
	if w.besideRoom[p.key] > w.placeWithin {
		w.find(t.tick, roomWaitsBesideAFreePlace, p.key, p.name,
			fmt.Sprintf("pod %s has stood without a place on %d ticks while a place was free for it, and no scheduling gate holds it: %s", p.name, w.besideRoom[p.key], t.count))
	}
}

// gangHears reports whether another pod of the pod's Instance first carries
// the word "no node" on this tick. Such a tick is not charged to the pod: a
// scheduler answers the pods of one gang one after another.
func (w *roomWatch) gangHears(t *roomTick, p roomPod) bool {
	for _, other := range t.pods {
		if other.instance != p.instance || other.key == p.key || !other.refused {
			continue
		}
		if before, seen := w.before[other.key]; !seen || !before.refused {
			return true
		}
	}
	return false
}

// withNoRoom counts a tick a waiting pod stood with no room.
func (w *roomWatch) withNoRoom(t *roomTick, p roomPod) {
	if !w.waited[p.key] {
		w.waited[p.key] = true
		w.read.waited++
	}
	if p.refused {
		w.read.told++
		return
	}
	if w.gangHears(t, p) {
		return
	}
	w.withoutWord[p.key]++
	w.read.longestWithoutWord = max(w.read.longestWithoutWord, w.withoutWord[p.key])
	if w.withoutWord[p.key] > w.wordWithin {
		w.find(t.tick, roomNoRoomAndNoWord, p.key, p.name,
			fmt.Sprintf("pod %s has had no place and no room on %d ticks, and the walk stages no pod.unschedulable on it: %s", p.name, w.withoutWord[p.key], t.noRoom))
	}
}

// holdWaiting holds each pod that waits for a place: with no room it
// carries the scheduler's word, and with room it gets a place. It reports
// whether some pod waits with no room.
func (w *roomWatch) holdWaiting(t *roomTick) bool {
	kept := false
	for _, p := range t.pods {
		if !p.waits() {
			continue
		}
		need := int32(1)
		if w.room.Gang == roomGangWhole {
			need = t.waiting[p.instance]
		}
		if t.hasRoom(need) {
			w.besideAFreePlace(t, p)
			continue
		}
		kept = true
		w.withNoRoom(t, p)
	}
	return kept
}

// holdGangs holds a scheduler that places a gang whole: no member takes a
// place while the rest of its gang has no room.
func (w *roomWatch) holdGangs(t *roomTick) {
	took := map[int32]int{}
	for _, p := range t.newly {
		took[p.instance]++
	}
	for _, instance := range slices.Sorted(maps.Keys(took)) {
		if left := t.waiting[instance]; left > 0 && !t.hasRoom(left) {
			w.find(t.tick, roomGangPlacedInPart, fmt.Sprint(t.tick, "/", instance), fmt.Sprintf("Instance %d", instance),
				fmt.Sprintf("%d pod(s) of Instance %d take a place while %d of the gang have no room, and the declaration places a gang whole: %s", took[instance], instance, left, t.noRoom))
		}
	}
}

func (w *roomWatch) observe(view replay.TickView) {
	w.read.ticks++
	t := w.readTick(view)
	w.holdPlacings(t)
	w.holdUnplaced(t)
	kept := w.holdWaiting(t)
	if w.room.Gang == roomGangWhole {
		w.holdGangs(t)
	}
	if kept || (t.numbered && t.free <= 0) {
		w.read.full++
	}
	w.before = make(map[string]roomPod, len(t.pods))
	for _, p := range t.pods {
		w.before[p.key] = p
	}
}

// finish closes the count of a walk.
func (w *roomWatch) finish() roomRead {
	if w.read.ticks > 0 && w.read.full == 0 {
		says := fmt.Sprintf("no pod ever waits for room, and on its fullest tick the others and the service's pods hold %d place(s)", w.read.most)
		if w.room.Places != nil {
			says += fmt.Sprintf(" of %d", *w.room.Places)
		}
		w.find(w.read.mostTick, roomHoldsNothing, "walk", "the walk", says+", so the declared room holds nothing")
	}
	return w.read
}

// readRoom replays one walk and counts its room against the declaration.
func readRoom(scenario *replay.Scenario, room roomSpec) roomRead {
	watch := newRoomWatch(scenario, room)
	if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: watch.observe}); err != nil {
		return roomRead{err: fmt.Errorf("run: %w\npartial trace:\n%s", err, trace)}
	}
	return watch.finish()
}

// roomTotals sums what the count read over the declared walks.
type roomTotals struct {
	walks, ticks, full, placed, unsaid, waited, told int
}

func (s *roomTotals) add(read roomRead) {
	if read.err != nil || read.ticks == 0 {
		return
	}
	s.walks++
	s.ticks += read.ticks
	s.full += read.full
	s.placed += read.placed
	s.unsaid += read.unsaid
	s.waited += read.waited
	s.told += read.told
}

// TestDeclaredRoomIsRecountedFromThePods reads every walk that declares its
// room, on every tick. The places the others and the service's pods hold
// never exceed the declared room. A pod with no room carries the scheduler's
// word "no node" from its second such tick on, and it does not report Ready,
// serve or stand in the endpoints before it is placed. A tick on which
// another pod of its gang first hears that word is not such a tick. A pod
// with room is placed within the ticks a placing may trail.
func TestDeclaredRoomIsRecountedFromThePods(t *testing.T) {
	scenarios := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		scenarios[tc.name] = tc.scenario
	}
	declared, err := roomDeclarations()
	if err != nil {
		t.Fatal(err)
	}
	if len(declared) == 0 {
		t.Fatalf("no walk declares its room under %s/, so the count reads nothing", roomDir)
	}
	reads := make([]roomRead, len(declared))
	rolloutspec.EachInParallel(len(declared), func(i int) {
		if scenario, ok := scenarios[declared[i].Scenario]; ok && len(declared[i].Room.problems(len(scenario.Timeline))) == 0 {
			reads[i] = readRoom(scenario, declared[i].Room)
		}
	})
	var sum roomTotals
	for i, file := range declared {
		read := reads[i]
		sum.add(read)
		t.Run(file.Scenario, func(t *testing.T) {
			scenario, ok := scenarios[file.Scenario]
			if !ok {
				t.Fatalf("%s/%s.yaml declares the room of a walk that is not in the corpus", roomDir, file.Scenario)
			}
			if problems := file.Room.problems(len(scenario.Timeline)); len(problems) > 0 {
				t.Fatalf("%s/%s.yaml:\n%s", roomDir, file.Scenario, strings.Join(problems, "\n"))
			}
			if read.err != nil {
				t.Fatal(read.err)
			}
			for _, says := range read.says() {
				t.Error(says)
			}
			t.Logf("%d ticks read, %d with the places used up or a pod kept waiting; at most %d place(s) held; %d pod(s) took a place, %d with the placing left unsaid; "+
				"%d pod(s) stood with no room, on %d pod-ticks under the word \"no node\"",
				read.ticks, read.full, read.most, read.placed, read.unsaid, read.waited, read.told)
		})
	}
	t.Logf("the declared room: %d walk(s) read on %d ticks, %d of them with the places used up or a pod kept waiting; %d pod(s) took a place and each was held to a free one, "+
		"%d of them with the placing left unsaid; %d pod(s) stood with no room, on %d pod-ticks under the word \"no node\"",
		sum.walks, sum.ticks, sum.full, sum.placed, sum.unsaid, sum.waited, sum.told)
	if sum.placed == 0 || sum.waited == 0 {
		t.Fatalf("over every declared walk %d pod(s) took a place and %d stood with no room, so the count reads nothing", sum.placed, sum.waited)
	}
}
