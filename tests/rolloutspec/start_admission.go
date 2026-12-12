package rolloutspec

import (
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// An admission covers one operation on one Instance with the starts already granted on that pass.
type admittedStart struct {
	tick  int
	side  ComponentName
	index int
	kind  string
	prior int
}

var gateAnswerLine = regexp.MustCompile(`^tick=([0-9]+) gate (\S+) (\S+-start) instance=([0-9]+)\b(.*)$`)

type startPermission struct {
	step        string
	replacement *int
	opened      int
}

type gangOnPass struct {
	tick        int
	source      startedInstance
	replacement int
}

type startRecord struct {
	grants   map[admittedStart]startPermission
	updating map[gangOnPass]bool
}

var updatingGangLine = regexp.MustCompile(`^tick=([0-9]+) (\S+) updating instance=([0-9]+) replacement=([0-9]+)$`)

func (r startRecord) readUpdatingGang(line string) {
	m := updatingGangLine.FindStringSubmatch(line)
	if m == nil {
		return
	}
	tick, _ := strconv.Atoi(m[1])
	source, _ := strconv.Atoi(m[3])
	replacement, _ := strconv.Atoi(m[4])
	r.updating[gangOnPass{tick, startedInstance{ComponentName(m[2]), source}, replacement}] = true
}

func startFields(raw string) (startPermission, int, bool) {
	var grant startPermission
	var before string
	for _, field := range strings.Fields(raw) {
		key, value, _ := strings.Cut(field, "=")
		switch key {
		case "pods-already-out", "surges-already-open":
			before = value
		case "step":
			grant.step = value
		case "replacement":
			index, err := strconv.Atoi(value)
			if err != nil {
				return grant, 0, false
			}
			grant.replacement = &index
		}
	}
	count, err := strconv.Atoi(before)
	return grant, count, err == nil
}

func gateAnswers(data []byte) startRecord {
	record := startRecord{grants: map[admittedStart]startPermission{}, updating: map[gangOnPass]bool{}}
	for _, line := range strings.Split(string(data), "\n") {
		if strings.Contains(line, " updating instance=") {
			record.readUpdatingGang(line)
			continue
		}
		decision, _, _ := strings.Cut(line, " reason=")
		match := gateAnswerLine.FindStringSubmatch(decision)
		if match == nil || !strings.HasSuffix(decision, " allow") {
			continue
		}
		grant, count, ok := startFields(match[5])
		if !ok {
			continue
		}
		tick, _ := strconv.Atoi(match[1])
		index, _ := strconv.Atoi(match[4])
		key := admittedStart{tick, ComponentName(match[2]), index, match[3], count}
		record.grants[key] = grant
		// A script can create the pod at the same index after the drain clears it.
		if key.kind == "recreate-start" && grant.step == "Drain" {
			key.kind = "surge-start"
			record.grants[key] = grant
		}
	}
	return record
}

// ServiceStartGaps checks each scripted start of one component in event order.
func ServiceStartGaps(s *replay.Scenario, component ComponentName, strategy string, record []byte) []string {
	member := s.Initial.Service.Components[string(component)]
	if u := member.UpdateStrategy; u != nil && u.Type != "" {
		strategy = string(u.Type)
	}
	w := &startCheck{
		answers: gateAnswers(record), open: map[startedInstance]startPermission{},
		sizes:    map[ComponentName]int{component: int(member.Replicas)},
		strategy: map[ComponentName]string{component: strategy},
		workers:  map[ComponentName]int{component: int(member.Workers)},
	}
	w.changes = sync.OnceValues(func() (podChanges, error) { return readPodChanges(s) })
	for _, tick := range s.Timeline {
		w.beginPass(s.Scenario, tick.Tick)
		for _, e := range tick.Events {
			if e.Args.Component != string(component) {
				continue
			}
			args := map[string]any{"strategy": e.Args.Strategy, "containersOnly": e.Args.ContainersOnly}
			if e.Args.Index != nil {
				args["index"] = int(*e.Args.Index)
			}
			if e.Args.Replacement != nil {
				args["replacement"] = int(*e.Args.Replacement)
			}
			if e.Args.To != nil {
				args["to"] = int(*e.Args.To)
			}
			w.observeSide(s.Scenario, component, startEvent{id: e.ID, args: args})
		}
	}
	w.finishPodChanges(s.Scenario)
	return w.gaps
}

type startedInstance struct {
	side  ComponentName
	index int
}

type startCheck struct {
	changes  func() (podChanges, error)
	workers  map[ComponentName]int
	staged   map[startedInstance]bool
	answers  startRecord
	open     map[startedInstance]startPermission
	sizes    map[ComponentName]int
	strategy map[ComponentName]string
	pass     int
	granted  map[ComponentName]int
	gaps     []string
}

// startEvent is one scripted event as the start check reads it: its name and its arguments.
type startEvent struct {
	id   string
	args map[string]any
}

// argInt reads an integer argument of the event, whichever number form the
// scenario carried.
func (e startEvent) argInt(name string) (int, bool) {
	switch v := e.args[name].(type) {
	case float64:
		return int(v), true
	case int:
		return v, true
	case string:
		n, err := strconv.Atoi(v)
		return n, err == nil
	}
	return 0, false
}

func (w *startCheck) observeSide(name string, side ComponentName, e startEvent) {
	index, named := e.argInt("index")
	switch e.id {
	case "spec.replicas":
		if n, ok := e.argInt("to"); ok {
			w.sizes[side] = n
		}
	case "spec.strategy":
		if value, ok := e.args["strategy"].(string); ok {
			w.strategy[side] = value
		}
	case "member.readyOnTarget", "member.oldPodsGone", "member.converged", "ir.converged", "member.surgeFailed", "member.recovered":
		// One worker can pass its container probe while the rest of the gang still starts.
		if e.id == "member.readyOnTarget" && e.args["containersOnly"] == true {
			return
		}
		for row := range w.open {
			if row.side == side && (!named || row.index == index) {
				delete(w.open, row)
			}
		}
	case "member.recreateStarted", "member.surgePodCreated":
		kind := "surge-start"
		if e.id == "member.recreateStarted" || strings.HasPrefix(w.strategy[side], "RecreatePod") {
			kind = "recreate-start"
		}
		if named {
			w.start(name, side, index, kind, e)
			return
		}
		for i := 0; i < w.sizes[side]; i++ {
			w.start(name, side, i, kind, e)
		}
	}
}

// A later pod in a reserved gang belongs to the update that requested it.
func (w *startCheck) continues(row startedInstance, event string, separate bool) bool {
	if old, ok := w.open[row]; ok && (old.step == "" || (old.replacement == nil && !separate && event == "member.surgePodCreated")) {
		return true
	}
	if event != "member.surgePodCreated" || separate {
		return false
	}
	for source, grant := range w.open {
		if source.side != row.side || grant.replacement == nil || *grant.replacement != row.index {
			continue
		}
		if grant.opened == w.pass || w.answers.updating[gangOnPass{w.pass - 1, source, row.index}] {
			return true
		}
	}
	return false
}

func (p startPermission) permits(index int, separate bool) bool {
	if p.step == "" {
		return true
	}
	if p.replacement == nil {
		return !separate
	}
	return separate && *p.replacement == index
}

func (w *startCheck) start(name string, side ComponentName, index int, kind string, event startEvent) {
	row := startedInstance{side, index}
	w.staged[row] = true
	replacement, separate := event.argInt("replacement")
	if w.continues(row, event.id, separate) {
		return
	}
	w.admit(name, row, kind, replacement, separate)
}

func (w *startCheck) admit(name string, row startedInstance, kind string, replacement int, separate bool) {
	side, index := row.side, row.index
	key := admittedStart{w.pass - 1, side, index, kind, w.granted[side]}
	grant, ok := w.answers.grants[key]
	if !ok || !grant.permits(replacement, separate) {
		article := "a"
		if kind == "in-place-start" {
			article = "an"
		}
		w.gaps = append(w.gaps, fmt.Sprintf("%s starts %s instance %d at tick %d without %s %s admission on tick %d after %d starts", name, side, index, w.pass, article, kind, key.tick, key.prior))
		w.open[row] = startPermission{}
	} else {
		grant.opened = w.pass
		w.open[row] = grant
	}
	w.granted[side]++
}

func (w *startCheck) beginPass(name string, tick int) {
	if w.pass == tick {
		return
	}
	if w.pass == 0 {
		w.pass = tick
		w.granted = map[ComponentName]int{}
		w.staged = map[startedInstance]bool{}
		return
	}
	for w.pass < tick {
		w.finishPodChanges(name)
		w.pass++
		clear(w.granted)
		clear(w.staged)
	}
}

// A completed batch can patch a pod without staging a pod creation.
func (w *startCheck) finishPodChanges(name string) {
	if w.pass == 0 || w.changes == nil {
		return
	}
	for _, side := range caseComponents {
		strategy := w.strategy[side]
		if w.workers[side] != 0 || !strings.HasPrefix(strategy, "InPlace") {
			continue
		}
		changes, err := w.changes()
		if err != nil {
			w.gaps = append(w.gaps, fmt.Sprintf("%s cannot read the pods of %s: %v", name, side, err))
			w.changes = nil
			return
		}
		for _, change := range changes[w.pass][side] {
			w.checkPodChange(name, change)
		}
	}
}

func (w *startCheck) checkPodChange(name string, change servicePodChange) {
	row := change.row
	if !change.samePod && (w.staged[row] || w.open[row].step != "") {
		return
	}
	kind := "recreate-start"
	if change.samePod {
		kind = "in-place-start"
	}
	if change.target != change.revision {
		w.gaps = append(w.gaps, fmt.Sprintf("%s changes %s instance %d to %s at tick %d with %s requested on tick %d",
			name, row.side, row.index, change.revision, w.pass, change.target, w.pass-1))
		return
	}
	w.admit(name, row, kind, 0, false)
	delete(w.open, row)
}
