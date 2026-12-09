package replay_test

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// readTraceSignals reads off a golden the signals a row write does not
// carry and adds them to the ticks they belong to: a Warning event and
// every other visible effect of a pass, the gate's answers and the
// published holds.
//
// A consult line carries the gate's answer: a denial names the gate
// (gate=<name>), an allow names none. A published hold is a denial under
// the gate it names. Each gate name is read once per tick, so a denial on
// a consult line and a hold under the same gate in one tick are one
// answer, and a tick that denies three Instances under Budget shows one
// gate.deny[Budget]. A tick in which one Instance is admitted and another
// denied shows both answers; a consult line names no Instance, so each
// answer is about every row of the tick. The answers a scenario staged
// itself stay beside the ones read here.
func readTraceSignals(trace string, byTick map[int]*tickLedger) {
	for _, line := range strings.Split(trace, "\n") {
		m := tickLine.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		n, _ := strconv.Atoi(m[1])
		tl, ok := byTick[n]
		if !ok {
			continue
		}
		rest := m[2]
		switch {
		case strings.HasPrefix(rest, "event Warning "):
			tl.warnings++
			tl.effect = true
		case strings.HasPrefix(rest, "event "), strings.HasPrefix(rest, "pod delete "), strings.HasPrefix(rest, "pod create "):
			tl.effect = true
		case strings.HasPrefix(rest, "gate consult "):
			tl.addGateAnswer(gateAnswer(rest))
		case strings.HasPrefix(rest, "hold gate="):
			tl.addGateAnswer(tickEvent{id: "gate.deny", variant: fieldOf(rest, " gate="), derived: true})
		}
	}
}

// gateAnswer reads a consult line as the gate's answer: gate.deny[<gate>]
// when the line names a gate, gate.allow when it names none.
func gateAnswer(rest string) tickEvent {
	if gate := fieldOf(rest, " gate="); gate != "" {
		return tickEvent{id: "gate.deny", variant: gate, derived: true}
	}
	return tickEvent{id: "gate.allow", derived: true}
}

// fieldOf returns the value of the first field of a trace line that starts
// with key, up to the next space, or "" when the line has no such field.
func fieldOf(line, key string) string {
	i := strings.Index(line, key)
	if i < 0 {
		return ""
	}
	value := line[i+len(key):]
	if j := strings.IndexByte(value, ' '); j >= 0 {
		value = value[:j]
	}
	return value
}

// addGateAnswer records an answer read off the trace once per tick per
// gate name, beside any answer the scenario staged itself.
func (tl *tickLedger) addGateAnswer(answer tickEvent) {
	for _, e := range tl.events {
		if e.derived && e.key() == answer.key() {
			return
		}
	}
	tl.events = append(tl.events, answer)
}

// TestTraceSignalsReadADenyConsultAsTheGatesDeny holds the trace reader to
// the gate's answers on a fixture: a tick of denials on consult lines with
// no hold published reads as the gate's deny, a denial beside a hold under
// the same gate reads once, a tick with one Instance admitted and another
// denied reads both answers, a hold and a denial under two gates read one
// answer each, and an answer the scenario staged itself stays beside them.
func TestTraceSignalsReadADenyConsultAsTheGatesDeny(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", "gate-answers.trace"))
	if err != nil {
		t.Fatalf("read the fixture: %v", err)
	}
	byTick := map[int]*tickLedger{}
	for tick := 4; tick <= 9; tick++ {
		byTick[tick] = &tickLedger{tick: tick}
	}
	byTick[7].events = []tickEvent{{id: "gate.deny", variant: "Pairing", pod: new(int32)}}
	readTraceSignals(string(data), byTick)

	want := map[int]string{
		4: "gate.deny[Budget]",
		5: "gate.deny[Budget]",
		6: "gate.allow gate.deny[Budget]",
		7: "gate.deny[Pairing] gate.deny[Pairing] gate.allow",
		8: "gate.deny[Budget] gate.deny[Pairing]",
		9: "gate.allow",
	}
	for tick := 4; tick <= 9; tick++ {
		if got := eventKeys(byTick[tick].events); got != want[tick] {
			t.Errorf("tick %d: the reader read %q, want %q", tick, got, want[tick])
		}
	}
	if first := byTick[7].events; len(first) == 0 || first[0].derived {
		t.Errorf("tick 7: the staged answer must stay first and stay staged, got %+v", first)
	}
	if byTick[9].warnings != 1 || !byTick[9].effect {
		t.Errorf("tick 9: warnings %d, visible effect %v; want the Warning counted once and seen as an effect", byTick[9].warnings, byTick[9].effect)
	}
}

// eventKeys lists a tick's events as their keys, in the order they were
// read.
func eventKeys(events []tickEvent) string {
	keys := make([]string, 0, len(events))
	for _, e := range events {
		keys = append(keys, e.key())
	}
	return strings.Join(keys, " ")
}
