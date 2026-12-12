// Package actioncompare compares two ordered streams of external actions.
package actioncompare

import (
	"encoding/json"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"regexp"
	"slices"
	"strings"

	"sigs.k8s.io/ome/tests/rolloutspec/actionrecord"
)

// Compare keeps request boundaries. When one run splits a write, each remaining
// request is shown in order so a later resize cannot be mistaken for part of the push.
func Compare(want, got []actionrecord.Action) []string {
	return CompareAtMoment("", want, got)
}

// CompareAtMoment treats the two names of one wait as the same trigger. during
// says which wait the recorded run checked: "last" or "batch:<n>".
func CompareAtMoment(during string, want, got []actionrecord.Action) []string {
	if !slices.EqualFunc(want, got, func(a, b actionrecord.Action) bool { return a.Kind == b.Kind }) {
		return differentStreams(during, want, got)
	}
	var out []string
	for i := range want {
		out = append(out, compareAction(during, want[i], got[i])...)
	}
	return out
}

func differentStreams(during string, want, got []actionrecord.Action) []string {
	first := 0
	var out []string
	for first < min(len(want), len(got)) && want[first].Kind == got[first].Kind {
		details := compareAction(during, want[first], got[first])
		if len(details) > 0 && want[first].Kind != "apply" && !strings.HasSuffix(want[first].Kind, " apply") {
			break
		}
		out = append(out, details...)
		first++
	}
	out = append(out, fmt.Sprintf("Counting from request %d, the recorded run sends %d and the replay sends %d.", first+1, len(want)-first, len(got)-first))
	for _, stream := range []struct {
		who     string
		actions []actionrecord.Action
	}{{"recorded run", want}, {"replay", got}} {
		for i, a := range stream.actions[first:] {
			out = append(out, fmt.Sprintf("The %s sends request %d as %s.", stream.who, first+i+1, describe(a)))
		}
	}
	return out
}

func describe(a actionrecord.Action) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s %s %s", a.Request, a.Object, a.Target)
	if sender, ok := a.Observed["sender"].(string); ok {
		fmt.Fprintf(&b, " from %s", sender)
	}
	if a.Tick != 0 {
		fmt.Fprintf(&b, " at tick %d", a.Tick)
	}
	fmt.Fprintf(&b, " after %q", a.Trigger)
	for _, field := range [][2]string{{"in", a.Namespace}, {"on", a.Component}, {"with UID", a.UID}, {"using", a.Method}, {"selected by", a.Rule}, {"restoring", a.Restores}} {
		if field[1] != "" {
			fmt.Fprintf(&b, " %s %q", field[0], field[1])
		}
	}
	if a.Payload != nil {
		fmt.Fprintf(&b, " with body %s", jsonValue(a.Payload))
	}
	if len(a.Values) > 0 {
		fmt.Fprintf(&b, " with values %s", jsonValue(a.Values))
	}
	return b.String()
}

var (
	recordedBatchTrigger = regexp.MustCompile(`^batch ([1-9][0-9]*) has landed \(prefill ([0-9]+), decode ([0-9]+)\)$`)
	replayBatchTrigger   = regexp.MustCompile(`^the batch has served \(prefill ([0-9]+), decode ([0-9]+)\)$`)
)

func sameTrigger(during, recordedTrigger, replayTrigger string) bool {
	if recordedTrigger == replayTrigger ||
		(during == "last" && recordedTrigger == "one instance is left across the pushed components" &&
			replayTrigger == "one instance is left") {
		return true
	}
	recordedCounts := recordedBatchTrigger.FindStringSubmatch(recordedTrigger)
	replayCounts := replayBatchTrigger.FindStringSubmatch(replayTrigger)
	number, batch := strings.CutPrefix(during, "batch:")
	return batch && recordedCounts != nil && replayCounts != nil && strings.TrimLeft(number, "0") == recordedCounts[1] &&
		recordedCounts[2] == replayCounts[1] && recordedCounts[3] == replayCounts[2]
}

func compareAction(during string, want, got actionrecord.Action) []string {
	where := want.Kind
	if got.Tick != 0 {
		where += fmt.Sprintf(" at tick %d", got.Tick)
	}
	var out []string
	check := func(name, left, right string) {
		if left != right {
			out = append(out, fmt.Sprintf("For %s, the recorded run has %s %q and the replay has %q.", where, name, left, right))
		}
	}
	check("request", want.Request, got.Request)
	if !sameTrigger(during, want.Trigger, got.Trigger) {
		out = append(out, fmt.Sprintf("The recorded run uses %q to trigger the %s and the replay uses %q.", want.Trigger, where, got.Trigger))
	}
	check("API method", want.Method, got.Method)
	if want.Payload != nil || got.Payload != nil {
		left, right := jsonValue(want.Payload), jsonValue(got.Payload)
		if !sameJSON(left, right) {
			check("patch body", left, right)
		}
	}
	check("object", want.Object, got.Object)
	check("namespace", want.Namespace, got.Namespace)
	check("component", want.Component, got.Component)
	check("target", want.Target, got.Target)
	check("pod UID", want.UID, got.UID)
	check("selection rule", want.Rule, got.Rule)
	check("action to restore", want.Restores, got.Restores)
	keys := slices.AppendSeq(slices.Collect(maps.Keys(want.Values)), maps.Keys(got.Values))
	slices.Sort(keys)
	for _, key := range slices.Compact(keys) {
		l, r := field(want.Values, key), field(got.Values, key)
		if !sameJSON(l, r) {
			out = append(out, fmt.Sprintf("For %s, the recorded run writes %s as %s and the replay writes %s.", where, key, l, r))
		}
	}
	return out
}

func field(values map[string]any, key string) string {
	value, ok := values[key]
	if !ok {
		return "(absent)"
	}
	return jsonValue(value)
}

type exactNumber string

func normalized(value any) any {
	switch v := value.(type) {
	case json.Number:
		n, ok := new(big.Rat).SetString(v.String())
		if ok {
			return exactNumber(n.RatString())
		}
	case map[string]any:
		for k, item := range v {
			v[k] = normalized(item)
		}
	case []any:
		for i, item := range v {
			v[i] = normalized(item)
		}
	}
	return value
}

// A whole number can arrive as 15 or as 15.0, depending on the writer. Preserve integers beyond float64 precision.
func sameJSON(left, right string) bool {
	if left == right {
		return true
	}
	decode := func(s string) (any, error) {
		var v any
		d := json.NewDecoder(strings.NewReader(s))
		d.UseNumber()
		err := d.Decode(&v)
		return normalized(v), err
	}
	l, err := decode(left)
	if err != nil {
		return false
	}
	r, err := decode(right)
	return err == nil && reflect.DeepEqual(l, r)
}

func jsonValue(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		panic(err)
	}
	return string(raw)
}
