package isvcreplay_test

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// uncountedFailureWalks names, for each walk of this lane that stages a
// failure with unrecorded: true, the Instance walk whose recording shows
// the engine leave that failure out of the retry record. A family adds its
// rows from a file of its own.
var uncountedFailureWalks = map[string]string{}

// The two lanes have separate clocks. Each measures from the first push.
type surgeMoment struct {
	tick      int
	afterPush time.Duration
}

type engineSurgeFailure struct {
	failed, removed surgeMoment
	failedRows      []int32
	counted         int
	reason          string
	exitCode        string
}

var (
	recordedTick     = regexp.MustCompile(`^tick=(\d+) `)
	rowWrittenFailed = regexp.MustCompile(` row=(\d+) write .* phase=Failed `)
	recordPersisted  = regexp.MustCompile(` retryblock .* persist nil→`)
	recordedReason   = regexp.MustCompile(` lastFailure=\{(?:pod=[^ ]* )?reason=([^ }]+)`)
	recordedExitCode = regexp.MustCompile(` exitCode=(-?\d+)\b`)
)

// readEngineSurgeFailure reads an Instance recording for the failed gang
// surge whose replacement row stands at index replacement.
func readEngineSurgeFailure(path string, replacement int32) (engineSurgeFailure, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return engineSurgeFailure{}, err
	}
	removed := fmt.Sprintf(" row=%d remove ", replacement)
	var out engineSurgeFailure
	var now, pushed time.Duration
	var sawPush bool
	for _, line := range strings.Split(string(data), "\n") {
		m := recordedTick.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		tick, err := strconv.Atoi(m[1])
		if err != nil {
			return out, fmt.Errorf("%s: %w", path, err)
		}
		if _, clock, ok := strings.Cut(line, " now=t+"); ok {
			now, err = time.ParseDuration(clock)
			if err != nil {
				return out, fmt.Errorf("%s tick %d: %w", path, tick, err)
			}
		}
		if !sawPush && strings.Contains(line, " apply spec.revision ") {
			pushed, sawPush = now, true
		}
		moment := surgeMoment{tick, now - pushed}
		if row := rowWrittenFailed.FindStringSubmatch(line); row != nil && (out.failed.tick == 0 || out.failed.tick == tick) {
			if err := out.addFailedRow(moment, row[1], line, sawPush); err != nil {
				return out, fmt.Errorf("%s tick %d: %w", path, tick, err)
			}
		}
		if out.counted == 0 && recordPersisted.MatchString(line) {
			out.counted = tick
		}
		if out.removed.tick == 0 && strings.Contains(line, removed) {
			out.removed = moment
		}
	}
	if out.failed.tick == 0 || out.removed.tick == 0 {
		return out, fmt.Errorf("%s writes no Failed row or never removes row %d", path, replacement)
	}
	return out, nil
}

func (e *engineSurgeFailure) addFailedRow(moment surgeMoment, index, line string, sawPush bool) error {
	reason := recordedReason.FindStringSubmatch(line)
	if !sawPush || reason == nil {
		return fmt.Errorf("Failed row needs a preceding push and a recorded reason")
	}
	var code string
	if exit := recordedExitCode.FindStringSubmatch(line); exit != nil {
		code = exit[1]
	}
	if e.failed.tick != 0 && (reason[1] != e.reason || code != e.exitCode) {
		return fmt.Errorf("row %s records a different replacement failure", index)
	}
	row, err := strconv.ParseInt(index, 10, 32)
	if err != nil {
		return err
	}
	e.failed, e.reason, e.exitCode = moment, reason[1], code
	e.failedRows = append(e.failedRows, int32(row))
	return nil
}

type stagedSurgeEvent struct {
	surgeMoment
	reason string
}

type stagedSurgeFailure struct {
	replacement     memberInstance
	marked          []stagedSurgeEvent
	markedMembers   []memberInstance
	gaveUp          stagedSurgeEvent
	gaveUpUncounted bool
}

func stagedSurgeFailureOf(tc loaded) stagedSurgeFailure {
	var out stagedSurgeFailure
	var now, pushed time.Duration
	var sawPush bool
	for _, tick := range tc.scenario.Timeline {
		now += clockMove(tick)
		for _, ev := range tick.Events {
			at := stagedSurgeEvent{surgeMoment{tick.Tick, now - pushed}, ev.Args.Reason}
			switch ev.ID {
			case "spec.revision":
				if !sawPush {
					pushed, sawPush = now, true
				}
			case "member.surgePodCreated":
				if ev.Args.Replacement != nil && out.gaveUp.tick == 0 {
					out.replacement = memberInstance{v1beta1.ComponentType(ev.Args.Component), *ev.Args.Replacement}
				}
			case "member.failed":
				if ev.Args.Unrecorded {
					out.marked = append(out.marked, at)
					if ev.Args.Index != nil {
						out.markedMembers = append(out.markedMembers, memberInstance{v1beta1.ComponentType(ev.Args.Component), *ev.Args.Index})
					}
				}
			case "member.surgeFailed":
				if out.gaveUp.tick == 0 {
					out.gaveUp, out.gaveUpUncounted = at, ev.Args.Unrecorded
				}
			}
		}
	}
	return out
}

// against lists where the staging differs from the engine's recording.
func (s stagedSurgeFailure) against(engine engineSurgeFailure) []string {
	var findings []string
	want, got := map[memberInstance]int{}, map[memberInstance]int{}
	for _, index := range engine.failedRows {
		want[memberInstance{s.replacement.component, index}]++
	}
	for _, row := range s.markedMembers {
		got[row]++
	}
	if !maps.Equal(want, got) {
		findings = append(findings, fmt.Sprintf("staged failed rows %v, want %v from the engine", got, want))
	}
	for _, row := range s.marked {
		findings = append(findings, row.differences("Failed row", engine.failed, engine.reason)...)
	}
	if s.gaveUp.tick != 0 {
		findings = append(findings, s.gaveUp.differences("surge give-up", engine.removed, engine.reason)...)
	}
	switch {
	case s.gaveUp.tick == 0:
		findings = append(findings, fmt.Sprintf("the surge is never given up, and the engine removes the replacement row at tick %d", engine.removed.tick))
	case engine.counted == 0 && !s.gaveUpUncounted:
		findings = append(findings, fmt.Sprintf("the give-up at tick %d is counted, and the engine writes no retry record for this surge", s.gaveUp.tick))
	case engine.counted != 0 && s.gaveUpUncounted:
		findings = append(findings, fmt.Sprintf("the give-up at tick %d is uncounted, and the engine counts this surge at tick %d", s.gaveUp.tick, engine.counted))
	case engine.counted != 0 && s.gaveUp.tick != engine.counted:
		findings = append(findings, fmt.Sprintf("the give-up is counted at tick %d, and the engine counts this surge at tick %d", s.gaveUp.tick, engine.counted))
	}
	return findings
}

func (e stagedSurgeEvent) differences(event string, want surgeMoment, reason string) []string {
	var findings []string
	if e.surgeMoment != want {
		findings = append(findings, fmt.Sprintf("%s at tick %d, %s after the push, engine tick %d, %s after the push",
			event, e.tick, e.afterPush, want.tick, want.afterPush))
	}
	if e.reason != reason {
		findings = append(findings, fmt.Sprintf("%s gives reason %q, engine recorded %q", event, e.reason, reason))
	}
	return findings
}

// Both failed rows describe the replacement leader's exit. The service lane
// stages its termination record on the pod and its failure reason on the rows.
func checkReplacementExit(t *testing.T, tc loaded, replacement memberInstance, engine engineSurgeFailure) {
	t.Helper()
	var reason, code string
	opts := replay.DefaultOptions()
	opts.Observer = func(view replay.TickView) {
		if view.Tick != engine.failed.tick {
			return
		}
		for _, pod := range podsByMemberInstance(view)[replacement] {
			for _, cs := range pod.Status.ContainerStatuses {
				exit := cs.LastTerminationState.Terminated
				if cs.Name == constants.MainContainerName && exit != nil {
					reason, code = exit.Reason, strconv.FormatInt(int64(exit.ExitCode), 10)
				}
			}
		}
	}
	if _, err := replay.Run(t.Context(), tc.scenario, opts); err != nil {
		t.Fatalf("%s: %v", tc.name, err)
	}
	if code != engine.exitCode || (code != "" && reason != engine.reason) {
		t.Errorf("%s: replacement runner at tick %d has reason %q, exit code %q, engine recorded %q, exit code %q",
			tc.name, engine.failed.tick, reason, code, engine.reason, engine.exitCode)
	}
}

// The engine counts a failed attempt in the pass that writes the row
// Failed, except for a gang surge, which it counts when it gives the surge
// up or never. A scenario that stages a failure with unrecorded: true says
// the engine leaves it out, so it names the Instance walk that shows so,
// and its staging holds to that recording: the rows read Failed on the
// tick the engine writes them, and the replacement row leaves on the tick
// the engine removes it, counted where the engine counts it.
func TestAnUncountedFailureFollowsTheEnginesRecording(t *testing.T) {
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	inCorpus := map[string]bool{}
	checked := 0
	for _, tc := range loadScenarios(t) {
		inCorpus[tc.name] = true
		staged := stagedSurgeFailureOf(tc)
		twin, listed := uncountedFailureWalks[tc.name]
		marks := len(staged.marked) > 0 || staged.gaveUpUncounted
		switch {
		case !marks && listed:
			t.Errorf("%s is listed in uncountedFailureWalks and stages no failure with unrecorded: true", tc.name)
			continue
		case !marks:
			continue
		case !listed:
			t.Errorf("%s stages a failure with unrecorded: true and uncountedFailureWalks names no Instance walk for it", tc.name)
			continue
		}
		engine, err := readEngineSurgeFailure(filepath.Join(root, "tests/rolloutspec/replay/golden", twin+".trace"), staged.replacement.index)
		if err != nil {
			t.Errorf("%s: %v", tc.name, err)
			continue
		}
		checked++
		checkReplacementExit(t, tc, staged.replacement, engine)
		for _, finding := range staged.against(engine) {
			t.Errorf("%s against the Instance walk %s: %s", tc.name, twin, finding)
		}
	}
	var strays []string
	for name := range uncountedFailureWalks {
		if !inCorpus[name] {
			strays = append(strays, name)
		}
	}
	sort.Strings(strays)
	for _, name := range strays {
		t.Errorf("uncountedFailureWalks names %s, which is no scenario of this lane", name)
	}
	t.Logf("%d walks stage a failure with unrecorded: true, each read against its Instance walk", checked)
}

// Changing a staged time, reason, or retry count must make the comparison fail.
func TestAnUncountedFailureComparisonNamesEachDifference(t *testing.T) {
	path := filepath.Join(t.TempDir(), "walk.trace")
	recording := "tick=2 apply spec.revision image=runner:v2 now=t+5s\n" +
		"tick=5 apply clock.advance by=1m now=t+1m5s\n" +
		"tick=5 row=0 write incarnation=1 phase=Failed lastFailure={pod=leader reason=StartError container=ome-container exitCode=128 message=cannot start}\n" +
		"tick=7 apply clock.advance by=2s now=t+1m7s\n" +
		"tick=7 row=2 remove incarnation=1 phase=Failed\n" +
		"tick=7 retryblock target=b persist nil→{state=Backoff attempts=1}\n"
	if err := os.WriteFile(path, []byte(recording), 0o600); err != nil {
		t.Fatal(err)
	}
	counted, err := readEngineSurgeFailure(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	failed := stagedSurgeEvent{surgeMoment{5, time.Minute}, "StartError"}
	gaveUp := stagedSurgeEvent{surgeMoment{7, 62 * time.Second}, "StartError"}
	want := engineSurgeFailure{failedRows: []int32{0}, failed: failed.surgeMoment, removed: gaveUp.surgeMoment, counted: 7, reason: "StartError", exitCode: "128"}
	if !reflect.DeepEqual(counted, want) {
		t.Fatalf("recorded failure = %+v, want %+v", counted, want)
	}
	if _, err := readEngineSurgeFailure(path, 3); err == nil {
		t.Errorf("a recording that never removes row 3 is read without an error")
	}
	never := counted
	never.counted = 0
	for _, tc := range []struct {
		name   string
		change func(*stagedSurgeFailure)
		engine engineSurgeFailure
		want   string
	}{
		{"as the engine counts it", func(*stagedSurgeFailure) {}, counted, ""},
		{"as the engine leaves it out", func(s *stagedSurgeFailure) { s.gaveUpUncounted = true }, never, ""},
		{"a Failed row on another tick", func(s *stagedSurgeFailure) { s.marked[1].tick++ }, counted, "engine tick 5"},
		{"a Failed row at another time", func(s *stagedSurgeFailure) { s.marked[1].afterPush++ }, counted, "1m0s after the push"},
		{"a Failed row with another reason", func(s *stagedSurgeFailure) { s.marked[0].reason = "DeadlineExceeded" }, counted, "Failed row gives reason"},
		{"a give-up with another reason", func(s *stagedSurgeFailure) { s.gaveUp.reason = "DeadlineExceeded" }, counted, "surge give-up gives reason"},
		{"missing failed row", func(s *stagedSurgeFailure) { s.markedMembers = nil }, counted, "staged failed rows"},
		{"never given up", func(s *stagedSurgeFailure) { s.gaveUp = stagedSurgeEvent{} }, never, "never given up"},
		{"counted where the engine never counts", func(*stagedSurgeFailure) {}, never, "writes no retry record"},
		{"gone at another time", func(s *stagedSurgeFailure) { s.gaveUp.afterPush++ }, counted, "1m2s after the push"},
		{"uncounted where the engine counts", func(s *stagedSurgeFailure) { s.gaveUpUncounted = true }, counted, "counts this surge at tick 7"},
		{"counted on another tick", func(s *stagedSurgeFailure) { s.gaveUp.tick++ }, counted, "counts this surge at tick 7"},
	} {
		staged := stagedSurgeFailure{markedMembers: []memberInstance{{index: 0}}, marked: []stagedSurgeEvent{failed, failed}, gaveUp: gaveUp}
		tc.change(&staged)
		got := strings.Join(staged.against(tc.engine), "\n")
		if (tc.want == "") != (got == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%s: findings %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestReplacementKeepsItsFourFailedStartsOnOnePod(t *testing.T) {
	const walk = "two-engine-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed"
	counts := map[int]int32{3: 0, 4: 0, 5: 1, 6: 1, 7: 2, 8: 2, 9: 3, 10: 3, 11: 3}
	seen := 0
	var uid string
	observeWalk(t, walk, func(view replay.TickView) {
		want, ok := counts[view.Tick]
		if !ok {
			return
		}
		pods := podsByMemberInstance(view)[memberInstance{v1beta1.EngineComponent, 2}]
		if len(pods) != 1 || len(pods[0].Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d: want the replacement pod and its runner", view.Tick)
		}
		pod := pods[0]
		cs := pod.Status.ContainerStatuses[0]
		if seen == 0 {
			uid = string(pod.UID)
		}
		seen++
		if uid == "" || string(pod.UID) != uid || cs.RestartCount != want || cs.State.Waiting == nil {
			t.Errorf("tick %d: pod %s has %d restarts, want the same waiting pod with %d", view.Tick, pod.Name, cs.RestartCount, want)
		}
		last := cs.LastTerminationState.Terminated
		if view.Tick == 3 {
			if pod.Status.Phase != "Pending" || last != nil {
				t.Errorf("tick %d: want a pending pod before its first start", view.Tick)
			}
		} else if last == nil || last.ExitCode != 128 || last.Reason != "StartError" {
			t.Errorf("tick %d: want the failed start with exit code 128", view.Tick)
		}
	})
	if seen != len(counts) {
		t.Fatalf("saw %d of %d replacement observations", seen, len(counts))
	}
}
