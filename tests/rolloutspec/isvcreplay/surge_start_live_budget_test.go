package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Each walk uses the same component budgets and group rules as its gate probe.
type liveBudgetWalk struct {
	name     string
	shape    referenceShape
	rules    coordination.GroupDefaults
	recorded map[v1beta1.ComponentType]bool
	refused  map[surgeQuestion]string
	// retry holds every indexed retry answer the gates file records, allow or deny.
	retry map[surgeQuestion]retryAnswer
}

// retryAnswer is what the gate said to one instance's retry: whether it may
// start, and the reason when it may not.
type retryAnswer struct {
	allowed bool
	reason  string
}

func liveBudgetWalks() []liveBudgetWalk {
	var walks []liveBudgetWalk
	for _, walk := range batchStepWalks {
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape, rules: batchStepRules})
	}
	for _, walk := range budgetEditWalks {
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape, rules: walk.rules})
	}
	for _, walk := range keepRatioWalks {
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape, rules: walk.rules})
	}
	for name, shape := range referenceShapeScenarios {
		walks = append(walks, liveBudgetWalk{name: name, shape: shape, rules: coordination.GroupDefaults{}})
	}
	for _, walk := range referenceShapeWalks {
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape})
	}
	for _, walk := range groupPolicyFaultWalks {
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape})
	}
	for _, walk := range nodeFaultServiceWalks {
		if !walk.canary {
			walks = append(walks, liveBudgetWalk{name: walk.name, shape: walk.shape()})
		}
	}
	for _, walk := range referenceShapeWalkScenarios {
		shape := referenceShape{sides: map[v1beta1.ComponentType]referenceShapeSide{}}
		for c, budget := range walk.shape.budgets {
			shape.sides[c] = referenceShapeSide{strategy: walk.shape.strategy, budget: intstr.FromInt32(budget)}
		}
		walks = append(walks, liveBudgetWalk{name: walk.name, shape: shape, rules: walk.shape.defaults})
	}
	sort.SliceStable(walks, func(i, j int) bool { return walks[i].name < walks[j].name })
	out := walks[:0]
	seen := map[string]bool{}
	for _, walk := range walks {
		if seen[walk.name] {
			continue
		}
		seen[walk.name] = true
		out = append(out, walk)
	}
	return out
}

type surgeQuestion struct {
	tick     int
	side     v1beta1.ComponentType
	earlier  int32
	instance string
	from     string
}

// The gate recording identifies the sides that surge and the requests their own rules refused.
func (walk *liveBudgetWalk) readSurgeAnswers(t *testing.T, tc loaded) {
	t.Helper()
	base := strings.TrimSuffix(tc.golden, ".trace")
	walk.recorded = map[v1beta1.ComponentType]bool{}
	walk.refused = map[surgeQuestion]string{}
	walk.retry = map[surgeQuestion]retryAnswer{}
	for _, suffix := range []string{".group-gates", ".gates"} {
		data, err := os.ReadFile(base + suffix)
		if os.IsNotExist(err) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		walk.addSurgeAnswers(t, tc.name, data)
	}
}

func (walk *liveBudgetWalk) addSurgeAnswers(t *testing.T, name string, data []byte) {
	t.Helper()
	for _, line := range strings.Split(string(data), "\n") {
		answer, ok, err := parseSurgeAnswer(name, line)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			continue
		}
		walk.recorded[answer.side] = true
		if answer.retry {
			walk.retry[answer.question] = retryAnswer{allowed: answer.allowed, reason: answer.reason}
			continue
		}
		if !answer.allowed {
			walk.refused[answer.question] = answer.reason
		}
	}
}

// surgeAnswer is one gate answer a gates file records: its question, its
// side, whether it answers a retry, and what the gate said.
type surgeAnswer struct {
	question surgeQuestion
	side     v1beta1.ComponentType
	retry    bool
	allowed  bool
	reason   string
}

func TestSurgeStartReadsTheGroupAndReplicaAnswers(t *testing.T) {
	const name = "two-engine-gangs-recreate-to-surge-at-first-new-pod-after-a-runner-that-exits-once-after-ready-annotation-push"
	tc := scenarioNamed(t, name)
	walk := liveBudgetWalk{name: name}
	walk.readSurgeAnswers(t, tc)
	if !walk.recorded[v1beta1.EngineComponent] {
		t.Fatal("the group records a surge answer for engine 1 before it starts on tick 7")
	}
	dir := t.TempDir()
	tc.golden = dir + "/engine.trace"
	group := "tick=6 gate engine surge-start instance=1 surges-already-open=0 deny gate=Budget"
	replica := "tick=6 gate engine surge-start instance=1 surges-already-open=0 allow"
	if err := os.WriteFile(dir+"/engine.group-gates", []byte(group), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(dir+"/engine.gates", []byte(replica), 0o600); err != nil {
		t.Fatal(err)
	}
	walk.readSurgeAnswers(t, tc)
	check := walk.surgeCheck(t)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{
		BeforeSurge: func(view replay.TickView, event replay.TimelineEvent) error {
			return check(view, event, true)
		},
	})
	const refusal = "tick 7 starts engine Instance 1 after its gate refused the request: gate=Budget"
	if err == nil || !strings.Contains(err.Error(), refusal) {
		t.Fatalf("the group refused engine 1 before the replacement gang started, got %v", err)
	}
}

// The replica probe records which gang may rebuild with its pods out of service.
func isRecordedGangDrain(walk string, fields []string) bool {
	if len(fields) < 6 || !strings.HasPrefix(fields[4], "instance=") || fields[5] != "pods-already-out=0" {
		return false
	}
	return slices.ContainsFunc(serviceBudgetsGenCompetitorKeptAndClosed, func(row serviceBudget) bool {
		return row.name == walk
	})
}

// A surge answer counts earlier starts in the same pass. Other probes can share the recording.
func parseSurgeAnswer(walk, line string) (surgeAnswer, bool, error) {
	answer := surgeAnswer{}
	if !strings.Contains(line, " surge-start ") && !strings.Contains(line, " retry ") {
		return answer, false, nil
	}
	f := strings.Fields(line)
	if len(f) < 4 || f[1] != "gate" {
		return answer, false, nil
	}
	switch f[3] {
	case "surge-start":
		if isRecordedGangDrain(walk, f) {
			return answer, false, nil
		}
	case "retry":
		answer.retry = true
	default:
		return answer, false, nil
	}
	tick, err := strconv.Atoi(strings.TrimPrefix(f[0], "tick="))
	if err != nil {
		return answer, false, err
	}
	instance, from := "", ""
	position := 4
	for position < len(f) && !strings.HasPrefix(f[position], "surges-already-open=") {
		if strings.HasPrefix(f[position], "instance=") {
			instance = strings.TrimPrefix(f[position], "instance=")
		} else if strings.HasPrefix(f[position], "from=") {
			from = strings.TrimPrefix(f[position], "from=")
		}
		position++
	}
	if position+1 >= len(f) {
		return answer, false, fmt.Errorf("missing surge count in %s", line)
	}
	earlier, err := strconv.ParseInt(strings.TrimPrefix(f[position], "surges-already-open="), 10, 32)
	if err != nil {
		return answer, false, err
	}
	if answer.retry && instance == "" {
		return answer, false, fmt.Errorf("missing instance in %s", line)
	}
	side := v1beta1.ComponentType(f[2])
	answer.question = surgeQuestion{tick, side, int32(earlier), instance, from}
	answer.side = side
	answer.allowed = f[position+1] == "allow"
	answer.reason = strings.Join(f[position+2:], " ")
	return answer, true, nil
}

func TestSurgeAnswersUseTheCountForTheirRequest(t *testing.T) {
	const surge = "prefill-decode-surge-failed-first-surges-retry-until-held"
	const gang = "kept-competitor-service-four-pods-in-place-first-held-push-no-group"
	const fresh = "tick=6 gate engine surge-start "
	const retry = "tick=6 gate engine retry instance=0 "
	const drain = "pods-already-out=0"
	const refusal = " deny gate=Ratio"
	for _, tc := range []struct {
		name, walk, line      string
		wantAnswer, wantError bool
	}{
		{"fresh surge", surge, fresh + "surges-already-open=0" + refusal, true, false},
		{"surge with drain count", surge, fresh + drain + refusal, false, true},
		{"indexed surge with drain count", surge, fresh + "instance=0 " + drain + refusal, false, true},
		{"retry with drain count", surge, retry + drain + refusal, false, true},
		{"gang drain", gang, fresh + "instance=0 " + drain + ` allow reason=""`, false, false},
		{"gang missing its index", gang, fresh + drain + refusal, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			answer, ok, err := parseSurgeAnswer(tc.walk, tc.line)
			if ok != tc.wantAnswer || (err != nil) != tc.wantError {
				t.Fatalf("read answer %t, error %v", ok, err)
			}
			if ok && (answer.allowed || answer.reason != "gate=Ratio") {
				t.Errorf("read allowance %t and reason %q", answer.allowed, answer.reason)
			}
		})
	}
}

func TestSurgeStartsMatchTheLiveSurgeBudget(t *testing.T) {
	configs := map[string]liveBudgetWalk{}
	for _, w := range liveBudgetWalks() {
		configs[w.name] = w
	}
	for _, tc := range loadScenarios(t) {
		t.Run(tc.name, func(t *testing.T) {
			parallelRow(t)
			walk, registered := configs[tc.name]
			if !registered {
				walk.name = tc.name
				walk.readSurgeAnswers(t, tc)
				if len(walk.recorded) == 0 {
					t.Skip("walk has no configured or recorded surge gate")
				}
			}
			checkLiveSurgeStarts(t, tc, walk)
		})
	}
}

func checkLiveSurgeStarts(t *testing.T, tc loaded, walk liveBudgetWalk) {
	t.Helper()
	check := walk.surgeCheck(t)
	var previous replay.TickView
	before := func(view replay.TickView, event replay.TimelineEvent) error {
		return check(view, event, previous.Service == nil || previous.Service.Generation == view.Service.Generation)
	}
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{BeforeSurge: before, Observer: func(v replay.TickView) { previous = v }})
	if err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatal(err)
	}
	if trace != string(want) {
		t.Fatalf("the surge check changed the trace of %s", walk.name)
	}
}

type passStart struct {
	index       int32
	replacement *int32
	target      string
}

// A new pass reads the saved rows. Each accepted start also counts toward that pass's total.
func (walk liveBudgetWalk) surgeCheck(t *testing.T) func(replay.TickView, replay.TimelineEvent, bool) error {
	var tick int
	var starts map[v1beta1.ComponentType][]passStart
	return func(view replay.TickView, event replay.TimelineEvent, sameSpec bool) error {
		if view.Tick != tick || starts == nil {
			tick, starts = view.Tick, make(map[v1beta1.ComponentType][]passStart)
		}
		c := v1beta1.ComponentType(event.Args.Component)
		if !walk.recorded[c] && walk.shape.sides[c].strategy != workloadtypes.UpdateStrategySurgeThenDrain {
			return nil
		}
		if view.Replicas[c] == nil {
			return fmt.Errorf("tick %d has no replica for %s", tick, c)
		}
		if event.Args.Index == nil {
			return fmt.Errorf("tick %d stages a surge of %s without an index", tick, c)
		}
		ir := withPassStarts(view.Replicas[c], starts[c])
		view.Replicas[c] = ir
		index := *event.Args.Index
		source, fresh := surgeSource(ir, index)
		if !fresh {
			return nil
		}
		if source.Phase == v1beta1.OMENativeInstancePending && source.ServingPodCount == 0 {
			if _, hasSource := instancesServingRevision(view.Pods[c], source.RunningRevision)[index]; !hasSource {
				return nil
			}
		}
		target := ir.Status.UpdateRevision
		inPass := int32(len(starts[c]))
		// A pod can return to service between the replica publication and the next start.
		recovery := source.ServingPodCount == 0 && workloadstatus.CountServingPods(query.BucketPodsByInstanceIdx(view.Pods[c])[index]) == 0
		if !recovery && sameSpec {
			refusal := walk.recordedRefusal(view.Tick-1, c, index, inPass, source.RunningRevision, ir.Status.CurrentRevision)
			if refusal != "" {
				return fmt.Errorf("tick %d starts %s Instance %d after its gate refused the request: %s", view.Tick, c, index, refusal)
			}
		}
		allowed, gate, reason := walk.admitsStart(t, view, c, source, starts[c], recovery)
		if !allowed {
			return fmt.Errorf("tick %d starts %s Instance %d with %d earlier starts: %s: %s", tick, c, index, len(starts[c]), gate, reason)
		}
		starts[c] = append(starts[c], passStart{index: index, replacement: event.Args.Replacement, target: target})
		return nil
	}
}

// An indexed reply belongs to its source revision. A component-wide question uses the current revision.
func (walk liveBudgetWalk) recordedRefusal(tick int, side v1beta1.ComponentType, index, earlier int32, running, current string) string {
	q := surgeQuestion{tick: tick, side: side, earlier: earlier, instance: strconv.FormatInt(int64(index), 10)}
	if running != current {
		q.from = query.RevisionHashFromControllerRevisionName(running)
	}
	if answer, found := walk.retry[q]; found {
		if answer.allowed {
			return ""
		}
		return answer.reason
	}
	if reason := walk.refused[q]; reason != "" || running != current {
		return reason
	}
	q.instance = ""
	return walk.refused[q]
}

// The other probe families record the mechanism they exercise. The group reads its
// numeric surge budget from the published service and replicas.
func (walk liveBudgetWalk) admitsStart(t *testing.T, view replay.TickView, c v1beta1.ComponentType, source v1beta1.OMENativeInstanceStatus, starts []passStart, recovery bool) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	ctx := context.Background()
	reads := referenceShapeReader(t, view, walk.shape)
	ir := view.Replicas[c]
	inPass := int32(len(starts))
	// The pass names the starts it already admitted, so the gate counts
	// each through either its row or the pass total, never both.
	started := make([]int32, 0, len(starts))
	for _, start := range starts {
		started = append(started, start.index)
	}
	if !walk.recorded[c] && !recovery {
		return (coordination.PassObservation{}).CheckUpdateStart(ctx, reads, view.Service, c, &source.Index, source.RunningRevision, revisionNamed(view, ir.Namespace, ir.Status.UpdateRevision),
			nil, walk.rules, workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.InFlightStarts{Surge: inPass, Instances: started})
	}
	group := coordination.ResolveGateContextWithDefaults(ctx, reads, view.Service, c, walk.rules)
	if group.Hold {
		return false, v1beta1.RolloutHoldGatePlan, group.HoldReason
	}
	if group.Scope != coordination.CoordinationGroup {
		return true, "", ""
	}
	if recovery {
		// Recovery reads every published source row and passes no separate count.
		inPass = 0
	} else {
		group.InFlightInstances = started
	}
	allowed, why := group.CheckSurge(inPass)
	return allowed, v1beta1.RolloutHoldGateBudget, why
}

// A fresh replacement leaves from the revision that its own Instance runs.
func surgeSource(ir *v1beta1.InferenceReplica, index int32) (v1beta1.OMENativeInstanceStatus, bool) {
	target := ir.Status.UpdateRevision
	for _, row := range ir.Status.InstanceStatuses {
		if row.Index != index {
			continue
		}
		status := v1beta1convert.InstanceStatusToWorkload(row)
		fresh := row.RunningRevision != "" && row.RunningRevision != target && !workloadtypes.UpdateContinuation(&status)
		return row, fresh
	}
	return v1beta1.OMENativeInstanceStatus{}, false
}

// Each surge claims its source. A gang also claims a separate row for its replacement.
func withPassStarts(ir *v1beta1.InferenceReplica, starts []passStart) *v1beta1.InferenceReplica {
	copy := ir.DeepCopy()
	rows := copy.Status.InstanceStatuses
	byIndex := make(map[int32]int, len(rows))
	for i, row := range rows {
		byIndex[row.Index] = i
	}
	for _, start := range starts {
		i, found := byIndex[start.index]
		if !found || rows[i].RunningRevision == start.target {
			continue
		}
		op := v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge,
			TargetRevision: start.target, SurgeIndex: start.replacement}
		rows[i].Phase = v1beta1.OMENativeInstanceUpdating
		rows[i].TargetRevision = start.target
		rows[i].Operation = &op
		if start.replacement != nil {
			if _, published := byIndex[*start.replacement]; published {
				continue
			}
			byIndex[*start.replacement] = len(rows)
			rows = append(rows, v1beta1.OMENativeInstanceStatus{Index: *start.replacement, Phase: v1beta1.OMENativeInstanceCreating,
				TargetRevision: start.target, Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate,
					Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: start.target}})
		}
	}
	copy.Status.InstanceStatuses = rows
	return copy
}

// Three prefills fit a budget of three. The fourth would use a fourth slot.
func TestSurgeCheckRefusesTheFourthStart(t *testing.T) {
	const name = "twelve-eight-surge-both-slow-prefill"
	tc := scenarioNamed(t, name)
	original := tc.scenario.Timeline
	third := original[7].Events[len(original[7].Events)-1]
	fourth := original[14].Events[1]
	for _, edit := range []bool{false, true} {
		t.Run(fmt.Sprintf("edit-after-start-%t", edit), func(t *testing.T) {
			walk := *tc.scenario
			walk.Timeline = append([]replay.Tick(nil), original[:7]...)
			pass := &walk.Timeline[6]
			pass.Events = append(append([]replay.TimelineEvent(nil), pass.Events...), third, fourth)
			if edit {
				pass.Events = append(pass.Events, original[1].Events[1])
			}
			const request = "tick 7 starts engine Instance 3 with 3 earlier starts: "
			requireStartRefusal(t, &walk, nil, request+"Ratio: engine batch 2 waits for engine batch 1 to serve")
			recorded := map[v1beta1.ComponentType]bool{v1beta1.EngineComponent: true}
			requireStartRefusal(t, &walk, recorded, request+"Budget: surge budget 3 exhausted")
		})
	}
}

func TestSurgeCheckChargesEachGangStart(t *testing.T) {
	tc := scenarioNamed(t, "four-engine-gangs-blue-green-group-push")
	walk := *tc.scenario
	original := walk.Timeline
	walk.Timeline = append([]replay.Tick(nil), original[:4]...)
	pass := &walk.Timeline[3]
	next := pass.Events[len(pass.Events)-1]
	source, replacement := *next.Args.Index+1, *next.Args.Replacement+1
	next.Args.Index, next.Args.Replacement = &source, &replacement
	pass.Events = append(append([]replay.TimelineEvent(nil), pass.Events...), next)
	requireStartRefusal(t, &walk, nil, "tick 4 starts engine Instance 1 with 1 earlier starts: Budget: surge budget 1 exhausted")
}

func requireStartRefusal(t *testing.T, scenario *replay.Scenario, recorded map[v1beta1.ComponentType]bool, want string) {
	t.Helper()
	for _, walk := range liveBudgetWalks() {
		if walk.name != scenario.Scenario {
			continue
		}
		walk.recorded = recorded
		check := walk.surgeCheck(t)
		_, err := replay.Run(context.Background(), scenario, replay.Options{BeforeSurge: func(v replay.TickView, e replay.TimelineEvent) error { return check(v, e, true) }})
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Fatalf("expected %q, got %v", want, err)
		}
		return
	}
	t.Fatalf("no surge configuration for %s", scenario.Scenario)
}

// Each operator restores version 1 after the third batch on both sides serves version 2.
func TestServingCountsAtTheThirdBatchRollback(t *testing.T) {
	for _, example := range []struct {
		name            string
		prefill, decode int
	}{
		{"fifteen-fifteen-recreate-and-surge-ten-percent-tolerance-zero-decoder-first-slow-prefill-rolled-back-at-batch-three", 6, 6},
		{"sixteen-eight-surge-and-recreate-two-at-a-time-tolerance-five-engine-first-slow-decode-rolled-back-at-batch-three", 6, 6},
		{"thirteen-eleven-recreate-and-surge-thirty-four-percent-tolerance-zero-ratio-rule-only-slow-decode-rolled-back-at-batch-three", 7, 6},
	} {
		t.Run(example.name, func(t *testing.T) {
			walk := beforeFirstRollback(t, scenarioNamed(t, example.name).scenario)
			var counts map[v1beta1.ComponentType]int
			read := func(view replay.TickView) {
				if view.Tick != walk.Timeline[len(walk.Timeline)-1].Tick {
					return
				}
				counts = map[v1beta1.ComponentType]int{}
				for c, ir := range view.Replicas {
					for _, serving := range instancesServingRevision(view.Pods[c], ir.Status.UpdateRevision) {
						if serving {
							counts[c]++
						}
					}
				}
			}
			if _, err := replay.Run(context.Background(), walk, replay.Options{Observer: read}); err != nil {
				t.Fatal(err)
			}
			p, d := counts[v1beta1.EngineComponent], counts[v1beta1.DecoderComponent]
			if p != example.prefill || d != example.decode {
				t.Fatalf("rollback reaches %d prefills and %d decoders on version 2, want %d and %d", p, d, example.prefill, example.decode)
			}
		})
	}
}

func beforeFirstRollback(t *testing.T, source *replay.Scenario) *replay.Scenario {
	t.Helper()
	for i, pass := range source.Timeline {
		for j, event := range pass.Events {
			if event.ID == "spec.revision" && event.Variant == "revert" {
				walk := *source
				walk.Timeline = append([]replay.Tick(nil), source.Timeline[:i+1]...)
				walk.Timeline[i].Events = pass.Events[:j]
				return &walk
			}
		}
	}
	t.Fatalf("%s has no rollback", source.Scenario)
	return nil
}

func TestRecordedSurgeRefusalBelongsToItsRequest(t *testing.T) {
	const current = "runtime-11111111"
	const other = "runtime-22222222"
	question := surgeQuestion{tick: 6, side: v1beta1.EngineComponent, earlier: 1, instance: "3", from: "22222222"}
	fresh := liveBudgetWalk{refused: map[surgeQuestion]string{question: "wait for the decoder"}}
	retrying := liveBudgetWalk{
		refused: map[surgeQuestion]string{
			{tick: 6, side: v1beta1.EngineComponent, earlier: 1}: "wait for the decoder",
			question: "wait for the decoder on this revision",
		},
		retry: map[surgeQuestion]retryAnswer{
			{tick: 6, side: v1beta1.EngineComponent, earlier: 1, instance: "3"}: {allowed: true},
			{tick: 6, side: v1beta1.EngineComponent, earlier: 1, instance: "4"}: {reason: "budget spent"},
		},
	}
	for _, tc := range []struct {
		name           string
		retrying       bool
		tick           int
		index, earlier int32
		side           v1beta1.ComponentType
		from           string
		want           string
	}{
		{"same request", false, 6, 3, 1, v1beta1.EngineComponent, other, "wait for the decoder"},
		{"next pass", false, 7, 3, 1, v1beta1.EngineComponent, other, ""},
		{"other Instance", false, 6, 4, 1, v1beta1.EngineComponent, other, ""},
		{"another start", false, 6, 3, 2, v1beta1.EngineComponent, other, ""},
		{"other component", false, 6, 3, 1, v1beta1.DecoderComponent, other, ""},
		{"current version", false, 6, 3, 1, v1beta1.EngineComponent, current, ""},
		{"retry allowed beside a fresh refusal", true, 6, 3, 1, v1beta1.EngineComponent, current, ""},
		{"retry refused with its own reason", true, 6, 4, 1, v1beta1.EngineComponent, current, "budget spent"},
		{"retry allowed from another revision", true, 6, 3, 1, v1beta1.EngineComponent, other, "wait for the decoder on this revision"},
		{"retry refused from another revision", true, 6, 4, 1, v1beta1.EngineComponent, other, ""},
		{"unasked instance reads the fresh refusal", true, 6, 5, 1, v1beta1.EngineComponent, current, "wait for the decoder"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := fresh
			if tc.retrying {
				w = retrying
			}
			got := w.recordedRefusal(tc.tick, tc.side, tc.index, tc.earlier, tc.from, current)
			if got != tc.want {
				t.Errorf("refusal = %q, want %q", got, tc.want)
			}
		})
	}
}

// Two lost prefills share one spare slot. The second recovery waits.
func TestRecoveringPrefillsShareTheSurgeBudget(t *testing.T) {
	tc := scenarioNamed(t, "four-four-bluegreen-surge-one-highest-prefill-crash-as-the-push-lands")
	scenario := *tc.scenario
	scenario.Timeline = append([]replay.Tick(nil), scenario.Timeline[:4]...)
	second := int32(2)
	push := &scenario.Timeline[1]
	loss := replay.TimelineEvent{ID: "member.capacityLost", Variant: "oldRevision",
		Args: replay.EventArgs{Component: "engine", Index: &second}}
	push.Events = append(append([]replay.TimelineEvent(nil), push.Events...), loss)
	pass := &scenario.Timeline[3]
	start := replay.TimelineEvent{ID: "member.surgePodCreated", Args: loss.Args}
	pass.Events = append(append([]replay.TimelineEvent(nil), pass.Events...), start)

	var walk liveBudgetWalk
	walk.readSurgeAnswers(t, tc)
	check := walk.surgeCheck(t)
	_, err := replay.Run(t.Context(), &scenario, replay.Options{
		BeforeSurge: func(v replay.TickView, e replay.TimelineEvent) error { return check(v, e, true) },
	})
	want := "engine Instance 2 with 1 earlier starts: Budget: surge budget 1 exhausted (current 1, in-flight 0, would become 2)"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("the second recovery needs a second surge slot, got %v", err)
	}
}

// A failed prefill may retry while a fresh prefill waits for the decoder.
func TestConfiguredSurgeChecksTheInstanceThatRetries(t *testing.T) {
	tc := scenarioNamed(t, "prefill-decode-surge-failed-first-surges-retry-until-held")
	shape := referenceShape{sides: map[v1beta1.ComponentType]referenceShapeSide{}}
	for side, budget := range failedSurgeShape.budgets {
		shape.sides[side] = referenceShapeSide{strategy: failedSurgeShape.strategy, budget: intstr.FromInt32(budget)}
	}
	walk := liveBudgetWalk{name: tc.name, shape: shape, rules: failedSurgeShape.defaults}
	checkLiveSurgeStarts(t, tc, walk)

	scenario := *tc.scenario
	scenario.Timeline = append([]replay.Tick(nil), scenario.Timeline[:7]...)
	pass := &scenario.Timeline[6]
	pass.Events = append([]replay.TimelineEvent(nil), pass.Events...)
	fresh := int32(1)
	pass.Events[len(pass.Events)-1].Args.Index = &fresh
	check := walk.surgeCheck(t)
	_, err := replay.Run(t.Context(), &scenario, replay.Options{
		BeforeSurge: func(v replay.TickView, e replay.TimelineEvent) error { return check(v, e, true) },
	})
	want := "tick 7 starts engine Instance 1 with 0 earlier starts: Ratio: engine batch 2 waits for decoder batch 1 to serve"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("the fresh prefill must wait for a decoder, got %v", err)
	}
}
