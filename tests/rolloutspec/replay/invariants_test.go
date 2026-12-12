package replay_test

import (
	"flag"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// knownClassesDir holds the lane's record of the finding classes the
// invariant gate allows: per class, what it means and the scenarios the
// goldens show it in. One file per family lists the scenarios, and
// shared.yaml holds the means lines the families share. A class seen
// anywhere else fails the gate.
const knownClassesDir = "known-invariant-classes"

var (
	updateKnownClasses = flag.Bool("update-known-classes", false,
		"rewrite the scenario lists under "+knownClassesDir+"/ from this run, each family's in its own file; the means lines stay as written")
	knownClassesFamily = flag.String("known-classes-family", "",
		"with -update-known-classes, the family file under "+knownClassesDir+"/ that takes the scenarios no file lists yet")
)

// invariantFinding is one finding with the scenario and tick it was made in.
type invariantFinding struct {
	scenario string
	tick     int
	replay.Finding
}

// TestOperatorInvariantsOverTheCorpus replays every scenario with the
// invariant observer on. Two things are proven: the trace is byte-identical
// to the golden, so the observer changes nothing the engine writes; and
// every finding is one the record allows for the scenario it was made in,
// while every record entry is still borne out by a finding. The record is
// read and checked before the replay, so a malformed one fails at once.
func TestOperatorInvariantsOverTheCorpus(t *testing.T) {
	files, record := loadKnownClasses(t, loadScenarios(t))
	ticks, findings := observeInvariants(t)
	classFindings := make([]rolloutspec.ClassFinding, 0, len(findings))
	for _, f := range findings {
		classFindings = append(classFindings, rolloutspec.ClassFinding{Class: f.Class, Scenario: f.scenario, Tick: f.tick})
	}
	if *updateKnownClasses {
		record = rewriteKnownClasses(t, files, classFindings)
	}
	logInvariantClasses(t, record, ticks, findings)
	if breaches := record.Breaches(classFindings); len(breaches) > 0 {
		t.Fatalf("%d finding(s) or record entries outside %s/:\n  %s\n"+
			"a class or scenario is read before it is listed; -update-known-classes rewrites the scenario lists from this run",
			len(breaches), knownClassesDir, strings.Join(breaches, "\n  "))
	}
}

// Engine 0 retries its failed drain and engine 3 starts its replacement on tick 10.
// Neither engine starts another operation when the scheduler binds engine 3's pod.
func TestStoppedScaleUpRecordsTheRetryWithItsReplacement(t *testing.T) {
	requireOneCreateRetry(t, stoppedScaleUp, 10, 3)
	observeWalk(t, stoppedScaleUp, func(view replay.TickView) {
		switch view.Tick {
		case 10:
			if len(view.Commits) != 2 {
				t.Fatalf("expected two engine writes on tick 10, got %d", len(view.Commits))
			}
			peer := view.Commits[0]
			if peer.Index != 0 || peer.Outcome != replay.PreconditionOK || peer.Before == nil || peer.Before.Phase != types.InstancePhaseFailed ||
				peer.After == nil || peer.After.Phase != types.InstancePhaseUpdating || peer.After.Operation == nil ||
				peer.After.Operation.Type != types.InstanceOperationUpdate || peer.After.Operation.Step != types.UpdateStepDrain {
				t.Fatalf("expected engine 0 to retry its failed drain, got %+v", peer)
			}
		case 11:
			if len(view.Commits) != 1 || view.Commits[0].Index != 0 || view.Commits[0].Outcome != replay.PreconditionNoChange || len(view.RetryCommits) != 0 {
				t.Fatalf("expected no change to engine 0 and no retry on tick 11, got %+v and %+v", view.Commits, view.RetryCommits)
			}
		}
	})
}

func TestPodLossAfterADueRetryKeepsOneCreate(t *testing.T) {
	requireSharedCreateRetry(t, "a-new-pod-is-lost-after-a-due-retry", 1, 0)
}

// A stopped rebuild opens its replacement when the retry comes due, on the
// retry record's revision. The pass's update retry spends the record beside
// it, so the replacement shares no write with the retry.
func requireOneCreateRetry(t *testing.T, walk string, tick int, index int32) {
	t.Helper()
	var charges int
	observeWalk(t, walk, func(view replay.TickView) {
		if findings := replay.CheckOwnership(view); len(findings) != 0 {
			t.Fatalf("tick %d reported ownership findings %v, expected none: one attempt spends the retry", view.Tick, findings)
		}
		if view.Tick != tick {
			return
		}
		if len(view.RetryCommits) != 1 {
			t.Fatalf("expected one retry, got %d retry writes", len(view.RetryCommits))
		}
		retry := view.RetryCommits[0]
		if retry.Before == nil || retry.Before.State != types.RetryBlockBackoff || retry.After == nil || retry.After.State != types.RetryBlockRetryInProgress {
			t.Fatalf("expected the delayed retry to start, got %+v", retry)
		}
		for _, row := range view.Commits {
			if row.Index != index || row.Outcome != replay.PreconditionOK {
				continue
			}
			if row.Before == nil || !types.OperationParked(row.Before.Operation) || row.After == nil || row.After.Operation == nil ||
				row.After.Operation.Type != types.InstanceOperationCreate || row.After.Operation.TargetRevision != retry.TargetRevision {
				t.Fatalf("expected a stopped update and its replacement on %s, got row write %+v", retry.TargetRevision, row)
			}
			charges++
		}
	})
	if charges != 1 {
		t.Fatalf("expected one replacement on the retry's revision, found %d", charges)
	}
}

// The ownership check names both operations when Create replaces a stopped update
// and records the retry in the same status write.
func requireSharedCreateRetry(t *testing.T, walk string, tick int, index int32) {
	t.Helper()
	var charges int
	observeWalk(t, walk, func(view replay.TickView) {
		findings := replay.CheckOwnership(view)
		if len(findings) == 0 {
			return
		}
		if view.Tick != tick || len(findings) != 1 || findings[0].Index != index {
			t.Fatalf("tick %d reported ownership findings %v, expected only instance %d on tick %d", view.Tick, findings, index, tick)
		}
		if len(view.Commits) != 1 || len(view.RetryCommits) != 1 {
			t.Fatalf("expected one replacement and one retry, got %d row writes and %d retry writes", len(view.Commits), len(view.RetryCommits))
		}
		row, retry := view.Commits[0], view.RetryCommits[0]
		if row.Index != index || row.Outcome != replay.PreconditionOK || row.Batch != retry.Batch {
			t.Fatalf("instance %d had outcome %s in write %d, retry was in write %d", row.Index, row.Outcome, row.Batch, retry.Batch)
		}
		if row.Before == nil || !types.OperationParked(row.Before.Operation) || row.After == nil || row.After.Operation == nil ||
			row.After.Operation.Type != types.InstanceOperationCreate || row.After.Operation.TargetRevision != retry.TargetRevision {
			t.Fatalf("expected a stopped update and its replacement on %s, got row write %+v", retry.TargetRevision, row)
		}
		if retry.Before == nil || retry.Before.State != types.RetryBlockBackoff || retry.After == nil || retry.After.State != types.RetryBlockRetryInProgress {
			t.Fatalf("expected the replacement to start the delayed retry, got %+v", retry)
		}
		charges++
	})
	if charges != 1 {
		t.Fatalf("expected one replacement that spent the retry, found %d", charges)
	}
}

func init() {
	servingMinimumHeld("TestOperatorInvariantsOverTheCorpus", "replay.CheckCapacity",
		"counts the pods Ready, serving and in a routed rotation on every tick, against the replicas less the resolved maxUnavailable; the record allows no finding of it on these walks.",
		capacityHeldWalks, capacityRefusesAnEmptyRotation)
}

const stoppedScaleUp = "scale-up-under-a-roll-stopped-rebuild-lost-is-rebuilt-under-the-roll"

// Three engines start in rotation. While the fourth is rebuilt, one of the three can drain.
// When the fourth enters rotation, three engines must serve again.
func stoppedScaleUpCapacity(view replay.TickView) string {
	serving := 0
	fourth := false
	opts := replay.DefaultOptions()
	for index, pods := range view.Pods {
		if index < 0 || index >= view.Spec.Replicas {
			continue
		}
		for _, pod := range pods {
			ordinal, ok := query.InstanceIdxFromLabels(pod)
			revision := query.RevisionFromPod(pod)
			service := query.PerRevisionServiceName(opts.OwnerName, opts.Component, revision.Hash())
			if ok && ordinal == index && !revision.IsZero() && query.RoutedRunner(pod) && pod.DeletionTimestamp == nil &&
				servesRouted(view, pod) && view.Routed[pod.Name] == service {
				serving++
				if index == 3 {
					fourth = true
				}
				break
			}
		}
	}
	minimum := 3
	// The walk puts engine 3 into its Service on tick 13. Losing it later spends an outage.
	if !fourth && view.Tick < 13 {
		minimum = 2
	}
	if serving < minimum {
		return fmt.Sprintf("tick %d has %d engines serving traffic and needs %d", view.Tick, serving, minimum)
	}
	return ""
}

func TestStoppedScaleUpKeepsServingEngines(t *testing.T) {
	var ticks int
	observeWalk(t, stoppedScaleUp, func(view replay.TickView) {
		ticks++
		if view.Tick != ticks {
			t.Fatalf("expected tick %d, got %d", ticks, view.Tick)
		}
		if problem := stoppedScaleUpCapacity(view); problem != "" {
			t.Error(problem)
		}
	})
	if ticks != 26 {
		t.Fatalf("expected 26 rollout ticks, saw %d", ticks)
	}
}

func TestStoppedScaleUpKeepsTheMinimumAfterTheFourthEngineServes(t *testing.T) {
	var examined bool
	observeWalk(t, stoppedScaleUp, func(view replay.TickView) {
		if view.Tick != 14 {
			return
		}
		examined = true
		view.Routed = maps.Clone(view.Routed)
		for _, pod := range view.Pods[3] {
			delete(view.Routed, pod.Name)
		}
		if problem := stoppedScaleUpCapacity(view); problem != "tick 14 has 2 engines serving traffic and needs 3" {
			t.Errorf("removing the fourth engine's endpoint produced %q", problem)
		}
	})
	if !examined {
		t.Fatal("the replay ended before tick 14")
	}
}

func TestStoppedScaleUpCountsDistinctServingEngines(t *testing.T) {
	observeWalk(t, stoppedScaleUp, func(view replay.TickView) {
		if view.Tick != 12 {
			return
		}
		pod := view.Pods[1][0]
		wrongService := view
		wrongService.Routed = maps.Clone(view.Routed)
		wrongService.Routed[pod.Name] = "other-service"
		duplicate := view
		duplicate.Pods = maps.Clone(view.Pods)
		duplicate.Pods[1] = view.Pods[2]
		terminal := view
		terminal.Pods = maps.Clone(view.Pods)
		failedPod := pod.DeepCopy()
		failedPod.Status.Phase = corev1.PodFailed
		terminal.Pods[1] = []*corev1.Pod{failedPod}
		for name, broken := range map[string]replay.TickView{"other service": wrongService, "duplicate engine": duplicate, "failed pod": terminal} {
			if stoppedScaleUpCapacity(broken) == "" {
				t.Errorf("%s counted as a second serving engine", name)
			}
		}
	})
}

func init() {
	servingMinimumHeld("TestStoppedScaleUpKeepsServingEngines", "stoppedScaleUpCapacity",
		"counts distinct engines serving traffic on each tick, including the three ticks while the replacement starts.",
		func() []string { return []string{stoppedScaleUp} }, stoppedScaleUpRefusesAnotherLoss)
}

func stoppedScaleUpRefusesAnotherLoss(t *testing.T) []string {
	var problems []string
	observeWalk(t, stoppedScaleUp, func(view replay.TickView) {
		if view.Tick != 12 {
			return
		}
		view.Routed = maps.Clone(view.Routed)
		for _, pod := range view.Pods[1] {
			delete(view.Routed, pod.Name)
		}
		if problem := stoppedScaleUpCapacity(view); problem != "" {
			problems = append(problems, problem)
		}
	})
	return problems
}

// capacityHeldWalks are the walks on which the capacity invariant can
// fail: at least one tick's spec leaves a serving minimum above zero,
// and the record allows no capacity class on the walk. A walk the
// record lists under a capacity class is one whose golden shows the
// minimum missed, so the invariant holds nothing there.
func capacityHeldWalks() []string {
	files, err := rolloutspec.LoadKnownInvariantClassesDir(knownClassesDir)
	if err != nil {
		return nil
	}
	record, err := files.Merged()
	if err != nil {
		return nil
	}
	allowed := map[string]bool{}
	for _, class := range record.Classes {
		if strings.HasPrefix(class.Class, replay.InvariantCapacity+"/") {
			for _, scenario := range class.Scenarios {
				allowed[scenario] = true
			}
		}
	}
	var out []string
	for _, name := range walksAsked(func(r *observedReplay) bool { return r.hasMinimum }) {
		// These rollbacks require every worker. The budget test counts their complete gangs.
		requiresWorkers := slices.ContainsFunc(rollbackGangBudgets, func(row rollBudget) bool { return row.name == name })
		if !allowed[name] && !requiresWorkers {
			out = append(out, name)
		}
	}
	return out
}

// tickRequiresServingPods reports a tick whose spec leaves a serving
// minimum above zero: the capacity invariant, asked about that spec
// with no pod at all, finds the minimum missed.
func tickRequiresServingPods(spec replay.TickSpec) bool {
	return len(replay.CheckCapacity(replay.TickView{Spec: spec})) > 0
}

// capacityRefusesAnEmptyRotation replays a held walk with no pod in a
// routed rotation and returns what the record makes of the invariant's
// findings on it: a finding the record does not allow fails the corpus
// test.
func capacityRefusesAnEmptyRotation(t *testing.T) []string {
	held := capacityHeldWalks()
	if len(held) == 0 {
		return nil
	}
	walk := held[0]
	_, record := loadKnownClasses(t, loadScenarios(t))
	var findings []rolloutspec.ClassFinding
	observeWalk(t, walk, func(view replay.TickView) {
		view.Routed = nil
		for _, f := range replay.CheckCapacity(view) {
			findings = append(findings, rolloutspec.ClassFinding{Class: f.Class, Scenario: walk, Tick: view.Tick})
		}
	})
	var out []string
	for _, breach := range record.Breaches(findings) {
		if strings.Contains(breach, " on scenario "+walk+" ") {
			out = append(out, breach)
		}
	}
	return out
}

// rewriteKnownClasses writes the run's findings into the family files and
// returns the record the directory then reads as. It fails when a class
// or reading the run shows has no means line, and it names each one with
// the file that takes its line.
func rewriteKnownClasses(t *testing.T, files *rolloutspec.KnownClassesDir, findings []rolloutspec.ClassFinding) *rolloutspec.KnownInvariantClasses {
	t.Helper()
	if err := files.Replace(findings, *knownClassesFamily); err != nil {
		t.Fatalf("%v\n-known-classes-family=<family> names the file a scenario new to the record is listed in", err)
	}
	if err := files.Save(); err != nil {
		t.Fatal(err)
	}
	record, err := files.Merged()
	if err != nil {
		t.Fatalf("the scenario lists under %s/ are rewritten from this run, and these means lines are to write by hand:\n%v", knownClassesDir, err)
	}
	t.Logf("rewrote the scenario lists under %s/ from this run", knownClassesDir)
	return record
}

// loadKnownClasses reads the lane's family files and refuses one that is
// malformed or names a scenario the lane does not have, before any
// scenario is replayed. A run that rewrites the scenario lists starts
// from the record as it is, since the rewrite drops a stale name.
func loadKnownClasses(t *testing.T, scenarios []loaded) (*rolloutspec.KnownClassesDir, *rolloutspec.KnownInvariantClasses) {
	t.Helper()
	files, err := rolloutspec.LoadKnownInvariantClassesDir(knownClassesDir)
	if err != nil {
		t.Fatal(err)
	}
	record, err := files.Merged()
	if err != nil {
		t.Fatal(err)
	}
	if *updateKnownClasses {
		return files, record
	}
	names := make(map[string]bool, len(scenarios))
	for _, tc := range scenarios {
		names[tc.name] = true
	}
	if unknown := record.UnknownScenarios(func(name string) bool { return names[name] }); len(unknown) > 0 {
		t.Fatalf("%d record entries under %s/ name no scenario of this lane:\n  %s\n"+
			"-update-known-classes rewrites the scenario lists from a run",
			len(unknown), knownClassesDir, strings.Join(unknown, "\n  "))
	}
	return files, record
}

// observeInvariants reads the invariant findings off every scenario's
// replay, in scenario order, and returns the ticks checked and the
// findings.
func observeInvariants(t *testing.T) (int, []invariantFinding) {
	t.Helper()
	ticks := 0
	var findings []invariantFinding
	eachObservedReplay(t, func(_ *testing.T, _ loaded, r *observedReplay) {
		ticks += r.ticks
		findings = append(findings, r.invariants...)
	})
	return ticks, findings
}

// logInvariantClasses writes one block per class: its count, what the
// record says it means, where it was seen and one example detail.
func logInvariantClasses(t *testing.T, record *rolloutspec.KnownInvariantClasses, ticks int, findings []invariantFinding) {
	t.Helper()
	byClass := map[string][]invariantFinding{}
	for _, finding := range findings {
		byClass[finding.Class] = append(byClass[finding.Class], finding)
	}
	t.Logf("operator invariants over the replay corpus: %d ticks checked, %d findings in %d classes",
		ticks, len(findings), len(byClass))
	classes := make([]string, 0, len(byClass))
	for class := range byClass {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	for _, class := range classes {
		list := byClass[class]
		where := map[string]int{}
		for _, finding := range list {
			where[fmt.Sprintf("%s@%d", finding.scenario, finding.tick)]++
		}
		places := make([]string, 0, len(where))
		for place := range where {
			places = append(places, place)
		}
		sort.Strings(places)
		note, known := record.Means(class)
		if !known {
			note = "NOT IN THE RECORD"
		}
		t.Logf("class %s (%d): %s\n  where: %s\n  e.g. %s",
			class, len(list), note, strings.Join(places, " "), list[0].Detail)
	}
}
