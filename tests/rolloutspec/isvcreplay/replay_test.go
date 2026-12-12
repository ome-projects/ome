package isvcreplay_test

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/validation"
)

// TestReplayMatchesGolden is the behavior lock of the InferenceService
// pass: every scenario is replayed against the controller's stages at this
// commit and its trace compared byte for byte with the recorded one. A
// diff is either the point of the change, recorded with a table cell
// change or an intentional note in the same commit, or a regression.
//
// The scenarios run in parallel: every replay builds its own driver, fake
// apiserver and clock from the parsed scenario, which no run writes to, so
// one scenario's run never sees another's state. Run with -update to
// rewrite the goldens from the current engine; that rewrite stays serial
// because it writes files.
func TestReplayMatchesGolden(t *testing.T) {
	shard := scenarioShard(t)
	for i, tc := range loadScenarios(t) {
		if !shard.Owns(i) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			if !*update {
				t.Parallel()
			}
			got := runScenario(t, tc.scenario)
			if *update {
				if err := os.MkdirAll(filepath.Dir(tc.golden), 0o755); err != nil {
					t.Fatalf("create golden dir: %v", err)
				}
				if err := os.WriteFile(tc.golden, []byte(got), 0o644); err != nil {
					t.Fatalf("write golden: %v", err)
				}
				return
			}
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden (re-run with -update to record it): %v\ntrace:\n%s", err, got)
			}
			if got != string(want) {
				t.Fatalf("trace differs from %s\n--- want ---\n%s--- got ---\n%s", tc.golden, want, got)
			}
		})
	}
}

func TestOneLeaderExitAtTheTimedCanaryDeadline(t *testing.T) {
	base := scenarioNamed(t, "prefill-leader-restarts-during-a-timed-canary-scale-up").scenario
	for _, tc := range []struct {
		name       string
		untilExit  string
		advanced   bool
		stepAtExit int32
	}{
		{"during the last second", "19s", false, 0},
		{"at the deadline", "20s", false, 0},
		{"after the deadline before the next pass", "21s", false, 0},
		{"after the next step starts", "1s", true, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := *base
			s.Timeline = slices.Clone(base.Timeline[:15])
			if tc.advanced {
				s.Timeline[8].Events = []replay.TimelineEvent{{ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: "20s"}}}
			}
			exitTick := &s.Timeline[9]
			exitTick.Events = slices.Clone(exitTick.Events)
			exitTick.Events[0].Args.Duration = tc.untilExit
			steps := canaryStepsAfterLeaderExit(t, &s)
			// Read the step at the exit, then after 19 and 20 seconds of recovery.
			if want := []int32{tc.stepAtExit, tc.stepAtExit, 1}; !slices.Equal(steps, want) {
				t.Fatalf("steps at the exit and after recovery = %v, want %v", steps, want)
			}
		})
	}
}

func canaryStepsAfterLeaderExit(t *testing.T, s *replay.Scenario) []int32 {
	t.Helper()
	var steps []int32
	var leader types.UID
	opts := replay.DefaultOptions()
	opts.Observer = func(v replay.TickView) {
		if v.Tick == 8 {
			leader = checkPrefillGangRestarts(t, v, 0)
		}
		if v.Tick == 10 && checkPrefillGangRestarts(t, v, 1) != leader {
			t.Fatal("the restarted leader has a different pod UID from the serving leader")
		}
		if v.Tick == 11 || v.Tick == 12 {
			checkFourthPrefill(t, v)
		}
		if v.Tick == 12 && checkPrefillGangRestarts(t, v, 1) != leader {
			t.Fatal("the recovering prefill leader changed before the scale-up")
		}
		if v.Tick != 10 && v.Tick != 14 && v.Tick != 15 {
			return
		}
		row := memberRow(v, memberInstance{v1beta1.EngineComponent, 2})
		if row == nil || row.LastFailure == nil || row.LastFailure.Reason != workloadtypes.WaitingReasonUnschedulable {
			t.Fatalf("at tick %d the prefill replica lost the scheduling refusal for gang 2", v.Tick)
		}
		cs := rollout.CanaryStatusFor(&v.Service.Status, v1beta1.EngineComponent)
		if cs == nil {
			t.Fatalf("the prefill canary has no status at tick %d", v.Tick)
		}
		if cs.Failed != nil {
			t.Fatalf("one leader exit after a scheduling wait held step %d at tick %d with reason %s", cs.CurrentStep, v.Tick, cs.Failed.Reason)
		}
		steps = append(steps, cs.CurrentStep)
	}
	if _, err := replay.Run(t.Context(), s, opts); err != nil {
		t.Fatal(err)
	}
	return steps
}

func checkFourthPrefill(t *testing.T, v replay.TickView) {
	t.Helper()
	row := memberRow(v, memberInstance{v1beta1.EngineComponent, 3})
	if v.Tick == 11 {
		if row != nil {
			t.Fatal("the replica published a fourth prefill before it received the new count")
		}
		return
	}
	if row == nil || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationCreate {
		t.Fatalf("the replica has no create operation for the fourth prefill at tick %d", v.Tick)
	}
	ir := v.Replicas[v1beta1.EngineComponent]
	stable := query.RevisionFromName(ir.Status.CurrentRevision).Hash()
	pods := query.IndexPodsByName(v.Pods[v1beta1.EngineComponent])
	for _, role := range []string{"leader", "worker"} {
		name := v.Service.Name + "-engine-3-" + role + "-0"
		if pod := pods[name]; pod == nil || pod.UID == "" || pod.Labels[query.LabelRevisionHash] != stable {
			t.Fatalf("the replica must create %s on the stable revision before the leader recovers", name)
		}
	}
}

func checkPrefillGangRestarts(t *testing.T, v replay.TickView, leaderRestarts int32) types.UID {
	t.Helper()
	pods := query.IndexPodsByName(v.Pods[v1beta1.EngineComponent])
	target := query.RevisionFromName(v.Replicas[v1beta1.EngineComponent].Status.UpdateRevision).Hash()
	var leader types.UID
	for role, restarts := range map[string]int32{"leader": leaderRestarts, "worker": 0} {
		name := v.Service.Name + "-engine-2-" + role + "-0"
		pod := pods[name]
		if pod == nil || pod.UID == "" || pod.Labels[query.LabelRevisionHash] != target {
			t.Fatalf("tick %d needs an updated pod named %s", v.Tick, name)
		}
		i := slices.IndexFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool { return s.Name == constants.MainContainerName })
		if i < 0 || pod.Status.ContainerStatuses[i].RestartCount != restarts || podreadiness.IsPodReady(pod) != (restarts == 0) {
			t.Fatalf("tick %d needs %s with %d restarts and Ready=%t", v.Tick, name, restarts, restarts == 0)
		}
		if role == "leader" {
			leader = pod.UID
		}
	}
	return leader
}

// Refusing the second write leaves the first completed status visible at the end of the tick.
func refuseSecondStatusWrite(t *testing.T, original *replay.Scenario, at int) *replay.Scenario {
	t.Helper()
	scenario := *original
	scenario.Timeline = slices.Clone(original.Timeline)
	for i, tick := range original.Timeline {
		if tick.Tick == at {
			conflict := replay.TimelineEvent{ID: "api.conflict", Args: replay.EventArgs{Write: 2, Count: retry.DefaultRetry.Steps}}
			scenario.Timeline[i].Events = append(slices.Clone(tick.Events), conflict)
			return &scenario
		}
	}
	t.Fatalf("scenario %s has no tick %d", original.Scenario, at)
	return nil
}

func TestCompletedGangRolloutPublishesTrafficOnItsTarget(t *testing.T) {
	walk := scenarioNamed(t, "one-gang-finishes-after-traffic-reaches-its-new-version")
	t.Run("both writes succeed", func(t *testing.T) {
		checkCompletedGangTraffic(t, walk.scenario)
	})
	t.Run("only the first write succeeds", func(t *testing.T) {
		checkCompletedGangTraffic(t, refuseSecondStatusWrite(t, walk.scenario, 10))
	})
}

func checkCompletedGangTraffic(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var runID, stable, target string
	var waited, completed bool
	_, err := replay.Run(t.Context(), scenario, replay.Options{CheckRecreateStarts: true, Observer: func(v replay.TickView) {
		run := v.Service.Status.Rollout
		if v.Run.Opened {
			if runID != "" || run == nil || run.ActiveRun == nil || len(v.Run.Targets) != 1 || v.Run.Targets[0].Component != v1beta1.EngineComponent {
				t.Fatalf("tick %d opened an unexpected run on %v", v.Tick, v.Run.Targets)
			}
			runID, stable, target = run.ActiveRun.RunID, v.Run.Targets[0].StableRevision, v.Run.Targets[0].Revision
		}
		traffic := sharesAboveZero(v.Service.Status.Components[v1beta1.EngineComponent].Traffic)
		if v.Tick == 9 {
			listed := readyRoutingUIDs(v, v.Services, v.EndpointSlices)
			previous := coordination.PerRevisionServiceName(v.Service.Name, v1beta1.EngineComponent, stable)
			if len(listed) != 0 || len(traffic) != 1 || traffic[0].Percent != 100 || traffic[0].RevisionName != previous {
				t.Errorf("tick %d has listed pods %v and traffic %v while the new leader waits for its endpoint", v.Tick, listed, traffic)
			}
			waited = run != nil && run.ActiveRun != nil && run.ActiveRun.RunID == runID
		}
		if runID == "" || run == nil || run.ActiveRun != nil || run.LastRun == nil {
			if v.Tick == 10 {
				t.Error("the new leader is listed on tick 10 and its rollout has not completed")
			}
			return
		}
		recorded := run.LastRun.TargetRevisions
		if run.LastRun.RunID != runID || run.LastRun.Outcome != v1beta1.RolloutRunCompleted ||
			len(recorded) != 1 || recorded[0].Component != v1beta1.EngineComponent || recorded[0].Revision != target {
			t.Fatalf("tick %d recorded %+v for engine run %s", v.Tick, run.LastRun, runID)
		}
		next := coordination.PerRevisionServiceName(v.Service.Name, v1beta1.EngineComponent, target)
		if len(traffic) != 1 || traffic[0].Percent != 100 || traffic[0].RevisionName != next {
			t.Errorf("tick %d completed run %s for %s with traffic %v, want 100%% on its target", v.Tick, runID, target, traffic)
		}
		completed = true
	}})
	if err != nil || !waited || !completed {
		t.Fatalf("engine run %q waited for its endpoint: %t, completed: %t, replay error: %v", runID, waited, completed, err)
	}
}

func TestRuntimeEditWhenReadyPodsRunAheadOfTheSavedVersion(t *testing.T) {
	cases := []struct {
		walk string
		tick int
	}{
		{"runtime-edit-refused-on-each-record-shape", 6},
		{"runtime-sync-on-each-record-shape", 7},
	}
	for _, tc := range cases {
		t.Run(tc.walk, func(t *testing.T) {
			seen := false
			observeWalk(t, tc.walk, func(view replay.TickView) {
				if view.Tick != tc.tick {
					return
				}
				seen = true
				rep := view.Replicas[v1beta1.EngineComponent]
				if rep == nil || rep.Status.Replicas != 3 || rep.Status.UpdatedReplicas != 2 {
					t.Fatal("the runtime edit needs two updated engines and one on the earlier version")
				}
				cs := view.Service.Status.Components[v1beta1.EngineComponent]
				saved := query.RevisionFromName(cs.LatestRolledoutRevision).Hash()
				ready := query.RevisionFromName(cs.LatestReadyRevision).Hash()
				if saved == "" || ready == "" || saved == ready ||
					saved != query.RevisionFromName(rep.Status.CurrentRevision).Hash() ||
					ready != query.RevisionFromName(rep.Status.UpdateRevision).Hash() {
					t.Errorf("runtime edit found saved %q and ready %q, want current %q and target %q",
						cs.LatestRolledoutRevision, cs.LatestReadyRevision, rep.Status.CurrentRevision, rep.Status.UpdateRevision)
				}
			})
			if !seen {
				t.Fatalf("the runtime edit did not run on tick %d", tc.tick)
			}
		})
	}
}

func TestAPushSavesTheFinishedCanaryWithItsRun(t *testing.T) {
	for _, action := range []string{"status write refused", "plan gains a step", "rollback before the next run", "an older service status"} {
		t.Run(action, func(t *testing.T) {
			s := interruptedCutover(t, action)
			var opened, rolledBack bool
			_, err := replay.Run(context.Background(), s, replay.Options{Observer: func(v replay.TickView) {
				status := v.Service.Status.Rollout
				if status == nil || status.LastRun == nil {
					return
				}
				engine := v.Service.Status.Components[v1beta1.EngineComponent]
				rolledBack = status.LastRun.Outcome == v1beta1.RolloutRunRolledBack && engine.RolloutPhase == v1beta1.RolloutPhaseRolledBack
				if status.LastRun.Outcome == v1beta1.RolloutRunCompleted {
					checkFinishedEngineRevisions(t, v)
					opened = opened || v.Run.Opened
				}
			}})
			if err != nil || !opened || action == "rollback before the next run" && !rolledBack {
				t.Fatalf("new run opened %t, rollback completed %t, error %v", opened, rolledBack, err)
			}
		})
	}
}

func checkFinishedEngineRevisions(t *testing.T, v replay.TickView) {
	t.Helper()
	targets := v.Service.Status.Rollout.LastRun.TargetRevisions
	if len(targets) != 1 || targets[0].Component != v1beta1.EngineComponent {
		t.Fatalf("tick %d: finished run targets %v, want one engine revision", v.Tick, targets)
	}
	target := targets[0]
	engine := v.Service.Status.Components[v1beta1.EngineComponent]
	if query.RevisionFromName(engine.LatestRolledoutRevision).Hash() != target.Revision ||
		query.RevisionFromName(engine.PreviousRolledoutRevision).Hash() != target.StableRevision {
		t.Errorf("tick %d: finished engine was %+v, saved history is %+v", v.Tick, target, engine)
	}
	if !v.Run.Opened {
		return
	}
	if len(v.Run.Targets) != 1 || v.Run.Targets[0].StableRevision != target.Revision {
		t.Errorf("tick %d: new run targets %v, want fallback %s", v.Tick, v.Run.Targets, target.Revision)
	}
}

const scaleAfterPlanChange = "an older read after a change to a rolling update"

func interruptedCutover(t *testing.T, action string) *replay.Scenario {
	t.Helper()
	s := *scenarioNamed(t, "push-after-the-cutover-carries-a-collected-stable").scenario
	s.Timeline = slices.Clone(s.Timeline)
	push := -1
	for i, tick := range s.Timeline {
		var events []replay.TimelineEvent
		for _, event := range tick.Events {
			if event.ID == "spec.revision" && event.Args.Image == "registry.example.com/runtime:v3" {
				push = i
			}
			// A retained version 1 exposes stale history when the next run opens.
			if event.ID == "verb.rollback" || event.ID == "cr.collected" && action != "rollback before the next run" {
				continue
			}
			events = append(events, event)
		}
		s.Timeline[i].Events = events
	}
	if push < 0 || push+1 >= len(s.Timeline) {
		t.Fatal("the walk needs a pass after the push to version 3")
	}
	closeTick := &s.Timeline[push+1]
	switch action {
	case "status write refused":
		closeTick.Events = append(closeTick.Events, replay.TimelineEvent{ID: "api.conflict", Args: replay.EventArgs{Write: 2, Count: 10}})
	case "an older service status":
		closeTick.Events = append(closeTick.Events,
			replay.TimelineEvent{ID: "record.legacy", Variant: replay.FailedPhaseWithoutReason, Args: replay.EventArgs{Component: "engine"}},
			replay.TimelineEvent{ID: "ctrl.staleRead"})
	case "scale with a fresh service read", "scale with an older service read":
		scaleAfterOneEngineStops(t, &s, push, action == "scale with an older service read")
	case scaleAfterPlanChange:
		scaleAfterOneEngineStops(t, &s, push, true)
		group := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, RollingUpdate: &v1beta1.GroupRollingUpdate{}}
		edit := replay.TimelineEvent{ID: "spec.planEdit", Args: replay.EventArgs{Groups: []v1beta1.RolloutGroup{group}}}
		s.Timeline[push].Events = append(s.Timeline[push].Events, edit)
		// The run opens before the replica summary and the service's progress reach storage.
		closeTick.Events = append(closeTick.Events, replay.TimelineEvent{ID: "api.conflict", Args: replay.EventArgs{Write: 2, Count: 10}})
	case "rollback before the next run":
		closeTick.Events = append(closeTick.Events, replay.TimelineEvent{ID: "verb.rollback"})
	case "plan gains a step":
		group := s.Initial.Service.Groups[0].DeepCopy()
		first := group.Canary.Steps[0]
		first.Traffic = 5
		group.Canary.Steps = append([]v1beta1.RolloutGroupStep{first}, group.Canary.Steps...)
		edit := replay.TimelineEvent{ID: "spec.planEdit", Args: replay.EventArgs{Groups: []v1beta1.RolloutGroup{*group}}}
		s.Timeline[push].Events = append([]replay.TimelineEvent{edit}, s.Timeline[push].Events...)
	}
	return &s
}

func scaleAfterOneEngineStops(t *testing.T, s *replay.Scenario, push int, older bool) {
	t.Helper()
	if push+2 >= len(s.Timeline) {
		t.Fatal("the scale needs a pass after version 3 opens")
	}
	s.Initial.Service.Components = maps.Clone(s.Initial.Service.Components)
	engine := s.Initial.Service.Components["engine"]
	engine.ExternalScaler = true
	s.Initial.Service.Components["engine"] = engine

	one := int32(1)
	loss := &s.Timeline[push+1]
	loss.Events = append(loss.Events, replay.TimelineEvent{ID: "member.capacityLost", Args: replay.EventArgs{
		Component: "engine", Index: &one, Image: "registry.example.com/runtime:v2",
	}})
	scale := &s.Timeline[push+2]
	scale.Events = append(scale.Events, replay.TimelineEvent{ID: replay.ReplicaScale, Args: replay.EventArgs{Component: "engine", To: &one}})
	if older {
		scale.Events = append(scale.Events, replay.TimelineEvent{ID: "ctrl.staleRead", Variant: "missesOpen"})
	}
}

func TestAScaleKeepsTheRunOpenedAfterAnEngineStoppedServing(t *testing.T) {
	for _, action := range []string{"scale with a fresh service read", "scale with an older service read", scaleAfterPlanChange} {
		t.Run(action, func(t *testing.T) {
			scenario := interruptedCutover(t, action)
			var stable, opened, afterScale string
			_, err := replay.Run(t.Context(), scenario, replay.Options{Observer: func(v replay.TickView) {
				switch v.Tick {
				case 1:
					ir := v.Replicas[v1beta1.EngineComponent]
					stable = query.RevisionFromName(ir.Status.CurrentRevision).Hash()
				case 11:
					opened = checkRunWithOneEngineServing(t, v, stable, 2)
					groups := v.Service.Status.Rollout.ActiveRun.Plan.Groups
					if action == scaleAfterPlanChange && (len(groups) != 1 || groups[0].Group.RollingUpdate == nil) {
						t.Fatalf("the version 3 run needs a rolling update, got %v", groups)
					}
				case 12:
					afterScale = checkRunWithOneEngineServing(t, v, stable, 1)
				}
			}})
			if err != nil || stable == "" || opened == "" || afterScale != opened {
				t.Fatalf("version 1 was %q, run before scale %q, after scale %q, error %v", stable, opened, afterScale, err)
			}
		})
	}
}

func checkRunWithOneEngineServing(t *testing.T, v replay.TickView, stable string, desired int32) string {
	t.Helper()
	const engine = v1beta1.EngineComponent
	ir := v.Replicas[engine]
	if ir == nil || ir.Spec.Replicas == nil || *ir.Spec.Replicas != desired || ir.Status.ServingReplicas != 1 {
		t.Fatalf("pass %d needs one serving engine and %d requested", v.Tick, desired)
	}
	state := v.Service.Status.Rollout
	if state == nil || state.LastRun == nil {
		t.Fatalf("pass %d lost the result of version 2", v.Tick)
	}
	history := v.Service.Status.Components[engine]
	if state.ActiveRun == nil || state.LastRun.Outcome != v1beta1.RolloutRunSuperseded {
		t.Fatalf("pass %d needs the version 3 run, last outcome %s, latest %q, previous %q",
			v.Tick, state.LastRun.Outcome, history.LatestRolledoutRevision, history.PreviousRolledoutRevision)
	}
	targets := state.ActiveRun.TargetRevisions
	target := query.RevisionFromName(ir.Status.UpdateRevision).Hash()
	if len(targets) != 1 || targets[0].Component != engine || targets[0].Revision != target || targets[0].StableRevision != stable {
		t.Fatalf("pass %d engine targets %v, want version %s with fallback %s", v.Tick, targets, target, stable)
	}
	if query.RevisionFromName(history.LatestRolledoutRevision).Hash() != stable || history.PreviousRolledoutRevision != "" {
		t.Fatalf("pass %d latest %q, previous %q, want only version %s", v.Tick, history.LatestRolledoutRevision, history.PreviousRolledoutRevision, stable)
	}
	return state.ActiveRun.RunID
}

// TestNoOrphanGoldens keeps a deleted or renamed scenario from leaving a
// golden behind that reads like coverage.
func TestNoOrphanGoldens(t *testing.T) {
	expected := map[string]struct{}{}
	for _, tc := range loadScenarios(t) {
		expected[filepath.Base(tc.golden)] = struct{}{}
	}
	found, err := filepath.Glob(filepath.Join("golden", "*.trace"))
	if err != nil {
		t.Fatalf("glob goldens: %v", err)
	}
	for _, path := range found {
		if _, ok := expected[filepath.Base(path)]; !ok {
			t.Errorf("%s has no scenario; delete it or restore the scenario it belongs to", path)
		}
	}
	if len(found) != len(expected) {
		t.Errorf("golden count %d does not match scenario count %d", len(found), len(expected))
	}
}

func TestCanaryBudgetWaitFollowsTheReplicaPlan(t *testing.T) {
	var previous replay.TickView
	sawBudget := false
	observeWalk(t, "canary-first-step-waits-behind-the-budget-a-down-stable-instance-spends", func(view replay.TickView) {
		ir := view.Replicas[v1beta1.EngineComponent]
		if h := ir.Status.RolloutHold; h != nil && h.Gate == v1beta1.RolloutHoldGateBudget {
			if ok, _, reason := coordination.EvaluateReplicaPlanGate(previous.Service, ir); !ok {
				t.Errorf("tick %d reported a budget before the replica could ask it: %s", view.Tick, reason)
			}
			if !strings.Contains(h.Reason, "Instance 0 not serving") {
				t.Errorf("tick %d dropped the instance named by the replica's budget: %s", view.Tick, h.Reason)
			}
			sawBudget = true
		}
		previous = view
	})
	if !sawBudget {
		t.Fatal("the replica never reported the budget after the run opened")
	}
}

func TestCanaryWaitsForBackoffOnlyAfterARestart(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !stagesCanaryCrash(tc.scenario) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			waited := false
			observeWalk(t, tc.name, func(view replay.TickView) {
				if checkCanaryBackoff(t, view) {
					waited = true
				}
			})
			if !waited {
				t.Error("the runner never waited in backoff after crashing")
			}
		})
	}
}

func checkCanaryBackoff(t *testing.T, view replay.TickView) bool {
	t.Helper()
	waited := false
	for _, pods := range view.Pods {
		for _, pod := range pods {
			for _, cs := range pod.Status.ContainerStatuses {
				if cs.Name != constants.MainContainerName || cs.State.Waiting == nil || cs.State.Waiting.Reason != constants.StateReasonCrashLoopBackOff {
					continue
				}
				waited = true
				if cs.RestartCount == 0 {
					t.Errorf("tick %d: %s waits in backoff before its first restart", view.Tick, pod.Name)
				}
			}
		}
	}
	return waited
}

func stagesCanaryCrash(s *replay.Scenario) bool {
	for _, tick := range s.Timeline {
		for _, ev := range tick.Events {
			if ev.ID == "pod.canaryCrashed" {
				return true
			}
		}
	}
	return false
}

func TestCanaryRecoveryWalksDeclareConcurrentGroups(t *testing.T) {
	for _, name := range []string{
		"second-canary-unit-mid-flight-takes-the-lost-run-over-in-place",
		"one-rollback-verb-reaches-the-first-of-two-serving-canary-units",
	} {
		t.Run(name, func(t *testing.T) {
			s := scenarioNamed(t, name).scenario
			var service *v1beta1.InferenceService
			_, err := replay.Run(t.Context(), s, replay.Options{Observer: func(tick replay.TickView) {
				if tick.Tick == 1 {
					service = tick.Service
				}
			}})
			if err != nil || service == nil {
				t.Fatalf("initial service missing: %v", err)
			}
			if err := validation.ValidateRolloutOrderingEnforced(&service.Spec); err != nil {
				t.Error(err)
			}
			if err := validation.ValidateCanary(&service.Spec); err != nil {
				t.Error(err)
			}
		})
	}
}
