package replay_test

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TestReplayMatchesGolden is the behavior lock itself: every scenario is
// replayed against the engine at this commit and its trace compared
// byte-for-byte with the recorded one. A diff means the engine writes
// something different than it did when the golden was captured — which is
// either the point of the change, and the golden is updated with a table
// cell change or an `intentional:` note in the same commit, or a
// regression.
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

func TestRebuiltInstanceSchedulesRetryRecordCheck(t *testing.T) {
	const walk = "four-instances-fresh-pod-missing-key-put-back-in-time-recreate-on-restart"
	data, err := os.ReadFile(filepath.Join("scenarios", walk+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse(data, vocabularyOf(t))
	if err != nil {
		t.Fatal(err)
	}
	trace := runScenario(t, scenario)
	// Five seconds after the last of four Instances returns, 55 seconds of its healthy minute remain.
	_, tail, ok := strings.Cut(trace, "tick=9 pass result=")
	result, _, _ := strings.Cut(tail, "\n")
	if !ok || result != "after:55s" {
		t.Fatalf("five seconds after recovery, pass result=%q, want after:55s", result)
	}
}

func TestReadinessRollbacksRestoreThePodAnnotation(t *testing.T) {
	for _, name := range []string{
		"four-instances-recreate-one-at-a-time-the-highest-instance-broken-before-the-push-unready-past-the-grace-not-passing-readiness-for-good-rolled-back-at-the-first-new-pod",
		"four-instances-in-place-one-at-a-time-the-highest-instance-broken-before-the-push-unready-past-the-grace-not-passing-readiness-until-the-set-back-rolled-back-at-the-last-instance",
	} {
		t.Run(name, func(t *testing.T) {
			sawUpdate := false
			var last replay.TickView
			observeWalk(t, name, func(view replay.TickView) {
				for _, pod := range view.Pods[3] {
					if pod.Annotations["perm.test/rev"] == "v2" {
						sawUpdate = true
					}
				}
				last = view
			})
			if !sawUpdate {
				t.Fatal("Instance 3 never received the version 2 annotation")
			}
			for index := int32(0); index < last.Spec.Replicas; index++ {
				pods := last.Pods[index]
				if len(pods) != 1 || pods[0].Annotations["perm.test/rev"] != "v1" {
					t.Errorf("Instance %d must end with one pod carrying the version 1 annotation", index)
				}
			}
		})
	}
}

func TestWiderBudgetKeepsThePeerAndReplacementOnTheSameRetry(t *testing.T) {
	scenario := stoppedScaleUpWithPeersHeldUntilRetry(t, 10)
	due := &scenario.Timeline[9]
	due.Events = append(due.Events, replay.TimelineEvent{ID: "spec.strategy", Args: replay.EventArgs{MaxUnavailable: "2"}})
	var last replay.TickView
	if _, err := replay.Run(t.Context(), scenario, replay.Options{Observer: func(view replay.TickView) { last = view }}); err != nil {
		t.Fatal(err)
	}
	if len(last.Commits) != 2 || len(last.RetryCommits) != 1 {
		t.Fatalf("expected a peer drain, a replacement and one retry, got %+v and %+v", last.Commits, last.RetryCommits)
	}
	peer, replacement, retry := last.Commits[0], last.Commits[1], last.RetryCommits[0]
	if peer.Before == nil || peer.Before.Phase != types.InstancePhaseReady || peer.After == nil || peer.After.Operation == nil ||
		peer.After.Operation.Type != types.InstanceOperationUpdate || peer.After.Operation.Step != types.UpdateStepDrain {
		t.Fatalf("expected a healthy engine to start draining, got %+v", peer)
	}
	if peer.Index != 0 || peer.Outcome != replay.PreconditionOK || replacement.Index != 3 || replacement.Outcome != replay.PreconditionOK ||
		peer.Batch >= retry.Batch || retry.Batch >= replacement.Batch {
		t.Fatalf("expected engine 0 to start before the retry and engine 3 after it, got %+v, %+v and %+v", peer, retry, replacement)
	}
}

func TestAnnotationRepairObservesStartupAndRouting(t *testing.T) {
	const walk = "eight-engines-repair-during-an-annotation-rollout"
	opts := replay.DefaultOptions()
	var lastTick int
	observeWalk(t, walk, func(view replay.TickView) {
		lastTick = view.Tick
		pod := func(index, ordinal int32) *corev1.Pod {
			t.Helper()
			name := query.PodName(opts.OwnerName, opts.Component, index, replay.DefaultRunner, ordinal)
			p := query.IndexPodsByName(view.Pods[index])[name]
			if p == nil || len(p.Status.ContainerStatuses) != 1 {
				t.Fatalf("tick %d: want one runner on %s", view.Tick, name)
			}
			return p
		}
		switch view.Tick {
		case 4:
			checkRunnerStartup(t, pod(7, 1), view.Now)
		case 5, 6:
			source, target := pod(7, 0), pod(7, 1)
			wantService := ""
			if view.Tick == 6 {
				hash := query.RevisionHashFromControllerRevisionName(view.RollTarget)
				wantService = query.PerRevisionServiceName(opts.OwnerName, opts.Component, hash)
			}
			if got := view.Routed[target.Name]; got != wantService || podreadiness.IsServing(source) != (view.Tick == 5) {
				t.Errorf("tick %d: target Service %q, want %q, source serving=%t", view.Tick, got, wantService, podreadiness.IsServing(source))
			}
		case 9:
			exit := pod(0, 0).Status.ContainerStatuses[0].LastTerminationState.Terminated
			if exit == nil || exit.Reason != runner.StartError || exit.ExitCode != 128 {
				t.Errorf("want a runner that could not start, got %+v", exit)
			}
		case 12:
			checkRunnerStartup(t, pod(0, 0), view.Now)
		}
	})
	if lastTick < 12 {
		t.Fatal("the walk ended before the replacement runner passed its probe")
	}
}

func checkRunnerStartup(t *testing.T, pod *corev1.Pod, now time.Time) {
	t.Helper()
	if pod.Spec.NodeName == "" || !podreadiness.IsContainersReady(pod) {
		t.Errorf("pod %s must be scheduled with its runner ready", pod.Name)
	}
	run := pod.Status.ContainerStatuses[0].State.Running
	if run == nil || run.StartedAt.Before(&pod.CreationTimestamp) || now.Sub(run.StartedAt.Time) < 15*time.Second {
		t.Errorf("pod %s needs 15 seconds after starting before its probe succeeds, got %+v", pod.Name, run)
	}
}

// TestNoOrphanGoldens keeps a deleted or renamed scenario from leaving a
// golden behind. An orphan proves nothing and reads like coverage, which
// is worse than no file at all.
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

func TestFailedGangPublishesReadyWhileTheOldGangServes(t *testing.T) {
	const walk = "two-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed"
	checked := false
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick != 11 {
			return
		}
		for _, row := range view.Rows {
			if row.Index != 0 {
				continue
			}
			checked = true
			if row.Phase != types.InstancePhaseFailed || row.ServingPodCount != 2 {
				t.Errorf("tick %d: source row is %s with %d serving pods, want Failed with both pods serving", view.Tick, row.Phase, row.ServingPodCount)
			}
			if got := view.PublishedPhases[row.Index]; got != types.InstancePhaseReady {
				t.Errorf("tick %d: the source gang publishes %s while both old pods serve, want Ready", view.Tick, got)
			}
			if got := view.PublishedPhases[2]; got != types.InstancePhaseFailed {
				t.Errorf("tick %d: the replacement gang publishes %s, want Failed", view.Tick, got)
			}
		}
	})
	if !checked {
		t.Fatal("the walk never reached the failed source row")
	}
}

func TestRetryNoticeUsesTheShortReasonWhenTheImageHasNoShell(t *testing.T) {
	const message = "failed to create containerd task: failed to create shim task: OCI runtime create failed: " +
		"runc create failed: unable to start container process: error during container init: " +
		`exec: "sh": executable file not found in $PATH`
	for _, tc := range []struct {
		walk, reason, pod string
		startTick, tick   int
	}{
		{"four-instances-surge-to-recreate-held-by-a-runner-that-dies-at-every-start-then-fixed", "CrashLoopBackOff", "svc-a-engine-0-default-1", 8, 11},
		{"two-gangs-surge-to-recreate-held-by-crash-at-start-then-fixed", "StartError", "svc-a-engine-2-leader-0", 9, 14},
	} {
		t.Run(tc.walk, func(t *testing.T) {
			var held replay.TickView
			var failedAt time.Time
			observeWalk(t, tc.walk, func(view replay.TickView) {
				switch view.Tick {
				case tc.startTick:
					failedAt = view.Now
				case tc.tick:
					held = view
				}
			})
			if len(held.Holds) != 1 || len(held.Rows) == 0 || held.Rows[0].Index != 0 {
				t.Fatalf("tick %d: want one retry notice and the row for instance 0", tc.tick)
			}
			failure := held.Rows[0].LastFailure
			if failure == nil || failure.PodName != tc.pod || failure.ContainerName != "ome-container" ||
				failure.Reason != "StartError" || failure.ExitCode == nil || *failure.ExitCode != 128 ||
				failure.Message != message || failedAt.IsZero() || !failure.Time.Time.Equal(failedAt) {
				t.Errorf("tick %d: want the start error for ome-container on pod %s at %s, got %+v", tc.tick, tc.pod, failedAt, failure)
			}
			hold := held.Holds[0]
			want := fmt.Sprintf("update to %s in backoff after 1 failed attempt(s): %s", held.RollTarget, tc.reason)
			if hold.Gate != types.RolloutHoldGateRetryBlock || hold.Target != held.RollTarget || hold.Reason != want {
				t.Errorf("tick %d: got retry notice %q, want %q for %s", tc.tick, hold.Reason, want, held.RollTarget)
			}
		})
	}
}

func TestGangLossReportsTheFailedAttemptCount(t *testing.T) {
	var held replay.TickView
	observeWalk(t, "gang-surgedrain-replacement-lost-twice-held", func(view replay.TickView) {
		if view.Tick == 10 {
			held = view
		}
	})
	block := types.FindRetryBlock(held.RetryBlocks, held.RollTarget)
	if block == nil || block.State != types.RetryBlockHeld || block.AttemptsStarted != 2 {
		t.Fatalf("want two failed attempts on the replacement revision, got %+v", block)
	}
	if len(held.Rows) != 1 || held.Rows[0].Index != 0 || held.Rows[0].Phase != types.InstancePhaseFailed || held.Rows[0].Operation != nil {
		t.Fatalf("want the source alone after cleanup, got %+v", held.Rows)
	}
	want := fmt.Sprintf("revision %s holds after %d attempt(s)", block.TargetRevision, block.AttemptsStarted)
	failure := held.Rows[0].LastFailure
	if failure == nil || !strings.HasSuffix(failure.Message, want) {
		t.Errorf("source saved %+v, want %q", failure, want)
	}
}

func TestSurgeWindowEndsWhenAReplacementLosesReadiness(t *testing.T) {
	tests := []struct {
		walk  string
		rows  []int32
		ticks map[int]bool
	}{
		{"surge-minready-window-source-serves-while-the-replacement-crashes", []int32{0}, map[int]bool{3: true, 4: false, 5: false}},
		{"three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", []int32{0, 3}, map[int]bool{6: true, 8: false, 9: true, 10: false, 20: false}},
	}
	for _, tc := range tests {
		t.Run(tc.walk, func(t *testing.T) {
			checked := 0
			observeWalk(t, tc.walk, func(view replay.TickView) {
				want, check := tc.ticks[view.Tick]
				if !check {
					return
				}
				for _, row := range view.Rows {
					if !slices.Contains(tc.rows, row.Index) {
						continue
					}
					checked++
					if types.OperationReadinessWindow(row.Operation) != want {
						t.Errorf("tick %d, instance %d: readiness wait should be %t", view.Tick, row.Index, want)
					}
				}
			})
			if checked != len(tc.ticks)*len(tc.rows) {
				t.Fatalf("checked %d records, want %d", checked, len(tc.ticks)*len(tc.rows))
			}
		})
	}
}

func TestPartitionCountsAFailedUpdateBeforeDrainingAPeer(t *testing.T) {
	const walk = "four-instances-one-failed-update-held-by-the-partition"
	held := false
	observeWalk(t, walk, func(view replay.TickView) {
		for _, finding := range replay.CheckCapacity(view) {
			t.Fatalf("tick %d: %s", view.Tick, finding.Detail)
		}
		if view.Tick != 9 {
			return
		}
		for _, hold := range view.Holds {
			if hold.Gate == types.RolloutHoldGateBudget && hold.Target == view.RollTarget &&
				strings.Contains(hold.Reason, "Instance 0 not serving") {
				held = true
			}
		}
	})
	if !held {
		t.Error("the budget hold for the corrected version must name instance 0 while it cannot serve")
	}
}

func TestPromotedEvictedPodHoldsNoSurgeSlot(t *testing.T) {
	const walk = "four-instances-promoted-pod-evicted-while-peers-roll-recreate-on-restart"
	observeWalk(t, walk, func(view replay.TickView) {
		if view.Tick < 1 || view.Tick > 4 {
			return
		}
		for _, hold := range view.Holds {
			if hold.Gate == types.RolloutHoldGateBudget && strings.Contains(hold.Reason, "surge budget") &&
				strings.Contains(hold.Reason, "Instance 0") {
				t.Errorf("tick %d: the surge budget must not charge the evicted instance: %s", view.Tick, hold.Reason)
			}
		}
		if view.Tick == 4 {
			opened := false
			for _, row := range view.Rows {
				if row.Index == 1 && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate {
					opened = true
				}
			}
			if !opened {
				t.Errorf("tick %d: instance 1 must open its surge beside the terminating pod", view.Tick)
			}
		}
	})
}

func TestEvictedServerRebuildsWhenItsPodNameIsFree(t *testing.T) {
	const walk = "four-instances-promoted-pod-evicted-while-peers-roll-recreate-on-restart"
	walks := loadScenarios(t)
	pos := slices.IndexFunc(walks, func(w loaded) bool { return w.name == walk })
	if pos < 0 {
		t.Fatalf("missing walk %s", walk)
	}
	original := walks[pos].scenario
	for _, freeAt := range []int{1, 5} {
		t.Run(fmt.Sprintf("the old pod disappears on pass %d", freeAt), func(t *testing.T) {
			s := *original
			s.Timeline = slices.Clone(original.Timeline[:freeAt])
			if freeAt == 1 {
				events := slices.Clone(s.Timeline[0].Events)
				gone := replay.TimelineEvent{
					ID: "pod.deleted", Variant: "source",
					Args: replay.EventArgs{Pod: &replay.PodRef{Index: 0, Ordinal: 1}},
				}
				s.Timeline[0].Events = append(events, gone)
			}
			created := 0
			_, err := replay.Run(t.Context(), &s, replay.Options{Observer: func(view replay.TickView) {
				for _, write := range view.PodWrites {
					idx, found := query.InstanceIdxFromLabels(write.Pod)
					if write.Verb == "create" && found && idx == 0 {
						created++
					}
				}
			}})
			if err != nil {
				t.Fatal(err)
			}
			if created != 1 {
				t.Fatalf("server 0 needs one replacement by pass %d when its name is free, got %d", freeAt, created)
			}
		})
	}
}

func TestHeldRebuildWaitsForItsServiceAndReadyTime(t *testing.T) {
	const walk = "four-instances-one-failed-update-held-by-the-partition"
	original, _ := recordedRetryWalk(t, walk)
	t.Run("the Service lists the pod one pass later", func(t *testing.T) {
		s := *original
		s.Timeline = slices.Clone(s.Timeline)
		ready := s.Timeline[11].Events
		s.Timeline[11].Events = ready[:1]
		s.Timeline = append(s.Timeline, replay.Tick{Tick: 15, Events: ready[1:]})
		checkHeldRebuildStart(t, &s, 15)
	})
	t.Run("the corrected push comes after the failure's recovery period", func(t *testing.T) {
		s := *original
		s.Initial.Spec.MinReadySeconds = 60
		s.Timeline = slices.Clone(s.Timeline)
		advance := replay.TimelineEvent{ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: "2m"}}
		s.Timeline[0].Events = []replay.TimelineEvent{advance}
		s.Timeline[7].Events = append([]replay.TimelineEvent{advance}, s.Timeline[7].Events...)
		checkHeldRebuildStart(t, &s, 14)
	})
}

func checkHeldRebuildStart(t *testing.T, s *replay.Scenario, available int) {
	t.Helper()
	s.Timeline = append(s.Timeline, replay.Tick{Tick: len(s.Timeline) + 1})
	first := 0
	_, err := replay.Run(t.Context(), s, replay.Options{Observer: func(v replay.TickView) {
		for _, f := range replay.CheckCapacity(v) {
			t.Errorf("pass %d: %s", v.Tick, f.Detail)
		}
		for _, row := range v.Rows {
			if row.Index == 1 && row.Operation != nil && row.Operation.Type == types.InstanceOperationUpdate && first == 0 {
				first = v.Tick
			}
		}
	}})
	if err != nil || first < available || first > available+1 {
		t.Fatalf("instance 1 started on pass %d, want pass %d or %d for the completed rebuild, error = %v",
			first, available, available+1, err)
	}
}

func TestPairingRunnersWaitBeforePassingTheirProbe(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		spec := tc.scenario.Initial.Spec
		delay := spec.Env["TEST_STARTUP_DELAY"]
		if delay == "" || !slices.Contains(rollEndScenariosGenPairing, tc.name) || spec.Strategy != string(types.UpdateStrategyRecreatePod) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			wait, err := time.ParseDuration(delay + "s")
			if err != nil {
				t.Fatal(err)
			}
			for _, pod := range tc.scenario.Initial.Pods {
				if pod.Ready && pod.Node == "" {
					t.Errorf("ready pod %d needs a node at the start of the walk", pod.Index)
				}
			}
			observeWalk(t, tc.name, func(v replay.TickView) {
				for _, event := range tc.scenario.Timeline[v.Tick-1].Events {
					if event.ID == "pod.containersReady" {
						checkPairingProbe(t, v, event.Args.Pod.Index, wait)
					}
				}
			})
		})
	}
}

func checkPairingProbe(t *testing.T, view replay.TickView, index int32, wait time.Duration) {
	t.Helper()
	pods := view.Pods[index]
	if len(pods) != 1 || pods[0].Spec.NodeName == "" || len(pods[0].Status.ContainerStatuses) != 1 {
		t.Fatalf("tick %d: Instance %d needs one runner on a node", view.Tick, index)
	}
	pod := pods[0]
	run := pod.Status.ContainerStatuses[0].State.Running
	scheduled := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
		return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue
	})
	if scheduled < 0 || run == nil || run.StartedAt.Before(&pod.Status.Conditions[scheduled].LastTransitionTime) {
		t.Fatalf("tick %d: pod %s needs a node before its runner starts", view.Tick, pod.Name)
	}
	if age := view.Now.Sub(run.StartedAt.Time); age < wait {
		t.Fatalf("tick %d: pod %s passed its probe after %s, want at least %s", view.Tick, pod.Name, age, wait)
	}
}

func TestEvictionWalkOpensServingBeforeReady(t *testing.T) {
	const walk = "four-instances-promoted-pod-evicted-while-peers-roll-recreate-on-restart"
	waiting := make(map[k8stypes.UID]bool)
	opened := 0
	observeWalk(t, walk, func(view replay.TickView) {
		for _, write := range view.PodWrites {
			pod := write.Pod
			if write.Verb == "create" {
				waiting[pod.UID] = true
			}
			if !waiting[pod.UID] || !podreadiness.IsServing(pod) {
				continue
			}
			if podreadiness.ReadyAndServing(pod) {
				t.Errorf("tick %d: %s already reports Ready when OME first lets it serve", view.Tick, pod.Name)
			}
			delete(waiting, pod.UID)
			opened++
		}
	})
	if opened != 4 || len(waiting) != 0 {
		t.Fatalf("OME opened %d of four serving gates, %d pods still waiting", opened, len(waiting))
	}
}
