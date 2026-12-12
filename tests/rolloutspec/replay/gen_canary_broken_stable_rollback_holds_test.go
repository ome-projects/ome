package replay_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The kept-key walk holds three things after the rollback:
// no pod ever runs the pushed revision, the rollback opens no retry for
// the broken Instance, and the status keeps naming that Instance.
func TestGenCanaryBrokenStableKeptKeyNamesItsInstanceAndOpensNoRetry(t *testing.T) {
	const name = "gen-canary-broken-stable-configkey-kept-rollback-after-timeout-none"
	views, trace := replayBrokenStableWalk(t, name)
	keptKeyPodsStayOnStable(t, views)
	keptKeyOpensNoRetryAfterRollback(t, views, rollbackTickOf(t, name))
	keptKeyNamesItsInstance(t, views)
	keptKeyOnTheFinalReplica(t, views[len(views)-1])
	keptKeyFailureWarning(t, views, trace)
}

func keptKeyPodsStayOnStable(t *testing.T, views []replay.TickView) {
	t.Helper()
	stable := ""
	for _, view := range views {
		for _, pods := range view.Pods {
			for _, pod := range pods {
				hash := pod.Labels[query.LabelRevisionHash]
				if hash == "" {
					continue
				}
				if stable == "" {
					stable = hash
				}
				if hash != stable {
					t.Errorf("tick %d: pod %s runs revision %s, want only the stable revision %s", view.Tick, pod.Name, hash, stable)
				}
			}
		}
	}
}

func keptKeyOpensNoRetryAfterRollback(t *testing.T, views []replay.TickView, rollback int) {
	t.Helper()
	for _, view := range views {
		if view.Tick < rollback {
			continue
		}
		for _, commit := range view.RetryCommits {
			if commit.After != nil && (commit.Before == nil || commit.After.AttemptsStarted > commit.Before.AttemptsStarted) {
				t.Errorf("tick %d: the rollback opened a retry on %s", view.Tick, commit.TargetRevision)
			}
		}
		for _, write := range view.PodWrites {
			if write.Verb == "create" {
				t.Errorf("tick %d: the engine created pod %s after the rollback; the rollback opens no retry", view.Tick, write.Pod.Name)
			}
		}
	}
}

func keptKeyNamesItsInstance(t *testing.T, views []replay.TickView) {
	t.Helper()
	named := 0
	for _, view := range views {
		for _, row := range view.Rows {
			if row.Index == 0 && view.Tick > 1 && row.Phase == types.InstancePhaseReady {
				t.Errorf("tick %d: row 0 reads Ready; the broken Instance never serves again", view.Tick)
			}
		}
		for _, hold := range view.Holds {
			named++
			if hold.Gate != types.RolloutHoldGateBudget {
				t.Errorf("tick %d: hold gate %q, want Budget", view.Tick, hold.Gate)
			}
			if !strings.Contains(hold.Reason, "Instance 0") {
				t.Errorf("tick %d: hold names %q, want it to name Instance 0", view.Tick, hold.Reason)
			}
		}
	}
	if named == 0 {
		t.Errorf("no hold recorded on the walk; the status never names the broken Instance")
	}
}

// The crash walks roll back with every Instance serving, so the revert
// waits behind no hold. A wait that names the budget is allowed, so
// any hold the revert records must carry the Budget gate.
func TestGenCanaryBrokenStableRevertHoldsNameTheBudget(t *testing.T) {
	for _, name := range rollEndScenariosGenCanaryBrokenStable {
		t.Run(name, func(t *testing.T) {
			views, _ := replayBrokenStableWalk(t, name)
			rollback := rollbackTickOf(t, name)
			for _, view := range views {
				if view.Tick < rollback {
					continue
				}
				for _, hold := range view.Holds {
					if hold.Gate != types.RolloutHoldGateBudget {
						t.Errorf("tick %d: revert hold gate %q, want Budget", view.Tick, hold.Gate)
					}
				}
			}
		})
	}
}

func replayBrokenStableWalk(t *testing.T, name string) ([]replay.TickView, string) {
	t.Helper()
	var tc *loaded
	for _, candidate := range loadScenarios(t) {
		if candidate.name == name {
			found := candidate
			tc = &found
		}
	}
	if tc == nil {
		t.Fatalf("scenario %s is not in the corpus", name)
	}
	var views []replay.TickView
	trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: func(view replay.TickView) {
		views = append(views, view)
	}})
	if err != nil {
		t.Fatalf("run with the probe on: %v\npartial trace:\n%s", err, trace)
	}
	want, err := os.ReadFile(tc.golden)
	if err != nil {
		t.Fatalf("read golden: %v", err)
	}
	if trace != string(want) {
		t.Fatalf("the probe changed the trace of %s", name)
	}
	return views, trace
}

func rollbackTickOf(t *testing.T, name string) int {
	t.Helper()
	for _, candidate := range loadScenarios(t) {
		if candidate.name != name {
			continue
		}
		for _, tick := range candidate.scenario.Timeline {
			for _, event := range tick.Events {
				if event.ID == "spec.rollbackTarget" && event.Variant == "set" {
					return tick.Tick
				}
			}
		}
	}
	t.Fatalf("scenario %s stages no rollback", name)
	return 0
}

// The final replica identifies the failed engine and the pod waiting for its key.
func keptKeyOnTheFinalReplica(t *testing.T, view replay.TickView) {
	t.Helper()
	pods := view.Pods[0]
	if len(pods) != 1 {
		t.Fatalf("tick %d: engine 0 has %d pods, want one", view.Tick, len(pods))
	}
	for _, row := range view.Rows {
		if row.Index != 0 {
			continue
		}
		if row.Phase != types.InstancePhaseFailed || row.LastFailure == nil ||
			row.LastFailure.PodName != pods[0].Name || row.LastFailure.Reason != "CreateContainerConfigError" {
			t.Errorf("tick %d: engine 0 has phase %s and failure %+v", view.Tick, row.Phase, row.LastFailure)
		}
		for _, hold := range view.Holds {
			if hold.Target == row.RunningRevision && strings.Contains(hold.Reason, "Instance 0 ") {
				return
			}
		}
		t.Fatalf("tick %d: the final hold does not name engine 0 on %s", view.Tick, row.RunningRevision)
	}
	t.Fatalf("tick %d: engine 0 has no row", view.Tick)
}

func keptKeyFailureWarning(t *testing.T, views []replay.TickView, trace string) {
	t.Helper()
	for _, view := range views {
		for _, row := range view.Rows {
			if row.Index != 0 || row.Phase != types.InstancePhaseFailed || !status.Announced(row, types.EventReasonRepairWaitingOnWorkload) {
				continue
			}
			if row.LastFailure == nil || row.LastFailure.PodName == "" {
				t.Fatalf("tick %d: engine 0 reports Failed without naming its pod", view.Tick)
			}
			prefix := fmt.Sprintf("\ntick=%d event Warning %s OMENative component=engine instance=0 ", view.Tick, types.EventReasonRepairWaitingOnWorkload)
			_, rest, found := strings.Cut(trace, prefix)
			message, _, _ := strings.Cut(rest, "\n")
			if !found || !strings.Contains(message, "pod "+row.LastFailure.PodName+" ") || !strings.Contains(message, "CreateContainerConfigError") {
				t.Fatalf("tick %d: engine 0 reported Failed without a warning that names pod %s and its missing key", view.Tick, row.LastFailure.PodName)
			}
			return
		}
	}
	t.Fatal("engine 0 never recorded a missing-key warning for its repair")
}
