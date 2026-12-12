package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// canaryVersionRatioScenarios are the prefill/decode canary walks whose
// goldens keep each version's prefill:decode picture on the fleet line:
// twelve engines beside eight decoders and thirty beside ten, under a
// four-step canary, with the operator's verbs at each of its states.
var canaryVersionRatioScenarios = []string{
	"thirty-ten-canary-decode-scaled-down-after-the-stop",
	"thirty-ten-canary-group-removed-after-the-cutover",
	"thirty-ten-canary-group-removed-at-the-final-step",
	"thirty-ten-canary-group-removed-in-the-drain-window",
	"thirty-ten-canary-group-removed-under-the-pre-step-hold",
	"thirty-ten-canary-held-final-kubelet-stopped-behind-the-held-gate",
	"thirty-ten-canary-held-final-paused-behind-the-held-gate",
	"thirty-ten-canary-held-final-pod-evicted-behind-the-held-gate",
	"thirty-ten-canary-held-final-protocol-retargeted-behind-the-held-gate",
	"thirty-ten-canary-held-final-resumed-behind-the-held-gate",
	"thirty-ten-canary-held-final-stale-promote-behind-the-held-gate",
	"thirty-ten-canary-held-final-status-writes-refused-behind-the-held-gate",
	"thirty-ten-canary-held-final-step-inserted-behind-the-held-gate",
	"thirty-ten-canary-kubelet-stopped-under-the-pre-step-hold",
	"thirty-ten-canary-manager-restarted-at-the-final-step",
	"thirty-ten-canary-manual-steps-group-removed-at-the-manual-step",
	"thirty-ten-canary-manual-steps-plan-re-read-at-the-manual-step",
	"thirty-ten-canary-manual-steps-pod-crash-looping-at-the-manual-step",
	"thirty-ten-canary-manual-steps-promoted-at-the-manual-step",
	"thirty-ten-canary-manual-steps-protocol-changed-at-the-manual-step",
	"thirty-ten-canary-manual-steps-protocol-retargeted-at-the-manual-step",
	"thirty-ten-canary-metric-force-promoted-at-the-metric-step",
	"thirty-ten-canary-metric-metric-inconclusive-holds-at-the-metric-step",
	"thirty-ten-canary-metric-plan-re-read-at-the-metric-step",
	"thirty-ten-canary-metric-plan-shrunk-and-re-read-at-the-metric-step",
	"thirty-ten-canary-metric-pod-evicted-at-the-metric-step",
	"thirty-ten-canary-metric-promoted-at-the-metric-step",
	"thirty-ten-canary-metric-protocol-changed-at-the-metric-step",
	"thirty-ten-canary-metric-pushed-again-at-the-metric-step",
	"thirty-ten-canary-metric-resumed-at-the-metric-step",
	"thirty-ten-canary-metric-stale-promote-at-the-metric-step",
	"thirty-ten-canary-metric-status-writes-refused-at-the-metric-step",
	"thirty-ten-canary-paused-after-the-revert",
	"thirty-ten-canary-plan-edited-during-the-revert",
	"thirty-ten-canary-plan-re-read-after-the-cutover",
	"thirty-ten-canary-plan-re-read-after-the-revert",
	"thirty-ten-canary-plan-re-read-at-the-final-step",
	"thirty-ten-canary-plan-re-read-in-the-drain-window",
	"thirty-ten-canary-plan-re-read-under-the-pre-step-hold",
	"thirty-ten-canary-plan-shrunk-and-re-read-during-the-timed-wait",
	"thirty-ten-canary-pod-crash-looping-at-the-final-step",
	"thirty-ten-canary-pod-crash-looping-in-the-drain-window",
	"thirty-ten-canary-pod-deleted-under-the-pre-step-hold",
	"thirty-ten-canary-pod-evicted-during-the-timed-wait",
	"thirty-ten-canary-pod-evicted-in-the-drain-window",
	"thirty-ten-canary-prefill-scaled-down-after-the-revert",
	"thirty-ten-canary-prefill-scaled-up-after-the-revert",
	"thirty-ten-canary-promoted-during-the-revert",
	"thirty-ten-canary-promoted-in-the-drain-window",
	"thirty-ten-canary-protocol-changed-after-the-cutover",
	"thirty-ten-canary-protocol-changed-before-the-push",
	"thirty-ten-canary-protocol-changed-during-the-revert",
	"thirty-ten-canary-protocol-retargeted-during-the-timed-wait",
	"thirty-ten-canary-protocol-retargeted-in-the-drain-window",
	"thirty-ten-canary-resumed-after-the-cutover",
	"thirty-ten-canary-resumed-at-the-final-step",
	"thirty-ten-canary-rollback-then-resume-during-the-revert",
	"thirty-ten-canary-rolled-back-after-the-revert",
	"thirty-ten-canary-rolled-back-after-the-stop",
	"thirty-ten-canary-run-lost-after-the-cutover",
	"thirty-ten-canary-run-lost-during-the-revert",
	"thirty-ten-canary-run-lost-during-the-timed-wait",
	"thirty-ten-canary-run-lost-in-the-drain-window",
	"thirty-ten-canary-short-drain-promoted",
	"thirty-ten-canary-short-drain-pushed-again",
	"thirty-ten-canary-short-drain-run-lost",
	"thirty-ten-canary-short-drain-scaled-down",
	"thirty-ten-canary-short-drain-scaled-up",
	"thirty-ten-canary-short-drain-step-inserted",
	"thirty-ten-canary-stale-promote-after-the-revert",
	"thirty-ten-canary-stale-promote-at-the-final-step",
	"thirty-ten-canary-stale-promote-under-the-pre-step-hold",
	"thirty-ten-canary-stale-promote-while-staging",
	"thirty-ten-canary-status-writes-refused-during-the-timed-wait",
	"thirty-ten-canary-status-writes-refused-in-the-drain-window",
	"thirty-ten-canary-step-inserted-before-the-push",
	"thirty-ten-canary-step-inserted-during-the-timed-wait",
	"thirty-ten-canary-step-inserted-while-staging",
	"twelve-eight-canary-decode-scaled-down-under-the-pre-step-hold",
	"twelve-eight-canary-force-promoted-during-the-timed-wait",
	"twelve-eight-canary-group-removed-during-the-timed-wait",
	"twelve-eight-canary-group-removed-while-staging",
	"twelve-eight-canary-held-final-force-promoted-behind-the-held-gate",
	"twelve-eight-canary-held-final-group-removed-behind-the-held-gate",
	"twelve-eight-canary-held-final-manager-restarted-behind-the-held-gate",
	"twelve-eight-canary-held-final-plan-re-read-behind-the-held-gate",
	"twelve-eight-canary-held-final-pod-crash-looping-behind-the-held-gate",
	"twelve-eight-canary-held-final-pod-deleted-behind-the-held-gate",
	"twelve-eight-canary-held-final-promoted-behind-the-held-gate",
	"twelve-eight-canary-held-final-protocol-changed-behind-the-held-gate",
	"twelve-eight-canary-held-final-pushed-again-behind-the-held-gate",
	"twelve-eight-canary-held-final-run-lost-behind-the-held-gate",
	"twelve-eight-canary-manager-restarted-before-the-push",
	"twelve-eight-canary-manager-restarted-under-the-pre-step-hold",
	"twelve-eight-canary-manual-steps-rollback-then-resume-at-the-manual-step",
	"twelve-eight-canary-manual-steps-step-inserted-at-the-manual-step",
	"twelve-eight-canary-metric-kubelet-stopped-at-the-metric-step",
	"twelve-eight-canary-metric-manager-restarted-at-the-metric-step",
	"twelve-eight-canary-metric-metric-inconclusive-rolls-back-at-the-metric-step",
	"twelve-eight-canary-metric-protocol-retargeted-at-the-metric-step",
	"twelve-eight-canary-metric-step-inserted-at-the-metric-step",
	"twelve-eight-canary-paused-after-the-cutover",
	"twelve-eight-canary-paused-before-the-push",
	"twelve-eight-canary-paused-during-the-revert",
	"twelve-eight-canary-plan-edited-after-the-revert",
	"twelve-eight-canary-plan-re-read-before-the-push",
	"twelve-eight-canary-plan-re-read-during-the-revert",
	"twelve-eight-canary-plan-re-read-during-the-timed-wait",
	"twelve-eight-canary-plan-re-read-while-staging",
	"twelve-eight-canary-pod-crash-looping-during-the-timed-wait",
	"twelve-eight-canary-pod-crash-looping-under-the-pre-step-hold",
	"twelve-eight-canary-pod-deleted-after-the-cutover",
	"twelve-eight-canary-pod-evicted-at-the-final-step",
	"twelve-eight-canary-pod-evicted-under-the-pre-step-hold",
	"twelve-eight-canary-pod-evicted-while-staging",
	"twelve-eight-canary-prefill-scaled-down-before-the-push",
	"twelve-eight-canary-promoted-after-the-cutover",
	"twelve-eight-canary-promoted-after-the-revert",
	"twelve-eight-canary-promoted-at-the-final-step",
	"twelve-eight-canary-promoted-before-the-push",
	"twelve-eight-canary-promoted-under-the-pre-step-hold",
	"twelve-eight-canary-protocol-changed-after-the-revert",
	"twelve-eight-canary-protocol-changed-during-the-timed-wait",
	"twelve-eight-canary-protocol-changed-in-the-drain-window",
	"twelve-eight-canary-protocol-changed-under-the-pre-step-hold",
	"twelve-eight-canary-protocol-changed-while-staging",
	"twelve-eight-canary-protocol-retargeted-at-the-final-step",
	"twelve-eight-canary-protocol-retargeted-under-the-pre-step-hold",
	"twelve-eight-canary-protocol-retargeted-while-staging",
	"twelve-eight-canary-pushed-again-after-the-cutover",
	"twelve-eight-canary-resumed-during-the-timed-wait",
	"twelve-eight-canary-resumed-in-the-drain-window",
	"twelve-eight-canary-rollback-then-resume-before-the-push",
	"twelve-eight-canary-rollback-then-resume-under-the-pre-step-hold",
	"twelve-eight-canary-rollback-then-resume-while-staging",
	"twelve-eight-canary-rolled-back-before-the-push",
	"twelve-eight-canary-rolled-back-during-the-revert",
	"twelve-eight-canary-run-lost-after-the-revert",
	"twelve-eight-canary-run-lost-at-the-final-step",
	"twelve-eight-canary-run-lost-under-the-pre-step-hold",
	"twelve-eight-canary-run-lost-while-staging",
	"twelve-eight-canary-short-drain-force-promoted",
	"twelve-eight-canary-short-drain-group-removed",
	"twelve-eight-canary-short-drain-paused",
	"twelve-eight-canary-short-drain-plan-re-read",
	"twelve-eight-canary-short-drain-protocol-changed",
	"twelve-eight-canary-short-drain-resumed",
	"twelve-eight-canary-short-drain-stale-promote",
	"twelve-eight-canary-stale-promote-during-the-revert",
	"twelve-eight-canary-stale-promote-during-the-timed-wait",
	"twelve-eight-canary-stale-promote-in-the-drain-window",
	"twelve-eight-canary-status-writes-refused-after-the-cutover",
	"twelve-eight-canary-status-writes-refused-at-the-final-step",
	"twelve-eight-canary-status-writes-refused-while-staging",
	"twelve-eight-canary-step-inserted-after-the-cutover",
	"twelve-eight-canary-step-inserted-at-the-final-step",
	"twelve-eight-canary-step-inserted-in-the-drain-window",
	"twelve-eight-canary-step-inserted-under-the-pre-step-hold",
	"twelve-eight-canary-stopped-on-an-unpullable-decode-image",
}

// TestCanaryWalksKeepTheVersionRatio replays each canary walk with the
// observer on, holds the trace to its golden, and holds every tick on which
// both sides are pushed to the lane's reading P, version-ratio: the new
// version's Instances started or serving, and the old version's serving
// ones, stand no further past the fleet's prefill:decode line than the
// side's allowance (the group's tolerance of its count, else one Instance,
// widened to the side's step on the new version). The lane's own watch
// reads P only while no partition stands; a canary step is a partition, so
// this probe reads P through the steps.
func TestCanaryWalksKeepTheVersionRatio(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range canaryVersionRatioScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			watch := newRatioWatch(tc.scenario)
			read := 0
			observe := func(view replay.TickView) {
				applies, findings := versionRatioThroughSteps(watch, view)
				if applies {
					read++
				}
				for _, finding := range findings {
					t.Error(finding)
				}
			}
			trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe})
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
			if read == 0 {
				t.Fatalf("%s: no tick had both sides pushed; the scenario drives no version-ratio reading", name)
			}
		})
	}
}

// versionRatioThroughSteps is reading P on one tick as the canary probes
// read it: on every tick with both sides pushed, whether or not a canary
// step holds a partition. It reports whether the reading applies to the
// tick and returns one sentence per finding, each of which fails the probe.
func versionRatioThroughSteps(watch *ratioWatch, view replay.TickView) (applies bool, findings []string) {
	r, ok := watch.read(view)
	if !ok {
		return false, nil
	}
	eng, dec := r.sides[pairingSides[0]], r.sides[pairingSides[1]]
	if !(eng.pushed && dec.pushed && eng.desired > 0 && dec.desired > 0) {
		watch.reset()
		return false, nil
	}
	for _, f := range watch.versionRatio(view.Tick, r.sides, r.tolerance) {
		findings = append(findings, fmt.Sprintf("tick %d: %s: %s", view.Tick, f.Class, f.Detail))
	}
	return true, findings
}

func init() {
	declareHeld(versionRatioHeldThroughSteps("TestCanaryWalksKeepTheVersionRatio", func() []string { return canaryVersionRatioScenarios }))
}

// versionRatioHeldThroughSteps is the declaration a canary probe makes
// when every finding of versionRatioThroughSteps fails it.
func versionRatioHeldThroughSteps(probe string, walks func() []string) heldReading {
	return heldReading{
		Reading: readingVersionRatio, Probe: probe, By: "versionRatioThroughSteps",
		Counts:  "counts, per version and tick with both sides pushed, the prefill and decode Instances started or serving, against the fleet's line and the side's allowance.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: walks,
		Refuses: func(t *testing.T) []string {
			return refusedOnAWalk(walks(), func(walk string) []string {
				var findings []string
				watch := newRatioWatch(scenarioNamed(t, walk).scenario)
				observeWalk(t, walk, func(view replay.TickView) {
					_, found := versionRatioThroughSteps(watch, withEveryRowMoved(view, v1beta1.EngineComponent))
					findings = append(findings, found...)
				})
				return findings
			})
		},
	}
}
