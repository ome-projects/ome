package isvcreplay_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func TestLastServingPodUsesTheRevisionAtTheLoss(t *testing.T) {
	const walk = "pairing-one-prefill-one-decode-rebuild-beside-surge-none-out-of-pairing-protocol-changed-and-taken-back-a-pass-later-in-one-group"
	tc := scenarioNamed(t, walk)
	reader := newServiceTraceReader(tc)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe})
	require.NoError(t, err)
	tr := reader.finish()
	require.True(t, tr.ticks[5].landed("pod.stableGone", "last"), "tick 6 removes the only serving engine before the target returns to version 1")
}

func TestStablePodLossBelongsToItsCanaryUnit(t *testing.T) {
	tc := scenarioNamed(t, "prefill-decode-canary-rollback-while-the-stable-pods-are-lost")
	reader := newServiceTraceReader(tc)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe})
	require.NoError(t, err)
	tk := reader.finish().ticks[6]
	tk.before.canaries["router"] = canaryUnit{states: []string{"RollingBack"}}
	tk.before.members["router"] = []string{"router"}
	losses := 0
	for _, ev := range tk.events {
		if ev.id == "pod.stableGone" && ev.variant == "last" {
			require.Empty(t, tk.unitStatesFor(machineCanary, "router", ev))
			require.Contains(t, tk.unitStatesFor(machineCanary, "engine", ev), "RollingBack")
			losses++
		}
	}
	require.Positive(t, losses)
}

func TestLastServingPodCanDrainBeforeItsRemoval(t *testing.T) {
	tc := scenarioNamed(t, "sixteen-prefill-eight-decode-recreate-after-a-pause")
	reader := newServiceTraceReader(tc)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe})
	require.NoError(t, err)
	tr := reader.finish()
	for _, tick := range []int{68, 72} {
		require.True(t, tr.ticks[tick-1].landed("pod.stableGone", "last"), "the last old pod served before tick %d and left during it", tick)
	}
}

func TestOneStablePodCanLeaveWhileSixStillServe(t *testing.T) {
	tc := scenarioNamed(t, "gen-canary-crash-service-pod-back-in-first-pause-surge-two-policy-none")
	reader := newServiceTraceReader(tc)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe})
	require.NoError(t, err)
	tick := reader.finish().ticks[4]
	require.True(t, tick.landed("pod.stableGone", "some"))
	require.False(t, tick.landed("pod.stableGone", "last"))
}

func TestLosingAStablePodDoesNotCountAsAQuietPass(t *testing.T) {
	tc := scenarioNamed(t, "eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate")
	reader := newServiceTraceReader(tc)
	_, err := replay.Run(t.Context(), tc.scenario, replay.Options{Observer: reader.observe})
	require.NoError(t, err)
	ticks := reader.finish().ticks
	loss := ticks[10]
	require.True(t, loss.landed("pod.stableGone", "some"))
	require.False(t, loss.landed("ctrl.resync", ""))
	require.False(t, loss.landed("pass.resync", ""))
	require.True(t, ticks[0].landed("ctrl.resync", ""))
}
