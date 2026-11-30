package replay

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAStoppedKubeletCannotReportARunnerRestart(t *testing.T) {
	walk := strings.Replace(podDeletionWalk, "  service:\n", "  service:\n    containerName: ome-container\n", 1) + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{"pod.canaryRestarted[primary]": {component: engine, index: 0}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "cannot report a runner restart")
}

func TestARepairMustWaitForTheStoppedPodsName(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{member.capacityLost: {component: engine, index: 0, kubeletStopped: true}}]
  - tick: 3
    events: [{pod.stableBack: {component: engine, index: 0}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "Report its return or stage the pod's removal")
}
