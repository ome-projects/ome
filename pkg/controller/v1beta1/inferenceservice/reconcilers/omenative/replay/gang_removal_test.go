package replay

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestWholeGangRemovalFreesItsNamesInTheSameTick(t *testing.T) {
	for _, event := range []string{"member.capacityLost", "pod.stableGone"} {
		t.Run(event, func(t *testing.T) {
			walk := strings.ReplaceAll(gangWalk, ", restartPolicy: None", "") + "  - tick: 2\n    events:\n" +
				"      - member.capacityLost: {component: engine, index: 1, runner: worker, ordinal: 1, gone: true}\n" +
				"      - " + event + ": {component: engine, index: 1, gone: true}\n" +
				"      - member.surgePodCreated: {component: engine, index: 1}\n"
			var before map[string]*corev1.Pod
			runGangTicks(t, walk, func(d *driver, tick int) {
				pods := gangWalkPods(t, d)
				if tick == 1 {
					before = pods
					return
				}
				for _, name := range gangMemberNames {
					old, fresh := before[name], pods[name]
					if old == nil || fresh == nil || fresh.UID == "" || old.UID == fresh.UID || isReady(fresh) {
						t.Errorf("%s must be a new unready pod after its removal", name)
					}
				}
			})
		})
	}
}
