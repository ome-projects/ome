// The gen-scale-moments family's rows of the table, written from the walks' facts.

package replay_test

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// The scale finishes with the requested number of Ready engines on the
// pushed version and no open operation.
var rollEndScenariosGenScaleMoments = []string{
	"eight-engines-surge-one-scaled-to-twelve-at-the-first-new-pod",
	"eight-engines-surge-one-scaled-to-seven-at-the-first-drain",
	"eight-engines-surge-one-scaled-to-seven-after-the-next-surge-starts",
	"sixteen-engines-in-place-only-two-scaled-to-twenty-four-with-one-left",
	"sixteen-engines-in-place-only-two-scaled-to-twenty-four-as-the-roll-ends",
	"sixteen-engines-surge-ten-percent-scaled-to-twenty-four-at-the-first-drain",
	"sixteen-engines-surge-ten-percent-scaled-to-twenty-four-after-the-first-drain",
	"sixteen-engines-recreate-ten-percent-scaled-to-fourteen-at-the-first-new-pod",
	"eight-engines-surge-two-scaled-to-six-with-one-left",
	"eight-engines-surge-two-scaled-to-six-as-the-roll-ends",
	"eight-engines-in-place-only-a-quarter-scaled-to-four-with-one-left",
	"eight-engines-in-place-only-a-quarter-scaled-to-four-as-the-roll-ends",
	"four-gangs-of-two-in-place-one-scaled-to-two-at-the-first-drain",
	"four-gangs-of-two-in-place-a-quarter-scaled-to-two-at-the-first-new-pod",
	"four-gangs-of-two-in-place-one-scaled-to-six-at-the-first-drain",
	"four-gangs-of-two-in-place-one-scaled-to-six-the-rebuilt-gang-serves-first",
	"four-gangs-of-two-in-place-only-one-scaled-to-six-at-the-first-drain",
	"four-gangs-of-two-in-place-only-one-scaled-to-six-the-rebuilt-gang-serves-first",
	"four-gangs-of-two-in-place-only-one-scaled-to-three-at-the-first-drain",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndGenScaleMomentsGroups...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenScaleMoments...)
}

var rollEndGenScaleMomentsGroups = []string{
	"gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-finished",
	"gen-scale-moments-instance-bluegreen-16-recreate-25pct-to-24-one-left",
	"gen-scale-moments-instance-canary-16-recreate-10pct-to-8-after-stable",
	"gen-scale-moments-instance-canary-16-surge-10pct-to-24-after-stable",
	"gen-scale-moments-instance-canary-8-in-place-2-to-4-after-stable",
	"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-second-split",
	"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-pause-expired",
	"gen-scale-moments-instance-canary-8-in-place-25pct-to-6-timer-first",
	"gen-scale-moments-instance-canary-8-recreate-2-to-12-after-stable",
	"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-second-split",
	"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-pause-expired",
	"gen-scale-moments-instance-canary-8-recreate-25pct-to-6-timer-first",
	"gen-scale-moments-instance-canary-8-surge-1-to-12-after-stable",
	"gen-scale-moments-instance-canary-8-surge-1-to-4-after-stable",
	"gen-scale-moments-instance-canary-8-surge-1-to-4-second-split",
	"gen-scale-moments-instance-canary-8-surge-1-to-4-pause-expired",
	"gen-scale-moments-instance-canary-8-surge-1-to-4-timer-first",
	"gen-scale-moments-instance-canary-8-surge-1-to-7-after-stable",
	"gen-scale-moments-instance-canary-8-surge-1-to-7-second-split",
	"gen-scale-moments-instance-canary-8-surge-1-to-7-pause-expired",
	"gen-scale-moments-instance-canary-8-surge-1-to-7-timer-first",
}

func TestGenScaleMomentsScaleAfterPromotion(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !strings.HasPrefix(tc.name, "gen-scale-moments-instance-canary-") || !strings.HasSuffix(tc.name, "-after-stable") {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			checkGenScaleMomentsPromotedPods(t, tc.scenario)
		})
	}
}

// The low indexes keep the pods that served at promotion. New indexes can
// start on the promoted version while the existing pods continue serving.
func checkGenScaleMomentsPromotedPods(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var previous replay.TickView
	var promoted string
	kept := map[int32]string{}
	observe := func(view replay.TickView) {
		count := view.Spec.Replicas
		if previous.Tick > 0 && previous.Spec.Replicas != count {
			promoted = query.RevisionHashFromControllerRevisionName(previous.RollTarget)
			recordGenScaleMomentsKeptPods(t, previous, view, promoted, kept)
		}
		previous = view
		if promoted == "" {
			return
		}
		for i, uid := range kept {
			pods := view.Pods[i]
			if len(pods) != 1 || string(pods[0].UID) != uid || pods[0].Labels[query.LabelRevisionHash] != promoted ||
				!podreadiness.ReadyAndServing(pods[0]) {
				t.Errorf("tick %d lost the serving pod of retained engine %d", view.Tick, i)
			}
		}
		for _, write := range view.PodWrites {
			if write.Verb != "create" {
				continue
			}
			i, ok := query.InstanceIdxFromLabels(write.Pod)
			if !ok || i < int32(len(kept)) || i >= count || write.Pod.Labels[query.LabelRevisionHash] != promoted {
				t.Errorf("tick %d created %s outside the added engines on the promoted version", view.Tick, write.Pod.Name)
			}
		}
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatal(err)
	}
	if promoted == "" {
		t.Fatal("the desired count did not change")
	}
	t.Logf("%d original engines kept their serving pods after resizing to %d", len(kept), previous.Spec.Replicas)
}

func recordGenScaleMomentsKeptPods(t *testing.T, previous, view replay.TickView, promoted string, kept map[int32]string) {
	t.Helper()
	for i := range previous.Spec.Replicas {
		pods := previous.Pods[i]
		if len(pods) != 1 || pods[0].UID == "" || pods[0].Labels[query.LabelRevisionHash] != promoted ||
			!podreadiness.ReadyAndServing(pods[0]) {
			t.Fatalf("tick %d resized before engine %d served the promoted version", view.Tick, i)
		}
		if i < view.Spec.Replicas {
			kept[i] = string(pods[0].UID)
		}
	}
}
