package replay_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// The node-loss walks allow the first retry delay plus 90 seconds for an answer.
const genNodeFaultsAnswerSlack = 90 * time.Second

type genNodeFaultsLoss struct {
	node        string
	tick        int
	at          time.Time
	taken       sets.Set[int32]
	pods        map[types.UID]string
	answered    sets.Set[int32]
	whole       sets.Set[int32]
	lastAnswer  time.Duration
	lastServing time.Duration
}

type genNodeFaultsLanding struct {
	instances  int
	pods       int
	wholeOnNew int
	boundOnNew int
}

func TestGenNodeFaultsRecoverTheLostPods(t *testing.T) {
	scenarios := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		scenarios[tc.name] = tc.scenario
	}
	for name, want := range map[string]genNodeFaultsLanding{
		"gen-node-faults-fifteen-idle-node-loss":                         {3, 3, -1, 0},
		"gen-node-faults-twenty-four-recreate-first-bound-pod-lost":      {9, 9, 0, 3},
		"gen-node-faults-twenty-four-recreate-first-loss-before-binding": {6, 6, 0, 0},
		"gen-node-faults-twenty-four-recreate-first-loss-with-binding":   {6, 6, 0, 0},
		"gen-node-faults-twenty-four-surge-last-both-pods-lost":          {8, 9, 23, 24},
		"gen-node-faults-twenty-four-surge-last-old-pod-lost":            {1, 1, 23, 24},
		"gen-node-faults-twenty-four-surge-last-peers-lost":              {8, 8, 23, 23},
	} {
		t.Run(name, func(t *testing.T) {
			if scenarios[name] == nil {
				t.Fatal("missing walk", name)
			}
			genNodeFaultsCheckRecovery(t, scenarios[name], want)
		})
	}
}

func genNodeFaultsCheckRecovery(t *testing.T, scenario *replay.Scenario, want genNodeFaultsLanding) {
	t.Helper()
	delay, err := time.ParseDuration(scenario.Initial.Config.UpdateRetry.InitialDelay)
	if err != nil {
		t.Fatal(err)
	}
	var previous replay.TickView
	loss := genNodeFaultsLoss{}
	observe := func(view replay.TickView) {
		for _, event := range scenario.Timeline[view.Tick-1].Events {
			if event.ID == "pod.nodeLost" && event.Variant == "NodeGone" {
				genNodeFaultsCheckMoment(t, previous, want)
				loss = genNodeFaultsReadLoss(t, previous, view, event.Args.Pod)
			}
		}
		genNodeFaultsCheckServing(t, view, loss.taken)
		loss.genNodeFaultsReadAnswers(t, view)
		previous = view
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatal(err)
	}
	if len(loss.taken) != want.instances || len(loss.pods) != want.pods {
		t.Fatalf("lost %d pods on %d Instances, expected %d pods on %d Instances", len(loss.pods), len(loss.taken), want.pods, want.instances)
	}
	window := delay + genNodeFaultsAnswerSlack
	if !loss.answered.Equal(loss.taken) || loss.lastAnswer > window {
		t.Errorf("%d of %d affected Instances had a bound pod, last answer at %s, limit %s", len(loss.answered), len(loss.taken), loss.lastAnswer, window)
	}
	for _, name := range loss.pods {
		write := fmt.Sprintf("tick=%d pod delete name=%s grace=0 uidPrecondition=set\n", loss.tick, name)
		if !strings.Contains(trace, write) {
			t.Errorf("tick %d: OME did not delete %s by UID with zero grace", loss.tick, name)
		}
	}
	if want.wholeOnNew < 0 && (!loss.whole.Equal(loss.taken) || loss.lastServing > window) {
		t.Errorf("%d of %d affected idle Instances served, last at %s, limit %s", len(loss.whole), len(loss.taken), loss.lastServing, window)
	}
	for index := range loss.taken {
		if !genNodeFaultsInRotation(previous, previous.Pods[index]) {
			t.Errorf("tick %d: affected Instance %d has no serving pod in rotation", previous.Tick, index)
		}
	}
	genNodeFaultsCheckStarts(t, trace, loss.taken)
	t.Logf("%d ticks, %d lost pods on %d Instances, last answer at %s, %d back in rotation by %s",
		previous.Tick, len(loss.pods), len(loss.taken), loss.lastAnswer, len(loss.whole), loss.lastServing)
}

// A last Instance still has a live old pod. A rotating push needs only its first new pod to exist.
func genNodeFaultsCheckMoment(t *testing.T, before replay.TickView, want genNodeFaultsLanding) {
	t.Helper()
	if want.wholeOnNew < 0 {
		if len(before.Revisions) != 1 {
			t.Errorf("idle service has %d revisions", len(before.Revisions))
		}
		return
	}
	target := revisionHash(before.RollTarget)
	whole, targets, bound := 0, 0, 0
	for _, pods := range before.Pods {
		live, serving := 0, 0
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				continue
			}
			live++
			if pod.Labels[query.LabelRevisionHash] != target {
				continue
			}
			targets++
			if pod.Spec.NodeName != "" {
				bound++
			}
			if podreadiness.ReadyAndServing(pod) {
				serving++
			}
		}
		if live > 0 && live == serving {
			whole++
		}
	}
	if targets == 0 || bound != want.boundOnNew || whole != want.wholeOnNew {
		t.Errorf("before node loss: %d target pods, %d bound, %d Instances fully serving the target, expected %d bound and %d fully serving",
			targets, bound, whole, want.boundOnNew, want.wholeOnNew)
	}
}

func genNodeFaultsReadLoss(t *testing.T, before, after replay.TickView, victim *replay.PodRef) genNodeFaultsLoss {
	t.Helper()
	loss := genNodeFaultsLoss{tick: after.Tick, at: after.Now, taken: sets.New[int32](), pods: map[types.UID]string{}, answered: sets.New[int32](), whole: sets.New[int32]()}
	for _, pod := range before.Pods[victim.Index] {
		ordinal, ok := query.PodOrdinalFromLabels(pod)
		if ok && ordinal == victim.Ordinal && podreadiness.ReadyAndServing(pod) {
			loss.node = pod.Spec.NodeName
		}
	}
	if loss.node == "" {
		t.Fatalf("tick %d: the selected serving pod has no node", after.Tick)
	}
	for index, pods := range before.Pods {
		for _, pod := range pods {
			if pod.Spec.NodeName == loss.node {
				loss.taken.Insert(index)
				loss.pods[pod.UID] = pod.Name
			}
		}
	}
	return loss
}

func (loss *genNodeFaultsLoss) genNodeFaultsReadAnswers(t *testing.T, view replay.TickView) {
	t.Helper()
	for index := range loss.taken {
		for _, pod := range view.Pods[index] {
			if _, lost := loss.pods[pod.UID]; lost || pod.Spec.NodeName == loss.node {
				t.Errorf("tick %d: %s still stands on the deleted node", view.Tick, pod.Name)
				continue
			}
			if pod.DeletionTimestamp != nil || pod.Spec.NodeName == "" {
				continue
			}
			if !loss.answered.Has(index) {
				loss.answered.Insert(index)
				loss.lastAnswer = view.Now.Sub(loss.at)
			}
			if !loss.whole.Has(index) && podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != "" {
				loss.whole.Insert(index)
				loss.lastServing = view.Now.Sub(loss.at)
			}
		}
	}
}

func genNodeFaultsCheckServing(t *testing.T, view replay.TickView, taken sets.Set[int32]) {
	t.Helper()
	down, err := intstr.GetScaledValueFromIntOrPercent(view.Spec.MaxUnavailable, int(view.Spec.Replicas), true)
	if err != nil {
		t.Fatal(err)
	}
	serving := 0
	for index, pods := range view.Pods {
		if !taken.Has(index) && genNodeFaultsInRotation(view, pods) {
			serving++
		}
	}
	if want := int(view.Spec.Replicas) - len(taken) - down; serving < want {
		t.Errorf("tick %d: %d unaffected Instances serve in rotation, need %d", view.Tick, serving, want)
	}
}

func genNodeFaultsInRotation(view replay.TickView, pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod.DeletionTimestamp == nil && podreadiness.ReadyAndServing(pod) && view.Routed[pod.Name] != "" {
			return true
		}
	}
	return false
}

func genNodeFaultsCheckStarts(t *testing.T, trace string, taken sets.Set[int32]) {
	t.Helper()
	tries := countRetryTries(trace)
	for _, counts := range []map[retryTryKey]int{tries.operations, tries.podSets} {
		for key, count := range counts {
			if count > 1 && !taken.Has(int32(key.slot)) {
				t.Errorf("unaffected Instance %d started %d times on revision %s", key.slot, count, key.revision)
			}
		}
	}
}
