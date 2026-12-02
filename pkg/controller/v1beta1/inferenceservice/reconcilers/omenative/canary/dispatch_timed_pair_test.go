package canary

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The replica still reports its last serving count while the API shows a change to one pod.
type timedPodReader struct {
	client.Reader
	change func(*corev1.Pod) bool
}

func (r timedPodReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if err := r.Reader.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		kept := pods.Items[:0]
		for i := range pods.Items {
			if r.change(&pods.Items[i]) {
				kept = append(kept, pods.Items[i])
			}
		}
		pods.Items = kept
	}
	return nil
}

func expectTimedStablePair(t *testing.T, w *pdWire) {
	t.Helper()
	t.Run("engine traffic", func(t *testing.T) { expectSoleTarget(t, w.isvc, v1beta1.EngineComponent, "engold") })
	t.Run("decoder traffic", func(t *testing.T) { expectSoleTarget(t, w.isvc, v1beta1.DecoderComponent, "decold") })
}

func TestDispatch_TimedWaitRoutesAroundARestartingDecoder(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startPDWire(t, twoStepTimed(90*time.Second), start)
	died := start.Add(85 * time.Second)
	ready := false
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool {
		if p.Name == w.name+"-decoder-1" {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDied(died)}
			notReady(p)
			if ready {
				servedAgainAt(p, start.Add(95*time.Second))
			}
		}
		return true
	}}
	w.dispatchAt(t, start.Add(90*time.Second))
	if w.status().CurrentStep != 0 || w.status().Failed != nil || w.status().ObservedTrafficWeight != 50 {
		t.Fatalf("the step must keep waiting at its configured 50%% split: %+v", w.status())
	}
	expectTimedStablePair(t, w)

	ready = true
	w.dispatchAt(t, start.Add(184*time.Second))
	if w.status().CurrentStep != 0 {
		t.Fatal("the decoder has served for only 89 seconds")
	}
	expectTargets(t, w.isvc, v1beta1.EngineComponent, map[string]trafficWant{"engold": {percent: 50}, "engnew": {percent: 50, latest: true}})
	expectTargets(t, w.isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 50}, "decnew": {percent: 50, latest: true}})
	w.dispatchAt(t, start.Add(185*time.Second))
	if w.status().CurrentStep != 1 {
		t.Fatal("the decoder has served the full 90 seconds")
	}
}

func TestDispatch_TimedFinalStepKeepsTheLastServingPair(t *testing.T) {
	start := time.Unix(100000, 0)
	steps := twoStepTimed(time.Second)
	steps[1].Pause = &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 90 * time.Second}}
	w := startPDWire(t, steps, start)
	w.dispatchAt(t, start.Add(time.Second))
	w.dispatchAt(t, start.Add(2*time.Second))
	if w.status().CurrentStep != 1 || w.status().ObservedTrafficWeight != 100 {
		t.Fatalf("the last step must be serving before the decoder disappears: %+v", w.status())
	}
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool { return p.Name != w.name+"-decoder-1" }}
	w.dispatchAt(t, start.Add(92*time.Second))
	if w.status().CurrentStep != 1 || w.status().Failed != nil {
		t.Errorf("the missing decoder must keep step 1 open, got step %d, failure %v", w.status().CurrentStep, w.status().Failed)
	}
	for _, component := range w.deps.Group.Components {
		p, ok := EffectivePartition(w.isvc, rollout.Policies{}, component, 2)
		if !ok || p == nil || *p != 1 {
			t.Errorf("%s must keep its last stable instance, got partition %s", component, fmtPartition(p))
		}
	}
	expectTimedStablePair(t, w)
	w.deps.Reader = w.client
	w.dispatchAt(t, start.Add(93*time.Second))
	if w.status().CurrentStep != 2 {
		t.Fatal("the last stable instances can roll once both new pods serve")
	}
}

func TestDispatch_TimedCrashUsesTheStablePairThatNowServes(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startPDWire(t, twoStepTimed(90*time.Second), start)
	w.setRunner(t, w.name+"-decoder-0", runnerRunningSince(start), false)
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool {
		switch p.Name {
		case w.name + "-decoder-0":
			servedAgainAt(p, start.Add(80*time.Second))
		case w.name + "-decoder-1":
			p.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDeadAgain(start.Add(40 * time.Second))}
			notReady(p)
		}
		return true
	}}
	w.dispatchAt(t, start.Add(90*time.Second))
	cs := w.status()
	if cs.CurrentStep != 0 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the second exit must stop the current step, got %+v", cs)
	}
	expectTimedStablePair(t, w)
}

func TestDispatch_TimedWaitNeedsBothCountedInstances(t *testing.T) {
	start := time.Unix(100000, 0)
	w := armTimedCanaryWire(t, 90*time.Second, start)
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool {
		if p.Name == "target-3" {
			p.Name = "target-2-extra"
			p.UID = "extra-pod"
			p.Labels[query.LabelInstanceIdx] = "2"
		}
		return true
	}}
	w.dispatchAt(t, start.Add(90*time.Second))
	expectHeldAt(t, w.isvc, 0, "one of two required new instances is missing")
	w.deps.Reader = w.client
	w.dispatchAt(t, start.Add(91*time.Second))
	if cs, _ := w.status(); cs.CurrentStep != 1 {
		t.Fatalf("two serving instances can advance, got step %d", cs.CurrentStep)
	}
}

func TestDispatch_TimedWaitNeedsTheWorkersOfEachDecoder(t *testing.T) {
	for _, state := range []string{"absent", "old revision", "finished"} {
		t.Run(state, func(t *testing.T) {
			start := time.Unix(100000, 0)
			u := newPDGangUnit(t, "timed-gang")
			u.deps.Group.Canary.Steps = twoStepTimed(90 * time.Second)
			u.deps.Now = start
			u.dispatch("both new decoder gangs serve")
			u.deps.Reader = timedPodReader{u.c, func(p *corev1.Pod) bool {
				if p.Name != "timed-gang-decoder-3-worker-0" {
					return true
				}
				switch state {
				case "absent":
					return false
				case "old revision":
					p.Labels[query.LabelRevisionHash] = pdGangStartRev
				case "finished":
					p.Status.Phase = corev1.PodFailed
				}
				return true
			}}
			u.deps.Now = start.Add(90 * time.Second)
			u.dispatch("one new decoder has only its leader")
			if cs := u.status(); cs.CurrentStep != 0 || cs.Failed != nil {
				t.Fatalf("only one of the two required decoder gangs can serve, got step %d and failure %v", cs.CurrentStep, cs.Failed)
			}
			u.deps.Reader = u.c
			u.deps.Now = start.Add(91 * time.Second)
			u.dispatch("both new decoder gangs serve again")
			if cs := u.status(); cs.CurrentStep != 1 {
				t.Fatalf("two complete decoder gangs can advance, got step %d", cs.CurrentStep)
			}
		})
	}
}

func TestDispatch_TimedWaitCountsBothWorkersWithoutOrdinalLabels(t *testing.T) {
	start := time.Unix(100000, 0)
	u := newPDGangUnit(t, "timed-workers")
	setTwoDecoderWorkersWithoutOrdinalLabels(t, u)
	u.deps.Now = start
	u.deps.Group.Canary.Steps = twoStepTimed(90 * time.Second)
	u.dispatch("the first step serves")
	if u.status().ObservedTrafficWeight != 50 || u.phase() != v1beta1.RolloutPhasePaused {
		t.Fatalf("both new gangs must serve the first split, got weight %d and phase %s", u.status().ObservedTrafficWeight, u.phase())
	}
	u.deps.Reader = timedPodReader{u.c, func(p *corev1.Pod) bool {
		return p.Name != "timed-workers-decoder-3-worker-1"
	}}
	u.deps.Now = start.Add(90 * time.Second)
	u.dispatch("one decoder worker is missing")
	if got := u.status().CurrentStep; got != 0 {
		t.Fatalf("one complete new decoder gang must keep step 0, got step %d", got)
	}
	u.deps.Reader = timedPodReader{u.c, func(p *corev1.Pod) bool {
		if p.Name == "timed-workers-decoder-3-worker-1" {
			p.Name = "timed-workers-decoder-3-worker-2"
		}
		return true
	}}
	u.deps.Now = start.Add(91 * time.Second)
	u.dispatch("a different worker fills neither required place")
	if got := u.status().CurrentStep; got != 0 {
		t.Fatalf("the decoder needs workers 0 and 1, got step %d with workers 0 and 2", got)
	}
	u.deps.Reader = u.c
	u.deps.Now = start.Add(92 * time.Second)
	u.dispatch("both workers serve in each decoder gang")
	if got := u.status().CurrentStep; got != 1 {
		t.Fatalf("two complete new decoder gangs must advance to step 1, got step %d", got)
	}
}

func setTwoDecoderWorkersWithoutOrdinalLabels(t *testing.T, u *pdGangUnit) {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := u.c.Get(u.ctx, irprojector.RoleReplicaKey(u.isvc, v1beta1.DecoderComponent), ir); err != nil {
		t.Fatal(err)
	}
	ir.Spec.Runners[1].Size = 2
	if err := u.c.Update(u.ctx, ir); err != nil {
		t.Fatal(err)
	}
	var pods corev1.PodList
	if err := u.c.List(u.ctx, &pods, client.InNamespace(u.ns), client.MatchingLabels{constants.OMEComponentLabel: string(v1beta1.DecoderComponent)}); err != nil {
		t.Fatal(err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		delete(pod.Labels, query.LabelPodOrdinal)
		if err := u.c.Update(u.ctx, pod); err != nil {
			t.Fatal(err)
		}
		if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
			worker := pod.DeepCopy()
			worker.Name = strings.TrimSuffix(pod.Name, "-0") + "-1"
			worker.UID, worker.ResourceVersion = "", ""
			if err := u.c.Create(u.ctx, worker); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestDispatch_TimedWaitRequiresAnIdentifiedWorker(t *testing.T) {
	checkTimedMissingWorker(t, true)
}

func TestDispatch_TimedWaitChecksTheOnlyDecoderWorker(t *testing.T) {
	checkTimedMissingWorker(t, false)
}

func checkTimedMissingWorker(t *testing.T, twoWorkers bool) {
	t.Helper()
	for _, extra := range []string{"copy", "outside the runner size"} {
		t.Run(extra, func(t *testing.T) {
			start := time.Unix(100000, 0)
			u := newPDGangUnit(t, "timed-workers")
			if twoWorkers {
				setTwoDecoderWorkersWithoutOrdinalLabels(t, u)
			}
			u.deps.Now = start
			u.deps.Group.Canary.Steps = twoStepTimed(90 * time.Second)
			u.dispatch("two decoder gangs serve the first step")
			u.deps.Reader = timedPodReader{u.c, func(p *corev1.Pod) bool {
				if p.Name == "timed-workers-decoder-3-worker-0" {
					p.UID = "other-worker"
					delete(p.Labels, query.LabelPodOrdinal)
					p.Name = "timed-workers-decoder-3-worker-copy"
					if extra == "outside the runner size" {
						p.Name = "timed-workers-decoder-3-worker-2"
						p.Labels[query.LabelPodOrdinal] = "2"
					}
					p.Spec.Hostname = p.Name
				}
				return true
			}}
			u.deps.Now = start.Add(90 * time.Second)
			u.dispatch("decoder 3 has a copy in place of worker 0")
			if got := u.status().CurrentStep; got != 0 {
				t.Fatalf("decoder 3 has no worker 0, got step %d", got)
			}
			u.deps.Reader = u.c
			u.deps.Now = start.Add(91 * time.Second)
			u.dispatch("worker 0 serves in both decoder gangs")
			if got := u.status().CurrentStep; got != 1 {
				t.Fatalf("the two complete decoder gangs must advance, got step %d", got)
			}
		})
	}
}

func TestServingPodOrdinalReadsTheActiveGangPosition(t *testing.T) {
	row := &v1beta1.OMENativeInstanceStatus{Index: 3, ActiveOrdinal: 1}
	revisions := observedCanaryRevisions{runners: []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: 1},
	}}
	for _, number := range []string{"0", "1", "2"} {
		pod := canaryRunnerPod("default", "service", "decoder", "target", "service-decoder-3-worker-"+number, v1beta1.RunnerNameWorker, number)
		for _, labeled := range []bool{true, false} {
			if !labeled {
				delete(pod.Labels, query.LabelPodOrdinal)
			}
			ordinal, ok := revisions.servingPodOrdinal(pod, row, string(v1beta1.RunnerNameWorker))
			if ok != (number == "1") || (ok && ordinal != row.ActiveOrdinal) {
				t.Errorf("worker %s with label %t and active position 1 gave %d, %t", number, labeled, ordinal, ok)
			}
		}
	}
}
