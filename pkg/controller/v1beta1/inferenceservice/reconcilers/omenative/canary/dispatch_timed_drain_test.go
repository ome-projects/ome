package canary

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

type countTimedPodLists struct {
	client.Reader
	lists int
	err   error
}

func (r *countTimedPodLists) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		r.lists++
		if r.err != nil {
			return r.err
		}
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestDispatch_TimedWaitRetriesAnUnreadablePodList(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startPDWire(t, twoStepTimed(90*time.Second), start)
	denied := errors.New("pod list unavailable")
	live := &countTimedPodLists{Reader: w.client, err: denied}
	w.deps.Reader = live
	w.dispatchAt(t, start.Add(89*time.Second))
	if live.lists != 0 {
		t.Fatalf("the wait still has one second left, got %d live lists", live.lists)
	}
	w.deps.Now = start.Add(90 * time.Second)
	if _, err := Dispatch(w.ctx, w.deps); !errors.Is(err, denied) || w.status().CurrentStep != 0 {
		t.Fatalf("a failed read must leave step 0 open for a retry, got step %d and error %v", w.status().CurrentStep, err)
	}
	annotate(w.isvc, constants.RolloutPromoteAnnotation, w.status().CanaryRevisionHash)
	w.dispatchAt(t, start.Add(91*time.Second))
	if live.lists != 1 || w.status().CurrentStep != 1 {
		t.Fatalf("an operator can promote without the timed check, got %d lists and step %d", live.lists, w.status().CurrentStep)
	}
}

func startTimedFinalDrain(t *testing.T, start time.Time) *pdWire {
	t.Helper()
	steps := twoStepTimed(time.Second)
	steps[1].Pause = &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 10 * time.Second}}
	w := startPDWire(t, steps, start)
	delay := int32(60)
	w.deps.Group.Canary.ScaleDownDelaySeconds = &delay
	w.dispatchAt(t, start.Add(time.Second))
	w.dispatchAt(t, start.Add(2*time.Second))
	return w
}

func TestDispatch_TimedFinalStepReadsPodsWhenItCanMove(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	live := &countTimedPodLists{Reader: w.client}
	w.deps.Reader = live
	w.dispatchAt(t, start.Add(12*time.Second))
	if live.lists != 2 || w.phase() != v1beta1.RolloutPhasePromoting {
		t.Fatalf("opening the final wait must read both members, got %d lists and phase %s", live.lists, w.phase())
	}
	for _, offset := range []time.Duration{22, 32, 42, 52} {
		w.dispatchAt(t, start.Add(offset*time.Second))
	}
	if live.lists != 2 || w.status().CurrentStep != 1 {
		t.Fatalf("four passes during the drain must keep step 1 without another live list, got %d lists and step %d", live.lists, w.status().CurrentStep)
	}
	w.dispatchAt(t, start.Add(62*time.Second))
	if live.lists != 4 || w.status().CurrentStep != 2 {
		t.Fatalf("releasing the last stable pair must read both members again, got %d lists and step %d", live.lists, w.status().CurrentStep)
	}
}

func TestDispatch_TimedFinalPauseEndsWhileTheDecoderRecovers(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	decoder := w.name + "-decoder-1"
	lostAt := start.Add(3 * time.Second)
	w.setRunner(t, decoder, runnerRunningSince(start), false)
	w.dispatchAt(t, lostAt)

	// The live engine pod started serving again at second 10. Its ten-second pause runs until second 20.
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool {
		if p.Name == w.name+"-engine-1" {
			p.Status.ContainerStatuses = []corev1.ContainerStatus{runnerDied(start.Add(8 * time.Second))}
			servedAgainAt(p, start.Add(10*time.Second))
		}
		return true
	}}
	for _, tc := range []struct {
		seconds time.Duration
		phase   v1beta1.RolloutPhase
	}{
		{12, v1beta1.RolloutPhasePaused},
		{19, v1beta1.RolloutPhasePaused},
		{20, v1beta1.RolloutPhasePromoting},
		{62, v1beta1.RolloutPhasePromoting},
	} {
		w.dispatchAt(t, start.Add(tc.seconds*time.Second))
		cs := w.status()
		if w.phase() != tc.phase || cs.CurrentStep != 1 || cs.Failed != nil {
			t.Fatalf("at second %d, got phase %s and status %+v, want %s at step 1", tc.seconds, w.phase(), cs, tc.phase)
		}
		if cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(lostAt) {
			t.Fatalf("at second %d, the decoder wait started at %v, want %v", tc.seconds, cs.CapacityWaitSince, lostAt)
		}
		for _, component := range w.deps.Group.Components {
			expectProjectedPartition(t, w.isvc, component, 2, 1)
		}
		expectTimedStablePair(t, w)
	}

	w.setRunner(t, decoder, runnerRunningSince(start), true)
	w.dispatchAt(t, start.Add(63*time.Second))
	if cs := w.status(); cs.CurrentStep != 2 || cs.CapacityWaitSince != nil || cs.Failed != nil {
		t.Fatalf("the recovered decoder must release the stable pair, got %+v", cs)
	}
	expectSoleTarget(t, w.isvc, v1beta1.EngineComponent, "engnew")
	expectSoleTarget(t, w.isvc, v1beta1.DecoderComponent, "decnew")
}

func TestDispatch_TimedDrainChecksTheDecoderBeforeRestoringTraffic(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	decoder := w.name + "-decoder-1"
	w.setRunner(t, decoder, runnerRunningSince(start), false)
	w.dispatchAt(t, start.Add(3*time.Second))

	// The replica still reports the lost decoder. The pod cache lists it as
	// Ready, while the API server lists only the decoder on the stable version.
	w.setRunner(t, decoder, runnerRunningSince(start), true)
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool { return p.Name != decoder }}
	dispatch := func(second int) {
		t.Helper()
		w.deps.Now = start.Add(time.Duration(second) * time.Second)
		if _, err := Dispatch(w.ctx, w.deps); err != nil {
			t.Fatal(err)
		}
	}
	for _, second := range []int{12, 13} {
		dispatch(second)
		if w.status().CurrentStep != 1 || w.phase() != v1beta1.RolloutPhasePromoting {
			t.Fatalf("at second %d the drain must hold step 1, got step %d, phase %s", second, w.status().CurrentStep, w.phase())
		}
		expectTimedStablePair(t, w)
	}

	live := &countTimedPodLists{Reader: w.client}
	w.deps.Reader = live
	for _, second := range []int{22, 23} {
		dispatch(second)
		expectSoleTarget(t, w.isvc, v1beta1.EngineComponent, "engnew")
		expectSoleTarget(t, w.isvc, v1beta1.DecoderComponent, "decnew")
		for _, component := range w.deps.Group.Components {
			expectProjectedPartition(t, w.isvc, component, 2, 1)
		}
	}
	if live.lists != 2 {
		t.Fatalf("only restoring traffic needs a pod list from each member, got %d lists", live.lists)
	}
}

func TestDispatch_TimedDrainTimesTheMissingLiveDecoder(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	w.deps.DefaultReadyTimeout = 20 * time.Second
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool { return p.Name != w.name+"-decoder-1" }}
	lostAt := start.Add(12 * time.Second)
	for _, second := range []int{12, 31} {
		w.dispatchAt(t, start.Add(time.Duration(second)*time.Second))
		cs := w.status()
		if cs.CurrentStep != 1 || w.phase() != v1beta1.RolloutPhasePromoting {
			t.Fatalf("at second %d the pause must have ended, got step %d, phase %s", second, cs.CurrentStep, w.phase())
		}
		if cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(lostAt) {
			t.Fatalf("at second %d the decoder wait began at %v, want %v", second, cs.CapacityWaitSince, lostAt)
		}
		expectTimedStablePair(t, w)
	}
	w.dispatchAt(t, start.Add(32*time.Second))
	cs := w.status()
	if cs.CurrentStep != 1 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the missing decoder must exhaust its twenty-second wait at step 1, got %+v", cs)
	}
	expectTimedStablePair(t, w)
}

func TestDispatch_TimedDrainTimesALossBeforeTheReplicaReportsIt(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	w.deps.DefaultReadyTimeout = 20 * time.Second
	w.dispatchAt(t, start.Add(12*time.Second))
	decoder := w.name + "-decoder-1"
	w.setRunner(t, decoder, runnerRunningSince(start), false)
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool { return p.Name != decoder }}

	// The replica still counts the decoder. The pod cache sees it stop serving,
	// then shows an earlier Ready update after the pod has disappeared.
	lostAt := start.Add(13 * time.Second)
	for _, second := range []int{13, 14, 32, 33} {
		if second == 14 {
			w.setRunner(t, decoder, runnerRunningSince(start), true)
		}
		w.deps.Now = start.Add(time.Duration(second) * time.Second)
		if _, err := Dispatch(w.ctx, w.deps); err != nil {
			t.Fatal(err)
		}
		cs := w.status()
		expectTimedStablePair(t, w)
		if cs.CapacityWaitSince == nil || !cs.CapacityWaitSince.Time.Equal(lostAt) {
			t.Errorf("at second %d the wait must start at second 13, got %v", second, cs.CapacityWaitSince)
		}
		if second < 33 && (cs.CurrentStep != 1 || w.phase() != v1beta1.RolloutPhasePromoting || cs.Failed != nil) {
			t.Fatalf("at second %d the drain must stay open at step 1, got %+v", second, cs)
		}
	}
	if cs := w.status(); cs.CurrentStep != 1 || cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCapacityTimeout {
		t.Fatalf("the missing decoder must exhaust its twenty-second wait at step 1, got %+v", cs)
	}
}

func TestDispatch_TimedDrainChecksTheReturnFromAStableRouteWithoutAWait(t *testing.T) {
	start := time.Unix(100000, 0)
	w := startTimedFinalDrain(t, start)
	w.dispatchAt(t, start.Add(12*time.Second))
	decoder := w.name + "-decoder-1"
	w.setRunner(t, decoder, runnerRunningSince(start), false)
	w.dispatchAt(t, start.Add(13*time.Second))
	expectTimedStablePair(t, w)

	// The saved service routes to the stable pair and has no recorded start for the capacity wait.
	w.status().CapacityWaitSince = nil
	w.setRunner(t, decoder, runnerRunningSince(start), true)
	w.deps.Reader = timedPodReader{w.client, func(p *corev1.Pod) bool { return p.Name != decoder }}
	w.dispatchAt(t, start.Add(14*time.Second))
	expectTimedStablePair(t, w)
	if since := w.status().CapacityWaitSince; since == nil || !since.Time.Equal(start.Add(14*time.Second)) {
		t.Fatalf("the live decoder is missing at second 14, got wait start %v", since)
	}
}
