package isvcreplay_test

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// Before the second edit the cluster samples the service. After it, each replica write advances the clock for its side.
type holdPublicationWatch struct {
	edits        int
	latest       map[v1beta1.ComponentType]replay.PairingPublication
	pending      []replay.PairingPublication
	seen         bool
	lastService  time.Time
	stableSince  time.Time
	convergedAt  time.Time
	checkedAt    int
	previous     replay.TickView
	limits       genPairingLimits
	observations []holdObservation
}

func (w *holdPublicationWatch) publication(event replay.PairingPublication) {
	if event.ProtocolEdit {
		w.protocolEdit()
		return
	}
	if !slices.Contains(pairingSides, event.Component) {
		return
	}
	if event.Deleted {
		delete(w.latest, event.Component)
	} else {
		w.latest[event.Component] = event
	}
	if w.edits >= 2 {
		w.pending = append(w.pending, event)
	}
}

func (w *holdPublicationWatch) protocolEdit() {
	w.edits++
	w.stableSince = time.Time{}
	w.convergedAt = time.Time{}
	w.checkedAt = 0
	if w.edits != 2 {
		return
	}
	// Opening the watch lists each replica before delivering later writes.
	for _, c := range pairingSides {
		if event, present := w.latest[c]; present {
			w.pending = append(w.pending, event)
		}
	}
}

func (w *holdPublicationWatch) sample(view replay.TickView) {
	w.sampleBeforeNextPass(view.Now)
	w.observe(view, w.pending)
	w.pending = nil
	w.previous = view
	if !w.stableSince.IsZero() && w.checkedAt == 0 {
		w.previous.Service = view.Service.DeepCopy()
	}
}

// Once the pods have settled, the cluster keeps polling during the grace for status.
// Between two replay passes the stored service still carries its preceding publication.
func (w *holdPublicationWatch) sampleBeforeNextPass(now time.Time) {
	for !w.stableSince.IsZero() && w.checkedAt == 0 {
		next := w.lastService.Add(trafficSamplePeriod)
		if !w.convergedAt.IsZero() {
			deadline := w.convergedAt.Add(w.limits.StatusGrace.Duration)
			if deadline.Before(next) {
				next = deadline
			}
		}
		if !next.After(w.previous.Now) || !next.Before(now) {
			return
		}
		prior := w.previous
		prior.Now = next
		w.observe(prior, nil)
		w.previous.Now = next
	}
}

func (w *holdPublicationWatch) observe(view replay.TickView, writes []replay.PairingPublication) {
	end := holdObservation{tick: view.Tick, now: view.Now}
	if w.edits > 0 {
		w.serviceSample(view, &end, false)
		for _, event := range writes {
			held := event.Gate == v1beta1.RolloutHoldGatePairing
			w.notePresence(held)
			sample := holdObservation{tick: view.Tick, now: view.Now, held: map[v1beta1.ComponentType]bool{event.Component: held}}
			w.observations = append(w.observations, sample)
		}
		end.converged = w.afterConvergence(view, &end)
	}
	end.seen = w.seen
	w.observations = append(w.observations, end)
	if end.converged && w.checkedAt == 0 {
		w.checkedAt = len(w.observations)
	}
}

// Samples after the final convergence check cannot clear an overdue hold.
func (w *holdPublicationWatch) result() []holdObservation {
	if w.checkedAt > 0 {
		return w.observations[:w.checkedAt]
	}
	return w.observations
}

func (w *holdPublicationWatch) serviceSample(view replay.TickView, sample *holdObservation, force bool) {
	if !force && !w.lastService.IsZero() && view.Now.Sub(w.lastService) < trafficSamplePeriod {
		return
	}
	w.lastService = view.Now
	held := make(map[v1beta1.ComponentType]bool)
	for _, c := range pairingSides {
		held[c] = serviceReportsPairingHold(view, c)
		w.notePresence(held[c])
	}
	if w.edits == 1 {
		sample.held = held
	}
}

func (w *holdPublicationWatch) notePresence(held bool) {
	if w.convergedAt.IsZero() && held {
		w.seen = true
	}
}

func (w *holdPublicationWatch) afterConvergence(view replay.TickView, sample *holdObservation) bool {
	first := w.convergedAt.IsZero()
	if first {
		if !w.settled(view) {
			return false
		}
		w.convergedAt = view.Now
	}
	// The service can take two more samples to reflect the last replica write.
	deadline := !view.Now.Before(w.convergedAt.Add(w.limits.StatusGrace.Duration))
	if first || deadline {
		w.serviceSample(view, sample, true)
	} else if !w.lastService.Equal(view.Now) {
		return false
	}
	for _, c := range pairingSides {
		if serviceReportsPairingHold(view, c) {
			return deadline
		}
	}
	return true
}

func (w *holdPublicationWatch) settled(view replay.TickView) bool {
	if !holdPodsReady(view) {
		w.stableSince = time.Time{}
		return false
	}
	if w.stableSince.IsZero() {
		w.stableSince = view.Now
	}
	return view.Now.Sub(w.stableSince) >= w.limits.Stable.Duration
}

func holdPodsReady(view replay.TickView) bool {
	if view.Service.Spec.Rollout == nil || len(view.Replicas) == 0 {
		return false
	}
	protocol := ptr.Deref(view.Service.Spec.Rollout.PairingProtocol, "")
	roles := v1beta1.ServiceRoles(&view.Service.Spec).Declared()
	if len(roles) == 0 {
		return false
	}
	for _, role := range roles {
		c := role.Type
		ir := view.Replicas[c]
		if ir == nil || ir.Spec.Replicas == nil {
			return false
		}
		paired := slices.Contains(pairingSides, c)
		if paired && (ir.Status.UpdateRevision == "" || ptr.Deref(ir.Spec.PairingProtocol, "") != protocol) {
			return false
		}
		if !holdSideReady(view.Pods[c], ir, protocol, paired) {
			return false
		}
	}
	return true
}

// A deleting pod leaves the live count. Each remaining pod has to be Ready on the requested protocol.
func holdSideReady(pods []*corev1.Pod, ir *v1beta1.InferenceReplica, protocol string, paired bool) bool {
	var size, live int32
	for _, r := range ir.Spec.Runners {
		size += r.Size
	}
	for _, p := range pods {
		if p.DeletionTimestamp != nil {
			continue
		}
		if !podreadiness.IsPodReady(p) || p.Status.Phase == corev1.PodFailed || p.Status.Phase == corev1.PodSucceeded {
			return false
		}
		if paired && (p.Labels[query.LabelPairingProtocol] != protocol || p.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(ir.Status.UpdateRevision)) {
			return false
		}
		live++
	}
	return (size > 0 || *ir.Spec.Replicas == 0) && live == *ir.Spec.Replicas*size
}

func TestPublishedHoldSources(t *testing.T) {
	decoder := v1beta1.DecoderComponent
	held := replay.PairingPublication{Component: decoder, Gate: v1beta1.RolloutHoldGatePairing}
	clear := replay.PairingPublication{Component: decoder, Gate: v1beta1.RolloutHoldGateRatio}
	edit := replay.PairingPublication{ProtocolEdit: true}
	w := holdPublicationWatch{latest: map[v1beta1.ComponentType]replay.PairingPublication{}}
	service := &v1beta1.InferenceService{}
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{decoder: {Lifecycle: &v1beta1.LifecycleStatus{}}}
	at := func(s int) { w.sample(replay.TickView{Tick: s, Now: time.Unix(int64(s), 0), Service: service}) }
	w.publication(held)
	at(5)
	w.publication(edit)
	at(10)
	if w.seen || len(publishedHoldSpans(w.observations)) != 0 {
		t.Fatal("the first service sample was clear")
	}
	w.publication(clear)
	w.publication(edit)
	w.publication(held)
	w.publication(clear)
	at(20)
	spans := publishedHoldSpans(w.observations)
	if len(spans) != 1 || spans[0].open || spans[0].length(time.Unix(20, 0)) != 0 || !w.seen {
		t.Fatalf("two replica writes at second 20 gave %+v", spans)
	}
	service.Status.Components[decoder].Lifecycle.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGatePairing}
	at(300)
	if len(publishedHoldSpans(w.observations)) != 1 {
		t.Fatal("a late service copy reopened the replica's released hold")
	}
}

func TestPublishedHoldBeforeConvergence(t *testing.T) {
	end := time.Unix(200, 0)
	open := []holdSpan{{open: true, first: end.Add(-20 * time.Second)}}
	bound := publishedHoldBound{limit: time.Minute}
	if got := publishedHoldFindings(open, bound, holdObservation{now: end}); len(got) != 0 {
		t.Fatalf("a rollout still updating at 20 seconds: %v", got)
	}
	if got := publishedHoldFindings(open, bound, holdObservation{now: end, converged: true}); len(got) != 1 {
		t.Fatal("the completed rollout still reported the hold")
	}
}

func TestPublishedHoldAfterTheStatusGrace(t *testing.T) {
	var view replay.TickView
	observeWalk(t, "published-hold-outlasts-240s-limit", func(v replay.TickView) { view = v })
	if !holdPodsReady(view) {
		t.Fatal("the last pods should all be Ready on the requested revision")
	}
	limits := genPairingLimitsFromFixture(t)
	w := holdPublicationWatch{limits: limits}
	w.publication(replay.PairingPublication{ProtocolEdit: true})
	lifecycle := view.Service.Status.Components[v1beta1.DecoderComponent].Lifecycle
	lifecycle.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGatePairing}
	w.sample(view)
	view.Now = view.Now.Add(limits.Stable.Duration)
	w.sample(view)
	if w.checkedAt != 0 {
		t.Fatal("the service still has time to copy the release")
	}
	view.Now = view.Now.Add(limits.StatusGrace.Duration)
	w.sample(view)
	lifecycle.RolloutHold = nil
	view.Now = view.Now.Add(trafficSamplePeriod)
	w.sample(view)
	samples := w.result()
	spans := publishedHoldSpans(samples)
	end := samples[len(samples)-1]
	if len(publishedHoldFindings(spans, publishedHoldBound{limit: limits.Hold.Duration}, end)) != 1 {
		t.Fatal("the service still reported the hold at its deadline")
	}
}

func TestPublishedHoldSamplesDuringTheGrace(t *testing.T) {
	var final replay.TickView
	observeWalk(t, "published-hold-outlasts-240s-limit", func(v replay.TickView) { final = v })
	limits := genPairingLimitsFromFixture(t)
	observe := func(w *holdPublicationWatch, after time.Duration, ready, held bool) {
		v := final
		v.Now = final.Now.Add(after)
		v.Service = final.Service.DeepCopy()
		if !ready {
			v.Pods = nil
		}
		if held {
			v.Service.Status.Components[v1beta1.DecoderComponent].Lifecycle.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGatePairing}
		}
		w.sample(v)
	}
	t.Run("convergence falls between timer samples", func(t *testing.T) {
		w := holdPublicationWatch{limits: limits}
		w.publication(replay.PairingPublication{ProtocolEdit: true})
		offset := trafficSamplePeriod / 2
		observe(&w, 0, false, true)
		observe(&w, offset, true, true)
		observe(&w, trafficSamplePeriod, true, true)
		observe(&w, offset+limits.Stable.Duration, true, false)
		spans := publishedHoldSpans(w.result())
		if len(spans) != 1 || spans[0].open {
			t.Fatalf("the first convergence sample should see the release: %+v", spans)
		}
	})
	t.Run("the next replica pass runs after the deadline", func(t *testing.T) {
		w := holdPublicationWatch{limits: limits}
		w.publication(replay.PairingPublication{ProtocolEdit: true})
		observe(&w, 0, true, true)
		after := limits.Stable.Duration + limits.StatusGrace.Duration + trafficSamplePeriod
		observe(&w, after, true, false)
		result := w.result()
		last := result[len(result)-1]
		if !last.converged || len(publishedHoldFindings(publishedHoldSpans(result), publishedHoldBound{limit: limits.Hold.Duration}, last)) != 1 {
			t.Fatal("the stored hold stayed open throughout the grace")
		}
	})
}
