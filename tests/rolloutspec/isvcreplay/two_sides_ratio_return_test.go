package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// A rollback gets its own clock when both sides target their original revisions
// again. Only a change between incompatible protocols needs a last partner.
type ratioReturn struct {
	pushProtocol string
	protocol     string
	requested    string
	takenBack    bool
	changedAt    time.Duration
	last         *returningPartner
	targets      map[v1beta1.ComponentType]string
	pushed       map[v1beta1.ComponentType]string
	original     map[v1beta1.ComponentType]map[string]bool
	before       map[v1beta1.ComponentType]map[int32]*instancePods
	windows      map[v1beta1.ComponentType]time.Duration
	finished     bool
	held         bool
	beforeStatus *twoSidesFinding
}

func (r *ratioReturn) retargeted(view replay.TickView, p *twoSidesPicture) bool {
	if view.Service == nil {
		return false
	}
	protocol := view.Service.Spec.RolloutPairingProtocol()
	if protocol == r.requested {
		return false
	}
	if r.protocol == "" {
		r.last, r.finished, r.beforeStatus = nil, false, nil
	}
	r.requested, r.changedAt = protocol, p.at
	r.takenBack = protocol != "" && r.pushProtocol != "" && protocol != r.pushProtocol && r.originalPodsSpeak(view, protocol)
	return r.takenBack
}

// A retry pauses the clock. An operator can still change the request before the retry ends.
func (r *ratioReturn) hold(view replay.TickView, p *twoSidesPicture) {
	r.held = true
	if !r.takenBack || r.protocol != "" {
		return
	}
	r.retargeted(view, p)
	if r.beforeStatus != nil && r.pendingTargets(view, p) == nil {
		r.beforeStatus = nil
	}
}

func (r *ratioReturn) originalPodsSpeak(view replay.TickView, protocol string) bool {
	for _, c := range pairingSides {
		if !slices.ContainsFunc(view.Pods[c], func(pod *corev1.Pod) bool {
			return r.original[c][pod.Labels[query.LabelRevisionHash]] && pod.Labels[query.LabelPairingProtocol] == protocol
		}) {
			return false
		}
	}
	return true
}

func (r *ratioReturn) begins(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) bool {
	if view.Service == nil {
		return false
	}
	protocol := view.Service.Spec.RolloutPairingProtocol()
	if protocol == "" {
		return false
	}
	if w.open && !p.goesBack {
		r.rememberPush(view, p, protocol)
		return false
	}
	if r.protocol != "" || r.pushProtocol == "" || protocol == r.pushProtocol {
		return false
	}
	if !r.takenBack && !r.originalPodsSpeak(view, protocol) {
		return false
	}
	for _, c := range pairingSides {
		if !r.original[c][targetOf(view, c)] {
			return false
		}
	}
	r.protocol = protocol
	r.targets = map[v1beta1.ComponentType]string{}
	for _, c := range pairingSides {
		r.targets[c] = targetOf(view, c)
	}
	return true
}

func (r *ratioReturn) rememberPush(view replay.TickView, p *twoSidesPicture, protocol string) {
	if r.pushProtocol != "" && protocol != r.pushProtocol {
		return
	}
	r.pushProtocol = protocol
	r.before = p.pods
	if r.pushed == nil {
		r.pushed = map[v1beta1.ComponentType]string{}
		r.original = maps.Clone(p.old)
	}
	for _, c := range pairingSides {
		r.pushed[c] = targetOf(view, c)
	}
}

// All visible pods can serve the original version while the last partner is
// absent. Keep its clock running until that particular instance serves.
func (r *ratioReturn) missingPartner(view replay.TickView, p *twoSidesPicture) bool {
	if r.last != nil || r.beforeStatus != nil {
		return true
	}
	if r.finished || r.original == nil || view.Service == nil {
		return false
	}
	protocol := view.Service.Spec.RolloutPairingProtocol()
	if protocol == "" || protocol == r.pushProtocol {
		return false
	}
	missing := false
	for _, c := range pairingSides {
		hash := targetOf(view, c)
		if !r.original[c][hash] {
			return false
		}
		n := p.desired[c]
		missing = missing || (n > 1 && p.inRotationOn(c, hash, n) == n-1)
	}
	return missing
}

func (r *ratioReturn) remaining(c v1beta1.ComponentType, peer returnSide) sets.Set[int32] {
	if len(peer.started) > 0 {
		return peer.started
	}
	missing := sets.New[int32]()
	for index, inst := range r.before[c] {
		if inst.pods[r.pushed[c]] > 0 && !peer.restored.Has(index) {
			missing.Insert(index)
		}
	}
	return missing
}

// A serving peer can rebuild once enough of the opposite side has returned.
// The index identifies the peer even while its old pod is gone.
type returningPartner struct {
	side          v1beta1.ComponentType
	index         int32
	siblings      sets.Set[int32]
	minimum, most int32
	free          bool
	since         time.Duration
	moveWindow    time.Duration
	rebuildWindow time.Duration
}

type returnSide struct {
	restored, rejected, started sets.Set[int32]
}

func (r *ratioReturn) instances(view replay.TickView, p *twoSidesPicture, c v1beta1.ComponentType) returnSide {
	side := returnSide{sets.New[int32](), sets.New[int32](), sets.New[int32]()}
	invalid := sets.New[string]()
	members := map[string][]*corev1.Pod{}
	for _, pod := range view.Pods[c] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil {
			continue
		}
		hash := pod.Labels[query.LabelRevisionHash]
		key := podsKey(c, index, hash)
		members[key] = append(members[key], pod)
		protocol := r.protocol
		if hash != r.targets[c] {
			protocol = r.pushProtocol
		}
		if pod.Labels[query.LabelPairingProtocol] != protocol || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			invalid.Insert(key)
		}
	}
	runners := view.Replicas[c].Spec.Runners
	for index, inst := range p.pods[c] {
		if index < 0 || index >= p.desired[c] {
			continue
		}
		for hash, n := range inst.pods {
			serving := side.restored
			if hash != r.targets[c] {
				side.started.Insert(index)
				if hash != r.pushed[c] {
					continue
				}
				serving = side.rejected
			}
			key := podsKey(c, index, hash)
			if inst.serving[hash] == n && !invalid.Has(key) && returnHasMembers(members[key], runners) {
				serving.Insert(index)
			}
		}
	}
	return side
}

// Each runner must supply its own pods. A second leader cannot serve a missing worker's position.
func returnHasMembers(pods []*corev1.Pod, runners []v1beta1.Runner) bool {
	if len(runners) == 0 {
		return slices.ContainsFunc(pods, query.RoutedRunner)
	}
	for _, runner := range runners {
		slots := sets.New[int32]()
		for _, pod := range pods {
			role := v1beta1.RunnerName(pod.Labels[query.LabelRunner])
			if role == "" {
				role = v1beta1.RunnerNameDefault
			}
			ordinal, ok := query.PodOrdinalFromLabels(pod)
			if role == runner.Name && ok && ordinal >= 0 && (role == v1beta1.RunnerNameDefault || ordinal < runner.Size) {
				slots.Insert(ordinal)
			}
		}
		if int32(slots.Len()) < runner.Size {
			return false
		}
	}
	return true
}

func (w *twoSidesWatch) returnStrategy(view replay.TickView, p *twoSidesPicture, c v1beta1.ComponentType) (surges bool, minimum int32, known bool) {
	count := p.desired[c]
	budget := coordination.MaxUnavailableBudget(p.group.pacing, count)
	if p.group.canary {
		budget = count
	}
	if strategy, ok := declaredStrategy(view.Replicas[c]); ok {
		if ru := strategy.RollingUpdate; ru != nil && ru.MaxUnavailable != nil {
			budget = min(budget, ownBudget(*ru.MaxUnavailable, count))
		}
		return strategy.Type == "" || strategy.Type == v1beta1.UpdateStrategySurgeThenDrain, count - budget, true
	}
	if w.matrix != nil {
		return w.matrix.surges(c), count - min(budget, w.matrix.unavailable[c]), true
	}
	return false, 0, false
}

func (s returnSide) canRebuild(ahead returnSide, minimum int32) bool {
	return int32(len(ahead.restored)) >= minimum || ahead.restored.IsSuperset(ahead.rejected) || len(s.rejected) == 0
}

func (r *ratioReturn) lastReturningPartner(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, sides map[v1beta1.ComponentType]returnSide) *returningPartner {
	for _, side := range pairingSides {
		peer := sides[side]
		started := r.remaining(side, peer)
		if p.desired[side] < 2 || int32(len(peer.restored)) != p.desired[side]-1 || len(started) != 1 {
			continue
		}
		index := sets.List(started)[0]
		ahead := pairingPeerOf(side)
		surges, _, rebuiltKnown := w.returnStrategy(view, p, side)
		_, minimum, aheadKnown := w.returnStrategy(view, p, ahead)
		n := int32(len(sides[ahead].restored))
		sample := returnSample{ahead: ahead, maximum: max(n, minimum)}
		if peer.restored.Has(index) || surges || !rebuiltKnown || !aheadKnown || !sample.needsAllowance(p, nil) {
			continue
		}
		return &returningPartner{
			side: side, index: index, siblings: peer.restored, minimum: minimum, most: n, since: p.at,
			free:          peer.canRebuild(sides[ahead], minimum),
			moveWindow:    r.windows[ahead],
			rebuildWindow: r.windows[side],
		}
	}
	return nil
}

type returnSample struct {
	ahead          v1beta1.ComponentType
	maximum, limit int32
	why            string
	peersChanged   bool
}

func (s returnSample) needsAllowance(p *twoSidesPicture, tolerance *int32) bool {
	if s.ahead == "" {
		return false
	}
	peer := pairingPeerOf(s.ahead)
	bound := allowanceOf(tolerance, p.desired[s.ahead])
	return int64(s.maximum-bound)*int64(p.desired[peer]) > int64(p.desired[peer]-1)*int64(p.desired[s.ahead])
}

// Only a newly serving instance needed to free this partner earns another
// start window. Once free, the partner has its own fixed time to return.
func (r *returningPartner) observe(at time.Duration, sides map[v1beta1.ComponentType]returnSide) (returnSample, bool) {
	ahead := pairingPeerOf(r.side)
	peer := sides[r.side]
	n := int32(len(sides[ahead].restored))
	done := peer.restored.Has(r.index)
	limit := max(r.minimum, r.most)
	index := sets.New(r.index)
	sample := returnSample{ahead: ahead, maximum: limit, limit: limit,
		peersChanged: !peer.restored.Difference(index).Equal(r.siblings) || !index.IsSuperset(peer.started)}
	window, waiting := r.moveWindow, ahead
	if r.free {
		window, waiting = r.rebuildWindow, r.side
		sample.limit = r.most
	}
	age := at - r.since
	if age > window {
		sample.why = fmt.Sprintf("the rollback waited %s for %s to return to service, past its %s start window. Check the %s pods' protocol, readiness and Service endpoints.", age, sideWords[waiting], window, sideWords[waiting])
	}
	if done {
		return sample, true
	}
	if !r.free {
		free := peer.canRebuild(sides[ahead], r.minimum)
		if free || n > r.most {
			r.since = at
			r.most = min(max(n, r.most), sample.limit)
			r.free = free
		}
	}
	return sample, false
}

func (r *ratioReturn) sample(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, began bool) returnSample {
	if r.protocol == "" {
		r.followRequestedVersion(w, view, p)
		return returnSample{}
	}
	if view.Service == nil || view.Service.Spec.RolloutPairingProtocol() != r.protocol || p.asksMore || p.asksFewer {
		*r = ratioReturn{}
		return returnSample{}
	}
	for c, hash := range r.targets {
		if targetOf(view, c) != hash {
			*r = ratioReturn{}
			return returnSample{}
		}
	}
	return r.readPartner(w, view, p, began)
}

func (r *ratioReturn) pendingTargets(view replay.TickView, p *twoSidesPicture) map[v1beta1.ComponentType]string {
	if !r.takenBack || p.asksMore || p.asksFewer {
		return nil
	}
	targets := map[v1beta1.ComponentType]string{}
	for _, c := range pairingSides {
		target := targetOf(view, c)
		if len(r.original[c]) != 1 || (target != r.pushed[c] && !r.original[c][target]) {
			return nil
		}
		for revision := range r.original[c] {
			targets[c] = revision
		}
	}
	return targets
}

// Pods can return before both replicas publish their targets. Keep those serving times
// while the usual ratio check still applies to the unconfirmed targets.
func (r *ratioReturn) followRequestedVersion(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture) {
	targets := r.pendingTargets(view, p)
	if targets == nil {
		r.beforeStatus = nil
		return
	}
	pending := *r
	pending.protocol = r.requested
	pending.targets = targets
	sample := pending.readPartner(w, view, p, false)
	// The current timer still covers an unfinished move when the replicas confirm their targets.
	completed := pending.finished || (pending.last != nil && pending.last.since == p.at)
	if completed && r.beforeStatus == nil && sample.why != "" {
		r.beforeStatus = sample.missedBeforeStatus(p)
	}
	r.last, r.finished = pending.last, pending.finished
}

func (r *ratioReturn) readPartner(w *twoSidesWatch, view replay.TickView, p *twoSidesPicture, began bool) returnSample {
	if r.finished {
		return returnSample{}
	}
	sides := map[v1beta1.ComponentType]returnSide{}
	for _, c := range pairingSides {
		sides[c] = r.instances(view, p, c)
	}
	if r.last == nil {
		r.last = r.lastReturningPartner(w, view, p, sides)
		if began && r.last != nil {
			r.last.since = r.changedAt
		}
	}
	if r.last == nil {
		return returnSample{}
	}
	sample, done := r.last.observe(p.at, sides)
	if done {
		r.last = nil
		r.finished = true
	}
	return sample
}
