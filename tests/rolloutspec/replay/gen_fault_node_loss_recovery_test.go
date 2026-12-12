package replay_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ktypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

func TestNodeLossWalksWaitForOMEAndRecover(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if strings.HasPrefix(tc.name, "gen-fault-node-loss-") {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				checkNodeLossWalk(t, tc.scenario)
			})
		}
	}
}

type lostMember struct {
	index    int32
	whole    bool
	uid      ktypes.UID
	answered bool
}

type nodeLossReading struct {
	faultAt          time.Time
	readyWindow      time.Duration
	walk             *replay.Scenario
	previous         replay.TickView
	starting         map[string]ktypes.UID
	created          map[ktypes.UID]bool
	members          map[string]*lostMember
	node             string
	kind             string
	tick             int
	landed           time.Time
	delay            time.Duration
	originalRevision string
}

func checkNodeLossWalk(t *testing.T, walk *replay.Scenario) {
	t.Helper()
	if walk.Initial.Config.UpdateRetry == nil {
		t.Fatal("the walk needs the retry delay that sets its replacement window")
	}
	readyWindow, err := time.ParseDuration(walk.Initial.Spec.InstanceReadyTimeout)
	if err != nil {
		t.Fatal(err)
	}
	delay, err := time.ParseDuration(walk.Initial.Config.UpdateRetry.InitialDelay)
	if err != nil {
		t.Fatal(err)
	}
	r := nodeLossReading{walk: walk, readyWindow: readyWindow, delay: delay + genNodeFaultsAnswerSlack, created: map[ktypes.UID]bool{}}
	trace, err := replay.Run(context.Background(), walk, replay.Options{Observer: func(v replay.TickView) {
		r.observe(t, v)
	}})
	if err != nil {
		t.Fatal(err)
	}
	r.checkEnd(t, trace)
}

func (r *nodeLossReading) observe(t *testing.T, view replay.TickView) {
	t.Helper()
	if r.starting == nil {
		r.originalRevision = view.RollTarget
		r.starting = map[string]ktypes.UID{}
		for _, pods := range view.Pods {
			for _, p := range pods {
				r.starting[p.Name] = p.UID
			}
		}
	}
	hit := map[string]bool{}
	for i, e := range r.walk.Timeline[view.Tick-1].Events {
		if e.Args.Pod == nil {
			continue
		}
		name := nodeLossPodName(*e.Args.Pod)
		switch e.ID {
		case "pod.nodeLost", "pod.nodeCordoned", "pod.refusalStatus":
			r.readAffectedPods(t, view, i, e)
			hit[name] = e.ID != "pod.nodeCordoned"
		case "pod.terminating", "pod.phaseTerminal":
			r.checkInput(t, view.Tick, e, name, hit[name])
			hit[name] = true
		case "pod.scheduled", "pod.deleted", "endpoint.rotationOut":
			r.checkInput(t, view.Tick, e, name, hit[name])
		}
	}
	for _, w := range view.PodWrites {
		if w.Verb == "create" {
			r.created[w.Pod.UID] = true
		}
	}
	r.readReplacements(t, view)
	r.readWholeSets(t, view)
	r.previous = view
}

func nodeLossPodName(ref replay.PodRef) string {
	opts := replay.DefaultOptions()
	return query.PodName(opts.OwnerName, opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
}

// The cluster can report a placement only for an existing pod. A healthy pod leaves
// its Service after OME closes its gate, and disappears after a deletion or eviction.
func (r *nodeLossReading) checkInput(t *testing.T, tick int, e replay.TimelineEvent, name string, hit bool) {
	t.Helper()
	for _, p := range r.previous.Pods[e.Args.Pod.Index] {
		if p.Name != name {
			continue
		}
		switch e.ID {
		case "pod.terminating", "pod.phaseTerminal":
			lost := r.members[name]
			evicted := r.kind == "pod.nodeCordoned" && lost != nil && lost.uid == p.UID
			if !hit && p.DeletionTimestamp == nil && !evicted {
				t.Errorf("tick %d reports %s for %s without a deletion request or an eviction on its node", tick, e.ID, name)
			}
		case "pod.scheduled":
			if !r.created[p.UID] || p.Spec.NodeName != "" {
				t.Errorf("tick %d binds %s before OME creates its replacement", tick, name)
			}
			delete(r.created, p.UID)
		case "pod.deleted":
			if p.DeletionTimestamp == nil && !hit {
				t.Errorf("tick %d removes %s before a delete or eviction", tick, name)
			}
		case "endpoint.rotationOut":
			if !hit && p.DeletionTimestamp == nil && podreadiness.ReadyAndServing(p) && !query.IsTerminalPod(p) {
				t.Errorf("tick %d removes healthy %s from its Service before OME closes its gate", tick, name)
			}
		}
		return
	}
	t.Errorf("tick %d reports %s for %s before OME creates it", tick, e.ID, name)
}

func (r *nodeLossReading) readAffectedPods(t *testing.T, view replay.TickView, offset int, e replay.TimelineEvent) {
	t.Helper()
	pod, peers, err := replay.PodsBeforeEvent(context.Background(), r.walk, view.Tick, offset, replay.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if r.tick != 0 || pod.Spec.NodeName == "" {
		t.Fatalf("tick %d needs one fault on a bound pod, got %s on %q", view.Tick, pod.Name, pod.Spec.NodeName)
	}
	r.tick, r.kind, r.node = view.Tick, e.ID, pod.Spec.NodeName
	r.faultAt = view.Now
	r.members = map[string]*lostMember{}
	if e.ID != "pod.nodeCordoned" {
		r.landed = view.Now
	}
	if e.ID == "pod.refusalStatus" {
		checkRefusalMessage(t, view.Tick, e)
		checkRefusedMember(t, peers, pod, r.previous.RollTarget, r.previous.Spec.PodsPerInstance)
		r.members[pod.Name] = &lostMember{uid: pod.UID, index: e.Args.Pod.Index}
		return
	}
	for _, peer := range peers {
		if peer.Spec.NodeName == r.node {
			index, _ := query.InstanceIdxFromLabels(peer)
			r.members[peer.Name] = &lostMember{uid: peer.UID, index: index}
		}
	}
}

func checkRefusalMessage(t *testing.T, tick int, e replay.TimelineEvent) {
	t.Helper()
	reason := e.Variant
	if reason == "OutOfResource" {
		reason = "OutOf" + e.Args.Resource
	}
	want := "Pod was rejected: the kubelet refused to admit the pod (" + reason + "); written by the scenario"
	if e.Args.Message != want {
		t.Errorf("tick %d: the kubelet refusal message is %q, want %q", tick, e.Args.Message, want)
	}
}

func checkRefusedMember(t *testing.T, peers []*corev1.Pod, refused *corev1.Pod, target string, width int32) {
	t.Helper()
	target = revisionHash(target)
	var candidates []*corev1.Pod
	for _, p := range peers {
		if p.DeletionTimestamp == nil && !query.IsTerminalPod(p) && (width == 1 || p.Labels[query.LabelRunner] == "leader") {
			candidates = append(candidates, p)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if width > 1 {
			ai, _ := query.InstanceIdxFromLabels(a)
			bi, _ := query.InstanceIdxFromLabels(b)
			return ai < bi
		}
		an, bn := a.Labels[query.LabelRevisionHash] == target, b.Labels[query.LabelRevisionHash] == target
		if an != bn {
			return an
		}
		if !an {
			return a.Name < b.Name
		}
		if a.CreationTimestamp.Equal(&b.CreationTimestamp) {
			return a.Name > b.Name
		}
		return a.CreationTimestamp.After(b.CreationTimestamp.Time)
	})
	if len(candidates) == 0 || candidates[0].UID != refused.UID {
		t.Errorf("the refusal targets %s outside the cluster runner's selection", refused.Name)
	}
}

func (r *nodeLossReading) readReplacements(t *testing.T, v replay.TickView) {
	t.Helper()
	if len(r.members) == 0 {
		return
	}
	pods := map[string]*corev1.Pod{}
	for _, members := range v.Pods {
		for _, p := range members {
			pods[p.Name] = p
		}
	}
	if r.landed.IsZero() {
		for name, lost := range r.members {
			if p := pods[name]; p != nil && p.UID == lost.uid {
				return
			}
		}
		r.landed = v.Now
	}
	for name, lost := range r.members {
		p := pods[name]
		if p == nil || p.UID == lost.uid || lost.answered || p.DeletionTimestamp != nil {
			continue
		}
		if p.Labels[query.LabelRevisionHash] != revisionHash(v.RollTarget) {
			t.Errorf("tick %d rebuilds lost %s on %s, expected %s", v.Tick, name, p.Labels[query.LabelRevisionHash], v.RollTarget)
			continue
		}
		if p.Spec.NodeName == "" {
			continue
		}
		if r.kind != "pod.refusalStatus" && p.Spec.NodeName == r.node {
			t.Errorf("tick %d assigns replacement %s to the lost node %s", v.Tick, name, r.node)
		}
		if elapsed := v.Now.Sub(r.landed); elapsed > r.delay {
			t.Errorf("tick %d: %s took %s to answer the loss, limit %s", v.Tick, name, elapsed, r.delay)
		}
		lost.answered = true
	}
}

func (r *nodeLossReading) readWholeSets(t *testing.T, v replay.TickView) {
	t.Helper()
	for _, member := range r.members {
		if member.whole || !member.answered || !r.replacementSetServes(v, member.index) {
			continue
		}
		if elapsed := v.Now.Sub(r.faultAt); elapsed > r.readyWindow {
			t.Errorf("tick %d: Instance %d took %s to serve with its full set, limit %s", v.Tick, member.index, elapsed, r.readyWindow)
		}
		member.whole = true
	}
}

func (r *nodeLossReading) replacementSetServes(v replay.TickView, index int32) bool {
	pods := v.Pods[index]
	if !stoppedNodeInstanceServesWhole(v, pods, int(v.Spec.PodsPerInstance)) {
		return false
	}
	for _, p := range pods {
		lost := r.members[p.Name]
		if p.Labels[query.LabelRevisionHash] != revisionHash(v.RollTarget) || (lost != nil && p.UID == lost.uid) {
			return false
		}
	}
	return true
}

func (r *nodeLossReading) checkEnd(t *testing.T, trace string) {
	t.Helper()
	v := r.previous
	if len(r.members) == 0 || v.RollTarget == r.originalRevision {
		t.Fatal("the walk needs one pod loss during a revision change")
	}
	for name, lost := range r.members {
		if !lost.whole {
			t.Errorf("Instance %d never served with its full set of replacement pods", lost.index)
		}
		if !lost.answered {
			t.Errorf("%s never received a replacement on the target revision", name)
		}
		if r.kind == "pod.nodeLost" {
			write := fmt.Sprintf("tick=%d pod delete name=%s grace=0 uidPrecondition=set\n", r.tick, name)
			if !strings.Contains(trace, write) {
				t.Errorf("OME did not immediately delete %s by UID when the node disappeared", name)
			}
		}
	}
	for _, row := range v.Rows {
		if len(v.Pods[row.Index]) != int(v.Spec.PodsPerInstance) {
			t.Errorf("Instance %d has %d pods, want %d", row.Index, len(v.Pods[row.Index]), v.Spec.PodsPerInstance)
		}
		if row.RunningRevision != v.RollTarget {
			t.Errorf("Instance %d ended on %s, expected %s", row.Index, row.RunningRevision, v.RollTarget)
		}
		for _, p := range v.Pods[row.Index] {
			if p.Labels[query.LabelRevisionHash] != revisionHash(v.RollTarget) || !podreadiness.ReadyAndServing(p) {
				t.Errorf("%s must serve the pushed revision at the end", p.Name)
			}
			if r.walk.Initial.Spec.Strategy == "InPlaceIfPossible" && v.Spec.PodsPerInstance == 1 && r.members[p.Name] == nil && r.starting[p.Name] != p.UID {
				t.Errorf("healthy %s changed UID during its in-place update", p.Name)
			}
		}
	}
}
