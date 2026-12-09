package replay_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// stoppedNodeWalk is one walk in which a node stops reporting, with the
// number of Instances that have a pod on that node. That number is what
// the node takes from the Component.
type stoppedNodeWalk struct {
	scenario string
	taken    int32
}

// stoppedNodeWalks are the walks the test reads. A family's rows file
// appends them.
var stoppedNodeWalks []stoppedNodeWalk

// stoppedNodeWatch is how long a walk that freed the pod names reads on
// after every Instance serves again.
const stoppedNodeWatch = 90 * time.Second

// Every pod on the stopped node loses Ready. Other Instances keep serving.
// The walk ends with the original pods serving again or with their replacements serving elsewhere.
func TestStoppedNodeWalksKeepWhatTheNodeLeaves(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, walk := range stoppedNodeWalks {
		scenario, ok := byName[walk.scenario]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", walk.scenario)
		}
		t.Run(walk.scenario, func(t *testing.T) {
			t.Parallel()
			reader := &stoppedNodeReader{want: walk, fewest: -1}
			events := map[int][]replay.TimelineEvent{}
			for _, tick := range scenario.Timeline {
				events[tick.Tick] = tick.Events
			}
			observe := func(view replay.TickView) {
				for _, finding := range reader.read(view, events[view.Tick]) {
					t.Error(finding)
				}
			}
			if trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
				t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
			}
			for _, finding := range reader.end() {
				t.Error(finding)
			}
			t.Log(reader.summary())
		})
	}
}

func TestStoppedNodePodsReportSeparatelyAfterTheNodeReturns(t *testing.T) {
	r := stoppedNodeReader{stopped: map[string]bool{"worker-a": true}, lossTick: 1}
	up := &corev1.Pod{Spec: corev1.PodSpec{NodeName: "worker-a"}}
	up.Name = "ready"
	up.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	down := up.DeepCopy()
	down.Name = "waiting"
	down.Status.Conditions[0].Status = corev1.ConditionFalse
	view := replay.TickView{Tick: 2, Pods: map[int32][]*corev1.Pod{0: {up, down}}}
	report := replay.TimelineEvent{ID: replay.NodeRecovered, Args: replay.EventArgs{Node: "worker-b"}}
	if findings := r.read(view, []replay.TimelineEvent{report}); len(findings) == 0 {
		t.Fatal("the two pods on worker-a disagree about readiness while their kubelet is stopped")
	}
	report.Args.Node = "worker-a"
	if findings := r.read(view, []replay.TimelineEvent{report}); len(findings) != 0 {
		t.Fatalf("the pods can report Ready at different times after worker-a returns: %v", findings)
	}
}

// stoppedNodeReader reads one walk's ticks.
type stoppedNodeReader struct {
	want stoppedNodeWalk
	// A stopped node's value becomes false when its kubelet reports again.
	// taken records the Instances with a pod on those nodes at lossTick.
	stopped  map[string]bool
	lossTick int
	taken    map[int32]bool
	replicas int32
	stood    bool
	fewest   int32
	// held records the original pod UIDs. The kubelet is back when its Node
	// or an original pod reports Ready. A pod freed earlier counts as a removal.
	held      map[string]string
	back      bool
	freed     bool
	wholeTick int
	wholeAt   time.Time
	lastAt    time.Time
}

// read is the reading of one tick, returned as the sentences the test
// fails with.
func (r *stoppedNodeReader) read(view replay.TickView, events []replay.TimelineEvent) []string {
	r.replicas = view.Spec.Replicas
	if r.stopped == nil {
		r.noteLoss(view, events)
	}
	for _, event := range events {
		if event.ID == replay.NodeRecovered && r.stopped[event.Args.Node] {
			r.stopped[event.Args.Node] = false
			r.back = true
		}
	}
	findings := r.stoppedNodeFindings(view)
	podsPerInstance := int(max(view.Spec.PodsPerInstance, 1))
	whole := map[int32]bool{}
	var serving int32
	for index, pods := range view.Pods {
		if stoppedNodeInstanceServesWhole(view, pods, podsPerInstance) {
			whole[index] = true
			serving++
		}
	}
	findings = append(findings, r.afterLossFindings(view, serving)...)
	if serving >= view.Spec.Replicas && view.Spec.Replicas > 0 {
		r.stood = true
	}
	if !r.stood {
		return findings
	}
	if r.fewest < 0 || serving < r.fewest {
		r.fewest = serving
	}
	if r.stopped == nil {
		return findings
	}
	for index := int32(0); index < view.Spec.Replicas; index++ {
		if !r.taken[index] && !whole[index] {
			findings = append(findings, fmt.Sprintf("tick %d: Instance %d has no pod on the stopped node and does not serve whole", view.Tick, index))
		}
	}
	return findings
}

// The pod's binding identifies the stopped node. Kubernetes records NodeNotReady
// on an Event and keeps the reason already on each pod's Ready condition.
func (r *stoppedNodeReader) noteLoss(view replay.TickView, events []replay.TimelineEvent) {
	opts := replay.DefaultOptions()
	stopped := map[string]bool{}
	for _, event := range events {
		ref := event.Args.Pod
		if event.ID != "pod.nodeLost" || ref == nil {
			continue
		}
		name := query.PodName(opts.OwnerName, opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
		for _, pod := range view.Pods[ref.Index] {
			if pod.Name == name && pod.Spec.NodeName != "" {
				stopped[pod.Spec.NodeName] = true
			}
		}
	}
	if len(stopped) == 0 {
		return
	}
	r.stopped, r.lossTick, r.taken, r.held = stopped, view.Tick, map[int32]bool{}, map[string]string{}
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if r.stopped[pod.Spec.NodeName] {
				r.taken[index] = true
				r.held[string(pod.UID)] = pod.Name
			}
		}
	}
}

// stoppedNodeFindings holds the pods bound to a stopped node to one
// picture: a kubelet is down for all of its pods or for none.
func (r *stoppedNodeReader) stoppedNodeFindings(view replay.TickView) []string {
	if r.stopped == nil {
		return nil
	}
	var up, down []string
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if !r.stopped[pod.Spec.NodeName] || pod.DeletionTimestamp != nil {
				continue
			}
			if stoppedNodePodReady(pod) {
				up = append(up, pod.Name)
			} else {
				down = append(down, pod.Name)
			}
		}
	}
	sort.Strings(up)
	sort.Strings(down)
	switch {
	case view.Tick == r.lossTick && len(up) > 0:
		return []string{fmt.Sprintf("tick %d: %s on the stopped node still read Ready; a stopped node takes every pod on it in one tick", view.Tick, strings.Join(up, ", "))}
	case len(up) > 0 && len(down) > 0:
		return []string{fmt.Sprintf("tick %d: on the stopped node %s read Ready and %s do not; a kubelet is down for all of its pods or for none", view.Tick, strings.Join(up, ", "), strings.Join(down, ", "))}
	}
	return nil
}

// end holds the walk as a whole to its row.
func (r *stoppedNodeReader) end() []string {
	if r.stopped == nil {
		return []string{"no pod of the walk reads lost with its node, so the walk stages no stopped node"}
	}
	var findings []string
	taken := int32(len(r.taken))
	if taken != r.want.taken {
		findings = append(findings, fmt.Sprintf("the stopped node holds a pod of %d Instance(s), and the row says %d", taken, r.want.taken))
	}
	findings = append(findings, r.endFindings()...)
	if !r.stood {
		return append(findings, "no tick shows every Instance serving whole, so the walk proves no serving minimum")
	}
	if left := r.replicas - taken; r.fewest != left {
		findings = append(findings, fmt.Sprintf("the fewest Instances serving whole is %d; the node took %d of %d, so it is %d when the walk loses what the node takes and nothing else", r.fewest, taken, r.replicas, left))
	}
	return findings
}

// summary says in one line what the walk held.
func (r *stoppedNodeReader) summary() string {
	taken := int32(len(r.taken))
	switch left := r.replicas - taken; {
	case r.stopped == nil:
		return "no node stopped"
	case left == 0:
		return fmt.Sprintf("the node stopped at tick %d holds a pod of all %d Instances, so the walk holds no serving minimum", r.lossTick, r.replicas) + r.endingWords()
	default:
		return fmt.Sprintf("the node stopped at tick %d took %d of %d Instances; the other %d served whole on every tick", r.lossTick, taken, r.replicas, left) + r.endingWords()
	}
}

// afterLossFindings reads a tick after the node stopped. It notes when a
// pod the node held reads Ready again or leaves the API, and when every
// Instance serves whole again. From that tick on, a walk that freed the
// pod names is held to three things: no pod the node held is left, no pod
// stands on the stopped node and every Instance serves whole.
func (r *stoppedNodeReader) afterLossFindings(view replay.TickView, serving int32) []string {
	if r.stopped == nil || view.Tick <= r.lossTick {
		return nil
	}
	r.lastAt = view.Now
	var left, onStopped []string
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if name, ok := r.held[string(pod.UID)]; ok {
				left = append(left, name)
				r.back = r.back || stoppedNodePodReady(pod)
			} else if _, wasStopped := r.stopped[pod.Spec.NodeName]; wasStopped {
				onStopped = append(onStopped, pod.Name)
			}
		}
	}
	if !r.back && len(left) < len(r.held) {
		r.freed = true
	}
	if r.wholeTick == 0 && serving >= view.Spec.Replicas {
		r.wholeTick, r.wholeAt = view.Tick, view.Now
	}
	if !r.freed || r.wholeTick == 0 {
		return nil
	}
	sort.Strings(left)
	sort.Strings(onStopped)
	var findings []string
	if len(left) > 0 {
		findings = append(findings, fmt.Sprintf("tick %d: pods the node held are still in the API after every Instance served again: %s", view.Tick, strings.Join(left, ", ")))
	}
	if len(onStopped) > 0 {
		findings = append(findings, fmt.Sprintf("tick %d: pods stand on the stopped node after every Instance served again: %s", view.Tick, strings.Join(onStopped, ", ")))
	}
	if serving < view.Spec.Replicas {
		findings = append(findings, fmt.Sprintf("tick %d: %d of %d Instances serve whole after every Instance served again", view.Tick, serving, view.Spec.Replicas))
	}
	return findings
}

// endFindings holds the ending of a walk that freed the pod names to
// stoppedNodeWatch: the walk reads on that long after every Instance serves
// again.
func (r *stoppedNodeReader) endFindings() []string {
	var findings []string
	if _, ok := r.held[""]; ok {
		findings = append(findings, "a pod the node held has no UID, so the test cannot tell it from a new pod")
	}
	if watched := r.lastAt.Sub(r.wholeAt); r.freed && r.wholeTick != 0 && watched < stoppedNodeWatch {
		findings = append(findings, fmt.Sprintf("the walk frees the pods the node held and ends %s after every Instance serves again. The test holds that picture for %s, so the walk owes a pass that long after tick %d", watched, stoppedNodeWatch, r.wholeTick))
	}
	return findings
}

// endingWords says how the walk ends, for the summary.
func (r *stoppedNodeReader) endingWords() string {
	if r.wholeTick != 0 && r.freed {
		return fmt.Sprintf(". The pods the node held were freed. For %s from tick %d on none of them is left, no pod stands on the stopped node and every Instance serves whole", r.lastAt.Sub(r.wholeAt), r.wholeTick)
	}
	if r.wholeTick != 0 && r.back {
		return fmt.Sprintf(". The kubelet returned, and every Instance serves whole again from tick %d on", r.wholeTick)
	}
	return ""
}

// stoppedNodePodReady reports whether the pod's Ready condition is true.
func stoppedNodePodReady(pod *corev1.Pod) bool {
	for _, c := range pod.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// stoppedNodeInstanceServesWhole reports whether an Instance has all its
// pods, each Ready and serving, with one of them published by a routed
// Service.
func stoppedNodeInstanceServesWhole(view replay.TickView, pods []*corev1.Pod, podsPerInstance int) bool {
	if len(pods) != podsPerInstance {
		return false
	}
	routed := false
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil || !podreadiness.ReadyAndServing(pod) {
			return false
		}
		if view.Routed[pod.Name] != "" {
			routed = true
		}
	}
	return routed
}
