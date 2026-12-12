package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// trafficShown reads the named walk for a share of traffic with no serving
// pod behind it, with each tick's view handed to the watch as shown
// returns it.
func trafficShown(t *testing.T, name string, shown func(view replay.TickView) replay.TickView) []string {
	t.Helper()
	watch := &publishedTrafficWatch{}
	observeWalk(t, name, func(view replay.TickView) { watch.observe(shown(view)) })
	return watch.read.says()
}

// oneShareWithNoPodBehindIt is the control of "every tick". The walk rolls
// a prefill and a decode side, and a new pod takes traffic only once its
// Service lists it. On the tick the first new decode pod is listed, the
// decode side sends 11 percent to the new version and 89 to the old one.
// On that tick alone the watch is shown the decode side without its pod of
// the new version.
var oneShareWithNoPodBehindIt = oneTickControl{walk: endpointsLagScenario, tick: decodeListedTick, refused: "tick 16: decoder sends 11% of its traffic to svc-a-decoder-rev-46e64ada, which has 0 pod(s) and none serving, while 8 pod(s) of another version serve"}

// smallestShareShownUnbacked is a tick's view without the decode pods of
// the version that takes the smallest share of the decode side's traffic.
func smallestShareShownUnbacked(view replay.TickView) replay.TickView {
	c := v1beta1.DecoderComponent
	shares := sharesAboveZero(view.Service.Status.Components[c].Traffic)
	if len(shares) < 2 {
		return view
	}
	smallest := slices.MinFunc(shares, func(a, b v1beta1.ComponentTrafficTarget) int { return int(a.Percent - b.Percent) })
	kept := make([]*corev1.Pod, 0, len(view.Pods[c]))
	for _, pod := range view.Pods[c] {
		if coordination.PerRevisionServiceName(view.Service.Name, c, pod.Labels[query.LabelRevisionHash]) != smallest.RevisionName {
			kept = append(kept, pod)
		}
	}
	pods := maps.Clone(view.Pods)
	pods[c] = kept
	view.Pods = pods
	return view
}

// TestAShareWithNoPodBehindItOnOneTickIsRefusedAtThatTick holds the count
// to that one tick. It must refuse the tick by its number and nothing
// else.
func TestAShareWithNoPodBehindItOnOneTickIsRefusedAtThatTick(t *testing.T) {
	control := oneShareWithNoPodBehindIt
	control.hold(t, func(shown func(view replay.TickView) replay.TickView) []string {
		return trafficShown(t, control.walk, shown)
	}, smallestShareShownUnbacked)
}

// The staged pictures below hand the watch ticks built by hand, one engine
// Component each, so each rule is read apart from any recording.

// The service and the two versions of the staged pictures.
const (
	stagedService    = "svc"
	stagedVersionOne = "1111aaaa"
	stagedVersionTwo = "2222bbbb"
)

// podTakingTraffic is a named pod of a version and runner that stands,
// reports Ready and keeps the serving gate.
func podTakingTraffic(name, version, runner string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{query.LabelRevisionHash: version, query.LabelRunner: runner}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
		}},
	}
}

// podWithCondition is the pod with one of its conditions set to the status.
func podWithCondition(pod *corev1.Pod, condition corev1.PodConditionType, status corev1.ConditionStatus) *corev1.Pod {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == condition {
			pod.Status.Conditions[i].Status = status
		}
	}
	return pod
}

// podBeingDeleted is the pod with its delete in flight.
func podBeingDeleted(pod *corev1.Pod) *corev1.Pod {
	deleted := metav1.Unix(0, 0)
	pod.DeletionTimestamp = &deleted
	return pod
}

// serviceOfVersion is the Service of a version of the staged engine, as
// the production code names it.
func serviceOfVersion(version string) string {
	return coordination.PerRevisionServiceName(stagedService, v1beta1.EngineComponent, version)
}

// stagedTraffic is one tick built by hand: the engine's traffic table as
// percent by version, and its pods.
type stagedTraffic struct {
	shares map[string]int32
	pods   []*corev1.Pod
}

// view is the tick as the watch reads it.
func (s stagedTraffic) view(tick int) replay.TickView {
	var table []v1beta1.ComponentTrafficTarget
	for _, version := range slices.Sorted(maps.Keys(s.shares)) {
		table = append(table, v1beta1.ComponentTrafficTarget{RevisionName: serviceOfVersion(version), Percent: s.shares[version]})
	}
	service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: stagedService}}
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {Traffic: table}}
	return replay.TickView{Tick: tick, Service: service, Pods: map[v1beta1.ComponentType][]*corev1.Pod{v1beta1.EngineComponent: s.pods}}
}

// trafficPicture is one rule of the count as a picture: the ticks, what
// the watch must refuse, word for word, and how many Components it must
// hold and leave unread.
type trafficPicture = stagedPicture[stagedTraffic]

// staged is what the watch read off a staged picture.
func (w *publishedTrafficWatch) staged() (says []string, held, unread int) {
	return w.read.says(), w.read.held, w.read.unread
}

// trafficSays is the sentence of a refused share of the staged engine.
func trafficSays(tick int, percent int32, version string, pods, elsewhere int) string {
	return fmt.Sprintf("tick %d: engine sends %d%% of its traffic to %s, which has %d pod(s) and none serving, while %d pod(s) of another version serve",
		tick, percent, serviceOfVersion(version), pods, elsewhere)
}

// trafficRules are the rules of the count, one picture each.
func trafficRules() []trafficPicture {
	runner, worker := "default", string(workloadtypes.RunnerWorker)
	one := func() *corev1.Pod { return podTakingTraffic("p1", stagedVersionOne, runner) }
	two := func() *corev1.Pod { return podTakingTraffic("p2", stagedVersionTwo, runner) }
	split := map[string]int32{stagedVersionOne: 60, stagedVersionTwo: 40}
	whole := map[string]int32{stagedVersionOne: 100}
	both := stagedTraffic{shares: split, pods: []*corev1.Pod{one(), two()}}
	gone := stagedTraffic{shares: split, pods: []*corev1.Pod{one()}}
	beside := func(pod *corev1.Pod) []stagedTraffic {
		return []stagedTraffic{{shares: split, pods: []*corev1.Pod{one(), pod}}}
	}
	return []trafficPicture{
		{name: "the whole share on a version with a serving pod is held", ticks: []stagedTraffic{{shares: whole, pods: []*corev1.Pod{one()}}}, held: 1},
		{name: "two shares, each on a version with a serving pod, are held", ticks: []stagedTraffic{both, both}, held: 2},
		{
			name: "a share on a version whose pods are gone is refused", ticks: []stagedTraffic{gone}, held: 1,
			refused: []string{trafficSays(1, 40, stagedVersionTwo, 0, 1)},
		},
		{
			name: "a share on a version whose only pod is not Ready is refused", held: 1,
			ticks:   beside(podWithCondition(two(), corev1.PodReady, corev1.ConditionFalse)),
			refused: []string{trafficSays(1, 40, stagedVersionTwo, 1, 1)},
		},
		{
			name: "a share on a version whose only pod has its gate off is refused", held: 1,
			ticks:   beside(podWithCondition(two(), podreadiness.ConditionType, corev1.ConditionFalse)),
			refused: []string{trafficSays(1, 40, stagedVersionTwo, 1, 1)},
		},
		{
			name: "a share on a version whose only pod is being deleted is refused", held: 1,
			ticks: beside(podBeingDeleted(two())), refused: []string{trafficSays(1, 40, stagedVersionTwo, 1, 1)},
		},
		{
			name: "a gang's worker backs nothing", held: 1,
			ticks:   beside(podTakingTraffic("w2", stagedVersionTwo, worker)),
			refused: []string{trafficSays(1, 40, stagedVersionTwo, 0, 1)},
		},
		{
			name: "a Component with no serving pod on any version is not read", unread: 1,
			ticks: []stagedTraffic{{shares: whole, pods: []*corev1.Pod{podWithCondition(one(), corev1.PodReady, corev1.ConditionFalse)}}},
		},
		{
			name: "a share of zero is not read", held: 1,
			ticks: []stagedTraffic{{shares: map[string]int32{stagedVersionOne: 100, stagedVersionTwo: 0}, pods: []*corev1.Pod{one()}}},
		},
		{
			name: "only the tick in the middle is refused, and by its number", ticks: []stagedTraffic{both, gone, both}, held: 3,
			refused: []string{trafficSays(2, 40, stagedVersionTwo, 0, 1)},
		},
	}
}

// TestTrafficBehindPodsOnStagedPictures holds the watch to its rules on
// ticks built by hand. A picture that names a refusal is a control: the
// watch must refuse it, in those words and at that tick.
func TestTrafficBehindPodsOnStagedPictures(t *testing.T) {
	holdStagedPictures(t, "Component(s)", trafficRules(), func() stagedWatch { return &publishedTrafficWatch{} })
}

const scaleDownTrafficWalk = "two-engines-timed-canary-scaled-down-to-one-while-serving-recomputes-the-step"

// The scale-down pass moves the split to the serving version at once: the
// publication carries no share without a pod behind it, and the walk holds
// traffic. A missing traffic observation still denies the credit.
func TestScriptedTrafficSamplesAfterScaleDown(t *testing.T) {
	r := observeScenario(scenarioNamed(t, scaleDownTrafficWalk))
	if r.err != nil {
		t.Fatal(r.err)
	}
	if len(r.publication.refused) != 0 {
		t.Fatalf("expected the scale-down pass to move the 50%% share at once, got %v", r.publication.refused)
	}
	if !r.holdsTraffic() {
		t.Fatalf("tick 5 moved the split. Reading M sampled ticks %v and found %v", r.traffic.sampleTicks, r.traffic.refused)
	}
	var missing trafficWatch
	observeWalk(t, scaleDownTrafficWalk, func(view replay.TickView) {
		if view.Tick == 5 {
			view.Service = nil
		}
		missing.observe(view)
	})
	r.traffic = missing.read
	if r.holdsTraffic() {
		t.Fatal("the healthy sample at tick 6 credited the missing traffic observation at tick 5")
	}
}

// The scale-down pass moves the 50 percent share to the serving version at
// once, so the walk holds traffic from tick 5 with no follow-up owed.
func TestTrafficCreditHoldsWhenTheScaleDownPassMovesTheShare(t *testing.T) {
	var sampled trafficWatch
	var publication publishedTrafficWatch
	observeWalk(t, scaleDownTrafficWalk, func(view replay.TickView) {
		sampled.observe(view)
		publication.observe(view)
		switch view.Tick {
		case 5, 6:
			shares := view.Service.Status.Components[v1beta1.EngineComponent].Traffic
			if len(shares) != 1 || shares[0].Percent != 100 || !shares[0].LatestRevision {
				t.Errorf("tick %d: want 100%% on the remaining version, got %v", view.Tick, shares)
			}
			read := observedReplay{ticks: view.Tick, traffic: sampled.read, publication: publication.read}
			if !read.holdsTraffic() {
				t.Errorf("tick %d: the scale-down pass moved the share, so the walk holds traffic", view.Tick)
			}
		}
	})
	if len(publication.read.refused) != 0 {
		t.Errorf("expected no share without a serving pod, got %v", publication.read.refused)
	}
}

func TestTrafficCreditNeedsAnObservationAfterTheLastUnsupportedShare(t *testing.T) {
	const engine = v1beta1.EngineComponent
	var split []v1beta1.ComponentTrafficTarget
	var sampled trafficWatch
	var published publishedTrafficWatch
	var credit []bool
	observeWalk(t, scaleDownTrafficWalk, func(view replay.TickView) {
		switch view.Tick {
		case 4:
			split = slices.Clone(view.Service.Status.Components[engine].Traffic)
		case 5:
			view.Service = view.Service.DeepCopy()
			component := view.Service.Status.Components[engine]
			component.Traffic = split
			view.Service.Status.Components[engine] = component
		}
		sampled.observe(view)
		published.observe(view)
		if view.Tick == 5 || view.Tick == 6 {
			read := observedReplay{ticks: view.Tick, traffic: sampled.read, publication: published.read}
			credit = append(credit, read.holdsTraffic())
		}
	})
	bad := published.read.refused
	if len(bad) != 1 || bad[0].tick != 5 || bad[0].percent != 50 || bad[0].pods != 0 || bad[0].elsewhere != 1 {
		t.Fatalf("want 50%% on the empty version at tick 5 with one pod serving the other version, got %v", bad)
	}
	if !slices.Equal(credit, []bool{false, true}) {
		t.Fatalf("traffic credit at ticks 5 and 6 was %v, want [false true]", credit)
	}
}

func TestTrafficCreditAfterAStatusWriteFails(t *testing.T) {
	const name = "flush-fails-at-each-run-boundary"
	r := observeScenario(scenarioNamed(t, name))
	if r.err != nil {
		t.Fatal(r.err)
	}
	var clock trafficWatch
	observeWalk(t, name, func(view replay.TickView) {
		clock.observe(view)
		if view.Tick == 8 {
			view.Now = view.Now.Add(trafficSamplePeriod)
			clock.observe(view)
		}
	})
	if got := clock.read.refused; len(got) != 1 || got[0].percent != 100 || got[0].elsewhere != 2 {
		t.Fatalf("sampling five seconds after the failed write found %v, want 100%% on the empty version", got)
	}
	if r.holdsTraffic() {
		t.Fatal("the walk waited 60 seconds for the next service pass and received credit for the missed sample")
	}
}

func TestTrafficCreditBetweenSamplesReadsThePodsAndEndpoints(t *testing.T) {
	current := podTakingTraffic("current", stagedVersionTwo, "default")
	old := podTakingTraffic("old", stagedVersionOne, "default")
	weights := map[string]int32{stagedVersionOne: 100}
	first := stagedTraffic{shares: weights, pods: []*corev1.Pod{old, current}}.view(1)
	first.Now = time.Unix(0, 0)
	terminal := old.DeepCopy()
	terminal.Status.Phase = corev1.PodFailed
	withTerminal := stagedTraffic{shares: weights, pods: []*corev1.Pod{terminal, current}}.view(2)
	draining := current.DeepCopy()
	draining.UID = "draining-pod"
	podWithCondition(draining, podreadiness.ConditionType, corev1.ConditionFalse)
	withEndpoint := stagedTraffic{shares: weights, pods: []*corev1.Pod{draining}}.view(2)
	service := corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: serviceOfVersion(stagedVersionTwo)},
		Spec: corev1.ServiceSpec{Selector: map[string]string{query.LabelRevisionHash: stagedVersionTwo}}}
	withEndpoint.Services = []corev1.Service{service}
	withEndpoint.EndpointSlices = []discoveryv1.EndpointSlice{{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{discoveryv1.LabelServiceName: service.Name}},
		Endpoints:  []discoveryv1.Endpoint{{TargetRef: &corev1.ObjectReference{UID: draining.UID}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}},
	}}
	for _, tc := range []struct {
		name string
		view replay.TickView
	}{
		{"old pod has finished", withTerminal},
		{"only a new pod is listed", withEndpoint},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sampled trafficWatch
			var publication publishedTrafficWatch
			sampled.observe(first)
			publication.observe(first)
			tc.view.Now = first.Now.Add(time.Second)
			sampled.observe(tc.view)
			publication.observe(tc.view)
			read := observedReplay{ticks: 2, traffic: sampled.read, publication: publication.read}
			if read.holdsTraffic() {
				t.Error("the walk received credit with 100% on an old version that had no pod taking traffic")
			}
		})
	}
}

func TestSampledTrafficFollowsTheReadyEndpointUID(t *testing.T) {
	one := podTakingTraffic("old", stagedVersionOne, "default")
	one.UID = "old-pod"
	podWithCondition(one, podreadiness.ConditionType, corev1.ConditionFalse)
	two := podTakingTraffic("new", stagedVersionTwo, "default")
	two.UID = "new-pod"
	picture := stagedTraffic{shares: map[string]int32{stagedVersionOne: 25, stagedVersionTwo: 75}, pods: []*corev1.Pod{one, two}}
	svc := corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: serviceOfVersion(stagedVersionOne)}, Spec: corev1.ServiceSpec{Selector: map[string]string{query.LabelRevisionHash: stagedVersionOne}}}
	slice := discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{discoveryv1.LabelServiceName: svc.Name}},
		Endpoints: []discoveryv1.Endpoint{{TargetRef: &corev1.ObjectReference{Name: one.Name, UID: one.UID}, Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)}}}}
	for _, tc := range []struct {
		name   string
		change func(*corev1.Pod, *corev1.Service, *discoveryv1.Endpoint)
		backed bool
	}{
		{"listed with the gate off", func(*corev1.Pod, *corev1.Service, *discoveryv1.Endpoint) {}, true},
		{"endpoint Ready unspecified", func(_ *corev1.Pod, _ *corev1.Service, e *discoveryv1.Endpoint) { e.Conditions.Ready = nil }, true},
		{"old UID under the same pod name", func(p *corev1.Pod, _ *corev1.Service, _ *discoveryv1.Endpoint) { p.UID = "replacement" }, false},
		{"endpoint not ready", func(_ *corev1.Pod, _ *corev1.Service, e *discoveryv1.Endpoint) { e.Conditions.Ready = ptr.To(false) }, false},
		{"selector for another revision", func(_ *corev1.Pod, s *corev1.Service, _ *discoveryv1.Endpoint) {
			s.Spec.Selector[query.LabelRevisionHash] = stagedVersionTwo
		}, false},
		{"headless service", func(_ *corev1.Pod, s *corev1.Service, _ *discoveryv1.Endpoint) {
			s.Spec.ClusterIP = corev1.ClusterIPNone
		}, false},
		{"listed worker", func(p *corev1.Pod, _ *corev1.Service, _ *discoveryv1.Endpoint) {
			p.Labels[query.LabelRunner] = workloadtypes.RunnerWorker
		}, false},
		{"deleting pod", func(p *corev1.Pod, _ *corev1.Service, _ *discoveryv1.Endpoint) { podBeingDeleted(p) }, false},
		{"failed pod with stale ready conditions", func(p *corev1.Pod, _ *corev1.Service, e *discoveryv1.Endpoint) {
			p.Status.Phase = corev1.PodFailed
			podWithCondition(p, podreadiness.ConditionType, corev1.ConditionTrue)
			e.Conditions.Ready = ptr.To(false)
		}, false},
		{"terminal pod still listed", func(p *corev1.Pod, _ *corev1.Service, _ *discoveryv1.Endpoint) {
			p.Status.Phase = corev1.PodSucceeded
		}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := picture.view(1)
			p, s, e := one.DeepCopy(), svc.DeepCopy(), slice.DeepCopy()
			tc.change(p, s, &e.Endpoints[0])
			view.Pods[v1beta1.EngineComponent] = []*corev1.Pod{p, two}
			listed := readyRoutingUIDs(view, []corev1.Service{*s}, []discoveryv1.EndpointSlice{*e})
			var sampled sampledTraffic
			for tick := 1; tick <= 2; tick++ {
				view.Tick, view.Now = tick, time.Unix(int64(tick)*5, 0)
				sampled.observe(view, listed)
			}
			if sampled.read.held != 2 || (len(sampled.read.refused) == 0) != tc.backed {
				t.Fatalf("two samples backed=%t, got %+v", tc.backed, sampled.read)
			}
		})
	}
}

func TestTrafficSamplesFollowTheSameComponentAndVersion(t *testing.T) {
	var watch trafficWatch
	for i, step := range []struct {
		side    v1beta1.ComponentType
		version string
		percent int32
	}{
		{v1beta1.EngineComponent, stagedVersionOne, 25},
		{v1beta1.DecoderComponent, stagedVersionOne, 25},
		{v1beta1.DecoderComponent, "third", 25},
		{v1beta1.DecoderComponent, stagedVersionOne, 10},
		{v1beta1.DecoderComponent, stagedVersionOne, 15},
	} {
		v := (stagedTraffic{}).view(i + 1)
		v.Now = time.Unix(0, 0).Add(time.Duration(i) * trafficSamplePeriod)
		v.Pods[step.side] = []*corev1.Pod{podTakingTraffic("new", stagedVersionTwo, "default")}
		v.Service.Status.Components[step.side] = v1beta1.ComponentStatusSpec{Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: coordination.PerRevisionServiceName(v.Service.Name, step.side, step.version), Percent: step.percent},
			{RevisionName: coordination.PerRevisionServiceName(v.Service.Name, step.side, stagedVersionTwo), Percent: 100 - step.percent},
		}}
		watch.observe(v)
	}
	want := unbackedShare{tick: 5, component: v1beta1.DecoderComponent, percent: 15,
		service: coordination.PerRevisionServiceName(stagedService, v1beta1.DecoderComponent, stagedVersionOne), elsewhere: 1}
	if !slices.Equal(watch.read.refused, []unbackedShare{want}) {
		t.Fatalf("expected only %v, got %v", want, watch.read.refused)
	}
}

func TestTrafficNeedsAdjacentObservedSamples(t *testing.T) {
	view := stagedTraffic{shares: map[string]int32{stagedVersionOne: 25, stagedVersionTwo: 75},
		pods: []*corev1.Pod{podTakingTraffic("new", stagedVersionTwo, "default")}}.view(1)
	for _, tc := range []struct {
		name    string
		seconds []int64
		absent  bool
		want    int
	}{
		{"one bad sample", []int64{0}, false, 0},
		{"a second pass within the same sample", []int64{0, 1}, false, 0},
		{"two bad samples", []int64{0, 5}, false, 1},
		{"an early pass between two observations", []int64{0, 1, 5}, false, 1},
		{"a delayed observation", []int64{0, 6}, false, 1},
		{"two observations ten seconds apart", []int64{0, 10}, false, 1},
		{"an unreadable sample between bad ones", []int64{0, 5, 10}, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sampled sampledTraffic
			for i, seconds := range tc.seconds {
				v := view
				v.Tick, v.Now = i+1, time.Time{}.Add(time.Duration(seconds)*time.Second)
				if i == 1 && tc.absent {
					v.Service = nil
				}
				sampled.observe(v, nil)
			}
			if len(sampled.read.refused) != tc.want || (sampled.missing > 0) != tc.absent {
				t.Errorf("expected %d findings and missing=%t, got %+v", tc.want, tc.absent, sampled)
			}
		})
	}
}

func TestTrafficSamplesResetWhenAShareRecovers(t *testing.T) {
	old := podTakingTraffic("old", stagedVersionOne, "default")
	current := podTakingTraffic("new", stagedVersionTwo, "default")
	weights := map[string]int32{stagedVersionOne: 25, stagedVersionTwo: 75}
	bad := stagedTraffic{shares: weights, pods: []*corev1.Pod{current}}
	for _, tc := range []struct {
		name   string
		middle stagedTraffic
	}{
		{"old version serves", stagedTraffic{shares: weights, pods: []*corev1.Pod{old, current}}},
		{"old weight reaches zero", stagedTraffic{shares: map[string]int32{stagedVersionOne: 0, stagedVersionTwo: 100}, pods: bad.pods}},
		{"whole component stops serving", stagedTraffic{shares: weights}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var watch trafficWatch
			for i, picture := range []stagedTraffic{bad, tc.middle, bad, bad} {
				v := picture.view(i + 1)
				v.Now = time.Unix(0, 0).Add(time.Duration(i) * trafficSamplePeriod)
				watch.observe(v)
			}
			if got := watch.read.refused; len(got) != 1 || got[0].tick != 4 {
				t.Fatalf("expected the second bad sample at tick 4, got %v", got)
			}
		})
	}
}
