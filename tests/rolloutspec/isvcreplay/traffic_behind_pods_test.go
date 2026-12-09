package isvcreplay_test

import (
	"fmt"
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// unbackedShare is one share of a Component's traffic that names a version
// with no serving pod while another version of the Component serves.
type unbackedShare struct {
	tick      int
	component v1beta1.ComponentType
	percent   int32
	// service is the Service of the version the share names. pods are the
	// pods of that version, none of which serves, and elsewhere the
	// serving pods of the Component's other versions.
	service         string
	pods, elsewhere int
}

func (s unbackedShare) String() string {
	return fmt.Sprintf("tick %d: %s sends %d%% of its traffic to %s, which has %d pod(s) and none serving, while %d pod(s) of another version serve",
		s.tick, s.component, s.percent, s.service, s.pods, s.elsewhere)
}

// trafficRead is what the watch read off one walk.
type trafficRead struct {
	// refused are the shares the rule refuses.
	refused []unbackedShare
	// held counts the Components read, tick by tick: those with a share
	// above zero and a serving pod on some version. unread counts the
	// Components with a share above zero and no serving pod on any
	// version.
	held, unread int
	observations int
	sampleTicks  []int
	// Between polls, a readable pass can account for itself when every share has a pod taking traffic.
	checkedBetween, heldBetween   int
	needsFollowup, missedFollowup bool
}

// says are the refused shares as sentences, in tick order.
func (r trafficRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// trafficWatch reads the traffic table, pods and Ready endpoints from the same observation.
type trafficWatch struct{ sampledTraffic }

func (w *trafficWatch) observe(view replay.TickView) {
	listed := readyRoutingUIDs(view, view.Services, view.EndpointSlices)
	if !w.due(view.Now) {
		var pass sampledTraffic
		pass.observe(view, listed)
		if pass.missing == 0 && len(pass.previous) == 0 {
			w.read.checkedBetween++
			w.read.heldBetween += pass.read.held
			w.read.needsFollowup = false
		}
		return
	}
	if w.read.needsFollowup && view.Now.After(w.last.Add(trafficSamplePeriod)) {
		w.read.missedFollowup = true
	}
	w.sampledTraffic.observe(view, listed)
	w.read.needsFollowup = len(w.previous) != 0
}

// A scripted service pass publishes against the pods its walk supplied. Its
// publication can be checked even when successive passes share one clock time.
type publishedTrafficWatch struct{ read trafficRead }

func (w *publishedTrafficWatch) observe(view replay.TickView) {
	if view.Service == nil || view.Pods == nil {
		return
	}
	w.read.observations++
	components := view.Service.Status.Components
	for _, c := range slices.Sorted(maps.Keys(components)) {
		shares := sharesAboveZero(components[c].Traffic)
		if len(shares) == 0 {
			continue
		}
		pods, serving := podsBehindServices(view.Service.Name, c, view.Pods[c])
		total := 0
		for _, n := range serving {
			total += n
		}
		if total == 0 {
			w.read.unread++
			continue
		}
		w.read.held++
		for _, share := range shares {
			if serving[share.RevisionName] > 0 {
				continue
			}
			w.read.refused = append(w.read.refused, unbackedShare{
				tick: view.Tick, component: c, percent: share.Percent, service: share.RevisionName,
				pods: pods[share.RevisionName], elsewhere: total,
			})
		}
	}
}

// Every pass needs a readable traffic table. After a sample finds an empty
// version, the walk must show what takes traffic by the next poll.
func (r *observedReplay) holdsTraffic() bool {
	read := r.traffic
	return r.publication.observations == r.ticks && read.observations+read.checkedBetween == r.ticks &&
		len(read.refused) == 0 && !read.needsFollowup && !read.missedFollowup && read.held+read.heldBetween > 0
}

// sharesAboveZero are the shares of a traffic table that send traffic.
func sharesAboveZero(table []v1beta1.ComponentTrafficTarget) []v1beta1.ComponentTrafficTarget {
	var out []v1beta1.ComponentTrafficTarget
	for _, share := range table {
		if share.Percent > 0 {
			out = append(out, share)
		}
	}
	return out
}

// podsBehindServices counts a Component's pods by the Service of their
// version, as the production code names it: every pod a Service can list,
// and those of them that take traffic.
func podsBehindServices(service string, c v1beta1.ComponentType, pods []*corev1.Pod) (all, serving map[string]int) {
	all, serving = map[string]int{}, map[string]int{}
	for _, pod := range pods {
		version := pod.Labels[query.LabelRevisionHash]
		if version == "" || pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
			continue
		}
		name := coordination.PerRevisionServiceName(service, c, version)
		all[name]++
		if pod.DeletionTimestamp == nil && podConditionTrue(pod, corev1.PodReady) && podConditionTrue(pod, podreadiness.ConditionType) {
			serving[name]++
		}
	}
	return all, serving
}

// podConditionTrue reports a pod whose status carries the condition at
// True.
func podConditionTrue(pod *corev1.Pod, kind corev1.PodConditionType) bool {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == kind {
			return pod.Status.Conditions[i].Status == corev1.ConditionTrue
		}
	}
	return false
}

// unbackedShareKinds are the kinds of step behind a listed share, by the
// key the list file names each with.
var unbackedShareKinds = map[string]string{
	"waiting-for-routed-endpoint": "the new leader is ready but its Service has no listed endpoint, so the service keeps its last published shares",
	"status-write-fails":          "the walk makes a status write fail, and the table of the pass before stands until the next pass writes its own",
	"drifted-runtime-ends-pass":   "the live runtime differs from the revision the service records, and the controller ends every pass before the stage that writes the table",
}

// unbackedShares lists the walks whose recording shows a share of traffic
// on a version with no serving pod while another version serves.
var unbackedShares = &findingsList{File: "traffic-on-a-version-with-no-serving-pod.tsv", Kinds: unbackedShareKinds}

func TestNoWalkSendsTrafficToAVersionWithNoServingPod(t *testing.T) {
	twinJobScriptedTraffic(t, func(t *testing.T, _ loaded, r *observedReplay) {
		for _, finding := range r.traffic.says() {
			t.Error(finding)
		}
	})
}

// The publication and its input pods are available together after each scripted pass.
func TestTrafficPublicationsMatchTheirRecordedFindings(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		unbackedShares.HoldWalk(t, tc.name, r.publication.says())
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	unbackedShares.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	for _, r := range observedCorpus(t) {
		if r.err == nil {
			sum.Add(r.publication.held, r.publication.unread)
		}
	}
	t.Logf("Read publications on %d walks. %d walks had a component with serving pods and %d had none. "+
		"Checked %d component publications and skipped %d with no serving pod. %d walks have recorded findings.",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], len(unbackedShares.Names()))
	if sum.Of[0] == 0 || sum.Of[1] == 0 {
		t.Fatalf("the count held %d Components and left %d unread, so it reads nothing", sum.Of[0], sum.Of[1])
	}
}

func twinJobScriptedTraffic(t *testing.T, check func(*testing.T, loaded, *observedReplay)) {
	t.Helper()
	if scenarioShard(t).Index == 1 {
		eachObservedReplay(t, check)
	}
}
