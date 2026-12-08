package schedulerrollout

import (
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

type scenario struct {
	name string
	shape
	shuffle    bool
	decodeOnly bool
	surge      bool
	duringRoll string
}

// Each listed pool must strand a decoder at least once. Removing its entry
// makes completion mandatory for every order, including the two-node opening.
var openPools = map[string]string{}

func rolloutScenarios(long bool) []scenario {
	small := shape{prefill: 5, decode: 2, domains: 3, nodesPerDomain: 6}
	spare := small
	spare.domains++
	rows := []scenario{{name: "full-18", shape: small, shuffle: true}, {name: "spare-domain", shape: spare}}
	if !long {
		return rows
	}
	return append(rows, scenario{name: "full-54", shape: shape{prefill: 17, decode: 5, domains: 3, nodesPerDomain: 18}, shuffle: true},
		scenario{name: "scheduler-restart", shape: spare, duringRoll: "restart scheduler"},
		scenario{name: "controller-restart", shape: spare, duringRoll: "restart controllers"},
		scenario{name: "lose-node", shape: spare, duringRoll: "lose node"},
		scenario{name: "scale-prefill", shape: spare, duringRoll: "scale prefill"},
		scenario{name: "one-spare-gang", shape: spare, decodeOnly: true, surge: true},
		scenario{name: "decode-only", shape: small, decodeOnly: true})
}

func TestEveryListedPoolRunsShuffledOrders(t *testing.T) {
	sampled := map[string]bool{}
	for _, row := range rolloutScenarios(true) {
		if row.shuffle {
			sampled[row.name] = true
		}
	}
	for pool := range openPools {
		require.True(t, sampled[pool], "listed pool %q has no rollout with shuffled orders", pool)
	}
}

func TestFullPoolRollout(t *testing.T) {
	seeds := 2
	count, long := os.LookupEnv("OME_SCHEDULER_ROLLOUT_SEEDS")
	if long {
		n, err := strconv.Atoi(count)
		require.NoError(t, err)
		require.Positive(t, n)
		seeds = n
	}
	files := prepareScheduler(t)
	for _, row := range rolloutScenarios(long) {
		t.Run(row.name, func(t *testing.T) {
			// The pool check compares the outcomes of all its seeds.
			skipOutsideShard(t, row.name)
			runOrders(t, row, seeds, files)
		})
	}
	if long {
		testSharedPools(t, files)
	}
}

func runOrders(t *testing.T, row scenario, count int, files schedulerFiles) {
	t.Helper()
	if !row.shuffle {
		count = 0
	}
	stalled, randomStalls, finished, failed, ran := 0, 0, 0, 0, 0
	reason, listed := openPools[row.name]
	var finishedOrders strings.Builder
	// Seed zero waits for observed bindings. Positive seeds shuffle the actual
	// delete requests as they arrive and let the two sides race.
	for seed := 0; seed <= count; seed++ {
		ok := t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) {
			ran++
			gomega.RegisterTestingT(t)
			r := newRoll(t, startPool(t, files), namespace, 2, int64(seed))
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(strings.Join(r.trace, "\n"))
				}
			})
			if r.run(t, row, seed) == "" {
				if listed {
					fmt.Fprintf(&finishedOrders, "\nseed %d\n%s\n", seed, strings.Join(r.trace, "\n"))
				}
				finished++
				return
			}
			if !listed {
				t.Fatalf("decoder stranded in %s", row.name)
			}
			if stalled == 0 {
				t.Log(strings.Join(r.trace, "\n"))
			}
			stalled++
			if seed != 0 {
				randomStalls++
			}
		})
		if !ok {
			failed++
		}
	}
	t.Logf("%d/%d seeds stranded a decoder (%d shuffled stalls), %d finished placing pods. Other checks failed on %d.", stalled, ran, randomStalls, finished, failed)
	if listed && failed == 0 && ran == count+1 && finished == ran {
		t.Errorf("%s finished on every sampled order (%d). Remove its entry from openPools. %s\n%s", row.name, count+1, reason, finishedOrders.String())
	}
}

type roll struct {
	ns           string
	prefillWidth int
	*pool
	counts                          *countObservations
	reportedLag, reportedRuntimeLag map[api.ComponentType]bool
	lastPlacementChange             time.Time
	gangDomain                      map[[2]string]string
	pods                            map[types.UID]*corev1.Pod
	startAt                         map[types.UID]time.Time
	nodes                           map[string]types.UID
	groups                          map[string]types.UID
	podChanges, serviceChanges      watch.Interface
	service                         *api.InferenceService
	rng                             *rand.Rand
	nextRemoval                     time.Time
	removing                        types.UID
	pass, firstBatch                int
	split                           bool
	splitUntil                      time.Time
	trace                           []string
	original                        map[string]*corev1.Pod
	pushedGeneration                int64
	runID                           string
	surge                           bool
	peakBound                       int
	duringRoll                      string
}

func newRoll(t *testing.T, p *pool, namespace string, prefillWidth int, seed int64) *roll {
	t.Helper()
	pods := p.kube.CoreV1().Pods(namespace)
	podList, err := pods.List(t.Context(), metav1.ListOptions{})
	require.NoError(t, err)
	changes, err := pods.Watch(t.Context(), metav1.ListOptions{ResourceVersion: podList.ResourceVersion})
	require.NoError(t, err)
	t.Cleanup(changes.Stop)
	c, err := client.NewWithWatch(p.Cfg, client.Options{Scheme: p.Fwk.Scheme()})
	require.NoError(t, err)
	services := &api.InferenceServiceList{}
	require.NoError(t, c.List(t.Context(), services, client.InNamespace(namespace)))
	updates, err := c.Watch(t.Context(), &api.InferenceServiceList{}, client.InNamespace(namespace), &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: services.ResourceVersion}})
	require.NoError(t, err)
	t.Cleanup(updates.Stop)
	return &roll{
		pool: p, ns: namespace, prefillWidth: prefillWidth,
		counts:     p.readers.add(namespace, prefillWidth),
		rng:        rand.New(rand.NewSource(seed)),
		podChanges: changes, serviceChanges: updates,
		pods: make(map[types.UID]*corev1.Pod), startAt: make(map[types.UID]time.Time),
		nodes: make(map[string]types.UID), groups: make(map[string]types.UID),
		gangDomain:  make(map[[2]string]string),
		reportedLag: make(map[api.ComponentType]bool), reportedRuntimeLag: make(map[api.ComponentType]bool),
	}
}

func (r *roll) setup(t *testing.T, s shape) {
	t.Helper()
	// Fill the decoder nodes first. Growing the last domain next gives the
	// first prefill batch its own domain without assigning a pod to a node.
	counts := make([]int, s.domains)
	left := s.decode
	for i := 0; left > 0; i++ {
		n := min(left, s.nodesPerDomain/4)
		counts[i] = 4 * n
		left -= n
	}
	counts[s.domains-1] = 2
	r.createNodes(t, counts)
	r.createService(t, s)
	r.await(t, target{prefill: 1, decode: s.decode})
	r.firstBatch = s.firstBatch()
	counts[s.domains-1] = 2 * r.firstBatch
	r.createNodes(t, counts)
	r.fillPool(t, r.firstBatch)
	r.await(t, target{prefill: r.firstBatch, decode: s.decode})
	for i := range counts {
		counts[i] = s.nodesPerDomain
	}
	if r.surge {
		counts[s.domains-2] = 4
	}
	r.createNodes(t, counts)
	r.fillPool(t, s.prefill)
	r.await(t, target{prefill: s.prefill, decode: s.decode})
}

func (r *roll) run(t *testing.T, row scenario, seed int) string {
	t.Helper()
	r.surge = row.surge
	r.setup(t, row.shape)
	r.begin(t, row.decodeOnly)
	r.split = seed == 0 && !row.decodeOnly
	r.duringRoll = row.duringRoll
	want := target{prefill: row.prefill, decode: row.decode, rolling: true, decodeOnly: row.decodeOnly}
	if row.duringRoll == "scale prefill" {
		want.prefill++
	}
	why := r.await(t, want)
	if row.surge {
		require.Equal(t, len(r.original)+4, r.peakBound, "one replacement decoder gang must bind before an old gang leaves")
	}
	require.Empty(t, r.duringRoll, "the roll ended before the requested change")
	return why
}

func (r *roll) begin(t *testing.T, decodeOnly bool) {
	t.Helper()
	r.original = make(map[string]*corev1.Pod, len(r.nodes))
	for node, uid := range r.nodes {
		r.original[node] = r.pods[uid]
	}
	r.record("requested version 2")
	r.pushedGeneration = r.pushVersion(t, decodeOnly)
}

type target struct {
	prefill, decode     int
	rolling, decodeOnly bool
}

func (r *roll) await(t *testing.T, want target) string {
	t.Helper()
	return r.awaitTogether(t, want, nil)
}

func (r *roll) awaitTogether(t *testing.T, want target, peer *roll) string {
	t.Helper()
	clock := time.NewTicker(50 * time.Millisecond)
	defer clock.Stop()
	deadline := time.NewTimer(90 * time.Second)
	defer deadline.Stop()
	var since time.Time
	var pending string
	var peerPods, peerService <-chan watch.Event
	var overlapped bool
	if peer != nil {
		peerPods = peer.podChanges.ResultChan()
		peerService = peer.serviceChanges.ResultChan()
	}
	for {
		select {
		case <-r.schedulerDone:
			t.Fatalf("scheduler exited during the roll: %s", r.scheduler.ProcessState)
		case e, ok := <-r.podChanges.ResultChan():
			require.True(t, ok, "pod watch closed")
			r.observePod(t, e)
		case e, ok := <-r.serviceChanges.ResultChan():
			require.True(t, ok, "service watch closed")
			r.observeService(t, e)
			overlapped = overlapped || r.peerRollingAt(t, peer)
		case e, ok := <-peerPods:
			require.True(t, ok, "second pod watch closed")
			peer.observePod(t, e)
		case e, ok := <-peerService:
			require.True(t, ok, "second service watch closed")
			peer.observeService(t, e)
			overlapped = overlapped || peer.peerRollingAt(t, r)
		case now := <-clock.C:
			require.NoError(t, r.counts.result())
			r.pass++
			r.kubeletStep(t)
			if peer != nil {
				require.NoError(t, peer.counts.result())
				peer.pass++
				peer.kubeletStep(t)
			}
			if r.finished(want) && (peer == nil || peer.finished(want)) {
				if peer != nil && want.rolling {
					require.True(t, overlapped, "both services must have an active roll together")
				}
				return ""
			}
			why := r.stranded(want)
			if why == "" || why != pending {
				since = now
				pending = why
				continue
			}
			if now.Sub(since) >= 3*time.Second && now.Sub(r.lastPlacementChange) >= 3*time.Second {
				r.record("%s. Placement stayed unchanged for %s", why, now.Sub(since).Round(time.Millisecond))
				r.recordConditions()
				return why
			}
		case <-deadline.C:
			r.recordConditions()
			t.Fatalf("timed out waiting for %+v with %d pod objects and %d bound. The roll has neither finished nor shown a split", want, len(r.pods), len(r.nodes))
		}
	}
}

func (r *roll) rolling() bool {
	return r.service != nil && r.runID != "" && r.service.Status.Rollout != nil && r.service.Status.Rollout.ActiveRun != nil && r.runID == r.service.Status.Rollout.ActiveRun.RunID
}

func (r *roll) record(format string, args ...any) {
	r.trace = append(r.trace, fmt.Sprintf("pass %d  %s", r.pass, fmt.Sprintf(format, args...)))
}

func (r *roll) recordConditions() {
	if r.service == nil {
		return
	}
	for _, c := range r.service.Status.Conditions {
		r.record("%s=%s %s %s", c.Type, c.Status, c.Reason, c.Message)
	}
	for _, side := range []api.ComponentType{api.EngineComponent, api.DecoderComponent} {
		if l := r.service.Status.Components[side].Lifecycle; l != nil {
			r.record("%s serving %d/%d. Hold %v", side, l.ServingReplicas, l.Replicas, l.RolloutHold)
		}
	}
}

func sortedPods(pods map[types.UID]*corev1.Pod) []*corev1.Pod {
	list := make([]*corev1.Pod, 0, len(pods))
	for _, p := range pods {
		list = append(list, p)
	}
	slices.SortFunc(list, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	return list
}
