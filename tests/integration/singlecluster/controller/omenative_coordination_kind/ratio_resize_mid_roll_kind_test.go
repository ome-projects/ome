package omenative_coordination_kind

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior: a prefill/decode service resized in the middle of a roll finishes
// at the counts the operator asked for.
//
// 15 prefill beside 15 decode, single pods, in one rollingUpdate group with
// maintainRatio tolerance 20, both sides rolling at 10 percent. Version 2 is
// pushed on both templates, and when the first version 2 pod serves the
// operator resizes the service to 30 prefill and 10 decode. The ratio rule
// measures each side against the counts the spec asks for now: the decoder
// is finished at 10 of 10, the prefill side is measured over 30, and the roll
// ends with every Instance on version 2, 30 and 10 serving, no hold on either
// side, the serving ratio inside the tolerance once the fleet has its new
// shape, and the reference in status reading 30:10. A reference kept at the
// 15:15 the roll began with would read the decoder as never finished (10 of
// 15) and the prefill side as too far ahead (about 17 of 15, the 15 new
// Instances counting as rolled) and hold the prefill side for good.
//
// Two walks. Under RecreatePod on both sides, the
// batch step paces the two sides and the reference shows in status. With
// both sides patched in place, the ratio rule's lockstep paces every start,
// so a frozen reference would stop the roll itself.

const (
	resizeStartPrefill = 15
	resizeStartDecode  = 15
	resizeEndPrefill   = 30
	resizeEndDecode    = 10
	resizeTolerance    = int32(20)
	// resizeStartupDelaySec keeps every replacement NotReady for a few
	// seconds, so the batch waits and the lockstep holds last long enough
	// for the sampler to see the walk.
	resizeStartupDelaySec = 5
	// resizeRollTimeout bounds the roll after the resize. The decode side
	// paces it: nine decode replacements one at a time, each about 55 s on
	// a KIND node (the drain, the replacement's start and the passes that
	// record it Ready and admit the next start), after the scale-down of
	// the five surplus decode Instances; the prefill batches of three run
	// beside them. That is about ten minutes; twenty leaves room for a
	// slower node.
	resizeRollTimeout = 20 * time.Minute
)

// resizeLifecycleJSON removes the five surplus decode Instances in one wave,
// the scale-down batch the chart ships, so the resize reads as the operator's
// one change and not as three waves of the suite's small scale-down batch.
const resizeLifecycleJSON = `{"scaleDownPodBatchSize":100}`

// newResizeRatioFixture is the 15:15 shape: both sides on the given
// strategy at maxUnavailable 10 percent, one rollingUpdate group with
// maintainRatio tolerance 20 and no group budget of its own.
func newResizeRatioFixture(namespace, name string, strategy v1beta1.UpdateStrategyType) *coordFixture {
	tol := resizeTolerance
	tenPercent := intstr.FromString("10%")
	fix := newCoordFixture(namespace,
		WithISVCName(name),
		WithEngineReplicas(resizeStartPrefill),
		WithDecoderReplicas(resizeStartDecode),
		WithEngineUpdateStrategy(strategy),
		WithDecoderUpdateStrategy(strategy),
		WithStartupDelay(resizeStartupDelaySec),
		WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Policy:     v1beta1.CoordinationPolicyRollingUpdate,
			Pacing: &v1beta1.CoordinationPacing{
				Type:                  v1beta1.CoordinationPacingRatioBalanced,
				RatioTolerancePercent: &tol,
			},
		}),
		WithEngineImage("fake-serving:v1"))
	fix.ISVC.Spec.Engine.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &tenPercent}
	fix.ISVC.Spec.Decoder.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &tenPercent}
	// fake-serving does not exit on SIGTERM, so without a short grace every
	// drained pod would keep its slot for the default termination grace.
	fix.ISVC.Spec.Engine.PodSpec.TerminationGracePeriodSeconds = ptr.To(int64(1))
	fix.ISVC.Spec.Decoder.PodSpec.TerminationGracePeriodSeconds = ptr.To(int64(1))
	return fix
}

// remainingPods counts the pods of one Component that are not terminating.
func remainingPods(snap *util.PodSnapshot, comp v1beta1.ComponentType) int {
	n := 0
	for _, p := range snap.ByComponent[comp] {
		if p.DeletionTimestamp == nil {
			n++
		}
	}
	return n
}

// expectFleetSettled asserts the group Idle with both sides fully serving.
func expectFleetSettled(g Gomega, namespace, name string, prefill, decode int32) {
	c := freshISVC(g, namespace, name)
	g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
	g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
	g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
	for _, side := range []resizeSide{{v1beta1.EngineComponent, prefill}, {v1beta1.DecoderComponent, decode}} {
		cs := c.Status.Components[side.comp]
		g.Expect(cs.Lifecycle).NotTo(BeNil())
		g.Expect(cs.Lifecycle.ServingReplicas).To(Equal(side.want), "%s must serve %d", side.comp, side.want)
	}
}

// resizeSide is one side of the pair with the count it is read against.
type resizeSide struct {
	comp v1beta1.ComponentType
	want int32
}

// expectRatioReference asserts the counts the ratio rule measures against,
// as the service's status publishes them.
func expectRatioReference(g Gomega, namespace, name string, prefill, decode int32) {
	c := freshISVC(g, namespace, name)
	g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
	g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
	ratio := c.Status.RolloutCoordination.Groups[0].ObservedRatio
	g.Expect(ratio).NotTo(BeNil(), "maintainRatio must publish observedRatio")
	g.Expect(ratio.Original).To(HaveKeyWithValue(v1beta1.EngineComponent, prefill),
		"the reference must read the prefill count the spec asks for")
	g.Expect(ratio.Original).To(HaveKeyWithValue(v1beta1.DecoderComponent, decode),
		"the reference must read the decode count the spec asks for")
}

// holdLog collects the distinct holds each side reported during a walk, for
// the spec output and for a failure message that says where the roll stood.
type holdLog struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func (l *holdLog) record(comp v1beta1.ComponentType, hold *v1beta1.RolloutHold) {
	if hold == nil {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.seen == nil {
		l.seen = map[string]struct{}{}
	}
	l.seen[fmt.Sprintf("%s: %s: %s", comp, hold.Gate, hold.Reason)] = struct{}{}
}

func (l *holdLog) lines() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.seen))
	for s := range l.seen {
		out = append(out, s)
	}
	sort.Strings(out)
	return out
}

// walkResizeMidRoll drives one walk: version 1 settles at 15:15, version 2
// is pushed, the service is resized to 30:10 when the first version 2 pod
// serves, and the readings are taken until the roll ends.
func walkResizeMidRoll(namespace, name string, strategy v1beta1.UpdateStrategyType) {
	configureLifecycleConfig(resizeLifecycleJSON)
	fix := newResizeRatioFixture(namespace, name, strategy)
	applyFixture(Default, fix)
	deferFixtureCleanup(fix)

	// Version 1 settles at 15:15 and the reference records that shape.
	Eventually(func(g Gomega) {
		expectFleetSettled(g, namespace, name, resizeStartPrefill, resizeStartDecode)
		expectRatioReference(g, namespace, name, resizeStartPrefill, resizeStartDecode)
	}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

	var engineV1, decoderV1 string
	v1Revision := map[v1beta1.ComponentType]string{}
	Eventually(func(g Gomega) {
		engineV1 = revisionHashOf(g, namespace, name, v1beta1.EngineComponent)
		decoderV1 = revisionHashOf(g, namespace, name, v1beta1.DecoderComponent)
		for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			ir := freshInferenceReplica(g, namespace, name, comp)
			g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty(), "%s must be promoted on version 1 before the push", comp)
			g.Expect(ir.Status.UpdateRevision).To(Equal(ir.Status.CurrentRevision))
			v1Revision[comp] = ir.Status.CurrentRevision
		}
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

	// Push version 2 on both templates in one update.
	Eventually(func(g Gomega) {
		cur := freshISVC(g, namespace, name)
		cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
		cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
		g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

	// The resize lands when the first version 2 pod of either side serves,
	// with most of both sides still on version 1.
	Eventually(func(g Gomega) {
		onV2 := readyPods(g, namespace, name, v1beta1.EngineComponent, engineV1, false) +
			readyPods(g, namespace, name, v1beta1.DecoderComponent, decoderV1, false)
		g.Expect(onV2).To(BeNumerically(">=", 1), "a version 2 pod must serve before the resize")
		g.Expect(readyPods(g, namespace, name, v1beta1.EngineComponent, engineV1, true)).To(BeNumerically(">", 0),
			"the resize must land while prefill Instances are still on version 1")
		g.Expect(readyPods(g, namespace, name, v1beta1.DecoderComponent, decoderV1, true)).To(BeNumerically(">", 0),
			"the resize must land while decode Instances are still on version 1")
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

	// Sampler: once the fleet has the new shape (30 prefill serving at some
	// tick, 10 decode pods remaining), the serving ratio stays inside the
	// tolerance of 3:1 for the rest of the walk: at most 3 prefill and 1
	// decode are down at a time, so the ratio sits between 27:10 and 30:9.
	// The holds each side reports are collected for the output.
	var holds holdLog
	var armed atomic.Bool
	var bandSamples atomic.Int64
	lower := float64(resizeEndPrefill) / float64(resizeEndDecode) * (1 - float64(resizeTolerance)/100)
	upper := float64(resizeEndPrefill) / float64(resizeEndDecode) * (1 + float64(resizeTolerance)/100)
	stop := util.StartSampler(suiteCtx, 200*time.Millisecond, func(g Gomega) {
		for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			ir := &v1beta1.InferenceReplica{}
			key := client.ObjectKey{Namespace: namespace, Name: irprojector.InferenceReplicaName(name, comp)}
			if err := k8sClient.Get(suiteCtx, key, ir); err == nil {
				holds.record(comp, ir.Status.RolloutHold)
			}
		}
		// Tolerant snapshot: a late tick can race teardown; skip rather
		// than fail the spec on a transient list error.
		snap, err := util.SnapshotPods(suiteCtx, k8sClient, namespace, name)
		if err != nil {
			return
		}
		prefill, decode := snap.Serving(v1beta1.EngineComponent), snap.Serving(v1beta1.DecoderComponent)
		if !armed.Load() {
			if prefill == resizeEndPrefill && remainingPods(snap, v1beta1.DecoderComponent) == resizeEndDecode {
				armed.Store(true)
			} else {
				return
			}
		}
		bandSamples.Add(1)
		g.Expect(decode).To(BeNumerically(">=", 1), "decode serving fell to zero after the resize")
		if decode == 0 {
			return
		}
		ratio := float64(prefill) / float64(decode)
		g.Expect(ratio).To(BeNumerically(">=", lower),
			"serving ratio %.2f (prefill %d, decode %d) below %.2f, the 3:1 the operator asked for less the tolerance", ratio, prefill, decode, lower)
		g.Expect(ratio).To(BeNumerically("<=", upper),
			"serving ratio %.2f (prefill %d, decode %d) above %.2f, the 3:1 the operator asked for plus the tolerance", ratio, prefill, decode, upper)
	})
	defer stop()

	// The resize: 30 prefill and 10 decode, one update.
	Eventually(func(g Gomega) {
		cur := freshISVC(g, namespace, name)
		prefill, decode := resizeEndPrefill, resizeEndDecode
		cur.Spec.Engine.MinReplicas = &prefill
		cur.Spec.Decoder.MinReplicas = &decode
		g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

	// The roll ends at the new counts: every Instance of both sides on
	// version 2 and promoted, 30 and 10 serving, no version 1 pod left, no
	// hold on either side, the group Idle.
	Eventually(func(g Gomega) {
		for _, side := range []resizeSide{{v1beta1.EngineComponent, resizeEndPrefill}, {v1beta1.DecoderComponent, resizeEndDecode}} {
			ir := freshInferenceReplica(g, namespace, name, side.comp)
			g.Expect(ir.Status.UpdatedReplicas).To(Equal(side.want),
				"%s: %d of %d Instances on version 2; holds seen: %v", side.comp, ir.Status.UpdatedReplicas, side.want, holds.lines())
			g.Expect(ir.Status.Replicas).To(Equal(side.want), "%s must have %d Instances", side.comp, side.want)
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(v1Revision[side.comp]), "%s must roll off version 1", side.comp)
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision),
				"%s must be promoted on version 2 (%d of %d Instances on it; holds seen: %v)", side.comp, ir.Status.UpdatedReplicas, side.want, holds.lines())
			g.Expect(ir.Status.RolloutHold).To(BeNil(), "%s: no hold may remain once the roll ends", side.comp)
		}
		g.Expect(readyPods(g, namespace, name, v1beta1.EngineComponent, engineV1, false)).To(Equal(resizeEndPrefill), "30 prefill pods must serve version 2")
		g.Expect(readyPods(g, namespace, name, v1beta1.DecoderComponent, decoderV1, false)).To(Equal(resizeEndDecode), "10 decode pods must serve version 2")
		g.Expect(readyPods(g, namespace, name, v1beta1.EngineComponent, engineV1, true)).To(BeZero(), "no prefill pod may still serve version 1")
		g.Expect(readyPods(g, namespace, name, v1beta1.DecoderComponent, decoderV1, true)).To(BeZero(), "no decode pod may still serve version 1")
		expectFleetSettled(g, namespace, name, resizeEndPrefill, resizeEndDecode)
	}).WithTimeout(resizeRollTimeout).WithPolling(kindPollInterval).Should(Succeed())

	stop()
	fmt.Fprintf(ginkgo.GinkgoWriter, "holds seen during the %s walk:\n", strategy)
	for _, line := range holds.lines() {
		fmt.Fprintf(ginkgo.GinkgoWriter, "  %s\n", line)
	}
	Expect(bandSamples.Load()).To(BeNumerically(">=", 3),
		"the sampler read only %d ticks with the fleet at its new shape; the serving ratio after the resize was not meaningfully checked", bandSamples.Load())

	// The reference follows the spec: 30:10, the counts the operator asked
	// for, not the 15:15 the roll began with.
	Eventually(func(g Gomega) {
		expectRatioReference(g, namespace, name, resizeEndPrefill, resizeEndDecode)
	}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())
}

// Each walk makes its own namespace and stands on its own, so the container
// is not Ordered: a failing walk does not skip the other.
var _ = ginkgo.Describe("behavior — RatioBalanced resize in the middle of a roll", func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "ratio-resize-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	ginkgo.It("15:15 under RecreatePod at 10 percent resized to 30:10 mid-roll finishes at 30 and 10 serving with no hold", func() {
		// Config: the 15:15 shape, both sides RecreatePod at 10 percent (2
		// at a time, then 3 prefill and 1 decode after the resize).
		// Action: push version 2, resize to 30:10 at the first version 2 pod.
		// Invariants: every Instance on version 2, 30 and 10 serving, no
		// hold left, the serving ratio inside the tolerance once the fleet
		// has its new shape, the reference in status at 30:10.
		walkResizeMidRoll(ns.Name, "ratio-resize-recreate", v1beta1.UpdateStrategyRecreatePod)
	})

	ginkgo.It("the same resize with both sides patched in place finishes: the decoder is finished at 10 of 10 and paces nobody", func() {
		// Config: the 15:15 shape, both sides InPlaceIfPossible at 10
		// percent, so every start passes the ratio rule's lockstep.
		// Action: push version 2, resize to 30:10 at the first version 2 pod.
		// Invariants: the same as the RecreatePod walk; the prefill side,
		// measured over 30 against a decoder finished at 10, is never held
		// for good.
		walkResizeMidRoll(ns.Name, "ratio-resize-inplace", v1beta1.UpdateStrategyInPlaceIfPossible)
	})
})
