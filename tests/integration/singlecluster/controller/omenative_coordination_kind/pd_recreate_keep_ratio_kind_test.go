package omenative_coordination_kind

import (
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

// Behavior: the ratio rule and the first-side rule of a prefill/decode roll
// under RecreatePod.
//
// Twelve engines beside eight decoders, both RecreatePod at a 10 percent
// budget of their own, in one rollingUpdate group with maxUnavailable 10
// percent and a maintainRatio tolerance of 10; the decoders take 20 s
// longer to start than the engines. With the ratio rule on and the decoder
// named as the side that moves first, the decode side moves one Instance
// per batch and the engine side 2, 2, 1, 2, 1, 2, 1, 1, so between batches
// the picture of Instances moving to version 2 sits within the tolerance,
// 0.8 decode Instances, of the 3:2 line. Inside every batch the decoder
// retires first, so the picture leads by its step of one decode Instance
// until the engines of the batch retire, once the new decoder serves and
// within a few polls of it.

const (
	keepRatioEngines  = 12
	keepRatioDecoders = 8
	// keepRatioTolerance is the group's maintainRatio tolerance; the gap
	// the rule keeps between the two sides' shares is this much.
	keepRatioTolerance = 10
	// keepRatioDecoderDelay is how much longer a decoder takes to start
	// than an engine: the slow side of the story.
	keepRatioDecoderDelay = 20 * time.Second
	// keepRatioPodGrace is the pods' termination grace. fake-serving does
	// not end on SIGTERM, so a drain under the 30 s default waits the whole
	// grace before the replacement can start; one second keeps the roll's
	// eight batches short without changing what the rule decides.
	keepRatioPodGrace = int64(1)
	// keepRatioBatchBudget bounds one batch: the decoder's drain, its
	// replacement's start (the delay plus the node's container start), the
	// status update that records it Ready and the gate's wake-up, then the
	// same for the batch's engines. On a busy node a batch takes 90 to
	// 110 s even with the grace cut: about 45 s until the decoder's
	// replacement serves behind its startup delay, then 25 to 45 s for the
	// engines. The budget leaves room above that pace.
	keepRatioBatchBudget = 150 * time.Second
	// keepRatioRollTimeout bounds the whole roll: one batch per decoder.
	keepRatioRollTimeout = keepRatioDecoders * keepRatioBatchBudget
	// keepRatioFollowWindow is how long the engines of a batch may take to
	// leave rotation after the batch's new decoder is Ready: the decoder
	// replica records it Ready on its next pass and the engine replica's
	// gate admits the batch on the pass after that. On a busy node a pass
	// takes 10 to 11 s, so the engines follow 20 to 22 s after the
	// decoder. The window leaves room above that.
	keepRatioFollowWindow = 60 * time.Second
)

// keepRatioEngineMarks is how many engines the rule has started once k
// decoders serve on version 2: the engine batches 2, 2, 1, 2, 1, 2, 1, 1
// added up.
var keepRatioEngineMarks = []int{0, 2, 4, 5, 7, 8, 10, 11, 12}

// keepRatioRulesLifecycleJSON turns the ratio rule on and names the decoder
// as the side that moves first inside every batch.
const keepRatioRulesLifecycleJSON = `{"prefillDecodeRoll":{"keepRatio":true,"firstSide":"decoder"}}`

// newKeepRatioFixture is the 12:8 RecreatePod shape: both sides at a 10
// percent budget of their own, one rollingUpdate group with maxUnavailable
// 10 percent and no surge room, maintainRatio at a tolerance of 10, the
// decoders slower to start, and a one-second termination grace on every
// pod.
func newKeepRatioFixture(namespace, name string) *coordFixture {
	ten, none, tolerance := intstr.FromString("10%"), intstr.FromInt(0), int32(keepRatioTolerance)
	fix := newCoordFixture(namespace,
		WithISVCName(name),
		WithEngineReplicas(keepRatioEngines),
		WithDecoderReplicas(keepRatioDecoders),
		WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
		WithDecoderUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
		WithCoordinationGroup(v1beta1.RolloutCoordinationGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Policy:     v1beta1.CoordinationPolicyRollingUpdate,
			Pacing: &v1beta1.CoordinationPacing{
				Type:                  v1beta1.CoordinationPacingRatioBalanced,
				MaxSurge:              &none,
				MaxUnavailable:        &ten,
				RatioTolerancePercent: &tolerance,
			},
		}),
		WithEngineImage("fake-serving:v1"),
		WithDecoderStartupDelay(int(keepRatioDecoderDelay/time.Second)),
	)
	fix.ISVC.Spec.Engine.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &ten}
	fix.ISVC.Spec.Decoder.Lifecycle.UpdateStrategy.RollingUpdate = &v1beta1.RollingUpdate{MaxUnavailable: &ten}
	fix.ISVC.Spec.Engine.PodSpec.TerminationGracePeriodSeconds = ptr.To(keepRatioPodGrace)
	fix.ISVC.Spec.Decoder.PodSpec.TerminationGracePeriodSeconds = ptr.To(keepRatioPodGrace)
	return fix
}

// versionOnePodsStaying counts the pods of one Component that still carry
// version 1's revision hash and are not being deleted. Under RecreatePod a
// drain deletes the old pod first, so the Instances the roll has started
// are the desired count minus these.
func versionOnePodsStaying(g Gomega, namespace, isvcName string, comp v1beta1.ComponentType, hashV1 string) int {
	n := 0
	for _, pod := range listOMENativePods(g, namespace, isvcName) {
		if pod.Labels[constants.OMEComponentLabel] == string(comp) && pod.DeletionTimestamp == nil && pod.Labels[query.LabelRevisionHash] == hashV1 {
			n++
		}
	}
	return n
}

// decodeInstancesOffTheLine is how far a picture of started engines and
// decoders sits from the 3:2 line, in decode Instances.
func decodeInstancesOffTheLine(engines, decoders int) float64 {
	return math.Abs(float64(engines)/keepRatioEngines-float64(decoders)/keepRatioDecoders) * keepRatioDecoders
}

var _ = ginkgo.Describe("behavior — PD RecreatePod ratio rule with the decoder first", ginkgo.Ordered, func() {
	var ns *corev1.Namespace
	ginkgo.BeforeEach(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "pd-keep-ratio-")
		Expect(err).NotTo(HaveOccurred())
	})
	ginkgo.AfterEach(func() {
		Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
	})

	// settled asserts both sides fully serving with the group Idle.
	settled := func(g Gomega, name string) {
		c := freshISVC(g, ns.Name, name)
		g.Expect(c.Status.RolloutCoordination).NotTo(BeNil())
		g.Expect(c.Status.RolloutCoordination.Groups).NotTo(BeEmpty())
		g.Expect(c.Status.RolloutCoordination.Groups[0].Phase).To(Equal(v1beta1.CoordinationPhaseIdle))
		g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[v1beta1.EngineComponent].Lifecycle.ServingReplicas).To(Equal(int32(keepRatioEngines)))
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(BeNil())
		g.Expect(c.Status.Components[v1beta1.DecoderComponent].Lifecycle.ServingReplicas).To(Equal(int32(keepRatioDecoders)))
	}

	ginkgo.It("twelve engines beside eight decoders at 10 percent keep the 3:2 line and the decoder leads every batch", func() {
		// Config: the 12:8 RecreatePod shape with the decoders starting 20 s
		// late, the ratio rule on and the decoder named first. Action: push
		// version 2 on both templates. Invariants, sampled on every poll
		// until the roll converges: the started picture never sits more
		// than the decoder's step of one Instance off the 3:2 line (the
		// tolerance between batches, the named side's lead inside one);
		// the engines never start
		// past the mark of the decoders that serve; the engines of a batch
		// leave rotation within the follow window of the batch's decoder
		// becoming Ready; the engine replica reports the decoder-first hold
		// at least once; full convergence on version 2 with the holds gone,
		// within one batch budget per decoder.
		configureLifecycleConfig(keepRatioRulesLifecycleJSON)
		const name = "pd-keep-ratio"
		fix := newKeepRatioFixture(ns.Name, name)
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		Eventually(func(g Gomega) { settled(g, name) }).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
		var engineV1, decoderV1 string
		Eventually(func(g Gomega) {
			engineV1 = revisionHashOf(g, ns.Name, name, v1beta1.EngineComponent)
			decoderV1 = revisionHashOf(g, ns.Name, name, v1beta1.DecoderComponent)
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		pushedAt := time.Now()
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, name)
			cur.Spec.Engine.PodSpec.Containers[0].Image = "fake-serving:v2"
			cur.Spec.Decoder.PodSpec.Containers[0].Image = "fake-serving:v2"
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The walk is sampled on every poll; a broken invariant is kept as
		// a finding and judged after the roll, so one bad sample is never
		// retried away.
		var findings []string
		seen := map[string]bool{}
		finding := func(key, text string) {
			if !seen[key] {
				seen[key] = true
				findings = append(findings, text)
			}
		}
		decoderReadyAt := map[int]time.Time{}
		heldForDecoder := false
		worst, worstPicture := 0.0, ""
		Eventually(func(g Gomega) {
			startedEngines := keepRatioEngines - versionOnePodsStaying(g, ns.Name, name, v1beta1.EngineComponent, engineV1)
			startedDecoders := keepRatioDecoders - versionOnePodsStaying(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1)
			readyDecoders := readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false)
			now := time.Now()
			picture := fmt.Sprintf("%d:%d", startedEngines, startedDecoders)
			if off := decodeInstancesOffTheLine(startedEngines, startedDecoders); off > worst {
				worst, worstPicture = off, picture
			}
			if readyDecoders <= keepRatioDecoders && startedEngines > keepRatioEngineMarks[readyDecoders] {
				finding("ahead:"+picture, fmt.Sprintf("%d engines had started with %d decoders serving; the rule allows %d", startedEngines, readyDecoders, keepRatioEngineMarks[readyDecoders]))
			}
			if _, ok := decoderReadyAt[readyDecoders]; !ok {
				decoderReadyAt[readyDecoders] = now
			}
			if readyDecoders > 0 && readyDecoders <= keepRatioDecoders && startedEngines < keepRatioEngineMarks[readyDecoders] {
				if late := now.Sub(decoderReadyAt[readyDecoders]); late > keepRatioFollowWindow {
					finding(fmt.Sprintf("late:%d", readyDecoders), fmt.Sprintf("%d engines had started %s after decoder %d became Ready; the rule wants %d within %s", startedEngines, late.Round(time.Second), readyDecoders, keepRatioEngineMarks[readyDecoders], keepRatioFollowWindow))
				}
			}
			if hold := freshInferenceReplica(g, ns.Name, name, v1beta1.EngineComponent).Status.RolloutHold; hold != nil && strings.Contains(hold.Reason, "to serve first") {
				heldForDecoder = true
			}
			g.Expect(readyPods(g, ns.Name, name, v1beta1.EngineComponent, engineV1, false)).To(Equal(keepRatioEngines), "every engine must serve version 2")
			g.Expect(readyPods(g, ns.Name, name, v1beta1.DecoderComponent, decoderV1, false)).To(Equal(keepRatioDecoders), "every decoder must serve version 2")
			settled(g, name)
		}).WithTimeout(keepRatioRollTimeout).WithPolling(kindPollInterval).Should(Succeed())
		fmt.Fprintf(ginkgo.GinkgoWriter, "the 12:8 roll converged %s after the push (budget %s)\n", time.Since(pushedAt).Round(time.Second), keepRatioRollTimeout)

		allowed := math.Max(float64(keepRatioTolerance)/100*keepRatioDecoders, 1)
		Expect(worst).To(BeNumerically("<=", allowed+0.001), "the started picture %s sat %.2f decode Instances off the 3:2 line; the tolerance of %d allows %.1f between batches and the decoder's step of one inside a batch", worstPicture, worst, keepRatioTolerance, allowed)
		Expect(findings).To(BeEmpty(), "the walk broke the rule: %s", strings.Join(findings, "; "))
		Expect(heldForDecoder).To(BeTrue(), "the engine replica never reported waiting for the new decoder of its batch")
		for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			if ir := freshInferenceReplica(Default, ns.Name, name, comp); ir.Status.RolloutHold != nil {
				Expect(ir.Status.RolloutHold.Gate).NotTo(Equal(v1beta1.RolloutHoldGateRatio), "the %s batch hold must clear once the roll converged", comp)
			}
		}
	})
})
