package omenative_coordination_kind

import (
	"strconv"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/integration/util"
)

// A scale-down lands on a gang whose push cannot pull its image: the first
// gang has been drained and its replacement sits in ImagePullBackOff with
// the attempt still open, inside a waiting-pod grace long enough that
// nothing ends it while the wait is read. The scale keeps that gang, the
// one the roll is rebuilding, and retires the gang the roll never reached,
// which stays Ready and in rotation until the rebuild serves or its
// revision fails on the retry schedule: both rows stay, one Normal event
// ScaleDownWaitsForRebuild names the wait, and no attempt ends on the
// scale's account. The grace then ends the attempt: the retry schedule
// records the pull failure, the revision is Held at its bound of one
// attempt, and the plan lets the failed gang go in place of the serving
// one. The gang the roll never reached keeps the very pods it serves
// through, no further pod on the unpullable revision is created, and the
// status says why the push has not landed. A corrected push then lands on
// the one gang left.
//
// The shape: two leader-plus-worker engine gangs under RecreatePod with
// maxUnavailable=1 and no decoder, pushed onto an image the cluster cannot
// pull, scaled to one while the first attempt is open.
//
// Cells: instance/Update/Drain/spec.replicasDown/before, instance/Ready/spec.replicasDown/before

// gangUnpullableScaleDownLifecycleJSON bounds the retry schedule at one
// attempt and keeps the waiting-pod grace well past the first half of the
// episode, so the scale finds the attempt open and nothing ends it while
// the wait is read.
const gangUnpullableScaleDownLifecycleJSON = `{"updateRetry":{"maxAttempts":1,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0},"stuckPodGracePeriod":"10m"}`

// gangUnpullableScaleDownGraceEndsLifecycleJSON is the same schedule with
// the grace inside the suite budget. The grace runs from the replacement
// pod's creation, so once the wait has been read, switching to it ends the
// attempt on the next pass, as the production grace does when it runs out.
const gangUnpullableScaleDownGraceEndsLifecycleJSON = `{"updateRetry":{"maxAttempts":1,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0},"stuckPodGracePeriod":"10s"}`

// scaleDownWaitRecordPrefix is how the row of an Instance a scale-down
// retires while another is rebuilt records the wait it said once.
const scaleDownWaitRecordPrefix = string(workloadtypes.EventReasonScaleDownWaitsForRebuild) + "@"

var _ = ginkgo.Describe("behavior - a scale-down on a gang whose push cannot pull its image keeps the gang being rebuilt until the grace ends the attempt (KIND)", ginkgo.Ordered, func() {
	const (
		isvcName        = "gang-unpullable-scale"
		goodImage       = "fake-serving:v1"
		fixedImage      = "fake-serving:v2"
		unpullableImage = "ghcr.io/ome-projects/this-image-does-not-exist:v0"
		// rebuildingIndex is the gang the roll reaches first, which the
		// scale keeps while its attempt is open; healthyIndex is the gang
		// the roll never reaches, which the scale retires and keeps
		// serving until the attempt ends.
		rebuildingIndex = "0"
		healthyIndex    = "1"
		// waitWindow is how long the wait is watched once the scale has
		// landed: several passes, so a wave admitting the serving gang or
		// an attempt ending on the scale's account would surface.
		waitWindow = 30 * time.Second
		// afterScaleWindow is how long the survivor is watched after the
		// scale has settled: several times the schedule's delays, so an
		// attempt reopened on it would surface as an Updating row or a
		// pod on the unpullable image.
		afterScaleWindow = 30 * time.Second
	)

	var (
		ns *corev1.Namespace

		v1Rev  string
		badRev string
		// healthyUIDs is the pod name -> UID set of the healthy gang at
		// Ready; it must survive the whole episode untouched.
		healthyUIDs map[string]types.UID
	)

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "gang-unpullable-scale-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureLifecycleConfig(gangUnpullableScaleDownLifecycleJSON)

		maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEngineReplicas(2),
			WithEngineWorkerSize(1),
			WithEngineImage(goodImage),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategyRecreatePod,
				RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		healthyUIDs = map[string]types.UID{}
	})

	onUnpullableImage := func(pod *corev1.Pod) bool {
		return pod.Spec.Containers[0].Image == unpullableImage
	}

	// enginePods returns the non-deleting engine pods.
	enginePods := func(g Gomega) []*corev1.Pod {
		var live []*corev1.Pod
		for _, pod := range listOMENativePods(g, ns.Name, isvcName) {
			if pod.DeletionTimestamp == nil {
				live = append(live, &pod)
			}
		}
		return live
	}

	// pullFailureShown reports whether a container of the pod is held in
	// a pull failure, the reason the grace records the attempt by.
	pullFailureShown := func(pod *corev1.Pod) bool {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "ImagePullBackOff" || cs.State.Waiting.Reason == "ErrImagePull") {
				return true
			}
		}
		return false
	}

	rowAt := func(g Gomega, index int32) *v1beta1.OMENativeInstanceStatus {
		for _, row := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
			if row.Index == index {
				r := row
				return &r
			}
		}
		return nil
	}

	// healthyUntouched enforces the standing invariant on every poll that
	// threads it: the healthy gang keeps its pods and stays in rotation.
	healthyUntouched := func(g Gomega) {
		pods := enginePods(g)
		for podName, uid := range healthyUIDs {
			var live *corev1.Pod
			for _, pod := range pods {
				if pod.Name == podName {
					live = pod
					break
				}
			}
			g.Expect(live).NotTo(BeNil(), "healthy gang pod %s must survive the scale on the gang being rebuilt", podName)
			g.Expect(live.UID).To(Equal(uid), "healthy gang pod %s must keep its UID", podName)
			g.Expect(podreadiness.IsServing(live)).To(BeTrue(), "healthy gang pod %s must stay in rotation", podName)
		}
	}

	ginkgo.It("converges both gangs on v1", func() {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision))
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(2))
			for _, row := range rows {
				g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			}
			v1Rev = ir.Status.CurrentRevision
			pods := enginePods(g)
			g.Expect(pods).To(HaveLen(4), "two gangs of a leader and a worker")
			healthyUIDs = map[string]types.UID{}
			for _, pod := range pods {
				g.Expect(podreadiness.IsServing(pod)).To(BeTrue())
				if pod.Labels[query.LabelInstanceIdx] == healthyIndex {
					healthyUIDs[pod.Name] = pod.UID
				}
			}
			g.Expect(healthyUIDs).To(HaveLen(2))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("pushes an image the cluster cannot pull and finds the first attempt open", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			// A gang renders the leader and the worker templates; both move
			// so the revision does.
			cur.Spec.Engine.Leader.PodSpec.Containers[0].Image = unpullableImage
			cur.Spec.Engine.Worker.PodSpec.Containers[0].Image = unpullableImage
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(v1Rev))
			badRev = ir.Status.UpdateRevision
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The attempt is open: the first gang's row is Updating toward the
		// pushed revision, its replacement pods show the pull failure, and
		// no retry block exists yet — a first attempt opens without one.
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			rebuilding := rowAt(g, 0)
			g.Expect(rebuilding).NotTo(BeNil())
			g.Expect(rebuilding.Phase).To(Equal(v1beta1.OMENativeInstanceUpdating), "the roll must hold the first gang's attempt open")
			g.Expect(rebuilding.Operation).NotTo(BeNil())
			g.Expect(rebuilding.Operation.TargetRevision).To(Equal(badRev))
			failingPulls := 0
			for _, pod := range enginePods(g) {
				if pod.Labels[query.LabelInstanceIdx] == rebuildingIndex && onUnpullableImage(pod) && pullFailureShown(pod) {
					failingPulls++
				}
			}
			g.Expect(failingPulls).To(BeNumerically(">=", 1), "the replacement must show the pull failure the grace records the attempt by")
			g.Expect(findRetryBlock(retryBlocks(g, ns.Name, isvcName, v1beta1.EngineComponent), badRev)).To(BeNil(),
				"the first attempt opens with no retry block; the grace is what ends it")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("scales to one, keeps the gang being rebuilt and keeps the retired gang serving", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			one := 1
			cur.Spec.Engine.MinReplicas = &one
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The wait is said once: the record lands on the retired gang's row
		// and the event names the gang waited on and its revision.
		keptKey := workloadtypes.InstanceKey(workloadtypes.ComponentEngine, 0)
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			retired := rowAt(g, 1)
			g.Expect(retired).NotTo(BeNil(), "the retired gang's row must stay")
			g.Expect(retired.Announced).To(ContainElement(HavePrefix(scaleDownWaitRecordPrefix)), "the scale-down must record the wait on the gang it retires")
			messages := eventsNaming(g, ns.Name, workloadtypes.EventReasonScaleDownWaitsForRebuild, keptKey)
			g.Expect(messages).To(HaveLen(1), "one event names the gang the scale-down waits on")
			g.Expect(messages[0]).To(ContainSubstring(badRev), "the event names the revision the kept gang is rebuilt onto")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The wait has no clock of its own: pass after pass the kept gang's
		// attempt stays open, the retired gang stays Ready in rotation, the
		// count stays above the asked one, no attempt ends on the scale's
		// account and nothing is said twice.
		Consistently(func(g Gomega) {
			healthyUntouched(g)
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(2), "both rows stay while the kept gang is rebuilt")
			for _, row := range rows {
				switch row.Index {
				case 0:
					g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceUpdating), "the scale must keep the gang being rebuilt while its attempt is open")
					g.Expect(row.Operation).NotTo(BeNil(), "the kept gang's attempt stays open")
					g.Expect(row.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
					g.Expect(row.Operation.TargetRevision).To(Equal(badRev))
				case 1:
					g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the gang the scale retires must keep serving while the kept one is rebuilt")
					g.Expect(row.Operation).To(BeNil(), "the retired gang is not admitted to delete while the kept one is rebuilt")
					g.Expect(row.RunningRevision).To(Equal(v1Rev))
				default:
					g.Expect(row.Index).To(BeElementOf(int32(0), int32(1)), "no other row may appear")
				}
			}
			g.Expect(findRetryBlock(retryBlocks(g, ns.Name, isvcName, v1beta1.EngineComponent), badRev)).To(BeNil(),
				"no attempt ends on the scale's account; the grace is the attempt's only clock")
			g.Expect(eventsNaming(g, ns.Name, workloadtypes.EventReasonScaleDownWaitsForRebuild, keptKey)).To(HaveLen(1), "the wait is said once per retired gang")
		}, waitWindow, kindPollInterval).Should(Succeed())
	})

	ginkgo.It("the grace ends the attempt on the retry schedule and the scale lets the failed gang go", func() {
		// The replacement pods have outlived a 10 s grace by now, so the
		// next pass ends the attempt, as the production grace does once it
		// runs out: the schedule records the pull failure, Held at its
		// bound of one, and the plan lets the failed gang go in place of
		// the serving one.
		configureLifecycleConfig(gangUnpullableScaleDownGraceEndsLifecycleJSON)

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			b := findRetryBlock(retryBlocks(g, ns.Name, isvcName, v1beta1.EngineComponent), badRev)
			g.Expect(b).NotTo(BeNil(), "the grace must record the attempt it ended on the retry schedule for %s", badRev)
			g.Expect(b.State).To(Equal(v1beta1.RetryBlockHeld), "one attempt is the bound; the attempt the grace ended fills it")
			g.Expect(b.AttemptsStarted).To(Equal(int32(1)))
			g.Expect(b.NextRetryAt).To(BeNil(), "Held has no time bound")
			g.Expect(b.Reason).To(BeElementOf("ImagePullBackOff", "ErrImagePull"))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(1), "the scale leaves the one gang that serves")
			g.Expect(rows[0].Index).To(Equal(int32(1)), "the gang the roll never reached is the survivor")
			g.Expect(rows[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(rows[0].Operation).To(BeNil(), "a held revision leaves no attempt open on the survivor")
			g.Expect(rows[0].RunningRevision).To(Equal(v1Rev), "the survivor must still record the sound revision")
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "status.rolloutHold must surface the Held denial")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateHeld))
			g.Expect(ir.Status.RolloutHold.Target).To(Equal(badRev))
			pods := enginePods(g)
			g.Expect(pods).To(HaveLen(2), "one gang of a leader and a worker")
			for _, pod := range pods {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no unpullable-image pod may remain: %s", pod.Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("opens no further attempt on the survivor while Held", func() {
		Consistently(func(g Gomega) {
			healthyUntouched(g)
			for _, pod := range enginePods(g) {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no pod may be created on the unpullable image after the scale: %s", pod.Name)
			}
			for _, row := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
				g.Expect(row.Operation).To(BeNil(), "no attempt may reopen on instance %d while the revision is Held", row.Index)
			}
		}, afterScaleWindow, kindPollInterval).Should(Succeed())
	})

	ginkgo.It("converges the survivor on a corrected revision", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.Leader.PodSpec.Containers[0].Image = fixedImage
			cur.Spec.Engine.Worker.PodSpec.Containers[0].Image = fixedImage
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(badRev), "the corrected spec must produce a new revision")
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision), "the engine must converge on the corrected revision")
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(1))
			g.Expect(rows[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(rows[0].RunningRevision).To(Equal(ir.Status.UpdateRevision))
			g.Expect(ir.Status.RolloutHold).To(BeNil(), "status.rolloutHold must clear once the rollout converges")
			pods := enginePods(g)
			g.Expect(pods).To(HaveLen(2), "one gang of a leader and a worker on the corrected revision")
			for _, pod := range pods {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no unpullable-image pod may remain: %s", pod.Name)
				g.Expect(podreadiness.IsServing(pod)).To(BeTrue(), "every member of the gang must serve: %s", pod.Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})

// The prefill-decode shape of the same episode under rolling coordination:
// a single-pod engine and a single-pod decoder, two Instances each, roll in
// parallel onto the unpullable image and each holds its first Instance's
// attempt open on a replacement that cannot pull. Both are scaled to one.
// On each Component the scale keeps the Instance being rebuilt and keeps
// the Instance it retires serving, with one ScaleDownWaitsForRebuild event
// naming the wait; the grace then ends each attempt on that Component's
// own retry schedule, Held at its bound, the failed Instance leaves in
// place of the serving one, the Instance the roll never reached keeps the
// very pod it serves through, and the status reports the hold and its
// target.
//
// Cells: instance/Update/Drain/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
var _ = ginkgo.Describe("behavior - a scale-down on a prefill-decode pair whose push cannot pull its image keeps each Instance being rebuilt until the grace ends its attempt (KIND)", ginkgo.Ordered, func() {
	const (
		isvcName        = "pd-unpullable-scale"
		goodImage       = "fake-serving:v1"
		unpullableImage = "ghcr.io/ome-projects/this-image-does-not-exist:v0"
		rebuildingIndex = "0"
		healthyIndex    = "1"
		// waitWindow is how long the wait is watched once the scale has
		// landed: several passes, so a wave admitting a serving Instance or
		// an attempt ending on the scale's account would surface.
		waitWindow = 30 * time.Second
		// afterScaleWindow is how long the survivors are watched after
		// the scale has settled: several times the schedule's delays, so an
		// attempt reopened on one would surface as an Updating row or a
		// pod on the unpullable image.
		afterScaleWindow = 30 * time.Second
	)
	components := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}

	var (
		ns *corev1.Namespace

		v1Rev  map[v1beta1.ComponentType]string
		badRev map[v1beta1.ComponentType]string
		// healthyUIDs is, per Component, the pod name -> UID of the
		// Instance the roll never reaches; it must survive untouched.
		healthyUIDs map[v1beta1.ComponentType]map[string]types.UID
	)

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "pd-unpullable-scale-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureLifecycleConfig(gangUnpullableScaleDownLifecycleJSON)

		maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithEngineReplicas(2),
			WithEngineImage(goodImage),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithDecoderReplicas(2),
			WithDecoderImage(goodImage),
			WithDecoderUpdateStrategy(v1beta1.UpdateStrategyRecreatePod),
			WithRollingUpdateGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent))
		lifecycle := func() *v1beta1.LifecycleSpec {
			return &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{
					Type:          v1beta1.UpdateStrategyRecreatePod,
					RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
				},
			}
		}
		fix.ISVC.Spec.Engine.Lifecycle = lifecycle()
		fix.ISVC.Spec.Decoder.Lifecycle = lifecycle()
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)

		v1Rev = map[v1beta1.ComponentType]string{}
		badRev = map[v1beta1.ComponentType]string{}
		healthyUIDs = map[v1beta1.ComponentType]map[string]types.UID{}
	})

	onUnpullableImage := func(pod *corev1.Pod) bool {
		return pod.Spec.Containers[0].Image == unpullableImage
	}

	// componentPods returns the non-deleting pods of one Component.
	componentPods := func(g Gomega, component v1beta1.ComponentType) []*corev1.Pod {
		var live []*corev1.Pod
		for _, pod := range listOMENativePods(g, ns.Name, isvcName) {
			if pod.DeletionTimestamp == nil && pod.Labels[constants.OMEComponentLabel] == string(component) {
				live = append(live, &pod)
			}
		}
		return live
	}

	pullFailureShown := func(pod *corev1.Pod) bool {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "ImagePullBackOff" || cs.State.Waiting.Reason == "ErrImagePull") {
				return true
			}
		}
		return false
	}

	rowAt := func(g Gomega, component v1beta1.ComponentType, index int32) *v1beta1.OMENativeInstanceStatus {
		for _, row := range instanceStatuses(g, ns.Name, isvcName, component) {
			if row.Index == index {
				r := row
				return &r
			}
		}
		return nil
	}

	// keptKey names, in the event's own words, the Instance the scale-down
	// waits on for one Component.
	keptKey := func(component v1beta1.ComponentType) string {
		return workloadtypes.InstanceKey(workloadtypes.ComponentType(component), 0)
	}

	// healthyUntouched enforces the standing invariant on every poll that
	// threads it: on each Component the healthy Instance keeps its pod
	// and stays in rotation.
	healthyUntouched := func(g Gomega) {
		for _, component := range components {
			pods := componentPods(g, component)
			for podName, uid := range healthyUIDs[component] {
				var live *corev1.Pod
				for _, pod := range pods {
					if pod.Name == podName {
						live = pod
						break
					}
				}
				g.Expect(live).NotTo(BeNil(), "%s pod %s must survive the scale on the Instance being rebuilt", component, podName)
				g.Expect(live.UID).To(Equal(uid), "%s pod %s must keep its UID", component, podName)
				g.Expect(podreadiness.IsServing(live)).To(BeTrue(), "%s pod %s must stay in rotation", component, podName)
			}
		}
	}

	ginkgo.It("converges both Components on v1", func() {
		Eventually(func(g Gomega) {
			for _, component := range components {
				ir := freshInferenceReplica(g, ns.Name, isvcName, component)
				g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty())
				g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision))
				rows := decodedInstanceStatuses(g, ir)
				g.Expect(rows).To(HaveLen(2))
				for _, row := range rows {
					g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
				}
				v1Rev[component] = ir.Status.CurrentRevision
				pods := componentPods(g, component)
				g.Expect(pods).To(HaveLen(2), "%s: two single-pod Instances", component)
				healthyUIDs[component] = map[string]types.UID{}
				for _, pod := range pods {
					g.Expect(podreadiness.IsServing(pod)).To(BeTrue())
					if pod.Labels[query.LabelInstanceIdx] == healthyIndex {
						healthyUIDs[component][pod.Name] = pod.UID
					}
				}
				g.Expect(healthyUIDs[component]).To(HaveLen(1))
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("pushes an image the cluster cannot pull and finds each first attempt open", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.PodSpec.Containers[0].Image = unpullableImage
			cur.Spec.Decoder.PodSpec.Containers[0].Image = unpullableImage
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			for _, component := range components {
				ir := freshInferenceReplica(g, ns.Name, isvcName, component)
				g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
				g.Expect(ir.Status.UpdateRevision).NotTo(Equal(v1Rev[component]))
				badRev[component] = ir.Status.UpdateRevision
			}
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// Rolling coordination rolls the Components in parallel, so each
		// holds its first Instance open at once: the row is Updating toward
		// the pushed revision, its replacement shows the pull failure, and
		// no retry block exists yet.
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				rebuilding := rowAt(g, component, 0)
				g.Expect(rebuilding).NotTo(BeNil(), "%s: instance 0 must be present", component)
				g.Expect(rebuilding.Phase).To(Equal(v1beta1.OMENativeInstanceUpdating), "%s: the roll must hold the first Instance's attempt open", component)
				g.Expect(rebuilding.Operation).NotTo(BeNil())
				g.Expect(rebuilding.Operation.TargetRevision).To(Equal(badRev[component]))
				failingPulls := 0
				for _, pod := range componentPods(g, component) {
					if pod.Labels[query.LabelInstanceIdx] == rebuildingIndex && onUnpullableImage(pod) && pullFailureShown(pod) {
						failingPulls++
					}
				}
				g.Expect(failingPulls).To(Equal(1), "%s: the replacement must show the pull failure the grace records the attempt by", component)
				g.Expect(findRetryBlock(retryBlocks(g, ns.Name, isvcName, component), badRev[component])).To(BeNil(),
					"%s: the first attempt opens with no retry block; the grace is what ends it", component)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("scales both to one, keeps each Instance being rebuilt and keeps the retired Instances serving", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			one := 1
			cur.Spec.Engine.MinReplicas = &one
			cur.Spec.Decoder.MinReplicas = &one
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// On each Component the wait is said once: the record lands on the
		// retired Instance's row and the event names the Instance waited on
		// and its revision.
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				retired := rowAt(g, component, 1)
				g.Expect(retired).NotTo(BeNil(), "%s: the retired Instance's row must stay", component)
				g.Expect(retired.Announced).To(ContainElement(HavePrefix(scaleDownWaitRecordPrefix)), "%s: the scale-down must record the wait on the Instance it retires", component)
				messages := eventsNaming(g, ns.Name, workloadtypes.EventReasonScaleDownWaitsForRebuild, keptKey(component))
				g.Expect(messages).To(HaveLen(1), "%s: one event names the Instance the scale-down waits on", component)
				g.Expect(messages[0]).To(ContainSubstring(badRev[component]), "%s: the event names the revision the kept Instance is rebuilt onto", component)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The wait has no clock of its own: pass after pass each kept
		// Instance's attempt stays open, each retired Instance stays Ready
		// in rotation, no attempt ends on the scale's account and nothing
		// is said twice.
		Consistently(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				ir := freshInferenceReplica(g, ns.Name, isvcName, component)
				rows := decodedInstanceStatuses(g, ir)
				g.Expect(rows).To(HaveLen(2), "%s: both rows stay while the kept Instance is rebuilt", component)
				for _, row := range rows {
					switch row.Index {
					case 0:
						g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceUpdating), "%s: the scale must keep the Instance being rebuilt while its attempt is open", component)
						g.Expect(row.Operation).NotTo(BeNil(), "%s: the kept Instance's attempt stays open", component)
						g.Expect(row.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
						g.Expect(row.Operation.TargetRevision).To(Equal(badRev[component]))
					case 1:
						g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "%s: the Instance the scale retires must keep serving while the kept one is rebuilt", component)
						g.Expect(row.Operation).To(BeNil(), "%s: the retired Instance is not admitted to delete while the kept one is rebuilt", component)
						g.Expect(row.RunningRevision).To(Equal(v1Rev[component]))
					default:
						g.Expect(row.Index).To(BeElementOf(int32(0), int32(1)), "%s: no other row may appear", component)
					}
				}
				g.Expect(findRetryBlock(retryBlocks(g, ns.Name, isvcName, component), badRev[component])).To(BeNil(),
					"%s: no attempt ends on the scale's account; the grace is the attempt's only clock", component)
				g.Expect(eventsNaming(g, ns.Name, workloadtypes.EventReasonScaleDownWaitsForRebuild, keptKey(component))).To(HaveLen(1), "%s: the wait is said once per retired Instance", component)
			}
		}, waitWindow, kindPollInterval).Should(Succeed())
	})

	ginkgo.It("the grace ends each attempt on its own retry schedule and the scale lets the failed Instances go", func() {
		// The replacements have outlived a 10 s grace by now, so the next
		// pass ends each attempt, as the production grace does once it runs
		// out: each schedule records its pull failure, Held at its bound of
		// one, and each plan lets the failed Instance go in place of the
		// serving one.
		configureLifecycleConfig(gangUnpullableScaleDownGraceEndsLifecycleJSON)

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				b := findRetryBlock(retryBlocks(g, ns.Name, isvcName, component), badRev[component])
				g.Expect(b).NotTo(BeNil(), "%s: the grace must record the attempt it ended on the retry schedule for %s", component, badRev[component])
				g.Expect(b.State).To(Equal(v1beta1.RetryBlockHeld), "%s: one attempt is the bound; the attempt the grace ended fills it", component)
				g.Expect(b.AttemptsStarted).To(Equal(int32(1)))
				g.Expect(b.Reason).To(BeElementOf("ImagePullBackOff", "ErrImagePull"))
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				ir := freshInferenceReplica(g, ns.Name, isvcName, component)
				rows := decodedInstanceStatuses(g, ir)
				g.Expect(rows).To(HaveLen(1), "%s: the scale leaves the one Instance that serves", component)
				g.Expect(rows[0].Index).To(Equal(int32(1)), "%s: the Instance the roll never reached is the survivor", component)
				g.Expect(rows[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
				g.Expect(rows[0].Operation).To(BeNil(), "%s: a held revision leaves no attempt open on the survivor", component)
				g.Expect(rows[0].RunningRevision).To(Equal(v1Rev[component]), "%s: the survivor must still record the sound revision", component)
				g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "%s: status.rolloutHold must surface the Held denial", component)
				g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateHeld))
				g.Expect(ir.Status.RolloutHold.Target).To(Equal(badRev[component]))
				pods := componentPods(g, component)
				g.Expect(pods).To(HaveLen(1), "%s: one Instance left", component)
				g.Expect(onUnpullableImage(pods[0])).To(BeFalse(), "%s: no unpullable-image pod may remain: %s", component, pods[0].Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("opens no further attempt on either survivor while Held", func() {
		Consistently(func(g Gomega) {
			healthyUntouched(g)
			for _, component := range components {
				for _, pod := range componentPods(g, component) {
					g.Expect(onUnpullableImage(pod)).To(BeFalse(), "%s: no pod may be created on the unpullable image after the scale: %s", component, pod.Name)
				}
				for _, row := range instanceStatuses(g, ns.Name, isvcName, component) {
					g.Expect(row.Operation).To(BeNil(), "%s: no attempt may reopen on instance %d while the revision is Held", component, row.Index)
				}
			}
		}, afterScaleWindow, kindPollInterval).Should(Succeed())
	})
})

// The SurgeThenDrain shape of the gang episode: two leader-plus-worker
// gangs under maxSurge=1 and maxUnavailable=0, pushed onto the unpullable
// image. The roll claims a third index for the first gang's replacement,
// whose pods park in ImagePullBackOff; the stuck-pod grace ends the
// attempt: the engine holds the gang's row Failed with its surge operation
// kept, and since the gang's own pods still serve the status reads the row
// Ready with the failed attempt on it, beside the replacement's marker,
// which reads Failed. The replacement's pods are held Terminating by a
// test finalizer, so the gang abandon cannot finish before the scale
// lands. The scale to one keeps the
// Ready gang the roll never reached and retires the failed pair, source
// and marker, through the scale-down wave: the wave records the attempt
// on the ladder, Held at its bound of one, the survivor keeps the very
// pods it serves through, no further pod is made on the unpullable
// revision, and the status says why the push has not landed.
//
// Cells: instance/Failed/spec.replicasDown/before, instance/Update/GangSurgeTargetCleanup/spec.replicasDown/before

// gangSurgeUnpullableScaleDownLifecycleJSON bounds the ladder at one
// attempt and ends the attempt within the suite budget: the stuck-pod
// grace is what ends the attempt on the source, held Failed by the engine
// with its surge kept, for the scale to find.
const gangSurgeUnpullableScaleDownLifecycleJSON = `{"updateRetry":{"maxAttempts":1,"initialDelay":"5s","maxDelay":"20s","multiplier":2.0},"stuckPodGracePeriod":"10s"}`

var _ = ginkgo.Describe("behavior - a scale-down on a gang whose surge push failed retires the failed pair and keeps the healthy gang (KIND)", ginkgo.Ordered, func() {
	const (
		isvcName        = "gang-surge-unpullable-scale"
		goodImage       = "fake-serving:v1"
		fixedImage      = "fake-serving:v2"
		unpullableImage = "ghcr.io/ome-projects/this-image-does-not-exist:v0"
		// stuckIndex is the gang the roll reaches first, whose replacement
		// fails; healthyIndex is the gang the roll never reaches.
		stuckIndex   = int32(0)
		healthyIndex = int32(1)
		// afterScaleWindow is how long the survivor is watched after the
		// scale has settled: several times the ladder's delays, so an
		// attempt reopened on it would surface as an Updating row or a
		// pod on the unpullable image.
		afterScaleWindow = 30 * time.Second
	)

	var (
		ns *corev1.Namespace

		v1Rev  string
		badRev string
		// healthyUIDs is the pod name -> UID set of the healthy gang at
		// Ready; it must survive the whole episode untouched.
		healthyUIDs map[string]types.UID
		// surgeIndex is the index the roll claimed for the replacement
		// gang; heldPods are its pods, which carry the hold finalizer
		// until the spec releases them.
		surgeIndex int32
		heldPods   []string
	)

	// releaseHeldPods drops the hold finalizer from every replacement pod
	// that still carries it, so the cluster can finish what the spec held.
	releaseHeldPods := func() {
		Eventually(func(g Gomega) {
			for _, name := range heldPods {
				pod := &corev1.Pod{}
				err := k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: ns.Name, Name: name}, pod)
				if apierrors.IsNotFound(err) {
					continue
				}
				g.Expect(err).NotTo(HaveOccurred())
				if controllerutil.RemoveFinalizer(pod, holdTerminationFinalizer) {
					g.Expect(k8sClient.Update(suiteCtx, pod)).To(Succeed())
				}
			}
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())
	}

	ginkgo.BeforeAll(func() {
		var err error
		ns, err = util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "gang-surge-unpullable-scale-")
		Expect(err).NotTo(HaveOccurred())
		ginkgo.DeferCleanup(func() {
			Expect(util.DeleteNamespace(suiteCtx, k8sClient, ns.Name)).To(Succeed())
		})
		configureLifecycleConfig(gangSurgeUnpullableScaleDownLifecycleJSON)

		maxSurge, maxUnavailable := intstr.FromInt(1), intstr.FromInt(0)
		fix := newCoordFixture(ns.Name, WithISVCName(isvcName),
			WithoutDecoder(),
			WithEngineReplicas(2),
			WithEngineWorkerSize(1),
			WithEngineImage(goodImage),
			WithEngineUpdateStrategy(v1beta1.UpdateStrategySurgeThenDrain))
		fix.ISVC.Spec.Engine.Lifecycle = &v1beta1.LifecycleSpec{
			UpdateStrategy: &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
			},
		}
		applyFixture(Default, fix)
		deferFixtureCleanup(fix)
		// Released ahead of the fixture and namespace cleanup, so a spec
		// that stops early leaves no pod the namespace cannot shed.
		ginkgo.DeferCleanup(releaseHeldPods)

		healthyUIDs = map[string]types.UID{}
	})

	onUnpullableImage := func(pod *corev1.Pod) bool {
		return pod.Spec.Containers[0].Image == unpullableImage
	}

	// enginePods returns the engine pods, the terminating ones included
	// when withTerminating is set.
	enginePods := func(g Gomega, withTerminating bool) []*corev1.Pod {
		var out []*corev1.Pod
		for _, pod := range listOMENativePods(g, ns.Name, isvcName) {
			if pod.DeletionTimestamp == nil || withTerminating {
				out = append(out, &pod)
			}
		}
		return out
	}

	podInstance := func(pod *corev1.Pod) string {
		return pod.Labels[query.LabelInstanceIdx]
	}

	pullFailureShown := func(pod *corev1.Pod) bool {
		for _, cs := range pod.Status.ContainerStatuses {
			if cs.State.Waiting != nil && (cs.State.Waiting.Reason == "ImagePullBackOff" || cs.State.Waiting.Reason == "ErrImagePull") {
				return true
			}
		}
		return false
	}

	rowAt := func(g Gomega, index int32) *v1beta1.OMENativeInstanceStatus {
		for _, row := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
			if row.Index == index {
				r := row
				return &r
			}
		}
		return nil
	}

	// healthyUntouched enforces the standing invariant on every poll that
	// threads it: the healthy gang keeps its pods, stays in rotation, and
	// its row stays Ready with nothing in flight.
	healthyUntouched := func(g Gomega) {
		pods := enginePods(g, true)
		for podName, uid := range healthyUIDs {
			var live *corev1.Pod
			for _, pod := range pods {
				if pod.Name == podName {
					live = pod
					break
				}
			}
			g.Expect(live).NotTo(BeNil(), "healthy gang pod %s must survive the scale on the failed pair", podName)
			g.Expect(live.UID).To(Equal(uid), "healthy gang pod %s must keep its UID", podName)
			g.Expect(live.DeletionTimestamp).To(BeNil(), "healthy gang pod %s must not be deleted", podName)
			g.Expect(podreadiness.IsServing(live)).To(BeTrue(), "healthy gang pod %s must stay in rotation", podName)
		}
		if len(healthyUIDs) > 0 {
			row := rowAt(g, healthyIndex)
			g.Expect(row).NotTo(BeNil(), "the healthy gang's row must stay")
			g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the healthy gang's row must stay Ready")
			g.Expect(row.Operation).To(BeNil(), "nothing may open on the healthy gang")
		}
	}

	ginkgo.It("converges both gangs on v1", func() {
		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.CurrentRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision))
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(2))
			for _, row := range rows {
				g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			}
			v1Rev = ir.Status.CurrentRevision
			pods := enginePods(g, false)
			g.Expect(pods).To(HaveLen(4), "two gangs of a leader and a worker")
			healthyUIDs = map[string]types.UID{}
			for _, pod := range pods {
				g.Expect(podreadiness.IsServing(pod)).To(BeTrue())
				if podInstance(pod) == "1" {
					healthyUIDs[pod.Name] = pod.UID
				}
			}
			g.Expect(healthyUIDs).To(HaveLen(2))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("pushes an image the cluster cannot pull and holds the replacement gang's pods", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.Leader.PodSpec.Containers[0].Image = unpullableImage
			cur.Spec.Engine.Worker.PodSpec.Containers[0].Image = unpullableImage
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(v1Rev))
			badRev = ir.Status.UpdateRevision
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The surge opens: the first gang's row names the index claimed
		// for its replacement, and the replacement's pods exist on the
		// unpullable image. Each gets the hold finalizer as soon as it is
		// seen, well inside the stuck-pod grace, so the abandon that
		// follows the escalation cannot clear them.
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			source := rowAt(g, stuckIndex)
			g.Expect(source).NotTo(BeNil())
			g.Expect(source.Operation).NotTo(BeNil(), "the roll must open the surge on the first gang")
			g.Expect(source.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
			g.Expect(source.Operation.TargetRevision).To(Equal(badRev))
			g.Expect(source.Operation.SurgeIndex).NotTo(BeNil(), "a gang surge names the index it claimed for the replacement")
			surgeIndex = *source.Operation.SurgeIndex
			g.Expect(surgeIndex).NotTo(BeElementOf(stuckIndex, healthyIndex))
			held := 0
			for _, pod := range enginePods(g, true) {
				if podInstance(pod) != strconv.Itoa(int(surgeIndex)) || !onUnpullableImage(pod) {
					continue
				}
				if !controllerutil.ContainsFinalizer(pod, holdTerminationFinalizer) {
					controllerutil.AddFinalizer(pod, holdTerminationFinalizer)
					g.Expect(k8sClient.Update(suiteCtx, pod)).To(Succeed())
					heldPods = append(heldPods, pod.Name)
				}
				held++
			}
			g.Expect(held).To(Equal(2), "the replacement is a gang of a leader and a worker, both held")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("fails the attempt and leaves the source serving, read Ready with its failed attempt, beside its marker", func() {
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			source := rowAt(g, stuckIndex)
			g.Expect(source).NotTo(BeNil())
			// The engine holds the source Failed with the attempt kept; the
			// status reads it Ready because the gang's own pods serve.
			g.Expect(source.LastFailure).NotTo(BeNil(), "the stuck-pod grace must end the attempt on the source's row and record it")
			g.Expect(source.LastFailure.Reason).To(BeElementOf("ImagePullBackOff", "ErrImagePull"), "the record names the pull failure")
			g.Expect(source.LastFailure.PodName).To(BeElementOf(heldPods), "the record names a pod of the replacement, not one of the source's")
			g.Expect(source.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the source serves through its own gang, so the status reads it Ready with the failed attempt kept")
			g.Expect(source.Operation).NotTo(BeNil(), "a failed gang surge keeps its operation for the retirement")
			g.Expect(source.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
			g.Expect(source.Operation.Step).To(Equal("Surge"), "the attempt stays at its surge step until the replacement is gone")
			g.Expect(source.Operation.TargetRevision).To(Equal(badRev))
			g.Expect(source.Operation.SurgeIndex).NotTo(BeNil())
			g.Expect(*source.Operation.SurgeIndex).To(Equal(surgeIndex))
			g.Expect(source.RunningRevision).To(Equal(v1Rev), "the source still records the revision it serves")
			g.Expect(source.TargetRevision).To(Equal(badRev), "the revision the failed attempt was for stays on the row")
			marker := rowAt(g, surgeIndex)
			g.Expect(marker).NotTo(BeNil(), "the replacement's marker must still be present")
			g.Expect(marker.Phase).To(Equal(v1beta1.OMENativeInstanceFailed), "the replacement's own row reads Failed: its pods are the ones parked in the pull failure")
			g.Expect(marker.Operation).NotTo(BeNil())
			g.Expect(marker.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate))
			serving := 0
			parked := 0
			for _, pod := range enginePods(g, true) {
				switch podInstance(pod) {
				case strconv.Itoa(int(stuckIndex)):
					if !onUnpullableImage(pod) && podreadiness.IsServing(pod) && pod.DeletionTimestamp == nil {
						serving++
					}
				case strconv.Itoa(int(surgeIndex)):
					if onUnpullableImage(pod) && pullFailureShown(pod) {
						parked++
					}
				}
			}
			g.Expect(serving).To(Equal(2), "the failed source serves through its own gang while its replacement is parked")
			g.Expect(parked).To(Equal(2), "the replacement's pods are parked in the pull failure the ladder records")
			g.Expect(findRetryBlock(retryBlocks(g, ns.Name, isvcName, v1beta1.EngineComponent), badRev)).To(BeNil(),
				"the abandon cannot finish while the replacement's pods are held; the scale is what ends the attempt")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("scales to one and the wave claims the failed pair, not the healthy gang", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			one := 1
			cur.Spec.Engine.MinReplicas = &one
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindShortTimeout).WithPolling(kindPollInterval).Should(Succeed())

		// The pair is the scale's: one of its rows is in a delete wave, the
		// other is in the wave or waits for it as it was, and the source is
		// neither reset nor re-rolled; the healthy gang is left alone.
		Eventually(func(g Gomega) {
			healthyUntouched(g)
			deleting := 0
			for _, index := range []int32{stuckIndex, surgeIndex} {
				row := rowAt(g, index)
				if row == nil {
					deleting++
					continue
				}
				if row.Phase == v1beta1.OMENativeInstanceDeleting {
					g.Expect(row.Operation).NotTo(BeNil())
					g.Expect(row.Operation.Type).To(Equal(v1beta1.InstanceOperationDelete))
					deleting++
					continue
				}
				if index == stuckIndex {
					// Waiting for the wave, the source still serves through its
					// own gang and keeps the failed attempt: the status reads it
					// Ready, the engine holds it Failed, and nothing reset it.
					g.Expect(row.Phase).To(Equal(v1beta1.OMENativeInstanceReady), "the source is the scale's to retire, not the roll's to reset")
					g.Expect(row.RunningRevision).To(Equal(v1Rev), "a source waiting for the wave still records the revision it serves")
					g.Expect(row.TargetRevision).To(Equal(badRev), "a source waiting for the wave keeps the revision its failed attempt was for")
				} else {
					g.Expect(row.Phase).NotTo(Equal(v1beta1.OMENativeInstanceReady), "the marker never promotes")
				}
				g.Expect(row.Operation).NotTo(BeNil())
				g.Expect(row.Operation.Type).To(Equal(v1beta1.InstanceOperationUpdate), "a row waiting for the wave keeps the operation it had")
			}
			g.Expect(deleting).To(BeNumerically(">=", 1), "the scale-down wave must claim the failed pair")
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("releases the replacement's pods and the attempt ends on the ladder with the pair", func() {
		releaseHeldPods()

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			b := findRetryBlock(retryBlocks(g, ns.Name, isvcName, v1beta1.EngineComponent), badRev)
			g.Expect(b).NotTo(BeNil(), "the wave must record the attempt it ended on the ladder for %s", badRev)
			g.Expect(b.State).To(Equal(v1beta1.RetryBlockHeld), "one attempt is the bound; the attempt the scale ended fills it")
			g.Expect(b.AttemptsStarted).To(Equal(int32(1)))
			g.Expect(b.NextRetryAt).To(BeNil(), "Held has no time bound")
			g.Expect(b.Reason).To(BeElementOf("ImagePullBackOff", "ErrImagePull"))
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			healthyUntouched(g)
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(1), "the scale leaves the one gang that serves")
			g.Expect(rows[0].Index).To(Equal(healthyIndex), "the gang the roll never reached is the survivor")
			g.Expect(rows[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(rows[0].Operation).To(BeNil(), "a held revision leaves no attempt open on the survivor")
			g.Expect(rows[0].RunningRevision).To(Equal(v1Rev), "the survivor must still record the sound revision")
			g.Expect(ir.Status.RolloutHold).NotTo(BeNil(), "status.rolloutHold must surface the Held denial")
			g.Expect(ir.Status.RolloutHold.Gate).To(Equal(v1beta1.RolloutHoldGateHeld))
			g.Expect(ir.Status.RolloutHold.Target).To(Equal(badRev))
			pods := enginePods(g, true)
			g.Expect(pods).To(HaveLen(2), "one gang of a leader and a worker")
			for _, pod := range pods {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no unpullable-image pod may remain: %s", pod.Name)
				_, healthy := healthyUIDs[pod.Name]
				g.Expect(healthy).To(BeTrue(), "the pods left are the healthy gang's: %s", pod.Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})

	ginkgo.It("opens no further attempt on the survivor while Held", func() {
		Consistently(func(g Gomega) {
			healthyUntouched(g)
			for _, pod := range enginePods(g, true) {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no pod may be created on the unpullable image after the scale: %s", pod.Name)
			}
			for _, row := range instanceStatuses(g, ns.Name, isvcName, v1beta1.EngineComponent) {
				g.Expect(row.Operation).To(BeNil(), "no attempt may reopen on instance %d while the revision is Held", row.Index)
			}
		}, afterScaleWindow, kindPollInterval).Should(Succeed())
	})

	ginkgo.It("converges the survivor on a corrected revision", func() {
		Eventually(func(g Gomega) {
			cur := freshISVC(g, ns.Name, isvcName)
			cur.Spec.Engine.Leader.PodSpec.Containers[0].Image = fixedImage
			cur.Spec.Engine.Worker.PodSpec.Containers[0].Image = fixedImage
			g.Expect(k8sClient.Update(suiteCtx, cur)).To(Succeed())
		}).WithTimeout(kindMediumTimeout).WithPolling(kindPollInterval).Should(Succeed())

		Eventually(func(g Gomega) {
			ir := freshInferenceReplica(g, ns.Name, isvcName, v1beta1.EngineComponent)
			g.Expect(ir.Status.UpdateRevision).NotTo(BeEmpty())
			g.Expect(ir.Status.UpdateRevision).NotTo(Equal(badRev), "the corrected spec must produce a new revision")
			g.Expect(ir.Status.CurrentRevision).To(Equal(ir.Status.UpdateRevision), "the engine must converge on the corrected revision")
			rows := decodedInstanceStatuses(g, ir)
			g.Expect(rows).To(HaveLen(1))
			g.Expect(rows[0].Phase).To(Equal(v1beta1.OMENativeInstanceReady))
			g.Expect(rows[0].RunningRevision).To(Equal(ir.Status.UpdateRevision))
			g.Expect(ir.Status.RolloutHold).To(BeNil(), "status.rolloutHold must clear once the rollout converges")
			pods := enginePods(g, false)
			g.Expect(pods).To(HaveLen(2), "one gang of a leader and a worker on the corrected revision")
			for _, pod := range pods {
				g.Expect(onUnpullableImage(pod)).To(BeFalse(), "no unpullable-image pod may remain: %s", pod.Name)
				g.Expect(podreadiness.IsServing(pod)).To(BeTrue(), "every member of the gang must serve: %s", pod.Name)
			}
		}).WithTimeout(kindLongTimeout).WithPolling(kindPollInterval).Should(Succeed())
	})
})
