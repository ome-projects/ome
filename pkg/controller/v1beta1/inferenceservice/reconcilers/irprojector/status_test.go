package irprojector

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/obsmetrics"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// engineDirectModes is the per-Component mode map for tests whose
// engine flows through the legacy direct path (Raw / MultiNode /
// missing). Drives the "skip aggregation" branch.
var engineDirectModes = map[v1beta1.ComponentType]constants.DeploymentModeType{
	v1beta1.EngineComponent: constants.RawDeployment,
}

// TestAggregateIRStatus_NonOMENativeMode_NoOp pins the gate: when a
// Component's resolved deployment mode is NOT OMENative, the
// aggregator skips it entirely. The status subtree must NOT be
// populated from any IR (which may not even exist).
func TestAggregateIRStatus_NonOMENativeMode_NoOp(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	// Pre-populate the ISVC status with a sentinel so we can detect
	// any accidental overwrite.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 99},
		},
	}
	c := fakeclient.New(t, fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}), fakeclient.WithObjects(isvc))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineDirectModes)).To(gomega.Succeed())

	// The pre-populated sentinel must survive — we didn't touch the status.
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(gomega.BeNil())
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle.Replicas).To(gomega.Equal(int32(99)),
		"direct-path status sentinel must NOT be overwritten when the resolved mode is not OMENative")
}

// TestAggregateIRStatus_OMENative_NoIR_NoErr pins the first-reconcile
// race: engine resolves to OMENative but the IR hasn't been created
// yet (the projector's CreateOrUpdate landed but the cache hasn't
// observed it yet). AggregateIRStatus must NOT error — the next
// reconcile will pick up the IR.
func TestAggregateIRStatus_OMENative_NoIR_NoErr(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	c := fakeclient.New(t, fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}), fakeclient.WithObjects(isvc))

	err := AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)
	g.Expect(err).NotTo(gomega.HaveOccurred(),
		"missing IR on first reconcile after OMENative dispatch must be a clean no-op")
}

// TestAggregateIRStatus_OMENative_CopiesStatusFromIR pins the happy
// path: engine resolves to OMENative, IR exists with realistic
// Status. The aggregator must write a 1:1 copy of IR.Status into
// ISVC.Status.Components[engine].Lifecycle.
func TestAggregateIRStatus_OMENative_CopiesStatusFromIR(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	// The ISVC generation is set apart from the IR's generation and
	// status.observedGeneration (both 1) so the ObservedGeneration
	// assertion below can only pass via the parent-generation stamp.
	isvc.Generation = 5
	ir := liveIR("llama", "prod", 3)
	ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "5"
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())

	// Read the post-write ISVC from the apiserver — the aggregator
	// writes via Status().Update so we can't rely on the in-memory
	// snapshot alone.
	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	om := got.Status.Components[v1beta1.EngineComponent].Lifecycle
	g.Expect(om).NotTo(gomega.BeNil(),
		"OMENative subtree must be populated for IR-managed Component")
	g.Expect(om.ObservedGeneration).To(gomega.Equal(isvc.Generation),
		"ObservedGeneration must report the parent ISVC generation the reconciled IR was projected from")
	g.Expect(om.Replicas).To(gomega.Equal(int32(3)),
		"Replicas counter must mirror IR.Status.Replicas")
	g.Expect(om.ReadyReplicas).To(gomega.Equal(int32(3)))
	g.Expect(om.ServingReplicas).To(gomega.Equal(int32(3)))
	g.Expect(om.AvailableReplicas).To(gomega.Equal(int32(3)))
	g.Expect(om.UpdatedReplicas).To(gomega.Equal(int32(3)))
	g.Expect(om.UpdatedReadyReplicas).To(gomega.Equal(int32(3)))
	g.Expect(om.CurrentRevision).To(gomega.Equal("llama-engine-abc123"))
	g.Expect(om.UpdateRevision).To(gomega.Equal("llama-engine-abc123"))
	g.Expect(om.LabelSelector).To(gomega.ContainSubstring("component=engine"))
	g.Expect(om.CollisionCount).NotTo(gomega.BeNil())
	g.Expect(*om.CollisionCount).To(gomega.Equal(int32(0)))
	// Per-Instance detail is not projected onto the ISVC summary: consumers
	// read the rows off the replica through DecodedComponentIRFor.
	g.Expect(om.Conditions).To(gomega.HaveLen(1))
	g.Expect(om.Conditions[0].Type).To(gomega.Equal("Available"))

	// Aggregator must also mirror onto the in-memory ISVC so
	// downstream code (e.g. the outer updateStatus equality
	// short-circuit) observes the post-write state.
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(gomega.BeNil())
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle.Replicas).To(gomega.Equal(int32(3)))
}

// TestAggregateIRStatus_OMENative_OnlyTouchesOMENativeComponents pins
// the per-Component isolation: when engine resolves to OMENative but
// decoder resolves to Raw/MultiNode, the aggregator must NOT touch
// the decoder OMENative subtree (the omenative direct path is the
// sole writer for non-OMENative-mode Components — defensive
// preservation in case downstream code reuses the OMENative subtree
// shape).
func TestAggregateIRStatus_OMENative_OnlyTouchesOMENativeComponents(t *testing.T) {
	g := gomega.NewWithT(t)
	min := 1
	isvc := baselineISVC("llama", "prod")
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &min},
	}
	// Decoder's resolved mode is intentionally NOT OMENative.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.DecoderComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{Replicas: 42}, // pre-existing sentinel value
		},
	}
	ir := liveIR("llama", "prod", 2)

	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	componentModes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.DecoderComponent: constants.RawDeployment,
	}
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, componentModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	// Engine: mirrored from IR.
	g.Expect(got.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(gomega.BeNil())
	g.Expect(got.Status.Components[v1beta1.EngineComponent].Lifecycle.Replicas).To(gomega.Equal(int32(2)))

	// Decoder: untouched — sentinel survives.
	g.Expect(got.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(gomega.BeNil(),
		"decoder OMENative subtree must NOT be cleared by the IR-managed engine path")
	g.Expect(got.Status.Components[v1beta1.DecoderComponent].Lifecycle.Replicas).To(gomega.Equal(int32(42)),
		"decoder direct-path sentinel must survive the IR-managed engine aggregation")
}

// TestAggregateIRStatus_NilClient_Rejected pins the validation
// guard: nil client at the aggregator means the dispatch site
// dropped r.Client.
func TestAggregateIRStatus_NilClient_Rejected(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	err := AggregateIRStatus(context.Background(), nil, nil, isvc, engineOMENativeModes)
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(err.Error()).To(gomega.ContainSubstring("nil client"))
}

// TestAggregateIRStatus_NilISVC_Rejected pins the validation
// guard: nil ISVC at the aggregator means the dispatch site
// dropped the reconcile target.
func TestAggregateIRStatus_NilISVC_Rejected(t *testing.T) {
	g := gomega.NewWithT(t)
	c := fakeclient.New(t)
	err := AggregateIRStatus(context.Background(), c, c, nil, engineOMENativeModes)
	g.Expect(err).To(gomega.HaveOccurred())
	g.Expect(err.Error()).To(gomega.ContainSubstring("nil ISVC"))
}

// TestAggregateIRStatus_OMENative_PreservesNonOMENativeFields pins
// the field-isolation contract: the aggregator only touches
// ISVC.Status.Components[<comp>].Lifecycle — other fields on the
// ComponentStatusSpec (URL, RestURL, Address, RolloutPhase) must
// survive.
func TestAggregateIRStatus_OMENative_PreservesNonOMENativeFields(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			// Pre-existing non-OMENative fields the outer reconciler
			// owns. The aggregator must not clear them.
			LatestReadyRevision: "rev-1",
		},
	}
	ir := liveIR("llama", "prod", 1)
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	cs := got.Status.Components[v1beta1.EngineComponent]
	g.Expect(cs.LatestReadyRevision).To(gomega.Equal("rev-1"),
		"non-OMENative ComponentStatusSpec fields must survive aggregation")
	g.Expect(cs.Lifecycle).NotTo(gomega.BeNil())
	g.Expect(cs.Lifecycle.Replicas).To(gomega.Equal(int32(1)))
}

// TestAggregateIRStatus_EmitsEngineReadyCondition pins that the
// IR-managed path emits the top-level EngineReady condition derived
// from the OMENative counters, mirroring what the direct path does
// (omenative/status_aggregate.go). Without it, the aggregate Ready
// rollup stays Unknown forever even though the subtree counters are
// correct: a single-engine ISVC in OMENative mode with every subtree
// field populated (replicas=1, updatedReplicas=1,
// InstanceStatuses[0].Phase=Ready) and IngressReady=True would carry only
// IngressReady + Ready=Unknown in ISVC.Status.Conditions, and the
// top-level Ready aggregator would never flip.
func TestAggregateIRStatus_EmitsEngineReadyCondition(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	// liveIR with replicas=1, all-ready counters — the shape described above.
	ir := liveIR("llama", "prod", 1)
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	// Existing subtree assertion: the OMENative subtree must still be
	// populated (regression guard against accidentally moving the
	// subtree write out of the closure).
	om := got.Status.Components[v1beta1.EngineComponent].Lifecycle
	g.Expect(om).NotTo(gomega.BeNil(), "OMENative subtree must be populated")
	g.Expect(om.Replicas).To(gomega.Equal(int32(1)))
	g.Expect(om.ReadyReplicas).To(gomega.Equal(int32(1)))

	// The EngineReady top-level condition must be emitted with Status=True.
	cond := got.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(cond).NotTo(gomega.BeNil(),
		"EngineReady condition must be emitted alongside the OMENative subtree")
	g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionTrue),
		"EngineReady must be True when ReadyReplicas == Replicas > 0")
	g.Expect(cond.Reason).To(gomega.Equal("Ready"))

	// Mirror onto the in-memory ISVC: the outer reconciler's updateStatus
	// flush re-copies p.ISVC.Status onto a fresh re-read of the cluster,
	// so without the mirror the value we just committed gets clobbered
	// on the next pass.
	inMemCond := isvc.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(inMemCond).NotTo(gomega.BeNil(),
		"EngineReady must be mirrored onto the in-memory ISVC for the outer reconciler to observe")
	g.Expect(inMemCond.Status).To(gomega.Equal(corev1.ConditionTrue))
}

// TestAggregateIRStatus_EmitsEngineReadyConditionFalse pins the
// not-serving branch: when the IR reports Replicas=1 with 0 serving (pod not
// yet Ready) and no disruption budget, EngineReady must be emitted with
// Status=False / Reason=InsufficientAvailable (serving below the strict floor).
func TestAggregateIRStatus_EmitsEngineReadyConditionFalse(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	ir := liveIR("llama", "prod", 1)
	// Pull the IR down to 0 serving — pod not yet Ready.
	ir.Status.ReadyReplicas = 0
	ir.Status.ServingReplicas = 0
	ir.Status.AvailableReplicas = 0
	// Also down the per-Instance Phase so callers reading
	// InstanceStatuses see the partial-ready state.
	ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceCreating
	ir.Status.InstanceStatuses[0].ReadyPodCount = 0
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	cond := got.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(cond).NotTo(gomega.BeNil(),
		"EngineReady must be emitted even when not all replicas are Ready")
	g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionFalse),
		"EngineReady must be False when serving is below the availability floor")
	g.Expect(cond.Reason).To(gomega.Equal("InsufficientAvailable"))
}

func TestAggregateIRStatus_PDBPolicyDoesNotRelaxEngineReady(t *testing.T) {
	tests := []struct {
		name  string
		apply func(*v1beta1.ComponentExtensionSpec)
	}{
		{
			name: "minAvailable",
			apply: func(ext *v1beta1.ComponentExtensionSpec) {
				value := intstr.FromInt(1)
				ext.MinAvailable = &value
			},
		},
		{
			name: "maxUnavailable",
			apply: func(ext *v1beta1.ComponentExtensionSpec) {
				value := intstr.FromString("100%")
				ext.MaxUnavailable = &value
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			isvc := baselineISVC("llama", "prod")
			isvc.Spec.Engine.Lifecycle = nil
			tt.apply(&isvc.Spec.Engine.ComponentExtensionSpec)

			desired := int32(10)
			ir := liveIR("llama", "prod", desired)
			ir.Spec.Replicas = &desired
			ir.Spec.Lifecycle = nil
			ir.Status.ReadyReplicas = 9
			ir.Status.ServingReplicas = 9

			c := fakeclient.New(t,
				fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
				fakeclient.WithObjects(isvc, ir))

			g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
			got := &v1beta1.InferenceService{}
			g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(isvc), got)).To(gomega.Succeed())
			cond := got.Status.GetCondition(v1beta1.EngineReady)
			g.Expect(cond).NotTo(gomega.BeNil())
			g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionFalse))
			g.Expect(cond.Reason).To(gomega.Equal("InsufficientAvailable"))
		})
	}
}

func TestAggregateIRStatus_UsesCommittedIRLifecycleBudget(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	strictPDB := intstr.FromInt(10)
	isvc.Spec.Engine.MinAvailable = &strictPDB

	desired := int32(10)
	maximum := intstr.FromInt(2)
	ir := liveIR("llama", "prod", desired)
	ir.Spec.Replicas = &desired
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &maximum},
		},
	}
	ir.Status.ReadyReplicas = 8
	ir.Status.ServingReplicas = 8

	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(isvc), got)).To(gomega.Succeed())
	cond := got.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal("MinimumAvailable"))
}

func TestAggregateIRStatus_UsesProjectedMergedLifecycleBudget(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	isvc.Spec.Engine.Lifecycle = nil

	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc))

	desired := 10
	maximum := intstr.FromString("25%")
	// Component reconcilers pass the merged ISVC/runtime extension to the
	// projector, so this lifecycle need not be present on the parent ISVC.
	mergedExt := isvc.Spec.Engine.ComponentExtensionSpec
	mergedExt.MinReplicas = &desired
	mergedExt.Lifecycle = &v1beta1.LifecycleSpec{
		UpdateStrategy: &v1beta1.UpdateStrategy{
			RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &maximum},
		},
	}
	params := minimalParams(t, isvc, c)
	params.ComponentExt = &mergedExt
	ir, err := EnsureInferenceReplica(context.Background(), params)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(ir.Spec.Lifecycle).NotTo(gomega.BeNil())

	ir.Status = liveIR("llama", "prod", int32(desired)).Status
	ir.Status.ReadyReplicas = 9
	ir.Status.ServingReplicas = 9
	g.Expect(c.Status().Update(context.Background(), ir)).To(gomega.Succeed())

	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(isvc), got)).To(gomega.Succeed())
	cond := got.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(cond).NotTo(gomega.BeNil())
	g.Expect(cond.Status).To(gomega.Equal(corev1.ConditionTrue))
	g.Expect(cond.Reason).To(gomega.Equal("MinimumAvailable"))
}

// TestAggregateIRStatus_MultiComponent_EmitsBothConditions pins the
// per-Component independence: with engine + decoder both in OMENative
// mode and both IRs reporting all-ready, both EngineReady and
// DecoderReady conditions must flip True. The aggregator runs once per
// Component; each one independently emits its own condition.
func TestAggregateIRStatus_MultiComponent_EmitsBothConditions(t *testing.T) {
	g := gomega.NewWithT(t)
	min := 1
	isvc := baselineISVC("llama", "prod")
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &min},
	}

	engineIR := liveIR("llama", "prod", 1)
	// Build the decoder IR by hand — liveIR hard-codes the engine name
	// + EngineComponent label; for decoder we need <isvc>-decoder.
	cc := int32(0)
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-decoder",
			Namespace: "prod",
			Annotations: map[string]string{
				constants.InferenceReplicaControllerWriteAnnotationKey: constants.InferenceReplicaControllerWriteAnnotationVal,
			},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: "llama"},
			Component: v1beta1.DecoderComponent,
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   1,
			Replicas:             2,
			ReadyReplicas:        2,
			ServingReplicas:      2,
			AvailableReplicas:    2,
			UpdatedReplicas:      2,
			UpdatedReadyReplicas: 2,
			CurrentRevision:      "llama-decoder-def456",
			UpdateRevision:       "llama-decoder-def456",
			CollisionCount:       &cc,
			LabelSelector:        "ome.io/inferenceservice=llama,component=decoder,ome.io/managed-by=OMENative",
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1},
				{Index: 1, Incarnation: 1, Phase: v1beta1.OMENativeInstanceReady, PodCount: 1, ReadyPodCount: 1},
			},
		},
	}

	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, engineIR, decoderIR))

	componentModes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.DecoderComponent: constants.OMENative,
	}
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, componentModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())

	// Engine subtree + condition.
	g.Expect(got.Status.Components[v1beta1.EngineComponent].Lifecycle).NotTo(gomega.BeNil())
	g.Expect(got.Status.Components[v1beta1.EngineComponent].Lifecycle.Replicas).To(gomega.Equal(int32(1)))
	engineCond := got.Status.GetCondition(v1beta1.EngineReady)
	g.Expect(engineCond).NotTo(gomega.BeNil(), "EngineReady must be emitted")
	g.Expect(engineCond.Status).To(gomega.Equal(corev1.ConditionTrue))

	// Decoder subtree + condition.
	g.Expect(got.Status.Components[v1beta1.DecoderComponent].Lifecycle).NotTo(gomega.BeNil())
	g.Expect(got.Status.Components[v1beta1.DecoderComponent].Lifecycle.Replicas).To(gomega.Equal(int32(2)))
	decoderCond := got.Status.GetCondition(v1beta1.DecoderReady)
	g.Expect(decoderCond).NotTo(gomega.BeNil(), "DecoderReady must be emitted")
	g.Expect(decoderCond.Status).To(gomega.Equal(corev1.ConditionTrue))
}

// TestAggregateIRStatus_NoWriteWhenUnchanged pins the no-op
// short-circuit: a second AggregateIRStatus pass over an unchanged IR
// must perform ZERO ISVC Status().Update writes. Each ISVC status write
// re-triggers the ISVC reconciler, so the prior unconditional write
// amplified idle reconciles into a write storm at scale.
//
// Verified via ResourceVersion: the fake client bumps RV on every
// Status().Update. The first pass mutates the ISVC subtree + EngineReady
// condition (RV bumps); the second pass over the same IR must recompute
// an identical status and skip the write (RV unchanged). The knative
// SetCondition LastTransitionTime-preserving semantics are what make the
// second-pass status DeepEqual the first.
func TestAggregateIRStatus_NoWriteWhenUnchanged(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	ir := liveIR("llama", "prod", 1)
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))
	key := types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}

	// First pass: status changes (subtree + EngineReady condition) → write.
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	afterFirst := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), key, afterFirst)).To(gomega.Succeed())
	rvAfterFirst := afterFirst.ResourceVersion

	// Second pass over the same IR: recomputed status equals live status →
	// the DeepEqual guard must skip Status().Update (ResourceVersion stable).
	// Use a fresh in-memory ISVC snapshot so the in-memory mirror from the
	// first pass doesn't shortcut the recompute.
	g.Expect(AggregateIRStatus(context.Background(), c, c, afterFirst.DeepCopy(), engineOMENativeModes)).To(gomega.Succeed())
	afterSecond := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), key, afterSecond)).To(gomega.Succeed())
	g.Expect(afterSecond.ResourceVersion).To(gomega.Equal(rvAfterFirst),
		"a no-op AggregateIRStatus pass must perform ZERO writes (ResourceVersion unchanged)")
}

// TestAggregateIRStatus_ObservedGenerationTracksParentStamp drives
// lifecycleObservedGeneration through the aggregator's write path across
// IR-only spec changes; every expected value differs from the IR
// generation at that step.
func TestAggregateIRStatus_ObservedGenerationTracksParentStamp(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	isvc := baselineISVC("llama", "prod")
	isvc.Generation = 7
	ir := liveIR("llama", "prod", 1)
	ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "7"
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, ir))
	isvcKey := client.ObjectKeyFromObject(isvc)
	irKey := client.ObjectKeyFromObject(ir)

	liveObservedGeneration := func() int64 {
		got := &v1beta1.InferenceService{}
		g.Expect(c.Get(ctx, isvcKey, got)).To(gomega.Succeed())
		lc := got.Status.Components[v1beta1.EngineComponent].Lifecycle
		g.Expect(lc).NotTo(gomega.BeNil())
		return lc.ObservedGeneration
	}
	setIRMeta := func(mutate func(*v1beta1.InferenceReplica)) {
		cur := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(ctx, irKey, cur)).To(gomega.Succeed())
		mutate(cur)
		g.Expect(c.Update(ctx, cur)).To(gomega.Succeed())
	}
	setIRObserved := func(observed int64) {
		cur := &v1beta1.InferenceReplica{}
		g.Expect(c.Get(ctx, irKey, cur)).To(gomega.Succeed())
		cur.Status.ObservedGeneration = observed
		g.Expect(c.Status().Update(ctx, cur)).To(gomega.Succeed())
	}

	// Reconciled IR (generation 1 == observed 1) with stamp 7 → 7.
	g.Expect(AggregateIRStatus(ctx, c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	g.Expect(liveObservedGeneration()).To(gomega.Equal(int64(7)),
		"a reconciled IR must surface the parent-generation stamp")
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle.ObservedGeneration).To(gomega.Equal(int64(7)),
		"the in-memory mirror must carry the same value as the write")

	// IR-only spec change (generation 2, observed still 1): the IR has not
	// reconciled its new spec, so the live value is carried. The in-memory
	// ISVC handed in has no Lifecycle block at all, which pins that the
	// carry base is the LIVE ISVC, not the caller's snapshot.
	setIRMeta(func(cur *v1beta1.InferenceReplica) { cur.Generation = 2 })
	stale := baselineISVC("llama", "prod")
	stale.Generation = 7
	g.Expect(AggregateIRStatus(ctx, c, c, stale, engineOMENativeModes)).To(gomega.Succeed())
	g.Expect(liveObservedGeneration()).To(gomega.Equal(int64(7)),
		"an IR that has not reconciled its current spec must carry the live value, never its own generation")
	g.Expect(stale.Status.Components[v1beta1.EngineComponent].Lifecycle.ObservedGeneration).To(gomega.Equal(int64(7)),
		"the in-memory mirror must carry the live value even when the caller's snapshot had none")

	// IR status catches up (observed 2 == generation 2): stamp 7 again.
	setIRObserved(2)
	g.Expect(AggregateIRStatus(ctx, c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	g.Expect(liveObservedGeneration()).To(gomega.Equal(int64(7)))

	// Annotation-only re-projection (stamp 8, IR generation unchanged at 2):
	// a metadata-only patch does not bump the IR generation, so the IR is
	// still reconciled and the new stamp surfaces immediately.
	setIRMeta(func(cur *v1beta1.InferenceReplica) {
		cur.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "8"
	})
	isvc.Generation = 8
	g.Expect(AggregateIRStatus(ctx, c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())
	g.Expect(liveObservedGeneration()).To(gomega.Equal(int64(8)),
		"an annotation-only stamp bump must surface without an IR generation change")
	g.Expect(isvc.Status.Components[v1beta1.EngineComponent].Lifecycle.ObservedGeneration).To(gomega.Equal(int64(8)))

	// Steady state: a repeat pass over the unchanged IR and ISVC must not
	// write (ResourceVersion stable).
	before := &v1beta1.InferenceService{}
	g.Expect(c.Get(ctx, isvcKey, before)).To(gomega.Succeed())
	g.Expect(AggregateIRStatus(ctx, c, c, before.DeepCopy(), engineOMENativeModes)).To(gomega.Succeed())
	after := &v1beta1.InferenceService{}
	g.Expect(c.Get(ctx, isvcKey, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(before.ResourceVersion),
		"an unchanged generation rollup must perform ZERO writes")

	// Sanity: the IR generation itself never appears on the ISVC.
	cur := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(ctx, irKey, cur)).To(gomega.Succeed())
	g.Expect(cur.Generation).To(gomega.Equal(int64(2)))
	g.Expect(liveObservedGeneration()).NotTo(gomega.Equal(cur.Generation))
}

// TestIrStatusToComponentStatus_DeepCopiesCollisionCount pins the
// aliasing guard for the fields the projector still copies. The
// CollisionCount pointer must be a fresh allocation so downstream
// mutations of the ISVC summary don't clobber the IR's source-of-truth.
// (Per-Instance detail is not projected onto the summary: consumers read
// the rows off the replica through DecodedComponentIRFor.)
func TestIrStatusToComponentStatus_DeepCopiesCollisionCount(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := &v1beta1.InferenceReplica{
		Status: v1beta1.InferenceReplicaStatus{
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			},
			CollisionCount: ptr.To(int32(5)),
		},
	}
	out := IRStatusToComponentStatus(ir, nil)
	g.Expect(out).NotTo(gomega.BeNil())

	// CollisionCount pointer must NOT be aliased.
	*out.CollisionCount = 99
	g.Expect(*ir.Status.CollisionCount).To(gomega.Equal(int32(5)),
		"mutating the output CollisionCount must NOT alias back to the IR")
}

// decoderIR returns a decoder replica of the given size with the given number
// of Instances serving; the rest never came up.
func decoderIR(parentName, namespace string, replicas, serving int32) *v1beta1.InferenceReplica {
	cc := int32(0)
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:       parentName + "-decoder",
			Namespace:  namespace,
			Generation: 1,
			Annotations: map[string]string{
				constants.InferenceReplicaControllerWriteAnnotationKey:  constants.InferenceReplicaControllerWriteAnnotationVal,
				constants.InferenceReplicaParentGenerationAnnotationKey: "1",
			},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parentName},
			Component: v1beta1.DecoderComponent,
			Replicas:  &replicas,
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   1,
			Replicas:             replicas,
			ReadyReplicas:        serving,
			ServingReplicas:      serving,
			AvailableReplicas:    serving,
			UpdatedReplicas:      replicas,
			UpdatedReadyReplicas: serving,
			CurrentRevision:      parentName + "-decoder-def456",
			UpdateRevision:       parentName + "-decoder-def456",
			CollisionCount:       &cc,
			LabelSelector:        "ome.io/inferenceservice=" + parentName + ",component=decoder,ome.io/managed-by=OMENative",
		},
	}
	for i := int32(0); i < replicas; i++ {
		row := v1beta1.OMENativeInstanceStatus{Index: i, Incarnation: 1, Phase: v1beta1.OMENativeInstancePending, PodCount: 1}
		if i < serving {
			row.Phase = v1beta1.OMENativeInstanceReady
			row.ReadyPodCount, row.ServingPodCount, row.AvailablePodCount = 1, 1, 1
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, row)
	}
	return ir
}

// TestAggregateIRStatus_ReadyWaitsForTheDecoder: 12 engines serve beside 8
// decoders whose image cannot be pulled. The route is up, but the engine side
// alone does not make the service Ready. The service is not Ready until
// the decoders serve, and Ready says which Component it waits on.
func TestAggregateIRStatus_ReadyWaitsForTheDecoder(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	engines, decoders := 12, 8
	isvc.Spec.Engine.MinReplicas = &engines
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &decoders},
	}
	// The ingress reconciler already reported the route up on an earlier pass.
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Type: v1beta1.IngressReady, Status: corev1.ConditionTrue, Reason: "IngressDisabled"})

	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, liveIR("llama", "prod", 12), decoderIR("llama", "prod", 8, 0)))
	componentModes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.DecoderComponent: constants.OMENative,
	}
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, componentModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(corev1.ConditionTrue), "12 of 12 engines serve")
	decoderCond := got.Status.GetCondition(v1beta1.DecoderReady)
	g.Expect(decoderCond).NotTo(gomega.BeNil())
	g.Expect(decoderCond.Status).To(gomega.Equal(corev1.ConditionFalse), "0 of 8 decoders serve")

	ready := got.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(corev1.ConditionFalse),
		"the service cannot answer a request while no decoder serves, so it must not read Ready")
	g.Expect(ready.Reason).To(gomega.Equal(decoderCond.Reason), "Ready names the Component it waits on")
	g.Expect(ready.Message).To(gomega.Equal(decoderCond.Message))
	g.Expect(isvc.Status.IsReady()).To(gomega.BeFalse(), "the pass's own copy must agree with what was written")

	// Once the decoders serve, the same pass reads the service Ready.
	fresh := decoderIR("llama", "prod", 8, 8)
	live := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: fresh.Name, Namespace: fresh.Namespace}, live)).To(gomega.Succeed())
	live.Status = fresh.Status
	g.Expect(c.Status().Update(context.Background(), live)).To(gomega.Succeed())
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, componentModes)).To(gomega.Succeed())
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.IsReady()).To(gomega.BeTrue(), "every declared Component serves and the route is up")
}

// TestAggregateIRStatus_EngineOnlyServiceReadsReadyOnTheEngine: a service with
// no decoder or router keeps reading Ready on its engine and its route alone.
func TestAggregateIRStatus_EngineOnlyServiceReadsReadyOnTheEngine(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Type: v1beta1.IngressReady, Status: corev1.ConditionTrue, Reason: "IngressDisabled"})
	c := fakeclient.New(t,
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(isvc, liveIR("llama", "prod", 2)))
	g.Expect(AggregateIRStatus(context.Background(), c, c, isvc, engineOMENativeModes)).To(gomega.Succeed())

	got := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: isvc.Name, Namespace: isvc.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.IsReady()).To(gomega.BeTrue())
	g.Expect(got.Status.GetCondition(v1beta1.DecoderReady)).To(gomega.BeNil())
	g.Expect(got.Status.GetCondition(v1beta1.RouterReady)).To(gomega.BeNil())
}

// A component's status contributes to service readiness.

// mirrorCase is one row of TestAggregateOneComponent: the service as the
// store holds it and as the pass is handed it, the replica in the store, the
// view the replica is read through, the failures the store answers with, and
// what the pass must leave on the live service, on its own copy of the
// service and in the count of status writes.
type mirrorCase struct {
	name string
	// component is the role whose replica is mirrored; empty is the engine.
	component v1beta1.ComponentType
	// stored edits the service in the store, which starts as baselineISVC.
	stored func(isvc *v1beta1.InferenceService)
	// noService leaves the service out of the store.
	noService bool
	// handed edits the copy the pass is given, which starts as a deep copy of
	// the stored service.
	handed func(isvc *v1beta1.InferenceService)
	// replica builds the replica in the store for a service of that name; nil
	// stores the reconciled two-Instance engine replica of liveIR.
	replica func(name string) *v1beta1.InferenceReplica
	// noReplica leaves the replica out of the store.
	noReplica bool
	// cache shapes the client the replica is read through, layered over the
	// store for a service of that name; nil reads the store as it is.
	cache func(name string) []fakeclient.Option
	// store shapes the store itself: the reader the service is read through
	// and the client the write reaches.
	store []fakeclient.Option
	// passes is how many times the pass runs, each over a fresh copy of the
	// handed service; zero is one. between runs before every pass but the
	// first.
	passes  int
	between func(s *mirrorPass)
	// wantErr is text the pass's error must carry, with %s for the service's
	// name; empty means the pass must succeed.
	wantErr string
	// wantWrites is how many status writes of the service the store saw,
	// refused ones included.
	wantWrites int
	check      func(s *mirrorPass)
}

// mirrorPass is what a row's check reads: the store, the copy of the service
// the last pass was handed, and the role.
type mirrorPass struct {
	*gomega.WithT
	t         *testing.T
	store     client.WithWatch
	name      string
	namespace string
	component v1beta1.ComponentType
	handed    *v1beta1.InferenceService
}

// live reads the service from the store.
func (s *mirrorPass) live() *v1beta1.InferenceService {
	s.t.Helper()
	got := &v1beta1.InferenceService{}
	s.Expect(s.store.Get(context.Background(), client.ObjectKey{Namespace: s.namespace, Name: s.name}, got)).To(gomega.Succeed())
	return got
}

// lifecycle is the role's lifecycle block on a service, nil when none.
func (s *mirrorPass) lifecycle(isvc *v1beta1.InferenceService) *v1beta1.LifecycleStatus {
	return isvc.Status.Components[s.component].Lifecycle
}

// replica reads the role's replica from the store.
func (s *mirrorPass) replica() *v1beta1.InferenceReplica {
	s.t.Helper()
	got := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: s.namespace, Name: InferenceReplicaName(s.name, s.component)}
	s.Expect(s.store.Get(context.Background(), key, got)).To(gomega.Succeed())
	return got
}

// publishReplicaStatus edits the replica's status in the store, as the
// replica controller does between two passes of the service.
func (s *mirrorPass) publishReplicaStatus(edit func(ir *v1beta1.InferenceReplica)) {
	s.t.Helper()
	ir := s.replica()
	edit(ir)
	s.Expect(s.store.Status().Update(context.Background(), ir)).To(gomega.Succeed())
}

// readinessSamples is how many readiness durations of one deploy kind the
// time-to-ready metric holds for the service.
func (s *mirrorPass) readinessSamples(kind string) uint64 {
	s.t.Helper()
	families, err := ctrlmetrics.Registry.Gather()
	s.Expect(err).NotTo(gomega.HaveOccurred())
	for _, family := range families {
		if family.GetName() != "ome_isvc_time_to_ready_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["namespace"] == s.namespace && labels["isvc"] == s.name && labels["deploy_kind"] == kind {
				return metric.GetHistogram().GetSampleCount()
			}
		}
	}
	return 0
}

// routeUp records the route as ready on a service, so the engine's
// condition alone decides whether the service reads Ready.
func routeUp(isvc *v1beta1.InferenceService) {
	isvc.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Type: v1beta1.IngressReady, Status: corev1.ConditionTrue, Reason: "IngressDisabled"})
}

// createdMinutesAgo dates the service's creation, the anchor of a first
// deploy's time to ready.
func createdMinutesAgo(minutes int) func(isvc *v1beta1.InferenceService) {
	return func(isvc *v1beta1.InferenceService) {
		isvc.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Duration(minutes) * time.Minute))
	}
}

// readinessLostMinutesAgo records the engine as not serving and the service
// as not Ready since that many minutes, the anchor of an update's time to
// ready.
func readinessLostMinutesAgo(minutes int) func(isvc *v1beta1.InferenceService) {
	return func(isvc *v1beta1.InferenceService) {
		isvc.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Type: v1beta1.EngineReady, Status: corev1.ConditionFalse, Reason: "InsufficientAvailable"})
		lost := metav1.NewTime(time.Now().Add(-time.Duration(minutes) * time.Minute))
		for i := range isvc.Status.Conditions {
			if isvc.Status.Conditions[i].Type == knapis.ConditionReady {
				isvc.Status.Conditions[i].LastTransitionTime = knapis.VolatileTime{Inner: lost}
			}
		}
	}
}

// routeUpAndCreated is a service whose route is up and whose creation is dated,
// one write of a serving engine away from its first Ready.
func routeUpAndCreated(isvc *v1beta1.InferenceService) {
	routeUp(isvc)
	createdMinutesAgo(1)(isvc)
}

// routeUpAndReadinessLost is a service whose route is up and which lost its
// readiness two minutes ago, one write of a serving engine away from Ready again.
func routeUpAndReadinessLost(isvc *v1beta1.InferenceService) {
	routeUp(isvc)
	readinessLostMinutesAgo(2)(isvc)
}

// countsReadiness checks that the live service reads Ready and that the
// time-to-ready metric holds that many first-deploy and update samples for it.
func countsReadiness(creates, updates uint64) func(s *mirrorPass) {
	return func(s *mirrorPass) {
		s.Expect(s.live().Status.IsReady()).To(gomega.BeTrue())
		s.Expect(s.readinessSamples(obsmetrics.DeployKindCreate)).To(gomega.Equal(creates), "first-deploy samples")
		s.Expect(s.readinessSamples(obsmetrics.DeployKindUpdate)).To(gomega.Equal(updates), "update samples")
	}
}

// engineServing returns the engine replica of liveIR with its serving and
// ready counts set apart from its size.
func engineServing(replicas, ready, serving int32) func(name string) *v1beta1.InferenceReplica {
	return func(name string) *v1beta1.InferenceReplica {
		ir := liveIR(name, "prod", replicas)
		ir.Status.ReadyReplicas = ready
		ir.Status.ServingReplicas = serving
		ir.Status.AvailableReplicas = serving
		return ir
	}
}

// withLifecycle gives the service's engine a lifecycle block carrying that
// observed generation.
func withLifecycle(observedGeneration int64) func(isvc *v1beta1.InferenceService) {
	return func(isvc *v1beta1.InferenceService) {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {Lifecycle: &v1beta1.LifecycleStatus{ObservedGeneration: observedGeneration}},
		}
	}
}

// unreconciledEngine returns the engine replica of liveIR with a spec its
// controller has not reconciled yet.
func unreconciledEngine(name string) *v1beta1.InferenceReplica {
	ir := liveIR(name, "prod", 2)
	ir.Generation = 2
	return ir
}

func runMirrorCase(t *testing.T, index int, row mirrorCase) {
	t.Helper()
	g := gomega.NewWithT(t)
	name, namespace := fmt.Sprintf("mirror-%02d", index), "prod"
	obsmetrics.DeleteISVCSeries(namespace, name)
	t.Cleanup(func() { obsmetrics.DeleteISVCSeries(namespace, name) })
	component := row.component
	if component == "" {
		component = v1beta1.EngineComponent
	}
	stored := baselineISVC(name, namespace)
	if row.stored != nil {
		row.stored(stored)
	}
	handed := stored.DeepCopy()
	if row.handed != nil {
		row.handed(handed)
	}
	var objects []client.Object
	if !row.noService {
		objects = append(objects, stored)
	}
	if !row.noReplica {
		ir := liveIR(name, namespace, 2)
		if row.replica != nil {
			ir = row.replica(name)
		}
		objects = append(objects, ir)
	}
	writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(&v1beta1.InferenceService{})
	options := []fakeclient.Option{
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithObjects(objects...),
		writes,
	}
	store := fakeclient.New(t, append(options, row.store...)...)
	cache := store
	if row.cache != nil {
		cache = fakeclient.Wrap(t, store, row.cache(name)...)
	}
	s := &mirrorPass{WithT: g, t: t, store: store, name: name, namespace: namespace, component: component}
	var err error
	for pass := 0; pass < max(row.passes, 1); pass++ {
		if pass > 0 && row.between != nil {
			row.between(s)
		}
		s.handed = handed.DeepCopy()
		if err = aggregateOneComponent(context.Background(), cache, store, s.handed, component, nil); err != nil {
			break
		}
	}
	if row.wantErr != "" {
		g.Expect(err).To(gomega.HaveOccurred())
		want := row.wantErr
		if strings.Contains(want, "%s") {
			want = fmt.Sprintf(want, name)
		}
		g.Expect(err.Error()).To(gomega.ContainSubstring(want))
	} else {
		g.Expect(err).NotTo(gomega.HaveOccurred())
	}
	g.Expect(writes.Count()).To(gomega.Equal(row.wantWrites), "status writes of the service")
	if row.check != nil {
		row.check(s)
	}
}

var (
	// conflictOnWrite is the refusal a service answers a write with when a
	// newer write landed first.
	conflictOnWrite = apierrors.NewConflict(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferenceservices"}, "service", errors.New("a newer write landed"))
	// serviceGone is the refusal a deleted service answers with.
	serviceGone = apierrors.NewNotFound(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferenceservices"}, "service")
)

// mirrorCases are the rules of one pass of the status mirror over one role:
// what it reads, when it writes the live service, what it writes, how it
// answers a store that lags, refuses or lost the service, what it leaves on
// its own copy of the service, and when it counts a time to ready.
var mirrorCases = []mirrorCase{
	{
		name:      "a replica the store does not hold leaves the service and the pass's copy as they were",
		noReplica: true,
		check: func(s *mirrorPass) {
			s.Expect(s.live().Status.Components).To(gomega.BeNil())
			s.Expect(s.handed.Status.Components).To(gomega.BeNil())
		},
	},
	{
		name: "a replica read that fails for another reason is reported with the replica's name",
		cache: func(string) []fakeclient.Option {
			return []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("apiserver unavailable")).OnKind(&v1beta1.InferenceReplica{})}
		},
		wantErr: "get IR prod/%s-engine for component=engine: apiserver unavailable",
	},
	{
		name:       "the counters, revisions, hold and conditions of the replica land on the live service in one write",
		wantWrites: 1,
		check: func(s *mirrorPass) {
			live := s.live()
			s.Expect(s.lifecycle(live)).To(gomega.Equal(IRStatusToComponentStatus(s.replica(), nil)))
			s.Expect(s.lifecycle(live).ObservedGeneration).To(gomega.Equal(int64(1)), "the parent generation the replica reconciled")
			s.Expect(s.lifecycle(live).Conditions).To(gomega.HaveLen(1))
			s.Expect(s.lifecycle(live).CollisionCount).To(gomega.Equal(ptr.To(int32(0))))
			engine := live.Status.GetCondition(v1beta1.EngineReady)
			s.Expect(engine).NotTo(gomega.BeNil())
			s.Expect(engine.Status).To(gomega.Equal(corev1.ConditionTrue))
			s.Expect(engine.Reason).To(gomega.Equal("Ready"))
		},
	},
	{
		name:       "a replica with no serving Instance writes the role's condition False",
		replica:    engineServing(2, 0, 0),
		wantWrites: 1,
		check: func(s *mirrorPass) {
			engine := s.live().Status.GetCondition(v1beta1.EngineReady)
			s.Expect(engine.Status).To(gomega.Equal(corev1.ConditionFalse))
			s.Expect(engine.Reason).To(gomega.Equal("InsufficientAvailable"))
			s.Expect(engine.Message).To(gomega.Equal("0/2 Instances serving, need 2"))
		},
	},
	{
		name:      "a decoder's status lands under the decoder's key with the decoder's condition",
		component: v1beta1.DecoderComponent,
		replica:   func(name string) *v1beta1.InferenceReplica { return decoderIR(name, "prod", 8, 8) },
		stored: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(8)}}
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			live := s.live()
			s.Expect(live.Status.Components).To(gomega.HaveLen(1))
			s.Expect(s.lifecycle(live).ServingReplicas).To(gomega.Equal(int32(8)))
			s.Expect(live.Status.GetCondition(v1beta1.DecoderReady).Status).To(gomega.Equal(corev1.ConditionTrue))
			s.Expect(live.Status.GetCondition(v1beta1.EngineReady)).To(gomega.BeNil())
		},
	},
	{
		name: "a replica that surged above its desired count reads ready at its desired count",
		replica: func(name string) *v1beta1.InferenceReplica {
			ir := engineServing(10, 8, 8)(name)
			ir.Spec.Replicas = ptr.To(int32(8))
			return ir
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			engine := s.live().Status.GetCondition(v1beta1.EngineReady)
			s.Expect(engine.Status).To(gomega.Equal(corev1.ConditionTrue))
			s.Expect(engine.Reason).To(gomega.Equal("MinimumAvailable"))
			s.Expect(engine.Message).To(gomega.Equal("8/10 Instances serving (min 8)"))
		},
	},
	{
		name:       "a second pass over an unchanged replica writes nothing",
		passes:     2,
		wantWrites: 1,
	},
	{
		name:   "a counter that changed between two passes is written again",
		passes: 2,
		between: func(s *mirrorPass) {
			s.publishReplicaStatus(func(ir *v1beta1.InferenceReplica) { ir.Status.UpdatedReplicas = 1 })
		},
		wantWrites: 2,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).UpdatedReplicas).To(gomega.Equal(int32(1)))
		},
	},
	{
		name:       "the carried generation comes from the live service, not from the pass's copy",
		stored:     withLifecycle(7),
		handed:     func(isvc *v1beta1.InferenceService) { isvc.Status.Components = nil },
		replica:    unreconciledEngine,
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).ObservedGeneration).To(gomega.Equal(int64(7)))
			s.Expect(s.lifecycle(s.handed).ObservedGeneration).To(gomega.Equal(int64(7)))
		},
	},
	{
		name:   "a reconciled replica without a parent-generation record reports the live service's generation",
		stored: func(isvc *v1beta1.InferenceService) { isvc.Generation = 3 },
		handed: func(isvc *v1beta1.InferenceService) { isvc.Generation = 1 },
		replica: func(name string) *v1beta1.InferenceReplica {
			ir := liveIR(name, "prod", 2)
			delete(ir.Annotations, constants.InferenceReplicaParentGenerationAnnotationKey)
			return ir
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).ObservedGeneration).To(gomega.Equal(int64(3)))
			s.Expect(s.lifecycle(s.handed).ObservedGeneration).To(gomega.Equal(int64(3)))
		},
	},
	{
		name:   "a reconciled replica with a parent-generation record reports the record",
		stored: func(isvc *v1beta1.InferenceService) { isvc.Generation = 9 },
		replica: func(name string) *v1beta1.InferenceReplica {
			ir := liveIR(name, "prod", 2)
			ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "5"
			return ir
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).ObservedGeneration).To(gomega.Equal(int64(5)))
		},
	},
	{
		name: "the replica is read as the cache holds it",
		cache: func(name string) []fakeclient.Option {
			return []fakeclient.Option{fakeclient.StaleRead(engineServing(2, 0, 0)(name))}
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).ServingReplicas).To(gomega.Equal(int32(0)), "the lagging view's count, not the store's 2")
			s.Expect(s.live().Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(corev1.ConditionFalse))
		},
	},
	{
		name:   "the service is read live, not as the cache holds it",
		stored: withLifecycle(7),
		cache: func(name string) []fakeclient.Option {
			stale := baselineISVC(name, "prod")
			withLifecycle(99)(stale)
			return []fakeclient.Option{fakeclient.StaleRead(stale)}
		},
		replica:    unreconciledEngine,
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live()).ObservedGeneration).To(gomega.Equal(int64(7)))
		},
	},
	{
		name:       "a conflict on the write is retried against a fresh read and lands",
		store:      []fakeclient.Option{fakeclient.FailingVerb(fakeclient.StatusUpdate, 1, conflictOnWrite).OnKind(&v1beta1.InferenceService{})},
		wantWrites: 2,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.live())).NotTo(gomega.BeNil())
			s.Expect(s.live().Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(corev1.ConditionTrue))
		},
	},
	{
		name:      "a service gone before the live read is not an error, and the pass's copy still carries the replica's status",
		noService: true,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.handed)).To(gomega.Equal(IRStatusToComponentStatus(s.replica(), nil)))
			s.Expect(s.handed.Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(corev1.ConditionTrue))
		},
	},
	{
		name:       "a write refused because the service is gone is not an error",
		store:      []fakeclient.Option{fakeclient.FailingVerb(fakeclient.StatusUpdate, fakeclient.EveryCall, serviceGone).OnKind(&v1beta1.InferenceService{})},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.live().Status.Components).To(gomega.BeNil())
		},
	},
	{
		name:    "another failure of the live read is reported",
		store:   []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("timeout")).OnKind(&v1beta1.InferenceService{})},
		wantErr: "persist component=engine status: re-read ISVC: timeout",
	},
	{
		name:       "another failure of the write is reported after one attempt",
		store:      []fakeclient.Option{fakeclient.FailingVerb(fakeclient.StatusUpdate, fakeclient.EveryCall, errors.New("forbidden")).OnKind(&v1beta1.InferenceService{})},
		wantErr:    "persist component=engine status: update ISVC status: forbidden",
		wantWrites: 1,
	},
	{
		name:       "the pass's copy mirrors the lifecycle block and the role's condition that were written",
		wantWrites: 1,
		check: func(s *mirrorPass) {
			live := s.live()
			s.Expect(s.lifecycle(s.handed)).To(gomega.Equal(s.lifecycle(live)))
			s.Expect(s.handed.Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(live.Status.GetCondition(v1beta1.EngineReady).Status))
			s.Expect(s.handed.Status.GetCondition(v1beta1.EngineReady).Reason).To(gomega.Equal(live.Status.GetCondition(v1beta1.EngineReady).Reason))
		},
	},
	{
		name:       "a pass that writes nothing still brings its copy up to date",
		passes:     2,
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.lifecycle(s.handed)).To(gomega.Equal(s.lifecycle(s.live())))
			s.Expect(s.handed.Status.GetCondition(v1beta1.EngineReady).Status).To(gomega.Equal(corev1.ConditionTrue))
		},
	},
	{
		name:       "the write that first makes the service Ready is counted as a first deploy",
		stored:     routeUpAndCreated,
		wantWrites: 1,
		check:      countsReadiness(1, 0),
	},
	{
		name:   "a write while the service stays Ready counts nothing more",
		stored: routeUpAndCreated,
		passes: 2,
		between: func(s *mirrorPass) {
			s.publishReplicaStatus(func(ir *v1beta1.InferenceReplica) { ir.Status.UpdatedReplicas = 1 })
		},
		wantWrites: 2,
		check:      countsReadiness(1, 0),
	},
	{
		name:       "a service that lost readiness and serves again is counted as an update",
		stored:     routeUpAndReadinessLost,
		wantWrites: 1,
		check:      countsReadiness(0, 1),
	},
	{
		name:   "readiness before the write is read from the live service, not from the pass's copy",
		stored: routeUpAndCreated,
		handed: func(isvc *v1beta1.InferenceService) {
			isvc.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Type: v1beta1.EngineReady, Status: corev1.ConditionTrue, Reason: "Ready"})
		},
		wantWrites: 1,
		check: func(s *mirrorPass) {
			s.Expect(s.handed.Status.IsReady()).To(gomega.BeTrue(), "the handed copy already read Ready")
			s.Expect(s.readinessSamples(obsmetrics.DeployKindCreate)).To(gomega.Equal(uint64(1)), "the live service was not Ready before the write")
		},
	},
}

// A decoder written by an older manager must count as soon as a healthy engine publishes its status.
func TestUnchangedEngineUpdatesReadyForAnOlderDecoder(t *testing.T) {
	g := gomega.NewWithT(t)
	service := baselineISVC("waiting-decoder", "default")
	service.Spec.Decoder = &v1beta1.DecoderSpec{}
	engine := liveIR(service.Name, service.Namespace, 2)
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: IRStatusToComponentStatus(engine, nil)},
	}
	routeUp(service)
	service.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
		Status: corev1.ConditionTrue, Reason: "Ready", Message: "All Instances are Ready",
	})
	service.Status.Conditions = append(service.Status.Conditions, knapis.Condition{
		Type: v1beta1.DecoderReady, Status: corev1.ConditionFalse, Severity: knapis.ConditionSeverityInfo,
		Reason: "InsufficientAvailable", Message: "0/2 Instances serving, need 2",
	})
	store := fakeclient.New(t, fakeclient.WithObjects(service, engine),
		fakeclient.WithStatusSubresource(service, engine))
	ctx := context.Background()
	g.Expect(aggregateOneComponent(ctx, store, store, service.DeepCopy(), v1beta1.EngineComponent, nil)).To(gomega.Succeed())
	g.Expect(store.Get(ctx, client.ObjectKeyFromObject(service), service)).To(gomega.Succeed())
	g.Expect(service.Status.GetCondition(v1beta1.DecoderReady).Severity).To(gomega.Equal(knapis.ConditionSeverityError))
	ready := service.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready.Status).To(gomega.Equal(corev1.ConditionFalse))
	g.Expect(ready.Message).To(gomega.Equal("0/2 Instances serving, need 2"))
}

// TestAggregateOneComponent runs every row of mirrorCases.
func TestAggregateOneComponent(t *testing.T) {
	for i, row := range mirrorCases {
		t.Run(row.name, func(t *testing.T) { runMirrorCase(t, i, row) })
	}
}

// A healthy router must keep the service's explanation when prefill and decode both wait.
func TestAggregateOneComponentAnUnchangedComponentKeepsTheReadyMessage(t *testing.T) {
	moment := time.Date(2026, time.November, 27, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name       string
		engineTime time.Time
	}{
		{"transition times in the same second", moment},
		{"transition times a second apart", moment.Add(time.Second)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			name, namespace := "stable-ready", "prod"
			ir := decoderIR(name, namespace, 2, 2)
			ir.Name = name + "-router"
			ir.Spec.Component = v1beta1.RouterComponent
			ir.Status.CurrentRevision = name + "-router-0fe9d3c2"
			ir.Status.UpdateRevision = name + "-router-0fe9d3c2"
			ir.Status.LabelSelector = "ome.io/inferenceservice=" + name + ",component=router,ome.io/managed-by=OMENative"
			stored := baselineISVC(name, namespace)
			stored.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2)}}
			stored.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.RouterComponent: {Lifecycle: IRStatusToComponentStatus(ir, nil)},
			}
			routeUp(stored)
			stored.Status.SetCondition(v1beta1.RouterReady, &knapis.Condition{Type: v1beta1.RouterReady, Status: corev1.ConditionTrue, Reason: "Ready", Message: "All Instances are Ready"})
			stored.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{Type: v1beta1.EngineReady, Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "1/3 Instances serving, need 3"})
			stored.Status.SetCondition(v1beta1.DecoderReady, &knapis.Condition{Type: v1beta1.DecoderReady, Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "2/3 Instances serving, need 3"})
			for i := range stored.Status.Conditions {
				fixed := moment
				if stored.Status.Conditions[i].Type == v1beta1.EngineReady {
					fixed = tc.engineTime
				}
				stored.Status.Conditions[i].LastTransitionTime = knapis.VolatileTime{Inner: metav1.NewTime(fixed)}
			}
			handed := stored.DeepCopy()
			writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(&v1beta1.InferenceService{})
			store := fakeclient.New(t,
				fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
				fakeclient.WithObjects(stored, ir),
				writes,
			)
			g.Expect(aggregateOneComponent(context.Background(), store, store, handed, v1beta1.RouterComponent, nil)).To(gomega.Succeed())
			g.Expect(writes.Count()).To(gomega.Equal(0), "an unchanged router writes nothing")
			live := &v1beta1.InferenceService{}
			g.Expect(store.Get(context.Background(), client.ObjectKey{Namespace: namespace, Name: name}, live)).To(gomega.Succeed())
			ready := live.Status.GetCondition(knapis.ConditionReady)
			g.Expect(ready).NotTo(gomega.BeNil())
			g.Expect(ready.Message).To(gomega.Equal("2/3 Instances serving, need 3"), "the live service reports the decoder")
			workingReady := handed.Status.GetCondition(knapis.ConditionReady)
			g.Expect(workingReady).NotTo(gomega.BeNil())
			g.Expect(workingReady.Message).To(gomega.Equal(ready.Message), "the final write keeps the live message")
		})
	}
}

// An older decoder condition must count toward Ready whether or not the decoder is serving.
func TestAggregateOneComponentAnUnadoptedConditionStillReachesReady(t *testing.T) {
	for _, serving := range []int32{2, 3} {
		t.Run(fmt.Sprintf("%d serving", serving), func(t *testing.T) {
			checkDecoderReadyUpdate(t, serving, func(c *knapis.Condition) { c.Severity = knapis.ConditionSeverityInfo })
		})
	}
}

func TestAggregateOneComponentUpdatesEachReadyField(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*knapis.Condition)
	}{
		{"status", func(c *knapis.Condition) { c.Status = corev1.ConditionFalse }},
		{"reason", func(c *knapis.Condition) { c.Reason = "Starting" }},
		{"message", func(c *knapis.Condition) { c.Message = "Decoder is starting" }},
	} {
		t.Run(tc.name, func(t *testing.T) { checkDecoderReadyUpdate(t, 3, tc.edit) })
	}
}

func checkDecoderReadyUpdate(t *testing.T, serving int32, edit func(*knapis.Condition)) {
	t.Helper()
	g := gomega.NewWithT(t)
	ctx := context.Background()
	service := baselineISVC("decoder-condition", "default")
	service.Spec.Decoder = &v1beta1.DecoderSpec{}
	ir := decoderIR(service.Name, service.Namespace, 3, serving)
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.DecoderComponent: {Lifecycle: IRStatusToComponentStatus(ir, nil)},
	}
	routeUp(service)
	engine := knapis.Condition{Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "1/3 Instances serving, need 3"}
	service.Status.SetCondition(v1beta1.EngineReady, &engine)
	want := knapis.Condition{Status: corev1.ConditionTrue, Reason: "Ready", Message: "All Instances are Ready"}
	wait := engine.Message
	if serving < 3 {
		want = knapis.Condition{Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "2/3 Instances serving, need 3"}
		wait = want.Message
	}
	service.Status.SetCondition(v1beta1.DecoderReady, &want)
	for i := range service.Status.Conditions {
		if service.Status.Conditions[i].Type == v1beta1.DecoderReady {
			edit(&service.Status.Conditions[i])
		}
	}
	writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
	store := fakeclient.New(t, fakeclient.WithStatusSubresource(service, ir), fakeclient.WithObjects(service, ir), writes)
	g.Expect(aggregateOneComponent(ctx, store, store, service.DeepCopy(), v1beta1.DecoderComponent, nil)).To(gomega.Succeed())
	g.Expect(writes.Count()).To(gomega.Equal(1))
	g.Expect(store.Get(ctx, client.ObjectKeyFromObject(service), service)).To(gomega.Succeed())
	decoder := service.Status.GetCondition(v1beta1.DecoderReady)
	g.Expect(decoder).NotTo(gomega.BeNil())
	g.Expect(decoder.Status).To(gomega.Equal(want.Status))
	g.Expect(decoder.Reason).To(gomega.Equal(want.Reason))
	g.Expect(decoder.Message).To(gomega.Equal(want.Message))
	g.Expect(decoder.Severity).To(gomega.Equal(knapis.ConditionSeverityError))
	ready := service.Status.GetCondition(knapis.ConditionReady)
	g.Expect(ready).NotTo(gomega.BeNil())
	g.Expect(ready.Status).To(gomega.Equal(corev1.ConditionFalse))
	g.Expect(ready.Message).To(gomega.Equal(wait))
}

// A healthy referenced replica reports the generation of the service that uses it.
func TestAggregateOneComponentPublishesTheLiveServiceGeneration(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx := context.Background()
	service := baselineISVC("referenced-engine", "default")
	service.Generation = 7
	ir := liveIR(service.Name, service.Namespace, 2)
	ir.Name = "engine-pool"
	ir.Spec.ParentRef = nil
	delete(ir.Annotations, constants.InferenceReplicaParentGenerationAnnotationKey)
	delete(ir.Annotations, constants.InferenceReplicaControllerWriteAnnotationKey)
	service.Spec = v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{ir.Name}}}
	summary := IRStatusToComponentStatus(ir, nil)
	summary.ObservedGeneration = 6
	service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Lifecycle: summary},
	}
	routeUp(service)
	service.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
		Status: corev1.ConditionTrue, Reason: "Ready", Message: "All Instances are Ready",
	})
	working := service.DeepCopy()
	working.Generation = 6
	store := fakeclient.New(t, fakeclient.WithStatusSubresource(service, ir), fakeclient.WithObjects(service, ir))
	g.Expect(aggregateOneComponent(ctx, store, store, working, v1beta1.EngineComponent, nil)).To(gomega.Succeed())
	g.Expect(store.Get(ctx, client.ObjectKeyFromObject(service), service)).To(gomega.Succeed())
	g.Expect(service.Status.Components[v1beta1.EngineComponent].Lifecycle.ObservedGeneration).To(gomega.Equal(int64(7)))
	g.Expect(working.Status.Components[v1beta1.EngineComponent].Lifecycle.ObservedGeneration).To(gomega.Equal(int64(7)))
}

// An unchanged engine can keep the published wait only while another condition still reports it.
func TestHealthyEngineReportsTheCurrentPeerFailure(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*knapis.Condition)
	}{
		{"status", func(c *knapis.Condition) { c.Status = corev1.ConditionUnknown }},
		{"reason", func(c *knapis.Condition) { c.Reason = "Starting" }},
		{"message", func(c *knapis.Condition) { c.Message = "2/3 Instances serving, need 3" }},
		{"severity", func(c *knapis.Condition) { c.Severity = knapis.ConditionSeverityInfo }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			ctx := context.Background()
			service := baselineISVC("waiting-service", "default")
			service.Spec.Decoder = &v1beta1.DecoderSpec{}
			engine := liveIR(service.Name, service.Namespace, 2)
			service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {Lifecycle: IRStatusToComponentStatus(engine, nil)},
			}
			service.Status.SetCondition(v1beta1.EngineReady, &knapis.Condition{
				Status: corev1.ConditionTrue, Reason: "Ready", Message: "All Instances are Ready",
			})
			service.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{
				Status: corev1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting",
			})
			service.Status.SetCondition(v1beta1.DecoderReady, &knapis.Condition{
				Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "1/3 Instances serving, need 3",
			})
			for i := range service.Status.Conditions {
				c := &service.Status.Conditions[i]
				switch c.Type {
				case v1beta1.DecoderReady:
					tc.edit(c)
					c.LastTransitionTime = knapis.VolatileTime{Inner: metav1.NewTime(time.Unix(1, 0))}
				case v1beta1.IngressReady:
					c.LastTransitionTime = knapis.VolatileTime{Inner: metav1.NewTime(time.Unix(2, 0))}
				}
			}
			working := service.DeepCopy()
			store := fakeclient.New(t, fakeclient.WithObjects(service, engine), fakeclient.WithStatusSubresource(service, engine))
			g.Expect(aggregateOneComponent(ctx, store, store, working, v1beta1.EngineComponent, nil)).To(gomega.Succeed())
			g.Expect(store.Get(ctx, client.ObjectKeyFromObject(service), service)).To(gomega.Succeed())
			for _, result := range []*v1beta1.InferenceService{service, working} {
				ready := result.Status.GetCondition(knapis.ConditionReady)
				g.Expect(ready).NotTo(gomega.BeNil())
				g.Expect(ready.Status).To(gomega.Equal(corev1.ConditionFalse))
				g.Expect(ready.Reason).To(gomega.Equal("RoutePending"))
				g.Expect(ready.Message).To(gomega.Equal("The route is starting"))
			}
		})
	}
}

// The service reports status fields from its replica.

// TestIRStatusToComponentStatus_FieldContract pins the 1:1 projection of
// every IR.Status summary field onto the ISVC-side LifecycleStatus. The
// ISVC subtree is the only status surface kubectl/dashboard consumers
// read for an OMENative Component, so a field silently dropped here
// disappears from the user-visible API even though the IR carries it.
// ObservedGeneration is the one exception to the 1:1 copy: it follows
// lifecycleObservedGeneration (the parent-generation stamp here).
func TestIRStatusToComponentStatus_FieldContract(t *testing.T) {
	g := gomega.NewWithT(t)
	cc := int32(3)
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Generation: 4,
			Annotations: map[string]string{
				constants.InferenceReplicaParentGenerationAnnotationKey: "9",
			},
		},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration:   4,
			Replicas:             5,
			ReadyReplicas:        4,
			ServingReplicas:      3,
			AvailableReplicas:    2,
			UpdatedReplicas:      1,
			UpdatedReadyReplicas: 1,
			CurrentRevision:      "engine-aaaa1111",
			UpdateRevision:       "engine-bbbb2222",
			CollisionCount:       &cc,
			LabelSelector:        "app=example,component=engine",
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionUnknown, Reason: "RolloutInProgress"},
				{Type: "RolloutStalled", Status: metav1.ConditionFalse, Reason: "Progressing"},
			},
		},
	}

	out := IRStatusToComponentStatus(ir, nil)

	g.Expect(out.ObservedGeneration).To(gomega.Equal(int64(9)),
		"ObservedGeneration must be the parent ISVC generation stamp, not the IR's own generation")
	g.Expect(out.Replicas).To(gomega.Equal(int32(5)))
	g.Expect(out.ReadyReplicas).To(gomega.Equal(int32(4)))
	g.Expect(out.ServingReplicas).To(gomega.Equal(int32(3)))
	g.Expect(out.AvailableReplicas).To(gomega.Equal(int32(2)))
	g.Expect(out.UpdatedReplicas).To(gomega.Equal(int32(1)))
	g.Expect(out.UpdatedReadyReplicas).To(gomega.Equal(int32(1)))
	g.Expect(out.CurrentRevision).To(gomega.Equal("engine-aaaa1111"))
	g.Expect(out.UpdateRevision).To(gomega.Equal("engine-bbbb2222"))
	g.Expect(out.LabelSelector).To(gomega.Equal("app=example,component=engine"))
	g.Expect(out.CollisionCount).NotTo(gomega.BeNil())
	g.Expect(*out.CollisionCount).To(gomega.Equal(int32(3)))
	g.Expect(out.Conditions).To(gomega.HaveLen(2))
	g.Expect(out.Conditions[0].Type).To(gomega.Equal("Ready"))
	g.Expect(out.Conditions[1].Type).To(gomega.Equal("RolloutStalled"))
}

// TestIRStatusToComponentStatus_ObservedGenerationRule pins
// lifecycleObservedGeneration case by case: the stamp when the IR is
// reconciled, the carried live value otherwise, never the IR generation.
func TestIRStatusToComponentStatus_ObservedGenerationRule(t *testing.T) {
	const irGeneration = int64(4)
	mkIR := func(stamp *string, observed int64) *v1beta1.InferenceReplica {
		ir := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Generation: irGeneration},
			Status:     v1beta1.InferenceReplicaStatus{ObservedGeneration: observed},
		}
		if stamp != nil {
			ir.Annotations = map[string]string{
				constants.InferenceReplicaParentGenerationAnnotationKey: *stamp,
			}
		}
		return ir
	}
	stamp := func(s string) *string { return &s }
	carried := &v1beta1.LifecycleStatus{ObservedGeneration: 2}

	tests := []struct {
		name string
		ir   *v1beta1.InferenceReplica
		live *v1beta1.LifecycleStatus
		want int64
	}{
		{name: "fresh IR adopts the stamp", ir: mkIR(stamp("9"), irGeneration), live: nil, want: 9},
		{name: "fresh IR adopts the stamp over a stale live value", ir: mkIR(stamp("9"), irGeneration), live: carried, want: 9},
		{name: "unfresh IR carries the live value", ir: mkIR(stamp("9"), 3), live: carried, want: 2},
		{name: "unfresh IR with no live block reports zero", ir: mkIR(stamp("9"), 3), live: nil, want: 0},
		{name: "never-reconciled IR carries the live value", ir: mkIR(stamp("9"), 0), live: carried, want: 2},
		{name: "missing stamp carries the live value", ir: mkIR(nil, irGeneration), live: carried, want: 2},
		{name: "missing stamp with no live block reports zero", ir: mkIR(nil, irGeneration), live: nil, want: 0},
		{name: "unparsable stamp carries the live value", ir: mkIR(stamp("not-a-number"), irGeneration), live: carried, want: 2},
		{name: "unparsable stamp with no live block reports zero", ir: mkIR(stamp(""), irGeneration), live: nil, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			out := IRStatusToComponentStatus(tt.ir, tt.live)
			g.Expect(out.ObservedGeneration).To(gomega.Equal(tt.want))
			g.Expect(out.ObservedGeneration).NotTo(gomega.Equal(irGeneration),
				"the IR's own generation must never surface as the Lifecycle ObservedGeneration")
		})
	}
}

// TestIRStatusToComponentStatus_ConditionsDoNotAlias pins the deep-copy
// contract on the projected Conditions slice: the ISVC-side copy must not
// share a backing array with the IR's status, or a later in-place
// condition update on the IR (SetStatusCondition mutates entries) would
// silently rewrite the already-projected ISVC subtree.
func TestIRStatusToComponentStatus_ConditionsDoNotAlias(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := &v1beta1.InferenceReplica{
		Status: v1beta1.InferenceReplicaStatus{
			Conditions: []metav1.Condition{
				{Type: "Ready", Status: metav1.ConditionTrue, Reason: "AllInstancesReady"},
			},
		},
	}

	out := IRStatusToComponentStatus(ir, nil)
	ir.Status.Conditions[0].Status = metav1.ConditionFalse
	ir.Status.Conditions[0].Reason = "InstanceFailed"

	g.Expect(out.Conditions[0].Status).To(gomega.Equal(metav1.ConditionTrue),
		"the projected condition must not alias the IR's backing array")
	g.Expect(out.Conditions[0].Reason).To(gomega.Equal("AllInstancesReady"))
}

// TestIRStatusToComponentStatus_EmptyConditionsProjectNil pins the
// nil-vs-empty contract: an IR with no conditions projects a nil slice
// (omitted in serialization), not an empty non-nil one, and the returned
// LifecycleStatus pointer itself is always non-nil — its presence marks
// the Component as IR-managed for downstream preservation logic.
func TestIRStatusToComponentStatus_EmptyConditionsProjectNil(t *testing.T) {
	g := gomega.NewWithT(t)
	out := IRStatusToComponentStatus(&v1beta1.InferenceReplica{}, nil)
	g.Expect(out).NotTo(gomega.BeNil())
	g.Expect(out.Conditions).To(gomega.BeNil())
	g.Expect(out.CollisionCount).To(gomega.BeNil())
}

// Reading a settled replica's status stays within its allocation and API budgets.

var updateAggregationGoldens = flag.Bool("update-aggregation", false, "re-record testdata/aggregation_allocations.json from this run")

// BenchmarkAggregationAtRest is the cost of the status aggregation of one
// service pass over a replica at rest at fleet size, with the service's live
// reads it makes beside the time.
func BenchmarkAggregationAtRest(b *testing.B) {
	for _, shape := range restShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newRestFixture(b, shape)
			b.ReportAllocs()
			start := f.serviceLiveReads.Count()
			b.ResetTimer()
			for b.Loop() {
				f.aggregate(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.serviceLiveReads.Count()-start)/float64(b.N), "service-live-reads/op")
		})
	}
}

// TestAggregationAtRestStaysWithinBudget holds the allocations of the status
// aggregation of one service pass over a replica at rest, at 1,000 and 4,000
// Instances, to the recorded golden, with the live reads of the service and
// the cache reads of the replica it makes. An aggregation over a replica at
// rest writes nothing.
func TestAggregationAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "aggregation_allocations.json"), *updateAggregationGoldens)
	defer golden.Close()
	for _, shape := range restShapes() {
		f := newRestFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.aggregate(t) })
		liveReads, cacheReads, writes := f.aggregateCounting(t)
		golden.CheckCount(shape.name+"/service-live-reads", int64(liveReads))
		golden.CheckCount(shape.name+"/replica-cache-reads", int64(cacheReads))
		if writes != 0 {
			t.Errorf("%s: the aggregation wrote %d times; a service at rest is not written", shape.name, writes)
		}
	}
}

func TestOnlyAFrontWithoutARolloutKeepsItsIngressReason(t *testing.T) {
	g := gomega.NewWithT(t)
	service := referencingService("front", "team-a", "engine-a", "", "")
	route := knapis.Condition{Type: v1beta1.IngressReady, Status: corev1.ConditionFalse, Reason: "ComponentNotReady"}
	service.Status.Conditions = append(service.Status.Conditions, route)
	g.Expect(frontWaitsForRoute(service)).To(gomega.BeFalse())
	ready := route
	ready.Type = knapis.ConditionReady
	service.Status.Conditions = append(service.Status.Conditions, ready)
	g.Expect(frontWaitsForRoute(service)).To(gomega.BeTrue())
	service.Spec.Rollout = &v1beta1.RolloutSpec{}
	g.Expect(frontWaitsForRoute(service)).To(gomega.BeFalse())
	service.Spec.Rollout, service.Spec.ReplicaRefs = nil, nil
	g.Expect(frontWaitsForRoute(service)).To(gomega.BeFalse())
}
