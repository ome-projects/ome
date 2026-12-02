package irprojector

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/google/go-cmp/cmp"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// TestIsIRManagedComponent_OMENativeMode_True pins the default state
// post-cutover: an OMENative-mode Component routes through the
// IR-managed path automatically (no per-Component opt-in required).
func TestIsIRManagedComponent_OMENativeMode_True(t *testing.T) {
	g := gomega.NewWithT(t)
	g.Expect(IsIRManagedComponent(constants.OMENative)).To(gomega.BeTrue(),
		"OMENative-mode Component must route through the IR-managed path by default")
}

// TestIsIRManagedComponent_NonOMENativeMode_False pins the routing
// boundary: only OMENative-mode Components flow through the
// IR-managed path. RawDeployment, MultiNode, PDDisaggregated,
// VirtualDeployment all fall through to their own dispatch branches.
func TestIsIRManagedComponent_NonOMENativeMode_False(t *testing.T) {
	g := gomega.NewWithT(t)
	for _, mode := range []constants.DeploymentModeType{
		constants.RawDeployment,
		constants.MultiNode,
		constants.PDDisaggregated,
		constants.VirtualDeployment,
		constants.DeploymentModeType(""), // unresolved / unknown
	} {
		g.Expect(IsIRManagedComponent(mode)).To(gomega.BeFalse(),
			"non-OMENative mode %q must NOT route through the IR-managed path", mode)
	}
}

// projection is the world one row of TestEnsureInferenceReplica runs in: the
// parent InferenceService, the client whose store holds the replica, the key
// of the projected replica, the input of the first projection, and counters of
// the writes the projector issues.
type projection struct {
	*gomega.WithT
	t      *testing.T
	isvc   *v1beta1.InferenceService
	client client.WithWatch
	key    types.NamespacedName
	// input is what the first projection received, for a row that edits it
	// after the fact and checks the store did not follow.
	input   Params
	creates *fakeclient.Calls
	updates *fakeclient.Calls
	patches *fakeclient.Calls
}

// params is the projector's input for the parent as it is now, so a row edits
// the InferenceService between projections and projects it again.
func (s *projection) params() Params {
	s.t.Helper()
	return minimalParams(s.t, s.isvc, s.client)
}

// project runs the projector on p, requires it to succeed, and returns the
// replica read back from the store.
func (s *projection) project(p Params) *v1beta1.InferenceReplica {
	s.t.Helper()
	ir, err := EnsureInferenceReplica(context.Background(), p)
	s.Expect(err).NotTo(gomega.HaveOccurred())
	s.Expect(ir).NotTo(gomega.BeNil())
	return s.live()
}

// live reads the projected replica from the store.
func (s *projection) live() *v1beta1.InferenceReplica {
	s.t.Helper()
	got := &v1beta1.InferenceReplica{}
	s.Expect(s.client.Get(context.Background(), s.key, got)).To(gomega.Succeed())
	return got
}

// writes is the number of Create, Update and Patch calls the store has seen.
func (s *projection) writes() int {
	return s.creates.Count() + s.updates.Count() + s.patches.Count()
}

// ensureCase is one row of TestEnsureInferenceReplica: how the parent and the
// store look before the first projection, what that projection receives, and
// either the error it must return or the checks after it succeeds.
type ensureCase struct {
	name string
	// isvc edits the baseline parent before the first projection.
	isvc func(isvc *v1beta1.InferenceService)
	// objects are replicas already in the store.
	objects []client.Object
	// params edits the first projection's input.
	params func(p *Params)
	// wantErr is text the first projection's error must contain; empty means
	// the projection must succeed and check runs.
	wantErr string
	// check holds the row's assertions over the replica the first projection
	// left in the store; it projects again through s where the situation
	// moves on.
	check func(s *projection, ir *v1beta1.InferenceReplica)
}

// runEnsureCase builds the parent, the store and the counters, projects once
// with the row's input, checks the error, and hands the live replica to the
// row's check.
func runEnsureCase(t *testing.T, row ensureCase) {
	t.Helper()
	isvc := baselineISVC("llama", "prod")
	if row.isvc != nil {
		row.isvc(isvc)
	}
	s := &projection{
		WithT:   gomega.NewWithT(t),
		t:       t,
		isvc:    isvc,
		key:     types.NamespacedName{Name: "llama-engine", Namespace: "prod"},
		creates: fakeclient.CountingVerb(fakeclient.Create),
		updates: fakeclient.CountingVerb(fakeclient.Update),
		patches: fakeclient.CountingVerb(fakeclient.Patch),
	}
	s.client = fakeclient.New(t, fakeclient.WithObjects(row.objects...), s.creates, s.updates, s.patches)
	s.input = s.params()
	if row.params != nil {
		row.params(&s.input)
	}
	ir, err := EnsureInferenceReplica(context.Background(), s.input)
	if row.wantErr != "" {
		s.Expect(err).To(gomega.HaveOccurred())
		s.Expect(err.Error()).To(gomega.ContainSubstring(row.wantErr))
		return
	}
	s.Expect(err).NotTo(gomega.HaveOccurred())
	s.Expect(ir).NotTo(gomega.BeNil())
	row.check(s, s.live())
}

// threeWorkers makes the projection multi-pod: a leader from the primary
// PodSpec and three workers from their own template.
func threeWorkers(p *Params) {
	p.MultiPod = true
	p.WorkerSize = 3
	p.WorkerPodSpec = &corev1.PodSpec{
		Containers: []corev1.Container{{Name: "worker", Image: "worker:1.0"}},
	}
}

// autoscalerBlockA returns a distinctive KEDA-class ComponentAutoscaler
// for the projector autoscaler-propagation rows. The block carries a
// non-empty Triggers list + a non-default PollingInterval so a buggy
// shallow projection trips the deep-equality assertions.
func autoscalerBlockA() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerKEDA,
		Keda: &v1beta1.KedaAutoscaler{
			Triggers: []kedav1.ScaleTriggers{
				{Type: "prometheus", Metadata: map[string]string{"v": "A"}},
			},
			PollingInterval: ptr.To(int32(15)),
		},
	}
}

// autoscalerBlockB returns a second, distinct ComponentAutoscaler so
// the update-replaces-whole-block row can distinguish "no projection"
// from "projection took". Differs from autoscalerBlockA in Class, Keda
// shape (nil), and HPA shape (non-nil) — the swap exercises every
// pointer in ComponentAutoscaler.
func autoscalerBlockB() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{
		Class: v1beta1.AutoscalerHPA,
		HPA: &v1beta1.HPAAutoscaler{
			Metrics: []autoscalingv2.MetricSpec{
				{
					Type: autoscalingv2.ResourceMetricSourceType,
					Resource: &autoscalingv2.ResourceMetricSource{
						Name: "cpu",
						Target: autoscalingv2.MetricTarget{
							Type:               autoscalingv2.UtilizationMetricType,
							AverageUtilization: ptr.To(int32(60)),
						},
					},
				},
			},
		},
	}
}

// hpaAutoscalerBlock returns a minimal HPA-class ComponentAutoscaler for
// the replica-preservation rows. The exact metric shape is irrelevant —
// only Class drives the projector's "is this Component autoscaler-managed"
// decision — so a bare {Class: HPA} is enough.
func hpaAutoscalerBlock() *v1beta1.ComponentAutoscaler {
	return &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
}

// TestEnsureInferenceReplica drives the projector over one parent
// InferenceService. Each row is a former single test, named for it, and keeps
// its assertions: the row seeds the parent and the store, projects once, and
// checks the live replica, projecting again where the situation moves on.
func TestEnsureInferenceReplica(t *testing.T) {
	rows := []ensureCase{
		// A first projection writes the whole replica: name, owner, parent,
		// component, replicas from MinReplicas, one default runner with the pod
		// template as given, and the lifecycle.
		{
			name: "Create_NewIR",
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Name).To(gomega.Equal("llama-engine"),
					"IR name must be <isvc>-<component>")
				s.Expect(got.Namespace).To(gomega.Equal("prod"))
				s.Expect(got.Annotations).To(gomega.HaveKeyWithValue(
					constants.InferenceReplicaControllerWriteAnnotationKey,
					constants.InferenceReplicaControllerWriteAnnotationVal),
					"controller-write annotation must be stamped so the IR webhook accepts the create")

				s.Expect(got.OwnerReferences).To(gomega.HaveLen(1))
				ref := got.OwnerReferences[0]
				s.Expect(ref.Kind).To(gomega.Equal("InferenceService"),
					"IR owner ref must point at the parent ISVC for cascade GC")
				s.Expect(ref.Name).To(gomega.Equal(s.isvc.Name))
				s.Expect(ref.UID).To(gomega.Equal(s.isvc.UID))
				s.Expect(ref.Controller).NotTo(gomega.BeNil())
				s.Expect(*ref.Controller).To(gomega.BeTrue())

				s.Expect(got.Spec.ParentRef.Name).To(gomega.Equal(s.isvc.Name))
				s.Expect(got.Spec.Component).To(gomega.Equal(v1beta1.EngineComponent))

				s.Expect(got.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Replicas).To(gomega.Equal(int32(2)),
					"Replicas must default from MinReplicas")

				s.Expect(got.Spec.Runners).To(gomega.HaveLen(1),
					"single-pod Component must emit one Runner")
				r0 := got.Spec.Runners[0]
				s.Expect(r0.Name).To(gomega.Equal(v1beta1.RunnerNameDefault))
				s.Expect(r0.Size).To(gomega.Equal(int32(1)))
				s.Expect(r0.Template.Spec.Containers).To(gomega.HaveLen(1))
				s.Expect(r0.Template.Spec.Containers[0].Image).To(gomega.Equal("sgl:1.0"),
					"PodSpec must be threaded through verbatim — no re-rendering")
				s.Expect(r0.Template.ObjectMeta.Labels).To(gomega.HaveKeyWithValue(
					constants.InferenceServicePodLabelKey, s.isvc.Name),
					"PodTemplate ObjectMeta labels must inherit from the projected ObjectMeta")

				s.Expect(got.Spec.Lifecycle).NotTo(gomega.BeNil())
				s.Expect(got.Spec.Lifecycle.RestartPolicy).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Lifecycle.RestartPolicy).To(gomega.Equal(
					v1beta1.InstanceRestartPolicyNone),
					"Lifecycle must be threaded through")
			},
		},
		// The parent's pause annotation projects as spec.paused with its
		// depth; a plain value clears the depth and removal clears the pause.
		{
			name: "ProjectsPauseAnnotationAndClearsOnRemoval",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
			},
			check: func(s *projection, paused *v1beta1.InferenceReplica) {
				s.Expect(paused.Spec.Paused).To(gomega.BeTrue(),
					"the controller-only IR must receive pause intent from its parent ISVC")

				s.isvc.Annotations[constants.PausedRolloutAnnotation] = constants.PausedRolloutFreezeValue
				frozen := s.project(s.params())
				s.Expect(frozen.Spec.Paused).To(gomega.BeTrue(),
					"the freeze value must still project as paused")
				s.Expect(frozen.Spec.PauseMode).To(gomega.Equal(v1beta1.PauseModeFreeze),
					"the freeze value must project the full-stop depth")

				s.isvc.Annotations[constants.PausedRolloutAnnotation] = "true"
				replain := s.project(s.params())
				s.Expect(replain.Spec.Paused).To(gomega.BeTrue())
				s.Expect(replain.Spec.PauseMode).To(gomega.BeEmpty(),
					"downgrading freeze to plain pause must clear the projected depth")

				delete(s.isvc.Annotations, constants.PausedRolloutAnnotation)
				unpaused := s.project(s.params())
				s.Expect(unpaused.Spec.Paused).To(gomega.BeFalse(),
					"removing the parent annotation must clear the projected circuit breaker")
				s.Expect(unpaused.Spec.PauseMode).To(gomega.BeEmpty())
			},
		},
		// A positive revision-history-limit annotation lands on the spec,
		// removal clears it (the operator config default applies), and a
		// malformed or non-positive value projects as nil.
		{
			name: "ProjectsRevisionHistoryLimit",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Annotations = map[string]string{constants.RevisionHistoryLimitAnnotation: "3"}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.RevisionHistoryLimit).To(gomega.HaveValue(gomega.Equal(int32(3))),
					"a positive annotation value must project onto Spec.RevisionHistoryLimit")

				delete(s.isvc.Annotations, constants.RevisionHistoryLimitAnnotation)
				cleared := s.project(s.params())
				s.Expect(cleared.Spec.RevisionHistoryLimit).To(gomega.BeNil(),
					"removing the annotation must clear the projection (config default applies)")

				for _, bad := range []string{"0", "-1", "many"} {
					s.isvc.Annotations = map[string]string{constants.RevisionHistoryLimitAnnotation: bad}
					out := s.project(s.params())
					s.Expect(out.Spec.RevisionHistoryLimit).To(gomega.BeNil(),
						"malformed or non-positive annotation value %q must project as nil, never be honored", bad)
				}
			},
		},
		// A second projection with the same input changes nothing the
		// projector owns, so the live replica keeps its ResourceVersion.
		{
			name: "Update_PreservesGeneration",
			check: func(s *projection, first *v1beta1.InferenceReplica) {
				firstRV := first.ResourceVersion
				second := s.project(s.params())
				s.Expect(second.Spec.Replicas).To(gomega.Equal(first.Spec.Replicas))
				s.Expect(second.Spec.Component).To(gomega.Equal(first.Spec.Component))
				s.Expect(second.ParentName()).To(gomega.Equal(s.isvc.Name))
				s.Expect(second.ResourceVersion).To(gomega.Equal(firstRV),
					"identical re-projection must not bump ResourceVersion (no-op guard)")
			},
		},
		// The first projection is one Create; a second with the same input
		// issues no Create, Update or Patch at all, so the replica's status
		// writer never meets a conflict the projector caused.
		{
			name: "NoChange_IssuesNoWrite",
			check: func(s *projection, _ *v1beta1.InferenceReplica) {
				s.Expect(s.writes()).To(gomega.Equal(1), "first projection should Create once")

				before := s.writes()
				s.project(s.params())
				s.Expect(s.writes()-before).To(gomega.Equal(0), "identical re-projection must issue no writes")
			},
		},
		// The replica carries the parent's generation, and a generation that
		// moves with no spec change still advances the annotation: the
		// Sequential gate reads it to tell an idle earlier Component from a
		// lagging one.
		{
			name: "StampsParentGeneration",
			isvc: func(isvc *v1beta1.InferenceService) { isvc.Generation = 3 },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Annotations).To(gomega.HaveKeyWithValue(
					constants.InferenceReplicaParentGenerationAnnotationKey, "3"),
					"created IR must carry the parent ISVC generation")

				s.isvc.Generation = 4
				got = s.project(s.params())
				s.Expect(got.Annotations).To(gomega.HaveKeyWithValue(
					constants.InferenceReplicaParentGenerationAnnotationKey, "4"),
					"re-projection must advance the stamp even with no spec diff")
			},
		},
		// A changed desired spec is written as exactly one merge Patch, never
		// an Update, so a concurrent status write cannot turn it into an
		// optimistic-lock conflict.
		{
			name: "SpecChange_IssuesMergePatch",
			check: func(s *projection, _ *v1beta1.InferenceReplica) {
				patchesBefore, updatesBefore := s.patches.Count(), s.updates.Count()
				changed := s.params()
				changed.ComponentExt = &v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(7)}
				got := s.project(changed)
				s.Expect(s.updates.Count()-updatesBefore).To(gomega.Equal(0), "projector must not use Update")
				s.Expect(s.patches.Count()-patchesBefore).To(gomega.Equal(1), "a real spec change must issue exactly one merge Patch")

				s.Expect(got.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Replicas).To(gomega.Equal(int32(7)))
			},
		},
		// A multi-pod Component projects a leader runner of size one from the
		// primary PodSpec and a worker runner of WorkerSize from the worker
		// template.
		{
			name:   "MultiPod_LeaderAndWorker",
			params: threeWorkers,
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Runners).To(gomega.HaveLen(2),
					"multi-pod Component must emit leader + worker Runners")
				s.Expect(got.Spec.Runners[0].Name).To(gomega.Equal(v1beta1.RunnerNameLeader))
				s.Expect(got.Spec.Runners[0].Size).To(gomega.Equal(int32(1)))
				s.Expect(got.Spec.Runners[0].Template.Spec.Containers[0].Image).To(gomega.Equal("sgl:1.0"),
					"leader Template must use the primary PodSpec")
				s.Expect(got.Spec.Runners[1].Name).To(gomega.Equal(v1beta1.RunnerNameWorker))
				s.Expect(got.Spec.Runners[1].Size).To(gomega.Equal(int32(3)),
					"worker Size must equal WorkerSize")
				s.Expect(got.Spec.Runners[1].Template.Spec.Containers[0].Image).To(gomega.Equal("worker:1.0"),
					"worker Template must use the WorkerPodSpec")
			},
		},
		// Multi-pod without a worker template is a wiring error at the
		// dispatch site; the projector refuses it instead of writing a
		// malformed replica.
		{
			name: "MultiPod_RejectsNilWorkerSpec",
			params: func(p *Params) {
				p.MultiPod = true
				p.WorkerSize = 3
			},
			wantErr: "WorkerPodSpec",
		},
		// A nil PodSpec is refused: the dispatch site must always render one.
		{
			name:    "NilPodSpec_Rejected",
			params:  func(p *Params) { p.PodSpec = nil },
			wantErr: "nil PodSpec",
		},
		// A nil ComponentExt is refused rather than letting Lifecycle and
		// Replicas fall back to defaults with no error for the dispatch site.
		{
			name:    "NilComponentExt_Rejected",
			params:  func(p *Params) { p.ComponentExt = nil },
			wantErr: "ComponentExtensionSpec",
		},
		// A nil client means the dispatch site dropped its client; the
		// projector names it.
		{
			name:    "NilClient_Rejected",
			params:  func(p *Params) { p.Client = nil },
			wantErr: "nil client",
		},
		// No MinReplicas projects one replica.
		{
			name: "DefaultsReplicasToTheConfiguredMinimum",
			isvc: func(isvc *v1beta1.InferenceService) { isvc.Spec.Engine.MinReplicas = nil },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Replicas).To(gomega.Equal(int32(1)),
					"nil MinReplicas must take the deploy block's minimum")
			},
		},
		// A replica another pass created under the projected name is read as
		// the live object and brought to the desired spec, not reported as a
		// failed create.
		{
			name: "AlreadyExists_PropagatedAsUpdate",
			objects: []client.Object{&v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "llama-engine",
					Namespace: "prod",
					Annotations: map[string]string{
						constants.InferenceReplicaControllerWriteAnnotationKey: constants.InferenceReplicaControllerWriteAnnotationVal,
					},
				},
				Spec: v1beta1.InferenceReplicaSpec{
					ParentRef: &v1beta1.ParentReference{Name: "llama"},
					Component: v1beta1.EngineComponent,
				},
			}},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Replicas).To(gomega.Equal(int32(2)),
					"Update must propagate the projector's desired Replicas onto the live IR")

				// Sanity: not an apierror NotFound on the post-write Get.
				_, getErr := s.client.RESTMapper().RESTMapping(got.GroupVersionKind().GroupKind())
				s.Expect(apierrors.IsNotFound(getErr)).To(gomega.BeFalse(),
					"sanity: post-create Get must succeed")
			},
		},
		// The Component's own annotations reach the runner template even when
		// the dispatch site did not merge them into ObjectMeta: the revision
		// hash reads the template, so a missing annotation means no rollout.
		{
			name: "PropagatesComponentAnnotations",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Annotations = map[string]string{
					"test.ome.io/rollout-trigger": "2026-05-29T01:02:03.456789Z",
					"linkerd.io/inject":           "enabled",
				}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Runners).To(gomega.HaveLen(1))
				tmplAnns := got.Spec.Runners[0].Template.ObjectMeta.Annotations
				s.Expect(tmplAnns).To(gomega.HaveKeyWithValue(
					"test.ome.io/rollout-trigger", "2026-05-29T01:02:03.456789Z"),
					"rollout-trigger annotation must reach the Runner template — "+
						"the revision hash flips off this key, no propagation means no rollout")
				s.Expect(tmplAnns).To(gomega.HaveKeyWithValue(
					"linkerd.io/inject", "enabled"),
					"all per-Component annotations must propagate, not just the rollout-trigger")
				// Baseline ObjectMeta annotation also propagates (no regression).
				s.Expect(tmplAnns).To(gomega.HaveKeyWithValue(
					"ome.io/some-annotation", "value"),
					"existing ObjectMeta annotations must still propagate alongside ComponentExt")
			},
		},
		// The Component's own labels reach the runner template the same way,
		// for affinity, NetworkPolicy and kubectl selectors.
		{
			name: "PropagatesComponentLabels",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Labels = map[string]string{
					"team":        "ml-platform",
					"cost-center": "1234",
				}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Runners).To(gomega.HaveLen(1))
				tmplLabels := got.Spec.Runners[0].Template.ObjectMeta.Labels
				s.Expect(tmplLabels).To(gomega.HaveKeyWithValue("team", "ml-platform"),
					"per-Component labels must reach the Runner template for selector matching")
				s.Expect(tmplLabels).To(gomega.HaveKeyWithValue("cost-center", "1234"))
				// Baseline ObjectMeta labels also propagate.
				s.Expect(tmplLabels).To(gomega.HaveKeyWithValue(
					constants.InferenceServicePodLabelKey, s.isvc.Name),
					"existing ObjectMeta labels must still propagate alongside ComponentExt")
			},
		},
		// With no Component annotations or labels the template carries only
		// the ObjectMeta content: no empty maps, no nil dereference in the
		// merge.
		{
			name: "NilComponentAnnotationsAndLabels_NoRegression",
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(s.isvc.Spec.Engine.Annotations).To(gomega.BeNil(),
					"sanity: baseline fixture has no per-Component annotations")
				s.Expect(s.isvc.Spec.Engine.Labels).To(gomega.BeNil(),
					"sanity: baseline fixture has no per-Component labels")

				s.Expect(got.Spec.Runners).To(gomega.HaveLen(1))
				// Only the minimalParams ObjectMeta content lands on the template.
				s.Expect(got.Spec.Runners[0].Template.ObjectMeta.Labels).To(gomega.HaveKeyWithValue(
					constants.InferenceServicePodLabelKey, s.isvc.Name),
					"baseline ObjectMeta labels must still propagate when ComponentExt is empty")
				s.Expect(got.Spec.Runners[0].Template.ObjectMeta.Annotations).To(gomega.HaveKeyWithValue(
					"ome.io/some-annotation", "value"),
					"baseline ObjectMeta annotations must still propagate when ComponentExt is empty")
			},
		},
		// On a multi-pod Component the annotations and labels reach both the
		// leader and the worker template; the renderer reads each for its own
		// pods.
		{
			name: "ComponentExt_PropagatesToBothRunners",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Annotations = map[string]string{
					"test.ome.io/rollout-trigger": "2026-05-29T04:05:06Z",
				}
				isvc.Spec.Engine.Labels = map[string]string{
					"team": "ml-platform",
				}
			},
			params: threeWorkers,
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Runners).To(gomega.HaveLen(2))
				for _, r := range got.Spec.Runners {
					s.Expect(r.Template.ObjectMeta.Annotations).To(gomega.HaveKeyWithValue(
						"test.ome.io/rollout-trigger", "2026-05-29T04:05:06Z"),
						"runner %q template must carry per-Component rollout-trigger annotation", r.Name)
					s.Expect(r.Template.ObjectMeta.Labels).To(gomega.HaveKeyWithValue(
						"team", "ml-platform"),
						"runner %q template must carry per-Component team label", r.Name)
				}
			},
		},
		// When ObjectMeta and the Component declare the same key, the
		// Component's value wins, the same order the dispatch site merges in.
		{
			name: "ComponentExt_OverridesObjectMetaOnCollision",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Annotations = map[string]string{
					"ome.io/some-annotation": "from-component-ext",
				}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				// minimalParams sets ObjectMeta.Annotations["ome.io/some-annotation"] to "value".
				s.Expect(got.Spec.Runners).To(gomega.HaveLen(1))
				s.Expect(got.Spec.Runners[0].Template.ObjectMeta.Annotations).To(gomega.HaveKeyWithValue(
					"ome.io/some-annotation", "from-component-ext"),
					"ComponentExt annotation MUST win over ObjectMeta on key collision (matches engine.go merge order)")
			},
		},
		// A changed Component annotation reaches the live replica's template
		// on the next projection: this is the rollout trigger that needs no
		// image change.
		{
			name: "ComponentAnnotationUpdate_RepatchesTemplate",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Annotations = map[string]string{
					"test.ome.io/rollout-trigger": "initial",
				}
			},
			check: func(s *projection, first *v1beta1.InferenceReplica) {
				s.Expect(first.Spec.Runners[0].Template.ObjectMeta.Annotations).To(gomega.HaveKeyWithValue(
					"test.ome.io/rollout-trigger", "initial"),
					"sanity: first projection lands the initial value")

				s.isvc.Spec.Engine.Annotations["test.ome.io/rollout-trigger"] = "bumped"
				second := s.project(s.params())
				s.Expect(second.Spec.Runners[0].Template.ObjectMeta.Annotations).To(gomega.HaveKeyWithValue(
					"test.ome.io/rollout-trigger", "bumped"),
					"annotation bump must repatch the IR runner template — "+
						"this is the canonical no-image-bump rollout trigger")
			},
		},
		// The resolved autoscaler lands on the replica whole at create time;
		// the autoscaler dispatch reads it from there.
		{
			name:   "PropagatesResolvedAutoscaler",
			params: func(p *Params) { p.ResolvedAutoscaler = autoscalerBlockA() },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Autoscaler).NotTo(gomega.BeNil(),
					"non-nil p.ResolvedAutoscaler must land on ir.Spec.Autoscaler at Create — "+
						"the autoscaler dispatch reads this field")
				s.Expect(got.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockA()),
					"projection must be deep-equal — Class + Keda + HPA all preserved verbatim")
			},
		},
		// A different resolved autoscaler replaces the whole block, never
		// merges into it, so the replica is never half of each.
		{
			name:   "UpdateAutoscalerRepatchesIR",
			params: func(p *Params) { p.ResolvedAutoscaler = autoscalerBlockA() },
			check: func(s *projection, first *v1beta1.InferenceReplica) {
				s.Expect(first.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockA()),
					"sanity: first projection lands block A")

				p2 := s.params()
				p2.ResolvedAutoscaler = autoscalerBlockB()
				second := s.project(p2)
				s.Expect(second.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockB()),
					"second projection must REPLACE the whole block — not merge — so block B fully wins")
				s.Expect(second.Spec.Autoscaler.Class).To(gomega.Equal(v1beta1.AutoscalerHPA),
					"Class must flip from KEDA to HPA")
				s.Expect(second.Spec.Autoscaler.Keda).To(gomega.BeNil(),
					"Keda block must be cleared — block B doesn't have one")
				s.Expect(second.Spec.Autoscaler.HPA).NotTo(gomega.BeNil(),
					"HPA block must be set — block B has one")
			},
		},
		// No resolved autoscaler projects no block: no panic, no empty
		// {Class: ""} the dispatch cannot read.
		{
			name: "NilResolvedAutoscaler_NoRegression",
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Autoscaler).To(gomega.BeNil(),
					"nil ResolvedAutoscaler must project to nil ir.Spec.Autoscaler — "+
						"no spurious empty block")
			},
		},
		// Under an autoscaler the replica's spec.replicas belongs to the
		// autoscaler: a re-projection keeps the count it wrote through the
		// scale subresource instead of putting MinReplicas back.
		{
			name:   "AutoscalerManaged_PreservesLiveReplicas",
			params: func(p *Params) { p.ResolvedAutoscaler = hpaAutoscalerBlock() },
			check: func(s *projection, created *v1beta1.InferenceReplica) {
				s.Expect(created.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*created.Spec.Replicas).To(gomega.Equal(int32(2)),
					"create must stamp MinReplicas as the initial desired count")

				// The autoscaler scales the replica to 8 through /scale.
				const scaledReplicas int32 = 8
				created.Spec.Replicas = ptr.To(scaledReplicas)
				s.Expect(s.client.Update(context.Background(), created)).To(gomega.Succeed())

				p2 := s.params()
				p2.ResolvedAutoscaler = hpaAutoscalerBlock()
				after := s.project(p2)
				s.Expect(after.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*after.Spec.Replicas).To(gomega.Equal(scaledReplicas),
					"autoscaler-managed Component must PRESERVE the live (autoscaler-written) "+
						"spec.replicas across reconciles -- re-stamping MinReplicas clobbers HPA/KEDA")
			},
		},
		// With autoscaling off the InferenceService owns the count: a drifted
		// spec.replicas goes back to MinReplicas on the next projection.
		{
			name: "AutoscalingOff_AppliesMinReplicas",
			params: func(p *Params) {
				p.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}
			},
			check: func(s *projection, created *v1beta1.InferenceReplica) {
				s.Expect(*created.Spec.Replicas).To(gomega.Equal(int32(2)),
					"create must stamp MinReplicas")

				// A stale manual edit moves the count with no autoscaler running.
				created.Spec.Replicas = ptr.To(int32(9))
				s.Expect(s.client.Update(context.Background(), created)).To(gomega.Succeed())

				p2 := s.params()
				p2.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}
				after := s.project(p2)
				s.Expect(*after.Spec.Replicas).To(gomega.Equal(int32(2)),
					"autoscaling-off Component must re-apply MinReplicas -- the ISVC controller "+
						"owns the count when no autoscaler drives /scale")
			},
		},
		// A nil resolved block counts as autoscaling off: an update puts
		// MinReplicas back, since no autoscaler could have written /scale.
		{
			name: "NilResolvedAutoscaler_AppliesMinReplicasOnUpdate",
			check: func(s *projection, created *v1beta1.InferenceReplica) {
				created.Spec.Replicas = ptr.To(int32(5))
				s.Expect(s.client.Update(context.Background(), created)).To(gomega.Succeed())

				after := s.project(s.params())
				s.Expect(*after.Spec.Replicas).To(gomega.Equal(int32(2)),
					"nil ResolvedAutoscaler is autoscaling-off -- update must re-apply MinReplicas")
			},
		},
		// Even under an autoscaler the first projection writes MinReplicas:
		// nothing could have scaled a replica that did not exist.
		{
			name:   "AutoscalerManaged_CreateStampsMinReplicas",
			params: func(p *Params) { p.ResolvedAutoscaler = hpaAutoscalerBlock() },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Replicas).NotTo(gomega.BeNil())
				s.Expect(*got.Spec.Replicas).To(gomega.Equal(int32(2)),
					"autoscaler-managed create must still stamp MinReplicas as the initial count")
			},
		},
		// The stored block is a copy of the resolved one: a later edit of the
		// input does not show in the store.
		{
			name:   "AutoscalerProjection_DeepCopies",
			params: func(p *Params) { p.ResolvedAutoscaler = autoscalerBlockA() },
			check: func(s *projection, _ *v1beta1.InferenceReplica) {
				s.input.ResolvedAutoscaler.Class = v1beta1.AutoscalerNone
				s.input.ResolvedAutoscaler.Keda.Triggers[0].Type = "mutated"

				got2 := s.live()
				s.Expect(got2.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockA()),
					"post-projection input mutation must NOT leak into the stored IR — "+
						"ir.Spec.Autoscaler must be a deep copy of p.ResolvedAutoscaler")
			},
		},
		// The replica records the parent's object-level annotation keys that
		// are not revision inputs, minus any key the Component declares too.
		{
			name: "StampsRevisionExcludedAnnotations",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Annotations = map[string]string{
					"editor.example.com/resource-version": "v1beta1",
					"delivery.example.com/tracking-id":    "app:ome",
					"ome.io/rollout-nonce":                "7", // declared on component -> excluded from the list
				}
				isvc.Spec.Engine.Annotations = map[string]string{
					"ome.io/rollout-nonce": "7",
				}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Annotations).To(gomega.HaveKeyWithValue(
					constants.RevisionExcludedAnnotationKeysAnnotationKey,
					"delivery.example.com/tracking-id,editor.example.com/resource-version"),
					"projector records inherited ISVC annotation keys but not the "+
						"component-declared ome.io/rollout-nonce")
			},
		},
		// An annotation another writer put on the replica survives the next
		// projection beside the projector's own.
		{
			name: "PreservesReleaseHeldRevisionAnnotation",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Annotations = map[string]string{"editor.example.com/resource-version": "v1beta1"}
			},
			check: func(s *projection, ir *v1beta1.InferenceReplica) {
				ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = "blocked-revision"
				s.Expect(s.client.Update(context.Background(), ir)).To(gomega.Succeed())

				updated := s.project(s.params())
				s.Expect(updated.Annotations).To(gomega.HaveKeyWithValue(
					constants.ReleaseHeldRevisionAnnotationKey, "blocked-revision"))
				s.Expect(updated.Annotations).To(gomega.HaveKeyWithValue(
					constants.RevisionExcludedAnnotationKeysAnnotationKey,
					"editor.example.com/resource-version"))
			},
		},
		// A parent with no object annotations gets no excluded-keys
		// annotation at all.
		{
			name: "NoISVCAnnotations_NoExcludeStamp",
			isvc: func(isvc *v1beta1.InferenceService) { isvc.Annotations = nil },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Annotations).NotTo(gomega.HaveKey(
					constants.RevisionExcludedAnnotationKeysAnnotationKey),
					"no ISVC object annotations -> no exclude stamp")
			},
		},
		// lifecycle.minReadySeconds projects onto the top-level field the
		// workload engine reads: unset is 0, a value is copied, and clearing
		// it projects 0 again.
		{
			name: "ProjectsMinReadySeconds",
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.MinReadySeconds).To(gomega.Equal(int32(0)),
					"unset lifecycle.minReadySeconds must project to 0 (Available as soon as Ready)")

				s.isvc.Spec.Engine.Lifecycle.MinReadySeconds = ptr.To(int32(20))
				got = s.project(s.params())
				s.Expect(got.Spec.MinReadySeconds).To(gomega.Equal(int32(20)),
					"authored lifecycle.minReadySeconds must project onto IR spec.minReadySeconds")
				s.Expect(got.Spec.Lifecycle).NotTo(gomega.BeNil())
				s.Expect(got.Spec.Lifecycle.MinReadySeconds).To(gomega.HaveValue(gomega.Equal(int32(20))),
					"the lifecycle block keeps the field too")

				s.isvc.Spec.Engine.Lifecycle.MinReadySeconds = nil
				got = s.project(s.params())
				s.Expect(got.Spec.MinReadySeconds).To(gomega.Equal(int32(0)),
					"clearing the field must re-project 0 rather than keep the stale window")
			},
		},
		// The canary partition travels on spec.pacing.partition while the
		// user's rollingUpdate partition is copied as written; no canary
		// means no pacing block, and an explicit 0 is still a projected value.
		{
			name: "ProjectsPacingPartition",
			isvc: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{
					RollingUpdate: &v1beta1.RollingUpdate{Partition: ptr.To(int32(1))},
				}
			},
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Pacing).To(gomega.BeNil(), "no canary must project no pacing block")
				s.Expect(got.Spec.Lifecycle.UpdateStrategy.RollingUpdate.Partition).To(gomega.HaveValue(gomega.Equal(int32(1))))

				// A canary step: partition 2 (of MinReplicas=2 the step holds both).
				step := s.params()
				step.PacingPartition = fixedPartition(2)
				got = s.project(step)
				s.Expect(got.Spec.Pacing).NotTo(gomega.BeNil())
				s.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(2))),
					"the canary partition must travel on spec.pacing.partition")
				s.Expect(got.Spec.Lifecycle.UpdateStrategy.RollingUpdate.Partition).To(gomega.HaveValue(gomega.Equal(int32(1))),
					"the user's rollingUpdate.partition must survive the canary untouched")

				// The final step releases with an explicit 0, still on the pacing block.
				release := s.params()
				release.PacingPartition = fixedPartition(0)
				got = s.project(release)
				s.Expect(got.Spec.Pacing).NotTo(gomega.BeNil())
				s.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(0))),
					"an explicit 0 is a projected value, distinct from no canary")

				// Canary gone: the pacing block is removed, the user partition stays.
				got = s.project(s.params())
				s.Expect(got.Spec.Pacing).To(gomega.BeNil(), "no canary must clear the projected partition")
				s.Expect(got.Spec.Lifecycle.UpdateStrategy.RollingUpdate.Partition).To(gomega.HaveValue(gomega.Equal(int32(1))))
			},
		},
		// The rollback target the canary executor writes on the pacing block
		// outlives every re-projection of the partition, a partition of 0
		// included; only a projection with no canary at all drops it with the
		// block.
		{
			name:   "RollbackTargetLivesWhileACanaryGoverns",
			params: func(p *Params) { p.PacingPartition = fixedPartition(1) },
			check: func(s *projection, live *v1beta1.InferenceReplica) {
				// The executor writes a rollback target on the live replica.
				live.Spec.Pacing.RollbackToRevision = ptr.To("llama-engine-stable")
				s.Expect(s.client.Update(context.Background(), live)).To(gomega.Succeed())

				// Rollback releases the hold (partition 0); the target must remain.
				release := s.params()
				release.PacingPartition = fixedPartition(0)
				got := s.project(release)
				s.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(0))))
				s.Expect(got.Spec.Pacing.RollbackToRevision).To(gomega.HaveValue(gomega.Equal("llama-engine-stable")),
					"while a canary governs the Component the rollback target is the executor's to clear")

				// No canary at all: the target goes with the partition and the
				// block collapses, so the Component follows its own spec.
				got = s.project(s.params())
				s.Expect(got.Spec.Pacing).To(gomega.BeNil(),
					"a Component no canary governs must not keep a rollback target left behind by one")
			},
		},
		// A partition above the replica count is written as the count:
		// holding every Instance is the same hold, and the webhook refuses
		// more.
		{
			name:   "PacingPartitionCappedAtReplicas",
			params: func(p *Params) { p.PacingPartition = fixedPartition(5) },
			check: func(s *projection, got *v1beta1.InferenceReplica) {
				s.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(2))),
					"partition must be capped at the projected replica count")
			},
		},
		// Re-projecting the same pacing partition writes nothing.
		{
			name:   "UnchangedPacingPartition_NoWrite",
			params: func(p *Params) { p.PacingPartition = fixedPartition(1) },
			check: func(s *projection, _ *v1beta1.InferenceReplica) {
				before := s.patches.Count()
				again := s.params()
				again.PacingPartition = fixedPartition(1)
				s.project(again)
				s.Expect(s.patches.Count()-before).To(gomega.Equal(0), "an unchanged pacing partition must not write")
			},
		},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			runEnsureCase(t, row)
		})
	}
}

// TestInferenceReplicaName_FormatPins pins the canonical IR name
// shape used by the projector + the IR controller for revision /
// service / pod naming.
func TestInferenceReplicaName_FormatPins(t *testing.T) {
	g := gomega.NewWithT(t)
	g.Expect(InferenceReplicaName("llama", v1beta1.EngineComponent)).To(gomega.Equal("llama-engine"))
	g.Expect(InferenceReplicaName("llama", v1beta1.DecoderComponent)).To(gomega.Equal("llama-decoder"))
	g.Expect(InferenceReplicaName("llama", v1beta1.RouterComponent)).To(gomega.Equal("llama-router"))
}

// TestObjectScopedAnnotationKeys verifies that component annotations remain revision inputs.
func TestObjectScopedAnnotationKeys(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	isvc.Annotations = map[string]string{
		"editor.example.com/resource-version": "v1beta1",
		"apply.example.com/state":             "{}",
		"ome.io/rollout-nonce":                "7", // also declared below
	}
	// Component metadata remains part of revision identity.
	isvc.Spec.Engine.Annotations = map[string]string{
		"ome.io/rollout-nonce": "7",
	}

	got := objectScopedAnnotationKeys(minimalParams(t, isvc, nil))
	g.Expect(got).To(gomega.Equal([]string{
		"apply.example.com/state",
		"editor.example.com/resource-version",
	}), "object-scoped keys = ISVC-object annotation keys minus component-declared keys, sorted")
}

func TestObjectScopedAnnotationKeys_NoISVCAnnotations_Nil(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	isvc.Annotations = nil
	g.Expect(objectScopedAnnotationKeys(minimalParams(t, isvc, nil))).To(gomega.BeNil())
}

// TestProjectedReplicaCarriesItsParentRef pins that a projected replica
// names the InferenceService that projects it.
func TestProjectedReplicaCarriesItsParentRef(t *testing.T) {
	isvc := baselineISVC("svc", "team-a")
	p := minimalParams(t, isvc, nil)
	ir := newInferenceReplica(p, InferenceReplicaName(isvc.Name, p.Component))
	if ir.Spec.ParentRef == nil || ir.Spec.ParentRef.Name != "svc" {
		t.Fatalf("ParentRef = %+v, want &{Name: svc}", ir.Spec.ParentRef)
	}
	if got := ir.ParentName(); got != "svc" {
		t.Fatalf("ParentName = %q, want svc", got)
	}
}

// TestEnsureInferenceReplicaRefusesAForeignReplica pins that a standalone
// replica holding the projected name is reported and left untouched, never
// adopted.
func TestEnsureInferenceReplicaRefusesAForeignReplica(t *testing.T) {
	isvc := baselineISVC("svc", "team-a")
	standalone := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a", UID: "replica-uid"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	p := minimalParams(t, isvc, fakeclient.New(t, fakeclient.WithObjects(standalone)))
	_, err := EnsureInferenceReplica(context.Background(), p)
	if err == nil || !strings.Contains(err.Error(), "not projected by InferenceService") {
		t.Fatalf("expected a foreign-replica error, got %v", err)
	}
	fresh := &v1beta1.InferenceReplica{}
	if gerr := p.Client.Get(context.Background(), client.ObjectKeyFromObject(standalone), fresh); gerr != nil {
		t.Fatalf("get: %v", gerr)
	}
	if fresh.Spec.ParentRef != nil || len(fresh.OwnerReferences) != 0 {
		t.Fatalf("the standalone replica must be left untouched, got parentRef=%v owners=%v", fresh.Spec.ParentRef, fresh.OwnerReferences)
	}
}

// TestProjectedBy pins which live replicas the projector treats as its own:
// one this InferenceService controls, or one with no controller that names
// it as parent. Any other controller, including a same-named
// InferenceService with another UID, keeps the replica out of reach.
func TestProjectedBy(t *testing.T) {
	isvc := baselineISVC("svc", "team-a")
	parent := &v1beta1.ParentReference{Name: "svc"}
	cases := []struct {
		name   string
		owner  *metav1.OwnerReference
		parent *v1beta1.ParentReference
		want   bool
	}{
		{name: "controlled by this InferenceService", owner: metav1.NewControllerRef(isvc, isvcGVK), parent: parent, want: true},
		{name: "no controller and a matching parentRef", parent: parent, want: true},
		{name: "no controller and no parentRef", want: false},
		{name: "no controller and a parentRef naming another InferenceService", parent: &v1beta1.ParentReference{Name: "other"}, want: false},
		{
			name:   "controlled by a Deployment",
			owner:  &metav1.OwnerReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "svc", UID: "deployment-uid", Controller: ptr.To(true)},
			parent: parent,
			want:   false,
		},
		{
			name:   "controlled by a same-named InferenceService with another UID",
			owner:  &metav1.OwnerReference{APIVersion: isvcGVK.GroupVersion().String(), Kind: isvcGVK.Kind, Name: "svc", UID: "old-uid", Controller: ptr.To(true)},
			parent: parent,
			want:   false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ir := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: "svc-engine", Namespace: "team-a"},
				Spec:       v1beta1.InferenceReplicaSpec{ParentRef: tc.parent, Component: v1beta1.EngineComponent},
			}
			if tc.owner != nil {
				ir.OwnerReferences = []metav1.OwnerReference{*tc.owner}
			}
			if got := projectedBy(ir, isvc); got != tc.want {
				t.Fatalf("projectedBy = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestEnsureInferenceReplicaWaitsForAPreviousIncarnation pins that a replica
// still controlled by a deleted InferenceService of the same name is
// reported as awaiting removal, not as a name to change, and left untouched.
func TestEnsureInferenceReplicaWaitsForAPreviousIncarnation(t *testing.T) {
	isvc := baselineISVC("svc", "team-a")
	isvc.UID = "new-uid"
	previous := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "svc-engine",
			Namespace: "team-a",
			UID:       "replica-uid",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: isvcGVK.GroupVersion().String(),
				Kind:       isvcGVK.Kind,
				Name:       "svc",
				UID:        "old-uid",
				Controller: ptr.To(true),
			}},
		},
		Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: "svc"}, Component: v1beta1.EngineComponent},
	}
	p := minimalParams(t, isvc, fakeclient.New(t, fakeclient.WithObjects(previous)))
	before := &v1beta1.InferenceReplica{}
	if gerr := p.Client.Get(context.Background(), client.ObjectKeyFromObject(previous), before); gerr != nil {
		t.Fatalf("get: %v", gerr)
	}

	_, err := EnsureInferenceReplica(context.Background(), p)
	if err == nil || !strings.Contains(err.Error(), "still belongs to a previous InferenceService") || !strings.Contains(err.Error(), "old-uid") {
		t.Fatalf("expected a previous-incarnation error naming old-uid, got %v", err)
	}
	fresh := &v1beta1.InferenceReplica{}
	if gerr := p.Client.Get(context.Background(), client.ObjectKeyFromObject(previous), fresh); gerr != nil {
		t.Fatalf("get: %v", gerr)
	}
	if fresh.ResourceVersion != before.ResourceVersion || fresh.OwnerReferences[0].UID != "old-uid" {
		t.Fatalf("the previous incarnation's replica must be left untouched, got resourceVersion %s (was %s) owners=%v",
			fresh.ResourceVersion, before.ResourceVersion, fresh.OwnerReferences)
	}
}

// TestEnsureInferenceReplicaWaitsForADeletingReplica pins that a replica
// already being deleted is reported as awaiting removal, not as a name to
// change, and left untouched.
func TestEnsureInferenceReplicaWaitsForADeletingReplica(t *testing.T) {
	isvc := baselineISVC("svc", "team-a")
	deletedAt := metav1.Now()
	deleting := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "svc-engine",
			Namespace:         "team-a",
			UID:               "replica-uid",
			DeletionTimestamp: &deletedAt,
			// The fake client stores a deleting object only while a finalizer holds it.
			Finalizers: []string{"ome.io/ir-teardown"},
		},
		Spec: v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	p := minimalParams(t, isvc, fakeclient.New(t, fakeclient.WithObjects(deleting)))
	before := &v1beta1.InferenceReplica{}
	if gerr := p.Client.Get(context.Background(), client.ObjectKeyFromObject(deleting), before); gerr != nil {
		t.Fatalf("get: %v", gerr)
	}

	_, err := EnsureInferenceReplica(context.Background(), p)
	if err == nil || !strings.Contains(err.Error(), "is being deleted") || strings.Contains(err.Error(), "rename") ||
		strings.Contains(err.Error(), "previous InferenceService") {
		t.Fatalf("expected an awaiting-deletion error, got %v", err)
	}
	fresh := &v1beta1.InferenceReplica{}
	if gerr := p.Client.Get(context.Background(), client.ObjectKeyFromObject(deleting), fresh); gerr != nil {
		t.Fatalf("get: %v", gerr)
	}
	if fresh.ResourceVersion != before.ResourceVersion {
		t.Fatalf("the deleting replica must be left untouched, got resourceVersion %s (was %s)", fresh.ResourceVersion, before.ResourceVersion)
	}
}

// fixedPartition is a partition resolver that projects n whatever replica
// count the projection stamps.
func fixedPartition(n int32) PartitionResolver {
	return func(int32) *int32 { return ptr.To(n) }
}

// The coordinator sets the replica count for a component that scales with another.

func TestCoordinatorFollowerPreservesDesiredCount(t *testing.T) {
	minimum := 1
	five := int32(5)
	params := Params{ComponentExt: &v1beta1.ComponentExtensionSpec{MinReplicas: &minimum}, CoordinatorFollower: true}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "1"}}
	ir.Spec.Replicas = &five
	if got := desiredReplicas(ir, params); got == nil || *got != five {
		t.Fatalf("coordinator follower count = %v; want 5", got)
	}
	params.CoordinatorFollower = false
	if got := desiredReplicas(ir, params); got == nil || *got != 1 {
		t.Fatalf("fixed-count projection = %v; want 1", got)
	}
	params.CoordinatorFollower = true
	ir.ResourceVersion = ""
	if got := desiredReplicas(ir, params); got == nil || *got != 1 {
		t.Fatalf("initial projection = %v; want floor 1", got)
	}
	// Scale-down preserves the lower desired count just as scale-up does.
	ir.ResourceVersion = "2"
	two := int32(2)
	ir.Spec.Replicas = &two
	if got := desiredReplicas(ir, params); got == nil || *got != 2 {
		t.Fatalf("decreased follower count = %v; want 2", got)
	}
}

// A follower's count is the coordinator's target, on update and on create,
// and the canary partition is sized against that count in the same spec.
func TestCoordinatorTargetIsWrittenBesideItsPartition(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("pair", "serving")
	c := fakeclient.New(t)
	key := types.NamespacedName{Name: "pair-engine", Namespace: "serving"}
	// A 25 percent step holds every Instance but the quarter it stages.
	quarterStep := func(replicas int32) *int32 { return ptr.To(replicas - (replicas+3)/4) }

	created := minimalParams(t, isvc, c)
	created.CoordinatorFollower = true
	created.CoordinatorTarget = ptr.To(int32(8))
	created.PacingPartition = quarterStep
	_, err := EnsureInferenceReplica(context.Background(), created)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(8))), "a follower is created at the coordinator's count")
	g.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(6))))

	doubled := minimalParams(t, isvc, c)
	doubled.CoordinatorFollower = true
	doubled.CoordinatorTarget = ptr.To(int32(16))
	doubled.PacingPartition = quarterStep
	_, err = EnsureInferenceReplica(context.Background(), doubled)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(16))))
	g.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(12))),
		"the partition is sized against the count carried in the same write")

	held := minimalParams(t, isvc, c)
	held.CoordinatorFollower = true
	held.PacingPartition = quarterStep
	_, err = EnsureInferenceReplica(context.Background(), held)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(16))), "with no target the follower keeps its count")
	g.Expect(got.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(12))))

	// A target reaches only a Component the coordinator owns.
	unowned := minimalParams(t, isvc, c)
	unowned.CoordinatorTarget = ptr.To(int32(3))
	_, err = EnsureInferenceReplica(context.Background(), unowned)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(*isvc.Spec.Engine.MinReplicas))),
		"a Component the coordinator does not own is projected from its declared minimum")
}

// A Component that stopped following keeps the count it carries under
// autoscaler class None; the same Component with nothing marking it released
// is written from its minReplicas, and a fresh replica starts there.
func TestReleasedFollowerKeepsItsLiveCount(t *testing.T) {
	minimum := 2
	twelve := int32(12)
	params := Params{ComponentExt: &v1beta1.ComponentExtensionSpec{MinReplicas: &minimum},
		ResolvedAutoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone}, FollowerReleased: true}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "1"}}
	ir.Spec.Replicas = &twelve
	if got := ptr.Deref(desiredReplicas(ir, params), -1); got != 12 {
		t.Fatalf("released follower count = %d; want the 12 it carries", got)
	}
	params.FollowerReleased = false
	if got := ptr.Deref(desiredReplicas(ir, params), -1); got != 2 {
		t.Fatalf("fixed-count projection = %d; want minReplicas 2", got)
	}
	params.FollowerReleased = true
	ir.ResourceVersion = ""
	if got := ptr.Deref(desiredReplicas(ir, params), -1); got != 2 {
		t.Fatalf("initial projection = %d; want minReplicas 2", got)
	}
}

// Placement settings govern the minimum replica count.

func TestPlacementFloorProjection(t *testing.T) {
	for _, existing := range []bool{false, true} {
		t.Run(map[bool]string{false: "initial projection", true: "standing projection"}[existing], func(t *testing.T) {
			for _, tt := range []struct {
				name                   string
				floor                  *int
				local, router, wantErr bool
			}{
				{name: "accepted floor", floor: ptr.To(2)},
				{name: "larger floor", floor: ptr.To(3), wantErr: true},
				{name: "smaller floor", floor: ptr.To(1), wantErr: true},
				{name: "unresolved floor", wantErr: true},
				{name: "component absent from authority", floor: ptr.To(2), router: true, wantErr: true},
				{name: "local floor remains independent", floor: ptr.To(3), local: true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					service := baselineISVC("service-a", "team-a")
					if !tt.local {
						service.Labels = map[string]string{constants.PlacementOrigin: "source-a"}
					}
					cl := fakeclient.New(t)
					p := minimalParams(t, service, cl)
					var before *v1beta1.InferenceReplica
					if existing {
						var err error
						before, err = EnsureInferenceReplica(t.Context(), p)
						if err != nil {
							t.Fatal(err)
						}
					}
					policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true,
						ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 2}}}
					raw, err := protocol.Encode(policy)
					if err != nil {
						t.Fatal(err)
					}
					service.Annotations = map[string]string{constants.PlacementExecution: raw}
					p.ComponentExt.MinReplicas = tt.floor
					if tt.router {
						p.Component = v1beta1.RouterComponent
					}
					_, err = EnsureInferenceReplica(t.Context(), p)
					if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
						t.Fatalf("projection: %s: %v", diff, err)
					}
					list := &v1beta1.InferenceReplicaList{}
					if err := cl.List(t.Context(), list, client.InNamespace(service.Namespace)); err != nil {
						t.Fatal(err)
					}
					if tt.wantErr {
						var want []v1beta1.InferenceReplica
						if before != nil {
							want = []v1beta1.InferenceReplica{*before}
						}
						if len(list.Items) == 0 {
							list.Items = nil
						}
						if diff := cmp.Diff(want, list.Items); diff != "" {
							t.Fatalf("rejected projection changed workloads: %s", diff)
						}
					} else {
						if diff := cmp.Diff(1, len(list.Items)); diff != "" {
							t.Fatal(diff)
						}
						want := policy
						if tt.local {
							want = nil
						}
						if diff := cmp.Diff(want, list.Items[0].Spec.PlacementExecution); diff != "" {
							t.Fatal(diff)
						}
					}
				})
			}
		})
	}
}

func TestZeroFloorProjectionScope(t *testing.T) {
	for _, derived := range []bool{false, true} {
		t.Run(map[bool]string{false: "local service", true: "placement member"}[derived], func(t *testing.T) {
			for _, tt := range []struct {
				name                        string
				requested                   *int32
				want                        int32
				controllerOwned, policyHeld bool
			}{
				{name: "initial zero floor"},
				{name: "external growth", requested: ptr.To[int32](3), want: 3},
				{name: "external scale to zero", requested: ptr.To[int32](0)},
				{name: "negative scale request", requested: ptr.To[int32](-1)},
				{name: "controller owns zero floor", controllerOwned: true, requested: ptr.To[int32](3)},
				{name: "held autoscaler preserves growth", policyHeld: true, requested: ptr.To[int32](3), want: 3},
				{name: "held autoscaler preserves zero", policyHeld: true, requested: ptr.To[int32](0)},
			} {
				t.Run(tt.name, func(t *testing.T) {
					service := baselineISVC("service-a", "team-a")
					policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: service.UID, ClusterUID: "cluster-a",
						ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent}}}
					raw, err := protocol.Encode(policy)
					if err != nil {
						t.Fatal(err)
					}
					service.Annotations = map[string]string{constants.PlacementExecution: raw}
					if derived {
						service.Labels = map[string]string{constants.PlacementOrigin: string(service.UID)}
					}
					cl := fakeclient.New(t)
					p := minimalParams(t, service, cl)
					p.ComponentExt.MinReplicas = ptr.To(0)
					p.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
					if tt.controllerOwned {
						p.ResolvedAutoscaler.Class = v1beta1.AutoscalerNone
					}
					ir, err := EnsureInferenceReplica(t.Context(), p)
					if err != nil {
						t.Fatal(err)
					}
					if tt.requested != nil {
						ir.Spec.Replicas = ptr.To(*tt.requested)
						if err := cl.Update(t.Context(), ir); err != nil {
							t.Fatal(err)
						}
					}
					if tt.policyHeld {
						p.PreserveAutoscaler = true
						p.ResolvedAutoscaler = nil
					}
					got, err := EnsureInferenceReplica(t.Context(), p)
					if err != nil {
						t.Fatal(err)
					}
					wantPolicy := policy
					if !derived {
						wantPolicy = nil
					}
					if diff := cmp.Diff(wantPolicy, got.Spec.PlacementExecution); diff != "" {
						t.Fatalf("authority: %s", diff)
					}
					want := tt.want
					if !derived && want == 0 {
						want = 1
					}
					if diff := cmp.Diff(ptr.To(want), got.Spec.Replicas); diff != "" {
						t.Fatalf("scale request: %s", diff)
					}
					if diff := cmp.Diff((*int32)(nil), got.Spec.PlacementReplicaLimit); diff != "" {
						t.Fatalf("unpaused limit: %s", diff)
					}
					again, err := EnsureInferenceReplica(t.Context(), p)
					if err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(got, again); diff != "" {
						t.Fatalf("stable projection changed: %s", diff)
					}
				})
			}
		})
	}
}

// Placement settings govern which replica counts OME can write.

func TestPlacementExecutionProjection(t *testing.T) {
	for _, tt := range []struct {
		name    string
		derived bool
		edit    func(*v1beta1.PlacementExecutionPolicy)
		remove  bool
		wantErr bool
	}{
		{name: "ordinary local ignores policy"},
		{name: "same policy", derived: true},
		{name: "new policy", derived: true, edit: func(p *v1beta1.PlacementExecutionPolicy) { p.PlanID = "plan-b"; p.Revision++; p.PauseSurge = false }},
		{name: "stale policy", derived: true, edit: func(p *v1beta1.PlacementExecutionPolicy) { p.Revision-- }, wantErr: true},
		{name: "same revision conflicting plan", derived: true, edit: func(p *v1beta1.PlacementExecutionPolicy) { p.PlanID = "plan-b" }, wantErr: true},
		{name: "same revision conflicting pause", derived: true, edit: func(p *v1beta1.PlacementExecutionPolicy) { p.PauseSurge = false }, wantErr: true},
		{name: "missing policy cannot clear pause", derived: true, remove: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			service := baselineISVC("service-a", "team-a")
			policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 2, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true}
			stamp := func() {
				raw, err := protocol.Encode(policy)
				if err != nil {
					t.Fatal(err)
				}
				service.Annotations = map[string]string{constants.PlacementExecution: raw}
			}
			stamp()
			if tt.derived {
				service.Labels = map[string]string{constants.PlacementOrigin: "source-a"}
			}
			c := fakeclient.New(t)
			p := minimalParams(t, service, c)
			created, err := EnsureInferenceReplica(ctx, p)
			if err != nil {
				t.Fatal(err)
			}
			var want *v1beta1.PlacementExecutionPolicy
			if tt.derived {
				want = policy.DeepCopy()
			}
			if diff := cmp.Diff(want, created.Spec.PlacementExecution); diff != "" {
				t.Fatalf("created policy (-want +got):\n%s", diff)
			}
			if tt.edit != nil {
				tt.edit(policy)
				stamp()
			}
			if tt.remove {
				delete(service.Annotations, constants.PlacementExecution)
			}
			_, err = EnsureInferenceReplica(ctx, p)
			if (err != nil) != tt.wantErr {
				t.Fatalf("projection error = %v, want error %t", err, tt.wantErr)
			}
			stored := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(created), stored); err != nil {
				t.Fatal(err)
			}
			if tt.wantErr {
				if diff := cmp.Diff(created, stored); diff != "" {
					t.Errorf("rejected projection mutated IR (-want +got):\n%s", diff)
				}
			} else if tt.derived {
				if diff := cmp.Diff(policy, stored.Spec.PlacementExecution); diff != "" {
					t.Errorf("updated policy (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestPlacementProjectionCannotOverwriteRacingAuthority(t *testing.T) {
	ctx := context.Background()
	service := baselineISVC("service-a", "team-a")
	service.Labels = map[string]string{constants.PlacementOrigin: "source-a"}
	policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", PauseSurge: true}
	raw, err := protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	service.Annotations = map[string]string{constants.PlacementExecution: raw}
	base := fakeclient.New(t)
	created, err := EnsureInferenceReplica(ctx, minimalParams(t, service, base))
	if err != nil {
		t.Fatal(err)
	}
	policy.PlanID, policy.Revision = "plan-b", 2
	raw, err = protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	service.Annotations[constants.PlacementExecution] = raw
	newer := policy.DeepCopy()
	newer.PlanID, newer.Revision = "plan-c", 3
	injected := false
	c := fakeclient.Wrap(t, base, fakeclient.WithInterceptors(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if !injected {
			injected = true
			live := &v1beta1.InferenceReplica{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(created), live); err != nil {
				return err
			}
			live.Spec.PlacementExecution = newer.DeepCopy()
			if err := c.Update(ctx, live); err != nil {
				return err
			}
		}
		return c.Patch(ctx, obj, patch, opts...)
	}}))
	if _, err := EnsureInferenceReplica(ctx, minimalParams(t, service, c)); err == nil {
		t.Fatal("expected racing authority rejection")
	}
	stored := &v1beta1.InferenceReplica{}
	if err := base.Get(ctx, client.ObjectKeyFromObject(created), stored); err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(newer, stored.Spec.PlacementExecution); diff != "" {
		t.Errorf("authority regressed (-want +got):\n%s", diff)
	}
}

func TestPlacementReplicaLimitPreservesScaleRequests(t *testing.T) {
	for _, tt := range []struct {
		name      string
		requested int32
		floor     int
		release   bool
		want      *int32
	}{
		{name: "existing committed demand", requested: 5, floor: 2, want: ptr.To[int32](5)},
		{name: "autoscaler increase stays deferred", requested: 8, floor: 2, want: ptr.To[int32](5)},
		{name: "autoscaler decrease releases reservation", requested: 3, floor: 2, want: ptr.To[int32](3)},
		{name: "placement floor can increase reservation", requested: 8, floor: 6, want: ptr.To[int32](6)},
		{name: "placement floor protects against stale scaler", requested: 1, floor: 2, want: ptr.To[int32](2)},
		{name: "release clears growth limit", requested: 8, floor: 2, release: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service := baselineISVC("service-a", "team-a")
			service.Labels = map[string]string{constants.PlacementOrigin: string(service.UID)}
			policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: service.UID, ClusterUID: "cluster-a"}
			stamp := func() {
				raw, err := protocol.Encode(policy)
				if err != nil {
					t.Fatal(err)
				}
				service.Annotations = map[string]string{constants.PlacementExecution: raw}
			}
			stamp()
			c := fakeclient.New(t)
			p := minimalParams(t, service, c)
			p.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
			ir, err := EnsureInferenceReplica(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			ir.Spec.Replicas = ptr.To[int32](5)
			if err := c.Update(t.Context(), ir); err != nil {
				t.Fatal(err)
			}
			policy.PlanID, policy.Revision, policy.PauseSurge = "plan-b", 2, true
			stamp()
			ir, err = EnsureInferenceReplica(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(ptr.To[int32](5), ir.Spec.PlacementReplicaLimit); diff != "" {
				t.Fatal(diff)
			}
			ir.Spec.Replicas = ptr.To(tt.requested)
			if err := c.Update(t.Context(), ir); err != nil {
				t.Fatal(err)
			}
			p.ComponentExt.MinReplicas = ptr.To(tt.floor)
			if tt.release || tt.floor != 2 {
				policy.PlanID, policy.Revision = "plan-c", 3
				policy.PauseSurge = !tt.release
				stamp()
			}
			got, err := EnsureInferenceReplica(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.want, got.Spec.PlacementReplicaLimit); diff != "" {
				t.Errorf("limit (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(ptr.To(tt.requested), got.Spec.Replicas); diff != "" {
				t.Errorf("autoscaler request changed:\n%s", diff)
			}
			again, err := EnsureInferenceReplica(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(got, again); diff != "" {
				t.Errorf("stable projection changed:\n%s", diff)
			}
		})
	}
}

func TestPlacementPauseRequiresResolvedFloor(t *testing.T) {
	for i, floor := range []*int{nil, ptr.To(0), ptr.To(-1)} {
		t.Run([]string{"omitted", "zero", "negative"}[i], func(t *testing.T) {
			service := baselineISVC("service-a", "team-a")
			service.Labels = map[string]string{constants.PlacementOrigin: string(service.UID)}
			raw, err := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: service.UID, ClusterUID: "cluster-a", PauseSurge: true})
			if err != nil {
				t.Fatal(err)
			}
			service.Annotations = map[string]string{constants.PlacementExecution: raw}
			c := fakeclient.New(t)
			p := minimalParams(t, service, c)
			p.ComponentExt.MinReplicas = floor
			if _, err := EnsureInferenceReplica(t.Context(), p); err == nil {
				t.Fatal("unresolved floor accepted")
			}
			list := &v1beta1.InferenceReplicaList{}
			if err := c.List(t.Context(), list); err != nil {
				t.Fatal(err)
			}
			if len(list.Items) != 0 {
				t.Fatal("unresolved floor created an IR")
			}
		})
	}
}

// A changed replica requires a fresh read before OME writes it.

// twoReaderProjection is a projection whose cache and live reader are two
// stores: the live store holds the replica the apiserver holds, the cache
// store the copy the informer shows this pass, with the live reads and the
// writes counted.
type twoReaderProjection struct {
	isvc      *v1beta1.InferenceService
	key       types.NamespacedName
	live      client.WithWatch
	liveReads *fakeclient.Calls
	writes    *fakeclient.Calls
}

// newTwoReaderProjection projects the service's engine once onto the live
// store, so the store holds the replica as the projector writes it.
func newTwoReaderProjection(t *testing.T) *twoReaderProjection {
	t.Helper()
	g := gomega.NewWithT(t)
	isvc := baselineISVC("example", "prod")
	liveReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceReplica{})
	writes := fakeclient.CountingWrites()
	live := fakeclient.New(t, liveReads, writes)
	_, err := EnsureInferenceReplica(context.Background(), minimalParams(t, isvc, live))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	return &twoReaderProjection{
		isvc:      isvc,
		key:       types.NamespacedName{Name: InferenceReplicaName(isvc.Name, v1beta1.EngineComponent), Namespace: isvc.Namespace},
		live:      live,
		liveReads: liveReads,
		writes:    writes,
	}
}

// stored reads the replica the live store holds.
func (s *twoReaderProjection) stored(t *testing.T) *v1beta1.InferenceReplica {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	gomega.NewWithT(t).Expect(s.live.Get(context.Background(), s.key, ir)).To(gomega.Succeed())
	return ir
}

// projectThrough projects the engine with cached as the cache and the live
// store as the live reader, and returns the replica it hands back with the
// live reads and the writes it made.
func (s *twoReaderProjection) projectThrough(t *testing.T, cached client.Client) (committed *v1beta1.InferenceReplica, liveReads, writes int, err error) {
	t.Helper()
	readsBefore, writesBefore := s.liveReads.Count(), s.writes.Count()
	p := minimalParams(t, s.isvc, cached)
	p.Reader = s.live
	committed, err = EnsureInferenceReplica(context.Background(), p)
	return committed, s.liveReads.Count() - readsBefore, s.writes.Count() - writesBefore, err
}

// cachedView is the manager's client as the projector sees it: reads come
// from the copies the cache shows, writes go to the live store.
type cachedView struct {
	client.Client
	shows client.Reader
}

func (c *cachedView) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.shows.Get(ctx, key, obj, opts...)
}

func (c *cachedView) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.shows.List(ctx, list, opts...)
}

// cacheShowing is the manager's client with a cache that shows exactly the
// objects handed in.
func (s *twoReaderProjection) cacheShowing(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	return &cachedView{Client: s.live, shows: fakeclient.New(t, fakeclient.WithObjects(objects...))}
}

// TestEnsureInferenceReplica_ReplicaAtRestIsDecidedOnTheCachedCopy holds
// that a cached copy the projection leaves unchanged is the pass's answer:
// the live object is not read, nothing is written, and the copy is handed
// back as the committed replica.
func TestEnsureInferenceReplica_ReplicaAtRestIsDecidedOnTheCachedCopy(t *testing.T) {
	g := gomega.NewWithT(t)
	s := newTwoReaderProjection(t)
	cachedCopy := s.stored(t)

	committed, liveReads, writes, err := s.projectThrough(t, s.cacheShowing(t, cachedCopy))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(liveReads).To(gomega.Equal(0), "a replica at rest on the cached copy is not read live")
	g.Expect(writes).To(gomega.Equal(0), "a replica at rest is not written")
	g.Expect(committed.Spec).To(gomega.Equal(cachedCopy.Spec), "the cached copy is the committed replica")
	g.Expect(committed.UID).To(gomega.Equal(cachedCopy.UID))
}

// TestEnsureInferenceReplica_CachedCopyBehindOwnWriteIsReadLive holds that a
// cached copy the projection would change is never the answer: the live
// object is read, and when it already carries the projection, as after a
// write of the previous pass the cache has not shown yet, nothing is
// written.
func TestEnsureInferenceReplica_CachedCopyBehindOwnWriteIsReadLive(t *testing.T) {
	g := gomega.NewWithT(t)
	s := newTwoReaderProjection(t)
	behind := s.stored(t)
	behind.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "0"

	committed, liveReads, writes, err := s.projectThrough(t, s.cacheShowing(t, behind))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(liveReads).To(gomega.Equal(1), "a cached copy that calls for a write is decided on the live object")
	g.Expect(writes).To(gomega.Equal(0), "the live object already carries the projection")
	g.Expect(committed.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]).To(gomega.Equal("1"),
		"the committed replica is the live one")
}

// TestEnsureInferenceReplica_ChangedProjectionIsWrittenFromTheLiveObject
// holds that a projection that changed is read live and patched there, with
// the cached copy out of the write.
func TestEnsureInferenceReplica_ChangedProjectionIsWrittenFromTheLiveObject(t *testing.T) {
	g := gomega.NewWithT(t)
	s := newTwoReaderProjection(t)
	cachedCopy := s.stored(t)
	s.isvc.Generation = 2

	_, liveReads, writes, err := s.projectThrough(t, s.cacheShowing(t, cachedCopy))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(liveReads).To(gomega.Equal(1))
	g.Expect(writes).To(gomega.Equal(1))
	g.Expect(s.stored(t).Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]).To(gomega.Equal("2"),
		"the live object carries the new projection")
}

// TestEnsureInferenceReplica_CachedCopyOfAnotherOwnerIsDecidedLive holds
// that a cached copy another owner controls is not an answer either way:
// the live object is read and, being this service's, projected.
func TestEnsureInferenceReplica_CachedCopyOfAnotherOwnerIsDecidedLive(t *testing.T) {
	g := gomega.NewWithT(t)
	s := newTwoReaderProjection(t)
	other := baselineISVC("other", "prod")
	otherOwned := s.stored(t)
	otherOwned.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(other, isvcGVK)}

	committed, liveReads, writes, err := s.projectThrough(t, s.cacheShowing(t, otherOwned))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(liveReads).To(gomega.Equal(1))
	g.Expect(writes).To(gomega.Equal(0))
	g.Expect(metav1.IsControlledBy(committed, s.isvc)).To(gomega.BeTrue(), "the live object is the one this service projects")
}

// TestEnsureInferenceReplica_MissingCachedCopyIsDecidedLive holds that a
// cache that does not show the replica yet is not an answer: the live object
// is read, found, and left as it is.
func TestEnsureInferenceReplica_MissingCachedCopyIsDecidedLive(t *testing.T) {
	g := gomega.NewWithT(t)
	s := newTwoReaderProjection(t)

	_, liveReads, writes, err := s.projectThrough(t, s.cacheShowing(t))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(liveReads).To(gomega.Equal(1))
	g.Expect(writes).To(gomega.Equal(0))
}

// TestProjectionBase_CopiesTheSpecAndMetadataAndSharesTheStatus holds that
// the base the projection is patched against is its own copy of what the
// projector rewrites and shares the rows: a change to the base's spec or
// labels leaves the object alone, and the patch rendered from the base
// carries the changed spec field and no status.
func TestProjectionBase_CopiesTheSpecAndMetadataAndSharesTheStatus(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := liveIR("example", "prod", 3)
	ir.Labels = map[string]string{"role": "engine"}
	ir.Spec.Replicas = new(int32)
	*ir.Spec.Replicas = 3

	base := projectionBase(ir)
	base.Labels["role"] = "edited on the base"
	*base.Spec.Replicas = 4
	g.Expect(ir.Labels["role"]).To(gomega.Equal("engine"), "the base's labels are its own")
	g.Expect(*ir.Spec.Replicas).To(gomega.Equal(int32(3)), "the base's spec is its own")
	g.Expect(&base.Status.InstanceStatuses[0]).To(gomega.BeIdenticalTo(&ir.Status.InstanceStatuses[0]), "the rows are shared, not copied")

	data, err := client.MergeFrom(base).Data(ir)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	patch := map[string]any{}
	g.Expect(json.Unmarshal(data, &patch)).To(gomega.Succeed())
	g.Expect(patch).To(gomega.HaveKey("spec"), "the patch carries the field that differs")
	g.Expect(patch).To(gomega.HaveKey("metadata"))
	g.Expect(patch).NotTo(gomega.HaveKey("status"), "the status is never part of the patch")
}

// The service supplies the desired replica specification.

// desiredSpecCase is one row of TestApplyDesiredSpec: the parent service, the
// replica the spec is written onto (a fresh one, or a live one carrying what
// an earlier pass, an operator or another controller left on it), the input,
// and what the replica must carry after the write.
type desiredSpecCase struct {
	name string
	// service edits the parent before the input is built from it.
	service func(isvc *v1beta1.InferenceService)
	// live edits the replica the spec is written onto; nil hands a fresh one.
	// A live replica carries a resource version, as one read from the store
	// does.
	live func(ir *v1beta1.InferenceReplica)
	// params edits the input of the first write.
	params func(p *Params)
	check  func(s *desiredSpec)
}

// desiredSpec is what a row's check reads and drives: the parent, the replica
// after the first write, and the input that write received.
type desiredSpec struct {
	*gomega.WithT
	isvc  *v1beta1.InferenceService
	ir    *v1beta1.InferenceReplica
	input Params
}

// again writes the spec onto the same replica once more, from the parent as
// it is now and the input edited by edit.
func (s *desiredSpec) again(edit func(p *Params)) *v1beta1.InferenceReplica {
	p := s.input
	p.ISVC = s.isvc
	if edit != nil {
		edit(&p)
	}
	applyDesiredSpec(s.ir, p, s.ir.Name)
	return s.ir
}

// countPartition is a canary resolver that holds every Instance of the count
// it is read at.
func countPartition(replicas int32) *int32 {
	return &replicas
}

// liveReplica marks the replica as one read from the store.
func liveReplica(ir *v1beta1.InferenceReplica) {
	ir.ResourceVersion = "12"
}

func runDesiredSpecCase(t *testing.T, row desiredSpecCase) {
	t.Helper()
	isvc := baselineISVC("llama", "prod")
	isvc.Generation = 4
	if row.service != nil {
		row.service(isvc)
	}
	p := minimalParams(t, isvc, nil)
	if row.params != nil {
		row.params(&p)
	}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: InferenceReplicaName(isvc.Name, p.Component), Namespace: isvc.Namespace}}
	if row.live != nil {
		liveReplica(ir)
		row.live(ir)
	}
	applyDesiredSpec(ir, p, ir.Name)
	row.check(&desiredSpec{WithT: gomega.NewWithT(t), isvc: isvc, ir: ir, input: p})
}

// desiredSpecCases hold what one write of the projected spec leaves on a
// replica, field by field: what is taken from the parent service and the
// merged component, what is kept from the live replica, what is replaced, and
// in which order the fields that depend on each other are written.
var desiredSpecCases = []desiredSpecCase{
	{
		name: "a fresh replica carries the controller-write key and the parent generation",
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Annotations).To(gomega.HaveKeyWithValue(constants.InferenceReplicaControllerWriteAnnotationKey, constants.InferenceReplicaControllerWriteAnnotationVal))
			s.Expect(s.ir.Annotations).To(gomega.HaveKeyWithValue(constants.InferenceReplicaParentGenerationAnnotationKey, "4"))
			s.Expect(s.ir.Annotations).NotTo(gomega.HaveKey(constants.RevisionExcludedAnnotationKeysAnnotationKey))
		},
	},
	{
		name: "annotations another owner wrote are kept and a label added by hand is replaced",
		live: func(ir *v1beta1.InferenceReplica) {
			ir.Annotations = map[string]string{"ome.io/release-held-revision": "rev-1", constants.InferenceReplicaParentGenerationAnnotationKey: "3"}
			ir.Labels = map[string]string{"by-hand": "yes", "managed-by": "someone"}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Annotations).To(gomega.HaveKeyWithValue("ome.io/release-held-revision", "rev-1"))
			s.Expect(s.ir.Annotations).To(gomega.HaveKeyWithValue(constants.InferenceReplicaParentGenerationAnnotationKey, "4"))
			s.Expect(s.ir.Labels).To(gomega.Equal(s.input.ObjectMeta.Labels))
			s.ir.Labels["later"] = "edit"
			s.Expect(s.input.ObjectMeta.Labels).NotTo(gomega.HaveKey("later"), "the replica's labels are a copy of the input's")
		},
	},
	{
		name: "the service annotation keys the component does not declare are recorded in order",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{"team/z": "1", "team/a": "2", "team/m": "3"}
			isvc.Spec.Engine.Annotations = map[string]string{"team/m": "3"}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Annotations).To(gomega.HaveKeyWithValue(constants.RevisionExcludedAnnotationKeysAnnotationKey, "team/a,team/z"))
		},
	},
	{
		name: "a service with no annotations left clears the record of excluded keys",
		live: func(ir *v1beta1.InferenceReplica) {
			ir.Annotations = map[string]string{constants.RevisionExcludedAnnotationKeysAnnotationKey: "team/a"}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Annotations).NotTo(gomega.HaveKey(constants.RevisionExcludedAnnotationKeysAnnotationKey))
		},
	},
	{
		name: "the owner reference is the service as controller, replacing one edited by hand",
		live: func(ir *v1beta1.InferenceReplica) {
			ir.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "other", UID: "other-uid"}}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.OwnerReferences).To(gomega.HaveLen(1))
			owner := s.ir.OwnerReferences[0]
			s.Expect(owner.Kind).To(gomega.Equal("InferenceService"))
			s.Expect(owner.Name).To(gomega.Equal(s.isvc.Name))
			s.Expect(owner.UID).To(gomega.Equal(s.isvc.UID))
			s.Expect(owner.Controller).To(gomega.HaveValue(gomega.BeTrue()))
		},
	},
	{
		name: "parentRef, component, the placement policy and the placement limit come from the input",
		params: func(p *Params) {
			p.Component = v1beta1.DecoderComponent
			p.placementExecution = &v1beta1.PlacementExecutionPolicy{PlanID: "plan-1", Revision: 2, SourceUID: "source", ClusterUID: "cluster"}
			p.placementReplicaLimit = ptr.To(int32(3))
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.ParentRef).To(gomega.Equal(&v1beta1.ParentReference{Name: "llama"}))
			s.Expect(s.ir.Spec.Component).To(gomega.Equal(v1beta1.DecoderComponent))
			s.Expect(s.ir.Spec.PlacementExecution).To(gomega.Equal(s.input.placementExecution))
			s.Expect(s.ir.Spec.PlacementExecution).NotTo(gomega.BeIdenticalTo(s.input.placementExecution), "the policy is a copy")
			s.Expect(s.ir.Spec.PlacementReplicaLimit).To(gomega.HaveValue(gomega.Equal(int32(3))))
		},
	},
	{
		name: "a fresh replica's count is the component minimum",
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(2))))
		},
	},
	{
		name: "a live replica an autoscaler drives keeps its count",
		live: func(ir *v1beta1.InferenceReplica) { ir.Spec.Replicas = ptr.To(int32(5)) },
		params: func(p *Params) {
			p.ResolvedAutoscaler = hpaAutoscalerBlock()
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(5))))
		},
	},
	{
		name: "a live replica nothing else scales takes the component minimum",
		live: func(ir *v1beta1.InferenceReplica) { ir.Spec.Replicas = ptr.To(int32(7)) },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(2))))
		},
	},
	{
		name: "the runners, a copy of the lifecycle and minReadySeconds come from the merged component",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Engine.Lifecycle.MinReadySeconds = ptr.To(int32(30))
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Runners).To(gomega.Equal(runnersFromParams(s.input)))
			s.Expect(s.ir.Spec.Runners).To(gomega.HaveLen(1))
			s.Expect(s.ir.Spec.Runners[0].Name).To(gomega.Equal(v1beta1.RunnerNameDefault))
			s.Expect(s.ir.Spec.Lifecycle).To(gomega.Equal(s.input.ComponentExt.Lifecycle))
			s.Expect(s.ir.Spec.Lifecycle).NotTo(gomega.BeIdenticalTo(s.input.ComponentExt.Lifecycle), "the lifecycle is a copy")
			s.Expect(s.ir.Spec.MinReadySeconds).To(gomega.Equal(int32(30)))
		},
	},
	{
		name: "a leader-gone grace on the merged component reaches the replica's lifecycle",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Engine.Lifecycle.LeaderGoneGracePeriod = &metav1.Duration{Duration: 30 * time.Second}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Lifecycle.LeaderGoneGracePeriod).To(gomega.HaveValue(gomega.Equal(metav1.Duration{Duration: 30 * time.Second})))
		},
	},
	{
		// A disruptive canary force replaces every Instance at once: the
		// replica rolls under the override, and the rest of the lifecycle
		// and the service's own spec stay as they were.
		name: "an update strategy override replaces only the strategy on the replica",
		service: func(isvc *v1beta1.InferenceService) {
			surge := intstr.FromString("10%")
			isvc.Spec.Engine.Lifecycle.MinReadySeconds = ptr.To(int32(30))
			isvc.Spec.Engine.Lifecycle.UpdateStrategy = &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategySurgeThenDrain,
				RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: &surge},
			}
		},
		params: func(p *Params) {
			all := intstr.FromString("100%")
			p.UpdateStrategyOverride = &v1beta1.UpdateStrategy{
				Type:          v1beta1.UpdateStrategyRecreatePod,
				RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: &all},
			}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Lifecycle.UpdateStrategy).To(gomega.Equal(s.input.UpdateStrategyOverride))
			s.Expect(s.ir.Spec.Lifecycle.UpdateStrategy).NotTo(gomega.BeIdenticalTo(s.input.UpdateStrategyOverride), "the override is a copy")
			s.Expect(s.ir.Spec.MinReadySeconds).To(gomega.Equal(int32(30)))
			s.Expect(s.input.ComponentExt.Lifecycle.UpdateStrategy.Type).To(gomega.Equal(v1beta1.UpdateStrategySurgeThenDrain), "the service's own strategy is untouched")
		},
	},
	{
		name:   "a multi-pod component writes a leader of one and a worker runner of its size",
		params: threeWorkers,
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Runners).To(gomega.HaveLen(2))
			s.Expect(s.ir.Spec.Runners[0].Name).To(gomega.Equal(v1beta1.RunnerNameLeader))
			s.Expect(s.ir.Spec.Runners[0].Size).To(gomega.Equal(int32(1)))
			s.Expect(s.ir.Spec.Runners[1].Name).To(gomega.Equal(v1beta1.RunnerNameWorker))
			s.Expect(s.ir.Spec.Runners[1].Size).To(gomega.Equal(int32(3)))
		},
	},
	{
		name: "a paused service writes paused with no pause mode",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Paused).To(gomega.BeTrue())
			s.Expect(s.ir.Spec.PauseMode).To(gomega.BeEmpty())
		},
	},
	{
		name: "a service paused at full stop writes paused with the full-stop mode",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: constants.PausedRolloutFreezeValue}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Paused).To(gomega.BeTrue())
			s.Expect(s.ir.Spec.PauseMode).To(gomega.Equal(v1beta1.PauseModeFreeze))
		},
	},
	{
		name: "a service no longer paused clears both the pause and its mode on a live replica",
		live: func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Paused = true
			ir.Spec.PauseMode = v1beta1.PauseModeFreeze
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Paused).To(gomega.BeFalse())
			s.Expect(s.ir.Spec.PauseMode).To(gomega.BeEmpty())
		},
	},
	{
		name: "the revision history limit follows the service annotation",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{constants.RevisionHistoryLimitAnnotation: "3"}
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.RevisionHistoryLimit).To(gomega.HaveValue(gomega.Equal(int32(3))))
		},
	},
	{
		name: "a malformed revision history limit writes none over a live value",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{constants.RevisionHistoryLimitAnnotation: "many"}
		},
		live: func(ir *v1beta1.InferenceReplica) { ir.Spec.RevisionHistoryLimit = ptr.To(int32(5)) },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.RevisionHistoryLimit).To(gomega.BeNil())
		},
	},
	{
		name: "the topology key, the spread policy and the spread key are copied as given",
		params: func(p *Params) {
			p.TopologyKey = ptr.To("topology.kubernetes.io/rack")
			p.TopologySpread = ptr.To(v1beta1.TopologySpreadRequired)
			p.TopologySpreadKey = ptr.To("topology.kubernetes.io/zone")
		},
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.TopologyKey).To(gomega.HaveValue(gomega.Equal("topology.kubernetes.io/rack")))
			s.Expect(s.ir.Spec.TopologySpread).To(gomega.HaveValue(gomega.Equal(v1beta1.TopologySpreadRequired)))
			s.Expect(s.ir.Spec.TopologySpreadKey).To(gomega.HaveValue(gomega.Equal("topology.kubernetes.io/zone")))
			cleared := s.again(func(p *Params) { p.TopologyKey, p.TopologySpread, p.TopologySpreadKey = nil, nil, nil })
			s.Expect(cleared.Spec.TopologyKey).To(gomega.BeNil())
			s.Expect(cleared.Spec.TopologySpread).To(gomega.BeNil())
			s.Expect(cleared.Spec.TopologySpreadKey).To(gomega.BeNil())
		},
	},
	{
		name:   "the pacing partition is the resolver's answer at the count written in the same pass",
		live:   func(ir *v1beta1.InferenceReplica) { ir.Spec.Replicas = ptr.To(int32(7)) },
		params: func(p *Params) { p.PacingPartition = countPartition },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Replicas).To(gomega.HaveValue(gomega.Equal(int32(2))))
			s.Expect(s.ir.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(2))), "the count written this pass, not the live 7")
		},
	},
	{
		name:   "a partition above the count is written as the count",
		params: func(p *Params) { p.PacingPartition = fixedPartition(5) },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(2))))
			one := s.again(func(p *Params) { p.PacingPartition = fixedPartition(1) })
			s.Expect(one.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(1))))
		},
	},
	{
		name: "the live rollback target is kept while a canary governs and dropped with the block when none does",
		live: func(ir *v1beta1.InferenceReplica) {
			ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{RollbackToRevision: ptr.To("llama-engine-stable")}
		},
		params: func(p *Params) { p.PacingPartition = fixedPartition(0) },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(0))))
			s.Expect(s.ir.Spec.Pacing.RollbackToRevision).To(gomega.HaveValue(gomega.Equal("llama-engine-stable")))
			released := s.again(func(p *Params) { p.PacingPartition = nil })
			s.Expect(released.Spec.Pacing).To(gomega.BeNil())
		},
	},
	{
		name: "the pairing protocol is written on the roles that pair and cleared on the router",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("kv-transfer-v2")}
		},
		live: func(ir *v1beta1.InferenceReplica) { ir.Spec.PairingProtocol = ptr.To("kv-transfer-v1") },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("kv-transfer-v2")))
			decoder := s.again(func(p *Params) { p.Component = v1beta1.DecoderComponent })
			s.Expect(decoder.Spec.PairingProtocol).To(gomega.HaveValue(gomega.Equal("kv-transfer-v2")))
			router := s.again(func(p *Params) { p.Component = v1beta1.RouterComponent })
			s.Expect(router.Spec.PairingProtocol).To(gomega.BeNil())
		},
	},
	{
		name: "a service with no pairing protocol clears a live one",
		live: func(ir *v1beta1.InferenceReplica) { ir.Spec.PairingProtocol = ptr.To("kv-transfer-v1") },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.PairingProtocol).To(gomega.BeNil())
		},
	},
	{
		name:   "the autoscaler block is replaced whole by a copy",
		live:   func(ir *v1beta1.InferenceReplica) { ir.Spec.Autoscaler = autoscalerBlockA() },
		params: func(p *Params) { p.ResolvedAutoscaler = autoscalerBlockB() },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockB()))
			s.Expect(s.ir.Spec.Autoscaler).NotTo(gomega.BeIdenticalTo(s.input.ResolvedAutoscaler), "the block is a copy")
			cleared := s.again(func(p *Params) { p.ResolvedAutoscaler = nil })
			s.Expect(cleared.Spec.Autoscaler).To(gomega.BeNil())
		},
	},
	{
		name:   "a policy hold keeps the live autoscaler block",
		live:   func(ir *v1beta1.InferenceReplica) { ir.Spec.Autoscaler = autoscalerBlockA() },
		params: func(p *Params) { p.ResolvedAutoscaler, p.PreserveAutoscaler = autoscalerBlockB(), true },
		check: func(s *desiredSpec) {
			s.Expect(s.ir.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockA()))
		},
	},
	{
		name: "the template hash is taken over the runners, the topology key, the pairing protocol and the excluded keys written in the same pass",
		service: func(isvc *v1beta1.InferenceService) {
			isvc.Annotations = map[string]string{"team/a": "2"}
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: ptr.To("kv-transfer-v2")}
		},
		params: func(p *Params) { p.TopologyKey = ptr.To("topology.kubernetes.io/rack") },
		check: func(s *desiredSpec) {
			hash := s.ir.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]
			s.Expect(hash).NotTo(gomega.BeEmpty())
			s.Expect(hash).To(gomega.Equal(v1beta1convert.TemplateHash(s.ir, s.ir.Spec.Runners)), "the hash of the replica as written")
			router := s.again(func(p *Params) { p.Component = v1beta1.RouterComponent })
			s.Expect(router.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]).NotTo(gomega.Equal(hash), "no pairing protocol on the router changes the hash")
		},
	},
}

// TestApplyDesiredSpec runs every row of desiredSpecCases.
func TestApplyDesiredSpec(t *testing.T) {
	for _, row := range desiredSpecCases {
		t.Run(row.name, func(t *testing.T) { runDesiredSpecCase(t, row) })
	}
}

// Replica creation and updates respect ownership and current settings.

// ensureWorld is one projection's surroundings: the service, the store the
// apiserver holds (live), the counters on it and the parameters the pass
// under test runs with. Every write of the projector lands in live.
type ensureWorld struct {
	t         *testing.T
	isvc      *v1beta1.InferenceService
	live      client.WithWatch
	creates   *fakeclient.Calls
	patches   *fakeclient.Calls
	liveGets  *fakeclient.Calls
	patchData []string
	params    Params
}

// newEnsureWorld builds a world whose live store carries the options given,
// with the counters and the patch recorder in front of it.
func newEnsureWorld(t *testing.T, opts ...fakeclient.Option) *ensureWorld {
	t.Helper()
	w := &ensureWorld{t: t, isvc: baselineISVC("example", "prod")}
	w.creates = fakeclient.CountingVerb(fakeclient.Create)
	w.patches = fakeclient.CountingVerb(fakeclient.Patch)
	w.liveGets = fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceReplica{})
	record := fakeclient.WithInterceptors(interceptor.Funcs{Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
		if data, err := patch.Data(obj); err == nil {
			w.patchData = append(w.patchData, string(data))
		}
		return c.Patch(ctx, obj, patch, opts...)
	}})
	all := append([]fakeclient.Option{w.creates, w.patches, w.liveGets, record}, opts...)
	w.live = fakeclient.New(t, all...)
	w.params = minimalParams(t, w.isvc, w.live)
	return w
}

// key is the projected replica's key.
func (w *ensureWorld) key() types.NamespacedName {
	return types.NamespacedName{Namespace: w.isvc.Namespace, Name: InferenceReplicaName(w.isvc.Name, v1beta1.EngineComponent)}
}

// project runs one projection onto the live store and requires it to pass,
// so the store holds the replica as the projector writes it.
func (w *ensureWorld) project() *v1beta1.InferenceReplica {
	w.t.Helper()
	ir, err := EnsureInferenceReplica(context.Background(), minimalParams(w.t, w.isvc, w.live))
	if err != nil {
		w.t.Fatalf("first projection: %v", err)
	}
	return ir
}

// stored reads the replica the live store holds.
func (w *ensureWorld) stored() *v1beta1.InferenceReplica {
	w.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := w.live.Get(context.Background(), w.key(), ir); err != nil {
		w.t.Fatalf("get the stored replica: %v", err)
	}
	return ir
}

// placement makes the service a placement-managed member of the source
// named by the policy, which the projector reads from the annotation.
func (w *ensureWorld) placement(policy *v1beta1.PlacementExecutionPolicy) {
	w.t.Helper()
	raw, err := protocol.Encode(policy)
	if err != nil {
		w.t.Fatal(err)
	}
	w.isvc.Labels = map[string]string{constants.PlacementOrigin: string(policy.SourceUID)}
	w.isvc.Annotations = map[string]string{constants.PlacementExecution: raw}
}

// cacheShowing runs the pass with a cache that shows exactly the objects
// given and the live store as the live reader.
func (w *ensureWorld) cacheShowing(objects ...client.Object) {
	w.t.Helper()
	w.params.Client = &cachedView{Client: w.live, shows: fakeclient.New(w.t, fakeclient.WithObjects(objects...))}
	w.params.Reader = w.live
}

// memberPolicy is a valid placement policy of the source given.
func memberPolicy(source string) *v1beta1.PlacementExecutionPolicy {
	return &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: types.UID(source), ClusterUID: "cluster-a"}
}

// replicaResource names the replica resource in the apiserver errors the
// rows inject.
var replicaResource = schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferencereplicas"}

// ensureWant is what one pass must do: the error it reports (a fragment,
// empty for none), the writes it makes and whether it hands a replica back.
type ensureWant struct {
	err       string
	creates   int
	patches   int
	committed bool
	// noLiveRead holds that the pass never read the live replica.
	noLiveRead bool
	// check reads the world after the pass for the row's own invariants.
	check func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica)
}

// ensureRow is one rule of EnsureInferenceReplica.
type ensureRow struct {
	name  string
	world func(t *testing.T) *ensureWorld
	want  ensureWant
}

var ensureRows = []ensureRow{
	{name: "a nil client is refused before anything is read", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.params.Client = nil
		return w
	}, want: ensureWant{err: "EnsureInferenceReplica: nil client"}},
	{name: "an unreadable placement policy on the service is refused", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.isvc.Labels = map[string]string{constants.PlacementOrigin: "source-a"}
		w.isvc.Annotations = map[string]string{constants.PlacementExecution: "not a policy"}
		return w
	}, want: ensureWant{err: "invalid placement execution policy"}},
	{name: "a placement minimum that differs from the component's is refused", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		policy := memberPolicy("source-a")
		policy.ReplicaFloors = []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 5}}
		w.placement(policy)
		return w
	}, want: ensureWant{err: "differs from its accepted replica count"}},
	{name: "a paused placement without a component minimum is refused", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		policy := memberPolicy("source-a")
		policy.PauseSurge = true
		w.placement(policy)
		w.isvc.Spec.Engine.MinReplicas = nil
		return w
	}, want: ensureWant{err: "placement pause requires a resolved positive component"}},
	{name: "a replica at rest on the cached copy is handed back with no live read and no write", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.project()
		w.cacheShowing(w.stored())
		return w
	}, want: ensureWant{committed: true, noLiveRead: true, check: func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica) {
		if diff := cmp.Diff(w.stored().Spec, committed.Spec); diff != "" {
			t.Errorf("committed spec (-stored +committed):\n%s", diff)
		}
	}}},
	{name: "no replica: one is created as the service's controlled child", world: func(t *testing.T) *ensureWorld {
		return newEnsureWorld(t)
	}, want: ensureWant{creates: 1, committed: true, check: func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica) {
		stored := w.stored()
		if ref := metav1.GetControllerOf(stored); ref == nil || ref.UID != w.isvc.UID || ref.Kind != "InferenceService" {
			t.Errorf("controller ref = %+v, want the service %s", ref, w.isvc.UID)
		}
		if stored.Spec.Component != v1beta1.EngineComponent || committed.Name != stored.Name {
			t.Errorf("stored %s component %q, committed %s", stored.Name, stored.Spec.Component, committed.Name)
		}
		if stored.Annotations[constants.InferenceReplicaControllerWriteAnnotationKey] != constants.InferenceReplicaControllerWriteAnnotationVal {
			t.Errorf("annotations = %v, want the controller-write record", stored.Annotations)
		}
	}}},
	{name: "a create that finds the replica already there re-reads it and writes nothing more", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.project()
		w.cacheShowing()
		w.params.Reader = fakeclient.Wrap(t, w.live, fakeclient.FailingVerb(fakeclient.Get, 1, apierrors.NewNotFound(replicaResource, w.key().Name)))
		return w
	}, want: ensureWant{creates: 1, committed: true, check: func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica) {
		if committed.UID != w.stored().UID {
			t.Errorf("committed %s, want the stored replica %s", committed.UID, w.stored().UID)
		}
	}}},
	{name: "a create the apiserver refuses is reported and nothing is committed", world: func(t *testing.T) *ensureWorld {
		return newEnsureWorld(t, fakeclient.FailingVerb(fakeclient.Create, fakeclient.EveryCall, errors.New("quota exceeded")))
	}, want: ensureWant{err: "create IR prod/example-engine: quota exceeded", creates: 1}},
	{name: "a live read that fails is reported, not read as a missing replica", world: func(t *testing.T) *ensureWorld {
		return newEnsureWorld(t, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, errors.New("apiserver down")).OnKind(&v1beta1.InferenceReplica{}))
	}, want: ensureWant{err: "get IR prod/example-engine: apiserver down"}},
	{name: "a live replica another owner holds under the projected name is refused and left as it is", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t, fakeclient.WithObjects(&v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: "example-engine", Namespace: "prod", UID: "replica-uid"},
			Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
		}))
		return w
	}, want: ensureWant{err: "not projected by InferenceService", check: func(t *testing.T, w *ensureWorld, _ *v1beta1.InferenceReplica) {
		if stored := w.stored(); stored.Spec.ParentRef != nil || len(stored.OwnerReferences) != 0 {
			t.Errorf("the other owner's replica was written: %+v", stored.ObjectMeta)
		}
	}}},
	{name: "a live replica whose placement identity differs is refused", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.placement(memberPolicy("source-a"))
		w.project()
		w.placement(memberPolicy("source-b"))
		return w
	}, want: ensureWant{err: "project IR prod/example-engine: placement execution identity changed"}},
	{name: "a live replica the projection leaves unchanged is handed back without a write", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.project()
		stale := w.stored()
		stale.Spec.Replicas = ptr.To(int32(9))
		w.cacheShowing(stale)
		return w
	}, want: ensureWant{committed: true, check: func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica) {
		if diff := cmp.Diff(w.stored().Spec, committed.Spec); diff != "" {
			t.Errorf("committed spec (-stored +committed):\n%s", diff)
		}
	}}},
	{name: "a changed projection is patched onto the live replica", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.project()
		w.isvc.Spec.Engine.MinReplicas = ptr.To(3)
		return w
	}, want: ensureWant{patches: 1, committed: true, check: func(t *testing.T, w *ensureWorld, committed *v1beta1.InferenceReplica) {
		stored := w.stored()
		if stored.Spec.Replicas == nil || *stored.Spec.Replicas != 3 {
			t.Errorf("stored replicas = %v, want 3", stored.Spec.Replicas)
		}
		if diff := cmp.Diff(stored.Spec, committed.Spec); diff != "" {
			t.Errorf("committed spec (-stored +committed):\n%s", diff)
		}
		if len(w.patchData) != 1 || strings.Contains(w.patchData[0], "resourceVersion") {
			t.Errorf("patch = %v, want one merge patch without a version lock", w.patchData)
		}
	}}},
	{name: "a placement-managed projection patches under the live replica's version", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t)
		w.placement(memberPolicy("source-a"))
		w.project()
		w.isvc.Spec.Engine.MinReplicas = ptr.To(3)
		return w
	}, want: ensureWant{patches: 1, committed: true, check: func(t *testing.T, w *ensureWorld, _ *v1beta1.InferenceReplica) {
		if len(w.patchData) != 1 || !strings.Contains(w.patchData[0], "resourceVersion") {
			t.Errorf("patch = %v, want one merge patch locked on the version", w.patchData)
		}
	}}},
	{name: "a patch the apiserver refuses is reported", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t, fakeclient.FailingVerb(fakeclient.Patch, fakeclient.EveryCall, errors.New("denied")))
		w.project()
		w.isvc.Spec.Engine.MinReplicas = ptr.To(3)
		return w
	}, want: ensureWant{err: "patch IR prod/example-engine: denied", patches: 1}},
	{name: "a patch conflict is retried on the replica read again", world: func(t *testing.T) *ensureWorld {
		w := newEnsureWorld(t, fakeclient.FailingVerb(fakeclient.Patch, 1, apierrors.NewConflict(replicaResource, "example-engine", errors.New("the object has been modified"))))
		w.project()
		w.isvc.Spec.Engine.MinReplicas = ptr.To(3)
		return w
	}, want: ensureWant{patches: 2, committed: true, check: func(t *testing.T, w *ensureWorld, _ *v1beta1.InferenceReplica) {
		if stored := w.stored(); stored.Spec.Replicas == nil || *stored.Spec.Replicas != 3 {
			t.Errorf("stored replicas = %v, want 3 after the retry", stored.Spec.Replicas)
		}
	}}},
}

// TestEnsureInferenceReplicaRules holds every rule of one projection pass:
// which parameters and policies are refused before a read, when the cached
// copy is the answer, when the replica is created, re-read, left alone or
// patched, and which apiserver answers are reported or retried.
func TestEnsureInferenceReplicaRules(t *testing.T) {
	for _, row := range ensureRows {
		t.Run(row.name, func(t *testing.T) {
			w := row.world(t)
			creates, patches, liveGets := w.creates.Count(), w.patches.Count(), w.liveGets.Count()
			w.patchData = nil

			committed, err := EnsureInferenceReplica(context.Background(), w.params)

			switch {
			case row.want.err == "" && err != nil:
				t.Fatalf("error = %v, want none", err)
			case row.want.err != "" && (err == nil || !strings.Contains(err.Error(), row.want.err)):
				t.Fatalf("error = %v, want one containing %q", err, row.want.err)
			}
			if (committed != nil) != row.want.committed {
				t.Errorf("committed = %v, want committed %t", committed, row.want.committed)
			}
			if got := w.creates.Count() - creates; got != row.want.creates {
				t.Errorf("creates = %d, want %d", got, row.want.creates)
			}
			if got := w.patches.Count() - patches; got != row.want.patches {
				t.Errorf("patches = %d, want %d", got, row.want.patches)
			}
			if got := w.liveGets.Count() - liveGets; row.want.noLiveRead && got != 0 {
				t.Errorf("live reads = %d, want none", got)
			}
			if row.want.check != nil {
				row.want.check(t, w, committed)
			}
		})
	}
}

// Projecting a settled replica stays within its allocation and API budgets.

var updateProjectionGoldens = flag.Bool("update-projection", false, "re-record testdata/projection_allocations.json from this run")

// BenchmarkProjectionAtRest is the cost of the projection of one service
// pass over a replica at rest at fleet size, with the replica's live reads
// it makes beside the time.
func BenchmarkProjectionAtRest(b *testing.B) {
	for _, shape := range restShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newRestFixture(b, shape)
			b.ReportAllocs()
			start := f.replicaLiveReads.Count()
			b.ResetTimer()
			for b.Loop() {
				f.project(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.replicaLiveReads.Count()-start)/float64(b.N), "replica-live-reads/op")
		})
	}
}

// TestProjectionAtRestStaysWithinBudget holds the allocations of the
// projection of one service pass over a replica at rest, at 1,000 and 4,000
// Instances, to the recorded golden, with the live reads of the replica and
// the cache reads it makes. A projection over a replica at rest is decided
// on the cached copy, so it reads the replica live no times, and writes
// nothing.
func TestProjectionAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "projection_allocations.json"), *updateProjectionGoldens)
	defer golden.Close()
	for _, shape := range restShapes() {
		f := newRestFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.project(t) })
		liveReads, cacheReads, writes := f.projectCounting(t)
		golden.CheckCount(shape.name+"/replica-live-reads", int64(liveReads))
		golden.CheckCount(shape.name+"/replica-cache-reads", int64(cacheReads))
		if liveReads != 0 {
			t.Errorf("%s: the projection read the replica live %d times; a cached copy the projection leaves unchanged is the pass's answer", shape.name, liveReads)
		}
		if writes != 0 {
			t.Errorf("%s: the projection wrote %d times; a replica at rest is not written", shape.name, writes)
		}
	}
}

// Each component supplies its own grace period for a missing leader.

// TestLifecycleFromComponentExt_EachSideCarriesItsOwnLeaderGoneGrace: a
// service with an engine and a decoder sets lifecycle.leaderGoneGracePeriod
// to 30 s on the engine and to 45 s on the decoder. The replica of each
// side gets the value of its own side, as a copy the service does not
// share. A side with no lifecycle block gets none.
func TestLifecycleFromComponentExt_EachSideCarriesItsOwnLeaderGoneGrace(t *testing.T) {
	with := func(d time.Duration) v1beta1.ComponentExtensionSpec {
		return v1beta1.ComponentExtensionSpec{Lifecycle: &v1beta1.LifecycleSpec{LeaderGoneGracePeriod: &metav1.Duration{Duration: d}}}
	}
	engine := &v1beta1.EngineSpec{ComponentExtensionSpec: with(30 * time.Second)}
	decoder := &v1beta1.DecoderSpec{ComponentExtensionSpec: with(45 * time.Second)}

	check := func(side string, source *v1beta1.ComponentExtensionSpec, want time.Duration) {
		t.Helper()
		got := lifecycleFromComponentExt(source)
		if got == nil || got.LeaderGoneGracePeriod == nil || got.LeaderGoneGracePeriod.Duration != want {
			t.Fatalf("the %s replica's lifecycle reads %+v, want a leaderGoneGracePeriod of %s", side, got, want)
		}
		if got == source.Lifecycle || got.LeaderGoneGracePeriod == source.Lifecycle.LeaderGoneGracePeriod {
			t.Fatalf("the %s replica shares its lifecycle with the service", side)
		}
	}
	check("engine", &engine.ComponentExtensionSpec, 30*time.Second)
	check("decoder", &decoder.ComponentExtensionSpec, 45*time.Second)
	if got := lifecycleFromComponentExt(&v1beta1.ComponentExtensionSpec{}); got != nil {
		t.Fatalf("a side with no lifecycle block gives its replica %+v, want none", got)
	}
}

// An unresolved policy preserves the last applied autoscaler.

// TestEnsureInferenceReplica_PolicyHold_PreservesStoredBlockAndReplicas pins
// the projector's policy-hold contract on a live IR: with a stored KEDA
// block driving /scale, a hold pass (ResolvedAutoscaler=nil +
// PreserveAutoscaler=true) must leave BOTH the stored block and the
// scaler-written replica count untouched. Replica ownership is decided
// from the PRESERVED block, not the nil pass parameter — otherwise every
// hold pass would stamp MinReplicas and fight the frozen scaler,
// scaling a loaded fleet to min during a policy outage.
func TestEnsureInferenceReplica_PolicyHold_PreservesStoredBlockAndReplicas(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod") // MinReplicas = 2
	c := fakeclient.New(t)

	// First projection: the rendered KEDA block lands as the IR's stored
	// last-known-good.
	p := minimalParams(t, isvc, c)
	p.ResolvedAutoscaler = autoscalerBlockA()
	_, err := EnsureInferenceReplica(context.Background(), p)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	// The scaler writes /scale directly on the live object.
	const scaledReplicas int32 = 8
	live := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: "llama-engine", Namespace: "prod"}, live)).To(gomega.Succeed())
	live.Spec.Replicas = ptr.To(scaledReplicas)
	g.Expect(c.Update(context.Background(), live)).To(gomega.Succeed())

	// Hold pass: the policy could not render, so the dispatch site passes
	// nil + PreserveAutoscaler=true.
	hold := minimalParams(t, isvc, c)
	hold.ResolvedAutoscaler = nil
	hold.PreserveAutoscaler = true
	_, err = EnsureInferenceReplica(context.Background(), hold)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: "llama-engine", Namespace: "prod"}, after)).To(gomega.Succeed())
	g.Expect(after.Spec.Autoscaler).To(gomega.Equal(autoscalerBlockA()),
		"a hold must leave the stored last-known-good block untouched — "+
			"the freeze exists to keep exactly this state")
	g.Expect(after.Spec.Replicas).NotTo(gomega.BeNil())
	g.Expect(*after.Spec.Replicas).To(gomega.Equal(scaledReplicas),
		"replica ownership on a hold follows the preserved (scaling) block — "+
			"re-stamping MinReplicas would fight the frozen scaler at HPA cadence")

	// The same nil pass WITHOUT the hold resumes whole-block replace: the
	// stored block is cleared and the controller re-owns the count.
	resume := minimalParams(t, isvc, c)
	resume.ResolvedAutoscaler = nil
	resume.PreserveAutoscaler = false
	_, err = EnsureInferenceReplica(context.Background(), resume)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	replaced := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: "llama-engine", Namespace: "prod"}, replaced)).To(gomega.Succeed())
	g.Expect(replaced.Spec.Autoscaler).To(gomega.BeNil(),
		"PreserveAutoscaler=false must restore whole-block replace semantics — "+
			"nil ResolvedAutoscaler clears the stored block")
	g.Expect(replaced.Spec.Replicas).NotTo(gomega.BeNil())
	g.Expect(*replaced.Spec.Replicas).To(gomega.Equal(int32(2)),
		"with the block cleared the ISVC controller owns the count again "+
			"and re-applies MinReplicas")
}

// TestEnsureInferenceReplica_PolicyHold_CreateProjectsNoBlock pins the
// held-first-reconcile shape: on Create there is no stored block to
// preserve, so a hold projects nil — no scaler block, never a default HPA
// — while Replicas still initializes from MinReplicas.
func TestEnsureInferenceReplica_PolicyHold_CreateProjectsNoBlock(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod") // MinReplicas = 2
	c := fakeclient.New(t)

	p := minimalParams(t, isvc, c)
	p.ResolvedAutoscaler = nil
	p.PreserveAutoscaler = true
	_, err := EnsureInferenceReplica(context.Background(), p)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	created := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(),
		types.NamespacedName{Name: "llama-engine", Namespace: "prod"}, created)).To(gomega.Succeed())
	g.Expect(created.Spec.Autoscaler).To(gomega.BeNil(),
		"a held first reconcile has no last-known-good — it must project nil, "+
			"not a spurious empty block")
	g.Expect(created.Spec.Replicas).NotTo(gomega.BeNil())
	g.Expect(*created.Spec.Replicas).To(gomega.Equal(int32(2)),
		"create still stamps MinReplicas as the initial desired count")
}

// Component and deployment settings supply the starting replica count.

func TestReplicasFromComponentExt_MinimumFromTheDeployBlock(t *testing.T) {
	unset := &v1beta1.ComponentExtensionSpec{}
	if got := replicasFromComponentExt(unset, ptr.To(2)); got == nil || *got != 2 {
		t.Fatalf("configured minimum 2: got %v", got)
	}
	if got := replicasFromComponentExt(unset, nil); got == nil || *got != 1 {
		t.Fatalf("replica API count: want 1, got %v", got)
	}
	if got := replicasFromComponentExt(&v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, ptr.To(2)); got == nil || *got != 3 {
		t.Fatalf("the spec's own count wins: got %v", got)
	}
}

func TestExternalScalerReadsTheInitialReplicaCount(t *testing.T) {
	store := fakeclient.New(t)
	service := baselineISVC("service", "team-a")
	p := minimalParams(t, service, store)
	p.ComponentExt.MinReplicas = nil
	p.DefaultMinReplicas = nil
	p.ResolvedAutoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}

	ir, err := EnsureInferenceReplica(t.Context(), p)
	require.NoError(t, err)
	require.NoError(t, store.Get(t.Context(), client.ObjectKeyFromObject(ir), ir))
	require.Equal(t, ptr.To[int32](1), ir.Spec.Replicas)

	ir.Spec.Replicas = ptr.To[int32](4)
	require.NoError(t, store.Update(t.Context(), ir))
	ir, err = EnsureInferenceReplica(t.Context(), p)
	require.NoError(t, err)
	require.Equal(t, ptr.To[int32](4), ir.Spec.Replicas)
}

// A new replica starts on the revision selected for rollback.

// A replica created while a rollback holds its Component is created pointed
// at the revision the operator rolled back to, so its Instances come up on
// that revision and not on the spec's rejected one. A replica that already
// exists keeps whatever target the canary executor wrote on it: the
// projection neither writes nor clears the target on an update, and a
// projection with no hold creates a replica with no target.
func TestEnsureInferenceReplica_AFreshReplicaUnderARollbackHoldIsCreatedPointedAtTheStableRevision(t *testing.T) {
	g := gomega.NewWithT(t)
	isvc := baselineISVC("llama", "prod")
	c := fakeclient.New(t)
	key := types.NamespacedName{Name: "llama-engine", Namespace: "prod"}

	held := minimalParams(t, isvc, c)
	held.PacingPartition = fixedPartition(0)
	held.RollbackToRevision = "llama-engine-stable"
	_, err := EnsureInferenceReplica(context.Background(), held)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	created := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, created)).To(gomega.Succeed())
	g.Expect(created.Spec.Pacing).NotTo(gomega.BeNil())
	g.Expect(created.Spec.Pacing.RollbackToRevision).To(gomega.HaveValue(gomega.Equal("llama-engine-stable")),
		"a replica created under a rollback hold is created pointed at the stable revision")
	g.Expect(created.Spec.Pacing.Partition).To(gomega.HaveValue(gomega.Equal(int32(0))))

	// The executor moves the target; the next projection keeps the live
	// value and does not write its own.
	created.Spec.Pacing.RollbackToRevision = ptr.To("llama-engine-other")
	g.Expect(c.Update(context.Background(), created)).To(gomega.Succeed())
	_, err = EnsureInferenceReplica(context.Background(), held)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	updated := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, updated)).To(gomega.Succeed())
	g.Expect(updated.Spec.Pacing.RollbackToRevision).To(gomega.HaveValue(gomega.Equal("llama-engine-other")),
		"an existing replica keeps the target the executor wrote")

	// No hold: a fresh replica carries no target.
	other := baselineISVC("vicuna", "prod")
	_, err = EnsureInferenceReplica(context.Background(), minimalParams(t, other, c))
	g.Expect(err).NotTo(gomega.HaveOccurred())
	plain := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: "vicuna-engine", Namespace: "prod"}, plain)).To(gomega.Succeed())
	g.Expect(plain.Spec.Pacing).To(gomega.BeNil())
}

// The write log describes changes to a replica.

// captureLogs returns a context carrying a V(1)-enabled logger and a getter
// for everything it has emitted so far.
func captureLogs(t *testing.T) (context.Context, func() string, func()) {
	t.Helper()
	var sb strings.Builder
	logger := funcr.New(func(prefix, args string) {
		sb.WriteString(prefix + " " + args + "\n")
	}, funcr.Options{Verbosity: 1})
	return log.IntoContext(context.Background(), logger),
		sb.String,
		sb.Reset
}

// TestEnsureInferenceReplica_ChangedProjectionLogsPatch pins the diagnostic
// contract of the spec write: a projector write bumps the IR's generation and
// so starves every downstream fresh-snapshot consumer if it repeats each pass.
// The write must therefore name the field that caused it.
func TestEnsureInferenceReplica_ChangedProjectionLogsPatch(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, logged, reset := captureLogs(t)

	isvc := baselineISVC("llama", "prod")
	p := minimalParams(t, isvc, fakeclient.New(t))

	_, err := EnsureInferenceReplica(ctx, p)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	reset()

	changed := 5
	isvc.Spec.Engine.MinReplicas = &changed
	_, err = EnsureInferenceReplica(ctx, p)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	out := logged()
	g.Expect(out).To(gomega.ContainSubstring("InferenceReplica projection changed"),
		"a spec write must be logged so it can be attributed to a field")
	g.Expect(out).To(gomega.ContainSubstring(`replicas\":5`),
		"the logged merge patch must name the changed field path")
	g.Expect(out).To(gomega.ContainSubstring("generation"),
		"the logged line must carry the pre-write generation")
}

// TestEnsureInferenceReplica_UnchangedProjectionLogsNothing pins the other
// half: the no-op guard returns before the write, so a steady-state pass emits
// no write log. Logging it unconditionally would make the wedge the log exists
// to diagnose indistinguishable from normal operation.
func TestEnsureInferenceReplica_UnchangedProjectionLogsNothing(t *testing.T) {
	g := gomega.NewWithT(t)
	ctx, logged, reset := captureLogs(t)

	isvc := baselineISVC("llama", "prod")
	p := minimalParams(t, isvc, fakeclient.New(t))

	_, err := EnsureInferenceReplica(ctx, p)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	reset()

	_, err = EnsureInferenceReplica(ctx, p)
	g.Expect(err).NotTo(gomega.HaveOccurred())

	g.Expect(logged()).NotTo(gomega.ContainSubstring("InferenceReplica projection changed"),
		"an unchanged projection issues no write and must log none")
}

// TestBoundPatchForLog_TruncatesOversizedPatch pins the log-size guard: a
// patch larger than the cap is cut and explicitly marked, never silently
// shortened.
func TestBoundPatchForLog_TruncatesOversizedPatch(t *testing.T) {
	g := gomega.NewWithT(t)

	short := []byte(`{"spec":{"replicas":5}}`)
	g.Expect(boundPatchForLog(short)).To(gomega.Equal(string(short)))

	long := []byte(strings.Repeat("x", maxLoggedPatchBytes+64))
	got := boundPatchForLog(long)
	g.Expect(got).To(gomega.HaveSuffix("...(truncated)"))
	g.Expect(len(got)).To(gomega.BeNumerically("<", len(long)))
}
