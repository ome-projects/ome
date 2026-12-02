package inferenceservice

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestPlacementReplicaFloorRecovery(t *testing.T) {
	for _, tt := range []struct {
		name   string
		seeded *apis.Condition
	}{
		{name: "ordinary service"},
		{name: "repaired authority", seeded: &apis.Condition{Type: v1beta1.PlacementReplicaFloorsReady, Status: corev1.ConditionFalse}},
		{name: "policy granted after waiting", seeded: &apis.Condition{Type: v1beta1.PlacementReplicaFloorsReady, Status: corev1.ConditionUnknown, Reason: "ExecutionPolicyPending"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service := &v1beta1.InferenceService{}
			service.Status.Conditions = []apis.Condition{{Type: apis.ConditionReady, Status: corev1.ConditionTrue}}
			want := service.DeepCopy()
			if tt.seeded != nil {
				placementBackendConditions.Manage(&service.Status).SetCondition(*tt.seeded)
			}
			clearPlacementReplicaFloorsHold(service)
			if tt.seeded != nil {
				condition := service.Status.GetCondition(v1beta1.PlacementReplicaFloorsReady)
				if condition == nil || condition.Status != corev1.ConditionTrue || condition.Reason != "ReplicaFloorsAccepted" {
					t.Fatalf("recovery: %+v", condition)
				}
				service.Status.Conditions = slices.DeleteFunc(service.Status.Conditions, func(c apis.Condition) bool { return c.Type == v1beta1.PlacementReplicaFloorsReady })
			}
			if diff := cmp.Diff(want, service); diff != "" {
				t.Fatalf("serving status changed: %s", diff)
			}
		})
	}
}

func TestPlacementReplicaFloorsFollowEachComponent(t *testing.T) {
	floors := []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 30}, {Component: v1beta1.DecoderComponent, Replicas: 20}, {Component: v1beta1.RouterComponent, Replicas: 1}}
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.InferenceServiceSpec)
		wantErr bool
	}{
		{name: "ratio floors match their components"},
		{name: "missing decoder", edit: func(spec *v1beta1.InferenceServiceSpec) { spec.Decoder = nil }, wantErr: true},
		{name: "decoder cannot borrow the engine floor", edit: func(spec *v1beta1.InferenceServiceSpec) { spec.Decoder.MinReplicas = ptr.To(30) }, wantErr: true},
		{name: "router keeps its own floor", edit: func(spec *v1beta1.InferenceServiceSpec) { spec.Router.MinReplicas = ptr.To(2) }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			policy := &v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a", ReplicaFloors: floors}
			raw, err := protocol.Encode(policy)
			if err != nil {
				t.Fatal(err)
			}
			service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{constants.PlacementOriginUID: "source-a", constants.PlacementExecution: raw}}}
			spec := v1beta1.InferenceServiceSpec{
				Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(30)}},
				Decoder: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(20)}},
				Router:  &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}},
			}
			if tt.edit != nil {
				tt.edit(&spec)
			}
			err = checkPlacementReplicaFloors(service, spec.Engine, spec.Decoder, spec.Router)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("member floor check (-want +got): %s: %v", diff, err)
			}
		})
	}
}

func TestPlacementExecutionPendingWrites(t *testing.T) {
	for _, tt := range []struct {
		name                                        string
		conflict, missing, fail, repeat, noRecorder bool
		want                                        ctrl.Result
		wantErr                                     bool
		wantWarnings                                int
	}{
		{name: "condition written and warned once", wantWarnings: 1},
		{name: "repeated pass neither writes nor warns again", repeat: true, wantWarnings: 1},
		{name: "without recorder", noRecorder: true},
		{name: "conflict requeues", conflict: true, want: ctrl.Result{Requeue: true}},
		{name: "deleted member", missing: true},
		{name: "write error", fail: true, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "uid"}}
			writes := fakeclient.CountingVerb(fakeclient.StatusPatch)
			opts := []fakeclient.Option{fakeclient.WithObjects(service), fakeclient.WithStatusSubresource(service), writes}
			var refusal error
			switch {
			case tt.conflict:
				refusal = apierrors.NewConflict(schema.GroupResource{Resource: "inferenceservices"}, service.Name, errors.New("changed"))
			case tt.missing:
				refusal = apierrors.NewNotFound(schema.GroupResource{Resource: "inferenceservices"}, service.Name)
			case tt.fail:
				refusal = errors.New("unavailable")
			}
			if refusal != nil {
				opts = append(opts, fakeclient.FailingVerb(fakeclient.StatusPatch, fakeclient.EveryCall, refusal))
			}
			cl := fakeclient.New(t, opts...)
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(service), service); err != nil {
				t.Fatal(err)
			}
			r := InferenceServiceReconciler{Client: cl}
			var recorder *record.FakeRecorder
			if !tt.noRecorder {
				recorder = record.NewFakeRecorder(4)
				r.Recorder = recorder
			}
			got, err := r.notePlacementExecutionPending(t.Context(), service)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error = %v: %s", err, diff)
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatal(diff)
			}
			if tt.repeat {
				if got, err := r.notePlacementExecutionPending(t.Context(), service); err != nil || !got.IsZero() {
					t.Fatalf("repeat = %v, %v", got, err)
				}
			}
			if diff := cmp.Diff(1, writes.Count()); diff != "" {
				t.Fatalf("status writes (-want +got):\n%s", diff)
			}
			if recorder != nil {
				if diff := cmp.Diff(tt.wantWarnings, pendingPolicyWarnings(recorder)); diff != "" {
					t.Fatalf("warnings (-want +got):\n%s", diff)
				}
			}
			if tt.conflict || tt.missing || tt.fail {
				return
			}
			stored := &v1beta1.InferenceService{}
			if err := cl.Get(t.Context(), client.ObjectKeyFromObject(service), stored); err != nil {
				t.Fatal(err)
			}
			condition := stored.Status.GetCondition(v1beta1.PlacementReplicaFloorsReady)
			if condition == nil || condition.Status != corev1.ConditionUnknown || condition.Reason != placementExecutionPendingReason || condition.Message != placementExecutionPendingMessage {
				t.Fatalf("stored condition: %+v", condition)
			}
		})
	}
}

// The controller checks placement instructions before it reads deployment configuration.

func TestPlacementPolicyPreflight(t *testing.T) {
	policy, err := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a"})
	if err != nil {
		t.Fatal(err)
	}
	demand, err := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 1, SourceUID: "source-a", ClusterUID: "cluster-a",
		Demand: &v1beta1.PlacementDemandContract{Fingerprint: strings.Repeat("a", 64), Components: []v1beta1.PlacementComponentDemand{{Component: v1beta1.EngineComponent, RenderingHash: strings.Repeat("b", 64)}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, mode := range []constants.DeploymentModeType{constants.OMENative, constants.RawDeployment, constants.MultiNode, constants.VirtualDeployment} {
		t.Run(string(mode), func(t *testing.T) {
			for _, tt := range []struct {
				name        string
				origin      string
				policy      string
				deleting    bool
				engine      bool
				wantBlock   bool
				wantPending bool
			}{
				{name: "local service"},
				{name: "local malformed annotation ignored", policy: "{"},
				{name: "local future policy ignored", policy: `{"version":4}`},
				{name: "local ignores demand inventory", policy: demand},
				{name: "derived without policy", origin: "source-a", wantPending: true},
				{name: "supported policy", origin: "source-a", policy: policy},
				{name: "malformed policy", origin: "source-a", policy: "{", wantBlock: true},
				{name: "unknown version", origin: "source-a", policy: `{"version":4}`, wantBlock: true},
				{name: "supported demand", origin: "source-a", policy: demand, engine: true},
				{name: "undeclared demand component", origin: "source-a", policy: demand, wantBlock: true},
				{name: "wrong origin", origin: "source-b", policy: policy, wantBlock: true},
				{name: "deletion permits cleanup", origin: "source-a", policy: "{", deleting: true},
				{name: "missing execution permits cleanup", origin: "source-a", deleting: true},
			} {
				t.Run(tt.name, func(t *testing.T) {
					service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a", UID: "member-uid", ResourceVersion: "1", Annotations: map[string]string{}},
						Spec: v1beta1.InferenceServiceSpec{DeploymentMode: ptr.To(mode)}}
					if tt.engine {
						service.Spec.Engine = &v1beta1.EngineSpec{}
					}
					if tt.origin != "" {
						service.Annotations[constants.PlacementOriginUID] = tt.origin
					}
					if tt.policy != "" {
						service.Annotations[constants.PlacementExecution] = tt.policy
					}
					if tt.deleting {
						service.DeletionTimestamp = ptr.To(metav1.NewTime(time.Unix(100, 0)))
						service.Finalizers = []string{inferenceServiceFinalizer}
					}
					refused, writes := refusedObjectWrites(errors.New("unexpected object write"))
					cl := fakeclient.New(t, append([]fakeclient.Option{
						fakeclient.WithObjects(service), fakeclient.WithStatusSubresource(service),
					}, refused...)...)
					before := &v1beta1.InferenceService{}
					if err := cl.Get(t.Context(), client.ObjectKeyFromObject(service), before); err != nil {
						t.Fatal(err)
					}
					configReads := 0
					configErr := errors.New("configuration read reached")
					clientset := fake.NewClientset()
					clientset.PrependReactor("get", "configmaps", func(ktesting.Action) (bool, runtime.Object, error) {
						configReads++
						return true, nil, configErr
					})
					r := InferenceServiceReconciler{Client: cl, Clientset: clientset, Log: logr.Discard()}
					_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(service)})
					wantReads := 1
					if tt.wantBlock {
						wantReads = 0
						if err == nil || !strings.Contains(err.Error(), "placement") {
							t.Fatalf("error = %v, want invalid placement policy", err)
						}
					} else if !errors.Is(err, configErr) {
						t.Fatalf("error = %v, want continuation to configuration", err)
					}
					if diff := cmp.Diff(wantReads, configReads); diff != "" {
						t.Fatalf("configuration reads (-want +got):\n%s", diff)
					}
					if diff := cmp.Diff(0, writes()); diff != "" {
						t.Fatalf("object writes (-want +got):\n%s", diff)
					}
					stored := &v1beta1.InferenceService{}
					if err := cl.Get(t.Context(), client.ObjectKeyFromObject(service), stored); err != nil {
						t.Fatal(err)
					}
					if tt.wantPending {
						// Only the advisory condition is written; the service stays as it was.
						condition := stored.Status.GetCondition(v1beta1.PlacementReplicaFloorsReady)
						if condition == nil || condition.Status != corev1.ConditionUnknown || condition.Reason != "ExecutionPolicyPending" {
							t.Fatalf("pending policy condition: %+v", condition)
						}
						stored.Status.Conditions = nil
						before.ResourceVersion = stored.ResourceVersion
					}
					if diff := cmp.Diff(before, stored); diff != "" {
						t.Fatalf("stored service (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}
