package coordination

import (
	"context"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// TestReconcile_GroupObservationDecodesColumnarV2 checks the observation read
// path at the reconcile level: the cached client carries no row decoder, so
// the reconcile must pair it with the decoder the live reader carries. With a
// ColumnarV2-stored InferenceReplica in a declared group, the pass succeeds
// with a decoding reader and fails closed without one.
func TestReconcile_GroupObservationDecodesColumnarV2(t *testing.T) {
	t.Parallel()
	newFixture := func() (*v1beta1.InferenceService, runtime.Object, runtime.Object) {
		isvc := testOMENativeISVC()
		isvc.Spec.Rollout = singleEngineGroup()
		revision := isvc.Name + "-engine-engineHash"
		pod := buildPod(isvc, v1beta1.EngineComponent, "engineHash", 0)
		engineIR := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas:        1,
				ReadyReplicas:   1,
				CurrentRevision: revision,
				UpdateRevision:  revision,
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
					{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
				},
			},
		}
		return isvc, columnarTwin(t, engineIR), pod
	}

	t.Run("decodes through the live reader's decoder", func(t *testing.T) {
		isvc, stored, pod := newFixture()
		c := testClient(pod, stored)
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC:                     isvc,
			Client:                   c,
			Reader:                   irstatus.NewReader(c, irstatus.NewDecoder(64)),
			Now:                      time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("reconcile with a ColumnarV2-stored InferenceReplica: %v", err)
		}
		if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) != 1 {
			t.Fatalf("group observation must be recorded: %+v", isvc.Status.RolloutCoordination)
		}
	})

	t.Run("fails closed without a decoder", func(t *testing.T) {
		isvc, stored, pod := newFixture()
		c := testClient(pod, stored)
		_, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC:                     isvc,
			Client:                   c,
			Reader:                   c,
			Now:                      time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		})
		if err == nil || !strings.Contains(err.Error(), "cardinality limit") {
			t.Fatalf("a reader without a decoder must fail the pass on a ColumnarV2 object, got %v", err)
		}
	})
}

func TestReconcile_RecordsAnEarlierVersionOnlyIfBothInstancesRunIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, unreadyVersion, want string
	}{
		{"both instances still run version 1", "v1", "v1"},
		{"the unready instance runs version 2", "v2", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := testOMENativeISVC()
			prefix := isvc.Name + "-engine-"
			ir := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
				Status: v1beta1.InferenceReplicaStatus{
					Replicas: 2, ReadyReplicas: 1, ServingReplicas: 1, UpdateRevision: prefix + "v3",
					InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
						{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prefix + "v1"},
						{Index: 1, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: prefix + tc.unreadyVersion},
					},
				},
			}
			pod := buildPod(isvc, v1beta1.EngineComponent, "v1", 0)
			for _, stored := range []*v1beta1.InferenceReplica{ir, columnarTwin(t, ir)} {
				svc := isvc.DeepCopy()
				c := testClient(endpointsListed(svc, pod, stored)...)
				_, err := Reconcile(context.Background(), ReconcileInputs{
					ISVC: svc, Client: c, Reader: irstatus.NewReader(c, irstatus.NewDecoder(2)),
					ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
				})
				if err != nil {
					t.Fatal(err)
				}
				cs := svc.Status.Components[v1beta1.EngineComponent]
				if len(cs.Traffic) != 1 || cs.Traffic[0].RevisionName != prefix+"rev-v1" || cs.Traffic[0].Percent != 100 {
					t.Fatalf("version 1 should serve all traffic, got %+v", cs.Traffic)
				}
				if got := query.RevisionFromName(cs.LatestRolledoutRevision).Hash(); got != tc.want {
					t.Errorf("recorded %q, want %q", got, tc.want)
				}
				if cs.LatestReadyRevision != "" || cs.PreviousRolledoutRevision != "" {
					t.Errorf("want empty Ready and previous versions, got %q and %q", cs.LatestReadyRevision, cs.PreviousRolledoutRevision)
				}
			}
		})
	}
}

func TestRequestedVersionWaitsForEveryRunningInstance(t *testing.T) {
	t.Parallel()
	const engine = v1beta1.EngineComponent
	first := settledRow("example", engine, 0, "v2")
	pending := v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceCreating}
	earlier := settledRow("example", engine, 1, "v1")
	updated := settledRow("example", engine, 1, "v2")

	for _, tc := range []struct {
		name              string
		second            v1beta1.OMENativeInstanceStatus
		replicas, updated int32
		want              bool
	}{
		{"the second engine has no pods yet", pending, 1, 1, false},
		{"the counts include an engine on version 1", earlier, 2, 2, false},
		{"both run version 2 before the total catches up", updated, 1, 1, false},
		{"both run version 2 before the updated count catches up", updated, 2, 1, false},
		{"both engines and counts agree", updated, 2, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{
				UpdateRevision: first.RunningRevision, Replicas: tc.replicas, UpdatedReplicas: tc.updated,
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{first, tc.second},
			}}
			for _, stored := range []*v1beta1.InferenceReplica{ir, columnarTwin(t, ir)} {
				got, err := allInstancesRunRevision(&stored.Status, "v2", irstatus.NewDecoder(2))
				if err != nil {
					t.Fatal(err)
				}
				if got != tc.want {
					t.Errorf("all engines reported on version 2 = %t, want %t", got, tc.want)
				}
			}
		})
	}
}
