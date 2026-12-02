package placement

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement/allocation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestObservePlannedMember(t *testing.T) {
	type result struct {
		MemberState       allocation.MemberState
		Reserved          int32
		PauseAcknowledged bool
		Applied           string
		Ready, Admitted   int32
	}
	steady := result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1, Ready: 1}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}
	componentReads := func(obj client.Object) bool { _, ok := obj.(*v1beta1.InferenceReplica); return ok }
	memberReads := func(obj client.Object) bool { _, ok := obj.(*v1beta1.InferenceService); return ok }
	surgePod := func(f *plannedObservationFixture) *corev1.Pod {
		pod := f.resources.pods[0].DeepCopy()
		pod.Name, pod.UID = "engine-0-b", "pod-b"
		pod.Labels[query.LabelPodOrdinal], pod.Labels[query.LabelRevisionHash] = "1", "b"
		return pod
	}
	for _, tt := range []struct {
		name    string
		edit    func(*plannedObservationFixture)
		want    result
		wantErr bool
		errText string
	}{
		{name: "observed component acknowledges pause", want: steady},
		{name: "complete contracted policy acknowledges pause", edit: func(f *plannedObservationFixture) { f.attachContract(t) }, want: steady},
		{name: "pruned demand cannot acknowledge pause", edit: func(f *plannedObservationFixture) {
			f.attachContract(t)
			f.resources.ir.Spec.PlacementExecution.Demand = nil
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "different component rendering cannot acknowledge pause", edit: func(f *plannedObservationFixture) {
			f.attachContract(t)
			f.resources.ir.Spec.PlacementExecution.Demand.Components[0].RenderingHash = strings.Repeat("c", 64)
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "different demand fingerprint cannot acknowledge pause", edit: func(f *plannedObservationFixture) {
			f.attachContract(t)
			f.resources.ir.Spec.PlacementExecution.Demand.Fingerprint = strings.Repeat("c", 64)
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "generic generation observation cannot acknowledge placement guards", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Status.PlacementObservedGeneration = 0
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "stale placement guard acknowledgement cannot grant authority", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Status.PlacementObservedGeneration--
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "gang width is verified through its PodGroup", edit: func(f *plannedObservationFixture) {
			f.resources.addGang()
			f.extraObjects = []client.Object{testMemberPodGroup(f.resources.ir)}
		}, want: steady},
		{name: "partial gang cannot claim whole replica admission", edit: func(f *plannedObservationFixture) {
			f.resources.addGang()
			f.extraObjects = []client.Object{testMemberPodGroup(f.resources.ir)}
			f.resources.pods = f.resources.pods[:1]
			f.resources.ir.Status.InstanceStatuses[0].PodCount = 1
			f.resources.ir.Status.InstanceStatuses[0].ServingPodCount = 1
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, PauseAcknowledged: true, Applied: "plan-a"}},
		{name: "creating partial gang has no admitted replica", edit: func(f *plannedObservationFixture) {
			f.resources.addGang()
			f.extraObjects = []client.Object{testMemberPodGroup(f.resources.ir)}
			f.resources.pods = f.resources.pods[:1]
			f.resources.ir.Status.ReadyReplicas = 0
			f.resources.ir.Status.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceCreating
			f.resources.ir.Status.InstanceStatuses[0].PodCount = 1
			f.resources.ir.Status.InstanceStatuses[0].ServingPodCount = 0
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, PauseAcknowledged: true, Applied: "plan-a"}},
		{name: "unresolved desired replicas are unknown", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Replicas = nil }, wantErr: true},
		{name: "router replicas remain a shared per member policy", edit: func(f *plannedObservationFixture) {
			ir := f.resources.ir.DeepCopy()
			ir.UID, ir.Name, ir.Spec.Component = "router-uid", "service-router", v1beta1.RouterComponent
			ir.Spec.Replicas = ptr.To[int32](8)
			pod := f.resources.pods[0].DeepCopy()
			pod.Name, pod.UID, pod.OwnerReferences[0].UID = "router-0", "router-pod", ir.UID
			f.extraObjects = []client.Object{ir, pod}
			f.components = append(f.components, v1beta1.RouterComponent)
		}, want: steady},
		{name: "router pods without the serving condition keep the member unready", edit: func(f *plannedObservationFixture) {
			// The router containers pass their probes but the ome.io/serving gate
			// is unset, so no router pod is Ready. The member's ingress and the
			// router's status still report ready, yet the member counts no ready replica.
			ir := f.resources.ir.DeepCopy()
			ir.UID, ir.Name, ir.Spec.Component = "router-uid", "service-router", v1beta1.RouterComponent
			ir.Spec.Replicas = ptr.To[int32](8)
			pod := f.resources.pods[0].DeepCopy()
			pod.Name, pod.UID, pod.OwnerReferences[0].UID = "router-0", "router-pod", ir.UID
			pod.Status.Conditions = []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionFalse, Reason: "ReadinessGatesNotReady"},
			}
			f.extraObjects = []client.Object{ir, pod}
			f.components = append(f.components, v1beta1.RouterComponent)
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, PauseAcknowledged: true, Applied: "plan-a", Admitted: 1}},
		{name: "router must be admitted before the member serves", edit: func(f *plannedObservationFixture) { f.components = append(f.components, v1beta1.RouterComponent) }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1}}},
		{name: "engine and decoder share whole replica accounting", edit: func(f *plannedObservationFixture) {
			ir := f.resources.ir.DeepCopy()
			ir.UID, ir.Name, ir.Spec.Component = "decoder-uid", "service-decoder", v1beta1.DecoderComponent
			ir.Spec.Replicas = ptr.To[int32](2)
			ir.Spec.PlacementReplicaLimit = ptr.To[int32](2)
			pod := f.resources.pods[0].DeepCopy()
			pod.Name, pod.UID, pod.OwnerReferences[0].UID = "decoder-0", "decoder-pod", ir.UID
			f.extraObjects = []client.Object{ir, pod}
			f.components = append(f.components, v1beta1.DecoderComponent)
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 2, Ready: 1}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "ratio floors count whole primary units", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Plan.Mode = v1beta1.PlacementModeAll
			memberPolicy := &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.DecoderComponent, Replicas: 2}, {Component: v1beta1.EngineComponent, Replicas: 1}}}
			a := f.source.Status.Placement.Candidates[0].Allocation
			a.CurrentHome, a.DesiredHome = memberPolicy, memberPolicy.DeepCopy()
			policy := executionPolicy(f.source, a)
			raw, err := protocol.Encode(policy)
			if err != nil {
				t.Fatal(err)
			}
			f.member.Annotations[constants.PlacementExecution] = raw
			f.resources.ir.Spec.PlacementExecution = policy.DeepCopy()
			f.extraObjects = f.decoderTwin(policy, 2)
			f.components = append(f.components, v1beta1.DecoderComponent)
		}, want: steady},
		{name: "split decoder is held to its apportioned floor", edit: func(f *plannedObservationFixture) {
			// Two fleet engines carry six decoders, so this one-engine member owes three.
			f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(6)}}
			f.extraObjects = f.decoderTwin(f.resources.ir.Spec.PlacementExecution, 2)
			f.components = append(f.components, v1beta1.DecoderComponent)
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1}}},
		{name: "a restarting decoder leaves an admitted member ready", edit: func(f *plannedObservationFixture) {
			// This one-engine member owes three decoders, has admitted all three,
			// and one of them is not ready yet.
			f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(6)}}
			decoder := f.decoderTwin(f.resources.ir.Spec.PlacementExecution, 3)
			decoder[0].(*v1beta1.InferenceReplica).Status.ReadyReplicas = 2
			f.extraObjects = decoder
			f.components = append(f.components, v1beta1.DecoderComponent)
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "columnar component acknowledges pause", edit: func(f *plannedObservationFixture) {
			f.resources.ir = columnarTwin(t, f.resources.ir)
			f.decodeBound = 1
		}, want: steady},
		{name: "unbounded columnar status is unknown", edit: func(f *plannedObservationFixture) { f.resources.ir = columnarTwin(t, f.resources.ir) }, wantErr: true},
		{name: "autoscaler request reserves uncreated instances", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Spec.Replicas = ptr.To[int32](3)
			f.resources.ir.Spec.PlacementReplicaLimit = ptr.To[int32](3)
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 3, Ready: 1}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "deferred autoscaler growth does not expand authority", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Replicas = ptr.To[int32](8) }, want: steady},
		{name: "unused limit remains committed", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.PlacementReplicaLimit = ptr.To[int32](3) }, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 3, Ready: 1}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "pruned growth limit cannot acknowledge pause", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.PlacementReplicaLimit = nil }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "negative desired replicas are unknown", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Replicas = ptr.To[int32](-1) }, wantErr: true},
		{name: "replaced source cannot inherit observations", edit: func(f *plannedObservationFixture) { f.source.Status.Placement.Plan.SourceUID = "older-source" }, wantErr: true},
		{name: "metadata annotation alone cannot acknowledge pause", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.PlacementExecution = nil }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "stale component generation cannot acknowledge pause", edit: func(f *plannedObservationFixture) { f.resources.ir.Status.ObservedGeneration-- }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "stale parent projection cannot acknowledge pause", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = "2"
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "source plan revision must reach every component", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.PlacementExecution.Revision-- }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "scale floor must reach component", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Replicas = ptr.To[int32](0) }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1, Ready: 1}, Ready: 1, Admitted: 1}},
		{name: "inherited decoder is required before acknowledgement", edit: func(f *plannedObservationFixture) { f.components = append(f.components, v1beta1.DecoderComponent) }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1}}},
		{name: "empty member is conclusively absent", edit: func(f *plannedObservationFixture) { f.member, f.resources.ir, f.resources.pods = nil, nil, nil }, want: result{MemberState: allocation.MemberState{Known: true, Absent: true}}},
		{name: "deleted service retains occupied components", edit: func(f *plannedObservationFixture) { f.member = nil }, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1}}},
		{name: "terminating service retains occupied components", edit: func(f *plannedObservationFixture) {
			now := metav1.Now()
			f.member.DeletionTimestamp = &now
			f.member.Finalizers = []string{"example.com/cleanup"}
		}, want: result{MemberState: allocation.MemberState{Known: true, Occupied: 1}}},
		{name: "ongoing surge preserves serving observation", edit: func(f *plannedObservationFixture) { f.resources.addSurge() }, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, Reserved: 1, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "ordinary local collision stays unverified", edit: func(f *plannedObservationFixture) { f.member.Annotations, f.member.Labels = nil, nil }, wantErr: true, errText: "member service ownership is unverified"},
		{name: "orphan pod blocks absence proof", edit: func(f *plannedObservationFixture) { f.resources.ir, f.member = nil, nil }, wantErr: true, errText: "member pods remain without identified live components"},
		{name: "pod of an unlisted component blocks observation", edit: func(f *plannedObservationFixture) {
			pod := f.resources.pods[0].DeepCopy()
			pod.Name, pod.UID, pod.OwnerReferences[0].UID = "engine-1", "pod-unlisted", "unlisted-component"
			f.extraObjects = []client.Object{pod}
		}, wantErr: true, errText: "member pods remain without identified live components"},
		{name: "orphan component needs source provenance", edit: func(f *plannedObservationFixture) { f.member = nil; f.resources.ir.Spec.PlacementExecution = nil }, wantErr: true, errText: "has unverified source identity"},
		{name: "orphan component from another cluster is unknown", edit: func(f *plannedObservationFixture) {
			f.member = nil
			f.resources.ir.Spec.PlacementExecution.ClusterUID = "other-cluster-uid"
		}, wantErr: true, errText: "has unverified source identity"},
		{name: "component of another service is unknown", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.ParentRef.Name = "other-service" }, wantErr: true, errText: "has unverified service ownership"},
		{name: "component from another member is unknown", edit: func(f *plannedObservationFixture) { f.resources.ir.OwnerReferences[0].UID = "replaced-member" }, wantErr: true, errText: "belongs to a different member service"},
		{name: "rewritten component from another member stays unknown", edit: func(f *plannedObservationFixture) {
			f.resources.ir.OwnerReferences[0].UID = "replaced-member"
			f.intercept = busyReads(0, componentReads)
		}, wantErr: true, errText: "belongs to a different member service"},
		{name: "unsupported component is unknown", edit: func(f *plannedObservationFixture) { f.resources.ir.Spec.Component = "unsupported" }, wantErr: true, errText: "has an unsupported role"},
		{name: "unresolved component set cannot grant credit", edit: func(f *plannedObservationFixture) { f.components = nil }, wantErr: true},
		{name: "unreadable pod inventory is unknown", edit: func(f *plannedObservationFixture) {
			f.intercept.List = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, pods := list.(*corev1.PodList); pods {
					return fmt.Errorf("pod inventory unavailable")
				}
				return c.List(ctx, list, opts...)
			}
		}, wantErr: true},
		{name: "unreadable inventory keeps the acknowledged plan", edit: func(f *plannedObservationFixture) {
			f.source.Status.Placement.Candidates[0].AppliedPlanID = "plan-a"
			f.source.Status.Placement.Candidates[0].ReadyReplicas = 1
			f.intercept.List = func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, components := list.(*v1beta1.InferenceReplicaList); components {
					return fmt.Errorf("member inventory unavailable")
				}
				return c.List(ctx, list, opts...)
			}
		}, wantErr: true},
		{name: "component status rewritten after the list is observed from the fresh read", edit: func(f *plannedObservationFixture) {
			f.resources.ir.Status.PlacementObservedGeneration = 0
			reads := 0
			f.intercept.Get = func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := c.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if ir, ok := obj.(*v1beta1.InferenceReplica); ok {
					reads++
					ir.Status.PlacementObservedGeneration = ir.Generation
					ir.ResourceVersion = fmt.Sprintf("rewritten-%d", reads)
				}
				return nil
			}
		}, want: steady},
		{name: "component rewritten between consecutive reads is observed", edit: func(f *plannedObservationFixture) {
			f.intercept = busyReads(1, componentReads)
		}, want: steady},
		{name: "member rewritten during the pass is observed", edit: func(f *plannedObservationFixture) {
			f.intercept = busyReads(0, memberReads)
		}, want: steady},
		{name: "pod created after the component snapshot is charged to its owner", edit: func(f *plannedObservationFixture) {
			created := surgePod(f)
			f.afterFirstComponentRead(func(ctx context.Context, c client.WithWatch) error { return c.Create(ctx, created) })
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 2}, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
		{name: "pod gone before the list keeps the snapshot's committed count", edit: func(f *plannedObservationFixture) {
			gone := client.ObjectKeyFromObject(&f.resources.pods[0])
			f.afterFirstComponentRead(func(ctx context.Context, c client.WithWatch) error {
				return c.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: gone.Name, Namespace: gone.Namespace}})
			})
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, PauseAcknowledged: true, Applied: "plan-a"}},
		{name: "reserved pod gone before the list keeps its reservation", edit: func(f *plannedObservationFixture) {
			f.resources.addSurge()
			reserved := surgePod(f)
			f.extraObjects = []client.Object{reserved}
			gone := client.ObjectKeyFromObject(reserved)
			f.afterFirstComponentRead(func(ctx context.Context, c client.WithWatch) error {
				return c.Delete(ctx, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: gone.Name, Namespace: gone.Namespace}})
			})
		}, want: result{MemberState: allocation.MemberState{Known: true, Applied: true, Occupied: 1}, Reserved: 1, PauseAcknowledged: true, Applied: "plan-a", Ready: 1, Admitted: 1}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := observationFixture(t)
			if tt.edit != nil {
				tt.edit(&fixture)
			}
			objects := []client.Object{}
			objects = append(objects, fixture.extraObjects...)
			if fixture.member != nil {
				objects = append(objects, fixture.member)
			}
			if fixture.resources.ir != nil {
				objects = append(objects, fixture.resources.ir)
			}
			for i := range fixture.resources.pods {
				objects = append(objects, &fixture.resources.pods[i])
			}
			scheme := testScheme(t)
			worker := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithInterceptorFuncs(fixture.intercept).Build()
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(scheme, clusters, fixture.source, plannedTestRegistration())
			r.InstanceStatusDecoder = irstatus.NewDecoder(fixture.decodeBound)
			observation, err := r.observePlannedMember(context.Background(), fixture.source, fixture.source.Status.Placement.Candidates[0], fixture.components)
			if (err != nil) != tt.wantErr {
				t.Fatalf("observation error = %v, want error %t", err, tt.wantErr)
			}
			if tt.wantErr {
				if tt.errText != "" && !strings.Contains(err.Error(), tt.errText) {
					t.Fatalf("observation error = %q, want %q", err, tt.errText)
				}
				type evidence struct {
					AllocationKnown, ObservationKnown bool
					AppliedPlan                       string
					Ready                             int32
				}
				// An unverified pass grants no credit and keeps the plan it last acknowledged.
				want := evidence{AppliedPlan: fixture.source.Status.Placement.Candidates[0].AppliedPlanID}
				got := evidence{observation.MemberState.Known, observation.Candidate.ObservationKnown, observation.Candidate.AppliedPlanID, observation.Candidate.ReadyReplicas}
				if diff := cmp.Diff(want, got); diff != "" {
					t.Errorf("unverified inventory evidence (-want +got):\n%s", diff)
				}
				return
			}
			got := result{MemberState: observation.MemberState, Reserved: observation.RolloutReserved, PauseAcknowledged: observation.PauseAcknowledged, Applied: observation.Candidate.AppliedPlanID, Ready: observation.Candidate.ReadyReplicas, Admitted: observation.Candidate.AdmittedReplicas}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("observation (-want +got):\n%s", diff)
			}
		})
	}
}

// decoderTwin clones the engine component as a decoder with the given
// replica count, two of which are admitted, ready and backed by live pods.
func (f *plannedObservationFixture) decoderTwin(policy *v1beta1.PlacementExecutionPolicy, replicas int32) []client.Object {
	ir := f.resources.ir.DeepCopy()
	ir.UID, ir.Name, ir.Spec.Component = "decoder-uid", "service-decoder", v1beta1.DecoderComponent
	ir.Spec.Replicas, ir.Spec.PlacementReplicaLimit = ptr.To(replicas), ptr.To(replicas)
	ir.Spec.PlacementExecution = policy.DeepCopy()
	ir.Status.ReadyReplicas = replicas
	first := ir.Status.InstanceStatuses[0]
	for index := int32(1); index < replicas; index++ {
		next := first
		next.Index = index
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, next)
	}
	out := []client.Object{ir}
	for index := range int(replicas) {
		pod := f.resources.pods[0].DeepCopy()
		pod.Name, pod.UID, pod.OwnerReferences[0].UID = fmt.Sprintf("decoder-%d", index), types.UID(fmt.Sprintf("decoder-pod-%d", index)), ir.UID
		pod.Labels[query.LabelInstanceIdx] = strconv.Itoa(index)
		out = append(out, pod)
	}
	return out
}

func (f *plannedObservationFixture) attachContract(t *testing.T) {
	t.Helper()
	attachCapacityContract(t, f.source)
	policy := executionPolicy(f.source, f.source.Status.Placement.Candidates[0].Allocation)
	raw, err := protocol.Encode(policy)
	if err != nil {
		t.Fatal(err)
	}
	f.member.Annotations[constants.PlacementExecution] = raw
	f.resources.ir.Spec.PlacementExecution = policy.DeepCopy()
}

func TestPlannedTrafficEvidence(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*v1beta1.TrafficMap, *v1beta1.CandidatePlacement)
		want [3]bool
	}{
		{name: "published member", want: [3]bool{true, true, false}},
		{name: "published zero proves requested drain", edit: func(tm *v1beta1.TrafficMap, c *v1beta1.CandidatePlacement) {
			c.Allocation.DrainRequested = true
			tm.Spec.Entries[0].Weight = 0
		}, want: [3]bool{true, false, true}},
		{name: "published empty map proves requested drain", edit: func(tm *v1beta1.TrafficMap, c *v1beta1.CandidatePlacement) {
			c.Allocation.DrainRequested = true
			tm.Spec.Entries = nil
		}, want: [3]bool{true, false, true}},
		{name: "unpublished zero acknowledges requested drain", edit: func(tm *v1beta1.TrafficMap, c *v1beta1.CandidatePlacement) {
			c.Allocation.DrainRequested = true
			tm.Spec.Entries[0].Weight = 0
			tm.Status.Published = false
			tm.Status.ObservedTrafficMapGeneration = 0
		}, want: [3]bool{true, false, true}},
		{name: "automatic zero is not a removal instruction", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) { tm.Spec.Entries[0].Weight = 0 }, want: [3]bool{true, false, false}},
		{name: "previous plan cannot acknowledge drain", edit: func(tm *v1beta1.TrafficMap, c *v1beta1.CandidatePlacement) {
			tm.Spec.PlacementPlanID = "older"
			c.Allocation.DrainRequested = true
			tm.Spec.Entries = nil
		}},
		{name: "previous source generation cannot grant credit", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) { tm.Spec.ObservedISVCGeneration-- }},
		{name: "publisher acknowledgement is independent", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) { tm.Status.Published = false }, want: [3]bool{true, true, false}},
		{name: "publisher generation is independent", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) { tm.Status.ObservedTrafficMapGeneration-- }, want: [3]bool{true, true, false}},
		{name: "different source provenance is unknown", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) {
			tm.Status.SourceUID = types.UID("other-source")
		}},
		{name: "different source owner is unknown", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) {
			tm.OwnerReferences[0].UID = "other-source"
		}},
		{name: "different endpoint cannot fund a move", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) {
			tm.Spec.Entries[0].Endpoint.Host = "other.example.com"
		}},
		{name: "duplicate cluster entries are unknown", edit: func(tm *v1beta1.TrafficMap, _ *v1beta1.CandidatePlacement) {
			tm.Spec.Entries = append(tm.Spec.Entries, tm.Spec.Entries[0])
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := plannedTestSource()
			candidate := *source.Status.Placement.Candidates[0].DeepCopy()
			candidate.Endpoint = &apis.URL{Scheme: "https", Host: "member.example.com"}
			tm := &v1beta1.TrafficMap{
				ObjectMeta: metav1.ObjectMeta{Name: source.Name, Namespace: source.Namespace, Generation: 4, OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(source, v1beta1.SchemeGroupVersion.WithKind("InferenceService"))}},
				Spec:       v1beta1.TrafficMapSpec{PlacementPlanID: source.Status.Placement.Plan.ID, ObservedISVCGeneration: source.Generation, Entries: []v1beta1.TrafficMapEntry{{Cluster: candidate.Cluster, Weight: 1, Endpoint: candidate.Endpoint.DeepCopy()}}},
				Status:     v1beta1.TrafficMapStatus{SourceUID: source.UID, Published: true, ObservedTrafficMapGeneration: 4},
			}
			if tt.edit != nil {
				tt.edit(tm, &candidate)
			}
			known, routable, drained := plannedTrafficEvidence(source, tm, candidate)
			if diff := cmp.Diff(tt.want, [3]bool{known, routable, drained}); diff != "" {
				t.Errorf("traffic evidence (-want +got):\n%s", diff)
			}
		})
	}
}

func TestFullPolicyReadyRequiresEveryReplicaFloor(t *testing.T) {
	for _, tt := range []struct {
		name                                   string
		engine, router                         int32
		terminal, stale, ingressPending, ready bool
	}{
		{name: "complete engine", engine: 1, ready: true},
		{name: "partial engine", engine: 2},
		{name: "complete engine and router", engine: 1, router: 1, ready: true},
		{name: "partial router", engine: 1, router: 2},
		{name: "terminal member", engine: 1, terminal: true},
		{name: "stale component acknowledgement", engine: 1, stale: true},
		{name: "ingress is not ready", engine: 1, ingressPending: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := observationFixture(t)
			a := f.source.Status.Placement.Candidates[0].Allocation
			a.CurrentReplicas, a.DesiredReplicas = tt.engine, tt.engine
			a.CurrentHome = &v1beta1.PlacementHomePolicy{InputDigest: "intent", ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: tt.engine}}}
			if tt.router > 0 {
				a.CurrentHome.ReplicaFloors = append(a.CurrentHome.ReplicaFloors, v1beta1.PlacementComponentFloor{Component: v1beta1.RouterComponent, Replicas: tt.router})
			}
			a.DesiredHome = a.CurrentHome.DeepCopy()
			policy := executionPolicy(f.source, a)
			raw, err := protocol.Encode(policy)
			if err != nil {
				t.Fatal(err)
			}
			f.member.Annotations[constants.PlacementExecution] = raw
			if tt.ingressPending {
				f.member.Status.SetCondition(v1beta1.IngressReady, &apis.Condition{Status: corev1.ConditionFalse})
			}
			if tt.terminal {
				f.member.Status.ModelStatus.TransitionStatus = v1beta1.InvalidSpec
			}
			f.resources.ir.Spec.PlacementExecution = policy.DeepCopy()
			f.resources.ir.Spec.Replicas, f.resources.ir.Spec.PlacementReplicaLimit = ptr.To(tt.engine), ptr.To(tt.engine)
			if tt.stale {
				f.resources.ir.Status.PlacementObservedGeneration = 0
			}
			objects := []client.Object{f.member, f.resources.ir, &f.resources.pods[0]}
			if tt.router > 0 {
				ir := f.resources.ir.DeepCopy()
				ir.Name, ir.UID, ir.Spec.Component = "service-router", "router-uid", v1beta1.RouterComponent
				ir.Spec.Replicas, ir.Spec.PlacementReplicaLimit = ptr.To(tt.router), ptr.To(tt.router)
				pod := f.resources.pods[0].DeepCopy()
				pod.Name, pod.UID, pod.OwnerReferences[0].UID = "router-0", "router-pod", ir.UID
				f.components = append(f.components, v1beta1.RouterComponent)
				objects = append(objects, ir, pod)
			}
			scheme := testScheme(t)
			worker := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
			r, _ := newPlacer(scheme, clusters, f.source, plannedTestRegistration())
			got, err := r.observePlannedMember(t.Context(), f.source, f.source.Status.Placement.Candidates[0], f.components)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.ready, got.FullPolicyReady); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.terminal, got.Terminal); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestCachedAbsenceCannotReleaseUnobservedMember(t *testing.T) {
	for _, state := range []string{"exists", "absent", "unreadable"} {
		t.Run(state, func(t *testing.T) {
			s := testScheme(t)
			fixture := observationFixture(t)
			var objects []client.Object
			if state == "exists" {
				objects = append(objects, fixture.member)
			}
			gets := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceService{})
			opts := []fakeclient.Option{fakeclient.WithObjects(objects...), gets}
			if state == "unreadable" {
				opts = append(opts, fakeclient.FailingVerb(fakeclient.Get, fakeclient.EveryCall, context.DeadlineExceeded).OnKind(&v1beta1.InferenceService{}))
			}
			worker := memberWorker(t, s, opts...)
			cached := &staleCacheClient{WithWatch: worker}
			clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": cached}}, uid: "member-a-uid"}
			r, _ := newPlacer(s, clusters, fixture.source, plannedTestRegistration())
			got, err := r.observePlannedMember(t.Context(), fixture.source, fixture.source.Status.Placement.Candidates[0], fixture.components)
			require.Equal(t, 1, gets.Count(), "allocation release requires one direct absence confirmation")
			if state == "absent" {
				require.NoError(t, err)
				require.True(t, got.MemberState.Absent)
			} else {
				require.Error(t, err)
				require.False(t, got.MemberState.Known)
				require.False(t, got.MemberState.Absent)
			}
		})
	}
}

// heldMemberFixture observes member-a while a Split plan of 8 engines grows
// member-b from 2 engines to 4. member-a keeps its 4 engines, but decoder
// weights of 1 and 7 give it one of the 6 decoders that the 6 running engines
// carry. OME holds member-a's copy at a minimum of copyDecoders decoders until
// member-b's replacements serve; member-a runs running of them, and its IR asks
// for requested.
func heldMemberFixture(t *testing.T, copyDecoders, requested, running int32) plannedObservationFixture {
	t.Helper()
	f := observationFixture(t)
	f.source.Spec.Placement.Split.Replicas = ptr.To[int32](8)
	f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(8)}}
	weigh := func(allocation *v1beta1.CandidateAllocationStatus, decoderWeight int64) {
		allocation.Matched, allocation.Weight = true, ptr.To[int64](1)
		allocation.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: v1beta1.DecoderComponent, Weight: ptr.To(decoderWeight)}}
	}
	held := f.source.Status.Placement.Candidates[0].Allocation
	held.OriginalReplicas, held.CurrentReplicas, held.DesiredReplicas = 4, 4, 4
	weigh(held, 1)
	growing := &v1beta1.CandidateAllocationStatus{ClusterUID: "member-b-uid", OriginalReplicas: 2, CurrentReplicas: 2, DesiredReplicas: 4}
	weigh(growing, 7)
	f.source.Status.Placement.Candidates = append(f.source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "member-b", Allocation: growing})
	f.member.Spec.Engine.MinReplicas, f.member.Spec.Engine.MaxReplicas = ptr.To(4), 4
	f.member.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(copyDecoders)), MaxReplicas: int(copyDecoders)}}
	f.resources.ir.Spec.Replicas, f.resources.ir.Spec.PlacementReplicaLimit = ptr.To[int32](4), ptr.To[int32](4)
	decoder := f.decoderTwin(f.resources.ir.Spec.PlacementExecution, running)
	ir := decoder[0].(*v1beta1.InferenceReplica)
	ir.Spec.Replicas, ir.Spec.PlacementReplicaLimit = ptr.To(requested), ptr.To(requested)
	f.extraObjects = decoder
	f.components = append(f.components, v1beta1.DecoderComponent)
	return f
}

// ratioRiseFixture observes member-a while a Split plan of 4 engines moves its
// 2 engines to member-b and raises the decoder minimum from 4 to 6. The
// decoders follow the engines, so while both members still run 2 engines each
// one's next share is 3 decoders. member-a's copy still sets the old ratio's
// minimum of 2 decoders, and it runs requested of them; desired is its engine
// share in the new plan.
func ratioRiseFixture(t *testing.T, desired, requested int32) plannedObservationFixture {
	t.Helper()
	f := observationFixture(t)
	f.source.Spec.Placement.Split.Replicas = ptr.To[int32](4)
	f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(6)}}
	member := f.source.Status.Placement.Candidates[0].Allocation
	member.OriginalReplicas, member.CurrentReplicas, member.DesiredReplicas = 2, 2, desired
	f.source.Status.Placement.Candidates = append(f.source.Status.Placement.Candidates, v1beta1.CandidatePlacement{Cluster: "member-b", Allocation: &v1beta1.CandidateAllocationStatus{
		ClusterUID: "member-b-uid", Matched: true, OriginalReplicas: 2, CurrentReplicas: 2, DesiredReplicas: 4 - desired, Weight: ptr.To[int64](1),
	}})
	f.member.Spec.Engine.MinReplicas, f.member.Spec.Engine.MaxReplicas = ptr.To(2), 2
	f.member.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(2), MaxReplicas: 2}}
	f.resources.ir.Spec.Replicas, f.resources.ir.Spec.PlacementReplicaLimit = ptr.To[int32](2), ptr.To[int32](2)
	decoder := f.decoderTwin(f.resources.ir.Spec.PlacementExecution, 2)
	ir := decoder[0].(*v1beta1.InferenceReplica)
	ir.Spec.Replicas, ir.Spec.PlacementReplicaLimit = ptr.To(requested), ptr.To(requested)
	f.extraObjects = decoder
	f.components = append(f.components, v1beta1.DecoderComponent)
	return f
}

// observeFixture runs one planned observation of the fixture's member.
func observeFixture(t *testing.T, f plannedObservationFixture) plannedMemberObservation {
	t.Helper()
	objects := append([]client.Object{f.member, f.resources.ir}, f.extraObjects...)
	for i := range f.resources.pods {
		objects = append(objects, &f.resources.pods[i])
	}
	scheme := testScheme(t)
	worker := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithInterceptorFuncs(f.intercept).Build()
	clusters := identifiedTestClusters{fakeClusters: fakeClusters{m: map[string]workloadcluster.SelectivelyCachingClient{"member-a": workloadcluster.NewNeverCachingClient(worker)}}, uid: "member-a-uid"}
	r, _ := newPlacer(scheme, clusters, f.source, plannedTestRegistration())
	r.InstanceStatusDecoder = irstatus.NewDecoder(f.decodeBound)
	observation, err := r.observePlannedMember(context.Background(), f.source, f.source.Status.Placement.Candidates[0], f.components)
	if err != nil {
		t.Fatal(err)
	}
	return observation
}

// A member keeps decoders above its next share until their replacements on
// other clusters serve, and its copy's minimum keeps them running. The move's
// surge allowance counts them in engine units at the copy's own ratio, so a
// member that runs its copy's minimum costs its engine target, however small
// its next share; a decoder above the copy's minimum still costs surge, even
// after the member's target drops. Measured against the next share, every kept
// decoder stays excess, so a finished move waits for it.
func TestKeptDecodersCountAgainstTheMemberCopyMinimum(t *testing.T) {
	type units struct{ Occupied, Reserved, AllowanceOccupied, AllowanceReserved int32 }
	for _, tt := range []struct {
		name                                 string
		copyDecoders, requested, run, target int32
		surging, noDecoderMinimum            bool
		want                                 units
	}{
		{name: "decoders at the copy's minimum cost the engine target", copyDecoders: 3, requested: 3, run: 3,
			want: units{Occupied: 12, AllowanceOccupied: 4}},
		{name: "a decoder above the copy's minimum costs surge", copyDecoders: 3, requested: 4, run: 4,
			want: units{Occupied: 16, AllowanceOccupied: 6}},
		{name: "a decoder's rollout surge costs surge at the copy's minimum", copyDecoders: 3, requested: 3, run: 3, surging: true,
			want: units{Occupied: 12, Reserved: 4, AllowanceOccupied: 4, AllowanceReserved: 2}},
		{name: "decoders above a lowered copy minimum cost surge until they leave", copyDecoders: 1, requested: 1, run: 3,
			want: units{Occupied: 12, AllowanceOccupied: 12}},
		{name: "without a decoder minimum each decoder costs one unit", copyDecoders: 3, requested: 4, run: 4, noDecoderMinimum: true,
			want: units{Occupied: 4, AllowanceOccupied: 4}},
		{name: "decoders above the copy's minimum still cost surge after the member's target drops", copyDecoders: 3, requested: 6, run: 6, target: 2,
			want: units{Occupied: 12, AllowanceOccupied: 8}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := heldMemberFixture(t, tt.copyDecoders, tt.requested, tt.run)
			if tt.noDecoderMinimum {
				f.source.Spec.Decoder.MinReplicas = ptr.To(0)
			}
			if tt.target > 0 {
				members := f.source.Status.Placement.Candidates
				members[0].Allocation.CurrentReplicas, members[0].Allocation.DesiredReplicas = tt.target, tt.target
				members[1].Allocation.DesiredReplicas = 8 - tt.target
			}
			if tt.surging {
				decoder := f.extraObjects[0].(*v1beta1.InferenceReplica)
				decoder.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
					Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: "service-engine-b",
				}
			}
			observation := observeFixture(t, f)
			if !observation.MemberState.Known {
				t.Fatalf("observation is unknown: %+v", observation.MemberState)
			}
			state, reserved := observation.allowanceState()
			got := units{observation.MemberState.Occupied, observation.RolloutReserved, state.Occupied, reserved}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("engine units (-want +got):\n%s", diff)
			}
		})
	}
}

// A member the plan removes keeps the minimums on its copy: OME stops writing
// the copy once the member no longer matches. When a higher decoder ratio
// raises that member's next share, its acknowledgement compares its decoders
// with the copy's minimum, so the move is not held for growth OME never asks
// the member for. A member that stays must still reach its raised share.
func TestRemovedMemberAcknowledgesAtItsCopyMinimum(t *testing.T) {
	type result struct{ Applied, PauseAcknowledged bool }
	for _, tt := range []struct {
		name               string
		desired, requested int32
		want               result
	}{
		{name: "a removed member at its copy's minimum acknowledges", desired: 0, requested: 2, want: result{Applied: true, PauseAcknowledged: true}},
		{name: "a removed member below its copy's minimum cannot acknowledge", desired: 0, requested: 1},
		{name: "a staying member waits for its raised share", desired: 2, requested: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			observation := observeFixture(t, ratioRiseFixture(t, tt.desired, tt.requested))
			if !observation.MemberState.Known {
				t.Fatalf("observation is unknown: %+v", observation.MemberState)
			}
			got := result{observation.MemberState.Applied, observation.PauseAcknowledged}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Errorf("acknowledgement (-want +got):\n%s", diff)
			}
		})
	}
}
