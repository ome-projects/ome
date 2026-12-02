package placement

import (
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type memberResourceFixture struct {
	ir        *v1beta1.InferenceReplica
	pods      []corev1.Pod
	gangSizes map[string]int32
}

func resourceFixture() memberResourceFixture {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", UID: "engine-uid"},
		Spec:       v1beta1.InferenceReplicaSpec{Runners: []v1beta1.Runner{{Name: "default", Size: 1}}},
		Status: v1beta1.InferenceReplicaStatus{
			ReadyReplicas:    1,
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{readyMemberRow()},
		},
	}
	pod := readyMemberLivePod("engine-0")
	pod.UID = "pod-a"
	pod.OwnerReferences = []metav1.OwnerReference{{
		APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "InferenceReplica", Name: ir.Name, UID: ir.UID, Controller: ptr.To(true),
	}}
	return memberResourceFixture{ir: ir, pods: []corev1.Pod{*pod}}
}

func (f *memberResourceFixture) addSurge() {
	f.ir.Status.InstanceStatuses[0].Operation = &v1beta1.InstanceOperation{
		Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: "service-engine-b",
	}
}

func (f *memberResourceFixture) addGang() {
	f.gangSizes = map[string]int32{"engine-0-a": 2}
	f.ir.Spec.Runners = []v1beta1.Runner{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
	f.ir.Status.InstanceStatuses[0].PodCount = 2
	f.ir.Status.InstanceStatuses[0].ServingPodCount = 2
	f.pods[0].Labels[query.LabelPodGroup] = "engine-0-a"
	f.pods[0].Labels[query.LabelRunner] = "leader"
	worker := *f.pods[0].DeepCopy()
	worker.UID, worker.Name = "pod-worker", "engine-worker-0"
	worker.Labels[query.LabelRunner] = "worker"
	f.pods = append(f.pods, worker)
}

func TestCountMemberResources(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*memberResourceFixture)
		want    memberResourceCount
		wantErr bool
	}{
		{name: "steady serving instance", want: memberResourceCount{Occupied: 1, Ready: 1}},
		{name: "admission observation required for readiness credit", edit: func(f *memberResourceFixture) { f.ir.Status.InstanceStatuses[0].Admitted = false }, want: memberResourceCount{Occupied: 1}},
		{name: "empty component", edit: func(f *memberResourceFixture) { f.pods = nil }},
		{name: "pending pod consumes capacity", edit: func(f *memberResourceFixture) { f.pods[0].Status.Phase = corev1.PodPending }, want: memberResourceCount{Occupied: 1}},
		{name: "terminating pod consumes capacity", edit: func(f *memberResourceFixture) { now := metav1.Now(); f.pods[0].DeletionTimestamp = &now }, want: memberResourceCount{Occupied: 1}},
		{name: "drained pod consumes capacity", edit: func(f *memberResourceFixture) { f.pods[0].Status.Conditions[1].Status = corev1.ConditionFalse }, want: memberResourceCount{Occupied: 1}},
		{name: "unready pod consumes capacity", edit: func(f *memberResourceFixture) { f.pods[0].Status.Conditions[0].Status = corev1.ConditionFalse }, want: memberResourceCount{Occupied: 1}},
		{name: "pod without conditions consumes capacity", edit: func(f *memberResourceFixture) { f.pods[0].Status.Conditions = nil }, want: memberResourceCount{Occupied: 1}},
		{name: "aggregate readiness caps credit", edit: func(f *memberResourceFixture) { f.ir.Status.ReadyReplicas = 0 }, want: memberResourceCount{Occupied: 1}},
		{name: "status incarnation mismatch cannot fund a move", edit: func(f *memberResourceFixture) { f.ir.Status.InstanceStatuses[0].Incarnation = 1 }, want: memberResourceCount{Occupied: 1}},
		{name: "status revision mismatch cannot fund a move", edit: func(f *memberResourceFixture) { f.ir.Status.InstanceStatuses[0].RunningRevision = "service-engine-b" }, want: memberResourceCount{Occupied: 1}},
		{name: "surge reserves a missing pod", edit: (*memberResourceFixture).addSurge, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "surge drain retains its reservation", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.Step = workloadtypes.UpdateStepSurgeDrain
		}, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "surge drain settle retains its reservation", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.Step = workloadtypes.UpdateStepSurgeDrainSettle
		}, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "non surge update has no reservation", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.Step = "Recreate"
		}, want: memberResourceCount{Occupied: 1}},
		{name: "materialized surge is counted once", edit: func(f *memberResourceFixture) {
			f.addSurge()
			pod := *f.pods[0].DeepCopy()
			pod.UID, pod.Name = "surge-uid", "surge"
			pod.Labels[query.LabelPodOrdinal], pod.Labels[query.LabelRevisionHash] = "1", "b"
			f.pods = append(f.pods, pod)
		}, want: memberResourceCount{Occupied: 2}},
		{name: "same revision surge retains both physical pods", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.TargetRevision = "service-engine-a"
			pod := *f.pods[0].DeepCopy()
			pod.UID, pod.Name, pod.Labels[query.LabelPodOrdinal] = "surge-uid", "surge", "1"
			f.pods = append(f.pods, pod)
		}, want: memberResourceCount{Occupied: 2}},
		{name: "alternating surge reserves ordinal zero", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].ActiveOrdinal = 1
			f.pods[0].Labels[query.LabelPodOrdinal] = "1"
		}, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "complete gang is one ready replica", edit: (*memberResourceFixture).addGang, want: memberResourceCount{Occupied: 1, Ready: 1}},
		{name: "partial gang cannot borrow aggregate readiness", edit: func(f *memberResourceFixture) {
			f.addGang()
			f.pods = f.pods[:1]
			f.ir.Status.InstanceStatuses[0].PodCount = 1
			f.ir.Status.InstanceStatuses[0].ServingPodCount = 1
		}, want: memberResourceCount{Occupied: 1}},
		{name: "unresolved gang width cannot grant readiness", edit: func(f *memberResourceFixture) { f.addGang(); f.gangSizes = nil }, want: memberResourceCount{Occupied: 1}},
		{name: "partial gang still occupies whole replica", edit: func(f *memberResourceFixture) { f.addGang(); f.pods = f.pods[:1] }, want: memberResourceCount{Occupied: 1}},
		{name: "terminating gang member prevents readiness credit", edit: func(f *memberResourceFixture) { f.addGang(); now := metav1.Now(); f.pods[1].DeletionTimestamp = &now }, want: memberResourceCount{Occupied: 1}},
		{name: "old gang remains whole after single pod spec change", edit: func(f *memberResourceFixture) {
			f.addGang()
			f.ir.Spec.Runners = []v1beta1.Runner{{Name: "default", Size: 1}}
		}, want: memberResourceCount{Occupied: 1, Ready: 1}},
		{name: "old single pods stay separate after gang spec change", edit: func(f *memberResourceFixture) {
			f.ir.Spec.Runners = []v1beta1.Runner{{Name: "worker", Size: 2}}
			pod := *f.pods[0].DeepCopy()
			pod.UID, pod.Name, pod.Labels[query.LabelPodOrdinal] = "surge-uid", "surge", "1"
			f.pods = append(f.pods, pod)
		}, want: memberResourceCount{Occupied: 2}},
		{name: "gang target reservation", edit: func(f *memberResourceFixture) {
			f.addGang()
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.SurgeIndex = ptr.To[int32](1)
			f.ir.Status.InstanceStatuses = append(f.ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 1, Incarnation: 2})
		}, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "partial target gang consumes reservation", edit: func(f *memberResourceFixture) {
			f.addGang()
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.SurgeIndex = ptr.To[int32](1)
			f.ir.Status.InstanceStatuses = append(f.ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 1})
			pod := *f.pods[0].DeepCopy()
			pod.UID, pod.Name = "target-uid", "target-leader"
			pod.Labels[query.LabelInstanceIdx], pod.Labels[query.LabelRevisionHash], pod.Labels[query.LabelPodGroup] = "1", "b", "target-gang"
			f.pods = append(f.pods, pod)
		}, want: memberResourceCount{Occupied: 2}},
		{name: "queued migration has no reservation", edit: func(f *memberResourceFixture) {
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseAccepted}}
		}, want: memberResourceCount{Occupied: 1, Ready: 1}},
		{name: "terminal migration has no reservation", edit: func(f *memberResourceFixture) {
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseCompleted, SurgeInstance: ptr.To[int32](1)}}
		}, want: memberResourceCount{Occupied: 1, Ready: 1}},
		{name: "allocated migration reserves before target revision stamp", edit: func(f *memberResourceFixture) {
			f.ir.Status.InstanceStatuses = append(f.ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 1})
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseSurgePending, SourceInstance: 0, SurgeInstance: ptr.To[int32](1)}}
		}, want: memberResourceCount{Occupied: 1, Reserved: 1, Ready: 1}},
		{name: "migration and update cannot double count a shared target", edit: func(f *memberResourceFixture) {
			f.addGang()
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.SurgeIndex = ptr.To[int32](1)
			f.ir.Status.InstanceStatuses = append(f.ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{Index: 1, RunningRevision: "service-engine-b"})
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseSurgePending, SourceInstance: 0, SurgeInstance: ptr.To[int32](1)}}
		}, want: memberResourceCount{Occupied: 1, Reserved: 1}},
		{name: "missing component", edit: func(f *memberResourceFixture) { f.ir = nil }, wantErr: true},
		{name: "active migration cannot lose its reservation", edit: func(f *memberResourceFixture) {
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseSurgePending}}
		}, wantErr: true},
		{name: "unidentified component", edit: func(f *memberResourceFixture) { f.ir.UID = "" }, wantErr: true},
		{name: "missing runner shape", edit: func(f *memberResourceFixture) { f.ir.Spec.Runners = nil }, wantErr: true},
		{name: "unresolved runner size", edit: func(f *memberResourceFixture) { f.ir.Spec.Runners[0].Size = 0 }, wantErr: true},
		{name: "negative readiness", edit: func(f *memberResourceFixture) { f.ir.Status.ReadyReplicas = -1 }, wantErr: true},
		{name: "pod without UID", edit: func(f *memberResourceFixture) { f.pods[0].UID = "" }, wantErr: true},
		{name: "pod without owner", edit: func(f *memberResourceFixture) { f.pods[0].OwnerReferences = nil }, wantErr: true},
		{name: "replaced component owner", edit: func(f *memberResourceFixture) { f.pods[0].OwnerReferences[0].UID = "other-uid" }, wantErr: true},
		{name: "wrong component owner kind", edit: func(f *memberResourceFixture) { f.pods[0].OwnerReferences[0].Kind = "InferenceService" }, wantErr: true},
		{name: "duplicate instance rows", edit: func(f *memberResourceFixture) {
			f.ir.Status.InstanceStatuses = append(f.ir.Status.InstanceStatuses, f.ir.Status.InstanceStatuses[0])
		}, wantErr: true},
		{name: "unresolved target revision", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.TargetRevision = ""
		}, wantErr: true},
		{name: "unresolved surge target", edit: func(f *memberResourceFixture) {
			f.addSurge()
			f.ir.Status.InstanceStatuses[0].Operation.SurgeIndex = ptr.To[int32](1)
		}, wantErr: true},
		{name: "unresolved migration target", edit: func(f *memberResourceFixture) {
			f.ir.Status.Migrations = []v1beta1.MigrationStatus{{Phase: v1beta1.MigrationPhaseSurgePending, SurgeInstance: ptr.To[int32](1)}}
		}, wantErr: true},
		{name: "invalid active ordinal", edit: func(f *memberResourceFixture) { f.addSurge(); f.ir.Status.InstanceStatuses[0].ActiveOrdinal = 2 }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := resourceFixture()
			if tt.edit != nil {
				tt.edit(&fixture)
			}
			got, err := countMemberResources(fixture.ir, fixture.pods, fixture.gangSizes)
			if (err != nil) != tt.wantErr {
				t.Fatalf("count error = %v, want error %t", err, tt.wantErr)
			}
			if !tt.wantErr {
				if diff := cmp.Diff(tt.want, got); diff != "" {
					t.Errorf("resources (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestMemberSlotRejectsUnresolvedLabels(t *testing.T) {
	for _, tt := range []struct{ name, key, value string }{
		{name: "missing index", key: query.LabelInstanceIdx},
		{name: "negative index", key: query.LabelInstanceIdx, value: "-1"},
		{name: "overflow index", key: query.LabelInstanceIdx, value: "2147483648"},
		{name: "invalid incarnation", key: query.LabelInstanceIncarnation, value: "bad"},
		{name: "negative incarnation", key: query.LabelInstanceIncarnation, value: "-1"},
		{name: "negative ordinal", key: query.LabelPodOrdinal, value: "-1"},
		{name: "invalid ordinal", key: query.LabelPodOrdinal, value: "bad"},
		{name: "missing revision", key: query.LabelRevisionHash},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := resourceFixture()
			fixture.pods[0].Labels[tt.key] = tt.value
			if _, err := countMemberResources(fixture.ir, fixture.pods, fixture.gangSizes); err == nil {
				t.Fatal("unresolved pod identity authorized resource accounting")
			}
		})
	}
}

func testMemberPodGroup(ir *v1beta1.InferenceReplica) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]interface{}{
		"apiVersion": "scheduling.x-k8s.io/v1alpha1", "kind": "PodGroup",
		"metadata": map[string]interface{}{"name": "engine-0-a", "namespace": ir.Namespace, "uid": "group-a", "ownerReferences": []interface{}{map[string]interface{}{
			"apiVersion": v1beta1.SchemeGroupVersion.String(), "kind": "InferenceReplica", "name": ir.Name, "uid": string(ir.UID), "controller": true,
		}}},
		"spec": map[string]interface{}{"minMember": int64(2)},
	}}
}

// labelMemberPodGroup stamps the service and component labels the gang creator
// writes, which make the group visible to a selector list.
func labelMemberPodGroup(group *unstructured.Unstructured, ir *v1beta1.InferenceReplica) {
	group.SetLabels(map[string]string{
		constants.InferenceServicePodLabelKey: ir.NamePrefix(),
		constants.OMEComponentLabel:           string(ir.Spec.Component),
	})
}

func TestMemberGangSizesListsComponentGangsOnce(t *testing.T) {
	fixture := resourceFixture()
	fixture.ir.Spec.Component = v1beta1.EngineComponent
	fixture.ir.Spec.ParentRef = &v1beta1.ParentReference{Name: "service"}
	template := fixture.pods[0]
	fixture.pods = nil
	want := map[string]int32{}
	objects := []client.Object{}
	for i := range 3 {
		name := fmt.Sprintf("service-engine-%d", i)
		pod := *template.DeepCopy()
		pod.Name, pod.UID = name, types.UID(name)
		pod.Labels[query.LabelPodGroup] = name
		fixture.pods = append(fixture.pods, pod)
		group := testMemberPodGroup(fixture.ir)
		group.SetName(name)
		labelMemberPodGroup(group, fixture.ir)
		objects = append(objects, group)
		want[name] = 2
	}
	gets, lists := fakeclient.CountingVerb(fakeclient.Get), fakeclient.CountingVerb(fakeclient.List)
	cl := fakeclient.New(t, fakeclient.WithObjects(objects...), gets, lists)
	got, err := memberGangSizes(t.Context(), cl, fixture.ir, fixture.pods)
	if err != nil {
		t.Fatalf("gang read error = %v", err)
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("gang widths (-want +got):\n%s", diff)
	}
	if lists.Count() != 1 || gets.Count() != 0 {
		t.Errorf("reads = %d lists and %d gets, want one list independent of gang count", lists.Count(), gets.Count())
	}
}

func TestMemberGangSizesReadsNextPodAfterList(t *testing.T) {
	fixture := resourceFixture()
	fixture.addGang()
	group := testMemberPodGroup(fixture.ir)
	labelMemberPodGroup(group, fixture.ir)
	gets := fakeclient.CountingVerb(fakeclient.Get)
	changeNextPod := fakeclient.EditedRead(func(_ *unstructured.UnstructuredList) {
		fixture.pods[1].Labels[query.LabelPodGroup] = "engine-0-b"
	})
	reads := fakeclient.New(t, fakeclient.WithObjects(group), gets, changeNextPod)
	status, err := verifiedComponentAdmission(t.Context(), reads, fixture.ir, fixture.pods)
	if status != nil || !apierrors.IsNotFound(err) {
		t.Fatalf("gang on the second pod returned status %v and error %v", status, err)
	}
	want := []client.ObjectKey{{Namespace: fixture.ir.Namespace, Name: "engine-0-b"}}
	if diff := cmp.Diff(want, gets.Keys()); diff != "" {
		t.Errorf("gang reads (-want +got):\n%s", diff)
	}
}

func TestMemberGangSizes(t *testing.T) {
	const unknownIdentity = `gang "engine-0-a" has unverified component identity`
	const unknownSize = `gang "engine-0-a" has unresolved size`
	for _, tt := range []struct {
		name        string
		edit        func(*unstructured.Unstructured)
		missing     bool
		want        map[string]int32
		wantErr     bool
		wantErrText string
	}{
		{name: "owned live gang"},
		{name: "largest accepted gang width", edit: func(g *unstructured.Unstructured) {
			g.Object["spec"] = map[string]interface{}{"minMember": int64(math.MaxInt32)}
		}, want: map[string]int32{"engine-0-a": math.MaxInt32}},
		{name: "missing gang is unknown", missing: true, wantErr: true},
		{name: "bad identity wins over bad size", edit: func(g *unstructured.Unstructured) {
			g.SetUID("")
			g.Object["spec"] = map[string]interface{}{"minMember": "two"}
		}, wantErr: true, wantErrText: unknownIdentity},
		{name: "unidentified gang is unknown", edit: func(g *unstructured.Unstructured) { g.SetUID("") }, wantErr: true, wantErrText: unknownIdentity},
		{name: "foreign gang is unknown", edit: func(g *unstructured.Unstructured) {
			owners := g.GetOwnerReferences()
			owners[0].UID = "other-component"
			g.SetOwnerReferences(owners)
		}, wantErr: true, wantErrText: unknownIdentity},
		{name: "ownerless gang is unknown", edit: func(g *unstructured.Unstructured) { g.SetOwnerReferences(nil) }, wantErr: true, wantErrText: unknownIdentity},
		{name: "wrong owner kind is unknown", edit: func(g *unstructured.Unstructured) {
			owners := g.GetOwnerReferences()
			owners[0].Kind = "InferenceService"
			g.SetOwnerReferences(owners)
		}, wantErr: true, wantErrText: unknownIdentity},
		{name: "wrong owner api version is unknown", edit: func(g *unstructured.Unstructured) {
			owners := g.GetOwnerReferences()
			owners[0].APIVersion = "ome.io/v1"
			g.SetOwnerReferences(owners)
		}, wantErr: true, wantErrText: unknownIdentity},
		{name: "deleting gang is unknown", edit: func(g *unstructured.Unstructured) {
			now := metav1.Now()
			g.SetFinalizers([]string{"example.com/test-guard"})
			g.SetDeletionTimestamp(&now)
		}, wantErr: true, wantErrText: unknownIdentity},
		{name: "missing gang size is unknown", edit: func(g *unstructured.Unstructured) { unstructured.RemoveNestedField(g.Object, "spec", "minMember") }, wantErr: true, wantErrText: unknownSize},
		{name: "invalid gang size is unknown", edit: func(g *unstructured.Unstructured) { g.Object["spec"] = map[string]interface{}{"minMember": "two"} }, wantErr: true, wantErrText: unknownSize},
		{name: "non gang size is unknown", edit: func(g *unstructured.Unstructured) { g.Object["spec"] = map[string]interface{}{"minMember": int64(1)} }, wantErr: true, wantErrText: unknownSize},
		{name: "zero gang size is unknown", edit: func(g *unstructured.Unstructured) { g.Object["spec"] = map[string]interface{}{"minMember": int64(0)} }, wantErr: true, wantErrText: unknownSize},
		{name: "negative gang size is unknown", edit: func(g *unstructured.Unstructured) { g.Object["spec"] = map[string]interface{}{"minMember": int64(-2)} }, wantErr: true, wantErrText: unknownSize},
		{name: "oversized gang is unknown", edit: func(g *unstructured.Unstructured) {
			g.Object["spec"] = map[string]interface{}{"minMember": int64(math.MaxInt32) + 1}
		}, wantErr: true, wantErrText: unknownSize},
	} {
		// A labeled gang arrives through the component list; an unlabeled one is
		// read by name. Both paths apply the same identity and size checks.
		for _, labeled := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/labeled=%t", tt.name, labeled), func(t *testing.T) {
				fixture := resourceFixture()
				fixture.ir.Spec.Component = v1beta1.EngineComponent
				fixture.addGang()
				group := testMemberPodGroup(fixture.ir)
				if labeled {
					labelMemberPodGroup(group, fixture.ir)
				}
				if tt.edit != nil {
					tt.edit(group)
				}
				objects := []client.Object{}
				if !tt.missing {
					objects = append(objects, group)
				}
				cl := fakeclient.New(t, fakeclient.WithObjects(objects...))
				got, err := memberGangSizes(t.Context(), cl, fixture.ir, fixture.pods)
				if (err != nil) != tt.wantErr {
					t.Fatalf("gang read error = %v, want error %t", err, tt.wantErr)
				}
				if tt.wantErrText != "" && (err == nil || err.Error() != tt.wantErrText) {
					t.Fatalf("gang read error = %v, want %q", err, tt.wantErrText)
				}
				if tt.missing && !apierrors.IsNotFound(err) {
					t.Fatalf("gang read error = %v, want a not-found error", err)
				}
				if !tt.wantErr {
					want := tt.want
					if want == nil {
						want = fixture.gangSizes
					}
					if diff := cmp.Diff(want, got); diff != "" {
						t.Errorf("gang widths (-want +got):\n%s", diff)
					}
				}
			})
		}
	}
}

func readyMemberRow() v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Phase: v1beta1.OMENativeInstanceReady, Admitted: true,
		RunningRevision: "service-engine-a", PodCount: 1, ServingPodCount: 1,
	}
}

func readyMemberLivePod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("pod-" + name), Labels: map[string]string{
			query.LabelInstanceIdx: "0", query.LabelRevisionHash: "a",
		}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
		}},
	}
}

// labelLiveGang writes the gang name on every live pod the width checks read.
func labelLiveGang(pods []*corev1.Pod) {
	for _, pod := range pods {
		pod.Labels[query.LabelPodGroup] = "engine-0-a"
	}
}

type memberRowCase struct {
	name     string
	pods     int
	sizes    map[string]int32
	editRow  func(*v1beta1.OMENativeInstanceStatus)
	editPods func([]*corev1.Pod)
	want     bool
}

var memberRowCases = []memberRowCase{
	{name: "steady ready row", pods: 1, want: true},
	{name: "complete gang proves readiness", pods: 2, sizes: map[string]int32{"engine-0-a": 2},
		editRow:  func(r *v1beta1.OMENativeInstanceStatus) { r.PodCount, r.ServingPodCount = 2, 2 },
		editPods: labelLiveGang, want: true},
	{name: "width one gang report counts", pods: 1, sizes: map[string]int32{"engine-0-a": 1},
		editPods: labelLiveGang, want: true},
	{name: "pod without identity matches the zero slot", pods: 1,
		editRow:  func(r *v1beta1.OMENativeInstanceStatus) { r.RunningRevision = "nodash" },
		editPods: func(pods []*corev1.Pod) { pods[0].Labels = nil }, want: true},
	{name: "row still forming", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.Phase = v1beta1.OMENativeInstanceCreating }},
	{name: "unadmitted row", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.Admitted = false }},
	{name: "row under operation", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.Operation = &v1beta1.InstanceOperation{} }},
	{name: "row without pods", editRow: func(r *v1beta1.OMENativeInstanceStatus) {
		r.PodCount, r.ServingPodCount = 0, 0
	}},
	{name: "no live pods for a reported pod"},
	{name: "live pods fewer than reported", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.PodCount, r.ServingPodCount = 2, 2 }},
	{name: "live pods more than reported", pods: 2},
	{name: "extra live pod beyond the report", pods: 2, sizes: map[string]int32{"engine-0-a": 2},
		editPods: labelLiveGang},
	{name: "serving count below pod count", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.ServingPodCount = 0 }},
	{name: "serving count above pod count", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.ServingPodCount = 2 }},
	{name: "unknown gang width", pods: 1, editPods: labelLiveGang},
	{name: "gang wider than live pods", pods: 2, sizes: map[string]int32{"engine-0-a": 3},
		editRow:  func(r *v1beta1.OMENativeInstanceStatus) { r.PodCount, r.ServingPodCount = 2, 2 },
		editPods: labelLiveGang},
	{name: "gang narrower than live pods", pods: 2, sizes: map[string]int32{"engine-0-a": 1},
		editRow:  func(r *v1beta1.OMENativeInstanceStatus) { r.PodCount, r.ServingPodCount = 2, 2 },
		editPods: labelLiveGang},
	{name: "negative gang width", pods: 1, sizes: map[string]int32{"engine-0-a": -1}, editPods: labelLiveGang},
	{name: "ready pod on a later attempt", pods: 1,
		editRow:  func(r *v1beta1.OMENativeInstanceStatus) { r.Incarnation = 1 },
		editPods: func(pods []*corev1.Pod) { pods[0].Labels[query.LabelInstanceIncarnation] = "1" }, want: true},
	{name: "pod ahead of the reported attempt", pods: 1,
		editPods: func(pods []*corev1.Pod) { pods[0].Labels[query.LabelInstanceIncarnation] = "1" }},
	{name: "attempt mismatch", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.Incarnation = 1 }},
	{name: "revision mismatch", pods: 1,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.RunningRevision = "service-engine-b" }},
	{name: "unready pod", pods: 1, editPods: func(pods []*corev1.Pod) {
		pods[0].Status.Conditions[0].Status = corev1.ConditionFalse
	}},
	{name: "drained pod", pods: 1, editPods: func(pods []*corev1.Pod) {
		pods[0].Status.Conditions[1].Status = corev1.ConditionFalse
	}},
	{name: "terminating pod", pods: 1, editPods: func(pods []*corev1.Pod) {
		now := metav1.Now()
		pods[0].DeletionTimestamp = &now
	}},
	{name: "pending pod", pods: 1, editPods: func(pods []*corev1.Pod) {
		pods[0].Status.Phase = corev1.PodPending
	}},
	{name: "two single pods are no cohort", pods: 2,
		editRow: func(r *v1beta1.OMENativeInstanceStatus) { r.PodCount, r.ServingPodCount = 2, 2 }},
}

func TestMemberRowReady(t *testing.T) {
	for _, tt := range memberRowCases {
		t.Run(tt.name, func(t *testing.T) {
			row := readyMemberRow()
			if tt.editRow != nil {
				tt.editRow(&row)
			}
			live := make([]*corev1.Pod, tt.pods)
			for i := range live {
				live[i] = readyMemberLivePod(fmt.Sprintf("pod-%d", i))
			}
			if tt.editPods != nil {
				tt.editPods(live)
			}
			if got := memberRowReady(row, live, tt.sizes); got != tt.want {
				t.Errorf("row ready = %t, want %t", got, tt.want)
			}
		})
	}
}

// TestMemberGangSizesReadsNothingWithoutGang holds that pods without a gang
// label cause no read and report no widths.
func TestMemberGangSizesReadsNothingWithoutGang(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*memberResourceFixture)
	}{
		{name: "no pods", edit: func(f *memberResourceFixture) { f.pods = nil }},
		{name: "pods without gang label", edit: func(*memberResourceFixture) {}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fixture := resourceFixture()
			tt.edit(&fixture)
			gets, lists := fakeclient.CountingVerb(fakeclient.Get), fakeclient.CountingVerb(fakeclient.List)
			cl := fakeclient.New(t, gets, lists)
			got, err := memberGangSizes(t.Context(), cl, fixture.ir, fixture.pods)
			if err != nil {
				t.Fatalf("gang read error = %v", err)
			}
			if diff := cmp.Diff(map[string]int32{}, got); diff != "" {
				t.Errorf("gang widths (-want +got):\n%s", diff)
			}
			if lists.Count() != 0 || gets.Count() != 0 {
				t.Errorf("reads = %d lists and %d gets, want none without a gang", lists.Count(), gets.Count())
			}
		})
	}
}

func TestMemberGangSizesReturnsRefusedGet(t *testing.T) {
	fixture := resourceFixture()
	fixture.addGang()
	refused := errors.New("gang read refused")
	reads := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.Get, 1, refused))
	sizes, err := memberGangSizes(t.Context(), reads, fixture.ir, fixture.pods)
	if sizes != nil || err != refused {
		t.Fatalf("gang widths = %v, error = %v, want no widths and the original refusal", sizes, err)
	}
}

// TestMemberGangSizesRefusedList holds that a refused gang list fails the
// read with the refusal.
func TestMemberGangSizesRefusedList(t *testing.T) {
	fixture := resourceFixture()
	fixture.ir.Spec.Component = v1beta1.EngineComponent
	fixture.addGang()
	listRefused := errors.New("gang list refused")
	cl := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, listRefused))
	if _, err := memberGangSizes(t.Context(), cl, fixture.ir, fixture.pods); !errors.Is(err, listRefused) {
		t.Fatalf("gang read error = %v, want the refused list", err)
	}
}

func TestMemberGangSizesReadsEachGangOnce(t *testing.T) {
	fixture := resourceFixture()
	fixture.ir.Spec.Component = v1beta1.EngineComponent
	fixture.ir.Spec.ParentRef = &v1beta1.ParentReference{Name: "service"}
	fixture.addGang()
	template := fixture.pods[0]
	second := *template.DeepCopy()
	second.Name, second.UID = "engine-second", "pod-second"
	second.Labels[query.LabelPodGroup] = "engine-0-b"
	for _, tt := range []struct {
		name       string
		labelFirst bool
		labelNext  bool
		withNext   bool
		wantGets   int
	}{
		{name: "repeated gang through the list", labelFirst: true, wantGets: 0},
		{name: "repeated gang by name", wantGets: 1},
		{name: "listed gang then direct gang", labelFirst: true, withNext: true, wantGets: 1},
		{name: "direct gang then listed gang", labelNext: true, withNext: true, wantGets: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pods := append([]corev1.Pod{}, fixture.pods...)
			want := map[string]int32{"engine-0-a": 2}
			if tt.withNext {
				pods = append(pods, second)
				want["engine-0-b"] = 2
			}
			firstGang := testMemberPodGroup(fixture.ir)
			nextGang := testMemberPodGroup(fixture.ir)
			nextGang.SetName("engine-0-b")
			if tt.labelFirst {
				labelMemberPodGroup(firstGang, fixture.ir)
			}
			if tt.labelNext {
				labelMemberPodGroup(nextGang, fixture.ir)
			}
			gets, lists := fakeclient.CountingVerb(fakeclient.Get), fakeclient.CountingVerb(fakeclient.List)
			cl := fakeclient.New(t, fakeclient.WithObjects(firstGang, nextGang), gets, lists)
			got, err := memberGangSizes(t.Context(), cl, fixture.ir, pods)
			if err != nil {
				t.Fatalf("gang read error = %v", err)
			}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Errorf("gang widths (-want +got):\n%s", diff)
			}
			if lists.Count() != 1 || gets.Count() != tt.wantGets {
				t.Errorf("reads = %d lists and %d gets, want one list and %d gets", lists.Count(), gets.Count(), tt.wantGets)
			}
		})
	}
}

func TestMemberGangSizesStopsAtFirstMissingGang(t *testing.T) {
	fixture := resourceFixture()
	fixture.ir.Namespace = "models"
	var pods []corev1.Pod
	for _, name := range []string{"gang-c", "gang-c", "gang-a", "gang-b"} {
		pod := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelPodGroup: name}}}
		pods = append(pods, pod)
	}
	first := testMemberPodGroup(fixture.ir)
	first.SetName("gang-c")
	gets := fakeclient.CountingVerb(fakeclient.Get)
	lists := fakeclient.CountingVerb(fakeclient.List)
	reads := fakeclient.New(t, fakeclient.WithObjects(first), gets, lists)
	sizes, err := memberGangSizes(t.Context(), reads, fixture.ir, pods)
	if sizes != nil || !apierrors.IsNotFound(err) {
		t.Errorf("gang widths = %v, error = %v, want no widths and a missing gang", sizes, err)
	}
	want := []client.ObjectKey{{Namespace: "models", Name: "gang-c"}, {Namespace: "models", Name: "gang-a"}}
	if diff := cmp.Diff(want, gets.Keys()); diff != "" {
		t.Errorf("gang reads (-want +got):\n%s", diff)
	}
	if lists.Count() != 1 {
		t.Errorf("gang lists = %d, want 1", lists.Count())
	}
}
