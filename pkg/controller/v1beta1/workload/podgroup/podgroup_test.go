package podgroup

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// ---------------------------------------------------------------------
// IsMultiPodInstance — threshold (>1 total pods) classifies correctly.
// ---------------------------------------------------------------------

func TestIsMultiPodInstance(t *testing.T) {
	cases := []struct {
		name    string
		runners []workload.RunnerPlan
		want    bool
	}{
		{"single-pod default", []workload.RunnerPlan{{Name: "default", Size: 1}}, false},
		{"leader + zero workers", []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 0}}, false},
		{"leader + 1 worker", []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}, true},
		{"leader + 3 workers", []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 3}}, true},
		{"zero runners", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inst := workload.InstancePlan{Index: 0, Runners: tc.runners}
			if got := IsMultiPodInstance(inst); got != tc.want {
				t.Errorf("IsMultiPodInstance: got %v want %v", got, tc.want)
			}
		})
	}
}

// ---------------------------------------------------------------------
// BuildPodGroup — pure-compute shape assertions.
// ---------------------------------------------------------------------

func TestBuildPodGroup_NilISVC(t *testing.T) {
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	if _, err := BuildPodGroup(nil, testPodGroupOwnerGVK, "", plan, 0, inst); err == nil {
		t.Fatal("expected error for nil owner")
	}
}

func TestBuildPodGroup_SinglePodRejected(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}}
	if _, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst); err == nil {
		t.Fatal("expected single-pod build to error (caller must guard with IsMultiPodInstance)")
	}
}

// TestBuildPodGroup_NameUsesOwnerNameNotOwnerObject pins the IR-path naming
// fix: the PodGroup NAME must follow ownerName (the workload owner name =
// Key.OwnerName, what the pod renderer uses), NOT owner.GetName(). On the
// IR-managed path the owner OBJECT is the InferenceReplica ("gang-engine"),
// but the pods' pod-group label is "gang-engine-0" (ISVC "gang"). Using
// owner.GetName() would emit "gang-engine-engine-0" → the gang scheduler's
// "PodGroup not found". The OwnerReference must still target the owner object
// (the IR) for GC.
func TestBuildPodGroup_NameUsesOwnerNameNotOwnerObject(t *testing.T) {
	irOwner := newPodGroupISVC("test-ns", "gang-engine") // owner object named like an IR: "<isvc>-<component>"
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 15 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}

	pg, err := BuildPodGroup(irOwner, testPodGroupOwnerGVK, "gang", plan, 0, inst) // ownerName = ISVC name (Key.OwnerName)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	if pg.Name != "gang-engine-0" {
		t.Errorf("Name: got %q want gang-engine-0 — must follow ownerName, not owner.GetName()=%q (which would give gang-engine-engine-0)", pg.Name, irOwner.GetName())
	}
	if len(pg.OwnerReferences) != 1 || pg.OwnerReferences[0].Name != "gang-engine" {
		t.Errorf("OwnerReference must still target the owner object (IR gang-engine) for GC; got %+v", pg.OwnerReferences)
	}
}

// TestBuildPodGroup_Shape pins the canonical multi-pod PodGroup
// (leader + 3 workers). One assertion per surface
// (name, namespace, labels, ownerRefs, spec) keeps diffs readable.
func TestBuildPodGroup_Shape(t *testing.T) {
	isvc := newPodGroupISVC("prod-models", "llama-engine")
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 30 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{
		Index: 0,
		Runners: []workload.RunnerPlan{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: 3},
		},
	}

	pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 15*time.Minute, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}

	// Name: matches query.PodGroupName.
	if pg.Name != "llama-engine-engine-0" {
		t.Errorf("Name: got %q want llama-engine-engine-0", pg.Name)
	}
	if pg.Namespace != "prod-models" {
		t.Errorf("Namespace: got %q want prod-models", pg.Namespace)
	}

	// MinMember: 1 leader + 3 workers = 4.
	if pg.Spec.MinMember != 4 {
		t.Errorf("MinMember: got %d want 4", pg.Spec.MinMember)
	}

	// ScheduleTimeoutSeconds: the 15m placement grace = 900s, unbounded (no
	// operator bounds); the 30m ready timeout never reaches the group.
	if pg.Spec.ScheduleTimeoutSeconds == nil {
		t.Fatal("ScheduleTimeoutSeconds: nil pointer")
	}
	if *pg.Spec.ScheduleTimeoutSeconds != 900 {
		t.Errorf("ScheduleTimeoutSeconds: got %d want 900", *pg.Spec.ScheduleTimeoutSeconds)
	}

	// Labels: same keys the pod renderer / headless Service selector use,
	// so the Service/pods <-> gang pivot actually matches.
	wantLabels := map[string]string{
		constants.InferenceServicePodLabelKey: "llama-engine",
		constants.OMEComponentLabel:           "engine",
		query.LabelManagedBy:                  query.ManagedByOMENative,
		query.LabelInstanceIdx:                "0",
	}
	if diff := cmp.Diff(wantLabels, pg.Labels); diff != "" {
		t.Errorf("Labels (-want +got):\n%s", diff)
	}
	if got := pg.Annotations[query.AnnotationTopologyKey]; got != plan.TopologyKey {
		t.Errorf("%s annotation: got %q want %q", query.AnnotationTopologyKey, got, plan.TopologyKey)
	}

	// OwnerReferences: single Controller-owner pointing at the ISVC.
	if len(pg.OwnerReferences) != 1 {
		t.Fatalf("OwnerReferences: got %d want 1", len(pg.OwnerReferences))
	}
	ref := pg.OwnerReferences[0]
	if ref.Name != "llama-engine" || ref.Kind != "InferenceService" {
		t.Errorf("OwnerRef: got Kind=%q Name=%q want InferenceService/llama-engine", ref.Kind, ref.Name)
	}
	if ref.Controller == nil || !*ref.Controller {
		t.Errorf("OwnerRef.Controller: want true, got %v", ref.Controller)
	}
	if ref.BlockOwnerDeletion == nil || !*ref.BlockOwnerDeletion {
		t.Errorf("OwnerRef.BlockOwnerDeletion: want true, got %v", ref.BlockOwnerDeletion)
	}
}

// TestBuildPodGroup_TopologyKeyAnnotation verifies the gang topology-domain
// key is stamped when declared and omitted when unset.
func TestBuildPodGroup_TopologyKeyAnnotation(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	inst := workload.InstancePlan{
		Index: 0,
		Runners: []workload.RunnerPlan{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: 1},
		},
	}

	t.Run("declared topology key is stamped", func(t *testing.T) {
		plan := workload.ComponentPlan{
			Component:            workload.ComponentEngine,
			InstanceReadyTimeout: 5 * time.Minute,
			TopologyKey:          "cloud.google.com/gke-tpu-partition-2x2x2-id",
		}
		pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
		if err != nil {
			t.Fatalf("BuildPodGroup: %v", err)
		}
		if got := pg.Annotations[query.AnnotationTopologyKey]; got != plan.TopologyKey {
			t.Errorf("annotation %s: got %q want %q", query.AnnotationTopologyKey, got, plan.TopologyKey)
		}
	})

	t.Run("no topology key means no annotations", func(t *testing.T) {
		plan := workload.ComponentPlan{
			Component:            workload.ComponentEngine,
			InstanceReadyTimeout: 5 * time.Minute,
		}
		pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
		if err != nil {
			t.Fatalf("BuildPodGroup: %v", err)
		}
		if pg.Annotations != nil {
			t.Errorf("annotations: got %v want nil", pg.Annotations)
		}
	})
}

func TestBuildPodGroup_TimeoutIsTheGraceInsideTheBounds(t *testing.T) {
	bounds := &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
	cases := []struct {
		name    string
		bounds  *workload.GangScheduleTimeoutClamp
		grace   time.Duration
		wantSec int32
		wantSet bool
	}{
		{"2 minutes pass through", bounds, 2 * time.Minute, 120, true},
		{"30s raised to the minimum", bounds, 30 * time.Second, 60, true},
		{"10 minutes at the ceiling", bounds, 10 * time.Minute, 600, true},
		{"30 minutes lowered to the ceiling", bounds, 30 * time.Minute, 600, true},
		{"no grace leaves the field unset even inside bounds", bounds, 0, 0, false},
		{"unbounded passes the grace through", nil, 30 * time.Minute, 1800, true},
		{"unbounded with no grace leaves the field unset", nil, 0, 0, false},
		{"unbounded sub-second grace leaves the field unset", nil, 500 * time.Millisecond, 0, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := newPodGroupISVC("prod", "svc")
			// The ready timeout is set in every case and must never reach
			// the group: the grace is the one clock.
			plan := workload.ComponentPlan{
				Component:            workload.ComponentEngine,
				InstanceReadyTimeout: 3 * time.Minute,
				GangScheduleTimeout:  tc.bounds,
			}
			inst := workload.InstancePlan{
				Index: 0,
				Runners: []workload.RunnerPlan{
					{Name: "leader", Size: 1},
					{Name: "worker", Size: 1},
				},
			}
			pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, tc.grace, inst)
			if err != nil {
				t.Fatalf("BuildPodGroup: %v", err)
			}
			if !tc.wantSet {
				if pg.Spec.ScheduleTimeoutSeconds != nil {
					t.Fatalf("ScheduleTimeoutSeconds: got %d want unset (the scheduler default)",
						*pg.Spec.ScheduleTimeoutSeconds)
				}
				return
			}
			if pg.Spec.ScheduleTimeoutSeconds == nil {
				t.Fatal("ScheduleTimeoutSeconds: nil")
			}
			if *pg.Spec.ScheduleTimeoutSeconds != tc.wantSec {
				t.Fatalf("ScheduleTimeoutSeconds: got %d want %d", *pg.Spec.ScheduleTimeoutSeconds, tc.wantSec)
			}
		})
	}
}

// TestBuildPodGroup_HighWorkerCount confirms MinMember scales linearly
// with worker count — guards against an off-by-one in the sum.
func TestBuildPodGroup_HighWorkerCount(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{
		Index: 2,
		Runners: []workload.RunnerPlan{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: 7}, // tensor-parallel-8 setup
		},
	}
	pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	if pg.Spec.MinMember != 8 {
		t.Errorf("MinMember: got %d want 8 (1 leader + 7 workers)", pg.Spec.MinMember)
	}
	if pg.Name != "llama-engine-2" {
		t.Errorf("Name: got %q want llama-engine-2 (instance-2)", pg.Name)
	}
	if pg.Labels[query.LabelInstanceIdx] != "2" {
		t.Errorf("LabelInstanceIdx: got %q want 2", pg.Labels[query.LabelInstanceIdx])
	}
}

// ---------------------------------------------------------------------
// EnsurePodGroup — controller-side reconcile via fake client.
// ---------------------------------------------------------------------

func TestEnsurePodGroup_SinglePodNoOp(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	c := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "default", Size: 1}}}

	existing, found := groupAt(t, c, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}

	// Assert nothing was created.
	pg := &schedulingv1alpha1.PodGroup{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, pg)
	if err == nil {
		t.Errorf("expected single-pod Instance to NOT create a PodGroup, found %s/%s", pg.Namespace, pg.Name)
	} else if !apierrors.IsNotFound(err) {
		t.Errorf("unexpected error type: %v", err)
	}
}

func TestEnsurePodGroup_CreatesWhenAbsent(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	c := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 5 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 3}}}

	existing, found := groupAt(t, c, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}

	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, got); err != nil {
		t.Fatalf("get PodGroup after ensure: %v", err)
	}
	if got.Spec.MinMember != 4 {
		t.Errorf("MinMember: got %d want 4", got.Spec.MinMember)
	}
	if len(got.OwnerReferences) != 1 || got.OwnerReferences[0].Name != "llama" {
		t.Errorf("OwnerReferences: got %#v want one pointing at the ISVC", got.OwnerReferences)
	}
	if got.Annotations[query.AnnotationTopologyKey] != plan.TopologyKey {
		t.Errorf("%s annotation: got %#v want %q", query.AnnotationTopologyKey, got.Annotations, plan.TopologyKey)
	}
}

func TestEnsurePodGroupForPodsFromObservation_TerminatingBlocksReuse(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	c := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	existing, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	now := metav1.Now()
	existing.DeletionTimestamp = &now

	_, _, err = ensurePodGroup(context.Background(), c, isvc,
		testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, true)
	if !errors.Is(err, ErrPodGroupTerminating) {
		t.Fatalf("terminating PodGroup error: got %v want ErrPodGroupTerminating", err)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(existing), got); !apierrors.IsNotFound(err) {
		t.Fatalf("ensure must not create a replacement while observed object terminates: got %v", err)
	}
}

func TestEnsurePodGroupForPodsFromObservation_ForeignCollisionIsNeverAdopted(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	foreign := newPodGroupISVC("prod", "foreign")
	c := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	existing, err := BuildPodGroup(foreign, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}

	_, _, err = ensurePodGroup(context.Background(), c, isvc,
		testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, true)
	if !errors.Is(err, ErrPodGroupOwnershipConflict) {
		t.Fatalf("foreign collision error: got %v want ErrPodGroupOwnershipConflict", err)
	}
	if ref := metav1.GetControllerOfNoCopy(existing); ref == nil || ref.UID != foreign.UID {
		t.Fatalf("foreign owner changed: %+v", existing.OwnerReferences)
	}
}

// TestEnsurePodGroup_DriftCorrected — pre-existing PodGroup with stale
// MinMember / ScheduleTimeoutSeconds / Labels gets reconciled to the
// desired shape on the next ensure.
func TestEnsurePodGroup_DriftCorrected(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	stale := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-engine-0",
			Namespace: "prod",
			Labels:    map[string]string{"stale": "true"},
			Annotations: map[string]string{
				query.AnnotationTopologyKey: "stale.example.com/domain",
				"example.com/preserve":      "yes",
			},
		},
		Spec: schedulingv1alpha1.PodGroupSpec{
			MinMember:              99, // stale
			ScheduleTimeoutSeconds: int32Ptr(9999),
		},
	}
	c := newPodGroupClient(t, isvc, stale)
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 30 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}

	existing, found := groupAt(t, c, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 3*time.Minute, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}

	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, got); err != nil {
		t.Fatalf("get PodGroup after ensure: %v", err)
	}
	if got.Spec.MinMember != 2 {
		t.Errorf("MinMember: got %d want 2 (drift not corrected)", got.Spec.MinMember)
	}
	if got.Spec.ScheduleTimeoutSeconds == nil || *got.Spec.ScheduleTimeoutSeconds != 180 {
		t.Errorf("ScheduleTimeoutSeconds: want 180 (the 3m placement grace), got %v", got.Spec.ScheduleTimeoutSeconds)
	}
	if got.Labels[constants.OMEComponentLabel] != "engine" {
		t.Errorf("Labels: want engine label set, got %#v", got.Labels)
	}
	if _, hasStale := got.Labels["stale"]; hasStale {
		t.Errorf("Labels: stale label not overwritten, got %#v", got.Labels)
	}
	if got.Annotations[query.AnnotationTopologyKey] != plan.TopologyKey {
		t.Errorf("topology annotation drift not corrected: got %#v want %q", got.Annotations, plan.TopologyKey)
	}
	if got.Annotations["example.com/preserve"] != "yes" {
		t.Errorf("unrelated annotation was not preserved: got %#v", got.Annotations)
	}
}

func TestEnsurePodGroup_UnsetTopologyKeyRemovesOwnedAnnotationOnly(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 3 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	existing, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	existing.Annotations = map[string]string{
		query.AnnotationTopologyKey: "stale.example.com/domain",
		"example.com/preserve":      "yes",
	}
	c := newPodGroupClient(t, isvc, existing)

	existing, found := groupAt(t, c, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get PodGroup: %v", err)
	}
	if _, found := got.Annotations[query.AnnotationTopologyKey]; found {
		t.Errorf("unset topology key must remove owned annotation, got %#v", got.Annotations)
	}
	if got.Annotations["example.com/preserve"] != "yes" {
		t.Errorf("unrelated annotation was not preserved: got %#v", got.Annotations)
	}
}

func TestEnsurePodGroup_TopologyAnnotationDriftTriggersUpdate(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 3 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	existing, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	existing.Annotations[query.AnnotationTopologyKey] = "stale.example.com/domain"
	existing.Annotations["example.com/preserve"] = "yes"
	cc, calls := countedClient(t, newPodGroupClient(t, isvc, existing))

	existing, found := groupAt(t, cc, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), cc, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}
	if calls.updates.Count() != 1 {
		t.Fatalf("topology-only drift update count: got %d want 1", calls.updates.Count())
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := cc.Get(context.Background(), client.ObjectKeyFromObject(existing), got); err != nil {
		t.Fatalf("get PodGroup: %v", err)
	}
	if got.Annotations[query.AnnotationTopologyKey] != plan.TopologyKey || got.Annotations["example.com/preserve"] != "yes" {
		t.Errorf("annotations after topology drift correction: got %#v", got.Annotations)
	}
}

// TestEnsurePodGroup_HealsLegacyComponentLabelKey — PodGroups stamped
// with the old "ome.io/component" key (which never matched the
// renderer's constants.OMEComponentLabel selector) must be rewritten to
// the canonical keys on the next ensure.
func TestEnsurePodGroup_HealsLegacyComponentLabelKey(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 3 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	legacy, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	legacy.Labels = map[string]string{
		constants.InferenceServicePodLabelKey: "llama",
		"ome.io/component":                    "engine",
		query.LabelManagedBy:                  query.ManagedByOMENative,
		query.LabelInstanceIdx:                "0",
	}
	c := newPodGroupClient(t, isvc, legacy)

	existing, found := groupAt(t, c, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup: %v", err)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(legacy), got); err != nil {
		t.Fatalf("get PodGroup: %v", err)
	}
	if got.Labels[constants.OMEComponentLabel] != "engine" {
		t.Errorf("component label not healed to %q: got %#v", constants.OMEComponentLabel, got.Labels)
	}
	if _, stale := got.Labels["ome.io/component"]; stale {
		t.Errorf("legacy ome.io/component key not removed: got %#v", got.Labels)
	}
}

func TestReconcileDesiredTopologyWithLivePods_MissingGroupAmbiguousAffinityFailsClosed(t *testing.T) {
	desired := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{query.AnnotationTopologyKey: "topology.example.com/new"},
	}}
	pods := []*corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelRunner: "leader"}},
	}}

	err := reconcileDesiredTopologyWithLivePods(
		desired, &schedulingv1alpha1.PodGroup{}, false,
		"llama", workload.ComponentEngine, 0, pods, false)
	if err == nil {
		t.Fatal("ambiguous live topology with nonempty desired key must fail closed")
	}
	if got := desired.Annotations[query.AnnotationTopologyKey]; got != "topology.example.com/new" {
		t.Fatalf("failed reconciliation mutated desired topology: got %q", got)
	}
}

func TestReconcileDesiredTopologyWithLivePods_DoesNotPromoteUserAffinity(t *testing.T) {
	desired := &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{query.AnnotationTopologyKey: "topology.example.com/desired"},
	}}
	pods := []*corev1.Pod{{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{query.LabelRunner: "worker"}},
		Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
				TopologyKey: "kubernetes.io/hostname",
				LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
					"app": "cache",
				}},
			}},
		}}},
	}}

	err := reconcileDesiredTopologyWithLivePods(
		desired, &schedulingv1alpha1.PodGroup{}, false,
		"llama", workload.ComponentEngine, 0, pods, false)
	if err == nil {
		t.Fatal("unrelated user affinity must not prove the gang topology")
	}
	if got := desired.Annotations[query.AnnotationTopologyKey]; got != "topology.example.com/desired" {
		t.Fatalf("user affinity replaced desired topology with %q", got)
	}
}

func TestRunningGangReadsOnlyItsOwnPlacementRecords(t *testing.T) {
	const rack = "topology.example.com/rack"
	leader := proofPod(workload.RunnerLeader, 0)
	leader.Annotations = map[string]string{query.AnnotationGangPlacementKey: ""}
	worker := leader.DeepCopy()
	worker.Labels[query.LabelRunner] = workload.RunnerWorker
	worker.Annotations[query.AnnotationGangPlacementKey] = rack
	pods := []*corev1.Pod{leader, worker}
	if _, err := EffectiveTopologyKeyForPods(rack, proofOwner, proofComponent, 0, pods); err == nil {
		t.Fatal("two members recorded different placements and the controller accepted them")
	}
	withTerms(worker, leaderTerm("0", rack))
	if _, err := EffectiveTopologyKeyForPods(rack, proofOwner, proofComponent, 0, pods); err == nil {
		t.Fatal("a worker rule hid two different placement records")
	}
	worker.Spec.Affinity = nil
	for label, value := range map[string]string{
		query.LabelInstanceIdx: "1", constants.InferenceServicePodLabelKey: "other",
		constants.OMEComponentLabel: "other", query.LabelManagedBy: "other",
	} {
		other := worker.DeepCopy()
		other.Labels[label] = value
		key, err := EffectiveTopologyKeyForPods(rack, proofOwner, proofComponent, 0, []*corev1.Pod{leader, other})
		if err != nil || key != "" {
			t.Fatalf("pod with %s=%q changed the placement to %q, error %v", label, value, key, err)
		}
	}
}

func TestWorkerRuleForAnotherPodKeepsTheGangsPlacement(t *testing.T) {
	cases := map[string]func(*corev1.PodAffinityTerm){
		"another namespace": func(term *corev1.PodAffinityTerm) {
			term.Namespaces = []string{"team-b"}
		},
		"namespace selector": func(term *corev1.PodAffinityTerm) {
			term.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"team": "b"}}
		},
		"extra pod label": func(term *corev1.PodAffinityTerm) {
			term.LabelSelector.MatchLabels["app"] = "other"
		},
		"label expression": func(term *corev1.PodAffinityTerm) {
			term.LabelSelector.MatchExpressions = []metav1.LabelSelectorRequirement{{Key: "app", Operator: metav1.LabelSelectorOpExists}}
		},
		"matching pod label": func(term *corev1.PodAffinityTerm) {
			term.MatchLabelKeys = []string{"app"}
		},
		"different pod label": func(term *corev1.PodAffinityTerm) {
			term.MismatchLabelKeys = []string{"app"}
		},
	}
	for name, change := range cases {
		t.Run(name, func(t *testing.T) {
			term := leaderTerm("0", proofKey)
			change(&term)
			worker := withTerms(proofPod(workload.RunnerWorker, 0), term)
			pods := []*corev1.Pod{worker}
			if key, ok, err := GeneratedTopologyKeyFromPods(proofOwner, proofComponent, pods); err != nil || ok || key != "" {
				t.Errorf("worker rule identified gang placement %q, proven %t, error %v", key, ok, err)
			}
			worker.Annotations = map[string]string{query.AnnotationGangPlacementKey: ""}
			key, err := EffectiveTopologyKeyForPods(proofKey, proofOwner, proofComponent, 0, pods)
			if key != "" || err != nil {
				t.Fatalf("worker recorded an empty placement key, got %q, error %v", key, err)
			}
		})
	}
}

func TestGeneratedTopologyKeyFromPods_AcceptsOnlyOMELeaderSelector(t *testing.T) {
	const generatedKey = "topology.example.com/domain"
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			query.LabelRunner:      "worker",
			query.LabelInstanceIdx: "0",
		}},
		Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{
				{
					TopologyKey: "kubernetes.io/hostname",
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						"app": "cache",
					}},
				},
				{
					TopologyKey: generatedKey,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						constants.InferenceServicePodLabelKey: "llama",
						constants.OMEComponentLabel:           string(workload.ComponentEngine),
						query.LabelInstanceIdx:                "0",
						query.LabelRunner:                     "leader",
					}},
				},
			},
		}}},
	}

	key, ok, err := GeneratedTopologyKeyFromPods("llama", workload.ComponentEngine, []*corev1.Pod{pod})
	if err != nil || !ok || key != generatedKey {
		t.Fatalf("generated topology: got %q ok=%v err=%v want %q", key, ok, err, generatedKey)
	}

	pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution =
		pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution[:1]
	if key, ok, err := GeneratedTopologyKeyFromPods("llama", workload.ComponentEngine, []*corev1.Pod{pod}); err != nil || ok {
		t.Fatalf("user-only affinity result: key=%q ok=%v err=%v", key, ok, err)
	}
}

func TestGeneratedTopologyKeyFromPods_RejectsConflictingOMEKeys(t *testing.T) {
	makeWorker := func(index, key string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
				query.LabelRunner:      "worker",
				query.LabelInstanceIdx: index,
			}},
			Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: key,
					LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
						constants.InferenceServicePodLabelKey: "llama",
						constants.OMEComponentLabel:           string(workload.ComponentEngine),
						query.LabelInstanceIdx:                index,
						query.LabelRunner:                     "leader",
					}},
				}},
			}}},
		}
	}

	_, _, err := GeneratedTopologyKeyFromPods("llama", workload.ComponentEngine, []*corev1.Pod{
		makeWorker("0", "topology.example.com/a"),
		makeWorker("1", "topology.example.com/b"),
	})
	if err == nil {
		t.Fatal("conflicting generated topology keys must fail closed")
	}
}

// TestEnsurePodGroup_Idempotent — two ensures back-to-back leave
// MinMember stable and don't error.
func TestEnsurePodGroup_Idempotent(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	c := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 5 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 2}}}

	for i := 0; i < 2; i++ {
		existing, found := groupAt(t, c, isvc, plan, inst)
		if _, _, err := ensurePodGroup(context.Background(), c, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
			t.Fatalf("EnsurePodGroup pass %d: %v", i, err)
		}
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, got); err != nil {
		t.Fatalf("get PodGroup: %v", err)
	}
	if got.Spec.MinMember != 3 {
		t.Errorf("MinMember after idempotent ensure: got %d want 3", got.Spec.MinMember)
	}
	if got.Annotations[query.AnnotationTopologyKey] != plan.TopologyKey {
		t.Errorf("topology annotation after idempotent ensure: got %#v want %q", got.Annotations, plan.TopologyKey)
	}
}

// TestEnsurePodGroupFromObservation_ReadsNothingAndWritesOnlyOnDrift holds
// the steady state: the write works from what the caller found at the
// name, so it reads nothing itself, creates once when the name is free,
// and on a second pass over a group whose owned fields are all in place
// touches the write path not at all (no Create/Update/Patch).
func TestEnsurePodGroupFromObservation_ReadsNothingAndWritesOnlyOnDrift(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	store := newPodGroupClient(t, isvc)
	plan := workload.ComponentPlan{
		Component:            workload.ComponentEngine,
		InstanceReadyTimeout: 5 * time.Minute,
		TopologyKey:          "network.example.com/fabric-domain",
	}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 2}}}

	// First ensure: the name is free, so the write is exactly one Create.
	// The name is read through the store, and each ensure runs through its
	// own counted view of it, so a phase counts only the write's own calls.
	existing, found := groupAt(t, store, isvc, plan, inst)
	cc, calls := countedClient(t, store)
	if _, _, err := ensurePodGroup(context.Background(), cc, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup (create): %v", err)
	}
	if calls.creates.Count() != 1 {
		t.Errorf("create ensure: Create count = %d, want 1", calls.creates.Count())
	}
	if calls.gets.Count() != 0 {
		t.Errorf("create ensure: Get count = %d, want 0 (the caller's read is the only one)", calls.gets.Count())
	}

	// Add an unrelated annotation between passes. It is outside this
	// controller's field ownership, so it must neither trigger a write nor be
	// removed by the next ensure.
	seeded := &schedulingv1alpha1.PodGroup{}
	if err := store.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, seeded); err != nil {
		t.Fatalf("get before adding unrelated annotation: %v", err)
	}
	seeded.Annotations["example.com/preserve"] = "yes"
	if err := store.Update(context.Background(), seeded); err != nil {
		t.Fatalf("add unrelated annotation: %v", err)
	}

	// Second ensure: every owned field matches desired -> no read and no
	// write.
	existing, found = groupAt(t, store, isvc, plan, inst)
	cc, calls = countedClient(t, store)
	if _, _, err := ensurePodGroup(context.Background(), cc, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup (no-drift): %v", err)
	}
	if calls.writes() != 0 {
		t.Errorf("no-drift ensure issued a write: creates=%d updates=%d patches=%d, want all 0",
			calls.creates.Count(), calls.updates.Count(), calls.patches.Count())
	}
	if calls.gets.Count() != 0 {
		t.Errorf("no-drift ensure: Get count = %d, want 0", calls.gets.Count())
	}

	// Sanity: the PodGroup that survives the no-drift pass still carries
	// the reconciled shape.
	got := &schedulingv1alpha1.PodGroup{}
	if err := cc.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, got); err != nil {
		t.Fatalf("get after no-drift ensure: %v", err)
	}
	if got.Spec.MinMember != 3 {
		t.Errorf("MinMember after no-drift ensure: got %d want 3", got.Spec.MinMember)
	}
	if got.Annotations[query.AnnotationTopologyKey] != plan.TopologyKey || got.Annotations["example.com/preserve"] != "yes" {
		t.Errorf("annotations after no-drift ensure: got %#v", got.Annotations)
	}
}

// TestEnsurePodGroup_DriftStillWrites is the counterpart to the no-drift
// skip: when the object the caller found drifts from desired, the write
// path runs and issues a write. Pins that the drift check never swallows a
// real drift.
func TestEnsurePodGroup_DriftStillWrites(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	stale := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "llama-engine-0",
			Namespace: "prod",
			Labels:    map[string]string{"stale": "true"},
		},
		Spec: schedulingv1alpha1.PodGroupSpec{
			MinMember:              99, // drift vs. desired (3)
			ScheduleTimeoutSeconds: int32Ptr(9999),
		},
	}
	cc, calls := countedClient(t, newPodGroupClient(t, isvc, stale))
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 2}}}

	existing, found := groupAt(t, cc, isvc, plan, inst)
	if _, _, err := ensurePodGroup(context.Background(), cc, isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst, nil, existing, found); err != nil {
		t.Fatalf("EnsurePodGroup (drift): %v", err)
	}
	if calls.writes() == 0 {
		t.Errorf("drift ensure issued no write (creates=%d updates=%d patches=%d): fast path swallowed a real drift",
			calls.creates.Count(), calls.updates.Count(), calls.patches.Count())
	}
}

// ---------------------------------------------------------------------
// FinalizePodGroup — removal by name, the path without an inventory.
// ---------------------------------------------------------------------

func TestDeletePodGroup_Removes(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	existing := &schedulingv1alpha1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-0", Namespace: "prod"},
		Spec:       schedulingv1alpha1.PodGroupSpec{MinMember: 2},
	}
	c := newPodGroupClient(t, isvc, existing)

	if _, err := FinalizePodGroup(context.Background(), c, c, isvc, isvc.GetName(), workload.ComponentEngine, 0); err != nil {
		t.Fatalf("FinalizePodGroup: %v", err)
	}
	got := &schedulingv1alpha1.PodGroup{}
	err := c.Get(context.Background(), client.ObjectKey{Namespace: "prod", Name: "llama-engine-0"}, got)
	if err == nil || !apierrors.IsNotFound(err) {
		t.Errorf("expected NotFound after delete, got err=%v pg=%+v", err, got)
	}
}

func TestDeletePodGroup_AbsentIsNoOp(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	c := newPodGroupClient(t, isvc)
	if _, err := FinalizePodGroup(context.Background(), c, c, isvc, isvc.GetName(), workload.ComponentEngine, 7); err != nil {
		t.Errorf("FinalizePodGroup on absent PodGroup should be no-op, got %v", err)
	}
}

func TestDeleteObservedPodGroup_ForeignObjectIsNeverDeleted(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	foreign := newPodGroupISVC("prod", "foreign")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	pg, err := BuildPodGroup(foreign, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	pg.UID = "foreign-pg-uid"
	c := newPodGroupClient(t, isvc, pg)

	err = DeleteObservedPodGroup(context.Background(), c, isvc.UID, pg)
	if !errors.Is(err, ErrPodGroupOwnershipConflict) {
		t.Fatalf("foreign delete error: got %v want ErrPodGroupOwnershipConflict", err)
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(pg), got); err != nil {
		t.Fatalf("foreign PodGroup was deleted: %v", err)
	}
}

func TestDeleteObservedPodGroup_TerminatingIsAcceptedWithoutDelete(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	now := metav1.Now()
	pg.DeletionTimestamp = &now
	c := newPodGroupClient(t, isvc)
	if err := DeleteObservedPodGroup(context.Background(), c, isvc.UID, pg); err != nil {
		t.Fatalf("terminating PodGroup must count as accepted deletion: %v", err)
	}
	complete, err := FinalizeObservedPodGroup(context.Background(), c, isvc.UID, pg)
	if err != nil || complete {
		t.Fatalf("terminating PodGroup finalization: complete=%v err=%v", complete, err)
	}
}

func TestDeleteObservedPodGroup_RuntimeAPIRemovalIsAccepted(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	pg, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	c := fakeclient.Wrap(t, newPodGroupClient(t, isvc, pg), fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall,
		&apimeta.NoResourceMatchError{PartialResource: schema.GroupVersionResource{
			Group: "scheduling.x-k8s.io", Version: "v1alpha1", Resource: "podgroups",
		}}))
	if err := DeleteObservedPodGroup(context.Background(), c, isvc.UID, pg); err != nil {
		t.Fatalf("runtime PodGroup API removal must be treated as absence: %v", err)
	}
	complete, err := FinalizeObservedPodGroup(context.Background(), c, isvc.UID, pg)
	if err != nil || !complete {
		t.Fatalf("runtime API removal finalization: complete=%v err=%v", complete, err)
	}
}

func TestDeleteObservedPodGroup_UIDPreconditionProtectsNameReuse(t *testing.T) {
	isvc := newPodGroupISVC("prod", "llama")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, InstanceReadyTimeout: 5 * time.Minute}
	inst := workload.InstancePlan{Index: 0, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}}
	observed, err := BuildPodGroup(isvc, testPodGroupOwnerGVK, isvc.GetName(), plan, 0, inst)
	if err != nil {
		t.Fatalf("BuildPodGroup: %v", err)
	}
	observed.UID = "old-pg-uid"
	replacement := observed.DeepCopy()
	replacement.UID = "replacement-pg-uid"
	base := newPodGroupClient(t, isvc, replacement)
	deletes := fakeclient.CountingVerb(fakeclient.Delete)
	c := fakeclient.Wrap(t, base, deletes,
		fakeclient.FailingVerb(fakeclient.Delete, fakeclient.EveryCall, errors.New("simulated UID precondition conflict")))

	complete, err := FinalizeObservedPodGroup(context.Background(), c, isvc.UID, observed)
	if err == nil || complete {
		t.Fatal("stale inventory delete unexpectedly passed the UID precondition")
	}
	sawUIDPrecondition := false
	for _, opts := range fakeclient.OptionsOf[client.DeleteOptions](deletes) {
		if opts.Preconditions != nil && opts.Preconditions.UID != nil && *opts.Preconditions.UID == observed.UID {
			sawUIDPrecondition = true
		}
	}
	if !sawUIDPrecondition {
		t.Fatal("delete did not carry the observed PodGroup UID precondition")
	}
	got := &schedulingv1alpha1.PodGroup{}
	if err := base.Get(context.Background(), client.ObjectKeyFromObject(replacement), got); err != nil {
		t.Fatalf("same-named replacement was deleted: %v", err)
	}
	if got.UID != replacement.UID {
		t.Fatalf("replacement UID changed: got %q want %q", got.UID, replacement.UID)
	}
}

// ---------------------------------------------------------------------
// Helpers — local fixtures (intentionally not shared with the parent
// package; podgroup is leaf-level and shouldn't import test_helpers).
// ---------------------------------------------------------------------

// testPodGroupOwnerGVK is the GroupVersionKind every test passes
// alongside the ISVC fixture so the OwnerReference matches what the
// ISVC adapter populates at the dispatch site. Mirrors the gang
// reconciler's wiring of internalsource.ISVCGVK() without taking on
// that import here.
var testPodGroupOwnerGVK = v1beta1.SchemeGroupVersion.WithKind("InferenceService")

func newPodGroupISVC(ns, name string) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: ns,
			UID:       types.UID(name + "-uid"),
		},
	}
}

// verbCalls tallies the Get / Create / Update / Patch calls EnsurePodGroup
// makes, so a test can prove the steady-state fast path reads before
// writing and skips the write path entirely on no drift.
type verbCalls struct {
	gets, creates, updates, patches *fakeclient.Calls
}

// countedClient layers one counter per verb over base, so a test reads the
// store through base and counts what one ensure did through the view.
func countedClient(t *testing.T, base client.WithWatch) (client.WithWatch, verbCalls) {
	t.Helper()
	n := verbCalls{
		gets:    fakeclient.CountingVerb(fakeclient.Get),
		creates: fakeclient.CountingVerb(fakeclient.Create),
		updates: fakeclient.CountingVerb(fakeclient.Update),
		patches: fakeclient.CountingVerb(fakeclient.Patch),
	}
	return fakeclient.Wrap(t, base, n.gets, n.creates, n.updates, n.patches), n
}

// writes is the number of Create, Update and Patch calls the view saw.
func (n verbCalls) writes() int {
	return n.creates.Count() + n.updates.Count() + n.patches.Count()
}

func newPodGroupClient(t *testing.T, objs ...client.Object) client.WithWatch {
	t.Helper()
	var owner client.Object
	for _, obj := range objs {
		if _, isPodGroup := obj.(*schedulingv1alpha1.PodGroup); !isPodGroup {
			owner = obj
			break
		}
	}
	if owner != nil {
		for _, obj := range objs {
			pg, ok := obj.(*schedulingv1alpha1.PodGroup)
			if !ok || metav1.GetControllerOfNoCopy(pg) != nil {
				continue
			}
			pg.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(owner, testPodGroupOwnerGVK)}
		}
	}
	return fakeclient.New(t,
		fakeclient.WithTypes(schedulingv1alpha1.AddToScheme),
		fakeclient.WithObjects(objs...))
}

// groupAt reads what holds the Instance's PodGroup name through reader,
// the way a caller of the observation form does before it writes: the
// object and true, or nil and false when nothing holds the name.
func groupAt(t *testing.T, reader client.Reader, isvc *v1beta1.InferenceService, plan workload.ComponentPlan, inst workload.InstancePlan) (*schedulingv1alpha1.PodGroup, bool) {
	t.Helper()
	key := client.ObjectKey{Namespace: isvc.GetNamespace(), Name: query.PodGroupName(isvc.GetName(), plan.Component, inst.Index)}
	existing := &schedulingv1alpha1.PodGroup{}
	err := reader.Get(context.Background(), key, existing)
	if apierrors.IsNotFound(err) {
		return nil, false
	}
	if err != nil {
		t.Fatalf("get PodGroup %s: %v", key, err)
	}
	return existing, true
}

func int32Ptr(n int32) *int32 { return &n }

// ensurePodGroup writes the group DesiredPodGroup builds for one multi-pod
// Instance from what the test found at its name, and returns the topology
// key the written group records. A single-pod Instance writes nothing.
func ensurePodGroup(ctx context.Context, c client.Client, owner client.Object, ownerGVK schema.GroupVersionKind, ownerName string, plan workload.ComponentPlan, unschedulableGrace time.Duration, inst workload.InstancePlan, pods []*corev1.Pod, existing *schedulingv1alpha1.PodGroup, found bool) (string, *schedulingv1alpha1.PodGroup, error) {
	if !IsMultiPodInstance(inst) {
		return "", nil, nil
	}
	desired, err := DesiredPodGroup(owner, ownerGVK, ownerName, plan, unschedulableGrace, inst, pods, existing, found)
	if err != nil {
		return "", nil, err
	}
	reconciled, err := WritePodGroup(ctx, c, desired, existing, found)
	if err != nil {
		return "", nil, err
	}
	return TopologyKeyOf(desired), reconciled, nil
}
