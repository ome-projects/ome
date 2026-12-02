package podgroup

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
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
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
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

// The fields OME owns determine whether it writes the PodGroup.

var updateOwnedFieldsCompareGoldens = flag.Bool("update-owned-fields-compare", false, "re-record testdata/owned_fields_compare_allocations.json from this run")

// ownedFieldsWithEverySet is a reading with a value in every owned field:
// the four labels, one owner reference with both of its flags set, a
// topology key, a size and a timeout, so a walk over it reaches every leaf
// the struct has.
func ownedFieldsWithEverySet() ownedFields {
	controller, blockOwnerDeletion := true, true
	timeout := int32(300)
	return ownedFields{
		Labels: map[string]string{
			constants.InferenceServicePodLabelKey: "fleet",
			constants.OMEComponentLabel:           "engine",
			query.LabelManagedBy:                  query.ManagedByOMENative,
			query.LabelInstanceIdx:                "3",
		},
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: "ome.io/v1beta1", Kind: "InferenceService", Name: "fleet", UID: "fleet-uid",
			Controller: &controller, BlockOwnerDeletion: &blockOwnerDeletion,
		}},
		TopologyKey:            "topology.example.com/rack",
		TopologyKeySet:         true,
		MinMember:              8,
		ScheduleTimeoutSeconds: &timeout,
	}
}

// ownedFieldsWithFlagsAndTimeoutUnset is the reading with every field set,
// except that the owner reference's two flags and the timeout are nil. The
// walk descends into an owner reference only when the reading holds one,
// so this is the reading on which it fills a nil flag.
func ownedFieldsWithFlagsAndTimeoutUnset() ownedFields {
	fields := ownedFieldsWithEverySet()
	fields.OwnerReferences[0].Controller = nil
	fields.OwnerReferences[0].BlockOwnerDeletion = nil
	fields.ScheduleTimeoutSeconds = nil
	return fields
}

// cloneOwnedFields copies a reading so a change to the copy leaves the
// original as it was: the label map, the owner references with their flags
// and the timeout each get their own memory.
func cloneOwnedFields(fields ownedFields) ownedFields {
	clone := fields
	clone.Labels = maps.Clone(fields.Labels)
	if fields.OwnerReferences != nil {
		clone.OwnerReferences = make([]metav1.OwnerReference, len(fields.OwnerReferences))
		for i := range fields.OwnerReferences {
			fields.OwnerReferences[i].DeepCopyInto(&clone.OwnerReferences[i])
		}
	}
	if fields.ScheduleTimeoutSeconds != nil {
		timeout := *fields.ScheduleTimeoutSeconds
		clone.ScheduleTimeoutSeconds = &timeout
	}
	return clone
}

// ownedLeaf reads the value at one path of a reading.
type ownedLeaf func(*ownedFields) reflect.Value

// leafChange is the change the walk makes to a leaf of a given kind: a flag
// flipped, a count moved, a string lengthened. Nil for a kind the walk
// descends into instead.
func leafChange(value reflect.Value) func(reflect.Value) {
	switch value.Kind() {
	case reflect.Bool:
		return func(v reflect.Value) { v.SetBool(!v.Bool()) }
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		return func(v reflect.Value) { v.SetInt(v.Int() + 1) }
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		return func(v reflect.Value) { v.SetUint(v.Uint() + 1) }
	case reflect.String:
		return func(v reflect.Value) { v.SetString(v.String() + "x") }
	default:
		return nil
	}
}

// forEachOwnedFieldChange calls visit once per leaf of base with a copy of
// base that differs from it in that leaf alone: a scalar moved, a nil
// pointer or an empty map or slice filled, a set pointer cleared, a slice
// emptied or grown by one, a map emptied, grown by one key, changed in one
// value or shrunk by one key. Every such copy reads as different under the
// semantic compare, and a field of a kind the walk does not know fails the
// test, so a field added to ownedFields is walked or named here.
func forEachOwnedFieldChange(t *testing.T, base ownedFields, visit func(path string, changed ownedFields)) {
	t.Helper()
	var walk func(path string, at ownedLeaf)
	walk = func(path string, at ownedLeaf) {
		change := func(suffix string, mutate func(reflect.Value)) {
			changed := cloneOwnedFields(base)
			mutate(at(&changed))
			visit(path+suffix, changed)
		}
		value := at(&base)
		if mutate := leafChange(value); mutate != nil {
			change("", mutate)
			return
		}
		switch value.Kind() {
		case reflect.Struct:
			for i := 0; i < value.NumField(); i++ {
				walk(path+"."+value.Type().Field(i).Name, func(f *ownedFields) reflect.Value { return at(f).Field(i) })
			}
		case reflect.Pointer:
			if value.IsNil() {
				change("", func(v reflect.Value) { v.Set(reflect.New(v.Type().Elem())) })
				return
			}
			change("=nil", func(v reflect.Value) { v.Set(reflect.Zero(v.Type())) })
			walk(path, func(f *ownedFields) reflect.Value { return at(f).Elem() })
		case reflect.Slice:
			if value.Len() == 0 {
				change("", func(v reflect.Value) { v.Set(reflect.MakeSlice(v.Type(), 1, 1)) })
				return
			}
			change("=nil", func(v reflect.Value) { v.Set(reflect.Zero(v.Type())) })
			change("+1", func(v reflect.Value) { v.Set(reflect.Append(v, reflect.Zero(v.Type().Elem()))) })
			walk(path+"[0]", func(f *ownedFields) reflect.Value { return at(f).Index(0) })
		case reflect.Map:
			stringMapChanges(t, path, value, change)
		default:
			t.Fatalf("%s: a field of kind %s has no change in this walk; add one", path, value.Kind())
		}
	}
	walk("owned", func(f *ownedFields) reflect.Value { return reflect.ValueOf(f).Elem() })
}

// stringMapChanges makes the walk's changes to a map of strings: an empty
// one is filled with one entry; a filled one is cleared, grown by one key,
// changed in the value of its first key, and shrunk by that key.
func stringMapChanges(t *testing.T, path string, value reflect.Value, change func(suffix string, mutate func(reflect.Value))) {
	t.Helper()
	if value.Type().Key().Kind() != reflect.String || value.Type().Elem().Kind() != reflect.String {
		t.Fatalf("%s: a map of type %s has no change in this walk; add one", path, value.Type())
	}
	if value.Len() == 0 {
		change("", func(v reflect.Value) {
			filled := reflect.MakeMap(v.Type())
			filled.SetMapIndex(reflect.ValueOf("key"), reflect.ValueOf("value"))
			v.Set(filled)
		})
		return
	}
	keys := make([]string, 0, value.Len())
	for _, key := range value.MapKeys() {
		keys = append(keys, key.String())
	}
	slices.Sort(keys)
	first := reflect.ValueOf(keys[0])
	change("=nil", func(v reflect.Value) { v.Set(reflect.Zero(v.Type())) })
	change("+1", func(v reflect.Value) { v.SetMapIndex(reflect.ValueOf("added"), reflect.ValueOf("")) })
	change("["+keys[0]+"]", func(v reflect.Value) { v.SetMapIndex(first, reflect.ValueOf(v.MapIndex(first).String()+"x")) })
	change("-"+keys[0], func(v reflect.Value) { v.SetMapIndex(first, reflect.Value{}) })
}

// The compare answers as the semantic compare answers on every leaf of the
// owned fields: a reading that differs in one leaf reads as different, and
// a reading reads as equal to its own copy. Three readings are walked: one
// with every field set, one with every field empty, and one with every
// field set but the owner reference's two flags and the timeout, which are
// nil. The walk reaches a flag only inside an owner reference the reading
// holds, so the third is where a nil flag is filled. Between the three,
// every pointer is filled from nil and cleared, and every map and slice is
// filled and emptied.
func TestOwnedFieldsEqual_AgreesWithTheSemanticCompareOnEveryOwnedField(t *testing.T) {
	for _, base := range []struct {
		name   string
		fields ownedFields
	}{
		{name: "every field set", fields: ownedFieldsWithEverySet()},
		{name: "every field empty", fields: ownedFields{}},
		{name: "the flags and the timeout unset", fields: ownedFieldsWithFlagsAndTimeoutUnset()},
	} {
		t.Run(base.name, func(t *testing.T) {
			leaves := 0
			forEachOwnedFieldChange(t, base.fields, func(path string, changed ownedFields) {
				leaves++
				want := equality.Semantic.DeepEqual(base.fields, changed)
				if got := base.fields.equal(changed); got != want {
					t.Errorf("%s changed: equal() = %v, the semantic compare says %v", path, got, want)
				}
				if want {
					t.Errorf("%s changed: the semantic compare reads the changed reading as equal; the walk's change is not one", path)
				}
				if !changed.equal(cloneOwnedFields(changed)) {
					t.Errorf("%s changed: the changed reading and its copy read as different", path)
				}
			})
			if fields := reflect.TypeOf(base.fields).NumField(); leaves < fields {
				t.Errorf("the walk changed %d leaves of a reading with %d fields; every field has at least one leaf", leaves, fields)
			}
			t.Logf("%d leaves changed, one at a time, over %d owned fields", leaves, reflect.TypeOf(base.fields).NumField())
		})
	}
}

// The semantic compare reads a nil label map and an empty one as the same,
// and a nil owner reference list and an empty one; a timeout, a flag or
// the topology key set on one side alone is a difference. The compare
// agrees on each.
func TestOwnedFieldsEqual_ReadsNilAndEmptyAsEqual(t *testing.T) {
	left, right := ownedFieldsWithEverySet(), ownedFieldsWithEverySet()
	left.Labels, right.Labels = nil, map[string]string{}
	left.OwnerReferences, right.OwnerReferences = []metav1.OwnerReference{}, nil
	if !equality.Semantic.DeepEqual(left, right) {
		t.Fatalf("the semantic compare reads the two readings as different; the fixture is wrong")
	}
	if !left.equal(right) {
		t.Errorf("equal() = false over nil against empty labels and owner references; the semantic compare says true")
	}
	for name, change := range map[string]func(*ownedFields){
		"the timeout unset on one side":         func(f *ownedFields) { f.ScheduleTimeoutSeconds = nil },
		"the controller flag unset on one side": func(f *ownedFields) { f.OwnerReferences[0].Controller = nil },
		"the topology key recorded as unset":    func(f *ownedFields) { f.TopologyKeySet = false },
		"the owner reference list emptied":      func(f *ownedFields) { f.OwnerReferences = nil },
		"the label map holding one entry fewer": func(f *ownedFields) { delete(f.Labels, query.LabelInstanceIdx) },
	} {
		changed := cloneOwnedFields(ownedFieldsWithEverySet())
		change(&changed)
		if ownedFieldsWithEverySet().equal(changed) {
			t.Errorf("%s: equal() = true", name)
		}
	}
}

// groupThePassWouldWrite is one gang's PodGroup as the pass builds it for a
// Component with a topology key and a placement grace: every owned field
// set, as every group of a Component at rest carries them.
func groupThePassWouldWrite(tb testing.TB) *schedulingv1alpha1.PodGroup {
	tb.Helper()
	owner := newPodGroupISVC("fleet", "fleet")
	plan := workload.ComponentPlan{Component: workload.ComponentEngine, TopologyKey: "topology.example.com/rack"}
	inst := workload.InstancePlan{Index: 3, Runners: []workload.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 7}}}
	group, err := BuildPodGroup(owner, testPodGroupOwnerGVK, owner.GetName(), plan, 5*time.Minute, inst)
	if err != nil {
		tb.Fatalf("BuildPodGroup: %v", err)
	}
	return group
}

// podGroupChange changes the group the pass would write (desired) or the
// one found at its name (existing), or both where a difference needs two
// sides.
type podGroupChange func(desired, existing *schedulingv1alpha1.PodGroup)

// WriteNeeded reads the owned fields off the object at the name: a change
// to any of them calls for a write, a change outside them (another
// annotation, the status, the resource version) does not, and the group as
// the pass would write it reads as unchanged. Every row starts from two
// copies of that group. The semantic compare of the two readings agrees on
// every row.
func TestWriteNeeded_EveryOwnedFieldOfTheObjectDecidesIt(t *testing.T) {
	written := groupThePassWouldWrite(t)
	for _, row := range []struct {
		name   string
		change podGroupChange
		want   bool
	}{
		{name: "the object as the pass would write it", change: func(_, _ *schedulingv1alpha1.PodGroup) {}, want: false},
		{name: "another annotation", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Annotations["example.com/note"] = "kept" }, want: false},
		{name: "the status", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Status.Phase = schedulingv1alpha1.PodGroupRunning }, want: false},
		{name: "the resource version", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.ResourceVersion = "9" }, want: false},
		{name: "a label changed", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Labels[constants.OMEComponentLabel] = "decoder" }, want: true},
		{name: "a label dropped", change: func(_, pg *schedulingv1alpha1.PodGroup) { delete(pg.Labels, query.LabelManagedBy) }, want: true},
		{name: "a label added", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Labels["example.com/extra"] = "yes" }, want: true},
		{name: "the owner reference's UID", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.OwnerReferences[0].UID = "other" }, want: true},
		{name: "the owner reference's controller flag", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.OwnerReferences[0].Controller = nil }, want: true},
		{name: "a second owner reference", change: func(_, pg *schedulingv1alpha1.PodGroup) {
			pg.OwnerReferences = append(pg.OwnerReferences, pg.OwnerReferences[0])
		}, want: true},
		{name: "two owner references in the other order", change: func(desired, existing *schedulingv1alpha1.PodGroup) {
			second := metav1.OwnerReference{
				APIVersion: testPodGroupOwnerGVK.GroupVersion().String(), Kind: "InferenceReplica",
				Name: "fleet-engine", UID: "fleet-engine-uid",
			}
			desired.OwnerReferences = append(desired.OwnerReferences, second)
			existing.OwnerReferences = []metav1.OwnerReference{second, existing.OwnerReferences[0]}
		}, want: true},
		{name: "the topology key", change: func(_, pg *schedulingv1alpha1.PodGroup) {
			pg.Annotations[query.AnnotationTopologyKey] = "topology.example.com/zone"
		}, want: true},
		{name: "the topology key removed", change: func(_, pg *schedulingv1alpha1.PodGroup) { delete(pg.Annotations, query.AnnotationTopologyKey) }, want: true},
		{name: "the size", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Spec.MinMember = 9 }, want: true},
		{name: "the timeout", change: func(_, pg *schedulingv1alpha1.PodGroup) { *pg.Spec.ScheduleTimeoutSeconds = 299 }, want: true},
		{name: "the timeout unset", change: func(_, pg *schedulingv1alpha1.PodGroup) { pg.Spec.ScheduleTimeoutSeconds = nil }, want: true},
	} {
		t.Run(row.name, func(t *testing.T) {
			desired, existing := written.DeepCopy(), written.DeepCopy()
			row.change(desired, existing)
			if got := WriteNeeded(desired, existing, true); got != row.want {
				t.Errorf("WriteNeeded() = %v, want %v", got, row.want)
			}
			if want := !equality.Semantic.DeepEqual(ownedFieldsOf(desired), ownedFieldsOf(existing)); want != row.want {
				t.Errorf("the semantic compare of the two readings says %v; the row is wrong", want)
			}
		})
	}
	if !WriteNeeded(written, nil, false) {
		t.Errorf("WriteNeeded() = false for a free name")
	}
}

// compareSink keeps the compare's answer, so the measured call is made.
var compareSink bool

// TestOwnedFieldsCompareStaysWithinBudget holds the allocations and the
// bytes of one compare of a gang's group with the group the pass would
// write to the recorded golden. The pass makes that compare for every gang
// on every pass over a Component at rest, and there its answer is always
// unchanged.
func TestOwnedFieldsCompareStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "owned_fields_compare_allocations.json"), *updateOwnedFieldsCompareGoldens)
	defer golden.Close()
	desired := groupThePassWouldWrite(t)
	existing := desired.DeepCopy()
	if drifted(desired, existing) {
		t.Errorf("the group the pass would write reads as drifted from its own copy")
	}
	compare := func() { compareSink = drifted(desired, existing) }
	golden.Check("one-gang/allocations", compare)
	golden.CheckBytes("one-gang/bytes", compare)
}

// BenchmarkOwnedFieldsCompare is the wall time and the allocations of one
// compare of a gang's group with the group the pass would write.
func BenchmarkOwnedFieldsCompare(b *testing.B) {
	desired := groupThePassWouldWrite(b)
	existing := desired.DeepCopy()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		compareSink = drifted(desired, existing)
	}
}

// Pod labels and affinity determine which topology key the gang requires.

// The pictures below are one gang of a leader and two workers, as the
// renderer labels them, and what its pods prove about the gang's topology
// key: the key the generated worker-to-leader terms name, none, or two,
// which no PodGroup can describe.
const (
	proofOwner           = "svc"
	proofComponent       = workload.ComponentEngine
	proofGang      int32 = 1
	proofOtherGang int32 = 7
	proofKey             = "topology.example.com/rack"
	proofOtherKey        = "topology.example.com/zone"
	proofThirdKey        = "topology.example.com/host"
)

// proofPod is one pod of a gang as the renderer labels it, bound to a node.
func proofPod(runner string, index int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("%s-%s-%d-%s", proofOwner, proofComponent, index, runner),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: proofOwner,
				constants.OMEComponentLabel:           string(proofComponent),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
				query.LabelRunner:                     runner,
				query.LabelPodGroup:                   query.PodGroupName(proofOwner, proofComponent, index),
			},
		},
		Spec: corev1.PodSpec{NodeName: "node-a"},
	}
}

// leaderTerm is the required affinity term the renderer writes on a
// worker: follow the leader of the Instance index on key.
func leaderTerm(index string, key string) corev1.PodAffinityTerm {
	return corev1.PodAffinityTerm{
		TopologyKey: key,
		LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{
			constants.InferenceServicePodLabelKey: proofOwner,
			constants.OMEComponentLabel:           string(proofComponent),
			query.LabelInstanceIdx:                index,
			query.LabelRunner:                     workload.RunnerLeader,
		}},
	}
}

// withTerms gives a pod the required affinity terms.
func withTerms(pod *corev1.Pod, terms ...corev1.PodAffinityTerm) *corev1.Pod {
	pod.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: terms}}
	return pod
}

// proofWorker is a worker of the gang index following its leader on key.
func proofWorker(index int32, key string) *corev1.Pod {
	return withTerms(proofPod(workload.RunnerWorker, index), leaderTerm(fmt.Sprintf("%d", index), key))
}

// handWrittenTerm is a term an operator wrote on the pod template, which
// names something other than the gang's leader.
func handWrittenTerm() corev1.PodAffinityTerm {
	return corev1.PodAffinityTerm{TopologyKey: "kubernetes.io/hostname",
		LabelSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "cache"}}}
}

// proofPicture is one picture of the gang's pods and what they prove for
// the Instance asked about: the key, whether one is proven, or the error.
type proofPicture struct {
	name string
	pods []*corev1.Pod
	// index is the Instance asked about; zero means the gang's own.
	index   int32
	key     string
	proven  bool
	wantErr string
}

// conflictOf is the error that names every key the pods disagree on,
// sorted.
func conflictOf(keys ...string) string {
	return fmt.Sprintf("conflicting live topology keys: %v", keys)
}

// provenPictures are the pictures in which the pods prove the gang's key.
func provenPictures() []proofPicture {
	leader := proofPod(workload.RunnerLeader, proofGang)
	worker := proofWorker(proofGang, proofKey)
	unbound := proofWorker(proofGang, proofKey)
	unbound.Spec.NodeName = ""
	deleted := proofWorker(proofGang, proofKey)
	now := metav1.Now()
	deleted.DeletionTimestamp = &now
	far := proofWorker(3999, proofKey)
	return []proofPicture{
		{name: "two workers following the leader on the key", pods: []*corev1.Pod{leader, worker, proofWorker(proofGang, proofKey)}, key: proofKey, proven: true},
		{name: "one worker following the leader, the other not yet in the list", pods: []*corev1.Pod{leader, worker}, key: proofKey, proven: true},
		{name: "a worker with no node yet", pods: []*corev1.Pod{leader, unbound}, key: proofKey, proven: true},
		{name: "a worker being deleted", pods: []*corev1.Pod{leader, deleted}, key: proofKey, proven: true},
		{name: "the same worker listed twice", pods: []*corev1.Pod{leader, worker, worker}, key: proofKey, proven: true},
		{name: "a nil entry beside a worker", pods: []*corev1.Pod{nil, worker}, key: proofKey, proven: true},
		{name: "a hand-written term beside the generated one", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), handWrittenTerm(), leaderTerm("1", proofKey))}, key: proofKey, proven: true},
		{name: "one worker with the generated term twice", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), leaderTerm("1", proofKey), leaderTerm("1", proofKey))}, key: proofKey, proven: true},
		{name: "a worker following the other gang's leader beside one following ours", pods: []*corev1.Pod{proofWorker(proofOtherGang, proofOtherKey), worker}, key: proofKey, proven: true},
		{name: "the gang at index 3999", pods: []*corev1.Pod{far}, index: 3999, key: proofKey, proven: true},
	}
}

// unprovenPictures are the pictures in which the pods prove nothing: the
// gang has no worker with the generated term that follows its own leader.
func unprovenPictures() []proofPicture {
	leader := proofPod(workload.RunnerLeader, proofGang)
	noIndex := leaderTerm("1", proofKey)
	delete(noIndex.LabelSelector.MatchLabels, query.LabelInstanceIdx)
	workerSelected := leaderTerm("1", proofKey)
	workerSelected.LabelSelector.MatchLabels[query.LabelRunner] = workload.RunnerWorker
	otherOwner := leaderTerm("1", proofKey)
	otherOwner.LabelSelector.MatchLabels[constants.InferenceServicePodLabelKey] = "other"
	otherComponent := leaderTerm("1", proofKey)
	otherComponent.LabelSelector.MatchLabels[constants.OMEComponentLabel] = string(workload.ComponentDecoder)
	noSelector := leaderTerm("1", proofKey)
	noSelector.LabelSelector = nil
	unlabelled := proofWorker(proofGang, proofKey)
	delete(unlabelled.Labels, query.LabelRunner)
	return []proofPicture{
		{name: "no pod at all", pods: nil},
		{name: "a leader alone", pods: []*corev1.Pod{leader}},
		{name: "a worker with no affinity", pods: []*corev1.Pod{leader, proofPod(workload.RunnerWorker, proofGang)}},
		{name: "a worker following another Instance's leader", pods: []*corev1.Pod{leader, proofWorker(proofOtherGang, proofKey)}},
		{name: "an Instance past the plan asked about", pods: []*corev1.Pod{leader, proofWorker(proofGang, proofKey)}, index: 5},
		{name: "the term's index spelled with a leading zero", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), leaderTerm("01", proofKey))}},
		{name: "a term with no topology key", pods: []*corev1.Pod{proofWorker(proofGang, "")}},
		{name: "a hand-written term alone", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), handWrittenTerm())}},
		{name: "the leader carrying the term", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerLeader, proofGang), leaderTerm("1", proofKey))}},
		{name: "a pod without the runner label carrying the term", pods: []*corev1.Pod{unlabelled}},
		{name: "a term selecting a worker, not the leader", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), workerSelected)}},
		{name: "a term whose selector names no index", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), noIndex)}},
		{name: "a term with no selector", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), noSelector)}},
		{name: "a term naming another owner's leader", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), otherOwner)}},
		{name: "a term naming another Component's leader", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), otherComponent)}},
		{name: "a nil entry alone", pods: []*corev1.Pod{nil}},
	}
}

// conflictingPictures are the pictures in which the pods name two or more
// keys: the error names every one of them, sorted.
func conflictingPictures() []proofPicture {
	return []proofPicture{
		{name: "two workers on two keys", pods: []*corev1.Pod{proofWorker(proofGang, proofKey), proofWorker(proofGang, proofOtherKey)}, wantErr: conflictOf(proofKey, proofOtherKey)},
		{name: "two workers on two keys, the other key first", pods: []*corev1.Pod{proofWorker(proofGang, proofOtherKey), proofWorker(proofGang, proofKey)}, wantErr: conflictOf(proofKey, proofOtherKey)},
		{name: "three workers on three keys, listed from the last", pods: []*corev1.Pod{proofWorker(proofGang, proofOtherKey), proofWorker(proofGang, proofKey), proofWorker(proofGang, proofThirdKey)}, wantErr: conflictOf(proofThirdKey, proofKey, proofOtherKey)},
		{name: "one worker with two terms on two keys", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofGang), leaderTerm("1", proofKey), leaderTerm("1", proofOtherKey))}, wantErr: conflictOf(proofKey, proofOtherKey)},
		{name: "two keys among four workers, two on each", pods: []*corev1.Pod{proofWorker(proofGang, proofKey), proofWorker(proofGang, proofKey), proofWorker(proofGang, proofOtherKey), proofWorker(proofGang, proofOtherKey)}, wantErr: conflictOf(proofKey, proofOtherKey)},
	}
}

func (p proofPicture) instance() int32 {
	if p.index != 0 {
		return p.index
	}
	return proofGang
}

// TestTopologyKeyProvenByPods_OnEveryPicture holds what the pods of one
// gang prove: the key the generated worker-to-leader terms name when they
// agree, nothing when no worker follows the gang's own leader, and the
// error naming every key when they disagree; and what
// EffectiveTopologyKeyForPods makes of it for a gang with a configured key
// and for one without.
func TestTopologyKeyProvenByPods_OnEveryPicture(t *testing.T) {
	var pictures []proofPicture
	pictures = append(pictures, provenPictures()...)
	pictures = append(pictures, unprovenPictures()...)
	pictures = append(pictures, conflictingPictures()...)
	for _, p := range pictures {
		t.Run(p.name, func(t *testing.T) {
			key, proven, err := TopologyKeyProvenByPods(proofOwner, proofComponent, p.instance(), p.pods)
			if p.wantErr != "" {
				if err == nil || err.Error() != p.wantErr {
					t.Fatalf("error %v, want %q", err, p.wantErr)
				}
				if key != "" || proven {
					t.Fatalf("key %q proven=%t beside the error, want none", key, proven)
				}
				requireEffectiveKeyRefused(t, p, p.wantErr)
				return
			}
			if err != nil {
				t.Fatalf("error %v, want none", err)
			}
			if key != p.key || proven != p.proven {
				t.Fatalf("key %q proven=%t, want key %q proven=%t", key, proven, p.key, p.proven)
			}
			requireEffectiveKey(t, p)
		})
	}
}

// requireEffectiveKey holds EffectiveTopologyKeyForPods on a picture the
// proof does not refuse: a proven key is the gang's whatever the plan asks
// for; with nothing proven a gang with no pod takes the plan's key, a gang
// with pods under a configured key is refused, and one under no key keeps
// none.
func requireEffectiveKey(t *testing.T, p proofPicture) {
	t.Helper()
	index := p.instance()
	configured, err := EffectiveTopologyKeyForPods(proofOtherKey, proofOwner, proofComponent, index, p.pods)
	unset, unsetErr := EffectiveTopologyKeyForPods("", proofOwner, proofComponent, index, p.pods)
	switch {
	case p.proven:
		if err != nil || configured != p.key || unsetErr != nil || unset != p.key {
			t.Fatalf("effective key under a configured key %q (%v) and under none %q (%v), want the proven %q", configured, err, unset, unsetErr, p.key)
		}
	case len(p.pods) == 0:
		if err != nil || configured != proofOtherKey || unsetErr != nil || unset != "" {
			t.Fatalf("effective key of a gang with no pod: %q (%v) under a configured key, %q (%v) under none; want the plan's", configured, err, unset, unsetErr)
		}
	default:
		want := fmt.Sprintf("cannot prove active topology for %s instance %d from %d live pod(s)", proofComponent, index, len(p.pods))
		if err == nil || err.Error() != want {
			t.Fatalf("effective key under a configured key: %q, %v; want the refusal %q", configured, err, want)
		}
		if unsetErr != nil || unset != "" {
			t.Fatalf("effective key under no key: %q, %v; want none", unset, unsetErr)
		}
	}
}

// requireEffectiveKeyRefused holds that EffectiveTopologyKeyForPods carries
// the proof's own error whatever the plan asks for.
func requireEffectiveKeyRefused(t *testing.T, p proofPicture, wantErr string) {
	t.Helper()
	for _, desired := range []string{proofOtherKey, ""} {
		key, err := EffectiveTopologyKeyForPods(desired, proofOwner, proofComponent, p.instance(), p.pods)
		if err == nil || err.Error() != wantErr || key != "" {
			t.Fatalf("effective key under %q: %q, %v; want the error %q", desired, key, err, wantErr)
		}
	}
}

// TestGeneratedTopologyKeyFromPods_OnEveryPicture holds the proof over the
// pods of a whole Component, where each worker's term must follow the
// leader of the Instance the worker's own index label names.
func TestGeneratedTopologyKeyFromPods_OnEveryPicture(t *testing.T) {
	noIndexLabel := proofWorker(proofGang, proofKey)
	delete(noIndexLabel.Labels, query.LabelInstanceIdx)
	noIndexAnywhere := withTerms(proofPod(workload.RunnerWorker, proofGang), leaderTerm("", proofKey))
	delete(noIndexAnywhere.Labels, query.LabelInstanceIdx)
	strayIndex := proofWorker(proofGang, proofKey)
	strayIndex.Labels[query.LabelInstanceIdx] = "x"
	pictures := []proofPicture{
		{name: "workers of two gangs, each following its own leader on the key", pods: []*corev1.Pod{proofWorker(proofGang, proofKey), proofWorker(proofOtherGang, proofKey)}, key: proofKey, proven: true},
		{name: "a worker following the other gang's leader", pods: []*corev1.Pod{proofWorker(proofGang, proofKey), withTerms(proofPod(workload.RunnerWorker, proofOtherGang), leaderTerm("1", proofKey))}, key: proofKey, proven: true},
		{name: "only a worker following the other gang's leader", pods: []*corev1.Pod{withTerms(proofPod(workload.RunnerWorker, proofOtherGang), leaderTerm("1", proofKey))}},
		{name: "a worker with no index label", pods: []*corev1.Pod{noIndexLabel}},
		{name: "a worker with no index label whose term names no index", pods: []*corev1.Pod{noIndexAnywhere}},
		{name: "a worker whose index label is not a number", pods: []*corev1.Pod{strayIndex}},
		{name: "two gangs on two keys", pods: []*corev1.Pod{proofWorker(proofGang, proofKey), proofWorker(proofOtherGang, proofOtherKey)}, wantErr: conflictOf(proofKey, proofOtherKey)},
		{name: "no pod at all", pods: nil},
	}
	for _, p := range pictures {
		t.Run(p.name, func(t *testing.T) {
			key, proven, err := GeneratedTopologyKeyFromPods(proofOwner, proofComponent, p.pods)
			if p.wantErr != "" {
				if err == nil || err.Error() != p.wantErr {
					t.Fatalf("error %v, want %q", err, p.wantErr)
				}
				return
			}
			if err != nil || key != p.key || proven != p.proven {
				t.Fatalf("key %q proven=%t err=%v, want key %q proven=%t", key, proven, err, p.key, p.proven)
			}
		})
	}
}

// The proof as it was written, kept here whole so the differential below
// does not share a line with the production walk: the keys the generated
// terms name collected in a set and sorted into a list, the Instance index
// formatted as text, the terms of a worker read off its affinity.

func workerTermsAsWritten(pod *corev1.Pod) []corev1.PodAffinityTerm {
	if pod == nil || pod.Labels[query.LabelRunner] != workload.RunnerWorker ||
		pod.Spec.Affinity == nil || pod.Spec.Affinity.PodAffinity == nil {
		return nil
	}
	return pod.Spec.Affinity.PodAffinity.RequiredDuringSchedulingIgnoredDuringExecution
}

func selectsLeaderAsWritten(selector *metav1.LabelSelector, ownerName string, component workload.ComponentType, index string) bool {
	if selector == nil {
		return false
	}
	labels := selector.MatchLabels
	return labels[constants.InferenceServicePodLabelKey] == ownerName &&
		labels[constants.OMEComponentLabel] == string(component) &&
		labels[query.LabelInstanceIdx] == index &&
		labels[query.LabelRunner] == workload.RunnerLeader
}

func topologyKeyThroughASortedSet(ownerName string, component workload.ComponentType, pods []*corev1.Pod, leaderIndex func(*corev1.Pod) string) (string, bool, error) {
	keys := make(map[string]struct{})
	for _, pod := range pods {
		terms := workerTermsAsWritten(pod)
		if len(terms) == 0 {
			continue
		}
		index := leaderIndex(pod)
		if index == "" {
			continue
		}
		for i := range terms {
			if terms[i].TopologyKey != "" && selectsLeaderAsWritten(terms[i].LabelSelector, ownerName, component, index) {
				keys[terms[i].TopologyKey] = struct{}{}
			}
		}
	}
	sorted := slices.Sorted(maps.Keys(keys))
	switch len(sorted) {
	case 0:
		return "", false, nil
	case 1:
		return sorted[0], true, nil
	}
	return "", false, fmt.Errorf("conflicting live topology keys: %v", sorted)
}

func instanceKeyThroughASortedSet(ownerName string, component workload.ComponentType, instanceIdx int32, pods []*corev1.Pod) (string, bool, error) {
	wantIndex := fmt.Sprintf("%d", instanceIdx)
	return topologyKeyThroughASortedSet(ownerName, component, pods, func(*corev1.Pod) string { return wantIndex })
}

func componentKeyThroughASortedSet(ownerName string, component workload.ComponentType, pods []*corev1.Pod) (string, bool, error) {
	return topologyKeyThroughASortedSet(ownerName, component, pods, func(pod *corev1.Pod) string {
		return pod.Labels[query.LabelInstanceIdx]
	})
}

func effectiveKeyThroughASortedSet(desiredKey, ownerName string, component workload.ComponentType, instanceIdx int32, pods []*corev1.Pod) (string, error) {
	if len(pods) == 0 {
		return desiredKey, nil
	}
	key, ok, err := instanceKeyThroughASortedSet(ownerName, component, instanceIdx, pods)
	if err != nil {
		return "", err
	}
	if ok {
		return key, nil
	}
	if desiredKey != "" {
		return "", fmt.Errorf("cannot prove active topology for %s instance %d from %d live pod(s)", component, instanceIdx, len(pods))
	}
	return "", nil
}

// proofDraw is one random picture of a gang's pods and the Instance asked
// about: pods of the gang and of others, leaders and workers, with and
// without a node, some being deleted, some listed twice, nil entries, and
// terms that follow the right leader, another Instance's, an index spelled
// with a leading zero, a worker, another owner or Component, nothing, or
// that carry no key.
type proofDraw struct {
	asked int32
	pods  []*corev1.Pod
	// pastThePlan is an asked Instance no pod belongs to; duplicates and
	// nils count the entries listed twice and the nil entries.
	pastThePlan      bool
	duplicates, nils int
}

var proofDrawKeys = []string{"", proofKey, proofKey, proofKey, proofKey, proofKey, proofOtherKey, proofThirdKey}

func drawProofPods(r *rand.Rand) proofDraw {
	gang := pick(r, int32(0), 1, 7, 99, 100, 256, 1725, 3999, -1)
	draw := proofDraw{asked: gang}
	if r.IntN(8) == 0 {
		draw.asked, draw.pastThePlan = gang+5, true
	}
	for n := r.IntN(7); n > 0; n-- {
		if r.IntN(12) == 0 {
			draw.pods = append(draw.pods, nil)
			draw.nils++
			continue
		}
		if len(draw.pods) > 0 && r.IntN(6) == 0 {
			draw.pods = append(draw.pods, draw.pods[r.IntN(len(draw.pods))])
			draw.duplicates++
			continue
		}
		draw.pods = append(draw.pods, drawProofPod(r, gang))
	}
	return draw
}

func drawProofPod(r *rand.Rand, gang int32) *corev1.Pod {
	index := pick(r, gang, gang, gang, gang, gang+1, -1)
	pod := proofPod(pick(r, workload.RunnerWorker, workload.RunnerWorker, workload.RunnerWorker, workload.RunnerLeader, "", "other"), index)
	switch r.IntN(10) {
	case 0:
		pod.Labels[query.LabelInstanceIdx] = fmt.Sprintf("0%d", index)
	case 1:
		delete(pod.Labels, query.LabelInstanceIdx)
	case 2:
		pod.Labels[query.LabelInstanceIdx] = "x"
	}
	if pod.Labels[query.LabelRunner] == "" {
		delete(pod.Labels, query.LabelRunner)
	}
	if r.IntN(4) == 0 {
		pod.Spec.NodeName = ""
	}
	if r.IntN(6) == 0 {
		now := metav1.Now()
		pod.DeletionTimestamp = &now
	}
	if r.IntN(5) == 0 {
		return pod
	}
	var terms []corev1.PodAffinityTerm
	for n := 1 + r.IntN(2); n > 0; n-- {
		terms = append(terms, drawProofTerm(r, gang))
	}
	return withTerms(pod, terms...)
}

func drawProofTerm(r *rand.Rand, gang int32) corev1.PodAffinityTerm {
	term := leaderTerm(fmt.Sprintf("%d", gang), pick(r, proofDrawKeys...))
	switch r.IntN(14) {
	case 0:
		term.LabelSelector.MatchLabels[query.LabelInstanceIdx] = fmt.Sprintf("0%d", gang)
	case 1:
		term.LabelSelector.MatchLabels[query.LabelInstanceIdx] = fmt.Sprintf("%d", gang+1)
	case 2:
		delete(term.LabelSelector.MatchLabels, query.LabelInstanceIdx)
	case 3:
		term.LabelSelector.MatchLabels[query.LabelRunner] = workload.RunnerWorker
	case 4:
		term.LabelSelector.MatchLabels[constants.InferenceServicePodLabelKey] = "other"
	case 5:
		term.LabelSelector.MatchLabels[constants.OMEComponentLabel] = string(workload.ComponentDecoder)
	case 6:
		term.LabelSelector = nil
	case 7:
		term = handWrittenTerm()
	case 8:
		term.LabelSelector.MatchLabels = nil
	}
	return term
}

// sameAnswer holds two readings of the proof to the same key, the same
// proven flag and the same error text.
func sameAnswer(t *testing.T, what string, draw proofDraw, key, keyWas string, proven, provenWas bool, err, errWas error) {
	t.Helper()
	if key != keyWas || proven != provenWas || (err == nil) != (errWas == nil) || (err != nil && err.Error() != errWas.Error()) {
		t.Fatalf("%s over %s: key %q proven=%t err=%v; through the sorted set key %q proven=%t err=%v",
			what, describeProofDraw(draw), key, proven, err, keyWas, provenWas, errWas)
	}
}

func describeProofDraw(draw proofDraw) string {
	parts := make([]string, 0, len(draw.pods))
	for _, pod := range draw.pods {
		if pod == nil {
			parts = append(parts, "nil")
			continue
		}
		parts = append(parts, fmt.Sprintf("%v/%v", pod.Labels, pod.Spec.Affinity))
	}
	return fmt.Sprintf("instance %d, pods [%s]", draw.asked, strings.Join(parts, "; "))
}

// TestTopologyKeyProvenByPods_AgreesWithTheSortedSetOnEveryDraw draws
// 300,000 pictures of a gang's pods and holds the three readings of the
// proof, for one Instance, for a whole Component and the effective key
// under a configured key and under none, to the answers of the proof as
// it was written through a set and a sorted list: the same key, the same
// proven flag, the same error text.
func TestTopologyKeyProvenByPods_AgreesWithTheSortedSetOnEveryDraw(t *testing.T) {
	r := rand.New(rand.NewPCG(24, 1725))
	var proven, unproven, conflicts, pastThePlan, duplicates, nils, unbound, deleted int
	for i := 0; i < 300000; i++ {
		draw := drawProofPods(r)
		key, ok, err := TopologyKeyProvenByPods(proofOwner, proofComponent, draw.asked, draw.pods)
		keyWas, okWas, errWas := instanceKeyThroughASortedSet(proofOwner, proofComponent, draw.asked, draw.pods)
		sameAnswer(t, "the Instance's proof", draw, key, keyWas, ok, okWas, err, errWas)
		key, ok, err = GeneratedTopologyKeyFromPods(proofOwner, proofComponent, draw.pods)
		keyWas, okWas, errWas = componentKeyThroughASortedSet(proofOwner, proofComponent, draw.pods)
		sameAnswer(t, "the Component's proof", draw, key, keyWas, ok, okWas, err, errWas)
		for _, desired := range []string{"", proofOtherKey} {
			key, err = EffectiveTopologyKeyForPods(desired, proofOwner, proofComponent, draw.asked, draw.pods)
			keyWas, errWas = effectiveKeyThroughASortedSet(desired, proofOwner, proofComponent, draw.asked, draw.pods)
			sameAnswer(t, "the effective key under "+strconv.Quote(desired), draw, key, keyWas, false, false, err, errWas)
		}
		switch {
		case errWas != nil:
			conflicts++
		case okWas:
			proven++
		default:
			unproven++
		}
		if draw.pastThePlan {
			pastThePlan++
		}
		duplicates += draw.duplicates
		nils += draw.nils
		for _, pod := range draw.pods {
			if pod == nil {
				continue
			}
			if pod.Spec.NodeName == "" {
				unbound++
			}
			if pod.DeletionTimestamp != nil {
				deleted++
			}
		}
	}
	t.Logf("300000 draws: %d proven, %d unproven, %d conflicts; %d asked past the plan; %d entries listed twice, %d nil entries, %d pods with no node, %d being deleted",
		proven, unproven, conflicts, pastThePlan, duplicates, nils, unbound, deleted)
	for name, n := range map[string]int{"proven": proven, "unproven": unproven, "conflicts": conflicts, "past the plan": pastThePlan, "duplicates": duplicates, "nils": nils, "no node": unbound, "deleted": deleted} {
		if n == 0 {
			t.Errorf("the draws never reached a picture that is %s", name)
		}
	}
}

// TestTopologyKeyProvenByPods_AllocatesNothing: proving the key of a gang
// of eight whose terms agree costs no allocation, for one Instance, for a
// Component and as the effective key, whatever the index spells.
func TestTopologyKeyProvenByPods_AllocatesNothing(t *testing.T) {
	for _, index := range []int32{0, 7, 100, 1725, 3999} {
		pods := gangPodsOnKey(proofOwner, proofComponent, index, proofKey, 7)
		readings := map[string]func(){
			"the Instance's proof": func() {
				if key, ok, err := TopologyKeyProvenByPods(proofOwner, proofComponent, index, pods); err != nil || !ok || key != proofKey {
					t.Fatalf("index %d: key %q ok=%t err=%v", index, key, ok, err)
				}
			},
			"the Component's proof": func() {
				if key, ok, err := GeneratedTopologyKeyFromPods(proofOwner, proofComponent, pods); err != nil || !ok || key != proofKey {
					t.Fatalf("index %d: key %q ok=%t err=%v", index, key, ok, err)
				}
			},
			"the effective key": func() {
				if key, err := EffectiveTopologyKeyForPods(proofOtherKey, proofOwner, proofComponent, index, pods); err != nil || key != proofKey {
					t.Fatalf("index %d: key %q err=%v", index, key, err)
				}
			},
		}
		for name, reading := range readings {
			if allocs := testing.AllocsPerRun(100, reading); allocs != 0 {
				t.Errorf("index %d: %s allocated %.0f times per call; want none", index, name, allocs)
			}
		}
	}
}

// A settled PodGroup agrees with the group the controller would build.

// settledDraw is one random gang: the inputs DesiredPodGroup and
// GroupSettled share, drawn so that the group at the name is the plan's
// group in most draws and off it in one or two fields in the rest.
type settledDraw struct {
	owner     client.Object
	ownerGVK  schema.GroupVersionKind
	ownerName string
	plan      workload.ComponentPlan
	grace     time.Duration
	inst      workload.InstancePlan
	pods      []*corev1.Pod
	existing  *schedulingv1alpha1.PodGroup
	found     bool
}

var settledGVKs = []schema.GroupVersionKind{
	{Group: "ome.io", Version: "v1beta1", Kind: "InferenceService"},
	{Group: "", Version: "v1", Kind: "ConfigMap"},
	{Group: "apps", Version: "v1", Kind: "Deployment"},
}

func pick[T any](r *rand.Rand, items ...T) T { return items[r.IntN(len(items))] }

// drawSettledCase draws one gang. The group at the name starts as the
// group the plan asks for, carrying one of the keys a pass may have left
// on it, and then takes zero, one or two of the changes an operator, a
// scheduler or an older release could have made to it.
func drawSettledCase(r *rand.Rand) settledDraw {
	ownerName := pick(r, "svc", "fleet")
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Name: pick(r, ownerName, ownerName+"-engine"), Namespace: "ns", UID: types.UID(pick(r, "owner-uid", "owner-uid", "owner-uid", "owner-uid", "owner-uid", "owner-uid", "owner-uid", "owner-uid", "owner-uid", "")),
	}}
	gvk := pick(r, settledGVKs...)
	component := pick(r, workload.ComponentEngine, workload.ComponentDecoder, workload.ComponentType(""))
	index := pick(r, int32(0), 1, 7, 99, 100, 256, 1725, 3999, -1)
	workers := pick(r, int32(0), 1, 1, 1, 7, 7, 7, 7)
	inst := workload.InstancePlan{Index: index, Incarnation: 1, Runners: []workload.RunnerPlan{
		{Name: workload.RunnerLeader, Size: 1}, {Name: workload.RunnerWorker, Size: workers}}}
	plan := workload.ComponentPlan{Component: component, TopologyKey: pick(r, "", "rack", "rack", "zone"), Instances: []workload.InstancePlan{inst}}
	if r.IntN(4) == 0 {
		plan.InstanceTopologyKeys = map[int32]string{index: pick(r, "", "host")}
	}
	if r.IntN(2) == 0 {
		plan.GangScheduleTimeout = &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}
	}
	grace := pick(r, time.Duration(0), 30*time.Second, 5*time.Minute, time.Hour)
	podsKey := pick(r, "", "rack", "rack", "zone")
	pods := drawGangPods(r, ownerName, component, index, podsKey)
	draw := settledDraw{owner: owner, ownerGVK: gvk, ownerName: ownerName, plan: plan, grace: grace, inst: inst, pods: pods}
	if r.IntN(8) == 0 {
		return draw
	}
	draw.found = true
	group, err := BuildPodGroup(owner, gvk, ownerName, plan, grace, inst)
	if err != nil {
		group = &schedulingv1alpha1.PodGroup{ObjectMeta: metav1.ObjectMeta{Name: "single", Namespace: "ns",
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(owner, gvk)}}}
	}
	setTopologyKeyAnnotation(group, pick(r, podsKey, plan.TopologyKeyForInstance(index), "", "zone"), r.IntN(5) != 0)
	for i := r.IntN(3); i > 0; i-- {
		changeGroup(r, group)
	}
	draw.existing = group
	return draw
}

// drawGangPods draws the pods under the gang's name: a leader, workers on
// key with the generated term, and now and then a worker on another key,
// one whose term names another leader, one with a hand-written term, or
// a pod with none.
func drawGangPods(r *rand.Rand, ownerName string, component workload.ComponentType, index int32, key string) []*corev1.Pod {
	var pods []*corev1.Pod
	for n := r.IntN(5); n > 0; n-- {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{
			constants.InferenceServicePodLabelKey: ownerName,
			constants.OMEComponentLabel:           string(component),
			query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
			query.LabelRunner:                     pick(r, workload.RunnerWorker, workload.RunnerWorker, workload.RunnerWorker, workload.RunnerLeader),
		}}}
		if pod.Labels[query.LabelRunner] == workload.RunnerWorker && r.IntN(6) != 0 {
			selected := map[string]string{
				constants.InferenceServicePodLabelKey: ownerName,
				constants.OMEComponentLabel:           string(component),
				query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
				query.LabelRunner:                     workload.RunnerLeader,
			}
			switch r.IntN(12) {
			case 0:
				selected[query.LabelInstanceIdx] = fmt.Sprintf("0%d", index)
			case 1:
				selected[query.LabelInstanceIdx] = fmt.Sprintf("%d", index+1)
			case 2:
				delete(selected, query.LabelInstanceIdx)
			case 3:
				selected[query.LabelRunner] = workload.RunnerWorker
			case 4:
				delete(selected, constants.OMEComponentLabel)
			}
			termKey := key
			if r.IntN(10) == 0 {
				termKey = pick(r, "", "zone", "host")
			}
			term := corev1.PodAffinityTerm{TopologyKey: termKey, LabelSelector: &metav1.LabelSelector{MatchLabels: selected}}
			if r.IntN(10) == 0 {
				term.LabelSelector = nil
			}
			terms := []corev1.PodAffinityTerm{term}
			if r.IntN(8) == 0 {
				terms = append(terms, corev1.PodAffinityTerm{TopologyKey: pick(r, key, "zone"), LabelSelector: &metav1.LabelSelector{MatchLabels: selected}})
			}
			pod.Spec.Affinity = &corev1.Affinity{PodAffinity: &corev1.PodAffinity{RequiredDuringSchedulingIgnoredDuringExecution: terms}}
		}
		pods = append(pods, pod)
	}
	return pods
}

// changeGroup makes one change to a group: a field the pass owns, the
// occupant's identity, or something the pass leaves alone.
func changeGroup(r *rand.Rand, group *schedulingv1alpha1.PodGroup) {
	if group.Labels == nil {
		group.Labels = map[string]string{}
	}
	if len(group.OwnerReferences) == 0 {
		group.OwnerReferences = []metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "x-uid"}}
	}
	switch r.IntN(22) {
	case 0:
		group.Labels[query.LabelManagedBy] = "someone-else"
	case 1:
		delete(group.Labels, pick(r, query.LabelManagedBy, constants.OMEComponentLabel, query.LabelInstanceIdx))
	case 2:
		group.Labels["example.com/extra"] = "x"
	case 3:
		group.Labels[query.LabelInstanceIdx] = "0" + group.Labels[query.LabelInstanceIdx]
	case 4:
		group.OwnerReferences[0].Name = "renamed"
	case 5:
		group.OwnerReferences[0].Kind = "Other"
	case 6:
		group.OwnerReferences[0].APIVersion = pick(r, "ome.io/v1", "v1", "apps/v1", "ome.io/v1beta1/x")
	case 7:
		group.OwnerReferences[0].UID = pick(r, types.UID("someone-else-uid"), "")
	case 8:
		group.OwnerReferences[0].Controller = pick(r, nil, boolPointer(false))
	case 9:
		group.OwnerReferences[0].BlockOwnerDeletion = pick(r, nil, boolPointer(false))
	case 10:
		group.OwnerReferences = append(group.OwnerReferences, metav1.OwnerReference{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "x-uid"})
	case 11:
		group.OwnerReferences = nil
	case 12:
		group.Spec.MinMember += pick(r, int32(1), -1)
	case 13:
		group.Spec.ScheduleTimeoutSeconds = nil
	case 14:
		group.Spec.ScheduleTimeoutSeconds = int32Pointer(pick(r, int32(30), 60, 299, 300, 600, 3600))
	case 15:
		delete(group.Annotations, query.AnnotationTopologyKey)
	case 16:
		setTopologyKeyAnnotation(group, pick(r, "", "zone", "host"), true)
	case 17:
		if group.Annotations == nil {
			group.Annotations = map[string]string{}
		}
		group.Annotations["example.com/note"] = "kept"
	case 18:
		now := metav1.Now()
		group.DeletionTimestamp = &now
	case 19:
		group.Status.Phase = pick(r, schedulingv1alpha1.PodGroupRunning, schedulingv1alpha1.PodGroupFailed)
	case 20:
		group.Labels = nil
	case 21:
		group.Annotations = nil
	}
}

func boolPointer(v bool) *bool { return &v }

func int32Pointer(v int32) *int32 { return &v }

// buildPathDecision is the decision the build path makes on a draw: the
// built group with no write needed, or not.
func buildPathDecision(d settledDraw) (settled bool, desired *schedulingv1alpha1.PodGroup, err error) {
	desired, err = DesiredPodGroup(d.owner, d.ownerGVK, d.ownerName, d.plan, d.grace, d.inst, d.pods, d.existing, d.found)
	if err != nil {
		return false, nil, err
	}
	return !WriteNeeded(desired, d.existing, d.found), desired, nil
}

// TestGroupSettled_AgreesWithTheBuildPathOnEveryDraw draws 300,000 gangs,
// most with the group at the name the plan's and the rest off it in one
// or two fields, and holds GroupSettled to the build path: it is true
// exactly when DesiredPodGroup builds without error and WriteNeeded finds
// nothing to send, and then the two read the same topology key.
func TestGroupSettled_AgreesWithTheBuildPathOnEveryDraw(t *testing.T) {
	r := rand.New(rand.NewPCG(23, 2026))
	counts := map[string]int{}
	for i := 0; i < 300_000; i++ {
		d := drawSettledCase(r)
		want, desired, err := buildPathDecision(d)
		got := GroupSettled(d.owner, d.ownerGVK, d.ownerName, d.plan, d.grace, d.inst, d.pods, d.existing, d.found)
		if got != want {
			t.Fatalf("draw %d: GroupSettled %t, the build path %t (err %v)\nowner %s/%s gvk %v ownerName %q plan %+v grace %v inst %+v\nexisting %+v found %t\npods %s",
				i, got, want, err, d.owner.GetNamespace(), d.owner.GetName(), d.ownerGVK, d.ownerName, d.plan, d.grace, d.inst, d.existing, d.found, describePods(d.pods))
		}
		switch {
		case got:
			counts["settled"]++
			if TopologyKeyOf(desired) != TopologyKeyOf(d.existing) {
				t.Fatalf("draw %d: settled, but the built group records %q and the existing %q", i, TopologyKeyOf(desired), TopologyKeyOf(d.existing))
			}
		case err != nil:
			counts["refused: "+errorClass(err)]++
		case !d.found:
			counts["free name"]++
		default:
			counts["written"]++
		}
	}
	t.Logf("outcomes: %v", counts)
	for _, outcome := range []string{"settled", "written", "free name", "refused: another owner", "refused: terminating", "refused: topology", "refused: single-pod"} {
		if counts[outcome] < 1000 {
			t.Errorf("outcome %q drawn %d times; want at least 1,000", outcome, counts[outcome])
		}
	}
}

// errorClass names the reason the build path refused a draw.
func errorClass(err error) string {
	msg := err.Error()
	switch {
	case strings.Contains(msg, ErrPodGroupOwnershipConflict.Error()):
		return "another owner"
	case strings.Contains(msg, ErrPodGroupTerminating.Error()):
		return "terminating"
	case strings.Contains(msg, "topology"):
		return "topology"
	case strings.Contains(msg, "single-pod"):
		return "single-pod"
	}
	return msg
}

func describePods(pods []*corev1.Pod) string {
	s := ""
	for _, pod := range pods {
		s += fmt.Sprintf("{runner %s", pod.Labels[query.LabelRunner])
		for _, term := range workerAffinityTerms(pod) {
			s += fmt.Sprintf(" term{key %q", term.TopologyKey)
			if term.LabelSelector != nil {
				s += fmt.Sprintf(" selects %v", term.LabelSelector.MatchLabels)
			}
			s += "}"
		}
		s += "} "
	}
	return s
}

// TestGroupSettled_AllocatesNothing: reading a gang of eight at rest
// against the plan costs no allocation, whatever its index spells.
func TestGroupSettled_AllocatesNothing(t *testing.T) {
	owner := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns", UID: "owner-uid"}}
	for _, index := range []int32{0, 7, 100, 1725} {
		inst := workload.InstancePlan{Index: index, Incarnation: 1, Runners: []workload.RunnerPlan{
			{Name: workload.RunnerLeader, Size: 1}, {Name: workload.RunnerWorker, Size: 7}}}
		plan := workload.ComponentPlan{Component: workload.ComponentEngine, TopologyKey: "rack", Instances: []workload.InstancePlan{inst},
			GangScheduleTimeout: &workload.GangScheduleTimeoutClamp{Min: time.Minute, Max: 10 * time.Minute}}
		group, err := BuildPodGroup(owner, settledGVKs[0], "svc", plan, 5*time.Minute, inst)
		if err != nil {
			t.Fatalf("BuildPodGroup: %v", err)
		}
		pods := gangPodsOnKey("svc", workload.ComponentEngine, index, "rack", 7)
		if !GroupSettled(owner, settledGVKs[0], "svc", plan, 5*time.Minute, inst, pods, group, true) {
			t.Fatalf("index %d: a gang at rest reads as unsettled", index)
		}
		allocs := testing.AllocsPerRun(100, func() {
			GroupSettled(owner, settledGVKs[0], "svc", plan, 5*time.Minute, inst, pods, group, true)
		})
		if allocs != 0 {
			t.Errorf("index %d: GroupSettled allocated %.0f times per call; want none", index, allocs)
		}
	}
}

// gangPodsOnKey is a gang at rest: a leader and workers workers, each
// worker carrying the generated term that follows the leader on key.
func gangPodsOnKey(ownerName string, component workload.ComponentType, index int32, key string, workers int) []*corev1.Pod {
	labels := func(runner string) map[string]string {
		return map[string]string{
			constants.InferenceServicePodLabelKey: ownerName,
			constants.OMEComponentLabel:           string(component),
			query.LabelInstanceIdx:                fmt.Sprintf("%d", index),
			query.LabelRunner:                     runner,
		}
	}
	pods := []*corev1.Pod{{ObjectMeta: metav1.ObjectMeta{Labels: labels(workload.RunnerLeader)}}}
	for i := 0; i < workers; i++ {
		pods = append(pods, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Labels: labels(workload.RunnerWorker)},
			Spec: corev1.PodSpec{Affinity: &corev1.Affinity{PodAffinity: &corev1.PodAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: []corev1.PodAffinityTerm{{
					TopologyKey: key, LabelSelector: &metav1.LabelSelector{MatchLabels: labels(workload.RunnerLeader)},
				}},
			}}},
		})
	}
	return pods
}
