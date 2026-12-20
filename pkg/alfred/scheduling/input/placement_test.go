package input

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"
)

// TestMigrationPlacementAffinityMatchesTheConsumer reproduces the node
// affinity the consumer renders onto a pod a migration creates, for every
// shared fixture: template affinity and placement in, pod affinity out.
func TestMigrationPlacementAffinityMatchesTheConsumer(t *testing.T) {
	files, err := filepath.Glob("testdata/migration-placement/*.json")
	if err != nil || len(files) == 0 {
		t.Fatalf("fixtures %v: %v", files, err)
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			raw, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			var fixture struct {
				Template  *corev1.Affinity   `json:"template_affinity"`
				Placement migrationPlacement `json:"placement"`
				Pod       *corev1.Affinity   `json:"pod_affinity"`
			}
			if err := json.Unmarshal(raw, &fixture); err != nil {
				t.Fatal(err)
			}
			if got := migrationPlacementAffinity(fixture.Template, fixture.Placement); !equality.Semantic.DeepEqual(got, fixture.Pod) {
				got, _ := json.Marshal(got)
				t.Fatalf("pod affinity\n got %s\nwant %s", got, raw)
			}
		})
	}
}

func TestExecutionSourcePodsAcceptAMovedInstance(t *testing.T) {
	placement := migrationPlacement{
		FromNode:        "n17",
		HintTargetNodes: []string{"source-a"},
		RequiredTarget:  &migrationPlacementTarget{TopologyKey: "example.com/rack", Values: []string{"r7"}},
	}
	named, err := json.Marshal(placement)
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := placement
	elsewhere.FromNode = "n18"
	for _, tc := range []struct {
		name       string
		annotation *string
		overlay    *migrationPlacement
		accepted   bool
	}{
		{name: "the template's affinity", accepted: true},
		{name: "its named placement", annotation: ptr.To(string(named)), overlay: &placement, accepted: true},
		{name: "another placement than it names", annotation: ptr.To(string(named)), overlay: &elsewhere},
		{name: "a placement it does not name", overlay: &placement},
		{name: "a malformed placement", annotation: ptr.To(`{"from_node":`)},
		{name: "a placement with an unknown field", annotation: ptr.To(`{"from_node":"n17","zone":"z1"}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects, source := validSingleSourceObjects()
			baseline := &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{
					Weight: 7,
					Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
						Key: "fast", Operator: corev1.NodeSelectorOpExists,
					}}},
				}},
			}}
			sourceIR(objects).Spec.Runners[0].Template.Spec.Affinity = baseline.DeepCopy()
			for _, object := range objects {
				switch o := object.(type) {
				case *corev1.Node:
					o.Labels[corev1.LabelHostname] = o.Name
				case *corev1.Pod:
					o.Spec.Affinity = baseline.DeepCopy()
					if tc.overlay != nil {
						o.Spec.Affinity = migrationPlacementAffinity(baseline, *tc.overlay)
					}
					if tc.annotation != nil {
						o.Annotations = map[string]string{migrationPlacementAnnotation: *tc.annotation}
					}
				}
			}
			snap := captureSourceFixture(t, objects)
			_, err := ExecutionSourcePods(snap, source, captureTime, time.Minute)
			if !tc.accepted {
				if err == nil || !strings.Contains(err.Error(), "source node affinity") {
					t.Fatalf("affinity rejection: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			// The replacement is still the template's, with this move's overlay.
			r, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if len(r.ReplacementPods) != 1 {
				t.Fatalf("replacements = %d, want 1", len(r.ReplacementPods))
			}
			got := &r.ReplacementPods[0]
			if _, kept := got.Annotations[migrationPlacementAnnotation]; kept {
				t.Fatal("old placement annotation retained on replacement")
			}
			want := baseline.DeepCopy()
			want.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{
				NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{source.FromNode},
				}}}},
			}
			if diff := cmp.Diff(want, got.Spec.Affinity, cmpopts.EquateEmpty()); diff != "" {
				t.Fatalf("replacement affinity (-want +got):\n%s", diff)
			}
		})
	}
}

// TestMigrationPlacementAffinityAppliesOnce: like the consumer's overlay, a
// second application of one placement changes nothing.
func TestMigrationPlacementAffinityAppliesOnce(t *testing.T) {
	placement := migrationPlacement{FromNode: "n17", HintTargetNodes: []string{"n42", "n43"},
		RequiredTarget: &migrationPlacementTarget{TopologyKey: "example.com/rack", Values: []string{"r7"}}}
	once := migrationPlacementAffinity(nil, placement)
	before := once.DeepCopy()
	twice := migrationPlacementAffinity(once, placement)
	if diff := cmp.Diff(before, once, cmpopts.EquateEmpty()); diff != "" {
		t.Fatalf("input mutated (-before +after):\n%s", diff)
	}
	if diff := cmp.Diff(before, twice, cmpopts.EquateEmpty()); diff != "" {
		t.Fatalf("second application changed affinity (-want +got):\n%s", diff)
	}
}
