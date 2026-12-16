package input

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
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

// TestExecutionSourcePodsAcceptAMovedInstance: a pod a migration created keeps
// that migration's placement in its node affinity and names the placement.
// Its Instance can move again. A pod whose affinity matches neither its
// template nor its named placement, or that names no placement or a
// malformed one, is refused as before.
func TestExecutionSourcePodsAcceptAMovedInstance(t *testing.T) {
	placement := migrationPlacement{FromNode: "n17", HintTargetNodes: []string{"source-a"},
		RequiredTarget: &migrationPlacementTarget{TopologyKey: "example.com/rack", Values: []string{"r7"}}}
	named, err := json.Marshal(placement)
	if err != nil {
		t.Fatal(err)
	}
	elsewhere := placement
	elsewhere.FromNode = "n18"
	for _, tc := range []struct {
		name       string
		annotation *string
		affinity   func(template *corev1.Affinity) *corev1.Affinity
		accepted   bool
	}{
		{name: "the template's affinity", affinity: func(template *corev1.Affinity) *corev1.Affinity { return template }, accepted: true},
		{name: "its named placement", annotation: ptrTo(string(named)), affinity: func(template *corev1.Affinity) *corev1.Affinity {
			return migrationPlacementAffinity(template, placement)
		}, accepted: true},
		{name: "another placement than it names", annotation: ptrTo(string(named)), affinity: func(template *corev1.Affinity) *corev1.Affinity {
			return migrationPlacementAffinity(template, elsewhere)
		}},
		{name: "a placement it does not name", affinity: func(template *corev1.Affinity) *corev1.Affinity {
			return migrationPlacementAffinity(template, placement)
		}},
		{name: "a malformed placement", annotation: ptrTo(`{"from_node":`), affinity: func(template *corev1.Affinity) *corev1.Affinity { return template }},
		{name: "a placement with an unknown field", annotation: ptrTo(`{"from_node":"n17","zone":"z1"}`), affinity: func(template *corev1.Affinity) *corev1.Affinity { return template }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects, source := validSingleSourceObjects()
			var template *corev1.Affinity
			for _, object := range objects {
				if pod, ok := object.(*corev1.Pod); ok {
					template = pod.Spec.Affinity.DeepCopy()
				}
			}
			for _, object := range objects {
				switch o := object.(type) {
				case *corev1.Node:
					o.Labels[corev1.LabelHostname] = o.Name
				case *corev1.Pod:
					o.Spec.Affinity = tc.affinity(template)
					if tc.annotation != nil {
						o.Annotations = map[string]string{migrationPlacementAnnotation: *tc.annotation}
					}
				}
			}
			snap := captureSourceFixture(t, objects)
			_, err := ExecutionSourcePods(snap, source, captureTime, time.Minute)
			if (err == nil) != tc.accepted {
				t.Fatalf("source pods: %v, want accepted=%t", err, tc.accepted)
			}
			if !tc.accepted {
				return
			}
			// The replacement is still the template's, with this move's overlay.
			r, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			want := corev1.Pod{Spec: corev1.PodSpec{Affinity: template.DeepCopy()}}
			applyExecutionOverlay(&want, source.FromNode, nil)
			for _, pod := range r.ReplacementPods {
				if !equality.Semantic.DeepEqual(pod.Spec.Affinity, want.Spec.Affinity) {
					got, _ := json.Marshal(pod.Spec.Affinity)
					expected, _ := json.Marshal(want.Spec.Affinity)
					t.Fatalf("replacement affinity %s, want the template's with this move's overlay %s", got, expected)
				}
			}
		})
	}
}

func ptrTo(s string) *string { return &s }

// TestMigrationPlacementAffinityAppliesOnce: like the consumer's overlay, a
// second application of one placement changes nothing.
func TestMigrationPlacementAffinityAppliesOnce(t *testing.T) {
	placement := migrationPlacement{FromNode: "n17", HintTargetNodes: []string{"n42", "n43"},
		RequiredTarget: &migrationPlacementTarget{TopologyKey: "example.com/rack", Values: []string{"r7"}}}
	once := migrationPlacementAffinity(nil, placement)
	if twice := migrationPlacementAffinity(once, placement); !equality.Semantic.DeepEqual(twice, once) {
		got, _ := json.Marshal(twice)
		t.Fatalf("second application gave %s", got)
	}
}
