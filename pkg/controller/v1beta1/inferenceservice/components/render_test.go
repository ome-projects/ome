package components

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
)

// Rendered runners match the saved pod specifications.

var updateRenderGoldens = flag.Bool("update", false, "rewrite the render goldens from this run")

func workerRunner(runners []v1beta1.Runner) *v1beta1.Runner {
	for i := range runners {
		if runners[i].Name == v1beta1.RunnerNameWorker {
			return &runners[i]
		}
	}
	return nil
}

func envValue(env []corev1.EnvVar, name string) (string, bool) {
	for _, e := range env {
		if e.Name == name {
			return e.Value, true
		}
	}
	return "", false
}

func TestRenderedRunnersMatchGolden(t *testing.T) {
	ctx := t.Context()
	for _, tc := range goldenCases() {
		t.Run(tc.name, func(t *testing.T) {
			c := goldenClient(t, tc)
			got := renderThroughProjector(t, ctx, c, tc)
			primary := got.Runners[0].Template.Spec
			for name, value := range tc.wantEnv {
				if v, ok := envValue(primary.Containers[0].Env, name); !ok || v != value {
					t.Fatalf("primary container env %s = %q (present: %t), want %q; the fixture does not exercise the path it exists for", name, v, ok, value)
				}
			}
			if len(tc.wantWorkerEnv) > 0 {
				worker := workerRunner(got.Runners)
				if worker == nil {
					t.Fatalf("no worker runner; the fixture does not exercise the multi-pod path it exists for")
				}
				for name, value := range tc.wantWorkerEnv {
					if v, ok := envValue(worker.Template.Spec.Containers[0].Env, name); !ok || v != value {
						t.Fatalf("worker container env %s = %q (present: %t), want %q; the fixture does not exercise the path it exists for", name, v, ok, value)
					}
				}
			}
			if tc.wantNodeSelector != nil {
				if diff := cmp.Diff(tc.wantNodeSelector, primary.NodeSelector); diff != "" {
					t.Fatalf("primary node selector (-want +got):\n%s", diff)
				}
			}
			if tc.wantNodeAffinity != nil {
				var got *corev1.NodeAffinity
				if primary.Affinity != nil {
					got = primary.Affinity.NodeAffinity
				}
				if diff := cmp.Diff(tc.wantNodeAffinity, got); diff != "" {
					t.Fatalf("primary node affinity (-want +got):\n%s", diff)
				}
			}
			if tc.wantGPU != "" {
				if q := primary.Containers[0].Resources.Limits[goldenGPU]; q.String() != tc.wantGPU {
					t.Fatalf("primary container %s limit = %s, want %s; the fixture does not exercise the path it exists for", goldenGPU, q.String(), tc.wantGPU)
				}
			}
			data, err := json.MarshalIndent(got, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			data = append(data, '\n')
			path := filepath.Join("testdata", "render", tc.name+".json")
			if *updateRenderGoldens {
				if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, data, 0o644); err != nil {
					t.Fatal(err)
				}
				return
			}
			want, err := os.ReadFile(path)
			if err != nil {
				t.Fatalf("read golden %s (run with -update to create it): %v", path, err)
			}
			if !bytes.Equal(want, data) {
				t.Fatalf("rendered runners differ from golden %s (run with -update only for an intended rendering change):\n%s", path, cmp.Diff(string(want), string(data)))
			}
		})
	}
}

// Editing a Service annotation preserves the stored replica.

// TestServiceAnnotationValueLeavesTheReplicaUnwritten shows what a writer
// that patches a service annotation does to a projected replica: the
// production render keeps a service annotation the Component does not
// declare off the pod template, so a new value changes nothing in the
// projected spec and the projector writes nothing (no new generation on a
// live apiserver); the revision hash and the template hash stand. The
// projector still lists the key among the inherited keys the revision hash
// leaves out. A declared component annotation, which the revision covers,
// mints a revision and moves the template hash.
func TestServiceAnnotationValueLeavesTheReplicaUnwritten(t *testing.T) {
	ctx := context.Background()
	const key = "editor.example.com/write-counter"
	tc := goldenCases()[0]
	tc.service.Annotations[key] = "1"
	c := goldenClient(t, tc)

	first := renderThroughProjector(t, ctx, c, tc)
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: goldenNamespace, Name: irprojector.RoleReplicaName(tc.service, tc.component)}, stored); err != nil {
		t.Fatalf("read the projected replica: %v", err)
	}
	if got, ok := stored.Spec.Runners[0].Template.Annotations[key]; ok {
		t.Fatalf("the service annotation must stay off the runner template, got %q", got)
	}
	firstVersion := stored.ResourceVersion
	firstHash := stored.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]
	excluded := false
	for _, k := range first.ExcludedAnnotationKeys {
		excluded = excluded || k == key
	}
	if !excluded {
		t.Fatalf("the key must be listed among the annotations the revision hash leaves out, got %v", first.ExcludedAnnotationKeys)
	}

	tc.service.Annotations[key] = "2"
	second := renderThroughProjector(t, ctx, c, tc)
	if err := c.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil {
		t.Fatalf("read the replica after the second value: %v", err)
	}
	if got, ok := stored.Spec.Runners[0].Template.Annotations[key]; ok {
		t.Fatalf("the second value must stay off the runner template, got %q", got)
	}
	if stored.ResourceVersion != firstVersion {
		t.Fatalf("the second value must not be written onto the replica: resourceVersion %s before, %s after", firstVersion, stored.ResourceVersion)
	}
	if first.RevisionHash != second.RevisionHash {
		t.Fatalf("the value must not mint a revision: hash %s before, %s after", first.RevisionHash, second.RevisionHash)
	}
	templateHash := stored.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]
	if templateHash == "" || templateHash != firstHash {
		t.Fatalf("the template hash must stand through the value change: %q before, %q after", firstHash, templateHash)
	}
	if want := v1beta1convert.TemplateHash(stored, stored.Spec.Runners); templateHash != want {
		t.Fatalf("the recorded template hash must be the hash of the stored templates: %q, want %q", templateHash, want)
	}

	tc.service.Spec.Engine.Annotations = map[string]string{"example.com/declared": "1"}
	third := renderThroughProjector(t, ctx, c, tc)
	if err := c.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil {
		t.Fatalf("read the replica after the declared annotation: %v", err)
	}
	if got := stored.Spec.Runners[0].Template.Annotations["example.com/declared"]; got != "1" {
		t.Fatalf("a declared component annotation must reach the runner template, got %q", got)
	}
	if third.RevisionHash == first.RevisionHash {
		t.Fatalf("a declared component annotation mints a revision; the hash stayed %s", third.RevisionHash)
	}
	if got := stored.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey]; got == firstHash {
		t.Fatalf("the template hash must move with the revision; it stayed %q", got)
	}
}
