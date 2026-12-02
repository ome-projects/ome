package replay

import (
	"maps"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestRuntimeEditWritesTheNamedRunnersOnce(t *testing.T) {
	for _, selection := range []string{"engine", "decoder, router", "router, engine, decoder"} {
		t.Run(selection, func(t *testing.T) {
			s, err := Parse([]byte(runtimeEditWithSelection("components: ["+selection+"]")), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			writes := 0
			_, err = Run(t.Context(), s, Options{ObserveRuntimeEdit: func(before, after map[v1beta1.ComponentType]corev1.Container) {
				writes++
				expected := maps.Clone(before)
				for _, name := range strings.Split(selection, ", ") {
					role := v1beta1.ComponentType(name)
					runner := expected[role]
					runner.Image = s.Timeline[1].Events[0].Args.Image
					expected[role] = runner
				}
				if !reflect.DeepEqual(expected, after) {
					t.Errorf("runtime runners after selecting %s = %v, want %v", selection, after, expected)
				}
			}})
			if err != nil || writes != 1 {
				t.Fatalf("got %d runtime writes and error %v, want one write", writes, err)
			}
		})
	}
}

func TestRuntimeEditRefusesAMissingComponent(t *testing.T) {
	s, err := Parse([]byte(runtimeEditWithSelection("components: [engine, encoder]")), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	before := maps.Clone(d.runtime.live)
	err = d.runTick(t.Context(), s.Timeline[1])
	if err == nil || !strings.Contains(err.Error(), `the runtime has no component "encoder"`) {
		t.Fatalf("expected a refusal naming the missing encoder, got %v", err)
	}
	if !reflect.DeepEqual(before, d.runtime.live) {
		t.Fatal("the refused write changed a runtime runner")
	}
}

func TestRecordedRuntimeEditsTheSelectedImagesTogether(t *testing.T) {
	text := runtimeEditWithSelection("components: [engine, decoder]")
	text = strings.Replace(text, "runtime: {", "runtime: {autoSync: false, ", 1)
	text = strings.Replace(text, ", image: registry.example.com/decoder:v1", "", 1)
	text = strings.Replace(text, "replica.targetBumped[runtime]", "runtime.drifted", 1)
	text = strings.Replace(text, "ctrl.resync", "runtime.synced[annotation]: {}", 1)
	s, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var writes int
	trace, err := Run(t.Context(), s, Options{ObserveRuntimeEdit: func(before, after map[v1beta1.ComponentType]corev1.Container) {
		writes++
		expected := maps.Clone(before)
		for _, role := range s.Timeline[1].Events[0].Args.Components {
			runner := expected[role]
			runner.Image = s.Timeline[1].Events[0].Args.Image
			expected[role] = runner
		}
		if !reflect.DeepEqual(expected, after) {
			t.Error("the runtime write must change the two selected images together")
		}
	}})
	if err != nil || writes != 1 {
		t.Fatalf("got %d runtime writes, want 1, error %v", writes, err)
	}
	wantLines(t, trace, "tick=2 pass skipped reason=RuntimeDrifted", "templates=[decoder engine]")
	wantNoLines(t, trace, "tick=2 ir patch")
}

func TestRuntimeEditRejectsAnAmbiguousSelection(t *testing.T) {
	for _, tc := range []struct{ selection, reason string }{
		{"component: router, components: [engine]", "either component or components"},
		{"components: []", "at least one runtime component"},
		{"components: null", "components needs a list"},
		{"components: [engine, engine]", `names "engine" twice`},
	} {
		t.Run(tc.selection, func(t *testing.T) {
			s, err := Parse([]byte(runtimeEditWithSelection(tc.selection)), Vocabulary{})
			if err == nil {
				_, err = Run(t.Context(), s, Options{})
			}
			if err == nil || !strings.Contains(err.Error(), tc.reason) {
				t.Fatalf("expected %q, got %v", tc.reason, err)
			}
		})
	}
}

func TestServiceNeedsAnImageForARoleAbsentFromItsRuntime(t *testing.T) {
	text := strings.Replace(runtimeWalk, "runtime: {image:", "runtime: {components: [engine], image:", 1)
	withoutImage := strings.Replace(text, ", image: registry.example.com/decoder:v1", "", 1)
	if _, err := Parse([]byte(withoutImage), Vocabulary{}); err == nil || !strings.Contains(err.Error(), "no decoder runner") {
		t.Fatalf("expected the decoder without an image to name its missing runtime runner, got %v", err)
	}
	removeImage := strings.Replace(text, "replica.targetBumped[runtime]: {image: registry.example.com/runtime:v2}",
		"spec.revision[new]: {component: decoder, image: null}", 1)
	s, err := Parse([]byte(removeImage), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(t.Context(), s, Options{}); err == nil || !strings.Contains(err.Error(), "no decoder runner") {
		t.Fatalf("expected the image removal to name the missing decoder runner, got %v", err)
	}
}

func TestRuntimeEditCanChangeAnUnusedRunner(t *testing.T) {
	for _, field := range []string{"args: [--version=2]", "env: [{name: VERSION, value: two}]"} {
		t.Run(field, func(t *testing.T) {
			text := runtimeEditWithSelection("components: [router]")
			text = strings.Replace(text, "image: registry.example.com/runtime:v2}", field+"}", 1)
			trace := runText(t, text)
			wantLines(t, trace, "pieces=[router] templates=[]")
			wantNoLines(t, trace, "ir patch", "run outcome=opened")
		})
	}
}
