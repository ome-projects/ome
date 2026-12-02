package ops

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A failed surge replacement is removed only beside a source that still
// serves on the revision the row runs. A source in a terminal phase serves
// nothing, whatever conditions it still carries, so the cleanup leaves the
// replacement where it is: a source that is gone needs an operator, not
// another removal.
func TestSourceServesOn_ATerminalSourceDoesNotServe(t *testing.T) {
	const revision = "llama-70b-engine-v1hash"
	for _, tc := range []struct {
		name  string
		phase corev1.PodPhase
		want  bool
	}{
		{name: "a Running source with Ready and the gate True serves", phase: corev1.PodRunning, want: true},
		{name: "a Failed source with Ready and the gate still True does not", phase: corev1.PodFailed},
		{name: "a Succeeded source with Ready and the gate still True does not", phase: corev1.PodSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := rotationRunnerPod("llama-70b-engine-0-default-0")
			source.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName(revision).Hash()}
			source.Status.Phase = tc.phase
			deps := workload.Deps{Client: fake.NewClientBuilder().WithObjects(source).Build()}
			serves, err := sourceServesOn(context.Background(), deps, []*corev1.Pod{source}, revision)
			if err != nil {
				t.Fatalf("sourceServesOn: %v", err)
			}
			if serves != tc.want {
				t.Fatalf("sourceServesOn = %t, want %t", serves, tc.want)
			}
		})
	}
}
