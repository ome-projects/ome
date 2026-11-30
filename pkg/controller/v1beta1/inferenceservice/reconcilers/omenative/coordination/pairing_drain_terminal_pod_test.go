package coordination

import (
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A pod in a terminal phase takes no request. A status write that moves the
// phase alone leaves its Ready condition and its serving gate True, so both
// pairing gates read the phase: such a pod serves no protocol, and no pod of
// the other side counts it as a partner.
func TestServedProtocol_ATerminalPodServesNoProtocol(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("v2")
	for _, tc := range []struct {
		name   string
		phase  corev1.PodPhase
		serves bool
	}{
		{name: "a Running pod with Ready and the gate True serves its protocol", phase: corev1.PodRunning, serves: true},
		{name: "a Failed pod with Ready and the gate still True serves none", phase: corev1.PodFailed},
		{name: "a Succeeded pod with Ready and the gate still True serves none", phase: corev1.PodSucceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				pod := rotationPod(comp, 3, workloadtypes.RunnerDefault, 0, "v1", true)
				pod.Status.Phase = tc.phase
				proto, serves := servedProtocol(prefixFor(isvc, comp), comp, pod)
				if serves != tc.serves {
					t.Fatalf("%s pod: servedProtocol reports serving=%t, want %t", comp, serves, tc.serves)
				}
				if want := map[bool]string{true: "v1"}[tc.serves]; proto != want {
					t.Fatalf("%s pod: servedProtocol reports protocol %q, want %q", comp, proto, want)
				}
			}
		})
	}
}
