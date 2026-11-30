package replay

import (
	"strings"
	"testing"
)

func TestHealthyProbeCannotSpendARetry(t *testing.T) {
	const ready = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	for _, reason := range []string{"", ", reason: CreateContainerError"} {
		t.Run("failure"+reason, func(t *testing.T) {
			failed := "member.surgeFailed: {component: decoder, index: 0" + reason + "}"
			_, err := runWalk(t, strings.Replace(pairingProbeWalk, ready, failed, 1), nil)
			if err == nil || !strings.Contains(err.Error(), "replica to report a failure") {
				t.Fatalf("the decoder is running and its attempt has time left, got %v", err)
			}
		})
	}
}
