package replay

import (
	"strings"
	"testing"
)

func TestSurgeKeepsItsSourceWhileTheEndpointWaits(t *testing.T) {
	const named = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	const delayed = "member.readyOnTarget: {component: decoder, index: 0, ordinal: 1, listedAfter: 10s}"
	walk := strings.Replace(pairingProbeWalk, named, delayed, 1)
	walk = strings.Replace(walk, "spec.pairingProtocol: {protocol: pair-v3}", "member.oldPodsGone: {component: decoder, index: 0}", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "waits for a listed replacement") {
		t.Fatalf("the source was the only listed decoder when it left: %v", err)
	}
}

func TestSurgeKeepsTheOnlyPartnerAfterPodReady(t *testing.T) {
	walk := strings.Replace(pairingProbeWalk, "spec.pairingProtocol: {protocol: pair-v3}", "member.oldPodsGone: {component: decoder, index: 0}", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "replica did not") {
		t.Fatalf("the decoder on version 1 was the only partner for the serving prefill: %v", err)
	}
}
