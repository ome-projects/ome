package replay

import (
	"reflect"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestProtocolChangeWithEncoderAnnotations(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	before := readProtocolObjects(t, d)
	err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v2, annotations: {encoder: {stage: next}}}")
	if err == nil || !strings.Contains(err.Error(), "encoder") {
		t.Fatalf("changing the token while patching an encoder returned %v", err)
	}
	if !reflect.DeepEqual(before, readProtocolObjects(t, d)) {
		t.Fatal("the refused event wrote a replica, pod or revision")
	}

	t.Run("keep then clear", func(t *testing.T) {
		d := mustDriver(t, protocolReplica)
		before := readProtocolObjects(t, d)
		const keep = "spec.pairingProtocol: {protocol: pair-v1, annotations: {encoder: {stage: next}}}"
		require.NoError(t, applyProtocolEvent(t, d, keep))
		require.Equal(t, before, readProtocolObjects(t, d))
		clear := strings.Replace(keep, "pair-v1", "null", 1)
		require.NoError(t, applyProtocolEvent(t, d, clear))
		after := readProtocolObjects(t, d)
		require.Nil(t, after.replica.Spec.PairingProtocol)
		require.Equal(t, before.replica.Generation+1, after.replica.Generation)
		require.Equal(t, before.replica.Spec.Runners, after.replica.Spec.Runners)
	})
}

func TestProtocolEditCanChangeOnlyTheRouterAnnotations(t *testing.T) {
	walk := strings.Replace(minimalScenario, "    replicas:", "    component: router\n    replicas:", 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v2, annotations: {router: {stage: next}}}")
	if err != nil {
		t.Fatal(err)
	}
	after := readProtocolObjects(t, d)
	runner := after.replica.Spec.Runners[0].Template
	if after.replica.Spec.PairingProtocol != nil || runner.Annotations["stage"] != "next" || after.replica.Generation != before.replica.Generation+1 {
		t.Fatalf("router has protocol %v, annotations %v and generation %d", after.replica.Spec.PairingProtocol, runner.Annotations, after.replica.Generation)
	}
}
