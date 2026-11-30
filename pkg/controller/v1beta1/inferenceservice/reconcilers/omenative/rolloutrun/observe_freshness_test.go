package rolloutrun

import (
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// withTemplateHash records which templates the service requested and which the replica observed.
func withTemplateHash(ir *v1beta1.InferenceReplica, specHash, statusHash string) *v1beta1.InferenceReplica {
	ir.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: specHash}
	ir.Status.ObservedTemplateHash = statusHash
	return ir
}

func TestNoRunReadsFreshnessOffTheTemplatesNotTheGeneration(t *testing.T) {
	rewritten := withTemplateHash(divergedIR(oldRev, newRev), "templates-2", "templates-2")
	desired := int32(4)
	rewritten.Spec.Replicas = &desired
	rewritten.Generation, rewritten.Status.ObservedGeneration = 4, 1
	isvc := isvcFixture(inlineBlueGreen())
	if out := pass(t, isvc, rewritten); !out.Opened || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("scaling from 2 to 4 with the same templates should open the run, got %+v active=%v",
			out, v1beta1.RolloutRunActive(isvc))
	}

	retemplated := withTemplateHash(divergedIR(oldRev, newRev), "templates-3", "templates-2")
	retemplated.Generation, retemplated.Status.ObservedGeneration = 3, 3
	isvc = isvcFixture(inlineBlueGreen())
	out := pass(t, isvc, retemplated)
	if out.RequeueAfter != shortRequeue || out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("expected the run to wait for the new templates, got %+v active=%v",
			out, v1beta1.RolloutRunActive(isvc))
	}
	if planReady(isvc) != nil {
		t.Fatalf("a pass waiting on a stale replica wrote RolloutPlanReady %+v", planReady(isvc))
	}
}
