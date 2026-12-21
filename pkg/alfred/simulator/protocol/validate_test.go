package protocol

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

// TestMigrationExclusionSkipsEmptyTerms checks that the worker, like the
// engine, needs no exclusion of the source node in a required term that
// matches no nodes.
func TestMigrationExclusionSkipsEmptyTerms(t *testing.T) {
	exclude := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"source"}}
	pod := func(terms ...corev1.NodeSelectorTerm) *corev1.Pod {
		return &corev1.Pod{Spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms}}}}}
	}
	if !hasMigrationExclusion(pod(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{exclude}}, corev1.NodeSelectorTerm{}), "source") {
		t.Fatal("an empty term must not need the exclusion")
	}
	if hasMigrationExclusion(pod(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{exclude}}, corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpExists}}}), "source") {
		t.Fatal("a term that matches nodes still needs the exclusion")
	}
}
