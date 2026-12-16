package input

import (
	"bytes"
	"encoding/json"
	"slices"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// migrationPlacementAnnotation names, on a pod a migration created, the
// placement of the request that shaped its node affinity.
const migrationPlacementAnnotation = "ome.io/migration-placement"

// migrationHintWeight is the consumer's weight on its hint preference.
const migrationHintWeight int32 = 50

// migrationPlacement is the value of migrationPlacementAnnotation: the
// placement fields of the request, under the request's names.
type migrationPlacement struct {
	FromNode        string                    `json:"from_node,omitempty"`
	HintTargetNodes []string                  `json:"hint_target_nodes,omitempty"`
	RequiredTarget  *migrationPlacementTarget `json:"required_target,omitempty"`
}

type migrationPlacementTarget struct {
	TopologyKey string   `json:"topology_key"`
	Values      []string `json:"values"`
}

// sourceAffinityAccepted reports whether a member pod's node affinity is its
// runner template's, or the template's with the placement of the migration
// that created the pod, as its annotation names it.
func sourceAffinityAccepted(pod *corev1.Pod, template corev1.PodSpec) bool {
	got := executionNodeAffinity(pod.Spec)
	raw, moved := pod.Annotations[migrationPlacementAnnotation]
	if !moved {
		return equality.Semantic.DeepEqual(got, executionNodeAffinity(template))
	}
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	var placement migrationPlacement
	if err := decoder.Decode(&placement); err != nil {
		return false
	}
	return equality.Semantic.DeepEqual(got, executionNodeAffinity(template)) ||
		equality.Semantic.DeepEqual(got, migrationPlacementAffinity(template.Affinity, placement).NodeAffinity)
}

// templateNodeAffinity gives a replacement cloned from a source pod its
// runner template's node affinity: the consumer renders a replacement from
// the template, not with the placement of a migration that created the pod.
func templateNodeAffinity(pod *corev1.Pod, state *sourceState) {
	for _, runner := range state.ir.Spec.Runners {
		if string(runner.Name) != pod.Labels[labelRunner] {
			continue
		}
		na := executionNodeAffinity(runner.Template.Spec).DeepCopy()
		if pod.Spec.Affinity == nil {
			pod.Spec.Affinity = &corev1.Affinity{}
		}
		pod.Spec.Affinity.NodeAffinity = na
		delete(pod.Annotations, migrationPlacementAnnotation)
	}
}

// migrationPlacementAffinity mirrors the consumer's overlay: template, left
// unchanged, with a move's placement in its node affinity. Required rules
// keep the pod off FromNode and in the required target, joined to every
// non-empty required term; a preferred term nudges it toward the hints. A
// rule already implied is not added again.
func migrationPlacementAffinity(template *corev1.Affinity, placement migrationPlacement) *corev1.Affinity {
	affinity := template.DeepCopy()
	if affinity == nil {
		affinity = &corev1.Affinity{}
	}
	if affinity.NodeAffinity == nil {
		affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	na := affinity.NodeAffinity
	if placement.FromNode != "" {
		for _, key := range []string{corev1.LabelHostname, metav1.ObjectNameField} {
			exclusion := corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpNotIn, Values: []string{placement.FromNode}}
			addRequiredNodeRule(na, exclusion, key == metav1.ObjectNameField)
		}
	}
	if t := placement.RequiredTarget; t != nil {
		target := corev1.NodeSelectorRequirement{Key: t.TopologyKey, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(t.Values)}
		addRequiredNodeRule(na, target, false)
	}
	if len(placement.HintTargetNodes) > 0 && !hasHintPreference(na.PreferredDuringSchedulingIgnoredDuringExecution, placement.HintTargetNodes) {
		na.PreferredDuringSchedulingIgnoredDuringExecution = append(na.PreferredDuringSchedulingIgnoredDuringExecution, corev1.PreferredSchedulingTerm{
			Weight: migrationHintWeight,
			Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
				Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(placement.HintTargetNodes),
			}}},
		})
	}
	return affinity
}

func addRequiredNodeRule(na *corev1.NodeAffinity, req corev1.NodeSelectorRequirement, matchField bool) {
	if na.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		term := corev1.NodeSelectorTerm{}
		addNodeRule(&term, req, matchField)
		na.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}}
		return
	}
	for i := range na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		term := &na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		// An empty term matches no node; a requirement would open it.
		if len(term.MatchFields) != 0 || len(term.MatchExpressions) != 0 {
			addNodeRule(term, req, matchField)
		}
	}
}

func addNodeRule(term *corev1.NodeSelectorTerm, req corev1.NodeSelectorRequirement, matchField bool) {
	requirements := &term.MatchExpressions
	if matchField {
		requirements = &term.MatchFields
	}
	for _, existing := range *requirements {
		if requirementImplies(existing, req) {
			return
		}
	}
	*requirements = append(*requirements, req)
}

// requirementImplies reports whether existing already admits only nodes req
// admits.
func requirementImplies(existing, req corev1.NodeSelectorRequirement) bool {
	if existing.Key != req.Key || existing.Operator != req.Operator {
		return false
	}
	if req.Operator == corev1.NodeSelectorOpIn {
		return containsAll(req.Values, existing.Values)
	}
	return containsAll(existing.Values, req.Values)
}

func containsAll(set, subset []string) bool {
	for _, v := range subset {
		if !slices.Contains(set, v) {
			return false
		}
	}
	return true
}

// hasHintPreference reports whether a preferred term already names exactly
// the hints, in any order.
func hasHintPreference(existing []corev1.PreferredSchedulingTerm, hints []string) bool {
	for _, term := range existing {
		for _, expr := range term.Preference.MatchExpressions {
			if expr.Key == corev1.LabelHostname && expr.Operator == corev1.NodeSelectorOpIn && len(expr.Values) == len(hints) && containsAll(expr.Values, hints) {
				return true
			}
		}
	}
	return false
}
