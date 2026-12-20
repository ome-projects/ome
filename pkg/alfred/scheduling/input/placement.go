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
// that created the pod, as its annotation names it. The consumer renders the
// stable revision rather than the live PodSpec.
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

func (s *sourceState) runnerTemplate(p *corev1.Pod) *corev1.PodSpec {
	for i := range s.ir.Spec.Runners {
		runner := &s.ir.Spec.Runners[i]
		if string(runner.Name) == p.Labels[labelRunner] {
			return &runner.Template.Spec
		}
	}
	return nil
}

// restoreTemplatePlacement restores a cloned replacement pod's node affinity
// from its runner template and clears any prior migration-placement annotation:
// the consumer renders a replacement from the template, not from an earlier
// migration's placement.
func restoreTemplatePlacement(p *corev1.Pod, s *sourceState) {
	template := s.runnerTemplate(p)
	if template == nil {
		return
	}
	if p.Spec.Affinity == nil {
		p.Spec.Affinity = &corev1.Affinity{}
	}
	p.Spec.Affinity.NodeAffinity = executionNodeAffinity(*template).DeepCopy()
	delete(p.Annotations, migrationPlacementAnnotation)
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
	addRequiredRules(na, placement)
	if hints := placement.HintTargetNodes; len(hints) > 0 {
		preferred := &na.PreferredDuringSchedulingIgnoredDuringExecution
		if !hasHintPreference(*preferred, hints) {
			*preferred = append(*preferred, corev1.PreferredSchedulingTerm{
				Weight: migrationHintWeight,
				Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(hints),
				}}},
			})
		}
	}
	return affinity
}

func addRequiredRules(na *corev1.NodeAffinity, p migrationPlacement) {
	if p.FromNode == "" && p.RequiredTarget == nil {
		return
	}
	required := na.RequiredDuringSchedulingIgnoredDuringExecution
	if required == nil {
		var term corev1.NodeSelectorTerm
		addPlacementRules(&term, p)
		na.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{term},
		}
		return
	}
	for i := range required.NodeSelectorTerms {
		term := &required.NodeSelectorTerms[i]
		// An empty term matches no node; a requirement would open it.
		if len(term.MatchFields) != 0 || len(term.MatchExpressions) != 0 {
			addPlacementRules(term, p)
		}
	}
}

func addPlacementRules(term *corev1.NodeSelectorTerm, p migrationPlacement) {
	if p.FromNode != "" {
		exclude := func(key string) corev1.NodeSelectorRequirement {
			return corev1.NodeSelectorRequirement{
				Key: key, Operator: corev1.NodeSelectorOpNotIn, Values: []string{p.FromNode},
			}
		}
		addNodeRule(&term.MatchExpressions, exclude(corev1.LabelHostname))
		addNodeRule(&term.MatchFields, exclude(metav1.ObjectNameField))
	}
	if t := p.RequiredTarget; t != nil {
		addNodeRule(&term.MatchExpressions, corev1.NodeSelectorRequirement{
			Key: t.TopologyKey, Operator: corev1.NodeSelectorOpIn, Values: slices.Clone(t.Values),
		})
	}
}

func addNodeRule(requirements *[]corev1.NodeSelectorRequirement, req corev1.NodeSelectorRequirement) {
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
			if expr.Key != corev1.LabelHostname || expr.Operator != corev1.NodeSelectorOpIn {
				continue
			}
			if len(expr.Values) == len(hints) && containsAll(expr.Values, hints) {
				return true
			}
		}
	}
	return false
}
