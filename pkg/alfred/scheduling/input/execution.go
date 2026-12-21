package input

import (
	"encoding/json"
	"fmt"
	"reflect"
	"time"

	corev1 "k8s.io/api/core/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"sigs.k8s.io/ome/pkg/alfred/scheduling"
)

// BuildExecutionRequest models the public migration-v1 placement contract,
// not an instruction to bind at the returned placements. The consumer excludes
// only from_node and adds weight-50 hostname preferences. Source Pods remain
// occupied until their complete replacement instance becomes ready.
func BuildExecutionRequest(s *Snapshot, source Source, profiles scheduling.Config, requestID string, hints []string, now time.Time, maxAge time.Duration) (scheduling.Request, error) {
	if len(hints) > 8 {
		return scheduling.Request{}, fmt.Errorf("too many migration hints")
	}
	seen := map[string]bool{}
	for _, hint := range hints {
		if len(validation.IsDNS1123Subdomain(hint)) != 0 || hint == source.FromNode || seen[hint] {
			return scheduling.Request{}, fmt.Errorf("invalid migration hints")
		}
		seen[hint] = true
	}
	r, err := BuildRequest(s, source, profiles, requestID, now, maxAge)
	if err != nil {
		return scheduling.Request{}, err
	}
	state, err := resolveSource(s, source, false)
	if err != nil {
		return scheduling.Request{}, err
	}
	if err := validateExecutionSource(s, source, state); err != nil {
		return scheduling.Request{}, err
	}
	r.ExcludedNodes = []string{source.FromNode}
	r.MigrationFromNode = source.FromNode
	for i := range r.ReplacementPods {
		if err := useRunnerNodeAffinity(&r.ReplacementPods[i], state); err != nil {
			return scheduling.Request{}, err
		}
		applyExecutionOverlay(&r.ReplacementPods[i], source.FromNode, hints)
	}
	return r, nil
}

// validateExecutionSource applies the source checks every move needs before a
// migration request names from_node: member Pods must match their stable runner
// template's node affinity, apart from the rules an earlier move added, and
// from_node's hostname label must equal its name.
func validateExecutionSource(s *Snapshot, source Source, state *sourceState) error {
	// A Pod that an earlier move created keeps that move's placement rules.
	// The consumer renders the stable revision, not that live PodSpec, so set
	// aside only rules of the exact shapes a move renders and the template
	// lacks; any other difference stops the move.
	for _, member := range state.members {
		matchedRunner := false
		for _, runner := range state.ir.Spec.Runners {
			if string(runner.Name) != member.pod.Labels[labelRunner] {
				continue
			}
			matchedRunner = true
			if !matchesRunnerNodeAffinity(executionNodeAffinity(member.pod.Spec), executionNodeAffinity(runner.Template.Spec)) {
				return fmt.Errorf("source node affinity differs from stable runner template")
			}
		}
		if !matchedRunner {
			return fmt.Errorf("source runner template is missing")
		}
	}
	matched := false
	for _, object := range s.Objects {
		var header metav1.TypeMeta
		if err := json.Unmarshal(object.Raw, &header); err != nil {
			return fmt.Errorf("invalid snapshot object")
		}
		if header.APIVersion != "v1" || header.Kind != "Node" {
			continue
		}
		var node corev1.Node
		if err := json.Unmarshal(object.Raw, &node); err != nil {
			return fmt.Errorf("invalid snapshot node")
		}
		if node.Name == source.FromNode {
			matched = node.Labels[corev1.LabelHostname] == source.FromNode
		}
	}
	if !matched {
		return fmt.Errorf("source hostname does not match migration exclusion")
	}
	return nil
}

// ExecutionSourcePods returns the source Instance's member Pods for a move
// whose replacement placement Alfred does not simulate, such as a TPU instance
// moving onto a new OME-provisioned slice. It applies the same capture,
// source-key and execution-source checks as BuildExecutionRequest, without
// selecting a scheduling profile.
func ExecutionSourcePods(s *Snapshot, source Source, now time.Time, maxAge time.Duration) ([]corev1.Pod, error) {
	if err := s.Validate(now, maxAge); err != nil {
		return nil, fmt.Errorf("source snapshot: %w", err)
	}
	if err := validateSourceKey(source); err != nil {
		return nil, err
	}
	state, err := resolveSource(s, source, true)
	if err != nil {
		return nil, err
	}
	if err := validateExecutionSource(s, source, state); err != nil {
		return nil, err
	}
	pods := make([]corev1.Pod, len(state.members))
	for i := range state.members {
		pods[i] = *state.members[i].pod.DeepCopy()
	}
	return pods, nil
}

func executionNodeAffinity(spec corev1.PodSpec) *corev1.NodeAffinity {
	if spec.Affinity == nil {
		return nil
	}
	return spec.Affinity.NodeAffinity
}

// useRunnerNodeAffinity gives a replacement its runner template's node
// affinity, as the consumer renders it, in place of the cloned source Pod's,
// which may hold an earlier move's rules. The consumer's surge keeps a
// source's recorded relocations, which it renders as one-node hostname
// exclusions alone, so those the template lacks stay. A move renders its
// exclusion as a hostname and node-name pair, which goes.
func useRunnerNodeAffinity(pod *corev1.Pod, state *sourceState) error {
	for _, runner := range state.ir.Spec.Runners {
		if string(runner.Name) != pod.Labels[labelRunner] {
			continue
		}
		template := executionNodeAffinity(runner.Template.Spec)
		recorded := recordedExclusions(executionNodeAffinity(pod.Spec), template)
		if template == nil && len(recorded) == 0 {
			if pod.Spec.Affinity != nil {
				pod.Spec.Affinity.NodeAffinity = nil
			}
			return nil
		}
		if pod.Spec.Affinity == nil {
			pod.Spec.Affinity = &corev1.Affinity{}
		}
		pod.Spec.Affinity.NodeAffinity = template.DeepCopy()
		if pod.Spec.Affinity.NodeAffinity == nil {
			pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
		}
		for _, exclusion := range recorded {
			addRequiredExclusion(pod.Spec.Affinity.NodeAffinity, exclusion)
		}
		return nil
	}
	return fmt.Errorf("replacement runner template is missing")
}

// recordedExclusions returns the source's one-node hostname exclusions that
// the template term in the same position lacks and that have no node-name
// twin in their term that the template lacks too, each once.
func recordedExclusions(live, template *corev1.NodeAffinity) []corev1.NodeSelectorRequirement {
	if live == nil || live.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		return nil
	}
	var templateTerms []corev1.NodeSelectorTerm
	if template != nil && template.RequiredDuringSchedulingIgnoredDuringExecution != nil {
		templateTerms = template.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	}
	var out []corev1.NodeSelectorRequirement
	for i, term := range live.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		var templateRequirements, templateFields []corev1.NodeSelectorRequirement
		if i < len(templateTerms) {
			templateRequirements = templateTerms[i].MatchExpressions
			templateFields = templateTerms[i].MatchFields
		}
		for _, requirement := range term.MatchExpressions {
			if !isMoveExclusion(requirement, corev1.LabelHostname) || containsRequirement(templateRequirements, requirement) || containsRequirement(out, requirement) {
				continue
			}
			// A twin the template holds is its own rule, not a move's.
			twin := corev1.NodeSelectorRequirement{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpNotIn, Values: requirement.Values}
			if !containsRequirement(term.MatchFields, twin) || containsRequirement(templateFields, twin) {
				out = append(out, requirement)
			}
		}
	}
	return out
}

// moveHintWeight is the weight of the hostname preference a move renders for
// its hinted nodes.
const moveHintWeight = 50

// matchesRunnerNodeAffinity reports whether a source Pod's node affinity is
// its runner template's, apart from the rules a move renders: in each required
// term, NotIn exclusions of one node by hostname or by node name, and a
// weight-50 preference for hostnames. Only such rules the template lacks are
// set aside, and the required terms must stay in the template's order.
func matchesRunnerNodeAffinity(live, template *corev1.NodeAffinity) bool {
	if reflect.DeepEqual(live, template) {
		return true
	}
	return apiequality.Semantic.DeepEqual(emptyAsNil(withoutMoveRules(live, template)), emptyAsNil(template))
}

func withoutMoveRules(live, template *corev1.NodeAffinity) *corev1.NodeAffinity {
	if live == nil {
		return nil
	}
	out := live.DeepCopy()
	var templateTerms []corev1.NodeSelectorTerm
	var templatePreferred []corev1.PreferredSchedulingTerm
	if template != nil {
		if template.RequiredDuringSchedulingIgnoredDuringExecution != nil {
			templateTerms = template.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
		}
		templatePreferred = template.PreferredDuringSchedulingIgnoredDuringExecution
	}
	if required := out.RequiredDuringSchedulingIgnoredDuringExecution; required != nil {
		switch {
		case len(templateTerms) == 0 && len(required.NodeSelectorTerms) == 1:
			// A move onto a template with no required terms renders one term
			// holding only its exclusions. A term that was empty already is
			// not one: it matches no nodes.
			live := required.NodeSelectorTerms[0]
			term := withoutMoveExclusions(live, corev1.NodeSelectorTerm{})
			if !emptyTerm(live) && emptyTerm(term) {
				out.RequiredDuringSchedulingIgnoredDuringExecution = nil
			}
		case len(templateTerms) == len(required.NodeSelectorTerms):
			for i := range required.NodeSelectorTerms {
				// The consumer adds nothing to an empty term, so any rule
				// there is a difference no move renders.
				if !emptyTerm(templateTerms[i]) {
					required.NodeSelectorTerms[i] = withoutMoveExclusions(required.NodeSelectorTerms[i], templateTerms[i])
				}
			}
		}
	}
	preferred := out.PreferredDuringSchedulingIgnoredDuringExecution[:0]
	for _, term := range out.PreferredDuringSchedulingIgnoredDuringExecution {
		if !isMoveHint(term) || containsPreferred(templatePreferred, term) {
			preferred = append(preferred, term)
		}
	}
	out.PreferredDuringSchedulingIgnoredDuringExecution = preferred
	return out
}

func withoutMoveExclusions(term, template corev1.NodeSelectorTerm) corev1.NodeSelectorTerm {
	keep := func(requirements, templateRequirements []corev1.NodeSelectorRequirement, key string) []corev1.NodeSelectorRequirement {
		var out []corev1.NodeSelectorRequirement
		for _, requirement := range requirements {
			if isMoveExclusion(requirement, key) && !containsRequirement(templateRequirements, requirement) {
				continue
			}
			out = append(out, requirement)
		}
		return out
	}
	return corev1.NodeSelectorTerm{
		MatchExpressions: keep(term.MatchExpressions, template.MatchExpressions, corev1.LabelHostname),
		MatchFields:      keep(term.MatchFields, template.MatchFields, metav1.ObjectNameField),
	}
}

func emptyTerm(term corev1.NodeSelectorTerm) bool {
	return len(term.MatchExpressions) == 0 && len(term.MatchFields) == 0
}

func isMoveExclusion(requirement corev1.NodeSelectorRequirement, key string) bool {
	return requirement.Key == key && requirement.Operator == corev1.NodeSelectorOpNotIn &&
		len(requirement.Values) == 1 && requirement.Values[0] != ""
}

func isMoveHint(term corev1.PreferredSchedulingTerm) bool {
	preference := term.Preference
	return term.Weight == moveHintWeight && len(preference.MatchFields) == 0 && len(preference.MatchExpressions) == 1 &&
		preference.MatchExpressions[0].Key == corev1.LabelHostname &&
		preference.MatchExpressions[0].Operator == corev1.NodeSelectorOpIn && len(preference.MatchExpressions[0].Values) != 0
}

func containsRequirement(requirements []corev1.NodeSelectorRequirement, want corev1.NodeSelectorRequirement) bool {
	for _, requirement := range requirements {
		if apiequality.Semantic.DeepEqual(requirement, want) {
			return true
		}
	}
	return false
}

func containsPreferred(terms []corev1.PreferredSchedulingTerm, want corev1.PreferredSchedulingTerm) bool {
	for _, term := range terms {
		if apiequality.Semantic.DeepEqual(term, want) {
			return true
		}
	}
	return false
}

func emptyAsNil(na *corev1.NodeAffinity) *corev1.NodeAffinity {
	if na == nil || (na.RequiredDuringSchedulingIgnoredDuringExecution == nil && len(na.PreferredDuringSchedulingIgnoredDuringExecution) == 0) {
		return nil
	}
	return na
}

// The public API's hostname overlay is reproduced here at the wire boundary;
// Alfred does not import the owning controller's renderer or execute it.
func applyExecutionOverlay(pod *corev1.Pod, from string, hints []string) {
	if pod.Spec.Affinity == nil {
		pod.Spec.Affinity = &corev1.Affinity{}
	}
	if pod.Spec.Affinity.NodeAffinity == nil {
		pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{}
	}
	na := pod.Spec.Affinity.NodeAffinity
	addRequiredExclusion(na, corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{from}})
	if len(hints) == 0 {
		return
	}
	preference := corev1.PreferredSchedulingTerm{Weight: moveHintWeight, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: append([]string(nil), hints...)}}}}
	for _, existing := range na.PreferredDuringSchedulingIgnoredDuringExecution {
		if reflect.DeepEqual(existing, preference) {
			return
		}
	}
	na.PreferredDuringSchedulingIgnoredDuringExecution = append(na.PreferredDuringSchedulingIgnoredDuringExecution, preference)
}

// addRequiredExclusion adds exclude to every required term that matches
// nodes, once, as the consumer does; an empty term matches no nodes, and the
// exclusion would open it.
func addRequiredExclusion(na *corev1.NodeAffinity, exclude corev1.NodeSelectorRequirement) {
	if na.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		na.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{exclude}}}}
		return
	}
	for i := range na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		term := &na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		if !emptyTerm(*term) && !containsRequirement(term.MatchExpressions, exclude) {
			term.MatchExpressions = append(term.MatchExpressions, exclude)
		}
	}
}
