package ops

import (
	"context"
	"fmt"
	"math"
	"strconv"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/validate/content"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A member with explicit node or hostname choices must keep somewhere to run.
// An unrestricted member leaves its node choice to the scheduler.
func (t podTemplate) memberNodeChoices(ctx context.Context, reader client.Reader, hasWorker bool, avoidHosts sets.Set[string]) ([]sets.Set[string], error) {
	specs := []*corev1.PodSpec{t.podSpec}
	if hasWorker && t.workerPodSpec != nil {
		specs = append(specs, t.workerPodSpec)
	}
	var choices []sets.Set[string]
	for _, spec := range specs {
		allowed, err := allowedMoveNodes(ctx, reader, spec, avoidHosts)
		if err != nil {
			return nil, err
		}
		if allowed != nil {
			choices = append(choices, allowed)
		}
	}
	return choices, nil
}

func allowedMoveNodes(ctx context.Context, reader client.Reader, spec *corev1.PodSpec, avoidHosts sets.Set[string]) (sets.Set[string], error) {
	if spec == nil {
		return nil, nil
	}
	if spec.NodeName != "" {
		return sets.New(spec.NodeName), nil
	}
	names, hosts := explicitNodeChoices(spec, avoidHosts)
	if len(names)+len(hosts) == 0 {
		return nil, nil
	}
	if len(names) == 1 && len(hosts) == 0 {
		return names, nil
	}
	nodes, err := readNamedNodes(ctx, reader, names, hosts)
	if err != nil {
		return nil, err
	}
	// A missing named node can return. Its name remains a possible choice.
	allowed := names.Clone()
	seenHosts := sets.New[string]()
	required := nodeaffinity.GetRequiredNodeAffinity(&corev1.Pod{Spec: *spec})
	for i := range nodes {
		node := &nodes[i]
		allowed.Delete(node.Name)
		seenHosts.Insert(node.Labels[corev1.LabelHostname])
		// The scheduler can match another term when one has an invalid numeric bound.
		matches, _ := required.Match(node)
		if matches && !avoidHosts.Has(node.Labels[corev1.LabelHostname]) {
			allowed.Insert(node.Name)
		}
	}
	// A permitted hostname that has yet to appear may belong to another node.
	if !seenHosts.IsSuperset(hosts) {
		return nil, nil
	}
	return allowed, nil
}

// explicitNodeChoices collects named places when every possible term restricts the pod to nodes or hostnames.
func explicitNodeChoices(spec *corev1.PodSpec, avoidHosts sets.Set[string]) (names, hosts sets.Set[string]) {
	required := requiredNodeSelector(spec.Affinity)
	if required == nil {
		hostname := spec.NodeSelector[corev1.LabelHostname]
		if hostname != "" && !avoidHosts.Has(hostname) {
			return nil, sets.New(hostname)
		}
		return nil, nil
	}
	choices := namedNodeChoices{names: sets.New[string](), hostnames: sets.New[string]()}
	for _, term := range required.NodeSelectorTerms {
		if !choices.addLimitedTerm(term, spec.NodeSelector, avoidHosts) {
			return nil, nil
		}
	}
	return choices.names, choices.hostnames
}

// requiredNodeSelector returns the pod's required node affinity when the template specifies it.
func requiredNodeSelector(affinity *corev1.Affinity) *corev1.NodeSelector {
	if affinity == nil || affinity.NodeAffinity == nil {
		return nil
	}
	return affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution
}

type namedNodeChoices struct {
	names, hostnames sets.Set[string]
}

// addLimitedTerm collects the names or hostnames a possible term permits.
// An impossible term adds nothing. A term with unrestricted placement returns false.
func (choices *namedNodeChoices) addLimitedTerm(term corev1.NodeSelectorTerm, nodeLabels map[string]string, avoidHosts sets.Set[string]) bool {
	if len(term.MatchExpressions)+len(term.MatchFields) == 0 {
		return true
	}
	names := valuesRequiredBy(term.MatchFields, metav1.ObjectNameField)
	if !termAllowsNodeName(term, names) {
		return true
	}
	hostnames, possible := termHostnames(term.MatchExpressions, nodeLabels, avoidHosts)
	switch {
	case !possible:
		return true
	case len(names) != 0:
		choices.names.Insert(names...)
	case hostnames != nil:
		choices.hostnames.Insert(sets.List(hostnames)...)
	default:
		return false
	}
	return true
}

func termAllowsNodeName(term corev1.NodeSelectorTerm, names []string) bool {
	if len(names) != 1 || len(term.MatchFields) < 2 {
		return true
	}
	selector, err := nodeaffinity.NewNodeSelector(&corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchFields: term.MatchFields}}})
	return err != nil || selector.Match(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: names[0]}})
}

// A node can return only if each label can satisfy all of its requirements at once.
func termHostnames(rules []corev1.NodeSelectorRequirement, nodeLabels map[string]string, avoidHosts sets.Set[string]) (sets.Set[string], bool) {
	byKey := make(map[string][]corev1.NodeSelectorRequirement)
	for _, rule := range rules {
		byKey[rule.Key] = append(byKey[rule.Key], rule)
	}
	hostRules := byKey[corev1.LabelHostname]
	delete(byKey, corev1.LabelHostname)
	for key, requirements := range byKey {
		values := allowedLabelValues(key, requirements, nodeLabels, nil)
		if values != nil && len(values) == 0 {
			return nil, false
		}
	}
	hosts := allowedLabelValues(corev1.LabelHostname, hostRules, nodeLabels, avoidHosts)
	return hosts, hosts == nil || len(hosts) != 0
}

// Nil leaves the value open. An empty set rules out this placement.
func allowedLabelValues(key string, rules []corev1.NodeSelectorRequirement, nodeLabels map[string]string, excluded sets.Set[string]) sets.Set[string] {
	candidates := valuesRequiredBy(rules, key)
	if value, known := nodeLabels[key]; known {
		candidates = []string{value}
	}
	if len(rules) == 0 {
		if candidates == nil {
			return nil
		}
		return sets.New(candidates...).Difference(excluded)
	}
	term := corev1.NodeSelectorTerm{MatchExpressions: rules}
	selector, err := nodeaffinity.NewNodeSelector(&corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}})
	if err != nil {
		// No node can match a label rule the scheduler cannot read.
		return sets.New[string]()
	}
	if candidates == nil {
		if selector.Match(&corev1.Node{}) || unlistedLabelAllowed(rules, excluded) {
			return nil
		}
		return sets.New[string]()
	}
	values := sets.New(candidates...).Difference(excluded)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{}}}
	for value := range values {
		node.Labels[key] = value
		if !selector.Match(node) {
			values.Delete(value)
		}
	}
	return values
}

// Without a fixed value or an In rule, a present label may take any value within its numeric bounds.
func unlistedLabelAllowed(rules []corev1.NodeSelectorRequirement, excluded sets.Set[string]) bool {
	var lower uint64
	upper := uint64(math.MaxInt64) + 1
	forbidden := excluded.Clone()
	for _, rule := range rules {
		switch rule.Operator {
		case corev1.NodeSelectorOpDoesNotExist:
			return false
		case corev1.NodeSelectorOpNotIn:
			forbidden.Insert(rule.Values...)
		case corev1.NodeSelectorOpGt, corev1.NodeSelectorOpLt:
			// The Kubernetes selector has already checked that the bound is a valid integer label.
			n, _ := strconv.ParseUint(rule.Values[0], 10, 64)
			if rule.Operator == corev1.NodeSelectorOpGt {
				lower = max(lower, n+1)
			} else {
				upper = min(upper, n)
			}
		}
	}
	return hasAllowedNumber(lower, upper, forbidden)
}

func hasAllowedNumber(lower, upper uint64, forbidden sets.Set[string]) bool {
	for n := lower; n < upper; n++ {
		// Kubernetes compares numbers by value and checks NotIn against their exact label text.
		for digits := strconv.FormatUint(n, 10); len(digits) <= content.LabelValueMaxLength; digits = "0" + digits {
			if !forbidden.Has(digits) {
				return true
			}
		}
	}
	return false
}

func valuesRequiredBy(requirements []corev1.NodeSelectorRequirement, key string) []string {
	for _, r := range requirements {
		if r.Key == key && r.Operator == corev1.NodeSelectorOpIn {
			return r.Values
		}
	}
	return nil
}

// The Node objects supply the Kubernetes names associated with the template's hostname labels.
func readNamedNodes(ctx context.Context, reader client.Reader, names, hosts sets.Set[string]) ([]corev1.Node, error) {
	nodes := &corev1.NodeList{}
	if len(hosts) != 0 {
		req, err := labels.NewRequirement(corev1.LabelHostname, selection.In, sets.List(hosts))
		if err != nil {
			// Leave an invalid hostname to pod admission.
			return nil, nil
		}
		if err := reader.List(ctx, nodes, client.MatchingLabelsSelector{Selector: labels.NewSelector().Add(*req)}); err != nil {
			return nil, fmt.Errorf("list nodes with the required hostnames: %w", err)
		}
	}
	for _, name := range sets.List(names) {
		var node corev1.Node
		err := reader.Get(ctx, client.ObjectKey{Name: name}, &node)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("read required node %s: %w", name, err)
		}
		nodes.Items = append(nodes.Items, node)
	}
	return nodes.Items, nil
}
