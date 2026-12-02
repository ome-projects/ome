package ops

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	scheduling "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podgroup"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Only the first rebuild after a complete placement inherits it. A retry can use any domain.
func (s *podSetCreate) requirePreviousDomain(ctx context.Context, pods []*corev1.Pod) error {
	domain := podgroup.ReadRunningDomain(s.input.Gangs.For(s.inst.Index).RunningDomain)
	key := s.renderPlan.TopologyKeyForInstance(s.inst.Index)
	missingMembers := s.size < int(s.inst.TotalPods())
	joiningThisBuild := missingMembers && domain.Build == s.inst.Incarnation
	if key == "" || key != domain.Key || domain.Members != s.inst.TotalPods() || (domain.Build != s.inst.Incarnation-1 && !joiningThisBuild) {
		return nil
	}
	if len(validation.IsValidLabelValue(domain.Value)) > 0 || len(validation.IsQualifiedName(key)) > 0 {
		return nil
	}
	var nodes *corev1.NodeList
	if !missingMembers {
		nodes = &corev1.NodeList{}
		if err := s.deps.Client.List(ctx, nodes, client.MatchingLabels{key: domain.Value}, client.UnsafeDisableDeepCopy); err != nil {
			return fmt.Errorf("read nodes in domain %s=%s: %w", key, domain.Value, err)
		}
	}
	for _, spec := range []*corev1.PodSpec{s.tmpl.podSpec, s.tmpl.workerPodSpec} {
		if spec != nil && !canReturnToDomain(ctx, spec, key, nodes) {
			return nil
		}
	}
	for _, pod := range pods {
		if !canReturnToDomain(ctx, &pod.Spec, key, nodes) {
			return nil
		}
	}
	rule := corev1.NodeSelectorRequirement{Key: key, Operator: corev1.NodeSelectorOpIn, Values: []string{domain.Value}}
	grace := s.tmpl.returnToDomain.String()
	for _, pod := range pods {
		applyRequiredNodeRule(pod, rule, false)
		pod.Annotations[query.AnnotationRebuildDomainGrace] = grace
	}
	return nil
}

// A missing member joins the placement its peers accepted, even if an
// operator edits the wait between two pod creations.
func (r *recreateRoll) domainWaitForMissingMembers(revision query.RevisionID) time.Duration {
	if r.rebuilt.TotalPods() <= 1 || leavesNode(r.rebuilt, revision) {
		return 0
	}
	if len(r.newPods) == 0 {
		return r.input.GangDomainFullGrace
	}
	var wait time.Duration
	for _, pod := range r.newPods {
		accepted, err := time.ParseDuration(pod.Annotations[query.AnnotationRebuildDomainGrace])
		if err != nil || accepted <= 0 {
			return 0
		}
		if wait == 0 || accepted < wait {
			wait = accepted
		}
	}
	return wait
}

func leavesNode(inst workload.InstancePlan, revision query.RevisionID) bool {
	return inst.MigrationOverlay != nil || slices.ContainsFunc(inst.ExcludedNodes, func(e workload.NodeExclusion) bool {
		return exclusionBindsRevision(e, revision)
	})
}

// An explicit domain rule governs the gang. A new set needs an eligible node.
// While filling an existing set, its peers already require the recorded domain.
func canReturnToDomain(ctx context.Context, spec *corev1.PodSpec, key string, nodes *corev1.NodeList) bool {
	if _, selected := spec.NodeSelector[key]; selected {
		return false
	}
	if selector := requiredNodeSelector(spec.Affinity); selector != nil {
		for _, term := range selector.NodeSelectorTerms {
			if slices.ContainsFunc(term.MatchExpressions, func(rule corev1.NodeSelectorRequirement) bool { return rule.Key == key }) {
				return false
			}
		}
	}
	if nodes == nil {
		return true
	}
	required := nodeaffinity.GetRequiredNodeAffinity(&corev1.Pod{Spec: *spec})
	for i := range nodes.Items {
		node := &nodes.Items[i]
		matches, _ := required.Match(node)
		if !matches || (spec.NodeName != "" && spec.NodeName != node.Name) {
			continue
		}
		_, blocked := scheduling.FindMatchingUntoleratedTaint(klog.FromContext(ctx), node.Spec.Taints, spec.Tolerations, func(t *corev1.Taint) bool {
			return t.Effect == corev1.TaintEffectNoSchedule || t.Effect == corev1.TaintEffectNoExecute
		}, false)
		if !blocked {
			return true
		}
	}
	return false
}
