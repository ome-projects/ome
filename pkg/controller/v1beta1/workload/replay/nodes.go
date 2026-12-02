package replay

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	scheduling "k8s.io/component-helpers/scheduling/corev1"
	"k8s.io/klog/v2"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Each node in the starting cluster has a distinct name and valid taints.
func (d *driver) seedNodes(ctx context.Context, specs []NodeSpec) error {
	if len(specs) == 0 {
		return nil
	}
	seen := map[string]bool{}
	for i, spec := range specs {
		if spec.Name == "" {
			return fmt.Errorf("replay: initial.nodes[%d] has no name", i)
		}
		if seen[spec.Name] {
			return fmt.Errorf("replay: initial.nodes names node %s twice", spec.Name)
		}
		seen[spec.Name] = true
		for j, taint := range spec.Taints {
			if taint.Key == "" {
				return fmt.Errorf("replay: initial.nodes[%s].taints[%d] has no key", spec.Name, j)
			}
			switch taint.Effect {
			case corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute, corev1.TaintEffectPreferNoSchedule:
			default:
				return fmt.Errorf("replay: initial.nodes[%s].taints[%d] has invalid effect %q", spec.Name, j, taint.Effect)
			}
		}
	}
	for _, spec := range specs {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Labels: maps.Clone(spec.Labels)}, Spec: corev1.NodeSpec{Taints: slices.Clone(spec.Taints)}}
		if err := d.staging(func() error { return d.cli.Create(ctx, node) }); err != nil {
			return fmt.Errorf("replay: seed node %s: %w", spec.Name, err)
		}
	}
	d.nodesSeeded = true
	return nil
}

// The scheduler can refuse a new pod once admission lets it seek a node.
func (d *driver) markUnschedulable(ctx context.Context, obj client.Object) (string, error) {
	pod, isPod := obj.(*corev1.Pod)
	if !isPod || d.quiet || !d.nodesSeeded || pod.Spec.NodeName != "" || len(pod.Spec.SchedulingGates) > 0 || findCondition(pod, corev1.PodScheduled) != nil {
		return "", nil
	}
	problem, err := d.nodePlacementProblem(ctx, pod, "")
	if err != nil || problem == "" {
		return "", err
	}
	pod.Status.Phase = corev1.PodPending
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:               corev1.PodScheduled,
		Status:             corev1.ConditionFalse,
		Reason:             corev1.PodReasonUnschedulable,
		Message:            problem,
		LastTransitionTime: metav1.NewTime(d.clock.Now()),
	})
	return problem, nil
}

// The node objects in the fake cluster also reflect changes made during the walk.
func (d *driver) nodePlacementProblem(ctx context.Context, pod *corev1.Pod, target string) (string, error) {
	nodes := &corev1.NodeList{}
	if err := d.cli.List(ctx, nodes); err != nil {
		return "", fmt.Errorf("replay: list nodes for pod %s: %w", pod.Name, err)
	}
	var blocking []string
	for _, node := range nodes.Items {
		if target != "" && target != node.Name {
			continue
		}
		taint, blocked := scheduling.FindMatchingUntoleratedTaint(klog.FromContext(ctx), node.Spec.Taints, pod.Spec.Tolerations, hardTaint, false)
		if !blocked {
			return "", nil
		}
		blocking = append(blocking, taint.ToString())
	}
	count := len(blocking)
	if count == 0 {
		if target != "" {
			return fmt.Sprintf("node %s is absent", target), nil
		}
		return "the cluster has no nodes", nil
	}
	slices.Sort(blocking)
	return fmt.Sprintf("0/%d nodes are available because the pod does not tolerate %s. Use a node without those taints or add matching tolerations", count, strings.Join(slices.Compact(blocking), ", ")), nil
}

func hardTaint(taint *corev1.Taint) bool {
	return taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute
}

// A pod already running on a node can keep serving through a NoSchedule taint.
// A new placement, including one implied by readiness, needs an eligible node.
func (d *driver) checkPlacementEvent(ctx context.Context, ev TimelineEvent) error {
	if !d.nodesSeeded || ev.Args.Pod == nil {
		return nil
	}
	var target string
	switch ev.ID {
	case "pod.scheduled":
		target = eventNode(ev)
	case "pod.ready", "pod.containersReady", "pod.servingOn", "pod.containerRestart", "endpoint.rotationIn":
	default:
		return nil
	}
	pod, err := d.getPod(ctx, d.podName(*ev.Args.Pod))
	if err != nil {
		return err
	}
	if pod.Spec.NodeName != "" && (target == "" || target == pod.Spec.NodeName) {
		return nil
	}
	if pod.Spec.NodeName != "" || len(pod.Spec.SchedulingGates) > 0 {
		return fmt.Errorf("replay: %s: pod %s cannot take a new placement", ev.Key(), pod.Name)
	}
	problem, err := d.nodePlacementProblem(ctx, pod, target)
	if err != nil {
		return err
	}
	if problem != "" {
		return fmt.Errorf("replay: %s: pod %s cannot be placed: %s", ev.Key(), pod.Name, problem)
	}
	return nil
}
