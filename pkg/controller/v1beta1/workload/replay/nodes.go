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

// Placement checks start once the driver has created every node in the starting cluster.
func (d *driver) seedNodes(ctx context.Context, specs []NodeSpec) error {
	if len(specs) == 0 {
		return nil
	}
	if err := validateInitialNodes(specs); err != nil {
		return err
	}
	for _, spec := range specs {
		node := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: spec.Name, Labels: maps.Clone(spec.Labels)},
			Spec:       corev1.NodeSpec{Taints: slices.Clone(spec.Taints)},
		}
		if err := d.staging(func() error { return d.cli.Create(ctx, node) }); err != nil {
			return fmt.Errorf("replay: seed node %s: %w", spec.Name, err)
		}
	}
	d.nodesSeeded = true
	return nil
}

// Each node needs a distinct name and valid taints before the driver can create the first node.
func validateInitialNodes(specs []NodeSpec) error {
	seen := map[string]bool{}
	for i, spec := range specs {
		if spec.Name == "" {
			return fmt.Errorf("replay: initial.nodes[%d] has no name", i)
		}
		if seen[spec.Name] {
			return fmt.Errorf("replay: initial.nodes names node %s twice", spec.Name)
		}
		seen[spec.Name] = true
		if err := validateNodeTaints(spec); err != nil {
			return err
		}
	}
	return nil
}

// Each taint needs a key and one of the effects Kubernetes recognizes.
func validateNodeTaints(spec NodeSpec) error {
	for i, taint := range spec.Taints {
		if taint.Key == "" {
			return fmt.Errorf("replay: initial.nodes[%s].taints[%d] has no key", spec.Name, i)
		}
		switch taint.Effect {
		case corev1.TaintEffectNoSchedule, corev1.TaintEffectNoExecute, corev1.TaintEffectPreferNoSchedule:
		default:
			return fmt.Errorf("replay: initial.nodes[%s].taints[%d] has invalid effect %q", spec.Name, i, taint.Effect)
		}
	}
	return nil
}

// The scheduler can refuse a new pod once admission lets it seek a node.
func (d *driver) markUnschedulable(ctx context.Context, object client.Object) (string, error) {
	pod, isPod := object.(*corev1.Pod)
	if !isPod || d.quiet || !d.nodesSeeded {
		return "", nil
	}
	if !canTakeNewPlacement(pod) || findCondition(pod, corev1.PodScheduled) != nil {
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

// An unbound pod can take a node assignment once its scheduling gates clear.
func canTakeNewPlacement(pod *corev1.Pod) bool {
	return pod.Spec.NodeName == "" && len(pod.Spec.SchedulingGates) == 0
}

// A named placement checks just that node. Other placements can use any eligible node in the current list.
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
	return placementRefusal(target, blocking), nil
}

// Each blocked node counts once, even when several nodes share the same taint.
func placementRefusal(target string, blocking []string) string {
	if count := len(blocking); count > 0 {
		slices.Sort(blocking)
		taints := strings.Join(slices.Compact(blocking), ", ")
		return fmt.Sprintf("0/%d nodes are available because the pod does not tolerate %s. Use a node without those taints or add matching tolerations", count, taints)
	}
	if target != "" {
		return fmt.Sprintf("node %s is absent", target)
	}
	return "the cluster has no nodes"
}

func hardTaint(taint *corev1.Taint) bool {
	return taint.Effect == corev1.TaintEffectNoSchedule || taint.Effect == corev1.TaintEffectNoExecute
}

// A pod already running on a node can keep serving through a NoSchedule taint.
// A new placement, including one implied by readiness, needs an eligible node.
func (d *driver) checkPlacementEvent(ctx context.Context, event TimelineEvent) error {
	if !d.nodesSeeded || event.Args.Pod == nil {
		return nil
	}
	target, checksPlacement := placementEventTarget(event)
	if !checksPlacement {
		return nil
	}
	pod, err := d.getPod(ctx, d.podName(*event.Args.Pod))
	if err != nil {
		return err
	}
	if usesAssignedNode(pod.Spec.NodeName, target) {
		return nil
	}
	if !canTakeNewPlacement(pod) {
		return fmt.Errorf("replay: %s: pod %s cannot take a new placement", event.Key(), pod.Name)
	}
	problem, err := d.nodePlacementProblem(ctx, pod, target)
	if err != nil {
		return err
	}
	if problem != "" {
		return fmt.Errorf("replay: %s: pod %s cannot be placed: %s", event.Key(), pod.Name, problem)
	}
	return nil
}

// A scheduling event names a node. Reports that imply placement can use any eligible node.
func placementEventTarget(event TimelineEvent) (string, bool) {
	switch event.ID {
	case "pod.scheduled":
		return eventNode(event), true
	case "pod.ready", "pod.containersReady", "pod.servingOn", "pod.containerRestart", "endpoint.rotationIn":
		return "", true
	default:
		return "", false
	}
}

// An empty target accepts the pod's current node.
// A scheduling event always has a target, even when the pod index supplies it.
func usesAssignedNode(assigned, target string) bool {
	return assigned != "" && (target == "" || target == assigned)
}
