package replay

import (
	"cmp"
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"sigs.k8s.io/controller-runtime/pkg/client"
	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const placeGang = "gang.place"

// RunGangPlacements advances two component walks over the same whole nodes. On each tick
// the second controller sees the space the first released or occupied.
func RunGangPlacements(ctx context.Context, first, second *Scenario, observe TickObserver) error {
	if len(first.Timeline) != len(second.Timeline) || len(first.Initial.Nodes) == 0 || !reflect.DeepEqual(first.Initial.Nodes, second.Initial.Nodes) {
		return fmt.Errorf("the two placement walks need the same nodes and number of ticks")
	}
	a, err := newDriver(ctx, first, Options{Observer: observe})
	if err != nil {
		return err
	}
	b, err := newDriver(ctx, second, Options{Observer: observe})
	if err != nil {
		return err
	}
	if a.opts.Component == b.opts.Component {
		return fmt.Errorf("the two placement walks need distinct components")
	}
	a.placementPeer, b.placementPeer = b.cli, a.cli
	for i, tick := range first.Timeline {
		if err := a.runScenarioTick(ctx, tick); err != nil {
			return fmt.Errorf("%s tick %d: %w", a.opts.Component, tick.Tick, err)
		}
		if err := b.runScenarioTick(ctx, second.Timeline[i]); err != nil {
			return fmt.Errorf("%s tick %d: %w", b.opts.Component, tick.Tick, err)
		}
		if !a.clock.Now().Equal(b.clock.Now()) {
			return fmt.Errorf("the two placement walks report different times at tick %d", tick.Tick)
		}
	}
	return nil
}

// One member takes each named node. Check every member before binding the first one.
func applyGangPlacement(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	name := d.podGroupName(*ev.Args.Instance)
	var group scheduling.PodGroup
	if err := d.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, &group); err != nil {
		return "", err
	}
	var pods corev1.PodList
	if err := d.cli.List(ctx, &pods, client.InNamespace(d.opts.Namespace), client.MatchingLabels{query.LabelPodGroup: name}); err != nil {
		return "", err
	}
	nodes := ev.Args.Nodes
	if len(nodes) != len(pods.Items) || len(nodes) != int(group.Spec.MinMember) {
		return "", fmt.Errorf("gang %s has %d pods and needs %d members for %d proposed nodes", name, len(pods.Items), group.Spec.MinMember, len(nodes))
	}
	slices.SortFunc(pods.Items, func(a, b corev1.Pod) int { return cmp.Compare(a.Name, b.Name) })
	refusal, err := d.checkGangPlacement(ctx, &group, pods.Items, nodes)
	if err != nil {
		return "", err
	}
	detail := fmt.Sprintf("group=%s nodes=%s", name, strings.Join(nodes, ","))
	if ev.Args.ExpectAffinityRefusal {
		if refusal == "" {
			return "", fmt.Errorf("gang %s accepts nodes %v, expected its required node affinity to refuse them", name, nodes)
		}
		return detail + " refused=" + refusal, nil
	}
	if refusal != "" {
		return "", fmt.Errorf("%s: %s", detail, refusal)
	}
	for i := range pods.Items {
		if err := d.bindPod(ctx, pods.Items[i].Name, nodes[i]); err != nil {
			return "", err
		}
	}
	return detail + " placed", nil
}

func (d *driver) occupiedNodes(ctx context.Context) (map[string]bool, error) {
	occupied := make(map[string]bool)
	for _, reader := range []client.Reader{d.cli, d.placementPeer} {
		if reader == nil {
			continue
		}
		var listed corev1.PodList
		if err := reader.List(ctx, &listed); err != nil {
			return nil, err
		}
		for i := range listed.Items {
			if pod := &listed.Items[i]; !query.IsTerminalPod(pod) {
				occupied[pod.Spec.NodeName] = true
			}
		}
	}
	return occupied, nil
}

func (d *driver) checkGangPlacement(ctx context.Context, group *scheduling.PodGroup, pods []corev1.Pod, names []string) (string, error) {
	occupied, err := d.occupiedNodes(ctx)
	if err != nil {
		return "", err
	}
	key := group.Annotations[query.AnnotationTopologyKey]
	var domain, refusal string
	for i, name := range names {
		pod := &pods[i]
		if name == "" || occupied[name] || pod.Spec.NodeName != "" || len(pod.Spec.SchedulingGates) > 0 || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
			return "", fmt.Errorf("pod %s cannot take node %q", pod.Name, name)
		}
		occupied[name] = true
		var node corev1.Node
		if err := d.cli.Get(ctx, client.ObjectKey{Name: name}, &node); err != nil {
			return "", err
		}
		if problem, err := d.nodePlacementProblem(ctx, pod, name); err != nil || problem != "" || node.Spec.Unschedulable {
			return "", fmt.Errorf("node %s cannot take pod %s: %s (cordoned=%t, error=%v)", name, pod.Name, problem, node.Spec.Unschedulable, err)
		}
		if value, set := node.Labels[key]; key != "" && (!set || (i > 0 && value != domain)) {
			return "", fmt.Errorf("gang %s needs one domain under %s", group.Name, key)
		} else {
			domain = value
		}
		match, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(&node)
		if err != nil {
			return "", err
		}
		if !match && refusal == "" {
			refusal = fmt.Sprintf("%s requires a different node than %s", pod.Name, name)
		}
	}
	return refusal, nil
}
