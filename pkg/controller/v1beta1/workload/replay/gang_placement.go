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

type gangPlacementEntry struct {
	pod      *corev1.Pod
	nodeName string
}

// One member takes each named node. Check every member before binding the first one.
func applyGangPlacement(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	name := d.podGroupName(*ev.Args.Instance)
	group, entries, err := d.loadGangPlacement(ctx, name, ev.Args.Nodes)
	if err != nil {
		return "", err
	}
	refusal, err := d.checkGangPlacement(ctx, group, entries)
	if err != nil {
		return "", err
	}
	detail := fmt.Sprintf("group=%s nodes=%s", name, strings.Join(ev.Args.Nodes, ","))
	if ev.Args.ExpectAffinityRefusal {
		if refusal == "" {
			return "", fmt.Errorf("gang %s accepts nodes %v, expected its required node affinity to refuse them", name, ev.Args.Nodes)
		}
		return detail + " refused=" + refusal, nil
	}
	if refusal != "" {
		return "", fmt.Errorf("%s: %s", detail, refusal)
	}
	if err := d.bindGangPlacement(ctx, entries); err != nil {
		return "", err
	}
	return detail + " placed", nil
}

// A PodGroup may still be waiting for members. Placement needs one node for each listed pod and each required member.
func (d *driver) loadGangPlacement(ctx context.Context, name string, nodeNames []string) (*scheduling.PodGroup, []gangPlacementEntry, error) {
	var group scheduling.PodGroup
	if err := d.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, &group); err != nil {
		return nil, nil, err
	}
	var pods corev1.PodList
	if err := d.cli.List(ctx, &pods, client.InNamespace(d.opts.Namespace), client.MatchingLabels{query.LabelPodGroup: name}); err != nil {
		return nil, nil, err
	}
	if len(nodeNames) != len(pods.Items) || len(nodeNames) != int(group.Spec.MinMember) {
		return nil, nil, fmt.Errorf("gang %s has %d pods and needs %d members for %d proposed nodes", name, len(pods.Items), group.Spec.MinMember, len(nodeNames))
	}
	return &group, gangPlacementEntries(pods.Items, nodeNames), nil
}

// gangPlacementEntries pairs the pods in name order with the node names in
// the order given. The caller has checked that both lists have one length.
func gangPlacementEntries(pods []corev1.Pod, nodeNames []string) []gangPlacementEntry {
	slices.SortFunc(pods, func(a, b corev1.Pod) int { return cmp.Compare(a.Name, b.Name) })
	entries := make([]gangPlacementEntry, len(pods))
	for i := range pods {
		entries[i] = gangPlacementEntry{pod: &pods[i], nodeName: nodeNames[i]}
	}
	return entries
}

// A failed bind leaves earlier pods on their assigned nodes.
func (d *driver) bindGangPlacement(ctx context.Context, entries []gangPlacementEntry) error {
	for _, entry := range entries {
		if err := d.bindPod(ctx, entry.pod.Name, entry.nodeName); err != nil {
			return err
		}
	}
	return nil
}

// occupiedNodes lists the nodes held by pods of this walk and the peer walk.
// A pod that has ended holds no node.
func (d *driver) occupiedNodes(ctx context.Context) (map[string]bool, error) {
	occupied := make(map[string]bool)
	for _, reader := range []client.Reader{d.cli, d.placementPeer} {
		if reader == nil {
			continue
		}
		if err := addOccupiedNodes(ctx, reader, occupied); err != nil {
			return nil, err
		}
	}
	return occupied, nil
}

func addOccupiedNodes(ctx context.Context, reader client.Reader, occupied map[string]bool) error {
	var listed corev1.PodList
	if err := reader.List(ctx, &listed); err != nil {
		return err
	}
	for i := range listed.Items {
		if pod := &listed.Items[i]; !query.IsTerminalPod(pod) {
			occupied[pod.Spec.NodeName] = true
		}
	}
	return nil
}

// checkGangPlacement checks each entry in order. It returns the first
// required affinity refusal, or an error for any other refusal.
func (d *driver) checkGangPlacement(ctx context.Context, group *scheduling.PodGroup, entries []gangPlacementEntry) (string, error) {
	occupied, err := d.occupiedNodes(ctx)
	if err != nil {
		return "", err
	}
	key := group.Annotations[query.AnnotationTopologyKey]
	var domain, refusal string
	for i, entry := range entries {
		if err := checkPodCanMove(entry, occupied); err != nil {
			return "", err
		}
		occupied[entry.nodeName] = true
		node, err := d.checkNodeCanTakePod(ctx, entry)
		if err != nil {
			return "", err
		}
		domain, err = checkGangDomain(group, key, node, domain, i == 0)
		if err != nil {
			return "", err
		}
		refusal, err = requiredNodeAffinityRefusal(entry, node, refusal)
		if err != nil {
			return "", err
		}
	}
	return refusal, nil
}

func checkPodCanMove(entry gangPlacementEntry, occupied map[string]bool) error {
	pod := entry.pod
	if entry.nodeName == "" || occupied[entry.nodeName] || pod.Spec.NodeName != "" ||
		len(pod.Spec.SchedulingGates) > 0 || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
		return fmt.Errorf("pod %s cannot take node %q", pod.Name, entry.nodeName)
	}
	return nil
}

// checkNodeCanTakePod reads the proposed node and refuses a node that is
// cordoned or that the pod cannot use, for example for an untolerated taint.
func (d *driver) checkNodeCanTakePod(ctx context.Context, entry gangPlacementEntry) (*corev1.Node, error) {
	var node corev1.Node
	if err := d.cli.Get(ctx, client.ObjectKey{Name: entry.nodeName}, &node); err != nil {
		return nil, err
	}
	if problem, err := d.nodePlacementProblem(ctx, entry.pod, entry.nodeName); err != nil || problem != "" || node.Spec.Unschedulable {
		return nil, fmt.Errorf("node %s cannot take pod %s: %s (cordoned=%t, error=%v)", entry.nodeName, entry.pod.Name, problem, node.Spec.Unschedulable, err)
	}
	return &node, nil
}

// checkGangDomain keeps every node in one domain under the topology key.
// The first node sets the domain. No key means no domain rule.
func checkGangDomain(group *scheduling.PodGroup, key string, node *corev1.Node, domain string, first bool) (string, error) {
	value, set := node.Labels[key]
	if key != "" && (!set || (!first && value != domain)) {
		return "", fmt.Errorf("gang %s needs one domain under %s", group.Name, key)
	}
	return value, nil
}

// requiredNodeAffinityRefusal reports the first pod whose required node
// affinity refuses its node. Checking continues after such a refusal.
func requiredNodeAffinityRefusal(entry gangPlacementEntry, node *corev1.Node, refusal string) (string, error) {
	match, err := nodeaffinity.GetRequiredNodeAffinity(entry.pod).Match(node)
	if err != nil {
		return "", err
	}
	if !match && refusal == "" {
		return fmt.Sprintf("%s requires a different node than %s", entry.pod.Name, entry.nodeName), nil
	}
	return refusal, nil
}
