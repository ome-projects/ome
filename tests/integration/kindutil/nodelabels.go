package kindutil

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/constants"
)

// LabelClusterBaseModelReady stamps the model-Ready label of a
// ClusterBaseModel on every Node in the cluster, so the OME pod-injection
// NodeSelector (which OME's production model-agent normally populates
// after the per-node model download completes) is satisfied under KIND.
// Without this, ISVC pods stay Pending with "didn't match Pod's node
// affinity/selector."
//
// The key is derived through the same helper the controller selects pods
// on: a model name past the label budget is bounded with a hash there, and
// the node label must carry that exact key or no pod of the model schedules.
//
// Test fixtures call this after the ClusterBaseModel is applied and
// before the InferenceService is created. Idempotent — re-labeling a
// node that already carries the label is a no-op patch.
//
// For tests that exercise multi-node scheduling: pass workers > 0 to
// RunKindSuite first, then label individual nodes selectively via
// LabelNode rather than this all-nodes helper.
func LabelClusterBaseModelReady(ctx context.Context, c client.Client, cbmName string) error {
	return labelAllNodes(ctx, c, constants.GetClusterBaseModelLabel(cbmName), "Ready")
}

// LabelBaseModelReady is the namespaced-BaseModel analog of
// LabelClusterBaseModelReady. Same Ready-label contract; different
// label key shape (production pod-injection chooses the key based on
// whether the model is namespaced or cluster-scoped), derived through
// the controller's helper for the same reason.
func LabelBaseModelReady(ctx context.Context, c client.Client, namespace, bmName string) error {
	return labelAllNodes(ctx, c, constants.GetBaseModelLabel(namespace, bmName), "Ready")
}

// LabelNode adds key=value to one specific node by name. Useful for
// multi-node suites that want to pin a model to a subset of nodes
// (testing model-availability filtering, defragmentation specs, etc.).
func LabelNode(ctx context.Context, c client.Client, nodeName, key, value string) error {
	node := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return fmt.Errorf("LabelNode: get %s: %w", nodeName, err)
	}
	base := node.DeepCopy()
	if node.Labels == nil {
		node.Labels = map[string]string{}
	}
	if node.Labels[key] == value {
		return nil
	}
	node.Labels[key] = value
	return c.Patch(ctx, node, client.MergeFrom(base))
}

// RemoveNodeLabel deletes key from one node's labels; a node without the key
// is left untouched.
func RemoveNodeLabel(ctx context.Context, c client.Client, nodeName, key string) error {
	node := &corev1.Node{}
	if err := c.Get(ctx, client.ObjectKey{Name: nodeName}, node); err != nil {
		return fmt.Errorf("RemoveNodeLabel: get %s: %w", nodeName, err)
	}
	if _, present := node.Labels[key]; !present {
		return nil
	}
	base := node.DeepCopy()
	delete(node.Labels, key)
	if err := c.Patch(ctx, node, client.MergeFrom(base)); err != nil {
		return fmt.Errorf("RemoveNodeLabel: patch %s: %w", nodeName, err)
	}
	return nil
}

// labelAllNodes is the all-nodes implementation backing the
// per-model helpers above. Walks the live node list and patches
// each that needs the label.
func labelAllNodes(ctx context.Context, c client.Client, key, value string) error {
	nodes := &corev1.NodeList{}
	if err := c.List(ctx, nodes); err != nil {
		return fmt.Errorf("labelAllNodes: list nodes: %w", err)
	}
	for i := range nodes.Items {
		node := &nodes.Items[i]
		base := node.DeepCopy()
		if node.Labels[key] == value {
			continue
		}
		if node.Labels == nil {
			node.Labels = map[string]string{}
		}
		node.Labels[key] = value
		if err := c.Patch(ctx, node, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("labelAllNodes: patch %s with %s=%s: %w",
				node.Name, key, value, err)
		}
	}
	return nil
}
