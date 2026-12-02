package replay

import (
	"context"
	"fmt"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

// laggedClient is the engine's cached client during a stale pass: every
// read is served from the objects as they stood at the end of the previous
// tick, while every write goes to the apiserver. The live reader the
// engine holds beside it is untouched, so the pass separates the two
// exactly as the engine does.
type laggedClient struct {
	client.Client
	snapshot client.Reader
}

func (c *laggedClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.snapshot.Get(ctx, key, obj, opts...)
}

func (c *laggedClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return c.snapshot.List(ctx, list, opts...)
}

// snapshotCluster copies every object the engine could read through its
// cached client into a reader frozen at this instant. Pods are read
// through the driver's own client, so the copies carry the deletion
// metadata the driver displays rather than what the fake store holds.
func (d *driver) snapshotCluster(ctx context.Context) (client.Reader, error) {
	var objects []client.Object
	for _, list := range []client.ObjectList{
		&corev1.PodList{}, &discoveryv1.EndpointSliceList{}, &corev1.ServiceList{}, &corev1.ConfigMapList{},
		&corev1.NodeList{}, &appsv1.ControllerRevisionList{}, &schedulingv1alpha1.PodGroupList{},
	} {
		if err := d.cli.List(ctx, list); err != nil {
			return nil, fmt.Errorf("replay: snapshot the cluster: %w", err)
		}
		items, err := listItems(list)
		if err != nil {
			return nil, err
		}
		objects = append(objects, items...)
	}
	scheme, err := buildScheme()
	if err != nil {
		return nil, err
	}
	return d.reads.ClientForScriptedPass(fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()), nil
}

// listItems chooses the deep copy method for each list a replay snapshot supports.
func listItems(list client.ObjectList) ([]client.Object, error) {
	switch list := list.(type) {
	case *corev1.PodList:
		return copyListItems(list.Items, (*corev1.Pod).DeepCopy), nil
	case *discoveryv1.EndpointSliceList:
		return copyListItems(list.Items, (*discoveryv1.EndpointSlice).DeepCopy), nil
	case *corev1.ServiceList:
		return copyListItems(list.Items, (*corev1.Service).DeepCopy), nil
	case *corev1.ConfigMapList:
		return copyListItems(list.Items, (*corev1.ConfigMap).DeepCopy), nil
	case *corev1.NodeList:
		return copyListItems(list.Items, (*corev1.Node).DeepCopy), nil
	case *appsv1.ControllerRevisionList:
		return copyListItems(list.Items, (*appsv1.ControllerRevision).DeepCopy), nil
	case *schedulingv1alpha1.PodGroupList:
		return copyListItems(list.Items, (*schedulingv1alpha1.PodGroup).DeepCopy), nil
	default:
		return nil, fmt.Errorf("replay: snapshot: unhandled list %T", list)
	}
}

// copyListItems returns independent copies in list order. An empty list yields a nil slice.
func copyListItems[Item any, Object client.Object](items []Item, deepCopy func(*Item) Object) []client.Object {
	var copies []client.Object
	for index := range items {
		copies = append(copies, deepCopy(&items[index]))
	}
	return copies
}

// cachedClient is the client the engine reads its cache through this
// pass: the apiserver itself, or the previous tick's objects when the
// scenario staged a stale read.
func (d *driver) cachedClient() client.Client {
	if d.stalePass {
		return &laggedClient{Client: d.cli, snapshot: d.staleCache}
	}
	return d.cli
}

// refreshStaleCache takes the snapshot a later stale pass will read, at
// the end of a tick. Only a scenario that stages a stale read pays for it.
func (d *driver) refreshStaleCache(ctx context.Context, tick int) error {
	if !d.usesStaleReads {
		return nil
	}
	snapshot, err := d.snapshotCluster(ctx)
	if err != nil {
		return err
	}
	d.staleCache, d.staleCacheTick = snapshot, tick
	return nil
}

// applyStaleRead stages one pass whose cached reads serve the previous
// tick's objects while its live reads stay current: the informer lagging
// one event behind the apiserver.
func applyStaleRead(_ context.Context, d *driver, ev TimelineEvent) (string, error) {
	if ev.Variant != "" {
		return "", fmt.Errorf("replay: ctrl.staleRead takes no variant")
	}
	if d.staleCache == nil {
		return "", fmt.Errorf("replay: ctrl.staleRead: no cache snapshot to serve")
	}
	d.stalePass = true
	if d.staleCacheTick == 0 {
		return "cache=initial", nil
	}
	return fmt.Sprintf("cache=end-of-tick-%d", d.staleCacheTick), nil
}
