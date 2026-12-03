package fakeclient_test

import (
	"context"
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	coreapply "k8s.io/client-go/applyconfigurations/core/v1"
	clienttesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReplayReadsCopyMatchingObjectsInStoreOrder(t *testing.T) {
	ctx := t.Context()
	first, second, other := configMap("a", "one"), configMap("b", "two"), configMap("a", "three")
	first.Labels = map[string]string{"team": "a"}
	other.Namespace = "other"
	objects := fakeclient.WithObjects(second, other, first)
	index := fakeclient.WithIndex(first, "value", func(o client.Object) []string {
		return []string{o.(*corev1.ConfigMap).Data["k"]}
	})
	lists := fakeclient.CountingVerb(fakeclient.List)
	gets := fakeclient.CountingVerb(fakeclient.Get)
	base := fakeclient.New(t, objects, index, lists, gets)
	reference := fakeclient.New(t, objects, index)
	reads := &fakeclient.ReplayReads{}
	c := reads.OwnClient(base)
	defer reads.BeginPass()()

	for _, opts := range [][]client.ListOption{
		{client.InNamespace("ns"), client.MatchingLabels{"team": "a"}},
		{client.InNamespace("ns"), client.MatchingLabelsSelector{Selector: labels.Nothing()}},
		{client.InNamespace("ns"), client.UnsafeDisableDeepCopy},
		{}, {client.InNamespace("other")},
		{client.InNamespace("ns"), client.MatchingFields{"value": "two"}},
		{client.InNamespace("ns"), client.MatchingFields{"value": "two"}},
		{client.MatchingFields{"value": "two"}, client.MatchingLabels{"team": "a"}},
		{client.MatchingFields{"unindexed": "a"}},
		{client.MatchingFields{"unindexed": "a"}},
	} {
		want := &corev1.ConfigMapList{ListMeta: metav1.ListMeta{ResourceVersion: "old"}}
		got := want.DeepCopy()
		err := reference.List(ctx, want, opts...)
		if err != nil {
			require.EqualError(t, c.List(ctx, got, opts...), err.Error())
		} else {
			require.NoError(t, c.List(ctx, got, opts...))
		}
		require.Equal(t, want, got)
		for i := range got.Items {
			got.Items[i].Data["k"] = "changed"
		}
	}
	key := client.ObjectKeyFromObject(first)
	obj := &corev1.ConfigMap{}
	require.NoError(t, c.Get(ctx, key, obj, client.UnsafeDisableDeepCopy))
	obj.Labels["team"] = "changed"
	require.NoError(t, c.Get(ctx, key, obj))
	require.Equal(t, first.Labels, obj.Labels)
	require.Equal(t, first.Data, obj.Data)
	require.Zero(t, gets.Count())
	require.Equal(t, 8, lists.Count())
}

func TestReplayReadsSeeAFieldIndexAddedDuringThePass(t *testing.T) {
	for _, mode := range []string{"store", "replay"} {
		t.Run(mode, func(t *testing.T) {
			p := pod("runner", "node-a")
			store := fakeclient.New(t, fakeclient.WithObjects(p))
			c := store
			if mode == "replay" {
				reads := &fakeclient.ReplayReads{}
				c = reads.OwnClient(store)
				defer reads.BeginPass()()
			}
			list := &corev1.PodList{}
			require.NoError(t, c.List(t.Context(), list))
			filter := client.MatchingFields{"spec.nodeName": "node-a"}
			require.Error(t, c.List(t.Context(), list, filter))
			require.NoError(t, fake.AddIndex(store, p, "spec.nodeName", func(obj client.Object) []string {
				return []string{obj.(*corev1.Pod).Spec.NodeName}
			}))
			require.NoError(t, c.List(t.Context(), list, filter))
			require.Len(t, list.Items, 1)
			require.Equal(t, p.Name, list.Items[0].Name)
		})
	}
}

func TestReplayReadsReleaseObjectsAfterEachPass(t *testing.T) {
	ctx := t.Context()
	reads := &fakeclient.ReplayReads{}
	lists := fakeclient.CountingVerb(fakeclient.List)
	live := reads.OwnClient(fakeclient.New(t, fakeclient.WithObjects(configMap("a", "live")), lists))
	snapshot := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(configMap("a", "earlier")))
	stale := fakeclient.Wrap(t, live, fakeclient.StaleRead(configMap("a", "stale")))
	for pass, name := range []string{"first", "second"} {
		end := reads.BeginPass()
		list := &corev1.ConfigMapList{}
		require.NoError(t, live.List(ctx, list))
		require.NoError(t, live.Create(ctx, pod(name, "node")))
		require.NoError(t, live.List(ctx, list))
		require.Equal(t, pass+1, lists.Count())
		for _, source := range []struct {
			client client.Reader
			value  string
		}{{stale, "stale"}, {live, "live"}, {snapshot, "earlier"}} {
			got := &corev1.ConfigMap{}
			require.NoError(t, source.client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "a"}, got))
			require.Equal(t, source.value, got.Data["k"])
		}
		end()
	}
	list := &corev1.ConfigMapList{}
	require.NoError(t, live.List(ctx, list))
	require.NoError(t, live.List(ctx, list))
	require.Equal(t, 4, lists.Count())
}

func TestReplayReadsFollowStatusAndNameReuse(t *testing.T) {
	for _, mode := range []string{"replay", "scripted"} {
		t.Run(mode, func(t *testing.T) {
			p := pod("runner", "node-a")
			p.UID = "first"
			reads := &fakeclient.ReplayReads{}
			var c client.WithWatch
			if mode == "scripted" {
				c = reads.ClientForScriptedPass(fakeclient.New(t, fakeclient.WithObjects(p)))
			} else {
				c = fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(p))
			}
			defer reads.BeginPass()()
			checkPodStatusAndReplacement(t, c, p)
		})
	}
}

func checkPodStatusAndReplacement(t *testing.T, c client.Client, p *corev1.Pod) {
	t.Helper()
	ctx := t.Context()
	key := client.ObjectKeyFromObject(p)
	got := &corev1.Pod{}
	require.NoError(t, c.Get(ctx, key, got))
	old := got.DeepCopy()
	got.Spec.NodeName, got.Status.Phase = "unaccepted", corev1.PodRunning
	require.NoError(t, c.Status().Update(ctx, got))
	require.NoError(t, c.Get(ctx, key, got))
	require.Equal(t, corev1.PodRunning, got.Status.Phase)
	require.True(t, apierrors.IsConflict(c.Update(ctx, old)))
	list := &corev1.PodList{}
	require.NoError(t, c.List(ctx, list))
	require.Len(t, list.Items, 1)
	require.Equal(t, "node-a", list.Items[0].Spec.NodeName)
	require.Equal(t, corev1.PodRunning, list.Items[0].Status.Phase)
	change := client.MergeFrom(got.DeepCopy())
	got.Status.Phase = corev1.PodFailed
	require.NoError(t, c.SubResource("status").Patch(ctx, got, change))
	require.NoError(t, c.Get(ctx, key, got))
	require.Equal(t, corev1.PodFailed, got.Status.Phase)
	require.NoError(t, c.Delete(ctx, got))
	require.True(t, apierrors.IsNotFound(c.Get(ctx, key, got)))
	replacement := pod(p.Name, "node-b")
	replacement.UID = "second"
	require.NoError(t, c.Create(ctx, replacement))
	require.NoError(t, c.List(ctx, list))
	require.Len(t, list.Items, 1)
	require.Equal(t, replacement.UID, list.Items[0].UID)
	require.NoError(t, c.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(p.Namespace)))
	require.NoError(t, c.List(ctx, list))
	require.Empty(t, list.Items)
}

func TestReplayReadsCopyTheFirstGet(t *testing.T) {
	p := pod("runner", "node-a")
	gets := fakeclient.CountingVerb(fakeclient.Get)
	reads := &fakeclient.ReplayReads{}
	c := reads.OwnClient(fakeclient.New(t, fakeclient.WithObjects(p), gets))
	defer reads.BeginPass()()

	key := client.ObjectKeyFromObject(p)
	first, second := &corev1.Pod{}, &corev1.Pod{}
	require.NoError(t, c.Get(t.Context(), key, first))
	first.Spec.NodeName = "node-b"
	require.NoError(t, c.Get(t.Context(), key, second))
	require.Equal(t, p.Spec.NodeName, second.Spec.NodeName)
	require.Equal(t, 1, gets.Count())
}

func TestReplayReadsReturnIndependentLists(t *testing.T) {
	p := pod("runner", "node-a")
	p.Labels = map[string]string{"version": "one"}
	index := fakeclient.WithIndex(p, "spec.nodeName", func(obj client.Object) []string {
		return []string{obj.(*corev1.Pod).Spec.NodeName}
	})
	for _, query := range []struct {
		name   string
		option client.ListOption
	}{
		{"namespace", client.InNamespace(p.Namespace)},
		{"field", client.MatchingFields{"spec.nodeName": p.Spec.NodeName}},
	} {
		t.Run(query.name, func(t *testing.T) {
			reads := &fakeclient.ReplayReads{}
			c := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(p), index)
			defer reads.BeginPass()()
			for range 3 {
				list := &corev1.PodList{}
				require.NoError(t, c.List(t.Context(), list, query.option))
				require.Len(t, list.Items, 1)
				require.Equal(t, "one", list.Items[0].Labels["version"])
				list.Items[0].Labels["version"] = "two"
			}
		})
	}
}

func TestReplayReadsFollowAnEvictionAndAnAppliedStatus(t *testing.T) {
	p := pod("runner", "node-a")
	reads := &fakeclient.ReplayReads{}
	c := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(p))
	defer reads.BeginPass()()

	key := client.ObjectKeyFromObject(p)
	got := &corev1.Pod{}
	require.NoError(t, c.Get(t.Context(), key, got))
	status := coreapply.PodStatus().WithPhase(corev1.PodRunning)
	change := coreapply.Pod(p.Name, p.Namespace).WithStatus(status)
	require.NoError(t, c.Status().Apply(t.Context(), change, client.FieldOwner("writer"), client.ForceOwnership))
	require.NoError(t, c.Get(t.Context(), key, got))
	require.Equal(t, corev1.PodRunning, got.Status.Phase)

	require.NoError(t, c.SubResource("eviction").Create(t.Context(), got, &policyv1.Eviction{}))
	require.True(t, apierrors.IsNotFound(c.Get(t.Context(), key, got)))
}

func TestReplayReadsFollowTheObjectInAStatusWrite(t *testing.T) {
	p := pod("runner", "node-a")
	request := configMap("request", "value")
	reads := &fakeclient.ReplayReads{}
	c := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(p, request))
	defer reads.BeginPass()()

	key := client.ObjectKeyFromObject(p)
	got := &corev1.Pod{}
	require.NoError(t, c.Get(t.Context(), key, got))
	got.Status.Phase = corev1.PodRunning
	require.NoError(t, c.Status().Update(t.Context(), request, client.WithSubResourceBody(got)))
	require.NoError(t, c.Get(t.Context(), key, got))
	require.Equal(t, corev1.PodRunning, got.Status.Phase)

	patch := client.MergeFrom(got.DeepCopy())
	got.Status.Phase = corev1.PodFailed
	require.NoError(t, c.Status().Patch(t.Context(), request, patch, client.WithSubResourceBody(got)))
	require.NoError(t, c.Get(t.Context(), key, got))
	require.Equal(t, corev1.PodFailed, got.Status.Phase)
}

func TestReplayReadsSeeTheWriteBehindARefusal(t *testing.T) {
	ctx := t.Context()
	reads := &fakeclient.ReplayReads{}
	base := fakeclient.New(t, fakeclient.WithReplayReads(reads))
	c := interceptor.NewClient(base, interceptor.Funcs{
		Create: func(ctx context.Context, next client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if err := next.Create(ctx, obj, opts...); err != nil {
				return err
			}
			return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "configmaps"}, obj.GetName())
		},
	})
	defer reads.BeginPass()()
	list := &corev1.ConfigMapList{}
	require.NoError(t, c.List(ctx, list))
	require.Empty(t, list.Items)
	require.True(t, apierrors.IsAlreadyExists(c.Create(ctx, configMap("a", "other writer"))))
	require.NoError(t, c.List(ctx, list))
	require.Len(t, list.Items, 1)
	require.Equal(t, "other writer", list.Items[0].Data["k"])
}

func TestReplayReadsFollowUpdatesPatchesAndApply(t *testing.T) {
	ctx := t.Context()
	reads := &fakeclient.ReplayReads{}
	c := fakeclient.New(t, fakeclient.WithReplayReads(reads), fakeclient.WithObjects(configMap("a", "initial")))
	defer reads.BeginPass()()
	key := client.ObjectKey{Namespace: "ns", Name: "a"}
	obj := &corev1.ConfigMap{}
	list := &corev1.ConfigMapList{}
	require.NoError(t, c.List(ctx, list))
	require.NoError(t, c.Get(ctx, key, obj))
	obj.Data["k"] = "updated"
	require.NoError(t, c.Update(ctx, obj))
	require.NoError(t, c.List(ctx, list))
	require.Equal(t, obj.Data, list.Items[0].Data)
	base := client.MergeFrom(obj.DeepCopy())
	obj.Data["k"] = "patched"
	require.NoError(t, c.Patch(ctx, obj, base))
	require.NoError(t, c.Get(ctx, key, obj))
	require.Equal(t, "patched", obj.Data["k"])
	require.NoError(t, c.List(ctx, list))
	config := coreapply.ConfigMap(key.Name, key.Namespace).WithData(map[string]string{"k": "applied"})
	require.NoError(t, c.Apply(ctx, config, client.FieldOwner("writer"), client.ForceOwnership))
	require.NoError(t, c.List(ctx, list))
	require.Equal(t, "applied", list.Items[0].Data["k"])
}

type sameVersionSelector struct {
	labels.Selector
	first labels.Labels
}

func (s *sameVersionSelector) Matches(next labels.Labels) bool {
	if s.first == nil {
		s.first = next
	}
	return s.first.Get("version") == next.Get("version")
}

func TestReplayReadsKeepSelectedLabelsSeparate(t *testing.T) {
	for _, mode := range []string{"store", "replay"} {
		t.Run(mode, func(t *testing.T) {
			p := pod("runner", "node-a")
			p.Labels = map[string]string{"version": "one"}
			opts := []fakeclient.Option{fakeclient.WithObjects(p)}
			if mode == "replay" {
				reads := &fakeclient.ReplayReads{}
				opts = append(opts, fakeclient.WithReplayReads(reads))
				defer reads.BeginPass()()
			}
			c := fakeclient.New(t, opts...)
			filter := client.MatchingLabelsSelector{Selector: &sameVersionSelector{Selector: labels.Everything()}}
			list := &corev1.PodList{}
			require.NoError(t, c.List(t.Context(), list, filter))
			require.Len(t, list.Items, 1)
			list.Items[0].Labels["version"] = "two"
			require.NoError(t, c.List(t.Context(), list, filter))
			require.Len(t, list.Items, 1)
			require.Equal(t, "one", list.Items[0].Labels["version"])
		})
	}
}

type countedNamespace struct{ calls int }

func (n *countedNamespace) ApplyToList(opts *client.ListOptions) {
	n.calls++
	opts.Namespace = "ns"
}

type countedSelector struct {
	labels.Selector
	calls int
}

func (s *countedSelector) Matches(values labels.Labels) bool {
	s.calls++
	return s.Selector.Matches(values)
}

func TestReplayComparisonCallsListOptionsSelectorsAndIndexesOnce(t *testing.T) {
	obj := configMap("a", "one")
	fieldCalls := 0
	index := fakeclient.WithIndex(obj, "value", func(obj client.Object) []string {
		fieldCalls++
		return []string{obj.(*corev1.ConfigMap).Data["k"]}
	})
	reads := &fakeclient.ReplayReads{}
	c := fakeclient.New(t, fakeclient.WithObjects(obj), fakeclient.WithReplayReads(reads), index)
	reads.CompareWithStore(t)
	defer reads.BeginPass()()
	ctx := t.Context()
	ns := &countedNamespace{}
	selected := &countedSelector{Selector: labels.Everything()}
	require.NoError(t, c.List(ctx, &corev1.ConfigMapList{}, ns))
	require.NoError(t, c.Get(ctx, client.ObjectKeyFromObject(obj), &corev1.ConfigMap{}))
	require.NoError(t, c.List(ctx, &corev1.ConfigMapList{}, client.MatchingLabelsSelector{Selector: selected}))
	require.NoError(t, c.List(ctx, &corev1.ConfigMapList{}, client.MatchingFields{"value": "one"}))
	require.Equal(t, []int{1, 1, 1}, []int{ns.calls, selected.calls, fieldCalls})
}

// The client reuses private reads during one pass.

func TestReplayClientKeepsPrivateReadsDuringAPass(t *testing.T) {
	calls := fakeclient.CountingVerb(fakeclient.Get)
	obj := configMap("a", "one")
	reads := &fakeclient.ReplayReads{}
	c := reads.Client(fakeclient.New(t, fakeclient.WithObjects(obj), calls))
	defer reads.BeginPass()()
	ctx := t.Context()
	key := client.ObjectKeyFromObject(obj)
	for range 2 {
		require.NoError(t, c.Get(ctx, key, obj))
	}
	require.Equal(t, 1, calls.Count())
	obj.Data["k"] = "two"
	require.NoError(t, c.Update(ctx, obj))
	var got corev1.ConfigMap
	require.NoError(t, c.Get(ctx, key, &got))
	require.Equal(t, "two", got.Data["k"])
	require.Equal(t, 2, calls.Count())
}

// Reads reflect writes and ordering from the supplied tracker.

func TestReplayReadsSeeDirectTrackerWrites(t *testing.T) {
	scheme := fakeclient.Scheme(t)
	tracker := fakeclient.NewManagedFieldsTracker(scheme)
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(tracker).Build()
	reads := &fakeclient.ReplayReads{}
	c := reads.ClientForExternalTracker(store)
	defer reads.BeginPass()()

	list := &corev1.ConfigMapList{}
	require.NoError(t, c.List(t.Context(), list))
	require.Empty(t, list.Items)
	obj := configMap("inserted", "first")
	obj.ResourceVersion = "2"
	require.NoError(t, tracker.Add(obj))
	require.NoError(t, c.List(t.Context(), list))
	require.Equal(t, []corev1.ConfigMap{*obj}, list.Items)

	key := client.ObjectKeyFromObject(obj)
	got := &corev1.ConfigMap{}
	require.NoError(t, c.Get(t.Context(), key, got))
	resource := corev1.SchemeGroupVersion.WithResource("configmaps")
	obj.Data["k"] = "second"
	require.NoError(t, tracker.Update(resource, obj, key.Namespace))
	require.NoError(t, c.Get(t.Context(), key, got))
	fromStore := &corev1.ConfigMap{}
	require.NoError(t, store.Get(t.Context(), key, fromStore))
	require.Equal(t, fromStore, got)
	require.Equal(t, "second", got.Data["k"])
	require.NoError(t, tracker.Delete(resource, key.Namespace, key.Name))
	require.NoError(t, c.List(t.Context(), list))
	require.Empty(t, list.Items)
}

type reverseListTracker struct{ clienttesting.ObjectTracker }

func (r reverseListTracker) List(resource schema.GroupVersionResource, kind schema.GroupVersionKind, namespace string, opts ...metav1.ListOptions) (runtime.Object, error) {
	list, err := r.ObjectTracker.List(resource, kind, namespace, opts...)
	if maps, ok := list.(*corev1.ConfigMapList); ok {
		slices.Reverse(maps.Items)
	}
	return list, err
}

func TestReplayReadsKeepTheSuppliedTrackersOrder(t *testing.T) {
	scheme := fakeclient.Scheme(t)
	tracker := clienttesting.NewObjectTracker(scheme, serializer.NewCodecFactory(scheme).UniversalDecoder())
	store := fake.NewClientBuilder().WithScheme(scheme).WithObjectTracker(reverseListTracker{tracker}).
		WithObjects(configMap("a", "1"), configMap("b", "2"), configMap("c", "3")).Build()
	reads := &fakeclient.ReplayReads{}
	c := reads.Client(store)
	defer reads.BeginPass()()
	ctx := t.Context()
	var warm, live, got corev1.ConfigMapList
	require.NoError(t, c.List(ctx, &warm))
	require.Equal(t, "c", warm.Items[0].Name)
	b := warm.Items[1].DeepCopy()
	b.Data["k"] = "new"
	require.NoError(t, c.Update(ctx, b))
	require.NoError(t, store.List(ctx, &live))
	require.NoError(t, c.List(ctx, &got))
	require.Equal(t, live, got)
}
