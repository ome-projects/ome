package fakeclient

import (
	"context"
	"reflect"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ReplayReads keeps decoded answers during one pass of a single-threaded replay.
// Each client reads its own store, including when a pass reads an older snapshot.
type ReplayReads struct {
	kinds map[replayReadKind]*replayAnswers
	check *replayComparison
}

type replayReadKind struct {
	source *replayReadClient
	gvk    schema.GroupVersionKind
}

type replayAnswers struct {
	resource schema.GroupVersionResource
	objects  map[client.ObjectKey]client.Object
	lists    map[string]*replayList
}

type replayList struct {
	items   client.ObjectList
	changed map[client.ObjectKey]bool
}

// WithReplayReads keeps decoded reads from the private store New builds.
// The store's index and the test's read and write hooks still handle their own requests.
func WithReplayReads(reads *ReplayReads) Option {
	return optionFunc(func(c *config) { c.reads = reads })
}

// BeginPass starts keeping reads and returns the function that releases them at the end of the pass.
func (r *ReplayReads) BeginPass() func() {
	r.kinds = make(map[replayReadKind]*replayAnswers)
	return func() { r.kinds = nil }
}

// Client keeps the private store's reads for a pass. Send this store's writes through the returned client.
func (r *ReplayReads) Client(store client.WithWatch) client.WithWatch {
	return r.ClientForScriptedPass(store)
}

// ClientForExternalTracker reads the supplied store directly so it sees writes by other clients.
func (r *ReplayReads) ClientForExternalTracker(store client.WithWatch) client.WithWatch {
	return store
}

// New builds the tracker that orders this store's lists by namespace and name.
func (r *ReplayReads) privateClient(store client.WithWatch) client.WithWatch {
	return &replayReadClient{WithWatch: store, reads: r}
}

// ClientForScriptedPass keeps decoded reads until a write changes the same kind.
// All writes to this private store must go through the returned client.
func (r *ReplayReads) ClientForScriptedPass(store client.WithWatch) client.WithWatch {
	return &replayReadClient{WithWatch: store, reads: r, forgetAfterWrite: true}
}

type replayReadClient struct {
	client.WithWatch
	reads            *ReplayReads
	forgetAfterWrite bool
}

func (c *replayReadClient) answers(obj runtime.Object, list bool) *replayAnswers {
	if c.reads.kinds == nil {
		return nil
	}
	switch obj.(type) {
	case runtime.Unstructured, *metav1.PartialObjectMetadata, *metav1.PartialObjectMetadataList:
		return nil
	}
	gvk, err := c.GroupVersionKindFor(obj)
	if err != nil {
		return nil
	}
	if list {
		gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
	}
	key := replayReadKind{c, gvk}
	answers := c.reads.kinds[key]
	if answers == nil {
		resource, _ := meta.UnsafeGuessKindToResource(gvk)
		answers = &replayAnswers{resource: resource, objects: make(map[client.ObjectKey]client.Object), lists: make(map[string]*replayList)}
		c.reads.kinds[key] = answers
	}
	return answers
}

func (c *replayReadClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) (err error) {
	if check := c.reads.check; check != nil {
		check.gets++
		want := obj.DeepCopyObject().(client.Object)
		defer check.compare(obj, want, &err, c.WithWatch.Get(ctx, key, want, opts...))
	}
	answers := c.answers(obj, false)
	if answers == nil {
		return c.WithWatch.Get(ctx, key, obj, opts...)
	}
	if stored := answers.objects[key]; stored != nil && reflect.TypeOf(stored) == reflect.TypeOf(obj) {
		c.reads.check.reusedAnswer()
		copyInto(obj, stored)
		return nil
	}
	if err := c.WithWatch.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	answers.objects[key] = obj.DeepCopyObject().(client.Object)
	return nil
}

func (c *replayReadClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) (err error) {
	requested := (&client.ListOptions{}).ApplyOptions(opts)
	var observed *replayListComparison
	if check := c.reads.check; check != nil {
		check.lists++
		observed = &replayListComparison{}
		defer check.compareList(list, observed, &err)
	}
	read := func(dst client.ObjectList) error { return c.WithWatch.List(ctx, dst, requested) }
	direct := func() error {
		return observed.fromStore(list, read(list))
	}
	options := *requested
	if options.Raw != nil || options.Limit != 0 || options.Continue != "" || !canFilterReplayLabels(options.LabelSelector) {
		return direct()
	}
	answers := c.answers(list, true)
	if answers == nil || options.FieldSelector != nil {
		return direct()
	}
	if observed != nil {
		observed.want = list.DeepCopyObject().(client.ObjectList)
		observed.err = read(observed.want)
	}
	stored := answers.lists[options.Namespace]
	if stored != nil && reflect.TypeOf(stored.items) == reflect.TypeOf(list) && c.refreshList(ctx, answers, stored) {
		c.reads.check.reusedAnswer()
		reflect.ValueOf(list).Elem().Set(reflect.ValueOf(stored.items).Elem())
	} else {
		// The fake decodes all objects in the namespace before it applies a label selector.
		if err := c.WithWatch.List(ctx, list, client.InNamespace(options.Namespace)); err != nil {
			return err
		}
		if !answers.keepList(list, options.Namespace) {
			return direct()
		}
	}
	err = selectReplayList(list, options.LabelSelector)
	reflect.ValueOf(list).Elem().Set(reflect.ValueOf(list.DeepCopyObject()).Elem())
	return err
}

func (a *replayAnswers) keepList(list client.ObjectList, namespace string) bool {
	itemType, err := listItemType(list)
	if err != nil || !reflect.PointerTo(itemType).Implements(reflect.TypeFor[client.Object]()) {
		return false
	}
	// Keep the decoded items here. List gives the caller a deep copy of the items its labels select.
	value := reflect.ValueOf(list).Elem()
	storedValue := reflect.New(value.Type())
	storedValue.Elem().Set(value)
	stored := storedValue.Interface().(client.ObjectList)
	items, err := meta.ExtractList(stored)
	if err != nil {
		return false
	}
	for _, item := range items {
		obj := item.(client.Object)
		a.objects[client.ObjectKeyFromObject(obj)] = obj
	}
	a.lists[namespace] = &replayList{items: stored}
	return true
}

// Kubernetes requirement selectors only inspect labels. Let the store handle other
// selectors, which can keep the labels they see after List returns.
func canFilterReplayLabels(selector labels.Selector) bool {
	if wrapped, ok := selector.(client.MatchingLabelsSelector); ok {
		selector = wrapped.Selector
	}
	return selector == nil || reflect.TypeOf(selector) == reflect.TypeOf(labels.NewSelector()) || selector == labels.Nothing()
}

func selectReplayList(list client.ObjectList, selector labels.Selector) error {
	if selector == nil {
		return nil
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return err
	}
	selected := slices.DeleteFunc(items, func(item runtime.Object) bool {
		return !selector.Matches(labels.Set(item.(client.Object).GetLabels()))
	})
	if len(selected) == len(items) {
		return nil
	}
	return meta.SetList(list, selected)
}

func (c *replayReadClient) forget(obj client.Object) {
	c.invalidate(obj, false)
}

func (c *replayReadClient) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return c.afterWrite(obj, c.WithWatch.Create(ctx, obj, opts...))
}

func (c *replayReadClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.afterWrite(obj, c.WithWatch.Update(ctx, obj, opts...))
}

func (c *replayReadClient) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.afterWrite(obj, c.WithWatch.Patch(ctx, obj, patch, opts...))
}

func (c *replayReadClient) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return c.afterWrite(obj, c.WithWatch.Delete(ctx, obj, opts...))
}

func (c *replayReadClient) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	defer c.forget(obj)
	return c.WithWatch.DeleteAllOf(ctx, obj, opts...)
}

func (c *replayReadClient) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	defer clear(c.reads.kinds)
	return c.WithWatch.Apply(ctx, obj, opts...)
}

func (c *replayReadClient) Status() client.SubResourceWriter {
	return c.SubResource(statusSubresource)
}

func (c *replayReadClient) SubResource(name string) client.SubResourceClient {
	return &replaySubResource{SubResourceClient: c.WithWatch.SubResource(name), parent: c, name: name}
}

type replaySubResource struct {
	client.SubResourceClient
	parent *replayReadClient
	name   string
}

func (s *replaySubResource) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	defer s.parent.forget(obj)
	defer s.parent.forget(sub)
	return s.SubResourceClient.Create(ctx, obj, sub, opts...)
}

func (s *replaySubResource) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	options := (&client.SubResourceUpdateOptions{}).ApplyOptions(opts)
	if s.name == statusSubresource && options.SubResourceBody == nil {
		return s.parent.afterWrite(obj, s.SubResourceClient.Update(ctx, obj, options))
	}
	defer s.parent.forget(obj)
	if options.SubResourceBody != nil {
		defer s.parent.forget(options.SubResourceBody)
	}
	return s.SubResourceClient.Update(ctx, obj, options)
}

func (s *replaySubResource) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	options := (&client.SubResourcePatchOptions{}).ApplyOptions(opts)
	if s.name == statusSubresource && options.SubResourceBody == nil {
		return s.parent.afterWrite(obj, s.SubResourceClient.Patch(ctx, obj, patch, options))
	}
	defer s.parent.forget(obj)
	if options.SubResourceBody != nil {
		defer s.parent.forget(options.SubResourceBody)
	}
	return s.SubResourceClient.Patch(ctx, obj, patch, options)
}

func (s *replaySubResource) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	defer clear(s.parent.reads.kinds)
	return s.SubResourceClient.Apply(ctx, obj, opts...)
}
