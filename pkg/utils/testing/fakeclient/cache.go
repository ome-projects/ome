package fakeclient

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/selection"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/apiutil"
)

// Cache answers reads the way the manager's informer cache answers a
// controller, and writes through to the store it fronts. A Get is one deep
// copy of the stored object. A List keeps the kind's objects that match the
// namespace, the label selector and the field indexes handed in, then deep
// copies the matches; nothing is serialized, so a read costs what it costs
// the manager. Writes go to the base client and the copy the Cache holds
// follows each write at once, so a reconciler that reads and writes through
// one Cache sees its own writes on its next read. A kind is loaded from base
// the first time the Cache reads it; a write that reaches base by another
// path after that is not seen.
//
// Operations counts every call by verb and kind: reads as served from the
// cache, writes as requests the apiserver would serve.
type Cache struct {
	client.WithWatch
	scheme  *runtime.Scheme
	indexes map[schema.GroupVersionKind]map[string]client.IndexerFunc
	ops     *Operations

	mu    sync.Mutex
	kinds map[schema.GroupVersionKind]*kindStore
}

// kindStore holds one kind's objects by key, with the keys kept sorted by
// namespace then name so a List answers in one order every time. byIndex is
// the kind's stored field index, field to value to keys in key order, built
// when the kind loads and rebuilt on every write: a field-selector list
// looks its value up instead of evaluating the extractor on every object,
// as the manager's cache does.
type kindStore struct {
	keys    []client.ObjectKey
	byKey   map[client.ObjectKey]client.Object
	byIndex map[string]map[string][]client.ObjectKey
}

// Cached fronts base with a Cache that counts into ops. Only WithIndex options
// are accepted: the store, its scheme and its behaviours are base's.
func Cached(t testing.TB, base client.WithWatch, ops *Operations, opts ...Option) *Cache {
	t.Helper()
	cfg := collect(opts)
	if cfg.scheme != nil || len(cfg.types)+len(cfg.objects)+len(cfg.status)+len(cfg.raw)+len(cfg.observers)+len(cfg.failures)+len(cfg.stale) > 0 {
		t.Fatalf("fakeclient: Cached accepts WithIndex only; the store and its behaviours are base's")
	}
	if ops == nil {
		ops = NewOperations()
	}
	c := &Cache{
		WithWatch: base,
		scheme:    base.Scheme(),
		indexes:   map[schema.GroupVersionKind]map[string]client.IndexerFunc{},
		ops:       ops,
		kinds:     map[schema.GroupVersionKind]*kindStore{},
	}
	for _, ix := range cfg.indexes {
		gvk, err := apiutil.GVKForObject(ix.obj, c.scheme)
		if err != nil {
			t.Fatalf("fakeclient: Cached: index %s: %v", ix.field, err)
		}
		if c.indexes[gvk] == nil {
			c.indexes[gvk] = map[string]client.IndexerFunc{}
		}
		c.indexes[gvk][ix.field] = ix.extract
	}
	return c
}

// Operations returns the counter the Cache counts into.
func (c *Cache) Operations() *Operations { return c.ops }

// Get answers from the cached copy: one deep copy, no serialization.
func (c *Cache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	gvk, err := apiutil.GVKForObject(obj, c.scheme)
	if err != nil {
		return err
	}
	c.ops.add(false, "get", gvk.Kind)
	options := client.GetOptions{}
	options.ApplyOptions(opts)
	c.mu.Lock()
	defer c.mu.Unlock()
	store, err := c.kindLocked(ctx, gvk)
	if err != nil {
		return err
	}
	stored, ok := store.byKey[key]
	if !ok {
		plural, _ := meta.UnsafeGuessKindToResource(gvk)
		return apierrors.NewNotFound(plural.GroupResource(), key.Name)
	}
	if options.UnsafeDisableDeepCopy != nil && *options.UnsafeDisableDeepCopy {
		reflect.ValueOf(obj).Elem().Set(reflect.ValueOf(stored).Elem())
	} else {
		copyInto(obj, stored)
	}
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	return nil
}

// List keeps the kind's objects the options select and deep copies them, in
// key order.
func (c *Cache) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	listGVK, err := apiutil.GVKForObject(list, c.scheme)
	if err != nil {
		return err
	}
	gvk := listGVK
	gvk.Kind = strings.TrimSuffix(gvk.Kind, "List")
	c.ops.add(false, "list", gvk.Kind)
	options := client.ListOptions{}
	options.ApplyOptions(opts)
	fields, err := c.fieldMatchers(gvk, &options)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	store, err := c.kindLocked(ctx, gvk)
	if err != nil {
		return err
	}
	keys := store.keys
	if len(fields) > 0 {
		keys = indexedKeys(store, fields)
	}
	var items []runtime.Object
	for _, key := range keys {
		obj := store.byKey[key]
		if !selected(obj, &options) {
			continue
		}
		if options.UnsafeDisableDeepCopy != nil && *options.UnsafeDisableDeepCopy {
			items = append(items, obj)
			continue
		}
		items = append(items, obj.DeepCopyObject())
	}
	if err := meta.SetList(list, items); err != nil {
		return err
	}
	list.GetObjectKind().SetGroupVersionKind(listGVK)
	return nil
}

// fieldMatcher is one field selector requirement the kind's index holds:
// the field and the value a match carries.
type fieldMatcher struct {
	field string
	value string
}

// fieldMatchers checks the field selector against the kind's indexes and
// records the values a match carries. A field with no index is the error
// the manager's cache returns, so callers that fall back to a label
// selector on that error do here too.
func (c *Cache) fieldMatchers(gvk schema.GroupVersionKind, options *client.ListOptions) ([]fieldMatcher, error) {
	if options.FieldSelector == nil {
		return nil, nil
	}
	var matchers []fieldMatcher
	for _, req := range options.FieldSelector.Requirements() {
		if req.Operator != selection.Equals && req.Operator != selection.DoubleEquals {
			return nil, fmt.Errorf("fakeclient: Cache: field selector operator %q is not supported", req.Operator)
		}
		if _, ok := c.indexes[gvk][req.Field]; !ok {
			return nil, fmt.Errorf("index with name %s does not exist", req.Field)
		}
		matchers = append(matchers, fieldMatcher{field: req.Field, value: req.Value})
	}
	return matchers, nil
}

// indexedKeys lists the keys carrying every indexed value the options ask
// for, in key order, straight from the kind's stored index.
func indexedKeys(store *kindStore, fields []fieldMatcher) []client.ObjectKey {
	first := store.byIndex[fields[0].field][fields[0].value]
	if len(fields) == 1 {
		return first
	}
	out := make([]client.ObjectKey, 0, len(first))
keys:
	for _, key := range first {
		for _, f := range fields[1:] {
			if !slices.Contains(store.byIndex[f.field][f.value], key) {
				continue keys
			}
		}
		out = append(out, key)
	}
	return out
}

// selected says whether obj is in the namespace and matches the labels.
// Indexed values are not checked here: a field-selector list takes its keys
// from the kind's stored index, as the manager's cache does.
func selected(obj client.Object, options *client.ListOptions) bool {
	if options.Namespace != "" && obj.GetNamespace() != options.Namespace {
		return false
	}
	if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(obj.GetLabels())) {
		return false
	}
	return true
}

// buildIndex visits objects in key order. Each object appears once under
// each value it supplies, even when two of its fields share that value.
func buildIndex(store *kindStore, extractors map[string]client.IndexerFunc) {
	store.byIndex = make(map[string]map[string][]client.ObjectKey, len(extractors))
	for field := range extractors {
		store.byIndex[field] = map[string][]client.ObjectKey{}
	}
	for _, key := range store.keys {
		obj := store.byKey[key]
		for field, extract := range extractors {
			values := store.byIndex[field]
			for _, value := range extract(obj) {
				keys := values[value]
				if len(keys) > 0 && keys[len(keys)-1] == key {
					continue
				}
				values[value] = append(keys, key)
			}
		}
	}
}

// kindLocked returns the kind's store, loading it from base on the first
// read. The caller holds c.mu.
func (c *Cache) kindLocked(ctx context.Context, gvk schema.GroupVersionKind) (*kindStore, error) {
	if store, ok := c.kinds[gvk]; ok {
		return store, nil
	}
	listGVK := gvk
	listGVK.Kind += "List"
	obj, err := c.scheme.New(listGVK)
	if err != nil {
		return nil, fmt.Errorf("fakeclient: Cache: no list type for %s: %w", gvk, err)
	}
	list, ok := obj.(client.ObjectList)
	if !ok {
		return nil, fmt.Errorf("fakeclient: Cache: %s is not an object list", listGVK)
	}
	if err := c.WithWatch.List(ctx, list); err != nil {
		return nil, err
	}
	items, err := meta.ExtractList(list)
	if err != nil {
		return nil, err
	}
	store := &kindStore{byKey: make(map[client.ObjectKey]client.Object, len(items))}
	for _, item := range items {
		o, ok := item.(client.Object)
		if !ok {
			return nil, fmt.Errorf("fakeclient: Cache: %T is not an object", item)
		}
		store.put(o)
	}
	buildIndex(store, c.indexes[gvk])
	c.kinds[gvk] = store
	return store, nil
}

func keyLess(a, b client.ObjectKey) bool {
	if a.Namespace != b.Namespace {
		return a.Namespace < b.Namespace
	}
	return a.Name < b.Name
}

func (s *kindStore) put(obj client.Object) {
	key := client.ObjectKeyFromObject(obj)
	if _, ok := s.byKey[key]; !ok {
		i := sort.Search(len(s.keys), func(i int) bool { return !keyLess(s.keys[i], key) })
		s.keys = slices.Insert(s.keys, i, key)
	}
	s.byKey[key] = obj
}

func (s *kindStore) remove(key client.ObjectKey) {
	if _, ok := s.byKey[key]; !ok {
		return
	}
	delete(s.byKey, key)
	i := sort.Search(len(s.keys), func(i int) bool { return !keyLess(s.keys[i], key) })
	s.keys = slices.Delete(s.keys, i, i+1)
}

// refresh replaces the cached copy of obj with what base holds after a
// write, or removes it when base no longer has it. A kind no read has
// loaded yet is left alone: its first read loads it.
func (c *Cache) refresh(ctx context.Context, obj client.Object) error {
	gvk, err := apiutil.GVKForObject(obj, c.scheme)
	if err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	store, ok := c.kinds[gvk]
	if !ok {
		return nil
	}
	key := client.ObjectKeyFromObject(obj)
	fresh := reflect.New(reflect.TypeOf(obj).Elem()).Interface().(client.Object)
	switch err := c.WithWatch.Get(ctx, key, fresh); {
	case apierrors.IsNotFound(err):
		store.remove(key)
	case err != nil:
		return err
	default:
		store.put(fresh)
	}
	buildIndex(store, c.indexes[gvk])
	return nil
}

// forgetAll drops every loaded kind, so the next read of each loads it
// again from base. It follows a write whose objects the Cache cannot name.
func (c *Cache) forgetAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.kinds = map[schema.GroupVersionKind]*kindStore{}
}

func (c *Cache) write(ctx context.Context, verb string, obj client.Object, do func() error) error {
	gvk, err := apiutil.GVKForObject(obj, c.scheme)
	if err != nil {
		return err
	}
	c.ops.add(true, verb, gvk.Kind)
	if err := do(); err != nil {
		return err
	}
	return c.refresh(ctx, obj)
}

func (c *Cache) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	return c.write(ctx, "create", obj, func() error { return c.WithWatch.Create(ctx, obj, opts...) })
}

func (c *Cache) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	return c.write(ctx, "update", obj, func() error { return c.WithWatch.Update(ctx, obj, opts...) })
}

func (c *Cache) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	return c.write(ctx, "patch", obj, func() error { return c.WithWatch.Patch(ctx, obj, patch, opts...) })
}

func (c *Cache) Delete(ctx context.Context, obj client.Object, opts ...client.DeleteOption) error {
	return c.write(ctx, "delete", obj, func() error { return c.WithWatch.Delete(ctx, obj, opts...) })
}

func (c *Cache) DeleteAllOf(ctx context.Context, obj client.Object, opts ...client.DeleteAllOfOption) error {
	gvk, err := apiutil.GVKForObject(obj, c.scheme)
	if err != nil {
		return err
	}
	c.ops.add(true, "deleteallof", gvk.Kind)
	if err := c.WithWatch.DeleteAllOf(ctx, obj, opts...); err != nil {
		return err
	}
	c.forgetAll()
	return nil
}

func (c *Cache) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.ApplyOption) error {
	c.ops.add(true, "apply", applyKind(obj))
	if err := c.WithWatch.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	c.forgetAll()
	return nil
}

// applyKind names an apply configuration's kind when it carries one.
func applyKind(obj runtime.ApplyConfiguration) string {
	if kinded, ok := obj.(interface{ GetKind() *string }); ok {
		if kind := kinded.GetKind(); kind != nil {
			return *kind
		}
	}
	return "Unknown"
}

// Status writes the status subresource through base and refreshes the copy.
func (c *Cache) Status() client.SubResourceWriter {
	return &cacheSubResource{cache: c, name: "status", inner: c.WithWatch.SubResource("status")}
}

// SubResource reads a subresource from base and writes it through base.
func (c *Cache) SubResource(name string) client.SubResourceClient {
	return &cacheSubResource{cache: c, name: name, inner: c.WithWatch.SubResource(name)}
}

type cacheSubResource struct {
	cache *Cache
	name  string
	inner client.SubResourceClient
}

func (s *cacheSubResource) Get(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceGetOption) error {
	gvk, err := apiutil.GVKForObject(obj, s.cache.scheme)
	if err != nil {
		return err
	}
	s.cache.ops.add(true, s.name+"-get", gvk.Kind)
	return s.inner.Get(ctx, obj, sub, opts...)
}

func (s *cacheSubResource) Create(ctx context.Context, obj, sub client.Object, opts ...client.SubResourceCreateOption) error {
	return s.cache.write(ctx, s.name+"-create", obj, func() error { return s.inner.Create(ctx, obj, sub, opts...) })
}

func (s *cacheSubResource) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return s.cache.write(ctx, s.name+"-update", obj, func() error { return s.inner.Update(ctx, obj, opts...) })
}

func (s *cacheSubResource) Patch(ctx context.Context, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	return s.cache.write(ctx, s.name+"-patch", obj, func() error { return s.inner.Patch(ctx, obj, patch, opts...) })
}

func (s *cacheSubResource) Apply(ctx context.Context, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
	s.cache.ops.add(true, s.name+"-apply", applyKind(obj))
	if err := s.inner.Apply(ctx, obj, opts...); err != nil {
		return err
	}
	s.cache.forgetAll()
	return nil
}

// Operations counts client calls by verb and kind, under "verb/Kind" keys.
// Reads a Cache serves are kept apart from the requests an apiserver would
// serve: every write, every subresource read, and every read through a
// CountingReader.
type Operations struct {
	mu        sync.Mutex
	cache     map[string]int
	apiserver map[string]int
}

// NewOperations returns an empty counter.
func NewOperations() *Operations {
	return &Operations{cache: map[string]int{}, apiserver: map[string]int{}}
}

func (o *Operations) add(apiserver bool, verb, kind string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if apiserver {
		o.apiserver[verb+"/"+kind]++
		return
	}
	o.cache[verb+"/"+kind]++
}

// Cache returns the reads served from the cache since the last Reset.
func (o *Operations) Cache() map[string]int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return copyCounts(o.cache)
}

// APIServer returns the requests the apiserver would have served since the
// last Reset.
func (o *Operations) APIServer() map[string]int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return copyCounts(o.apiserver)
}

// Reset forgets every count.
func (o *Operations) Reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.cache = map[string]int{}
	o.apiserver = map[string]int{}
}

func copyCounts(m map[string]int) map[string]int {
	out := make(map[string]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// CountingReader counts the reads of a live reader, such as the manager's
// API reader, as requests the apiserver serves.
func CountingReader(r client.Reader, ops *Operations) client.Reader {
	return &countingReader{Reader: r, ops: ops}
}

type countingReader struct {
	client.Reader
	ops *Operations
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	r.ops.add(true, "get", kindName(obj))
	return r.Reader.Get(ctx, key, obj, opts...)
}

func (r *countingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	r.ops.add(true, "list", strings.TrimSuffix(kindName(list), "List"))
	return r.Reader.List(ctx, list, opts...)
}

// kindName is the Go type name of an object, which is its kind for every
// typed object.
func kindName(obj runtime.Object) string {
	t := reflect.TypeOf(obj)
	for t != nil && t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	if t == nil {
		return "Unknown"
	}
	return t.Name()
}
