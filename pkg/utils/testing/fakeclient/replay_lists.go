package fakeclient

import (
	"context"
	"reflect"
	"slices"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A write can change status, field ownership or the object's lifetime.
// Read the stored result when a caller next asks for it.
func (c *replayReadClient) afterWrite(obj client.Object, err error) error {
	c.invalidate(obj, err == nil && !c.forgetAfterWrite && obj.GetName() != "")
	return err
}

// The store can accept two kinds for the same resource. A metadata-only object
// can also be readable by name while the store rejects a list of the full type.
func (c *replayReadClient) invalidate(obj client.Object, refreshLists bool) {
	if len(c.reads.kinds) == 0 {
		return
	}
	gvk, err := c.GroupVersionKindFor(obj)
	if err != nil {
		clear(c.reads.kinds)
		return
	}
	resource, _ := meta.UnsafeGuessKindToResource(gvk)
	if _, partial := obj.(*metav1.PartialObjectMetadata); partial {
		refreshLists = false
	}
	for kind, answers := range c.reads.kinds {
		if answers.resource != resource {
			continue
		}
		if refreshLists && kind.source == c && kind.gvk == gvk {
			answers.changed(client.ObjectKeyFromObject(obj))
		} else {
			delete(c.reads.kinds, kind)
		}
	}
}

func (a *replayAnswers) changed(key client.ObjectKey) {
	delete(a.objects, key)
	for namespace, list := range a.lists {
		if namespace == "" || namespace == key.Namespace {
			if list.changed == nil {
				list.changed = make(map[client.ObjectKey]bool)
			}
			list.changed[key] = true
		}
	}
}

func (c *replayReadClient) refreshList(ctx context.Context, a *replayAnswers, list *replayList) bool {
	if len(list.changed) == 0 {
		return true
	}
	items, err := meta.ExtractList(list.items)
	if err != nil || list.needsFullList(a, len(items)) {
		return false
	}
	itemType, err := listItemType(list.items)
	if err != nil {
		return false
	}
	items = slices.DeleteFunc(items, func(item runtime.Object) bool {
		return list.changed[client.ObjectKeyFromObject(item.(client.Object))]
	})
	for key := range list.changed {
		obj, err := c.currentObject(ctx, a, key, itemType)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return false
		}
		items = append(items, obj)
	}
	sort.Slice(items, func(i, j int) bool {
		return keyLess(client.ObjectKeyFromObject(items[i].(client.Object)), client.ObjectKeyFromObject(items[j].(client.Object)))
	})
	if err := meta.SetList(list.items, items); err != nil {
		return false
	}
	clear(list.changed)
	return true
}

// A full list costs one read when every item would need its own Get.
func (list *replayList) needsFullList(a *replayAnswers, length int) bool {
	unknown := 0
	for key := range list.changed {
		if a.objects[key] == nil {
			unknown++
		}
	}
	return unknown > 0 && unknown >= length
}

func (c *replayReadClient) currentObject(ctx context.Context, a *replayAnswers, key client.ObjectKey, itemType reflect.Type) (client.Object, error) {
	if obj := a.objects[key]; obj != nil && reflect.TypeOf(obj) == reflect.PointerTo(itemType) {
		return obj, nil
	}
	obj := reflect.New(itemType).Interface().(client.Object)
	if err := c.WithWatch.Get(ctx, key, obj); err != nil {
		return nil, err
	}
	a.objects[key] = obj
	return obj, nil
}
