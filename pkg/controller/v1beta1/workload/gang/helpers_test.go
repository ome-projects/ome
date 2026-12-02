package gang

import (
	"context"
	"errors"
	"fmt"
	"sort"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podgroup"
)

// The test reader returns stored PodGroups or the error from the API server.

// storedGroups answers a PodGroup list with the groups it holds, uncopied,
// so a count over a read through it is the inventory's own work and none
// of it the copy the informer makes of every group. It serves nothing
// else.
type storedGroups struct {
	groups []schedulingv1alpha1.PodGroup
	err    error
	lists  int
}

func (s *storedGroups) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return errors.New("stored groups: a read of one object")
}

func (s *storedGroups) List(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
	typed, ok := list.(*schedulingv1alpha1.PodGroupList)
	if !ok {
		return fmt.Errorf("stored groups: a list of %T", list)
	}
	s.lists++
	if s.err != nil {
		return s.err
	}
	typed.Items = s.groups
	return nil
}

// noPodGroupKind is the apiserver's answer to a list of a kind it does
// not serve.
func noPodGroupKind() error {
	return apierrors.NewNotFound(schema.GroupResource{Group: "scheduling.x-k8s.io", Resource: "podgroups"}, "")
}

// The reference reader builds its inventory one PodGroup at a time.

// grownInventory is the inventory's picture read the way a read that grows
// its maps and its entries one group at a time builds it, kept as the
// reference the sized read is held to: every listed object by name, the
// owner's by name again, and the owner's entries sorted by name.
type grownInventory struct {
	byName, ownedName map[string]*schedulingv1alpha1.PodGroup
	owned             []PodGroupInventoryEntry
}

func readGrowing(items []schedulingv1alpha1.PodGroup, ownerUID types.UID) grownInventory {
	g := grownInventory{byName: map[string]*schedulingv1alpha1.PodGroup{}, ownedName: map[string]*schedulingv1alpha1.PodGroup{}}
	for idx := range items {
		pg := &items[idx]
		g.byName[pg.Name] = pg
		if !podgroup.ControlledByUID(pg, ownerUID) {
			continue
		}
		g.ownedName[pg.Name] = pg
		entry := PodGroupInventoryEntry{Name: pg.Name, PodGroup: pg}
		if index, ok := podGroupIndex(pg); ok {
			entry.Index = index
			entry.IndexKnown = true
		}
		g.owned = append(g.owned, entry)
	}
	sort.Slice(g.owned, func(a, b int) bool { return g.owned[a].Name < g.owned[b].Name })
	return g
}
