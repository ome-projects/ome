//go:build kube137

package gangpack

import (
	"context"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"
)

// Kube137 uses the same placement and permit implementation as GangPack.
// Its Pod deletion hint distinguishes release of a nomination from capacity
// that the nominated Pod could not use before.
type Kube137 struct{ *GangPack }

// NewKube137 registers the plugin with the Kubernetes 1.37 scheduler.
func NewKube137(ctx context.Context, args runtime.Object, handle framework.Handle) (framework.Plugin, error) {
	plugin, err := New(ctx, args, handle)
	if err != nil {
		return nil, err
	}
	return &Kube137{plugin.(*GangPack)}, nil
}

func (g *Kube137) EventsToRegister(ctx context.Context) ([]framework.ClusterEventWithHint, error) {
	events, err := g.GangPack.EventsToRegister(ctx)
	for i, event := range events {
		if event.Event.Resource == framework.Pod && event.Event.ActionType&framework.Delete != 0 {
			events[i].QueueingHintFn = skipOwnNominationClear(event.QueueingHintFn)
		}
	}
	return events, err
}

func skipOwnNominationClear(next framework.QueueingHintFn) framework.QueueingHintFn {
	return func(logger klog.Logger, target *v1.Pod, oldObj, newObj interface{}) (framework.QueueingHint, error) {
		// Clearing a nomination on the current cached Pod emits a delete event.
		// It frees no capacity for that same unbound Pod.
		old, ok := oldObj.(*v1.Pod)
		if newObj == nil && ok && old != nil && target != nil && old.UID != "" && old.UID == target.UID &&
			old.Spec.NodeName == "" && old.Status.NominatedNodeName != "" {
			return framework.QueueSkip, nil
		}
		return next(logger, target, oldObj, newObj)
	}
}
