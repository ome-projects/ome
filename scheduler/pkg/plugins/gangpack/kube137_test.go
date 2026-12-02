//go:build kube137

package gangpack

import (
	"context"
	"testing"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/klog/v2"
	"k8s.io/kube-scheduler/framework"
)

func TestKube137CapacityHint(t *testing.T) {
	target := gangGPUPod("team", "gang", "4")
	target.UID = "worker"
	plugin := &Kube137{&GangPack{}}
	events, err := plugin.EventsToRegister(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var hint framework.QueueingHintFn
	for _, event := range events {
		if event.Event.Resource == framework.Pod && event.Event.ActionType&framework.Delete != 0 {
			hint = event.QueueingHintFn
		}
	}
	if hint == nil {
		t.Fatal("no Pod deletion hint registered")
	}
	for _, tc := range []struct {
		name, uid, assigned, nominated string
		update                         bool
		want                           framework.QueueingHint
	}{
		{"own nomination cleared", "worker", "", "node", false, framework.QueueSkip},
		{"sibling nomination cleared", "sibling", "", "node", false, framework.Queue},
		{"bound capacity freed", "worker", "node", "", false, framework.Queue},
		{"own requests scaled down", "worker", "", "node", true, framework.Queue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := target.DeepCopy()
			old.UID = types.UID(tc.uid)
			old.Spec.NodeName = tc.assigned
			old.Status.NominatedNodeName = tc.nominated
			var newObj any
			if tc.update {
				newObj = target.DeepCopy()
			}
			got, err := hint(klog.Background(), target, old, newObj)
			if err != nil || got != tc.want {
				t.Fatalf("hint = %v, %v; want %v", got, err, tc.want)
			}
		})
	}
}
