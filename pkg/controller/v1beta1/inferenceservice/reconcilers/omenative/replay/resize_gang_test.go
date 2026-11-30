package replay

import (
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestResizePublishesTheGangReplacementsBesideNewSlots(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	s := strings.Replace(e.serviceWalk(), "engine: {replicas:", "engine: {workers: 1, replicas:", 1)
	s = strings.Replace(s, "engine: {current:", "engine: {nodeName: node-a, current:", 1)
	s += `  - tick: 3
  - tick: 4
    events:
      - member.held[released]: {component: engine}
  - tick: 5
`
	views := recreateViews(t, s)
	runGangTicks(t, s, func(d *driver, tick int) {
		if tick != 3 && tick != 4 {
			return
		}
		pass := resizeReplicaPass(t, d, e.component, tick == 3)
		pods, err := query.ListOMENativePodsByName(t.Context(), pass.objects, d.opts.Namespace, d.opts.ServiceName, types.ComponentEngine, false)
		if err != nil {
			t.Fatal(err)
		}
		next := views[tick]
		compareResizeGangPass(t, tick+1, pass.rows, recreateRows(t, next.Replicas[e.component]), pods, next.Pods[e.component])
	})
}

type resizeGangOperation struct {
	kind        v1beta1.InstanceOperationType
	step        string
	target      string
	replacement int32
}

func resizeGangOperations(rows []v1beta1.OMENativeInstanceStatus) map[int32]resizeGangOperation {
	operations := make(map[int32]resizeGangOperation)
	for _, row := range rows {
		op := row.Operation
		if op == nil {
			continue
		}
		replacement := int32(-1)
		if op.SurgeIndex != nil {
			replacement = *op.SurgeIndex
		}
		operations[row.Index] = resizeGangOperation{op.Type, op.Step, op.TargetRevision, replacement}
	}
	return operations
}

func compareResizeGangPass(t *testing.T, tick int, want, got []v1beta1.OMENativeInstanceStatus, native, service []*corev1.Pod) {
	t.Helper()
	t.Logf("tick %d: workload has %d rows and %d pods, service has %d rows and %d pods", tick, len(want), len(native), len(got), len(service))
	ops := resizeGangOperations(want)
	observed := resizeGangOperations(got)
	// Four replacements move the surge-target rows to 24-27: 48 old pods
	// plus 8 new gangs of two pods (10% of 36, rounded up).
	if tick == 4 && (len(native) != 64 || ops[0].replacement != 24 || ops[1].replacement != 25 || ops[2].replacement != 26 || ops[3].replacement != 27) {
		t.Fatalf("on release the replica has %d pods and operations %+v", len(native), ops)
	}
	if len(want) != len(got) || !maps.Equal(ops, observed) {
		t.Errorf("tick %d: replica has %d rows and operations %+v, service has %d rows and operations %+v", tick, len(want), ops, len(got), observed)
	}
	images := func(pods []*corev1.Pod) map[string]string {
		names := make(map[string]string)
		for _, pod := range pods {
			names[pod.Name] = pod.Spec.Containers[0].Image
		}
		return names
	}
	if !maps.Equal(images(native), images(service)) {
		t.Errorf("tick %d: replica has %d pods, service has %d", tick, len(native), len(service))
	}
}
