package replay

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestResizeSelectsFromTheLastPublishedCounts(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	loss := "      - member.capacityLost[oldRevision]: {component: decoder, index: 0}\n"
	ref := &instance.PodRef{Index: 0}
	fault := []instance.TimelineEvent{
		{ID: "pod.containersNotReady", Variant: "source", Args: instance.EventArgs{Pod: ref}},
		{ID: "endpoint.rotationOut", Variant: "source", Args: instance.EventArgs{Pod: ref}},
	}
	for _, prior := range []bool{false, true} {
		s := e.serviceWalk()
		walk := e.workloadWalk()
		// The workload ranks a scale-down by the pods that still serve,
		// so the Instance that lost readiness leaves whether the loss is
		// already published or staged beside the scale.
		want := int32(0)
		if prior {
			s = strings.Replace(s, "  - tick: 2", "    events:\n"+loss+"  - tick: 2", 1)
			walk.Timeline[0].Events = fault
		} else {
			s = strings.Replace(s, "      - replica.scale:", loss+"      - replica.scale:", 1)
			walk.Timeline[1].Events = append(walk.Timeline[1].Events, fault...)
		}
		at := func(rows []types.InstanceStatus) int32 {
			for _, r := range rows {
				if r.Operation != nil && r.Operation.Type == types.InstanceOperationDelete {
					return r.Index
				}
			}
			return -1
		}
		native := at(e.workloadViews(t, walk)[1].Rows)
		view := lastTick(t, s)
		got := at(v1beta1convert.InstanceStatusSliceToWorkload(recreateRows(t, view.Replicas[e.component])))
		if native != want || got != native {
			t.Errorf("readiness loss already published=%t: service deletes %d, workload deletes %d, want %d", prior, got, native, want)
		}
	}
}

func TestResizeUsesTheRunningRevisionOfEachGangMember(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	walk, s := resizeWithWorkers(e, 1)
	var seed strings.Builder
	seed.WriteString("decoder:\n      workloadResize: true\n      pods:\n")
	for i := range walk.Initial.Pods {
		p := &walk.Initial.Pods[i]
		if p.Index == 0 && p.Runner == types.RunnerWorker {
			p.PreviousImage = heldImage
		}
		fmt.Fprintf(&seed, "        - {index: %d, runner: %s, revision: %s, ready: true}\n", p.Index, p.Runner, p.PreviousImage)
	}
	s = strings.Replace(s, "decoder: {workloadResize: true}\n", seed.String(), 1)
	workloadViews := e.workloadViews(t, walk)
	serviceViews := recreateViews(t, s)
	group := query.BucketPodsByInstanceIdx(serviceViews[0].Pods[e.component])[0]
	checkResizeSeedImages(t, "workload", workloadViews[0].Pods[0])
	checkResizeSeedImages(t, "service", group)

	got := int32(-1)
	for _, row := range recreateRows(t, serviceViews[1].Replicas[e.component]) {
		if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationDelete {
			got = row.Index
		}
	}
	want := int32(-1)
	for _, row := range workloadViews[1].Rows {
		if row.Operation != nil && row.Operation.Type == types.InstanceOperationDelete {
			want = row.Index
		}
	}
	if want != 0 || got != want {
		t.Fatalf("the workload removed gang %d, the service removed gang %d", want, got)
	}
}

func checkResizeSeedImages(t *testing.T, driver string, pods []*corev1.Pod) {
	t.Helper()
	images := make(map[string]string)
	for _, pod := range pods {
		images[pod.Labels[query.LabelRunner]] = pod.Spec.Containers[0].Image
	}
	want := map[string]string{types.RunnerLeader: resizeImage, types.RunnerWorker: heldImage}
	if len(pods) != len(want) || !maps.Equal(images, want) {
		t.Errorf("%s starts gang 0 with runner images %v, want %v", driver, images, want)
	}
}

func resizeAcrossProtocols() (resizeExample, string) {
	e := resizeExample{v1beta1.DecoderComponent, 2, 4, 3, false}
	_, s := resizeWithWorkers(e, 1)
	s = strings.ReplaceAll(s, resizeImage, heldImage)
	s = strings.Replace(s, "    components:", "    pairingProtocol: pair-v2\n    revisionProtocols: {example.com/runner:v1: pair-v1}\n    components:", 1)
	var cfg strings.Builder
	cfg.WriteString("engine: {current: example.com/runner:v1, target: example.com/runner:v2}\n    decoder:\n      workloadResize: true\n      pods:\n")
	for idx := range 4 {
		for _, role := range []string{"leader", "worker"} {
			version := heldImage
			if idx == 0 {
				version = resizeImage
			}
			fmt.Fprintf(&cfg, "        - {index: %d, runner: %s, revision: %s, ready: true}\n", idx, role, version)
		}
	}
	s = strings.Replace(s, "decoder: {workloadResize: true}\n", cfg.String(), 1)
	s = strings.Replace(s, "      - replica.scale:", "      - member.capacityLost[oldRevision]: {component: decoder, index: 0, image: example.com/runner:v1, runner: worker, ordinal: 0}\n      - replica.scale:", 1)
	return e, s
}

func TestResizeKeepsTheOnlyDecoderItsPeerCanUse(t *testing.T) {
	e, s := resizeAcrossProtocols()
	for _, tc := range []struct {
		name, walk string
		index      int32
	}{
		{"two protocols", s, 3}, {"one protocol", strings.ReplaceAll(s, "pair-v1", "pair-v2"), 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, pass := replicaBeforeResizeRead(t, tc.walk, e)
			native := resizeDeleteIndex(pass.rows)
			service := resizeDeleteIndex(recreateRows(t, lastTick(t, tc.walk).Replicas[e.component]))
			if native != tc.index || service != native {
				t.Fatalf("replica deletes index %d, service deletes %d, expected %d", native, service, tc.index)
			}
		})
	}
}

func resizeDeleteIndex(rows []v1beta1.OMENativeInstanceStatus) int32 {
	for _, row := range rows {
		if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationDelete {
			return row.Index
		}
	}
	return -1
}
