package replay

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
)

func TestResizeReadsAvailabilityFromTheComponentEndpoints(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	for _, tc := range []struct {
		name   string
		listed bool
		want   int32
	}{
		{"endpoints pending", false, 0},
		{"eight pods listed", true, e.decode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			walk := e.serviceWalk()
			if tc.listed {
				walk = strings.Replace(walk, "workloadResize: true", "workloadResize: true, headlessEndpoints: true", 1)
			}
			_, pass := replicaBeforeResizeRead(t, walk, e)
			ir := lastTick(t, walk).Replicas[e.component]
			if pass.status.ReadyReplicas != e.decode || ir.Status.ReadyReplicas != e.decode {
				t.Fatal("the original eight decoder pods must still be Ready")
			}
			if pass.status.AvailableReplicas != tc.want || ir.Status.AvailableReplicas != pass.status.AvailableReplicas {
				t.Errorf("available decoders: replica %d, service %d, want %d", pass.status.AvailableReplicas, ir.Status.AvailableReplicas, tc.want)
			}
			rows := recreateRows(t, ir)
			if len(rows) != len(pass.rows) {
				t.Fatalf("the service has %d decoder rows, the replica has %d", len(rows), len(pass.rows))
			}
			for i, row := range rows {
				want := pass.rows[i]
				if row.Index != want.Index || row.AvailablePodCount != want.AvailablePodCount {
					t.Errorf("decoder %d has %d available pods, replica row %d has %d", row.Index, row.AvailablePodCount, want.Index, want.AvailablePodCount)
				}
			}
		})
	}
}

func TestResizePublishesPodAdmission(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	walk := e.workloadWalk()
	walk.Timeline = append(walk.Timeline, instance.Tick{Tick: 3})
	workload := e.workloadViews(t, walk)[2]
	v := lastTick(t, e.serviceWalk()+"  - tick: 3\n")
	pods := workload.Pods[e.decode]
	if len(pods) != 1 || workload.Rows[e.decode].PodCount != 1 {
		t.Fatal("the workload must already have published the ninth decoder")
	}
	counts, _ := status.CountersForInstance(pods, nil, status.AvailabilityWindow{}, nil)
	row := recreateRows(t, v.Replicas[e.component])[e.decode]
	if !counts.Admitted || row.Admitted != counts.Admitted {
		t.Errorf("tick 3: the ninth decoder has %d scheduling gates, workload publishes admitted=%t, service publishes admitted=%t", len(pods[0].Spec.SchedulingGates), counts.Admitted, row.Admitted)
	}
}

func TestResizeAdmissionNeedsEveryObservedPodToClearItsGates(t *testing.T) {
	rows := []v1beta1.OMENativeInstanceStatus{{Index: 8, Admitted: true}}
	pods := map[int32][]*corev1.Pod{}
	publishResizeAdmission(rows, pods)
	if rows[0].Admitted {
		t.Fatal("the ninth Instance has no pods")
	}

	worker := &corev1.Pod{Spec: corev1.PodSpec{SchedulingGates: []corev1.PodSchedulingGate{{Name: "example.com/admission"}}}}
	pods[8] = []*corev1.Pod{{}, worker}
	publishResizeAdmission(rows, pods)
	if rows[0].Admitted {
		t.Fatal("the worker still has a scheduling gate")
	}
	worker.Spec.SchedulingGates = nil
	publishResizeAdmission(rows, pods)
	if !rows[0].Admitted {
		t.Fatal("both pods have cleared their scheduling gates")
	}
}
