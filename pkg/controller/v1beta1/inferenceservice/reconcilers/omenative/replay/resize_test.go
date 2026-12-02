package replay

import (
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	instance "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type resizeExample struct {
	component       v1beta1.ComponentType
	prefill, decode int32
	to              int32
	held            bool
}

func (e resizeExample) budgets() (strategy, surge, unavailable string) {
	if e.component == v1beta1.DecoderComponent && e.to > e.decode {
		return "RecreatePod", "0", "10%"
	}
	return "SurgeThenDrain", "10%", "0"
}

const resizeImage = "example.com/runner:v1"

const heldImage = "example.com/runner:v2"

func (e resizeExample) serviceWalk() string {
	strategy, surge, unavailable := e.budgets()
	image := resizeImage
	replicas := fmt.Sprintf("  replicas:\n    %s: {workloadResize: true}\n", e.component)
	var holds string
	if e.held {
		image = heldImage
		states := fmt.Sprintf("{current: %s, target: %s}", resizeImage, heldImage)
		replicas = fmt.Sprintf("  replicas:\n    engine: {current: %s, target: %s, workloadResize: true}\n    decoder: %s\n", resizeImage, heldImage, states)
		holds = "    events:\n      - member.held[set]: {component: engine, attempts: 3}\n      - member.held[set]: {component: decoder, attempts: 3}\n"
	}
	return fmt.Sprintf(`scenario: service-reads-a-resize
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: %d, image: %s, externalScaler: true, updateStrategy: &strategy {type: %s, rollingUpdate: &budgets {maxSurge: %q, maxUnavailable: %q}}}
      decoder: {replicas: %d, image: %s, externalScaler: true, updateStrategy: *strategy}
    groups:
      - components: [engine, decoder]
        rollingUpdate: *budgets
%stimeline:
  - tick: 1
%s  - tick: 2
    events:
      - replica.scale: {component: %s, to: %d}
      - clock.advance: 3s
`, e.prefill, image, strategy, surge, unavailable, e.decode, image, replicas, holds, e.component, e.to)
}

type resizeReading struct {
	desired                      int32
	pods, creates, deletes, rows int
}

func readResize(desired int32, pods int, rows []types.InstanceStatus) resizeReading {
	r := resizeReading{desired: desired, pods: pods, rows: len(rows)}
	for _, row := range rows {
		if row.Operation == nil {
			continue
		}
		switch row.Operation.Type {
		case types.InstanceOperationCreate:
			r.creates++
		case types.InstanceOperationDelete:
			r.deletes++
		}
	}
	return r
}

func (e resizeExample) workloadWalk() instance.Scenario {
	n := e.decode
	if e.component == v1beta1.EngineComponent {
		n = e.prefill
	}
	strategy, surge, unavailable := e.budgets()
	seed := instance.Initial{Spec: instance.SpecState{
		Replicas: n, Image: resizeImage, Strategy: strategy, MaxSurge: surge, MaxUnavailable: unavailable,
	}, Config: instance.ConfigState{GroupMaxUnavailable: unavailable}}
	if e.held {
		seed.Spec.Image = heldImage
		seed.CurrentRevision = resizeImage
		seed.RetryBlocks = []instance.RetryBlockSpec{{Revision: "current", State: "Held", AttemptsStarted: 3}}
	}
	for i := range n {
		seed.Rows = append(seed.Rows, instance.RowSpec{Index: i, Phase: "Ready", RunningRevision: resizeImage, ReadySince: "0s"})
		seed.Pods = append(seed.Pods, instance.PodSpec{Index: i, PreviousImage: resizeImage, Ready: true, Serving: true, Routed: true})
	}
	return instance.Scenario{Scenario: "workload-reads-a-resize", Initial: seed, Timeline: []instance.Tick{
		{Tick: 1},
		{Tick: 2, Events: []instance.TimelineEvent{
			{ID: instance.ReplicaScale, Args: instance.EventArgs{To: ptr.To(e.to)}},
			{ID: "clock.advance", Args: instance.EventArgs{Duration: "3s"}},
		}},
	}}
}

func (e resizeExample) workloadViews(t *testing.T, walk instance.Scenario) []instance.TickView {
	t.Helper()
	var views []instance.TickView
	opts := instance.DefaultOptions()
	opts.Component = types.ComponentType(e.component)
	opts.Observer = func(v instance.TickView) { views = append(views, v) }
	if _, err := instance.Run(t.Context(), &walk, opts); err != nil {
		t.Fatal(err)
	}
	return views
}

func workloadReading(v instance.TickView) resizeReading {
	var pods int
	for _, siblings := range v.Pods {
		pods += len(siblings)
	}
	return readResize(v.Spec.Replicas, pods, v.Rows)
}

func (e resizeExample) serviceReading(t *testing.T, v TickView) resizeReading {
	t.Helper()
	ir := v.Replicas[e.component]
	rows := v1beta1convert.InstanceStatusSliceToWorkload(recreateRows(t, ir))
	return readResize(*ir.Spec.Replicas, len(v.Pods[e.component]), rows)
}

func TestServiceReadsTheWorkloadDuringResize(t *testing.T) {
	for _, tt := range []struct {
		name string
		resizeExample
		want resizeReading
	}{
		{"departing decoder", resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}, resizeReading{3, 4, 0, 1, 4}},
		{"new decoder", resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}, resizeReading{9, 9, 1, 0, 9}},
		{"held prefill", resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}, resizeReading{36, 24, 0, 0, 24}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			native := workloadReading(tt.workloadViews(t, tt.workloadWalk())[1])
			if native != tt.want {
				t.Fatalf("workload pass %+v, want %+v", native, tt.want)
			}
			got := tt.serviceReading(t, lastTick(t, tt.serviceWalk()))
			t.Logf("workload %+v, service %+v", native, got)
			if got != native {
				t.Errorf("the first service read differs from the workload pass")
			}
		})
	}
}

func TestResizeClosesTheDeleteAfterItsPodLeaves(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	walk := e.workloadWalk()
	ref := &instance.PodRef{Index: 3}
	walk.Timeline = append(walk.Timeline,
		instance.Tick{Tick: 3, Events: []instance.TimelineEvent{{ID: "endpoint.rotationOut", Variant: "source", Args: instance.EventArgs{Pod: ref}}}},
		instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "pod.deleted", Variant: "source", Args: instance.EventArgs{Pod: ref}}}},
	)
	native := e.workloadViews(t, walk)
	s := strings.Replace(e.serviceWalk(), "{workloadResize: true}", "{workloadResize: true, nodeName: node-a}", 1)
	views := recreateViews(t, s+`  - tick: 3
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 3, gracePeriodSeconds: 30}
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 3, gone: true}
`)
	for i, v := range views {
		if got, want := e.serviceReading(t, v), workloadReading(native[i]); got != want {
			t.Fatalf("tick %d: service %+v, workload %+v", v.Tick, got, want)
		}
	}
	if elapsed := views[1].Now.Sub(views[0].Now); elapsed != 3*time.Second {
		t.Fatalf("first read after the write at %s", elapsed)
	}
	for _, i := range []int{1, 2} {
		row := recreateRows(t, views[i].Replicas[e.component])[3]
		pod := views[i].Pods[e.component][3]
		want := native[i].Pods[3][0]
		if row.Index != 3 || row.Phase != v1beta1.OMENativeInstanceDeleting || row.Operation == nil || row.Operation.Step != types.DeleteStepDrain ||
			pod.UID != views[0].Pods[e.component][3].UID || pod.DeletionTimestamp.IsZero() != want.DeletionTimestamp.IsZero() ||
			podreadiness.IsServing(pod) != podreadiness.IsServing(want) {
			t.Fatalf("tick %d: departing row %+v, pod %s serving=%t deletion=%v", views[i].Tick, row, pod.Name, podreadiness.IsServing(pod), pod.DeletionTimestamp)
		}
	}
	for i, pod := range views[3].Pods[e.component] {
		if pod.UID != views[0].Pods[e.component][i].UID {
			t.Errorf("survivor %s changed UID", pod.Name)
		}
	}
}

func TestResizeLetsTheServiceReadBeforeTheWorkloadStarts(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	native := e.workloadViews(t, e.workloadWalk())
	views := recreateViews(t, e.serviceWalk()+`      - ir.stale: {component: decoder, lag: status}
  - tick: 3
`)
	before := workloadReading(native[0])
	before.desired = e.to
	if got := e.serviceReading(t, views[1]); got != before {
		t.Fatalf("service-first read %+v, want %+v", got, before)
	}
	if got, want := e.serviceReading(t, views[2]), workloadReading(native[1]); got != want {
		t.Fatalf("next read %+v, workload %+v", got, want)
	}
	checkResizeCreates(t, views[2], e.component, e.decode, e.to, resizeImage)
}

func TestResizeStartsEmptySlotsWhenTheHeldRevisionIsReleased(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	views := recreateViews(t, e.serviceWalk()+`  - tick: 3
  - tick: 4
    events:
      - member.held[released]: {component: engine}
  - tick: 5
`)
	if got := e.serviceReading(t, views[2]); got != (resizeReading{36, 24, 0, 0, 24}) {
		t.Fatalf("another read while held: %+v", got)
	}
	walk := e.workloadWalk()
	walk.Initial.RetryBlocks = nil
	walk.Initial.Spec.Replicas = e.to
	native := e.workloadViews(t, walk)[0]
	for i := e.prefill; i < e.to; i++ {
		if pods := native.Pods[i]; len(pods) != 1 || pods[0].Spec.Containers[0].Image != heldImage {
			t.Fatalf("workload with the retry record cleared: index %d has %d pods", i, len(pods))
		}
	}
	// Release opens the whole surge budget beside the new slots: 24 old
	// pods, 12 new pods and 4 replacements (10% of 36, rounded up).
	for _, v := range views[3:] {
		if got := e.serviceReading(t, v); got != (resizeReading{36, 40, 12, 0, 36}) {
			t.Fatalf("tick %d: after release %+v", v.Tick, got)
		}
		checkResizeCreates(t, v, e.component, e.prefill, e.to, heldImage)
	}
}

func TestResizeReleaseCountsEachReplacementOnce(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	views := recreateViews(t, e.serviceWalk()+`  - tick: 3
  - tick: 4
    events:
      - member.held[released]: {component: engine}
`)
	v := views[3]
	rows := recreateRows(t, v.Replicas[e.component])
	var started []int32
	for _, row := range rows {
		if row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate {
			continue
		}
		started = append(started, row.Index)
		if row.Operation.Step != types.UpdateStepSurge {
			t.Fatalf("tick %d: replacement on row %d at step %s", v.Tick, row.Index, row.Operation.Step)
		}
	}
	slices.Sort(started)
	if want := []int32{0, 1, 2, 3}; !slices.Equal(started, want) {
		t.Fatalf("tick %d: release admitted replacements for engines %v, want %v", v.Tick, started, want)
	}
	if got := e.serviceReading(t, v); got != (resizeReading{36, 40, 12, 0, 36}) {
		t.Fatalf("tick %d: after release %+v", v.Tick, got)
	}
}

func checkResizeCreates(t *testing.T, v TickView, component v1beta1.ComponentType, start, end int32, image string) {
	t.Helper()
	pods := query.BucketPodsByInstanceIdx(v.Pods[component])
	rows := recreateRows(t, v.Replicas[component])
	for i := start; i < end; i++ {
		if int(i) >= len(rows) {
			t.Fatalf("tick %d: expected a Create for index %d, found only %d rows", v.Tick, i, len(rows))
		}
		row := rows[i]
		if row.Index != i || row.Phase != v1beta1.OMENativeInstanceCreating || row.RunningRevision != "" || row.Operation == nil ||
			row.Operation.Type != v1beta1.InstanceOperationCreate || row.Operation.Step != status.CreateStepCreatePods {
			t.Fatalf("tick %d: index %d has row %+v", v.Tick, i, row)
		}
		if len(pods[i]) != 1 || pods[i][0].Spec.Containers[0].Image != image || isReady(pods[i][0]) ||
			pods[i][0].Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(row.Operation.TargetRevision) {
			t.Fatalf("tick %d: index %d needs one unready pod on the admitted revision of %s", v.Tick, i, image)
		}
	}
}

func TestResizeUsesTheStableRevisionWhileTheCanaryPartitionHolds(t *testing.T) {
	walk := strings.Split(scaleUnderARollbackWalk, "  - tick: 4")[0]
	walk = strings.Replace(walk, "replicas: 8,", "replicas: 8, externalScaler: true,", 1)
	walk = strings.Replace(walk, "timeline:", "  replicas:\n    engine: {workloadResize: true}\ntimeline:", 1)
	views := recreateViews(t, walk+`  - tick: 4
    events:
      - member.held[set]: {component: engine, attempts: 3}
      - replica.scale: {component: engine, to: 9}
`)
	pacing := views[2].Replicas[v1beta1.EngineComponent].Spec.Pacing
	if pacing == nil || pacing.Partition == nil || *pacing.Partition == 0 {
		t.Fatal("the workload must read a projected canary partition before the write")
	}
	checkResizeCreates(t, views[3], v1beta1.EngineComponent, 8, 9, "registry.example.com/runtime:v1")
}

func TestResizeStartsTheNewPodOnTheProjectedTemplate(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	walk := strings.Replace(e.serviceWalk(), "      - replica.scale:", `      - spec.templateAnnotations: {annotations: {decoder: {release: two}}}
  - tick: 3
    events:
      - replica.scale:`, 1)
	v := lastTick(t, walk)
	checkResizeCreates(t, v, e.component, 8, 9, resizeImage)
	pod := query.BucketPodsByInstanceIdx(v.Pods[e.component])[8][0]
	if pod.Annotations["release"] != "two" {
		t.Fatalf("the ninth decoder has annotations %v, want the projected release", pod.Annotations)
	}
}

func TestResizeKeepsServingPodsUntilBothRebuildsServe(t *testing.T) {
	views := recreateViews(t, serviceResizeAcrossRebuilds(true))
	e := resizeExample{component: v1beta1.EngineComponent}
	for _, v := range views[4:7] {
		if got := e.serviceReading(t, v); got != (resizeReading{8, 16, 0, 0, 16}) {
			t.Fatalf("tick %d: while a kept Instance rebuilds, got %+v", v.Tick, got)
		}
	}
	if got := e.serviceReading(t, views[7]); got != (resizeReading{8, 16, 0, 8, 16}) {
		t.Fatalf("after both rebuilds serve, got %+v", got)
	}
}

func TestResizeOperationKeepsItsStartWithoutADeadline(t *testing.T) {
	for _, size := range [][2]int32{{4, 3}, {8, 9}} {
		e := resizeExample{v1beta1.DecoderComponent, 12, size[0], size[1], false}
		t.Run(fmt.Sprintf("%d-to-%d", e.decode, e.to), func(t *testing.T) {
			s := e.serviceWalk() + "  - tick: 3\n    events: [{clock.advance: 3s}]\n"
			w := e.workloadWalk()
			w.Timeline = append(w.Timeline, instance.Tick{Tick: 3, Events: []instance.TimelineEvent{{ID: "clock.advance", Args: instance.EventArgs{Duration: "3s"}}}})
			want := e.workloadViews(t, w)
			for n, view := range recreateViews(t, s)[1:] {
				i := max(e.to, e.decode) - 1
				native := want[n+1].Rows[i].Operation
				op := recreateRows(t, view.Replicas[e.component])[i].Operation
				if native == nil || op == nil {
					t.Fatalf("tick %d: expected an open operation, got workload %+v, service %+v", view.Tick, native, op)
				}
				if native.ID == "" || native.StartedAt.IsZero() || native.LastProgressAt.IsZero() || op.ID != native.ID ||
					!op.StartedAt.Equal(&native.StartedAt) || !op.LastProgressAt.Equal(&native.LastProgressAt) || !op.Deadline.Equal(&native.Deadline) {
					t.Errorf("tick %d: workload %s started %v, progress %v, deadline %v, service %s started %v, progress %v, deadline %v",
						view.Tick, native.ID, native.StartedAt, native.LastProgressAt, native.Deadline, op.ID, op.StartedAt, op.LastProgressAt, op.Deadline)
				}
			}
		})
	}
}

func TestResizeReadsThePodAsTheApiStartsDeletingIt(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	w := e.workloadWalk()
	for i := range w.Initial.Pods {
		w.Initial.Pods[i].Node = "node-a"
	}
	w.Initial.Spec.TerminationGracePeriodSeconds = ptr.To(int64(17))
	w.Timeline = append(w.Timeline, instance.Tick{Tick: 3}, instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "endpoint.rotationOut", Variant: "source", Args: instance.EventArgs{Pod: &instance.PodRef{Index: 3}}}}}, instance.Tick{Tick: 5})
	want := e.workloadViews(t, w)
	s := strings.Replace(e.serviceWalk(), "{workloadResize: true}", "{workloadResize: true, terminationGracePeriodSeconds: 17}", 1) + "  - tick: 3\n  - tick: 4\n  - tick: 5\n"
	for i, v := range recreateViews(t, s) {
		p := query.BucketPodsByInstanceIdx(v.Pods[e.component])[3]
		n := want[i].Pods[3]
		if len(n) != len(p) || len(p) != 1 {
			t.Errorf("tick %d: real pods=%d service pods=%d", v.Tick, len(n), len(p))
			continue
		}
		if i >= 3 && (p[0].DeletionGracePeriodSeconds == nil || *p[0].DeletionGracePeriodSeconds != 17 || p[0].DeletionTimestamp == nil ||
			!p[0].DeletionTimestamp.Time.Equal(v.Now.Add(17*time.Second))) {
			t.Errorf("tick %d: pod has grace %v and deletion time %v", v.Tick, p[0].DeletionGracePeriodSeconds, p[0].DeletionTimestamp)
		}
		if n[0].DeletionTimestamp.IsZero() != p[0].DeletionTimestamp.IsZero() || podreadiness.IsServing(n[0]) != podreadiness.IsServing(p[0]) {
			t.Errorf("tick %d: replica pod serving=%t deleting=%t, service pod serving=%t deleting=%t", v.Tick, podreadiness.IsServing(n[0]), n[0].DeletionTimestamp != nil, podreadiness.IsServing(p[0]), p[0].DeletionTimestamp != nil)
		}
	}
}

func replicaBeforeResizeRead(t *testing.T, s string, e resizeExample) (*driver, *replicaPass) {
	t.Helper()
	sc, err := Parse([]byte(s), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := newDriver(ctx, sc, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(ctx, sc.Timeline[0]); err != nil {
		t.Fatal(err)
	}
	for _, event := range sc.Timeline[1].Events {
		if err := d.apply(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.syncPods(ctx, d.members[e.component]); err != nil {
		t.Fatal(err)
	}
	ir, err := d.replica(ctx, e.component)
	if err != nil {
		t.Fatal(err)
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		t.Fatal(err)
	}
	return d, pass
}

// A resize uses the observed pods and endpoints to decide which starts to admit.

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

// A resize follows the projected count and keeps extra capacity that can serve during a rebuild.

func TestResizeReadsServiceBoundsAfterProjection(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 4, 3, false}
	s := strings.ReplaceAll(e.serviceWalk(), "externalScaler: true", "externalScaler: false")
	s = strings.Replace(s, "replica.scale", "spec.replicas[down]", 1)
	views := recreateViews(t, s+"  - tick: 3\n")
	native := e.workloadViews(t, e.workloadWalk())
	before := workloadReading(native[0])
	before.desired = e.to
	if got := e.serviceReading(t, views[1]); got != before {
		t.Errorf("the service projected the new count with %+v, want %+v", got, before)
	}
	if got, want := e.serviceReading(t, views[2]), workloadReading(native[1]); got != want {
		t.Errorf("after the workload read the projection, service %+v, workload %+v", got, want)
	}
}

func TestResizeOnlyKeepsCapacityThatCanServeDuringARebuild(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		serving, held, wantDelete bool
	}{
		{"serving extra", true, false, false},
		{"unserving extra", false, false, true},
		{"held rebuild", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			plan := resizePlan{ComponentPlan: types.ComponentPlan{Instances: []types.InstancePlan{{Index: 0}}}}
			observed := types.WorkloadObservedState{InstanceStatuses: []types.InstanceStatus{{
				Index: 0, Phase: types.InstancePhaseUpdating, TargetRevision: "new",
				Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepDrain},
			}}}
			if tc.held {
				observed.RetryBlocks = []types.RetryBlock{{TargetRevision: "new", State: types.RetryBlockHeld}}
			}
			m := member{workloadResize: true, rows: []rowState{{index: 0}, {index: 1, phase: v1beta1.OMENativeInstanceReady}},
				pods: []podState{{index: 0}, {index: 1, serving: tc.serving}}}
			plan.waitForRebuild = m.waitsForRebuild(plan.ComponentPlan, observed)
			m.retireResizeRows(plan)
			row := m.row(1)
			if row == nil || (row.phase == v1beta1.OMENativeInstanceDeleting) != tc.wantDelete {
				t.Fatalf("extra Instance at index 1: %+v, want deleting=%t", row, tc.wantDelete)
			}
		})
	}
}

// A resize accounts for gang replacements alongside newly requested instances.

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

// Each revision keeps its own failure time until it has no users.

func TestResizeKeepsTheFailureClockWhenAnotherRevisionRetries(t *testing.T) {
	old, next := &memberVersion{}, &memberVersion{}
	m := member{
		workloadResize: true, target: old,
		retryPolicy: &types.RetryPolicy{MaxAttempts: 2, InitialDelay: time.Minute, MaxDelay: time.Minute, Multiplier: 1},
		retryBlock:  types.RetryBlock{AttemptsStarted: 1, State: types.RetryBlockRetryInProgress},
		revisions:   map[*memberVersion]*appsv1.ControllerRevision{old: {ObjectMeta: metav1.ObjectMeta{Name: "old"}}},
	}
	at := time.Unix(60, 0)
	row := &rowState{}
	m.countFailure(row, old, EventArgs{Reason: "ImagePullBackOff"}, at)
	first := m.heldRecords("old")
	if len(first) != 1 || first[0].State != v1beta1.RetryBlockHeld || first[0].AttemptsStarted != 2 || first[0].LastFailureAt == nil {
		t.Fatalf("expected two failures on the old revision, got %+v", first)
	}
	want := first[0].DeepCopy()
	m.retarget(next)
	m.countFailure(row, next, EventArgs{Reason: "ImagePullBackOff"}, at.Add(time.Minute))
	records := m.heldRecords("next")
	if len(records) != 2 || !reflect.DeepEqual(&records[1], want) {
		t.Fatalf("expected the old revision to keep its failure and clock, got %+v", records)
	}
	if got := records[0]; got.TargetRevision != "next" || got.State != v1beta1.RetryBlockBackoff || got.AttemptsStarted != 1 {
		t.Errorf("expected the new revision to have one attempt, got %+v", got)
	}
}

func TestResizeDropsTheHoldWhenTheRevisionHasNoUsers(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	const nextImage = "example.com/runner:v3"
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.revision[new]: {component: engine, image: ` + nextImage + `}
  - tick: 4
  - tick: 5
    events:
      - replica.scale: {component: engine, to: 37}
`
	views := recreateViews(t, s)
	walk := e.workloadWalk()
	n := int32(37)
	walk.Timeline = append(walk.Timeline, instance.Tick{Tick: 3},
		instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "spec.revision", Args: instance.EventArgs{Image: nextImage}}}},
		instance.Tick{Tick: 5, Events: []instance.TimelineEvent{{ID: instance.ReplicaScale, Args: instance.EventArgs{To: &n}}}})
	native := e.workloadViews(t, walk)
	before := views[1].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].State != v1beta1.RetryBlockHeld || before[0].AttemptsStarted != 3 {
		t.Fatalf("version 2 should have three failed attempts before version 3 arrives, got %+v", before)
	}
	for _, i := range []int{3, 4} {
		ir := views[i].Replicas[e.component]
		if len(native[i].RetryBlocks) != 0 || len(ir.Status.RetryBlocks) != 0 {
			t.Errorf("tick %d: version 3 replaced the last use of version 2, workload records %+v, service records %+v", views[i].Tick, native[i].RetryBlocks, ir.Status.RetryBlocks)
		}
		checkResizeCreates(t, views[i], e.component, e.prefill, *ir.Spec.Replicas, nextImage)
		want := native[i].Pods[*ir.Spec.Replicas-1]
		got := query.BucketPodsByInstanceIdx(views[i].Pods[e.component])[*ir.Spec.Replicas-1]
		if len(want) != 1 || len(got) != 1 {
			t.Fatalf("tick %d: last slot has %d workload pods and %d service pods", views[i].Tick, len(want), len(got))
		}
		if want[0].Spec.Containers[0].Image != nextImage || got[0].Spec.Containers[0].Image != nextImage {
			t.Errorf("tick %d: the workload and service must both start %s in the last slot", views[i].Tick, nextImage)
		}
	}
}

func TestResizeRemembersEachRevisionOnHold(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
    events:
      - member.held[set]: {component: engine, attempts: 2}
  - tick: 5
    events:
      - spec.revision[revert]: {component: engine, image: example.com/runner:v2}
  - tick: 6
    events:
      - replica.scale: {component: engine, to: 37}
`
	s += `  - tick: 7
    events:
      - member.held[released]: {component: engine, image: example.com/runner:v3}
  - tick: 8
    events:
      - member.held[released]: {component: engine}
      - spec.unpause
`
	views := recreateViews(t, s)
	want := views[1].Replicas[e.component].Status.UpdateRevision
	for _, v := range views[3:6] {
		ir := v.Replicas[e.component]
		if len(ir.Status.RetryBlocks) != 2 {
			t.Errorf("tick %d: revision %s had three failures, records now %+v", v.Tick, want, ir.Status.RetryBlocks)
		}
	}
	if pods := query.BucketPodsByInstanceIdx(views[5].Pods[e.component])[36]; len(pods) != 0 {
		t.Errorf("tick 6: index 36 started %s although this revision is on hold", pods[0].Spec.Containers[0].Image)
	}
	ir := views[6].Replicas[e.component]
	if records := ir.Status.RetryBlocks; len(records) != 1 || records[0].TargetRevision != want {
		t.Fatalf("releasing version 3 left %+v", records)
	}
	if len(query.BucketPodsByInstanceIdx(views[6].Pods[e.component])[36]) != 0 {
		t.Fatal("version 2 started before its release")
	}
	checkResizeCreates(t, views[7], e.component, e.prefill, 37, heldImage)
}

// A paused resize waits for the service to resume.

func TestPausedResizeWaitsForTheParentToResume(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	walk := e.workloadWalk()
	walk.Timeline[1].Events = append(walk.Timeline[1].Events, instance.TimelineEvent{ID: "spec.pauseTrue"})
	walk.Timeline = append(walk.Timeline, instance.Tick{Tick: 3}, instance.Tick{Tick: 4, Events: []instance.TimelineEvent{{ID: "spec.unpause"}}})
	native := e.workloadViews(t, walk)
	s := strings.Replace(e.serviceWalk(), "      - replica.scale:", "      - spec.pause\n      - replica.scale:", 1)
	views := recreateViews(t, s+"  - tick: 3\n  - tick: 4\n    events: [spec.unpause]\n")
	for i := range views {
		got, want := e.serviceReading(t, views[i]), workloadReading(native[i])
		if got != want {
			t.Errorf("tick %d: service %+v, workload %+v", views[i].Tick, got, want)
		}
	}
}

// Pods created during a resize start on their assigned nodes.

func TestResizeBindsTheDeclaredNodeAtStartup(t *testing.T) {
	for _, tc := range []struct {
		name, nodes, want string
		replace           bool
	}{
		{"first pod", "[node-b, node-c]", "node-b", false},
		{"replacement before startup", "[node-b, node-c]", "node-c", true},
		{"replacement uses the default", "[node-b]", "node-a", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkResizePodNode(t, tc.nodes, tc.want, tc.replace)
		})
	}
}

const ninthDecoderPod = "svc-a-decoder-8-default-0"

func resizeWalkWithPodNodes(nodes string) string {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	placement := fmt.Sprintf("workloadResize: true, nodeName: node-a, podNodes: {%s: %s}", ninthDecoderPod, nodes)
	return strings.Replace(e.serviceWalk(), "workloadResize: true", placement, 1)
}

func TestResizeRejectsAnOutageBeforeStartup(t *testing.T) {
	walk := resizeWalkWithPodNodes("[node-b]") + `  - tick: 3
    events: [{member.capacityLost: {component: decoder, index: 8, kubeletStopped: true}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, ninthDecoderPod+" must be assigned to a node")
}

func TestResizeListsTheGangOnItsDeclaredNodes(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	_, walk := resizeWithWorkers(e, 1)
	const leader, worker = "svc-a-decoder-8-leader-0", "svc-a-decoder-8-worker-0"
	placement := fmt.Sprintf("workloadResize: true, podNodes: {%s: [node-b], %s: [node-c]}", leader, worker)
	walk = strings.Replace(walk, "workloadResize: true", placement, 1) + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	view := lastTick(t, walk)
	pods := query.BucketPodsByInstanceIdx(view.Pods[e.component])[8]
	require.Len(t, pods, 2)
	byName := query.IndexPodsByName(pods)
	require.Contains(t, byName, leader)
	require.Contains(t, byName, worker)
	require.Equal(t, "node-b", byName[leader].Spec.NodeName)
	require.Equal(t, "node-c", byName[worker].Spec.NodeName)
	for _, pod := range pods {
		require.True(t, isReady(pod))
	}
	svc := query.PerRevisionServiceName(view.Service.Name, v1beta1convert.ComponentTypeToWorkload(e.component), byName[leader].Labels[query.LabelRevisionHash])
	var addresses []string
	for _, slice := range view.EndpointSlices {
		if slice.Labels[discoveryv1.LabelServiceName] != svc {
			continue
		}
		for _, ep := range slice.Endpoints {
			if ep.TargetRef != nil && ep.TargetRef.UID == byName[leader].UID {
				addresses = append(addresses, ep.Addresses...)
			}
		}
	}
	require.Len(t, addresses, 1, "the ready leader needs a routed address")
	require.NotEmpty(t, byName[leader].Status.PodIP)
	require.Equal(t, byName[leader].Status.PodIP, addresses[0])
	require.NotEmpty(t, byName[worker].Status.PodIP)
	require.NotEqual(t, byName[leader].Status.PodIP, byName[worker].Status.PodIP)
}

func checkResizePodNode(t *testing.T, nodes, want string, replace bool) {
	t.Helper()
	walk := resizeWalkWithPodNodes(nodes) + `  - tick: 3
  - tick: 4
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
  - tick: 5
    events: [{member.capacityLost: {component: decoder, index: 8, kubeletStopped: true}}]
`
	var previous *corev1.Pod
	runGangTicks(t, walk, func(d *driver, tick int) {
		if tick == 1 {
			return
		}
		pod := &corev1.Pod{}
		require.NoError(t, d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: ninthDecoderPod}, pod))
		require.NotEmpty(t, pod.UID)
		if previous != nil {
			require.Equal(t, replace && tick == 3, pod.UID != previous.UID, "UID change at tick %d", tick)
		}
		if tick < 4 {
			require.Empty(t, pod.Spec.NodeName, "node before startup at tick %d", tick)
			require.Empty(t, pod.Status.PodIP)
			require.Empty(t, pod.Status.ContainerStatuses)
		} else {
			require.Equal(t, want, pod.Spec.NodeName, "node at tick %d", tick)
			require.NotEmpty(t, pod.Status.PodIP)
			require.Len(t, pod.Status.ContainerStatuses, 1)
			require.True(t, pod.Status.ContainerStatuses[0].Ready)
			require.Equal(t, tick == 4, isReady(pod))
		}
		if tick == 2 && replace {
			require.NoError(t, d.dropStoredPod(t.Context(), ninthDecoderPod))
		}
		previous = pod
	})
}

// The replica creates the requested pods before the cluster schedules them and publishes their addresses.

func resizeWithWorkers(e resizeExample, workers int32) (instance.Scenario, string) {
	walk, s := e.workloadWalk(), e.serviceWalk()
	if workers == 0 {
		return walk, s
	}
	walk.Initial.Spec.Workers = workers
	walk.Initial.Spec.TopologyKey = "topology.example.com/domain"
	walk.Initial.Spec.SchedulerName = "gang-scheduler"
	walk.Initial.Spec.GangScheduling = true
	var pods []instance.PodSpec
	for _, p := range walk.Initial.Pods {
		p.Runner = types.RunnerLeader
		pods = append(pods, p)
		p.Runner, p.Routed = types.RunnerWorker, false
		for ordinal := range workers {
			p.Ordinal = ordinal
			pods = append(pods, p)
		}
	}
	walk.Initial.Pods = pods
	s = strings.Replace(s, "decoder: {replicas:", fmt.Sprintf("decoder: {workers: %d, replicas:", workers), 1)
	return walk, s
}

func TestResizeListsGangEndpointsAfterThePodsGetAddresses(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	_, s := resizeWithWorkers(e, 1)
	s += `  - tick: 3
  - tick: 4
    events: [{member.readyOnTarget: {component: decoder, index: 8, listedAfter: 1s}}]
  - tick: 5
    events: [{clock.advance: 1s}]
`
	type entries struct{ leaders, workers, ready int }
	// Both pods appear in the headless Service. The leader also appears in the routed Service.
	want := map[int]entries{4: {leaders: 2, workers: 1, ready: 2}, 5: {leaders: 2, workers: 1, ready: 3}}
	runGangTicks(t, s, func(d *driver, tick int) {
		leader := d.podName(e.component, podState{index: e.decode, role: types.RunnerLeader})
		worker := d.podName(e.component, podState{index: e.decode, role: types.RunnerWorker})
		list := &discoveryv1.EndpointSliceList{}
		if err := d.cluster.cli.List(t.Context(), list); err != nil {
			t.Fatal(err)
		}
		var got entries
		for _, slice := range list.Items {
			for _, endpoint := range slice.Endpoints {
				if endpoint.TargetRef == nil {
					continue
				}
				switch endpoint.TargetRef.Name {
				case leader:
					got.leaders++
				case worker:
					got.workers++
				default:
					continue
				}
				if len(endpoint.Addresses) != 1 || endpoint.Addresses[0] == "" {
					t.Errorf("tick %d: %s has addresses %v", tick, endpoint.TargetRef.Name, endpoint.Addresses)
				}
				if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready {
					got.ready++
				}
			}
		}
		if got != want[tick] {
			t.Errorf("tick %d: endpoint entries %+v, want %+v", tick, got, want[tick])
		}
	})
}

func checkNewResizePods(t *testing.T, tick int, pods, native []*corev1.Pod) {
	t.Helper()
	if len(pods) != len(native) {
		t.Fatalf("tick %d: service has %d new pods, workload has %d", tick, len(pods), len(native))
	}
	for i, pod := range pods {
		if native[i].Spec.NodeName != "" || len(native[i].Status.ContainerStatuses) != 0 {
			t.Fatalf("workload pod %s was bound or started without a cluster event", native[i].Name)
		}
		if pod.Spec.NodeName != "" || pod.Status.PodIP != "" || len(pod.Status.ContainerStatuses) != 0 || pod.Status.Phase == corev1.PodRunning {
			t.Errorf("tick %d: %s has node %q, IP %q, phase %q and %d containers in status before startup", tick, pod.Name, pod.Spec.NodeName, pod.Status.PodIP, pod.Status.Phase, len(pod.Status.ContainerStatuses))
		}
	}
}

func TestResizeLeavesSchedulingAndStartupToTheCluster(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	for _, workers := range []int32{0, 1} {
		t.Run(fmt.Sprintf("%d-workers", workers), func(t *testing.T) {
			walk, s := resizeWithWorkers(e, workers)
			native := e.workloadViews(t, walk)[1].Pods[e.decode]
			views := recreateViews(t, s+"  - tick: 3\n  - tick: 4\n    events:\n      - member.readyOnTarget: {component: decoder, index: 8}\n")
			if len(native) != int(1+workers) {
				t.Fatalf("workload has %d pods for the new Instance", len(native))
			}
			podsAt := func(v TickView) []*corev1.Pod { return query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode] }
			for _, v := range views[1:3] {
				checkNewResizePods(t, v.Tick, podsAt(v), native)
			}
			old := podsAt(views[1])
			started := podsAt(views[3])
			if len(started) != len(old) {
				t.Fatalf("after readiness, the Instance has %d pods, want %d", len(started), len(old))
			}
			for i, pod := range started {
				if pod.UID != old[i].UID || !isReady(pod) || pod.Spec.NodeName == "" {
					t.Errorf("after readiness, %s has UID %s, node %q and Ready=%t", pod.Name, pod.UID, pod.Spec.NodeName, isReady(pod))
				}
			}
		})
	}
}

func TestResizeSinglePodEndpointUsesThePodsAddress(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	spec := e.serviceWalk() + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
  - tick: 4
    events:
      - member.capacityLost[oldRevision]: {component: decoder, index: 8}
  - tick: 5
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	var address string
	for _, v := range recreateViews(t, spec)[2:] {
		p := query.BucketPodsByInstanceIdx(v.Pods[e.component])[8][0]
		if v.Tick == 3 {
			address = p.Status.PodIP
		}
		if address == "" || p.Status.PodIP != address {
			t.Fatalf("tick %d: pod %s has IP %q, first address %q", v.Tick, p.Name, p.Status.PodIP, address)
		}
		found := false
		for _, slice := range v.EndpointSlices {
			for _, ep := range slice.Endpoints {
				if ep.TargetRef == nil || ep.TargetRef.UID != p.UID || !ptr.Deref(ep.Conditions.Ready, false) {
					continue
				}
				found = true
				if p.Status.PodIP == "" || !slices.Equal(ep.Addresses, []string{p.Status.PodIP}) {
					t.Fatalf("tick %d: ready endpoint has %v, pod %s has IP %q", v.Tick, ep.Addresses, p.Name, p.Status.PodIP)
				}
			}
		}
		if found != (v.Tick != 4) {
			t.Fatalf("tick %d: %s ready endpoint=%t", v.Tick, p.Name, found)
		}
	}
}

func TestResizeStartupBindsAnExistingNode(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	s := e.serviceWalk() + `  - tick: 3
    events: [{member.readyOnTarget: {component: decoder, index: 8}}]
`
	runGangTicks(t, s, func(d *driver, tick int) {
		if tick != 3 {
			return
		}
		pod := &corev1.Pod{}
		name := d.podName(e.component, podState{index: e.decode, role: types.RunnerDefault})
		if err := d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
			t.Fatal(err)
		}
		if err := d.cluster.cli.Get(t.Context(), client.ObjectKey{Name: pod.Spec.NodeName}, &corev1.Node{}); err != nil {
			t.Fatalf("pod %s reports startup on node %q: %v", name, pod.Spec.NodeName, err)
		}
	})
}

func TestResizeIncludesReplacementsAdmittedWithNewSlots(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	for _, test := range []struct {
		name, third, fourth string
		release             bool
	}{
		{name: "release", release: true, fourth: "    events:\n      - member.held[released]: {component: engine}\n"},
		{name: "new image", third: "    events:\n      - spec.revision[new]: {component: engine, image: example.com/runner:v3}\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := e.serviceWalk() + "  - tick: 3\n" + test.third
			var want map[string]string
			runGangTicks(t, s, func(d *driver, tick int) {
				if tick == 3 {
					want = resizePassPods(t, d, e.component, test.release)
				}
			})
			view := lastTick(t, s+"  - tick: 4\n"+test.fourth)
			got := make(map[string]string)
			for _, p := range view.Pods[e.component] {
				got[p.Name] = p.Spec.Containers[0].Image
			}
			// Release admits the full surge budget: four replacements run
			// beside the twelve creates (10% of 36, rounded up).
			if len(want) != 40 || !maps.Equal(want, got) {
				t.Fatalf("the replica admitted %d pods %v, the service shows %d pods %v", len(want), want, len(got), got)
			}
			updates := 0
			for _, row := range recreateRows(t, view.Replicas[e.component]) {
				if row.Operation != nil && row.Operation.Type == v1beta1.InstanceOperationUpdate {
					updates++
				}
			}
			if updates != 4 {
				t.Fatalf("expected four updates beside the twelve creates, got %d", updates)
			}
		})
	}
}

func resizeReplicaPass(t *testing.T, d *driver, component v1beta1.ComponentType, release bool) *replicaPass {
	t.Helper()
	ctx := t.Context()
	ir, err := d.replica(ctx, component)
	if err != nil {
		t.Fatal(err)
	}
	if release {
		if ir.Annotations == nil {
			ir.Annotations = map[string]string{}
		}
		ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = ir.Status.UpdateRevision
		if err := d.cluster.cli.Update(ctx, ir); err != nil {
			t.Fatal(err)
		}
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		t.Fatal(err)
	}
	return pass
}

func resizePassPods(t *testing.T, d *driver, component v1beta1.ComponentType, release bool) map[string]string {
	t.Helper()
	pass := resizeReplicaPass(t, d, component, release)
	ctx := t.Context()
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(component), false)
	if err != nil {
		t.Fatal(err)
	}
	result := make(map[string]string, len(pods))
	for _, p := range pods {
		result[p.Name] = p.Spec.Containers[0].Image
	}
	return result
}

func TestResizeUsesThePodTheReplicaCreated(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	for _, workers := range []int32{0, 1} {
		t.Run(fmt.Sprintf("%d-workers", workers), func(t *testing.T) {
			_, s := resizeWithWorkers(e, workers)
			d, pass := replicaBeforeResizeRead(t, s, e)
			all, err := query.ListOMENativePodsByName(t.Context(), pass.objects, d.opts.Namespace, d.opts.ServiceName, v1beta1convert.ComponentTypeToWorkload(e.component), false)
			if err != nil {
				t.Fatal(err)
			}
			want := query.IndexPodsByName(query.BucketPodsByInstanceIdx(all)[e.decode])
			v := lastTick(t, s)
			got := query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode]
			if len(want) != int(1+workers) || len(got) != len(want) {
				t.Fatalf("replica has %d pods, service has %d for one leader and %d workers", len(want), len(got), workers)
			}
			for _, pod := range got {
				checkResizePodTemplate(t, pod, want[pod.Name])
			}
		})
	}
}

func checkResizePodTemplate(t *testing.T, pod, want *corev1.Pod) {
	t.Helper()
	if want == nil {
		t.Fatalf("the replica did not create pod %s", pod.Name)
	}
	env := map[string]string{}
	for _, v := range want.Spec.Containers[0].Env {
		env[v.Name] = v.Value
	}
	if env["OME_ENGINE_ENDPOINT"] == "" || env["OME_ENGINE_REVISION_ENDPOINT"] == "" {
		t.Fatalf("the replica created %s without its two prefill endpoints", want.Name)
	}
	if diff := cmp.Diff(want.Spec, pod.Spec); diff != "" {
		t.Errorf("%s pod spec differs (-replica +service)\n%s", pod.Name, diff)
	}
	if !maps.Equal(want.Labels, pod.Labels) || !maps.Equal(want.Annotations, pod.Annotations) {
		t.Errorf("%s expected labels %v and annotations %v, got %v and %v", pod.Name, want.Labels, want.Annotations, pod.Labels, pod.Annotations)
	}
}

// A new instance uses the image that has reached its replica.

func TestResizeWaitsForTheReplicasImage(t *testing.T) {
	e := resizeExample{v1beta1.DecoderComponent, 12, 8, 9, false}
	imageEdit := "      - spec.revision[new]: {component: decoder, image: " + heldImage + "}\n"
	for _, projected := range []bool{false, true} {
		walk := e.workloadWalk()
		s := e.serviceWalk()
		if projected {
			s = strings.Replace(s, "  - tick: 2", "    events:\n"+imageEdit+"  - tick: 2", 1)
			walk.Timeline[1].Events = append(walk.Timeline[1].Events, instance.TimelineEvent{ID: "spec.revision", Args: instance.EventArgs{Image: heldImage}})
		} else {
			s = strings.Replace(s, "      - replica.scale:", imageEdit+"      - replica.scale:", 1)
		}
		var v TickView
		trace, err := runWalk(t, s, func(view TickView) { v = view })
		if err != nil {
			t.Fatal(err)
		}
		wantLines(t, trace, "apply spec.revision[new] component=decoder image="+heldImage+" projection=after-projection")
		pods := query.BucketPodsByInstanceIdx(v.Pods[e.component])[e.decode]
		want := e.workloadViews(t, walk)[1].Pods[e.decode]
		if len(want) != 1 || len(pods) != 1 {
			t.Fatalf("projected=%t: service has %d new pods, workload has %d", projected, len(pods), len(want))
		}
		if got, image := pods[0].Spec.Containers[0].Image, want[0].Spec.Containers[0].Image; got != image {
			t.Errorf("projected=%t: service pod requests %s, workload requests %s", projected, got, image)
		}
	}
}

// A resize accounts for every rebuild that the workload starts.

func resizeAcrossRebuilds(e resizeExample, paused bool) instance.Scenario {
	walk := e.workloadWalk()
	walk.Initial.Spec.Strategy, walk.Initial.Spec.MaxSurge, walk.Initial.Spec.MaxUnavailable = "RecreatePod", "0", "2"
	walk.Initial.Config.GroupMaxUnavailable = "2"
	walk.Initial.Spec.InstanceReadyTimeout = "30m"
	for i := range walk.Initial.Pods {
		walk.Initial.Pods[i].Node = fmt.Sprintf("node-%d", i)
	}
	pod := func(i int32, id string) instance.TimelineEvent {
		return instance.TimelineEvent{ID: id, Variant: "source", Args: instance.EventArgs{Pod: &instance.PodRef{Index: i}, Message: fmt.Sprintf("node-%d", i)}}
	}
	scale := []instance.TimelineEvent{{ID: instance.ReplicaScale, Args: instance.EventArgs{To: ptr.To(e.to)}}}
	if paused {
		scale = append(scale, instance.TimelineEvent{ID: "spec.pauseTrue"})
	}
	events := [][]instance.TimelineEvent{
		nil, {{ID: "spec.revision", Args: instance.EventArgs{Image: heldImage}}},
		{pod(0, "endpoint.rotationOut"), pod(1, "endpoint.rotationOut")}, {pod(0, "pod.deleted"), pod(1, "pod.deleted")}, scale,
		{pod(0, "pod.scheduled"), pod(1, "pod.scheduled")}, {pod(0, "pod.containersReady")}, {pod(0, "pod.ready"), pod(0, "endpoint.rotationIn")},
		{pod(1, "pod.containersReady")}, {pod(1, "pod.ready"), pod(1, "endpoint.rotationIn")},
	}
	walk.Timeline = nil
	for i, ev := range events {
		walk.Timeline = append(walk.Timeline, instance.Tick{Tick: i + 1, Events: ev})
	}
	return walk
}

func serviceResizeAcrossRebuilds(paused bool) string {
	walk := strings.Replace(recreateWalk, "replicas: 2", "replicas: 16", 1)
	walk = strings.Replace(walk, "maxUnavailable: 1", "maxUnavailable: 2", 1)
	walk = strings.Replace(walk, "rollingUpdate: {}", "blueGreen: {}", 1)
	walk = strings.Replace(walk, "timeline:", "  replicas:\n    engine: {workloadResize: true}\ntimeline:", 1)
	second := func(ev string) string { return strings.Replace(ev, "index: 0", "index: 1", 1) }
	var hold []string
	if paused {
		hold = []string{"spec.pause"}
	}
	ticks := [][]string{{recreateStart, second(recreateStart)}, {oldEngineGone, second(oldEngineGone)},
		{newEnginePod, second(newEnginePod), "spec.replicas[down]: {component: engine, to: 8}"}, hold, {engineReady}}
	if !paused {
		third := []string{strings.Replace(recreateStart, "index: 0", "index: 2", 1), "member.capacityLost[oldRevision]: {component: engine, index: 2}"}
		ticks = append(ticks, third)
	}
	ticks = append(ticks, []string{second(engineReady)})
	return withRecreateTicks(walk, ticks...)
}

func TestResizeChecksEveryRebuildTheWorkloadStarts(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 16, 1, 8, false}
	for _, paused := range []bool{true, false} {
		t.Run(fmt.Sprintf("paused=%t", paused), func(t *testing.T) {
			native := e.workloadViews(t, resizeAcrossRebuilds(e, paused))
			service := recreateViews(t, serviceResizeAcrossRebuilds(paused))
			op := native[8].Rows[2].Operation
			third := op != nil && op.Type == types.InstanceOperationUpdate
			if third == paused {
				t.Fatalf("the workload started a third rebuild=%t while paused=%t", third, paused)
			}
			serviceOp := recreateRows(t, service[7].Replicas[e.component])[2].Operation
			if started := serviceOp != nil && serviceOp.Type == v1beta1.InstanceOperationUpdate; started != third {
				t.Errorf("the service started a third rebuild=%t, workload=%t", started, third)
			}
			reads := [][2]int{{5, 4}, {6, 7}}
			if !paused {
				reads = append(reads, [2]int{7, 8})
			}
			reads = append(reads, [2]int{len(service) - 1, 9})
			for _, at := range reads {
				got, want := e.serviceReading(t, service[at[0]]), workloadReading(native[at[1]])
				t.Logf("service tick %d %+v, workload pass %d %+v", at[0]+1, got, at[1]+1, want)
				if got != want {
					t.Errorf("service and workload disagree")
				}
			}
			want := 0
			if paused {
				want = 8
			}
			if got := workloadReading(native[9]).deletes; got != want {
				t.Errorf("workload opens %d Deletes, want %d", got, want)
			}
		})
	}
}

// A resize respects the retry time and the revision each attempt uses.

func TestResizeWaitsForRetryTime(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 2, 2, 4, false}
	s := resizeWithRetryAt(e, "3s")
	v := lastTick(t, s)
	records := v.Replicas[e.component].Status.RetryBlocks
	if len(records) != 1 || records[0].State != v1beta1.RetryBlockBackoff || records[0].NextRetryAt == nil ||
		records[0].NextRetryAt.Sub(v.Now) != 57*time.Second {
		t.Fatalf("expected 57 seconds until the retry, got %+v", records)
	}
	if got := e.serviceReading(t, v); got.rows != 2 || got.creates != 0 {
		t.Errorf("before retry, the service reported %d rows and %d creates", got.rows, got.creates)
	}
	pods := query.BucketPodsByInstanceIdx(v.Pods[e.component])
	if len(pods[2])+len(pods[3]) != 0 {
		t.Errorf("before retry, the two new slots have %d pods", len(pods[2])+len(pods[3]))
	}
}

func resizeWithRetryAt(e resizeExample, elapsed string) string {
	s := strings.Replace(e.serviceWalk(), "  replicas:\n",
		"  config: {updateRetry: {maxAttempts: 3, initialDelay: 1m, maxDelay: 1m, multiplier: 1}}\n  replicas:\n", 1)
	s = strings.Replace(s, "  - tick: 2\n", `    events:
      - spec.revision[new]: {component: engine, image: example.com/runner:v2}
  - tick: 2
    events: [{member.surgePodCreated: {component: engine, index: 0}}]
  - tick: 3
    events: [{member.failed: {component: engine, index: 0, reason: DeadlineExceeded}}]
  - tick: 4
`, 1)
	return strings.Replace(s, "clock.advance: 3s", "clock.advance: "+elapsed, 1)
}

func TestResizeKeepsTheAdmittedRetryUntilItFinishes(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 2, 2, 4, false}
	s := resizeWithRetryAt(e, "1m") + "  - tick: 5\n"
	for _, view := range recreateViews(t, s)[3:] {
		ir := view.Replicas[e.component]
		got := ir.Status.RetryBlocks
		if len(got) != 1 || got[0].TargetRevision != ir.Status.UpdateRevision ||
			got[0].State != v1beta1.RetryBlockRetryInProgress || got[0].AttemptsStarted != 1 {
			t.Fatalf("tick %d: the replica admitted a retry, but published %+v", view.Tick, got)
		}
		if r := e.serviceReading(t, view); r.rows != 4 || r.creates != 2 {
			t.Fatalf("tick %d: expected four rows and two Creates, got %+v", view.Tick, r)
		}
	}
}

func TestResizeCanReleaseTheEarlierRevision(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 36, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
  - tick: 5
    events:
      - member.held[released]: {component: engine}
`
	v := recreateViews(t, s)
	old := v[1].Replicas[e.component].Status.UpdateRevision
	before := v[3].Replicas[e.component].Status.RetryBlocks
	after := v[4].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].TargetRevision != old || len(after) != 0 {
		t.Fatalf("the release of %s changed the records from %+v to %+v", old, before, after)
	}
}

func TestResizeDropsAnUnusedHoldWhenTheServiceResumes(t *testing.T) {
	e := resizeExample{v1beta1.EngineComponent, 24, 8, 24, true}
	s := e.serviceWalk() + `  - tick: 3
    events:
      - spec.pause
      - spec.revision[new]: {component: engine, image: example.com/runner:v3}
  - tick: 4
  - tick: 5
    events: [spec.unpause]
`
	views := recreateViews(t, s)
	before := views[3].Replicas[e.component].Status.RetryBlocks
	after := views[4].Replicas[e.component].Status.RetryBlocks
	if len(before) != 1 || before[0].AttemptsStarted != 3 || len(after) != 0 {
		t.Fatalf("resuming the service changed its retry records from %+v to %+v", before, after)
	}
}

// A resize selects instances using published counts and the versions that can serve together.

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
