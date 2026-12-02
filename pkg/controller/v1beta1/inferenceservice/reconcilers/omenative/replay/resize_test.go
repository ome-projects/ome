package replay

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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
