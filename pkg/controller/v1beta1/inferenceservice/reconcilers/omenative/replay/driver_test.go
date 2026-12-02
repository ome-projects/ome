package replay

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// A run opens on the pass after a template edit, once the projection has
// caught up, and the trace carries the note, the applied event and the
// pinned run.
func TestRunOpensAfterTheProjectionCatchesUp(t *testing.T) {
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	for _, want := range []string{
		"tick=1 note settled",
		"tick=2 apply spec.revision[new] component=engine image=registry.example.com/runtime:v2 generation=2",
		"tick=2 run outcome=none requeueAfter=10s",
		"tick=3 run outcome=opened stateChanged=true",
		"tick=3 flush which=boundary result=written",
	} {
		if !strings.Contains(trace, want) {
			t.Errorf("trace lacks %q\n%s", want, trace)
		}
	}
}

// A stale read before any pass has nothing to serve, and a stale-read
// variant the cluster does not bear out fails the run.
func TestStaleReadClaimsAreChecked(t *testing.T) {
	early := strings.Replace(plainWalk, "  - tick: 1\n    note: settled\n", "  - tick: 1\n    events:\n      - ctrl.staleRead[missesOpen]\n", 1)
	s, err := Parse([]byte(early), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), "no cache snapshot") {
		t.Fatalf("stale read with nothing to serve: %v", err)
	}
	unmet := strings.Replace(plainWalk, "  - tick: 3\n    events:\n      - ctrl.resync\n", "  - tick: 3\n    events:\n      - ctrl.staleRead[missesClose]\n", 1)
	s, err = Parse([]byte(unmet), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), "does not miss") {
		t.Fatalf("unmet stale claim: %v", err)
	}
}

// An observer sees every tick's end state: the service, the replicas, the
// pods and the run layer's outcome, with the trace unchanged by it.
func TestObserverSeesEveryTick(t *testing.T) {
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, plain)
	}
	var views []TickView
	observed, err := Run(context.Background(), s, Options{Observer: func(view TickView) { views = append(views, view) }})
	if err != nil {
		t.Fatalf("run with the observer on: %v\n%s", err, observed)
	}
	if observed != plain {
		t.Fatalf("the observer changed the trace\n--- plain ---\n%s--- observed ---\n%s", plain, observed)
	}
	if len(views) != 3 {
		t.Fatalf("%d views, want one per tick", len(views))
	}
	opened := views[2]
	switch {
	case opened.Tick != 3 || !opened.Run.Ran || !opened.Run.Opened || opened.Run.Adopted:
		t.Fatalf("tick 3 run view = %+v, want an opened run", opened.Run)
	case len(opened.Run.Targets) != 1 || opened.Run.Targets[0].Revision == opened.Run.Targets[0].StableRevision:
		t.Fatalf("tick 3 targets = %+v, want one diverged target", opened.Run.Targets)
	case opened.Service == nil || opened.Service.Status.Rollout == nil || opened.Service.Status.Rollout.ActiveRun == nil:
		t.Fatalf("tick 3 service carries no active run: %+v", opened.Service)
	case len(opened.Pods[v1beta1.EngineComponent]) != 2:
		t.Fatalf("tick 3 lists %d engine pods, want 2", len(opened.Pods[v1beta1.EngineComponent]))
	}
	ir := opened.Replicas[v1beta1.EngineComponent]
	if ir == nil || ir.Status.CurrentRevision == ir.Status.UpdateRevision {
		t.Fatalf("tick 3 replica pair is not diverged: %+v", ir)
	}
	if views[0].Run.Ran && views[0].Run.Opened {
		t.Fatalf("tick 1 opened a run on a settled service: %+v", views[0].Run)
	}
	if got := CheckInvariants(opened); len(got) != 0 {
		t.Fatalf("the plain walk makes findings: %+v", got)
	}
}

// A status that trails its spec by a write publishes nothing on its tick:
// the last written status stands, pair and generation included, and the
// next tick publishes the spec's revision under the new generation. A lag
// the stand-in does not know fails the run.
func TestStaleStatusKeepsTheLastPublication(t *testing.T) {
	kept := strings.Replace(plainWalk, "      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n",
		"      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}\n      - ir.stale: {component: engine, lag: status}\n", 1)
	s, err := Parse([]byte(kept), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	if strings.Contains(trace, "tick=2 publish component=engine") {
		t.Errorf("the engine must publish nothing on the tick its status trails the spec\n%s", trace)
	}
	for _, want := range []string{
		"tick=2 apply ir.stale component=engine lag=status",
		"tick=3 publish component=engine current=svc-a-engine-f332566b update=svc-a-engine-46e64ada observedGeneration=2",
	} {
		if !strings.Contains(trace, want) {
			t.Errorf("trace lacks %q\n%s", want, trace)
		}
	}
	unknown := strings.Replace(kept, "lag: status", "lag: rows", 1)
	s, err = Parse([]byte(unknown), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Run(context.Background(), s, Options{}); err == nil || !strings.Contains(err.Error(), "lag must be generation or status") {
		t.Fatalf("unknown lag: %v", err)
	}
}

// plainRun runs the plain walk with the given options and returns its
// trace with the views the observer saw.
func plainRun(t *testing.T, opts Options) (string, []TickView) {
	t.Helper()
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var views []TickView
	inner := opts.Observer
	opts.Observer = func(view TickView) {
		views = append(views, view)
		if inner != nil {
			inner(view)
		}
	}
	trace, err := Run(context.Background(), s, opts)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	return trace, views
}

// Without an observer the options change nothing: no view, no consult,
// no preview, and not even an error for a preview no replica matches.
func TestObserveWithoutObserverIgnoresTheOptions(t *testing.T) {
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	plain, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, plain)
	}
	bogus := &UpdatePreviewOptions{Component: v1beta1.DecoderComponent}
	opts := Options{ObserveReplicaUpdates: true, UpdatePreview: bogus}
	trace, err := Run(context.Background(), s, opts)
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	if trace != plain {
		t.Fatalf("the options changed the trace\n--- plain ---\n%s--- options ---\n%s", plain, trace)
	}
}

// The revisions list in name order, whatever order the store keeps.
func TestObserveListsRevisionsInNameOrder(t *testing.T) {
	_, views := plainRun(t, Options{})
	var got []string
	for _, r := range views[2].Revisions {
		got = append(got, r.Name)
	}
	want := []string{"svc-a-engine-46e64ada", "svc-a-engine-f332566b"}
	if !slices.Equal(got, want) {
		t.Fatalf("tick 3 revisions = %v, want %v", got, want)
	}
}

// The replica flag fills the next rows of every side and writes nothing.
func TestObserveFillsNextReplicaRows(t *testing.T) {
	plain, _ := plainRun(t, Options{})
	trace, views := plainRun(t, Options{ObserveReplicaUpdates: true})
	if trace != plain {
		t.Fatalf("the replica consult changed the trace\n--- plain ---\n%s--- consult ---\n%s", plain, trace)
	}
	if got := len(views[0].NextReplicaRows[v1beta1.EngineComponent]); got != 2 {
		t.Fatalf("tick 1 next rows = %d, want 2", got)
	}
}

// Without the flag the next rows and the preview stay empty.
func TestObserveLeavesFillsEmptyWithoutTheFlags(t *testing.T) {
	_, views := plainRun(t, Options{})
	if views[0].NextReplicaRows != nil || views[0].UpdatePreview != nil {
		t.Fatalf("tick 1 filled %+v and %+v with no option set", views[0].NextReplicaRows, views[0].UpdatePreview)
	}
}

// The traffic lists of the tick land on the view: the labeled Services
// and EndpointSlices.
func TestObserveFillsTheTrafficLists(t *testing.T) {
	_, views := plainRun(t, Options{})
	if got := len(views[0].Services); got != 2 {
		t.Fatalf("tick 1 services = %d, want 2", got)
	}
	if got := len(views[0].EndpointSlices); got != 1 {
		t.Fatalf("tick 1 endpoint slices = %d, want 1", got)
	}
}

// The preview fills the target and the starts and writes nothing.
func TestObservePreviewFillsTargetAndStarts(t *testing.T) {
	plain, _ := plainRun(t, Options{})
	preview := &UpdatePreviewOptions{Component: v1beta1.EngineComponent}
	trace, views := plainRun(t, Options{UpdatePreview: preview})
	if trace != plain {
		t.Fatalf("the preview changed the trace\n--- plain ---\n%s--- preview ---\n%s", plain, trace)
	}
	if got := views[0].UpdatePreview.Target; got != "svc-a-engine-f332566b" {
		t.Fatalf("tick 1 preview target = %q, want the current revision", got)
	}
	if got := len(views[0].UpdatePreview.Starts); got != 0 {
		t.Fatalf("tick 1 preview starts = %d, want 0 on a settled service", got)
	}
	if got := views[2].UpdatePreview.Target; got != "svc-a-engine-46e64ada" {
		t.Fatalf("tick 3 preview target = %q, want the update revision", got)
	}
	starts := views[2].UpdatePreview.Starts
	if len(starts) != 1 || starts[0].Target != "svc-a-engine-46e64ada" {
		t.Fatalf("tick 3 preview starts = %+v, want one start on the update revision", starts)
	}
}

// A preview whose side has no replica fails naming the tick and the
// side, and the observer never fires.
func TestObservePreviewWithoutReplicaNamesTickAndSide(t *testing.T) {
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	preview := &UpdatePreviewOptions{Component: v1beta1.DecoderComponent}
	fired := false
	_, err = Run(context.Background(), s, Options{Observer: func(TickView) { fired = true }, UpdatePreview: preview})
	if err == nil || err.Error() != "replay: tick 1 has no replica for decoder" {
		t.Fatalf("run returned %v, want the tick and the side named", err)
	}
	if fired {
		t.Fatal("the observer fired before the preview failed")
	}
}

// The observer runs after every fill on every tick.
func TestObserveRunsObserverAfterEveryFill(t *testing.T) {
	preview := &UpdatePreviewOptions{Component: v1beta1.EngineComponent}
	opts := Options{ObserveReplicaUpdates: true, UpdatePreview: preview}
	opts.Observer = func(view TickView) {
		if len(view.NextReplicaRows[v1beta1.EngineComponent]) != 2 {
			t.Errorf("tick %d next rows are not filled when the observer runs", view.Tick)
		}
		if view.UpdatePreview == nil {
			t.Errorf("tick %d preview is not filled when the observer runs", view.Tick)
		}
	}
	if _, err := Run(context.Background(), mustParseWalk(t), opts); err != nil {
		t.Fatal(err)
	}
}

// The view carries the tick, the clock, the service and the pod losses.
func TestObserveViewCarriesClockAndService(t *testing.T) {
	_, views := plainRun(t, Options{})
	first := views[0]
	if first.Tick != 1 || first.Now.IsZero() || first.Service == nil {
		t.Fatalf("tick 1 view lacks its tick, clock or service: %+v", first)
	}
	if first.Service.Namespace != "ns-a" || first.Service.Name != "svc-a" {
		t.Fatalf("tick 1 service = %s/%s, want ns-a/svc-a", first.Service.Namespace, first.Service.Name)
	}
	if len(first.StablePodLosses) != 0 {
		t.Fatalf("tick 1 losses = %+v, want none on a settled service", first.StablePodLosses)
	}
}

// A routing failure names the tick in front of the cause.
func TestObserveRoutingFailureNamesTheTick(t *testing.T) {
	d, svc, next := splitDecoderTraffic(t, "pair-v1")
	svc.Labels[query.LabelPairingProtocol] = "pair-old"
	if err := d.cluster.cli.Update(t.Context(), svc); err != nil {
		t.Fatal(err)
	}
	d.cluster.armRejection("update", "services", 1, errors.New("Service update refused"), "refused repair")
	err := d.runTick(t.Context(), next)
	want := fmt.Sprintf("replay: tick %d: ", next.Tick)
	if err == nil || !strings.HasPrefix(err.Error(), want) {
		t.Fatalf("tick %d returned %v, want the %q prefix", next.Tick, err, want)
	}
}

func mustParseWalk(t *testing.T) *Scenario {
	t.Helper()
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type afterTrafficRead struct {
	client.Client
	after func()
}

func (reader afterTrafficRead) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if err := reader.Client.List(ctx, list, options...); err != nil {
		return err
	}
	if _, endpoints := list.(*discoveryv1.EndpointSliceList); endpoints && (&client.ListOptions{}).ApplyOptions(options).LabelSelector != nil {
		reader.after()
	}
	return nil
}

func TestObserveUsesThePreviewSelectedAfterReadingTraffic(t *testing.T) {
	called := false
	options := Options{
		Observer:      func(TickView) { called = true },
		UpdatePreview: &UpdatePreviewOptions{Component: v1beta1.EngineComponent},
	}
	d, err := newDriver(t.Context(), mustParseWalk(t), options)
	if err != nil {
		t.Fatal(err)
	}
	d.cluster.cli = afterTrafficRead{d.cluster.cli, func() {
		d.opts.UpdatePreview = &UpdatePreviewOptions{Component: v1beta1.DecoderComponent}
	}}
	err = d.observe(t.Context(), 7)
	if err == nil || err.Error() != "replay: tick 7 has no replica for decoder" || called {
		t.Fatalf("preview returned %v and called the observer %t", err, called)
	}
}

func TestObserveSavesTheStartsBeforeCallingTheObserver(t *testing.T) {
	walk := mustParseWalk(t)
	options := Options{UpdatePreview: &UpdatePreviewOptions{Component: v1beta1.EngineComponent}}
	d, err := newDriver(t.Context(), walk, options)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	d.opts.Observer = func(view TickView) {
		calls++
		if view.UpdatePreview == nil {
			t.Fatalf("tick %d has no preview", view.Tick)
		}
		if len(d.previewStarts) != len(view.UpdatePreview.Starts) {
			t.Fatalf("tick %d saved %d of %d starts", view.Tick, len(d.previewStarts), len(view.UpdatePreview.Starts))
		}
		if view.Tick == 3 && (len(d.previewStarts) != 1 || d.previewStarts[0].Target != view.UpdatePreview.Target) {
			t.Fatalf("tick 3 saved starts %v for target %q", d.previewStarts, view.UpdatePreview.Target)
		}
	}
	for _, tick := range walk.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
	}
	if calls != len(walk.Timeline) {
		t.Fatalf("observer received %d of %d ticks", calls, len(walk.Timeline))
	}
}

// The apiserver lists in no order, so the view sorts the pods and the
// revisions by name before handing them to the observer.
func TestObserveSortsPodsAndRevisionsByName(t *testing.T) {
	s, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	podNames := []string{"svc-a-engine-z", "svc-a-engine-m", "svc-a-engine-a", "svc-a-engine-q", "svc-a-engine-b",
		"svc-a-engine-y", "svc-a-engine-c", "svc-a-engine-x", "svc-a-engine-d", "svc-a-engine-w"}
	for _, name := range podNames {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: name, Labels: d.selectorLabels(v1beta1.EngineComponent)}}
		if err := d.cluster.cli.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	revisionNames := []string{"svc-a-engine-z9", "svc-a-engine-m9", "svc-a-engine-a9", "svc-a-engine-q9", "svc-a-engine-b9"}
	for _, name := range revisionNames {
		rev := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: name}}
		if err := d.cluster.cli.Create(ctx, rev); err != nil {
			t.Fatal(err)
		}
	}
	d.cluster.cli = &observerReadClient{Client: d.cluster.cli, descending: true}
	var views []TickView
	d.opts.Observer = func(view TickView) { views = append(views, view) }
	if err := d.observe(ctx, 7); err != nil {
		t.Fatal(err)
	}
	var gotPods []string
	for _, p := range views[0].Pods[v1beta1.EngineComponent] {
		gotPods = append(gotPods, p.Name)
	}
	wantPods := append([]string{"svc-a-engine-0-default-0", "svc-a-engine-1-default-0"}, podNames...)
	slices.Sort(wantPods)
	if !slices.Equal(gotPods, wantPods) {
		t.Fatalf("pods = %v, want %v", gotPods, wantPods)
	}
	var gotRevisions []string
	for _, r := range views[0].Revisions {
		gotRevisions = append(gotRevisions, r.Name)
	}
	wantRevisions := append([]string{"svc-a-engine-f332566b"}, revisionNames...)
	slices.Sort(wantRevisions)
	if !slices.Equal(gotRevisions, wantRevisions) {
		t.Fatalf("revisions = %v, want %v", gotRevisions, wantRevisions)
	}
}

const restartWalk = `scenario: restart
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/runtime:v1}
    groups:
      - components: [engine]
        blueGreen: {}
  config: {requeue: 10s}
timeline:
  - tick: 1
    note: settled
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - ctrl.resync
  - tick: 4
    events:
      - ctrl.crash: {leaseWait: 1m}
  - tick: 5
    events:
      - ctrl.crash
`

// A manager restart between two passes changes nothing the run layer
// reads: the replacement finds the same recorded run under the same id
// and opens nothing again, and the Lease wait is the only mark the restart leaves,
// on the clock.
func TestAManagerRestartResumesTheRunFromStatus(t *testing.T) {
	s, err := Parse([]byte(restartWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	trace, err := Run(context.Background(), s, Options{})
	if err != nil {
		t.Fatalf("run: %v\n%s", err, trace)
	}
	for _, want := range []string{
		"tick=3 run outcome=opened stateChanged=true",
		"tick=4 apply ctrl.crash leaseWait=1m0s now=t+1m0s",
		"tick=5 apply ctrl.crash now=t+1m0s",
	} {
		if !strings.Contains(trace, want) {
			t.Errorf("trace lacks %q\n%s", want, trace)
		}
	}
	recordedRuns := map[string]string{}
	for _, line := range strings.Split(trace, "\n") {
		tick, rest, _ := strings.Cut(line, " ")
		if strings.HasPrefix(rest, "run active id=") {
			recordedRuns[tick] = rest
		}
		if strings.HasPrefix(rest, "run outcome=opened") && tick != "tick=3" {
			t.Errorf("the run opened again on %s\n%s", tick, trace)
		}
	}
	if recordedRuns["tick=3"] == "" || recordedRuns["tick=4"] != recordedRuns["tick=3"] || recordedRuns["tick=5"] != recordedRuns["tick=3"] {
		t.Fatalf("the recorded run changed across the restart: %v\n%s", recordedRuns, trace)
	}
}

func TestSurgeObserverReadsTheReplicasPresentWhenAPodStarts(t *testing.T) {
	scenario, err := Parse([]byte(plainWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	service := &scenario.Initial.Service
	service.Groups = nil
	service.Components["decoder"] = ComponentState{Replicas: 1, Image: service.Components["engine"].Image}
	index := int32(0)
	scenario.Timeline[2].Events = []TimelineEvent{
		{ID: "ir.missing", Args: EventArgs{Component: "decoder"}},
		{ID: "member.surgePodCreated", Args: EventArgs{Component: "engine", Index: &index}},
	}
	options := Options{
		Observer: func(view TickView) {
			if view.Tick == 3 && view.Replicas[v1beta1.DecoderComponent] == nil {
				t.Fatal("the service must recreate the decoder replica by the end of tick 3")
			}
		},
		UpdatePreview: &UpdatePreviewOptions{Component: v1beta1.EngineComponent},
	}
	want, err := Run(t.Context(), scenario, options)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	options.BeforeSurge = func(view TickView, _ TimelineEvent) error {
		calls++
		if view.Replicas[v1beta1.EngineComponent] == nil || view.Replicas[v1beta1.DecoderComponent] != nil {
			t.Fatal("only the engine replica should exist when its pod starts")
		}
		return nil
	}
	got, err := Run(t.Context(), scenario, options)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || got != want {
		t.Errorf("the observer must see one engine start and preserve the trace, saw %d starts", calls)
	}
}

// A component keeps its own readiness timeout when the operator supplies an invalid value.

func TestComponentTimeoutProjectsOnItsOwnAndKeepsTheInputIndependent(t *testing.T) {
	const window = 47 * time.Second
	original := ServiceState{Components: map[string]ComponentState{"engine": {InstanceReadyTimeout: &metav1.Duration{Duration: window}}}}
	d := &driver{service: cloneService(original)}
	projected := d.componentExt(v1beta1.EngineComponent)
	if projected.Lifecycle == nil || projected.Lifecycle.InstanceReadyTimeout == nil || projected.Lifecycle.InstanceReadyTimeout.Duration != window {
		t.Fatalf("the component supplied a readiness window of %s, got %+v", window, projected.Lifecycle)
	}
	projected.Lifecycle.InstanceReadyTimeout.Duration = time.Second
	if d.service.Components["engine"].InstanceReadyTimeout.Duration != window {
		t.Error("changing the projected replica also changed the service")
	}
	d.service.Components["engine"].InstanceReadyTimeout.Duration = 2 * time.Second
	if original.Components["engine"].InstanceReadyTimeout.Duration != window {
		t.Error("changing one run also changed the next run's starting service")
	}
}

func TestInvalidOperatorTimeoutLeavesTheComponentWindowInForce(t *testing.T) {
	for _, value := range []string{"0s", "invalid"} {
		walk := strings.Replace(pairedRebuildWalk, "instanceReadyTimeout: 30m", "instanceReadyTimeout: "+value, 1)
		t.Run(value, func(t *testing.T) {
			checkSurgeDeadlines(t, recreateViews(t, walk), 0)
			override := strings.Replace(walk, "decoder: {replicas: 6", "decoder: {instanceReadyTimeout: 47s, replicas: 6", 1)
			checkSurgeDeadlines(t, recreateViews(t, override), 47*time.Second)
		})
	}
}

// The observer reports the first read that failed.

type observerReadCase struct {
	name     string
	resource runtime.Object
	read     int
	nextRows bool
	preview  v1beta1.ComponentType
	want     string
}

func TestObserveReturnsTheFirstReadError(t *testing.T) {
	for _, check := range []observerReadCase{
		{"service", &v1beta1.InferenceService{}, 1, false, "", "replay: read service: read refused"},
		{"routing protocol", &corev1.ServiceList{}, 1, false, "", "replay: tick 7: list routing Services: read refused"},
		{"revisions", &appsv1.ControllerRevisionList{}, 1, false, "", "replay: list revisions for the observer: read refused"},
		{"replica", &v1beta1.InferenceReplica{}, 1, false, "", "replay: read replica svc-a-engine: read refused"},
		{"pods", &corev1.PodList{}, 1, false, "", "replay: list pods of engine for the observer: read refused"},
		{"replica pass before traffic", &corev1.ServiceList{}, 2, true, v1beta1.EngineComponent, "replay: tick 7: read engine replica update: read refused"},
		{"traffic before missing preview replica", &corev1.ServiceList{}, 2, false, v1beta1.DecoderComponent, "read traffic sample Services: read refused"},
		{"traffic endpoints", &discoveryv1.EndpointSliceList{}, 1, false, "", "read traffic sample EndpointSlices: read refused"},
		{"preview pass", &corev1.NodeList{}, 1, false, v1beta1.EngineComponent, "replay: tick 7 preview engine updates: read refused"},
	} {
		t.Run(check.name, func(t *testing.T) { check.run(t) })
	}
}

func (check observerReadCase) run(t *testing.T) {
	t.Helper()
	d, err := newDriver(t.Context(), mustParseWalk(t), Options{ObserveReplicaUpdates: check.nextRows})
	if err != nil {
		t.Fatal(err)
	}
	if check.preview != "" {
		d.opts.UpdatePreview = &UpdatePreviewOptions{Component: check.preview}
	}
	d.opts.Observer = func(TickView) { t.Error("observer received an incomplete tick") }
	previous := []UpdateStart{{Index: 1, Target: "previous-version"}}
	d.previewStarts = slices.Clone(previous)
	cause := errors.New("read refused")
	d.cluster.cli = &observerReadClient{Client: d.cluster.cli, resource: reflect.TypeOf(check.resource), remaining: check.read, cause: cause}
	err = d.observe(t.Context(), 7)
	if !errors.Is(err, cause) || err.Error() != check.want {
		t.Fatalf("got %v, want %q wrapping the refused read", err, check.want)
	}
	if !reflect.DeepEqual(d.previewStarts, previous) {
		t.Fatalf("failed read changed the saved starts to %v", d.previewStarts)
	}
}
