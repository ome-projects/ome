package replay

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const scaleWalk = `scenario: scale-one-component
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 3, image: example.com/engine:v1, externalScaler: true}
      decoder: {replicas: 2, image: example.com/decoder:v1}
timeline:
  - tick: 1
`

func TestReplicaScalePublishesOnlyTheSelectedCount(t *testing.T) {
	ctx := t.Context()
	s, err := Parse([]byte(scaleWalk), testVocabulary())
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	replica := func(c v1beta1.ComponentType) *v1beta1.InferenceReplica {
		t.Helper()
		ir, err := d.replica(ctx, c)
		if err != nil {
			t.Fatal(err)
		}
		return ir
	}
	service, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	peer := replica(v1beta1.DecoderComponent)
	ext := v1beta1.SpecOf(&service.Spec, v1beta1.EngineComponent).Extension
	if ext.MinReplicas == nil || *ext.MinReplicas != 3 || ext.MaxReplicas != 3 ||
		ext.Autoscaler == nil || ext.Autoscaler.Class != v1beta1.AutoscalerExternal {
		t.Fatalf("service declares bounds %v..%d and autoscaler %v", ext.MinReplicas, ext.MaxReplicas, ext.Autoscaler)
	}
	before := replica(v1beta1.EngineComponent)
	if before.Spec.Autoscaler == nil || before.Spec.Autoscaler.Class != v1beta1.AutoscalerExternal {
		t.Fatalf("projected autoscaler = %v, want External", before.Spec.Autoscaler)
	}
	scale := TimelineEvent{ID: "replica.scale", Args: EventArgs{Component: "engine", To: ptr.To(int32(2))}}
	if err := d.apply(ctx, scale); err != nil {
		t.Fatal(err)
	}
	after := replica(v1beta1.EngineComponent)
	want := before.DeepCopy()
	want.Spec.Replicas = scale.Args.To
	want.Generation++
	want.ResourceVersion = after.ResourceVersion
	if after.ResourceVersion == before.ResourceVersion || !equality.Semantic.DeepEqual(after, want) {
		t.Fatalf("replica after /scale = %+v, want %+v", after, want)
	}
	unchanged, err := d.liveService(ctx)
	if err != nil || !equality.Semantic.DeepEqual(service, unchanged) || !equality.Semantic.DeepEqual(peer, replica(v1beta1.DecoderComponent)) {
		t.Fatalf("/scale changed the service or the other replica: %v", err)
	}
	if err := d.apply(ctx, scale); err != nil || !equality.Semantic.DeepEqual(after, replica(v1beta1.EngineComponent)) {
		t.Fatalf("a repeat write changed the replica: %v", err)
	}
	for tick := 1; tick <= 2; tick++ {
		if err := d.runTick(ctx, Tick{Tick: tick}); err != nil {
			t.Fatal(err)
		}
		got := replica(v1beta1.EngineComponent)
		if *got.Spec.Replicas != 2 || got.Status.Replicas != 2 || got.Status.ReadyReplicas != 2 ||
			got.Generation != after.Generation || got.Status.ObservedGeneration != got.Generation || got.Status.LabelSelector != before.Status.LabelSelector {
			t.Fatalf("tick %d: engine generation %d, desired %d, status %+v", tick, got.Generation, *got.Spec.Replicas, got.Status)
		}
		if got := replica(v1beta1.DecoderComponent); *got.Spec.Replicas != 2 || got.Status.ReadyReplicas != 2 || got.Generation != peer.Generation {
			t.Fatalf("tick %d: decoder changed: %+v", tick, got)
		}
		live, err := d.liveService(ctx)
		if err != nil || live.Generation != service.Generation || !equality.Semantic.DeepEqual(live.Spec, service.Spec) {
			t.Fatalf("tick %d: service bounds or generation changed: %v", tick, err)
		}
	}
}

func TestReplicaScaleFollowsTheLastWriteAndTheProjector(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 1}
      - replica.scale: {component: engine, to: 3}
      - replica.scale: {component: decoder, to: 4}
  - tick: 3
    events:
      - replica.scale: {component: engine, to: 0}
  - tick: 4
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		engine, peer := v.Replicas[v1beta1.EngineComponent], v.Replicas[v1beta1.DecoderComponent]
		// Without a scale-to-zero policy OME plans one Instance for zero.
		// The projector then restores the service's count of three.
		wantEngine, wantPeer := int32(3), int32(2)
		if v.Tick == 2 {
			wantPeer = 4
			if engine.Status.ReadyReplicas != 3 {
				t.Errorf("two writes before a pass replaced a serving pod: %+v", engine.Status)
			}
		}
		if v.Tick == 3 {
			wantEngine = 1
		}
		if *engine.Spec.Replicas != 3 || engine.Status.Replicas != wantEngine || *peer.Spec.Replicas != 2 || peer.Status.Replicas != wantPeer {
			t.Errorf("tick %d: engine desired/observed %d/%d, decoder %d/%d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas, *peer.Spec.Replicas, peer.Status.Replicas)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

func TestReplicaScaleRefusesInvalidWrites(t *testing.T) {
	for _, tc := range []struct{ event, want string }{
		{"replica.scale: {component: engine, to: 0}", ""},
		{"replica.scale: {component: engine}", "nonnegative"},
		{"replica.scale: {to: 2}", "component"},
		{"replica.scale: {component: engine, to: -1}", "nonnegative"},
		{"replica.scale[up]: {component: engine, to: 2}", "no variant"},
		{"replica.scale: {component: engine, to: 2, image: example.com/engine:v2}", "argument"},
	} {
		_, err := Parse([]byte(scenarioHead+"  - tick: 1\n    events:\n      - "+tc.event+"\n"), testVocabulary())
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.event, err, tc.want)
		}
	}
	for _, tc := range []struct{ events, want string }{
		{"      - replica.scale: {component: router, to: 2}\n", "not declared"},
		{"      - ir.missing: {component: engine}\n      - replica.scale: {component: engine, to: 2}\n", "not found"},
	} {
		_, err := runWalk(t, scaleWalk+"  - tick: 2\n    events:\n"+tc.events, nil)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.events, err, tc.want)
		}
	}
	s, err := Parse([]byte(scaleWalk), testVocabulary())
	if err != nil {
		t.Fatal(err)
	}
	d, err := newDriver(t.Context(), s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		to   *int32
		want string
	}{{nil, "needs the new replica count"}, {ptr.To(int32(-1)), "nonnegative"}} {
		err := d.apply(t.Context(), TimelineEvent{ID: "replica.scale", Args: EventArgs{Component: "engine", To: tc.to}})
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("a write of %v: got %v, want %q", tc.to, err, tc.want)
		}
	}
}

// A walk can keep a member's status for one pass. The member then leaves its
// pods alone until its next publication reads the scaler's count.
func TestReplicaScaleWaitsWhileTheStatusIsKept(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 2}
      - ir.stale: {component: engine, lag: status}
  - tick: 3
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		engine, pods := v.Replicas[v1beta1.EngineComponent], len(v.Pods[v1beta1.EngineComponent])
		want := 2
		if v.Tick == 2 {
			want = 3
		}
		if *engine.Spec.Replicas != 2 || int(engine.Status.Replicas) != want || pods != want {
			t.Errorf("tick %d: engine desired %d, published %d, pods %d, want 2, %d and %d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas, pods, want, want)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// A replica deleted and projected again after a scaler's write is created at
// the service's count. Its member reads no count while no object exists.
func TestReplicaScaleWaitsForAReplicaProjectedAgain(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: engine, to: 2}
  - tick: 3
    events:
      - replica.reprojected: {component: engine}
  - tick: 4
  - tick: 5
`
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if engine := v.Replicas[v1beta1.EngineComponent]; v.Tick == 5 && (engine == nil || *engine.Spec.Replicas != 3) {
			t.Errorf("tick 5: the replica projected again = %+v, want 3 replicas", engine)
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}

// An edit of the service's bounds leaves a side alone whose count an external
// scaler owns. On a side the service owns, the member follows the count the
// projector writes, at the publication after that pass.
func TestReplicaScaleLeavesBoundsEditsToTheProjector(t *testing.T) {
	const ticks = `  - tick: 2
    events:
      - replica.scale: {component: decoder, to: 3}
  - tick: 3
  - tick: 4
    events:
      - spec.replicas[up]: {component: engine, to: 5}
      - spec.replicas[up]: {component: decoder, to: 4}
  - tick: 5
`
	desired := map[int]int32{2: 2, 3: 2, 4: 4, 5: 4}
	published := map[int]int32{2: 3, 3: 2, 4: 2, 5: 4}
	_, err := runWalk(t, scaleWalk+ticks, func(v TickView) {
		if v.Tick == 1 {
			return
		}
		engine, decoder := v.Replicas[v1beta1.EngineComponent], v.Replicas[v1beta1.DecoderComponent]
		if *engine.Spec.Replicas != 3 || engine.Status.Replicas != 3 {
			t.Errorf("tick %d: the external side moved: desired %d, published %d", v.Tick, *engine.Spec.Replicas, engine.Status.Replicas)
		}
		if *decoder.Spec.Replicas != desired[v.Tick] || decoder.Status.Replicas != published[v.Tick] {
			t.Errorf("tick %d: decoder desired %d, published %d, want %d and %d", v.Tick, *decoder.Spec.Replicas, decoder.Status.Replicas, desired[v.Tick], published[v.Tick])
		}
	})
	if err != nil {
		t.Fatal(err)
	}
}
