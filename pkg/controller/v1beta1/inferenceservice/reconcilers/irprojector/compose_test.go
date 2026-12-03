package irprojector

import (
	"context"
	"errors"
	"maps"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// composingService is a service over a referenced engine, decoder and
// router with a rollout block carrying the given pairing protocol.
func composingService(name, protocol string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"},
		Spec: v1beta1.InferenceServiceSpec{
			ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}, Router: []string{"router-a"}},
			Rollout:     &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}}}},
		},
	}
	if protocol != "" {
		isvc.Spec.Rollout.PairingProtocol = &protocol
	}
	return isvc
}

// ownedReplica is a standalone replica as its owner wrote it: its own
// count, a user annotation, a partition of its own under lifecycle and the
// reserved pacing budget.
func ownedReplica(name string, c v1beta1.ComponentType, replicas int32) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a", Annotations: map[string]string{"team.example.com/owner": "pool-team"}},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: c,
			Replicas:  ptr.To(replicas),
			Runners:   []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}},
			Lifecycle: &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod}},
			Pacing:    &v1beta1.InferenceReplicaPacing{MaxUnavailable: ptr.To(intstr.FromInt32(1))},
		},
	}
}

// composeClient holds objs under a write counter and answers live reads
// from the same store.
func composeClient(t *testing.T, objs ...client.Object) (client.Client, *fakeclient.Calls) {
	t.Helper()
	writes := fakeclient.CountingWrites()
	return fakeclient.New(t, writes, fakeclient.WithObjects(objs...)), writes
}

func readReplica(t *testing.T, c client.Client, name string) *v1beta1.InferenceReplica {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: name}, ir); err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return ir
}

// ComposeRolloutControl writes the five rollout-control fields and the
// annotation and nothing else: the pairing protocol reaches the engine and
// the decoder and never the router, the pause follows the service's
// annotation, the partition is the canary's at the replica's own count and
// capped at it, and the owner's count, templates, strategy, budget and
// annotations stand. A second pass with nothing to change writes nothing.
func TestComposeRolloutControl_WritesTheRolloutControlFieldsOnly(t *testing.T) {
	ctx := context.Background()
	isvc := composingService("chat", "nixl-v2")
	isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: constants.PausedRolloutFreezeValue}
	engine, decoder, router := ownedReplica("pool-a", v1beta1.EngineComponent, 8), ownedReplica("pool-d", v1beta1.DecoderComponent, 4), ownedReplica("router-a", v1beta1.RouterComponent, 1)
	c, writes := composeClient(t, isvc, engine, decoder, router)
	canary := func(*v1beta1.InferenceService) PartitionResolver {
		return func(replicas int32) *int32 { return ptr.To(replicas + 5) }
	}

	for _, in := range []RolloutControl{
		{ISVC: isvc, Component: v1beta1.EngineComponent, Replica: engine, PartitionFor: canary},
		{ISVC: isvc, Component: v1beta1.DecoderComponent, Replica: decoder},
		{ISVC: isvc, Component: v1beta1.RouterComponent, Replica: router},
	} {
		if err := ComposeRolloutControl(ctx, c, c, in); err != nil {
			t.Fatalf("compose %s: %v", in.Component, err)
		}
	}
	if writes.Count() != 3 {
		t.Fatalf("writes = %d, want one per replica", writes.Count())
	}
	want := ComposedFieldsAnnotationValue("chat")
	for _, tc := range []struct {
		name      string
		replicas  int32
		protocol  *string
		partition *int32
	}{
		{"pool-a", 8, ptr.To("nixl-v2"), ptr.To(int32(8))},
		{"pool-d", 4, ptr.To("nixl-v2"), nil},
		{"router-a", 1, nil, nil},
	} {
		got := readReplica(t, c, tc.name)
		if got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] != want || got.Annotations["team.example.com/owner"] != "pool-team" {
			t.Errorf("%s annotations = %v", tc.name, got.Annotations)
		}
		if !got.Spec.Paused || got.Spec.PauseMode != v1beta1.PauseModeFreeze {
			t.Errorf("%s pause = %v/%q, want paused with the repair stopped too", tc.name, got.Spec.Paused, got.Spec.PauseMode)
		}
		if !ptr.Equal(got.Spec.PairingProtocol, tc.protocol) {
			t.Errorf("%s pairingProtocol = %v, want %v", tc.name, ptr.Deref(got.Spec.PairingProtocol, "<nil>"), ptr.Deref(tc.protocol, "<nil>"))
		}
		if got.Spec.Pacing == nil || !ptr.Equal(got.Spec.Pacing.Partition, tc.partition) || got.Spec.Pacing.MaxUnavailable == nil {
			t.Errorf("%s pacing = %+v, want partition %v and the owner's maxUnavailable", tc.name, got.Spec.Pacing, ptr.Deref(tc.partition, -1))
		}
		if ptr.Deref(got.Spec.Replicas, 0) != tc.replicas || len(got.Spec.Runners) != 1 || got.Spec.Lifecycle.UpdateStrategy.Type != v1beta1.UpdateStrategyRecreatePod {
			t.Errorf("%s user fields changed: %+v", tc.name, got.Spec)
		}
	}

	// Nothing to change: no write.
	fresh := readReplica(t, c, "pool-a")
	if err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: isvc, Component: v1beta1.EngineComponent, Replica: fresh, PartitionFor: canary}); err != nil {
		t.Fatalf("second compose: %v", err)
	}
	if writes.Count() != 3 {
		t.Fatalf("a pass with nothing to change wrote: writes = %d", writes.Count())
	}
}

// The write decides on the copy the pass read but lands on the live object:
// a copy behind a live write is read again, so the owner's concurrent edit
// is kept.
func TestComposeRolloutControl_WritesOverTheLiveObject(t *testing.T) {
	ctx := context.Background()
	isvc := composingService("chat", "")
	engine := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
	c, _ := composeClient(t, isvc, engine)
	live := readReplica(t, c, "pool-a")
	live.Spec.Replicas = ptr.To(int32(12))
	if err := c.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	stale := engine.DeepCopy()
	if err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: isvc, Component: v1beta1.EngineComponent, Replica: stale}); err != nil {
		t.Fatalf("compose from a stale copy: %v", err)
	}
	got := readReplica(t, c, "pool-a")
	if ptr.Deref(got.Spec.Replicas, 0) != 12 {
		t.Fatalf("the owner's live count was overwritten: replicas = %d", ptr.Deref(got.Spec.Replicas, 0))
	}
	if ComposedFieldsHolder(got) != "chat" {
		t.Fatalf("holder = %q, want chat", ComposedFieldsHolder(got))
	}
}

// A replica another service holds is left alone while that service stands
// (it exists, names the replica and declares a rollout), and the caller
// learns who holds it; the holder itself writes again.
func TestComposeRolloutControl_AnotherHolderKeepsTheReplica(t *testing.T) {
	ctx := context.Background()
	engine := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
	engine.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("other")
	c, writes := composeClient(t, engine, composingService("other", "v1"))
	err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: composingService("chat", "v1"), Component: v1beta1.EngineComponent, Replica: engine})
	var held *ComposedByAnotherError
	if !errors.As(err, &held) || held.Holder != "other" || held.Replica != "pool-a" {
		t.Fatalf("compose under another holder: err = %v, want ComposedByAnotherError naming other", err)
	}
	if writes.Count() != 0 {
		t.Fatalf("a held replica was written: writes = %d", writes.Count())
	}
	if err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: composingService("other", "v1"), Component: v1beta1.EngineComponent, Replica: engine}); err != nil {
		t.Fatalf("the holder composes: %v", err)
	}
	if got := readReplica(t, c, "pool-a"); ptr.Deref(got.Spec.PairingProtocol, "") != "v1" {
		t.Fatalf("the holder's write did not land: %+v", got.Spec)
	}
}

func TestComposeKeepsThePauseAfterTheServiceChanges(t *testing.T) {
	for _, name := range []string{"recreated", "different replica", "rollout removed", "pause added", "plan changed", "deleting", "absent"} {
		t.Run(name, func(t *testing.T) {
			service := composingService("svc", "")
			service.UID = "first"
			current := service.DeepCopy()
			switch name {
			case "recreated":
				current.UID = "second"
			case "different replica":
				current.Spec.ReplicaRefs.Engine = []string{"pool-b"}
			case "rollout removed":
				current.Spec.Rollout = nil
			case "pause added":
				current.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
			case "plan changed":
				current.Generation++
				current.Spec.Rollout.PairingProtocol = ptr.To("v2")
			case "deleting":
				now := metav1.Now()
				current.DeletionTimestamp = &now
				current.Finalizers = []string{"example.com/cleanup"}
			}
			ir := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
			ir.Spec.Paused = true
			objects := []client.Object{ir}
			if name != "absent" {
				objects = append(objects, current)
			}
			c, writes := composeClient(t, objects...)
			err := ComposeRolloutControl(t.Context(), c, c, RolloutControl{ISVC: service, Component: ir.Spec.Component, Replica: ir})
			if (name == "absent" && !apierrors.IsNotFound(err)) || (name != "absent" && !apierrors.IsConflict(err)) {
				t.Fatalf("expected a fresh pass after the service changed, got %v", err)
			}
			got := readReplica(t, c, ir.Name)
			if writes.Count() != 0 || !got.Spec.Paused || ComposedFieldsHolder(got) != "" {
				t.Fatalf("earlier request changed a paused replica: writes=%d paused=%t holder=%q", writes.Count(), got.Spec.Paused, ComposedFieldsHolder(got))
			}
		})
	}
}

func TestComposeReadsTheServiceAgainAfterAConflict(t *testing.T) {
	service := composingService("svc", "")
	ir := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
	ir.Spec.Paused = true
	store := fakeclient.New(t, fakeclient.WithObjects(ir, service))
	attempts := 0
	c := interceptor.NewClient(store, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			attempts++
			if attempts != 1 {
				return c.Patch(ctx, obj, patch, opts...)
			}
			current := &v1beta1.InferenceService{}
			if err := c.Get(ctx, client.ObjectKeyFromObject(service), current); err != nil {
				return err
			}
			current.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
			if err := c.Update(ctx, current); err != nil {
				return err
			}
			return apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), ir.Name, errors.New("the replica changed"))
		},
	})
	err := ComposeRolloutControl(t.Context(), c, store, RolloutControl{ISVC: service, Component: ir.Spec.Component, Replica: ir})
	if !apierrors.IsConflict(err) || attempts != 1 || !readReplica(t, store, ir.Name).Spec.Paused {
		t.Fatalf("expected the new pause to stop the write after one attempt, got %d attempts and %v", attempts, err)
	}
}

// Releasing a replica keeps its pairing protocol and returns control to its owner.
func TestReleaseRolloutControl(t *testing.T) {
	ctx := context.Background()
	isvc := composingService("chat", "v1")
	isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	held := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
	other := ownedReplica("pool-b", v1beta1.EngineComponent, 2)
	other.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("other")
	free := ownedReplica("pool-c", v1beta1.EngineComponent, 2)
	c, writes := composeClient(t, isvc, held, other, free)
	canary := func(*v1beta1.InferenceService) PartitionResolver { return fixedPartition(3) }
	if err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: isvc, Component: v1beta1.EngineComponent, Replica: held, PartitionFor: canary}); err != nil {
		t.Fatal(err)
	}
	composed := readReplica(t, c, "pool-a")
	if !composed.Spec.Paused || composed.Spec.Pacing.Partition == nil {
		t.Fatalf("compose did not land: %+v", composed.Spec)
	}
	before := writes.Count()
	for _, ir := range []*v1beta1.InferenceReplica{composed, readReplica(t, c, "pool-b"), readReplica(t, c, "pool-c")} {
		if err := ReleaseRolloutControl(ctx, c, c, isvc, ir); err != nil {
			t.Fatalf("release %s: %v", ir.Name, err)
		}
	}
	if writes.Count() != before+1 {
		t.Fatalf("release wrote %d replicas, want the held one alone", writes.Count()-before)
	}
	released := readReplica(t, c, "pool-a")
	wantSpec := held.Spec.DeepCopy()
	wantSpec.PairingProtocol = ptr.To("v1")
	if !equality.Semantic.DeepEqual(released.Spec, *wantSpec) {
		t.Fatalf("released spec = %+v, want the owner's %+v", released.Spec, *wantSpec)
	}
	if _, has := released.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]; has || released.Annotations["team.example.com/owner"] != "pool-team" {
		t.Fatalf("released annotations = %v", released.Annotations)
	}
	if ComposedFieldsHolder(readReplica(t, c, "pool-b")) != "other" {
		t.Fatal("a replica another service holds was released")
	}
}

func TestReferencedPartitionCountsTheDefaultInstance(t *testing.T) {
	for _, count := range []*int32{nil, ptr.To(int32(0))} {
		ir := ownedReplica("pool-a", v1beta1.EngineComponent, 1)
		ir.Spec.Replicas = count
		isvc := composingService("svc", "")
		c, _ := composeClient(t, ir, isvc)
		err := ComposeRolloutControl(t.Context(), c, c, RolloutControl{
			ISVC: isvc, Component: ir.Spec.Component, Replica: ir,
			PartitionFor: func(*v1beta1.InferenceService) PartitionResolver {
				return func(n int32) *int32 { return &n }
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		got := readReplica(t, c, ir.Name)
		if !ptr.Equal(got.Spec.Replicas, count) || got.Spec.Pacing == nil || ptr.Deref(got.Spec.Pacing.Partition, -1) != 1 {
			t.Fatalf("the service must hold one Instance and preserve the owner's count: %+v", got.Spec)
		}
	}
}

// ComposedFieldsHolder reads the service out of the annotation value and
// nothing out of a missing one.
func TestComposedFieldsHolder(t *testing.T) {
	ir := &v1beta1.InferenceReplica{}
	if got := ComposedFieldsHolder(ir); got != "" {
		t.Fatalf("no annotation: holder = %q", got)
	}
	ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: ComposedFieldsAnnotationValue("chat")}
	if got := ComposedFieldsHolder(ir); got != "chat" {
		t.Fatalf("holder = %q, want chat", got)
	}
	if got := ComposedFieldsAnnotationValue("chat"); got != "chat:pacing.partition,paused,pauseMode,pacing.rollbackToRevision,pairingProtocol" {
		t.Fatalf("annotation value = %q", got)
	}
}

// Another service can take control when the recorded holder has no rollout for this replica.
func TestComposeRolloutControl_TakesOverAHoldThatDoesNotStand(t *testing.T) {
	withoutRollout := composingService("other", "")
	withoutRollout.Spec.Rollout = nil
	notNaming := composingService("other", "v1")
	notNaming.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-b"}}
	cases := map[string][]client.Object{
		"the holder is gone":                   nil,
		"the holder declares no rollout":       {withoutRollout},
		"the holder names a different replica": {notNaming},
	}
	for name, holders := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			engine := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
			engine.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("other")
			engine.Spec.Paused = true
			engine.Spec.PairingProtocol = ptr.To("other-protocol")
			isvc := composingService("chat", "v1")
			c, _ := composeClient(t, append([]client.Object{engine, isvc}, holders...)...)
			if err := ComposeRolloutControl(ctx, c, c, RolloutControl{ISVC: isvc, Component: v1beta1.EngineComponent, Replica: engine}); err != nil {
				t.Fatalf("compose over a hold that does not stand: %v", err)
			}
			got := readReplica(t, c, "pool-a")
			if ComposedFieldsHolder(got) != "chat" || got.Spec.Paused || ptr.Deref(got.Spec.PairingProtocol, "") != "v1" {
				t.Fatalf("takeover did not land: holder=%q spec=%+v", ComposedFieldsHolder(got), got.Spec)
			}
		})
	}
}

// failingReader answers every read with one error.
type failingReader struct {
	client.Reader
	err error
}

func (f failingReader) Get(context.Context, client.ObjectKey, client.Object, ...client.GetOption) error {
	return f.err
}

// HoldStands reads the holder: no holder, a holder that is gone, one without
// a rollout and one not naming the replica do not stand; one that names the
// replica with a rollout does; a read that fails is returned and read as
// standing.
func TestHoldStands(t *testing.T) {
	ctx := context.Background()
	held := func(holder string) *v1beta1.InferenceReplica {
		ir := ownedReplica("pool-a", v1beta1.EngineComponent, 2)
		if holder != "" {
			ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue(holder)
		}
		return ir
	}
	withoutRollout := composingService("chat", "")
	withoutRollout.Spec.Rollout = nil
	notNaming := composingService("chat", "v1")
	notNaming.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-b"}}
	cases := map[string]struct {
		ir         *v1beta1.InferenceReplica
		services   []client.Object
		wantHolder string
		wantStands bool
	}{
		"no holder":                     {ir: held(""), services: []client.Object{composingService("chat", "v1")}},
		"holder gone":                   {ir: held("chat"), wantHolder: "chat"},
		"holder without a rollout":      {ir: held("chat"), services: []client.Object{withoutRollout}, wantHolder: "chat"},
		"holder not naming the replica": {ir: held("chat"), services: []client.Object{notNaming}, wantHolder: "chat"},
		"holder standing":               {ir: held("chat"), services: []client.Object{composingService("chat", "v1")}, wantHolder: "chat", wantStands: true},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			c, _ := composeClient(t, append([]client.Object{tc.ir}, tc.services...)...)
			holder, stands, err := HoldStands(ctx, c, tc.ir)
			if err != nil || holder != tc.wantHolder || stands != tc.wantStands {
				t.Fatalf("HoldStands = (%q, %v, %v), want (%q, %v, nil)", holder, stands, err, tc.wantHolder, tc.wantStands)
			}
		})
	}
	t.Run("holder unreadable", func(t *testing.T) {
		holder, stands, err := HoldStands(ctx, failingReader{err: errors.New("the cache is down")}, held("chat"))
		if err == nil || holder != "chat" || !stands {
			t.Fatalf("HoldStands under a failed read = (%q, %v, %v), want the hold kept and the error", holder, stands, err)
		}
	})
}

// ReleaseHold gives a held replica back to its owner whoever the holder is,
// and writes nothing on a replica held by nobody.
func TestReleaseHold(t *testing.T) {
	ctx := context.Background()
	held := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
	held.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("gone")
	held.Spec.Paused = true
	held.Spec.PairingProtocol = ptr.To("v1")
	free := ownedReplica("pool-c", v1beta1.EngineComponent, 2)
	c, writes := composeClient(t, held, free)
	if sent, err := ReleaseHold(ctx, c, c, held); err != nil || !sent {
		t.Fatalf("expected one release patch, sent=%t err=%v", sent, err)
	}
	got := readReplica(t, c, "pool-a")
	if _, has := got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]; has || got.Spec.Paused || ptr.Deref(got.Spec.PairingProtocol, "") != "v1" {
		t.Fatalf("the hold was not released: %+v %+v", got.Annotations, got.Spec)
	}
	if got.Annotations["team.example.com/owner"] != "pool-team" || ptr.Deref(got.Spec.Replicas, 0) != 8 {
		t.Fatalf("the owner's fields changed: %+v %+v", got.Annotations, got.Spec)
	}
	before := writes.Count()
	if sent, err := ReleaseHold(ctx, c, c, free); err != nil || sent {
		t.Fatalf("expected no release patch, sent=%t err=%v", sent, err)
	}
	if writes.Count() != before {
		t.Fatalf("a replica held by nobody was written")
	}
}

func TestReleaseHoldKeepsTheNextServicesPause(t *testing.T) {
	old := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
	old.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("first")
	live := old.DeepCopy()
	live.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("second")
	live.Spec.Paused = true
	c, writes := composeClient(t, live)
	if sent, err := ReleaseHold(t.Context(), c, c, old); sent || !apierrors.IsConflict(err) {
		t.Errorf("expected to retry after the holder changed, sent=%t err=%v", sent, err)
	}
	got := readReplica(t, c, old.Name)
	if writes.Count() != 0 || !got.Spec.Paused || ComposedFieldsHolder(got) != "second" {
		t.Fatalf("cleanup changed the new service's pause: writes=%d paused=%t holder=%q", writes.Count(), got.Spec.Paused, ComposedFieldsHolder(got))
	}
}

func TestReleaseHoldKeepsAServiceThatResumedItsRollout(t *testing.T) {
	ir := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
	service := composingService("first", "")
	ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue(service.Name)
	ir.Spec.Paused = true
	c, writes := composeClient(t, ir, service)
	if sent, err := ReleaseHold(t.Context(), c, c, ir); err != nil || sent {
		t.Fatalf("expected no release patch, sent=%t err=%v", sent, err)
	}
	if writes.Count() != 0 || !readReplica(t, c, ir.Name).Spec.Paused {
		t.Fatal("cleanup removed the pause of a service that resumed its rollout")
	}
}

func TestComposeLeavesAReplacementReplicaAlone(t *testing.T) {
	old := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
	old.UID = "first"
	router := ownedReplica(old.Name, v1beta1.RouterComponent, 2)
	router.UID = "second"
	c, writes := composeClient(t, router)
	err := ComposeRolloutControl(t.Context(), c, c, RolloutControl{
		ISVC: composingService("chat", "v2"), Component: v1beta1.EngineComponent, Replica: old,
	})
	if !apierrors.IsConflict(err) || writes.Count() != 0 {
		t.Fatalf("a pass for the old engine reached the replacement router: writes=%d err=%v", writes.Count(), err)
	}
}

// countingReader counts the InferenceService reads made through it.
type countingReader struct {
	client.Reader
	services map[string]int
}

func (r *countingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceService); ok {
		r.services[key.Name]++
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

// Each write checks the service making it. Two roles held by the same
// other service share one read of that service.
func TestComposeRolloutControl_ReadsAnotherServicesHoldOncePerPass(t *testing.T) {
	ctx := context.Background()
	chat := composingService("chat", "v1")
	mine := ownedReplica("pool-a", v1beta1.EngineComponent, 8)
	mine.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("chat")
	free := ownedReplica("pool-d", v1beta1.DecoderComponent, 2)
	theirs := ownedReplica("router-a", v1beta1.RouterComponent, 1)
	theirs.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("other")
	theirsToo := ownedReplica("pool-b", v1beta1.EngineComponent, 1)
	theirsToo.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue("other")
	other := composingService("other", "v1")
	other.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-b"}, Router: []string{"router-a"}}
	c, _ := composeClient(t, mine, free, theirs, theirsToo, chat, other)
	reads := &countingReader{Reader: c, services: map[string]int{}}

	holders := NewHolderReads(reads)
	for _, in := range []RolloutControl{
		{ISVC: chat, Component: v1beta1.EngineComponent, Replica: mine, Holders: holders},
		{ISVC: chat, Component: v1beta1.DecoderComponent, Replica: free, Holders: holders},
	} {
		if err := ComposeRolloutControl(ctx, c, reads, in); err != nil {
			t.Fatal(err)
		}
	}
	if want := map[string]int{chat.Name: 2}; !maps.Equal(reads.services, want) {
		t.Fatalf("service reads for two writes = %v, want %v", reads.services, want)
	}
	for _, in := range []RolloutControl{
		{ISVC: chat, Component: v1beta1.RouterComponent, Replica: theirs, Holders: holders},
		{ISVC: chat, Component: v1beta1.EngineComponent, Replica: theirsToo, Holders: holders},
	} {
		var held *ComposedByAnotherError
		if err := ComposeRolloutControl(ctx, c, reads, in); !errors.As(err, &held) {
			t.Fatalf("compose under another service's standing hold: err = %v, want ComposedByAnotherError", err)
		}
	}
	if want := map[string]int{chat.Name: 2, other.Name: 1}; !maps.Equal(reads.services, want) {
		t.Fatalf("service reads after two roles held by the other service = %v, want %v", reads.services, want)
	}
}

func TestAnotherServiceKeepsAResumedRollout(t *testing.T) {
	holder := composingService("first", "")
	ir := ownedReplica("pool-a", v1beta1.EngineComponent, 4)
	ir.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = ComposedFieldsAnnotationValue(holder.Name)
	ir.Spec.Paused = true
	c, writes := composeClient(t, ir, holder)
	holders := NewHolderReads(c)
	earlier := holder.DeepCopy()
	earlier.Spec.Rollout = nil
	holders.seen[client.ObjectKeyFromObject(holder)] = earlier

	err := ComposeRolloutControl(t.Context(), c, c, RolloutControl{
		ISVC: composingService("second", ""), Component: ir.Spec.Component, Replica: ir, Holders: holders,
	})
	var held *ComposedByAnotherError
	if !errors.As(err, &held) || held.Holder != holder.Name {
		t.Fatalf("expected the first service to keep its rollout, got %v", err)
	}
	got := readReplica(t, c, ir.Name)
	if writes.Count() != 0 || !got.Spec.Paused || ComposedFieldsHolder(got) != holder.Name {
		t.Fatalf("the second service changed the first service's pause, writes=%d holder=%q", writes.Count(), ComposedFieldsHolder(got))
	}
}
