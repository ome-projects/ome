package coordination

import (
	"context"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// mixedPairingService is an engine and a decoder under one RollingUpdate
// group, mid-roll: the engine's Instance already serves version 2 while the
// decoder's still serves version 1, each side's replica mid-update.
func mixedPairingService() (*v1beta1.InferenceService, []runtime.Object) {
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{},
		}},
	}
	replica := func(component v1beta1.ComponentType) *v1beta1.InferenceReplica {
		name := isvc.Name + "-" + string(component)
		return &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: isvc.Namespace},
			Spec:       v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(1)},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas: 1, ServingReplicas: 1,
				CurrentRevision: name + "-v1", UpdateRevision: name + "-v2",
			},
		}
	}
	objs := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "v2", 0),
		buildPod(isvc, v1beta1.DecoderComponent, "v1", 0),
		replica(v1beta1.EngineComponent), replica(v1beta1.DecoderComponent),
	}
	return isvc, objs
}

// countEvents is how many of the recorder's events carry the reason.
func countEvents(events []string, reason string) int {
	n := 0
	for _, e := range events {
		if strings.Contains(e, " "+reason+" ") {
			n++
		}
	}
	return n
}

// An engine and a decoder roll under a RollingUpdate group; the engine's
// Instance serves version 2 while the decoder's still serves version 1.
// The pass that first sees the two revisions side by side records one
// MixedPairingObserved event. The passes after it see the same picture
// and record nothing more: a roll that keeps the picture for ten
// minutes writes one event, not one per pass, so the events that follow
// (the run's close among them) keep their share of the service's event
// budget.
func TestReconcile_MixedPairingRecordedOncePerRoll(t *testing.T) {
	t.Parallel()
	isvc, objs := mixedPairingService()
	c := testClient(objs...)
	rec := record.NewFakeRecorder(64)
	for pass := 1; pass <= 3; pass++ {
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	events := drainEvents(rec)
	if got := countEvents(events, EventReasonMixedPairingObserved); got != 1 {
		t.Fatalf("three passes over one mixed picture recorded %s %d time(s), want 1: %v", EventReasonMixedPairingObserved, got, events)
	}
	group := isvc.Status.RolloutCoordination.Groups[0]
	if !group.MixedPairing {
		t.Fatalf("the status must carry the picture while it holds; got %+v", group)
	}

	// The decoder reaches version 2: the picture is uniform again and the
	// status says so. A later push that splits the sides again is a new
	// observation and its event is recorded again.
	pass := func(label string) {
		t.Helper()
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	relabel := func(component v1beta1.ComponentType, revision string) {
		t.Helper()
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: isvc.Namespace, Name: podName(isvc.Name, component, 0)}
		if err := c.Get(context.Background(), key, pod); err != nil {
			t.Fatalf("get %s: %v", key.Name, err)
		}
		pod.Labels[query.LabelRevisionHash] = revision
		if err := c.Update(context.Background(), pod); err != nil {
			t.Fatalf("update %s: %v", key.Name, err)
		}
	}
	relabel(v1beta1.DecoderComponent, "v2")
	pass("uniform picture")
	if group := isvc.Status.RolloutCoordination.Groups[0]; group.MixedPairing {
		t.Fatalf("both sides on version 2 must clear the picture; got %+v", group)
	}
	relabel(v1beta1.EngineComponent, "v3")
	pass("second roll")
	pass("second roll, next pass")
	if got := countEvents(drainEvents(rec), EventReasonMixedPairingObserved); got != 1 {
		t.Fatalf("the second roll's split must be recorded once more, got %d", got)
	}
}

// recordObservations records each observation's event on the pass it begins
// and counts it on every pass it holds; a pass that finds it already on the
// previous status, or finds it gone, records no event.
func TestRecordObservations_RecordsTheEventOnTheFirstPassOnly(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	g := ResolvedGroup{Name: "0", Policy: v1beta1.CoordinationPolicyRollingUpdate}
	type status = v1beta1.RolloutCoordinationGroupStatus
	for _, tc := range []struct {
		name           string
		previous, next status
		want           []string
	}{
		{"both begin", status{}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonMixedPairingObserved, EventReasonRatioSkewRejected}},
		{"both hold", status{MixedPairing: true, SurgeHeldByRatio: true}, status{MixedPairing: true, SurgeHeldByRatio: true}, nil},
		{"both end", status{MixedPairing: true, SurgeHeldByRatio: true}, status{}, nil},
		{"the refusal begins under a held picture", status{MixedPairing: true}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonRatioSkewRejected}},
		{"the refusal returns after a pass without it", status{MixedPairing: true}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonRatioSkewRejected}},
		{"nothing observed", status{}, status{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := record.NewFakeRecorder(8)
			recordObservations(rec, isvc, g, tc.previous, tc.next, nil)
			var got []string
			for _, e := range drainEvents(rec) {
				got = append(got, strings.Fields(e)[1])
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("events %v, want %v", got, tc.want)
			}
		})
	}
	// A nil recorder records nothing, as with every emitter here.
	recordObservations(nil, isvc, g, status{}, status{MixedPairing: true, SurgeHeldByRatio: true}, nil)
}

// RatioBalanced pacing holds a member's next start while the member runs
// ahead of its peer by more than the tolerance: 12 engines with 4 already on
// version 2 beside 8 decoders with none, at tolerance 20. The event names the
// move that was held by the member's strategy: a recreate or an in-place
// restart under a drain-first strategy, a surge start under SurgeThenDrain.
func TestReconcile_RatioHoldEventNamesTheHeldMove(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, tc := range []struct {
		name     string
		strategy v1beta1.UpdateStrategyType
		want     string
	}{
		{"recreate", v1beta1.UpdateStrategyRecreatePod, "held the next recreate of engine in group 0"},
		{"in-place restart", v1beta1.UpdateStrategyInPlaceIfPossible, "held the next in-place restart of engine in group 0"},
		{"surge start", v1beta1.UpdateStrategySurgeThenDrain, "held the next surge start of engine in group 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{
				eng: {desired: 12, strategy: tc.strategy, promoted: 4},
				dec: {desired: 8, strategy: tc.strategy},
			}
			isvc := batchService(batchGroupFixture{tolerance: int32Ptr(20)}, members)
			c := testClient(batchReplica(eng, members[eng]), batchReplica(dec, members[dec]))
			rec := record.NewFakeRecorder(16)
			if _, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
				ComponentDeploymentModes: testOMENativeModes(eng, dec),
				ComponentRunnerPorts:     testComponentRunnerPorts(),
			}); err != nil {
				t.Fatalf("pass: %v", err)
			}
			var got []string
			for _, e := range drainEvents(rec) {
				if strings.Contains(e, " "+EventReasonRatioSkewRejected+" ") {
					got = append(got, e)
				}
			}
			if len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("%s events %q, want one naming %q", EventReasonRatioSkewRejected, got, tc.want)
			}
		})
	}
}

func TestReconcile_ReportsTheEngineWaitingForRecovery(t *testing.T) {
	t.Parallel()
	eng, router := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 8, strategy: surge, surging: 1}, router: {desired: 8, strategy: surge, promoted: 8},
	}
	isvc := batchService(batchGroupFixture{components: []v1beta1.ComponentType{eng, router}, tolerance: int32Ptr(25)}, members)
	engine, peer := batchReplica(eng, members[eng]), batchReplica(router, members[router])
	peer.Status.CurrentRevision = peer.Status.UpdateRevision
	for range 3 {
		oldPodGone(engine)
	}
	allowed, gate, why := batchGate(t, isvc, testClient(engine, peer), eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("with five engines serving, the second replacement must wait: allowed=%v, gate=%s, reason=%q", allowed, gate, why)
	}
	engine.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: engine.Status.UpdateRevision, Reason: why}
	c := testClient(engine, peer)
	rec := record.NewFakeRecorder(16)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec,
		ComponentDeploymentModes: testOMENativeModes(eng, router), ComponentRunnerPorts: testComponentRunnerPorts(),
	}); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(rec)
	if !isvc.Status.RolloutCoordination.Groups[0].SurgeHeldByRatio || countEvents(events, EventReasonRatioSkewRejected) != 1 ||
		!strings.Contains(strings.Join(events, "\n"), "held the next surge start of engine") {
		t.Fatalf("the service must report the engine waiting for its first replacement, got %v", events)
	}
}

// stageEngineRefusal writes the replica's hold for a refused engine start,
// with the case's target, template and return request staged on it first.
func stageEngineRefusal(t *testing.T, ctx context.Context, c client.Client, gate v1beta1.RolloutHoldGate, why, target, template string, rollback bool) {
	t.Helper()
	eng := v1beta1.EngineComponent
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-engine"}, ir); err != nil {
		t.Fatal(err)
	}
	if template != "" {
		ir.Generation++
		ir.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: template}
		ir.Status.ObservedTemplateHash = "version-two"
	}
	if rollback {
		ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{RollbackToRevision: &ir.Status.CurrentRevision}
	}
	ir.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: batchRevision(eng, target), Reason: why}
	if err := c.Update(ctx, ir); err != nil {
		t.Fatal(err)
	}
}

// decideGroupHold builds the group's observation from the staged replicas
// and returns what the group decides about held starts.
func decideGroupHold(t *testing.T, ctx context.Context, c client.Client, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) GroupTransition {
	t.Helper()
	group := ResolveGateContextWithDefaults(ctx, c, isvc, comp, GroupDefaults{}).Group
	obs, err := buildGroupObservation(ctx, c, isvc, group, nil)
	if err != nil {
		t.Fatal(err)
	}
	obs.OriginalReplicas = isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original
	return ComputeTransition(obs)
}

func TestReconcile_TheGroupReportsTheFourthEngineWaiting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	eng := v1beta1.EngineComponent
	for _, tc := range []struct {
		name     string
		open     int32
		promoted int32
		target   string
		template string
		rollback bool
		want     bool
	}{
		{"room for the third replacement", 2, 0, "", "", false, false},
		{"the fourth replacement waits", 3, 0, "target", "", false, true},
		{"a refusal on the old version", 3, 0, "old", "", false, false},
		{"the preceding batch still has three replacements to finish", 3, 1, "target", "", false, false},
		{"new templates await their first status", 3, 0, "target", "version-three", false, false},
		{"the same templates have a later generation", 3, 0, "target", "version-two", false, true},
		{"the replica now requests a return", 3, 0, "target", "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: tc.open, promoted: tc.promoted})
			allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
			if allowed != (tc.open == 2) {
				t.Fatalf("%d open replacements: allowed=%v gate=%q reason=%q", tc.open, allowed, gate, why)
			}
			if !allowed {
				stageEngineRefusal(t, ctx, c, gate, why, tc.target, tc.template, tc.rollback)
			}
			decision := decideGroupHold(t, ctx, c, isvc, eng)
			if decision.RatioSkewRejected != tc.want {
				t.Errorf("%d open replacements: replica allowed=%v, group held=%v", tc.open, allowed, decision.RatioHeldStarts)
			}
			if tc.want && (len(decision.RatioHeldStarts) != 1 || decision.RatioHeldStarts[0].Component != eng) {
				t.Errorf("the group must name the engine: %v", decision.RatioHeldStarts)
			}
		})
	}
}

func TestReconcile_ChecksTheCurrentReplicaBeforeReportingARatioWait(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		cachedParent string
		liveParent   string
		liveHash     string
		wantEvents   int
	}{
		{"the service edit has not reached the replica", "1", "1", "version-two", 0},
		{"the cache has the earlier template", "2", "2", "version-three", 0},
		{"the current service keeps the template and the refusal", "1", "2", "version-two", 1},
		{"both readers have the current refusal", "2", "2", "version-two", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, cached, engine := serviceWithEngineRefusal(t, tc.cachedParent)
			decoder := &v1beta1.InferenceReplica{}
			key := client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-decoder"}
			if err := cached.Get(context.Background(), key, decoder); err != nil {
				t.Fatal(err)
			}
			engine.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = tc.liveParent
			engine.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey] = tc.liveHash
			rec := record.NewFakeRecorder(16)
			_, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: cached, Reader: testClient(engine, decoder), Recorder: rec,
				ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
				ComponentRunnerPorts:     testComponentRunnerPorts(),
			})
			if err != nil {
				t.Fatal(err)
			}
			events := drainEvents(rec)
			held := isvc.Status.RolloutCoordination.Groups[0].SurgeHeldByRatio
			if n := countEvents(events, EventReasonRatioSkewRejected); n != tc.wantEvents || held != (tc.wantEvents == 1) {
				t.Fatalf("service ratio wait=%t, ratio events=%d, want %d", held, n, tc.wantEvents)
			}
			if tc.wantEvents == 1 && !strings.Contains(strings.Join(events, "\n"), "held the next surge start of engine") {
				t.Errorf("expected an event naming the engine in %v", events)
			}
		})
	}
}

func serviceWithEngineRefusal(t *testing.T, parent string) (*v1beta1.InferenceService, client.Client, *v1beta1.InferenceReplica) {
	t.Helper()
	eng := v1beta1.EngineComponent
	isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 3})
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(why, "3 replacements open") {
		t.Fatalf("fourth engine replacement allowed=%t, gate=%s, reason=%q", allowed, gate, why)
	}
	isvc.Generation = 2
	engine := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-engine"}
	if err := c.Get(context.Background(), key, engine); err != nil {
		t.Fatal(err)
	}
	engine.Annotations = map[string]string{
		constants.InferenceReplicaParentGenerationAnnotationKey: parent,
		constants.InferenceReplicaTemplateHashAnnotationKey:     "version-two",
	}
	engine.Status.ObservedTemplateHash = "version-two"
	engine.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: engine.Status.UpdateRevision, Reason: why}
	if err := c.Update(context.Background(), engine); err != nil {
		t.Fatal(err)
	}
	return isvc, c, engine.DeepCopy()
}

// These fixtures use one reader for the replica's spec and status.
func buildGroupObservation(ctx context.Context, reads client.Reader, isvc *v1beta1.InferenceService, group ResolvedGroup, pods map[v1beta1.ComponentType]map[string]int32) (GroupObservation, error) {
	return (ReconcileInputs{ISVC: isvc}).buildGroupObservation(ctx, reads, group, pods)
}
