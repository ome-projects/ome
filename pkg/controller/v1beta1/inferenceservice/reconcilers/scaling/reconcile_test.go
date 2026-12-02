package scaling

import (
	"context"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReconcileFollowerScaleTransitions(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving", Generation: 3},
	}
	engine := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef:  &v1beta1.ParentReference{Name: parent.Name},
			Component:  v1beta1.EngineComponent,
			Replicas:   ptr.To[int32](5),
			Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal},
		},
	}
	decoder := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-decoder", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name},
			Component: v1beta1.DecoderComponent,
			Replicas:  ptr.To[int32](1),
		},
	}
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	policy := &v1beta1.ScalingPolicy{
		Mode: v1beta1.ScalingProportional,
		Proportional: &v1beta1.ProportionalPolicy{
			Anchor: v1beta1.EngineComponent,
			Ratios: map[v1beta1.ComponentType]resource.Quantity{
				v1beta1.DecoderComponent: resource.MustParse("0.25"),
			},
		},
	}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 12},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent:  constants.OMENative,
		v1beta1.DecoderComponent: constants.OMENative,
	}
	// edit reads the stored copy of a component, applies the change and writes it back.
	edit := func(component *v1beta1.InferenceReplica, change func(live *v1beta1.InferenceReplica)) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(component), live); err != nil {
			t.Fatal(err)
		}
		change(live)
		if err := store.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}
	assertDecoder := func(step string, want int32, wantWrites int) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(decoder), live); err != nil {
			t.Fatal(err)
		}
		if live.Spec.Replicas == nil || *live.Spec.Replicas != want || projector.writes != wantWrites {
			t.Fatalf("%s: decoder desired = %d, projections = %d; want %d, %d",
				step, ptr.Deref(live.Spec.Replicas, -1), projector.writes, want, wantWrites)
		}
		status := parent.Status.ScalingPolicy
		if status.AnchorDesired != *engine.Spec.Replicas || len(status.Followers) != 1 ||
			status.Followers[0].Target != want || status.Followers[0].Current != want {
			t.Fatalf("%s: unexpected applied policy status: %+v", step, status)
		}
	}

	steps := []struct {
		name        string
		arrange     func()
		wantReason  string // the Ready=False reason while the coordinator resolves no count for the follower; empty once the policy applied
		wantDecoder int32  // the follower's desired replicas once the policy applied
		wantWrites  int    // the follower projections made so far
	}{
		{
			name:        "the first pass scales the follower to a quarter of the anchor",
			wantDecoder: 2,
			wantWrites:  1,
		},
		{
			name:        "a pass with nothing changed writes nothing",
			wantDecoder: 2,
			wantWrites:  1,
		},
		{
			name: "the anchor shrinks and the follower follows it down",
			arrange: func() {
				edit(engine, func(live *v1beta1.InferenceReplica) { live.Spec.Replicas = ptr.To[int32](4) })
				engine.Spec.Replicas = ptr.To[int32](4)
			},
			wantDecoder: 1,
			wantWrites:  2,
		},
		{
			name: "a hand edit of the follower is written back",
			arrange: func() {
				edit(decoder, func(live *v1beta1.InferenceReplica) { live.Spec.Replicas = ptr.To[int32](9) })
			},
			wantDecoder: 1,
			wantWrites:  3,
		},
		{
			name: "a competing autoscaler on the follower holds the writes",
			arrange: func() {
				edit(decoder, func(live *v1beta1.InferenceReplica) {
					live.Spec.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
				})
				edit(engine, func(live *v1beta1.InferenceReplica) { live.Spec.Replicas = ptr.To[int32](8) })
			},
			wantReason: "FollowerAutoscalerConflict",
			wantWrites: 3,
		},
		{
			name: "a missing anchor holds the writes",
			arrange: func() {
				live := &v1beta1.InferenceReplica{}
				if err := store.Get(ctx, client.ObjectKeyFromObject(engine), live); err != nil {
					t.Fatal(err)
				}
				if err := store.Delete(ctx, live); err != nil {
					t.Fatal(err)
				}
			},
			wantReason: "AnchorUnavailable",
			wantWrites: 3,
		},
	}
	for _, step := range steps {
		if step.arrange != nil {
			step.arrange()
		}
		targets, err := ResolveTargets(ctx, store, parent, policy, "isvc", components, modes, autoscaler.Defaults{MinReplicas: ptr.To(1)})
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if step.wantReason != "" && targets.Replicas(v1beta1.DecoderComponent) != nil {
			t.Fatalf("%s: the coordinator must resolve no count for the follower", step.name)
		}
		projector.write(t, decoder, targets)
		if err := Reconcile(ctx, store, nil, parent, targets); err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		if parent.Status.ScalingPolicy == nil {
			t.Fatalf("%s: coordinator did not report its decision", step.name)
		}
		ready := meta.FindStatusCondition(parent.Status.ScalingPolicy.Conditions, "Ready")
		if step.wantReason != "" {
			if ready == nil || ready.Status != metav1.ConditionFalse || ready.Reason != step.wantReason {
				t.Fatalf("%s: follower writes should hold with reason %s: %+v", step.name, step.wantReason, parent.Status.ScalingPolicy.Conditions)
			}
			if projector.writes != step.wantWrites {
				t.Fatalf("%s: caused %d projections; want %d", step.name, projector.writes, step.wantWrites)
			}
			continue
		}
		if ready == nil || ready.Status != metav1.ConditionTrue {
			t.Fatalf("%s: coordinator did not apply policy: %+v", step.name, parent.Status.ScalingPolicy.Conditions)
		}
		assertDecoder(step.name, step.wantDecoder, step.wantWrites)
	}
}

// A follower whose projection did not land this pass is reported with the
// count it carries and its target, and is applied once the projection lands.
func TestReconcileReportsAFollowerWhoseProjectionDidNotLand(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.EngineComponent,
			Replicas: ptr.To[int32](16),
		},
	}
	decoder := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-decoder", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.DecoderComponent,
			Replicas: ptr.To[int32](8), Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
		},
	}
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	policy := &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent,
		Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: resource.MustParse("1")},
	}}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 20},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative,
	}
	targets, err := ResolveTargets(ctx, store, parent, policy, "isvc", components, modes, autoscaler.Defaults{MinReplicas: ptr.To(1)})
	if err != nil {
		t.Fatal(err)
	}
	if got := targets.Replicas(v1beta1.DecoderComponent); got == nil || *got != 16 {
		t.Fatalf("decoder target = %v; want 16", got)
	}
	if targets.Replicas(v1beta1.EngineComponent) != nil {
		t.Fatal("the anchor has no target")
	}
	if err := Reconcile(ctx, store, nil, parent, targets); err != nil {
		t.Fatal(err)
	}
	status := parent.Status.ScalingPolicy
	condition := meta.FindStatusCondition(status.Conditions, "Ready")
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "FollowerPending" ||
		!strings.Contains(condition.Message, "decoder carries 8 Instances, target 16") {
		t.Fatalf("condition = %+v; want FollowerPending naming the decoder's 8 and 16", condition)
	}
	if status.AnchorDesired != 16 || len(status.Followers) != 1 || status.Followers[0].Target != 16 || status.Followers[0].Current != 8 {
		t.Fatalf("status = %+v; want anchor 16, decoder target 16 current 8", status)
	}
	projector := &projection{store: store}
	projector.write(t, decoder, targets)
	if err := Reconcile(ctx, store, nil, parent, targets); err != nil {
		t.Fatal(err)
	}
	condition = meta.FindStatusCondition(parent.Status.ScalingPolicy.Conditions, "Ready")
	if condition == nil || condition.Status != metav1.ConditionTrue || condition.Reason != "Applied" ||
		parent.Status.ScalingPolicy.Followers[0].Current != 16 {
		t.Fatalf("condition = %+v, followers = %+v; want Applied at 16", condition, parent.Status.ScalingPolicy.Followers)
	}
}

func TestReconcileSkipsInvalidFollowerButScalesValidFollower(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.EngineComponent,
			Replicas: ptr.To[int32](10),
		},
	}
	decoder := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "service-decoder", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.DecoderComponent,
			Replicas: ptr.To[int32](1), Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerNone},
		},
	}
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	policy := &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent,
		Ratios: map[v1beta1.ComponentType]resource.Quantity{
			v1beta1.DecoderComponent: resource.MustParse("1"),
			v1beta1.RouterComponent:  resource.MustParse("0.5"),
		},
	}}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 20},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative,
	}
	check := func(want int32, reason, detail string, wantWrites int) {
		t.Helper()
		targets, err := ResolveTargets(ctx, store, parent, policy, "runtime", components, modes, autoscaler.Defaults{MinReplicas: ptr.To(1)})
		if err != nil {
			t.Fatal(err)
		}
		projector.write(t, decoder, targets)
		if err := Reconcile(ctx, store, nil, parent, targets); err != nil {
			t.Fatal(err)
		}
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(decoder), live); err != nil {
			t.Fatal(err)
		}
		if *live.Spec.Replicas != want || projector.writes != wantWrites {
			t.Fatalf("decoder desired %d, projections %d; want %d, %d", *live.Spec.Replicas, projector.writes, want, wantWrites)
		}
		condition := meta.FindStatusCondition(parent.Status.ScalingPolicy.Conditions, "Ready")
		if condition == nil || condition.Reason != reason || condition.Status != metav1.ConditionFalse || !strings.Contains(condition.Message, detail) {
			t.Fatalf("condition = %+v; want %s mentioning %q", condition, reason, detail)
		}
	}
	check(10, "InvalidPolicy", "router is not declared on the InferenceService", 1)
	if len(parent.Status.ScalingPolicy.Followers) != 1 || parent.Status.ScalingPolicy.Followers[0].Component != v1beta1.DecoderComponent {
		t.Fatalf("valid follower must be reported: %+v", parent.Status.ScalingPolicy.Followers)
	}
	liveEngine := &v1beta1.InferenceReplica{}
	if err := store.Get(ctx, client.ObjectKeyFromObject(engine), liveEngine); err != nil {
		t.Fatal(err)
	}
	liveEngine.Spec.Replicas = ptr.To[int32](2)
	if err := store.Update(ctx, liveEngine); err != nil {
		t.Fatal(err)
	}
	check(2, "InvalidPolicy", "router is not declared on the InferenceService", 2)
	components[v1beta1.RouterComponent] = &v1beta1.ComponentExtensionSpec{}
	modes[v1beta1.RouterComponent] = constants.RawDeployment
	check(2, "InvalidPolicy", "router uses deployment mode \"RawDeployment\"", 2)
	modes[v1beta1.RouterComponent] = constants.OMENative
	check(2, "FollowerUnavailable", "router", 2)
	if !Follows(policy, v1beta1.DecoderComponent, components, modes) {
		t.Fatal("a missing projected router does not revoke decoder ownership")
	}
	modes[v1beta1.EngineComponent] = constants.RawDeployment
	if Follows(policy, v1beta1.DecoderComponent, components, modes) {
		t.Fatal("an invalid anchor must leave the decoder's independent autoscaler intact")
	}
	check(2, "InvalidPolicy", "anchor engine uses deployment mode", 2)
}

func TestReconcileFollowerAutoscalerConflictNamesSourceAndWarnsOnce(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"},
		Spec: v1beta1.InferenceServiceSpec{Decoder: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "decoder-keda"},
		}}},
	}
	parent.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.DecoderComponent: {Autoscaler: &v1beta1.ComponentAutoscalerStatus{SpecSource: "policy"}},
	}
	engine := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.EngineComponent, Replicas: ptr.To[int32](8)},
	}
	decoder := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: "service-decoder", Namespace: "serving"},
		Spec: v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.DecoderComponent,
			Replicas: ptr.To[int32](2), Autoscaler: &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerKEDA}},
	}
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	policy := &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent, Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: resource.MustParse("1")},
	}}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{v1beta1.EngineComponent: {}, v1beta1.DecoderComponent: {}}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative}
	recorder := record.NewFakeRecorder(2)
	for i := 0; i < 2; i++ {
		targets, err := ResolveTargets(ctx, store, parent, policy, "isvc", components, modes, autoscaler.Defaults{MinReplicas: ptr.To(1)})
		if err != nil {
			t.Fatal(err)
		}
		if targets.Replicas(v1beta1.DecoderComponent) != nil {
			t.Fatal("a competing scaler must resolve no count")
		}
		if err := Reconcile(ctx, store, recorder, parent, targets); err != nil {
			t.Fatal(err)
		}
		condition := meta.FindStatusCondition(parent.Status.ScalingPolicy.Conditions, "Ready")
		if condition == nil || condition.Reason != "FollowerAutoscalerConflict" ||
			!strings.Contains(condition.Message, "decoder") || !strings.Contains(condition.Message, "autoscalerPolicyRef \"decoder-keda\"") {
			t.Fatalf("conflict must identify the follower and its source: %+v", condition)
		}
		if parent.Status.ScalingPolicy.AnchorDesired != 8 {
			t.Fatalf("the anchor's count stays published while the follower is held: %+v", parent.Status.ScalingPolicy)
		}
	}
	select {
	case event := <-recorder.Events:
		if !strings.Contains(event, "FollowerAutoscalerConflict") || !strings.Contains(event, "decoder-keda") {
			t.Fatalf("unexpected warning: %s", event)
		}
	default:
		t.Fatal("missing conflict warning")
	}
	select {
	case event := <-recorder.Events:
		t.Fatalf("repeated warning: %s", event)
	default:
	}
}

func TestFollowerConflictMessageSources(t *testing.T) {
	for _, tc := range []struct {
		source, want string
	}{
		{"isvc", "inline autoscaler block"},
		{"policy", "autoscalerPolicyRef \"decoder-keda\""},
		{"runtime", "serving runtime"},
	} {
		t.Run(tc.source, func(t *testing.T) {
			service := &v1beta1.InferenceService{Spec: v1beta1.InferenceServiceSpec{
				Decoder: &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
					AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "decoder-keda"},
				}},
			}}
			service.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.DecoderComponent: {Autoscaler: &v1beta1.ComponentAutoscalerStatus{SpecSource: tc.source}},
			}
			message := followerConflictMessage(service, v1beta1.DecoderComponent, v1beta1.AutoscalerKEDA)
			if !strings.Contains(message, tc.want) {
				t.Fatalf("message %q does not name %q", message, tc.want)
			}
		})
	}
}

// On a Split placement home the hub writes each component's bounds from the
// plan's shares. The coordinator must keep those counts, and a clamp to them is
// placement's decision rather than a local limit worth a warning.
func TestPlacementBoundsWinOverTheProportionalPolicy(t *testing.T) {
	envelope := func(t *testing.T, floors []v1beta1.PlacementComponentFloor) map[string]string {
		t.Helper()
		raw, err := protocol.Encode(&v1beta1.PlacementExecutionPolicy{PlanID: "plan-a", Revision: 2, SourceUID: "uid-1", ClusterUID: "member-a-uid", ReplicaFloors: floors})
		if err != nil {
			t.Fatal(err)
		}
		return map[string]string{constants.PlacementOriginUID: "uid-1", constants.PlacementExecution: raw}
	}
	splitHome := func(t *testing.T) map[string]string { return envelope(t, nil) }
	fullHome := func(t *testing.T) map[string]string {
		return envelope(t, []v1beta1.PlacementComponentFloor{{Component: v1beta1.EngineComponent, Replicas: 1}, {Component: v1beta1.DecoderComponent, Replicas: 6}})
	}
	for _, tt := range []struct {
		name                     string
		annotations              func(*testing.T) map[string]string
		engine                   int32
		decoderMin, decoderMax   int
		wantTarget               int32
		wantClamped, wantWarning bool
	}{
		{name: "a split home's own-weight share stands without a warning", annotations: splitHome,
			engine: 1, decoderMin: 6, decoderMax: 6, wantTarget: 6, wantClamped: true},
		{name: "a split home that follows the ratio is not clamped", annotations: splitHome,
			engine: 3, decoderMin: 9, decoderMax: 9, wantTarget: 9},
		{name: "a split home's floor under a local ceiling stands without a warning", annotations: splitHome,
			engine: 1, decoderMin: 6, decoderMax: 12, wantTarget: 6, wantClamped: true},
		{name: "a full-policy home keeps the warning", annotations: fullHome,
			engine: 1, decoderMin: 6, decoderMax: 6, wantTarget: 6, wantClamped: true, wantWarning: true},
		{name: "a local service keeps the warning", annotations: func(*testing.T) map[string]string { return nil },
			engine: 1, decoderMin: 6, decoderMax: 6, wantTarget: 6, wantClamped: true, wantWarning: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving", Generation: 1, Annotations: tt.annotations(t)}}
			engine := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: "service-engine", Namespace: "serving"},
				Spec:       v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.EngineComponent, Replicas: ptr.To(tt.engine)},
			}
			decoder := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: "service-decoder", Namespace: "serving"},
				Spec:       v1beta1.InferenceReplicaSpec{ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: v1beta1.DecoderComponent, Replicas: ptr.To(int32(tt.decoderMin))},
			}
			store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
			projector := &projection{store: store}
			recorder := record.NewFakeRecorder(4)
			policy := &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
				Anchor: v1beta1.EngineComponent,
				Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: resource.MustParse("3")},
			}}
			components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
				v1beta1.EngineComponent:  {MinReplicas: ptr.To(int(tt.engine)), MaxReplicas: int(tt.engine)},
				v1beta1.DecoderComponent: {MinReplicas: ptr.To(tt.decoderMin), MaxReplicas: tt.decoderMax},
			}
			modes := map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative}
			pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
			followers := parent.Status.ScalingPolicy.Followers
			if len(followers) != 1 || followers[0].Target != tt.wantTarget || followers[0].Clamped != tt.wantClamped || followers[0].Current != tt.wantTarget {
				t.Fatalf("follower status = %+v; want target %d, clamped %t", followers, tt.wantTarget, tt.wantClamped)
			}
			if projector.writes != 0 {
				t.Fatalf("the follower was projected %d times over the counts placement set", projector.writes)
			}
			warned := false
			for len(recorder.Events) > 0 {
				warned = warned || strings.Contains(<-recorder.Events, "ScalingTargetClamped")
			}
			if warned != tt.wantWarning {
				t.Fatalf("ScalingTargetClamped warning = %t, want %t", warned, tt.wantWarning)
			}
		})
	}
}

// proportionalPolicy declares the engine as the anchor and the decoder as its
// only follower at the given ratio.
func proportionalPolicy(ratio string) *v1beta1.ScalingPolicy {
	return &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent,
		Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: resource.MustParse(ratio)},
	}}
}

func projectedReplica(parent *v1beta1.InferenceService, component v1beta1.ComponentType, replicas int32, class v1beta1.AutoscalerClass) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: parent.Name + "-" + string(component), Namespace: parent.Namespace},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: parent.Name}, Component: component, Replicas: ptr.To(replicas),
		},
	}
	if class != "" {
		ir.Spec.Autoscaler = &v1beta1.ComponentAutoscaler{Class: class}
	}
	return ir
}

func followerEntry(t *testing.T, parent *v1beta1.InferenceService) v1beta1.FollowerScalingStatus {
	t.Helper()
	status := parent.Status.ScalingPolicy
	if status == nil || len(status.Followers) != 1 {
		t.Fatalf("expected one follower entry: %+v", status)
	}
	return status.Followers[0]
}

// pass is one service pass for the follower: the coordinator resolves the
// count, the follower's projection writes it, the coordinator publishes.
func pass(t *testing.T, store client.Client, projector *projection, recorder record.EventRecorder,
	parent *v1beta1.InferenceService, policy *v1beta1.ScalingPolicy,
	components map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec,
	modes map[v1beta1.ComponentType]constants.DeploymentModeType, follower *v1beta1.InferenceReplica) {
	t.Helper()
	targets, err := ResolveTargets(context.Background(), store, parent, policy, "isvc", components, modes, autoscaler.Defaults{MinReplicas: ptr.To(1)})
	if err != nil {
		t.Fatal(err)
	}
	projector.write(t, follower, targets)
	if err := Reconcile(context.Background(), store, recorder, parent, targets); err != nil {
		t.Fatal(err)
	}
}

func readyCondition(t *testing.T, parent *v1beta1.InferenceService) *metav1.Condition {
	t.Helper()
	condition := meta.FindStatusCondition(parent.Status.ScalingPolicy.Conditions, "Ready")
	if condition == nil {
		t.Fatalf("no Ready condition: %+v", parent.Status.ScalingPolicy)
	}
	return condition
}

// A follower that declares only a minimum follows the anchor all the way: its
// minimum is a floor, and nothing of its own caps the count.
func TestReconcileFollowerWithoutMaximumFollowsTheAnchor(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(2), MaxReplicas: 16},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(2)},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative,
	}
	recorder := record.NewFakeRecorder(8)
	policy := proportionalPolicy("1")
	setAnchor := func(desired int32) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(engine), live); err != nil {
			t.Fatal(err)
		}
		live.Spec.Replicas = ptr.To(desired)
		if err := store.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(anchor, want int32, clamped bool, wantWrites int) {
		t.Helper()
		pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(decoder), live); err != nil {
			t.Fatal(err)
		}
		if *live.Spec.Replicas != want || projector.writes != wantWrites {
			t.Fatalf("anchor %d: decoder desired %d after %d projections; want %d after %d", anchor, *live.Spec.Replicas, projector.writes, want, wantWrites)
		}
		entry := followerEntry(t, parent)
		if parent.Status.ScalingPolicy.AnchorDesired != anchor || entry.Target != want || entry.Current != want || entry.Clamped != clamped {
			t.Fatalf("anchor %d: status %+v, follower %+v; want target %d current %d clamped %v", anchor, parent.Status.ScalingPolicy, entry, want, want, clamped)
		}
		if condition := readyCondition(t, parent); condition.Status != metav1.ConditionTrue || condition.Reason != "Applied" {
			t.Fatalf("anchor %d: condition %+v", anchor, condition)
		}
	}

	expect(8, 8, false, 1)
	if events := fakeclient.RecordedEvents(recorder); len(events) != 0 {
		t.Fatalf("a follower inside its bounds must not warn: %v", events)
	}
	setAnchor(4)
	expect(4, 4, false, 2)
	setAnchor(1)
	expect(1, 2, true, 3)
	events := fakeclient.RecordedEvents(recorder)
	if len(events) != 1 || !strings.Contains(events[0], "ScalingTargetClamped") ||
		!strings.Contains(events[0], "minReplicas") || !strings.Contains(events[0], "asks for 1") {
		t.Fatalf("the minimum holding the follower must be named once: %v", events)
	}
	if !strings.Contains(readyCondition(t, parent).Message, "minReplicas") {
		t.Fatalf("condition must name the bound: %+v", readyCondition(t, parent))
	}
	expect(1, 2, true, 3)
	if events := fakeclient.RecordedEvents(recorder); len(events) != 0 {
		t.Fatalf("an unchanged clamp must not warn again: %v", events)
	}
	setAnchor(12)
	expect(12, 12, false, 4)
	if message := readyCondition(t, parent).Message; strings.Contains(message, "minReplicas") || strings.Contains(message, "maxReplicas") {
		t.Fatalf("a follower inside its bounds carries no bound note: %q", message)
	}
}

// A follower that declares a maximum is held there, and the status, the
// condition and one warning say which bound held it.
func TestReconcileFollowerIsHeldAtItsDeclaredMaximum(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 36, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 1, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(1), MaxReplicas: 64},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 8},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative,
	}
	recorder := record.NewFakeRecorder(8)
	policy := proportionalPolicy("0.25")
	pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
	live := &v1beta1.InferenceReplica{}
	if err := store.Get(ctx, client.ObjectKeyFromObject(decoder), live); err != nil {
		t.Fatal(err)
	}
	entry := followerEntry(t, parent)
	if *live.Spec.Replicas != 8 || projector.writes != 1 || entry.Target != 8 || entry.Current != 8 || !entry.Clamped {
		t.Fatalf("decoder desired %d after %d projections, follower %+v; want 8 held at the maximum", *live.Spec.Replicas, projector.writes, entry)
	}
	condition := readyCondition(t, parent)
	if condition.Status != metav1.ConditionTrue || condition.Reason != "Applied" || !strings.Contains(condition.Message, "maxReplicas") {
		t.Fatalf("condition must stay Applied and name the maximum: %+v", condition)
	}
	events := fakeclient.RecordedEvents(recorder)
	if len(events) != 1 || !strings.Contains(events[0], "ScalingTargetClamped") ||
		!strings.Contains(events[0], "maxReplicas") || !strings.Contains(events[0], "asks for 9") {
		t.Fatalf("the maximum holding the follower must be named once: %v", events)
	}

	if err := store.Get(ctx, client.ObjectKeyFromObject(engine), live); err != nil {
		t.Fatal(err)
	}
	live.Spec.Replicas = ptr.To[int32](8)
	if err := store.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
	if entry := followerEntry(t, parent); entry.Target != 2 || entry.Current != 2 || entry.Clamped || projector.writes != 2 {
		t.Fatalf("follower %+v after %d projections; want 2 inside its bounds", entry, projector.writes)
	}
	if events := fakeclient.RecordedEvents(recorder); len(events) != 0 {
		t.Fatalf("a follower back inside its bounds must not warn: %v", events)
	}
}

// When neither the follower nor its anchor declares a maximum, the policy is
// applied and the condition and one warning say that nothing caps the follower.
func TestReconcileWarnsOnceWhenNeitherSideDeclaresAMaximum(t *testing.T) {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(2)},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(2)},
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative,
	}
	recorder := record.NewFakeRecorder(8)
	policy := proportionalPolicy("1")
	for i := 0; i < 2; i++ {
		pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
		entry := followerEntry(t, parent)
		if entry.Target != 8 || entry.Current != 8 || entry.Clamped || projector.writes != 1 {
			t.Fatalf("follower %+v after %d projections; want 8, not clamped, one projection", entry, projector.writes)
		}
		condition := readyCondition(t, parent)
		if condition.Status != metav1.ConditionTrue || condition.Reason != "Applied" ||
			!strings.Contains(condition.Message, "decoder") || !strings.Contains(condition.Message, "no maxReplicas") {
			t.Fatalf("condition must stay Applied and say nothing caps the decoder: %+v", condition)
		}
	}
	events := fakeclient.RecordedEvents(recorder)
	if len(events) != 1 || !strings.Contains(events[0], "ScalingFollowerUnbounded") ||
		!strings.Contains(events[0], "decoder") || !strings.Contains(events[0], "engine") {
		t.Fatalf("one warning naming both sides: %v", events)
	}

	components[v1beta1.EngineComponent].MaxReplicas = 16
	pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
	if message := readyCondition(t, parent).Message; strings.Contains(message, "maxReplicas") {
		t.Fatalf("an anchor with a maximum caps the follower; no note expected: %q", message)
	}
	if events := fakeclient.RecordedEvents(recorder); len(events) != 0 {
		t.Fatalf("unexpected warning: %v", events)
	}
}

// Follower counts track the scaling policy through rollouts and policy edits.

func modelPath(st *modelState) string {
	parts := make([]string, 0, len(st.path))
	for _, mv := range st.path {
		parts = append(parts, mv.String())
	}
	return strings.Join(parts, " -> ")
}

// modelShape is an anchor count with the ratio a follower tracks it at and
// the count the ratio gives at that anchor.
type modelShape struct {
	anchor   int
	ratio    string
	follower int
}

// modelShapes are the anchor-to-follower shapes explored, the reference
// prefill-to-decode shapes among them.
var modelShapes = []modelShape{
	{12, "0.666", 8}, {12, "0.667", 9}, {16, "0.5", 8}, {30, "0.333", 10},
	{8, "1", 8}, {4, "2", 8}, {8, "0.5", 4}, {2, "0.5", 1},
}

// modelFollowerBounds are the follower's declared bounds; a max of 0 is
// unset.
var modelFollowerBounds = []struct{ min, max int }{{1, 0}, {2, 0}, {1, 16}, {2, 8}, {1, 4}}

var modelRolls = []modelRoll{rollIdle, rollRecreate, rollSurge, rollRecreatePartitioned, rollRecreateCanary, rollSurgeCanary}

// modelConfigs lists the configurations to explore: the reference shapes
// under every roll with an external scaler on the anchor, the projector and
// default-HPA anchors, two followers, a follower with a competing scaler,
// a policy added mid-roll, then a seeded sample over the whole space.
func modelConfigs(full bool) []modelConfig {
	mk := func(shape modelShape, anchorScaler modelScaler, roll modelRoll, fmin, fmax int, router, conflict, without bool) modelConfig {
		anchorRoll := rollIdle
		if roll.canary() {
			anchorRoll = roll
		}
		cfg := modelConfig{
			members: []modelMember{
				{comp: v1beta1.EngineComponent, min: shape.anchor, max: 2 * shape.anchor, scaler: anchorScaler, roll: anchorRoll},
				{comp: v1beta1.DecoderComponent, min: fmin, max: fmax, roll: roll},
			},
			ratios:        map[v1beta1.ComponentType]string{v1beta1.DecoderComponent: shape.ratio},
			ratioChoices:  modelRatioChoices,
			startsWithout: without,
			scales:        2, edits: 1, losses: 1, restarts: 1, lags: 1,
			scaleDeltas: []int32{1, -1, 2, -2},
		}
		if router {
			cfg.members = append(cfg.members, modelMember{comp: v1beta1.RouterComponent, min: 1, max: 8, runtimeScaler: conflict})
			cfg.ratios[v1beta1.RouterComponent] = "0.25"
		}
		cfg.name = cfg.String()
		return cfg
	}
	var out []modelConfig
	for _, shape := range modelShapes[:4] {
		for _, roll := range modelRolls[:5] {
			for _, b := range []struct{ min, max int }{{2, 0}, {1, 16}} {
				out = append(out, mk(shape, scalerExternal, roll, b.min, b.max, false, false, false))
			}
		}
	}
	even := modelShapes[4]
	out = append(out,
		mk(even, scalerNone, rollIdle, 1, 16, false, false, false),
		mk(even, scalerNone, rollRecreateCanary, 1, 16, false, false, false),
		mk(even, scalerDefault, rollIdle, 1, 16, false, false, false),
		mk(even, scalerDefault, rollRecreate, 1, 16, false, false, false),
		mk(modelShapes[0], scalerExternal, rollIdle, 2, 8, true, false, false),
		mk(modelShapes[0], scalerExternal, rollRecreate, 2, 8, true, false, false),
		mk(modelShapes[0], scalerExternal, rollIdle, 2, 8, true, true, false),
		mk(modelShapes[0], scalerExternal, rollRecreate, 2, 16, false, false, true),
		mk(modelShapes[0], scalerExternal, rollRecreateCanary, 2, 16, false, false, true),
		mk(modelShapes[2], scalerExternal, rollSurgeCanary, 1, 16, false, false, false),
	)
	rng := rand.New(rand.NewSource(20261019))
	sample := 30
	if full {
		sample = 100
	}
	scalers := []modelScaler{scalerExternal, scalerExternal, scalerDefault, scalerNone}
	for n := 0; n < sample; n++ {
		shape := modelShapes[rng.Intn(len(modelShapes))]
		b := modelFollowerBounds[rng.Intn(len(modelFollowerBounds))]
		out = append(out, mk(shape, scalers[rng.Intn(len(scalers))], modelRolls[rng.Intn(len(modelRolls))], b.min, b.max,
			rng.Intn(4) == 0, rng.Intn(8) == 0, rng.Intn(5) == 0))
	}
	return out
}

// modelExplore explores every configuration keep admits and reports each
// class of finding with the shortest path to it. count-wrong,
// partition-wrong, waits-forever, no-fixpoint, pass-error,
// follower-without-a-maximum, partition-lags-count and
// released-record-wrong fail the test; held-by-follower-conflict, released-follower,
// scale-up-creates-on-canary-revision, scale-down-removes-staged,
// duplicate-clamped-warning, slow-settle and depth are reported only.
func modelExplore(t *testing.T, keep func(modelConfig) bool) {
	t.Helper()
	full := os.Getenv("OME_SCALING_HUNT") == "full"
	maxStates, maxDepth, runs := 40, 10, 3
	if full {
		maxStates, maxDepth, runs = 80, 16, 5
	}
	var configs []modelConfig
	for _, cfg := range modelConfigs(full) {
		if keep(cfg) {
			configs = append(configs, cfg)
		}
	}
	totals := map[string]int{}
	configsWith := map[string]int{}
	var states, passes, allRuns int
	type example struct {
		cfg     modelConfig
		finding modelFinding
	}
	examples := map[string][]example{}
	for n, cfg := range configs {
		w := newModelWorld(t, cfg)
		rep := w.explore(maxStates, maxDepth)
		w.randomRuns(&rep, 1, runs, 3*maxDepth)
		states += rep.states
		passes += w.passes
		allRuns += rep.runs
		if full {
			var parts []string
			for class, c := range rep.counts {
				parts = append(parts, fmt.Sprintf("%s=%d", class, c))
			}
			sort.Strings(parts)
			t.Logf("config %d/%d [%s]: %d states, depth %d, %d passes: %s", n+1, len(configs), cfg.name, rep.states, rep.depth, w.passes, strings.Join(parts, " "))
		}
		for class, c := range rep.counts {
			totals[class] += c
			configsWith[class]++
		}
		for class, f := range rep.findings {
			if len(examples[class]) < 8 {
				examples[class] = append(examples[class], example{cfg: cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals))
	for class := range totals {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d random runs, %d passes", len(configs), states, allRuns, passes)
	for _, class := range classes {
		t.Logf("%s: %d states across %d configurations", class, totals[class], configsWith[class])
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg.name, ex.finding.message, modelPath(ex.finding.state), ex.finding.state)
		}
		switch class {
		case "count-wrong", "partition-wrong", "waits-forever", "no-fixpoint", "pass-error", "follower-without-a-maximum", "partition-lags-count", "released-record-wrong":
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg.name, examples[class][0].finding.message)
		}
	}
}

// TestScalingModel_FollowersReachTheirCountBesideAPlainRoll explores every
// configuration without a canary: idle followers and followers under a
// recreate, a surge or a partitioned roll, with the anchor scaled, the
// policy edited and removed, bounds moved, pods lost and status writes
// lost.
func TestScalingModel_FollowersReachTheirCountBesideAPlainRoll(t *testing.T) {
	modelExplore(t, func(c modelConfig) bool {
		for _, m := range c.members {
			if m.roll.canary() {
				return false
			}
		}
		return true
	})
}

// TestScalingModel_FollowersReachTheirCountUnderACanaryStep explores the
// same space with the follower and its anchor rolling under a canary group,
// where a count change must land beside the step's partition.
func TestScalingModel_FollowersReachTheirCountUnderACanaryStep(t *testing.T) {
	modelExplore(t, func(c modelConfig) bool {
		for _, m := range c.members {
			if m.roll.canary() {
				return true
			}
		}
		return false
	})
}

// TestScalingModel_AFollowerWithNoMaximumFollowsItsAnchor reads the
// follower that declares minReplicas 2 and no maxReplicas, a common shape,
// under 8 engines at a ratio of 1. No maxReplicas is no upper bound, so the
// follower is written to 8; any other count fails.
func TestScalingModel_AFollowerWithNoMaximumFollowsItsAnchor(t *testing.T) {
	w := newModelWorld(t, picture(8, scalerExternal, "1", 2, 0, rollIdle, scalerDefault))
	st, _ := w.initial()
	decoder := st.members[1]
	status := st.status
	if decoder.replicas() != 8 {
		t.Fatalf("the decoder carries %d Instances under 8 engines with no maxReplicas declared; want 8 (Ready %s)", decoder.replicas(), readyReason(status))
	}
	t.Logf("the decoder follows 8 engines to 8 with no maxReplicas declared (Ready %s)", readyReason(status))
}

// TestScalingModel_AFollowerCountAndItsCanaryPartitionLandWithinOnePass
// doubles the anchor from 8 to 16 under a 25 percent step. The anchor's
// replica carries 16 and partition 12 in one write. The decoder's replica
// carries 16 with partition 12 in the same pass, since the coordinator
// resolves the count before the projector runs, and the partition still
// reads 12 after one more pass.
func TestScalingModel_AFollowerCountAndItsCanaryPartitionLandWithinOnePass(t *testing.T) {
	w := newModelWorld(t, picture(8, scalerExternal, "1", 1, 16, rollRecreateCanary, scalerDefault))
	st, _ := w.initial()
	if got := ptrText(st.members[1].partition()); got != "6" || st.members[1].replicas() != 8 {
		t.Fatalf("before the scale the decoder carries %d Instances with partition %s; want 8 with partition 6", st.members[1].replicas(), got)
	}
	w.scaleAnchor(st, 0, 16)
	if res := w.pass(st); res.err != nil {
		t.Fatal(res.err)
	}
	engine, decoder := st.members[0], st.members[1]
	if engine.replicas() != 16 || ptrText(engine.partition()) != "12" {
		t.Fatalf("the engine carries %d Instances with partition %s; want 16 with partition 12 in one write", engine.replicas(), ptrText(engine.partition()))
	}
	if replicas, partition := decoder.replicas(), ptrText(decoder.partition()); replicas != 16 || partition != "12" {
		t.Fatalf("the decoder carries %d Instances with partition %s; want 16 with partition 12 in the pass that saw the anchor move", replicas, partition)
	}
	t.Log("the decoder carries 16 Instances with partition 12 in the pass that saw the anchor move")
	w.replicaControllers(st)
	if res := w.pass(st); res.err != nil {
		t.Fatal(res.err)
	}
	decoder = st.members[1]
	if decoder.replicas() != 16 || ptrText(decoder.partition()) != "12" {
		t.Fatalf("one pass later the decoder carries %d Instances with partition %s; want 16 with partition 12", decoder.replicas(), ptrText(decoder.partition()))
	}
}

// TestScalingModel_AnAnchorTheProjectorScalesIsFollowedWithinTwoPasses
// moves an anchor with no autoscaler, whose count the projector writes from
// spec.engine.minReplicas, from 8 to 16. The coordinator reads the anchor
// before the projectors run, so the decoder stands at 8 for the pass that
// moved the anchor and carries 16 one pass later.
func TestScalingModel_AnAnchorTheProjectorScalesIsFollowedWithinTwoPasses(t *testing.T) {
	w := newModelWorld(t, picture(8, scalerNone, "1", 1, 16, rollIdle, scalerDefault))
	st, _ := w.initial()
	w.scaleAnchor(st, 0, 16)
	if res := w.pass(st); res.err != nil {
		t.Fatal(res.err)
	}
	if st.members[0].replicas() != 16 {
		t.Fatalf("the engine carries %d Instances after its minReplicas moved to 16", st.members[0].replicas())
	}
	if st.members[1].replicas() != 8 {
		t.Fatalf("the decoder carries %d Instances in the pass that moved the anchor; want 8 until the next pass (Ready %s)", st.members[1].replicas(), readyReason(st.status))
	}
	t.Logf("the decoder stands at 8 for the pass that moved the anchor (Ready %s)", readyReason(st.status))
	w.replicaControllers(st)
	if res := w.pass(st); res.err != nil {
		t.Fatal(res.err)
	}
	if st.members[1].replicas() != 16 {
		t.Fatalf("two passes after the anchor moved to 16 the decoder carries %d Instances", st.members[1].replicas())
	}
}

// TestScalingModel_OneFollowerWithACompetingScalerHoldsEveryFollower
// records the reading that one follower whose runtime declares an HPA
// holds the other follower too: 12 engines, the decoder at 0.666 and the
// router at 0.25 with a runtime HPA; the decoder stays at its minimum 2
// instead of 8 and the status says FollowerAutoscalerConflict.
func TestScalingModel_OneFollowerWithACompetingScalerHoldsEveryFollower(t *testing.T) {
	cfg := picture(12, scalerExternal, "0.666", 2, 16, rollIdle, scalerDefault)
	cfg.members = append(cfg.members, modelMember{comp: v1beta1.RouterComponent, min: 1, max: 8, runtimeScaler: true})
	cfg.ratios[v1beta1.RouterComponent] = "0.25"
	cfg.name = cfg.String()
	w := newModelWorld(t, cfg)
	st, findings := w.initial()
	if reason := readyReason(st.status); reason != "FollowerAutoscalerConflict" {
		t.Fatalf("Ready reason %q; want FollowerAutoscalerConflict", reason)
	}
	if st.members[1].replicas() != 2 {
		t.Fatalf("the decoder carries %d Instances; the known reading holds it at its minimum 2 while the router's scaler conflicts", st.members[1].replicas())
	}
	for _, f := range findings {
		if f.class == "count-wrong" {
			t.Fatal(f.message)
		}
		t.Logf("%s: %s", f.class, f.message)
	}
}

// TestScalingModel_SwappingAnchorAndFollowerHandsTheNewAnchorToTheDefaultHPA
// records what an edit that makes the follower the anchor does: 8 engines
// with no autoscaler (the projector writes their count) and 8 decoders
// following at 1. After the swap the engine follows the decoder at 1 and
// both stay at 8, and the decoder's replica carries the default HPA again,
// whose bounds are its declared [1, 16]; from here the HPA, not the
// operator's spec, decides the pair's size. An anchor with an External
// autoscaler cannot be swapped, because admission requires a follower's
// autoscaler to be None.
func TestScalingModel_SwappingAnchorAndFollowerHandsTheNewAnchorToTheDefaultHPA(t *testing.T) {
	w := newModelWorld(t, picture(8, scalerNone, "1", 1, 16, rollIdle, scalerDefault))
	st, _ := w.initial()
	if st.members[1].scalerClass() != v1beta1.AutoscalerNone || st.members[1].replicas() != 8 {
		t.Fatalf("before the swap the decoder carries %d Instances with autoscaler %q; want 8 with None", st.members[1].replicas(), st.members[1].scalerClass())
	}
	next, findings := w.apply(st, modelMove{kind: "anchor-swap"})
	for _, f := range findings {
		if f.class == "count-wrong" || f.class == "no-fixpoint" {
			t.Fatal(f.message)
		}
		t.Logf("%s: %s", f.class, f.message)
	}
	engine, decoder := next.members[0], next.members[1]
	if engine.replicas() != 8 || decoder.replicas() != 8 {
		t.Fatalf("after the swap the engine carries %d and the decoder %d Instances; want 8 and 8", engine.replicas(), decoder.replicas())
	}
	if decoder.scalerClass() != v1beta1.AutoscalerHPA || engine.scalerClass() != v1beta1.AutoscalerNone {
		t.Fatalf("after the swap the decoder carries autoscaler %q and the engine %q; want HPA and None", decoder.scalerClass(), engine.scalerClass())
	}
	if reason := readyReason(next.status); reason != "Applied" {
		t.Fatalf("Ready reason %q after the swap; want Applied", reason)
	}
	t.Logf("the swap settled in %d passes with policy %s", next.settledIn, next.policy)
}

// Scaling status and warnings reflect the current followers and their bounds.

func allNative() map[v1beta1.ComponentType]constants.DeploymentModeType {
	return map[v1beta1.ComponentType]constants.DeploymentModeType{
		v1beta1.EngineComponent: constants.OMENative, v1beta1.DecoderComponent: constants.OMENative, v1beta1.RouterComponent: constants.OMENative,
	}
}

func countReason(events []string, reason string) int {
	n := 0
	for _, e := range events {
		if strings.Contains(e, reason) {
			n++
		}
	}
	return n
}

// The decoder follows an engine with no maximum on either side while the
// router follower cannot be coordinated (skipped as RawDeployment, or not
// yet projected). The unbounded warning fires once over three passes, and
// the Ready message keeps the note so the next pass sees it.
func TestReconcileUnboundedWarningFiresOnceWhileAnotherFollowerCannotFollow(t *testing.T) {
	for _, tc := range []struct {
		name       string
		routerMode constants.DeploymentModeType
		reason     string
	}{
		{"router skipped as RawDeployment", constants.RawDeployment, "InvalidPolicy"},
		{"router not yet projected", constants.OMENative, "FollowerUnavailable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
			engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
			decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
			store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
			projector := &projection{store: store}
			components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
				v1beta1.EngineComponent:  {MinReplicas: ptr.To(2)},
				v1beta1.DecoderComponent: {MinReplicas: ptr.To(2)},
				v1beta1.RouterComponent:  {MinReplicas: ptr.To(1)},
			}
			modes := allNative()
			modes[v1beta1.RouterComponent] = tc.routerMode
			policy := proportionalPolicy("1")
			policy.Proportional.Ratios[v1beta1.RouterComponent] = resource.MustParse("0.5")
			recorder := record.NewFakeRecorder(16)
			for i := 0; i < 3; i++ {
				pass(t, store, projector, recorder, parent, policy, components, modes, decoder)
			}
			condition := readyCondition(t, parent)
			if condition.Reason != tc.reason || !strings.Contains(condition.Message, "no maxReplicas") {
				t.Fatalf("Ready must read %s and keep the unbounded note: %+v", tc.reason, condition)
			}
			if n := countReason(fakeclient.RecordedEvents(recorder), "ScalingFollowerUnbounded"); n != 1 {
				t.Fatalf("ScalingFollowerUnbounded fired %d times over 3 passes, want 1", n)
			}
		})
	}
}

// Engine 8 anchors a decoder held to 4 by its maxReplicas. The anchor loses
// its desired count for one pass. Status keeps anchorDesired 8 and the
// decoder entry through the hold, and the clamp warning does not fire again
// when the anchor comes back with the same count.
func TestReconcileAnchorHoldKeepsTheLastCountsAndTheClampWarnsOnce(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(2), MaxReplicas: 10},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 4},
	}
	policy := proportionalPolicy("1")
	recorder := record.NewFakeRecorder(16)
	run := func() {
		t.Helper()
		pass(t, store, projector, recorder, parent, policy, components, allNative(), decoder)
	}
	setAnchor := func(replicas *int32) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := store.Get(ctx, client.ObjectKeyFromObject(engine), live); err != nil {
			t.Fatal(err)
		}
		live.Spec.Replicas = replicas
		if err := store.Update(ctx, live); err != nil {
			t.Fatal(err)
		}
	}

	run()
	if n := countReason(fakeclient.RecordedEvents(recorder), "ScalingTargetClamped"); n != 1 {
		t.Fatalf("first pass: %d clamp warnings, want 1", n)
	}

	setAnchor(nil)
	run()
	status := parent.Status.ScalingPolicy
	condition := readyCondition(t, parent)
	if condition.Reason != "AnchorUnavailable" {
		t.Fatalf("want AnchorUnavailable, got %+v", condition)
	}
	if status.AnchorDesired != 8 || len(status.Followers) != 1 || status.Followers[0].Target != 4 || !status.Followers[0].Clamped {
		t.Fatalf("hold must keep anchorDesired 8 and the decoder held at 4: %+v", status)
	}
	if !strings.Contains(condition.Message, "bounded to 4") {
		t.Fatalf("hold must keep the clamp note: %q", condition.Message)
	}

	setAnchor(ptr.To(int32(8)))
	run()
	if n := countReason(fakeclient.RecordedEvents(recorder), "ScalingTargetClamped"); n != 0 {
		t.Fatalf("clamp warning fired %d times again after the hold for an unchanged clamp", n)
	}
}

// A follower that picks up its own scaler holds every follower. Status keeps
// the last counts through that hold too, and the conflict warning still
// fires once.
func TestReconcileFollowerConflictHoldKeepsTheLastCounts(t *testing.T) {
	ctx := context.Background()
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 6, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(1), MaxReplicas: 10},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(1)},
	}
	policy := proportionalPolicy("0.5")
	recorder := record.NewFakeRecorder(16)
	run := func() {
		t.Helper()
		pass(t, store, projector, recorder, parent, policy, components, allNative(), decoder)
	}
	run()
	live := &v1beta1.InferenceReplica{}
	if err := store.Get(ctx, client.ObjectKeyFromObject(decoder), live); err != nil {
		t.Fatal(err)
	}
	live.Spec.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA}
	if err := store.Update(ctx, live); err != nil {
		t.Fatal(err)
	}
	fakeclient.RecordedEvents(recorder)
	run()
	run()
	status := parent.Status.ScalingPolicy
	if readyCondition(t, parent).Reason != "FollowerAutoscalerConflict" {
		t.Fatalf("want FollowerAutoscalerConflict: %+v", status.Conditions)
	}
	if status.AnchorDesired != 6 || len(status.Followers) != 1 || status.Followers[0].Target != 3 {
		t.Fatalf("conflict hold must keep anchorDesired 6 and the decoder target 3: %+v", status)
	}
	if n := countReason(fakeclient.RecordedEvents(recorder), "FollowerAutoscalerConflict"); n != 1 {
		t.Fatalf("conflict warning fired %d times over 2 passes, want 1", n)
	}
}

// heldWorld is an engine at 8 anchoring a decoder held to 4 by its
// maxReplicas, with helpers to move the anchor and change the decoder's
// scaler between passes.
type heldWorld struct {
	t        *testing.T
	store    client.Client
	parent   *v1beta1.InferenceService
	engine   *v1beta1.InferenceReplica
	decoder  *v1beta1.InferenceReplica
	recorder *record.FakeRecorder
	run      func()
}

func newHeldWorld(t *testing.T) *heldWorld {
	parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
	engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
	decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
	store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
	projector := &projection{store: store}
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent:  {MinReplicas: ptr.To(1), MaxReplicas: 20},
		v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 4},
	}
	policy := proportionalPolicy("1")
	w := &heldWorld{t: t, store: store, parent: parent, engine: engine, decoder: decoder,
		recorder: record.NewFakeRecorder(64)}
	w.run = func() {
		t.Helper()
		pass(t, store, projector, w.recorder, parent, policy, components, allNative(), decoder)
	}
	return w
}

func (w *heldWorld) update(obj *v1beta1.InferenceReplica, change func(*v1beta1.InferenceReplica)) {
	w.t.Helper()
	live := &v1beta1.InferenceReplica{}
	if err := w.store.Get(context.Background(), client.ObjectKeyFromObject(obj), live); err != nil {
		w.t.Fatal(err)
	}
	change(live)
	if err := w.store.Update(context.Background(), live); err != nil {
		w.t.Fatal(err)
	}
}

func (w *heldWorld) setAnchor(replicas *int32) {
	w.t.Helper()
	w.update(w.engine, func(ir *v1beta1.InferenceReplica) { ir.Spec.Replicas = replicas })
}

func (w *heldWorld) setDecoderScaler(class v1beta1.AutoscalerClass) {
	w.t.Helper()
	w.update(w.decoder, func(ir *v1beta1.InferenceReplica) {
		ir.Spec.Autoscaler = &v1beta1.ComponentAutoscaler{Class: class}
	})
}

// requireSnapshotAt8 checks that status shows the counts of the last pass
// before the hold: anchor 8, decoder held at 4, and the clamp note.
func (w *heldWorld) requireSnapshotAt8(reason string) {
	w.t.Helper()
	status := w.parent.Status.ScalingPolicy
	condition := readyCondition(w.t, w.parent)
	if condition.Reason != reason {
		w.t.Fatalf("want %s, got %+v", reason, condition)
	}
	if status.AnchorDesired != 8 || len(status.Followers) != 1 ||
		status.Followers[0].Target != 4 || !status.Followers[0].Clamped {
		w.t.Fatalf("hold must show anchorDesired 8 beside the decoder held at 4: anchorDesired=%d followers=%+v",
			status.AnchorDesired, status.Followers)
	}
	for _, want := range []string{heldCountsNote, "bounded to 4 Instances by its maxReplicas (the ratio asks for 8)"} {
		if !strings.Contains(condition.Message, want) {
			w.t.Fatalf("hold message must carry %q: %q", want, condition.Message)
		}
	}
}

// The decoder, held to 4 while the engine asks for 8, gets its own HPA; the
// engine then moves to 2 during the hold. Status keeps showing the engine at
// 8 beside the decoder at 4, and the conflict warning fires once.
func TestReconcileConflictHoldWhileTheAnchorMoves(t *testing.T) {
	w := newHeldWorld(t)
	w.run()
	w.setDecoderScaler(v1beta1.AutoscalerHPA)
	fakeclient.RecordedEvents(w.recorder)
	w.run()
	w.setAnchor(ptr.To(int32(2)))
	w.run()
	w.run()
	w.run()
	if n := countReason(fakeclient.RecordedEvents(w.recorder), "FollowerAutoscalerConflict"); n != 1 {
		t.Errorf("conflict warning fired %d times over 4 hold passes, want 1", n)
	}
	w.requireSnapshotAt8("FollowerAutoscalerConflict")
}

// The engine moves on every pass of a conflict hold. Each pass shows the
// same snapshot from before the hold and the warning fires once. When the
// decoder's scaler is removed, status shows the fresh counts and the clamp
// warning does not fire again.
func TestReconcileConflictHoldKeepsOneSnapshotThenRecovers(t *testing.T) {
	w := newHeldWorld(t)
	w.run()
	if n := countReason(fakeclient.RecordedEvents(w.recorder), "ScalingTargetClamped"); n != 1 {
		t.Fatalf("first pass: %d clamp warnings, want 1", n)
	}
	w.setDecoderScaler(v1beta1.AutoscalerHPA)
	for _, anchor := range []int32{8, 2, 5, 3, 12, 1} {
		w.setAnchor(ptr.To(anchor))
		w.run()
		w.requireSnapshotAt8("FollowerAutoscalerConflict")
	}
	events := fakeclient.RecordedEvents(w.recorder)
	if n := countReason(events, "FollowerAutoscalerConflict"); n != 1 {
		t.Fatalf("conflict warning fired %d times over 6 hold passes, want 1: %v", n, events)
	}
	if n := countReason(events, "ScalingTargetClamped"); n != 0 {
		t.Fatalf("clamp warning fired %d times during the hold", n)
	}

	w.setAnchor(ptr.To(int32(3)))
	w.setDecoderScaler(v1beta1.AutoscalerNone)
	w.run()
	status := w.parent.Status.ScalingPolicy
	entry := followerEntry(t, w.parent)
	if status.AnchorDesired != 3 || entry.Target != 3 || entry.Clamped {
		t.Fatalf("recovery must show fresh counts (anchor 3, decoder target 3, not clamped): anchorDesired=%d entry=%+v",
			status.AnchorDesired, entry)
	}
	if message := readyCondition(t, w.parent).Message; strings.Contains(message, heldCountsNote) || strings.Contains(message, "bounded to") {
		t.Fatalf("recovery message must drop the hold and clamp notes: %q", message)
	}

	w.setAnchor(ptr.To(int32(8)))
	w.run()
	w.run()
	events = fakeclient.RecordedEvents(w.recorder)
	if n := countReason(events, "ScalingTargetClamped"); n != 1 {
		t.Fatalf("a new clamp after recovery warns once, got %d: %v", n, events)
	}
	if n := countReason(events, "FollowerAutoscalerConflict"); n != 0 {
		t.Fatalf("conflict warning fired %d times after the scaler was removed", n)
	}
}

// Recovering from a conflict hold at the count the hold showed keeps the
// clamp unchanged, so the clamp warning does not fire again.
func TestReconcileConflictHoldRecoveryAtTheSameCountDoesNotRewarnTheClamp(t *testing.T) {
	w := newHeldWorld(t)
	w.run()
	w.setDecoderScaler(v1beta1.AutoscalerHPA)
	w.setAnchor(ptr.To(int32(2)))
	w.run()
	w.run()
	w.setAnchor(ptr.To(int32(8)))
	w.setDecoderScaler(v1beta1.AutoscalerNone)
	fakeclient.RecordedEvents(w.recorder)
	w.run()
	if n := countReason(fakeclient.RecordedEvents(w.recorder), "ScalingTargetClamped"); n != 0 {
		t.Fatalf("clamp warning fired %d times after the hold for an unchanged clamp", n)
	}
	if entry := followerEntry(t, w.parent); entry.Target != 4 || !entry.Clamped {
		t.Fatalf("decoder must be held at 4 again: %+v", entry)
	}
}

// The engine loses its desired count for several passes. Every pass of the
// AnchorUnavailable hold shows the same snapshot from before the hold.
func TestReconcileAnchorUnavailableHoldKeepsTheSnapshot(t *testing.T) {
	w := newHeldWorld(t)
	w.run()
	w.setAnchor(nil)
	for i := 0; i < 3; i++ {
		w.run()
		w.requireSnapshotAt8("AnchorUnavailable")
	}
}

// An HPA or KEDA anchor always has a maximum: with maxReplicas unset it is
// its minimum. A follower of such an anchor is bounded, so no unbounded
// warning or note appears.
func TestReconcileScalerAnchorWithoutMaxReplicasIsBounded(t *testing.T) {
	for _, class := range []v1beta1.AutoscalerClass{v1beta1.AutoscalerHPA, v1beta1.AutoscalerKEDA} {
		t.Run(string(class), func(t *testing.T) {
			parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
			engine := projectedReplica(parent, v1beta1.EngineComponent, 2, class)
			decoder := projectedReplica(parent, v1beta1.DecoderComponent, 2, "")
			store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder))
			projector := &projection{store: store}
			components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
				v1beta1.EngineComponent:  {MinReplicas: ptr.To(2)},
				v1beta1.DecoderComponent: {MinReplicas: ptr.To(1)},
			}
			recorder := record.NewFakeRecorder(16)
			pass(t, store, projector, recorder, parent, proportionalPolicy("1"), components, allNative(), decoder)
			if n := countReason(fakeclient.RecordedEvents(recorder), "ScalingFollowerUnbounded"); n != 0 {
				t.Fatalf("unbounded warning for a %s anchor whose maximum is its minimum 2", class)
			}
			if message := readyCondition(t, parent).Message; strings.Contains(message, "no maxReplicas") {
				t.Fatalf("unexpected unbounded note: %q", message)
			}
		})
	}
}

// The engine at 8 anchors the decoder, held to 4 by its maxReplicas, and the
// router at ratio 0.5 with no maxReplicas on either side. The policy then
// drops the router or changes its ratio in the same pass the engine loses its
// desired count. The hold keeps the decoder's last counts and its note, and
// lists neither a router entry nor a router note under the new policy.
func TestReconcileHeldStatusListsOnlyCurrentFollowers(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*v1beta1.ScalingPolicy)
	}{
		{"router removed from the ratios", func(p *v1beta1.ScalingPolicy) {
			delete(p.Proportional.Ratios, v1beta1.RouterComponent)
		}},
		{"router ratio changed", func(p *v1beta1.ScalingPolicy) {
			p.Proportional.Ratios[v1beta1.RouterComponent] = resource.MustParse("0.25")
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			parent := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "serving"}}
			engine := projectedReplica(parent, v1beta1.EngineComponent, 8, v1beta1.AutoscalerExternal)
			decoder := projectedReplica(parent, v1beta1.DecoderComponent, 4, "")
			router := projectedReplica(parent, v1beta1.RouterComponent, 4, "")
			store := fakeclient.New(t, fakeclient.WithObjects(engine, decoder, router))
			projector := &projection{store: store}
			components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
				v1beta1.EngineComponent:  {MinReplicas: ptr.To(1)},
				v1beta1.DecoderComponent: {MinReplicas: ptr.To(1), MaxReplicas: 4},
				v1beta1.RouterComponent:  {MinReplicas: ptr.To(1)},
			}
			policy := proportionalPolicy("1")
			policy.Proportional.Ratios[v1beta1.RouterComponent] = resource.MustParse("0.5")
			recorder := record.NewFakeRecorder(16)
			pass(t, store, projector, recorder, parent, policy, components, allNative(), decoder)
			if n := len(parent.Status.ScalingPolicy.Followers); n != 2 {
				t.Fatalf("first pass: %d follower entries, want decoder and router", n)
			}
			routerNote := unboundedNote(v1beta1.RouterComponent, v1beta1.EngineComponent)
			if !strings.Contains(readyCondition(t, parent).Message, routerNote) {
				t.Fatalf("first pass must carry the router note: %q", readyCondition(t, parent).Message)
			}

			live := &v1beta1.InferenceReplica{}
			if err := store.Get(context.Background(), client.ObjectKeyFromObject(engine), live); err != nil {
				t.Fatal(err)
			}
			live.Spec.Replicas = nil
			if err := store.Update(context.Background(), live); err != nil {
				t.Fatal(err)
			}
			tc.change(policy)
			pass(t, store, projector, recorder, parent, policy, components, allNative(), decoder)

			status := parent.Status.ScalingPolicy
			condition := readyCondition(t, parent)
			if condition.Reason != "AnchorUnavailable" {
				t.Fatalf("want AnchorUnavailable, got %+v", condition)
			}
			if status.AnchorDesired != 8 || len(status.Followers) != 1 ||
				status.Followers[0].Component != v1beta1.DecoderComponent ||
				status.Followers[0].Target != 4 || !status.Followers[0].Clamped {
				t.Fatalf("hold must show anchorDesired 8 and only the decoder held at 4: anchorDesired=%d followers=%+v",
					status.AnchorDesired, status.Followers)
			}
			if !strings.Contains(condition.Message, "decoder target is bounded to 4") {
				t.Fatalf("hold must keep the decoder note: %q", condition.Message)
			}
			if strings.Contains(condition.Message, routerNote) {
				t.Fatalf("hold must drop the router note: %q", condition.Message)
			}
		})
	}
}
