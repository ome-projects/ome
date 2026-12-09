package coordination

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestCheckPairing_InactivePaths(t *testing.T) {
	t.Parallel()
	// No rollout block at all: the shared prelude short-circuits.
	gate := pairingGate(t, &v1beta1.InferenceService{}, v1beta1.EngineComponent)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("no rollout block: denied (%s)", reason)
	}

	// Engine-only group never pairs.
	soloISVC := pairingISVC("nixl-v2")
	soloISVC.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent}
	pinActiveRun(soloISVC) // re-pin: the membership edit must be part of the pinned plan
	gate = pairingGate(t, soloISVC, v1beta1.EngineComponent)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("engine-only group: denied (%s)", reason)
	}

	// Group pairs but no protocol declared.
	gate = pairingGate(t, pairingISVC(""), v1beta1.EngineComponent)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("no protocol: denied (%s)", reason)
	}

	// Router in a pairing group never constrains the pair.
	routerISVC := pairingISVC("nixl-v2")
	routerISVC.Spec.Rollout.Groups[0].Components = append(routerISVC.Spec.Rollout.Groups[0].Components, v1beta1.RouterComponent)
	pinActiveRun(routerISVC) // re-pin: the membership edit must be part of the pinned plan
	gate = pairingGate(t, routerISVC, v1beta1.RouterComponent)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("router step: denied (%s)", reason)
	}

	// Everything already serving the target protocol: no transition.
	isvc := pairingISVC("nixl-v2")
	gate = pairingGate(t, isvc, v1beta1.EngineComponent,
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "e1")),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "d1")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "e1", "nixl-v2"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "d1", "nixl-v2"),
	)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("converged fleet: denied (%s)", reason)
	}
}

// TestCheckPairing_DeniesLastOldEngineUntilTargetDecoderServes is the core
// pair floor: draining the last old-cohort engine before the target cohort
// has a serving decoder is denied naming the dying cohort; once a target
// decoder serves, the same step is allowed.
func TestCheckPairing_DeniesLastOldEngineUntilTargetDecoderServes(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		// Engine: one serving instance on old cohort A, one already on B.
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		// Decoder: still entirely on old cohort A.
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("draining the last proto-a engine with no proto-b decoder must be denied")
	}
	if !strings.Contains(reason, `"proto-a"`) || !strings.Contains(reason, `"proto-b"`) {
		t.Errorf("denial must name the dying cohort and the target: %s", reason)
	}

	// The decoder CAN step: a proto-b engine already serves, so the decoder's
	// surge replacement (proto-b) pairs with it the moment the old decoder
	// drains — this asymmetry is what lets the transition make progress while
	// the engine's last old instance is held.
	gateDec := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	if ok, reason := gateDec.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("decoder surge pairs its replacement with the serving proto-b engine; want allow, got deny (%s)", reason)
	}

	// A serving proto-b decoder unblocks the engine step.
	objsUnblocked := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "db")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
	}
	gate = pairingGate(t, isvc, v1beta1.EngineComponent, objsUnblocked...)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("proto-b serves on both Components; step should be allowed: %s", reason)
	}
}

// TestCheckPairing_CreditDistinguishesSurgeFromRecreate pins the replacement
// credit and the last-hop escape on the engine-side asymmetric shape: with
// the old cohort down to its last engine and the target decoder already
// serving, a surge step passes the ordinary simulation (its replacement
// serves before the drain — no escape involved), while a drain-first
// recreate of the same instance fails the simulation and is admitted only by
// the last-hop escape: the hop is unavoidable, its gap equals a
// single-replica recreate without pairing, and the incoming instance pairs
// with the decoder's target capacity the moment it serves.
func TestCheckPairing_CreditDistinguishesSurgeFromRecreate(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "db")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if !ok {
		t.Errorf("surge swaps the last engine to proto-b, pairable with db: %s", reason)
	}
	if reason != "" {
		t.Errorf("surge must pass the ordinary simulation, not an escape: %s", reason)
	}
	ok, reason = gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if !ok {
		t.Errorf("recreate of the engine's last instance is its final hop; must be allowed: %s", reason)
	}
	if !strings.Contains(reason, "last serving instance") {
		t.Errorf("recreate must be admitted by the last-hop escape, not the simulation: %s", reason)
	}
}

// TestCheckPairing_WildcardPairsWithAnything: instances with no recorded
// revision (or a pre-pairing revision) pair with any cohort and keep steps
// unblocked.
func TestCheckPairing_WildcardPairsWithAnything(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		// Engines: one legacy (no RunningRevision → wildcard), one old cohort A.
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "", "ea")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		// Decoder: old cohort A only.
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	// Removing the proto-a engine leaves the wildcard engine, which pairs with
	// the proto-a decoder; removing the wildcard leaves the proto-a pair.
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Errorf("wildcard engine keeps every step pairable: %s", reason)
	}
}

// TestCheckPairing_MutualWallAllows: both Components at a single serving
// old-cohort instance with no target capacity anywhere is the 1×1 wall —
// denying both first movers would deadlock the transition, so the step is
// allowed.
func TestCheckPairing_MutualWallAllows(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		gate := pairingGate(t, isvc, comp, objs...)
		if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
			t.Errorf("%s: 1x1 mutual wall must allow rather than deadlock: %s", comp, reason)
		}
	}
}

// TestCheckPairing_NoPairToProtectAllows: when the serving state already has
// no pairable pair, denial protects nothing and would wedge recovery.
func TestCheckPairing_NoPairToProtectAllows(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		// Engine already on B; decoder still on A; nothing pairs.
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Errorf("no existing pair to protect; the decoder's move to proto-b is the only exit: %s", reason)
	}
}

// TestCheckPairing_InFlightStartsCharge: fresh starts from the same wake-up
// count against the cohort under simulation before IR status reflects them.
func TestCheckPairing_InFlightStartsCharge(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		// Two proto-a engines serving; decoders have both cohorts.
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "ea2")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea2", "proto-a"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "db")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	// Recreate with one drain already in flight this wake-up: both proto-a
	// engines are gone in the projection and nothing replaces them — denied.
	if ok, _ := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 1); ok {
		t.Errorf("second same-pass recreate would empty the engine pool; must be denied")
	}
	// Surge in-flight carries its own replacement credit — allowed.
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 1, 0); !ok {
		t.Errorf("surge in-flight replaces what it drains: %s", reason)
	}
}

// TestCheckPairing_FailsClosed covers unreadable protocol data: a serving
// instance whose ControllerRevision is missing, and a reader that errors.
func TestCheckPairing_FailsClosed(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		// ea's CR is deliberately absent; eb resolves.
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-a"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("missing CR behind a serving instance must fail closed")
	}
	if !strings.Contains(reason, "not found") {
		t.Errorf("reason should say the revision is missing: %s", reason)
	}

	failing := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isCR := obj.(*appsv1.ControllerRevision); isCR {
				return errors.New("apiserver unavailable")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
	gate = ResolveGateContext(context.Background(), failing, isvc, v1beta1.EngineComponent)
	gate.TargetRevision = forwardTarget(isvc, v1beta1.EngineComponent)
	ok, reason = gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("CR read error must fail closed")
	}
	if !strings.Contains(reason, "failing closed") || !strings.Contains(reason, "cannot read revision") {
		t.Errorf("reason should mark the CR read as the fail-closed path: %s", reason)
	}

	// No roll target at all: the gate cannot orient the simulation.
	gate = pairingGateTo(t, isvc, v1beta1.EngineComponent, nil, objs...)
	ok, reason = gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("a step with no target revision must fail closed")
	}
	if !strings.Contains(reason, "failing closed") || !strings.Contains(reason, "target revision") {
		t.Errorf("reason should name the missing target revision: %s", reason)
	}
}

// TestCheckPairing_RevertMovesTowardTargetRevision: mid-swap, the live spec
// field names the new protocol while a rollback pins the stable revision as
// the roll target. The engine's revert step moves its remaining new-cohort
// instance back to the stable cohort, where the fully reverted decoder
// already serves, and must be admitted for every strategy. The same fleet
// read as a forward roll (target = the new protocol) is the last-old-engine
// hold: the gate's direction follows the target revision, not the live
// field.
func TestCheckPairing_RevertMovesTowardTargetRevision(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	stable := pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a")
	objs := []client.Object{
		// Engine: one instance still on the stable cohort A, one on the rejected B.
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		stable,
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		// Decoder: fully reverted to A.
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	for _, strategy := range []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategySurgeThenDrain, workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategyInPlaceIfPossible} {
		gate := pairingGateTo(t, isvc, v1beta1.EngineComponent, stable, objs...)
		if ok, reason := gate.CheckPairing("", strategy, 0, 0); !ok {
			t.Errorf("%s: reverting the engine's proto-b instance toward the reverted decoder must be admitted: %s", strategy, reason)
		}
	}
	// The peer, already entirely on the stable cohort, has nothing to move
	// and is never held by the engine's transition.
	gate := pairingGateTo(t, isvc, v1beta1.DecoderComponent, pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"), objs...)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Errorf("a fully reverted decoder step must be admitted: %s", reason)
	}

	// Mirror: the same fleet rolling forward to proto-b holds the last
	// proto-a engine until a proto-b decoder serves.
	forward := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	ok, reason := forward.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("forward roll: the last proto-a engine must be held until a proto-b decoder serves")
	}
	if !strings.Contains(reason, `transition to "proto-b"`) {
		t.Errorf("forward denial must name the forward target: %s", reason)
	}
}

func TestPairingProtocolForRevision(t *testing.T) {
	t.Parallel()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(
		pairingCR("prod", "llama", v1beta1.EngineComponent, "abc", "nixl-v2"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "old", ""),
	).Build()

	proto, found, err := PairingProtocolForRevision(context.Background(), c, "prod", "llama", v1beta1.EngineComponent, "abc")
	if err != nil || !found || proto != "nixl-v2" {
		t.Errorf("annotated CR: got (%q,%v,%v)", proto, found, err)
	}
	proto, found, err = PairingProtocolForRevision(context.Background(), c, "prod", "llama", v1beta1.EngineComponent, "old")
	if err != nil || !found || proto != "" {
		t.Errorf("pre-pairing CR: got (%q,%v,%v)", proto, found, err)
	}
	proto, found, err = PairingProtocolForRevision(context.Background(), c, "prod", "llama", v1beta1.EngineComponent, "gone")
	if err != nil || found || proto != "" {
		t.Errorf("missing CR: got (%q,%v,%v)", proto, found, err)
	}
	if _, _, err = PairingProtocolForRevision(context.Background(), c, "prod", "llama", v1beta1.EngineComponent, ""); err != nil {
		t.Errorf("empty hash must be a quiet no-op: %v", err)
	}
}

func TestAttachPairingProtocols(t *testing.T) {
	t.Parallel()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(
		pairingCR("prod", "llama", v1beta1.EngineComponent, "new", "proto-b"),
	).Build()
	weights := []RevisionWeight{
		{RevisionHash: "new", Percent: 30},
		{RevisionHash: "swept", Percent: 70},
	}
	if err := AttachPairingProtocols(context.Background(), c, "prod", "llama", v1beta1.EngineComponent, weights); err != nil {
		t.Fatalf("attach: %v", err)
	}
	if weights[0].PairingProtocol != "proto-b" {
		t.Errorf("annotated revision: got %q", weights[0].PairingProtocol)
	}
	if weights[1].PairingProtocol != "" {
		t.Errorf("swept revision degrades to wildcard: got %q", weights[1].PairingProtocol)
	}
	targets := BuildTrafficTargets("llama", v1beta1.EngineComponent, weights)
	if len(targets) != 2 || targets[1].PairingProtocol != "proto-b" && targets[0].PairingProtocol != "proto-b" {
		t.Errorf("BuildTrafficTargets must carry the protocol: %+v", targets)
	}
}

// TestTrafficComparators_PairingProtocol: a protocol flip on an existing
// target is a meaningful diff and is never deadband-suppressed — it is the
// value routing consumers pair on.
func TestTrafficComparators_PairingProtocol(t *testing.T) {
	t.Parallel()
	observed := []v1beta1.ComponentTrafficTarget{
		{RevisionName: "svc-a", Percent: 50, PairingProtocol: ""},
		{RevisionName: "svc-b", Percent: 50, PairingProtocol: "proto-b"},
	}
	desired := []v1beta1.ComponentTrafficTarget{
		{RevisionName: "svc-a", Percent: 50, PairingProtocol: "proto-a"},
		{RevisionName: "svc-b", Percent: 50, PairingProtocol: "proto-b"},
	}
	if !TrafficDiffersMeaningfully(desired, observed) {
		t.Errorf("protocol flip must be a meaningful diff")
	}
	if TrafficWithinDeadband(desired, observed, 100) {
		t.Errorf("protocol flip must never be deadband-suppressed")
	}
	same := []v1beta1.ComponentTrafficTarget{
		{RevisionName: "svc-a", Percent: 50, PairingProtocol: ""},
		{RevisionName: "svc-b", Percent: 50, PairingProtocol: "proto-b"},
	}
	if TrafficDiffersMeaningfully(same, observed) {
		t.Errorf("identical targets must not diff")
	}
}

// TestEnsurePerRevisionServices_PairingLabel: the routing Service carries the
// revision's protocol as a metadata label, never in the selector; a
// protocol-free revision gets no label.
func TestEnsurePerRevisionServices_PairingLabel(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	c := fakeClient(pairingCR(isvc.Namespace, isvc.Name, v1beta1.EngineComponent, "hash1", "nixl-v2"))
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	routing := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, routing); err != nil {
		t.Fatalf("get routing: %v", err)
	}
	if routing.Labels[query.LabelPairingProtocol] != "nixl-v2" {
		t.Errorf("routing Service pairing label: got %+v", routing.Labels)
	}
	if _, inSelector := routing.Spec.Selector[query.LabelPairingProtocol]; inSelector {
		t.Errorf("pairing protocol must never enter the selector: %+v", routing.Spec.Selector)
	}

	// No CR (pre-pairing / swept) → no label, no error.
	out2, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash2", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure hash2: %v", err)
	}
	routing2 := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out2.RoutingName}, routing2); err != nil {
		t.Fatalf("get routing2: %v", err)
	}
	if _, has := routing2.Labels[query.LabelPairingProtocol]; has {
		t.Errorf("protocol-free revision must not be labeled: %+v", routing2.Labels)
	}
}

// TestCheckPairing_LastHopEscape_AsymmetricDecoder is the asymmetric wedge
// shape: engine already staged the target cohort while the single-replica
// drain-first decoder still runs the old one. The decoder's step empties its
// side in simulation, but it is the decoder's final unavoidable hop and the
// engine's target capacity re-pairs the incoming instance — allowed via the
// last-hop escape (the reason pins the escape, not an accidental pass).
func TestCheckPairing_LastHopEscape_AsymmetricDecoder(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if !ok {
		t.Fatalf("last decoder hop with engine target capacity must be allowed: %s", reason)
	}
	if !strings.Contains(reason, "last serving instance") {
		t.Errorf("allow must come from the last-hop escape: %s", reason)
	}
}

// TestCheckPairing_LastHopEscape_RequiresPeerTargetCapacity: the escape never
// fires before the peer stages target capacity — the single-replica decoder
// is held until then (its later hop is covered by the escape once the peer
// flips), and a multi-serving acting Component is held regardless. This is
// the boundary that keeps the escape from draining a cohort early.
func TestCheckPairing_LastHopEscape_RequiresPeerTargetCapacity(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "ea2")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea2", "proto-a"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if ok {
		t.Fatalf("single-replica decoder must be held until the engine stages target capacity")
	}
	if !strings.Contains(reason, `"proto-a"`) {
		t.Errorf("denial must name the dying cohort: %s", reason)
	}
}

// TestCheckPairing_AsymmetricTransitionReachability walks every state of the
// engine{old:2} x decoder{old:1} drain-first transition and asserts each step
// the convergence path needs is admitted — and that the one hold that orders
// the walk (the engine's last old instance before the decoder flips) stays a
// hold. Every step uses RecreatePod, the strategy with no replacement credit.
func TestCheckPairing_AsymmetricTransitionReachability(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	transitionCRs := func() []client.Object {
		return []client.Object{
			pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
			pairingCR("prod", "llama", v1beta1.EngineComponent, "ea2", "proto-a"),
			pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
		}
	}

	// State 1 — engine{a,a} decoder{a}: the engine's first step keeps an
	// old pair serving.
	objs := append(transitionCRs(),
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "ea2")),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
	)
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Fatalf("state 1: engine's first old step must be allowed: %s", reason)
	}

	// State 2 — engine{a,b} decoder{a}: the engine's remaining old step is
	// HELD (no decoder target yet; this hold is what orders the walk) while
	// the decoder's step goes through the last-hop escape.
	objs = append(transitionCRs(),
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
	)
	gate = pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	if ok, _ := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0); ok {
		t.Fatalf("state 2: engine's last old step must be held until the decoder flips")
	}
	gate = pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if !ok {
		t.Fatalf("state 2: decoder's last hop must be allowed: %s", reason)
	}
	if !strings.Contains(reason, "last serving instance") {
		t.Errorf("state 2: decoder allow must come from the last-hop escape: %s", reason)
	}

	// State 3 — engine{a,b} decoder{b}: the engine's last old step now has a
	// target pair to land on; the ordinary simulation admits it.
	objs = append(transitionCRs(),
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "db")),
	)
	gate = pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	if ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Fatalf("state 3: engine's final old step must be allowed: %s", reason)
	}
}

// strandedIntermediateObjects is the fleet after a protocol bumped v1→v2 was
// bumped again to v3 once one engine had moved: the engines run {v2, v1} and
// the decoders {v1, v1}, all serving.
func strandedIntermediateObjects() []client.Object {
	return []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "e1", "nixl-v1"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "e2", "nixl-v2"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "d1", "nixl-v1"),
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "e2", "e1")),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "d1", "d1")),
	}
}

// TestCheckPairing_StrandedIntermediateCohortMoves pins the re-target over a
// half-landed cohort. The engine on v2 has nothing to pair with and its move
// to v3 keeps the (v1, v1) pair, so its step is allowed. The engine on v1 is
// the last pairable engine: its step is held, and stays held once the v2
// start is charged in flight. A start whose row records no revision, or
// whose revision is gone, keeps the pessimistic reading: every old cohort is
// simulated losing the instance and the step is held. A revision the gate
// cannot read fails closed.
func TestCheckPairing_StrandedIntermediateCohortMoves(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("nixl-v3")
	objs := strandedIntermediateObjects()
	fromV2, fromV1 := "llama-engine-e2", "llama-engine-e1"

	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	if ok, reason := gate.CheckPairing(fromV2, workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Fatalf("the engine on the intermediate cohort must be allowed to move: %s", reason)
	}
	ok, reason := gate.CheckPairing(fromV1, workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("the last pairable engine must be held until cohort nixl-v3 serves on both Components")
	}
	if !strings.Contains(reason, `cohort "nixl-v1"`) || !strings.Contains(reason, `cohort "nixl-v3" serves on both`) {
		t.Errorf("the hold must name the cohort the instance leaves and the cohort it waits for: %s", reason)
	}
	if ok, _ := gate.CheckPairing(fromV1, workloadtypes.UpdateStrategySurgeThenDrain, 1, 0); ok {
		t.Fatalf("the last pairable engine must stay held with the intermediate engine's start charged in flight")
	}
	if ok, _ := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); ok {
		t.Fatalf("a start with no recorded revision must keep the pessimistic reading and be held")
	}
	if ok, _ := gate.CheckPairing("llama-engine-gone", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); ok {
		t.Fatalf("a start whose revision is gone must keep the pessimistic reading and be held")
	}

	gate = pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	if ok, reason := gate.CheckPairing("llama-decoder-d1", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Fatalf("a decoder step keeps a (nixl-v1, nixl-v1) pair and must be allowed: %s", reason)
	}

	failing := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, isCR := obj.(*appsv1.ControllerRevision); isCR && key.Name == "llama-engine-e3" {
				return errors.New("apiserver unavailable")
			}
			return c.Get(ctx, key, obj, opts...)
		},
	}).Build()
	gate = ResolveGateContext(context.Background(), failing, isvc, v1beta1.EngineComponent)
	gate.TargetRevision = forwardTarget(isvc, v1beta1.EngineComponent)
	ok, reason = gate.CheckPairing("llama-engine-e3", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("a starting instance whose revision cannot be read must fail closed")
	}
	if !strings.Contains(reason, "failing closed") || !strings.Contains(reason, "starting engine instance") {
		t.Errorf("reason should mark the starting instance's revision read as the fail-closed path: %s", reason)
	}
}

// TestEvaluateUpdateGate_StrandedIntermediateCohortMoves walks the same
// re-target through the full gate stack: the engine on the intermediate
// cohort is admitted and the engine on the last pairable cohort is held by
// the pairing gate.
func TestEvaluateUpdateGate_StrandedIntermediateCohortMoves(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("nixl-v3")
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(strandedIntermediateObjects()...).Build()
	target := forwardTarget(isvc, v1beta1.EngineComponent)

	allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, v1beta1.EngineComponent, "llama-engine-e2", target, nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if !allowed {
		t.Fatalf("the engine on the intermediate cohort must be admitted, held by %s: %s", gate, reason)
	}
	allowed, gate, reason = EvaluateUpdateGate(context.Background(), c, isvc, v1beta1.EngineComponent, "llama-engine-e1", target, nil, GroupDefaults{},
		workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if allowed || gate != v1beta1.RolloutHoldGatePairing {
		t.Fatalf("the last pairable engine = (%v, %q, %q), want the pairing hold", allowed, gate, reason)
	}
}

// Two surging engines, none allowed out of pairing, and two decoders
// recreated one at a time, halfway through a move from protocol a to b: one
// engine and one decoder are on b, one of each still on a. Recreating the
// last a decoder would leave the a engine without a partner, 1 of 2 under a
// floor of 2, so the start is held until that engine has moved; the
// engine's own surge start is admitted, because its source stays in
// rotation until the drain-time gate lets it go.
func TestCheckPairing_DrainFirstStartKeepsThePeerAboveItsFloor(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	crs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
	}
	decoders := sizedPairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "db", "da"),
		v1beta1.UpdateStrategyRecreatePod, 2, 1)
	halfway := append(crs,
		sizedPairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb", "ea"),
			v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
		decoders)

	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, halfway...)
	ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if ok {
		t.Fatalf("recreating the last proto-a decoder must wait while an engine still speaks only proto-a")
	}
	if !strings.Contains(reason, "below its floor") || !strings.Contains(reason, "engine with 1 pairable") {
		t.Errorf("the hold must name the engine's shortfall against its floor: %s", reason)
	}
	gate = pairingGate(t, isvc, v1beta1.EngineComponent, halfway...)
	if ok, reason := gate.CheckPairing("llama-engine-ea", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0); !ok {
		t.Fatalf("the engine's surge start keeps its source in rotation and must be admitted: %s", reason)
	}

	// With one engine allowed out of pairing the decoder's step goes.
	budgeted := append(crs,
		sizedPairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb", "ea"),
			v1beta1.UpdateStrategySurgeThenDrain, 2, 1),
		decoders)
	gate = pairingGate(t, isvc, v1beta1.DecoderComponent, budgeted...)
	if ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Fatalf("one engine may be out of pairing under a budget of one: %s", reason)
	}

	// Both engines on b: nothing loses a partner and the last decoder moves.
	moved := append(crs,
		sizedPairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb", "eb"),
			v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
		decoders)
	gate = pairingGate(t, isvc, v1beta1.DecoderComponent, moved...)
	if ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !ok {
		t.Fatalf("with every engine on proto-b the last decoder's recreate must be admitted: %s", reason)
	}
}

// Six engines relabelled in place one at a time and two surging decoders
// none of which may be out of pairing. One engine already carries b while
// both decoders still serve a: relabelling a second engine would leave the
// engine with 4 of 6 pairable, under its floor of 5, so the step waits for
// a b decoder; once one serves, the relabel is admitted.
func TestCheckPairing_InPlaceStartKeepsItsOwnFloor(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	crs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
	}
	engines := sizedPairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb", "ea", "ea", "ea", "ea", "ea"),
		v1beta1.UpdateStrategyInPlaceIfPossible, 6, 1)

	gate := pairingGate(t, isvc, v1beta1.EngineComponent, append(crs, engines,
		sizedPairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "da"),
			v1beta1.UpdateStrategySurgeThenDrain, 2, 0))...)
	ok, reason := gate.CheckPairing("llama-engine-ea", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0)
	if ok {
		t.Fatalf("a second in-place relabel with no proto-b decoder must wait")
	}
	if !strings.Contains(reason, "engine with 4 pairable") || !strings.Contains(reason, "floor of 5") {
		t.Errorf("the hold must name the engine's shortfall against its floor: %s", reason)
	}

	gate = pairingGate(t, isvc, v1beta1.EngineComponent, append(crs, engines,
		sizedPairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "db"),
			v1beta1.UpdateStrategySurgeThenDrain, 2, 0))...)
	if ok, reason := gate.CheckPairing("llama-engine-ea", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0); !ok {
		t.Fatalf("with a proto-b decoder serving the relabelled engines pair and the step is admitted: %s", reason)
	}
}

// Two surging engines and one drain-first decoder. The first engine's
// proto-b replacement serves beside its proto-a source, not yet promoted.
// The decoder's only hop needs proto-b capacity on the engine: it is
// admitted on the serving replacement, through the last-hop escape, while a
// replacement not yet serving admits nothing. Past the hand-over the
// replacement is the row's serving pod and counts the same way. A pinned
// revision that is gone fails the gate closed, like any serving revision.
func TestCheckPairing_ServingSurgeReplacementCountsForItsCohort(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	crs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	decoders := pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da"))
	engines := func(targetHash, step string, serving int32) *v1beta1.InferenceReplica {
		return pairingIR("prod", "llama", v1beta1.EngineComponent, []v1beta1.OMENativeInstanceStatus{
			surgingRow("llama", v1beta1.EngineComponent, 0, "ea", targetHash, step, serving),
			settledRow("llama", v1beta1.EngineComponent, 1, "ea"),
		})
	}
	decoderHop := func(engineRows *v1beta1.InferenceReplica) (bool, string) {
		gate := pairingGate(t, isvc, v1beta1.DecoderComponent, append(crs, engineRows, decoders)...)
		return gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	}

	ok, reason := decoderHop(engines("eb", workloadtypes.UpdateStepSurge, 2))
	if !ok || !strings.Contains(reason, "last serving instance") {
		t.Fatalf("a serving proto-b replacement must admit the decoder's last hop through the last-hop escape: ok=%v %s", ok, reason)
	}
	ok, reason = decoderHop(engines("eb", workloadtypes.UpdateStepSurge, 1))
	if ok {
		t.Fatalf("a replacement not yet serving stages no proto-b capacity; the decoder's hop must wait")
	}
	if !strings.Contains(reason, `"proto-a"`) {
		t.Errorf("denial must name the dying cohort: %s", reason)
	}
	ok, reason = decoderHop(engines("eb", workloadtypes.UpdateStepSurgeDrain, 1))
	if !ok || !strings.Contains(reason, "last serving instance") {
		t.Fatalf("past the hand-over the replacement is the serving pod and counts for proto-b: ok=%v %s", ok, reason)
	}
	ok, reason = decoderHop(engines("gone", workloadtypes.UpdateStepSurge, 2))
	if ok || !strings.Contains(reason, "not found, failing closed") {
		t.Fatalf("a pinned revision that is gone must fail closed: ok=%v %s", ok, reason)
	}
}

// A second revision inside one protocol. One engine surges with none
// allowed out of pairing, and one decoder is patched in place. The
// engine's replacement serves pair-v2 on the first revision of that
// protocol when the operator pushes a second revision of it. The roll
// removes a replacement of a revision it has left, and the drain-time gate
// lets it go. The start-time gate counts the same replacement as the
// partner of the decoder's patch and admits the patch. With both done the
// engine serves pair-v1 only and the decoder pair-v2 only, until a new
// replacement is up. The checks below hold the answers the gates give in this state.
func TestCheckPairing_AReplacementTheRollRemovesCountsAsAPartner(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engines := sizedPairingIR("prod", "llama", eng, []v1beta1.OMENativeInstanceStatus{
		surgingRow("llama", eng, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2),
	}, v1beta1.UpdateStrategySurgeThenDrain, 1, 0)
	objs := append(threeCohortCRs("pair-v2"), engines,
		sizedPairingIR("prod", "llama", dec, servingInstances("llama", dec, "v1"), v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1),
		drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v1", true),
		drainPod("llama", eng, "llama-engine-0-default-1", "default", "pair-v2", true),
		drainPod("llama", dec, "llama-decoder-0-default-0", "default", "pair-v1", true))

	allowed, gate, reason := drainGate(t, isvc, eng, []string{"llama-engine-0-default-1"}, objs...)
	t.Logf("the replacement leaving: allowed=%v gate=%q %s", allowed, gate, reason)
	if !allowed {
		t.Errorf("the drain-time gate lets the replacement of the revision before go: gate=%q %s", gate, reason)
	}
	ok, reason := pairingGate(t, isvc, dec, objs...).CheckPairing("llama-decoder-v1", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0)
	t.Logf("the decoder's patch: allowed=%v %s", ok, reason)
	if !ok {
		t.Errorf("the start-time gate admits the decoder's patch on the strength of that replacement: %s", reason)
	}
}

// The source of a surge in flight stays in rotation and keeps pairing. Two
// surging engines, none allowed out of pairing, the first mid-surge from
// proto-a to proto-b with both pods serving, the second still on proto-a;
// two decoders, one on each cohort. Recreating the proto-a decoder would
// leave both proto-a engine pods without a partner, one of two engines
// pairable under a floor of two, so the step is held.
func TestCheckPairing_SurgeSourceKeepsItsCohortBesideItsReplacement(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
		sizedPairingIR("prod", "llama", v1beta1.EngineComponent, []v1beta1.OMENativeInstanceStatus{
			surgingRow("llama", v1beta1.EngineComponent, 0, "ea", "eb", workloadtypes.UpdateStepSurge, 2),
			settledRow("llama", v1beta1.EngineComponent, 1, "ea"),
		}, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
		sizedPairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "db", "da"),
			v1beta1.UpdateStrategyRecreatePod, 2, 1),
	}
	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
	ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if ok {
		t.Fatalf("recreating the last proto-a decoder must wait while every proto-a engine pod would lose its partner")
	}
	if !strings.Contains(reason, "below its floor") || !strings.Contains(reason, "engine with 1 pairable") {
		t.Errorf("the hold must name the engine's shortfall against its floor: %s", reason)
	}
}

// A gang surge's replacement is its own row, running nothing yet. While it
// serves it counts for the cohort its surge is pinned to, so the lone
// drain-first decoder's hop is admitted through the last-hop escape; a
// replacement gang not yet serving leaves the 1x1 mutual wall, where the
// hop waits for it: the engine's surge keeps its old gang in rotation, so
// the decoder loses nothing by waiting and rebuilds with a partner.
func TestCheckPairing_GangSurgeReplacementCountsForItsPinnedCohort(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	crs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	engines := func(replacementServing int32) *v1beta1.InferenceReplica {
		surgeIdx := int32(1)
		source := surgingRow("llama", v1beta1.EngineComponent, 0, "ea", "eb", workloadtypes.UpdateStepSurge, 8)
		source.Operation.SurgeIndex = &surgeIdx
		replacement := v1beta1.OMENativeInstanceStatus{
			Index: 1, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: "llama-engine-eb", ServingPodCount: replacementServing,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: "llama-engine-eb"},
		}
		return pairingIR("prod", "llama", v1beta1.EngineComponent, []v1beta1.OMENativeInstanceStatus{source, replacement})
	}
	decoders := pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da"))

	gate := pairingGate(t, isvc, v1beta1.DecoderComponent, append(crs, engines(8), decoders)...)
	ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if !ok || !strings.Contains(reason, "last serving instance") {
		t.Fatalf("a serving replacement gang stages proto-b capacity; the decoder's hop goes through the last-hop escape: ok=%v %s", ok, reason)
	}
	gate = pairingGate(t, isvc, v1beta1.DecoderComponent, append(crs, engines(0), decoders)...)
	ok, reason = gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if ok || !strings.Contains(reason, "the engine surges") {
		t.Fatalf("with the replacement gang not serving the decoder's hop waits for it: ok=%v %s", ok, reason)
	}
}

// One surging engine beside one drain-first decoder, no side named first:
// the decoder's hop is admitted through the last-hop escape once the
// engine's replacement serves, and waits for that replacement before, since
// the engine's surge keeps its old pod in rotation while the hop would
// leave no pair at all. The engine's drain waits on the decoder's new pod,
// which waits on nothing of the engine's but a replacement that is already
// on its way, so neither step waits on a step that waits on it.
func TestCheckPairing_OneByOneSurgeBesideDrainFirst_PeerStepWaitsForTheServingReplacement(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	crs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	decoders := pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da"))
	for _, tc := range []struct {
		serving int32
		allowed bool
		reason  string
	}{{2, true, "last serving instance"}, {1, false, "the engine surges"}} {
		engines := pairingIR("prod", "llama", v1beta1.EngineComponent, []v1beta1.OMENativeInstanceStatus{
			surgingRow("llama", v1beta1.EngineComponent, 0, "ea", "eb", workloadtypes.UpdateStepSurge, tc.serving),
		})
		gate := pairingGate(t, isvc, v1beta1.DecoderComponent, append(crs, engines, decoders)...)
		ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
		if ok != tc.allowed || !strings.Contains(reason, tc.reason) {
			t.Fatalf("serving=%d: the decoder's hop must read allowed=%v (%s): ok=%v %s", tc.serving, tc.allowed, tc.reason, ok, reason)
		}
	}
}

// Six engines relabelled in place one at a time and two surging decoders
// none of which may be out of pairing. One engine already carries proto-b;
// the first decoder's proto-b replacement serves beside its source, not yet
// promoted. The relabelled engines pair with that replacement, so the
// second relabel is admitted where it waits while no proto-b decoder pod
// serves.
func TestCheckPairing_InPlaceStartSeesTheSurgingPeersServingReplacement(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("proto-b")
	objs := []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
		sizedPairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "eb", "ea", "ea", "ea", "ea", "ea"),
			v1beta1.UpdateStrategyInPlaceIfPossible, 6, 1),
		sizedPairingIR("prod", "llama", v1beta1.DecoderComponent, []v1beta1.OMENativeInstanceStatus{
			surgingRow("llama", v1beta1.DecoderComponent, 0, "da", "db", workloadtypes.UpdateStepSurge, 2),
			settledRow("llama", v1beta1.DecoderComponent, 1, "da"),
		}, v1beta1.UpdateStrategySurgeThenDrain, 2, 0),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	if ok, reason := gate.CheckPairing("llama-engine-ea", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0); !ok {
		t.Fatalf("with a proto-b decoder replacement serving the relabelled engines pair and the step is admitted: %s", reason)
	}
}

func TestOldDecoderCanClearThePrefillWait(t *testing.T) {
	t.Parallel()

	isvc := pairingISVC("pair-v3")
	recreate := v1beta1.UpdateStrategyRecreatePod
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	engines := rolledPairingIR(eng, recreate, 6, 2, "v1", "v1", "v1", "v1", "v2", "v2")
	ready := rolledPairingIR(dec, recreate, 4, 1, "v1", "v2", "v2", "v2")
	recovering := ready.DeepCopy()
	recovering.Status.ReadyReplicas--
	recovering.Status.ServingReplicas--
	row := &recovering.Status.InstanceStatuses[3]
	row.Phase = v1beta1.OMENativeInstanceRestarting
	row.ServingPodCount = 0
	row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain}

	// Moving the only version 1 decoder costs the three remaining version 1 prefills their partner.
	// Moving any of the three serving decoders leaves only two decoders with partners.
	objs := append(threeCohortCRs("pair-v3"), engines, recovering)
	ok, gate, reason := askStack(t, isvc, objs, eng, "v1")
	if ok || gate != v1beta1.RolloutHoldGatePairing {
		t.Fatalf("three old decoders serve and another update needs three to stay: allowed=%v gate=%s reason=%q", ok, gate, reason)
	}
	if !strings.Contains(reason, "fewer than 3 decoder servers with partners") ||
		!strings.Contains(reason, "restore enough compatible servers for both updates") {
		t.Errorf("the wait must name the decoder minimum and explain how old servers can clear it: %s", reason)
	}

	objs = append(threeCohortCRs("pair-v3"), engines, ready)
	if ok, gate, reason := askStack(t, isvc, objs, eng, "v1"); !ok {
		t.Fatalf("the fourth old decoder is serving and none serves version 3: gate=%s reason=%q", gate, reason)
	}
}

// Canary members keep a compatible partner during a protocol change.

// withLifecycle gives a pairing replica its desired count, its update
// strategy and its own maxUnavailable, the budget a canary unit member's
// pairable minimum is built from.
func withLifecycle(ir *v1beta1.InferenceReplica, desired int32, strategy v1beta1.UpdateStrategyType, maxUnavailable int32) *v1beta1.InferenceReplica {
	ir.Spec.Replicas = ptr.To(desired)
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{
		Type:          strategy,
		RollingUpdate: &v1beta1.RollingUpdate{MaxUnavailable: ptr.To(intstr.FromInt32(maxUnavailable))},
	}}
	return ir
}

// pairingGateWith builds the gate for a forward-roll step of component under
// the operator's group defaults.
func pairingGateWith(t *testing.T, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, defaults GroupDefaults, objs ...client.Object) GateContext {
	t.Helper()
	c := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(objs...).Build()
	gate := ResolveGateContextWithDefaults(context.Background(), c, isvc, component, defaults)
	gate.TargetRevision = forwardTarget(isvc, component)
	return gate
}

// A pairing-protocol change under a canary group that lists engine and
// decoder keeps the pair the way a blueGreen group does: the last
// old-protocol engine is not drained while no new-protocol decoder serves.
func TestCheckPairing_CanaryGroupHoldsTheLastOldEngineUntilATargetDecoderServes(t *testing.T) {
	t.Parallel()
	isvc := canaryPairingISVC("proto-b")
	objs := []client.Object{
		pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
		pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	gate := pairingGate(t, isvc, v1beta1.EngineComponent, objs...)
	ok, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if ok {
		t.Fatalf("canary group: draining the last proto-a engine with no proto-b decoder must be denied; got allowed (%s)", reason)
	}
	if !strings.Contains(reason, `"proto-a"`) || !strings.Contains(reason, `"proto-b"`) {
		t.Errorf("denial must name the dying cohort and the target: %s", reason)
	}
}

// The drain-time counterpart: under the same canary group the engine's old pod
// stays in rotation while its replacement serves proto-b and no decoder
// does, and leaves once one serves.
func TestEvaluatePairingDrain_CanaryGroupKeepsTheOldEnginePodUntilATargetDecoderServes(t *testing.T) {
	t.Parallel()
	isvc := canaryPairingISVC("proto-b")
	oldEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-0", "default", "proto-a", true)
	newEngine := drainPod("llama", v1beta1.EngineComponent, "llama-engine-0-default-1", "default", "proto-b", true)
	oldDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-0", "default", "proto-a", true)

	allowed, gate, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{oldEngine.Name}, oldEngine, newEngine, oldDecoder)
	if allowed {
		t.Fatalf("canary group: the old proto-a engine pod must stay in rotation while no decoder serves proto-b; got allowed (%s)", reason)
	}
	if gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, `no serving decoder runs cohort "proto-b" yet`) {
		t.Errorf("the hold must be the Pairing gate's, naming the missing partner; got gate=%q reason=%q", gate, reason)
	}
	newDecoder := drainPod("llama", v1beta1.DecoderComponent, "llama-decoder-0-default-1", "default", "proto-b", true)
	if allowed, _, reason := drainGate(t, isvc, v1beta1.EngineComponent, []string{oldEngine.Name}, oldEngine, newEngine, oldDecoder, newDecoder); !allowed {
		t.Fatalf("with a proto-b decoder serving the replacement pairs; the drain must proceed: %s", reason)
	}
}

// A canary group carries no budget of its own, so a member's pairable
// minimum is its desired count less its own maxUnavailable. Two engines of four serve
// the old protocol beside the last old decoder: an engine that may let two
// Instances go admits the decoder's rebuild, one that may let none go holds
// it.
func TestCheckPairing_CanaryGroupPairableMinimumIsTheComponentsOwnBudget(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		maxUnavailable int32
		wantHold       bool
	}{
		{name: "maxUnavailable 0 keeps every engine paired", maxUnavailable: 0, wantHold: true},
		{name: "maxUnavailable 2 keeps two engines paired", maxUnavailable: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := canaryPairingISVC("proto-b")
			objs := []client.Object{
				withLifecycle(pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea", "ea", "eb", "eb")), 4, v1beta1.UpdateStrategySurgeThenDrain, tc.maxUnavailable),
				pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
				pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
				withLifecycle(pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da", "db", "db", "db")), 4, v1beta1.UpdateStrategyRecreatePod, 1),
				pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
				pairingCR("prod", "llama", v1beta1.DecoderComponent, "db", "proto-b"),
			}
			gate := pairingGate(t, isvc, v1beta1.DecoderComponent, objs...)
			ok, reason := gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
			if ok == tc.wantHold {
				t.Fatalf("allowed=%v, want hold=%v (%s)", ok, tc.wantHold, reason)
			}
			if tc.wantHold && !strings.Contains(reason, "below its floor of 4 (desired 4 minus maxUnavailable 0)") {
				t.Errorf("the hold must name the engine's own budget: %s", reason)
			}
		})
	}
}

// A pairing-protocol change under a canary group that lists engine and
// decoder is ordered the way a blueGreen group's is: the batch step moves
// the named side first inside every batch, so the pairing gate lets the
// named decoder's rebuild go first while the engine's surge keeps the pair,
// under the chart's decoder-first setting, in both group kinds. With no
// side named the gate orders a pair down to one Instance each itself: the
// decoder's rebuild waits while the engine's surge keeps the pair.
func TestCheckPairing_CanaryGroupReadsTheFirstSideLikeABlueGreenGroup(t *testing.T) {
	t.Parallel()
	objs := []client.Object{
		withLifecycle(pairingIR("prod", "llama", v1beta1.EngineComponent, servingInstances("llama", v1beta1.EngineComponent, "ea")), 1, v1beta1.UpdateStrategySurgeThenDrain, 0),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
		withLifecycle(pairingIR("prod", "llama", v1beta1.DecoderComponent, servingInstances("llama", v1beta1.DecoderComponent, "da")), 1, v1beta1.UpdateStrategyRecreatePod, 1),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
	}
	ask := func(isvc *v1beta1.InferenceService, defaults GroupDefaults) (bool, string) {
		gate := pairingGateWith(t, isvc, v1beta1.DecoderComponent, defaults, objs...)
		return gate.CheckPairing("llama-decoder-da", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	}
	for name, isvc := range map[string]*v1beta1.InferenceService{"blueGreen group": pairingISVC("proto-b"), "canary group": canaryPairingISVC("proto-b")} {
		if ok, reason := ask(isvc, keepRatioDecoderFirst(5)); !ok {
			t.Fatalf("%s: the batch step orders the sides, so the named decoder goes first; got held (%s)", name, reason)
		}
	}
	ok, reason := ask(canaryPairingISVC("proto-b"), keepRatio(5))
	if ok {
		t.Fatalf("canary group, no side named: the decoder's rebuild must wait for the engine's surge; got allowed (%s)", reason)
	}
	if !strings.Contains(reason, "the engine surges, keeping its pod in rotation") {
		t.Errorf("the hold must say the engine's surge keeps the pair: %s", reason)
	}
}

// A start can restore a missing partner when neither side can otherwise proceed.

// askPairing asks the pairing gate about a drain-first start of component
// whose row runs the revision of hash.
func askPairing(t *testing.T, isvc *v1beta1.InferenceService, objs []client.Object, component v1beta1.ComponentType, hash string) (bool, string) {
	t.Helper()
	gate := pairingGate(t, isvc, component, objs...)
	return gate.CheckPairing("llama-"+string(component)+"-"+hash, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
}

// askStack asks the whole gate stack about the same start.
func askStack(t *testing.T, isvc *v1beta1.InferenceService, objs []client.Object, component v1beta1.ComponentType, hash string) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluateUpdateGate(context.Background(), c, isvc, component, "llama-"+string(component)+"-"+hash, forwardTarget(isvc, component), nil, GroupDefaults{},
		workloadtypes.UpdateStrategyRecreatePod, 0, 0)
}

// deadEndPicture is the fleet once one decoder has moved on to pair-v3:
// engines {v1:1, v2:1}, decoders {v1:4, v2:1, v3:1}. The decoder sits at
// its floor of 5 (the v3 decoder has no partner), and every step of either
// side takes one more decoder out of pairing while a replacement starts.
func deadEndPicture() []client.Object {
	return append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "v2"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1, "v1", "v1", "v1", "v1", "v2", "target"),
	)
}

// Every start of both sides is held by the pairable floor alone, so the
// gate admits exactly one: the v2 engine's move to pair-v3, whose
// replacement gives the v3 decoder its partner and costs the decoder one
// pairable Instance while it starts. The v1 engine (the only partner of
// four decoders) and both decoder steps stay held with the floor's own
// words, and the whole stack lets the admitted step through.
func TestCheckPairing_FloorDeadEndAdmitsTheStepThatRestoresAPartner(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v3")
	objs := deadEndPicture()

	ok, reason := askPairing(t, isvc, objs, v1beta1.EngineComponent, "v2")
	if !ok {
		t.Fatalf("the v2 engine's move to pair-v3 is the one step that keeps the transition moving; held: %s", reason)
	}
	for _, want := range []string{"every step", `engine of cohort "pair-v2"`, `decoder of cohort "pair-v3"`, "partner"} {
		if !strings.Contains(reason, want) {
			t.Errorf("the admitted step must say why it was let through (want %q): %s", want, reason)
		}
	}
	held := []struct {
		component v1beta1.ComponentType
		hash      string
		shortfall string
	}{
		{v1beta1.EngineComponent, "v1", "decoder with 1 pairable"},
		{v1beta1.DecoderComponent, "v1", "decoder with 4 pairable"},
		{v1beta1.DecoderComponent, "v2", "decoder with 4 pairable"},
	}
	for _, tc := range held {
		ok, reason := askPairing(t, isvc, objs, tc.component, tc.hash)
		if ok {
			t.Fatalf("%s from %s: must stay held by the floor, got allowed (%s)", tc.component, tc.hash, reason)
		}
		if !strings.Contains(reason, "below its floor of 5") || !strings.Contains(reason, tc.shortfall) {
			t.Errorf("%s from %s: the hold must name the decoder's shortfall against its floor: %s", tc.component, tc.hash, reason)
		}
	}

	allowed, gate, reason := askStack(t, isvc, objs, v1beta1.EngineComponent, "v2")
	if !allowed {
		t.Fatalf("the admitted step must pass the whole stack, held by %s: %s", gate, reason)
	}
	allowed, gate, _ = askStack(t, isvc, objs, v1beta1.DecoderComponent, "v2")
	if allowed || gate != v1beta1.RolloutHoldGatePairing {
		t.Fatalf("the v2 decoder's step = (%v, %q), want the pairing hold", allowed, gate)
	}
}

// With a third engine on pair-v2 the v2 engine's move leaves the v2
// decoder a partner, so the ordinary simulation admits it and nothing is a
// dead end: the floors keep holding the v1 engine and both decoder steps
// exactly as they do with no escape in play (the v2 decoder's move would
// leave both v2 engines without a partner, 1 of 3 under the engine's floor
// of 2).
func TestCheckPairing_FloorHoldsWhileAnotherStepIsFree(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v3")
	objs := append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 3, 1, "v1", "v2", "v2"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1, "v1", "v1", "v1", "v1", "v2", "target"),
	)
	ok, reason := askPairing(t, isvc, objs, v1beta1.EngineComponent, "v2")
	if !ok {
		t.Fatalf("one of two v2 engines may move while the other keeps the v2 decoder paired: %s", reason)
	}
	if strings.Contains(reason, "every step") {
		t.Errorf("an ordinary admission must not read as the dead-end escape: %s", reason)
	}
	for _, tc := range []struct {
		component v1beta1.ComponentType
		hash      string
		shortfall string
	}{
		{v1beta1.EngineComponent, "v1", "decoder with 1 pairable"},
		{v1beta1.DecoderComponent, "v1", "decoder with 4 pairable"},
		{v1beta1.DecoderComponent, "v2", "engine with 1 pairable"},
	} {
		ok, reason := askPairing(t, isvc, objs, tc.component, tc.hash)
		if ok {
			t.Fatalf("%s from %s: the floor holds this step while the v2 engine's move is free, got allowed (%s)", tc.component, tc.hash, reason)
		}
		if !strings.Contains(reason, "below its floor of") || !strings.Contains(reason, tc.shortfall) {
			t.Errorf("%s from %s: the hold must be the floor's: %s", tc.component, tc.hash, reason)
		}
	}
}

// The one-by-one mutual wall and the last hop answer as before once the
// replicas carry desired counts and budgets: a 1x1 service's first mover
// is admitted through the wall, the lone decoder's hop is admitted through
// the last-hop escape once an engine serves the target, and the last old
// engine beside it stays held until the decoder flips.
func TestCheckPairing_EscapesKeepTheirAnswersBesideTheFloor(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	wall := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 1, 1, "v1"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 1, 1, "v1"),
	)
	for _, comp := range pairingComponents {
		ok, reason := askPairing(t, isvc, wall, comp, "v1")
		if !ok || !strings.Contains(reason, "deadlocking") {
			t.Fatalf("%s: the 1x1 wall must admit the first mover: ok=%v %s", comp, ok, reason)
		}
	}

	lastHop := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "target"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 1, 1, "v1"),
	)
	ok, reason := askPairing(t, isvc, lastHop, v1beta1.DecoderComponent, "v1")
	if !ok || !strings.Contains(reason, "last serving instance") {
		t.Fatalf("the lone decoder's hop must go through the last-hop escape: ok=%v %s", ok, reason)
	}
	ok, reason = askPairing(t, isvc, lastHop, v1beta1.EngineComponent, "v1")
	if ok || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Fatalf("the last old engine must wait for the decoder to flip: ok=%v %s", ok, reason)
	}
}

// The picture at the second protocol change, with the first pair-v2 pod of
// each side just serving: engines {v1:1, v2:1}, decoders {v1:5, v2:1}. A v1
// decoder moving to pair-v3 would keep the decoder at its floor, but would
// put a pair-v3 decoder beside engines that cannot answer: either engine's
// move to pair-v3 would take the decoder below 5. That step waits; the v2
// engine's move (the v1 decoders keep their partner) and the v2 decoder's
// move (its replacement waits on the same engine, costing nothing) go.
// Once an engine serves pair-v3 the v1 decoder moves, and a decoder with a
// budget of two never waited.
func TestCheckPairing_FirstMoverWaitsUntilThePeerCanAnswer(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v3")
	atTheChange := append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "v2"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1, "v1", "v1", "v1", "v1", "v1", "v2"),
	)
	ok, reason := askPairing(t, isvc, atTheChange, v1beta1.DecoderComponent, "v1")
	if ok {
		t.Fatalf("a v1 decoder moving first would strand the transition; it must wait for an engine on pair-v3")
	}
	for _, want := range []string{
		`"pair-v3" needs a partner for the decoder server moving from "pair-v1"`,
		"fewer than 5 decoder servers with partners",
		`Wait for the engine side to serve "pair-v3" or restore enough compatible servers for both updates`,
	} {
		if !strings.Contains(reason, want) {
			t.Errorf("the hold must say what the step would strand and what lifts it (want %q): %s", want, reason)
		}
	}
	if ok, reason := askPairing(t, isvc, atTheChange, v1beta1.DecoderComponent, "v2"); !ok {
		t.Fatalf("the v2 decoder's move costs the decoder nothing it does not already lack: %s", reason)
	}
	if ok, reason := askPairing(t, isvc, atTheChange, v1beta1.EngineComponent, "v2"); !ok {
		t.Fatalf("the v2 engine's move keeps five v1 decoders paired and must go: %s", reason)
	}
	ok, reason = askPairing(t, isvc, atTheChange, v1beta1.EngineComponent, "v1")
	if ok || !strings.Contains(reason, "decoder with 1 pairable") {
		t.Fatalf("the v1 engine is the only partner of five decoders and stays held: ok=%v %s", ok, reason)
	}

	// The engine's replacement serves pair-v3: the v2 decoder, without a
	// partner since its engine left, moves at no cost; a v1 decoder waits
	// for it on the floor alone, and moves once it has served.
	engineServesTarget := append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "target"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1, "v1", "v1", "v1", "v1", "v1", "v2"),
	)
	if ok, reason := askPairing(t, isvc, engineServesTarget, v1beta1.DecoderComponent, "v2"); !ok {
		t.Fatalf("the unpartnered v2 decoder's move to pair-v3 must go: %s", reason)
	}
	ok, reason = askPairing(t, isvc, engineServesTarget, v1beta1.DecoderComponent, "v1")
	if ok || !strings.Contains(reason, "decoder with 4 pairable") || strings.Contains(reason, "needs a partner for") {
		t.Fatalf("a v1 decoder waits on the floor alone while the v2 decoder is out of pairing: ok=%v %s", ok, reason)
	}
	bothServeTarget := append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "target"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 1, "v1", "v1", "v1", "v1", "v1", "target"),
	)
	if ok, reason := askPairing(t, isvc, bothServeTarget, v1beta1.DecoderComponent, "v1"); !ok {
		t.Fatalf("with pair-v3 served on both sides the v1 decoders roll on: %s", reason)
	}

	twoOut := append(threeCohortCRs("pair-v3"),
		rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v1", "v2"),
		rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 6, 2, "v1", "v1", "v1", "v1", "v1", "v2"),
	)
	if ok, reason := askPairing(t, isvc, twoOut, v1beta1.DecoderComponent, "v1"); !ok {
		t.Fatalf("a decoder allowed two out of pairing leaves room for the engine's answer and must go: %s", reason)
	}
}

// The batch step and the pairable floor can hold each other. With engines
// {v1:1, v2:1} and decoders {v1:4, v2:2} (both sides on RecreatePod one at
// a time, the first batch of each served) the decoder's third drain would
// open batch 3 while the engine's batch 2 has not served, and the engine's
// second drain is held by the floor until five decoders run pair-v2. The
// batch step therefore does not wait on a peer the pairing gate holds
// still: the decoder goes, the engine stays held. The same picture turned
// around, 6 engines beside 2 decoders, frees the engine. A peer with an
// attempt open is moving, so the batch wait stands.
func TestEvaluateUpdateGate_BatchStepYieldsToAPeerThePairFloorHoldsStill(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate := v1beta1.UpdateStrategyRecreatePod

	twoBySix := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(eng, recreate, 2, 1, "target", "v1"),
		rolledPairingIR(dec, recreate, 6, 1, "target", "target", "v1", "v1", "v1", "v1"),
	)
	allowed, gate, reason := askStack(t, isvc, twoBySix, dec, "v1")
	if !allowed {
		t.Fatalf("the decoder is the only side that can move and must go, held by %s: %s", gate, reason)
	}
	allowed, gate, reason = askStack(t, isvc, twoBySix, eng, "v1")
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "decoder with 2 pairable") {
		t.Fatalf("the last v1 engine = (%v, %q, %q), want the floor's pairing hold", allowed, gate, reason)
	}

	sixByTwo := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(eng, recreate, 6, 1, "target", "target", "v1", "v1", "v1", "v1"),
		rolledPairingIR(dec, recreate, 2, 1, "target", "v1"),
	)
	allowed, gate, reason = askStack(t, isvc, sixByTwo, eng, "v1")
	if !allowed {
		t.Fatalf("the engine is the only side that can move and must go, held by %s: %s", gate, reason)
	}
	allowed, gate, reason = askStack(t, isvc, sixByTwo, dec, "v1")
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "engine with 2 pairable") {
		t.Fatalf("the last v1 decoder = (%v, %q, %q), want the floor's pairing hold", allowed, gate, reason)
	}

	// The engine's second drain is open and its pod not yet serving: the
	// decoder's third drain waits for that batch as the batch step says.
	engines := rolledPairingIR(eng, recreate, 2, 1, "target", "v1")
	engines.Status.InstanceStatuses[1] = v1beta1.OMENativeInstanceStatus{
		Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: "llama-engine-v1", TargetRevision: "llama-engine-target",
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: "llama-engine-target"},
	}
	engines.Status.ServingReplicas, engines.Status.ReadyReplicas = 1, 1
	peerMoving := append(threeCohortCRs("pair-v2"), engines,
		rolledPairingIR(dec, recreate, 6, 1, "target", "target", "v1", "v1", "v1", "v1"))
	allowed, gate, reason = askStack(t, isvc, peerMoving, dec, "v1")
	if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "decoder batch 3 waits for engine batch 2 to serve (1 of 2 serving)" {
		t.Fatalf("with the engine's drain open the batch wait stands = (%v, %q, %q)", allowed, gate, reason)
	}
}

// The waiver reaches only the pairing peer. A router that rolls drain-first
// is batched beside the engine and the decoder, and the pairing gate never
// holds it still: with the last old engine held by the floor, the decoder's
// third drain waits on the routers' batch while it has not served and goes
// once it has, whichever order the group lists its members in.
func TestEvaluateUpdateGate_BatchStepWaivesOnlyThePairingPeer(t *testing.T) {
	t.Parallel()
	eng, dec, rtr := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	recreate := v1beta1.UpdateStrategyRecreatePod
	for _, order := range [][]v1beta1.ComponentType{{eng, dec, rtr}, {rtr, eng, dec}} {
		isvc := pairingISVC("pair-v2")
		isvc.Spec.Rollout.Groups[0].Components = order
		isvc = pinActiveRun(isvc)
		picture := func(routers ...string) []client.Object {
			return append(threeCohortCRs("pair-v2"),
				rolledPairingIR(eng, recreate, 2, 1, "target", "v1"),
				rolledPairingIR(dec, recreate, 6, 1, "target", "target", "v1", "v1", "v1", "v1"),
				rolledPairingIR(rtr, recreate, 2, 1, routers...),
			)
		}
		allowed, gate, reason := askStack(t, isvc, picture("v1", "v1"), dec, "v1")
		if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "decoder batch 3 waits for router batch 2 to serve (0 of 2 serving)" {
			t.Fatalf("%v: the decoder waits on the routers' batch beside the held engine = (%v, %q, %q)", order, allowed, gate, reason)
		}
		if allowed, gate, reason := askStack(t, isvc, picture("target", "target"), dec, "v1"); !allowed {
			t.Fatalf("%v: with the routers' batch served the decoder goes past the held engine, held by %s: %s", order, gate, reason)
		}
	}
}

// walkRow is one Instance of a walked roll: the cohort hash it runs and,
// while its replacement starts, the ticks left until that replacement
// serves (zero when the row serves).
type walkRow struct {
	hash    string
	pending int
}

// walkReplica publishes the rows as the replica would: a serving row
// settled on its revision, a pending one in a drain-first attempt toward
// the target with no serving pod.
func walkReplica(component v1beta1.ComponentType, replicas, maxUnavailable int, rows []walkRow) *v1beta1.InferenceReplica {
	ir := rolledPairingIR(component, v1beta1.UpdateStrategyRecreatePod, replicas, maxUnavailable)
	target := "llama-" + string(component) + "-target"
	serving := int32(0)
	for i, r := range rows {
		row := v1beta1.OMENativeInstanceStatus{Index: int32(i), Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "llama-" + string(component) + "-" + r.hash, PodCount: 1, ServingPodCount: 1}
		if r.pending > 0 {
			row.Phase, row.ServingPodCount, row.TargetRevision = v1beta1.OMENativeInstanceUpdating, 0, target
			row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: target}
		} else {
			serving++
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, row)
	}
	ir.Status.ServingReplicas, ir.Status.ReadyReplicas = serving, serving
	return ir
}

// pairableServingRows counts the serving rows of one side whose cohort
// some serving row of the other side shares, the way the floor reads it.
func pairableServingRows(side, other []walkRow) int {
	n := 0
	for _, r := range side {
		if r.pending > 0 {
			continue
		}
		for _, o := range other {
			if o.pending == 0 && o.hash == r.hash {
				n++
				break
			}
		}
	}
	return n
}

// walkRoll drives both sides through the gate stack one tick at a time:
// each tick serves the replacements that are due, then asks the stack
// about every serving row of each side still off the target, in the given
// side order, and starts the first one admitted per side (one at a time,
// the budget). It fails when a tick admits nothing while rows remain, or
// when a side's pairable serving rows fall under its floor.
func walkRoll(t *testing.T, isvc *v1beta1.InferenceService, crs []client.Object, shape map[v1beta1.ComponentType][2]int, rows map[v1beta1.ComponentType][]walkRow, delay map[v1beta1.ComponentType]int, order []v1beta1.ComponentType, floors map[v1beta1.ComponentType]int) {
	t.Helper()
	done := func() bool {
		for _, side := range pairingComponents {
			for _, r := range rows[side] {
				if r.hash != "target" || r.pending > 0 {
					return false
				}
			}
		}
		return true
	}
	for tick := 0; tick < 60 && !done(); tick++ {
		for _, side := range pairingComponents {
			for i := range rows[side] {
				if rows[side][i].pending > 0 {
					if rows[side][i].pending--; rows[side][i].pending == 0 {
						rows[side][i].hash = "target"
					}
				}
			}
		}
		for _, side := range pairingComponents {
			if n := pairableServingRows(rows[side], rows[pairingPeer(side)]); n < floors[side] {
				t.Fatalf("tick %d: the %s has %d pairable serving Instances, under its floor of %d: %v", tick, side, n, floors[side], rows)
			}
		}
		moved := false
		for _, side := range order {
			objs := append(append([]client.Object{}, crs...),
				walkReplica(v1beta1.EngineComponent, shape[v1beta1.EngineComponent][0], shape[v1beta1.EngineComponent][1], rows[v1beta1.EngineComponent]),
				walkReplica(v1beta1.DecoderComponent, shape[v1beta1.DecoderComponent][0], shape[v1beta1.DecoderComponent][1], rows[v1beta1.DecoderComponent]))
			for i, r := range rows[side] {
				if r.hash == "target" || r.pending > 0 {
					continue
				}
				if allowed, _, _ := askStack(t, isvc, objs, side, r.hash); allowed {
					rows[side][i].pending = delay[side]
					moved = true
					break
				}
			}
		}
		pending := false
		for _, side := range pairingComponents {
			for _, r := range rows[side] {
				pending = pending || r.pending > 0
			}
		}
		if !moved && !pending && !done() {
			t.Fatalf("tick %d: nothing moves and nothing is in flight: %v", tick, rows)
		}
	}
	if !done() {
		t.Fatalf("the roll did not converge: %v", rows)
	}
}

// The whole roll, through the whole stack, from the second protocol change
// to the end, and the plain one-change roll of both shapes: every tick
// admits a step or waits on a replacement in flight, and the side with a
// floor of 5 keeps 5 pairable serving Instances at every tick, whichever
// side's replacements are slow and whichever side the controller asks
// first.
func TestEvaluateUpdateGate_ProtocolChangeKeepsOneMoverAndTheFloor(t *testing.T) {
	t.Parallel()
	two, six := [2]int{2, 1}, [2]int{6, 1}
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	pictures := []struct {
		name     string
		protocol string
		shape    map[v1beta1.ComponentType][2]int
		rows     map[v1beta1.ComponentType][]string
		floors   map[v1beta1.ComponentType]int
	}{
		{
			name: "2 engines beside 6 decoders at the second change", protocol: "pair-v3",
			shape:  map[v1beta1.ComponentType][2]int{eng: two, dec: six},
			rows:   map[v1beta1.ComponentType][]string{eng: {"v1", "v2"}, dec: {"v1", "v1", "v1", "v1", "v1", "v2"}},
			floors: map[v1beta1.ComponentType]int{eng: 1, dec: 5},
		},
		{
			name: "2 engines beside 6 decoders, one change", protocol: "pair-v2",
			shape:  map[v1beta1.ComponentType][2]int{eng: two, dec: six},
			rows:   map[v1beta1.ComponentType][]string{eng: {"v1", "v1"}, dec: {"v1", "v1", "v1", "v1", "v1", "v1"}},
			floors: map[v1beta1.ComponentType]int{eng: 1, dec: 5},
		},
		{
			name: "6 engines beside 2 decoders, one change", protocol: "pair-v2",
			shape:  map[v1beta1.ComponentType][2]int{eng: six, dec: two},
			rows:   map[v1beta1.ComponentType][]string{eng: {"v1", "v1", "v1", "v1", "v1", "v1"}, dec: {"v1", "v1"}},
			floors: map[v1beta1.ComponentType]int{eng: 5, dec: 1},
		},
	}
	orders := [][]v1beta1.ComponentType{{eng, dec}, {dec, eng}}
	delays := []map[v1beta1.ComponentType]int{{eng: 1, dec: 1}, {eng: 3, dec: 1}, {eng: 1, dec: 3}, {eng: 3, dec: 3}}
	for _, pic := range pictures {
		for _, order := range orders {
			for _, delay := range delays {
				t.Run(fmt.Sprintf("%s/%s first/engine %d decoder %d", pic.name, order[0], delay[eng], delay[dec]), func(t *testing.T) {
					rows := map[v1beta1.ComponentType][]walkRow{}
					for side, hashes := range pic.rows {
						for _, h := range hashes {
							rows[side] = append(rows[side], walkRow{hash: h})
						}
					}
					walkRoll(t, pairingISVC(pic.protocol), threeCohortCRs(pic.protocol), pic.shape, rows, delay, order, pic.floors)
				})
			}
		}
	}
}

// keptSurgePicture is a fleet in which a surge the drain-time gate keeps
// and the pairable minimum hold each other. Two engines surge one at a time
// with none allowed out of pairing, so the engine's minimum is 2 of 2. The
// decoders step with no surge. The engine Instance at index surging has a
// replacement that serves the target cohort beside its old pod, and no
// decoder serves that cohort.
type keptSurgePicture struct {
	name     string
	protocol string
	// engines and decoders are the revisions the Instances run, by index.
	engines, decoders []string
	surging           int
	// decoderStrategy is how a decoder steps, as its replica declares it
	// and as its start is asked of the gate.
	decoderStrategy v1beta1.UpdateStrategyType
	decoderStart    workloadtypes.UpdateStrategyType
}

// objects are the revisions of the picture, the two replicas with their
// rows, and the routable pods the drain-time gate reads.
func (p keptSurgePicture) objects() []client.Object {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	objs := threeCohortCRs(p.protocol)
	rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(p.engines))
	for i, hash := range p.engines {
		objs = append(objs, drainPod("llama", eng, fmt.Sprintf("llama-engine-%d-default-0", i), "default", "pair-"+hash, true))
		if i != p.surging {
			rows = append(rows, settledRow("llama", eng, i, hash))
			continue
		}
		rows = append(rows, surgingRow("llama", eng, i, hash, "target", workloadtypes.UpdateStepSurge, 2))
		objs = append(objs, drainPod("llama", eng, fmt.Sprintf("llama-engine-%d-default-1", i), "default", p.protocol, true))
	}
	engines := sizedPairingIR("prod", "llama", eng, rows, v1beta1.UpdateStrategySurgeThenDrain, len(p.engines), 0)
	engines.Status.UpdateRevision = "llama-engine-target"
	engines.Status.Replicas = int32(len(p.engines))
	engines.Status.ServingReplicas = int32(len(p.engines))
	engines.Status.ReadyReplicas = int32(len(p.engines))
	objs = append(objs, engines, rolledPairingIR(dec, p.decoderStrategy, len(p.decoders), 1, p.decoders...))
	for i, hash := range p.decoders {
		objs = append(objs, drainPod("llama", dec, fmt.Sprintf("llama-decoder-%d-default-0", i), "default", "pair-"+hash, true))
	}
	return objs
}

// A surge the drain-time gate keeps and the pairable minimum hold each
// other, and the cheapest-step rule does not see it. The engine's
// replacement serves the target cohort with no partner, so the drain-time
// gate keeps its old pod in rotation, and that kept surge is an open
// attempt. Every decoder step would take the only partner of one engine
// and is held on the engine's minimum of 2. The cheapest-step rule asks
// for a picture with no attempt open, so it admits nothing. The one start
// the gate admits is the engine's next surge, and the engine's surge
// budget of one is spent on the kept surge. Nothing moves again. The
// answers below are the ones the gates give in this state.
func TestCheckPairing_AKeptSurgeAndThePairableMinimumHoldEachOther(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, pic := range []keptSurgePicture{
		{
			name: "one change, 2 engines beside 1 decoder patched in place", protocol: "pair-v2",
			engines: []string{"v1", "v1"}, surging: 0, decoders: []string{"v1"},
			decoderStrategy: v1beta1.UpdateStrategyInPlaceIfPossible, decoderStart: workloadtypes.UpdateStrategyInPlaceIfPossible,
		},
		{
			name: "a third protocol, 2 engines beside 2 decoders rebuilt", protocol: "pair-v3",
			engines: []string{"v2", "v1"}, surging: 1, decoders: []string{"v2", "v1"},
			decoderStrategy: v1beta1.UpdateStrategyRecreatePod, decoderStart: workloadtypes.UpdateStrategyRecreatePod,
		},
	} {
		t.Run(pic.name, func(t *testing.T) {
			isvc := pairingISVC(pic.protocol)
			objs := pic.objects()

			old := fmt.Sprintf("llama-engine-%d-default-0", pic.surging)
			allowed, gate, reason := drainGate(t, isvc, eng, []string{old}, objs...)
			t.Logf("the drain of %s: allowed=%v gate=%q %s", old, allowed, gate, reason)
			if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "the replacement engine cannot pair") {
				t.Errorf("the drain-time gate keeps the old engine pod while no decoder serves %s: allowed=%v gate=%q %s", pic.protocol, allowed, gate, reason)
			}
			c := fakeclient.New(t, fakeclient.WithObjects(objs...))
			for _, hash := range pic.decoders {
				allowed, gate, reason := EvaluateUpdateGate(context.Background(), c, isvc, dec, "llama-decoder-"+hash, forwardTarget(isvc, dec), nil, GroupDefaults{}, pic.decoderStart, 0, 0)
				t.Logf("the decoder on %s: allowed=%v gate=%q %s", hash, allowed, gate, reason)
				if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "engine with 1 pairable") || !strings.Contains(reason, "(desired 2 minus maxUnavailable 0)") {
					t.Errorf("the decoder on %s is held on the engine's pairable minimum: allowed=%v gate=%q %s", hash, allowed, gate, reason)
				}
			}
			next := pic.engines[1-pic.surging]
			ok, reason := pairingGate(t, isvc, eng, objs...).CheckPairing("llama-engine-"+next, workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
			t.Logf("the engine's next surge from %s: allowed=%v %s", next, ok, reason)
			if !ok {
				t.Errorf("the engine's next surge keeps its old pod in rotation and is the one start the gate admits: %s", reason)
			}
		})
	}
}

// Protocol changes require compatible partners across group sizes and rollout strategies.

// pairingModelConfig is one configuration of the pair at a reference
// shape, both sides at 10 percent, with the world's moves tried at every
// moment, the shares read, the pairable capacity read, and the further
// push offered once: the protocol change at the push unless the push is a
// plain one the further push changes.
func pairingModelConfig(family string, shape [2]int32, es, ds v1beta1.UpdateStrategyType, setting batchModelSetting, gang int32, repush huntRepush) huntConfig {
	cfg := batchModelConfig(family, shape, es, ds, setting, gang, repush != repushLate)
	cfg.repush, cfg.pairingReadings = repush, true
	cfg.name = family + ": " + cfg.String() + " " + setting.name
	return cfg
}

// pairingModelCanaryConfig rolls the pair as a canary unit through the
// given steps with the protocol change at the push; a canary unit is not
// offered a further push.
func pairingModelCanaryConfig(shape [2]int32, es, ds v1beta1.UpdateStrategyType, steps []string, gang int32) huntConfig {
	cfg := batchModelCanaryConfig(shape, es, ds, steps, gang, true)
	cfg.pairingReadings = true
	return cfg
}

// withRouter adds a router of two Instances rolling by the given strategy
// to the group.
func withRouterMember(cfg huntConfig, strategy v1beta1.UpdateStrategyType) huntConfig {
	family, _, _ := strings.Cut(cfg.name, ": ")
	cfg.members = append(cfg.members, huntMember{comp: v1beta1.RouterComponent, desired: 2, strategy: strategy, budget: "10%"})
	cfg.name = family + ": " + cfg.String() + " router"
	return cfg
}

// withFollower starts the roll under a proportional scaling policy sizing
// the follower from the other side, with one edit of the policy among the
// moves.
func withFollower(cfg huntConfig, follower v1beta1.ComponentType) huntConfig {
	cfg.follower, cfg.policyEdits = follower, 1
	cfg.name += fmt.Sprintf(" follower=%s policyEdits=1", follower)
	return cfg
}

// withEdits adds one edit of the rollout block among the moves: the rule
// added, moved or removed, the group's budget lowered, the group removed,
// the router added or the decoder removed.
func withEdits(cfg huntConfig) huntConfig {
	cfg.edits = 1
	cfg.name += " edits=1"
	return cfg
}

// pairingPick is one configuration of the model before it is built: the
// shape, the two strategies, the setting, the gang size, the further push,
// and the extras beside the pair (a router, a scaling policy with one
// edit, one edit of the rollout block, a surging side held to the given
// maxUnavailable).
type pairingPick struct {
	family      string
	shape       [2]int32
	es, ds      v1beta1.UpdateStrategyType
	setting     batchModelSetting
	gang        int32
	repush      huntRepush
	router      v1beta1.UpdateStrategyType
	follower    v1beta1.ComponentType
	edits       bool
	minimumSide v1beta1.ComponentType
	minimumAt   string
}

// pairingModelSettings are the settings explored: none; the chart's
// (keepRatio at 5, the decoder first); keepRatio alone; the decoder
// first alone; the ratio rule at the wide tolerance; the ratio rule
// beside the chart's setting.
func pairingModelSettings() (off, chart, keep, first, ratio, ratioChart batchModelSetting) {
	settings := batchModelSettings()
	return settings[0], settings[2], settings[3], settings[4], settings[1], settings[5]
}

// pairingModelBoundedPicks are the configurations CI explores: the
// smallest reference shape under both drain-first and both surging at
// two settings, 20:10 and 12:4 under one setting each and 30:10 once,
// with the second change offered at each seed moment, in the walk and in
// the random runs; the mixed and in-place
// pairs, the change back, the change on a plain roll, gangs of two to
// eight, a router, a scaling policy, a rollout-block edit, the ratio rule,
// and a side with none or one Instance allowed out of pairing. The 15:15
// shape is covered by the change back, the late change, a gang and a
// minimum pick; full mode samples every shape under every setting. The
// small picks are 2 beside 1, 1 beside 2 and 2 beside 2, a surging side
// with none allowed out of pairing beside a patched or rebuilt one: the
// shapes on which the pairing gates hold each other after one move.
func pairingModelBoundedPicks() []pairingPick {
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	off, chart, keep, first, ratio, ratioChart := pairingModelSettings()
	type pick = pairingPick
	var picks []pick
	for _, pair := range [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}} {
		for _, setting := range []batchModelSetting{off, chart} {
			picks = append(picks, pick{family: "second-change", shape: [2]int32{12, 8}, es: pair[0], ds: pair[1], setting: setting, repush: repushSecondChange})
		}
	}
	for _, shape := range [][2]int32{{20, 10}, {12, 4}} {
		picks = append(picks,
			pick{family: "second-change", shape: shape, es: recreate, ds: recreate, setting: off, repush: repushSecondChange},
			pick{family: "second-change", shape: shape, es: surge, ds: surge, setting: chart, repush: repushSecondChange})
	}
	picks = append(picks, pick{family: "second-change", shape: [2]int32{30, 10}, es: recreate, ds: recreate, setting: off, repush: repushSecondChange})
	picks = append(picks,
		pick{family: "second-change", shape: [2]int32{12, 8}, es: recreate, ds: surge, setting: chart, repush: repushSecondChange},
		pick{family: "second-change", shape: [2]int32{16, 8}, es: surge, ds: recreate, setting: off, repush: repushSecondChange},
		pick{family: "second-change", shape: [2]int32{24, 8}, es: recreate, ds: surge, setting: keep, repush: repushSecondChange},
		pick{family: "second-change", shape: [2]int32{12, 4}, es: surge, ds: recreate, setting: first, repush: repushSecondChange},
		pick{family: "back", shape: [2]int32{12, 8}, es: surge, ds: surge, setting: chart, repush: repushBack},
		pick{family: "back", shape: [2]int32{16, 8}, es: recreate, ds: recreate, setting: off, repush: repushBack},
		pick{family: "back", shape: [2]int32{15, 15}, es: recreate, ds: surge, setting: chart, repush: repushBack},
		pick{family: "late-change", shape: [2]int32{12, 8}, es: recreate, ds: recreate, setting: chart, repush: repushLate},
		pick{family: "late-change", shape: [2]int32{24, 8}, es: surge, ds: surge, setting: off, repush: repushLate},
		pick{family: "late-change", shape: [2]int32{15, 15}, es: recreate, ds: surge, setting: chart, repush: repushLate},
		pick{family: "late-change", shape: [2]int32{20, 10}, es: surge, ds: surge, setting: first, repush: repushLate},
		pick{family: "in-place", shape: [2]int32{12, 4}, es: inPlace, ds: surge, setting: chart, repush: repushSecondChange},
		pick{family: "in-place", shape: [2]int32{12, 8}, es: surge, ds: inPlace, setting: off, repush: repushSecondChange},
		pick{family: "in-place", shape: [2]int32{12, 8}, es: inPlace, ds: inPlace, setting: keep, repush: repushLate},
		pick{family: "gangs", shape: [2]int32{12, 8}, es: surge, ds: surge, setting: chart, gang: 2, repush: repushSecondChange},
		pick{family: "gangs", shape: [2]int32{12, 4}, es: recreate, ds: recreate, setting: off, gang: 4, repush: repushSecondChange},
		pick{family: "gangs", shape: [2]int32{15, 15}, es: surge, ds: recreate, setting: chart, gang: 8, repush: repushLate},
		pick{family: "router", shape: [2]int32{12, 8}, es: surge, ds: surge, setting: chart, repush: repushSecondChange, router: surge},
		pick{family: "router", shape: [2]int32{16, 8}, es: recreate, ds: recreate, setting: off, repush: repushLate, router: recreate},
		pick{family: "policy", shape: [2]int32{24, 8}, es: recreate, ds: recreate, setting: chart, repush: repushSecondChange, follower: dec},
		pick{family: "policy", shape: [2]int32{12, 8}, es: surge, ds: surge, setting: ratio, repush: repushLate, follower: dec},
		pick{family: "edits", shape: [2]int32{12, 8}, es: surge, ds: surge, setting: chart, repush: repushSecondChange, edits: true},
		pick{family: "edits", shape: [2]int32{16, 8}, es: recreate, ds: recreate, setting: off, repush: repushBack, edits: true},
		pick{family: "ratio", shape: [2]int32{16, 8}, es: surge, ds: surge, setting: ratio, repush: repushSecondChange},
		pick{family: "ratio", shape: [2]int32{12, 8}, es: recreate, ds: recreate, setting: ratioChart, repush: repushLate},
		pick{family: "minimum", shape: [2]int32{12, 8}, es: recreate, ds: surge, setting: chart, repush: repushSecondChange, minimumSide: dec, minimumAt: "0"},
		pick{family: "minimum", shape: [2]int32{15, 15}, es: surge, ds: recreate, setting: first, repush: repushLate, minimumSide: eng, minimumAt: "1"},
		pick{family: "minimum", shape: [2]int32{12, 4}, es: surge, ds: surge, setting: off, repush: repushSecondChange, minimumSide: dec, minimumAt: "0"},
		pick{family: "small", shape: [2]int32{2, 1}, es: surge, ds: inPlace, setting: off, repush: repushSecondChange, minimumSide: eng, minimumAt: "0"},
		pick{family: "small", shape: [2]int32{1, 2}, es: inPlace, ds: surge, setting: keep, repush: repushSecondChange, minimumSide: dec, minimumAt: "0"},
		pick{family: "small", shape: [2]int32{2, 2}, es: surge, ds: recreate, setting: chart, repush: repushSecondChange, minimumSide: eng, minimumAt: "0"},
	)
	return picks
}

// pairingModelConfigs lists the configurations: the bounded picks, in
// full mode the seeded sample over the product of the shapes, pairs,
// settings and pushes too, and the pair as a canary unit with the
// protocol change at the push, at two shapes bounded and every shape and
// step list in full mode.
func pairingModelConfigs(full bool) []huntConfig {
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	picks := pairingModelBoundedPicks()
	if full {
		picks = append(picks, pairingModelFullPicks()...)
	}
	var out []huntConfig
	for _, p := range picks {
		cfg := pairingModelConfig(p.family, p.shape, p.es, p.ds, p.setting, p.gang, p.repush)
		if p.router != "" {
			cfg = withRouterMember(cfg, p.router)
		}
		if p.follower != "" {
			cfg = withFollower(cfg, p.follower)
		}
		if p.edits {
			cfg = withEdits(cfg)
		}
		if p.minimumSide != "" {
			cfg = outOfPairingOf(cfg, p.minimumSide, p.minimumAt)
			cfg.name = p.family + ": " + cfg.name + " " + p.setting.name
		}
		out = append(out, cfg)
	}
	canaryShapes := [][2]int32{{12, 8}, {20, 10}}
	stepLists := [][]string{{"25%", "100%"}}
	if full {
		canaryShapes = batchModelShapes
		stepLists = append(stepLists, []string{"10%", "50%", "100%"})
	}
	for _, shape := range canaryShapes {
		for _, pair := range [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}} {
			for _, steps := range stepLists {
				out = append(out, pairingModelCanaryConfig(shape, pair[0], pair[1], steps, 0))
			}
		}
	}
	return out
}

// pairingModelFullPicks is the seeded sample full mode adds: the product
// of the reference shapes, the seven strategy pairs, the six settings,
// the three pushes, gangs of one to eight pods, a router beside one in
// four, a scaling policy beside one in six, an edit beside one in six and
// a side held to none or one Instance out of pairing beside one in five.
func pairingModelFullPicks() []pairingPick {
	type pick = pairingPick
	recreate, surge, inPlace := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible
	pairs := [][2]v1beta1.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}, {inPlace, surge}, {surge, inPlace}, {inPlace, recreate}}
	settings := batchModelSettings()
	pushes := []huntRepush{repushSecondChange, repushBack, repushLate}
	rng := rand.New(rand.NewSource(20261110))
	var out []pick
	for n := 0; n < 300; n++ {
		p := pick{family: "sample", shape: batchModelShapes[rng.Intn(len(batchModelShapes))], setting: settings[rng.Intn(len(settings))], repush: pushes[rng.Intn(len(pushes))]}
		pair := pairs[rng.Intn(len(pairs))]
		p.es, p.ds = pair[0], pair[1]
		p.gang = []int32{0, 0, 0, 2, 4, 8}[rng.Intn(6)]
		if rng.Intn(4) == 0 {
			p.router = []v1beta1.UpdateStrategyType{recreate, surge}[rng.Intn(2)]
		}
		if rng.Intn(6) == 0 {
			p.follower = pairingComponents[rng.Intn(2)]
		}
		p.edits = rng.Intn(6) == 0
		if rng.Intn(5) == 0 {
			if p.es == surge {
				p.minimumSide, p.minimumAt = v1beta1.EngineComponent, []string{"0", "1"}[rng.Intn(2)]
			} else if p.ds == surge {
				p.minimumSide, p.minimumAt = v1beta1.DecoderComponent, []string{"0", "1"}[rng.Intn(2)]
			}
		}
		out = append(out, p)
	}
	return out
}

// pairingModelFailing are the classes that name a bug: the batch-step
// model's, the pairable capacity lost to a step the gates admitted on their
// ordinary rules, the last pairable pair lost, the pairing gates waiting on
// each other or on another gate, and the lockstep waiting on a peer the
// pairing gates hold still, which the lockstep waives.
var pairingModelFailing = map[string]bool{
	"no-way-out": true, "budget": true, "ratio-excess": true, "classifier": true, "batch-promise": true, "ratio-promise": true,
	"starts-before-the-named-side": true, "stranded-replacement": true,
	"waits-on-held-instances": true, "read": true, "depth": true, "sides-wait-on-each-other": true,
	"step-below-the-pairable-minimum": true, "step-left-no-pairable-pair": true,
	"drain-below-the-pairable-minimum": true, "drain-left-no-pairable-pair": true,
	"pairing-gates-wait-on-each-other": true, "ratio-rule-waits-on-the-pairing-gate": true,
}

// pairingModelKnown are the classes that record a known reading of the
// engine, each with what the operator sees and the test or decision that
// holds it. A finding of any other class fails as a reading to classify;
// the pairing-gate-waits-on-<gate> classes among them.
func pairingModelKnown() map[string]string {
	known := map[string]string{
		"cheapest-step-below-the-pairable-minimum":                                    "when the pairable minimum holds every step of both sides the start-time gate admits the one step that costs the fewest pairable Instances, by design (the start-time gate's rule for a picture in which every step of both sides is held, pairing.go)",
		"escape-step-below-the-pairable-minimum":                                      "both sides down to one serving Instance with no new-cohort capacity, or the last Instance of a side beside a peer already on the new cohort, is admitted rather than held for good, by design (mutualPairingWall, lastHopEscape)",
		"in-place-patch-below-the-pairable-minimum":                                   "an in-place patch takes its pod out of rotation and returns it on the new cohort; the gate credits the return when the other side already serves that cohort, so the patch's own unavailability is the budget's to bound, not the minimum's (CheckPairing credits an in-place start); a side scaled up reads below its minimum until its created Instances serve, and a patch beside that costs its own pod alone",
		"rebuild-with-no-gate-asked-below-the-pairable-minimum":                       "a gang short of a worker still serves through its leader, and the roll rebuilds it onto the target with no gate asked (plan_decision.go, skipsCoordinationGate), so the rebuild costs a pairable Instance the gate would have held (the batch-step model's rebuild classes)",
		"step-below-the-pairable-minimum-outside-a-transition":                        "the gates are inert while no serving Instance they count runs a protocol other than the target's; an Instance promoted onto another protocol whose pods are not yet counted is not serving to them, so a push back lands a batch of starts on the old cohort one status write early",
		"same-cohort-step-below-the-pairable-minimum":                                 "while a transition is in flight, a drain-first step of an Instance that already runs the target protocol (after a push back to a protocol the fleet still serves) is charged to no cohort, since the start-time gate simulates losses from the old cohorts only; the unavailability budget alone paces it, so it takes its side below the pairable minimum or removes the last partner of the other side's cohort, which the same step was held for before the push back (TestCheckPairing_APushBackChargesNoStepOfTheTargetCohort holds the current answer)",
		"kept-replacements-wait-on-each-other-across-the-batch-step-and-the-budget":   "with three cohorts in flight each side's kept replacement waits on the other side's: the drain gate keeps an engine's old pod for the decoder's last Instance of the first cohort, the engine's batch step waits for that surge to settle before its next batch (a member's next batch waits for its own surges), the decoder's kept replacement waits for the engine Instances that batch holds and spends the decoder's one surge slot, so the decoder's Instance of the first cohort never starts (TestPairingGates_KeptReplacementsWaitOnEachOther holds the current picture)",
		"kept-replacements-wait-on-each-other-across-the-budget-and-the-batch-step":   "the same ring with the sides swapped: the engine's kept replacement spends its one surge slot and is kept for the decoder's Instances on the middle protocol, the decoder's kept replacement holds its own next batch and is kept for the engine's Instances on the first protocol; reached on the reference 12:8 shape, both surging under the chart's setting, after a scale of each side and a partition (TestPairingGates_KeptReplacementsWaitOnEachOtherOnTheReferenceShape holds the current picture)",
		"pairing-gate-waits-on-the-batch-step":                                        "with a router in the group the ring runs through three members: the decoder's kept replacement is kept for the engine's Instances on the middle protocol, the engine's next batch waits for the router's batch, and the router's batch waits for the decoder's batch, which the kept replacement leaves unsettled, since the batch step waives a kept replacement for the pairing peer only, not for a third member (TestPairingGates_AKeptReplacementWaitsOnTheRouterThroughTheBatchStep holds the current picture)",
		"pairing-gates-wait-on-each-other-across-the-batch-step-and-the-pairing-gate": "the two pairing gates hold each other across the surge budget: the engine's replacement on the last protocol is kept because no decoder serves it (the drain gate's first rule), the kept replacement spends the engine's one surge slot and holds its next batch, and every decoder step is held on the engine's pairable minimum since a decoder scaled down by its policy to two Instances partners half the engines; the cheapest-step rule sees an engine step the budget cannot open (TestPairingGates_ThePairingGatesHoldEachOtherAcrossTheSurgeBudget holds the current picture)",
		"pairing-gates-wait-on-each-other-across-the-budget-and-the-pairing-gate":     "a surging engine with none allowed out of pairing keeps the old pod of its first surge, because no decoder serves the new protocol (the drain gate's first rule), and the kept surge spends the engine's one surge slot; every step of a decoder that is rebuilt or patched in place is held on the engine's pairable minimum; the cheapest-step rule reads the kept surge as in flight and admits nothing, so the roll stands after one protocol change at 2 engines beside 1 decoder patched in place, and after a third protocol at 2 engines beside 2 decoders rebuilt (TestPairingGates_AKeptSurgeAndThePairableMinimumStopARoll holds the current picture)",
		"pairing-gates-wait-on-each-other-across-the-pairing-gate-and-the-budget":     "the same ring with the sides swapped, a surging decoder with none allowed out of pairing beside an engine that is rebuilt or patched in place (the test of the class above holds the current picture on the other side)",
		"kept-replacements-wait-on-each-other-across-the-budget-and-no-hold":          "both sides surge with none allowed out of pairing, 2 engines beside 1 decoder, and a third protocol lands while the first change is half done: the decoder keeps both its pods, each the last partner of one engine, so it brings no pod on the last protocol, and the engine's replacement on the last protocol is kept and spends the engine's one surge slot (TestPairingGates_KeptReplacementsWaitOnEachOtherAtTwoBesideOne holds the current picture)",
		"kept-replacements-wait-on-each-other-across-no-hold-and-the-budget":          "the same ring with the sides swapped, 1 engine beside 2 decoders (TestPairingGates_KeptReplacementsWaitOnEachOtherAtTwoBesideOne holds the current picture on the other side)",
		"replacement-removed-below-the-pairable-minimum":                              "the drain gate's answer to a replacement leaving (the push moved the target, the attempt would start again) reads the other side's pairable minimum but not the leaving side's own, so a source whose protocol has no partner left stays alone and its side falls below its minimum (TestEvaluatePairingDrain_AReplacementRemovedAfterAPushBackIsNotChargedToItsOwnSide holds the current answer)",
		"step-below-the-pairable-minimum-behind-the-counters":                         "the start-time gate reads the counters of the last status write, which do not yet count a promoted Instance's serving pods, and the world lets several promoted Instances stand uncounted at once; on the Instances the gate counts the step costs nothing, by the pods it strands the uncounted ones for the length of the step (the same one-write lag the batch-step model reads)",
		"runs-ahead-of-a-peer-coming-up":                                              "the batch-step model's reading of a side opening a start while the other side's promoted Instances are not yet counted as serving, reached here with no push: after an edit of the rule's tolerance, and beside a side Held on a spent schedule with a gang member lost; the batch-step model owns it",
		"waits-on-a-lost-node-without-force-delete":                                   "a pod on a node that stopped reporting stands until an operator removes it when no force-delete policy is configured",
		"budget-after-edit":                 "attempts open above a group budget an edit lowered finish before anything more opens",
		"batch-promise-after-edit":          "an edit of the rollout block re-plans the batches under the roll; the picture inherited from the old plan may sit outside the new one until the side behind catches up",
		"ratio-promise-after-edit":          "an edit of the rollout block re-plans the planned batches under the roll",
		"version-mix-from-a-follower-scale": "the coordinator's follower write is a scale the operator did not make, one service pass after the anchor's (TestBatchStepEvents_AFollowersCountLandsOneServicePassAfterTheAnchors)",
	}
	for class, reading := range batchModelKnown {
		if !pairingModelFailing[class] {
			known[class] = reading
		}
	}
	return known
}

// pairingModelRunner reads the pairing gate model's classes.
func pairingModelRunner() huntModelRunner {
	return huntModelRunner{fullEnv: "OME_PAIRING_HUNT", onlyEnv: "OME_PAIRING_HUNT_ONLY", failing: pairingModelFailing, known: pairingModelKnown()}
}

// TestPairingGates_EveryProtocolChangeOfTheReferenceShapesEnds drives the
// gate stack over the reference prefill/decode shapes during a
// pairing-protocol change with a further revision pushed at seven seed
// moments of a plain roll, in a 30-state walk and in two random runs,
// beside the world's partitions, scales, policy and rule
// edits, gang losses, failures, spent schedules and canary steps: no two
// gates wait on each other, no budget is exceeded, no step the gates admit
// on their ordinary rules takes a side below its pairable minimum or
// leaves the fleet without a pairable pair, and every roll ends.
func TestPairingGates_EveryProtocolChangeOfTheReferenceShapesEnds(t *testing.T) {
	t.Parallel()
	runner := pairingModelRunner()
	runner.explore(t, pairingModelConfigs(runner.full()))
}

// huntPathMoves reads a path the explorer printed back into its moves: a
// start that serves, fails or is released, a schedule spent or backing
// off, a partition set or a scale on one side or both, a scaling policy
// set, a further revision pushed.
func huntPathMoves(path string) []huntMove {
	var out []huntMove
	for _, text := range strings.Split(path, " -> ") {
		var mv huntMove
		switch {
		case text == "push a further revision":
			mv.kind = "repush"
		case strings.HasPrefix(text, "partition side "):
			mv.kind = "partition"
			n, _ := fmt.Sscanf(text, "partition side %d to %d and side %d to %d", &mv.side, &mv.delta, &mv.side2, &mv.delta2)
			mv.both = n == 4
		case strings.HasPrefix(text, "scale side "):
			mv.kind = "scale"
			n, _ := fmt.Sscanf(text, "scale side %d by %d and side %d by %d", &mv.side, &mv.delta, &mv.side2, &mv.delta2)
			mv.both = n == 4
		case strings.HasPrefix(text, "policy: "):
			mv.kind = "policy"
			var follower, anchor, ratio string
			fmt.Sscanf(text, "policy: %s follows %s at %s", &follower, &anchor, &ratio)
			whole, frac, _ := strings.Cut(ratio, ".")
			var w, f int64
			fmt.Sscanf(whole, "%d", &w)
			fmt.Sscanf(frac, "%d", &f)
			mv.policy = huntPolicy{follower: v1beta1.ComponentType(follower), milli: w*1000 + f}
		default:
			fmt.Sscanf(text, "%s side %d row %d", &mv.kind, &mv.side, &mv.idx)
		}
		out = append(out, mv)
	}
	return out
}

// TestCheckPairing_APushBackChargesNoStepOfTheTargetCohort is the
// start-time gate on a protocol change pushed back while half done: 20
// engines and 10 decoders, both RecreatePod, the engine two out at a time
// and the decoder one. Nineteen engines and six decoders run pair-v2; one
// engine and four decoders still run pair-v1, and that engine is the four
// decoders' only partner. Toward pair-v2 the gate holds the engine's step:
// the decoder would keep 6 pairable Instances, under its minimum of 9. The
// operator pushes back to pair-v1. The same step now moves an Instance
// already on the target protocol, and the gate charges it to no cohort: it
// is admitted with no reason, and the four decoders have no partner for
// the length of the recreate. The test holds that answer, so a gate that
// charges the step is seen: it flips the second half.
func TestCheckPairing_APushBackChargesNoStepOfTheTargetCohort(t *testing.T) {
	t.Parallel()
	hashes := func(hash string, n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = hash
		}
		return out
	}
	engines := append(hashes("v2", 19), "v1")
	decoders := append(hashes("v2", 6), hashes("v1", 4)...)
	picture := func(target string) []client.Object {
		return append(threeCohortCRs(target),
			rolledPairingIR(v1beta1.EngineComponent, v1beta1.UpdateStrategyRecreatePod, 20, 2, engines...),
			rolledPairingIR(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 10, 1, decoders...))
	}
	if left := pairableCohortCount(map[string]int32{"pair-v2": 6, "pair-v1": 4}, map[string]int32{"pair-v2": 19}); left != 6 {
		t.Fatalf("with the last pair-v1 engine out the decoder keeps %d pairable Instances by the gate's own count, want 6", left)
	}
	ok, reason := askPairing(t, pairingISVC("pair-v2"), picture("pair-v2"), v1beta1.EngineComponent, "v1")
	if ok || !strings.Contains(reason, "decoder with 6 pairable") || !strings.Contains(reason, "of 9 (desired 10 minus maxUnavailable 1)") {
		t.Fatalf("toward pair-v2 the last pair-v1 engine's step must be held for the four decoders it partners, got (%v, %q)", ok, reason)
	}
	ok, reason = askPairing(t, pairingISVC("pair-v1"), picture("pair-v1"), v1beta1.EngineComponent, "v1")
	if !ok || reason != "" {
		t.Fatalf("the gate admits a step of the target cohort with no reason, charging it to no cohort; got (%v, %q). A gate that charges it holds with the decoder's shortfall of 6 under 9, and this lock then flips", ok, reason)
	}
	allowed, gate, reason := askStack(t, pairingISVC("pair-v1"), picture("pair-v1"), v1beta1.EngineComponent, "v1")
	if !allowed {
		t.Fatalf("the whole stack admits the step today; held by %s: %s", gate, reason)
	}
}

// TestPairingGates_KeptReplacementsWaitOnEachOther replays the one
// standstill the exploration found that no single gate explains: 12
// engines and 4 decoders, both SurgeThenDrain at 10 percent (one surge slot
// each), the decoder allowed no Instance out of pairing, a second protocol
// change pushed while the first is open. The operator scales, partitions
// and pushes along the way; at the end the engine has 11 Instances, 7 on
// the middle protocol, 3 on the last, and one surge whose old pod is the
// only partner of the decoder's one Instance still on the first protocol,
// so the drain gate keeps it. The engine's next batch waits for that surge
// to settle. The decoder's one surge slot is spent by its own kept
// replacement, kept for the 7 engines on the middle protocol, so its
// first-protocol Instance never starts and nothing moves, with every
// partition cleared too. The test holds that picture, so a change of the
// batch step's or the budget's reading of a kept replacement is seen.
func TestPairingGates_KeptReplacementsWaitOnEachOther(t *testing.T) {
	t.Parallel()
	surge := v1beta1.UpdateStrategySurgeThenDrain
	off, _, _, _, _, _ := pairingModelSettings()
	cfg := outOfPairingOf(pairingModelConfig("minimum", [2]int32{12, 4}, surge, surge, off, 0, repushSecondChange), v1beta1.DecoderComponent, "0")
	w := newHuntWorld(t, cfg)
	st := w.initial()
	w.settle(st, w.order(0))
	path := "serve side 0 row 0 -> serve side 1 row 0 -> serve side 0 row 1 -> release side 0 row 0 -> partition side 0 to 6 -> serve side 0 row 3 -> serve side 1 row 1 -> scale side 1 by +2 -> serve side 1 row 5 -> serve side 0 row 2 -> serve side 0 row 10 -> partition side 1 to 6 -> serve side 1 row 4 -> serve side 0 row 11 -> scale side 0 by -1 -> partition side 0 to 3 -> serve side 0 row 7 -> serve side 0 row 9 -> serve side 0 row 8 -> push a further revision -> serve side 0 row 3 -> serve side 0 row 4 -> partition side 1 to 3 -> serve side 1 row 3 -> release side 0 row 3 -> release side 0 row 4 -> serve side 0 row 6 -> serve side 1 row 4 -> serve side 0 row 5 -> serve side 1 row 5"
	for _, mv := range huntPathMoves(path) {
		st = w.apply(st, mv)
	}
	const class = "kept-replacements-wait-on-each-other-across-the-batch-step-and-the-budget"
	var classes []string
	found := false
	for _, f := range w.check(st) {
		classes = append(classes, f.class)
		found = found || f.class == class
	}
	if !found {
		t.Fatalf("the replayed path must end in the standstill this lock holds (%s); read %v at %s", class, classes, st)
	}
	eng, dec := w.pairIndex()
	cleared := w.withoutPartitions(st)
	if cleared.complete() {
		t.Fatalf("with every partition cleared the roll must still stand, today; it ended: %s", cleared)
	}
	if cleared.sides[eng].count(huntReplacementHeld) == 0 || cleared.sides[dec].count(huntReplacementHeld) == 0 {
		t.Fatalf("each side keeps a replacement whose old pod the drain gate holds for the other side: %s", cleared)
	}
	if h := cleared.holds[eng]; h == nil || h.gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(h.reason, "waits for engine batch") {
		t.Fatalf("the engine's next batch waits for its own kept replacement to settle, got %s", h)
	}
	if h := cleared.holds[dec]; h == nil || h.gate != v1beta1.RolloutHoldGateBudget || !strings.Contains(h.reason, "surge budget") {
		t.Fatalf("the decoder's surge slot is spent by its own kept replacement, got %s", h)
	}
}

// huntReplay plays a path the explorer printed from the first admission
// and returns the state it ends in.
func huntReplay(t *testing.T, cfg huntConfig, path string) (*huntWorld, *huntState) {
	t.Helper()
	w := newHuntWorld(t, cfg)
	st := w.initial()
	w.settle(st, w.order(0))
	for _, mv := range huntPathMoves(path) {
		if mv.kind == "follower-pass" {
			// The coordinator's write carries the count the policy owes at
			// that moment.
			_, mv.delta, _ = w.followerOwed(st)
		}
		st = w.apply(st, mv)
	}
	return w, st
}

// requireStandstill checks that the state reads as the given class and
// that the roll still stands with every partition cleared, and returns the
// cleared picture.
func requireStandstill(t *testing.T, w *huntWorld, st *huntState, class string) *huntState {
	t.Helper()
	var classes []string
	found := false
	for _, f := range w.check(st) {
		classes = append(classes, f.class)
		found = found || f.class == class
	}
	if !found {
		t.Fatalf("the replayed path must end in the standstill this lock holds (%s); read %v at %s", class, classes, st)
	}
	cleared := w.withoutPartitions(st)
	if cleared.complete() {
		t.Fatalf("with every partition cleared the roll must still stand, today; it ended: %s", cleared)
	}
	return cleared
}

// requireHold checks a side's hold on the cleared picture: its gate and a
// phrase of its text.
func requireHold(t *testing.T, st *huntState, side int, gate v1beta1.RolloutHoldGate, phrase, why string) {
	t.Helper()
	if h := st.holds[side]; h == nil || h.gate != gate || !strings.Contains(h.reason, phrase) {
		t.Fatalf("%s: want a %s hold saying %q, got %s", why, gate, phrase, h)
	}
}

// TestPairingGates_KeptReplacementsWaitOnEachOtherOnTheReferenceShape is
// the same ring with the sides swapped, on 12 prefill and 8 decode
// both SurgeThenDrain at 10 percent under the chart's setting (keepRatio at
// 5, the decoder first). The operator scales the engine to 6 and the
// decoder to 12 and partitions the engine; the decoder's fifth surge fails
// and its schedule is spent; the second protocol change lands. At the end
// the engine's one surge slot is spent by a replacement kept for the
// decoder's Instances on the middle protocol, and the decoder's next batch
// waits for its own kept replacement, kept for the engine's Instances on
// the first protocol. Nothing moves, with every partition cleared too.
func TestPairingGates_KeptReplacementsWaitOnEachOtherOnTheReferenceShape(t *testing.T) {
	t.Parallel()
	surge := v1beta1.UpdateStrategySurgeThenDrain
	_, chart, _, _, _, _ := pairingModelSettings()
	cfg := pairingModelConfig("second-change", [2]int32{12, 8}, surge, surge, chart, 0, repushSecondChange)
	path := "scale side 0 by -6 and side 1 by +4 -> serve side 1 row 11 -> serve side 1 row 8 -> serve side 1 row 9 -> serve side 1 row 10 -> serve side 0 row 0 -> serve side 0 row 1 -> serve side 1 row 0 -> serve side 1 row 1 -> serve side 0 row 2 -> serve side 1 row 2 -> partition side 0 to 6 -> serve side 1 row 3 -> serve side 1 row 4 -> serve side 1 row 6 -> fail side 1 row 5 -> spent side 1 -> push a further revision -> fail side 1 row 0 -> backoff side 1 -> serve side 1 row 1"
	w, st := huntReplay(t, cfg, path)
	cleared := requireStandstill(t, w, st, "kept-replacements-wait-on-each-other-across-the-budget-and-the-batch-step")
	eng, dec := w.pairIndex()
	if cleared.sides[eng].count(huntReplacementHeld) == 0 || cleared.sides[dec].count(huntReplacementHeld) == 0 {
		t.Fatalf("each side keeps a replacement whose old pod the drain gate holds for the other side: %s", cleared)
	}
	requireHold(t, cleared, eng, v1beta1.RolloutHoldGateBudget, "surge budget", "the engine's surge slot is spent by its own kept replacement")
	requireHold(t, cleared, dec, v1beta1.RolloutHoldGateRatio, "waits for decoder batch", "the decoder's next batch waits for its own kept replacement to settle")
}

// TestPairingGates_AKeptReplacementWaitsOnTheRouterThroughTheBatchStep is
// the ring through a third member: 12 prefill rebuilt one at a time, 4
// decode and a router of 2 surging, a second protocol change. After the
// operator's scales and partitions the decoder's kept replacement waits for
// the engine's Instances on the middle protocol, the engine's next batch
// waits for the router's batch, and the router's batch waits for the
// decoder's, which the kept replacement leaves unsettled: the batch step
// waives a kept replacement for the pairing peer, not for the router.
func TestPairingGates_AKeptReplacementWaitsOnTheRouterThroughTheBatchStep(t *testing.T) {
	t.Parallel()
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	off, _, _, _, _, _ := pairingModelSettings()
	cfg := withRouterMember(pairingModelConfig("router", [2]int32{12, 4}, recreate, surge, off, 0, repushSecondChange), surge)
	path := "serve side 2 row 0 -> serve side 1 row 0 -> partition side 0 to 6 -> serve side 0 row 0 -> serve side 0 row 1 -> serve side 0 row 1 -> release side 1 row 0 -> serve side 2 row 1 -> serve side 1 row 1 -> serve side 0 row 8 -> serve side 0 row 0 -> scale side 0 by -6 and side 1 by -2 -> partition side 1 to 1 -> scale side 2 by +1 -> serve side 2 row 2 -> partition side 0 to 3 -> serve side 0 row 5 -> serve side 0 row 5 -> partition side 1 to 2 -> partition side 2 to 2 -> partition side 2 to 3 -> push a further revision -> serve side 0 row 3 -> serve side 0 row 4 -> serve side 0 row 4 -> serve side 0 row 3"
	w, st := huntReplay(t, cfg, path)
	cleared := requireStandstill(t, w, st, "pairing-gate-waits-on-the-batch-step")
	eng, dec := w.pairIndex()
	if cleared.sides[dec].count(huntReplacementHeld) == 0 {
		t.Fatalf("the decoder keeps a replacement whose old pod the drain gate holds for the engine: %s", cleared)
	}
	requireHold(t, cleared, eng, v1beta1.RolloutHoldGateRatio, "waits for router batch", "the engine's next batch waits for the router's")
	requireHold(t, cleared, 2, v1beta1.RolloutHoldGateRatio, "waits for decoder batch", "the router's batch waits for the decoder's, which its kept replacement leaves unsettled")
}

// TestPairingGates_ThePairingGatesHoldEachOtherAcrossTheSurgeBudget is the
// two pairing gates holding each other: 12 prefill surging one at a time
// and 4 decode rebuilt one at a time under keepRatio, the decoder sized by
// a scaling policy the operator sets to a sixth of the engine, so two
// decoders partner twelve engines; a second protocol change lands. The
// engine's replacement on the last protocol is kept because no decoder
// serves it, the kept replacement spends the engine's one surge slot and
// holds its next batch, and every decoder step is held on the engine's
// pairable minimum of 9, since each decoder is the only partner of six
// engines. The cheapest-step rule sees an engine step the budget cannot
// open, so it admits nothing.
func TestPairingGates_ThePairingGatesHoldEachOtherAcrossTheSurgeBudget(t *testing.T) {
	t.Parallel()
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	_, _, keep, _, _, _ := pairingModelSettings()
	cfg := withFollower(pairingModelConfig("policy", [2]int32{12, 4}, surge, recreate, keep, 0, repushSecondChange), v1beta1.DecoderComponent)
	path := "serve side 0 row 0 -> serve side 1 row 0 -> serve side 0 row 1 -> release side 0 row 0 -> policy: decoder follows engine at 0.166 -> serve side 1 row 0 -> follower-pass side 1 -> partition side 0 to 6 -> serve side 0 row 3 -> serve side 0 row 2 -> serve side 0 row 10 -> partition side 1 to 2 -> serve side 0 row 11 -> partition side 0 to 12 -> partition side 1 to 0 -> push a further revision"
	w, st := huntReplay(t, cfg, path)
	cleared := requireStandstill(t, w, st, "pairing-gates-wait-on-each-other-across-the-batch-step-and-the-pairing-gate")
	eng, dec := w.pairIndex()
	if cleared.sides[eng].count(huntReplacementHeld) == 0 || len(cleared.sides[dec].rows) != 2 {
		t.Fatalf("the engine keeps a replacement no decoder pairs with, beside a decoder of two Instances: %s", cleared)
	}
	requireHold(t, cleared, eng, v1beta1.RolloutHoldGateRatio, "waits for engine batch", "the engine's next batch waits for its own kept replacement to settle")
	requireHold(t, cleared, dec, v1beta1.RolloutHoldGatePairing, "of 9 (desired 12 minus maxUnavailable 3)", "every decoder step is held on the engine's pairable minimum")
}

// TestPairingGates_AKeptSurgeAndThePairableMinimumStopARoll is the same
// ring with no scale and no policy, on the two smallest shapes that show
// it. Two prefill surge one at a time with none allowed out of pairing.
// The engine's first replacement on the new protocol serves and is kept,
// because no decoder serves that protocol, and it spends the engine's one
// surge slot. Every decoder step would leave one of two engines with a
// partner, so the pairable minimum holds it. The cheapest-step rule reads
// the kept replacement as in flight, admits nothing, and the roll stands.
//
// One decoder patched in place stands after a single protocol change. Two
// decoders rebuilt one at a time stand after a third protocol: the first
// change is half done, one Instance of each side on pair-v2 and one on
// pair-v1, when the operator changes to pair-v3.
func TestPairingGates_AKeptSurgeAndThePairableMinimumStopARoll(t *testing.T) {
	t.Parallel()
	surge, inPlace, recreate := v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategyRecreatePod
	off, _, _, _, _, _ := pairingModelSettings()
	for _, tc := range []struct {
		name     string
		decoders int32
		strategy v1beta1.UpdateStrategyType
		path     string
		pushed   bool
	}{
		{name: "one change, 2 engines beside 1 decoder patched in place", decoders: 1, strategy: inPlace, path: "serve side 0 row 0"},
		{
			name: "a third protocol, 2 engines beside 2 decoders rebuilt", decoders: 2, strategy: recreate, pushed: true,
			path: "serve side 1 row 0 -> serve side 1 row 0 -> serve side 0 row 0 -> push a further revision -> serve side 0 row 0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := outOfPairingOf(pairingModelConfig("small", [2]int32{2, tc.decoders}, surge, tc.strategy, off, 0, repushSecondChange), v1beta1.EngineComponent, "0")
			w, st := huntReplay(t, cfg, tc.path)
			cleared := requireStandstill(t, w, st, "pairing-gates-wait-on-each-other-across-the-budget-and-the-pairing-gate")
			eng, dec := w.pairIndex()
			if st.pushed != tc.pushed || cleared.sides[eng].count(huntReplacementHeld) != 1 || cleared.sides[dec].count(huntOld) != tc.decoders {
				t.Fatalf("the engine keeps one replacement beside %d decoders at rest: %s", tc.decoders, cleared)
			}
			requireHold(t, cleared, eng, v1beta1.RolloutHoldGateBudget, "surge budget 1 exhausted", "the kept replacement spends the engine's one surge slot")
			requireHold(t, cleared, dec, v1beta1.RolloutHoldGatePairing, "of 2 (desired 2 minus maxUnavailable 0)", "every decoder step is held on the engine's pairable minimum")
		})
	}
}

// TestPairingGates_KeptReplacementsWaitOnEachOtherAtTwoBesideOne is the
// ring of two kept replacements on the smallest shape that shows it, with
// no scale and no partition: 2 prefill beside 1 decode, both surging, none
// allowed out of pairing, a third protocol while the first change is half
// done. The decoder keeps both its pods: the old one is the partner of the
// engine on pair-v1 and the new one of the engine on pair-v2. So no decoder
// can come up on pair-v3, the engine's replacement on pair-v3 is kept, and
// that replacement spends the engine's one surge slot.
func TestPairingGates_KeptReplacementsWaitOnEachOtherAtTwoBesideOne(t *testing.T) {
	t.Parallel()
	surge := v1beta1.UpdateStrategySurgeThenDrain
	off, _, _, _, _, _ := pairingModelSettings()
	cfg := pairingModelConfig("small", [2]int32{2, 1}, surge, surge, off, 0, repushSecondChange)
	cfg = outOfPairingOf(outOfPairingOf(cfg, v1beta1.EngineComponent, "0"), v1beta1.DecoderComponent, "0")
	path := "serve side 0 row 0 -> serve side 1 row 0 -> release side 0 row 0 -> push a further revision -> serve side 0 row 0"
	w, st := huntReplay(t, cfg, path)
	cleared := requireStandstill(t, w, st, "kept-replacements-wait-on-each-other-across-the-budget-and-no-hold")
	eng, dec := w.pairIndex()
	if cleared.sides[eng].count(huntReplacementHeld) != 1 || cleared.sides[dec].count(huntReplacementHeld) != 1 {
		t.Fatalf("each side keeps one replacement: %s", cleared)
	}
	requireHold(t, cleared, eng, v1beta1.RolloutHoldGateBudget, "surge budget 1 exhausted", "the kept replacement spends the engine's one surge slot")
	if h := cleared.holds[dec]; h != nil {
		t.Fatalf("the decoder's one Instance keeps both its pods, so it has no start to hold; got %s", h)
	}
}

// TestEvaluatePairingDrain_AReplacementRemovedAfterAPushBackIsNotChargedToItsOwnSide
// is the drain gate's answer to a replacement leaving after the target
// moved: 12 engines surging with three allowed out of pairing and 4
// decoders, the protocol changed from pair-v1 to pair-v2 and pushed back
// while the engine's first Instance keeps both its pods in rotation (the
// v1 source and the v2 replacement), eight engines run v2, three run v1,
// and every decoder runs v2. The push back asks whether the v2
// replacement may leave so the surge can start again. The gate reads
// the decoders' minimum, which the replacement's leaving does not touch,
// and says yes, though the source it leaves behind runs v1 with no partner
// and the engine keeps 8 pairable Instances of its minimum of 9 by the
// gate's own count. The test holds that answer, so a gate that reads the
// leaving side's own minimum is seen: it flips the test.
func TestEvaluatePairingDrain_AReplacementRemovedAfterAPushBackIsNotChargedToItsOwnSide(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	isvc := pairingISVC("v1")
	engines := sizedReplica(isvc, eng, v1beta1.UpdateStrategySurgeThenDrain, 12, 3)
	rows := []v1beta1.OMENativeInstanceStatus{surgingRow(isvc.Name, eng, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2)}
	for i := 1; i <= 8; i++ {
		rows = append(rows, settledRow(isvc.Name, eng, i, "v2"))
	}
	for i := 9; i <= 11; i++ {
		rows = append(rows, settledRow(isvc.Name, eng, i, "v1"))
	}
	var decoderRows []v1beta1.OMENativeInstanceStatus
	for i := 0; i < 4; i++ {
		decoderRows = append(decoderRows, settledRow(isvc.Name, dec, i, "v2"))
	}
	objs := []client.Object{withRows(engines, rows...), withRows(sizedReplica(isvc, dec, v1beta1.UpdateStrategyInPlaceIfPossible, 4, 1), decoderRows...)}
	for _, comp := range pairingComponents {
		for _, proto := range []string{"v1", "v2"} {
			objs = append(objs, pairingCR(isvc.Namespace, isvc.Name, comp, proto, proto))
		}
	}
	objs = append(objs, fleetPods(eng, 0, 1, 0, "v1", true)...)
	objs = append(objs, fleetPods(eng, 0, 1, 1, "v2", true)...)
	objs = append(objs, fleetPods(eng, 1, 8, 0, "v2", true)...)
	objs = append(objs, fleetPods(eng, 9, 3, 0, "v1", true)...)
	objs = append(objs, fleetPods(dec, 0, 4, 0, "v2", true)...)

	minimum := resolvePairFloor(engines, v1beta1.CoordinationPacing{})
	decoders := map[string]int32{"v2": 4}
	before := map[string][]string{"0": {"v1", "v2"}}
	after := map[string][]string{"0": {"v1"}}
	for i := 1; i <= 11; i++ {
		proto := "v2"
		if i >= 9 {
			proto = "v1"
		}
		before[fmt.Sprint(i)], after[fmt.Sprint(i)] = []string{proto}, []string{proto}
	}
	if kept, left := pairableInstanceCount(before, decoders), pairableInstanceCount(after, decoders); kept != 9 || left != 8 || left >= minimum.floor {
		t.Fatalf("by the gate's own count the engine keeps %d pairable Instances with the replacement and %d without, against its %s", kept, left, minimum)
	}
	allowed, gate, reason := drainGate(t, isvc, eng, []string{"llama-engine-0-default-1"}, objs...)
	if !allowed {
		t.Fatalf("the gate lets the replacement leave, reading the decoders' minimum alone; got the %s hold %q. A gate that reads the engine's own minimum holds it, and this lock then flips", gate, reason)
	}
}

// A peer may need its old pod while its replacement waits for a partner.

// The drain-time pairing gate keeps a surging Instance's old pod in
// rotation for one of three reasons: its replacement cannot pair because
// no pod of the other side serves the new cohort yet while the old pod
// does, the drain would push the other side below its pairable minimum, or
// the pod is the last keeping any pair alive. Whatever the reason, only
// the other side's own moves release it, so the start-time gate must read
// a peer whose only open attempts are such kept replacements as unable to move on its own; a
// batch step that waits on an Instance the pairing gate is itself keeping
// waits for ever. Three pictures of the first reason (the other side
// surging, rebuilding its Instances, and down to the one partner the old
// pod is) and one of the pairable minimum: the drain gate's hold is confirmed first,
// then the pairing verdict's reading of the peer from the other side's
// start. TestCheckPairing_ReadsAPeerHeldStillWhoseOnlyStartItHolds is the
// same reading for a peer that has not started.
func TestCheckPairing_ReadsAPeerHeldStillWhateverKeepsItsHandOver(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge, recreate := v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod
	withHandOver := func(comp v1beta1.ComponentType, ir *v1beta1.InferenceReplica, index int32) *v1beta1.InferenceReplica {
		ir.Status.InstanceStatuses[index] = surgeReplacementServingRow(comp, index)
		return ir
	}
	// withOpenDrain takes one Instance of a drain-first replica out of
	// rotation with its rebuild toward the target under way.
	withOpenDrain := func(comp v1beta1.ComponentType, ir *v1beta1.InferenceReplica, index int32) *v1beta1.InferenceReplica {
		target := "llama-" + string(comp) + "-target"
		ir.Status.InstanceStatuses[index] = v1beta1.OMENativeInstanceStatus{
			Index: index, Phase: v1beta1.OMENativeInstanceUpdating,
			RunningRevision: "llama-" + string(comp) + "-v1", TargetRevision: target,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: target},
		}
		ir.Status.ServingReplicas--
		ir.Status.ReadyReplicas--
		return ir
	}
	cases := []struct {
		name      string
		replicas  []client.Object
		pods      []client.Object
		acting    v1beta1.ComponentType
		mechanism workloadtypes.UpdateStrategyType
		kept      v1beta1.ComponentType
		source    string
		reason    string
	}{
		{
			name: "the replacement cannot pair yet and the other side surges: 12 prefill beside 8 decode, the first new decode serves before any new prefill",
			replicas: []client.Object{
				rolledPairingIR(eng, surge, 12, 1, revisionsOf(0, 12)...),
				withHandOver(dec, rolledPairingIR(dec, surge, 8, 1, revisionsOf(0, 8)...), 0),
			},
			pods:   append(cohortPods(eng, nil, indexes(0, 11), -1), cohortPods(dec, nil, indexes(1, 7), 0)...),
			acting: eng, mechanism: workloadtypes.UpdateStrategySurgeThenDrain, kept: dec, source: "llama-decoder-0-default-0",
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
		{
			name: "the other side's pairable minimum: 6 prefill beside 2 decode, the last old decode is the last partner of the old prefill",
			replicas: []client.Object{
				rolledPairingIR(eng, surge, 6, 1, revisionsOf(4, 6)...),
				withHandOver(dec, rolledPairingIR(dec, surge, 2, 1, "target", "v1"), 1),
			},
			pods:   append(cohortPods(eng, indexes(0, 3), indexes(4, 5), -1), cohortPods(dec, []int{0}, nil, 1)...),
			acting: eng, mechanism: workloadtypes.UpdateStrategySurgeThenDrain, kept: dec, source: "llama-decoder-1-default-0",
			reason: "would leave the engine with 4 pairable serving Instance(s), below its floor of 5",
		},
		{
			name: "the replacement cannot pair yet and the other side rebuilds its Instances: 12 prefill rebuilt two at a time beside 8 decode with none allowed out of pairing, the first new decode serves while the first prefill rebuilds",
			replicas: []client.Object{
				withOpenDrain(eng, rolledPairingIR(eng, recreate, 12, 2, revisionsOf(0, 12)...), 0),
				withHandOver(dec, rolledPairingIR(dec, surge, 8, 0, revisionsOf(0, 8)...), 0),
			},
			pods:   append(cohortPods(eng, nil, indexes(1, 11), -1), cohortPods(dec, nil, indexes(1, 7), 0)...),
			acting: eng, mechanism: workloadtypes.UpdateStrategyRecreatePod, kept: dec, source: "llama-decoder-0-default-0",
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
		{
			name: "the old pod is the only partner: 2 prefill rebuilt one at a time beside 1 surging decode, whose old pod is the only partner the prefill have",
			replicas: []client.Object{
				rolledPairingIR(eng, recreate, 2, 1, "v1", "v1"),
				withHandOver(dec, rolledPairingIR(dec, surge, 1, 1, "v1"), 0),
			},
			pods:   append(cohortPods(eng, nil, indexes(0, 1), -1), cohortPods(dec, nil, nil, 0)...),
			acting: eng, mechanism: workloadtypes.UpdateStrategyRecreatePod, kept: dec, source: "llama-decoder-0-default-0",
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := pairingISVC("pair-v2")
			objs := append(threeCohortCRs("pair-v2"), tc.replicas...)
			allowed, gate, reason := drainGate(t, isvc, tc.kept, []string{tc.source}, append(append([]client.Object{}, objs...), tc.pods...)...)
			if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, tc.reason) {
				t.Fatalf("the picture is wrong: the drain gate must keep the %s's old pod (want %q): allowed=%v gate=%q reason=%q", tc.kept, tc.reason, allowed, gate, reason)
			}
			v := pairingGate(t, isvc, tc.acting, objs...).pairingVerdict("llama-"+string(tc.acting)+"-v1", tc.mechanism, 0, 0)
			if !v.allowed {
				t.Fatalf("the picture is wrong: the pairing gate must admit the %s's start: %s", tc.acting, v.reason)
			}
			if !v.peerHeldStill {
				t.Fatalf("the %s's only open attempt is a replacement the drain gate keeps (%s); the pairing gate must read it as unable to move on its own, or the batch step waits on an Instance the pairing gate is itself keeping", tc.kept, tc.reason)
			}
		})
	}
}

// A surging side of one Instance has no replacement to keep yet: its only
// start is held by the start-time gate, because the picture after its
// replacement (its one Instance on the new cohort) leaves no pair until the
// other side serves the new cohort. That side moves only once the other
// side has, like a drain-first side whose every start is held, so the
// pairing gate reads it as unable to move on its own and the batch step does not wait
// on its batch. With 2 prefill beside 1 decode, both surging, the decode's
// start is held and the prefill's start reads the decode as unable to move on its own.
func TestCheckPairing_ReadsAPeerHeldStillWhoseOnlyStartItHolds(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	isvc := pairingISVC("pair-v2")
	objs := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(eng, surge, 2, 1, "v1", "v1"),
		rolledPairingIR(dec, surge, 1, 1, "v1"))

	held := pairingGate(t, isvc, dec, objs...).pairingVerdict("llama-decoder-v1", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if held.allowed || !strings.Contains(held.reason, "would leave no pairable serving engine+decoder pair") {
		t.Fatalf("the picture is wrong: the decode's only start must be held by the one-pair rule: allowed=%v reason=%q", held.allowed, held.reason)
	}
	v := pairingGate(t, isvc, eng, objs...).pairingVerdict("llama-engine-v1", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if !v.allowed {
		t.Fatalf("the picture is wrong: the pairing gate must admit the prefill's start: %s", v.reason)
	}
	if !v.peerHeldStill {
		t.Fatalf("the decode has no attempt open and its only start is held until a prefill serves pair-v2; the pairing gate must read it as unable to move on its own, or the batch step waits on a batch the pairing gate itself keeps from opening")
	}
}

// gangRows are the rows of a gang member, one per revision hash, each
// serving all its pods.
func gangRows(comp v1beta1.ComponentType, pods int32, hashes ...string) []v1beta1.OMENativeInstanceStatus {
	rows := servingInstances("llama", comp, hashes...)
	for i := range rows {
		rows[i].PodCount, rows[i].ReadyPodCount, rows[i].ServingPodCount = pods, pods, pods
	}
	return rows
}

// gangIR is rolledPairingIR for a gang member: a leader and workers per
// Instance.
func gangIR(comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, pods int32, replicas, maxUnavailable int, hashes ...string) *v1beta1.InferenceReplica {
	ir := sizedPairingIR("prod", "llama", comp, gangRows(comp, pods, hashes...), strategy, replicas, maxUnavailable)
	ir.Spec.Runners = []v1beta1.Runner{{Name: workloadtypes.RunnerLeader, Size: 1}, {Name: workloadtypes.RunnerWorker, Size: pods - 1}}
	ir.Status.UpdateRevision = "llama-" + string(comp) + "-target"
	ir.Status.Replicas = int32(replicas)
	ir.Status.ServingReplicas = int32(len(hashes))
	ir.Status.ReadyReplicas = int32(len(hashes))
	return ir
}

// withGangHandOver makes one Instance of a gang member a surge whose
// replacement gang serves in its slot while the source gang still serves:
// the source row keeps its attempt at step Surge pointing at the slot, and
// the slot's row is the replacement at step GangSurgeTarget.
func withGangHandOver(ir *v1beta1.InferenceReplica, comp v1beta1.ComponentType, index, slot, pods int32) *v1beta1.InferenceReplica {
	target := "llama-" + string(comp) + "-target"
	src := &ir.Status.InstanceStatuses[index]
	src.Phase, src.TargetRevision = v1beta1.OMENativeInstanceUpdating, target
	src.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepSurge, TargetRevision: target, SurgeIndex: &slot}
	ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
		Index: slot, Phase: v1beta1.OMENativeInstanceCreating, TargetRevision: target, PodCount: pods, ReadyPodCount: pods, ServingPodCount: pods,
		Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepGangSurgeTarget, TargetRevision: target},
	})
	ir.Status.ServingReplicas++
	ir.Status.ReadyReplicas++
	return ir
}

// gangPodSet is the pods of one gang Instance as the drain gate lists them:
// a routable leader and workers that never carry traffic.
func gangPodSet(comp v1beta1.ComponentType, index int, proto string, ready bool, pods int32) []client.Object {
	out := []client.Object{drainPod("llama", comp, fmt.Sprintf("llama-%s-%d-%s-0", comp, index, workloadtypes.RunnerLeader), workloadtypes.RunnerLeader, proto, ready)}
	for k := int32(0); k < pods-1; k++ {
		out = append(out, drainPod("llama", comp, fmt.Sprintf("llama-%s-%d-%s-%d", comp, index, workloadtypes.RunnerWorker, k), workloadtypes.RunnerWorker, proto, ready))
	}
	return out
}

// gangPodNames are the pods of one gang Instance, the ones a kept replacement
// takes out of rotation.
func gangPodNames(comp v1beta1.ComponentType, index int, pods int32) []string {
	names := []string{fmt.Sprintf("llama-%s-%d-%s-0", comp, index, workloadtypes.RunnerLeader)}
	for k := int32(0); k < pods-1; k++ {
		names = append(names, fmt.Sprintf("llama-%s-%d-%s-%d", comp, index, workloadtypes.RunnerWorker, k))
	}
	return names
}

// A gang (an Instance of a leader and workers) surges through a slot of
// its own: the source row keeps its attempt at step Surge, pointing at the
// slot, while the replacement gang serves there beside the old one, and
// the drain gate is asked with every pod of the source gang. The gate
// keeps the old gang for the same three reasons it keeps a single old pod,
// and the pairing verdict must read a peer whose only open attempt is such
// a kept gang replacement as unable to move on its own, the slot's row included, whatever
// the reason. One picture per reason reached with gangs (the first reason
// twice, with the other side surging and with its old gang the only
// partner), and one with single-pod prefill beside decode gangs.
func TestCheckPairing_ReadsAGangPeerHeldStillWhateverKeepsItsHandOver(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge, recreate := v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod
	cases := []struct {
		name      string
		replicas  []client.Object
		pods      []client.Object
		acting    v1beta1.ComponentType
		mechanism workloadtypes.UpdateStrategyType
		kept      v1beta1.ComponentType
		sources   []string
		reason    string
	}{
		{
			name: "the replacement cannot pair yet and the other side surges: 12 prefill beside 8 decode, gangs of 2, the first new decode gang serves before any new prefill",
			replicas: []client.Object{
				gangIR(eng, surge, 2, 12, 1, revisionsOf(0, 12)...),
				withGangHandOver(gangIR(dec, surge, 2, 8, 1, revisionsOf(0, 8)...), dec, 0, 8, 2),
			},
			pods: func() []client.Object {
				var out []client.Object
				for i := 0; i < 12; i++ {
					out = append(out, gangPodSet(eng, i, "pair-v1", true, 2)...)
				}
				for i := 0; i < 8; i++ {
					out = append(out, gangPodSet(dec, i, "pair-v1", true, 2)...)
				}
				return append(out, gangPodSet(dec, 8, "pair-v2", true, 2)...)
			}(),
			acting: eng, mechanism: workloadtypes.UpdateStrategySurgeThenDrain, kept: dec, sources: gangPodNames(dec, 0, 2),
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
		{
			name: "the other side's pairable minimum: 6 prefill beside 2 decode, gangs of 4, the last old decode gang is the last partner of the old prefill",
			replicas: []client.Object{
				gangIR(eng, surge, 4, 6, 1, revisionsOf(4, 6)...),
				withGangHandOver(gangIR(dec, surge, 4, 2, 1, "target", "v1"), dec, 1, 2, 4),
			},
			pods: func() []client.Object {
				var out []client.Object
				for i := 0; i < 4; i++ {
					out = append(out, gangPodSet(eng, i, "pair-v2", true, 4)...)
				}
				for i := 4; i < 6; i++ {
					out = append(out, gangPodSet(eng, i, "pair-v1", true, 4)...)
				}
				out = append(out, gangPodSet(dec, 0, "pair-v2", true, 4)...)
				out = append(out, gangPodSet(dec, 1, "pair-v1", true, 4)...)
				return append(out, gangPodSet(dec, 2, "pair-v2", true, 4)...)
			}(),
			acting: eng, mechanism: workloadtypes.UpdateStrategySurgeThenDrain, kept: dec, sources: gangPodNames(dec, 1, 4),
			reason: "would leave the engine with 4 pairable serving Instance(s), below its floor of 5",
		},
		{
			name: "the old gang is the only partner: 2 prefill gangs rebuilt one at a time beside 1 surging decode gang, whose old pods are the only partners the prefill have",
			replicas: []client.Object{
				gangIR(eng, recreate, 2, 2, 1, "v1", "v1"),
				withGangHandOver(gangIR(dec, surge, 2, 1, 1, "v1"), dec, 0, 1, 2),
			},
			pods: func() []client.Object {
				var out []client.Object
				for i := 0; i < 2; i++ {
					out = append(out, gangPodSet(eng, i, "pair-v1", true, 2)...)
				}
				out = append(out, gangPodSet(dec, 0, "pair-v1", true, 2)...)
				return append(out, gangPodSet(dec, 1, "pair-v2", true, 2)...)
			}(),
			acting: eng, mechanism: workloadtypes.UpdateStrategyRecreatePod, kept: dec, sources: gangPodNames(dec, 0, 2),
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
		{
			name: "single-pod prefill beside decode gangs of 4: 12 prefill beside 8 decode, the first new decode gang serves before any new prefill",
			replicas: []client.Object{
				rolledPairingIR(eng, surge, 12, 1, revisionsOf(0, 12)...),
				withGangHandOver(gangIR(dec, surge, 4, 8, 1, revisionsOf(0, 8)...), dec, 0, 8, 4),
			},
			pods: func() []client.Object {
				out := cohortPods(eng, nil, indexes(0, 11), -1)
				for i := 0; i < 8; i++ {
					out = append(out, gangPodSet(dec, i, "pair-v1", true, 4)...)
				}
				return append(out, gangPodSet(dec, 8, "pair-v2", true, 4)...)
			}(),
			acting: eng, mechanism: workloadtypes.UpdateStrategySurgeThenDrain, kept: dec, sources: gangPodNames(dec, 0, 4),
			reason: `the replacement decoder cannot pair because no serving engine runs cohort "pair-v2" yet`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := pairingISVC("pair-v2")
			objs := append(threeCohortCRs("pair-v2"), tc.replicas...)
			allowed, gate, reason := drainGate(t, isvc, tc.kept, tc.sources, append(append([]client.Object{}, objs...), tc.pods...)...)
			if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, tc.reason) {
				t.Fatalf("the picture is wrong: the drain gate must keep the %s's old gang (want %q): allowed=%v gate=%q reason=%q", tc.kept, tc.reason, allowed, gate, reason)
			}
			v := pairingGate(t, isvc, tc.acting, objs...).pairingVerdict("llama-"+string(tc.acting)+"-v1", tc.mechanism, 0, 0)
			if !v.allowed {
				t.Fatalf("the picture is wrong: the pairing gate must admit the %s's start: %s", tc.acting, v.reason)
			}
			if !v.peerHeldStill {
				t.Fatalf("the %s's only open attempt is a gang replacement the drain gate keeps (%s); the pairing gate must read it as unable to move on its own, or the batch step waits on an Instance the pairing gate is itself keeping", tc.kept, tc.reason)
			}
		})
	}
}

func TestPrefillCanStartWhenTheNewDecoderGangNeedsAPartner(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	prefill := gangIR(eng, v1beta1.UpdateStrategySurgeThenDrain, 2, 2, 1, "v1", "v1")
	// Both old prefill gangs serve, but status has counted only the first one.
	prefill.Status.InstanceStatuses[1].ReadyPodCount = 0
	prefill.Status.InstanceStatuses[1].ServingPodCount = 0
	prefill.Status.ReadyReplicas, prefill.Status.ServingReplicas = 1, 1
	decoder := withGangHandOver(gangIR(dec, v1beta1.UpdateStrategySurgeThenDrain, 2, 1, 1, "v1"), dec, 0, 1, 2)
	objects := comingUpObjects(prefill, decoder)
	objects = append(objects, gangPodSet(eng, 0, "pair-v1", true, 2)...)
	objects = append(objects, gangPodSet(eng, 1, "pair-v1", true, 2)...)
	objects = append(objects, gangPodSet(dec, 0, "pair-v1", true, 2)...)
	objects = append(objects, gangPodSet(dec, 1, "pair-v2", true, 2)...)

	allowed, gate, why := decoderFirstStart(t, pairingISVC("pair-v2"), keepRatioDecoderFirst(5), eng, workloadtypes.UpdateStrategySurgeThenDrain, objects...)
	if !allowed {
		t.Fatalf("the decoder must keep its old gang until a prefill serves the new protocol, but %s held prefill: %s", gate, why)
	}
}

func TestPrefillWaitsWhileItsNewGangRestarts(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	prefill := gangIR(eng, v1beta1.UpdateStrategySurgeThenDrain, 2, 2, 1, "v1", "target")
	// The new prefill's pods stopped serving before its restart published their counts.
	row := &prefill.Status.InstanceStatuses[1]
	row.Phase = v1beta1.OMENativeInstanceRestarting
	row.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationRestart, Step: workloadtypes.RestartStepDrain}
	decoder := withGangHandOver(gangIR(dec, v1beta1.UpdateStrategySurgeThenDrain, 2, 1, 1, "v1"), dec, 0, 1, 2)
	objects := comingUpObjects(prefill, decoder)
	objects = append(objects, gangPodSet(eng, 0, "pair-v1", true, 2)...)
	objects = append(objects, gangPodSet(eng, 1, "pair-v2", false, 2)...)
	objects = append(objects, gangPodSet(dec, 0, "pair-v1", true, 2)...)
	objects = append(objects, gangPodSet(dec, 1, "pair-v2", true, 2)...)

	allowed, gate, why := decoderFirstStart(t, pairingISVC("pair-v2"), keepRatioDecoderFirst(5), eng, workloadtypes.UpdateStrategySurgeThenDrain, objects...)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(why, "waits for decoder batch 1 to serve") {
		t.Fatalf("another prefill must wait for the decoder while the new prefill restarts: allowed=%t gate=%s reason=%s", allowed, gate, why)
	}
}

// Batch progress accounts for a peer that must keep its old pod serving.

// handOverPicture is one shape of the change: the replicas, the side whose
// next start is asked about and how it moves, the side whose last old pod
// the drain gate keeps with that pod, what the drain gate says while the
// other side's old Instances remain, and the pods before and after they
// have moved.
type handOverPicture struct {
	name     string
	replicas []client.Object
	acting   v1beta1.ComponentType
	strategy workloadtypes.UpdateStrategyType
	kept     v1beta1.ComponentType
	source   string
	floor    string
	before   []client.Object
	after    []client.Object
}

// handOverPictures are the shapes the change takes: 6 prefill beside 2
// decode with both sides surging, its mirror, the prefill drained one at a
// time beside a surging decode, and 12 prefill beside 8 decode at a tenth
// of each count, where the last old prefill is kept for two old decode.
func handOverPictures() []handOverPicture {
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge, recreate := v1beta1.UpdateStrategySurgeThenDrain, v1beta1.UpdateStrategyRecreatePod
	withHandOver := func(comp v1beta1.ComponentType, ir *v1beta1.InferenceReplica, index int32) *v1beta1.InferenceReplica {
		ir.Status.InstanceStatuses[index] = surgeReplacementServingRow(comp, index)
		return ir
	}
	tenPercent := func(ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromString("10%"))
		return ir
	}
	return []handOverPicture{
		{
			name: "6 prefill beside 2 decode, both surging: the prefill's third batch opens while the last old decode is kept",
			replicas: []client.Object{
				rolledPairingIR(eng, surge, 6, 1, revisionsOf(4, 6)...),
				withHandOver(dec, rolledPairingIR(dec, surge, 2, 1, "target", "v1"), 1),
			},
			acting: eng, strategy: workloadtypes.UpdateStrategySurgeThenDrain,
			kept: dec, source: "llama-decoder-1-default-0", floor: "engine with 4 pairable serving Instance(s), below its floor of 5",
			before: append(cohortPods(eng, indexes(0, 3), indexes(4, 5), -1), cohortPods(dec, []int{0}, nil, 1)...),
			after:  append(cohortPods(eng, indexes(0, 5), nil, -1), cohortPods(dec, []int{0}, nil, 1)...),
		},
		{
			name: "2 prefill beside 6 decode, both surging: the decode's third batch opens while the last old prefill is kept",
			replicas: []client.Object{
				withHandOver(eng, rolledPairingIR(eng, surge, 2, 1, "target", "v1"), 1),
				rolledPairingIR(dec, surge, 6, 1, revisionsOf(4, 6)...),
			},
			acting: dec, strategy: workloadtypes.UpdateStrategySurgeThenDrain,
			kept: eng, source: "llama-engine-1-default-0", floor: "decoder with 4 pairable serving Instance(s), below its floor of 5",
			before: append(cohortPods(dec, indexes(0, 3), indexes(4, 5), -1), cohortPods(eng, []int{0}, nil, 1)...),
			after:  append(cohortPods(dec, indexes(0, 5), nil, -1), cohortPods(eng, []int{0}, nil, 1)...),
		},
		{
			name: "6 prefill drained one at a time beside 2 surging decode: the prefill's third drain opens while the last old decode is kept",
			replicas: []client.Object{
				rolledPairingIR(eng, recreate, 6, 1, revisionsOf(2, 6)...),
				withHandOver(dec, rolledPairingIR(dec, surge, 2, 0, "target", "v1"), 1),
			},
			acting: eng, strategy: workloadtypes.UpdateStrategyRecreatePod,
			kept: dec, source: "llama-decoder-1-default-0", floor: "engine with 2 pairable serving Instance(s), below its floor of 5",
			before: append(cohortPods(eng, indexes(0, 1), indexes(2, 5), -1), cohortPods(dec, []int{0}, nil, 1)...),
			after:  append(cohortPods(eng, indexes(0, 5), nil, -1), cohortPods(dec, []int{0}, nil, 1)...),
		},
		{
			name: "12 prefill beside 8 decode at a tenth: the decode's seventh surge opens while the last old prefill is kept",
			replicas: []client.Object{
				withHandOver(eng, tenPercent(rolledPairingIR(eng, surge, 12, 1, revisionsOf(11, 12)...)), 11),
				tenPercent(rolledPairingIR(dec, surge, 8, 1, revisionsOf(6, 8)...)),
			},
			acting: dec, strategy: workloadtypes.UpdateStrategySurgeThenDrain,
			kept: eng, source: "llama-engine-11-default-0", floor: "decoder with 6 pairable serving Instance(s), below its floor of 7",
			before: append(cohortPods(eng, indexes(0, 10), nil, 11), cohortPods(dec, indexes(0, 5), indexes(6, 7), -1)...),
			after:  append(cohortPods(eng, indexes(0, 10), nil, 11), cohortPods(dec, indexes(0, 7), nil, -1)...),
		},
	}
}

// The batch step does not wait on a pairing peer whose only open attempt
// is a hand-over the pairing gate holds: that peer's old pod leaves only
// once this side's old Instances have moved, so the next batch of starts
// opens, and the drain gate releases the kept pod once they serve pair-v2.
func TestEvaluateUpdateGate_BatchStepWaivesAPeerWhoseHandOverThePairingGateHolds(t *testing.T) {
	t.Parallel()
	for _, pic := range handOverPictures() {
		t.Run(pic.name, func(t *testing.T) {
			isvc := pairingISVC("pair-v2")
			objs := append(threeCohortCRs("pair-v2"), pic.replicas...)

			allowed, gate, reason := askStart(t, isvc, objs, pic.acting, pic.strategy)
			if !allowed {
				t.Fatalf("the %s's next start must open while the %s's last old pod is kept for the %s's old Instances; held under %s: %s", pic.acting, pic.kept, pic.acting, gate, reason)
			}
			if strings.Contains(reason, "batch") {
				t.Fatalf("the batch step must not answer the %s's start: %s", pic.acting, reason)
			}

			held, dgate, dreason := drainGate(t, isvc, pic.kept, []string{pic.source}, append(append([]client.Object{}, objs...), pic.before...)...)
			if held || dgate != v1beta1.RolloutHoldGatePairing || !strings.Contains(dreason, pic.floor) {
				t.Fatalf("the %s's hand-over must wait for the %s's old Instances under the floor (want %q): allowed=%v gate=%q reason=%q", pic.kept, pic.acting, pic.floor, held, dgate, dreason)
			}
			if ok, _, why := drainGate(t, isvc, pic.kept, []string{pic.source}, append(append([]client.Object{}, objs...), pic.after...)...); !ok {
				t.Fatalf("once every %s serves pair-v2 the %s's hand-over must proceed: %s", pic.acting, pic.kept, why)
			}
		})
	}
}

// The waiver is the pairing gate's reading of the peer: the pairing gate
// alone admits the start, and it reports the peer held still.
func TestCheckPairing_ReportsASurgingPeerHeldStillByItsOwnHandOver(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	decoders := rolledPairingIR(dec, surge, 2, 1, "target", "v1")
	decoders.Status.InstanceStatuses[1] = surgeReplacementServingRow(dec, 1)
	objs := append(threeCohortCRs("pair-v2"), rolledPairingIR(eng, surge, 6, 1, revisionsOf(4, 6)...), decoders)

	gate := pairingGate(t, isvc, eng, objs...)
	v := gate.pairingVerdict("llama-engine-v1", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
	if !v.allowed {
		t.Fatalf("a surge start takes nothing out of rotation and the pairing gate admits it: %s", v.reason)
	}
	if !v.peerHeldStill {
		t.Fatalf("the decoder's only open attempt is a hand-over this gate holds for the old prefill; it must read as held still")
	}
}

// A surging peer with an open attempt the pairing gate does not hold is
// moving on its own, and the batch step waits for its batch as before: a
// hand-over whose old pod is not the last partner of anything, a
// replacement that does not serve yet, and the same picture outside a
// protocol change.
func TestEvaluateUpdateGate_BatchStepWaitsOnAPeerWhoseHandOverIsNotHeld(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain

	t.Run("the kept old pod is not the last partner: the hand-over proceeds and the wait stands", func(t *testing.T) {
		isvc := pairingISVC("pair-v2")
		decoders := rolledPairingIR(dec, surge, 2, 1, "v1", "v1")
		decoders.Status.InstanceStatuses[0] = surgeReplacementServingRow(dec, 0)
		objs := append(threeCohortCRs("pair-v2"), rolledPairingIR(eng, surge, 6, 1, revisionsOf(2, 6)...), decoders)
		allowed, gate, reason := askStart(t, isvc, objs, eng, workloadtypes.UpdateStrategySurgeThenDrain)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "engine batch 2 waits for decoder batch 1 to serve (0 of 1 serving)" {
			t.Fatalf("the prefill's second batch waits for the decode's first hand-over = (%v, %q, %q)", allowed, gate, reason)
		}
		pods := append(cohortPods(eng, indexes(0, 1), indexes(2, 5), -1), cohortPods(dec, nil, []int{1}, 0)...)
		if ok, _, why := drainGate(t, isvc, dec, []string{"llama-decoder-0-default-0"}, append(append([]client.Object{}, objs...), pods...)...); !ok {
			t.Fatalf("with another old decode serving, the first decode's old pod is not the last partner and leaves: %s", why)
		}
	})

	t.Run("the replacement does not serve yet: the wait stands", func(t *testing.T) {
		isvc := pairingISVC("pair-v2")
		decoders := rolledPairingIR(dec, surge, 2, 1, "target", "v1")
		row := surgeReplacementServingRow(dec, 1)
		row.ReadyPodCount, row.ServingPodCount = 1, 1
		decoders.Status.InstanceStatuses[1] = row
		objs := append(threeCohortCRs("pair-v2"), rolledPairingIR(eng, surge, 6, 1, revisionsOf(4, 6)...), decoders)
		allowed, gate, reason := askStart(t, isvc, objs, eng, workloadtypes.UpdateStrategySurgeThenDrain)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "engine batch 3 waits for decoder batch 2 to serve (1 of 2 serving)" {
			t.Fatalf("the prefill's third batch waits for the decode's replacement to serve = (%v, %q, %q)", allowed, gate, reason)
		}
	})

	t.Run("no protocol change: the wait stands", func(t *testing.T) {
		isvc := pairingISVC("pair-v2")
		var crs []client.Object
		for _, comp := range pairingComponents {
			for _, hash := range []string{"v1", "v2", "target"} {
				crs = append(crs, pairingCR("prod", "llama", comp, hash, "pair-v2"))
			}
		}
		decoders := rolledPairingIR(dec, surge, 2, 1, "target", "v1")
		decoders.Status.InstanceStatuses[1] = surgeReplacementServingRow(dec, 1)
		objs := append(crs, rolledPairingIR(eng, surge, 6, 1, revisionsOf(4, 6)...), decoders)
		allowed, gate, reason := askStart(t, isvc, objs, eng, workloadtypes.UpdateStrategySurgeThenDrain)
		if allowed || gate != v1beta1.RolloutHoldGateRatio || reason != "engine batch 3 waits for decoder batch 2 to serve (1 of 2 serving)" {
			t.Fatalf("with every revision on one protocol the hand-over is not held and the wait stands = (%v, %q, %q)", allowed, gate, reason)
		}
	})
}

// A single engine and decoder change protocols in an order that keeps them paired.

// A service of one prefill patched in place beside one decoder that
// surges, with no side named first, changes its pairing protocol twice:
// pair-v1 to pair-v2, and to pair-v3 before the prefill has moved. Whenever
// both sides rest on the same old protocol and nothing serves the new one,
// both sides' next starts look alike to the pairing gate: each would leave
// no pair for a while. They are not alike. The decoder's surge keeps its old
// pod in rotation until a prefill serves the new protocol, so the pair on
// the old protocol serves through the whole change. The prefill's patch
// takes its only pod out of rotation at once, so a prefill on the new
// protocol beside a decoder still on the old one leaves no request with a
// pair until the decoder's replacement serves (44 seconds with a slow
// image). The side whose move keeps the pair goes first, whichever side's
// pass runs first: the prefill's patch waits under the Pairing gate until a
// decoder serves the protocol the patch moves to, and runs beside the kept
// old pod once one does.
//
// The walk, picture by picture: on the settled pair at the first change
// the decoder's surge is admitted and the prefill's patch waits; the
// pair-v2 replacement serves beside the kept pod and the patch to pair-v2
// is admitted; the second change lands first, so the patch, now to pair-v3,
// waits, the old pod stays, and the pair-v2 replacement, which pairs with
// nothing, may leave; on the settled pair again the decoder's surge is
// admitted and the patch waits, whether the prefill's pass runs before the
// decoder's or after it while the replacement is still coming up; the
// pair-v3 replacement serves beside the kept pod and the patch is admitted
// while the old pod still stays; the prefill serves pair-v3 and the old pod
// may leave. A side named first is ordered by the batch step, and that
// reading does not move.
func TestPairingGates_SecondChangeOnOneByOneWithNoSideNamedFirst_PrefillWaitsForTheDecoderToSurge(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	inPlace, surge := v1beta1.UpdateStrategyInPlaceIfPossible, v1beta1.UpdateStrategySurgeThenDrain
	patch, surgeStart := workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategySurgeThenDrain
	oldPod, replacement := "llama-decoder-0-default-0", "llama-decoder-0-default-1"
	noSideFirst := GroupDefaults{}
	chart := GroupDefaults{RatioTolerancePercent: ptr.To(int32(5)), PrefillDecode: PrefillDecodeRules{KeepRatio: true, FirstSide: dec}}

	// decoder is the surging side's replica: one Instance, maxSurge 1, none
	// allowed out of pairing, its row as given.
	decoder := func(row v1beta1.OMENativeInstanceStatus) *v1beta1.InferenceReplica {
		ir := rolledPairingIR(dec, surge, 1, 0, "v1")
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
		return ir
	}
	// prefill is the in-place side's replica: one Instance serving the
	// given revision, maxUnavailable 1.
	prefill := func(hash string) *v1beta1.InferenceReplica {
		return rolledPairingIR(eng, inPlace, 1, 1, hash)
	}
	// pods are the serving prefill pod, the old decode pod on pair-v1 and,
	// when named, the decoder's replacement: serving, or still coming up.
	pods := func(prefillProto, replacementProto string, replacementServes bool) []client.Object {
		out := []client.Object{
			drainPod("llama", eng, "llama-engine-0-default-0", "default", prefillProto, true),
			drainPod("llama", dec, oldPod, "default", "pair-v1", true),
		}
		if replacementProto != "" {
			out = append(out, drainPod("llama", dec, replacement, "default", replacementProto, replacementServes))
		}
		return out
	}
	picture := func(isvc *v1beta1.InferenceService, prefillHash, prefillProto string, row v1beta1.OMENativeInstanceStatus, replacementProto string, replacementServes bool) []client.Object {
		objs := append(threeCohortCRs(isvc.Spec.RolloutPairingProtocol()), prefill(prefillHash), decoder(row))
		return append(objs, pods(prefillProto, replacementProto, replacementServes)...)
	}
	// afterPatch is the picture the pairing gate reads once the prefill's
	// patch has run on a decoder row still on pair-v1: rows and revisions,
	// which are all the start-time gate reads.
	afterPatch := func(isvc *v1beta1.InferenceService, row v1beta1.OMENativeInstanceStatus) []client.Object {
		return append(threeCohortCRs(isvc.Spec.RolloutPairingProtocol()), prefill("target"), decoder(row))
	}
	settled := settledRow("llama", dec, 0, "v1")
	// requirePatchWaitsForTheSurge holds the prefill's patch to the Pairing
	// gate's wait for the decoder's surge. Were the patch admitted, the
	// picture after it says what the service would look like.
	requirePatchWaitsForTheSurge := func(isvc *v1beta1.InferenceService, objs []client.Object, after []client.Object, why string) {
		t.Helper()
		allowed, gate, reason := decoderFirstStart(t, isvc, noSideFirst, eng, patch, objs...)
		if allowed {
			_, afterReason := pairingGate(t, isvc, dec, after...).CheckPairing("llama-decoder-v1", surgeStart, 0, 0)
			t.Errorf("%s: the prefill's patch was admitted; after it the pairing gate reads the service as: %q", why, afterReason)
			return
		}
		if gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") || !strings.Contains(reason, "the decoder surges") {
			t.Fatalf("%s: the patch must wait under the Pairing gate for the decoder's surge: gate=%q reason=%q", why, gate, reason)
		}
	}

	// The first change, pair-v1 to pair-v2, on the settled pair: the
	// decoder's surge is admitted, the prefill's patch waits. A prefill that
	// flipped first would speak pair-v2 beside a decoder on pair-v1.
	first := pairingISVC("pair-v2")
	objs := picture(first, "v1", "pair-v1", settled, "", false)
	if allowed, gate, reason := decoderFirstStart(t, first, noSideFirst, dec, surgeStart, objs...); !allowed {
		t.Fatalf("first change: the decoder's surge keeps its pair-v1 pod serving until its replacement pairs, so it may open; held under %s: %s", gate, reason)
	}
	requirePatchWaitsForTheSurge(first, objs, afterPatch(first, settled), "first change, the prefill's pass first: no decoder serves pair-v2")

	// The pair-v2 replacement serves beside the kept pod: the patch to
	// pair-v2 may run, and the old pod stays until a prefill serves pair-v2.
	replacementOnV2 := surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2)
	objs = picture(first, "v1", "pair-v1", replacementOnV2, "pair-v2", true)
	if allowed, gate, reason := decoderFirstStart(t, first, noSideFirst, eng, patch, objs...); !allowed {
		t.Fatalf("first change: a decoder serves pair-v2, so the prefill's patch to pair-v2 may run beside the kept pod; held under %s: %s", gate, reason)
	}
	allowed, gate, reason := drainGate(t, first, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "first change: no prefill serves pair-v2, so the old decode pod stays")

	// The second change lands before the patch ran: the patch, now to
	// pair-v3, waits, the old pod stays, and the pair-v2 replacement may
	// leave.
	second := pairingISVC("pair-v3")
	objs = picture(second, "v1", "pair-v1", replacementOnV2, "pair-v2", true)
	allowed, gate, reason = decoderFirstStart(t, second, noSideFirst, eng, patch, objs...)
	if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Fatalf("second change: no decoder serves pair-v3, so the prefill's patch to pair-v3 must wait: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	allowed, gate, reason = drainGate(t, second, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "second change: the replacement on pair-v2 has no partner, so the old decode pod stays")
	if allowed, _, reason := drainGate(t, second, dec, []string{replacement}, objs...); !allowed {
		t.Fatalf("second change: the pair-v2 replacement pairs with nothing and the pair-v1 pods keep the only pair, so the surge may remove it: %s", reason)
	}

	// The replacement is gone and both sides rest on pair-v1 with the
	// target on pair-v3. The prefill's pass runs first: its patch waits. The
	// decoder's surge is admitted.
	objs = picture(second, "v1", "pair-v1", settled, "", false)
	requirePatchWaitsForTheSurge(second, objs, afterPatch(second, settled), "second change, the prefill's pass first: no decoder serves pair-v3")
	if allowed, gate, reason := decoderFirstStart(t, second, noSideFirst, dec, surgeStart, objs...); !allowed {
		t.Fatalf("second change: the decoder's surge toward pair-v3 keeps the pair-v1 pod serving until its replacement pairs, so it may open; held under %s: %s", gate, reason)
	}
	// The decoder's pass runs first: its surge is open and its replacement
	// is still coming up when the prefill's pass runs. The patch waits.
	surgeOpen := surgingRow("llama", dec, 0, "v1", "target", workloadtypes.UpdateStepSurge, 1)
	objs = picture(second, "v1", "pair-v1", surgeOpen, "pair-v3", false)
	requirePatchWaitsForTheSurge(second, objs, afterPatch(second, surgeOpen), "second change, the decoder's pass first and its replacement not yet serving")
	// With the decoder named first the batch step orders the sides, and the
	// prefill's wait on the settled pair stays the batch step's.
	objs = picture(second, "v1", "pair-v1", settled, "", false)
	if allowed, gate, reason := decoderFirstStart(t, second, chart, eng, patch, objs...); allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(reason, "waits for decoder batch 1 to serve first") {
		t.Fatalf("second change with the decoder named first: the prefill's patch waits for the decoder's first batch under the Ratio gate: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}

	// The pair-v3 replacement serves beside the kept pod: the patch may
	// run, and the old pod stays until the prefill serves pair-v3.
	replacementOnV3 := surgingRow("llama", dec, 0, "v1", "target", workloadtypes.UpdateStepSurge, 2)
	objs = picture(second, "v1", "pair-v1", replacementOnV3, "pair-v3", true)
	if allowed, gate, reason := decoderFirstStart(t, second, noSideFirst, eng, patch, objs...); !allowed {
		t.Fatalf("second change: a decoder serves pair-v3, so the prefill's patch to pair-v3 may run beside the kept pod; held under %s: %s", gate, reason)
	}
	allowed, gate, reason = drainGate(t, second, dec, []string{oldPod}, objs...)
	requireHeld(t, allowed, gate, reason, "second change: no prefill serves pair-v3 yet, so the old decode pod stays")
	if !strings.Contains(reason, `"pair-v3"`) {
		t.Errorf("the hold must name pair-v3 as the protocol no prefill serves: %s", reason)
	}

	// The prefill serves pair-v3: the old pod may leave.
	objs = picture(second, "target", "pair-v3", replacementOnV3, "pair-v3", true)
	if allowed, _, reason := drainGate(t, second, dec, []string{oldPod}, objs...); !allowed {
		t.Fatalf("second change: the prefill serves pair-v3, so the replacement pairs and the old decode pod may leave: %s", reason)
	}
}

// The mirror: one prefill that surges beside one decoder patched in place,
// with no side named first. The decoder's patch waits for a prefill that
// serves the new protocol, and the prefill's surge is admitted. Two sides
// that both take their pod out of rotation at once have no such order:
// either side's first move is admitted, as before.
func TestPairingGates_OneByOneWithNoSideNamedFirst_TheSideThatKeepsItsPodMovesFirst(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	isvc := pairingISVC("pair-v2")
	noSideFirst := GroupDefaults{}
	onPairV1 := []client.Object{
		drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v1", true),
		drainPod("llama", dec, "llama-decoder-0-default-0", "default", "pair-v1", true),
	}

	surgingPrefill := rolledPairingIR(eng, v1beta1.UpdateStrategySurgeThenDrain, 1, 0, "v1")
	surgingPrefill.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	mirror := append(append(threeCohortCRs("pair-v2"), surgingPrefill, rolledPairingIR(dec, v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1, "v1")), onPairV1...)
	if allowed, gate, reason := decoderFirstStart(t, isvc, noSideFirst, dec, workloadtypes.UpdateStrategyInPlaceIfPossible, mirror...); allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "the engine surges") {
		t.Fatalf("the decoder's patch must wait for the prefill's surge: allowed=%v gate=%q reason=%q", allowed, gate, reason)
	}
	if allowed, gate, reason := decoderFirstStart(t, isvc, noSideFirst, eng, workloadtypes.UpdateStrategySurgeThenDrain, mirror...); !allowed {
		t.Fatalf("the prefill's surge keeps its pod serving until its replacement pairs, so it may open; held under %s: %s", gate, reason)
	}

	bothInPlace := append(threeCohortCRs("pair-v2"),
		rolledPairingIR(eng, v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1, "v1"),
		rolledPairingIR(dec, v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1, "v1"))
	for _, comp := range pairingComponents {
		gate := pairingGate(t, isvc, comp, bothInPlace...)
		if allowed, reason := gate.CheckPairing("llama-"+string(comp)+"-v1", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0); !allowed || !strings.Contains(reason, "down to their last serving instance") {
			t.Fatalf("%s: with both sides patched in place neither move keeps the pair, so the first move is admitted: allowed=%v reason=%q", comp, allowed, reason)
		}
	}
}

// A start can depend on a partner whose replacement is still coming up.

// The pictures below are a pairing-protocol change, pair-v1 to pair-v2, on
// 8 prefill rebuilt one at a time (RecreatePod, maxUnavailable 1) beside 4
// decode surging one at a time with none allowed out of pairing
// (SurgeThenDrain, maxSurge 1, maxUnavailable 0), under the chart's
// settings: the ratio rule at a tolerance of 5 and the decoder first. The
// plan is 1:1 2:1 3:2 4:2 5:3 6:3 7:4 8:4, so the decoder's third surge
// waits for the engine's fourth rebuild and its fourth surge for the
// engine's sixth.
//
// A rebuilt Instance is promoted in one status write and its pod counted
// as serving in the next, so between the two the replica reads one serving
// Instance short with no attempt open. The pairing gate then holds every
// start of that side on its own pairable minimum, which nothing but its
// own pod's count releases, and must not report the side as held still
// by the other side's move.

// rebuiltSide is one Instance class of a side mid-roll: promoted and
// serving, promoted with its pod not yet counted as serving, an open
// rebuild with the old pod gone, or still on the old revision.
type rebuiltSide struct {
	promoted  int
	uncounted int
	open      int
	old       int
}

// comingUpIR builds a side's replica from its Instance classes, in the
// order listed, named and revisioned the way the pairing fixtures are.
func comingUpIR(comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, maxUnavailable int, maxSurge *int, side rebuiltSide) *v1beta1.InferenceReplica {
	old, target := "llama-"+string(comp)+"-v1", "llama-"+string(comp)+"-target"
	var rows []v1beta1.OMENativeInstanceStatus
	add := func(n int, row v1beta1.OMENativeInstanceStatus) {
		for i := 0; i < n; i++ {
			row.Index = int32(len(rows))
			rows = append(rows, row)
		}
	}
	add(side.promoted, v1beta1.OMENativeInstanceStatus{Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1})
	add(side.uncounted, v1beta1.OMENativeInstanceStatus{Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target, PodCount: 1})
	add(side.open, v1beta1.OMENativeInstanceStatus{Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: old, TargetRevision: target,
		Operation: &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: workloadtypes.UpdateStepDrain, TargetRevision: target}})
	add(side.old, v1beta1.OMENativeInstanceStatus{Phase: v1beta1.OMENativeInstanceReady, RunningRevision: old, PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1})
	ir := sizedPairingIR("prod", "llama", comp, rows, strategy, len(rows), maxUnavailable)
	if maxSurge != nil {
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(*maxSurge))
	}
	ir.Status.CurrentRevision, ir.Status.UpdateRevision = old, target
	ir.Status.Replicas = int32(len(rows))
	ir.Status.ServingReplicas = int32(side.promoted + side.old)
	ir.Status.ReadyReplicas = ir.Status.ServingReplicas
	ir.Status.UpdatedReplicas = int32(side.promoted + side.uncounted)
	return ir
}

// comingUpObjects is the fleet of one picture: both replicas and the two
// cohorts' revisions.
func comingUpObjects(engine, decoder *v1beta1.InferenceReplica) []client.Object {
	return []client.Object{
		pairingCR("prod", "llama", v1beta1.EngineComponent, "v1", "pair-v1"),
		pairingCR("prod", "llama", v1beta1.EngineComponent, "target", "pair-v2"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "v1", "pair-v1"),
		pairingCR("prod", "llama", v1beta1.DecoderComponent, "target", "pair-v2"),
		engine, decoder,
	}
}

// askComingUp asks the whole gate stack about the next start of component
// from pair-v1 under the chart's settings, and the pairing gate alone for
// its reading of the peer.
func askComingUp(t *testing.T, isvc *v1beta1.InferenceService, objs []client.Object, component v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType) (allowed bool, gate v1beta1.RolloutHoldGate, reason string, peerHeldStill bool) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	defaults := keepRatioDecoderFirst(5)
	from := "llama-" + string(component) + "-v1"
	allowed, gate, reason = EvaluateUpdateGate(context.Background(), c, isvc, component, from, forwardTarget(isvc, component), nil, defaults, strategy, 0, 0)
	gateCtx := ResolveGateContextWithDefaults(context.Background(), c, isvc, component, defaults)
	gateCtx.TargetRevision = forwardTarget(isvc, component)
	answer := gateCtx.pairingVerdict(from, strategy, 0, 0)
	if !answer.allowed {
		t.Fatalf("the picture is wrong: the pairing gate must admit the %s start: %s", component, answer.reason)
	}
	return allowed, gate, reason, answer.peerHeldStill
}

// TestEvaluateUpdateGate_DecoderWaitsWhileTheRebuiltEngineIsCountedServing
// holds the decoder's next surge to the engine's previous batch across the
// moments of the 8:4 roll: while the engine's just-promoted Instance is not
// yet counted as serving, while its next rebuild is open, and once the
// batch serves. The decoder's third surge opens only once four engines
// serve pair-v2, and its fourth only once six do.
func TestEvaluateUpdateGate_DecoderWaitsWhileTheRebuiltEngineIsCountedServing(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	isvc := pairingISVC("pair-v2")
	one := 1
	cases := []struct {
		name    string
		engine  rebuiltSide
		decoder rebuiltSide
		allowed bool
		reason  string
	}{
		{
			name:    "the engine's third rebuild is promoted and its pod not yet counted: the decoder's third surge waits for the fourth rebuild",
			engine:  rebuiltSide{promoted: 2, uncounted: 1, old: 5},
			decoder: rebuiltSide{promoted: 2, old: 2},
			reason:  "decoder batch 5 waits for engine batch 4 to serve (3 of 4 serving)",
		},
		{
			name:    "the engine's third rebuild is counted and its fourth is open: the decoder's third surge still waits",
			engine:  rebuiltSide{promoted: 3, open: 1, old: 4},
			decoder: rebuiltSide{promoted: 2, old: 2},
			reason:  "decoder batch 5 waits for engine batch 4 to serve (3 of 4 serving)",
		},
		{
			name:    "four engines serve pair-v2: the decoder's third surge opens",
			engine:  rebuiltSide{promoted: 4, old: 4},
			decoder: rebuiltSide{promoted: 2, old: 2},
			allowed: true,
		},
		{
			name:    "the engine's fifth rebuild is promoted and its pod not yet counted: the decoder's fourth surge waits for the sixth rebuild",
			engine:  rebuiltSide{promoted: 4, uncounted: 1, old: 3},
			decoder: rebuiltSide{promoted: 3, old: 1},
			reason:  "decoder batch 7 waits for engine batch 6 to serve (5 of 6 serving)",
		},
		{
			name:    "six engines serve pair-v2: the decoder's fourth surge opens",
			engine:  rebuiltSide{promoted: 6, old: 2},
			decoder: rebuiltSide{promoted: 3, old: 1},
			allowed: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			objs := comingUpObjects(
				comingUpIR(eng, recreate, 1, nil, tc.engine),
				comingUpIR(dec, surge, 0, &one, tc.decoder))
			allowed, gate, reason, peerHeldStill := askComingUp(t, isvc, objs, dec, workloadtypes.UpdateStrategySurgeThenDrain)
			if peerHeldStill {
				t.Errorf("the engine waits on its own pod's count, not on the decoder's move; the pairing gate must not read it as held still")
			}
			if tc.allowed {
				if !allowed {
					t.Fatalf("the decoder's surge must open: gate=%s reason=%q", gate, reason)
				}
				return
			}
			if allowed {
				t.Fatalf("the decoder's surge opened before the engine's previous batch served")
			}
			if gate != v1beta1.RolloutHoldGateRatio || reason != tc.reason {
				t.Fatalf("hold = %s %q, want Ratio %q", gate, reason, tc.reason)
			}
		})
	}
}

// TestEvaluateUpdateGate_EngineWaitsWhileTheRebuiltDecoderIsCountedServing
// is the mirror: 8 prefill surging one at a time beside 4 decode rebuilt
// one at a time, the decoder first. While the decoder's just-promoted
// Instance is not yet counted as serving, the engine's third surge still
// waits for the decoder's second rebuild to serve first.
func TestEvaluateUpdateGate_EngineWaitsWhileTheRebuiltDecoderIsCountedServing(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	recreate, surge := v1beta1.UpdateStrategyRecreatePod, v1beta1.UpdateStrategySurgeThenDrain
	isvc := pairingISVC("pair-v2")
	one := 1
	objs := comingUpObjects(
		comingUpIR(eng, surge, 0, &one, rebuiltSide{promoted: 2, old: 6}),
		comingUpIR(dec, recreate, 1, nil, rebuiltSide{uncounted: 1, old: 3}))
	allowed, gate, reason, peerHeldStill := askComingUp(t, isvc, objs, eng, workloadtypes.UpdateStrategySurgeThenDrain)
	if peerHeldStill {
		t.Errorf("the decoder waits on its own pod's count, not on the engine's move; the pairing gate must not read it as held still")
	}
	if allowed {
		t.Fatalf("the engine's third surge opened before the decoder's second rebuild served")
	}
	want := "engine batch 3 waits for decoder batch 3 to serve first (1 of 2 serving)"
	if gate != v1beta1.RolloutHoldGateRatio || !strings.HasPrefix(reason, want) {
		t.Fatalf("hold = %s %q, want Ratio %q", gate, reason, want)
	}
}

// Pairing decisions account for pods that have changed since their status was written.

// Six prefill instances and two decode instances are returning to pair-v1.
// On each side instance 0 serves pair-v2. The caller supplies the prefill
// status and pods that may disagree about which protocol is serving.
func takenBackFleet(strategy v1beta1.UpdateStrategyType, spare int, width int32, edit func(rows []v1beta1.OMENativeInstanceStatus), pods ...client.Object) []client.Object {
	side := func(comp v1beta1.ComponentType, strategy v1beta1.UpdateStrategyType, spare int, hashes ...string) *v1beta1.InferenceReplica {
		rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(hashes))
		for i, hash := range hashes {
			row := settledRow("llama", comp, i, hash)
			row.PodCount, row.ReadyPodCount, row.ServingPodCount = width, width, width
			rows = append(rows, row)
		}
		ir := sizedPairingIR("prod", "llama", comp, rows, strategy, len(hashes), spare)
		if width > 1 {
			ir.Spec.Runners = []v1beta1.Runner{{Name: workloadtypes.RunnerLeader, Size: 1}, {Name: workloadtypes.RunnerWorker, Size: width - 1}}
		}
		return ir
	}
	prefill := side(v1beta1.EngineComponent, strategy, spare, "v2", "v1", "v1", "v1", "v1", "v1")
	edit(prefill.Status.InstanceStatuses)
	objs := append(threeCohortCRs("pair-v1"), prefill, side(v1beta1.DecoderComponent, v1beta1.UpdateStrategyRecreatePod, 1, "v2", "v1"))
	return append(objs, pods...)
}

// Only the leader of a gang receives requests on behalf of its workers.
func prefillPods(index int, proto string, ready bool, width int32) []client.Object {
	if width > 1 {
		return gangPodSet(v1beta1.EngineComponent, index, proto, ready, width)
	}
	return []client.Object{drainPod("llama", v1beta1.EngineComponent, fmt.Sprintf("llama-engine-%d-default-0", index), "default", proto, ready)}
}

// During a rebuild or patch, the row records the starting revision until the operation ends.
func prefillRowUnder(index int, running, target string, op v1beta1.InstanceOperationType, step string, serving int32) v1beta1.OMENativeInstanceStatus {
	row := surgingRow("llama", v1beta1.EngineComponent, index, running, target, step, serving)
	row.Operation.Type = op
	return row
}

// Rebuilding the only pair-v2 decoder must leave enough prefill instances with a partner.
func TestCheckPairing_AStartIsAlsoAnsweredOverThePodsOfARowThatTrailsThem(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v1")
	dec := v1beta1.DecoderComponent
	// The hold names both the predicted count and the required minimum.
	oneShort := func(reason string, spare int) bool {
		return strings.Contains(reason, fmt.Sprintf("would leave the engine with %d pairable serving Instance(s)", 5-spare)) &&
			strings.Contains(reason, fmt.Sprintf(" of %d (desired 6 minus maxUnavailable %d)", 6-spare, spare))
	}
	rebuild := func(width int32) v1beta1.OMENativeInstanceStatus {
		return prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepDrain, width)
	}
	for _, tc := range []struct {
		name       string
		strategy   v1beta1.UpdateStrategyType
		spare      int
		index      int
		row        func(width int32) v1beta1.OMENativeInstanceStatus
		proto      string
		ready      bool
		singlePods bool
		held       bool
	}{
		{name: "a rebuild whose new pod serves before its row is promoted", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v2", ready: true, held: true},
		{name: "the same rebuild while its old pod still serves", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v1", ready: true},
		{name: "the same rebuild with no pod in rotation", strategy: v1beta1.UpdateStrategyRecreatePod, spare: 1,
			index: 1, row: rebuild, proto: "pair-v2", held: true},
		{name: "an in-place patch whose pod serves the next protocol before its row is promoted", strategy: v1beta1.UpdateStrategyInPlaceIfPossible, spare: 1,
			index: 1, row: func(width int32) v1beta1.OMENativeInstanceStatus {
				return prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepInPlace, width)
			}, proto: "pair-v2", ready: true, singlePods: true, held: true},
		{name: "a promoted row that does not count its pod yet", strategy: v1beta1.UpdateStrategySurgeThenDrain,
			index: 0, row: func(int32) v1beta1.OMENativeInstanceStatus {
				row := settledRow("llama", v1beta1.EngineComponent, 0, "v2")
				row.ServingPodCount = 0
				return row
			}, proto: "pair-v2", ready: true, held: true},
		{name: "a repair whose rebuilt pod its row does not count yet", strategy: v1beta1.UpdateStrategySurgeThenDrain,
			index: 0, row: func(int32) v1beta1.OMENativeInstanceStatus {
				return prefillRowUnder(0, "v2", "v2", v1beta1.InstanceOperationRestart, workloadtypes.RestartStepDrain, 0)
			}, proto: "pair-v2", ready: true, held: true},
	} {
		for _, width := range []int32{1, 4} {
			if tc.singlePods && width > 1 {
				continue
			}
			t.Run(fmt.Sprintf("%s, %d pod(s) an Instance", tc.name, width), func(t *testing.T) {
				objs := takenBackFleet(tc.strategy, tc.spare, width, func(rows []v1beta1.OMENativeInstanceStatus) {
					rows[tc.index] = tc.row(width)
				}, prefillPods(tc.index, tc.proto, tc.ready, width)...)
				allowed, reason := pairingGate(t, isvc, dec, objs...).CheckPairing("llama-decoder-v2", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
				if !tc.held {
					if !allowed {
						t.Fatalf("the prefill side keeps its minimum without the pair-v2 decode Instance, so its rebuild may start: %s", reason)
					}
					return
				}
				if allowed || !oneShort(reason, tc.spare) {
					t.Fatalf("the rebuild of the only pair-v2 decode Instance must wait: it leaves %d prefill Instance(s) a partner where %d must keep one: allowed=%v reason=%q", 5-tc.spare, 6-tc.spare, allowed, reason)
				}
				if ok, gate, why := askStack(t, isvc, objs, dec, "v2"); ok || gate != v1beta1.RolloutHoldGatePairing {
					t.Errorf("the whole gate stack must hold the same start under the Pairing gate: allowed=%v gate=%s reason=%q", ok, gate, why)
				}
			})
		}
	}
}

// The last pair-v1 decoder waits for status to confirm the serving pair-v2 prefill pod.
func TestCheckPairing_AStartTheRowsHoldWaitsThoughThePodsWouldAdmitIt(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v2")
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	fleet := func(counted int32) []client.Object {
		late := settledRow("llama", eng, 0, "target")
		late.ServingPodCount = counted
		return append(threeCohortCRs("pair-v2"),
			sizedPairingIR("prod", "llama", eng, []v1beta1.OMENativeInstanceStatus{late, settledRow("llama", eng, 1, "v1")}, v1beta1.UpdateStrategyRecreatePod, 2, 1),
			sizedPairingIR("prod", "llama", dec, []v1beta1.OMENativeInstanceStatus{settledRow("llama", dec, 0, "target"), settledRow("llama", dec, 1, "v1")}, v1beta1.UpdateStrategyRecreatePod, 2, 1),
			drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v2", true),
			drainPod("llama", eng, "llama-engine-1-default-0", "default", "pair-v1", true),
		)
	}
	allowed, reason := pairingGate(t, isvc, dec, fleet(0)...).CheckPairing("llama-decoder-v1", workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	if allowed || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Fatalf("the rows show no prefill Instance on pair-v2 yet, so the last pair-v1 decode Instance must wait for the count: allowed=%v reason=%q", allowed, reason)
	}
	if allowed, reason := pairingGate(t, isvc, dec, fleet(1)...).CheckPairing("llama-decoder-v1", workloadtypes.UpdateStrategyRecreatePod, 0, 0); !allowed {
		t.Fatalf("once the row counts its pod both sides keep a pair on pair-v2, so the rebuild may start: %s", reason)
	}
}

// Status alone cannot confirm a partner while the prefill pod list is unavailable.
func TestCheckPairing_APodListThatFailsHoldsAStartOverARowThatTrailsItsPods(t *testing.T) {
	t.Parallel()
	isvc := pairingISVC("pair-v1")
	dec := v1beta1.DecoderComponent
	objs := takenBackFleet(v1beta1.UpdateStrategyRecreatePod, 1, 1, func(rows []v1beta1.OMENativeInstanceStatus) {
		rows[1] = prefillRowUnder(1, "v1", "v2", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepDrain, 1)
	}, prefillPods(1, "pair-v2", true, 1)...)
	gate := ResolveGateContextWithDefaults(context.Background(), podListsFail{fakeclient.New(t, fakeclient.WithObjects(objs...))}, isvc, dec, GroupDefaults{})
	gate.TargetRevision = forwardTarget(isvc, dec)
	if allowed, reason := gate.CheckPairing("llama-decoder-v2", workloadtypes.UpdateStrategyRecreatePod, 0, 0); allowed || !strings.Contains(reason, "cannot list engine pods, failing closed") {
		t.Fatalf("a pod list that fails must hold the start: allowed=%v reason=%q", allowed, reason)
	}
}

// Returning to an earlier protocol accounts for both the running pod and its replacement.

// The services below pair prefill with decode in one blueGreen group. Their
// pairing protocol goes from pair-v1 to pair-v2 and changes again while the
// first change is half done.

// setBackStart asks the whole gate stack, after the set-back to pair-v1,
// about the next start of a side whose row runs the pair-v2 revision.
func setBackStart(t *testing.T, isvc *v1beta1.InferenceService, defaults GroupDefaults, component v1beta1.ComponentType, strategy workloadtypes.UpdateStrategyType, objs ...client.Object) (bool, v1beta1.RolloutHoldGate, string) {
	t.Helper()
	c := fakeclient.New(t, fakeclient.WithObjects(objs...))
	return EvaluateUpdateGate(context.Background(), c, isvc, component, "llama-"+string(component)+"-v2", forwardTarget(isvc, component), nil, defaults, strategy, 0, 0)
}

// One pod patched in place beside one pod that surges, no side named first.
// After the set-back the old pod of the surge may leave, so the patch must
// not count it as a partner. The patch waits until the surging side is back.
func TestPairingGates_ProtocolSetBackOnOneByOne_ThePatchDoesNotCountAnOldPodThatLeaves(t *testing.T) {
	t.Parallel()
	t.Run("prefill patched in place beside a decoder that surges", func(t *testing.T) {
		setBackWalk(t, v1beta1.EngineComponent, v1beta1.DecoderComponent)
	})
	t.Run("decoder patched in place beside a prefill that surges", func(t *testing.T) {
		setBackWalk(t, v1beta1.DecoderComponent, v1beta1.EngineComponent)
	})
}

// setBackWalk asks both gates at each step of the set-back, with the side
// that is patched in place and the side that surges as given.
func setBackWalk(t *testing.T, patched, surging v1beta1.ComponentType) {
	t.Helper()
	setBack := pairingISVC("pair-v1")
	noSideFirst := GroupDefaults{}
	surgingSideFirst := GroupDefaults{RatioTolerancePercent: ptr.To(int32(5)), PrefillDecode: PrefillDecodeRules{KeepRatio: true, FirstSide: surging}}
	patch, surgeStart := workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategySurgeThenDrain
	firstPod, secondPod := "llama-"+string(surging)+"-0-default-0", "llama-"+string(surging)+"-0-default-1"
	onPairV1 := drainPod("llama", surging, firstPod, "default", "pair-v1", true)
	onPairV2 := drainPod("llama", surging, secondPod, "default", "pair-v2", true)
	// picture is the patched side serving pair-v2 beside the surging side:
	// one Instance, maxSurge 1, none allowed out of pairing, its row as
	// given, and its serving pods.
	picture := func(row v1beta1.OMENativeInstanceStatus, pods ...client.Object) []client.Object {
		ir := rolledPairingIR(surging, v1beta1.UpdateStrategySurgeThenDrain, 1, 0, "v1")
		ir.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
		ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
		objs := append(threeCohortCRs("pair-v1"),
			rolledPairingIR(patched, v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1, "v2"), ir,
			drainPod("llama", patched, "llama-"+string(patched)+"-0-default-0", "default", "pair-v2", true))
		return append(objs, pods...)
	}
	requirePatchWaits := func(objs []client.Object, why string) {
		t.Helper()
		allowed, gate, reason := setBackStart(t, setBack, noSideFirst, patched, patch, objs...)
		if allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") || !strings.Contains(reason, "the "+string(surging)+" surges") {
			t.Errorf("%s: the patch must wait under the Pairing gate for the %s's surge: allowed=%v gate=%q reason=%q", why, surging, allowed, gate, reason)
		}
	}

	// The set-back lands: the replacement stays, the old pod may leave, and
	// the patch waits.
	tradingOldPod := surgingRow("llama", surging, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2)
	objs := picture(tradingOldPod, onPairV1, onPairV2)
	if allowed, gate, reason := drainGate(t, setBack, surging, []string{secondPod}, objs...); allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Errorf("the pair-v2 replacement is the only partner of the %s, so the surge may not remove it: allowed=%v gate=%q reason=%q", patched, allowed, gate, reason)
	}
	if allowed, _, reason := drainGate(t, setBack, surging, []string{firstPod}, objs...); !allowed {
		t.Errorf("the replacement pairs with the %s on pair-v2, so the old pair-v1 pod may leave: %s", patched, reason)
	}
	requirePatchWaits(objs, "set-back, the old pod free to leave")
	if allowed, gate, reason := setBackStart(t, setBack, surgingSideFirst, patched, patch, objs...); allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Errorf("with the %s named first the patch waits behind that side's batch under the Ratio gate: allowed=%v gate=%q reason=%q", surging, allowed, gate, reason)
	}

	// The old pod's gate has closed. The row is at the drain step and its
	// serving count has not followed yet.
	oldPodLeaving := surgingRow("llama", surging, 0, "v1", "v2", workloadtypes.UpdateStepSurgeDrain, 2)
	requirePatchWaits(picture(oldPodLeaving, onPairV2), "set-back, the old pod out of rotation and still counted on its row")

	// The surging side rests on pair-v2 beside the patched side: its surge
	// back to pair-v1 is admitted and the patch waits for it.
	objs = picture(settledRow("llama", surging, 0, "v2"), onPairV2)
	if allowed, gate, reason := setBackStart(t, setBack, noSideFirst, surging, surgeStart, objs...); !allowed {
		t.Errorf("the %s's surge back keeps its pair-v2 pod serving until its replacement pairs, so it may open; held under %s: %s", surging, gate, reason)
	}
	requirePatchWaits(objs, "both sides at rest on pair-v2")

	// The pair-v1 replacement serves beside the pair-v2 pod. The drain gate
	// keeps that pod until the patched side serves pair-v1, so it still
	// counts and the patch may run.
	surgedBack := surgingRow("llama", surging, 0, "v2", "target", workloadtypes.UpdateStepSurge, 2)
	objs = picture(surgedBack, onPairV1, onPairV2)
	allowed, gate, reason := drainGate(t, setBack, surging, []string{secondPod}, objs...)
	requireHeld(t, allowed, gate, reason, "no "+string(patched)+" serves pair-v1 yet, so the pair-v2 pod stays")
	if allowed, gate, reason := setBackStart(t, setBack, noSideFirst, patched, patch, objs...); !allowed {
		t.Errorf("a %s serves pair-v1 beside the pod the drain gate keeps, so the patch may run; held under %s: %s", surging, gate, reason)
	}
}

// servingRowNotYetCounted is the status row of a single-pod Instance one
// status write after its pod came back into rotation: it names the revision
// the pod runs and counts no serving pod yet.
func servingRowNotYetCounted(component v1beta1.ComponentType, index int, hash string) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{
		Index:           int32(index),
		Phase:           v1beta1.OMENativeInstanceReady,
		RunningRevision: "llama-" + string(component) + "-" + hash,
		PodCount:        1,
	}
}

// One prefill pod patched in place beside one decode pod that surges. The
// set-back lands while the prefill pod serves pair-v2 and its status row
// does not count it yet. The patch back must wait for the decoder all the same.
func TestPairingGates_ProtocolSetBackOnOneByOne_ThePatchWaitsBeforeItsRowCountsItsPod(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	setBack := pairingISVC("pair-v1")
	oldPod, replacement := "llama-decoder-0-default-0", "llama-decoder-0-default-1"
	onPairV1 := drainPod("llama", dec, oldPod, "default", "pair-v1", true)
	onPairV2 := drainPod("llama", dec, replacement, "default", "pair-v2", true)
	picture := func(row v1beta1.OMENativeInstanceStatus, pods ...client.Object) []client.Object {
		prefill := rolledPairingIR(eng, v1beta1.UpdateStrategyInPlaceIfPossible, 1, 1, "v2")
		prefill.Status.InstanceStatuses[0] = servingRowNotYetCounted(eng, 0, "v2")
		prefill.Status.ServingReplicas, prefill.Status.ReadyReplicas = 0, 0
		decoder := rolledPairingIR(dec, v1beta1.UpdateStrategySurgeThenDrain, 1, 0, "v1")
		decoder.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
		decoder.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{row}
		objs := append(threeCohortCRs("pair-v1"), prefill, decoder,
			drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v2", true))
		return append(objs, pods...)
	}
	bothServe := picture(surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2), onPairV1, onPairV2)
	if allowed, _, reason := drainGate(t, setBack, dec, []string{oldPod}, bothServe...); !allowed {
		t.Fatalf("the replacement pairs with the prefill pod on pair-v2, so the old pair-v1 decode pod may leave: %s", reason)
	}
	for _, tc := range []struct {
		name string
		objs []client.Object
	}{
		{"both decode pods serve", bothServe},
		{"the old decode pod is out of rotation", picture(surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurgeDrain, 1), onPairV2)},
	} {
		// The pairing gate is asked alone: the budget would refuse this start
		// too, because the row that counts no pod spends it.
		allowed, reason := pairingGate(t, setBack, eng, tc.objs...).CheckPairing("llama-engine-v2", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0)
		if allowed || !strings.Contains(reason, "the decoder surges") {
			t.Errorf("%s: the prefill pod is the only partner of the pair-v2 decode pod, so its patch waits for the decoder's surge back: allowed=%v reason=%q", tc.name, allowed, reason)
		}
	}

	// A pod list that fails holds the start: the gate cannot tell whether a
	// pair serves.
	gate := ResolveGateContextWithDefaults(context.Background(), podListsFail{fakeclient.New(t, fakeclient.WithObjects(bothServe...))}, setBack, eng, GroupDefaults{})
	gate.TargetRevision = forwardTarget(setBack, eng)
	if allowed, reason := gate.CheckPairing("llama-engine-v2", workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 0); allowed || !strings.Contains(reason, "cannot list engine pods, failing closed") {
		t.Errorf("a pod list that fails must hold the start: allowed=%v reason=%q", allowed, reason)
	}
}

// podListsFail is a reader whose pod lists fail.
type podListsFail struct{ client.Reader }

func (r podListsFail) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.PodList); ok {
		return errors.New("pods are not readable")
	}
	return r.Reader.List(ctx, list, opts...)
}

// Six prefill pods patched in place, one allowed without a partner, beside
// two decode pods that surge. One prefill pod is back from its patch and its
// status row does not count it yet. Both gates must count that pod.
func TestPairingGates_ProtocolSetBack_BothGatesCountAPodItsRowDoesNotCountYet(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	setBack := pairingISVC("pair-v1")
	prefill := rolledPairingIR(eng, v1beta1.UpdateStrategyInPlaceIfPossible, 6, 1, "target", "v2", "v1", "v1", "v1", "v1")
	prefill.Status.InstanceStatuses[0] = servingRowNotYetCounted(eng, 0, "target")
	prefill.Status.ServingReplicas, prefill.Status.ReadyReplicas = 5, 5
	decoder := rolledPairingIR(dec, v1beta1.UpdateStrategySurgeThenDrain, 2, 0, "v1", "v1")
	decoder.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	decoder.Status.InstanceStatuses[0] = surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2)
	replacement := "llama-decoder-0-default-1"
	objs := append(threeCohortCRs("pair-v1"), prefill, decoder,
		drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v1", true),
		drainPod("llama", eng, "llama-engine-1-default-0", "default", "pair-v2", true),
		drainPod("llama", dec, "llama-decoder-0-default-0", "default", "pair-v1", true),
		drainPod("llama", dec, replacement, "default", "pair-v2", true),
		drainPod("llama", dec, "llama-decoder-1-default-0", "default", "pair-v1", true))
	for i := 2; i < 6; i++ {
		objs = append(objs, drainPod("llama", eng, fmt.Sprintf("llama-engine-%d-default-0", i), "default", "pair-v1", true))
	}

	if allowed, _, reason := drainGate(t, setBack, dec, []string{replacement}, objs...); !allowed {
		t.Fatalf("five prefill pods serve pair-v1 and five is the minimum, so the surge may remove its pair-v2 replacement: %s", reason)
	}
	if allowed, gate, reason := setBackStart(t, setBack, GroupDefaults{}, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); !allowed {
		t.Fatalf("the pair-v2 prefill pod loses its only partner as that replacement leaves, so its patch costs no pair and may run; held under %s: %s", gate, reason)
	}
}

// Two prefill pods patched in place, one allowed without a partner, beside
// one decoder that surges. The surge may remove its replacement, so its old
// pair-v1 pod stays, still counts, and the patch back runs at once.
func TestPairingGates_ProtocolSetBack_ASurgeThatRemovesItsReplacementKeepsItsOldPodInTheCount(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	setBack := pairingISVC("pair-v1")
	oldPod, replacement := "llama-decoder-0-default-0", "llama-decoder-0-default-1"
	decoder := rolledPairingIR(dec, v1beta1.UpdateStrategySurgeThenDrain, 1, 0, "v1")
	decoder.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	decoder.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		surgingRow("llama", dec, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2),
	}
	objs := append(threeCohortCRs("pair-v1"),
		rolledPairingIR(eng, v1beta1.UpdateStrategyInPlaceIfPossible, 2, 1, "v2", "v1"),
		decoder,
		drainPod("llama", eng, "llama-engine-0-default-0", "default", "pair-v2", true),
		drainPod("llama", eng, "llama-engine-1-default-0", "default", "pair-v1", true),
		drainPod("llama", dec, oldPod, "default", "pair-v1", true),
		drainPod("llama", dec, replacement, "default", "pair-v2", true))

	if allowed, _, reason := drainGate(t, setBack, dec, []string{replacement}, objs...); !allowed {
		t.Fatalf("the prefill may run one pod short of a partner and the pair-v1 pods keep a pair, so the surge may remove its replacement: %s", reason)
	}
	if allowed, gate, reason := setBackStart(t, setBack, GroupDefaults{}, eng, workloadtypes.UpdateStrategyInPlaceIfPossible, objs...); !allowed {
		t.Fatalf("the old pair-v1 decode pod stays and pairs with the returning prefill, so the patch may run; held under %s: %s", gate, reason)
	}
}

// Two pods that surge beside two that are rebuilt, and the protocol changes
// twice. The roll drops the first replacement, so the rebuild of the last
// pair-v1 pod must not count it. The rebuild of the pair-v2 pod may open.
func TestPairingGates_ProtocolChangedTwice_ARebuildDoesNotCountAReplacementTheRollLeavesBehind(t *testing.T) {
	t.Parallel()
	t.Run("prefill surges beside a decoder that is rebuilt", func(t *testing.T) {
		changedTwiceWalk(t, v1beta1.EngineComponent, v1beta1.DecoderComponent)
	})
	t.Run("decoder surges beside a prefill that is rebuilt", func(t *testing.T) {
		changedTwiceWalk(t, v1beta1.DecoderComponent, v1beta1.EngineComponent)
	})
}

// changedTwiceWalk asks both gates on the state the second change lands on,
// with the side that surges and the side that is rebuilt as given.
func changedTwiceWalk(t *testing.T, surging, rebuilt v1beta1.ComponentType) {
	t.Helper()
	changedTwice := pairingISVC("pair-v3")
	oldPod, replacement := "llama-"+string(surging)+"-0-default-0", "llama-"+string(surging)+"-0-default-1"
	surge := rolledPairingIR(surging, v1beta1.UpdateStrategySurgeThenDrain, 2, 1, "v1", "v1")
	surge.Spec.Lifecycle.UpdateStrategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt(1))
	surge.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		surgingRow("llama", surging, 0, "v1", "v2", workloadtypes.UpdateStepSurge, 2),
		settledRow("llama", surging, 1, "v1"),
	}
	objs := append(threeCohortCRs("pair-v3"),
		surge,
		rolledPairingIR(rebuilt, v1beta1.UpdateStrategyRecreatePod, 2, 1, "v2", "v1"),
		drainPod("llama", surging, oldPod, "default", "pair-v1", true),
		drainPod("llama", surging, replacement, "default", "pair-v2", true),
		drainPod("llama", surging, "llama-"+string(surging)+"-1-default-0", "default", "pair-v1", true),
		drainPod("llama", rebuilt, "llama-"+string(rebuilt)+"-0-default-0", "default", "pair-v2", true),
		drainPod("llama", rebuilt, "llama-"+string(rebuilt)+"-1-default-0", "default", "pair-v1", true))

	if allowed, _, reason := drainGate(t, changedTwice, surging, []string{replacement}, objs...); !allowed {
		t.Fatalf("the %s on pair-v1 keeps both old pods paired and the %s may run one pod short of a partner, so the roll may leave the pair-v2 replacement behind: %s", rebuilt, rebuilt, reason)
	}
	rebuild := func(from string) (bool, v1beta1.RolloutHoldGate, string) {
		c := fakeclient.New(t, fakeclient.WithObjects(objs...))
		return EvaluateUpdateGate(context.Background(), c, changedTwice, rebuilt, "llama-"+string(rebuilt)+"-"+from, forwardTarget(changedTwice, rebuilt), nil, GroupDefaults{}, workloadtypes.UpdateStrategyRecreatePod, 0, 0)
	}
	if allowed, gate, reason := rebuild("v1"); allowed || gate != v1beta1.RolloutHoldGatePairing || !strings.Contains(reason, "would leave no pairable serving engine+decoder pair") {
		t.Errorf("the last pair-v1 %s must not be rebuilt on the strength of a replacement that is leaving: allowed=%v gate=%q reason=%q", rebuilt, allowed, gate, reason)
	}
	if allowed, gate, reason := rebuild("v2"); !allowed && gate == v1beta1.RolloutHoldGatePairing {
		t.Errorf("the pair-v2 %s has no partner to lose, so its rebuild may open; held under the Pairing gate: %s", rebuilt, reason)
	}
}
