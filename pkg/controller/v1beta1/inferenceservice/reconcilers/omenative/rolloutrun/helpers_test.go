package rolloutrun

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// A replica's templates determine whether its observation is current.

// withTemplateHash records which templates the service requested and which the replica observed.
func withTemplateHash(ir *v1beta1.InferenceReplica, specHash, statusHash string) *v1beta1.InferenceReplica {
	ir.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: specHash}
	ir.Status.ObservedTemplateHash = statusHash
	return ir
}

// A change to one group member preserves the other member's target.

// A rollingUpdate group whose members change one at a time. The run records
// every member: a changed one at its new target, an unchanged one at the
// revision it already runs. The run closes once every member rests on its
// record, which an unchanged member does from the start.

const (
	decoderRev    = "llm-a-decoder-dddddddd"
	decoderNewRev = "llm-a-decoder-eeeeeeee"
)

func pdRollingGroup() v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{
		Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		RollingUpdate: &v1beta1.GroupRollingUpdate{},
	}
}

// decoderIR is the decoder's replica at the given revision pair and counters.
func decoderIR(current, target string, replicas, updated int32) *v1beta1.InferenceReplica {
	ir := namedIR("llm-a-decoder", current, target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = replicas, updated
	return ir
}

// Rollout tests share service, replica and revision fixtures.

const (
	oldRev = "llm-a-engine-aaaaaaaa"
	newRev = "llm-a-engine-bbbbbbbb"
)

func canaryBody(steps ...int32) *v1beta1.GroupCanary {
	c := &v1beta1.GroupCanary{}
	for _, traffic := range steps {
		capacity := intstr.FromString("100%")
		if traffic < 100 {
			capacity = intstr.FromString("50%")
		}
		c.Steps = append(c.Steps, v1beta1.RolloutGroupStep{Capacity: capacity, Traffic: traffic})
	}
	return c
}

func isvcFixture(group v1beta1.RolloutGroup) *v1beta1.InferenceService {
	one := 1
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a", Namespace: "ns"},
		Spec: v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &one}},
			Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}},
		},
	}
}

// irFixture publishes a consistent IR snapshot; target != current is the
// divergence that opens a run.
func irFixture(current, target string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llm-a-engine", Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
		},
	}
}

func testInputs(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) Inputs {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	// Seed the ISVC itself so annotation consumption (a live Update) works,
	// and read it back so the local pointer carries the server's resource
	// version.
	c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(append([]runtime.Object{isvc}, objects...)...).Build()
	status := isvc.Status.DeepCopy()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), isvc); err != nil {
		t.Fatal(err)
	}
	isvc.Status = *status
	return Inputs{
		Client:         c,
		Reader:         c,
		ISVC:           isvc,
		Now:            time.Unix(1000, 0),
		FeatureEnabled: true,
		BoundProviders: map[string]struct{}{"cluster-prometheus": {}},
	}
}

func planReady(isvc *v1beta1.InferenceService) *apis.Condition {
	return isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition))
}

func hashOf(t *testing.T, revName string) string {
	t.Helper()
	h := query.RevisionFromName(revName).Hash()
	if h == "" {
		t.Fatalf("revision %q has no hash", revName)
	}
	return h
}

func namedIR(name, current, target string) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", Generation: 1},
		Status: v1beta1.InferenceReplicaStatus{
			ObservedGeneration: 1,
			CurrentRevision:    current,
			UpdateRevision:     target,
		},
	}
}

// Rollout tests share fixtures for a service without an active run.

// Fixtures shared by the run machine's state tests: one run-layer pass over a
// service and the objects it reads, with the status carried forward the way
// the controller's flush carries it, and the small shapes each case starts
// from (a settled or diverged replica, an inline or referenced group, a
// canary record in one of its states).

const (
	thirdRev   = "llm-a-engine-cccccccc"
	policyName = "canary-std-v1"
)

// passWith runs one pass over isvc with a fresh client holding objects,
// after mutate adjusted the inputs, and returns the outcome with the events
// the pass emitted. isvc carries the resulting status forward.
func passWith(t *testing.T, isvc *v1beta1.InferenceService, mutate func(*Inputs), objects ...runtime.Object) (Outcome, []string) {
	t.Helper()
	isvc.ResourceVersion = ""
	in := testInputs(t, isvc, objects...)
	recorder := record.NewFakeRecorder(16)
	in.Recorder = recorder
	if mutate != nil {
		mutate(&in)
	}
	active := v1beta1.ActiveRolloutRunID(isvc)
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	ReportCompletion(recorder, active, isvc)
	close(recorder.Events)
	var events []string
	for e := range recorder.Events {
		events = append(events, e)
	}
	return out, events
}

func pass(t *testing.T, isvc *v1beta1.InferenceService, objects ...runtime.Object) Outcome {
	t.Helper()
	out, _ := passWith(t, isvc, nil, objects...)
	return out
}

// passAt is pass with the clock set, for rows that compare timestamps.
func passAt(t *testing.T, isvc *v1beta1.InferenceService, now time.Time, objects ...runtime.Object) Outcome {
	t.Helper()
	out, _ := passWith(t, isvc, func(in *Inputs) { in.Now = now }, objects...)
	return out
}

func inlineBlueGreen() v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}}
}

func inlineCanary(steps ...int32) v1beta1.RolloutGroup {
	if len(steps) == 0 {
		steps = []int32{10, 100}
	}
	return v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Canary: canaryBody(steps...)}
}

// divergedIR is a replica whose target moved off its current revision with
// no Instance rolled yet.
func divergedIR(current, target string) *v1beta1.InferenceReplica {
	ir := irFixture(current, target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = 2, 0
	return ir
}

func setEngineUnit(isvc *v1beta1.InferenceService, phase v1beta1.RolloutPhase, cs *v1beta1.CanaryStatus) {
	if isvc.Status.Components == nil {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	engine := isvc.Status.Components[v1beta1.EngineComponent]
	engine.RolloutPhase = phase
	engine.Canary = cs
	isvc.Status.Components[v1beta1.EngineComponent] = engine
}

// An open run follows changes to the requested revisions and the rollout plan.

// openInlineCanary opens a fresh run over an inline canary group.
func openInlineCanary(t *testing.T) (*v1beta1.InferenceService, *v1beta1.InferenceReplica) {
	t.Helper()
	isvc, ir := isvcFixture(inlineCanary()), divergedIR(oldRev, newRev)
	if out := pass(t, isvc, ir); !out.Opened || out.Adopted {
		t.Fatalf("fixture: %+v, want a fresh open", out)
	}
	return isvc, ir
}
