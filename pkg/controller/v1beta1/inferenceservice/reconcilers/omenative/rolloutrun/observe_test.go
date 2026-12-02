package rolloutrun

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/rolloutpolicy"
)

// policyReadCounter counts the RolloutPolicy reads that reach a reader.
type policyReadCounter struct {
	client.Reader
	policyGets int
}

func (r *policyReadCounter) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.RolloutPolicy); ok {
		r.policyGets++
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

func refCanaryISVC() *v1beta1.InferenceService {
	return isvcFixture(v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		PolicyRef:  &v1beta1.RolloutPolicyRef{Name: "canary-std-v1", Progression: v1beta1.RolloutProgressionCanary},
	})
}

func fakeClient(t *testing.T, objects ...runtime.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objects...).Build()
}

func policyDigest(t *testing.T, policy *v1beta1.RolloutPolicy) string {
	t.Helper()
	d, err := rolloutpolicy.PortableDigest(&policy.Spec)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// laggingCache is a cache still serving the stale body of a policy whose
// live object already carries the new one.
func laggingCache(t *testing.T, isvc *v1beta1.InferenceService) (Inputs, *v1beta1.RolloutPolicy, *v1beta1.RolloutPolicy) {
	t.Helper()
	stale := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns", Generation: 1},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryBody(50, 100)},
	}
	live := stale.DeepCopy()
	live.Generation = 2
	live.Spec.Canary = canaryBody(25, 50, 100)
	in := Inputs{
		Client:         fakeClient(t, isvc, stale),
		Reader:         fakeClient(t, irFixture(oldRev, newRev), live),
		ISVC:           isvc,
		Now:            time.Unix(1000, 0),
		FeatureEnabled: true,
	}
	return in, stale, live
}

func TestOpenPinsTheLivePolicyBodyWhenTheCacheLags(t *testing.T) {
	isvc := refCanaryISVC()
	in, stale, live := laggingCache(t, isvc)

	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.Opened || out.Parked {
		t.Fatalf("the run must open, got %+v", out)
	}
	recorded := isvc.Status.Rollout.ActiveRun.Plan.Groups[0]
	if recorded.PortableDigest != policyDigest(t, live) || recorded.PortableDigest == policyDigest(t, stale) {
		t.Fatalf("recorded digest %s, want the live body's %s (stale %s)", recorded.PortableDigest, policyDigest(t, live), policyDigest(t, stale))
	}
	if recorded.PolicyGeneration != live.Generation || len(recorded.Group.Canary.Steps) != 3 {
		t.Fatalf("recorded provenance and body must be the live policy's, got %+v", recorded)
	}
	// The set handed back is the cached reading, and the executors still see
	// the live body on this pass because the view reads the record.
	if out.Policies.ByName[stale.Name].Generation != stale.Generation {
		t.Fatalf("the per-pass set is the cached reading, got %+v", out.Policies.ByName[stale.Name])
	}
	if g := rollout.CanaryGroupFor(isvc, out.Policies, v1beta1.EngineComponent); g == nil || len(g.Canary.Steps) != 3 {
		t.Fatalf("the view must read the record while the run is open, got %+v", g)
	}
}

func TestRepinPinsTheLivePolicyBodyWhenTheCacheLags(t *testing.T) {
	isvc := refCanaryISVC()
	in, stale, live := laggingCache(t, isvc)
	// Open from the stale body: the live reader serves it too at first.
	liveReader := in.Reader
	in.Reader = fakeClient(t, irFixture(oldRev, newRev), stale)
	if _, err := Reconcile(context.Background(), in); err != nil {
		t.Fatal(err)
	}
	if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest; got != policyDigest(t, stale) {
		t.Fatalf("precondition: the run records the stale body, got %s", got)
	}

	in.Reader = liveReader
	isvc.Annotations = map[string]string{constants.RolloutRepinAnnotation: "now"}
	out, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	if !out.StateChanged {
		t.Fatalf("the plan reread must replace the plan, got %+v", out)
	}
	if got := isvc.Status.Rollout.ActiveRun.Plan.Groups[0].PortableDigest; got != policyDigest(t, live) {
		t.Fatalf("reread digest %s, want the live body's %s", got, policyDigest(t, live))
	}
}

func TestPassesThatPinNothingReadNoLivePolicy(t *testing.T) {
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-std-v1", Namespace: "ns", Generation: 1},
		Spec:       v1beta1.RolloutPolicySpec{Canary: canaryBody(50, 100)},
	}
	t.Run("the open reads the policy live once", func(t *testing.T) {
		isvc := refCanaryISVC()
		in := testInputs(t, isvc, irFixture(oldRev, newRev), policy.DeepCopy())
		counter := &policyReadCounter{Reader: in.Reader}
		in.Reader = counter
		if out, err := Reconcile(context.Background(), in); err != nil || !out.Opened {
			t.Fatalf("open: %v %+v", err, out)
		}
		if counter.policyGets != 1 {
			t.Fatalf("the open reads the recorded policy live once, got %d reads", counter.policyGets)
		}
	})
	t.Run("an open run that moved nothing", func(t *testing.T) {
		isvc := refCanaryISVC()
		in := testInputs(t, isvc, irFixture(oldRev, newRev), policy.DeepCopy())
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		counter := &policyReadCounter{Reader: in.Reader}
		in.Reader = counter
		if _, err := Reconcile(context.Background(), in); err != nil {
			t.Fatal(err)
		}
		if counter.policyGets != 0 {
			t.Fatalf("a pass that records nothing must not read policies live, got %d reads", counter.policyGets)
		}
		if got := isvc.Status.Rollout.Groups[0].ObservedDigest; got != policyDigest(t, policy) {
			t.Fatalf("the resolution view is served from the cache, got %q", got)
		}
	})
	t.Run("no run and nothing diverged", func(t *testing.T) {
		isvc := refCanaryISVC()
		in := testInputs(t, isvc, irFixture(oldRev, oldRev), policy.DeepCopy())
		counter := &policyReadCounter{Reader: in.Reader}
		in.Reader = counter
		out, err := Reconcile(context.Background(), in)
		if err != nil || out.Opened || v1beta1.RolloutRunActive(isvc) {
			t.Fatalf("settled: %v %+v", err, out)
		}
		if counter.policyGets != 0 {
			t.Fatalf("a settled pass must not read policies live, got %d reads", counter.policyGets)
		}
		// The executors' view still resolves the reference, from the cache.
		if g := rollout.CanaryGroupFor(isvc, out.Policies, v1beta1.EngineComponent); g == nil || len(g.Canary.Steps) != 2 {
			t.Fatalf("the view must resolve the reference through the cached set, got %+v", g)
		}
	})
}

// A replica's templates determine whether its observation is current.

func TestNoRunReadsFreshnessOffTheTemplatesNotTheGeneration(t *testing.T) {
	rewritten := withTemplateHash(divergedIR(oldRev, newRev), "templates-2", "templates-2")
	desired := int32(4)
	rewritten.Spec.Replicas = &desired
	rewritten.Generation, rewritten.Status.ObservedGeneration = 4, 1
	isvc := isvcFixture(inlineBlueGreen())
	if out := pass(t, isvc, rewritten); !out.Opened || !v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("scaling from 2 to 4 with the same templates should open the run, got %+v active=%v",
			out, v1beta1.RolloutRunActive(isvc))
	}

	retemplated := withTemplateHash(divergedIR(oldRev, newRev), "templates-3", "templates-2")
	retemplated.Generation, retemplated.Status.ObservedGeneration = 3, 3
	isvc = isvcFixture(inlineBlueGreen())
	out := pass(t, isvc, retemplated)
	if out.RequeueAfter != shortRequeue || out.Opened || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("expected the run to wait for the new templates, got %+v active=%v",
			out, v1beta1.RolloutRunActive(isvc))
	}
	if planReady(isvc) != nil {
		t.Fatalf("a pass waiting on a stale replica wrote RolloutPlanReady %+v", planReady(isvc))
	}
}

// Each run keeps its own identifier from opening through closure.

// The run id names one run in every event and in status.rollout. Two runs
// of one service never share it, whatever the clock does between the close
// of one run and the open of the next.

// rejectAndResume plays one rollback and one resume of an inline canary
// toward newRev with the clock at rest: the unit rejects the revision and
// the open run closes RolledBack; then the operator resumes, the canary
// layer clears the rejection and starts the unit again, and a run toward
// the same revision under the same plan opens in the same second. It
// returns the id of the run that closed and the id of the run that opened.
func rejectAndResume(t *testing.T, isvc *v1beta1.InferenceService) (closed, opened string) {
	t.Helper()
	closed = isvc.Status.Rollout.ActiveRun.RunID
	setEngineUnit(isvc, v1beta1.RolloutPhaseRolledBack, &v1beta1.CanaryStatus{
		CurrentStep:            1,
		RolledBackRevisionHash: hashOf(t, newRev),
		StableRevisionHash:     hashOf(t, oldRev),
	})
	if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("the rollback must close the run: %+v", out)
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunRolledBack {
		t.Fatalf("lastRun = %+v, want RolledBack", last)
	}
	setEngineUnit(isvc, v1beta1.RolloutPhasePending, &v1beta1.CanaryStatus{})
	if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
		t.Fatalf("the resume must open a run toward the revision again: %+v", out)
	}
	return closed, isvc.Status.Rollout.ActiveRun.RunID
}

func TestARunOpenedInTheSecondItsPredecessorClosedCarriesADifferentID(t *testing.T) {
	isvc, _ := openInlineCanary(t)
	first, second := rejectAndResume(t, isvc)
	if second == first {
		t.Fatalf("the run opened on the resume carries the id of the run the rollback closed: %s", first)
	}
	// A second rollback and resume in the same second: the three runs are
	// three names.
	if _, third := rejectAndResume(t, isvc); third == first || third == second {
		t.Fatalf("the third run shares an id with an earlier one: %s %s %s", first, second, third)
	}
}

func TestARunIDIsMadeOnceAndTheCloseRecordsIt(t *testing.T) {
	isvc, ir := openInlineCanary(t)
	id := isvc.Status.Rollout.ActiveRun.RunID
	// Every pass builds a fresh client over the status the last pass left,
	// as a manager that restarted would; a later pass reads the id from
	// status and makes no second one.
	if out := passAt(t, isvc, time.Unix(1060, 0), ir); out.Opened || isvc.Status.Rollout.ActiveRun.RunID != id {
		t.Fatalf("a pass over the open run changed its id: %+v %s -> %s", out, id, isvc.Status.Rollout.ActiveRun.RunID)
	}
	closed, opened := rejectAndResume(t, isvc)
	if closed != id {
		t.Fatalf("the run closed under id %s, want %s", closed, id)
	}
	if last := isvc.Status.Rollout.LastRun; last.RunID != id {
		t.Fatalf("lastRun.runID = %q, want the closed run's id %s", last.RunID, id)
	}
	// The record survives the API round trip, so the next open folds it
	// after a restart as well as within one pass.
	raw, err := json.Marshal(isvc.Status.Rollout)
	if err != nil {
		t.Fatal(err)
	}
	var stored v1beta1.RolloutStatus
	if err := json.Unmarshal(raw, &stored); err != nil {
		t.Fatal(err)
	}
	if stored.LastRun.RunID != id || stored.ActiveRun.RunID != opened {
		t.Fatalf("stored run ids = %q (closed) %q (open), want %q %q", stored.LastRun.RunID, stored.ActiveRun.RunID, id, opened)
	}
}
