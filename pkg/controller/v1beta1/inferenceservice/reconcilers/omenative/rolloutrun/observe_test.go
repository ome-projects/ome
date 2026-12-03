package rolloutrun

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	testutil "sigs.k8s.io/ome/pkg/utils/testing"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"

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

func TestPushAfterAReferencedCanaryFinishes(t *testing.T) {
	engine := v1beta1.EngineComponent
	target := v1beta1.RolloutRunTarget{Component: engine, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)}
	isvc := finishedCanaryRun(t, inlineCanary(), engine, newRev, target)
	replica := twoEnginesServingAtPush()
	replica.Name = "pool-a"
	isvc.Spec.Engine = nil
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{replica.Name}}
	record := isvc.Status.Components[engine].Canary
	record.StableRevisionHash = target.StableRevision
	setEngineUnit(isvc, v1beta1.RolloutPhasePromoting, record)

	if out := pass(t, isvc, replica); out.Opened || out.FinishedCanary == nil {
		t.Fatalf("two engines serve version 2 (%s), last run=%+v next run=%+v; version 1 was %s",
			target.Revision, isvc.Status.Rollout.LastRun, isvc.Status.Rollout.ActiveRun, target.StableRevision)
	}
	requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
	setEngineUnit(isvc, v1beta1.RolloutPhaseStable, record)
	if out := pass(t, isvc, replica); !out.Opened {
		t.Fatalf("the next pass did not open version 3: %+v", out)
	}
	requireTarget(t, requirePinned(t, isvc).TargetRevisions, engine, hashOf(t, thirdRev), target.Revision)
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

func TestReferencedCutoverWaitsForTheDefaultInstance(t *testing.T) {
	engine := v1beta1.EngineComponent
	isvc := isvcFixture(inlineCanary())
	isvc.Spec.Engine = nil
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}}
	replica := irFixture(newRev, thirdRev)
	replica.Name = "pool-a"
	replica.Spec.Component = engine
	replica.Spec.ModelRef = &v1beta1.ModelRef{Name: "example-model"}
	in := testInputs(t, isvc, replica)
	if err := in.Reader.Get(t.Context(), client.ObjectKeyFromObject(replica), replica); err != nil {
		t.Fatal(err)
	}
	state, err := memberServesCutover(t.Context(), in, engine, hashOf(t, newRev), replica.ResourceVersion, nil)
	if err != nil || state != cutoverIncomplete {
		t.Fatalf("zero serving instances in a rollout that needs one: state=%v, want incomplete, err=%v", state, err)
	}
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

func TestCanaryCutoverWithAnOwnerReplica(t *testing.T) {
	count := 0
	for _, row := range testutil.Combinations("inline reference", "nil 0 1 2", "default allow-zero", "fresh stale", "0 1 2", "no-old-pod old-pod") {
		count++
		form, countField, placement, fresh, serving, oldPod := row[0], row[1], row[2], row[3], row[4], row[5]
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			want := "retain-v1"
			minimum := 1
			if countField != "nil" {
				minimum, _ = strconv.Atoi(countField)
			}
			if form == "reference" && minimum == 0 && placement == "default" {
				minimum = 1
			}
			served, _ := strconv.Atoi(serving)
			if fresh == "stale" {
				want = "wait"
			} else if served >= minimum && oldPod == "no-old-pod" {
				want = "close-v2"
			}
			if got := nextStableRevision(t, cutoverInputs(t, row)); got != want {
				t.Errorf("next stable revision: got %s, want %s", got, want)
			}
		})
	}
	if count != 192 {
		t.Fatalf("ran %d cases, want 192", count)
	}
}

func cutoverInputs(t *testing.T, row []string) Inputs {
	form, count, placement, fresh, served, oldPod := row[0], row[1], row[2], row[3], row[4], row[5]
	e := v1beta1.EngineComponent
	group := inlineCanary(100)
	svc := v1beta1testing.ReferencingService("pool-a", "")
	name := "pool-a"
	if form == "inline" {
		svc.Spec.ReplicaRefs = nil
		svc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}}
		name = svc.Name + "-engine"
	}
	svc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}
	v1, v2, v3 := "aaaaaaaa", "bbbbbbbb", "cccccccc"
	rec := &v1beta1.CanaryStatus{CurrentStep: 1, ObservedTrafficWeight: 100, StableRevisionHash: v1, CanaryRevisionHash: v2}
	svc.Status.Components[e] = v1beta1.ComponentStatusSpec{RolloutPhase: v1beta1.RolloutPhasePromoting, Canary: rec}
	run := &v1beta1.RolloutRun{
		RunID:           "run-2",
		TargetRevisions: []v1beta1.RolloutRunTarget{{Component: e, Revision: v2, StableRevision: v1}},
		Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: group}}},
	}
	svc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: run}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: svc.Namespace, UID: "engine", Generation: 2}}
	ir.Spec.Component = e
	if count != "nil" {
		n, _ := strconv.Atoi(count)
		ir.Spec.Replicas = ptr.To(int32(n))
	}
	if placement == "allow-zero" {
		ir.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{
			PlanID: "plan", SourceUID: "source", ClusterUID: "member", Revision: 1,
			ReplicaFloors: []v1beta1.PlacementComponentFloor{{Component: e, Replicas: 0}},
		}
	}
	ir.Status.CurrentRevision = name + "-" + v2
	ir.Status.UpdateRevision = name + "-" + v3
	ir.Status.ObservedGeneration = 2
	if fresh == "stale" {
		ir.Status.ObservedGeneration = 1
	}
	n, _ := strconv.Atoi(served)
	ir.Status.Replicas = int32(n)
	for i := 0; i < n; i++ {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: int32(i), Phase: v1beta1.OMENativeInstanceReady, RunningRevision: ir.Status.CurrentRevision,
			PodCount: 1, ReadyPodCount: 1, ServingPodCount: 1,
		})
	}
	objects := []runtime.Object{ir}
	if oldPod == "old-pod" {
		prefix := name
		if form == "inline" {
			prefix = svc.Name
		}
		objects = append(objects, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name: "old-0", Namespace: svc.Namespace,
				Labels: map[string]string{
					constants.InferenceServicePodLabelKey: prefix,
					constants.OMEComponentLabel:           string(e),
					query.LabelManagedBy:                  query.ManagedByOMENative,
					query.LabelRevisionHash:               v1,
				},
			},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		})
	}
	return testInputs(t, svc, objects...)
}

func nextStableRevision(t *testing.T, in Inputs) string {
	svc := in.ISVC
	e := v1beta1.EngineComponent
	result, err := Reconcile(t.Context(), in)
	if err != nil {
		return "error " + err.Error()
	}
	closed := result.FinishedCanary != nil
	if closed {
		cs := svc.Status.Components[e]
		cs.RolloutPhase = v1beta1.RolloutPhaseStable
		svc.Status.Components[e] = cs
		_, err = Reconcile(t.Context(), in)
		if err != nil {
			return "next run error " + err.Error()
		}
	}
	active := svc.Status.Rollout.ActiveRun
	if active == nil {
		return fmt.Sprintf("no active run after close=%v", closed)
	}
	if active.RunID == "run-2" && !closed {
		return "wait"
	}
	for _, target := range active.TargetRevisions {
		if target.Component != e || target.Revision != "cccccccc" {
			continue
		}
		switch {
		case closed && target.StableRevision == "bbbbbbbb":
			return "close-v2"
		case !closed && target.StableRevision == "aaaaaaaa":
			return "retain-v1"
		default:
			return fmt.Sprintf("closed=%v stable=%s", closed, target.StableRevision)
		}
	}
	return fmt.Sprintf("unclassified closed=%v active=%+v", closed, active)
}
