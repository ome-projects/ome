package workload_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ktypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/scaling"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/evidence"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils"
)

// Fixtures for tests that call the workload package.

// revisionWithPodSpec is a ControllerRevision whose payload records spec as
// its pod template: the baseline an in-place start's diff is judged against.
func revisionWithPodSpec(t testing.TB, name, ns string, spec *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(revision.DataPayload{PodSpec: spec})
	if err != nil {
		t.Fatalf("marshal revision payload: %v", err)
	}
	cr := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}
	cr.Data.Raw = raw
	return cr
}

// Fixtures shared with the escalation package's tests.

func intOrStringInt(v int) *intstr.IntOrString {
	x := intstr.FromInt(v)
	return &x
}

// singleInstancePlan returns a ComponentPlan whose desired pod count for
// instance idx is pods — the count (ComponentPlan.DesiredPodsFor) the pass
// derives disposable-vs-gang routing from.
func singleInstancePlan(idx, pods int32) workloadtypes.ComponentPlan {
	return workloadtypes.ComponentPlan{
		Instances: []workloadtypes.InstancePlan{{Index: idx, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: pods}}}},
	}
}

func escalationFixture(insts []workloadtypes.InstanceStatus) (workloadtypes.ReconcileInput, *escalationRecorder) {
	rec := &escalationRecorder{store: append([]workloadtypes.InstanceStatus(nil), insts...)}
	input := workloadtypes.ReconcileInput{
		MutateInstance: func(_ context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
			for i := range rec.store {
				if rec.store[i].Index == idx {
					mutate(&rec.store[i])
					return nil
				}
			}
			return nil
		},
		MutateRetryBlock: func(_ context.Context, rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
			b := workloadtypes.RetryBlock{TargetRevision: rev}
			mutate(&b)
			rec.blocks = append(rec.blocks, b)
			return nil
		},
		WarnInstanceFailed: func(_ int32, _, reason string) {
			rec.warns = append(rec.warns, reason)
		},
	}
	input.ObservedState.InstanceStatuses = append([]workloadtypes.InstanceStatus(nil), insts...)
	return input, rec
}

// escalationFixture wires a ReconcileInput whose MutateInstance applies
// the callback to the local store and whose WarnInstanceFailed /
// MutateRetryBlock record their calls.
type escalationRecorder struct {
	store  []workloadtypes.InstanceStatus
	warns  []string
	blocks []workloadtypes.RetryBlock
}

const probeMessage = "containers with unready status: [main]"

// runningNotReadyPod builds the limbo shape: phase Running, every
// container started, ContainersReady=False with the kubelet's own reason
// and message.
func runningNotReadyPod(name string, since time.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.NewTime(since.Add(-time.Minute)),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.ContainersReady,
				Status:             corev1.ConditionFalse,
				Reason:             evidence.ReasonContainersNotReady,
				Message:            probeMessage,
				LastTransitionTime: metav1.NewTime(since),
			}},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				Ready: false,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

// servingPod builds a pod that is ContainersReady AND carries the
// ome.io/serving readiness gate — a pod in the load-balancer rotation.
func servingPod(name string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.NewTime(time.Now().Add(-time.Hour)),
		},
		Status: corev1.PodStatus{
			Conditions: []corev1.PodCondition{
				{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
				{Type: "ome.io/serving", Status: corev1.ConditionTrue},
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
			ContainerStatuses: []corev1.ContainerStatus{{
				Name:  "main",
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}},
		},
	}
}

const (
	gangFailedMessage      = "PodGroup svc-engine-0 reported phase Failed: 2 of 2 members failed"
	gangConflictMessage    = "PodGroup svc-engine-0 is controlled by StatefulSet/legacy, not by this owner"
	gangTerminatingMessage = "PodGroup svc-engine-0 is terminating; the gang is announced again once it is collected"
)

// gangObservations wires one Instance's PodGroup classification into the
// reconcile input, the way the PodGroup pass does before the dispatcher.
func gangObservations(idx int32, state workloadtypes.GangState, message string) *workloadtypes.GangObservations {
	g := workloadtypes.NewGangObservations()
	g.Record(idx, workloadtypes.GangObservation{Name: "svc-engine-0", State: state, Message: message})
	return g
}

const (
	gangPairSource = "llama-70b-engine-priorrev"
	gangPairTarget = "llama-70b-engine-targetrv"
)

// gangSurgePair is the source (index 0, Step=Surge, pinned to the marker)
// and the replacement gang's marker at markerIndex running markerStep.
func gangSurgePair(now time.Time, markerIndex int32, markerStep string) []workloadtypes.InstanceStatus {
	return []workloadtypes.InstanceStatus{
		{
			Index:           0,
			Incarnation:     1,
			Phase:           workloadtypes.InstancePhaseUpdating,
			PodCount:        2,
			RunningRevision: gangPairSource,
			TargetRevision:  gangPairTarget,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           workloadtypes.UpdateStepSurge,
				SurgeIndex:     &markerIndex,
				TargetRevision: gangPairTarget,
				StartedAt:      metav1.NewTime(now.Add(-time.Minute)),
				Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
			},
		},
		{
			Index:          markerIndex,
			Incarnation:    1,
			Phase:          workloadtypes.InstancePhaseCreating,
			PodCount:       2,
			TargetRevision: gangPairTarget,
			Operation: &workloadtypes.InstanceOperation{
				Type:           workloadtypes.InstanceOperationUpdate,
				Step:           markerStep,
				TargetRevision: gangPairTarget,
				StartedAt:      metav1.NewTime(now.Add(-time.Minute)),
				Deadline:       metav1.NewTime(now.Add(30 * time.Minute)),
			},
		},
	}
}

// rollInFlight is one Instance with an update already stamped on it, at
// the step the caller names.
func rollInFlight(idx int32, step string, incarnation int64, deadline time.Time) workloadtypes.InstanceStatus {
	return workloadtypes.InstanceStatus{
		Index:           idx,
		Incarnation:     incarnation,
		Phase:           workloadtypes.InstancePhaseUpdating,
		PodCount:        1,
		RunningRevision: "prior-rev",
		Operation: &workloadtypes.InstanceOperation{
			ID:             "update-" + step,
			Type:           workloadtypes.InstanceOperationUpdate,
			Step:           step,
			TargetRevision: updateTarget().Name,
			Deadline:       metav1.NewTime(deadline),
		},
	}
}

// surgeSourceRow is the source half of a gang surge at step: Updating,
// pinned to the replacement gang under SurgeIndex, with the target
// revision the attempt is committed to.
func surgeSourceRow(now time.Time, step string, markerIndex int32) []workloadtypes.InstanceStatus {
	rows := gangSurgePair(now, markerIndex, workloadtypes.UpdateStepGangSurgeTarget)
	rows[0].Operation.Step = step
	return rows
}

// recordRetryBlockRemovals wires a recording MutateRetryBlock that
// captures the revision of every Remove disposition.
func recordRetryBlockRemovals(input *workloadtypes.ReconcileInput) *[]string {
	removed := &[]string{}
	input.MutateRetryBlock = func(_ context.Context, rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
		b := workloadtypes.RetryBlock{TargetRevision: rev}
		if mutate(&b) == workloadtypes.RetryBlockRemove {
			*removed = append(*removed, rev)
		}
		return nil
	}
	return removed
}

const schedulerMessage = "0/3 nodes are available: 3 Insufficient nvidia.com/gpu"

// unschedulablePod builds a Pending pod the scheduler has ruled out,
// carrying the scheduler's own message and the moment it did so.
func unschedulablePod(name string, since time.Time) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.NewTime(since.Add(-time.Minute)),
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
			Conditions: []corev1.PodCondition{{
				Type:               corev1.PodScheduled,
				Status:             corev1.ConditionFalse,
				Reason:             workloadtypes.WaitingReasonUnschedulable,
				Message:            schedulerMessage,
				LastTransitionTime: metav1.NewTime(since),
			}},
		},
	}
}

// neverReadyPath is a readiness path the kubelet model never serves: a
// pod whose runner probes it runs without ever turning Ready.
const neverReadyPath = "/never-ready"

// probesNeverReadyPath reports whether a container of pod aims its
// readiness probe at neverReadyPath.
func probesNeverReadyPath(pod *corev1.Pod) bool {
	for _, c := range pod.Spec.Containers {
		if p := c.ReadinessProbe; p != nil && p.HTTPGet != nil && p.HTTPGet.Path == neverReadyPath {
			return true
		}
	}
	return false
}

// allocationReading is what one measured call allocated: heap objects and
// bytes.
type allocationReading struct {
	allocs, bytes uint64
}

// measureCall runs run once and reads what it allocated, the way
// testing.AllocsPerRun reads a call: on one scheduler thread, with the heap
// collected first. Another goroutine can add to a reading, never take from
// it, so the smallest of several readings over fresh fixtures is the
// call's own.
func measureCall(run func() error) (allocationReading, error) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	return readCall(run)
}

// readCall reads what one run allocates: heap objects and bytes.
func readCall(run func() error) (allocationReading, error) {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := run()
	runtime.ReadMemStats(&after)
	return allocationReading{allocs: after.Mallocs - before.Mallocs, bytes: after.TotalAlloc - before.TotalAlloc}, err
}

// Reading instance status and serving counts from pods.

var benchmarkObservationRows []types.InstanceStatus

func observationPod(name, node string, ready, serving, gated bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       corev1.PodSpec{NodeName: node},
	}
	if ready {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.ContainersReady, Status: corev1.ConditionTrue,
		})
	}
	if serving {
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: podreadiness.ConditionType, Status: corev1.ConditionTrue,
		})
	}
	if ready && serving {
		// The kubelet folds a satisfied gate into the pod's Ready condition.
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
			Type: corev1.PodReady, Status: corev1.ConditionTrue,
		})
	}
	if gated {
		pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example-gate"}}
	}
	return pod
}

// fleetPublicationCase is one pass's publication over a fleet: the name the
// benchmark and the allocation golden share, and the pass.
type fleetPublicationCase struct {
	name string
	run  func(testing.TB)
}

// fleetPublicationCases run the publication, the pass that converts the
// decoded rows, reads each against its pods and writes the published phase
// and the counters, at the benchmark's largest shapes, 4,000 single-pod
// Instances and 160 gangs of one leader and seven workers, and at a quarter
// of the largest, 1,000 single-pod Instances, every pod serving and in
// rotation. Each shape runs over rows with no readySince (uniform) and over
// rows each carrying its own (readySince), as a replica at rest stores them.
func fleetPublicationCases() []fleetPublicationCase {
	shapes := []struct {
		name            string
		instances, pods int
	}{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
	}
	rowSets := []struct {
		name string
		rows func(int) []v1beta1.OMENativeInstanceStatus
	}{
		{name: "uniform", rows: irstatustest.UniformRows},
		{name: "readySince", rows: irstatustest.ReadySinceRows},
	}
	var cases []fleetPublicationCase
	for _, s := range shapes {
		byIdx := fleetPods(s.instances, s.pods)
		pods := workload.NewCachedSelectorPodObservation(nil, byIdx)
		available := make(map[string]struct{}, s.instances*s.pods)
		desired := make(map[int32]int32, s.instances)
		for index, set := range byIdx {
			desired[index] = int32(s.pods)
			for _, pod := range set {
				available[pod.Name] = struct{}{}
			}
		}
		plan := testfixture.PlanWithDesiredPods(desired)
		for _, rowSet := range rowSets {
			stored := rowSet.rows(s.instances)
			for i := range stored {
				stored[i].PodCount, stored[i].ServingPodCount, stored[i].AvailablePodCount = int32(s.pods), int32(s.pods), int32(s.pods)
			}
			cases = append(cases, fleetPublicationCase{name: s.name + "/" + rowSet.name + "/publication", run: func(tb testing.TB) {
				observation, err := workload.NewOwnedPublicationObservation(
					v1beta1convert.InstanceStatusSliceToWorkload(stored), pods, available, status.AvailabilityWindow{})
				if err != nil {
					tb.Fatal(err)
				}
				published, counters, err := observation.TakeInlineV1Publication(plan, irstatustest.Revision)
				if err != nil {
					tb.Fatal(err)
				}
				if int(counters.ServingReplicas) != s.instances || int(counters.UpdatedReadyReplicas) != s.instances {
					tb.Fatalf("%s: %d serving and %d updated ready of %d Instances", s.name, counters.ServingReplicas, counters.UpdatedReadyReplicas, s.instances)
				}
				benchmarkObservationRows = published
			}})
		}
	}
	return cases
}

// Repairing failed instances during a rollout.

func newRestartScaleTestFixture(
	t *testing.T,
	name string,
	replicas int32,
	paused bool,
	status workloadtypes.InstanceStatus,
	runners []workloadtypes.RunnerPlan,
	pods ...client.Object,
) *restartScaleTestFixture {
	t.Helper()
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod", UID: ktypes.UID("uid-" + name)},
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Namespace: isvc.Namespace, Name: isvc.Name + "-engine"},
		Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			v1beta1convert.InstanceStatusFromWorkload(status),
		}},
	}
	input := minimalInput(t)
	objects := []client.Object{isvc, ir}
	if status.RunningRevision != "" {
		// The row names the revision it runs; the rebuild renders that
		// revision's stored template.
		objects = append(objects, revisionWithPodSpec(t, status.RunningRevision, isvc.Namespace, input.DesiredSpec.PodSpec))
	}
	objects = append(objects, pods...)
	c := fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objects...).Build()

	input.OwnerObject = isvc
	input.EventTarget = isvc
	input.Key.OwnerName = isvc.Name
	input.DesiredSpec.Replicas = replicas
	input.DesiredSpec.MultiPod = len(runners) > 1
	input.DesiredSpec.Paused = paused
	input.ObservedState.UpdateRevision = status.RunningRevision
	input.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{cloneTestInstanceStatus(status)}
	input.MutateInstance = roundTripMutateInstance(c, isvc, workloadtypes.ComponentEngine)

	instances := make([]workloadtypes.InstancePlan, 0, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		incarnation := int64(1)
		if idx == status.Index {
			incarnation = status.Incarnation
		}
		instances = append(instances, workloadtypes.InstancePlan{
			Index: idx, Incarnation: incarnation,
			Runners: append([]workloadtypes.RunnerPlan(nil), runners...),
		})
	}
	plan := workloadtypes.ComponentPlan{
		Component:            workloadtypes.ComponentEngine,
		Replicas:             replicas,
		RestartPolicy:        workloadtypes.RestartPolicyRecreateInstance,
		InstanceReadyTimeout: time.Minute,
		Paused:               paused,
		Instances:            instances,
	}
	target := &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: status.RunningRevision, Namespace: isvc.Namespace},
	}
	return &restartScaleTestFixture{isvc: isvc, client: c, input: input, plan: plan, target: target}
}

// wedgedEnginePod is an engine pod parked in a terminal kubelet waiting
// reason for longer than any grace these fixtures configure.
func wedgedEnginePod(idx int32) *corev1.Pod {
	pod := enginePod("llama-70b", "prod", idx)
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "CrashLoopBackOff"}},
	}}
	return pod
}

// crashLoopRepairTarget is the roll target the repair tests reconcile
// toward: the revision the wedged rows already run. A repair is selected
// only while that revision is still the target; a Component wedged on a
// revision that is not the target is the update pass's.
func crashLoopRepairTarget() *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: crashLoopRepairRevision, Namespace: "prod"},
	}
}

// crashLoopRepairFixture wires n Ready, operation-free rows whose pods
// are all wedged on the current revision — the shape one bad argument
// or one bad image produces across a whole Component.
func crashLoopRepairFixture(t *testing.T, n int32, maxUnavailable *intstr.IntOrString) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan, []client.Object) {
	t.Helper()
	in := minimalInput(t)
	in.StuckPodGrace = time.Minute
	in.ObservedState.CurrentRevision = crashLoopRepairRevision
	in.DesiredSpec.Replicas = n
	plan := workloadtypes.ComponentPlan{
		Component:     workloadtypes.ComponentEngine,
		Replicas:      n,
		RestartPolicy: workloadtypes.RestartPolicyNone,
		UpdateStrategy: workloadtypes.UpdateStrategy{
			Type:          workloadtypes.UpdateStrategyRecreatePod,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxUnavailable: maxUnavailable},
		},
	}
	var pods []client.Object
	for idx := int32(0); idx < n; idx++ {
		in.ObservedState.InstanceStatuses = append(in.ObservedState.InstanceStatuses, workloadtypes.InstanceStatus{
			Index: idx, Incarnation: 1, Phase: workloadtypes.InstancePhaseReady,
			PodCount: 1, RunningRevision: crashLoopRepairRevision,
		})
		plan.Instances = append(plan.Instances, workloadtypes.InstancePlan{
			Index: idx, Incarnation: 1,
			Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}},
		})
		pods = append(pods, wedgedEnginePod(idx))
	}
	return in, plan, pods
}

// installRepairStore routes every status adapter the restart pass uses
// into one store, so a pass's repairs are observable as committed rows.
func installRepairStore(in *workloadtypes.ReconcileInput) *testAtomicMutationStore {
	store := installTestAtomicMutationStore(in)
	in.ApplyInstanceMutations = func(ctx context.Context, muts []workloadtypes.InstanceMutation) error {
		return store.apply(ctx, muts, "", nil)
	}
	in.MutateInstance = func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		return store.apply(ctx, []workloadtypes.InstanceMutation{{Index: idx, Mutate: mutate}}, "", nil)
	}
	return store
}

// countRestarting reports how many rows the store holds in Restarting.
func countRestarting(store *testAtomicMutationStore, n int32) int {
	restarting := 0
	for idx := int32(0); idx < n; idx++ {
		if s := store.status(idx); s != nil && s.Phase == workloadtypes.InstancePhaseRestarting {
			restarting++
		}
	}
	return restarting
}

// assertRepairHeld drains the recorder and requires exactly one
// RepairHeld warning carrying detail.
func assertRepairHeld(t *testing.T, rec *record.FakeRecorder, detail string) {
	t.Helper()
	held := 0
	var events []string
	for {
		select {
		case e := <-rec.Events:
			events = append(events, e)
			if strings.Contains(e, string(workloadtypes.EventReasonRepairHeld)) {
				held++
				if !strings.Contains(e, detail) {
					t.Errorf("RepairHeld must name the layer holding the repair; got %q", e)
				}
			}
			continue
		default:
		}
		break
	}
	if held != 1 {
		t.Fatalf("RepairHeld events = %d, want 1 (events=%v)", held, events)
	}
}

// crashForm names how the old-revision Instance breaks: its pod dies at
// every start and is never Ready again, its pod dies after it is up and
// keeps coming back between crashes, or a gang loses a member outright.
type crashForm string

const (
	crashAtStart   crashForm = "crash-at-start"
	crashAfterUp   crashForm = "crash-after-ready"
	gangMemberLost crashForm = "member-lost"
	podSetLost     crashForm = "pod-set-lost"
)

// offTargetStrategies is every update strategy with the budget the closed
// loop runs it under: one surge, or one Instance offline at a time.
var offTargetStrategies = []struct {
	strategy       workloadtypes.UpdateStrategyType
	surge, unavail int32
}{
	{workloadtypes.UpdateStrategySurgeThenDrain, 1, 0},
	{workloadtypes.UpdateStrategyRecreatePod, 0, 1},
	{workloadtypes.UpdateStrategyInPlaceIfPossible, 0, 1},
	{workloadtypes.UpdateStrategyInPlaceOnly, 0, 1},
}

// offTargetCrashHarness converges replicas Instances on v1 under the
// named strategy, budget and restart policy, with the runner container
// named as the renderer names it so container-restart evidence is read.
func offTargetCrashHarness(t *testing.T, gang bool, strategy workloadtypes.UpdateStrategyType, surge, unavail int32, policy workloadtypes.RestartPolicy, replicas int32) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarnessFor(t, gang, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(64)
	h.replicas = replicas
	maxSurge := intstr.FromInt32(surge)
	maxUnavailable := intstr.FromInt32(unavail)
	h.lifecycle = workloadtypes.Lifecycle{
		RestartPolicy: &policy,
		UpdateStrategy: &workloadtypes.UpdateStrategy{
			Type:          strategy,
			RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
		},
	}
	h.setTarget(h.revV1, goodImage)
	if !h.run(40, func() bool { return h.settledOn(h.revV1, replicas) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never settled on v1 for %d instances", replicas)
	}
	return h
}

// breakInstance applies form to the Instance at idx on the running
// revision: the leader (or single) pod is pointed at the crash image, the
// gang's worker is deleted, or every pod of the Instance is deleted.
func breakInstance(t *testing.T, h *recoveryHarness, idx int32, gang bool, form crashForm) {
	t.Helper()
	runner := ""
	if gang {
		runner = "leader"
	}
	switch form {
	case crashAtStart:
		h.crashPod(idx, runner, crashStartImage)
	case crashAfterUp:
		h.crashPod(idx, runner, crashLoadImage)
	case podSetLost:
		pods := h.podsOf(idx)
		if len(pods) == 0 {
			t.Fatalf("instance %d has no pod to lose", idx)
		}
		for _, pod := range pods {
			if err := h.c.Delete(h.ctx, pod); err != nil {
				t.Fatalf("delete pod %s: %v", pod.Name, err)
			}
		}
	case gangMemberLost:
		for _, pod := range h.podsOf(idx) {
			if pod.Labels[query.LabelRunner] != "worker" {
				continue
			}
			if err := h.c.Delete(h.ctx, pod); err != nil {
				t.Fatalf("delete worker %s: %v", pod.Name, err)
			}
			return
		}
		t.Fatalf("instance %d has no worker to lose", idx)
	}
}

// planHoldGate is the coordination gate of a Component whose rollout
// group has no run open: every consult is held on the plan gate, which is
// what the gate stack answers until a run pins the group's plan. consults
// counts the calls.
func planHoldGate(consults *int) workloadtypes.UpdateGate {
	return func(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		*consults++
		return false, workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan), "rollout plan not pinned: no active run for this rollout group"
	}
}

// unpinnedPlanGate stands in for the plan seam of a rollout group with no
// run pinned: every fresh start is held on the pin. consults counts the
// calls.
func unpinnedPlanGate(consults *int) func() (bool, workloadtypes.RolloutHoldGate, string) {
	return func() (bool, workloadtypes.RolloutHoldGate, string) {
		*consults++
		return false, workloadtypes.RolloutHoldGate(v1beta1.RolloutHoldGatePlan), "rollout plan not pinned: no active run for this rollout group"
	}
}

// gangPod renames an engine pod fixture as the named runner of a
// leader+worker gang.
func gangPod(pod *corev1.Pod, runner string) *corev1.Pod {
	idx, _ := query.InstanceIdxFromLabels(pod)
	pod.Name = query.PodName("llama-70b", workloadtypes.ComponentEngine, idx, runner, 0)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.Labels[query.LabelRunner] = runner
	return pod
}

// gangCrashLoopFixture wires n Ready leader+worker gangs on the current
// revision under the given unavailability budget, with every worker
// wedged. A gang listed in servingLeaders keeps its leader in rotation,
// so a repair of it takes a serving pod offline; every other leader is
// wedged too, so that gang serves nothing.
func gangCrashLoopFixture(t *testing.T, n int32, maxUnavailable *intstr.IntOrString, servingLeaders ...int32) (workloadtypes.ReconcileInput, workloadtypes.ComponentPlan, []client.Object) {
	t.Helper()
	in, plan, _ := crashLoopRepairFixture(t, n, maxUnavailable)
	in.DesiredSpec.MultiPod = true
	serving := map[int32]bool{}
	for _, idx := range servingLeaders {
		serving[idx] = true
	}
	var pods []client.Object
	for idx := int32(0); idx < n; idx++ {
		plan.Instances[idx].Runners = []workloadtypes.RunnerPlan{{Name: "leader", Size: 1}, {Name: "worker", Size: 1}}
		in.ObservedState.InstanceStatuses[idx].PodCount = 2
		leader := wedgedEnginePod(idx)
		if serving[idx] {
			leader = servingEnginePod(idx)
		}
		pods = append(pods, gangPod(leader, "leader"), gangPod(wedgedEnginePod(idx), "worker"))
	}
	return in, plan, pods
}

// publishedEngineReplica is the engine InferenceReplica the gate stack
// reads: the fixture's rows under the counters the adapter publishes.
func publishedEngineReplica(in workloadtypes.ReconcileInput, replicas, serving int32) *v1beta1.InferenceReplica {
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine", Namespace: "prod"},
		Spec:       v1beta1.InferenceReplicaSpec{Replicas: &replicas},
		Status:     v1beta1.InferenceReplicaStatus{Replicas: replicas, ServingReplicas: serving},
	}
	for _, row := range in.ObservedState.InstanceStatuses {
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1convert.InstanceStatusFromWorkload(row))
	}
	return ir
}

// servingInstances counts the Instances whose full pod set is in rotation
// (ContainersReady with the serving gate), which is how the Component's
// published ServingReplicas counts a gang: one member out of rotation
// takes the whole Instance out of the count.
func (h *recoveryHarness) servingInstances() int32 {
	perInstance := len(h.desired.Runners)
	serving := map[int32]int{}
	for _, pod := range h.livePods() {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || !podreadiness.IsContainersReady(pod) || !podreadiness.IsServing(pod) {
			continue
		}
		serving[idx]++
	}
	var n int32
	for _, count := range serving {
		if count >= perInstance {
			n++
		}
	}
	return n
}

// instanceInRotation reports whether every pod of the Instance at idx is
// in rotation: ContainersReady with the serving gate, none missing.
func (h *recoveryHarness) instanceInRotation(idx int32) bool {
	pods := h.podsOf(idx)
	if len(pods) != len(h.desired.Runners) {
		return false
	}
	for _, pod := range pods {
		if !podreadiness.IsContainersReady(pod) || !podreadiness.IsServing(pod) {
			return false
		}
	}
	return true
}

// coordinationUnavailabilityGate stands in for a coordination group's
// unavailability gate, read the way the group gate reads the Component's
// published counters: the Instances not serving are the unavailability
// already open, and a drain-first start is admitted while that count, plus
// the starts this pass has opened, plus this one, stays within
// maxUnavailable. A surge start never reaches it.
func coordinationUnavailabilityGate(h *recoveryHarness, replicas, maxUnavailable int32, consults *int) workloadtypes.UpdateGate {
	return func(_ int32, _ string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		h.t.Helper()
		*consults++
		if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			h.t.Fatalf("a drain-first roll consulted the gate as a surge start")
		}
		unavailable := replicas - h.servingInstances()
		if unavailable < 0 {
			unavailable = 0
		}
		projected := unavailable + inFlight.Unavailable + 1
		if projected > maxUnavailable {
			return false, workloadtypes.RolloutHoldGateBudget, fmt.Sprintf(
				"unavailable budget %d exhausted (current %d, in-flight %d, would become %d)",
				maxUnavailable, unavailable, inFlight.Unavailable, projected)
		}
		return true, "", ""
	}
}

// retryLadder is the seconds-scale lifecycle.updateRetry the stories run
// under, read here for a parked repair's re-arms; the fake clock steps at
// least 30s per pass.
func retryLadder(maxAttempts int32, initial time.Duration) *workloadtypes.RetryPolicy {
	return &workloadtypes.RetryPolicy{MaxAttempts: maxAttempts, InitialDelay: initial, MaxDelay: 10 * time.Minute, Multiplier: 2}
}

// parkedRepair reports whether the Instance is Failed with its Restart
// operation preserved.
func parkedRepair(h *recoveryHarness, idx int32) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseFailed &&
		s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationRestart
}

// servingReady reports whether the Instance is Ready with no operation
// and exactly n live pods, all in rotation.
func servingReady(h *recoveryHarness, idx int32, n int) bool {
	s := h.instance(idx)
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil {
		return false
	}
	serving := 0
	for _, pod := range h.podsOf(idx) {
		if podreadiness.IsServing(pod) {
			serving++
		}
	}
	return len(h.podsOf(idx)) == n && serving == n
}

// parkRepair drives a converged Instance into the parked shape: the pod
// set is lost, the rebuild wedges in reason, and the escalation fails the
// attempt with its Restart preserved.
func parkRepair(t *testing.T, h *recoveryHarness, reason string, sticky bool) {
	t.Helper()
	h.armWedge(reason, sticky)
	h.losePods(0)
	if !h.run(40, func() bool { return parkedRepair(h, 0) }) {
		h.dumpState("park")
		t.Fatalf("the rebuild never parked at Failed with its Restart preserved")
	}
}

// restartsRecorded counts the RestartTriggered events the harness has
// recorded since its events were last cleared.
func (h *recoveryHarness) restartsRecorded() int {
	n := 0
	for _, e := range h.events {
		if strings.Contains(e, string(workloadtypes.EventReasonRestartTriggered)) {
			n++
		}
	}
	return n
}

// rollStaysWithinBudget fails the test when the roll of the peers exceeds
// the budget it runs under: one surge in flight under SurgeThenDrain, one
// Instance offline otherwise.
func rollStaysWithinBudget(t *testing.T, h *recoveryHarness, strategy workloadtypes.UpdateStrategyType, surge, unavail int32) {
	t.Helper()
	statuses := h.irStatuses()
	if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		if n := escalation.CurrentSurgeInFlight(statuses); n > surge {
			t.Fatalf("%d surges in flight, budget %d", n, surge)
		}
		return
	}
	if n := escalation.CurrentUnavailableInFlight(statuses); n > unavail {
		t.Fatalf("%d Instances offline for the roll, budget %d", n, unavail)
	}
}

// landedOn lists the Instances Ready on rev with no operation, lowest
// index first: the Instances whose roll to rev is finished.
func (h *recoveryHarness) landedOn(rev *appsv1.ControllerRevision) []int32 {
	var out []int32
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == rev.Name {
			out = append(out, s.Index)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// untouchedOn reports whether the Instance at idx is Ready on rev with no
// operation: no roll and no repair has taken it.
func (h *recoveryHarness) untouchedOn(idx int32, rev *appsv1.ControllerRevision) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == rev.Name
}

// instanceServes reports whether the Instance at idx has its full pod set
// in rotation (ContainersReady with the serving gate), whatever else is
// alive under its index: a surge replacement standing beside a serving
// source does not take the source out of rotation.
func (h *recoveryHarness) instanceServes(idx int32) bool {
	serving := 0
	for _, pod := range h.podsOf(idx) {
		if podreadiness.IsContainersReady(pod) && podreadiness.IsServing(pod) {
			serving++
		}
	}
	return serving >= len(h.desired.Runners)
}

// rollingGroupGate stands in for the gate stack of a rollout group with a
// run open, read the way the group gate reads the Component's published
// counters. A surge start is admitted while the surges in flight, plus
// the surges this pass opened, plus this one, stay within maxSurge; a
// drain-first start while the Instances not serving, plus the starts this
// pass opened, plus this one, stay within maxUnavailable; an in-place
// start returns the same pod and is waived. consults counts the calls.
func rollingGroupGate(h *recoveryHarness, replicas, maxSurge, maxUnavailable int32, consults *int) workloadtypes.UpdateGate {
	drainFirst := coordinationUnavailabilityGate(h, replicas, maxUnavailable, consults)
	return func(index int32, _ string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		switch strategy {
		case workloadtypes.UpdateStrategySurgeThenDrain:
			*consults++
			projected := escalation.CurrentSurgeInFlight(h.irStatuses()) + inFlight.Surge + 1
			if projected > maxSurge {
				return false, workloadtypes.RolloutHoldGateBudget, fmt.Sprintf("surge budget %d exhausted (would become %d)", maxSurge, projected)
			}
			return true, "", ""
		case workloadtypes.UpdateStrategyInPlaceIfPossible, workloadtypes.UpdateStrategyInPlaceOnly:
			*consults++
			return true, "", ""
		default:
			return drainFirst(index, "", strategy, inFlight)
		}
	}
}

// rollShapes are the two places a Component rolls from: standalone, with
// no gate in front of it, and listed in a rollout group with a run open.
var rollShapes = []struct {
	name  string
	gated bool
}{
	{"standalone", false},
	{"rolling group", true},
}

// requireDarkInstanceRollsFirst drives the roll on the fixed revision
// until done holds and checks, after every pass, the story of a fix
// pushed over a dark Instance: the roll stays inside its budget, no
// repair opens, every pod created after the bump runs the fix, the
// Instances in held never move, and until the first new landing every
// Instance in serving is untouched on v1 and in rotation, so the first
// landing is the dark Instance's and costs no capacity. Landings that
// predate the call are not counted.
func requireDarkInstanceRollsFirst(t *testing.T, h *recoveryHarness, victim int32, serving, held []int32, strategy workloadtypes.UpdateStrategyType, surge, unavail int32, done func() bool) {
	t.Helper()
	bumpedAt := h.clk.Now()
	fixedHash := query.RevisionOf(h.revFixed).Hash()
	alreadyLanded := map[int32]bool{}
	for _, idx := range h.landedOn(h.revFixed) {
		alreadyLanded[idx] = true
	}
	var firstLanded []int32
	invariant := func() {
		if h.repairInFlight() {
			h.dumpState("repair opened")
			t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
		}
		sts := h.irStatuses()
		if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			if n := escalation.CurrentSurgeInFlight(sts); n > surge {
				t.Fatalf("%d surges in flight, budget %d", n, surge)
			}
		} else if n := escalation.CurrentUnavailableInFlight(sts); n > unavail {
			t.Fatalf("%d Instances offline for the roll, budget %d", n, unavail)
		}
		for _, pod := range h.livePods() {
			if !pod.CreationTimestamp.Time.After(bumpedAt) {
				continue
			}
			if pod.Labels[query.LabelRevisionHash] != fixedHash || pod.Spec.Containers[0].Image != fixedImage {
				h.dumpState("pod created off the fix")
				t.Fatalf("pod %s was created on %s after the fix was pushed", pod.Name, pod.Spec.Containers[0].Image)
			}
		}
		for _, idx := range held {
			if !h.untouchedOn(idx, h.revV1) {
				h.dumpState("held instance moved")
				t.Fatalf("instance %d is held and must not move", idx)
			}
		}
		if firstLanded != nil {
			return
		}
		var landed []int32
		for _, idx := range h.landedOn(h.revFixed) {
			if !alreadyLanded[idx] {
				landed = append(landed, idx)
			}
		}
		if len(landed) > 0 {
			firstLanded = landed
			for _, peer := range serving {
				if !h.untouchedOn(peer, h.revV1) {
					h.dumpState("first landing")
					t.Fatalf("instance %d was rolled before the dark instance %d landed the fix (landed %v)", peer, victim, landed)
				}
			}
			return
		}
		for _, peer := range serving {
			if !h.untouchedOn(peer, h.revV1) || !h.instanceServes(peer) {
				h.dumpState("peer taken first")
				t.Fatalf("instance %d was taken by the roll before the dark instance %d landed the fix", peer, victim)
			}
		}
	}
	if !h.runWithInvariant(100, done, invariant) {
		h.dumpState("after the bump")
		t.Fatalf("the roll never reached its end state")
	}
	if firstLanded == nil {
		t.Fatalf("no Instance landed the fix")
	}
	if h.sawEvent(workloadtypes.EventReasonRestartTriggered) {
		t.Fatalf("a restart was recorded for an Instance the roll owned: %v", h.events)
	}
}

// wakeTestGrace is the stuck-pod grace the wake-up stories run under,
// and kubeletBackOff the kubelet's capped back-off between image pulls:
// the next pod event a controller that asked for no wake-up is woken by.
const (
	wakeTestGrace  = 10 * time.Second
	kubeletBackOff = 5 * time.Minute
)

// podObjectsOf is every pod object of the Instance at idx, Terminating
// ones included.
func podObjectsOf(h *recoveryHarness, idx int32) []*corev1.Pod {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	var out []*corev1.Pod
	for i := range pods.Items {
		if got, ok := query.InstanceIdxFromLabels(&pods.Items[i]); ok && got == idx {
			out = append(out, &pods.Items[i])
		}
	}
	return out
}

// observedIndices is the sorted set of indices any row or any pod object
// of the Component carries.
func observedIndices(h *recoveryHarness) []int32 {
	h.t.Helper()
	seen := map[int32]struct{}{}
	for _, row := range h.irStatuses() {
		seen[row.Index] = struct{}{}
	}
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	for i := range pods.Items {
		if idx, ok := query.InstanceIdxFromLabels(&pods.Items[i]); ok {
			seen[idx] = struct{}{}
		}
	}
	out := make([]int32, 0, len(seen))
	for idx := range seen {
		out = append(out, idx)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func indicesString(indices []int32) string {
	parts := make([]string, 0, len(indices))
	for _, idx := range indices {
		parts = append(parts, fmt.Sprint(idx))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// sawEventWith reports whether the harness recorded an event of reason
// whose message carries detail.
func (h *recoveryHarness) sawEventWith(reason workloadtypes.EventReason, detail string) bool {
	for _, e := range h.events {
		if strings.Contains(e, string(reason)) && strings.Contains(e, detail) {
			return true
		}
	}
	return false
}

// missingKeyReason is the kubelet's waiting reason for a container whose
// ConfigMap key is gone; the kubelet retries the start in place.
const missingKeyReason = "CreateContainerConfigError"

// Starting updates within the rollout budget.

// terminatingSurgeFixture is a Component a corrected push lands on while a
// pod of a superseded attempt is still Terminating: two single-pod engine
// Instances on the prior revision under SurgeThenDrain maxSurge 1. Every
// pass runs on the fixture's fake clock and records the hold the update
// pass reported, nil included.
type terminatingSurgeFixture struct {
	t      *testing.T
	c      client.Client
	clk    *clocktesting.FakeClock
	in     types.ReconcileInput
	deps   types.Deps
	plan   types.ComponentPlan
	target *appsv1.ControllerRevision
	holds  []*types.RolloutHold
}

const terminatingSurgeGrace = 30 * time.Second

// newTerminatingSurgeFixture seeds the Component with the rows given, a
// serving pod on the prior revision for each index in serving, and the
// extra pods; planned are the plan's Instances, two of them replicas.
func newTerminatingSurgeFixture(t *testing.T, rows []types.InstanceStatus, planned, serving []int32, extra ...*corev1.Pod) *terminatingSurgeFixture {
	t.Helper()
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	f := &terminatingSurgeFixture{t: t, clk: clocktesting.NewFakeClock(now)}
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b", Namespace: "prod", UID: "uid-1"}}
	objs := []client.Object{isvc}
	for _, idx := range serving {
		objs = append(objs, servingEnginePod(idx))
	}
	for _, pod := range extra {
		objs = append(objs, pod)
	}
	f.c = fake.NewClientBuilder().WithScheme(makeScheme(t)).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objs...).Build()
	f.deps = types.Deps{Client: f.c, Expectations: types.NewExpectations(), Clock: f.clk}
	f.in = minimalInput(t)
	f.in.Clock = f.clk
	// An unconfigured gate cadence, so the result carries only the wait
	// the pass itself owes.
	f.in.Requeue = types.RequeueIntervals{}
	f.in.DesiredSpec.Replicas = 2
	f.in.ObservedState.InstanceStatuses = rows
	f.in.MutateInstance = func(_ context.Context, idx int32, fn func(*types.InstanceStatus) bool) error {
		for i := range f.in.ObservedState.InstanceStatuses {
			if f.in.ObservedState.InstanceStatuses[i].Index == idx {
				_ = fn(&f.in.ObservedState.InstanceStatuses[i])
				return nil
			}
		}
		return nil
	}
	f.in.RecordRolloutHold = func(h *types.RolloutHold) { f.holds = append(f.holds, h) }
	f.plan = types.ComponentPlan{
		Component: types.ComponentEngine,
		Replicas:  2,
		UpdateStrategy: types.UpdateStrategy{
			Type:          types.UpdateStrategySurgeThenDrain,
			RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(1), MaxUnavailable: intOrStringInt(0)},
		},
	}
	for _, idx := range planned {
		f.plan.Instances = append(f.plan.Instances, types.InstancePlan{Index: idx, Incarnation: 1, Runners: []types.RunnerPlan{{Name: "default", Size: 1}}})
	}
	f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"}}
	return f
}

// pass runs one reconcile and returns its result.
func (f *terminatingSurgeFixture) pass() ctrl.Result {
	f.t.Helper()
	res, err := workload.Reconcile(context.Background(), f.deps, f.in, f.plan, f.target)
	if err != nil {
		f.t.Fatalf("Reconcile: %v", err)
	}
	return res
}

// lastHold is the verdict the latest update pass reported; the test fails
// when no pass reported one.
func (f *terminatingSurgeFixture) lastHold() *types.RolloutHold {
	f.t.Helper()
	if len(f.holds) == 0 {
		f.t.Fatalf("the update pass reported no verdict")
	}
	return f.holds[len(f.holds)-1]
}

// listedPods is every pod the API lists for the Component, in name order.
func (f *terminatingSurgeFixture) listedPods() []string {
	f.t.Helper()
	list := &corev1.PodList{}
	if err := f.c.List(context.Background(), list, client.InNamespace("prod")); err != nil {
		f.t.Fatalf("list pods: %v", err)
	}
	var names []string
	for i := range list.Items {
		names = append(names, list.Items[i].Name)
	}
	slices.Sort(names)
	return names
}

// removePod lets the pod's kubelet finish: the object leaves the API.
func (f *terminatingSurgeFixture) removePod(pod *corev1.Pod) {
	f.t.Helper()
	stored := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(pod), stored); err != nil {
		f.t.Fatalf("get %s: %v", pod.Name, err)
	}
	stored.Finalizers = nil
	if err := f.c.Update(context.Background(), stored); err != nil {
		f.t.Fatalf("finish termination of %s: %v", pod.Name, err)
	}
}

// terminatingEnginePod is a pod of Instance idx at ordinal, on revision
// rev, Terminating until deadline: the API has stamped its deletion at
// the request time plus its grace, and a finalizer stands in for the
// kubelet that has not reaped it yet.
func terminatingEnginePod(isvc, ns string, idx, ordinal int32, rev string, deadline time.Time, grace time.Duration) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, "default", ordinal)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.Labels[query.LabelPodOrdinal] = fmt.Sprintf("%d", ordinal)
	pod.Labels[query.LabelRevisionHash] = rev
	stamp := metav1.NewTime(deadline)
	seconds := int64(grace.Seconds())
	pod.DeletionTimestamp = &stamp
	pod.DeletionGracePeriodSeconds = &seconds
	pod.Finalizers = []string{"test.example.com/kubelet"}
	return pod
}

// liveEnginePod is a pod of Instance idx at ordinal on revision rev,
// alive and serving nothing: the shape a replacement a disposed attempt
// left behind has, and the shape a rebuilt pod has while it waits on an
// image.
func liveEnginePod(isvc, ns string, idx, ordinal int32, rev string, created time.Time) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Name = query.PodName(isvc, types.ComponentEngine, idx, "default", ordinal)
	pod.UID = ktypes.UID(pod.Name + "-uid")
	pod.CreationTimestamp = metav1.NewTime(created)
	pod.Labels[query.LabelPodOrdinal] = fmt.Sprintf("%d", ordinal)
	pod.Labels[query.LabelRevisionHash] = rev
	pod.Status.Phase = corev1.PodPending
	return pod
}

// servingSince marks pod Running, ContainersReady and PodReady since at,
// with the serving gate on: in rotation, as the kubelet reports it.
func servingSince(pod *corev1.Pod, at time.Time) {
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)},
	}
}

// budgetFixture is a Component of replicas single-pod engine Instances on
// the prior revision under RecreatePod maxUnavailable 1 and restart policy
// None, with a serving pod for each index in serving and the extra pods
// given; every Instance is planned.
func budgetFixture(t *testing.T, rows []types.InstanceStatus, replicas int32, serving []int32, extra ...*corev1.Pod) *terminatingSurgeFixture {
	t.Helper()
	planned := make([]int32, 0, replicas)
	for idx := int32(0); idx < replicas; idx++ {
		planned = append(planned, idx)
	}
	f := newTerminatingSurgeFixture(t, rows, planned, serving, extra...)
	f.in.DesiredSpec.Replicas = replicas
	f.plan.Replicas = replicas
	f.plan.UpdateStrategy = types.UpdateStrategy{
		Type:          types.UpdateStrategyRecreatePod,
		RollingUpdate: &types.RollingUpdate{MaxSurge: intOrStringInt(0), MaxUnavailable: intOrStringInt(1)},
	}
	f.plan.RestartPolicy = types.RestartPolicyNone
	f.in.ObservedState.CurrentRevision = "llama-70b-engine-priorrev"
	return f
}

// servingRow is a Ready Instance on the prior revision with its one pod
// serving.
func servingRow(idx int32) types.InstanceStatus {
	return types.InstanceStatus{Index: idx, Incarnation: 1, Phase: types.InstancePhaseReady,
		RunningRevision: "llama-70b-engine-priorrev", PodCount: 1, ServingPodCount: 1}
}

// requireBudgetHoldOnServingInstance asserts that the fresh start on idx
// was denied by the per-Component unavailability budget of 1 and that the
// Instance keeps serving: no operation on its row, its pod still live.
func requireBudgetHoldOnServingInstance(t *testing.T, f *terminatingSurgeFixture, idx int32) {
	t.Helper()
	hold := f.lastHold()
	if hold == nil || hold.Gate != types.RolloutHoldGateBudget || hold.Target != f.target.Name ||
		!strings.Contains(hold.Reason, "unavailability budget 1 exhausted (would become 2)") {
		t.Fatalf("the start on Instance %d must be denied by the unavailability budget, got %+v", idx, hold)
	}
	if row := f.in.ObservedState.Instance(idx); row == nil || row.Operation != nil {
		t.Fatalf("Instance %d must not start while another Instance is down, got %+v", idx, row)
	}
	fresh := &corev1.Pod{}
	if err := f.c.Get(context.Background(), client.ObjectKeyFromObject(servingEnginePod(idx)), fresh); err != nil || fresh.DeletionTimestamp != nil {
		t.Fatalf("Instance %d's pod must stay in rotation, err=%v deleting=%v", idx, err, fresh != nil && fresh.DeletionTimestamp != nil)
	}
}

// restartedEnginePod is the pod of a single-pod engine Instance whose
// runner the kubelet restarted three times, the last run Ready again for
// readyAgainFor; rev relabels it onto another revision when not empty.
func restartedEnginePod(idx int32, now time.Time, readyAgainFor time.Duration, rev string) *corev1.Pod {
	pod := servingEnginePod(idx)
	if rev != "" {
		pod.Labels[query.LabelRevisionHash] = rev
	}
	pod.CreationTimestamp = metav1.NewTime(now.Add(-time.Hour))
	readyAgain := now.Add(-readyAgainFor)
	pod.Status.ContainerStatuses[0].RestartCount = 3
	pod.Status.ContainerStatuses[0].State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(readyAgain.Add(-2 * time.Second))}}
	pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
		ExitCode: 137, Reason: "Error",
		StartedAt:  metav1.NewTime(readyAgain.Add(-20 * time.Second)),
		FinishedAt: metav1.NewTime(readyAgain.Add(-3 * time.Second)),
	}}
	for i := range pod.Status.Conditions {
		switch pod.Status.Conditions[i].Type {
		case corev1.ContainersReady, corev1.PodReady:
			pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(readyAgain)
		}
	}
	return pod
}

// Choosing which work can start or continue.

// forbidMutations wires every mutation callback on input to a t.Error
// recorder, so any write attempted during Plan fails the test.
func forbidMutations(t *testing.T, input *types.ReconcileInput) {
	t.Helper()
	input.MutateInstance = func(_ context.Context, idx int32, _ func(*types.InstanceStatus) bool) error {
		t.Errorf("Plan must not call MutateInstance (idx=%d)", idx)
		return nil
	}
	input.ApplyInstanceMutations = func(_ context.Context, muts []types.InstanceMutation) error {
		t.Errorf("Plan must not call ApplyInstanceMutations (%d mutations)", len(muts))
		return nil
	}
	input.RemoveInstance = func(_ context.Context, idx int32) (bool, error) {
		t.Errorf("Plan must not call RemoveInstance (idx=%d)", idx)
		return false, nil
	}
	input.WriteAggregateCondition = func(_ context.Context, cond metav1.Condition) error {
		t.Errorf("Plan must not call WriteAggregateCondition (%s)", cond.Type)
		return nil
	}
	input.WarnInstanceFailed = func(idx int32, _, _ string) {
		t.Errorf("Plan must not call WarnInstanceFailed (idx=%d)", idx)
	}
	input.WarnRetryHeld = func(rev string, _ int32, _ string) {
		t.Errorf("Plan must not call WarnRetryHeld (%s)", rev)
	}
	input.MutateMigration = func(_ context.Context, uuid string, _ func(*types.MigrationRecord) bool) error {
		t.Errorf("Plan must not call MutateMigration (%s)", uuid)
		return nil
	}
	input.AppendMigration = func(_ context.Context, rec types.MigrationRecord) error {
		t.Errorf("Plan must not call AppendMigration (%s)", rec.RequestUUID)
		return nil
	}
	input.MutateRetryBlock = func(_ context.Context, rev string, _ func(*types.RetryBlock) types.RetryBlockDisposition) error {
		t.Errorf("Plan must not call MutateRetryBlock (%s)", rev)
		return nil
	}
	input.UpdateGate = func(_ int32, _ string, _ types.UpdateStrategyType, _ types.InFlightStarts) (bool, types.RolloutHoldGate, string) {
		t.Error("Plan must not consult UpdateGate (Execute owns the consult)")
		return true, "", ""
	}
}

// planSnapshot builds a snapshot over pre-bucketed pods (both read
// sources) so Plan needs no client.
func planSnapshot(input types.ReconcileInput, byIdx map[int32][]*corev1.Pod) *workload.ObservedSnapshot {
	return workload.SnapshotWithPodsForTest(input, byIdx)
}

// planSnapshotWithRevisions is planSnapshot with the running revisions'
// recorded PodSpecs supplied by name, for a Plan that judges a single-pod
// in-place start's diff.
func planSnapshotWithRevisions(input types.ReconcileInput, byIdx map[int32][]*corev1.Pod, specs map[string]*corev1.PodSpec) *workload.ObservedSnapshot {
	return workload.SnapshotWithRevisionsForTest(input, byIdx, specs)
}

// planTargetOrFail runs Plan against a target ControllerRevision and
// fails the test on error.
func planTargetOrFail(t *testing.T, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *workload.ObservedSnapshot) workload.Decision {
	t.Helper()
	d, err := workload.Plan(context.Background(), input, plan, target, snapshot)
	if err != nil {
		t.Fatalf("Plan: %v", err)
	}
	return d
}

// actionKinds projects the Decision's action kinds in order.
func actionKinds(d workload.Decision) []workload.ActionKind {
	kinds := make([]workload.ActionKind, 0, len(d.Actions))
	for _, a := range d.Actions {
		kinds = append(kinds, a.Kind)
	}
	return kinds
}

// findAction returns the first action of the given kind, or nil.
func findAction(d workload.Decision, kind workload.ActionKind) *workload.PlannedAction {
	for i := range d.Actions {
		if d.Actions[i].Kind == kind {
			return &d.Actions[i]
		}
	}
	return nil
}

// updateTarget is the target ControllerRevision the update-selection
// tests roll toward.
func updateTarget() *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-newtarget", Namespace: "prod"},
	}
}

// podOnRevision stamps the pod with the hash of the named revision, the
// label every pass reads the pod's revision from.
func podOnRevision(pod *corev1.Pod, revision string) *corev1.Pod {
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(revision).Hash()
	return pod
}

// servingEnginePod is an engine pod in rotation: Ready with the serving
// gate set.
func servingEnginePod(idx int32) *corev1.Pod {
	pod := enginePod("llama-70b", "prod", idx)
	pod.Status.Phase = corev1.PodRunning
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.ContainersReady, Status: corev1.ConditionTrue},
		{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		{Type: query.ServingConditionType, Status: corev1.ConditionTrue},
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Ready: true,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
	}}
	return pod
}

// unreadyEnginePod is an engine pod that was promoted and then stopped
// passing readiness unreadyFor ago: still Running, the serving gate True,
// ContainersReady and Ready False since then.
func unreadyEnginePod(idx int32, unreadyFor time.Duration) *corev1.Pod {
	pod := servingEnginePod(idx)
	pod.CreationTimestamp = metav1.NewTime(time.Now().Add(-time.Hour))
	pod.Status.ContainerStatuses[0].Ready = false
	since := metav1.NewTime(time.Now().Add(-unreadyFor))
	for i := range pod.Status.Conditions {
		switch pod.Status.Conditions[i].Type {
		case corev1.ContainersReady, corev1.PodReady:
			pod.Status.Conditions[i].Status = corev1.ConditionFalse
			pod.Status.Conditions[i].LastTransitionTime = since
		}
	}
	return pod
}

// fleetInput is the engine Component of a service: instances is the count
// the spec wants and rows how many of them have a row already, each Ready
// on running with all its pods serving; the rest are not created yet.
func fleetInput(instances, rows, pods int, running string) types.ReconcileInput {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "ns", UID: "uid-1"}}
	tenPercent := intstr.FromString("10%")
	desired := types.WorkloadDesiredSpec{
		Replicas: int32(instances),
		Runners:  []types.Runner{{Name: types.RunnerDefault, Size: 1}},
		PodSpec:  &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "serving:v1"}}},
		Lifecycle: types.Lifecycle{UpdateStrategy: &types.UpdateStrategy{
			Type:          types.UpdateStrategyRecreatePod,
			RollingUpdate: &types.RollingUpdate{MaxUnavailable: &tenPercent},
		}},
	}
	if pods > 1 {
		desired.MultiPod = true
		desired.Runners = []types.Runner{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: int32(pods - 1)}}
	}
	recorded := make([]types.InstanceStatus, rows)
	for i := range recorded {
		recorded[i] = types.InstanceStatus{
			Index: int32(i), Incarnation: 1, Phase: types.InstancePhaseReady,
			RunningRevision: running, PodCount: int32(pods), ServingPodCount: int32(pods),
			AvailablePodCount: int32(pods), Admitted: true,
		}
	}
	in := types.ReconcileInput{
		OwnerObject:              isvc,
		OwnerGVK:                 v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget:              isvc,
		Key:                      types.Key{Namespace: "ns", Component: types.ComponentEngine, OwnerName: "svc"},
		ScaleDownRequeueInterval: testScaleDownRequeueInterval,
		Requeue:                  testRequeueIntervals,
		DesiredSpec:              desired,
		ObservedState:            types.WorkloadObservedState{InstanceStatuses: recorded},
	}
	stubInputCallbacks(&in)
	return in
}

// fleetPods is the pod set of each of the rows recorded Instances, serving
// and in rotation, bucketed by Instance index.
func fleetPods(rows, pods int) map[int32][]*corev1.Pod {
	byIdx := make(map[int32][]*corev1.Pod, rows)
	for i := 0; i < rows; i++ {
		for ordinal := 0; ordinal < pods; ordinal++ {
			pod := observationPod(fmt.Sprintf("svc-engine-%d-%d", i, ordinal), fmt.Sprintf("node-%d", ordinal), true, true, false)
			byIdx[int32(i)] = append(byIdx[int32(i)], pod)
		}
	}
	return byIdx
}

// Repair attempts after a pod or its node fails.

// repairKnobs is one set of the operator's lifecycle values: which
// deadline set, how many tries the retry schedule allows, whether its
// delays are the chart's or short ones, and whether force delete is on.
type repairKnobs struct {
	deadlines   string
	tries       int32
	shortDelays bool
	forceDelete bool
}

// lifecycleConfig is the ConfigMap block these knobs stand for. The chart
// set carries the values charts/ome-resources/values.yaml ships; the
// short set is a short-deadline configuration. Force delete uses the
// values the chart's commented block documents, or short ones under the
// short set.
func (k repairKnobs) lifecycleConfig() controllerconfig.LifecycleConfig {
	repairBatch := int32(10)
	cfg := controllerconfig.LifecycleConfig{
		RepairBatchSize: &repairBatch,
		Requeue:         &controllerconfig.RequeueConfig{Operation: "5s", Gate: "3s"},
		Audit:           &controllerconfig.AuditConfig{MaxInFlightMigrations: 3, MaxMigrationsPerWindow: 10, Window: "1h"},
	}
	switch k.deadlines {
	case "short":
		cfg.InstanceReadyTimeout, cfg.StuckPodGracePeriod = "3m", "20s"
		cfg.UnschedulableGracePeriod, cfg.AbandonedReplacementGracePeriod = "2m", "10s"
		if k.forceDelete {
			cfg.ForceDelete = &controllerconfig.ForceDeleteConfig{OverdueSlack: "90s", NodeUnreachableThreshold: "30s"}
		}
	default:
		cfg.InstanceReadyTimeout, cfg.StuckPodGracePeriod = "30m", "60s"
		cfg.UnschedulableGracePeriod, cfg.AbandonedReplacementGracePeriod = "15m", "30s"
		if k.forceDelete {
			cfg.ForceDelete = &controllerconfig.ForceDeleteConfig{OverdueSlack: "2m", NodeUnreachableThreshold: "5m"}
		}
	}
	retry := &controllerconfig.UpdateRetryConfig{MaxAttempts: k.tries, InitialDelay: "1m", MaxDelay: "30m", Multiplier: 2}
	if k.shortDelays {
		retry.InitialDelay, retry.MaxDelay = "20s", "1m"
	}
	cfg.UpdateRetry = retry
	return cfg
}

// repairSettings are the knobs as the engine's input carries them, read
// through the loaders the InferenceReplica controller uses.
type repairSettings struct {
	readyTimeout       time.Duration
	stuckGrace         time.Duration
	unschedulableGrace time.Duration
	abandonedGrace     time.Duration
	retry              *workloadtypes.RetryPolicy
	forceDelete        *workloadtypes.ForceDeletePolicy
	repairBatch        *int32
	requeue            workloadtypes.RequeueIntervals
	audit              *workloadtypes.MigrationAuditPolicy
}

func resolveRepairSettings(t *testing.T, cfg controllerconfig.LifecycleConfig) repairSettings {
	t.Helper()
	var s repairSettings
	var err error
	must := func(what string) {
		if err != nil {
			t.Fatalf("lifecycle config %s: %v", what, err)
		}
	}
	s.readyTimeout, err = cfg.ToInstanceReadyTimeout()
	must("instanceReadyTimeout")
	s.stuckGrace, err = cfg.ToGracePeriod()
	must("stuckPodGracePeriod")
	s.unschedulableGrace, err = cfg.ToUnschedulableGracePeriod()
	must("unschedulableGracePeriod")
	s.abandonedGrace, err = cfg.ToAbandonedReplacementGracePeriod()
	must("abandonedReplacementGracePeriod")
	s.retry, err = cfg.UpdateRetry.ToPolicy()
	must("updateRetry")
	s.forceDelete, err = cfg.ForceDelete.ToPolicy()
	must("forceDelete")
	s.repairBatch, err = cfg.ToRepairBatchSize()
	must("repairBatchSize")
	s.requeue, err = cfg.Requeue.ToIntervals()
	must("requeue")
	s.audit, err = cfg.Audit.ToPolicy()
	must("audit")
	return s
}

// repairShape is the Component's size: how many Instances, and how many
// pods each has (one, or a leader and workers).
type repairShape struct {
	instances int32
	pods      int32
}

// The stories: each names the moves the breadth-first walk draws from.
// The seeded runs draw from all of them.
const (
	storyExit          = "runner-exits"
	storyWaiting       = "pod-waits-on-kubelet"
	storyLost          = "pod-lost"
	storyNode          = "node-lost"
	storySilent        = "kubelet-silent"
	storyRoom          = "no-room"
	storyPushCrashOnce = "push-crash-once"
	storyPushCrashLoop = "push-crash-loop"
	storyPushBadImage  = "push-bad-image"
	storyPushNoReady   = "push-never-ready"
	storyMove          = "move"
)

var repairStories = []string{storyExit, storyWaiting, storyLost, storyNode, storySilent, storyRoom,
	storyPushCrashOnce, storyPushCrashLoop, storyPushBadImage, storyPushNoReady, storyMove}

// repairConfig is one configuration under exploration.
type repairConfig struct {
	shape  repairShape
	policy v1beta1.InstanceRestartPolicy
	knobs  repairKnobs
	story  string
	// lateExit is how many of an Instance's runner deaths the kubelet
	// model first reports with the new run's start alone and the
	// termination one report later.
	lateExit int
	// partition is how many Instances the roll holds on the old
	// revision, as a canary step holds them.
	partition int32
	// moment is the moment of a roll the exploration starts at, one of
	// rollMoments; empty starts at the idle Component.
	moment string
	// strategy is the Component's update strategy at a budget of 10
	// percent; empty keeps RecreatePod at one Instance.
	strategy workloadtypes.UpdateStrategyType
}

func (c repairConfig) String() string {
	s := fmt.Sprintf("%s %s %s %s", c.shape, c.policy, c.knobs, c.story)
	if c.lateExit > 0 {
		s += fmt.Sprintf(" late-exit=%d", c.lateExit)
	}
	if c.partition > 0 {
		s += fmt.Sprintf(" partition=%d", c.partition)
	}
	if c.strategy != "" {
		s += " " + string(c.strategy)
	}
	if c.moment != "" {
		s += " at " + c.moment
	}
	return s
}

// repairMove is one thing the world does between two settles.
type repairMove struct {
	kind   string
	idx    int32
	runner string
	arg    string
	// after is how many passes the engine runs before the move lands, so
	// a fault reaches a pod at a moment of its life the settled state does
	// not show: a pod just created, running before Ready, just promoted.
	after int
}

func (m repairMove) String() string {
	s := m.kind
	if m.arg != "" {
		s += ":" + m.arg
	}
	switch m.kind {
	case "tick", "tick-all", "tick-1m", "node-back", "room-back", "no-room", "webhook-down", "webhook-back", "image-back", "recover-waiting", "node-pods-deleted", "pause", "resume", "resize", "partition":
	default:
		s += fmt.Sprintf("@%d", m.idx)
		if m.runner != "" {
			s += "/" + m.runner
		}
	}
	if m.after > 0 {
		s += fmt.Sprintf("+%dp", m.after)
	}
	return s
}

// repairFinding is one broken invariant, with the shortest path seen.
type repairFinding struct {
	class   string
	message string
	path    string
	picture string
}

// repairMemory is what a node remembers across passes for the checks that
// compare two moments: the pods a held revision had when it held, and
// the pods each gang incarnation was seen with.
type repairMemory struct {
	heldSeen     map[string]map[ktypes.UID]bool
	heldInFlight map[string]map[int32]bool
	gangSeen     map[int32]map[int64]map[ktypes.UID]bool
	eventsAt     int
	// roll is the memory of the roll model: the faults standing in the
	// world and the retry-record accounting.
	roll rollMemory
}

func (m repairMemory) clone() repairMemory {
	out := repairMemory{heldSeen: map[string]map[ktypes.UID]bool{}, heldInFlight: map[string]map[int32]bool{}, gangSeen: map[int32]map[int64]map[ktypes.UID]bool{}, eventsAt: m.eventsAt, roll: m.roll.clone()}
	for rev, uids := range m.heldSeen {
		out.heldSeen[rev] = cloneMap(uids)
	}
	for rev, idxs := range m.heldInFlight {
		out.heldInFlight[rev] = cloneMap(idxs)
	}
	for idx, incs := range m.gangSeen {
		out.gangSeen[idx] = map[int64]map[ktypes.UID]bool{}
		for inc, uids := range incs {
			out.gangSeen[idx][inc] = cloneMap(uids)
		}
	}
	return out
}

func cloneMap[K comparable, V any](m map[K]V) map[K]V {
	if m == nil {
		return nil
	}
	out := make(map[K]V, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// repairSnapshot is a harness at rest: its fields with the client, the
// clock and the recorder taken out, and every object the fake apiserver
// held. A node keeps a snapshot, not a harness, so a frontier of hundreds
// of states holds no fake clients.
type repairSnapshot struct {
	fields       recoveryHarness
	now          time.Time
	holdRecorded bool
	objs         []client.Object
}

func copyHarnessCollections(dst, src *recoveryHarness) {
	dst.mutateErr = cloneMap(src.mutateErr)
	dst.terminatingUntil = cloneMap(src.terminatingUntil)
	dst.crashes = cloneMap(src.crashes)
	dst.lastCrash = cloneMap(src.lastCrash)
	dst.lastRunStart = cloneMap(src.lastRunStart)
	dst.servedPasses = cloneMap(src.servedPasses)
	dst.wedgedPods = cloneMap(src.wedgedPods)
	dst.evicted = cloneMap(src.evicted)
	dst.rejected = cloneMap(src.rejected)
	dst.deadNodes = cloneMap(src.deadNodes)
	dst.cordonedNodes = cloneMap(src.cordonedNodes)
	dst.readinessFails = cloneMap(src.readinessFails)
	dst.kubeletGone = cloneMap(src.kubeletGone)
	dst.imageNameOnNode = cloneMap(src.imageNameOnNode)
	dst.startedImage = cloneMap(src.startedImage)
	dst.crashedInstances = cloneMap(src.crashedInstances)
	dst.lateTerminations = cloneMap(src.lateTerminations)
	dst.killOnce = cloneMap(src.killOnce)
	dst.staysDown = cloneMap(src.staysDown)
	dst.onceCrashed = cloneMap(src.onceCrashed)
	dst.unplaceable = cloneMap(src.unplaceable)
	dst.exitsCleanOnStop = cloneMap(src.exitsCleanOnStop)
	dst.stillStopping = cloneMap(src.stillStopping)
	dst.cut = nil
	dst.blocks = append([]workloadtypes.RetryBlock(nil), src.blocks...)
	dst.heldWarnings = append([]string(nil), src.heldWarnings...)
	dst.failedWarnings = append([]string(nil), src.failedWarnings...)
	dst.events = append([]string(nil), src.events...)
	dst.nodeNames = append([]string(nil), src.nodeNames...)
	dst.holds = append([]workloadtypes.RolloutHold(nil), src.holds...)
	dst.migrations = append([]workloadtypes.MigrationRecord(nil), src.migrations...)
	dst.priorOpening = nil
	dst.verdict = nil
	dst.lastPlan = cloneComponentPlan(src.lastPlan)
}

// cloneComponentPlan copies the plan the last pass kept, so a restored
// branch reads its own instances and maps.
func cloneComponentPlan(p *workloadtypes.ComponentPlan) *workloadtypes.ComponentPlan {
	if p == nil {
		return nil
	}
	out := *p
	out.Instances = cloneInstancePlans(p.Instances)
	out.Runners = slices.Clone(p.Runners)
	out.InstanceTopologyKeys = cloneMap(p.InstanceTopologyKeys)
	out.WorkerSizeByRevision = cloneMap(p.WorkerSizeByRevision)
	out.GangScheduleTimeout = clonePlanValue(p.GangScheduleTimeout)
	out.UpdateStrategy = clonePlanStrategy(p.UpdateStrategy)
	return &out
}

func clonePlanStrategy(in workloadtypes.UpdateStrategy) workloadtypes.UpdateStrategy {
	out := in
	if rolling := in.RollingUpdate; rolling != nil {
		settings := *rolling
		settings.Partition = clonePlanValue(rolling.Partition)
		settings.MaxSurge = clonePlanValue(rolling.MaxSurge)
		settings.MaxUnavailable = clonePlanValue(rolling.MaxUnavailable)
		out.RollingUpdate = &settings
	}
	if inPlace := in.InPlaceUpdateStrategy; inPlace != nil {
		settings := *inPlace
		settings.MarkNotReadyDuringLifecycle = clonePlanValue(inPlace.MarkNotReadyDuringLifecycle)
		out.InPlaceUpdateStrategy = &settings
	}
	return out
}

func clonePlanValue[T any](value *T) *T {
	if value == nil {
		return nil
	}
	out := *value
	return &out
}

// cloneInstancePlans copies each planned instance with its runners and
// overlays, so two branches never share one.
func cloneInstancePlans(in []workloadtypes.InstancePlan) []workloadtypes.InstancePlan {
	if in == nil {
		return nil
	}
	out := make([]workloadtypes.InstancePlan, len(in))
	for i := range in {
		out[i] = in[i]
		out[i].Runners = slices.Clone(in[i].Runners)
		out[i].ExcludedNodes = slices.Clone(in[i].ExcludedNodes)
		out[i].PeerHostnames = slices.Clone(in[i].PeerHostnames)
		if in[i].MigrationOverlay != nil {
			overlay := *in[i].MigrationOverlay
			overlay.HintTargetNodes = slices.Clone(in[i].MigrationOverlay.HintTargetNodes)
			out[i].MigrationOverlay = &overlay
		}
	}
	return out
}

func snapshotHarness(h *recoveryHarness) *repairSnapshot {
	h.t.Helper()
	snap := &repairSnapshot{fields: *h, now: h.clk.Now(), holdRecorded: h.verdict != nil}
	snap.fields.c, snap.fields.clk, snap.fields.recorder = nil, nil, nil
	copyHarnessCollections(&snap.fields, h)
	list := func(l client.ObjectList, each func(client.Object)) {
		if err := h.c.List(h.ctx, l); err != nil {
			h.t.Fatalf("snapshot list %T: %v", l, err)
		}
		switch items := l.(type) {
		case *corev1.PodList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *corev1.NodeList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *corev1.ConfigMapList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *appsv1.ControllerRevisionList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *discoveryv1.EndpointSliceList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *v1beta1.InferenceReplicaList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		case *v1beta1.InferenceServiceList:
			for i := range items.Items {
				each(&items.Items[i])
			}
		}
	}
	keep := func(obj client.Object) {
		copied := obj.DeepCopyObject().(client.Object)
		// A Terminating pod whose kubelet stopped is shown without the
		// finalizer that keeps it in the fake apiserver; the stored object
		// has it, and a restore needs it back.
		if pod, ok := copied.(*corev1.Pod); ok && pod.DeletionTimestamp != nil && len(pod.Finalizers) == 0 {
			pod.Finalizers = []string{terminationFinalizer}
		}
		snap.objs = append(snap.objs, copied)
	}
	list(&v1beta1.InferenceServiceList{}, keep)
	list(&v1beta1.InferenceReplicaList{}, keep)
	list(&appsv1.ControllerRevisionList{}, keep)
	list(&corev1.NodeList{}, keep)
	list(&corev1.PodList{}, keep)
	list(&corev1.ConfigMapList{}, keep)
	list(&discoveryv1.EndpointSliceList{}, keep)
	return snap
}

func (w *repairWorld) restore(snap *repairSnapshot) *recoveryHarness {
	w.t.Helper()
	h := &recoveryHarness{}
	*h = snap.fields
	copyHarnessCollections(h, &snap.fields)
	h.clk = clocktesting.NewFakeClock(snap.now)
	h.recorder = record.NewFakeRecorder(8192)
	if snap.holdRecorded && len(h.holds) > 0 {
		h.verdict = &h.holds[len(h.holds)-1]
	}
	objs := make([]client.Object, 0, len(snap.objs))
	for _, obj := range snap.objs {
		objs = append(objs, obj.DeepCopyObject().(client.Object))
	}
	h.c = fake.NewClientBuilder().WithScheme(w.scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(objs...).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: h.interceptCreate, Delete: h.interceptDelete,
			Get: h.interceptGet, List: h.interceptList, Update: h.interceptUpdate,
		}).
		Build()
	return h
}

// repairNode is one explored state: the snapshot, what the node remembers,
// the moves that led here, the state's key, and what the settle that
// produced it showed.
type repairNode struct {
	snap   *repairSnapshot
	mem    repairMemory
	path   []repairMove
	key    string
	quiet  bool
	timers int
	found  []repairFinding
	image  string
}

// repairWorld builds harnesses for one configuration and runs the engine
// over them.
type repairWorld struct {
	t        *testing.T
	cfg      repairConfig
	settings repairSettings
	nodes    []string
	scheme   *k8sruntime.Scheme
	// revImage names the image a revision renders, for the state key and
	// the pictures.
	revImage map[string]string
	passes   int
	// settlePasses bounds the passes one settle may take.
	settlePasses int
	// startNode is the configuration's start state, built once and copied
	// for every exploration and run.
	startNode *repairNode
}

const (
	repairStep     = 5 * time.Second
	repairPodGrace = 10 * time.Second
)

func newRepairWorld(t *testing.T, cfg repairConfig) *repairWorld {
	t.Helper()
	w := &repairWorld{t: t, cfg: cfg, settings: resolveRepairSettings(t, cfg.knobs.lifecycleConfig()), revImage: map[string]string{}, scheme: makeScheme(t)}
	nodes := int(cfg.shape.instances)/2 + 2
	for i := 0; i < nodes; i++ {
		w.nodes = append(w.nodes, fmt.Sprintf("node-%c", 'a'+i))
	}
	w.settlePasses = 24 + 10*int(cfg.shape.instances)
	return w
}

// retarget points the harness at a revision rendered from image, keeping
// the gang's worker count, which setTarget renders at one.
func (w *repairWorld) retarget(h *recoveryHarness, rev *appsv1.ControllerRevision, image string) {
	paused := h.desired.Paused
	h.setTarget(rev, image)
	h.desired.Paused = paused
	if w.cfg.shape.pods > 1 {
		h.desired.Runners = workloadtypes.RunnersWithWorkerSize(h.desired.Runners, w.cfg.shape.pods-1)
	}
	w.revImage[rev.Name] = image
}

// root is the Component settled on its first revision with every Instance
// serving, the world's starting state.
func (w *repairWorld) root() *repairNode {
	w.t.Helper()
	h := newRecoveryHarnessFor(w.t, w.cfg.shape.pods > 1, constants.MainContainerName)
	h.recorder = record.NewFakeRecorder(8192)
	h.replicas = w.cfg.shape.instances
	policy := v1beta1convert.InstanceRestartPolicyToWorkload(w.cfg.policy)
	h.lifecycle.RestartPolicy = &policy
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	rolling := &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable}
	if w.cfg.partition > 0 {
		partition := w.cfg.partition
		rolling.Partition = &partition
	}
	strategy := workloadtypes.UpdateStrategyRecreatePod
	if w.cfg.strategy != "" {
		strategy, rolling = w.cfg.strategy, rollingUpdateFor(w.cfg.strategy, w.cfg.partition)
	}
	// The operator's resize needs the owner-aware batch writer, as
	// the manager wires it; the idle model keeps the one-row path.
	h.atomicStatus = w.cfg.moment != ""
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{Type: strategy, RollingUpdate: rolling}
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: w.settings.readyTimeout}
	h.retryPolicy = w.settings.retry
	h.stuckGrace = w.settings.stuckGrace
	h.unschedulableGrace = w.settings.unschedulableGrace
	h.retiredReplacementGrace = w.settings.abandonedGrace
	h.forceDelete = w.settings.forceDelete
	h.repairBatchSize = w.settings.repairBatch
	h.requeue = w.settings.requeue
	h.migrationAudit = w.settings.audit
	h.podGrace = repairPodGrace
	h.routed = true
	h.stepFloor, h.stepCap = repairStep, repairStep
	h.crashAfterServed = 1
	h.crashEverySet = true
	h.terminationLagsFor = w.cfg.lateExit
	h.useNodes(w.nodes...)
	w.revImage[h.revV1.Name] = goodImage
	w.revImage[h.revBad.Name] = badImage
	w.revImage[h.revFixed.Name] = fixedImage
	w.retarget(h, h.revV1, goodImage)
	node := &repairNode{mem: repairMemory{heldSeen: map[string]map[ktypes.UID]bool{}, heldInFlight: map[string]map[int32]bool{}, gangSeen: map[int32]map[int64]map[ktypes.UID]bool{}, roll: newRollMemory()}, image: goodImage}
	if !h.run(40+10*int(w.cfg.shape.instances), func() bool { return w.settled(h) }) {
		h.dumpState("initial create")
		w.t.Fatalf("[%s] the initial create never settled on the first revision", w.cfg)
	}
	h.events, h.holds, h.heldWarnings, h.failedWarnings = nil, nil, nil, nil
	w.finish(node, h)
	return node
}

// settled reports whether every Instance is Ready on the target revision
// with no operation and its whole pod set serving.
func (w *repairWorld) settled(h *recoveryHarness) bool {
	rows := h.irStatuses()
	if int32(len(rows)) != w.cfg.shape.instances {
		return false
	}
	for _, s := range rows {
		if s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != h.target.Name {
			return false
		}
		if !w.servingSet(h, s.Index) {
			return false
		}
	}
	return true
}

// servingSet reports whether the Instance's whole pod set is Ready and in
// the serving gate.
func (w *repairWorld) servingSet(h *recoveryHarness, idx int32) bool {
	pods := h.podsOf(idx)
	if int32(len(pods)) != w.cfg.shape.pods {
		return false
	}
	for _, pod := range pods {
		if !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
			return false
		}
	}
	return true
}

// pass runs one reconcile and moves the clock one step, as the harness's
// own step does.
func (w *repairWorld) pass(n *repairNode, h *recoveryHarness) {
	w.t.Helper()
	res, err := h.pass()
	w.passes++
	if err != nil {
		n.found = append(n.found, repairFinding{class: "error", message: fmt.Sprintf("Reconcile returned an error: %v", err)})
	}
	advance := h.stepFloor
	if res.RequeueAfter > advance {
		advance = res.RequeueAfter
	}
	if h.stepCap > 0 && advance > h.stepCap {
		advance = h.stepCap
	}
	h.clk.Step(advance)
	w.observe(n, h)
}

// waitReason reports whether a failure record's reason is a wait's reading
// rather than a death of the set.
func waitReason(reason string) bool {
	switch reason {
	case workloadtypes.WaitingReasonUnschedulable, workloadtypes.RejectionReasonAdmissionUnavailable, workloadtypes.WaitingReasonNodeUnknown,
		workloadtypes.WaitingReasonCapacityProvisioning, workloadtypes.WaitingReasonPodGroupTerminating, workloadtypes.WaitingReasonSourceUnrouted:
		return true
	}
	return false
}

// repairOfPromotedSet reports whether the row of Instance idx runs rev and
// is under a repair, or stands Ready on it: a pod of rev created for it is
// the repair of a set that served, not a fresh start at the revision.
func repairOfPromotedSet(rows []workloadtypes.InstanceStatus, idx int32, rev string) bool {
	for _, s := range rows {
		if s.Index != idx || s.RunningRevision != rev {
			continue
		}
		if s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationRestart {
			return true
		}
		return s.Phase == workloadtypes.InstancePhaseReady || s.Phase == workloadtypes.InstancePhaseRestarting
	}
	return false
}

// short is the image a revision renders, the way the pictures name it.
func (w *repairWorld) short(rev string) string {
	if rev == "" {
		return "-"
	}
	if image, ok := w.revImage[rev]; ok {
		return strings.TrimPrefix(image, "registry.test/serving:")
	}
	return query.RevisionFromName(rev).Hash()
}

func terminationText(t *workloadtypes.InstanceTermination) string {
	if t == nil {
		return "no record"
	}
	return fmt.Sprintf("%s/%s %s", t.PodName, t.ContainerName, t.Reason)
}

// key is the state as the engine's next decision reads it: the rows, the
// retry records, every pod's kubelet report, the faults standing in the
// world and which timers are still to run. Time itself is left out, so
// two paths that reach the same picture merge.
func (w *repairWorld) key(h *recoveryHarness) string {
	var b strings.Builder
	rows := h.irStatuses()
	sort.Slice(rows, func(i, j int) bool { return rows[i].Index < rows[j].Index })
	for _, s := range rows {
		fmt.Fprintf(&b, "%d:%s:%s:%s:%d", s.Index, s.Phase, w.short(s.RunningRevision), w.short(s.TargetRevision), s.Incarnation)
		if s.Operation != nil {
			fmt.Fprintf(&b, ":%s/%s/%s/%d", s.Operation.Type, s.Operation.Step, s.Operation.Waiting, s.Operation.RetryCount)
		}
		if s.LastFailure != nil {
			fmt.Fprintf(&b, ":lf=%s/%t", s.LastFailure.Reason, s.LastFailure.ContainerName != "")
		}
		fmt.Fprintf(&b, ":rs=%t|", s.ReadySince != nil)
	}
	b.WriteString("#")
	for _, blk := range h.blocks {
		fmt.Fprintf(&b, "%s:%s:%d;", w.short(blk.TargetRevision), blk.State, blk.AttemptsStarted)
	}
	b.WriteString("#")
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("key: list pods: %v", err)
	}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	for i := range pods.Items {
		pod := &pods.Items[i]
		fmt.Fprintf(&b, "%s:%s:%s:%s:%s:%t:%t:%t:%t:%t:%t:%t;",
			strings.TrimPrefix(pod.Name, recoveryOwner+"-"), w.short(revisionNameOf(pod)), pod.Labels[query.LabelInstanceIncarnation], pod.Status.Phase,
			containerStateText(pod), podConditionTrue(pod, corev1.PodReady), podreadiness.IsServing(pod), podConditionTrue(pod, corev1.ContainersReady),
			pod.DeletionTimestamp != nil, h.kubeletStopped(pod), h.wedgeReasonFor(pod) != "" || h.evicted[wedgeKey(pod)], h.killOnce[pod.Name])
	}
	fmt.Fprintf(&b, "#dead=%d room=%t webhook=%t fault=%s imageback=%t target=%s", len(h.deadNodes), h.placementHeld, h.admissionDown, h.wedge, h.badImageHeals, w.short(h.target.Name))
	fmt.Fprintf(&b, " replicas=%d partition=%d paused=%t", h.replicas, partitionOf(h), h.desired.Paused)
	for _, m := range h.migrations {
		fmt.Fprintf(&b, " move=%s", m.Phase)
	}
	return b.String()
}

// revisionNameOf is the revision a pod's label names, through the names
// the world has seen.
func revisionNameOf(pod *corev1.Pod) string {
	hash := pod.Labels[query.LabelRevisionHash]
	if hash == "" {
		return ""
	}
	return recoveryOwner + "-" + string(workloadtypes.ComponentEngine) + "-" + hash
}

func containerStateText(pod *corev1.Pod) string {
	if len(pod.Status.ContainerStatuses) == 0 {
		return "-"
	}
	cs := pod.Status.ContainerStatuses[0]
	switch {
	case cs.State.Waiting != nil:
		return "W:" + cs.State.Waiting.Reason
	case cs.State.Terminated != nil:
		return fmt.Sprintf("T:%d", cs.State.Terminated.ExitCode)
	case cs.State.Running != nil:
		return fmt.Sprintf("R%d", cs.RestartCount)
	}
	return "-"
}

// repairTimer is one instant the engine or the kubelet model waits for.
type repairTimer struct {
	kind string
	at   time.Time
}

// timers lists every deadline and grace still to run: operation
// deadlines, the retry record's next attempt, a stopped repair's next
// try, the stuck-pod grace of a pod not serving, the unschedulable grace,
// a Terminating pod's own deadline and the force-delete slack past it, the
// node evidence threshold, the crash window after a promote, and the
// kubelet model's own termination grace.
func (w *repairWorld) timers(h *recoveryHarness) []repairTimer {
	now := h.clk.Now()
	window := time.Duration(workloadops.ProvenWindowSeconds(h.minReadySeconds, w.settings.stuckGrace)) * time.Second
	var out []repairTimer
	// The clock steps after each reconcile, so the last reconcile ran one
	// step ago: a timer due since then, this very instant included, is
	// still pending, and the kubelet and the engine act on it at the
	// start of the next pass.
	last := now.Add(-repairStep)
	add := func(kind string, at time.Time) {
		if !at.IsZero() && !at.Before(last) {
			out = append(out, repairTimer{kind: kind, at: at})
		}
	}
	in := workloadtypes.ReconcileInput{UpdateRetryPolicy: h.retryPolicy, Clock: h.clk}
	rows := h.irStatuses()
	for i := range rows {
		s := rows[i]
		if s.Operation != nil && !s.Operation.Deadline.IsZero() {
			add("deadline", s.Operation.Deadline.Time)
		}
		if at, owed := workloadops.RepairRetryAt(in, &s); owed {
			add("repair-retry", at)
		}
		if s.Phase == workloadtypes.InstancePhaseReady && s.ReadySince != nil && w.settings.stuckGrace > 0 {
			add("crash-window", s.ReadySince.Add(w.settings.stuckGrace))
		}
	}
	for _, blk := range h.blocks {
		if blk.NextRetryAt != nil {
			add("retry", blk.NextRetryAt.Time)
		}
	}
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("timers: list pods: %v", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.DeletionTimestamp != nil {
			add("terminating", pod.DeletionTimestamp.Time)
			if w.settings.forceDelete != nil {
				add("force-delete", pod.DeletionTimestamp.Add(w.settings.forceDelete.OverdueSlack))
			}
			continue
		}
		if w.settings.stuckGrace > 0 && !(podConditionTrue(pod, corev1.PodReady) && podreadiness.IsServing(pod)) {
			add("start-grace", pod.CreationTimestamp.Add(w.settings.stuckGrace))
			for _, cond := range pod.Status.Conditions {
				if cond.Type == corev1.ContainersReady && cond.Status != corev1.ConditionTrue {
					add("unready-grace", cond.LastTransitionTime.Add(w.settings.stuckGrace))
				}
			}
		}
		// A pod that is Ready counts as serving for the roll only once it
		// has held Ready for the proven window, so a pod that came back
		// after a restart holds its Instance's budget slot until then.
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				add("comeback-window", cond.LastTransitionTime.Add(window))
			}
		}
		if _, since, refused := workloadtypes.PodUnschedulable(pod); refused && w.settings.unschedulableGrace > 0 {
			add("unschedulable-grace", since.Add(w.settings.unschedulableGrace))
		}
	}
	for _, until := range h.terminatingUntil {
		add("termination-grace", until)
	}
	if w.settings.forceDelete != nil && len(h.deadNodes) > 0 {
		nodes := &corev1.NodeList{}
		if err := h.c.List(h.ctx, nodes); err != nil {
			w.t.Fatalf("timers: list nodes: %v", err)
		}
		for i := range nodes.Items {
			node := &nodes.Items[i]
			if !h.deadNodes[node.Name] {
				continue
			}
			for _, cond := range node.Status.Conditions {
				if cond.Type == corev1.NodeReady && cond.Status != corev1.ConditionTrue {
					add("node-threshold", cond.LastTransitionTime.Add(w.settings.forceDelete.NodeUnreachableThreshold))
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].at.Before(out[j].at) })
	return out
}

func (w *repairWorld) timerKinds(h *recoveryHarness) []string {
	seen := map[string]bool{}
	var out []string
	for _, t := range w.timers(h) {
		if !seen[t.kind] {
			seen[t.kind] = true
			out = append(out, t.kind)
		}
	}
	sort.Strings(out)
	return out
}

// settle runs passes until the state stops changing, then decides what
// the settled state says.
func (w *repairWorld) settle(n *repairNode, h *recoveryHarness) {
	prev := w.key(h)
	stable := 0
	before := len(h.livePods())
	n.quiet = false
	for i := 0; i < w.settlePasses; i++ {
		w.pass(n, h)
		k := w.key(h)
		if k == prev {
			stable++
			if stable >= 1 {
				n.quiet = true
				break
			}
			continue
		}
		stable = 0
		prev = k
	}
	if !n.quiet {
		n.found = append(n.found, repairFinding{class: "churn",
			message: fmt.Sprintf("the state kept changing for %d passes (%d live pods before, %d after)", w.settlePasses, before, len(h.livePods()))})
	}
}

// finish records a node's key, its pending timers, its picture, and the
// settled-state checks.
func (w *repairWorld) finish(n *repairNode, h *recoveryHarness) {
	kinds := w.timerKinds(h)
	n.key = w.key(h) + " timers=" + strings.Join(kinds, ",")
	n.timers = len(kinds)
	n.image = strings.TrimPrefix(w.revImage[h.target.Name], "registry.test/serving:")
	if n.quiet && n.timers == 0 {
		w.checkSettled(n, h)
	}
	if n.reportable() {
		picture := w.picture(h)
		for i := range n.found {
			n.found[i].picture = picture
		}
	}
	n.snap = snapshotHarness(h)
}

// reportable reports whether the node's settle showed a class the report
// prints with a picture: anything but a named or known wait.
func (n *repairNode) reportable() bool {
	for _, f := range n.found {
		switch {
		case strings.HasPrefix(f.class, "named-wait"), strings.HasPrefix(f.class, "known-"):
		case f.class == "gap-filled-under-none", f.class == "gang-member-refilled-while-forming", f.class == "repair-of-ready-row-under-held-record", f.class == "attempt-in-flight-finished-after-held":
		default:
			return true
		}
	}
	return false
}

// The event reasons that name a wait or a failure for an operator.
var repairNamedReasons = []workloadtypes.EventReason{
	workloadtypes.EventReasonRepairHeld, workloadtypes.EventReasonRepairRetriesExhausted, workloadtypes.EventReasonRepairWaitingOnWorkload,
	workloadtypes.EventReasonDrainOverdue, workloadtypes.EventReasonPodDeleteBlockedByFinalizer, workloadtypes.EventReasonMigrationParked,
	workloadtypes.EventReasonInstanceFailed, workloadtypes.EventReasonRetryHeld, workloadtypes.EventReasonRepairRevisionGone,
	workloadtypes.EventReasonMigrationDeferred, workloadtypes.EventReasonMigrationPolicyUnconfigured, workloadtypes.EventReasonInstanceReadyTimeoutUnconfigured,
}

// named reports the reason the state gives an operator for an Instance
// that does not serve, or "" when nothing names it.
func (w *repairWorld) named(n *repairNode, h *recoveryHarness, s workloadtypes.InstanceStatus) string {
	if s.Phase == workloadtypes.InstancePhaseFailed && s.LastFailure != nil && s.LastFailure.Reason != "" {
		return "Failed:" + s.LastFailure.Reason
	}
	if s.Operation != nil && s.Operation.Waiting != "" {
		return "waiting:" + s.Operation.Waiting
	}
	if s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationMigrate {
		for _, record := range h.migrations {
			if record.RequestUUID == s.Operation.RequestUUID {
				return "move:" + string(record.Phase)
			}
		}
		return "move"
	}
	if s.LastFailure != nil && strings.Contains(s.LastFailure.Message, "crash loop") {
		return "crash-loop-named"
	}
	// The operator's pause withholds the next operation: a row with none
	// waits for the resume, and the pause is what names it.
	if h.desired.Paused && s.Operation == nil {
		return "paused"
	}
	rev := s.RunningRevision
	if rev == "" {
		rev = s.TargetRevision
	}
	if hold := h.verdict; hold != nil {
		namesRevision := (hold.Gate == workloadtypes.RolloutHoldGateRetryBlock || hold.Gate == workloadtypes.RolloutHoldGateHeld) &&
			(hold.Target == rev || hold.Target == s.TargetRevision || hold.Target == h.target.Name)
		// A budget hold is the roll's reason for every Instance it has
		// not moved yet: they wait their turn behind it.
		queued := hold.Gate == workloadtypes.RolloutHoldGateBudget && s.Operation == nil && s.RunningRevision != h.target.Name
		if holdNamesInstance(hold, s.Index) || slices.Contains(namedRebuilds(hold.Reason), s.Index) || namesRevision || queued {
			return "hold:" + string(hold.Gate)
		}
	}
	// A warning announced once for this row's episode stays named for the
	// episode, however long ago it was raised.
	for _, reason := range repairNamedReasons {
		if status.Announced(s, reason) {
			return "announced:" + string(reason)
		}
	}
	if b := h.findBlock(rev); b != nil && b.State == workloadtypes.RetryBlockHeld {
		return "retry-record-held"
	}
	podNames := map[string]bool{}
	for _, pod := range h.podsOf(s.Index) {
		podNames[pod.Name] = true
	}
	instanceKey := workloadtypes.InstanceKey(workloadtypes.ComponentEngine, s.Index)
	for _, e := range h.events[min(n.mem.eventsAt, len(h.events)):] {
		named := false
		for _, reason := range repairNamedReasons {
			if strings.Contains(e, " "+string(reason)+" ") {
				named = true
			}
		}
		if !named {
			continue
		}
		if strings.Contains(e, instanceKey) {
			return "event:" + strings.Fields(e)[1]
		}
		for name := range podNames {
			if strings.Contains(e, name) {
				return "event:" + strings.Fields(e)[1]
			}
		}
	}
	return ""
}

// checkSettled judges a state the engine has settled in with nothing left
// to wait for: every Instance serves, or names why it does not.
func (w *repairWorld) checkSettled(n *repairNode, h *recoveryHarness) {
	rows := h.irStatuses()
	for _, s := range rows {
		if s.Phase == workloadtypes.InstancePhaseReady && w.servingSet(h, s.Index) {
			continue
		}
		if reason := w.named(n, h, s); reason != "" {
			n.found = append(n.found, repairFinding{class: "named-wait:" + strings.SplitN(reason, ":", 2)[0], message: fmt.Sprintf("Instance %d does not serve and names %s", s.Index, reason)})
			continue
		}
		if known := w.knownWait(h, s.Index); known != "" {
			n.found = append(n.found, repairFinding{class: "known-wait:" + known, message: fmt.Sprintf("Instance %d does not serve: %s", s.Index, known)})
			continue
		}
		rev := s.RunningRevision
		if rev == "" {
			rev = s.TargetRevision
		}
		class := "rebuild-never-comes"
		if b := h.findBlock(rev); b != nil && b.State == workloadtypes.RetryBlockHeld {
			class = "no-way-out"
		}
		n.found = append(n.found, repairFinding{class: class,
			message: fmt.Sprintf("Instance %d (%s, %s, incarnation %d) does not serve, nothing names why, no deadline or grace is left to run", s.Index, s.Phase, w.short(s.RunningRevision), s.Incarnation)})
	}
	if int32(len(rows)) < h.replicas {
		class := "rebuild-never-comes"
		if b := h.findBlock(h.target.Name); b != nil && b.State == workloadtypes.RetryBlockHeld {
			// A new Instance is created on the target revision, and the
			// target's retries are spent: the create waits for the
			// operator to release the revision or push another.
			class = "known-wait:scale-up-under-a-held-revision"
		} else if h.desired.Paused {
			// The operator's pause withholds the create of a new Instance
			// as it withholds every other new operation.
			class = "known-wait:scale-up-under-a-paused-roll"
		}
		n.found = append(n.found, repairFinding{class: class, message: fmt.Sprintf("only %d of %d Instances have a row", len(rows), h.replicas)})
	}
	w.checkFaultsCleared(n, h)
}

// knownWait names a wait the engine holds by design and this model does
// not fail on: a pod of the Instance sits on a kubelet that stopped
// reporting, and either the Node under it still reads healthy or no
// force-delete policy lets the engine free a pod there. The engine reads
// such a pod as the kubelet last reported it and waits for its node; the
// study records what the operator sees meanwhile.
func (w *repairWorld) knownWait(h *recoveryHarness, idx int32) string {
	if w.attemptWaitsUnderThePause(h, idx) {
		return "attempt-waits-under-the-pause"
	}
	if w.waitsBehindAHeldPod(h, idx) {
		return "behind-a-pod-the-kubelet-holds-while-the-roll-is-open"
	}
	if w.attemptStandsOnAStoppedKubelet(h, idx) {
		// Another Instance's attempt holds the budget or the surge slot
		// and cannot finish: a pod of its old set sits on a kubelet that
		// stopped reporting, which only the force-delete policy or an
		// operator frees. This Instance's repair, or the roll's turn for
		// it, waits behind that attempt, and the pass publishes no hold
		// naming this Instance while the attempt is in flight.
		return "repair-behind-an-attempt-on-a-lost-kubelet"
	}
	pods := h.podsOf(idx)
	all := &corev1.PodList{}
	if err := h.c.List(h.ctx, all, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("known wait: list pods: %v", err)
	}
	var own []*corev1.Pod
	for i := range all.Items {
		if i2, ok := query.InstanceIdxFromLabels(&all.Items[i]); ok && i2 == idx {
			own = append(own, &all.Items[i])
		}
	}
	if len(own) == 0 {
		return ""
	}
	silent, nodeEvidence := false, false
	for _, pod := range own {
		if !h.kubeletStopped(pod) {
			continue
		}
		silent = true
		if h.deadNodes[pod.Spec.NodeName] {
			nodeEvidence = true
		}
	}
	_ = pods
	switch {
	case !silent:
		return ""
	case !nodeEvidence:
		// The pod's kubelet stopped while its Node still reports Ready:
		// no reader of node health can tell this pod from a healthy one.
		return "kubelet-silent-node-reads-healthy"
	case w.settings.forceDelete == nil:
		// The Node reports the loss, and only the force-delete policy
		// lets the engine free a pod on it.
		return "node-lost-force-delete-off"
	case w.anotherAttemptOpen(h, idx):
		// The force delete of a serving Instance's lost node runs in the
		// create pass; with another Instance's attempt open, the model
		// reads this pod's wait as known. The lock
		// TestRepair_AHeldRepairDoesNotStopTheForceDeleteOfALostNode locks in
		// the held repair that must not stop that delete.
		return "lost-node-behind-another-attempt"
	}
	return ""
}

// attemptStandsOnAStoppedKubelet reports whether an Instance other than
// idx has an attempt open (a repair or a roll's update) with a pod on a
// kubelet that stopped reporting, so the attempt cannot finish on its own.
func (w *repairWorld) attemptStandsOnAStoppedKubelet(h *recoveryHarness, idx int32) bool {
	for _, s := range h.irStatuses() {
		if s.Index == idx || s.Operation == nil {
			continue
		}
		for _, pod := range podsOfEveryPhase(h, s.Index) {
			if h.kubeletStopped(pod) {
				return true
			}
		}
	}
	return false
}

// anotherAttemptOpen reports whether an Instance other than idx carries an
// operation, or a move is in flight.
func (w *repairWorld) anotherAttemptOpen(h *recoveryHarness, idx int32) bool {
	for _, s := range h.irStatuses() {
		if s.Index != idx && s.Operation != nil {
			return true
		}
	}
	for _, record := range h.migrations {
		switch record.Phase {
		case workloadtypes.MigrationPhaseCompleted, workloadtypes.MigrationPhaseFailed:
		default:
			return true
		}
	}
	return false
}

// picture renders the state for a report.
func (w *repairWorld) picture(h *recoveryHarness) string {
	var parts []string
	for _, s := range h.irStatuses() {
		row := fmt.Sprintf("row %d %s on %s inc=%d", s.Index, s.Phase, w.short(s.RunningRevision), s.Incarnation)
		if s.Operation != nil {
			row += fmt.Sprintf(" op=%s/%s", s.Operation.Type, s.Operation.Step)
			if s.Operation.Waiting != "" {
				row += " waiting=" + s.Operation.Waiting
			}
			if s.Operation.Reason != "" {
				row += fmt.Sprintf(" reason=%q", s.Operation.Reason)
			}
		}
		if s.LastFailure != nil {
			row += fmt.Sprintf(" lastFailure=%s", terminationText(s.LastFailure))
		}
		parts = append(parts, row)
	}
	for _, b := range h.blocks {
		parts = append(parts, fmt.Sprintf("retry record %s %s attempts=%d reason=%q", w.short(b.TargetRevision), b.State, b.AttemptsStarted, b.Reason))
	}
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err == nil {
		sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
		for i := range pods.Items {
			pod := &pods.Items[i]
			text := fmt.Sprintf("pod %s %s inc=%s %s %s ready=%t serving=%t node=%s", strings.TrimPrefix(pod.Name, recoveryOwner+"-"), w.short(revisionNameOf(pod)), pod.Labels[query.LabelInstanceIncarnation],
				pod.Status.Phase, containerStateText(pod), podConditionTrue(pod, corev1.PodReady), podreadiness.IsServing(pod), pod.Spec.NodeName)
			if pod.DeletionTimestamp != nil {
				text += " terminating"
			}
			if h.kubeletStopped(pod) {
				text += " kubelet-stopped"
			}
			parts = append(parts, text)
		}
	}
	if h.verdict != nil {
		parts = append(parts, fmt.Sprintf("hold %s: %s", h.verdict.Gate, h.verdict.Reason))
	}
	parts = append(parts, fmt.Sprintf("spec replicas=%d partition=%d paused=%t target=%s", h.replicas, partitionOf(h), h.desired.Paused, w.short(h.target.Name)))
	events := h.events
	if len(events) > 6 {
		events = events[len(events)-6:]
	}
	for _, e := range events {
		parts = append(parts, "event "+e)
	}
	return strings.Join(parts, "\n      ")
}

// moves lists what the world may do next in the node's story.
func (w *repairWorld) moves(n *repairNode, h *recoveryHarness, all bool) []repairMove {
	var out []repairMove
	if n.timers > 0 {
		out = append(out, repairMove{kind: "tick"}, repairMove{kind: "tick-all"})
	}
	story := func(name string) bool { return all || w.cfg.story == name }
	targets := w.targets(h)
	delays := []int{0, 2}
	if all {
		delays = []int{0, 1, 2, 4}
	}
	for _, tgt := range targets {
		for _, after := range delays {
			if story(storyExit) || story(storyPushCrashOnce) || story(storyMove) || story(storyRoom) {
				out = append(out, repairMove{kind: "exit", idx: tgt.idx, runner: tgt.runner, after: after})
			}
			if story(storyWaiting) {
				out = append(out, repairMove{kind: "waiting", idx: tgt.idx, runner: tgt.runner, arg: "ImagePullBackOff", after: after})
				out = append(out, repairMove{kind: "waiting", idx: tgt.idx, runner: tgt.runner, arg: "CrashLoopBackOff", after: after})
			}
			if story(storyLost) || story(storyNode) || story(storySilent) || story(storyRoom) || story(storyMove) || story(storyPushBadImage) {
				out = append(out, repairMove{kind: "delete", idx: tgt.idx, runner: tgt.runner, after: after})
			}
			if story(storyLost) {
				out = append(out, repairMove{kind: "evict", idx: tgt.idx, after: after})
			}
			if story(storySilent) {
				out = append(out, repairMove{kind: "kubelet-silent", idx: tgt.idx, runner: tgt.runner, after: after})
			}
			if story(storyNode) && len(h.deadNodes) == 0 {
				out = append(out, repairMove{kind: "node-lost", idx: tgt.idx, runner: tgt.runner, after: after})
			}
		}
	}
	if story(storyWaiting) {
		out = append(out, repairMove{kind: "waiting-all", arg: "ImagePullBackOff"}, repairMove{kind: "recover-waiting"})
	}
	if story(storyExit) {
		out = append(out, repairMove{kind: "tick-1m"})
	}
	if story(storyNode) && len(h.deadNodes) > 0 {
		out = append(out, repairMove{kind: "node-pods-deleted"}, repairMove{kind: "node-back"})
	}
	if story(storySilent) && len(h.kubeletGone) > 0 {
		out = append(out, repairMove{kind: "kubelet-back"})
	}
	if story(storyRoom) {
		if h.placementHeld {
			out = append(out, repairMove{kind: "room-back"})
		} else {
			out = append(out, repairMove{kind: "no-room"})
		}
		if h.admissionDown {
			out = append(out, repairMove{kind: "webhook-back"})
		} else {
			out = append(out, repairMove{kind: "webhook-down"})
		}
	}
	pushes := map[string]string{storyPushCrashOnce: crashOnceAfterServingImage, storyPushCrashLoop: crashAfterServingImage, storyPushBadImage: badImage, storyPushNoReady: stuckImage}
	for name, image := range pushes {
		if story(name) && h.desired.PodSpec.Containers[0].Image == goodImage {
			out = append(out, repairMove{kind: "push", arg: strings.TrimPrefix(image, "registry.test/serving:")})
		}
	}
	if (story(storyPushCrashOnce) || story(storyPushCrashLoop) || story(storyPushBadImage) || story(storyPushNoReady)) && h.desired.PodSpec.Containers[0].Image != goodImage && h.desired.PodSpec.Containers[0].Image != fixedImage {
		out = append(out, repairMove{kind: "push", arg: "v2"})
	}
	if story(storyPushBadImage) && h.desired.PodSpec.Containers[0].Image == badImage && !h.badImageHeals {
		out = append(out, repairMove{kind: "image-back"})
	}
	if story(storyMove) && len(h.migrations) == 0 && w.movable(h, 0) {
		out = append(out, repairMove{kind: "move", idx: 0})
	}
	out = append(out, w.rollMoves(h, all)...)
	sort.SliceStable(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// repairTarget is one pod a fault may land on: an Instance and a runner.
type repairTarget struct {
	idx    int32
	runner string
}

// targets picks the pods the walk puts faults on: the lowest-indexed
// Instance that serves whole on the target revision, the lowest-indexed
// one that serves whole on another revision, and the lowest-indexed one
// that does not serve whole; in a gang the leader and the first worker
// of each.
func (w *repairWorld) targets(h *recoveryHarness) []repairTarget {
	rows := h.irStatuses()
	sort.Slice(rows, func(i, j int) bool { return rows[i].Index < rows[j].Index })
	chosen := map[string]int32{}
	for _, s := range rows {
		kind := "partial"
		switch whole := s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && w.servingSet(h, s.Index); {
		case whole && s.RunningRevision == h.target.Name:
			kind = "on-target"
		case whole:
			kind = "off-target"
		}
		if _, ok := chosen[kind]; !ok {
			chosen[kind] = s.Index
		}
	}
	var out []repairTarget
	for _, kind := range []string{"on-target", "off-target", "partial"} {
		idx, ok := chosen[kind]
		if !ok {
			continue
		}
		if w.cfg.shape.pods > 1 {
			out = append(out, repairTarget{idx: idx, runner: workloadtypes.RunnerLeader}, repairTarget{idx: idx, runner: workloadtypes.RunnerWorker})
		} else {
			out = append(out, repairTarget{idx: idx})
		}
	}
	return out
}

// movable reports whether a move of Instance idx can be filed: a routed
// pod of it is placed on a node.
func (w *repairWorld) movable(h *recoveryHarness, idx int32) bool {
	fromNode := ""
	for _, pod := range h.podsOf(idx) {
		if query.RoutedRunner(pod) {
			fromNode = pod.Spec.NodeName
		}
	}
	return fromNode != ""
}

// podFor is the live pod of runner at idx a fault lands on, or nil.
func (w *repairWorld) podFor(h *recoveryHarness, idx int32, runner string) *corev1.Pod {
	for _, pod := range h.podsOf(idx) {
		if runner == "" || pod.Labels[query.LabelRunner] == runner {
			return pod
		}
	}
	return nil
}

// apply plays one move on a copy of the node and settles the engine.
func (w *repairWorld) apply(n *repairNode, mv repairMove) *repairNode {
	w.t.Helper()
	h := w.restore(n.snap)
	child := &repairNode{mem: n.mem.clone(), path: append(append([]repairMove(nil), n.path...), mv)}
	child.mem.eventsAt = len(h.events)
	for i := 0; i < mv.after; i++ {
		w.pass(child, h)
	}
	w.play(child, h, mv)
	child.mem.roll.noteMove(mv)
	w.settle(child, h)
	w.finish(child, h)
	return child
}

// play lands one move on the harness.
func (w *repairWorld) play(n *repairNode, h *recoveryHarness, mv repairMove) {
	w.t.Helper()
	pod := w.podFor(h, mv.idx, mv.runner)
	switch mv.kind {
	case "tick":
		if timers := w.timers(h); len(timers) > 0 {
			stepPast(h, timers[0].at)
		}
	case "tick-all":
		if timers := w.timers(h); len(timers) > 0 {
			stepPast(h, timers[len(timers)-1].at)
		}
	case "tick-1m":
		h.clk.Step(time.Minute)
	case "exit":
		if pod != nil && containerRunning(pod) {
			h.killRunnerOnce(pod)
		}
	case "waiting":
		if pod != nil {
			h.wedgePod(pod, mv.arg)
		}
	case "waiting-all":
		h.armWedge(mv.arg, false)
		h.wedgeLivePods(mv.arg)
	case "recover-waiting":
		h.clearWedge()
		h.wedgedPods = map[string]string{}
	case "delete":
		if pod != nil {
			if err := h.c.Delete(h.ctx, pod); err != nil {
				w.t.Fatalf("delete pod %s: %v", pod.Name, err)
			}
		}
	case "evict":
		if len(h.podsOf(mv.idx)) > 0 {
			h.evictPods(mv.idx)
		}
	case "kubelet-silent":
		if pod != nil {
			h.kubeletGone[pod.Name] = true
		}
	case "kubelet-back":
		h.kubeletGone = map[string]bool{}
	case "node-lost":
		if pod != nil && pod.Spec.NodeName != "" && len(h.deadNodes) == 0 && len(h.nodeNames) > 1 {
			h.failNode(pod.Spec.NodeName)
		}
	case "node-pods-deleted":
		for name := range h.deadNodes {
			for _, lost := range h.podsOnNode(name) {
				if lost.DeletionTimestamp == nil {
					if err := h.c.Delete(h.ctx, lost); err != nil {
						w.t.Fatalf("delete pod %s on the lost node: %v", lost.Name, err)
					}
				}
			}
		}
	case "node-back":
		for name := range h.deadNodes {
			h.recoverNode(name)
		}
	case "no-room":
		h.holdPlacement("0/4 nodes are available: insufficient accelerators")
	case "room-back":
		h.releasePlacement()
	case "webhook-down":
		h.admissionDown = true
	case "webhook-back":
		h.admissionDown = false
	case "push":
		image := "registry.test/serving:" + mv.arg
		w.retarget(h, h.ensureRevision(h.podSpec(image)), image)
	case "image-back":
		h.badImageHeals = true
	case "move":
		if w.movable(h, mv.idx) {
			h.requestMove(fmt.Sprintf("move-%d-%d", mv.idx, len(n.path)), mv.idx)
		}
	default:
		if !w.playRollMove(h, mv) {
			w.t.Fatalf("unknown move %s", mv.kind)
		}
	}
}

// stepPast moves the clock one second past at; a timer already behind the
// clock, due since the last reconcile, moves it nowhere.
func stepPast(h *recoveryHarness, at time.Time) {
	if d := at.Sub(h.clk.Now()) + time.Second; d > 0 {
		h.clk.Step(d)
	}
}

func containerRunning(pod *corev1.Pod) bool {
	cs := priorContainerStatus(pod)
	return cs != nil && cs.State.Running != nil && pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning
}

// repairReport is what one configuration's exploration found.
type repairReport struct {
	states, depth, runs int
	counts              map[string]int
	findings            map[string]repairFinding
}

func newRepairReport() repairReport {
	return repairReport{counts: map[string]int{}, findings: map[string]repairFinding{}}
}

func (r *repairReport) take(n *repairNode) {
	for _, f := range n.found {
		r.counts[f.class]++
		if _, ok := r.findings[f.class]; !ok {
			f.path = repairPath(n.path)
			r.findings[f.class] = f
		}
	}
}

func repairPath(path []repairMove) string {
	parts := make([]string, 0, len(path))
	for _, mv := range path {
		parts = append(parts, mv.String())
	}
	if len(parts) == 0 {
		return "(start)"
	}
	return strings.Join(parts, " -> ")
}

// explore walks the configuration breadth-first to the bounds.
func (w *repairWorld) explore(maxStates, maxDepth, passBudget int) repairReport {
	rep := newRepairReport()
	root := w.start()
	spent := w.passes
	rep.take(root)
	visited := map[string]bool{root.key: true}
	queue := []*repairNode{root}
	for len(queue) > 0 && rep.states < maxStates && w.passes-spent < passBudget {
		n := queue[0]
		queue = queue[1:]
		rep.states++
		if len(n.path) > rep.depth {
			rep.depth = len(n.path)
		}
		if len(n.path) >= maxDepth {
			continue
		}
		h := w.restore(n.snap)
		moves := w.moves(n, h, false)
		for _, mv := range moves {
			child := w.apply(n, mv)
			rep.take(child)
			if visited[child.key] {
				continue
			}
			visited[child.key] = true
			queue = append(queue, child)
		}
		n.snap = nil
	}
	return rep
}

// randomRuns plays whole runs from the start with a fixed seed, drawing
// from every story's moves, to reach the depths the walk does not.
func (w *repairWorld) randomRuns(rep *repairReport, seed int64, runs, maxDepth, passBudget int) {
	rng := rand.New(rand.NewSource(seed))
	spent := w.passes
	for r := 0; r < runs && w.passes-spent < passBudget; r++ {
		n := w.start()
		rep.runs++
		for depth := 0; depth < maxDepth && w.passes-spent < passBudget; depth++ {
			h := w.restore(n.snap)
			moves := w.moves(n, h, true)
			if len(moves) == 0 {
				break
			}
			var progress, faults []repairMove
			for _, mv := range moves {
				switch mv.kind {
				case "tick", "tick-all", "tick-1m":
					progress = append(progress, mv)
				default:
					faults = append(faults, mv)
				}
			}
			var mv repairMove
			switch {
			case len(progress) == 0:
				mv = faults[rng.Intn(len(faults))]
			case len(faults) == 0 || rng.Intn(2) == 0:
				mv = progress[rng.Intn(len(progress))]
			default:
				mv = faults[rng.Intn(len(faults))]
			}
			n = w.apply(n, mv)
			rep.take(n)
			if len(n.path) > rep.depth {
				rep.depth = len(n.path)
			}
		}
	}
}

// repairConfigs lists the configurations to explore: the common shapes
// under the chart's values first, then a seeded sample over the whole
// space.
func repairConfigs(full bool, keep func(repairConfig) bool) []repairConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	short := repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}
	recreate, none := v1beta1.InstanceRestartPolicyRecreateInstance, v1beta1.InstanceRestartPolicyNone
	var out []repairConfig
	add := func(c repairConfig) {
		if keep(c) {
			out = append(out, c)
		}
	}
	for _, story := range repairStories {
		add(repairConfig{shape: repairShape{8, 1}, policy: recreate, knobs: chart, story: story})
		add(repairConfig{shape: repairShape{4, 1}, policy: none, knobs: chart, story: story})
		add(repairConfig{shape: repairShape{4, 2}, policy: recreate, knobs: short, story: story})
	}
	// The short-lived canary runner: one Instance of eight rolls, as a
	// canary step holds the other seven, and the pushed runner exits after
	// it serves; with the kubelet publishing the exit on time and late.
	for _, late := range []int{0, 1} {
		add(repairConfig{shape: repairShape{8, 1}, policy: recreate, knobs: chart, story: storyPushCrashOnce, lateExit: late, partition: 7})
	}
	add(repairConfig{shape: repairShape{8, 1}, policy: recreate, knobs: chart, story: storyExit, lateExit: 1})
	add(repairConfig{shape: repairShape{4, 4}, policy: recreate, knobs: chart, story: storyLost})
	add(repairConfig{shape: repairShape{4, 8}, policy: recreate, knobs: chart, story: storyNode})
	add(repairConfig{shape: repairShape{16, 1}, policy: recreate, knobs: chart, story: storyExit})
	if full {
		for _, story := range repairStories {
			add(repairConfig{shape: repairShape{16, 1}, policy: recreate, knobs: chart, story: story})
			add(repairConfig{shape: repairShape{8, 2}, policy: recreate, knobs: chart, story: story})
			add(repairConfig{shape: repairShape{4, 4}, policy: none, knobs: chart, story: story})
			add(repairConfig{shape: repairShape{8, 1}, policy: recreate, knobs: repairKnobs{deadlines: "chart", tries: 1}, story: story})
			add(repairConfig{shape: repairShape{8, 1}, policy: recreate, knobs: repairKnobs{deadlines: "chart", tries: 4, forceDelete: true}, story: story, lateExit: 1})
		}
		add(repairConfig{shape: repairShape{16, 8}, policy: recreate, knobs: chart, story: storyLost})
		add(repairConfig{shape: repairShape{16, 4}, policy: recreate, knobs: chart, story: storyExit})
	}
	shapes := []repairShape{{4, 1}, {8, 1}, {16, 1}, {4, 2}, {8, 2}, {16, 2}, {4, 4}, {8, 4}, {4, 8}, {8, 8}}
	rng := rand.New(rand.NewSource(20261019))
	sample := 6
	if full {
		sample = 30
	}
	for n := 0; n < sample; n++ {
		shape := shapes[rng.Intn(len(shapes))]
		policy := recreate
		if rng.Intn(3) == 0 {
			policy = none
		}
		knobs := repairKnobs{deadlines: []string{"chart", "short"}[rng.Intn(2)], tries: []int32{1, 2, 4}[rng.Intn(3)], shortDelays: rng.Intn(2) == 0, forceDelete: rng.Intn(2) == 0}
		late := 0
		if rng.Intn(3) == 0 {
			late = 1
		}
		var partition int32
		if rng.Intn(4) == 0 && shape.instances > 1 {
			partition = shape.instances - 1
		}
		add(repairConfig{shape: shape, policy: policy, knobs: knobs, story: repairStories[rng.Intn(len(repairStories))], lateExit: late, partition: partition})
	}
	for _, c := range rollConfigs(full) {
		add(c)
	}
	return out
}

// repairExplore explores every configuration keep admits and reports each
// broken invariant with the shortest path to it. The classes that fail
// the test are a hold with no way out, a rebuild that never comes, a
// rebuild opened without a record, a pod built after the retry record held, a
// gang member rebuilt alone, unbounded churn and an engine error.
func repairExplore(t *testing.T, keep func(repairConfig) bool) {
	t.Helper()
	t.Parallel()
	full := os.Getenv("OME_REPAIR_HUNT") == "full"
	// Every bound is a count (states, depth, runs and engine passes), so
	// two runs on two machines read the same states and find the same
	// classes; the wall clock bounds nothing.
	maxStates, maxDepth, runs, runDepth, passBudget := 24, 4, 2, 14, 300
	if full {
		maxStates, maxDepth, runs, runDepth, passBudget = 50, 5, 3, 20, 2000
	}
	only := os.Getenv("OME_REPAIR_HUNT_ONLY")
	configs := repairConfigs(full, func(c repairConfig) bool {
		return keep(c) && (only == "" || strings.Contains(c.String(), only))
	})
	totals := map[string]int{}
	type example struct {
		cfg     repairConfig
		finding repairFinding
	}
	examples := map[string][]example{}
	var states, passes, allRuns int
	started := time.Now()
	// Each configuration explores in a subtest of its own, in parallel
	// with the others; the report below reads every result once all of
	// them have ended.
	type explored struct {
		rep    repairReport
		passes int
	}
	results := make([]explored, len(configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(fmt.Sprintf("%03d", i+1), func(t *testing.T) {
				t.Parallel()
				w := newRepairWorld(t, cfg)
				rep := w.explore(maxStates, maxDepth, passBudget*2/3)
				w.randomRuns(&rep, int64(i+1), runs, runDepth, passBudget/3)
				results[i] = explored{rep: rep, passes: w.passes}
				var parts []string
				for class, c := range rep.counts {
					parts = append(parts, fmt.Sprintf("%s=%d", class, c))
				}
				sort.Strings(parts)
				t.Logf("config %d/%d [%s]: %d states, depth %d, %d runs, %d passes: %s", i+1, len(configs), cfg, rep.states, rep.depth, rep.runs, w.passes, strings.Join(parts, " "))
			})
		}
	})
	for i, cfg := range configs {
		rep := results[i].rep
		states += rep.states
		passes += results[i].passes
		allRuns += rep.runs
		for class, n := range rep.counts {
			totals[class] += n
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
	t.Logf("%d configurations, %d states, %d seeded runs, %d engine passes, %s", len(configs), states, allRuns, passes, time.Since(started).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states across %d configurations", class, totals[class], len(examples[class]))
		if strings.HasPrefix(class, "named-wait") || strings.HasPrefix(class, "known-") {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state:\n      %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.picture)
		}
		switch class {
		case "no-way-out", "rebuild-never-comes", "rebuild-without-record", "rebuilt-after-held", "gang-member-alone", "churn", "error",
			"failed-never-starts-again", "repair-never-starts", "wait-never-ends", "attempt-never-ends", "charged-twice":
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// parseRepairMove reads a move back from the text the reports print, so a
// path can be replayed.
func parseRepairMove(text string) (repairMove, error) {
	var mv repairMove
	rest := text
	if i := strings.Index(rest, "+"); i >= 0 && strings.HasSuffix(rest, "p") {
		n, err := strconv.Atoi(strings.TrimSuffix(rest[i+1:], "p"))
		if err != nil {
			return mv, fmt.Errorf("move %q: bad pass count", text)
		}
		mv.after, rest = n, rest[:i]
	}
	if i := strings.Index(rest, "@"); i >= 0 {
		target := rest[i+1:]
		rest = rest[:i]
		if j := strings.Index(target, "/"); j >= 0 {
			mv.runner, target = target[j+1:], target[:j]
		}
		idx, err := strconv.Atoi(target)
		if err != nil {
			return mv, fmt.Errorf("move %q: bad instance", text)
		}
		mv.idx = int32(idx)
	}
	if i := strings.Index(rest, ":"); i >= 0 && !strings.HasPrefix(rest, "tick") {
		mv.kind, mv.arg = rest[:i], rest[i+1:]
	} else {
		mv.kind = rest
	}
	return mv, nil
}

// walk plays the moves on the node, one settle after another.
func (w *repairWorld) walk(n *repairNode, moves ...string) *repairNode {
	w.t.Helper()
	for _, text := range moves {
		mv, err := parseRepairMove(text)
		if err != nil {
			w.t.Fatal(err)
		}
		n = w.apply(n, mv)
	}
	return n
}

// eventsNaming counts the recorded events of reason that name Instance idx.
func eventsNaming(h *recoveryHarness, reason workloadtypes.EventReason, idx int32) int {
	key := workloadtypes.InstanceKey(workloadtypes.ComponentEngine, idx)
	n := 0
	for _, e := range h.events {
		if strings.Contains(e, " "+string(reason)+" ") && strings.Contains(e, key) {
			n++
		}
	}
	return n
}

// Running a workload through a reconcile pass.

// makeScheme builds the runtime.Scheme the fake client needs.
func makeScheme(t *testing.T) *k8sruntime.Scheme {
	t.Helper()
	scheme := k8sruntime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1: %v", err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add v1beta1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add appsv1: %v", err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatalf("add discoveryv1: %v", err)
	}
	return scheme
}

// stubInputCallbacks fills the callback fields that
// workload.ReconcileInput panics on if left nil. Tests only set
// behavior on the callbacks they care about; the rest stay no-ops.
func stubInputCallbacks(input *workloadtypes.ReconcileInput) {
	if input.MutateInstance == nil {
		input.MutateInstance = func(_ context.Context, _ int32, _ func(*workloadtypes.InstanceStatus) bool) error {
			return nil
		}
	}
	if input.RemoveInstance == nil {
		input.RemoveInstance = func(_ context.Context, _ int32) (bool, error) { return false, nil }
	}
	if input.WriteAggregateCondition == nil {
		input.WriteAggregateCondition = func(_ context.Context, _ metav1.Condition) error { return nil }
	}
	if input.WarnInstanceFailed == nil {
		input.WarnInstanceFailed = func(_ int32, _, _ string) {}
	}
	if input.MutateMigration == nil {
		input.MutateMigration = func(_ context.Context, _ string, _ func(*workloadtypes.MigrationRecord) bool) error {
			return nil
		}
	}
}

type testAtomicMutationStore struct {
	owner    client.Object
	statuses []workloadtypes.InstanceStatus
	writes   int
}

func installTestAtomicMutationStore(input *workloadtypes.ReconcileInput) *testAtomicMutationStore {
	store := &testAtomicMutationStore{
		owner:    input.OwnerObject,
		statuses: cloneTestInstanceStatuses(input.ObservedState.InstanceStatuses),
	}
	input.ApplyInstanceMutationsWithRetryBlock = store.apply
	return store
}

func (s *testAtomicMutationStore) apply(_ context.Context, mutations []workloadtypes.InstanceMutation, _ string, mutateRetryBlock func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
	if mutateRetryBlock != nil {
		return fmt.Errorf("test atomic mutation store does not support RetryBlock mutations")
	}
	snapshot := workloadtypes.InstanceMutationSnapshot{Instances: make(map[int32]workloadtypes.InstanceStatus, len(s.statuses))}
	if s.owner != nil {
		snapshot.OwnerUID = s.owner.GetUID()
		snapshot.OwnerGeneration = s.owner.GetGeneration()
	}
	for _, status := range s.statuses {
		snapshot.Instances[status.Index] = cloneTestInstanceStatus(status)
	}
	for _, mutation := range mutations {
		if mutation.BatchPrecondition != nil && !mutation.BatchPrecondition(snapshot) {
			return workloadtypes.ErrStatusMutationPrecondition
		}
	}

	type committedMutation struct {
		callback func(*workloadtypes.InstanceStatus, *workloadtypes.InstanceStatus)
		before   *workloadtypes.InstanceStatus
		after    *workloadtypes.InstanceStatus
	}
	next := cloneTestInstanceStatuses(s.statuses)
	committed := make([]committedMutation, 0, len(mutations))
	for _, mutation := range mutations {
		position := -1
		for i := range next {
			if next[i].Index == mutation.Index {
				position = i
				break
			}
		}
		if mutation.Remove {
			if position < 0 {
				continue
			}
			before := cloneTestInstanceStatus(next[position])
			if mutation.Precondition != nil && !mutation.Precondition(&before) {
				continue
			}
			next = append(next[:position], next[position+1:]...)
			committed = append(committed, committedMutation{callback: mutation.OnCommit, before: &before})
			continue
		}

		status := workloadtypes.InstanceStatus{Index: mutation.Index}
		var before *workloadtypes.InstanceStatus
		if position >= 0 {
			status = cloneTestInstanceStatus(next[position])
			copy := cloneTestInstanceStatus(status)
			before = &copy
		}
		if mutation.Precondition != nil && !mutation.Precondition(&status) {
			continue
		}
		if !mutation.Mutate(&status) {
			continue
		}
		if position >= 0 {
			next[position] = cloneTestInstanceStatus(status)
		} else {
			next = append(next, cloneTestInstanceStatus(status))
		}
		after := cloneTestInstanceStatus(status)
		committed = append(committed, committedMutation{callback: mutation.OnCommit, before: before, after: &after})
	}
	if len(committed) == 0 {
		return nil
	}
	s.statuses = next
	s.writes++
	for _, mutation := range committed {
		if mutation.callback != nil {
			mutation.callback(mutation.before, mutation.after)
		}
	}
	return nil
}

func (s *testAtomicMutationStore) sync(input *workloadtypes.ReconcileInput) {
	input.ObservedState.InstanceStatuses = cloneTestInstanceStatuses(s.statuses)
}

func (s *testAtomicMutationStore) status(index int32) *workloadtypes.InstanceStatus {
	for i := range s.statuses {
		if s.statuses[i].Index == index {
			status := cloneTestInstanceStatus(s.statuses[i])
			return &status
		}
	}
	return nil
}

func cloneTestInstanceStatuses(statuses []workloadtypes.InstanceStatus) []workloadtypes.InstanceStatus {
	cloned := make([]workloadtypes.InstanceStatus, len(statuses))
	for i := range statuses {
		cloned[i] = cloneTestInstanceStatus(statuses[i])
	}
	return cloned
}

func cloneTestInstanceStatus(status workloadtypes.InstanceStatus) workloadtypes.InstanceStatus {
	converted := v1beta1convert.InstanceStatusFromWorkload(status)
	return v1beta1convert.InstanceStatusToWorkload(*converted.DeepCopy())
}

// minimalInput builds a ReconcileInput with the bare minimum fields
// the dispatcher reads. Tests pad observed state + plan as needed.
const testScaleDownRequeueInterval = 37 * time.Second

// testRequeueIntervals is the dispatcher cadence these tests run under,
// standing in for the operator config a deployed chart supplies. A test
// pinning the unconfigured path clears ReconcileInput.Requeue.
var testRequeueIntervals = workloadtypes.RequeueIntervals{
	Operation: 5 * time.Second,
	Gate:      3 * time.Second,
}

// recoveryStepFloor is the least the recovery harness advances its clock
// per pass.
const recoveryStepFloor = 30 * time.Second

func minimalInput(t *testing.T) workloadtypes.ReconcileInput {
	t.Helper()
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: "llama-70b", Namespace: "prod", UID: "uid-1",
	}}
	in := workloadtypes.ReconcileInput{
		OwnerObject: isvc,
		OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget: isvc,
		Key: workloadtypes.Key{
			Namespace: "prod",
			Component: workloadtypes.ComponentEngine,
			OwnerName: "llama-70b",
		},
		ScaleDownRequeueInterval: testScaleDownRequeueInterval,
		Requeue:                  testRequeueIntervals,
		DesiredSpec: workloadtypes.WorkloadDesiredSpec{
			Replicas: 1,
			PodSpec: &corev1.PodSpec{Containers: []corev1.Container{
				{Name: "main", Image: "test:v1"},
			}},
		},
	}
	stubInputCallbacks(&in)
	return in
}

// minimalPlan returns a ComponentPlan covering a single Instance at
// index 0 with a single-pod "default" Runner.
func minimalPlan() workloadtypes.ComponentPlan {
	return workloadtypes.ComponentPlan{
		Component: workloadtypes.ComponentEngine,
		Replicas:  1,
		Instances: []workloadtypes.InstancePlan{
			{Index: 0, Incarnation: 1, Runners: []workloadtypes.RunnerPlan{
				{Name: "default", Size: 1},
			}},
		},
	}
}

func desiredRevisionForTest(t *testing.T, c client.Client, input workloadtypes.ReconcileInput) *appsv1.ControllerRevision {
	t.Helper()
	target, _, err := revision.EnsureControllerRevisionWithWorker(
		context.Background(), c, c, input.OwnerObject, input.OwnerGVK,
		revision.Key{Namespace: input.Key.Namespace, Name: input.Key.OwnerName + "-" + string(input.Key.Component)},
		input.DesiredSpec.PodSpec, input.DesiredSpec.WorkerPodSpec, input.DesiredSpec.PodTemplateObjectMeta, nil, input.OwnerObject.GetUID(),
	)
	if err != nil {
		t.Fatalf("ensure desired revision: %v", err)
	}
	return target
}

func roundTripMutateInstance(c client.Client, isvc *v1beta1.InferenceService, component workloadtypes.ComponentType) func(context.Context, int32, func(*workloadtypes.InstanceStatus) bool) error {
	return func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		ir := &v1beta1.InferenceReplica{}
		key := ktypes.NamespacedName{Namespace: isvc.Namespace, Name: isvc.Name + "-" + string(component)}
		create := false
		if err := c.Get(ctx, key, ir); err != nil {
			if !apierrors.IsNotFound(err) {
				return fmt.Errorf("get IR: %w", err)
			}
			ir = &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name}}
			create = true
		}
		pos := -1
		for i, s := range ir.Status.InstanceStatuses {
			if s.Index == idx {
				pos = i
				break
			}
		}
		slot := v1beta1.OMENativeInstanceStatus{Index: idx}
		if pos != -1 {
			slot = ir.Status.InstanceStatuses[pos]
		}
		w := v1beta1convert.InstanceStatusToWorkload(slot)
		if !mutate(&w) {
			return nil
		}
		updated := v1beta1convert.InstanceStatusFromWorkload(w)
		if pos == -1 {
			ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, updated)
		} else {
			ir.Status.InstanceStatuses[pos] = updated
		}
		if create {
			bare := &v1beta1.InferenceReplica{ObjectMeta: ir.ObjectMeta}
			if err := c.Create(ctx, bare); err != nil {
				return fmt.Errorf("create IR: %w", err)
			}
			bare.Status = ir.Status
			ir = bare
		}
		return c.Status().Update(ctx, ir)
	}
}

// instanceStatusByIndex looks up an InstanceStatus on the component's InferenceReplica.
func instanceStatusByIndex(c client.Client, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, idx int32) *v1beta1.OMENativeInstanceStatus {
	ir := &v1beta1.InferenceReplica{}
	key := ktypes.NamespacedName{Namespace: isvc.Namespace, Name: isvc.Name + "-" + string(component)}
	if err := c.Get(context.Background(), key, ir); err != nil {
		return nil
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == idx {
			return &ir.Status.InstanceStatuses[i]
		}
	}
	return nil
}

// fixedMigrationTime anchors the work-selection ordering assertions.
func fixedMigrationTime() time.Time {
	return time.Date(2026, 7, 24, 12, 0, 0, 0, time.UTC)
}

// enginePod fabricates a single-pod "default" engine pod at ordinal 0
// with the labels Render stamps (managed-by + instance-idx + ordinal +
// component + isvc), so query selectors and instance-index filters
// recognize it.
func enginePod(isvc, ns string, idx int32) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      query.PodName(isvc, workloadtypes.ComponentEngine, idx, "default", 0),
			Namespace: ns,
			UID:       ktypes.UID(fmt.Sprintf("%s-engine-%d-uid", isvc, idx)),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc,
				constants.OMEComponentLabel:           string(workloadtypes.ComponentEngine),
				query.LabelInstanceIdx:                fmt.Sprintf("%d", idx),
				query.LabelInstanceIncarnation:        "1",
				query.LabelRunner:                     "default",
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelPodOrdinal:                 "0",
				query.LabelRevisionHash:               "priorrev",
			},
		},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
	}
}

// listCountingReader wraps a client.Reader and records Pod List cost.
type listCountingReader struct {
	client.Reader
	podListCalls int
	podListItems int
}

// failedEnginePod is enginePod with Phase=Failed — a restart trigger.
func failedEnginePod(isvc, ns string, idx int32) *corev1.Pod {
	pod := enginePod(isvc, ns, idx)
	pod.Status.Phase = corev1.PodFailed
	return pod
}

type restartScaleTestFixture struct {
	isvc   *v1beta1.InferenceService
	client client.Client
	input  workloadtypes.ReconcileInput
	plan   workloadtypes.ComponentPlan
	target *appsv1.ControllerRevision
}

func podNameSet(t *testing.T, c client.Client, namespace string) map[string]bool {
	t.Helper()
	pods := &corev1.PodList{}
	if err := c.List(context.Background(), pods, client.InNamespace(namespace)); err != nil {
		t.Fatalf("list pods: %v", err)
	}
	names := make(map[string]bool, len(pods.Items))
	for i := range pods.Items {
		names[pods.Items[i].Name] = true
	}
	return names
}

const (
	recoveryNS    = "prod"
	recoveryOwner = "llama-70b"

	goodImage  = "registry.test/serving:v1"
	badImage   = "registry.test/serving:broken"
	fixedImage = "registry.test/serving:v2"
	// stuckImage runs but never passes readiness: no terminal waiting
	// reason, so nothing escalates it before the operation deadline.
	stuckImage = "registry.test/serving:never-ready"
	// crashStartImage dies at every start: the kubelet parks it in
	// CrashLoopBackOff and it is never Ready again. crashLoadImage dies
	// once it is up: it alternates between serving and CrashLoopBackOff,
	// the shape of a pod that keeps crashing under load. Both are what a
	// live pod is pointed at to induce the failure; the template keeps
	// its healthy image, so a rebuild or an in-place patch heals it.
	crashStartImage = "registry.test/serving:crash-start"
	crashLoadImage  = "registry.test/serving:crash-load"
	// crashAfterReadyImage reports ContainersReady once and then crashes
	// on every later pass the way crashStartImage does.
	crashAfterReadyImage = "registry.test/serving:crash-after-ready"
	// crashAfterServingImage serves (PodReady with the serving gate) for
	// two passes, long enough for the handoff to promote it, and then
	// crashes on every later pass the way crashStartImage does.
	crashAfterServingImage = "registry.test/serving:crash-after-serving"
	// flapAfterServingImage serves the same way and then alternates
	// between a crash and a run that is Ready again, the shape of a
	// promoted pod that keeps dying under load and coming back between
	// the kubelet's restarts.
	flapAfterServingImage = "registry.test/serving:flap-after-serving"
	// crashOnceAfterServingImage serves the same way, dies once, and
	// stays up after the kubelet's one restart, as does a rebuild of its
	// Instance: the shape of a promoted pod whose process was killed once.
	crashOnceAfterServingImage = "registry.test/serving:crash-once-after-serving"
	// correctedImage is a sound image a story publishes after a crashing
	// revision has been held: a revision born after that revision's
	// failures, as an operator's corrected push is.
	correctedImage = "registry.test/serving:corrected"

	// terminationFinalizer is the harness's stand-in for a kubelet that
	// has not finished terminating a deleted pod: the fake client keeps a
	// finalized object as Terminating until the finalizer is removed.
	terminationFinalizer = "test.workload.ome.io/terminating"
)

// recoveryHarness is the closed reconcile loop: fake client + simulated
// kubelet + fake clock + in-memory RetryBlock store + IR-backed
// InstanceStatus round-trip.
type recoveryHarness struct {
	// lastPlan lists the instances the most recent reconcile was asked to keep.
	lastPlan *workloadtypes.ComponentPlan
	t        *testing.T
	ctx      context.Context
	c        client.Client
	isvc     *v1beta1.InferenceService
	clk      *clocktesting.FakeClock

	multiPod bool
	// workers is the worker count of a multi-pod Instance; zero reads as
	// one, the gang of two the stories drive unless they say otherwise.
	workers   int32
	replicas  int32
	lifecycle workloadtypes.Lifecycle
	desired   workloadtypes.WorkloadDesiredSpec
	target    *appsv1.ControllerRevision

	// mutateErr rejects every InstanceStatus write for the listed
	// indices — the API server refusing that Instance's status update
	// on every pass — while other indices round-trip normally.
	mutateErr map[int32]error

	blocks []workloadtypes.RetryBlock
	// requeue is the dispatcher cadence the harness runs under; a test
	// pinning the unconfigured path zeroes it.
	requeue         workloadtypes.RequeueIntervals
	currentRevision string
	heldWarnings    []string
	// failedWarnings records every InstanceFailed warning the passes
	// raised, as "instance=<idx> pod=<name> <reason>".
	failedWarnings []string

	revV1    *appsv1.ControllerRevision
	revBad   *appsv1.ControllerRevision
	revFixed *appsv1.ControllerRevision

	// podGrace enables the kubelet termination model: a deleted pod stays
	// Terminating until the grace its delete names has elapsed on the fake
	// clock, and podGrace is the grace a delete that names none is owed
	// (the pod's own terminationGracePeriodSeconds). Zero removes pods on
	// delete, as the bare fake client does.
	podGrace time.Duration
	// retiredReplacementGrace is the input's AbandonedReplacementGrace.
	retiredReplacementGrace time.Duration
	// The input's StuckPodGrace.
	stuckGrace time.Duration
	// stepFloor is the least the clock advances per step: a pass that asks
	// for no later wake-up still moves the clock this far.
	// recoveryStepFloor unless a story needs a finer clock.
	stepFloor time.Duration
	// stepCap bounds how far one step moves the clock when the pass asks
	// for a longer wait: the kubelet model runs once per step, so a story
	// whose pods must keep serving, dying and restarting while the
	// controller waits out a window caps the step and takes more of
	// them. Zero leaves the step at the wait the pass asked for.
	stepCap time.Duration
	// kubeletLag is how far the clock moves between the kubelet's
	// reports and the pass that reads them: a kubelet dates a container
	// state before any pass observes it, so a record the pass dates
	// itself is later than the kubelet's. Zero reads both at one instant.
	kubeletLag time.Duration
	// bareRequeues counts the consecutive passes that asked for the
	// rate-limited backoff, which runOnWakeUps doubles per ask as the
	// controller's per-item rate limiter does.
	bareRequeues int
	// terminatingUntil is, per Terminating pod, the fake-clock instant the
	// kubelet model finishes its termination.
	terminatingUntil map[string]time.Time

	// container names the single container the template renders. The
	// restart trigger reads restart evidence off the runner container by
	// the name production renders it under, so a harness driving that
	// evidence renders that name.
	container string
	// recorder, when set, receives the pass's events through eventSink,
	// which moves them into events whenever the buffer is full; stepResult
	// drains what is left after every pass.
	recorder *record.FakeRecorder
	events   []string
	// gate, when set, is the coordination UpdateGate the passes consult
	// before a fresh start opens.
	gate func(_ int32, _ string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string)
	// drainGate, when set, is the coordination DrainGate a surge asks
	// before its old pod leaves rotation.
	drainGate func(sourcePods []string) (bool, workloadtypes.RolloutHoldGate, string)
	// planGate, when set, is the adapter's plan precondition the passes ask
	// before any fresh start, the starts exempt from gate included.
	planGate func() (bool, workloadtypes.RolloutHoldGate, string)
	// gangs, when set, is the PodGroup reading the passes see, as the
	// PodGroup pass would have recorded it ahead of the reconcile.
	gangs *workloadtypes.GangObservations
	// repairBatchSize is the input's RepairBatchSize: how many crash-loop
	// repairs a pass may open. Nil leaves the pass unbounded.
	repairBatchSize *int32
	// crashes counts, per pod identity (wedgeKey), the kubelet steps a
	// crash image has been observed on it; lastCrash is the instant of its
	// latest crash and lastRunStart when the run that crashed had started,
	// the two instants the kubelet reports on the container's last
	// termination. A rebuilt pod of the same name starts from zero.
	crashes      map[string]int
	lastCrash    map[string]time.Time
	lastRunStart map[string]metav1.Time
	// servedPasses counts, per pod identity, the kubelet passes it ended
	// PodReady; crashAfterServingImage and flapAfterServingImage crash once
	// it has served for crashAfterServed.
	servedPasses map[string]int
	// retryPolicy is the input's UpdateRetryPolicy; nil models an operator
	// config with no updateRetry block.
	retryPolicy *workloadtypes.RetryPolicy

	// wedge is the fault the kubelet model applies to every pod created at
	// or after wedgeSince: the pod parks in the named terminal waiting
	// reason instead of starting. Clearing it lets those pods start on the
	// next kubelet pass, the way a kubelet retry succeeds once a missing
	// ConfigMap key or image tag is back. With wedgeSticky the pods parked
	// while the wedge was armed stay parked after it clears — the cause is
	// gone but the pod cannot recover in place — so only a rebuilt pod
	// comes up; wedgedPods remembers them.
	wedge       string
	wedgeSince  time.Time
	wedgeSticky bool
	wedgedPods  map[string]string
	// wedgeRunner confines the armed wedge to the pods of one runner — a
	// gang whose leader alone reads the missing ConfigMap key — and empty
	// applies it to every pod.
	wedgeRunner string
	// evicted names, by wedgeKey, the pods the kubelet evicted: each is
	// reported phase Failed with its container terminated and stays so,
	// holding its name, until a pass deletes the object.
	evicted map[string]bool
	// rejected names, by UID, the pods the kubelet refused after the
	// scheduler placed them, with the pod-level reason it wrote: each is
	// reported phase Failed with no container ever run and stays so,
	// holding its name, until a pass deletes the object. A pod rebuilt
	// under the same name has a new UID and starts sound.
	rejected map[string]string

	// admissionDown is the apiserver unable to reach its pod admission
	// webhook: every pod create fails closed with the dispatcher's own
	// error and nothing is created.
	admissionDown bool
	// shedCreates is how many pod creates the apiserver answers with a 429
	// before it takes writes again; each refused create counts one.
	shedCreates int
	// refuseCreates is how many pod creates the apiserver refuses as an
	// invalid pod spec, a validating admission answer, before it takes
	// writes again; each refused create counts one.
	refuseCreates int
	// statusWrites counts the InstanceStatus writes the passes committed
	// through the one-row seam; a test zeroes it to measure a window.
	statusWrites int

	// badImageHeals makes the kubelet model treat the bad image as
	// pullable from now on: the registry has the tag again.
	badImageHeals bool

	// forceDelete is the input's ForceDeletePolicy; nil models an operator
	// config with no forceDelete block.
	forceDelete *workloadtypes.ForceDeletePolicy

	// nodeNames, when set, turns on the node model: the kubelet model
	// binds every new pod to the least-loaded node whose kubelet is alive.
	// deadNodes names the nodes whose kubelet has stopped — nothing on
	// them is updated or finishes terminating until the node recovers.
	// cordonedNodes names the nodes marked unschedulable: their pods keep
	// running, and no new pod is bound to them.
	nodeNames     []string
	deadNodes     map[string]bool
	cordonedNodes map[string]bool

	// readinessFails names, by UID, the pods whose readiness probe fails
	// from now on: the kubelet model keeps their container running and
	// takes the pod out of rotation. The fault lives in that container, so
	// a pod rebuilt under the same name, or a container restarted in place
	// by an image patch, starts sound.
	readinessFails map[ktypes.UID]bool
	// readinessGate, when set, is a second readiness gate the template
	// declares beside the serving gate, as a load-balancer controller's
	// would be. The kubelet model writes it True on every pod created
	// before gateHeldSince and on none created at or after it, so a pod
	// rebuilt under the hold folds no Ready however healthy it is;
	// gateHeldRunner confines the hold to one runner's pods (empty: all).
	readinessGate  corev1.PodConditionType
	gateHeldSince  time.Time
	gateHeldRunner string
	// atomicStatus wires the owner-aware atomic status adapter the
	// scale-down wave requires; off, the passes take the one-row write
	// path.
	atomicStatus bool
	// kubeletGone names the pods whose node stopped reporting: the kubelet
	// model leaves their status exactly as it last wrote it, and the node
	// lifecycle controller model sets their Ready condition False.
	kubeletGone map[string]bool
	// statusDeadlineStep, when set, runs the status pass's deadline step
	// after every reconcile, as the InferenceReplica reconciler does: a
	// row's InstanceReadyTimeout clock stops while a pause or an admission
	// gate holds the Instance and starts again from the release, and an
	// open move record's window is measured outside the pause.
	statusDeadlineStep bool
	// imageNameOnNode maps a spec image to the name the node's runtime
	// reports for it: the node holds that image under a second reference
	// (a retag, a mirror alias) and names the one it stored first.
	imageNameOnNode map[string]string
	// startedImage is, per pod, the spec image its running container was
	// started from: the kubelet restarts the container when the spec names
	// another image, whatever name the runtime reports for either.
	startedImage map[string]string
	// crashOnceInComponent confines crashOnceAfterServingImage to one
	// crash in the Component: every other pod, and a pod the controller
	// builds after that crash, runs like a sound one.
	crashOnceInComponent bool
	// crashEverySet has every pod set built on crashOnceAfterServingImage
	// die once, rebuilt sets included, where the image otherwise dies
	// once per Instance.
	crashEverySet bool
	// crashedInstances counts, per Instance, the pods that crashed under
	// crashOnceAfterServingImage.
	crashedInstances map[int32]int
	// crashExitCode is the exit code the kubelet model reports for a
	// crashed runner; zero reads as a clean exit (Completed) the way a
	// runner that stops itself reports, any other value as an Error.
	crashExitCode *int32
	// terminationLagsFor is how many of an Instance's runner deaths under
	// crashOnceAfterServingImage the kubelet model first reports with the
	// new run's start time alone and no last termination state, the way a
	// pass can read a restarted container before the kubelet has published
	// the run that ended; the termination follows on the next report.
	terminationLagsFor int
	// lateTerminations holds, per pod, the termination the kubelet model
	// owes its next report.
	lateTerminations map[string]*corev1.ContainerStateTerminated
	// killOnce names the pods whose runner the kubelet model kills once
	// on its next pass: the container restarts at once with its restart
	// count raised and the termination dated now, and runs on.
	killOnce map[string]bool
	// staysDown names the pods whose flapAfterServingImage runner stops
	// coming back: the kubelet model reports it crashed on every later
	// pass, the shape of a runner that dies and stays down.
	staysDown map[string]bool
	// crashAfterServed is how many passes a crashAfterServingImage pod
	// serves before it dies: two, unless a story needs the roll to reach
	// the next Instance before the promoted one crashes.
	crashAfterServed int
	// onceCrashed marks the Instances whose crashOnceAfterServingImage pod
	// has died its once; a rebuild of such an Instance stays up.
	onceCrashed map[int32]bool
	// minReadySeconds is the Component's minReadySeconds: how long a pod
	// must hold Ready before it is Available. Zero, as the default
	// configuration leaves it, makes Available the same as Ready.
	minReadySeconds int32
	// crashLeaderOnly confines a crash image to the leader of a gang: the
	// workers run it as a sound image, the shape of a runner fault that
	// lives in the leader's process alone.
	crashLeaderOnly bool
	// crashWorkerOnly confines a crash image to the workers of a gang: the
	// leader runs it as a sound image and keeps serving, the shape of a
	// runner fault that lives in a worker's process alone.
	crashWorkerOnly bool
	// holds records every rollout hold the update pass reported, in
	// order; a pass that reported none appends nothing.
	holds []workloadtypes.RolloutHold
	// holdVerdicts counts the passes whose update pass reported a verdict,
	// a hold or none; a pass that reported none appends nothing to holds.
	holdVerdicts int
	// hold is the hold the most recent update pass reported, nil when it
	// reported none; verdict carries the same pointer for the tests that
	// read it by that name.
	hold    *workloadtypes.RolloutHold
	verdict *workloadtypes.RolloutHold

	// component is the Component the loop drives. Every Component runs
	// the same loop, so a story names one only to run under its pod
	// names, labels and InferenceReplica.
	component workloadtypes.ComponentType
	// unschedulableGrace is the input's UnschedulableGrace.
	unschedulableGrace time.Duration
	// placementHeld is a cluster with no room: the scheduler model leaves
	// every pod it has not yet placed Pending with
	// PodScheduled=False/Unschedulable carrying placementMessage, and
	// places them on the pass after the hold lifts.
	placementHeld    bool
	placementMessage string
	// unplaceable names the pods the scheduler model refuses while every
	// other pod places: no node has room for that pod set. A pod already
	// placed runs on; a pod created under the name is refused.
	unplaceable map[string]bool
	// exitsCleanOnStop names the pods whose process exits 0 on SIGTERM:
	// the kubelet model reports them Succeeded while they terminate and
	// removes them on the pass after, as a kubelet publishes a pod it
	// stopped.
	exitsCleanOnStop map[string]bool
	// stopLag is how many kubelet passes a deleted pod keeps running
	// before the kubelet reports it stopped: the process is still shutting
	// down under its grace when the controller first looks. Zero stops
	// the pod on the pass after the delete; stillStopping counts the
	// passes left per pod.
	stopLag       int
	stillStopping map[string]int

	// routed turns on the endpoint-controller model: the per-revision
	// routed Services and the headless Service carry EndpointSlices that
	// mirror the pods, so rotation and availability read as on a cluster.
	routed bool
	// auditWriteRefusals is how many writes of the owner's audit ledger
	// ConfigMap the apiserver answers with a conflict before it takes them
	// again: the ledger is one object per owner, and the passes of the
	// owner's other Components write it in the same second.
	auditWriteRefusals int
	// migrations is the owner's status.migrations: the records the passes
	// select work from and write back through the MutateMigration seam.
	migrations []workloadtypes.MigrationRecord
	// migrationAudit is the input's migration capacity policy.
	migrationAudit *workloadtypes.MigrationAuditPolicy

	// cacheLagOnce makes the next pass's first cached pod List answer with
	// the pods the previous pass opened on: the informer-backed cache
	// catching up only after the pass took its memoized opening read, so a
	// pass that re-reads live acts on fresher pods than the end-of-pass
	// bookkeeping judges. One pass, then off.
	cacheLagOnce bool
	// priorOpening is the pod list the previous pass opened on.
	priorOpening []corev1.Pod
	// cut, when set, is the manager dying inside the next pass: the first
	// writes it allows land, every later call to the apiserver fails, and
	// the pass's result reaches no queue. A test sets it for one pass.
	cut *passCut
}

// podSpec is the harness template for image, rendered under the
// harness's container name.
func (h *recoveryHarness) podSpec(image string) *corev1.PodSpec {
	spec := &corev1.PodSpec{Containers: []corev1.Container{{Name: h.container, Image: image}}}
	if h.readinessGate != "" {
		spec.ReadinessGates = []corev1.PodReadinessGate{{ConditionType: h.readinessGate}}
	}
	return spec
}

// newRecoveryHarness builds the harness plus the three ControllerRevisions
// (v1 good, bad, fixed) minted through the real revision machinery so
// names, hashes, and payloads match production exactly.
func newRecoveryHarness(t *testing.T, multiPod bool) *recoveryHarness {
	t.Helper()
	return newRecoveryHarnessFor(t, multiPod, "main")
}

// newRecoveryHarnessFor is newRecoveryHarness with the template's
// container name chosen by the test.
func newRecoveryHarnessFor(t *testing.T, multiPod bool, container string) *recoveryHarness {
	t.Helper()
	return newComponentRecoveryHarness(t, multiPod, container, workloadtypes.ComponentEngine)
}

// newComponentRecoveryHarness is newRecoveryHarnessFor driving the named
// Component.
func newComponentRecoveryHarness(t *testing.T, multiPod bool, container string, component workloadtypes.ComponentType) *recoveryHarness {
	t.Helper()
	scheme := makeScheme(t)
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Name: recoveryOwner, Namespace: recoveryNS, UID: "uid-1",
	}}
	h := &recoveryHarness{
		t:                t,
		ctx:              context.Background(),
		isvc:             isvc,
		clk:              clocktesting.NewFakeClock(time.Now()),
		multiPod:         multiPod,
		replicas:         1,
		requeue:          testRequeueIntervals,
		stuckGrace:       30 * time.Second,
		stepFloor:        recoveryStepFloor,
		terminatingUntil: map[string]time.Time{},
		container:        container,
		component:        component,
		crashes:          map[string]int{},
		onceCrashed:      map[int32]bool{},
		lastCrash:        map[string]time.Time{},
		lastRunStart:     map[string]metav1.Time{},
		servedPasses:     map[string]int{},
		retryPolicy:      &workloadtypes.RetryPolicy{MaxAttempts: 2, InitialDelay: 20 * time.Second, MaxDelay: time.Minute, Multiplier: 2},
		readinessFails:   map[ktypes.UID]bool{},
		kubeletGone:      map[string]bool{},
		startedImage:     map[string]string{},
		crashAfterServed: 2,
	}
	h.c = fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}).
		WithObjects(isvc).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: h.interceptCreate, Delete: h.interceptDelete,
			Get: h.interceptGet, List: h.interceptList, Update: h.interceptUpdate,
		}).
		Build()
	h.revV1 = h.ensureRevision(h.podSpec(goodImage))
	h.revBad = h.ensureRevision(h.podSpec(badImage))
	h.revFixed = h.ensureRevision(h.podSpec(fixedImage))
	h.setTarget(h.revV1, goodImage)
	h.currentRevision = ""
	return h
}

func (h *recoveryHarness) revisionKey() revision.Key {
	return revision.Key{
		Namespace: recoveryNS,
		Name:      recoveryOwner + "-" + string(h.component),
	}
}

func (h *recoveryHarness) ensureRevision(spec *corev1.PodSpec) *appsv1.ControllerRevision {
	h.t.Helper()
	var workerSpec *corev1.PodSpec
	if h.multiPod {
		workerSpec = spec.DeepCopy()
	}
	cr, _, err := revision.EnsureControllerRevisionWithWorker(
		h.ctx, h.c, h.c, h.isvc,
		v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		h.revisionKey(), spec, workerSpec, nil, nil, h.isvc.UID,
	)
	if err != nil {
		h.t.Fatalf("EnsureControllerRevision: %v", err)
	}
	// The API server stamps a revision's creation; the fake client does
	// not, so a revision published by a story is born on the fake clock.
	if cr.CreationTimestamp.IsZero() {
		cr.CreationTimestamp = metav1.NewTime(h.clk.Now())
		if err := h.c.Update(h.ctx, cr); err != nil {
			h.t.Fatalf("stamp ControllerRevision creation: %v", err)
		}
	}
	return cr
}

// pushRevision publishes a revision on image at the current clock and
// points the loop at it: the harness analogue of an operator's push.
func (h *recoveryHarness) pushRevision(image string) *appsv1.ControllerRevision {
	h.t.Helper()
	rev := h.ensureRevision(h.podSpec(image))
	h.setTarget(rev, image)
	return rev
}

// setTarget points the loop at (revision, image) — the harness analogue
// of the ISVC/runtime edit that re-renders the desired pod spec and
// republishes the target ControllerRevision.
func (h *recoveryHarness) setTarget(cr *appsv1.ControllerRevision, image string) {
	h.target = cr
	spec := h.podSpec(image)
	h.desired = workloadtypes.WorkloadDesiredSpec{
		Replicas:        h.replicas,
		MinReadySeconds: h.minReadySeconds,
		PodSpec:         spec,
		Lifecycle:       h.lifecycle,
	}
	if h.multiPod {
		h.desired.MultiPod = true
		h.desired.WorkerPodSpec = spec.DeepCopy()
		h.desired.Runners = []workloadtypes.Runner{{Name: "leader", Size: 1}, {Name: "worker", Size: max(h.workers, 1)}}
	} else {
		h.desired.Runners = []workloadtypes.Runner{{Name: "default", Size: 1}}
	}
}

// kubelet simulates node-side convergence for every live pod: the bad
// image parks in ImagePullBackOff forever; every other image becomes
// ContainersReady, and PodReady once the controller's serving gate is
// True (kubelet ANDs readiness gates into PodReady).
func (h *recoveryHarness) kubelet() {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("kubelet list: %v", err)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		if h.deadNodes[pod.Spec.NodeName] {
			// The kubelet under this pod is stopped: nothing it reports
			// changes, and a pod deleted on it never finishes terminating.
			continue
		}
		if h.kubeletGone[pod.Name] {
			h.nodeControllerMarksNotReady(pod)
			continue
		}
		if pod.DeletionTimestamp != nil {
			if h.stillStopping[pod.Name] > 0 {
				// The process is still shutting down: the kubelet has
				// nothing new to report on the pod yet.
				h.stillStopping[pod.Name]--
				continue
			}
			if h.exitsCleanOnStop[pod.Name] && pod.Status.Phase != corev1.PodSucceeded {
				h.reportStoppedClean(pod)
				continue
			}
			h.finishTermination(pod)
			continue
		}
		if reason, ok := h.rejected[string(pod.UID)]; ok {
			h.reportRejected(pod, reason)
			continue
		}
		if h.evicted[wedgeKey(pod)] {
			h.reportEvicted(pod)
			continue
		}
		unbound := len(h.nodeNames) > 0 && pod.Spec.NodeName == "" && !h.placementHeld
		if pod.CreationTimestamp.IsZero() || unbound {
			if pod.CreationTimestamp.IsZero() {
				// The stuck-pod grace runs from the pod's creation until it first
				// serves, against the fake clock; stamp the creation deterministically.
				pod.CreationTimestamp = metav1.NewTime(h.clk.Now())
			}
			if unbound {
				pod.Spec.NodeName = h.leastLoadedLiveNode(pod, pods.Items)
			}
			if err := h.c.Update(h.ctx, pod); err != nil {
				h.t.Fatalf("kubelet stamp creation %s: %v", pod.Name, err)
			}
		}
		if h.unplaced(pod) {
			if h.placementHeld || h.unplaceable[pod.Name] {
				h.reportUnschedulable(pod)
				continue
			}
			if _, _, refused := workloadtypes.PodUnschedulable(pod); refused {
				// The room is back: the scheduler binds the pod it refused.
				setPodScheduled(pod, corev1.ConditionTrue, "", "", h.clk.Now())
			}
		}
		image := pod.Spec.Containers[0].Image
		faulty := h.faultyImage(pod)
		wedged := h.wedgeReasonFor(pod)
		switch {
		case wedged != "":
			pod.Status.Phase = corev1.PodPending
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  pod.Spec.Containers[0].Name,
				Image: image,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason:  wedged,
					Message: "container cannot start: " + wedged,
				}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		case image == stuckImage:
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  pod.Spec.Containers[0].Name,
				Image: image,
				Ready: false,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		case image == badImage && !h.badImageHeals:
			pod.Status.Phase = corev1.PodPending
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  pod.Spec.Containers[0].Name,
				Image: image,
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason:  "ImagePullBackOff",
					Message: "Back-off pulling image " + badImage,
				}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		case h.killOnce[pod.Name] || (faulty == crashOnceAfterServingImage && h.crashes[wedgeKey(pod)] == 0 && (h.crashEverySet || !h.onceCrashed[instanceIndexOf(pod)]) && h.servedPasses[wedgeKey(pod)] >= h.crashAfterServed && h.promotedOn(pod) && !h.componentCrashedBefore()):
			// The container died once, after its Instance was promoted on it:
			// the kubelet starts it again at once, as it does before a first
			// restart, and the new run has not passed readiness yet. The
			// termination names when the run that died had started, as the
			// kubelet reports it.
			delete(h.killOnce, pod.Name)
			h.crashes[wedgeKey(pod)]++
			h.onceCrashed[instanceIndexOf(pod)] = true
			lagged := false
			if idx, ok := query.InstanceIdxFromLabels(pod); ok {
				if h.crashedInstances == nil {
					h.crashedInstances = map[int32]int{}
				}
				h.crashedInstances[idx]++
				lagged = h.crashedInstances[idx] <= h.terminationLagsFor
			}
			h.lastCrash[wedgeKey(pod)] = h.clk.Now()
			h.lastRunStart[wedgeKey(pod)] = priorRunStart(pod)
			termination := h.crashTermination(pod)
			if lagged {
				if h.lateTerminations == nil {
					h.lateTerminations = map[string]*corev1.ContainerStateTerminated{}
				}
				h.lateTerminations[wedgeKey(pod)] = termination
				termination = nil
			}
			// A container restart increments the count the kubelet last reported for this pod.
			restarts := int32(1)
			if prior := priorContainerStatus(pod); prior != nil {
				restarts = prior.RestartCount + 1
			}
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:                 pod.Spec.Containers[0].Name,
				Image:                image,
				Ready:                false,
				RestartCount:         restarts,
				State:                corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(h.clk.Now())}},
				LastTerminationState: corev1.ContainerState{Terminated: termination},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		case faulty == crashStartImage || h.crashesAfterRunning(pod) || (faulty == crashLoadImage && h.crashes[wedgeKey(pod)]%2 == 0):
			// The container died again: a run that ended after the pod
			// became Ready, and a kubelet back-off before the next start.
			// The termination names when the run that died had started,
			// as the kubelet reports it.
			h.crashes[wedgeKey(pod)]++
			h.lastCrash[wedgeKey(pod)] = h.clk.Now()
			h.lastRunStart[wedgeKey(pod)] = priorRunStart(pod)
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:         pod.Spec.Containers[0].Name,
				Image:        image,
				RestartCount: int32(h.crashes[wedgeKey(pod)]),
				State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{
					Reason:  "CrashLoopBackOff",
					Message: "back-off restarting failed container",
				}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   1,
					Reason:     "Error",
					StartedAt:  h.lastRunStart[wedgeKey(pod)],
					FinishedAt: metav1.NewTime(h.clk.Now()),
				}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		case (faulty == crashLoadImage || faulty == flapAfterServingImage) && !h.lastCrash[wedgeKey(pod)].IsZero():
			// Back up between crashes: serving again, with the previous
			// run's termination still on the container status. Before its
			// first crash the pod is a healthy pod with no restart on its
			// record, as the kubelet reports one.
			h.crashes[wedgeKey(pod)]++
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:         pod.Spec.Containers[0].Name,
				Image:        image,
				Ready:        true,
				RestartCount: int32(h.crashes[wedgeKey(pod)] / 2),
				State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(h.clk.Now())}},
				LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
					ExitCode:   1,
					Reason:     "Error",
					StartedAt:  h.lastRunStart[wedgeKey(pod)],
					FinishedAt: metav1.NewTime(h.lastCrash[wedgeKey(pod)]),
				}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, h.foldReady(pod), h.clk.Now())
		case h.imageChangedInPlace(pod):
			// The kubelet replaces a running container whose spec image
			// changed: the old process is killed, the restart count rises,
			// and the new container runs under the same pod UID without
			// having passed its readiness probe yet.
			h.restartContainerInPlace(pod)
		case h.readinessFails[pod.UID] || probesNeverReadyPath(pod):
			// The readiness probe fails, by fault or because the runner
			// probes a path this node never serves: the container keeps
			// running, and the kubelet clears ContainersReady and Ready
			// while the serving gate keeps the value the controller wrote.
			pod.Status.Phase = corev1.PodRunning
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  pod.Spec.Containers[0].Name,
				Image: image,
				Ready: false,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}},
			}}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
		default:
			prior := priorContainerStatus(pod)
			pod.Status.Phase = corev1.PodRunning
			// A run starts at the pass that first reports it running, as the
			// kubelet stamps it; a run already reported keeps its start.
			pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
				Name:  pod.Spec.Containers[0].Name,
				Image: h.runtimeImageName(image),
				Ready: true,
				State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(h.clk.Now())}},
			}}
			carryRestartEvidence(&pod.Status.ContainerStatuses[0], prior)
			if late := h.lateTerminations[wedgeKey(pod)]; late != nil {
				pod.Status.ContainerStatuses[0].LastTerminationState = corev1.ContainerState{Terminated: late}
				delete(h.lateTerminations, wedgeKey(pod))
			}
			setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, h.clk.Now())
			setPodCondition(pod, corev1.PodReady, h.foldReady(pod), h.clk.Now())
		}
		if podConditionTrue(pod, corev1.PodReady) {
			h.servedPasses[wedgeKey(pod)]++
		}
		if status := priorContainerStatus(pod); status != nil && status.State.Running != nil {
			h.startedImage[pod.Name] = image
		}
		// Pod status is a built-in subresource on the fake client — a
		// plain Update silently drops status changes.
		if err := h.c.Status().Update(h.ctx, pod); err != nil {
			h.t.Fatalf("kubelet update %s: %v", pod.Name, err)
		}
	}
}

// promotedOn reports whether the row of the pod's Instance is Ready on the
// revision the pod carries: the pod was promoted, so a crash from here on
// is a crash after the Instance entered Ready.
func (h *recoveryHarness) promotedOn(pod *corev1.Pod) bool {
	idx, ok := query.InstanceIdxFromLabels(pod)
	if !ok {
		return false
	}
	for _, s := range h.irStatuses() {
		if s.Index == idx {
			return s.Phase == workloadtypes.InstancePhaseReady && query.RevisionFromName(s.RunningRevision).Hash() == pod.Labels[query.LabelRevisionHash]
		}
	}
	return false
}

// priorRunStart is when the run the kubelet model last reported for the
// pod's container started, zero when it reported none or the run's start
// is unknown.
func priorRunStart(pod *corev1.Pod) metav1.Time {
	if prior := priorContainerStatus(pod); prior != nil && prior.State.Running != nil {
		return prior.State.Running.StartedAt
	}
	return metav1.Time{}
}

// priorContainerStatus is the status the kubelet model reported for the
// pod's container on its previous pass, or nil before the first report.
func priorContainerStatus(pod *corev1.Pod) *corev1.ContainerStatus {
	for i := range pod.Status.ContainerStatuses {
		if pod.Status.ContainerStatuses[i].Name == pod.Spec.Containers[0].Name {
			return &pod.Status.ContainerStatuses[i]
		}
	}
	return nil
}

// imageChangedInPlace reports whether the pod's spec names an image other
// than the one its running container was started from: an in-place image
// patch the kubelet has not acted on yet.
func (h *recoveryHarness) imageChangedInPlace(pod *corev1.Pod) bool {
	prior := priorContainerStatus(pod)
	if prior == nil || prior.State.Running == nil {
		return false
	}
	started, known := h.startedImage[pod.Name]
	return known && started != pod.Spec.Containers[0].Image
}

// runtimeImageName is the name the node's runtime reports for a spec
// image: the alias the node stored it under, else the spec's own name.
func (h *recoveryHarness) runtimeImageName(image string) string {
	if alias, ok := h.imageNameOnNode[image]; ok {
		return alias
	}
	return image
}

// restartContainerInPlace reports the kubelet's replacement of a running
// container with the pod's new spec image: the old process ends with the
// kill signal's exit code, the restart count rises, and the new container
// is running but not yet Ready, so the pod leaves ContainersReady and
// PodReady for this pass. A readiness fault lived in the old container
// and goes with it.
func (h *recoveryHarness) restartContainerInPlace(pod *corev1.Pod) {
	delete(h.readinessFails, pod.UID)
	prior := priorContainerStatus(pod)
	now := metav1.NewTime(h.clk.Now())
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:         pod.Spec.Containers[0].Name,
		Image:        h.runtimeImageName(pod.Spec.Containers[0].Image),
		Ready:        false,
		RestartCount: prior.RestartCount + 1,
		State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: now}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode:   143,
			Reason:     "Error",
			FinishedAt: now,
		}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, h.clk.Now())
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
}

// carryRestartEvidence keeps the restart count, the last termination and
// the running run's start the kubelet reported before, as the kubelet
// does until the next restart.
func carryRestartEvidence(status, prior *corev1.ContainerStatus) {
	if prior == nil {
		return
	}
	status.RestartCount = prior.RestartCount
	status.LastTerminationState = prior.LastTerminationState
	if prior.State.Running != nil && status.State.Running != nil {
		status.State.Running.StartedAt = prior.State.Running.StartedAt
	}
}

// crashesAfterRunning reports whether the kubelet model crashes pod on
// this pass for an image that runs first and dies later: once it has
// reported ContainersReady for crashAfterReadyImage, once it has served
// for crashAfterServed passes for crashAfterServingImage and on every
// later pass while the pod still runs that image, and on every other
// pass from then on for flapAfterServingImage. An in-place patch to a
// sound image starts the container over, so a pod that has crashed
// before runs again once its image is not one of these.
func (h *recoveryHarness) crashesAfterRunning(pod *corev1.Pod) bool {
	switch h.faultyImage(pod) {
	case crashAfterReadyImage:
		return h.crashes[wedgeKey(pod)] > 0 || podConditionTrue(pod, corev1.ContainersReady)
	case crashAfterServingImage:
		return h.crashes[wedgeKey(pod)] > 0 || h.servedPasses[wedgeKey(pod)] >= h.crashAfterServed
	case flapAfterServingImage:
		// Every other pass once it has served: the kubelet's back-off,
		// then a run that comes up Ready again.
		return h.servedPasses[wedgeKey(pod)] >= h.crashAfterServed && (h.crashes[wedgeKey(pod)]%2 == 0 || h.staysDown[pod.Name])
	}
	return false
}

// instanceIndexOf is the Instance index pod's labels name, -1 for a pod
// that names none.
func instanceIndexOf(pod *corev1.Pod) int32 {
	if idx, ok := query.InstanceIdxFromLabels(pod); ok {
		return idx
	}
	return -1
}

// faultyImage is the image the crash model reads for pod: its spec image,
// or none for a worker of a gang whose crash is the leader's alone, or
// for the leader of a gang whose crash is the workers' alone.
func (h *recoveryHarness) faultyImage(pod *corev1.Pod) string {
	if h.crashLeaderOnly && pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker {
		return ""
	}
	if h.crashWorkerOnly && pod.Labels[query.LabelRunner] == workloadtypes.RunnerLeader {
		return ""
	}
	return pod.Spec.Containers[0].Image
}

func podConditionTrue(pod *corev1.Pod, condType corev1.PodConditionType) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == condType {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// servingGate is the PodReady value kubelet derives for a pod whose
// containers are ready: True once the controller's serving gate is on.
func (h *recoveryHarness) servingGate(pod *corev1.Pod) corev1.ConditionStatus {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == query.ServingConditionType && cond.Status == corev1.ConditionTrue {
			return corev1.ConditionTrue
		}
	}
	return corev1.ConditionFalse
}

// foldReady is the kubelet folding every readiness gate the pod declares
// into Ready: the serving gate as the controller wrote it, and the
// template's second gate, which the model satisfies unless the pod is
// under the hold (gateHeld), where no writer ever does.
func (h *recoveryHarness) foldReady(pod *corev1.Pod) corev1.ConditionStatus {
	ready := h.servingGate(pod)
	if h.readinessGate == "" || !declaresReadinessGate(pod, h.readinessGate) {
		return ready
	}
	if h.gateHeld(pod) {
		return corev1.ConditionFalse
	}
	setPodCondition(pod, h.readinessGate, corev1.ConditionTrue, h.clk.Now())
	return ready
}

// gateHeld reports whether the pod was created under the second gate's
// hold: at or after gateHeldSince, and of gateHeldRunner when one is named.
func (h *recoveryHarness) gateHeld(pod *corev1.Pod) bool {
	if h.gateHeldSince.IsZero() || pod.CreationTimestamp.Time.Before(h.gateHeldSince) {
		return false
	}
	return h.gateHeldRunner == "" || pod.Labels[query.LabelRunner] == h.gateHeldRunner
}

// declaresReadinessGate reports whether the pod's spec lists gate.
func declaresReadinessGate(pod *corev1.Pod, gate corev1.PodConditionType) bool {
	for _, g := range pod.Spec.ReadinessGates {
		if g.ConditionType == gate {
			return true
		}
	}
	return false
}

// crashPod points the live pod of runner at index idx at image, the way
// a pod is made to fail without touching the template: only the image
// field of a running pod is mutable. An empty runner names the single
// runner of a single-pod Instance.
func (h *recoveryHarness) crashPod(idx int32, runner, image string) {
	h.t.Helper()
	for _, pod := range h.podsOf(idx) {
		if runner != "" && pod.Labels[query.LabelRunner] != runner {
			continue
		}
		pod.Spec.Containers[0].Image = image
		if err := h.c.Update(h.ctx, pod); err != nil {
			h.t.Fatalf("point pod %s at %s: %v", pod.Name, image, err)
		}
		return
	}
	h.t.Fatalf("no pod of instance %d runner %q to crash", idx, runner)
}

// failReadiness makes the readiness probe of the live pods of runner at
// index idx fail from the next kubelet pass on (every pod of the Instance
// when runner is empty): the containers keep running and the pods leave
// rotation.
func (h *recoveryHarness) failReadiness(idx int32, runner string) {
	h.t.Helper()
	failed := 0
	for _, pod := range h.podsOf(idx) {
		if runner != "" && pod.Labels[query.LabelRunner] != runner {
			continue
		}
		h.readinessFails[pod.UID] = true
		failed++
	}
	if failed == 0 {
		h.t.Fatalf("no pod of instance %d runner %q to fail readiness on", idx, runner)
	}
}

// restoreReadiness clears the readiness fault failReadiness set on the live
// pods of runner at index idx (every pod of the Instance when runner is
// empty): the pods report Ready again from the next kubelet pass on.
func (h *recoveryHarness) restoreReadiness(idx int32, runner string) {
	h.t.Helper()
	restored := 0
	for _, pod := range h.podsOf(idx) {
		if runner != "" && pod.Labels[query.LabelRunner] != runner {
			continue
		}
		delete(h.readinessFails, pod.UID)
		restored++
	}
	if restored == 0 {
		h.t.Fatalf("no pod of instance %d runner %q to restore readiness on", idx, runner)
	}
}

// settledOn reports whether the Component is at rest on rev with n
// Instances: every row Ready on rev with no operation, and every live pod
// carrying rev's hash, the desired image and no crash image.
func (h *recoveryHarness) settledOn(rev *appsv1.ControllerRevision, n int32) bool {
	sts := h.irStatuses()
	if int32(len(sts)) != n {
		return false
	}
	for _, s := range sts {
		if s.Phase != workloadtypes.InstancePhaseReady || s.RunningRevision != rev.Name || s.Operation != nil {
			return false
		}
	}
	perInstance := len(h.desired.Runners)
	pods := h.livePods()
	if len(pods) != int(n)*perInstance {
		return false
	}
	hash := query.RevisionOf(rev).Hash()
	for _, pod := range pods {
		if pod.Labels[query.LabelRevisionHash] != hash || pod.Spec.Containers[0].Image != h.desired.PodSpec.Containers[0].Image {
			return false
		}
	}
	return true
}

// repairInFlight reports whether any row is under a Restart.
func (h *recoveryHarness) repairInFlight() bool {
	for _, s := range h.irStatuses() {
		if s.Phase == workloadtypes.InstancePhaseRestarting ||
			(s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationRestart) {
			return true
		}
	}
	return false
}

// drainEvents moves every event the recorder holds into events.
func (h *recoveryHarness) drainEvents() {
	if h.recorder == nil {
		return
	}
	for {
		select {
		case e := <-h.recorder.Events:
			h.events = append(h.events, e)
		default:
			return
		}
	}
}

// eventSink is the recorder a pass hands the engine. The harness recorder
// buffers a fixed number of events, and the pass that records one more
// blocks with no failure. The sink moves the buffered events into events
// whenever the buffer is full, so a pass records any number of events and
// loses none.
func (h *recoveryHarness) eventSink() record.EventRecorder {
	return &drainingRecorder{h: h}
}

// drainingRecorder is the harness recorder with room made before every
// event.
type drainingRecorder struct {
	h  *recoveryHarness
	mu sync.Mutex
}

// sawEvent reports whether an event carrying reason has been recorded.
func (h *recoveryHarness) sawEvent(reason workloadtypes.EventReason) bool {
	for _, e := range h.events {
		if strings.Contains(e, string(reason)) {
			return true
		}
	}
	return false
}

// armWedge starts the fault: every pod created from now on parks in
// reason. sticky keeps those pods parked after clearWedge.
func (h *recoveryHarness) armWedge(reason string, sticky bool) {
	h.wedge = reason
	h.wedgeSince = h.clk.Now()
	h.wedgeSticky = sticky
	if h.wedgedPods == nil {
		h.wedgedPods = map[string]string{}
	}
}

// clearWedge ends the fault: pods created from now on start normally, and
// so do the parked ones unless the wedge was sticky.
func (h *recoveryHarness) clearWedge() {
	h.wedge = ""
	if !h.wedgeSticky {
		h.wedgedPods = map[string]string{}
	}
}

// wedgeLivePods parks every live pod in reason, whatever its age: the
// fault hits a set that was already running, as a crash loop does.
func (h *recoveryHarness) wedgeLivePods(reason string) {
	if h.wedgedPods == nil {
		h.wedgedPods = map[string]string{}
	}
	for _, pod := range h.livePods() {
		h.wedgedPods[wedgeKey(pod)] = reason
	}
}

// wedgePod parks one live pod in reason, whatever its age: the fault hits
// the one pod of a running set whose container reads the missing key.
func (h *recoveryHarness) wedgePod(pod *corev1.Pod, reason string) {
	if h.wedgedPods == nil {
		h.wedgedPods = map[string]string{}
	}
	h.wedgedPods[wedgeKey(pod)] = reason
}

// wedgeKey identifies one pod object across the kubelet model's passes: the
// fake client mints no UID, and a rebuilt pod reuses its name, so the
// creation instant the model stamps is what tells the two apart.
// crashTermination is the termination the kubelet model reports for a
// runner that just died: the run that died had started at the pod's
// prior run start and ended now, with crashExitCode (1 when unset).
func (h *recoveryHarness) crashTermination(pod *corev1.Pod) *corev1.ContainerStateTerminated {
	code, reason := int32(1), "Error"
	if h.crashExitCode != nil {
		code = *h.crashExitCode
		if code == 0 {
			reason = "Completed"
		}
	}
	return &corev1.ContainerStateTerminated{
		ExitCode:   code,
		Reason:     reason,
		StartedAt:  h.lastRunStart[wedgeKey(pod)],
		FinishedAt: metav1.NewTime(h.clk.Now()),
	}
}

// componentCrashedBefore reports whether, under crashOnceInComponent, a
// pod of the Component already crashed.
func (h *recoveryHarness) componentCrashedBefore() bool {
	return h.crashOnceInComponent && len(h.crashedInstances) > 0
}

// killRunnerOnce has the kubelet model kill pod's runner once on its next
// pass, as an operator or a fault does to a serving pod.
func (h *recoveryHarness) killRunnerOnce(pod *corev1.Pod) {
	if h.killOnce == nil {
		h.killOnce = map[string]bool{}
	}
	h.killOnce[pod.Name] = true
}

func wedgeKey(pod *corev1.Pod) string {
	return pod.Name + "@" + pod.CreationTimestamp.UTC().Format(time.RFC3339)
}

// wedgeReasonFor is the kubelet model's fault decision for one pod: the
// armed reason for a pod created under the wedge, the remembered reason for
// a sticky pod parked under an earlier wedge, otherwise none.
func (h *recoveryHarness) wedgeReasonFor(pod *corev1.Pod) string {
	if reason, ok := h.wedgedPods[wedgeKey(pod)]; ok {
		return reason
	}
	if h.wedge == "" || pod.CreationTimestamp.Time.Before(h.wedgeSince) {
		return ""
	}
	if h.wedgeRunner != "" && pod.Labels[query.LabelRunner] != h.wedgeRunner {
		return ""
	}
	h.wedgedPods[wedgeKey(pod)] = h.wedge
	return h.wedge
}

// setPodCondition writes a pod condition the way the kubelet does: the
// transition time moves only when the status changes, so a condition
// that holds its value keeps the instant it last flipped.
func setPodCondition(pod *corev1.Pod, condType corev1.PodConditionType, status corev1.ConditionStatus, now time.Time) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == condType {
			if pod.Status.Conditions[i].Status != status {
				pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(now)
			}
			pod.Status.Conditions[i].Status = status
			return
		}
	}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: condType, Status: status, LastTransitionTime: metav1.NewTime(now),
	})
}

// interceptCreate stamps the UID the API server mints onto a new pod; the
// delete wave preconditions every pod delete on the UID it observed.
func (h *recoveryHarness) interceptCreate(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if err := h.refuseAuditLedgerWrite(obj); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		if h.admissionDown {
			return webhookUnreachableCreateError()
		}
		if h.shedCreates > 0 {
			h.shedCreates--
			return apierrors.NewTooManyRequests("the apiserver shed the create", 10)
		}
		if h.refuseCreates > 0 {
			h.refuseCreates--
			return apierrors.NewInvalid(schema.GroupKind{Kind: "Pod"}, pod.Name, nil)
		}
		if pod.UID == "" {
			pod.UID = uuid.NewUUID()
		}
	}
	return cl.Create(ctx, obj, opts...)
}

// webhookUnreachableCreateError is the apiserver failing closed on a pod
// admission webhook it could not call: an InternalError carrying the
// dispatcher's phrase, the webhook's name and the transport error.
func webhookUnreachableCreateError() error {
	return apierrors.NewInternalError(fmt.Errorf(
		`failed calling webhook "pod-mutator.example.com": failed to call webhook: Post "https://ome-webhook.example.svc:443/mutate-pods?timeout=10s": dial tcp 10.0.0.1:443: connect: connection refused`))
}

// eventCount is how many recorded events carry reason.
func (h *recoveryHarness) eventCount(reason workloadtypes.EventReason) int {
	n := 0
	for _, e := range h.events {
		if strings.Contains(e, string(reason)) {
			n++
		}
	}
	return n
}

// A finalizer keeps each deleted pod in the fake API until its simulated kubelet finishes.
func (h *recoveryHarness) interceptDelete(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
	pod, ok := obj.(*corev1.Pod)
	if !ok || h.podGrace <= 0 {
		return cl.Delete(ctx, obj, opts...)
	}
	stored := &corev1.Pod{}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
		return err
	}
	options := (&client.DeleteOptions{}).ApplyOptions(opts)
	if err := checkPodDeletePreconditions(stored, options.Preconditions); err != nil {
		return err
	}
	if options.GracePeriodSeconds != nil && *options.GracePeriodSeconds == 0 {
		if err := cl.Delete(ctx, stored, options); err != nil {
			return client.IgnoreNotFound(err)
		}
		if slices.Contains(stored.Finalizers, terminationFinalizer) {
			if err := releasePodFinalizer(ctx, cl, stored, true); err != nil {
				return err
			}
		}
		delete(h.terminatingUntil, pod.Name)
		return nil
	}
	if stored.DeletionTimestamp != nil {
		return cl.Delete(ctx, stored, options)
	}
	return h.beginPodTermination(ctx, cl, stored, options)
}

func checkPodDeletePreconditions(pod *corev1.Pod, pre *metav1.Preconditions) error {
	if pre == nil {
		return nil
	}
	if pre.UID != nil && *pre.UID != pod.UID {
		return apierrors.NewConflict(corev1.Resource("pods"), pod.Name,
			fmt.Errorf("delete requested pod UID %q, stored UID is %q", *pre.UID, pod.UID))
	}
	if pre.ResourceVersion != nil && *pre.ResourceVersion != pod.ResourceVersion {
		return apierrors.NewConflict(corev1.Resource("pods"), pod.Name,
			fmt.Errorf("delete requested pod version %q, stored version is %q", *pre.ResourceVersion, pod.ResourceVersion))
	}
	return nil
}

func (h *recoveryHarness) beginPodTermination(ctx context.Context, cl client.WithWatch, pod *corev1.Pod, options *client.DeleteOptions) error {
	addFinalizer := !slices.Contains(pod.Finalizers, terminationFinalizer)
	if addFinalizer {
		pod.Finalizers = append(pod.Finalizers, terminationFinalizer)
		if err := cl.Update(ctx, pod); err != nil {
			return err
		}
		// Update returns the version that added the finalizer. Any later edit needs a new delete decision.
		if pre := options.Preconditions; pre != nil && pre.ResourceVersion != nil {
			options.Preconditions = &metav1.Preconditions{UID: pre.UID, ResourceVersion: &pod.ResourceVersion}
		}
	}
	if err := cl.Delete(ctx, pod, options); err != nil {
		if addFinalizer {
			return errors.Join(err, releasePodFinalizer(ctx, cl, pod, false))
		}
		return err
	}
	grace := h.podGrace
	if options.GracePeriodSeconds != nil {
		grace = time.Duration(*options.GracePeriodSeconds) * time.Second
	}
	h.terminatingUntil[pod.Name] = h.clk.Now().Add(grace)
	return nil
}

// The grace period belongs to one pod. A replacement can take its name as soon as the finalizer comes off.
func releasePodFinalizer(ctx context.Context, cl client.WithWatch, pod *corev1.Pod, terminating bool) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current := &corev1.Pod{}
		if err := cl.Get(ctx, client.ObjectKeyFromObject(pod), current); err != nil {
			return client.IgnoreNotFound(err)
		}
		if current.UID != pod.UID || (current.DeletionTimestamp != nil) != terminating ||
			!slices.Contains(current.Finalizers, terminationFinalizer) {
			return nil
		}
		current.Finalizers = removeString(current.Finalizers, terminationFinalizer)
		return client.IgnoreNotFound(cl.Update(ctx, current))
	})
}

// kubeletStopped reports whether the kubelet under pod has stopped: its
// node is dead, or the pod itself was marked as one its kubelet has
// stopped reporting.
func (h *recoveryHarness) kubeletStopped(pod *corev1.Pod) bool {
	return h.deadNodes[pod.Spec.NodeName] || h.kubeletGone[pod.Name]
}

// showTeardown presents a Terminating pod the way the apiserver would.
// Its deletion deadline is the one the termination model recorded on the
// fake clock - the request plus the grace, as the apiserver stamps it -
// because the fake client stamps the wall clock, which no deadline the
// engine measures on the injected clock can be compared against. A pod
// whose kubelet has stopped also carries no finalizer: on a cluster
// nothing but the kubelet's missing acknowledgement keeps such a pod, and
// the harness finalizer that stands in for that kubelet is exactly the
// evidence that makes the force-delete sweep decline the pod, so it is
// hidden from every read.
func (h *recoveryHarness) showTeardown(pod *corev1.Pod) {
	if pod.DeletionTimestamp == nil {
		return
	}
	if until, ok := h.terminatingUntil[pod.Name]; ok {
		deadline := metav1.NewTime(until)
		pod.DeletionTimestamp = &deadline
	}
	if !h.kubeletStopped(pod) {
		return
	}
	pod.Finalizers = removeString(pod.Finalizers, terminationFinalizer)
	if len(pod.Finalizers) == 0 {
		pod.Finalizers = nil
	}
}

// interceptGet and interceptList are the read half of showTeardown.
func (h *recoveryHarness) interceptGet(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if err := cl.Get(ctx, key, obj, opts...); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		h.showTeardown(pod)
	}
	return nil
}

func (h *recoveryHarness) interceptList(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
	if err := cl.List(ctx, list, opts...); err != nil {
		return err
	}
	if pods, ok := list.(*corev1.PodList); ok {
		for i := range pods.Items {
			h.showTeardown(&pods.Items[i])
		}
	}
	return nil
}

// interceptUpdate puts the stored deletion metadata back on a whole-object
// write of a pod read through showTeardown: the stored deletion timestamp
// is immutable in the fake apiserver, and on a pod whose kubelet has
// stopped the hidden finalizer is what keeps the object there at all -
// only the kubelet model takes it off once its node is back.
func (h *recoveryHarness) interceptUpdate(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
	if err := h.refuseAuditLedgerWrite(obj); err != nil {
		return err
	}
	if pod, ok := obj.(*corev1.Pod); ok && pod.DeletionTimestamp != nil {
		stored := &corev1.Pod{}
		if err := cl.Get(ctx, client.ObjectKeyFromObject(pod), stored); err == nil {
			pod.DeletionTimestamp = stored.DeletionTimestamp
			if h.kubeletStopped(pod) {
				pod.Finalizers = stored.Finalizers
			}
		}
	}
	return cl.Update(ctx, obj, opts...)
}

// refuseAuditLedgerWrite is the apiserver answering a write of the owner's
// audit ledger ConfigMap with a conflict while auditWriteRefusals stands.
func (h *recoveryHarness) refuseAuditLedgerWrite(obj client.Object) error {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || h.auditWriteRefusals <= 0 || !strings.HasSuffix(cm.Name, audit.ConfigMapNameSuffix) {
		return nil
	}
	h.auditWriteRefusals--
	return apierrors.NewConflict(corev1.Resource("configmaps"), cm.Name, fmt.Errorf("the object has been modified"))
}

// finishTermination is the kubelet termination model's node half: once
// the recorded grace has elapsed the finalizer comes off and the object
// leaves, exactly as a kubelet that only stops the pod when its grace
// runs out.
func (h *recoveryHarness) finishTermination(pod *corev1.Pod) {
	h.t.Helper()
	if h.podGrace <= 0 || h.clk.Now().Before(h.terminatingUntil[pod.Name]) {
		return
	}
	pod.Finalizers = nil
	if err := h.c.Update(h.ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		h.t.Fatalf("kubelet finish termination %s: %v", pod.Name, err)
	}
	delete(h.terminatingUntil, pod.Name)
	delete(h.exitsCleanOnStop, pod.Name)
}

// reportStoppedClean is the kubelet publishing a terminating pod whose
// process exited 0 on SIGTERM: phase Succeeded, the container Terminated
// with exit 0, readiness withdrawn. The object leaves on the next pass; a
// kubelet removes a pod it has stopped without waiting out the grace.
func (h *recoveryHarness) reportStoppedClean(pod *corev1.Pod) {
	h.t.Helper()
	now := h.clk.Now()
	pod.Status.Phase = corev1.PodSucceeded
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  pod.Spec.Containers[0].Name,
		Image: pod.Spec.Containers[0].Image,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode:   0,
			Reason:     "Completed",
			FinishedAt: metav1.NewTime(now),
		}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
	h.terminatingUntil[pod.Name] = now
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("kubelet report stopped %s: %v", pod.Name, err)
	}
}

// evictPods is the kubelet evicting every live pod of the Instances at
// indices under node pressure: each is reported phase Failed where it
// stands and keeps its name until a pass deletes the object.
func (h *recoveryHarness) evictPods(indices ...int32) {
	h.t.Helper()
	evict := map[int32]bool{}
	for _, idx := range indices {
		evict[idx] = true
	}
	if h.evicted == nil {
		h.evicted = map[string]bool{}
	}
	for _, pod := range h.livePods() {
		if idx, ok := query.InstanceIdxFromLabels(pod); !ok || !evict[idx] {
			continue
		}
		h.evicted[wedgeKey(pod)] = true
		h.reportEvicted(pod)
	}
}

// reportEvicted is the kubelet publishing a pod it evicted: phase Failed
// with the eviction on the pod-level reason, the container terminated,
// readiness withdrawn. A pod already reported keeps its record.
func (h *recoveryHarness) reportEvicted(pod *corev1.Pod) {
	h.t.Helper()
	if pod.Status.Phase == corev1.PodFailed {
		return
	}
	now := h.clk.Now()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Reason = "Evicted"
	pod.Status.Message = "The node was low on resource: memory."
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  pod.Spec.Containers[0].Name,
		Image: pod.Spec.Containers[0].Image,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode:   137,
			Reason:     "Error",
			FinishedAt: metav1.NewTime(now),
		}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("kubelet report evicted %s: %v", pod.Name, err)
	}
}

// rejectPod is the kubelet refusing the pod of the single-pod Instance at
// idx after the scheduler placed it, with reason as the pod-level reason
// (OutOfcpu, UnexpectedAdmissionError): the pod reads phase Failed from
// now on and stays in the API under its name.
func (h *recoveryHarness) rejectPod(idx int32, reason string) *corev1.Pod {
	h.t.Helper()
	pods := h.podsOf(idx)
	if len(pods) != 1 {
		h.t.Fatalf("instance %d must hold one pod to refuse, got %d", idx, len(pods))
	}
	if h.rejected == nil {
		h.rejected = map[string]string{}
	}
	h.rejected[string(pods[0].UID)] = reason
	h.reportRejected(pods[0], reason)
	return pods[0]
}

// reportRejected is the kubelet publishing a pod it refused to admit:
// phase Failed with the refusal on the pod-level reason, no container
// status at all since none ran, readiness gone. A pod already reported
// keeps its record.
func (h *recoveryHarness) reportRejected(pod *corev1.Pod, reason string) {
	h.t.Helper()
	if pod.Status.Phase == corev1.PodFailed {
		return
	}
	now := h.clk.Now()
	pod.Status.Phase = corev1.PodFailed
	pod.Status.Reason = reason
	pod.Status.Message = "Pod was rejected: node resources unavailable"
	pod.Status.ContainerStatuses = nil
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("kubelet report rejected %s: %v", pod.Name, err)
	}
}

// holdPlacement is a cluster with no room from now on: the scheduler
// model refuses every pod it has not yet placed with message.
func (h *recoveryHarness) holdPlacement(message string) {
	h.placementHeld, h.placementMessage = true, message
}

// releasePlacement is the room coming back: the pods the scheduler
// refused are placed on the next kubelet pass.
func (h *recoveryHarness) releasePlacement() {
	h.placementHeld = false
}

// unplaced reports whether the scheduler model has yet to bind the pod:
// nothing has reported on it, or the scheduler refused it.
func (h *recoveryHarness) unplaced(pod *corev1.Pod) bool {
	if pod.Status.Phase == "" {
		return true
	}
	_, _, refused := workloadtypes.PodUnschedulable(pod)
	return refused
}

// reportUnschedulable is the scheduler model refusing a pod: Pending,
// nothing started, PodScheduled=False with the Unschedulable reason and
// the placement message.
func (h *recoveryHarness) reportUnschedulable(pod *corev1.Pod) {
	h.t.Helper()
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses = nil
	setPodScheduled(pod, corev1.ConditionFalse, corev1.PodReasonUnschedulable, h.placementMessage, h.clk.Now())
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("scheduler refuse %s: %v", pod.Name, err)
	}
}

// setPodScheduled writes the PodScheduled condition, moving its transition
// time only when the status changes, as the scheduler writes it.
func setPodScheduled(pod *corev1.Pod, status corev1.ConditionStatus, reason, message string, now time.Time) {
	for i := range pod.Status.Conditions {
		cond := &pod.Status.Conditions[i]
		if cond.Type != corev1.PodScheduled {
			continue
		}
		if cond.Status != status {
			cond.LastTransitionTime = metav1.NewTime(now)
		}
		cond.Status, cond.Reason, cond.Message = status, reason, message
		return
	}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type: corev1.PodScheduled, Status: status, Reason: reason, Message: message, LastTransitionTime: metav1.NewTime(now),
	})
}

// useNodes turns on the node model with the named nodes, each with a
// live kubelet.
func (h *recoveryHarness) useNodes(names ...string) {
	h.t.Helper()
	h.nodeNames = append([]string(nil), names...)
	h.deadNodes = map[string]bool{}
	for _, name := range names {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		setNodeReady(node, corev1.ConditionTrue, h.clk.Now())
		if err := h.c.Create(h.ctx, node); err != nil {
			h.t.Fatalf("create node %s: %v", name, err)
		}
	}
}

// addNodes brings more nodes into the node model, each with a live
// kubelet, beside the ones already declared.
func (h *recoveryHarness) addNodes(names ...string) {
	h.t.Helper()
	for _, name := range names {
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
		setNodeReady(node, corev1.ConditionTrue, h.clk.Now())
		if err := h.c.Create(h.ctx, node); err != nil {
			h.t.Fatalf("create node %s: %v", name, err)
		}
		h.nodeNames = append(h.nodeNames, name)
	}
}

// leastLoadedLiveNode is the node model's placement for pod: the node
// with the fewest pods bound to it among those whose kubelet is alive,
// that are not cordoned, and that the pod's required node affinity
// admits, earliest declared first on a tie. A node with a stopped kubelet
// is never chosen, as a scheduler honoring its unreachable taint would
// not, and neither is a cordoned one.
func (h *recoveryHarness) leastLoadedLiveNode(pod *corev1.Pod, pods []corev1.Pod) string {
	h.t.Helper()
	bound := map[string]int{}
	for i := range pods {
		bound[pods[i].Spec.NodeName]++
	}
	chosen := ""
	for _, name := range h.nodeNames {
		if h.deadNodes[name] || h.cordonedNodes[name] || !nodeAffinityAdmits(pod, name) {
			continue
		}
		if chosen == "" || bound[name] < bound[chosen] {
			chosen = name
		}
	}
	if chosen == "" {
		h.t.Fatalf("no node with a live kubelet to place pod %s on", pod.Name)
	}
	return chosen
}

// The model gives each node its name and hostname for the scheduler's required placement checks.
func nodeAffinityAdmits(pod *corev1.Pod, name string) bool {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelHostname: name}}}
	match, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
	return err == nil && match
}

// failNode stops the kubelet under name. The node model freezes every
// pod bound to it, and the control plane's half follows: the node's
// Ready condition goes Unknown with a fresh transition time, and PodReady
// is withdrawn from the pods on it while their own last report still says
// Ready — the shape the node lifecycle controller leaves behind.
func (h *recoveryHarness) failNode(name string) {
	h.t.Helper()
	h.deadNodes[name] = true
	h.setNodeCondition(name, corev1.ConditionUnknown)
	for _, pod := range h.podsOnNode(name) {
		for i := range pod.Status.Conditions {
			cond := &pod.Status.Conditions[i]
			if cond.Type != corev1.PodReady || cond.Status != corev1.ConditionTrue {
				continue
			}
			cond.Status = corev1.ConditionFalse
			cond.LastTransitionTime = metav1.NewTime(h.clk.Now())
			if err := h.c.Status().Update(h.ctx, pod); err != nil {
				h.t.Fatalf("withdraw PodReady from %s: %v", pod.Name, err)
			}
		}
	}
}

// recoverNode starts the kubelet under name again: the node posts Ready
// and the node model resumes reporting whatever pods it still holds.
func (h *recoveryHarness) recoverNode(name string) {
	h.t.Helper()
	delete(h.deadNodes, name)
	h.setNodeCondition(name, corev1.ConditionTrue)
}

// cordonNode marks name unschedulable, as kubectl cordon does: the pods
// on it keep running and the scheduler model places nothing new there.
func (h *recoveryHarness) cordonNode(name string) {
	h.t.Helper()
	node := &corev1.Node{}
	if err := h.c.Get(h.ctx, ktypes.NamespacedName{Name: name}, node); err != nil {
		h.t.Fatalf("get node %s: %v", name, err)
	}
	node.Spec.Unschedulable = true
	if err := h.c.Update(h.ctx, node); err != nil {
		h.t.Fatalf("cordon node %s: %v", name, err)
	}
	if h.cordonedNodes == nil {
		h.cordonedNodes = map[string]bool{}
	}
	h.cordonedNodes[name] = true
}

// cordonedInstances projects the Instances with a pod on a cordoned node
// the way the adapter does, from the Nodes and pods the API holds.
func (h *recoveryHarness) cordonedInstances() map[int32]struct{} {
	h.t.Helper()
	nodes, err := query.CordonedNodes(h.ctx, h.c)
	if err != nil {
		h.t.Fatalf("list cordoned nodes: %v", err)
	}
	return query.CordonedInstances(query.BucketPodsByInstanceIdx(h.livePods()), nodes)
}

func (h *recoveryHarness) setNodeCondition(name string, ready corev1.ConditionStatus) {
	h.t.Helper()
	node := &corev1.Node{}
	if err := h.c.Get(h.ctx, ktypes.NamespacedName{Name: name}, node); err != nil {
		h.t.Fatalf("get node %s: %v", name, err)
	}
	setNodeReady(node, ready, h.clk.Now())
	if err := h.c.Status().Update(h.ctx, node); err != nil {
		h.t.Fatalf("update node %s: %v", name, err)
	}
}

// setNodeReady writes the node's Ready condition with transition time now.
func setNodeReady(node *corev1.Node, status corev1.ConditionStatus, now time.Time) {
	node.Status.Conditions = []corev1.NodeCondition{{
		Type: corev1.NodeReady, Status: status, LastTransitionTime: metav1.NewTime(now),
	}}
}

// podsOnNode returns every pod object bound to name, Terminating ones
// included.
func (h *recoveryHarness) podsOnNode(name string) []*corev1.Pod {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	var out []*corev1.Pod
	for i := range pods.Items {
		if pods.Items[i].Spec.NodeName == name {
			out = append(out, &pods.Items[i])
		}
	}
	return out
}

// removeString returns list without every occurrence of value.
func removeString(list []string, value string) []string {
	out := list[:0]
	for _, item := range list {
		if item != value {
			out = append(out, item)
		}
	}
	return out
}

// livePodOnImage reports whether a live (not Terminating) pod runs image.
func (h *recoveryHarness) livePodOnImage(image string) bool {
	for _, pod := range h.livePods() {
		if pod.Spec.Containers[0].Image == image {
			return true
		}
	}
	return false
}

// surgeOpen reports whether the Instance carries an in-flight surge step.
func (h *recoveryHarness) surgeOpen(idx int32) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseUpdating &&
		s.Operation != nil && s.Operation.Step == workloadtypes.UpdateStepSurge
}

func (h *recoveryHarness) irKey() ktypes.NamespacedName {
	return ktypes.NamespacedName{Namespace: recoveryNS, Name: recoveryOwner + "-" + string(h.component)}
}

func (h *recoveryHarness) irStatuses() []workloadtypes.InstanceStatus {
	h.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := h.c.Get(h.ctx, h.irKey(), ir); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		h.t.Fatalf("get IR: %v", err)
	}
	out := make([]workloadtypes.InstanceStatus, 0, len(ir.Status.InstanceStatuses))
	for _, s := range ir.Status.InstanceStatuses {
		out = append(out, v1beta1convert.InstanceStatusToWorkload(s))
	}
	return out
}

func (h *recoveryHarness) removeInstance() func(ctx context.Context, idx int32) (bool, error) {
	return func(ctx context.Context, idx int32) (bool, error) {
		ir := &v1beta1.InferenceReplica{}
		if err := h.c.Get(ctx, h.irKey(), ir); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		pos := -1
		for i, s := range ir.Status.InstanceStatuses {
			if s.Index == idx {
				pos = i
				break
			}
		}
		if pos == -1 {
			return false, nil
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses[:pos], ir.Status.InstanceStatuses[pos+1:]...)
		if err := h.c.Status().Update(ctx, ir); err != nil {
			return false, err
		}
		return true, nil
	}
}

// mutateInstance is the harness's status-write seam: the IR round-trip
// for every index, except those mutateErr rejects.
func (h *recoveryHarness) mutateInstance() func(context.Context, int32, func(*workloadtypes.InstanceStatus) bool) error {
	delegate := roundTripMutateInstance(h.c, h.isvc, h.component)
	return func(ctx context.Context, idx int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		if err := h.mutateErr[idx]; err != nil {
			return err
		}
		committed := false
		err := delegate(ctx, idx, func(s *workloadtypes.InstanceStatus) bool {
			committed = mutate(s)
			return committed
		})
		if err == nil && committed {
			h.statusWrites++
		}
		return err
	}
}

func (h *recoveryHarness) buildInput() workloadtypes.ReconcileInput {
	in := workloadtypes.ReconcileInput{
		OwnerObject: h.isvc,
		OwnerGVK:    v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		EventTarget: h.isvc,
		Key: workloadtypes.Key{
			Namespace: recoveryNS,
			Component: h.component,
			OwnerName: recoveryOwner,
		},
		DesiredSpec: h.desired,
		ObservedState: workloadtypes.WorkloadObservedState{
			InstanceStatuses:  h.irStatuses(),
			RetryBlocks:       append([]workloadtypes.RetryBlock(nil), h.blocks...),
			Migrations:        append([]workloadtypes.MigrationRecord(nil), h.migrations...),
			CurrentRevision:   h.currentRevision,
			UpdateRevision:    h.target.Name,
			CordonedInstances: h.cordonedInstances(),
		},
		MutateInstance:     h.mutateInstance(),
		MutateMigration:    h.mutateMigration,
		MigrationAudit:     h.migrationAudit,
		RemoveInstance:     h.removeInstance(),
		UpdateGate:         h.gate,
		DrainGate:          h.drainGate,
		PlanGate:           h.planGate,
		Gangs:              h.gangs,
		UpdateRetryPolicy:  h.retryPolicy,
		StuckPodGrace:      h.stuckGrace,
		UnschedulableGrace: h.unschedulableGrace,
		ForceDelete:        h.forceDelete,
		Requeue:            h.requeue,
		Clock:              h.clk,
		RepairBatchSize:    h.repairBatchSize,

		AbandonedReplacementGrace: h.retiredReplacementGrace,
		DrainHolds:                &workloadtypes.DrainHolds{},
		RecordRolloutHold: func(hold *workloadtypes.RolloutHold) {
			h.holdVerdicts++
			h.hold = nil
			if hold != nil {
				h.holds = append(h.holds, *hold)
				h.hold = &h.holds[len(h.holds)-1]
			}
			h.verdict = h.hold
		},
		WarnRetryHeld: func(rev string, attempts int32, reason string) {
			h.heldWarnings = append(h.heldWarnings, fmt.Sprintf("%s attempts=%d %s", rev, attempts, reason))
		},
		WarnInstanceFailed: func(idx int32, podName, reason string) {
			h.failedWarnings = append(h.failedWarnings, fmt.Sprintf("instance=%d pod=%s %s", idx, podName, reason))
		},
		MutateRetryBlock: func(_ context.Context, rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
			h.mutateRetryBlock(rev, mutate)
			return nil
		},
	}
	if h.atomicStatus {
		in.ApplyInstanceMutationsWithRetryBlock = h.applyInstanceMutations
	}
	stubInputCallbacks(&in)
	return in
}

// mutateRetryBlock applies one RetryBlock mutation to the harness's block
// list, which stands in for the IR's RetryBlocks.
func (h *recoveryHarness) mutateRetryBlock(rev string, mutate func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) {
	pos := -1
	b := workloadtypes.RetryBlock{TargetRevision: rev}
	for i := range h.blocks {
		if h.blocks[i].TargetRevision == rev {
			pos, b = i, h.blocks[i]
			break
		}
	}
	switch mutate(&b) {
	case workloadtypes.RetryBlockPersist:
		if pos == -1 {
			h.blocks = append(h.blocks, b)
		} else {
			h.blocks[pos] = b
		}
	case workloadtypes.RetryBlockRemove:
		if pos != -1 {
			h.blocks = append(h.blocks[:pos], h.blocks[pos+1:]...)
		}
	}
}

// applyInstanceMutations is the harness's owner-aware atomic status
// adapter: one IR read, every mutation applied to its slot with the
// precondition, removal and commit-callback semantics of the in-memory
// store, one status write, and the RetryBlock mutation applied to the
// harness's block list alongside it. A row whose status writes mutateErr
// rejects fails the whole batch, as the API server refusing the IR status
// update would.
func (h *recoveryHarness) applyInstanceMutations(ctx context.Context, mutations []workloadtypes.InstanceMutation, targetRevision string, mutateRetryBlock func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition) error {
	for _, mutation := range mutations {
		if err := h.mutateErr[mutation.Index]; err != nil {
			return err
		}
	}
	ir := &v1beta1.InferenceReplica{}
	create := false
	if err := h.c.Get(ctx, h.irKey(), ir); err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("get IR: %w", err)
		}
		ir = &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: h.irKey().Namespace, Name: h.irKey().Name}}
		create = true
	}
	store := &testAtomicMutationStore{owner: h.isvc, statuses: v1beta1convert.InstanceStatusSliceToWorkload(ir.Status.InstanceStatuses)}
	if err := store.apply(ctx, mutations, targetRevision, nil); err != nil {
		return err
	}
	if mutateRetryBlock != nil {
		h.mutateRetryBlock(targetRevision, mutateRetryBlock)
	}
	if store.writes == 0 {
		return nil
	}
	rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(store.statuses))
	for _, row := range store.statuses {
		rows = append(rows, v1beta1convert.InstanceStatusFromWorkload(row))
	}
	if create {
		if err := h.c.Create(ctx, ir); err != nil {
			return fmt.Errorf("create IR: %w", err)
		}
	}
	ir.Status.InstanceStatuses = rows
	return h.c.Status().Update(ctx, ir)
}

// step runs one reconcile: kubelet convergence, fresh expectations
// (watch caught up), Reconcile, aggregate CurrentRevision, clock
// advance (the op's own requeue interval, or the step floor). A
// Reconcile error fails the test.
func (h *recoveryHarness) step() {
	h.t.Helper()
	if _, err := h.stepResult(); err != nil {
		h.t.Fatalf("Reconcile: %v", err)
	}
}

// stepResult is step returning the pass's result and error, for tests
// that expect a pass to fail.
func (h *recoveryHarness) stepResult() (ctrl.Result, error) {
	h.t.Helper()
	res, err := h.pass()
	// The floor keeps stuck-pod grace and Backoff windows crossing in
	// a handful of passes, and lets an 80-pass wedge run outlive the 30m
	// Operation deadline — proving the deadline backstop is also inert.
	advance := h.stepFloor
	if res.RequeueAfter > advance {
		advance = res.RequeueAfter
	}
	if h.stepCap > 0 && advance > h.stepCap {
		advance = h.stepCap
	}
	h.clk.Step(advance)
	return res, err
}

// pass runs one reconcile and leaves the clock where it is: kubelet
// convergence, fresh expectations (watch caught up), Reconcile,
// aggregate CurrentRevision.
func (h *recoveryHarness) pass() (ctrl.Result, error) {
	h.t.Helper()
	h.kubelet()
	if h.routed {
		h.endpointController()
	}
	if h.kubeletLag > 0 {
		h.clk.Step(h.kubeletLag)
	}
	live := h.c
	if h.cut != nil {
		h.c = &cutClient{Client: live, cut: h.cut}
	}
	deps := workloadtypes.Deps{Client: h.cachedClient(), APIReader: h.c, Expectations: workloadtypes.NewExpectations()}
	if h.recorder != nil {
		deps.Recorder = h.eventSink()
	}
	in := h.buildInput()
	plan, err := workload.BuildPlan(h.component, h.desired, in.ObservedState)
	if err != nil {
		h.t.Fatalf("BuildPlan: %v", err)
	}
	h.lastPlan = &plan
	res, err := workload.Reconcile(h.ctx, deps, in, plan, h.target)
	h.c = live
	h.drainEvents()
	if h.cut != nil && h.cut.hit {
		// The process died inside the pass: nothing of its tail runs and
		// its result and error reach no queue.
		return ctrl.Result{}, nil
	}
	h.publish(plan)
	if h.statusDeadlineStep {
		h.reconcileHeldDeadlines(plan)
	}
	if status.RolloutComplete(h.irStatuses(), h.target.Name) {
		h.currentRevision = h.target.Name
	}
	return res, err
}

// reconcileHeldDeadlines is the status pass's deadline step: the rows with
// an operation open are read against the holds the InferenceReplica
// reconciler reads (a pod waiting on an admission gate, a gang surge
// source through the surge row its attempt pods run in, every row under
// a pause), a held row's clock stops and a released one starts again
// from now; the open move records follow the pause the same way.
func (h *recoveryHarness) reconcileHeldDeadlines(plan workloadtypes.ComponentPlan) {
	h.t.Helper()
	in := h.buildInput()
	var rows []workloadtypes.InstanceStatus
	for _, row := range in.ObservedState.InstanceStatuses {
		if row.Operation != nil {
			rows = append(rows, row)
		}
	}
	if len(rows) == 0 && len(in.ObservedState.Migrations) == 0 {
		return
	}
	held := map[int32]bool{}
	for idx, pods := range query.BucketPodsByInstanceIdx(h.livePods()) {
		for _, pod := range pods {
			if workloadtypes.PodAdmissionGated(pod) {
				held[idx] = true
				break
			}
		}
	}
	for i := range rows {
		op := rows[i].Operation
		if op.Type == workloadtypes.InstanceOperationUpdate && op.SurgeIndex != nil && held[*op.SurgeIndex] {
			held[rows[i].Index] = true
		}
	}
	if plan.Paused {
		for i := range rows {
			held[rows[i].Index] = true
		}
	}
	if err := escalation.ReconcileGatedDeadlines(h.ctx, in, rows, held, plan.InstanceReadyTimeout); err != nil {
		h.t.Fatalf("ReconcileGatedDeadlines: %v", err)
	}
	if err := escalation.ReconcilePausedMigrationDeadlines(h.ctx, in, plan.Paused, plan.InstanceReadyTimeout); err != nil {
		h.t.Fatalf("ReconcilePausedMigrationDeadlines: %v", err)
	}
}

// cachedClient is the informer-backed client a pass reads through: the
// fake client itself or, for one pass after cacheLagOnce, a view whose
// first pod List is the list the previous pass opened on.
func (h *recoveryHarness) cachedClient() client.Client {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods for the cache view: %v", err)
	}
	var cached client.Client = h.c
	if h.cacheLagOnce && h.priorOpening != nil {
		cached = &laggingPodListClient{Client: h.c, stale: h.priorOpening}
	}
	h.cacheLagOnce = false
	h.priorOpening = pods.Items
	return cached
}

// laggingPodListClient answers the first pod List with an older list and
// every later read from the client it wraps.
type laggingPodListClient struct {
	client.Client
	stale  []corev1.Pod
	served bool
}

// runOnWakeUps is run for a controller that reconciles only when it is
// woken: by the wait its last pass asked for, or, when the pass asked
// for none, by the kubelet's next status change nextPodEvent away. The
// clock is left at the pass that satisfied pred, so a test can read
// when the controller acted.
func (h *recoveryHarness) runOnWakeUps(max int, nextPodEvent time.Duration, pred func() bool) bool {
	h.t.Helper()
	for i := 0; i < max; i++ {
		if pred() {
			return true
		}
		res, err := h.pass()
		if err != nil {
			h.t.Fatalf("Reconcile: %v", err)
		}
		if pred() {
			return true
		}
		h.clk.Step(h.sleepAfter(res, nextPodEvent))
	}
	return pred()
}

// sleepAfter is how long a controller with no pod event coming sleeps
// after a pass: the explicit wait the pass asked for, the rate-limited
// backoff a bare requeue asks for, or the next pod event when the pass
// asked for nothing, whichever comes first.
func (h *recoveryHarness) sleepAfter(res ctrl.Result, nextPodEvent time.Duration) time.Duration {
	wait := nextPodEvent
	switch {
	case res.RequeueAfter > 0:
		h.bareRequeues = 0
		if res.RequeueAfter < wait {
			wait = res.RequeueAfter
		}
	case res.Requeue: //nolint:staticcheck // the bare backoff has no non-deprecated spelling
		h.bareRequeues++
		if backoff := rateLimitedBackoff(h.bareRequeues); backoff < wait {
			wait = backoff
		}
	default:
		h.bareRequeues = 0
	}
	return wait
}

// The controller's default per-item rate limiter: a bare requeue sleeps
// the base delay doubled for every consecutive bare requeue before it,
// up to the cap.
const (
	rateLimitedBackoffBase = 5 * time.Millisecond
	rateLimitedBackoffCap  = 1000 * time.Second
)

// rateLimitedBackoff is the sleep the controller's per-item rate limiter
// imposes on the nth consecutive bare requeue.
func rateLimitedBackoff(n int) time.Duration {
	backoff := rateLimitedBackoffBase
	for i := 1; i < n && backoff < rateLimitedBackoffCap; i++ {
		backoff *= 2
	}
	if backoff > rateLimitedBackoffCap {
		return rateLimitedBackoffCap
	}
	return backoff
}

// podOf is the live pod of runner at index idx. An empty runner names
// the single pod of a single-pod Instance.
func (h *recoveryHarness) podOf(idx int32, runner string) *corev1.Pod {
	h.t.Helper()
	for _, pod := range h.podsOf(idx) {
		if runner == "" || pod.Labels[query.LabelRunner] == runner {
			return pod
		}
	}
	h.t.Fatalf("no pod of instance %d runner %q", idx, runner)
	return nil
}

// admitLater moves the creation of the pod of runner at idx later by
// skew: the apiserver admits a gang's pods one at a time, so the
// members' ages differ. The creation stays in the past.
func (h *recoveryHarness) admitLater(idx int32, runner string, skew time.Duration) {
	h.t.Helper()
	pod := h.podOf(idx, runner)
	admitted := pod.CreationTimestamp.Add(skew)
	if admitted.After(h.clk.Now()) {
		h.t.Fatalf("pod %s would be admitted %s from now", pod.Name, admitted.Sub(h.clk.Now()))
	}
	pod.CreationTimestamp = metav1.NewTime(admitted)
	if err := h.c.Update(h.ctx, pod); err != nil {
		h.t.Fatalf("restamp creation of %s: %v", pod.Name, err)
	}
}

// publish is the status write the InferenceReplica adapter makes after
// every pass: the phase the publication derives and the pod counters of
// the pass's pod observation land on the rows the next pass reads. Only
// the fields the adapter persists are written, a row whose status writes
// mutateErr rejects is left as it is, and the harness has no
// EndpointSlices, so the Available counters read zero.
func (h *recoveryHarness) publish(plan workloadtypes.ComponentPlan) {
	h.t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := h.c.Get(h.ctx, h.irKey(), ir); err != nil {
		if apierrors.IsNotFound(err) {
			return
		}
		h.t.Fatalf("publish: get IR: %v", err)
	}
	if len(ir.Status.InstanceStatuses) == 0 {
		return
	}
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("publish: list pods: %v", err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	// As the adapter's publication does: a pod bound to a Node the
	// cluster no longer holds is gone for the counters.
	pods, _, err := query.SplitPodsOnMissingNodes(h.ctx, query.NewNodeLookup(workloadtypes.NodeReaders{Cache: h.c, Live: h.c}), pods)
	if err != nil {
		h.t.Fatalf("publish: read the nodes under the pods: %v", err)
	}
	observation, err := workload.NewOwnedPublicationObservation(
		v1beta1convert.InstanceStatusSliceToWorkload(ir.Status.InstanceStatuses),
		workload.NewCachedSelectorPodObservation(pods, query.BucketPodsByInstanceIdx(pods)),
		h.availableByPod(),
		status.AvailabilityWindow{MinReadySeconds: plan.MinReadySeconds, Now: h.clk.Now()},
	)
	if err != nil {
		h.t.Fatalf("publish: build observation: %v", err)
	}
	publication, _, err := observation.TakeInlineV1Publication(plan, h.target.Name)
	if err != nil {
		h.t.Fatalf("publish: consume observation: %v", err)
	}
	for i := range ir.Status.InstanceStatuses {
		if h.mutateErr[ir.Status.InstanceStatuses[i].Index] != nil {
			continue
		}
		ir.Status.InstanceStatuses[i].Phase = v1beta1convert.InstancePhaseFromWorkload(publication[i].Phase)
		ir.Status.InstanceStatuses[i].PodCount = publication[i].PodCount
		ir.Status.InstanceStatuses[i].ServingPodCount = publication[i].ServingPodCount
		ir.Status.InstanceStatuses[i].AvailablePodCount = publication[i].AvailablePodCount
		ir.Status.InstanceStatuses[i].Admitted = publication[i].Admitted
	}
	if err := h.c.Status().Update(h.ctx, ir); err != nil {
		h.t.Fatalf("publish: write IR status: %v", err)
	}
}

// run steps until pred returns true, up to max iterations. Returns
// whether pred was ever satisfied.
func (h *recoveryHarness) run(max int, pred func() bool) bool {
	h.t.Helper()
	for i := 0; i < max; i++ {
		if pred() {
			return true
		}
		h.step()
	}
	return pred()
}

// runWithInvariant is run with a per-step invariant check: inv is
// evaluated after every step (and before the first), so a transient
// violation mid-recovery fails the test even if the end state is fine.
func (h *recoveryHarness) runWithInvariant(max int, pred func() bool, inv func()) bool {
	h.t.Helper()
	for i := 0; i < max; i++ {
		inv()
		if pred() {
			return true
		}
		h.step()
	}
	inv()
	return pred()
}

// servingPods returns the live pods currently carrying the serving
// gate (in LB rotation).
func (h *recoveryHarness) servingPods() []*corev1.Pod {
	var out []*corev1.Pod
	for _, p := range h.livePods() {
		if podreadiness.IsServing(p) {
			out = append(out, p)
		}
	}
	return out
}

func (h *recoveryHarness) findBlock(rev string) *workloadtypes.RetryBlock {
	for i := range h.blocks {
		if h.blocks[i].TargetRevision == rev {
			return &h.blocks[i]
		}
	}
	return nil
}

func (h *recoveryHarness) livePods() []*corev1.Pod {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	out := make([]*corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		if pods.Items[i].DeletionTimestamp == nil {
			out = append(out, &pods.Items[i])
		}
	}
	return out
}

// podRevisions is what the adapter's rollup reads beside the rows: the
// revision label of every pod not in a terminal phase, by Instance index.
func (h *recoveryHarness) podRevisions() status.PodRevisions {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	all := make([]*corev1.Pod, 0, len(pods.Items))
	for i := range pods.Items {
		all = append(all, &pods.Items[i])
	}
	return status.PodRevisionsByInstance(query.BucketPodsByInstanceIdx(all))
}

func (h *recoveryHarness) badPods() []*corev1.Pod {
	var out []*corev1.Pod
	for _, p := range h.livePods() {
		if p.Spec.Containers[0].Image == badImage {
			out = append(out, p)
		}
	}
	return out
}

// converged reports full convergence on rev: exactly one InstanceStatus,
// Phase=Ready, RunningRevision=rev, no Operation, and zero bad-image
// pods left anywhere (wreckage cleaned).
func (h *recoveryHarness) converged(rev string) bool {
	sts := h.irStatuses()
	if len(sts) != 1 {
		return false
	}
	s := sts[0]
	if s.Phase != workloadtypes.InstancePhaseReady || s.RunningRevision != rev || s.Operation != nil {
		return false
	}
	return len(h.badPods()) == 0
}

func (h *recoveryHarness) dumpState(label string) {
	h.t.Logf("--- %s ---", label)
	for _, s := range h.irStatuses() {
		op := "nil"
		if s.Operation != nil {
			op = fmt.Sprintf("{type=%s step=%s target=%s surgeIdx=%v}", s.Operation.Type, s.Operation.Step, s.Operation.TargetRevision, s.Operation.SurgeIndex)
		}
		h.t.Logf("  instance %d: phase=%s running=%s target=%s op=%s", s.Index, s.Phase, s.RunningRevision, s.TargetRevision, op)
	}
	for _, b := range h.blocks {
		h.t.Logf("  block %s: state=%s attempts=%d", b.TargetRevision, b.State, b.AttemptsStarted)
	}
	for _, p := range h.livePods() {
		h.t.Logf("  pod %s image=%s rev=%s", p.Name, p.Spec.Containers[0].Image, p.Labels[query.LabelRevisionHash])
	}
}

// driveToReadyOnV1 converges the initial create on the good revision.
func (h *recoveryHarness) driveToReadyOnV1() {
	h.t.Helper()
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.converged(h.revV1.Name) }) {
		h.dumpState("initial create")
		h.t.Fatalf("initial create never converged on v1")
	}
}

// driveToHeld publishes the bad revision and drives the real exhaustion
// flow until retryBlocks[bad]=Held.
func (h *recoveryHarness) driveToHeld() {
	h.t.Helper()
	h.setTarget(h.revBad, badImage)
	held := func() bool {
		b := h.findBlock(h.revBad.Name)
		return b != nil && b.State == workloadtypes.RetryBlockHeld
	}
	if !h.run(120, held) {
		h.dumpState("exhaustion")
		h.t.Fatalf("retry exhaustion never reached Held for %s", h.revBad.Name)
	}
	if len(h.heldWarnings) != 1 || !strings.HasPrefix(h.heldWarnings[0], h.revBad.Name) {
		h.t.Fatalf("WarnRetryHeld: got %v, want exactly one warning for %s", h.heldWarnings, h.revBad.Name)
	}
}

// settle runs a few extra passes so the post-Held state reaches its
// steady shape (in-flight abandon/dispose passes complete; nothing new
// starts because the Held gate denies the bad target).
func (h *recoveryHarness) settle(n int) {
	h.t.Helper()
	for i := 0; i < n; i++ {
		h.step()
	}
}

type staleInPlacePodClient struct {
	client.Client
	stale bool
	pods  []*corev1.Pod
}

// crashLoopRepairRevision is the revision the wedged pods below carry;
// its hash matches the label enginePod stamps.
const crashLoopRepairRevision = "llama-70b-engine-priorrev"

// losePods deletes every live pod of the given Instances so the next pass
// selects each of them for restart (pod count below desired).
func (h *recoveryHarness) losePods(indices ...int32) {
	h.t.Helper()
	lose := map[int32]bool{}
	for _, idx := range indices {
		lose[idx] = true
	}
	for _, pod := range h.livePods() {
		if idx, ok := query.InstanceIdxFromLabels(pod); !ok || !lose[idx] {
			continue
		}
		if err := h.c.Delete(h.ctx, pod); err != nil {
			h.t.Fatalf("delete pod %s: %v", pod.Name, err)
		}
	}
}

func (h *recoveryHarness) instance(idx int32) *workloadtypes.InstanceStatus {
	sts := h.irStatuses()
	for i := range sts {
		if sts[i].Index == idx {
			return &sts[i]
		}
	}
	return nil
}

func (h *recoveryHarness) podsOf(idx int32) []*corev1.Pod {
	var out []*corev1.Pod
	for _, pod := range h.livePods() {
		if i, ok := query.InstanceIdxFromLabels(pod); ok && i == idx {
			out = append(out, pod)
		}
	}
	return out
}

// allReady reports whether exactly n Instances exist, each Ready with no
// Operation and exactly one live pod.
func (h *recoveryHarness) allReady(n int32) bool {
	sts := h.irStatuses()
	if len(sts) != int(n) {
		return false
	}
	for _, s := range sts {
		if s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || len(h.podsOf(s.Index)) != 1 {
			return false
		}
	}
	return true
}

// atIncarnation reports whether the Instance's status and its live pods all
// carry the given incarnation.
func (h *recoveryHarness) atIncarnation(idx int32, incarnation int64) bool {
	s := h.instance(idx)
	if s == nil || s.Incarnation != incarnation {
		return false
	}
	pods := h.podsOf(idx)
	if len(pods) == 0 {
		return false
	}
	for _, pod := range pods {
		if pod.Labels[query.LabelInstanceIncarnation] != strconv.FormatInt(incarnation, 10) {
			return false
		}
	}
	return true
}

// unavailableModeStep reports whether an Operation step belongs to a mode
// that takes its Instance's pod out of rotation (in-place patch, or the
// recreate drain). Surge steps do not: the replacement rotates in before
// the source rotates out.
func unavailableModeStep(step string) bool {
	switch step {
	case workloadtypes.UpdateStepSurge, workloadtypes.UpdateStepSurgeDrain, "SurgeDrainSettle",
		workloadtypes.UpdateStepGangSurgeTarget, workloadtypes.UpdateStepGangSurgeTargetCleanup:
		return false
	case "":
		return false
	default:
		return true
	}
}

// loseRunner deletes the live pod of runner at index idx, the way an
// operator or a node takes one member of a gang away.
func (h *recoveryHarness) loseRunner(idx int32, runner string) {
	h.t.Helper()
	for _, pod := range h.podsOf(idx) {
		if pod.Labels[query.LabelRunner] != runner {
			continue
		}
		if err := h.c.Delete(h.ctx, pod); err != nil {
			h.t.Fatalf("delete pod %s: %v", pod.Name, err)
		}
		return
	}
	h.t.Fatalf("no pod of instance %d runner %q to lose", idx, runner)
}

// loseNodeUnder stops the kubelet under the live pods of runner at index
// idx (every pod of the Instance when runner is empty): from the next pass
// on, the kubelet model never touches them again and the node lifecycle
// controller model revokes their Ready condition.
func (h *recoveryHarness) loseNodeUnder(idx int32, runner string) {
	h.t.Helper()
	lost := 0
	for _, pod := range h.podsOf(idx) {
		if runner != "" && pod.Labels[query.LabelRunner] != runner {
			continue
		}
		h.kubeletGone[pod.Name] = true
		lost++
	}
	if lost == 0 {
		h.t.Fatalf("no pod of instance %d runner %q under the lost node", idx, runner)
	}
}

// nodeControllerMarksNotReady is the node lifecycle controller's half of a
// lost node: once the node misses its grace, the pod's Ready condition is
// set False and nothing else on the pod changes, since the kubelet that
// wrote the container statuses and the controller that wrote the serving
// gate are not looking at the node.
func (h *recoveryHarness) nodeControllerMarksNotReady(pod *corev1.Pod) {
	h.t.Helper()
	if !podConditionTrue(pod, corev1.PodReady) {
		return
	}
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, h.clk.Now())
	if err := h.c.Status().Update(h.ctx, pod); err != nil {
		h.t.Fatalf("node controller marks %s not ready: %v", pod.Name, err)
	}
}

// publication is the status the InferenceReplica adapter would publish
// from the harness's pods: the live counters overlaid on the persisted
// rows, and the Component counters derived from the same observation.
// The harness has no EndpointSlices, so the Available counters read zero.
func (h *recoveryHarness) publication() ([]workloadtypes.InstanceStatus, workload.ComponentCounters) {
	h.t.Helper()
	in := h.buildInput()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, h.desired, in.ObservedState)
	if err != nil {
		h.t.Fatalf("BuildPlan: %v", err)
	}
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	pods := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		pods = append(pods, &list.Items[i])
	}
	observation, err := workload.NewOwnedPublicationObservation(
		h.irStatuses(),
		workload.NewCachedSelectorPodObservation(pods, query.BucketPodsByInstanceIdx(pods)),
		h.availableByPod(),
		status.AvailabilityWindow{MinReadySeconds: plan.MinReadySeconds, Now: h.clk.Now()},
	)
	if err != nil {
		h.t.Fatalf("publication observation: %v", err)
	}
	rows, counters, err := observation.TakeInlineV1Publication(plan, h.target.Name)
	if err != nil {
		h.t.Fatalf("publication: %v", err)
	}
	return rows, counters
}

// instanceIdentity is the row's incarnation and its live pod set by name
// and creation instant, so a rebuild under a reused name is as visible as
// a delete; empty when the row is gone.
func (h *recoveryHarness) instanceIdentity(idx int32) string {
	h.t.Helper()
	row := h.instance(idx)
	if row == nil {
		return ""
	}
	var keys []string
	for _, pod := range h.podsOf(idx) {
		keys = append(keys, wedgeKey(pod))
	}
	sort.Strings(keys)
	return fmt.Sprintf("incarnation=%d pods=%s", row.Incarnation, strings.Join(keys, ","))
}

// repairedAbove reports whether Instance idx is Ready with no operation
// at an incarnation above incarnation, holding its full pod set.
func (h *recoveryHarness) repairedAbove(idx int32, incarnation int64) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil &&
		s.Incarnation > incarnation && len(h.podsOf(idx)) == len(h.desired.Runners)
}

// requirePodsRender asserts that every live pod of Instance idx is the
// revision rev end to end: rev's hash on its revision label and image in
// its runner container. A pod whose label and image name different
// revisions is routed, counted and drained as one revision while running
// another.
func (h *recoveryHarness) requirePodsRender(idx int32, rev *appsv1.ControllerRevision, image string) {
	h.t.Helper()
	pods := h.podsOf(idx)
	if len(pods) != len(h.desired.Runners) {
		h.dumpState("pod set")
		h.t.Fatalf("instance %d has %d live pod(s), want %d", idx, len(pods), len(h.desired.Runners))
	}
	hash := query.RevisionOf(rev).Hash()
	for _, pod := range pods {
		if got := pod.Labels[query.LabelRevisionHash]; got != hash {
			h.t.Fatalf("pod %s revision label = %q, want %q", pod.Name, got, hash)
		}
		if got := pod.Spec.Containers[0].Image; got != image {
			h.t.Fatalf("pod %s labeled revision %s runs image %q, want %q: the rebuild rendered a template other than the revision it stamps", pod.Name, rev.Name, got, image)
		}
	}
}

// crashRevision publishes a revision on image and points the loop at it.
func (h *recoveryHarness) crashRevision(image string) *appsv1.ControllerRevision {
	h.t.Helper()
	return h.pushRevision(image)
}

// heldOn reports whether the RetryBlock for rev is Held.
func (h *recoveryHarness) heldOn(rev string) bool {
	b := h.findBlock(rev)
	return b != nil && b.State == workloadtypes.RetryBlockHeld
}

// useRollingBudget sets the Component's strategy with a budget of one on
// the arm the strategy spends: one surge pod for SurgeThenDrain, one
// Instance offline for every other strategy.
func (h *recoveryHarness) useRollingBudget(strategy workloadtypes.UpdateStrategyType) {
	maxSurge, maxUnavailable := intstr.FromInt(0), intstr.FromInt(1)
	if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		maxSurge, maxUnavailable = intstr.FromInt(1), intstr.FromInt(0)
	}
	h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{
		Type:          strategy,
		RollingUpdate: &workloadtypes.RollingUpdate{MaxSurge: &maxSurge, MaxUnavailable: &maxUnavailable},
	}
	h.setTarget(h.target, h.desired.PodSpec.Containers[0].Image)
}

// instancesServingOn counts the Instances whose full pod set is in
// rotation on image, whatever else shares the index: a surge replacement
// beside its source leaves the source counted.
func (h *recoveryHarness) instancesServingOn(image string) int {
	byIndex := map[int32]int{}
	for _, pod := range h.livePods() {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.Spec.Containers[0].Image != image {
			continue
		}
		if podreadiness.IsServing(pod) && podreadiness.IsContainersReady(pod) {
			byIndex[idx]++
		}
	}
	serving := 0
	for _, pods := range byIndex {
		if pods >= len(h.desired.Runners) {
			serving++
		}
	}
	return serving
}

// lastHold is the most recent rollout hold the update pass reported, or
// nil when it has reported none.
func (h *recoveryHarness) lastHold() *workloadtypes.RolloutHold {
	if len(h.holds) == 0 {
		return nil
	}
	return &h.holds[len(h.holds)-1]
}

// holdNamesInstance reports whether hold's not-serving clause names idx:
// the indices between "Instance"/"Instances" and " on revision", in any
// part of the clause.
func holdNamesInstance(hold *workloadtypes.RolloutHold, idx int32) bool {
	if hold == nil {
		return false
	}
	want := strconv.Itoa(int(idx))
	for _, part := range strings.Split(hold.Reason, ";") {
		rev := strings.Index(strings.TrimSpace(part), " on revision ")
		if rev < 0 {
			continue
		}
		names := strings.TrimSpace(strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(part)[:rev], "Instances"), "Instance"))
		for _, field := range strings.Split(names, ",") {
			if strings.TrimSpace(field) == want {
				return true
			}
		}
	}
	return false
}

const (
	nodeLossThreshold = 90 * time.Second
	nodeLossSlack     = 30 * time.Second
	nodeLossLostNode  = "node-a"
)

// nodeLossStory is one shape of the node-loss story: the pod shape and the
// restart policy, which together decide whether the rebuild is the
// restart pass's whole-Instance repair or the Create pass's missing-pod
// self-heal.
type nodeLossStory struct {
	name     string
	multiPod bool
	policy   workloadtypes.RestartPolicy
}

// newNodeLossHarness is the harness with two Instances converged on v1
// over four nodes. The node model spreads pods one per node in creation
// order, so Instance 0 sits on node-a (its gang spanning node-a and
// node-b) and Instance 1 on nodes the failure never touches.
func newNodeLossHarness(t *testing.T, story nodeLossStory, policy *workloadtypes.ForceDeletePolicy) *recoveryHarness {
	t.Helper()
	// The pods render the runner container, so the rebuilt set is read
	// for restart evidence the way the restart pass and the roll read it.
	h := newRecoveryHarnessFor(t, story.multiPod, constants.MainContainerName)
	h.replicas = 2
	restart := story.policy
	h.lifecycle.RestartPolicy = &restart
	h.podGrace = 30 * time.Second
	h.forceDelete = policy
	h.recorder = record.NewFakeRecorder(256)
	h.useNodes(nodeLossLostNode, "node-b", "node-c", "node-d")
	h.setTarget(h.revV1, goodImage)
	if !h.run(30, func() bool { return h.settledOn(h.revV1, 2) }) {
		h.dumpState("initial create")
		t.Fatalf("initial create never converged on v1")
	}
	if on := h.podsOnNode(nodeLossLostNode); len(on) != 1 || !strings.Contains(on[0].Name, "-engine-0-") {
		h.dumpState("placement")
		t.Fatalf("node model placed %d pod(s) on %s, want exactly one pod of Instance 0", len(on), nodeLossLostNode)
	}
	return h
}

// podIdentities names pod objects across passes the way the kubelet model
// tells a rebuilt pod from the one it replaced: name plus the creation
// instant the model stamped.
func podIdentities(pods []*corev1.Pod) map[string]bool {
	out := make(map[string]bool, len(pods))
	for _, pod := range pods {
		out[wedgeKey(pod)] = true
	}
	return out
}

// requireNoGracefulDeleteOn fails when a pod bound to node is Terminating:
// a graceful delete issued there would wait on a kubelet that is gone.
func (h *recoveryHarness) requireNoGracefulDeleteOn(node string) {
	h.t.Helper()
	for _, pod := range h.podsOnNode(node) {
		if pod.DeletionTimestamp != nil {
			h.t.Fatalf("pod %s was deleted gracefully on the dead node %s; only a force delete can free it", pod.Name, node)
		}
	}
}

// servingElsewhere reports whether Instance 0 is Ready with no operation on
// its running revision, every pod of it live, serving and PodReady on a
// node other than the dead one.
func (h *recoveryHarness) servingElsewhere(deadNode string) bool {
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseReady || s.Operation != nil || s.RunningRevision != h.revV1.Name {
		return false
	}
	pods := h.podsOf(0)
	if len(pods) != len(h.desired.Runners) {
		return false
	}
	for _, pod := range pods {
		if pod.Spec.NodeName == deadNode || !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
			return false
		}
	}
	return true
}

// endpointController is the EndpointSlice controller's model, run between
// the kubelet and the pass once the routed model is on: one slice per
// routed per-revision Service holding that revision's routable pods, and
// one for the headless Service holding every pod. An endpoint is Ready
// and Serving while its pod is PodReady, and Terminating while the pod is
// being deleted; a Service with no pod left loses its slice.
func (h *recoveryHarness) endpointController() {
	h.t.Helper()
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("endpoint controller: list pods: %v", err)
	}
	headless := query.HeadlessServiceName(recoveryOwner, h.component)
	byService := map[string][]*corev1.Pod{}
	for i := range list.Items {
		pod := &list.Items[i]
		byService[headless] = append(byService[headless], pod)
		if svc := query.RoutedServiceForPod(recoveryOwner, h.component, pod); svc != "" {
			byService[svc] = append(byService[svc], pod)
		}
	}
	slices := &discoveryv1.EndpointSliceList{}
	if err := h.c.List(h.ctx, slices, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("endpoint controller: list slices: %v", err)
	}
	seen := map[string]bool{}
	for svc, pods := range byService {
		endpoints := make([]discoveryv1.Endpoint, 0, len(pods))
		for _, pod := range pods {
			ready := podConditionTrue(pod, corev1.PodReady)
			serving := ready
			terminating := pod.DeletionTimestamp != nil
			endpoints = append(endpoints, discoveryv1.Endpoint{
				Addresses:  []string{"10.0.0.1"},
				Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &serving, Terminating: &terminating},
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
			})
		}
		name := svc + "-endpoints"
		seen[name] = true
		existing := &discoveryv1.EndpointSlice{}
		err := h.c.Get(h.ctx, ktypes.NamespacedName{Namespace: recoveryNS, Name: name}, existing)
		switch {
		case err == nil:
			existing.Endpoints = endpoints
			if err := h.c.Update(h.ctx, existing); err != nil {
				h.t.Fatalf("endpoint controller: update slice %s: %v", name, err)
			}
		case apierrors.IsNotFound(err):
			slice := &discoveryv1.EndpointSlice{
				ObjectMeta: metav1.ObjectMeta{
					Name: name, Namespace: recoveryNS,
					Labels: map[string]string{discoveryv1.LabelServiceName: svc},
				},
				AddressType: discoveryv1.AddressTypeIPv4,
				Endpoints:   endpoints,
			}
			if err := h.c.Create(h.ctx, slice); err != nil {
				h.t.Fatalf("endpoint controller: create slice %s: %v", name, err)
			}
		default:
			h.t.Fatalf("endpoint controller: get slice %s: %v", name, err)
		}
	}
	for i := range slices.Items {
		if seen[slices.Items[i].Name] {
			continue
		}
		if err := h.c.Delete(h.ctx, &slices.Items[i]); err != nil && !apierrors.IsNotFound(err) {
			h.t.Fatalf("endpoint controller: delete slice %s: %v", slices.Items[i].Name, err)
		}
	}
}

// availableByPod is the set of pods the headless Service publishes as
// available, the set the adapter folds into the Available counters.
// Empty without the routed model, where no slice exists.
func (h *recoveryHarness) availableByPod() map[string]struct{} {
	h.t.Helper()
	if !h.routed {
		return map[string]struct{}{}
	}
	available, err := status.AvailablePodSet(h.ctx, h.c, recoveryNS, query.HeadlessServiceName(recoveryOwner, h.component))
	if err != nil {
		h.t.Fatalf("available pod set: %v", err)
	}
	return available
}

// mutateMigration is the harness's status.migrations write seam: the
// record for uuid is handed to mutate on a copy and kept when mutate
// reports a change, as the adapter's round-trip does. A uuid with no
// record is a no-op.
func (h *recoveryHarness) mutateMigration(_ context.Context, uuid string, mutate func(*workloadtypes.MigrationRecord) bool) error {
	for i := range h.migrations {
		if h.migrations[i].RequestUUID != uuid {
			continue
		}
		record := h.migrations[i]
		if mutate(&record) {
			record.RequestUUID = uuid
			h.migrations[i] = record
		}
		return nil
	}
	return nil
}

// requestMove files an operator's move of Instance idx off the node its
// routable pod runs on, as the accept pass records it: a Manual record,
// Accepted, naming no replacement yet. Returns the node the request names.
func (h *recoveryHarness) requestMove(uuid string, idx int32) string {
	h.t.Helper()
	fromNode := ""
	for _, pod := range h.podsOf(idx) {
		if query.RoutedRunner(pod) {
			fromNode = pod.Spec.NodeName
		}
	}
	if fromNode == "" {
		h.t.Fatalf("instance %d has no placed routable pod to move off", idx)
	}
	h.migrations = append(h.migrations, workloadtypes.MigrationRecord{
		RequestUUID:    uuid,
		Trigger:        workloadtypes.MigrationTriggerManual,
		Phase:          workloadtypes.MigrationPhaseAccepted,
		SourceInstance: idx,
		FromNode:       fromNode,
		Reason:         "maintenance",
		StartedAt:      metav1.NewTime(h.clk.Now()),
		Deadline:       metav1.NewTime(h.clk.Now().Add(12 * time.Hour)),
	})
	return fromNode
}

// migration is the record for uuid, or nil.
func (h *recoveryHarness) migration(uuid string) *workloadtypes.MigrationRecord {
	for i := range h.migrations {
		if h.migrations[i].RequestUUID == uuid {
			return &h.migrations[i]
		}
	}
	return nil
}

// podsOnImage returns every pod object, Terminating ones included, whose
// container runs image.
func (h *recoveryHarness) podsOnImage(image string) []*corev1.Pod {
	h.t.Helper()
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	var out []*corev1.Pod
	for i := range pods.Items {
		if pods.Items[i].Spec.Containers[0].Image == image {
			out = append(out, &pods.Items[i])
		}
	}
	return out
}

// namedRebuilds is the Instances a ladder hold names as the rebuilds of
// its attempt, none when it names none.
func namedRebuilds(reason string) []int32 {
	const clause = "the attempt rebuilds Instance"
	i := strings.Index(reason, clause)
	if i < 0 {
		return nil
	}
	rest := strings.TrimPrefix(strings.TrimPrefix(reason[i+len(clause):], "s"), " ")
	if j := strings.Index(rest, ";"); j >= 0 {
		rest = rest[:j]
	}
	var out []int32
	for _, field := range strings.Split(rest, ",") {
		var idx int32
		if _, err := fmt.Sscan(strings.TrimSpace(field), &idx); err == nil {
			out = append(out, idx)
		}
	}
	return out
}

// podsOfOnImage is the live pods of Instance idx running image.
func (h *recoveryHarness) podsOfOnImage(idx int32, image string) []*corev1.Pod {
	var out []*corev1.Pod
	for _, pod := range h.podsOf(idx) {
		if pod.Spec.Containers[0].Image == image {
			out = append(out, pod)
		}
	}
	return out
}

// gangReplacementLostReason is the failure a gang source records when its
// replacement dies after the hand-over.
const gangReplacementLostReason = "ReplacementLost"

// gangSurgeHandedOver drives a gang Component through a push to the first
// pass past the hand-over: the replacement gang is complete and in rotation
// and the source has left the serving gate at the drain step. It returns
// the harness and the replacement's index.
func gangSurgeHandedOver(t *testing.T) (*recoveryHarness, int32) {
	t.Helper()
	h := newRecoveryHarness(t, true)
	h.atomicStatus = true
	h.routed = true
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.driveToReadyOnV1()
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	h.setTarget(h.revFixed, fixedImage)
	handedOver := func() bool {
		s := h.instance(0)
		return s != nil && s.Operation != nil && s.Operation.SurgeIndex != nil &&
			s.Operation.Step == workloadtypes.UpdateStepSurgeDrain
	}
	if !h.run(20, handedOver) {
		h.dumpState("hand-over")
		t.Fatalf("the gang surge never took the source out of rotation")
	}
	surgeIdx := *h.instance(0).Operation.SurgeIndex
	if got := len(h.podsOf(surgeIdx)); got != 2 {
		h.dumpState("replacement gang")
		t.Fatalf("replacement gang: got %d pods, want the leader and the worker", got)
	}
	for _, pod := range h.podsOf(surgeIdx) {
		if !podreadiness.IsServing(pod) {
			t.Fatalf("replacement pod %s is not in rotation after the hand-over", pod.Name)
		}
	}
	for _, pod := range h.podsOf(0) {
		if podreadiness.IsServing(pod) {
			t.Fatalf("source pod %s is still in rotation after the hand-over", pod.Name)
		}
	}
	return h, surgeIdx
}

// requireAttemptClosedByLoss checks the pass after a loss at the drain
// step: the source is Failed with its surge kept, the loss is its recorded
// failure, the pinned revision's ladder counts the attempt, and nothing was
// rebuilt under the attempt that died.
func (h *recoveryHarness) requireAttemptClosedByLoss(surgeIdx int32, survivors int) {
	h.t.Helper()
	s := h.instance(0)
	if s == nil || s.Phase != workloadtypes.InstancePhaseFailed || s.Operation == nil ||
		s.Operation.SurgeIndex == nil || *s.Operation.SurgeIndex != surgeIdx ||
		s.Operation.Step != workloadtypes.UpdateStepSurgeDrain {
		h.dumpState("attempt not closed")
		h.t.Fatalf("the loss did not close the attempt: source row %+v", s)
	}
	if s.LastFailure == nil || s.LastFailure.Reason != gangReplacementLostReason {
		h.t.Fatalf("the loss is not the source's recorded failure: %+v", s.LastFailure)
	}
	if !s.Operation.Deadline.IsZero() {
		h.t.Fatalf("the loss left a deadline on the Failed source: %v (the next attempt writes its own)", s.Operation.Deadline)
	}
	b := h.findBlock(h.revFixed.Name)
	if b == nil || b.State != workloadtypes.RetryBlockBackoff || b.AttemptsStarted != 1 {
		h.dumpState("ladder")
		h.t.Fatalf("the lost attempt was not counted on the pinned revision's ladder: %+v", b)
	}
	if got := len(h.podsOf(surgeIdx)); got != survivors {
		h.dumpState("rebuilt under the dead attempt")
		h.t.Fatalf("replacement pods after the loss: got %d, want %d (nothing is rebuilt under the attempt that died)", got, survivors)
	}
}

// rearmedRebuild reports the source re-armed for its next attempt: Updating
// at the drain step with the retry counted on the operation.
func (h *recoveryHarness) rearmedRebuild(retry int32) func() bool {
	return func() bool {
		s := h.instance(0)
		return s != nil && s.Phase == workloadtypes.InstancePhaseUpdating && s.Operation != nil &&
			s.Operation.Step == workloadtypes.UpdateStepSurgeDrain && s.Operation.RetryCount == retry
	}
}

// requireFreshWindow checks the re-armed attempt runs under a fresh
// deadline, a full InstanceReadyTimeout from its new start and later than
// the window of the attempt that died, as the ladder's attempt in progress.
func (h *recoveryHarness) requireFreshWindow(before workloadtypes.InstanceOperation) {
	h.t.Helper()
	op := h.instance(0).Operation
	if !op.StartedAt.After(before.StartedAt.Time) || !op.Deadline.After(before.Deadline.Time) {
		h.t.Fatalf("the rebuild kept the dead attempt's window: started %v deadline %v, before started %v deadline %v",
			op.StartedAt, op.Deadline, before.StartedAt, before.Deadline)
	}
	if want := op.StartedAt.Add(4 * time.Minute); !op.Deadline.Time.Equal(want) {
		h.t.Fatalf("the rebuild's deadline is %v, want a full timeout from its start %v", op.Deadline.Time, want)
	}
	b := h.findBlock(h.revFixed.Name)
	if b == nil || b.State != workloadtypes.RetryBlockRetryInProgress || b.AttemptsStarted != 1 {
		h.t.Fatalf("the re-armed attempt is not the ladder's attempt in progress: %+v", b)
	}
}

// surgeHandedOver drives a single-pod surge to its drain step and returns
// the harness there: the replacement serves and the source is out of
// rotation, draining, with both pods standing.
func surgeHandedOver(t *testing.T) *recoveryHarness {
	t.Helper()
	h := newRecoveryHarness(t, false)
	h.routed = true
	h.recorder = record.NewFakeRecorder(256)
	h.useRollingBudget(workloadtypes.UpdateStrategySurgeThenDrain)
	h.driveToReadyOnV1()
	h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: 4 * time.Minute}
	h.setTarget(h.revFixed, fixedImage)
	handedOver := func() bool {
		s := h.instance(0)
		return s != nil && s.Operation != nil && s.Operation.Step == workloadtypes.UpdateStepSurgeDrain && len(h.podsOf(0)) == 2
	}
	if !h.run(20, handedOver) {
		h.dumpState("hand-over")
		t.Fatalf("the surge never took the source out of rotation behind a serving replacement")
	}
	for _, pod := range h.podsOf(0) {
		if replacement := pod.Spec.Containers[0].Image == fixedImage; replacement != podreadiness.IsServing(pod) {
			t.Fatalf("pod %s serving=%v after the hand-over; the replacement serves and the source is out of rotation", pod.Name, !replacement)
		}
	}
	return h
}

// losePod deletes one live pod, the way a node or an operator takes it
// away.
func (h *recoveryHarness) losePod(pod *corev1.Pod) {
	h.t.Helper()
	if err := h.c.Delete(h.ctx, pod); err != nil {
		h.t.Fatalf("delete pod %s: %v", pod.Name, err)
	}
}

// The nodes that each instance reports.

// publishOverPods runs one publication over rows and the pods bucketed by
// Instance, every pod in its Service's rotation, and returns the rows it
// publishes.
func publishOverPods(t *testing.T, rows []types.InstanceStatus, byInstance map[int32][]*corev1.Pod, desired map[int32]int32, target string) []types.InstanceStatus {
	t.Helper()
	available := map[string]struct{}{}
	for _, pods := range byInstance {
		for _, pod := range pods {
			available[pod.Name] = struct{}{}
		}
	}
	observation, err := workload.NewOwnedPublicationObservation(
		rows, workload.NewCachedSelectorPodObservation(nil, byInstance), available, status.AvailabilityWindow{})
	if err != nil {
		t.Fatalf("NewOwnedPublicationObservation: %v", err)
	}
	published, _, err := observation.TakeInlineV1Publication(testfixture.PlanWithDesiredPods(desired), target)
	if err != nil {
		t.Fatalf("TakeInlineV1Publication: %v", err)
	}
	return published
}

// nodesUnder is the set of Nodes pods run on, in name order, nil when no
// pod is scheduled: what a published row's node list reads.
func nodesUnder(pods []*corev1.Pod) []string {
	seen := map[string]struct{}{}
	for _, pod := range pods {
		if pod.Spec.NodeName != "" {
			seen[pod.Spec.NodeName] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// onRevision labels pod with the revision hash of rev, as the renderer
// labels the pods of an Instance running rev.
func onRevision(pod *corev1.Pod, rev string) *corev1.Pod {
	pod.Labels = map[string]string{query.LabelRevisionHash: query.RevisionFromName(rev).Hash()}
	return pod
}

// Tracking the old pod until it leaves its node.

const (
	// oldPodMoved and oldPodNext are the two Instances the operator asks
	// off their nodes, in that order.
	oldPodMoved int32 = 6
	oldPodNext  int32 = 0
	// oldPodTemplateGrace is the time the pod template gives a pod to stop.
	oldPodTemplateGrace = 60 * time.Second
	// oldPodStopsIn is how long the old pod takes to stop on a node that
	// reports.
	oldPodStopsIn = 2 * time.Second
	// oldPodIntoTheSecond is how far into a second a pass reads the pod.
	// The API keeps a deletion time in whole seconds, so a pod whose
	// deletion time is the present second reads as a fraction past it.
	oldPodIntoTheSecond = 500 * time.Millisecond
	// oldPodFinalizer is a finalizer another controller put on the pod.
	oldPodFinalizer = "example.com/hold"
	// oldPodStartPasses bounds the passes the first move takes to delete
	// its old pod.
	oldPodStartPasses = 40
	// oldPodPictures is the size of the table: five ages of the pod, each
	// in eight places.
	oldPodPictures = 40
	// oldPodHeldPictures is how many pictures show a pod a finalizer
	// holds: every picture with a finalizer a requeue or more past its
	// deletion time, on either kind of node, with or without a policy.
	oldPodHeldPictures = 8
)

// What OME writes about a move that waits on its old pod. The record's
// text opens with one word of the engine's own for a move it has set
// aside, and goes on as oldPodPastItsTime says. A pod a finalizer holds
// goes on as oldPodHeldByFinalizers says instead, with or without a
// force-delete policy. With no policy and no finalizer it ends as
// oldPodOnlyAPerson says. The Warning repeats the record's text and ends
// as oldPodLaterMovesPass says. Until then the record reads oldPodDraining.
const (
	oldPodDraining         = "source draining"
	oldPodWaitOpens        = "on source teardown: "
	oldPodPastItsTime      = oldPodWaitOpens + "pod %s is Terminating past its own deletion deadline"
	oldPodHeldByFinalizers = "pod %s is past its deletion deadline. Its finalizers are " + oldPodFinalizer + ". Each controller must remove the finalizer it owns"
	oldPodOnlyAPerson      = "; no forceDelete policy is configured, so only its kubelet or an operator can remove it"
	oldPodLaterMovesPass   = "; later migration requests for component=%s instance=%d dispatch ahead of it"
)

// oldPodView shows the old pod the way the API server serves a pod on a
// node that reports: without the finalizer the model's kubelet keeps on a
// pod it has not finished stopping.
type oldPodView struct {
	client.Client
	pod string
}

// Rebuilding a gang that lacks a worker.

// batchStepHoldStandIn is what the batch step tells every start of a side
// whose peer's first batch has not served; here it stands in for the whole
// gate stack a rollout group puts in front of a fresh start.
const batchStepHoldStandIn = "engine batch 1 waits for decoder batch 1 to serve first (0 of 1 serving)"

// heldGate is a coordination gate that admits the first admit starts and
// holds every later one under the Ratio gate with the batch step's words,
// until the test opens it.
type heldGate struct {
	admit int
	open  bool
}

func (g *heldGate) answer(int32, string, workloadtypes.UpdateStrategyType, workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
	if g.open {
		return true, "", ""
	}
	if g.admit > 0 {
		g.admit--
		return true, "", ""
	}
	return false, workloadtypes.RolloutHoldGateRatio, batchStepHoldStandIn
}

// requireHeldBehindTheGate reads the first pass of the push: the gangs in
// rolling have their recreate open and every other gang is untouched on
// version 1. With no start admitted the pass publishes the gate's words
// as its hold; with one admitted it publishes none, since an Instance
// made progress.
func requireHeldBehindTheGate(t *testing.T, h *recoveryHarness, rolling []int32) {
	t.Helper()
	for idx := int32(0); idx < h.replicas; idx++ {
		row := h.instance(idx)
		updating := row != nil && row.Phase == workloadtypes.InstancePhaseUpdating
		if want := slices.Contains(rolling, idx); updating != want {
			h.dumpState("after the push")
			t.Fatalf("instance %d updating = %v, want %v: the gate admits %d start(s) and holds the rest", idx, updating, want, len(rolling))
		}
	}
	hold := h.lastHold()
	if len(rolling) > 0 {
		if hold != nil {
			t.Fatalf("hold = %+v, want none: a start was admitted in the pass", hold)
		}
		return
	}
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateRatio || hold.Reason != batchStepHoldStandIn {
		t.Fatalf("hold = %+v, want %q under the Ratio gate", hold, batchStepHoldStandIn)
	}
}

// requireHeldGangsUntouched fails when a repair opened, or when a gang
// other than the short one and the ones already rolling left version 1
// or rotation: the gate holds every start of those.
func requireHeldGangsUntouched(t *testing.T, h *recoveryHarness, short int32, rolling []int32) {
	t.Helper()
	if h.repairInFlight() {
		h.dumpState("repair opened")
		t.Fatalf("a repair opened on an Instance whose revision is not the roll target")
	}
	for idx := int32(0); idx < h.replicas; idx++ {
		if idx == short || slices.Contains(rolling, idx) {
			continue
		}
		if !h.untouchedOn(idx, h.revV1) || !h.instanceServes(idx) {
			h.dumpState("held gang moved")
			t.Fatalf("instance %d was taken by the roll while the gate holds every start", idx)
		}
	}
}

// requirePodsAfterTheLossRunTheFix fails when a pod created after lostAt
// runs anything but the fixed revision: the roll owns the rebuild.
func requirePodsAfterTheLossRunTheFix(t *testing.T, h *recoveryHarness, lostAt time.Time) {
	t.Helper()
	fixedHash := query.RevisionOf(h.revFixed).Hash()
	for _, pod := range h.livePods() {
		if pod.CreationTimestamp.Time.After(lostAt) && pod.Labels[query.LabelRevisionHash] != fixedHash {
			t.Fatalf("pod %s was created on %s after the loss; the roll owns the rebuild", pod.Name, pod.Spec.Containers[0].Image)
		}
	}
}

// rebuildOpenBesideAPeer reports the short gang's recreate open in the
// same pass as one of the rolling gangs' recreates.
func rebuildOpenBesideAPeer(h *recoveryHarness, short int32, rolling []int32) bool {
	if row := h.instance(short); row == nil || row.Phase != workloadtypes.InstancePhaseUpdating {
		return false
	}
	for _, idx := range rolling {
		if peer := h.instance(idx); peer != nil && peer.Phase == workloadtypes.InstancePhaseUpdating {
			return true
		}
	}
	return false
}

// Starting a replacement beside a gang that lacks a worker.

// budgetWaitPasses is how many passes the short gang stands behind the
// surge the gate admitted before it, that surge's replacement kept
// unready, before the replacement is let go ready.
const budgetWaitPasses = 3

// keepTheOpenSurgeUnready waits for the replacement gang of the surge open
// on idx to be created and fails readiness on its pods, so the surge stays
// in flight and keeps a Component surge budget of one spent. The returned
// func lets the replacement go ready.
func keepTheOpenSurgeUnready(t *testing.T, h *recoveryHarness, idx int32) func() {
	t.Helper()
	row := h.instance(idx)
	if row == nil || row.Operation == nil || row.Operation.SurgeIndex == nil {
		t.Fatalf("instance %d has no surge open to keep in flight", idx)
	}
	var pods []*corev1.Pod
	if !h.run(6, func() bool { pods = h.podsOf(*row.Operation.SurgeIndex); return len(pods) > 0 }) {
		h.dumpState("waiting for the replacement gang")
		t.Fatalf("the replacement gang of instance %d was never created", idx)
	}
	for _, pod := range pods {
		h.readinessFails[pod.UID] = true
	}
	return func() {
		for _, pod := range pods {
			delete(h.readinessFails, pod.UID)
		}
	}
}

// Memory use when planning from saved instance records.

// restingComponentPods is every pod of the Component at rest, in Instance,
// runner and ordinal order: each Instance's pods as the renderer labels
// them, serving on the revision the Instance's row names.
func restingComponentPods(input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, running string) []*corev1.Pod {
	var pods []*corev1.Pod
	for _, inst := range plan.Instances {
		for _, runner := range inst.Runners {
			for ordinal := int32(0); ordinal < runner.Size; ordinal++ {
				pods = append(pods, restingRunnerPod(input, inst.Index, runner.Name, ordinal, running))
			}
		}
	}
	return pods
}

// Memory use for a pass on a stable workload.

// restingFleetNodes is how many Nodes the pods of a resting fleet spread
// over.
const restingFleetNodes = 8

// restingRunnerPod is the serving pod at ordinal of the runner of the
// Instance at index as the renderer labels it, running the revision the
// Instance's row names, bound to one of the fleet's Nodes.
func restingRunnerPod(input workloadtypes.ReconcileInput, index int32, runner string, ordinal int32, running string) *corev1.Pod {
	key := input.Key
	pod := testfixture.ServingPod(query.PodName(key.OwnerName, key.Component, index, runner, ordinal))
	pod.Namespace = key.Namespace
	pod.Labels = testfixture.PodLabels(key.OwnerName, key.Component, index, runner, 1, ordinal)
	pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(running).Hash()
	pod.Spec.NodeName = fmt.Sprintf("node-%d", int(index)%restingFleetNodes)
	pod.Spec.Containers = input.DesiredSpec.PodSpec.DeepCopy().Containers
	return pod
}

// Repairing a pod that never ran on a lost node.

// instanceReadyOn reports whether Instance idx is Ready on rev with no
// operation in flight.
func (h *recoveryHarness) instanceReadyOn(idx int32, rev *appsv1.ControllerRevision) bool {
	s := h.instance(idx)
	return s != nil && s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == rev.Name
}

// Retrying a revision whose pods repeatedly crash.

// The images the crash-loop push points the Component at, by the tag the
// push move names.
const (
	crashTagStaysDown = "crash-after-serving"
	crashTagFlaps     = "flap-after-serving"
	crashTagAtStart   = "crash-start"
)

var crashTags = []string{crashTagStaysDown, crashTagFlaps, crashTagAtStart}

// crashLoopConfig is one configuration: the repair world's, the image the
// push points at, and whether a gang's worker is placed late.
type crashLoopConfig struct {
	repair repairConfig
	tag    string
	// lateWorker has the scheduler place every rebuilt gang's worker one
	// pass after its leader.
	lateWorker bool
}

func (c crashLoopConfig) String() string {
	s := fmt.Sprintf("%s push:%s", c.repair, c.tag)
	if c.lateWorker {
		s += " late-worker"
	}
	return s
}

// crashLoopWorld drives the repair world through the push and the passes
// one write behind.
type crashLoopWorld struct {
	*repairWorld
	cfg crashLoopConfig
	// A model can list additional moves and apply whichever move the search selects.
	moreMoves func(n *crashNode, h *recoveryHarness, all bool) []repairMove
	playMore  func(n *crashNode, h *recoveryHarness, mv repairMove) bool
}

func newCrashLoopWorld(t *testing.T, cfg crashLoopConfig) *crashLoopWorld {
	t.Helper()
	return &crashLoopWorld{repairWorld: newRepairWorld(t, cfg.repair), cfg: cfg}
}

// crashNode is one explored state: the repair world's node and what this
// model remembers across passes.
type crashNode struct {
	*repairNode
	mem crashMemory
}

// crashMemory tracks each Instance's pod sets and the retry attempt that built them.
type crashMemory struct {
	setNumbers     map[int32]int64
	targets        map[int32]string
	setsSeen       map[int32]map[int64]bool
	setsInSchedule map[int32]int
	setsInWindow   map[string]int
	earlyAttempts  map[string]bool
	freeUsed       map[int32]bool
	attemptSets    map[int32]int32
	openedAdmitted map[int32]int64
	earlySeen      map[int32]bool
	eventsAt       int
	crashRev       string
	lastState      workloadtypes.RetryBlockState
}

func newCrashMemory() crashMemory {
	return crashMemory{
		setNumbers:     map[int32]int64{},
		targets:        map[int32]string{},
		setsSeen:       map[int32]map[int64]bool{},
		setsInSchedule: map[int32]int{},
		setsInWindow:   map[string]int{},
		earlyAttempts:  map[string]bool{},
		freeUsed:       map[int32]bool{},
		attemptSets:    map[int32]int32{},
		openedAdmitted: map[int32]int64{},
		earlySeen:      map[int32]bool{},
	}
}

func (m crashMemory) clone() crashMemory {
	out := m
	out.setNumbers = cloneMap(m.setNumbers)
	out.targets = cloneMap(m.targets)
	out.setsSeen = map[int32]map[int64]bool{}
	out.setsInSchedule = cloneMap(m.setsInSchedule)
	out.setsInWindow = cloneMap(m.setsInWindow)
	out.earlyAttempts = cloneMap(m.earlyAttempts)
	out.freeUsed = cloneMap(m.freeUsed)
	out.attemptSets = cloneMap(m.attemptSets)
	out.openedAdmitted = cloneMap(m.openedAdmitted)
	out.earlySeen = cloneMap(m.earlySeen)
	for idx, sets := range m.setsSeen {
		out.setsSeen[idx] = cloneMap(sets)
	}
	return out
}

// An early retry fails the model even when its first set appears after the retry time.
const (
	classMovedWithoutEvent       = "set-number-moved-without-an-opening-event"
	classSecondSetInAttempt      = "second-set-inside-one-attempt"
	classSetOutsideAttempt       = "set-built-outside-an-attempt"
	classMoreSetsThanSpec        = "more-sets-than-the-schedule-allows"
	classDeathNotCounted         = "death-of-an-attempts-set-moved-no-count"
	classOverBudget              = "roll-operations-over-the-budget"
	classEarlyAttempt            = "attempt-started-before-its-retry-time"
	knownAdmittedBuildsInBackoff = "known-repair-the-record-admitted-builds-in-backoff"
	knownOffTargetRebuilt        = "known-row-off-the-target-rebuilt-outside-the-schedule"
	knownRecordReleased          = "known-record-released-while-an-attempt-ran"
	knownFailedRowWaits          = "known-failed-row-waits-on-a-pod-the-kubelet-keeps"
	knownRetargetNoEvent         = "known-corrected-push-retargets-an-open-recreate-without-an-event"
)

// stalePass runs one pass whose copy of the rows and retry records is
// the one the previous pass opened on, while every write goes to the
// live store, as a pass that starts before the cache shows the previous
// pass's write does. The pods are read fresh.
func (w *crashLoopWorld) stalePass(n *crashNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus, blocks []workloadtypes.RetryBlock) {
	w.t.Helper()
	h.kubelet()
	if h.routed {
		h.endpointController()
	}
	deps := workloadtypes.Deps{Client: h.cachedClient(), APIReader: h.c, Expectations: workloadtypes.NewExpectations()}
	if h.recorder != nil {
		deps.Recorder = h.eventSink()
	}
	at := h.clk.Now()
	in := h.buildInput()
	in.ObservedState.InstanceStatuses = cloneTestInstanceStatuses(rows)
	in.ObservedState.RetryBlocks = append([]workloadtypes.RetryBlock(nil), blocks...)
	plan, err := workload.BuildPlan(h.component, h.desired, in.ObservedState)
	if err != nil {
		w.t.Fatalf("BuildPlan on the stale copy: %v", err)
	}
	res, err := workload.Reconcile(h.ctx, deps, in, plan, h.target)
	h.drainEvents()
	h.publish(plan)
	if status.RolloutComplete(h.irStatuses(), h.target.Name) {
		h.currentRevision = h.target.Name
	}
	w.passes++
	if err != nil {
		n.found = append(n.found, repairFinding{class: "error", message: fmt.Sprintf("Reconcile on a stale copy returned an error: %v", err)})
	}
	advance := h.stepFloor
	if res.RequeueAfter > advance {
		advance = res.RequeueAfter
	}
	if h.stepCap > 0 && advance > h.stepCap {
		advance = h.stepCap
	}
	h.clk.Step(advance)
	w.observe(n.repairNode, h)
	w.watch(n, h, at, blocks)
}

// prepare sets what this model keeps on every harness it restores: a
// crashing runner serves two passes before it dies, long enough for the
// roll to promote it and take the next Instance while it looks healthy,
// serving for twenty seconds; and the owner-aware
// status adapter the manager always has, which the gang
// surge's take-over of an old gang writes through.
func (w *crashLoopWorld) prepare(h *recoveryHarness) *recoveryHarness {
	h.atomicStatus = true
	h.crashAfterServed = 2
	return h
}

// fresh runs one pass on the live rows and reads the state after it,
// against the time and the copy of the records the pass started on.
func (w *crashLoopWorld) fresh(n *crashNode, h *recoveryHarness) {
	w.t.Helper()
	w.releaseLateWorkers(h)
	at, blocks := h.clk.Now(), append([]workloadtypes.RetryBlock(nil), h.blocks...)
	w.pass(n.repairNode, h)
	w.watch(n, h, at, blocks)
}

// releaseLateWorkers lets a worker the scheduler refused for one pass be
// placed on the next one.
func (w *crashLoopWorld) releaseLateWorkers(h *recoveryHarness) {
	for name := range h.unplaceable {
		pod := &corev1.Pod{}
		if err := h.c.Get(h.ctx, client.ObjectKey{Namespace: recoveryNS, Name: name}, pod); err != nil {
			continue
		}
		if _, _, refused := workloadtypes.PodUnschedulable(pod); refused {
			delete(h.unplaceable, name)
		}
	}
}

// openingEvents are the events that move an Instance's set number and
// name the new number.
var openingEvents = []workloadtypes.EventReason{workloadtypes.EventReasonRestartTriggered, workloadtypes.EventReasonRecreateUpdateStarted, workloadtypes.EventReasonRestartRetargeted}

// eventOpening returns the reason of the event that opens this Instance's pod set.
func eventOpening(events []string, component workloadtypes.ComponentType, idx int32, set int64) workloadtypes.EventReason {
	key, number := workloadtypes.InstanceKey(component, idx), fmt.Sprintf("incarnation=%d)", set)
	for _, e := range events {
		if !strings.Contains(e, " "+key+" ") || !strings.Contains(e, number) {
			continue
		}
		for _, reason := range openingEvents {
			if strings.Contains(e, " "+string(reason)+" ") {
				return reason
			}
		}
	}
	return ""
}

// watch checks the pass's writes against the clock and retry records it read at the start.
func (w *crashLoopWorld) watch(n *crashNode, h *recoveryHarness, at time.Time, copy []workloadtypes.RetryBlock) {
	rows := h.irStatuses()
	events := h.events[n.mem.eventsAt:]
	n.mem.eventsAt = len(h.events)
	for _, s := range rows {
		prev, seen := n.mem.setNumbers[s.Index]
		prevTarget := n.mem.targets[s.Index]
		n.mem.setNumbers[s.Index], n.mem.targets[s.Index] = s.Incarnation, s.TargetRevision
		if !seen || prev < 1 || s.Incarnation <= prev {
			continue
		}
		if reason := eventOpening(events, h.component, s.Index, s.Incarnation); reason != "" {
			w.readOpen(n, h, s, reason, at, copy)
			continue
		}
		class := classMovedWithoutEvent
		if s.Phase == workloadtypes.InstancePhaseUpdating && s.TargetRevision == h.target.Name && prevTarget != "" && prevTarget != s.TargetRevision {
			// The roll replaces its own open recreate when the target
			// moves under it, and publishes nothing for the new set.
			class = knownRetargetNoEvent
		}
		n.found = append(n.found, repairFinding{class: class,
			message: fmt.Sprintf("Instance %d moved from set %d to set %d (%s) and no event opened the move", s.Index, prev, s.Incarnation, s.Phase)})
	}
	w.watchBudget(n, h, rows)
	if n.mem.crashRev == "" {
		return
	}
	w.watchRelease(n, h, rows)
	w.watchRecord(n, h, at)
	w.watchSets(n, h, rows)
}

// A sibling can become Ready and release the revision's record while another Instance rebuilds.
func (w *crashLoopWorld) watchRelease(n *crashNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus) {
	live := h.findBlock(n.mem.crashRev)
	if live != nil {
		n.mem.lastState = live.State
		return
	}
	if n.mem.lastState == workloadtypes.RetryBlockRetryInProgress && rowRebuildingOn(rows, h.replicas, n.mem.crashRev) {
		n.found = append(n.found, repairFinding{class: knownRecordReleased, message: "a sibling became Ready and released the retry record during a rebuild"})
		// Keep previously seen set numbers so a surviving set counts only once across retry schedules.
		clear(n.mem.setsInSchedule)
		for _, pod := range h.livePods() {
			idx, indexed := query.InstanceIdxFromLabels(pod)
			set, numbered := query.InstanceIncarnationFromLabels(pod)
			if indexed && numbered && pod.DeletionTimestamp == nil && revisionNameOf(pod) == n.mem.crashRev && n.mem.setsSeen[idx][set] {
				n.mem.setsInSchedule[idx] = 1
			}
		}
		clear(n.mem.setsInWindow)
		clear(n.mem.earlyAttempts)
		clear(n.mem.freeUsed)
		clear(n.mem.attemptSets)
		clear(n.mem.openedAdmitted)
		clear(n.mem.earlySeen)
	}
	n.mem.lastState = ""
}

// rowRebuildingOn reports whether a requested Instance is restarting on rev or building pods for it.
func rowRebuildingOn(rows []workloadtypes.InstanceStatus, replicas int32, rev string) bool {
	for i := range rows {
		s := &rows[i]
		if s.Index >= replicas || s.Operation == nil {
			continue
		}
		if (s.Phase == workloadtypes.InstancePhaseRestarting && s.RunningRevision == rev) || ((s.Phase == workloadtypes.InstancePhaseUpdating || s.Phase == workloadtypes.InstancePhaseCreating) && s.TargetRevision == rev) {
			return true
		}
	}
	return false
}

// readOpen ties a repair to the retry record that admitted it. Another Instance can fail
// in the same pass and start a new wait before that repair builds its pods.
func (w *crashLoopWorld) readOpen(n *crashNode, h *recoveryHarness, row workloadtypes.InstanceStatus, reason workloadtypes.EventReason, at time.Time, copy []workloadtypes.RetryBlock) {
	if n.mem.crashRev == "" {
		return
	}
	idx := row.Index
	attempt := n.mem.attemptSets[idx]
	delete(n.mem.attemptSets, idx)
	live := h.findBlock(n.mem.crashRev)
	if live == nil || w.offTarget(n, h) {
		return
	}
	if reason == workloadtypes.EventReasonRestartTriggered && attempt > 0 && live.State == workloadtypes.RetryBlockRetryInProgress && live.AttemptsStarted == attempt && !attemptStartedEarly(live, at) {
		// An early start can also leave the set's death uncounted. Attribute both observations to that start.
		class := classDeathNotCounted
		if n.mem.earlySeen[attempt] {
			class = classEarlyAttempt
		}
		n.found = append(n.found, repairFinding{class: class,
			message: fmt.Sprintf("Instance %d is rebuilt after the death of the set attempt %d built, and the record still reads attempt %d in progress", idx, attempt, attempt)})
	}
	if reason != workloadtypes.EventReasonRestartTriggered || row.RunningRevision != n.mem.crashRev {
		return
	}
	if live.State == workloadtypes.RetryBlockRetryInProgress {
		n.mem.openedAdmitted[idx] = row.Incarnation
		return
	}
	if live.State != workloadtypes.RetryBlockBackoff || live.NextRetryAt == nil || !at.Before(live.NextRetryAt.Time) {
		return
	}
	before := workloadtypes.FindRetryBlock(copy, n.mem.crashRev)
	if before != nil && (before.State == workloadtypes.RetryBlockHeld ||
		(before.State == workloadtypes.RetryBlockBackoff && before.NextRetryAt != nil && at.Before(before.NextRetryAt.Time))) {
		return
	}
	n.mem.openedAdmitted[idx] = row.Incarnation
}

// offTarget reports whether the operator requests a different revision from the one that crashes.
func (w *crashLoopWorld) offTarget(n *crashNode, h *recoveryHarness) bool {
	return n.mem.crashRev != "" && h.target.Name != n.mem.crashRev
}

// watchRecord checks the live record against the time the pass started.
func (w *crashLoopWorld) watchRecord(n *crashNode, h *recoveryHarness, at time.Time) {
	block := h.findBlock(n.mem.crashRev)
	if !attemptStartedEarly(block, at) || n.mem.earlySeen[block.AttemptsStarted] {
		return
	}
	n.mem.earlySeen[block.AttemptsStarted] = true
	n.found = append(n.found, repairFinding{class: classEarlyAttempt,
		message: fmt.Sprintf("the record reads attempt %d in progress %s before its retry time", block.AttemptsStarted, block.NextRetryAt.Sub(at).Round(time.Second))})
}

// The rollout budgets bound how many updates can run at once.
func (w *crashLoopWorld) watchBudget(n *crashNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus) {
	strategy := h.lifecycle.UpdateStrategy
	if strategy == nil || strategy.RollingUpdate == nil {
		return
	}
	for _, budget := range []struct {
		name        string
		limit, used int32
	}{
		{"surge", escalation.PerComponentMaxSurgeBudget(strategy.RollingUpdate, h.replicas), escalation.CurrentSurgeInFlight(rows)},
		{"unavailable", escalation.PerComponentMaxUnavailableBudget(strategy.RollingUpdate, h.replicas), escalation.CurrentUnavailableInFlight(rows)},
	} {
		if budget.limit != escalation.BudgetNoLimit && budget.used > budget.limit {
			n.found = append(n.found, repairFinding{class: classOverBudget,
				message: fmt.Sprintf("%d instances use the %s budget of %d", budget.used, budget.name, budget.limit)})
		}
	}
}

// watchSets reads every new set of the crashing revision against the
// retry record as the pass left it.
func (w *crashLoopWorld) watchSets(n *crashNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus) {
	hash := query.RevisionFromName(n.mem.crashRev).Hash()
	block := h.findBlock(n.mem.crashRev)
	policy := w.cfg.repair.policy == v1beta1.InstanceRestartPolicyRecreateInstance
	byIdx := map[int32][]*corev1.Pod{}
	for _, pod := range h.livePods() {
		if pod.Labels[query.LabelRevisionHash] != hash || pod.DeletionTimestamp != nil {
			continue
		}
		if idx, ok := query.InstanceIdxFromLabels(pod); ok {
			byIdx[idx] = append(byIdx[idx], pod)
		}
	}
	indices := make([]int32, 0, len(byIdx))
	for idx := range byIdx {
		indices = append(indices, idx)
	}
	sort.Slice(indices, func(i, j int) bool { return indices[i] < indices[j] })
	for _, idx := range indices {
		if idx >= h.replicas {
			// A surge slot, the index above the spec's replicas where the
			// gang surge builds the gang that replaces an old one, hosts
			// one set per gang surged through it; its sets are the roll's
			// own and are not read against one Instance's schedule.
			continue
		}
		for _, pod := range byIdx[idx] {
			inc, ok := query.InstanceIncarnationFromLabels(pod)
			if !ok {
				continue
			}
			sets := n.mem.setsSeen[idx]
			if sets == nil {
				sets = map[int64]bool{}
				n.mem.setsSeen[idx] = sets
			}
			if sets[inc] {
				continue
			}
			ordinal := n.mem.setsInSchedule[idx]
			n.mem.setsInSchedule[idx]++
			sets[inc] = true
			w.classifySet(n, h, idx, inc, ordinal, block, policy)
		}
	}
}

// classifySet reads one new set of the crashing revision at Instance idx
// against the record: the roll's own first set, the policy's one free
// rebuild, the open attempt's one rebuild, or a set no event opened.
func (w *crashLoopWorld) classifySet(n *crashNode, h *recoveryHarness, idx int32, inc int64, ordinal int, block *workloadtypes.RetryBlock, policy bool) {
	if ordinal >= 1 && w.offTarget(n, h) && oldSetRepair(h.instance(idx), n.mem.crashRev, inc) {
		n.found = append(n.found, repairFinding{class: knownOffTargetRebuilt,
			message: fmt.Sprintf("Instance %d got set number %d of the crashing revision (%d sets) while the spec's target is another revision; the schedule reads no crash of a row off the target", idx, inc, ordinal+1)})
		return
	}
	allowed := 2 + int(w.cfg.repair.knobs.tries)
	if ordinal >= allowed {
		n.found = append(n.found, repairFinding{class: classMoreSetsThanSpec,
			message: fmt.Sprintf("Instance %d got its set number %d of the crashing revision (%d sets), more than the roll's own, the policy's and the %d attempts the schedule allows", idx, inc, ordinal+1, w.cfg.repair.knobs.tries)})
	}
	if block == nil || block.FirstFailureAt == nil || ordinal == 0 {
		return
	}
	switch block.State {
	case workloadtypes.RetryBlockRetryInProgress:
		key := fmt.Sprintf("attempt-%d:%d", block.AttemptsStarted, idx)
		n.mem.setsInWindow[key]++
		if attemptStartedEarly(block, h.clk.Now()) {
			n.mem.earlyAttempts[key] = true
		}
		if n.mem.earlyAttempts[key] {
			n.found = append(n.found, repairFinding{class: classEarlyAttempt, message: earlyAttemptMessage(idx, inc, block, h.clk.Now())})
			return
		}
		n.mem.attemptSets[idx] = block.AttemptsStarted
		if n.mem.setsInWindow[key] > 1 {
			n.found = append(n.found, repairFinding{class: classSecondSetInAttempt,
				message: fmt.Sprintf("Instance %d got a second set (number %d) inside attempt %d of the crashing revision's retry record", idx, inc, block.AttemptsStarted)})
		}
	case workloadtypes.RetryBlockBackoff:
		if set, admitted := n.mem.openedAdmitted[idx]; admitted && set == inc {
			delete(n.mem.openedAdmitted, idx)
			n.found = append(n.found, repairFinding{class: knownAdmittedBuildsInBackoff,
				message: fmt.Sprintf("Instance %d built set %d during backoff from a repair admitted before the record counted failure %d", idx, inc, block.AttemptsStarted)})
			return
		}
		if policy && ordinal == 1 && !n.mem.freeUsed[idx] {
			n.mem.freeUsed[idx] = true
			return
		}
		n.found = append(n.found, repairFinding{class: classSetOutsideAttempt,
			message: fmt.Sprintf("Instance %d got set number %d of the crashing revision while its retry record waits in backoff (%d attempts)", idx, inc, block.AttemptsStarted)})
	}
}

// earlyAttemptMessage names a set of an attempt that started before its
// backoff was due, with the time still left when there is some.
func earlyAttemptMessage(idx int32, inc int64, block *workloadtypes.RetryBlock, now time.Time) string {
	if block.NextRetryAt != nil && now.Before(block.NextRetryAt.Time) {
		return fmt.Sprintf("Instance %d got set number %d inside attempt %d, in progress %s before its backoff is due", idx, inc, block.AttemptsStarted, block.NextRetryAt.Sub(now).Round(time.Second))
	}
	return fmt.Sprintf("Instance %d got set number %d inside attempt %d, which started before its backoff was due", idx, inc, block.AttemptsStarted)
}

// attemptStartedEarly reports whether the record's attempt in progress
// started before its backoff was due: a record moves to in progress only
// once its retry time has passed, so a retry time still ahead names an
// attempt that started on a copy of the record from before its count.
func attemptStartedEarly(block *workloadtypes.RetryBlock, now time.Time) bool {
	return block != nil && block.State == workloadtypes.RetryBlockRetryInProgress && block.NextRetryAt != nil && now.Before(block.NextRetryAt.Time)
}

// copyRows is the rows and records a pass opens on, kept for a pass that
// starts before the cache shows the writes of the pass after.
func (w *crashLoopWorld) copyRows(h *recoveryHarness) ([]workloadtypes.InstanceStatus, []workloadtypes.RetryBlock) {
	return cloneTestInstanceStatuses(h.irStatuses()), append([]workloadtypes.RetryBlock(nil), h.blocks...)
}

// anyEventSince reports whether one of the events carries a reason of
// reasons.
func anyEventSince(events []string, reasons ...workloadtypes.EventReason) bool {
	for _, e := range events {
		for _, reason := range reasons {
			if strings.Contains(e, " "+string(reason)+" ") {
				return true
			}
		}
	}
	return false
}

// staleAt runs fresh passes, moving the clock to the next timer whenever
// nothing changes, until a pass promotes a rebuilt or recreated set
// (what "promote") or opens a repair or a recreate (what "open"), then
// runs the pass after it on the rows the publishing pass opened on. A
// world where neither comes and no timer is left is left as it is.
func (w *crashLoopWorld) staleAt(n *crashNode, h *recoveryHarness, what string) {
	w.t.Helper()
	reasons := []workloadtypes.EventReason{workloadtypes.EventReasonRestartCompleted, workloadtypes.EventReasonRecreateUpdateCompleted}
	if what == "open" {
		reasons = []workloadtypes.EventReason{workloadtypes.EventReasonRestartTriggered, workloadtypes.EventReasonRecreateUpdateStarted}
	}
	prev := ""
	for i := 0; i < 2*w.settlePasses; i++ {
		rows, blocks := w.copyRows(h)
		before := len(h.events)
		w.fresh(n, h)
		if anyEventSince(h.events[before:], reasons...) {
			w.stalePass(n, h, rows, blocks)
			return
		}
		key := w.stableKey(h)
		if key == prev {
			timers := w.timers(h)
			if len(timers) == 0 {
				return
			}
			stepPast(h, timers[0].at)
		}
		prev = key
	}
}

// A repair can replace the pod set this instance still runs on the old version.
func oldSetRepair(s *workloadtypes.InstanceStatus, rev string, inc int64) bool {
	if s == nil || rev == "" || s.RunningRevision != rev || s.Incarnation != inc {
		return false
	}
	if s.Operation == nil {
		return s.Phase == workloadtypes.InstancePhaseReady
	}
	return s.Operation.Type == workloadtypes.InstanceOperationRestart &&
		(s.Operation.TargetRevision == "" || s.Operation.TargetRevision == rev)
}

// stableKey is the state the model dedups and settles on: the rows' set
// numbers, operations and revisions, the records, the pods by name, set
// number, revision and deletion, and the spec. A crashing runner the
// kubelet restarts between two passes changes none of it.
func (w *crashLoopWorld) stableKey(h *recoveryHarness) string {
	return w.keyOutsideRepairs(h, "")
}

// Keep every change outside the old version's own repairs visible while those repairs repeat.
func (w *crashLoopWorld) keyOutsideRepairs(h *recoveryHarness, old string) string {
	var b strings.Builder
	repairing := map[int32]bool{}
	rows := h.irStatuses()
	sort.Slice(rows, func(i, j int) bool { return rows[i].Index < rows[j].Index })
	for _, s := range rows {
		if s.Index < h.replicas && oldSetRepair(&s, old, s.Incarnation) {
			repairing[s.Index] = true
			fmt.Fprintf(&b, "%d:old-repair|", s.Index)
			continue
		}
		fmt.Fprintf(&b, "%d:%s:%s:%d", s.Index, w.short(s.RunningRevision), w.short(s.TargetRevision), s.Incarnation)
		if s.Operation != nil {
			fmt.Fprintf(&b, ":%s/%s/%d", s.Operation.Type, s.Operation.Step, s.Operation.RetryCount)
		}
		b.WriteString("|")
	}
	b.WriteString("#")
	for _, blk := range h.blocks {
		fmt.Fprintf(&b, "%s:%s:%d;", w.short(blk.TargetRevision), blk.State, blk.AttemptsStarted)
	}
	b.WriteString("#")
	pods := &corev1.PodList{}
	if err := h.c.List(h.ctx, pods, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("stable key: list pods: %v", err)
	}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	for i := range pods.Items {
		pod := &pods.Items[i]
		if idx, ok := query.InstanceIdxFromLabels(pod); ok && repairing[idx] && revisionNameOf(pod) == old {
			continue
		}
		fmt.Fprintf(&b, "%s:%s:%s:%t;", strings.TrimPrefix(pod.Name, recoveryOwner+"-"), w.short(revisionNameOf(pod)), pod.Labels[query.LabelInstanceIncarnation], pod.DeletionTimestamp != nil)
	}
	fmt.Fprintf(&b, "#target=%s replicas=%d partition=%d paused=%t late=%d", w.short(h.target.Name), h.replicas, partitionOf(h), h.desired.Paused, len(h.unplaceable))
	return b.String()
}

// settle runs passes until the stable key repeats twice in a row, so a
// flapping runner's two faces are both seen; a state that never settles
// is a churn finding.
func (w *crashLoopWorld) settle(n *crashNode, h *recoveryHarness) {
	before := len(h.livePods())
	seen := []string{w.stableKey(h)}
	var elsewhere []string
	n.quiet = false
	for pass := 0; pass < w.settlePasses && !n.quiet; pass++ {
		w.fresh(n, h)
		seen = append(seen, w.stableKey(h))
		if pass >= w.settlePasses-3 && w.offTarget(n, h) {
			elsewhere = append(elsewhere, w.keyOutsideRepairs(h, n.mem.crashRev))
		}
		last := len(seen) - 1
		n.quiet = last >= 2 && seen[last] == seen[last-1] && seen[last-1] == seen[last-2]
	}
	if !n.quiet {
		class := "churn"
		if len(elsewhere) == 3 && elsewhere[0] == elsewhere[1] && elsewhere[1] == elsewhere[2] {
			class = knownOffTargetRebuilt
		}
		n.found = append(n.found, repairFinding{class: class,
			message: fmt.Sprintf("the state kept changing for %d passes (%d live pods before, %d after)", w.settlePasses, before, len(h.livePods()))})
	}
}

// finish records the node as the repair world does, with this model's
// key and its known waits.
func (w *crashLoopWorld) finish(n *crashNode, h *recoveryHarness) {
	w.repairWorld.finish(n.repairNode, h)
	n.key = w.stableKey(h) + " timers=" + strings.Join(w.timerKinds(h), ",")
	w.readKnownWaits(n, h)
}

// readKnownWaits names a settled picture the repair world reads as a
// named wait and this model keeps apart: under restart policy None a row
// held Failed whose record waits in backoff past its due time while
// the kubelet keeps its pod in CrashLoopBackOff; the Create pass waits
// for a pod that never comes up and nothing deletes it. The picture is
// a known one; the model reads it and does not fail on it.
func (w *crashLoopWorld) readKnownWaits(n *crashNode, h *recoveryHarness) {
	if !n.quiet || n.mem.crashRev == "" {
		return
	}
	block := h.findBlock(n.mem.crashRev)
	if block == nil || block.State != workloadtypes.RetryBlockBackoff || block.NextRetryAt == nil || h.clk.Now().Before(block.NextRetryAt.Time) {
		return
	}
	for _, s := range h.irStatuses() {
		if s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != n.mem.crashRev {
			continue
		}
		for _, pod := range h.podsOf(s.Index) {
			if cs := priorContainerStatus(pod); cs != nil && cs.State.Waiting != nil && cs.State.Waiting.Reason == "CrashLoopBackOff" {
				n.found = append(n.found, repairFinding{class: knownFailedRowWaits,
					message: fmt.Sprintf("Instance %d is held Failed on the crashing revision, its record's retry time has passed and its pod waits in CrashLoopBackOff; nothing rebuilds it", s.Index)})
				return
			}
		}
	}
}

// moves lists what the world may do next.
func (w *crashLoopWorld) moves(n *crashNode, h *recoveryHarness, all bool) []repairMove {
	var out []repairMove
	if n.timers > 0 {
		out = append(out, repairMove{kind: "tick"}, repairMove{kind: "tick-all"})
	}
	image := h.desired.PodSpec.Containers[0].Image
	switch {
	case image == goodImage:
		out = append(out, repairMove{kind: "push", arg: w.cfg.tag})
	case image != fixedImage:
		out = append(out, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
	}
	if n.mem.crashRev != "" {
		out = append(out, w.staleMoves(all)...)
		out = append(out, w.lateMoves(all)...)
	}
	if all {
		for _, mv := range w.rollMoves(h, true) {
			switch mv.kind {
			case "resize", "partition", "pause", "resume":
				out = append(out, mv)
			}
		}
	}
	if w.moreMoves != nil {
		out = append(out, w.moreMoves(n, h, all)...)
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].String() < out[j].String() })
	return out
}

// staleMoves lists the passes on a copy behind the live rows: after a
// number of fresh passes, and at the promote and the open of a repair.
func (w *crashLoopWorld) staleMoves(all bool) []repairMove {
	delays := []int{0, 1, 2}
	if all {
		delays = []int{0, 1, 2, 3, 4}
	}
	var out []repairMove
	for _, after := range delays {
		out = append(out, repairMove{kind: "stale", after: after})
	}
	return append(out, repairMove{kind: "stale-at", arg: "promote"}, repairMove{kind: "stale-at", arg: "open"})
}

// lateMoves lists the gang members whose worker finds no node for a
// while, for shapes with more than one pod per Instance.
func (w *crashLoopWorld) lateMoves(all bool) []repairMove {
	if w.cfg.repair.shape.pods <= 1 || !(w.cfg.lateWorker || all) {
		return nil
	}
	late := w.cfg.repair.shape.instances
	if !all && late > 2 {
		late = 2
	}
	var out []repairMove
	for idx := int32(0); idx < late; idx++ {
		out = append(out, repairMove{kind: "late", idx: idx})
	}
	return out
}

// apply plays one move on a copy of the node and settles the engine.
func (w *crashLoopWorld) apply(n *crashNode, mv repairMove) *crashNode {
	w.t.Helper()
	h := w.prepare(w.restore(n.snap))
	child := &crashNode{repairNode: &repairNode{mem: n.repairNode.mem.clone(), path: append(append([]repairMove(nil), n.path...), mv)}, mem: n.mem.clone()}
	child.repairNode.mem.eventsAt = len(h.events)
	if child.mem.eventsAt > len(h.events) {
		child.mem.eventsAt = len(h.events)
	}
	if mv.kind != "stale" {
		for i := 0; i < mv.after; i++ {
			w.fresh(child, h)
		}
	}
	w.play(child, h, mv)
	child.repairNode.mem.roll.noteMove(mv)
	w.settle(child, h)
	w.finish(child, h)
	return child
}

// play lands one move on the harness.
func (w *crashLoopWorld) play(n *crashNode, h *recoveryHarness, mv repairMove) {
	w.t.Helper()
	switch mv.kind {
	case "stale":
		rows, blocks := w.copyRows(h)
		for i := 0; i < mv.after; i++ {
			rows, blocks = w.copyRows(h)
			w.fresh(n, h)
		}
		w.stalePass(n, h, rows, blocks)
	case "stale-at":
		w.staleAt(n, h, mv.arg)
	case "late":
		if h.unplaceable == nil {
			h.unplaceable = map[string]bool{}
		}
		h.unplaceable[query.PodName(recoveryOwner, h.component, mv.idx, workloadtypes.RunnerWorker, 0)] = true
	case "push":
		w.repairWorld.play(n.repairNode, h, mv)
		for _, tag := range crashTags {
			if mv.arg == tag {
				n.mem.crashRev = h.target.Name
			}
		}
	default:
		if w.playMore != nil && w.playMore(n, h, mv) {
			return
		}
		w.repairWorld.play(n.repairNode, h, mv)
	}
}

// start is the idle Component on its first revision, with this model's
// memory primed on it.
func (w *crashLoopWorld) start() *crashNode {
	n := &crashNode{repairNode: w.repairWorld.start(), mem: newCrashMemory()}
	h := w.prepare(w.restore(n.snap))
	for _, s := range h.irStatuses() {
		n.mem.setNumbers[s.Index], n.mem.targets[s.Index] = s.Incarnation, s.TargetRevision
	}
	n.mem.eventsAt = len(h.events)
	n.key = w.stableKey(h) + " timers=" + strings.Join(w.timerKinds(h), ",")
	return n
}

// explore walks the configuration breadth-first to the bounds.
func (w *crashLoopWorld) explore(maxStates, maxDepth, passBudget int) repairReport {
	rep := newRepairReport()
	root := w.start()
	spent := w.passes
	rep.take(root.repairNode)
	visited := map[string]bool{root.key: true}
	queue := []*crashNode{root}
	for len(queue) > 0 && rep.states < maxStates && w.passes-spent < passBudget {
		n := queue[0]
		queue = queue[1:]
		rep.states++
		if len(n.path) > rep.depth {
			rep.depth = len(n.path)
		}
		if len(n.path) >= maxDepth {
			continue
		}
		h := w.prepare(w.restore(n.snap))
		for _, mv := range w.moves(n, h, false) {
			child := w.apply(n, mv)
			rep.take(child.repairNode)
			if visited[child.key] {
				continue
			}
			visited[child.key] = true
			queue = append(queue, child)
		}
		n.snap = nil
	}
	return rep
}

// randomRuns plays whole runs from the start with a fixed seed, drawing
// from every move, to reach the depths the walk does not.
func (w *crashLoopWorld) randomRuns(rep *repairReport, seed int64, runs, maxDepth, passBudget int) {
	rng := rand.New(rand.NewSource(seed))
	spent := w.passes
	for r := 0; r < runs && w.passes-spent < passBudget; r++ {
		n := w.start()
		rep.runs++
		for depth := 0; depth < maxDepth && w.passes-spent < passBudget; depth++ {
			h := w.prepare(w.restore(n.snap))
			moves := w.moves(n, h, true)
			if len(moves) == 0 {
				break
			}
			n = w.apply(n, moves[rng.Intn(len(moves))])
			rep.take(n.repairNode)
			if len(n.path) > rep.depth {
				rep.depth = len(n.path)
			}
		}
	}
}

// The classes that fail the test: this file's, and the repair world's.
var crashLoopFailingClasses = map[string]bool{
	classMovedWithoutEvent: true, classSecondSetInAttempt: true, classSetOutsideAttempt: true, classMoreSetsThanSpec: true, classDeathNotCounted: true, classOverBudget: true, classEarlyAttempt: true,
	"no-way-out": true, "rebuild-never-comes": true, "rebuild-without-record": true, "rebuilt-after-held": true, "gang-member-alone": true,
	"churn": true, "error": true, "failed-never-starts-again": true, "repair-never-starts": true, "wait-never-ends": true, "attempt-never-ends": true, "charged-twice": true,
}

// crashHuntBounds limits the search depth, visited states, seeded runs and engine passes per configuration.
type crashHuntBounds struct {
	maxStates, maxDepth, runs, runDepth, passBudget int
}

// The full search explores more states and runs per configuration.
func crashHuntBoundsFor(full bool) crashHuntBounds {
	if full {
		return crashHuntBounds{maxStates: 120, maxDepth: 6, runs: 6, runDepth: 28, passBudget: 16000}
	}
	return crashHuntBounds{maxStates: 40, maxDepth: 4, runs: 3, runDepth: 16, passBudget: 2400}
}

// keptConfigs selects configurations whose names contain the requested text.
func keptConfigs(configs []crashLoopConfig, only string) []crashLoopConfig {
	var out []crashLoopConfig
	for _, c := range configs {
		if only == "" || strings.Contains(c.String(), only) {
			out = append(out, c)
		}
	}
	return out
}

// runCrashLoopHunt reports an example of each finding and fails if a configuration breaks a model check.
func runCrashLoopHunt(t *testing.T, configs []crashLoopConfig, bounds crashHuntBounds, newWorld func(*testing.T, crashLoopConfig) *crashLoopWorld) {
	t.Helper()
	type explored struct {
		rep    repairReport
		passes int
	}
	results := make([]explored, len(configs))
	started := time.Now()
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(fmt.Sprintf("%03d", i+1), func(t *testing.T) {
				t.Parallel()
				rep, passes := huntCrashLoopConfig(newWorld(t, cfg), int64(i+1), bounds)
				results[i] = explored{rep: rep, passes: passes}
			})
		}
	})
	totals := map[string]int{}
	type example struct {
		cfg     crashLoopConfig
		finding repairFinding
	}
	examples := map[string][]example{}
	var states, passes, allRuns int
	for i, cfg := range configs {
		rep := results[i].rep
		states += rep.states
		passes += results[i].passes
		allRuns += rep.runs
		for class, n := range rep.counts {
			totals[class] += n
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
	t.Logf("%d configurations, %d states, %d seeded runs, %d engine passes, %s", len(configs), states, allRuns, passes, time.Since(started).Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states across %d configurations", class, totals[class], len(examples[class]))
		if strings.HasPrefix(class, "named-wait") || strings.HasPrefix(class, "known-") {
			continue
		}
		for _, ex := range examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state:\n      %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.picture)
		}
		if crashLoopFailingClasses[class] {
			t.Errorf("%s: %d states (first: %s: %s)", class, totals[class], examples[class][0].cfg, examples[class][0].finding.message)
		}
	}
}

// huntCrashLoopConfig explores one configuration's world from its root,
// then drives its seeded random runs, and logs the classes it met.
func huntCrashLoopConfig(w *crashLoopWorld, seed int64, bounds crashHuntBounds) (repairReport, int) {
	rep := w.explore(bounds.maxStates, bounds.maxDepth, bounds.passBudget*2/3)
	w.randomRuns(&rep, seed, bounds.runs, bounds.runDepth, bounds.passBudget/3)
	w.t.Logf("[%s]: %d states, depth %d, %d runs, %d passes: %s", w.cfg, rep.states, rep.depth, rep.runs, w.passes, classCounts(rep.counts))
	return rep, w.passes
}

// classCounts renders a class count map as "class=n" pairs in class order.
func classCounts(counts map[string]int) string {
	parts := make([]string, 0, len(counts))
	for class, c := range counts {
		parts = append(parts, fmt.Sprintf("%s=%d", class, c))
	}
	sort.Strings(parts)
	return strings.Join(parts, " ")
}

// noFailingClass fails on every failing class the node found, naming
// the moment what.
func noFailingClass(t *testing.T, n *crashNode, what string) {
	t.Helper()
	for _, f := range n.found {
		if crashLoopFailingClasses[f.class] {
			t.Errorf("%s the model found %s: %s", what, f.class, f.message)
		}
	}
}

// The first early attempt or Held record ends the run. The clock advances to the next timer when the workload stays still.
func (w *crashLoopWorld) runUntilEarlyAttemptOrHeld(n *crashNode, h *recoveryHarness) (left time.Duration, early, held bool) {
	w.t.Helper()
	prev := ""
	for i := 0; i < 12*w.settlePasses; i++ {
		w.fresh(n, h)
		block := h.findBlock(n.mem.crashRev)
		if attemptStartedEarly(block, h.clk.Now()) {
			return block.NextRetryAt.Sub(h.clk.Now()).Round(time.Second), true, false
		}
		if block != nil && block.State == workloadtypes.RetryBlockHeld {
			return 0, false, true
		}
		key := w.stableKey(h)
		if key == prev {
			if timers := w.timers(h); len(timers) > 0 {
				stepPast(h, timers[0].at)
			}
		}
		prev = key
	}
	return 0, false, false
}

// Resuming gang replacements after a manager restart.

// passCut is the manager dying inside one pass: left is how many writes
// the pass may still make, hit records that a call was refused, writes
// counts the writes the pass asked for, landed or refused.
type passCut struct {
	left   int
	hit    bool
	writes int
}

// cutClient is the apiserver as a dying manager sees it: every call goes
// through until the cut refuses one; from then on every call fails.
type cutClient struct {
	client.Client
	cut *passCut
}

// staggerWorkerPlacement is the default scheduler's timing on a world: a
// worker the kubelet has not seen yet is refused by the scheduler model
// for one tick, and a worker it refused once is placed on the next, so a
// gang's members come up one tick apart.
func staggerWorkerPlacement(w *scaleWorld) {
	for _, s := range w.sides {
		if s.h.workers == 0 {
			continue
		}
		if s.h.unplaceable == nil {
			s.h.unplaceable = map[string]bool{}
		}
		for _, pod := range w.pods(s) {
			if pod.Labels[query.LabelRunner] != "worker" || pod.DeletionTimestamp != nil {
				continue
			}
			_, _, refused := workloadtypes.PodUnschedulable(pod)
			switch {
			case pod.Status.Phase == "" && !s.h.unplaceable[pod.Name]:
				s.h.unplaceable[pod.Name] = true
			case refused && s.h.unplaceable[pod.Name]:
				delete(s.h.unplaceable, pod.Name)
			}
		}
	}
}

// Resuming a rollout after the condition that held it clears.

// removeRetryBlock removes the record of rev from a loop's records, as the
// status write behind the release annotation does.
func removeRetryBlock(h *recoveryHarness, rev string) {
	h.mutateRetryBlock(rev, func(*workloadtypes.RetryBlock) workloadtypes.RetryBlockDisposition {
		return workloadtypes.RetryBlockRemove
	})
}

// Accounting for updates already in progress after a manager restart.

// agedPodCache is an informer cache whose pods stopped at an earlier step:
// every list and get of a pod is answered from that step, everything else
// from the client it wraps.
type agedPodCache struct {
	client.Client
	pods []corev1.Pod
}

// Completing a move while other work is in progress.

const (
	moveHuntFullEnv = "OME_MOVE_HUNT"
	moveHuntOnlyEnv = "OME_MOVE_HUNT_ONLY"
	// moveSettleTicks is how many ticks a probe may take before it is
	// read as never settling.
	moveSettleTicks = 160
	// moveTickBudgetBounded and moveTickBudgetFull bound the ticks one
	// configuration spends; the probes left when a budget is spent are
	// counted as skipped, so a run on a slower machine reads the same
	// first probes.
	moveTickBudgetBounded = 3000
	moveTickBudgetFull    = 12000
	// moveWorkers is the most configurations explored at once in full
	// mode, to keep the suite's CPU use bounded.
	moveWorkers = 16
	// probeBoundedWorkers is the most configurations any probing model on
	// this world explores at once in bounded mode.
	probeBoundedWorkers = 8
	// moveDrainingTicks is how long the fourth move waits for the
	// request's record to reach its source drain before it loses the
	// node under the source.
	moveDrainingTicks = 30
	// moveFlapWindow is how many ticks a hold or a record text must
	// alternate over, with the rows unchanged, to read as a loop.
	moveFlapWindow = 4
	// moveOverdueTicks is how many ticks an attempt or a record may stand
	// past its deadline with nothing named before it is a finding.
	moveOverdueTicks = 3
	// moveStallClock is how long, on the model's clock, a side with
	// Instances still to roll may stand with its rows and pods unchanged
	// beside a move waiting on its source teardown before the wait is read
	// as the roll's: longer than a batch's drain quiet under the chart's
	// values, shorter than the settling window.
	moveStallClock = 4 * time.Minute
	// moveUnnamedTicks is how many ticks a record may stand open with no
	// text, on a side that is not paused, before the wait is read as
	// unnamed.
	moveUnnamedTicks = 6
	// moveFreshIdentityBase numbers the Instances created again under an
	// index an earlier Instance of the probe had.
	moveFreshIdentityBase int32 = 1 << 20
)

// moveVerb is what moves the Instance.
type moveVerb uint8

const (
	verbRequest               moveVerb = iota // the operator asks the Instance off its node
	verbNodeLost                              // the node under the Instance stops reporting for good
	verbPodsLost                              // the Instance's pods are deleted; the repair rebuilds it
	verbRequestSourceNodeLost                 // a move request whose source's node stops reporting once the replacement serves
)

// moveMoment is what is under way when the move lands.
type moveMoment uint8

const (
	whenIdle        moveMoment = iota // no roll
	whenSettling                      // a roll with its first attempts open, nothing promoted
	whenRotating                      // a roll with Instances promoted, open and still to move
	whenDraining                      // a roll's attempt deleting its old pods
	whenLast                          // a roll's last Instances moving
	whenCanaryStep                    // the pair resting at a canary step
	whenHeld                          // the roll held on a spent retry schedule
	whenPaused                        // the roll paused while rotating
	whenScalingUp                     // a scale-up landed while rotating, its Instances still coming up
	whenScalingDown                   // a scale-down landed while rotating, its Instances still leaving
)

var moveMomentNames = [...]string{"idle", "settling", "rotating", "draining", "last", "canary-step", "held", "paused", "scaling-up", "scaling-down"}

func (m moveMoment) String() string { return moveMomentNames[m] }

// moveTarget picks the Instance the move lands on.
type moveTarget uint8

const (
	targetBehind moveTarget = iota // the lowest Instance still on the old version with no attempt open
	targetDone                     // the highest Instance already on the new version
	targetHeld                     // the lowest Instance the partition holds on the old version
	targetOpen                     // the lowest Instance with an attempt open
)

// moveProbe is one move at one moment on one Instance.
type moveProbe struct {
	moment moveMoment
	verb   moveVerb
	side   int
	target moveTarget
}

// moveConfig is one configuration the model explores: the scaling
// model's shape and settings, and whether the force-delete policy is
// left out, as the chart's default leaves it.
type moveConfig struct {
	scaleConfig
	forceDeleteOff bool
}

func (c moveConfig) String() string {
	s := c.scaleConfig.String()
	if c.forceDeleteOff {
		s += "+no-force-delete"
	}
	return s
}

// moveBuild is one routable pod seen for an Instance: a build of it,
// attributed to the Instance the pod's index stood for when it was seen.
type moveBuild struct {
	uid      ktypes.UID
	identity int32
	index    int32
	revision string
	node     string
	tick     int
	seq      int
}

// moveRecordTrail is what the model remembers of one move record across
// ticks: the distinct phases in order, the last texts, and how long it
// has stood past its deadline.
type moveRecordTrail struct {
	side     *scaleSide
	phases   []workloadtypes.MigrationPhase
	messages []string
	overdue  int
	// unnamed counts the ticks the record has stood open with no text;
	// unnamedMost is the longest such run.
	unnamed, unnamedMost int
	// pairSeq is the build number the side had reached when the record
	// left Accepted, completedSeq the one it had reached when the record
	// closed; the move's own replacement is the first build between them.
	pairSeq, completedSeq int
	// completedAt is the tick the record first read terminal, -1 before.
	completedAt int
	// leftNamed says the record has been read waiting for the roll with
	// its Instance already off the node it names.
	leftNamed bool
}

// moveHoldTrail is a side's hold gates over the last ticks beside the
// rows they were read against.
type moveHoldTrail struct {
	gates []string
	rows  []string
}

// moveRequestFacts is what the model read when a move request was filed,
// for the readings at the end of the probe.
type moveRequestFacts struct {
	side      *scaleSide
	uuid      string
	source    int32
	identity  int32
	fromNode  string
	sourceRev string
	// rollCouldTake says the roll could take the source when the request
	// was filed; rollCouldTakeAtStart says the same at the pass the move
	// allocated its replacement in, after any wait under a pause. The
	// decided revision of the replacement follows the start.
	rollCouldTake        bool
	rollCouldTakeAtStart bool
	// sourceRevAtStart is the revision the source ran at the pass that
	// started the move: the roll may have taken the source while the
	// move waited for it to stand steady.
	sourceRevAtStart string
	started          bool
	takeBefore       bool
	srcBefore        string
	surgeInFlight    bool
	// holdAtRequest says the side held when the request was filed.
	holdAtRequest bool
	// seqAt is the side's build number when the request was filed; tick
	// is the tick it was filed at.
	seqAt int
	tick  int
	// paused and held say why the roll could not take the source: the
	// side was paused, or the partition held the source. heldBefore is
	// the set the partition held when the request was filed.
	paused     bool
	held       bool
	heldBefore map[int32]bool
	// pushedAfter says the probe pushed a new revision after the request,
	// so the roll that takes the replacement came later by design.
	pushedAfter bool
	// eventsAt is how many events the side had when the request was filed.
	eventsAt int
}

// moveWorld is the scaling model's world with the move verbs, the
// readings a move needs and the bookkeeping behind them.
type moveWorld struct {
	*scaleWorld
	mcfg moveConfig
	// probe is the probe under play; probeTick is the tick its verb landed.
	probe     moveProbe
	probeTick int
	// requests counts the move requests filed, to name each record.
	requests int
	// request is the last request this probe filed, nil for the other
	// verbs; filed is every request of the probe, in the order filed.
	request *moveRequestFacts
	filed   []*moveRequestFacts
	// lostNodes names the nodes this probe stopped, per side.
	lostNodes map[*scaleSide]map[string]bool
	// moved are the Instances a verb took the pods of, per side and by
	// identity, with whether a roll could take each at that moment and
	// the build sequence and tick it happened at; touched are the
	// Instances with any pod on a node this probe stopped. backoffAtMove
	// says the target's retry record was in Backoff when the verb landed.
	moved         map[*scaleSide]map[int32]bool
	touched       map[*scaleSide]map[int32]bool
	rollTakes     map[*scaleSide]map[int32]bool
	movedAt       map[*scaleSide]map[int32]int
	movedTick     map[*scaleSide]map[int32]int
	backoffAtMove bool
	// builds keeps, per side, every routable pod seen, with the Instance
	// it was built for and the revision it renders, numbered in the order
	// seen; buildMark is the number the probe's first verb landed at.
	builds    map[*scaleSide][]moveBuild
	seq       map[*scaleSide]int
	buildMark map[*scaleSide]int
	// identity maps an index to the Instance it stands for: itself, the
	// Instance a gang surge or a move replaces under it, or a fresh
	// Instance when a freed index is created again; fresh numbers those.
	// seqAtTick is the build number at the start of this tick's readings;
	// prevRows and everRows are the indices with a row at the last tick
	// and at any tick of the probe.
	identity  map[*scaleSide]map[int32]int32
	fresh     map[*scaleSide]int32
	seqAtTick map[*scaleSide]int
	prevRows  map[*scaleSide]map[int32]bool
	everRows  map[*scaleSide]map[int32]bool
	// records is every move record's trail, by request id.
	records map[string]*moveRecordTrail
	// holds is every side's hold trail.
	holds map[*scaleSide]*moveHoldTrail
	// overdue counts, per side and Instance, the ticks an attempt has
	// stood past its deadline with nothing named while the side stood
	// still; deadlineKey is the side's rows and pods as last read.
	overdue     map[*scaleSide]map[int32]int
	deadlineKey map[*scaleSide]string
	// stall counts, per side, the ticks the side stood unchanged with
	// Instances still to roll, no hold and a move waiting on its source
	// teardown.
	stall    map[*scaleSide]int
	stallKey map[*scaleSide]string
	// stallSince is the clock time a side's rows and pods last changed
	// while a move of it waited on its source teardown.
	stallSince map[*scaleSide]time.Time
	// landed counts the verbs landed in this probe; the first one marks
	// every Instance's builds.
	landed int
	// unnamedClass, when set, names an unnamed wait by a scene a model
	// built on this world knows; empty leaves the reading to this file.
	unnamedClass func(s *scaleSide, rec workloadtypes.MigrationRecord) string
	// overdueClass, when set, names a record past its deadline by a scene
	// a model built on this world knows; empty leaves the reading to this
	// file.
	overdueClass func(s *scaleSide, rec workloadtypes.MigrationRecord) string
	// failedClass, when set, names a record closed Failed by a scene a
	// model built on this world knows; empty leaves the reading to this
	// file.
	failedClass func(s *scaleSide, rec workloadtypes.MigrationRecord) string
	// probes, skipped and mticks count the configuration's work.
	probes, skipped, mticks int
}

// moveChartKnobs are the chart's lifecycle values, read through the
// operator's config loaders the way the controller loads them.
func moveChartKnobs(forceDelete bool) repairKnobs {
	return repairKnobs{deadlines: "chart", tries: 3, forceDelete: forceDelete}
}

func newMoveWorld(t *testing.T, cfg moveConfig) *moveWorld {
	t.Helper()
	w := &moveWorld{scaleWorld: newScaleWorld(t, cfg.scaleConfig), mcfg: cfg}
	settings := resolveRepairSettings(t, moveChartKnobs(!cfg.forceDeleteOff).lifecycleConfig())
	for _, s := range w.sides {
		h := s.h
		h.routed = true
		h.lifecycle.InstanceReadyTimeout = &metav1.Duration{Duration: settings.readyTimeout}
		h.retryPolicy = settings.retry
		h.forceDelete = settings.forceDelete
		h.repairBatchSize = settings.repairBatch
		h.requeue = settings.requeue
		h.migrationAudit = settings.audit
		h.unschedulableGrace = settings.unschedulableGrace
		if w.podsPerInstance(s) > 1 {
			// Gangs run the reference restart policy: a member
			// lost rebuilds the gang.
			policy := workloadtypes.RestartPolicyRecreateInstance
			h.lifecycle.RestartPolicy = &policy
		}
		w.render(s)
		// One pod per node, as the reference shapes place engines, with
		// room for every replacement: a lost node takes one pod with it.
		var nodes []string
		for i := len(h.nodeNames); i < 2*int(h.replicas*w.podsPerInstance(s))+2; i++ {
			nodes = append(nodes, fmt.Sprintf("%s-node-%d", s.comp, i))
		}
		h.addNodes(nodes...)
	}
	w.resetTrails()
	return w
}

// resetTrails forgets what the model remembered of the previous probe.
func (w *moveWorld) resetTrails() {
	w.request = nil
	w.filed = nil
	w.lostNodes = map[*scaleSide]map[string]bool{}
	w.moved = map[*scaleSide]map[int32]bool{}
	w.touched = map[*scaleSide]map[int32]bool{}
	w.rollTakes = map[*scaleSide]map[int32]bool{}
	w.movedAt = map[*scaleSide]map[int32]int{}
	w.movedTick = map[*scaleSide]map[int32]int{}
	w.backoffAtMove = false
	w.builds = map[*scaleSide][]moveBuild{}
	w.seq = map[*scaleSide]int{}
	w.buildMark = map[*scaleSide]int{}
	w.identity = map[*scaleSide]map[int32]int32{}
	w.fresh = map[*scaleSide]int32{}
	w.seqAtTick = map[*scaleSide]int{}
	w.prevRows = map[*scaleSide]map[int32]bool{}
	w.everRows = map[*scaleSide]map[int32]bool{}
	w.records = map[string]*moveRecordTrail{}
	w.holds = map[*scaleSide]*moveHoldTrail{}
	w.overdue = map[*scaleSide]map[int32]int{}
	w.deadlineKey = map[*scaleSide]string{}
	w.stall = map[*scaleSide]int{}
	w.stallKey = map[*scaleSide]string{}
	w.stallSince = map[*scaleSide]time.Time{}
	w.landed = 0
	for _, s := range w.sides {
		w.lostNodes[s] = map[string]bool{}
		w.moved[s] = map[int32]bool{}
		w.touched[s] = map[int32]bool{}
		w.rollTakes[s] = map[int32]bool{}
		w.movedAt[s] = map[int32]int{}
		w.movedTick[s] = map[int32]int{}
		w.identity[s] = map[int32]int32{}
		w.everRows[s] = map[int32]bool{}
		w.holds[s] = &moveHoldTrail{}
		w.overdue[s] = map[int32]int{}
	}
}

// startProbe puts the world at a snapshot with the readings cleared and
// an event recorder on every side, since the restore drops it.
func (w *moveWorld) startProbe(snap *scaleSnapshot) {
	w.restore(snap)
	for _, s := range w.sides {
		s.h.recorder = record.NewFakeRecorder(8192)
	}
	w.resetTrails()
	w.observe()
}

// tick runs the scaling model's tick and the move readings after it. The
// key it returns carries the move records beside the rows, since a
// record's phase or text changes the state as much as a row does.
func (w *moveWorld) tick() string {
	w.readMoveStarts(false)
	key := w.scaleWorld.tick()
	w.mticks++
	w.readMoveStarts(true)
	w.observe()
	return key + w.recordsKey()
}

// readMoveStarts reads, before a pass, whether the roll could take each
// open move's source, and keeps that reading for a move the pass started:
// the pass that allocates the replacement is the one that picks its
// revision.
func (w *moveWorld) readMoveStarts(afterPass bool) {
	for _, req := range w.filed {
		if req.started {
			continue
		}
		rec := req.side.h.migration(req.uuid)
		if rec == nil || rec.Phase.Terminal() {
			continue
		}
		if !afterPass {
			req.takeBefore = w.rollCouldTake(req.side, req.source)
			if row := req.side.h.instance(req.source); row != nil {
				req.srcBefore = w.short(req.side, row.RunningRevision)
			}
			continue
		}
		if rec.SurgeInstance != nil {
			req.started, req.rollCouldTakeAtStart, req.sourceRevAtStart = true, req.takeBefore, req.srcBefore
		}
	}
}

// couldTakeAtStart is the reading of the roll against the move's source
// at the pass that started the move; a move the model never saw start
// keeps the reading from its filing.
func (req *moveRequestFacts) couldTakeAtStart() bool {
	if req.started {
		return req.rollCouldTakeAtStart
	}
	return req.rollCouldTake
}

// sourceRevisionAtStart is the revision the source ran at the pass that
// started the move, or at the filing for a move the model never saw start.
func (req *moveRequestFacts) sourceRevisionAtStart() string {
	if req.started && req.sourceRevAtStart != "" {
		return req.sourceRevAtStart
	}
	return req.sourceRev
}

// picture is the scaling model's picture with every open move record's
// phase and text after it.
func (w *moveWorld) picture() string {
	var b strings.Builder
	b.WriteString(w.scaleWorld.picture())
	for _, s := range w.sides {
		for _, rec := range s.h.migrations {
			if rec.Phase.Terminal() {
				continue
			}
			fmt.Fprintf(&b, "; move %s %s %q", rec.RequestUUID, rec.Phase, rec.Message)
		}
	}
	return b.String()
}

// recordsKey is every side's move records, by phase and text.
func (w *moveWorld) recordsKey() string {
	var b strings.Builder
	for _, s := range w.sides {
		for _, rec := range s.h.migrations {
			fmt.Fprintf(&b, "%s:%s:%s;", rec.RequestUUID, rec.Phase, rec.Message)
		}
		b.WriteString("|")
	}
	return b.String()
}

// moveSettling is the scaling model's settling with the move records in
// the state. A record still open with no text keeps the world unsettled:
// the next pass or the record's own deadline moves it.
type moveSettling struct{ inner *scaleSettling }

func (w *moveWorld) startSettling() *moveSettling {
	inner := w.scaleWorld.startSettling()
	inner.prev += w.recordsKey()
	return &moveSettling{inner: inner}
}

func (t *moveSettling) observe(w *moveWorld, key string) bool {
	return t.inner.observe(w.scaleWorld, key) && !w.openMoveUnnamed()
}

// openMoveUnnamed reports a move record open with no text on a side that
// is not paused; under a pause the pause is what the record waits on.
func (w *moveWorld) openMoveUnnamed() bool {
	for _, s := range w.sides {
		if s.paused {
			continue
		}
		for _, rec := range s.h.migrations {
			if !rec.Phase.Terminal() && rec.Message == "" {
				return true
			}
		}
	}
	return false
}

// playOut ticks until the world has settled or the bound is reached; it
// reports whether the world settled.
func (w *moveWorld) playOut() bool {
	settling := w.startSettling()
	for i := 0; i < moveSettleTicks; i++ {
		if settling.observe(w, w.tick()) {
			return true
		}
	}
	return false
}

// revisionNameFor is the revision a pod of side s renders, by the name
// the world knows it under.
func (w *moveWorld) revisionNameFor(s *scaleSide, pod *corev1.Pod) string {
	hash := pod.Labels[query.LabelRevisionHash]
	if hash == "" {
		return ""
	}
	return recoveryOwner + "-" + string(s.comp) + "-" + hash
}

// observe runs the readings that compare two ticks: the builds, the move
// records, the holds and the deadlines.
func (w *moveWorld) observe() {
	for _, s := range w.sides {
		w.seqAtTick[s] = w.seq[s]
		w.observeBuilds(s)
		w.observeRecords(s)
		w.observeHold(s)
		w.observeDeadlines(s)
		w.observeStall(s)
	}
}

// observeBuilds counts a new routable pod as one build of the Instance
// its index stands for, with the revision it renders. A surge or a move
// writes its replacement's index on the row it replaces; from then on
// the replacement's index stands for that Instance, and an index freed
// and used again stands for whatever it is next written for.
func (w *moveWorld) observeBuilds(s *scaleSide) {
	rows := w.rows(s)
	byIndex := map[int32]*workloadtypes.InstanceStatus{}
	for i := range rows {
		byIndex[rows[i].Index] = &rows[i]
	}
	for i := range rows {
		r := &rows[i]
		op := r.Operation
		if op == nil || op.SurgeIndex == nil || *op.SurgeIndex == r.Index {
			continue
		}
		source := (op.Type == workloadtypes.InstanceOperationUpdate && op.Step != workloadtypes.UpdateStepGangSurgeTarget && op.Step != workloadtypes.UpdateStepGangSurgeTargetCleanup) ||
			(op.Type == workloadtypes.InstanceOperationMigrate && r.Phase == workloadtypes.InstancePhaseMigrating)
		target := byIndex[*op.SurgeIndex]
		// The pair stands when the replacement's row points back, or
		// when it is a gang surge's target row, which never points back
		// and exists only as the target of the one source that names it.
		// A surge index named on the source alone, with no such row, is
		// a reservation the plan may still move.
		if source && target != nil && isSurgePartnerOf(target, r.Index) {
			w.identity[s][*op.SurgeIndex] = w.identityOf(s, r.Index)
		}
	}
	w.observeRows(s)
	seen := map[ktypes.UID]int{}
	for i := range w.builds[s] {
		seen[w.builds[s][i].uid] = i
	}
	for _, pod := range w.pods(s) {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || !query.RoutedRunner(pod) {
			continue
		}
		if i, ok := seen[pod.UID]; ok {
			if w.builds[s][i].node == "" {
				w.builds[s][i].node = pod.Spec.NodeName
			}
			continue
		}
		w.seq[s]++
		w.builds[s] = append(w.builds[s], moveBuild{uid: pod.UID, identity: w.identityOf(s, idx), index: idx, revision: w.short(s, w.revisionNameFor(s, pod)), node: pod.Spec.NodeName, tick: w.mticks, seq: w.seq[s]})
	}
}

// isSurgePartnerOf reports a row written as the replacement of Instance
// idx: its operation points back at idx, or it is a gang surge's target
// row.
func isSurgePartnerOf(r *workloadtypes.InstanceStatus, idx int32) bool {
	op := r.Operation
	if op == nil {
		return false
	}
	if op.SurgeIndex != nil && *op.SurgeIndex == idx {
		return true
	}
	return op.Type == workloadtypes.InstanceOperationUpdate && op.Step == workloadtypes.UpdateStepGangSurgeTarget
}

// identityOf is the Instance an index stands for.
func (w *moveWorld) identityOf(s *scaleSide, idx int32) int32 {
	if id, ok := w.identity[s][idx]; ok {
		return id
	}
	return idx
}

// observeRows reads which indices have a row this tick: an index that
// had a row earlier in the probe, lost it, and has one again without a
// surge or a move writing it is a fresh Instance under an old number.
func (w *moveWorld) observeRows(s *scaleSide) {
	now := map[int32]bool{}
	for _, r := range w.rows(s) {
		now[r.Index] = true
	}
	if w.prevRows[s] != nil {
		for idx := range now {
			if w.prevRows[s][idx] || !w.everRows[s][idx] || w.mappedThisTick(s, idx) {
				continue
			}
			w.fresh[s]++
			w.identity[s][idx] = moveFreshIdentityBase + w.fresh[s]
		}
	}
	for idx := range now {
		w.everRows[s][idx] = true
	}
	w.prevRows[s] = now
}

// mappedThisTick reports an index whose row points at another row as
// the Instance it replaces, or stands as a gang surge's target: a surge
// or a move pair standing this tick.
func (w *moveWorld) mappedThisTick(s *scaleSide, idx int32) bool {
	rows := w.rows(s)
	for i := range rows {
		r := &rows[i]
		if r.Index != idx || r.Operation == nil {
			continue
		}
		if (r.Operation.SurgeIndex != nil && *r.Operation.SurgeIndex != idx) || (r.Operation.Type == workloadtypes.InstanceOperationUpdate && r.Operation.Step == workloadtypes.UpdateStepGangSurgeTarget) {
			return true
		}
	}
	return false
}

// indexOf is the index that stands for an Instance now, or the Instance's
// own number when no row does.
func (w *moveWorld) indexOf(s *scaleSide, id int32) int32 {
	for _, r := range w.rows(s) {
		if w.identityOf(s, r.Index) == id {
			return r.Index
		}
	}
	if id >= moveFreshIdentityBase {
		for idx, mapped := range w.identity[s] {
			if mapped == id {
				return idx
			}
		}
	}
	return id
}

// buildsBetween lists an Instance's builds numbered after from and, when
// until is set, up to it, in the order built.
func (w *moveWorld) buildsBetween(s *scaleSide, identity int32, from, until int) []moveBuild {
	var out []moveBuild
	for _, b := range w.builds[s] {
		if b.identity == identity && b.seq > from && (until == 0 || b.seq <= until) {
			out = append(out, b)
		}
	}
	return out
}

// buildsOf describes every build of an Instance this probe saw, as
// index:revision@build-number in the order built, for a reading's text.
func (w *moveWorld) buildsOf(s *scaleSide, id int32) string {
	var parts []string
	for _, b := range w.builds[s] {
		if b.identity == id {
			parts = append(parts, fmt.Sprintf("%d:%s@%d", b.index, b.revision, b.seq))
		}
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, " ")
}

// buildsSince lists an Instance's builds after the verb that moved it,
// or after the probe's first verb for an Instance no verb moved.
func (w *moveWorld) buildsSince(s *scaleSide, identity int32) []moveBuild {
	from := w.buildMark[s]
	if at, ok := w.movedAt[s][identity]; ok && at > from {
		from = at
	}
	return w.buildsBetween(s, identity, from, 0)
}

// markBuilds remembers the build number the probe's first verb lands
// at, so the builds after it are the probe's.
func (w *moveWorld) markBuilds() {
	for _, s := range w.sides {
		w.buildMark[s] = w.seq[s]
	}
}

// observeRecords reads every move record of a side: a phase that steps
// back, a text that alternates, and a record past its deadline.
func (w *moveWorld) observeRecords(s *scaleSide) {
	now := w.clk.Now()
	for _, rec := range s.h.migrations {
		trail := w.records[rec.RequestUUID]
		if trail == nil {
			trail = &moveRecordTrail{side: s, completedAt: -1}
			w.records[rec.RequestUUID] = trail
		}
		w.observePhase(trail, rec)
		if trail.pairSeq == 0 && rec.Phase != workloadtypes.MigrationPhaseAccepted {
			trail.pairSeq = w.seqAtTick[s]
		}
		w.observeText(trail, rec)
		if rec.Phase.Terminal() {
			if trail.completedAt < 0 {
				trail.completedAt = w.mticks
				trail.completedSeq = w.seq[s]
				w.readCompletion(s, rec)
			}
			continue
		}
		w.readUnnamedWait(s, rec, trail)
		w.readWaitAfterTheInstanceLeft(s, rec, trail)
		w.readOverdue(s, rec, trail, now)
	}
}

// observePhase appends a record's phase to its trail when it changes and
// reads a phase that steps back.
func (w *moveWorld) observePhase(trail *moveRecordTrail, rec workloadtypes.MigrationRecord) {
	n := len(trail.phases)
	if n > 0 && trail.phases[n-1] == rec.Phase {
		return
	}
	if n > 0 && !workloadtypes.MigrationPhaseAtOrPast(rec.Phase, trail.phases[n-1]) {
		w.note("move-record-steps-back", "the move %s stepped back from %s to %s: %s", rec.RequestUUID, trail.phases[n-1], rec.Phase, w.picture())
	}
	trail.phases = append(trail.phases, rec.Phase)
}

// observeText appends a record's text to its trail when it changes and
// reads a text that alternates.
func (w *moveWorld) observeText(trail *moveRecordTrail, rec workloadtypes.MigrationRecord) {
	if n := len(trail.messages); n > 0 && trail.messages[n-1] == rec.Message {
		return
	}
	trail.messages = append(trail.messages, rec.Message)
	if alternates(trail.messages) {
		w.note("move-text-opens-and-closes-on-alternate-passes", "the move %s rewrites its text on alternate passes: %q then %q: %s", rec.RequestUUID, trail.messages[len(trail.messages)-2], rec.Message, w.picture())
	}
}

// readOverdue counts the ticks an open record stands past its deadline on
// a side that is not paused, and names it once the count is reached.
func (w *moveWorld) readOverdue(s *scaleSide, rec workloadtypes.MigrationRecord, trail *moveRecordTrail, now time.Time) {
	if rec.Deadline.IsZero() || !now.After(rec.Deadline.Time) || s.paused {
		trail.overdue = 0
		return
	}
	trail.overdue++
	if trail.overdue != moveOverdueTicks {
		return
	}
	class := "move-past-its-deadline-still-open"
	switch {
	case w.overdueClass != nil && w.overdueClass(s, rec) != "":
		class = w.overdueClass(s, rec)
	case strings.Contains(rec.Message, "source teardown"):
		class = "move-past-its-deadline-waiting-on-its-source-teardown"
	}
	w.note(class, "the move %s stands %s past its deadline in phase %s with the text %q: %s", rec.RequestUUID, now.Sub(rec.Deadline.Time).Round(time.Second), rec.Phase, rec.Message, w.picture())
}

// readUnnamedWait counts the ticks a record stands open with no text on
// a side that is not paused, and names the wait once it has lasted, by
// the scene the request was filed in: behind the roll's surges, or under
// a pause with its source's node lost before the resume; any other
// unnamed wait is named plainly.
func (w *moveWorld) readUnnamedWait(s *scaleSide, rec workloadtypes.MigrationRecord, trail *moveRecordTrail) {
	if rec.Message != "" || s.paused {
		trail.unnamed = 0
		return
	}
	trail.unnamed++
	if trail.unnamed > trail.unnamedMost {
		trail.unnamedMost = trail.unnamed
	}
	if trail.unnamed != moveUnnamedTicks {
		return
	}
	class := "move-waits-unnamed"
	f := w.factsOf(rec.RequestUUID)
	switch {
	case w.unnamedClass != nil && w.unnamedClass(s, rec) != "":
		class = w.unnamedClass(s, rec)
	case f != nil && f.surgeInFlight:
		class = "move-waits-unnamed-behind-the-rolls-surges"
	case f != nil && f.paused && len(w.lostNodes[s]) > 0:
		class = "move-waits-unnamed-after-the-resume-with-its-source-node-lost"
	}
	w.note(class, "the move %s has stood in phase %s with no text for %d ticks: %s", rec.RequestUUID, rec.Phase, moveUnnamedTicks, w.picture())
}

// readWaitAfterTheInstanceLeft names, once per record, a move that waits
// for the roll's surge replacements while the Instance it names already
// runs off the node it was asked to leave: the node was lost and the
// Instance rebuilt elsewhere, so answering the request allocates nothing
// and the wait buys nothing.
func (w *moveWorld) readWaitAfterTheInstanceLeft(s *scaleSide, rec workloadtypes.MigrationRecord, trail *moveRecordTrail) {
	if trail.leftNamed || !moveWaitsForTheRoll(&rec) || rec.FromNode == "" || !w.lostNodes[s][rec.FromNode] {
		return
	}
	for _, pod := range s.h.podsOf(rec.SourceInstance) {
		if query.RoutedRunner(pod) && pod.Spec.NodeName != rec.FromNode {
			trail.leftNamed = true
			w.note("move-waits-for-the-roll-after-its-instance-left-the-node", "the move %s waits for the roll while %s Instance %d already runs on %s, off %s: %s", rec.RequestUUID, s.comp, rec.SourceInstance, pod.Spec.NodeName, rec.FromNode, w.picture())
			return
		}
	}
}

// waitedBehindTheSurges reports a record filed while the roll's surges
// held the budget, or one that stood open with no text long enough to be
// read as waiting unnamed.
func (w *moveWorld) waitedBehindTheSurges(uuid string) bool {
	if f := w.factsOf(uuid); f != nil && f.surgeInFlight {
		return true
	}
	trail := w.records[uuid]
	return trail != nil && trail.unnamedMost >= moveUnnamedTicks
}

// alternates reports a list whose last four entries read A, B, A, B.
func alternates(texts []string) bool {
	n := len(texts)
	return n >= moveFlapWindow && texts[n-1] == texts[n-3] && texts[n-2] == texts[n-4] && texts[n-1] != texts[n-2]
}

// A phase alone cannot explain why a replacement missed its deadline.
var moveReplacementExpiry = regexp.MustCompile("^deadline exceeded in phase SurgePending: (" +
	"surge pods never became ready|" +
	"(last status reported )?[0-9]+ of [0-9]+ replacement pods Available; (" +
	"waiting on pods? [^;]+ to be (Ready|Available)|waiting for all [0-9]+ replacement pods to be Available|" +
	"waiting for the replacement to enter rotation|check the replacement's Service endpoints|the current pod list contains [0-9]+))$")

// The move can fail for a scale-down when the plan omits the source and its pods span nodes.
func (h *recoveryHarness) scaleDownRefusedMove(rec workloadtypes.MigrationRecord) bool {
	if !strings.Contains(rec.Message, "beyond the Component's count") || rec.SurgeAllocated() || h.lastPlan == nil {
		return false
	}
	if h.lastPlan.InstanceAt(rec.SourceInstance) != nil || h.instance(rec.SourceInstance) == nil {
		return false
	}
	nodes := map[string]bool{}
	for _, pod := range h.podsOf(rec.SourceInstance) {
		if node := pod.Spec.NodeName; node != "" {
			nodes[node] = true
		}
	}
	return len(nodes) > 1
}

// readCompletion reads a move record the pass just closed: a Completed
// move's replacement serves off the node the move left, and a Failed
// move names a reason this model knows.
func (w *moveWorld) readCompletion(s *scaleSide, rec workloadtypes.MigrationRecord) {
	switch rec.Phase {
	case workloadtypes.MigrationPhaseCompleted:
		if rec.SurgeInstance == nil {
			w.note("move-answered-without-moving", "the move %s closed Completed with no replacement built: %s", rec.RequestUUID, rec.Message)
			return
		}
		k := *rec.SurgeInstance
		row := s.h.instance(k)
		if row == nil || row.Phase != workloadtypes.InstancePhaseReady {
			w.note("replacement-not-ready-at-completion", "the move %s closed Completed while its replacement %d reads %v: %s", rec.RequestUUID, k, row, w.picture())
		}
		for _, pod := range s.h.podsOf(k) {
			if pod.Spec.NodeName == rec.FromNode {
				w.note("replacement-on-the-node-the-move-left", "the move %s closed Completed with its replacement pod %s on %s, the node it was to leave: %s", rec.RequestUUID, pod.Name, rec.FromNode, w.picture())
			}
		}
	case workloadtypes.MigrationPhaseFailed:
		switch {
		case w.failedClass != nil && w.failedClass(s, rec) != "":
			w.note(w.failedClass(s, rec), "the move %s closed Failed: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case strings.Contains(rec.Message, "which is held after its attempts"):
			w.note("move-refused-source-revision-held", "the move %s was refused: %s", rec.RequestUUID, rec.Message)
		case strings.Contains(rec.Message, "has not started"):
			w.note("move-refused-revision-not-started", "the move %s was refused: %s", rec.RequestUUID, rec.Message)
		case strings.Contains(rec.Message, "surge never allocated"):
			class := "move-expired-before-it-started"
			if f := w.factsOf(rec.RequestUUID); f != nil && f.surgeInFlight {
				class = "move-requested-during-a-surge-expires-with-no-wait-named"
			} else if w.lostNodes[s][rec.FromNode] {
				class = "move-expired-while-its-source-was-down"
			}
			w.note(class, "the move %s expired: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case strings.Contains(rec.Message, "while following the Instance rebuilt as"):
			w.note("move-expires-while-following-a-gang-surge", "the move %s expired: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case strings.Contains(rec.Message, "source drain incomplete") && w.lostNodes[s][rec.FromNode]:
			w.note("move-expired-draining-a-source-on-a-lost-kubelet", "the move %s expired: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case moveReplacementExpiry.MatchString(rec.Message) && w.waitedBehindTheSurges(rec.RequestUUID):
			w.note("move-expired-after-waiting-behind-the-rolls-surges", "the move %s waited behind the roll's surges for most of its deadline, started late and expired: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case moveReplacementExpiry.MatchString(rec.Message):
			w.note("move-expired-waiting-for-its-replacement", "the move %s expired: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		case strings.Contains(rec.Message, "source instance has no live pods"):
			w.note("move-refused-source-without-pods", "the move %s was refused: %s", rec.RequestUUID, rec.Message)
		case strings.Contains(rec.Message, "source InstanceStatus missing"):
			w.note("move-refused-source-gone", "the move %s was refused: %s", rec.RequestUUID, rec.Message)
		case s.h.scaleDownRefusedMove(rec):
			w.note("move-refused-source-beyond-the-count", "the move %s was refused: %s", rec.RequestUUID, rec.Message)
		case (strings.Contains(rec.Message, "ImagePullBackOff") || strings.Contains(rec.Message, "pulling image")) && s.h.findBlock(s.h.target.Name) != nil:
			w.note("move-failed-on-a-target-no-pod-can-pull", "the move %s built its replacement on the roll's target, which no pod can pull while the target's retry record waits, and closed Failed: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		default:
			w.note("move-failed", "the move %s closed Failed: %s: %s", rec.RequestUUID, rec.Message, w.picture())
		}
	}
}

// observeHold reads a side's hold against the rows it was read with: a
// hold that opens and closes on alternate ticks while the rows stand
// still is a loop.
func (w *moveWorld) observeHold(s *scaleSide) {
	trail := w.holds[s]
	gate := "none"
	if s.h.hold != nil {
		gate = string(s.h.hold.Gate)
	}
	trail.gates = append(trail.gates, gate)
	trail.rows = append(trail.rows, w.rowsKey(s))
	if len(trail.gates) > moveFlapWindow {
		trail.gates, trail.rows = trail.gates[1:], trail.rows[1:]
	}
	if len(trail.gates) < moveFlapWindow || !alternates(trail.gates) {
		return
	}
	for _, rows := range trail.rows {
		if rows != trail.rows[0] {
			return
		}
	}
	w.note("hold-opens-and-closes-on-alternate-passes", "%s writes a %s hold on one pass and none on the next while its rows stand still: %s", s.comp, trail.gates[len(trail.gates)-1], w.picture())
}

// rowsKey is a side's rows alone, as the hold readings compare them.
func (w *moveWorld) rowsKey(s *scaleSide) string {
	var b strings.Builder
	for _, r := range w.rows(s) {
		fmt.Fprintf(&b, "%d:%s:%s>%s", r.Index, r.Phase, w.short(s, r.RunningRevision), w.short(s, r.TargetRevision))
		if r.Operation != nil {
			fmt.Fprintf(&b, ":%s/%s/%s", r.Operation.Type, r.Operation.Step, r.Operation.Waiting)
		}
		b.WriteString(";")
	}
	return b.String()
}

// podsKey is a side's pods as the stall reading compares them: name,
// phase, readiness, serving gate and deletion.
func (w *moveWorld) podsKey(s *scaleSide) string {
	var b strings.Builder
	for _, pod := range w.pods(s) {
		fmt.Fprintf(&b, "%s:%s:%t:%t:%t;", pod.Name, pod.Status.Phase, podConditionTrue(pod, corev1.PodReady), podreadiness.IsServing(pod), pod.DeletionTimestamp != nil)
	}
	return b.String()
}

// observeDeadlines reads every attempt of the roll or a scale-up past its
// deadline with nothing named, on a side that stands still: no wait
// token, no pause, no hold, and neither the rows nor the pods changing.
// A move's own rows carry the record's deadline, not their own, and a
// repair keeps its operation past the deadline by design; both are left
// to the record and the repair readings.
func (w *moveWorld) observeDeadlines(s *scaleSide) {
	now := w.clk.Now()
	if key := w.rowsKey(s) + w.podsKey(s); key != w.deadlineKey[s] || s.paused || s.h.hold != nil || w.waitsOnSourceTeardown(s) {
		w.deadlineKey[s] = key
		w.overdue[s] = map[int32]int{}
		return
	}
	for _, r := range w.rows(s) {
		op := r.Operation
		if op == nil || op.Deadline.IsZero() || !now.After(op.Deadline.Time) || op.Waiting != "" ||
			r.Phase == workloadtypes.InstancePhaseFailed || (op.Type != workloadtypes.InstanceOperationUpdate && op.Type != workloadtypes.InstanceOperationCreate) ||
			(w.mcfg.forceDeleteOff && w.podOnALostNode(s, w.identityOf(s, r.Index))) {
			delete(w.overdue[s], r.Index)
			continue
		}
		w.overdue[s][r.Index]++
		if w.overdue[s][r.Index] == moveOverdueTicks {
			w.note("attempt-past-its-deadline-with-nothing-named", "%s Instance %d's %s stands %s past its deadline with no wait named and no hold on the side, and nothing on the side moves: %s", s.comp, r.Index, op.Type, now.Sub(op.Deadline.Time).Round(time.Second), w.picture())
		}
	}
}

// waitsOnSourceTeardown reports a move record of side s open on a source
// pod the kubelet never removed: the wait is named on the record, and
// what the roll does beside it is the stall reading's to read.
func (w *moveWorld) waitsOnSourceTeardown(s *scaleSide) bool {
	for _, rec := range s.h.migrations {
		if !rec.Phase.Terminal() && strings.Contains(rec.Message, "source teardown") {
			return true
		}
	}
	return false
}

// observeStall reads a side with Instances still to roll or to create
// beyond the waiting move's own pair, whose rows and pods stand unchanged
// with no hold while one of its moves waits on its source teardown: the
// wait is the move's unless an attempt of the roll itself has a pod on a
// node that stopped reporting.
func (w *moveWorld) observeStall(s *scaleSide) {
	waiting := w.waitsOnSourceTeardown(s)
	key := w.rowsKey(s) + w.podsKey(s)
	now := w.clk.Now()
	ownDone := waiting && w.sideDoneAroundItsMove(s)
	sibling := w.siblingOnTheGroupGate(s)
	if !waiting || w.doneAroundTheMove(s) || (ownDone && sibling == nil) || s.h.hold != nil || s.paused || key != w.stallKey[s] {
		w.stall[s], w.stallKey[s], w.stallSince[s] = 0, key, now
		return
	}
	if w.stall[s] > 0 || now.Sub(w.stallSince[s]) < moveStallClock {
		return
	}
	w.stall[s] = 1
	if ownDone {
		w.note("group-gate-waits-on-a-move-held-by-its-source-teardown", "%s is done around a move waiting on its source teardown, and %s has waited %s on the group gate for the batch that move's pair is in: %s", s.comp, sibling.comp, now.Sub(w.stallSince[s]).Round(time.Second), w.picture())
		return
	}
	class := "roll-waits-behind-a-move-on-a-lost-kubelet"
	for _, r := range w.rows(s) {
		if r.Operation == nil || r.Operation.Type != workloadtypes.InstanceOperationUpdate {
			continue
		}
		for _, pod := range w.pods(s) {
			if idx, ok := query.InstanceIdxFromLabels(pod); ok && idx == r.Index && w.lostNodes[s][pod.Spec.NodeName] {
				class = "roll-waits-behind-its-own-attempt-on-a-lost-kubelet"
			}
		}
	}
	w.note(class, "%s stands still for %s with Instances left to roll, no hold written, while a move waits on a pod the kubelet never removed: %s", s.comp, now.Sub(w.stallSince[s]).Round(time.Second), w.picture())
}

// pick is the Instance a probe's target names on a side, or false when
// the side has none.
func (w *moveWorld) pick(s *scaleSide, target moveTarget) (int32, bool) {
	held := w.heldIndices(s)
	byIndex := w.livePodsByIndex(s)
	placed := func(idx int32) bool {
		for _, pod := range byIndex[idx] {
			if query.RoutedRunner(pod) && pod.Spec.NodeName != "" && pod.DeletionTimestamp == nil {
				return true
			}
		}
		return false
	}
	chosen, found := int32(0), false
	for _, r := range w.rows(s) {
		steady := r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil && placed(r.Index)
		switch target {
		case targetBehind:
			if steady && r.RunningRevision != s.h.target.Name && !held[r.Index] && !found {
				chosen, found = r.Index, true
			}
		case targetDone:
			if steady && r.RunningRevision == s.h.target.Name {
				chosen, found = r.Index, true
			}
		case targetHeld:
			if steady && held[r.Index] && !found {
				chosen, found = r.Index, true
			}
		case targetOpen:
			if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate && placed(r.Index) && !found {
				chosen, found = r.Index, true
			}
		}
	}
	return chosen, found
}

// rollCouldTake reports whether the roll could take Instance idx of side
// s from where it stands: a target the Instance does not run, the side
// not paused, the target's retry record not Held, and neither the
// partition nor the canary step's count holding the Instance. The
// decided rule for a move's replacement.
func (w *moveWorld) rollCouldTake(s *scaleSide, idx int32) bool {
	row := s.h.instance(idx)
	if row == nil || row.RunningRevision == "" || row.RunningRevision == s.h.target.Name || s.paused || s.h.heldOn(s.h.target.Name) {
		return false
	}
	return !w.heldIndices(s)[idx]
}

// targetInBackoff reports the target's retry record waiting out a delay.
func (w *moveWorld) targetInBackoff(s *scaleSide) bool {
	b := s.h.findBlock(s.h.target.Name)
	return b != nil && b.State == workloadtypes.RetryBlockBackoff
}

// targetHeld reports the target's retry record held: its schedule is spent.
func (w *moveWorld) targetHeld(s *scaleSide) bool {
	b := s.h.findBlock(s.h.target.Name)
	return b != nil && b.State == workloadtypes.RetryBlockHeld
}

// surgeInFlight reports an attempt of side s with a surge replacement in
// flight: the steps that build or drain beside a replacement.
func (w *moveWorld) surgeInFlight(s *scaleSide) bool {
	for _, r := range w.rows(s) {
		if r.Operation == nil || r.Operation.Type != workloadtypes.InstanceOperationUpdate {
			continue
		}
		switch r.Operation.Step {
		case workloadtypes.UpdateStepSurge, workloadtypes.UpdateStepSurgeDrain, workloadtypes.UpdateStepSurgeDrainSettle, workloadtypes.UpdateStepGangSurgeTarget:
			return true
		}
	}
	return false
}

// fileMoveRequest files an operator's move of Instance idx of side s off
// the node its routable pod runs on, as the accept pass records it: a
// Manual record, Accepted, with the deadline the ready timeout sets.
func (w *moveWorld) fileMoveRequest(s *scaleSide, idx int32) string {
	fromNode := ""
	for _, pod := range s.h.podsOf(idx) {
		if query.RoutedRunner(pod) && pod.Spec.NodeName != "" {
			fromNode = pod.Spec.NodeName
		}
	}
	w.requests++
	uuid := fmt.Sprintf("move-%s-%d-%d", s.comp, idx, w.requests)
	now := metav1.NewTime(w.clk.Now())
	row := s.h.instance(idx)
	held := w.heldIndices(s)
	w.request = &moveRequestFacts{side: s, uuid: uuid, source: idx, identity: w.identityOf(s, idx), fromNode: fromNode, rollCouldTake: w.rollCouldTake(s, idx), surgeInFlight: w.surgeInFlight(s),
		paused: s.paused, held: held[idx], heldBefore: held, holdAtRequest: s.h.hold != nil, seqAt: w.seq[s], tick: w.mticks, eventsAt: len(s.h.events)}
	if row != nil {
		w.request.sourceRev = w.short(s, row.RunningRevision)
	}
	w.filed = append(w.filed, w.request)
	s.h.migrations = append(s.h.migrations, workloadtypes.MigrationRecord{
		RequestUUID:    uuid,
		Trigger:        workloadtypes.MigrationTriggerManual,
		Phase:          workloadtypes.MigrationPhaseAccepted,
		SourceInstance: idx,
		FromNode:       fromNode,
		Reason:         "NodeDrain",
		StartedAt:      now,
		Deadline:       metav1.NewTime(now.Add(s.h.lifecycle.InstanceReadyTimeout.Duration)),
	})
	return uuid
}

// loseNodeUnder stops the kubelet under Instance idx's routable pod and
// records as moved every Instance the loss leaves with no routable pod off
// that node, by identity, so a gang surge or a move replacement standing
// elsewhere counts as the Instance's; every Instance with any pod on the
// node is touched. A fresh node joins for the one lost, as a cluster
// replaces a node, so the readings are about the engine and never about
// room.
func (w *moveWorld) loseNodeUnder(s *scaleSide, idx int32) {
	byIndex := w.livePodsByIndex(s)
	node := placedNode(byIndex[idx])
	if node == "" {
		return
	}
	onNode, elsewhere := map[int32][]int32{}, map[int32]bool{}
	for index, pods := range byIndex {
		id := w.identityOf(s, index)
		for _, pod := range pods {
			switch {
			case pod.Spec.NodeName == node:
				onNode[id] = append(onNode[id], index)
			case query.RoutedRunner(pod):
				elsewhere[id] = true
			}
		}
	}
	for id, indices := range onNode {
		w.touched[s][id] = true
		if !elsewhere[id] {
			w.markMoved(s, indices[0])
		}
	}
	w.lostNodes[s][node] = true
	s.h.failNode(node)
	s.h.addNodes(fmt.Sprintf("%s-node-%d", s.comp, len(s.h.nodeNames)))
}

// replacementElsewhere reports a routable pod under another index that
// stands for the same Instance as idx: a surge or a move replacement
// already on its way, so the pods of idx were leaving anyway.
func (w *moveWorld) replacementElsewhere(s *scaleSide, idx int32) bool {
	id := w.identityOf(s, idx)
	for index, pods := range w.livePodsByIndex(s) {
		if index == idx || w.identityOf(s, index) != id {
			continue
		}
		for _, pod := range pods {
			if query.RoutedRunner(pod) {
				return true
			}
		}
	}
	return false
}

// markMoved records the Instance index stands for as one a verb took the
// pods of, with whether the roll could take it at that moment, and the
// build number and tick it happened at, so the builds after this verb are
// read as its rebuilds.
func (w *moveWorld) markMoved(s *scaleSide, idx int32) {
	id := w.identityOf(s, idx)
	w.moved[s][id] = true
	w.touched[s][id] = true
	w.rollTakes[s][id] = w.rollCouldTake(s, idx)
	w.movedAt[s][id] = w.seq[s]
	w.movedTick[s][id] = w.mticks
}

// classifyProbe reads the settled end of a probe beside the scaling
// model's own reading of it. A settled end with a move still waiting on a
// source pod the kubelet never removed is read as the move's: the rest of
// the side done around it, or the rest of the side waiting behind it. A
// side a hold or a pause keeps still is read by the scaling model's end
// reading, since the hold, not the move, is what stops the roll there.
func (w *moveWorld) classifyProbe(settled bool) {
	switch {
	case !settled || w.complete():
		w.classifyEnd(settled)
	case w.waitingOnTeardown() != nil && w.waitingOnTeardown().h.hold == nil && !w.waitingOnTeardown().paused:
		s := w.waitingOnTeardown()
		switch {
		case w.doneAroundTheMove(s):
			w.note("move-waits-for-good-on-its-source-teardown", "the move waits for a pod the kubelet never removes while everything else is done: %s", w.picture())
		case w.sideDoneAroundItsMove(s) && w.siblingOnTheGroupGate(s) != nil:
			w.note("group-gate-waits-on-a-move-held-by-its-source-teardown", "%s is done around a move waiting on its source teardown, and %s waits on the group gate for the batch that move's pair is in: %s", s.comp, w.siblingOnTheGroupGate(s).comp, w.picture())
		case w.sideDoneAroundItsMove(s):
			w.classifyEnd(settled)
		default:
			w.note("roll-waits-behind-a-move-on-a-lost-kubelet", "%s stands with Instances left to roll or create while a move waits for a pod the kubelet never removes: %s", s.comp, w.picture())
		}
	case w.mcfg.forceDeleteOff && w.anyPodOnALostNode():
		w.note("roll-waits-on-instances-left-on-a-lost-kubelet-with-no-force-delete", "the world stands still with pods left on a node that stopped reporting and no force-delete policy to free them: %s", w.picture())
	default:
		w.classifyEnd(settled)
	}
	if !settled {
		return
	}
	w.readRequestEnd()
	w.readRebuilds()
	w.readEvents()
}

// waitingOnTeardown is the side with a move record waiting on its source
// teardown, nil when none.
func (w *moveWorld) waitingOnTeardown() *scaleSide {
	for _, s := range w.sides {
		for _, rec := range s.h.migrations {
			if !rec.Phase.Terminal() && strings.Contains(rec.Message, "source teardown") {
				return s
			}
		}
	}
	return nil
}

// doneAroundTheMove reports every side at rest but for the pair of a
// waiting move: every other row Ready on the target or held by the
// partition, the count met once the pair's replacement is counted.
func (w *moveWorld) doneAroundTheMove(side *scaleSide) bool {
	for _, s := range w.sides {
		if s == side {
			if !w.sideDoneAroundItsMove(s) {
				return false
			}
			continue
		}
		if !w.sideComplete(s) {
			return false
		}
	}
	return true
}

// sideDoneAroundItsMove reports side s done but for the pair of a waiting
// move: every other row Ready with no attempt open, on the target or held
// by the partition.
func (w *moveWorld) sideDoneAroundItsMove(s *scaleSide) bool {
	pair := map[int32]bool{}
	for _, rec := range s.h.migrations {
		if !rec.Phase.Terminal() && rec.SurgeInstance != nil {
			pair[rec.SourceInstance], pair[*rec.SurgeInstance] = true, true
		}
	}
	held := w.heldIndices(s)
	rows := w.rows(s)
	if int32(len(rows))-int32(len(pair))+1 != s.h.replicas {
		return false
	}
	for _, r := range rows {
		if pair[r.Index] {
			continue
		}
		if r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil || (r.RunningRevision != s.h.target.Name && !held[r.Index]) {
			return false
		}
	}
	return true
}

// siblingOnTheGroupGate is a side other than s that a coordination hold
// keeps waiting, nil when none.
func (w *moveWorld) siblingOnTheGroupGate(s *scaleSide) *scaleSide {
	for _, o := range w.sides {
		if o == s || o.h.hold == nil {
			continue
		}
		switch o.h.hold.Gate {
		case workloadtypes.RolloutHoldGateRatio, workloadtypes.RolloutHoldGateSequential, workloadtypes.RolloutHoldGatePairing:
			return o
		}
	}
	return nil
}

// factsOf is what the model read when the request with this id was
// filed, nil for a record the probe did not file.
func (w *moveWorld) factsOf(uuid string) *moveRequestFacts {
	for _, f := range w.filed {
		if f.uuid == uuid {
			return f
		}
	}
	return nil
}

// readRequestEnd reads every record this probe filed: terminal with the
// replacement built once on the decided revision, or a wait it names.
func (w *moveWorld) readRequestEnd() {
	for _, req := range w.filed {
		w.readOneRequestEnd(req)
	}
}

func (w *moveWorld) readOneRequestEnd(req *moveRequestFacts) {
	s := req.side
	rec := s.h.migration(req.uuid)
	if rec == nil {
		w.note("move-record-gone", "the move of %s Instance %d has no record left: %s", s.comp, req.source, w.picture())
		return
	}
	if !rec.Phase.Terminal() {
		switch {
		case s.paused:
			w.note("move-waits-under-the-pause", "the move %s waits in phase %s while the roll is paused: %s", rec.RequestUUID, rec.Phase, rec.Message)
		case strings.Contains(rec.Message, "source teardown"):
			w.note("move-waits-for-good-on-its-source-teardown", "the move %s waits for a pod the kubelet never removes: %s", rec.RequestUUID, rec.Message)
		case strings.Contains(rec.Message, "waiting"):
			w.note("move-waits-with-its-text-at-the-end", "the move %s waits in phase %s and says why: %s: %s", rec.RequestUUID, rec.Phase, rec.Message, w.picture())
		default:
			w.note("move-never-ends-unnamed", "the move %s stands in phase %s with nothing named: %q: %s", rec.RequestUUID, rec.Phase, rec.Message, w.picture())
		}
		return
	}
	if rec.Phase != workloadtypes.MigrationPhaseCompleted || rec.SurgeInstance == nil {
		return
	}
	w.readHandedHold(req, rec)
	builds, cut := w.requestBuilds(req)
	target := w.short(s, s.h.target.Name)
	hold := req.holdAtRequest || s.h.hold != nil
	couldTake := req.couldTakeAtStart()
	srcRev := req.sourceRevisionAtStart()
	thenRolled := len(builds) == 2 && builds[0].revision == srcRev && builds[1].revision == target
	switch {
	case len(builds) == 0:
		w.note("move-completed-without-a-build", "the move %s closed Completed and no pod of its replacement %d was ever built: %s; builds %s", rec.RequestUUID, *rec.SurgeInstance, w.picture(), w.buildsOf(s, req.identity))
	case len(builds) == 1 && req.started && req.sourceRevAtStart != req.sourceRev && builds[0].revision == req.sourceRevAtStart:
		w.note("move-built-once-after-the-roll-took-its-source", "the move %s waited for its source to stand steady while the roll took it from %s to %s, then built its replacement once, on %s", rec.RequestUUID, req.sourceRev, req.sourceRevAtStart, builds[0].revision)
	case len(builds) == 1 && couldTake && builds[0].revision == target && hold:
		w.note("move-built-on-the-roll-target-behind-a-hold", "the move %s built its replacement once, on %s, the roll's target, while a hold kept the roll off the side: %s", rec.RequestUUID, target, w.picture())
	case len(builds) == 1 && couldTake && builds[0].revision == target:
		w.note("move-built-once-on-the-roll-target", "the move %s built its replacement once, on %s, the roll's target, and the roll never rebuilt it", rec.RequestUUID, target)
	case len(builds) == 1 && !couldTake && builds[0].revision != srcRev:
		w.note("move-built-on-the-roll-target-while-the-roll-could-not-take-it", "the move %s built its replacement once, on %s, while the roll could not take the source, which ran %s: %s; builds %s", rec.RequestUUID, builds[0].revision, srcRev, w.picture(), w.buildsOf(s, req.identity))
	case len(builds) == 1 && !couldTake:
		w.note("move-built-once-on-its-revision", "the move %s built its replacement once, on %s, the revision the source ran, while no roll could take the source", rec.RequestUUID, builds[0].revision)
	case len(builds) == 1 && cut:
		w.note("move-built-once-then-a-later-verb-took-the-instance", "the move %s built its replacement once, on %s, and a later loss or move took the Instance before the roll reached the replacement", rec.RequestUUID, builds[0].revision)
	case len(builds) == 1 && w.heldIndices(s)[*rec.SurgeInstance]:
		w.note("move-built-once-on-its-revision-and-now-held", "the move %s built its replacement %d once, on %s; the replacement took a lower free index than the source and the partition's count now holds it, so the roll stands on it: %s", rec.RequestUUID, *rec.SurgeInstance, builds[0].revision, w.picture())
	case len(builds) == 1 && hold:
		w.note("move-built-once-on-its-revision-behind-a-hold", "the move %s built its replacement once, on %s, while a hold kept the roll off the side", rec.RequestUUID, builds[0].revision)
	case len(builds) == 1 && !w.complete():
		w.note("move-built-once-on-its-revision-while-the-roll-stands", "the move %s built its replacement once, on %s, and the roll, which has not finished, has not reached it: %s", rec.RequestUUID, builds[0].revision, w.picture())
	case len(builds) == 1:
		w.note("move-built-once-on-its-revision-under-an-open-roll", "the move %s built its replacement once on %s while the roll to %s was open and the roll never took it: %s; builds %s", rec.RequestUUID, builds[0].revision, target, w.picture(), w.buildsOf(s, req.identity))
	case thenRolled && couldTake:
		w.note("move-replacement-rebuilt-by-the-roll", "the move %s built its replacement on %s and the roll rebuilt it on %s: the Instance was built twice", rec.RequestUUID, builds[0].revision, target)
	case thenRolled && req.paused:
		w.note("move-built-on-its-revision-under-the-pause-then-rolled", "the move %s built its replacement on %s under the pause, and the roll took it after the resume", rec.RequestUUID, builds[0].revision)
	case thenRolled && req.held:
		w.note("move-of-a-held-instance-hands-its-hold-to-the-next-instance", "the move %s took Instance %d, which the partition held, built its replacement %d on %s, and the roll rebuilt it on %s once the hold had gone to another Instance: %s", rec.RequestUUID, req.source, *rec.SurgeInstance, builds[0].revision, target, w.picture())
	case thenRolled && req.pushedAfter:
		w.note("move-built-on-its-revision-then-rolled-by-a-later-push", "the move %s built its replacement on %s with no roll open, and the push that came after it rolled the replacement to %s", rec.RequestUUID, builds[0].revision, target)
	case thenRolled:
		w.note("move-built-on-its-revision-then-rolled", "the move %s built its replacement on %s while no roll could take the source, and the roll took it later: %s; builds %s", rec.RequestUUID, builds[0].revision, w.picture(), w.buildsOf(s, req.identity))
	default:
		var revs []string
		for _, b := range builds {
			revs = append(revs, b.revision)
		}
		w.note("move-replacement-built-again-and-again", "the move %s's replacement %d was built %d times (%s): %s; builds %s", rec.RequestUUID, *rec.SurgeInstance, len(builds), strings.Join(revs, ", "), w.picture(), w.buildsOf(s, req.identity))
	}
}

// requestBuilds lists the builds a move made for the Instance it moved
// and what the roll did with them: from the move's own replacement on,
// since a build of the source before it is the roll's or a repair's, up
// to a later loss or a later move's replacement on the same Instance,
// whose builds are that verb's. cut reports such a later verb.
func (w *moveWorld) requestBuilds(req *moveRequestFacts) (builds []moveBuild, cut bool) {
	s := req.side
	own := w.ownBuildSeq(req)
	if own == 0 {
		return nil, false
	}
	from := own - 1
	until := 0
	if at, ok := w.movedAt[s][req.identity]; ok && at > from {
		until = at
	}
	for _, f := range w.filed {
		if f.side != s || f.identity != req.identity || f == req {
			continue
		}
		if later := w.ownBuildSeq(f); later > own && (until == 0 || later-1 < until) {
			until = later - 1
		}
	}
	return w.buildsBetween(s, req.identity, from, until), until != 0
}

// ownBuildSeq is the build number of a move's own replacement: the first
// build of the moved Instance at the replacement's index after the pair
// was written; zero while no such pod has served.
func (w *moveWorld) ownBuildSeq(req *moveRequestFacts) int {
	rec := req.side.h.migration(req.uuid)
	trail := w.records[req.uuid]
	if rec == nil || rec.SurgeInstance == nil || trail == nil {
		return 0
	}
	for _, b := range w.builds[req.side] {
		if b.identity == req.identity && b.index == *rec.SurgeInstance && b.seq > trail.pairSeq {
			return b.seq
		}
	}
	return 0
}

// ownBuildSeqs is the set of build numbers that are the replacements of
// the moves this probe filed on one Instance.
func (w *moveWorld) ownBuildSeqs(s *scaleSide, id int32) map[int]bool {
	own := map[int]bool{}
	for _, f := range w.filed {
		if f.side != s || f.identity != id {
			continue
		}
		if seq := w.ownBuildSeq(f); seq != 0 {
			own[seq] = true
		}
	}
	return own
}

// readHandedHold reads where the partition's hold stands once a move of
// an Instance it held has completed: the hold is by count over the
// lowest-indexed Instances off the target, so it passes over the
// replacement, which takes the highest index, and lands on the next
// Instance the operator never picked.
func (w *moveWorld) readHandedHold(req *moveRequestFacts, rec *workloadtypes.MigrationRecord) {
	if !req.held || rec.SurgeInstance == nil {
		return
	}
	s := req.side
	now := w.heldIndices(s)
	if now[*rec.SurgeInstance] {
		return
	}
	var taken []int32
	for idx := range now {
		if !req.heldBefore[idx] {
			taken = append(taken, idx)
		}
	}
	if len(taken) == 0 {
		return
	}
	sort.Slice(taken, func(i, j int) bool { return taken[i] < taken[j] })
	w.note("move-of-a-held-instance-hands-its-hold-to-the-next-instance", "the move %s took Instance %d, which the partition held; the hold passed over its replacement %d and now holds Instance %v, which the operator never picked: %s", rec.RequestUUID, req.source, *rec.SurgeInstance, taken, w.picture())
}

// readRebuilds reads the Instances a node loss or a pod loss took the pods
// of: each is rebuilt once, on the roll's target when the roll could take
// it; and the Instances no verb touched are built at most once by the
// roll after the probe's first verb.
func (w *moveWorld) readRebuilds() {
	for _, s := range w.sides {
		live := map[int32]bool{}
		for _, r := range w.rows(s) {
			live[w.identityOf(s, r.Index)] = true
		}
		for id := range w.moved[s] {
			if live[id] {
				w.readLostInstance(s, id)
			}
		}
		if w.landed > 0 {
			w.readUntouchedBuilds(s)
		}
	}
}

// readLostInstance reads how an Instance whose pods a verb took came
// back: by a move's replacement, by one rebuild on the revision the roll
// decides, not at all for a reason the side names, or more than once.
func (w *moveWorld) readLostInstance(s *scaleSide, id int32) {
	target := w.short(s, s.h.target.Name)
	builds, byMove := w.rebuildsOf(s, id)
	if byMove {
		w.note("lost-instance-rebuilt-by-its-move", "%s Instance %d lost its pods and a move's replacement rebuilt it, on %s", s.comp, w.indexOf(s, id), builds[0].revision)
		return
	}
	switch {
	case len(builds) == 0 && w.mcfg.forceDeleteOff && w.podOnALostNode(s, id):
		w.note("lost-instance-waits-on-its-kubelet-with-no-force-delete", "%s Instance %d keeps a pod on a node that stopped reporting, and with no force-delete policy nothing rebuilds it: %s", s.comp, w.indexOf(s, id), w.picture())
	case len(builds) == 0 && w.failedUnderAHeldRevision(s, id):
		w.note("lost-instance-left-failed-under-a-held-revision", "%s Instance %d lost its pods while its row stood Failed under a held revision, and the hold names the way out: %s", s.comp, w.indexOf(s, id), w.picture())
	case len(builds) == 0 && w.leftToAHeldRoll(s, id):
		w.note("lost-instance-left-to-a-roll-the-group-gate-holds", "%s Instance %d, on the old version, lost a pod and was left to the roll, which the group gate holds: %s", s.comp, w.indexOf(s, id), w.picture())
	case len(builds) == 0:
		w.note("lost-instance-never-rebuilt", "%s Instance %d lost its pods and was never rebuilt: %s; builds %s", s.comp, w.indexOf(s, id), w.picture(), w.buildsOf(s, id))
	case len(builds) == 1 && builds[0].revision == target:
		w.note("rebuilt-once-on-the-roll-target", "%s Instance %d was rebuilt once, on %s", s.comp, w.indexOf(s, id), target)
	case len(builds) == 1:
		w.note("rebuilt-once-on-its-revision", "%s Instance %d was rebuilt once, on %s", s.comp, w.indexOf(s, id), builds[0].revision)
	case len(builds) == 2 && builds[1].revision == target && w.backoffAtMove && w.rollTakes[s][id]:
		w.note("rebuilt-on-its-revision-under-a-backoff-then-rolled", "%s Instance %d was rebuilt on %s while the target's retry record waited out its delay, and the roll rebuilt it on %s", s.comp, w.indexOf(s, id), builds[0].revision, target)
	case len(builds) == 2 && builds[1].revision == target && !w.rollTakes[s][id]:
		w.note("rebuilt-on-its-revision-then-rolled", "%s Instance %d was rebuilt on %s while no roll could take it, and the roll took it later", s.comp, w.indexOf(s, id), builds[0].revision)
	case len(builds) == 2 && builds[0].revision == target && builds[1].revision != target && w.targetHeld(s):
		w.note("rebuilt-on-the-roll-target-then-on-its-revision-once-held", "%s Instance %d was the roll's last start on %s, which failed and spent the retry schedule, and the repair rebuilt it on %s once the revision was held", s.comp, w.indexOf(s, id), target, builds[1].revision)
	default:
		w.note("lost-instance-rebuilt-twice", "%s Instance %d lost its pods and was built %d times (%s) where one build on the roll's target would do: %s; builds %s", s.comp, w.indexOf(s, id), len(builds), revisionList(builds), w.picture(), w.buildsOf(s, id))
	}
}

// readUntouchedBuilds reads the Instances the probe's verbs never
// touched: the roll builds each at most once after the probe's first verb.
func (w *moveWorld) readUntouchedBuilds(s *scaleSide) {
	read := map[int32]bool{}
	for _, b := range w.builds[s] {
		id := b.identity
		if read[id] || w.touched[s][id] || w.moveParty(s, id) {
			continue
		}
		read[id] = true
		if builds := w.buildsSince(s, id); len(builds) > 1 {
			w.note("instance-built-twice", "%s Instance %d, which the move did not touch, was built %d times after it (%s): %s", s.comp, w.indexOf(s, id), len(builds), revisionList(builds), w.picture())
		}
	}
}

// revisionList lists builds by revision, comma and space separated.
func revisionList(builds []moveBuild) string {
	var revs []string
	for _, b := range builds {
		revs = append(revs, b.revision)
	}
	return strings.Join(revs, ", ")
}

// rebuildsOf lists the builds of an Instance after the verb that took its
// pods, up to the first replacement a move of the same Instance built,
// whose story the move's own reading tells. byMove reports that the
// first build after the loss was such a replacement: the move, waiting
// when the pods went or filed before the repair reached them, is what
// rebuilt the Instance.
func (w *moveWorld) rebuildsOf(s *scaleSide, id int32) (builds []moveBuild, byMove bool) {
	from := w.buildMark[s]
	if at, ok := w.movedAt[s][id]; ok && at > from {
		from = at
	}
	own := w.ownBuildSeqs(s, id)
	for _, b := range w.buildsBetween(s, id, from, 0) {
		if own[b.seq] {
			if len(builds) == 0 {
				return []moveBuild{b}, true
			}
			break
		}
		builds = append(builds, b)
	}
	return builds, false
}

// leftToAHeldRoll reports an Instance off the roll's target whose repair
// yields to the update pass while a coordination or budget hold keeps
// that pass off the side: the row stands with no attempt open, nothing
// rebuilds it, and the hold names the other Component as the way out.
func (w *moveWorld) leftToAHeldRoll(s *scaleSide, id int32) bool {
	if s.h.hold == nil {
		return false
	}
	row := s.h.instance(w.indexOf(s, id))
	return row != nil && row.Operation == nil && row.RunningRevision != "" && row.RunningRevision != s.h.target.Name
}

// podOnALostNode reports an Instance with a pod, Terminating or not, on
// a node this probe stopped.
func (w *moveWorld) podOnALostNode(s *scaleSide, id int32) bool {
	for _, pod := range w.pods(s) {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok && w.identityOf(s, idx) == id && w.lostNodes[s][pod.Spec.NodeName] {
			return true
		}
	}
	return false
}

// anyPodOnALostNode reports a pod left on a node this probe stopped, on
// any side.
func (w *moveWorld) anyPodOnALostNode() bool {
	for _, s := range w.sides {
		for _, pod := range w.pods(s) {
			if w.lostNodes[s][pod.Spec.NodeName] {
				return true
			}
		}
	}
	return false
}

// failedUnderAHeldRevision reports an Instance whose row stands Failed
// while its side holds on a revision whose retry schedule is spent: the
// hold names the way out, a corrected revision.
func (w *moveWorld) failedUnderAHeldRevision(s *scaleSide, id int32) bool {
	if s.h.hold == nil || s.h.hold.Gate != workloadtypes.RolloutHoldGateHeld {
		return false
	}
	for _, r := range w.rows(s) {
		if w.identityOf(s, r.Index) == id && r.Phase == workloadtypes.InstancePhaseFailed {
			return true
		}
	}
	return false
}

// moveParty reports whether an Instance is the source of a move this
// probe filed; its replacement stands for the same Instance.
func (w *moveWorld) moveParty(s *scaleSide, id int32) bool {
	for _, f := range w.filed {
		if f.side == s && f.identity == id {
			return true
		}
	}
	return false
}

// readEvents reads the events a move request raised: one acceptance and
// one completion for a move that completed.
func (w *moveWorld) readEvents() {
	for _, req := range w.filed {
		w.readOneRequestEvents(req)
	}
}

func (w *moveWorld) readOneRequestEvents(req *moveRequestFacts) {
	s := req.side
	rec := s.h.migration(req.uuid)
	if rec == nil || rec.Phase != workloadtypes.MigrationPhaseCompleted {
		return
	}
	accepted, completed := 0, 0
	for _, e := range s.h.events[min(req.eventsAt, len(s.h.events)):] {
		if strings.Contains(e, " "+string(workloadtypes.EventReasonMigrationRequestAccepted)+" ") && strings.Contains(e, "uuid="+req.uuid) {
			accepted++
		}
		if strings.Contains(e, " "+string(workloadtypes.EventReasonMigrationCompleted)+" ") && strings.Contains(e, "uuid="+req.uuid) {
			completed++
		}
	}
	if completed != 1 {
		w.note("move-completion-event-count", "the move %s closed Completed with %d MigrationCompleted events, not one", rec.RequestUUID, completed)
	}
	if rec.SurgeInstance != nil && accepted != 1 {
		w.note("move-acceptance-event-count", "the move %s built a replacement with %d MigrationRequestAccepted events, not one", rec.RequestUUID, accepted)
	}
}

// momentSnapshots keeps a snapshot at every moment of this configuration:
// the scaling model's roll moments, then the pause, the scale-up and the
// scale-down taken from the rotating moment, and in full mode the roll
// held on a spent retry schedule.
func (w *moveWorld) momentSnapshots(full bool) map[moveMoment]*scaleSnapshot {
	w.t.Helper()
	snaps := w.captureRollMoments(moveSettleTicks)
	out := map[moveMoment]*scaleSnapshot{
		whenIdle: snaps[scaleAtIdle], whenSettling: snaps[scaleAtSettling], whenRotating: snaps[scaleAtRotating],
		whenDraining: snaps[scaleAtDraining], whenLast: snaps[scaleAtLast], whenCanaryStep: snaps[scaleAtCanaryStep],
	}
	if full {
		w.captureHeldMoment(snaps, moveSettleTicks)
		out[whenHeld] = snaps[scaleAtHeld]
	}
	rotating := snaps[scaleAtRotating]
	if rotating == nil {
		rotating = snaps[scaleAtSettling]
	}
	if rotating == nil {
		return out
	}
	prefill := w.prefill()
	w.restore(rotating)
	w.setPaused(true)
	w.path = append(w.path, "pause")
	w.scaleWorld.tick()
	out[whenPaused] = w.snapshot()
	w.restore(rotating)
	w.setReplicas(prefill, prefill.h.replicas+w.stepOf(prefill.h.replicas))
	w.path = append(w.path, fmt.Sprintf("scale %s up to %d", prefill.comp, prefill.h.replicas))
	w.scaleWorld.tick()
	out[whenScalingUp] = w.snapshot()
	w.restore(rotating)
	w.setReplicas(prefill, prefill.h.replicas-w.stepOf(prefill.h.replicas))
	w.path = append(w.path, fmt.Sprintf("scale %s down to %d", prefill.comp, prefill.h.replicas))
	w.scaleWorld.tick()
	out[whenScalingDown] = w.snapshot()
	return out
}

// momentProbes is a model on the move world that lands probes of its own
// kind at the roll's moments: it puts itself at a moment's snapshot with
// its readings cleared, lands a probe's verb, plays the world to a
// settled end and reads that end.
type momentProbes[P any] interface {
	startProbe(snap *scaleSnapshot)
	land(p P) bool
	play(p P) bool
	finishProbe(settled bool)
}

// playProbesFromTheMoments plays, on model, every probe probesAt names
// for each moment kept in snaps, from the moment's snapshot to its
// settled end. The probes left when the tick budget is spent are counted
// as skipped, so a run on a slower machine reads the same first probes.
func playProbesFromTheMoments[P any](w *moveWorld, model momentProbes[P], snaps map[moveMoment]*scaleSnapshot, moments []moveMoment, probesAt func(moveMoment) []P, budget int) {
	for _, m := range moments {
		snap := snaps[m]
		if snap == nil {
			continue
		}
		for _, p := range probesAt(m) {
			if w.mticks >= budget {
				w.skipped++
				continue
			}
			playProbeFromTheMoment(w, model, snap, m, p)
		}
	}
}

// playProbeFromTheMoment puts model at the moment's snapshot, lands p and
// plays the world to its settled end. A world paused at the moment is
// resumed once it settles and played out again. The model then reads the
// end. It reports whether p landed and whether the world settled.
func playProbeFromTheMoment[P any](w *moveWorld, model momentProbes[P], snap *scaleSnapshot, m moveMoment, p P) (landed, settled bool) {
	model.startProbe(snap)
	w.path = append(w.path, "at "+m.String())
	if !model.land(p) {
		return false, false
	}
	w.probes++
	settled = model.play(p)
	if m == whenPaused && settled {
		w.setPaused(false)
		w.path = append(w.path, "resume")
		settled = w.playOut()
	}
	model.finishProbe(settled)
	return true, settled
}

// playOneProbeFromTheMoment plays p on model, a fresh world, from the
// moment to its settled end for a test's own reading. The test fails when
// the roll never reaches the moment, when nothing fits the probe (fits
// names what should have, an Instance or a gang), or when the world never
// settles.
func playOneProbeFromTheMoment[P fmt.Stringer](t *testing.T, w *moveWorld, model momentProbes[P], m moveMoment, p P, fits string) {
	t.Helper()
	w.reachIdle()
	snap := w.momentSnapshots(m == whenHeld)[m]
	if snap == nil {
		t.Fatalf("the roll never reached its %s moment", m)
	}
	landed, settled := playProbeFromTheMoment(w, model, snap, m, p)
	if !landed {
		t.Fatalf("no %s fits the probe %s; picture: %s", fits, p, w.picture())
	}
	if !settled {
		t.Fatalf("the world never settled; picture: %s", w.picture())
	}
}

// moveExpectedClasses are the readings a probe may end with that are not
// findings: the decided behaviour, the roll's own ends, and the waits the
// operator asked for.
var moveExpectedClasses = map[string]bool{
	"held": true, "ends-paused": true,
	"move-built-once-on-the-roll-target": true, "move-built-once-on-its-revision": true, "move-built-once-after-the-roll-took-its-source": true, "move-built-on-its-revision-under-the-pause-then-rolled": true, "move-built-on-its-revision-then-rolled-by-a-later-push": true,
	"move-answered-without-moving": true, "move-refused-source-revision-held": true, "move-refused-revision-not-started": true,
	"move-waits-under-the-pause": true, "move-waits-with-its-text-at-the-end": true,
	"move-built-once-on-its-revision-behind-a-hold": true, "move-built-once-on-its-revision-and-now-held": true, "move-built-once-then-a-later-verb-took-the-instance": true, "move-expired-while-its-source-was-down": true,
	"lost-instance-left-failed-under-a-held-revision": true, "move-built-once-on-its-revision-while-the-roll-stands": true,
	"move-refused-source-without-pods": true, "move-refused-source-gone": true, "move-refused-source-beyond-the-count": true,
	"rebuilt-once-on-the-roll-target": true, "rebuilt-once-on-its-revision": true, "rebuilt-on-its-revision-then-rolled": true,
	"rebuilt-on-its-revision-under-a-backoff-then-rolled": true, "lost-instance-rebuilt-by-its-move": true,
}

// knownMoveClasses are the readings the model currently shows, each with
// the behaviour behind it. A finding in a
// known class is reported and does not fail the run; a change of behaviour removes its
// entry and the lock test that holds the picture.
var knownMoveClasses = map[string]string{
	"move-built-on-the-roll-target-behind-a-hold":                         "a move filed while a coordination hold paces the side builds its replacement on the roll's target at once, as the repair's rebuild rule does; the start counts outside the batch plan, which the ratio readings see",
	"move-requested-during-a-surge-expires-with-no-wait-named":            "a move request filed behind another fresh request while a surge attempt is in flight sits Accepted with nothing named and keeps its accept-time deadline, which closes it Failed with `surge never allocated` once no surge is in flight: the pass names the wait for the roll, holds the deadline and measures it again on the oldest fresh record alone",
	"move-waits-unnamed-behind-the-rolls-surges":                          "a move request filed behind another fresh request while the roll's surges hold the surge budget sits Accepted with no text until the request ahead of it starts: the pass names the wait for the roll on the oldest fresh record alone, and a record behind it says nothing",
	"move-waits-for-the-roll-after-its-instance-left-the-node":            "a move filed while the roll is paused, whose source's node stops reporting before the resume, finds its Instance rebuilt on the roll's target on another node at the resume (the lost-node sweep frees the pod under the pause, and the Create pass rebuilds the Instance in the pass the roll's surges start) and still waits, named, for the roll's surge replacements with its deadline standing still, then closes Completed `already left <node>; nothing to move` on the first pass with no surge replacement in flight: answering the request allocates nothing, so the wait buys nothing (held by TestMove_AMoveFiledUnderAPauseWithItsSourceNodeLostNamesItsWaitAndClosesAlreadyLeft)",
	"move-expired-after-waiting-behind-the-rolls-surges":                  "a move request filed behind another fresh request while the roll's surges hold the budget waits unnamed with its accept-time deadline running, starts once the request ahead of it is done with little of that deadline left, and is closed Failed as its replacement comes up, which is then torn down: the oldest fresh record alone has its deadline measured again when it starts",
	"roll-waits-behind-a-move-on-a-lost-kubelet":                          "a move waiting on a source pod the kubelet never removed ends every pass of its Component, so no other Instance is pushed or created while it waits (held by TestMove_AMoveWaitingOnALostKubeletHoldsOrFreesTheRestOfTheRoll)",
	"group-gate-waits-on-a-move-held-by-its-source-teardown":              "a move waiting on its source teardown keeps its pair out of the serving count the group gate reads: the replacement's row reads Creating with no revision until the record completes and the source is out of rotation, so the other Component's batch waits for good on a batch that never reads as served, and the hold names the batch, not the move",
	"roll-waits-behind-its-own-attempt-on-a-lost-kubelet":                 "an attempt of the roll holds its slot on a pod of a node that stopped reporting until the force-delete policy frees it, and no hold names the wait",
	"move-past-its-deadline-waiting-on-its-source-teardown":               "with no force-delete policy a source pod left Terminating by a kubelet that is gone counts as drained, so the record waits past its deadline for as long as the kubelet stays away",
	"move-waits-for-good-on-its-source-teardown":                          "with no force-delete policy a move whose source pod the kubelet never removes waits for good, and its text says so",
	"lost-instance-waits-on-its-kubelet-with-no-force-delete":             "with no force-delete policy, the chart's default, a pod left Terminating by a kubelet that stopped keeps its Instance's name, so the Instance is never rebuilt while the kubelet stays away; the DrainOverdue condition is the operator's signal",
	"roll-waits-on-instances-left-on-a-lost-kubelet-with-no-force-delete": "with no force-delete policy the pods a stopped kubelet holds stay where they are, the Instances behind them never serve again while the kubelet is away, and a roll or a scale stands on them with the budget or the ratio hold naming the Instances",
	"move-expires-while-following-a-gang-surge":                           "a move request that no pass has named, filed behind another fresh request, whose source a gang surge replaces under another index, follows the rebuilt Instance with its accept-time deadline running and, when the surge outlasts that deadline, closes Failed naming what it followed once no surge is in flight: the oldest fresh record alone waits with its deadline held",
	"move-expired-draining-a-source-on-a-lost-kubelet":                    "with the force-delete policy on, a move whose source's kubelet stops mid-drain is closed Failed at its deadline with `source drain incomplete` when the deadline comes before the policy frees the pod; the replacement is torn down and the source restored",
	"move-failed-on-a-target-no-pod-can-pull":                             "a move filed while the target's retry record waits out a delay builds its replacement on the target, as a record in Backoff counts as an open run; when no pod can pull that revision the replacement never comes up, the move closes Failed naming the pull, and the source stays where it was",
	"move-of-a-held-instance-hands-its-hold-to-the-next-instance":         "a move of an Instance the partition holds builds its replacement on the revision the source runs; the hold is by count over the lowest-indexed Instances off the target, so it passes over the replacement, which takes the highest index, lands on the next Instance the operator never picked, and the roll rebuilds the replacement on the target: two builds and a hold the operator did not place (held by TestMove_AMoveOfAHeldInstanceHandsItsHoldToTheNextInstance)",
	"rebuilt-on-the-roll-target-then-on-its-revision-once-held":           "a lost Instance left to a roll whose retry record has failed attempts is the roll's next start when the delay ends, since a start on a row the serving count already leaves out asks no group gate; when that attempt fails too the schedule is spent, the revision is held, and the repair rebuilds the Instance on its own revision: two builds, the second the repair's, and the Instance serves again (held by TestMove_ALostMemberOfAnOldGangIsTheRollsLastAttemptOnAnImageNoPodCanPull)",
}

// scaleKnownClasses are the scaling model's known classes, read the same
// way here since the world is its.
func scaleKnownClasses() map[string]string {
	out := map[string]string{}
	for class, text := range knownScaleFindingClasses {
		out[class] = text
	}
	for class, text := range knownMoveClasses {
		out[class] = text
	}
	return out
}

// probeResult is what one configuration's exploration found. C is the
// configuration explored.
type probeResult[C fmt.Stringer] struct {
	cfg                                               C
	states, ticks, passes, gateCalls, probes, skipped int
	counts                                            map[string]int
	findings                                          map[string]scaleFinding
	took                                              time.Duration
}

// probeExample is one configuration's first picture of a class.
type probeExample[C fmt.Stringer] struct {
	cfg     C
	finding scaleFinding
}

// probeTotals sums the results of a run and keeps the first pictures of
// every class.
type probeTotals[C fmt.Stringer] struct {
	states, ticks, passes, gateCalls, probes, skipped int
	classes                                           map[string]int
	configurations                                    map[string]int
	examples                                          map[string][]probeExample[C]
}

// newProbeTotals is the empty sum of a run.
func newProbeTotals[C fmt.Stringer]() *probeTotals[C] {
	return &probeTotals[C]{classes: map[string]int{}, configurations: map[string]int{}, examples: map[string][]probeExample[C]{}}
}

func (tot *probeTotals[C]) add(res probeResult[C]) {
	tot.states += res.states
	tot.ticks += res.ticks
	tot.passes += res.passes
	tot.gateCalls += res.gateCalls
	tot.probes += res.probes
	tot.skipped += res.skipped
	for class, c := range res.counts {
		tot.classes[class] += c
	}
	for class, f := range res.findings {
		tot.configurations[class]++
		if len(tot.examples[class]) < 6 {
			tot.examples[class] = append(tot.examples[class], probeExample[C]{cfg: res.cfg, finding: f})
		}
	}
}

// report logs every class with its first pictures and fails on a class
// that is neither expected (by any of the expected sets) nor known.
func (tot *probeTotals[C]) report(t *testing.T, configs int, took time.Duration, known map[string]string, expected ...map[string]bool) {
	t.Helper()
	classes := make([]string, 0, len(tot.classes))
	for class := range tot.classes {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d gate questions, %d probes (%d skipped past the tick budget), %s", configs, tot.states, tot.ticks, tot.passes, tot.gateCalls, tot.probes, tot.skipped, took.Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, tot.classes[class], tot.configurations[class])
		if classExpected(class, expected) {
			continue
		}
		for _, ex := range tot.examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		if text := known[class]; text != "" {
			t.Logf("  known: %s", text)
			continue
		}
		t.Errorf("%s: %d states (first: %s: %s)", class, tot.classes[class], tot.examples[class][0].cfg, tot.examples[class][0].finding.message)
	}
}

// classExpected says one of the expected sets holds the class.
func classExpected(class string, expected []map[string]bool) bool {
	for _, set := range expected {
		if set[class] {
			return true
		}
	}
	return false
}

// probeResultOf is what a world's exploration of cfg found, with the
// time spent since began.
func probeResultOf[C fmt.Stringer](w *moveWorld, cfg C, began time.Time) probeResult[C] {
	return probeResult[C]{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, gateCalls: w.gateCalls, probes: w.probes, skipped: w.skipped,
		counts: w.counts, findings: w.findings, took: time.Since(began)}
}

// modelRun describes a probing model's run over its configurations.
// fullEnv set to "full" widens the run to full mode, and onlyEnv keeps
// only the configurations whose name carries its value. runs and fullRuns
// are the random runs per configuration in bounded and in full mode, and
// fullWorkers the worker slots in full mode. configs lists the
// configurations and explore explores one. known and expected are the
// classes the model knows and expects beside the move model's.
type modelRun[C fmt.Stringer] struct {
	fullEnv, onlyEnv string
	runs, fullRuns   int
	fullWorkers      int
	configs          func(full bool) []C
	explore          func(t *testing.T, cfg C, full bool, seed int64, runs int) probeResult[C]
	known            map[string]string
	expected         map[string]bool
}

// runModel runs the model over the configurations keep admits, a bounded
// number at a time in parallel, logs what each found and reports every
// class, failing on the classes that are neither expected nor known.
func runModel[C fmt.Stringer](t *testing.T, run modelRun[C], keep func(C) bool) {
	t.Helper()
	full := os.Getenv(run.fullEnv) == "full"
	only := os.Getenv(run.onlyEnv)
	runs, workers := run.runs, probeBoundedWorkers
	if full {
		runs, workers = run.fullRuns, run.fullWorkers
	}
	start := time.Now()
	var configs []C
	for _, cfg := range run.configs(full) {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			configs = append(configs, cfg)
		}
	}
	results := make([]probeResult[C], len(configs))
	admission := make(chan struct{}, workers)
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				admission <- struct{}{}
				defer func() { <-admission }()
				results[i] = run.explore(t, cfg, full, int64(i+1), runs)
			})
		}
	})
	tot := newProbeTotals[C]()
	for n, res := range results {
		tot.add(res)
		var parts []string
		for class, c := range res.counts {
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d probes (%d skipped past the tick budget), %s: %s", n+1, len(configs), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.took.Round(time.Second), strings.Join(parts, " "))
	}
	tot.report(t, len(configs), time.Since(start), run.known, moveExpectedClasses, run.expected)
}

// sortedFindingClasses lists the classes a world has noted, in order.
func sortedFindingClasses(findings map[string]scaleFinding) []string {
	var out []string
	for class := range findings {
		out = append(out, class)
	}
	sort.Strings(out)
	return out
}

// tickUntilTheWaitIsNamed ticks for at most moveUnnamedTicks ticks and
// returns the record once it names the roll as what it waits for, or is
// terminal, or as it stands after the last tick, with the surge
// replacements of the roll that were in flight when the pass that wrote
// the record began.
func (w *moveWorld) tickUntilTheWaitIsNamed(s *scaleSide, uuid string) (*workloadtypes.MigrationRecord, int) {
	surgesBefore := 0
	for i := 0; i < moveUnnamedTicks; i++ {
		surgesBefore = w.surgeReplacementsInFlight(s)
		w.tick()
		rec := s.h.migration(uuid)
		if rec == nil || rec.Phase.Terminal() || moveWaitsForTheRoll(rec) {
			return rec, surgesBefore
		}
	}
	return s.h.migration(uuid), surgesBefore
}

// moveWaitsForTheRoll reports a record whose text names the roll's surge
// replacements as what it waits for.
func moveWaitsForTheRoll(rec *workloadtypes.MigrationRecord) bool {
	return rec != nil && strings.HasPrefix(rec.Message, "waiting for the roll")
}

// surgeReplacementsInFlight counts the side's rows whose roll keeps a
// surge replacement pod beside the source, the reading the migrate pass
// holds a fresh move on.
func (w *moveWorld) surgeReplacementsInFlight(s *scaleSide) int {
	n := 0
	rows := w.rows(s)
	for i := range rows {
		if workloadtypes.SurgeReplacementInFlight(&rows[i]) {
			n++
		}
	}
	return n
}

// Choosing which instances can update as the rollout partition changes.

// partitionValue reads an effective partition as a count; nil holds nothing.
func partitionValue(p *int32) int32 {
	if p == nil {
		return 0
	}
	return *p
}

// Repairing an instance while its rollout or configuration changes.

// The moments of a roll a configuration starts at.
const (
	momentIdle     = "idle"
	momentSettling = "settling"
	momentRotating = "rotating"
	momentDraining = "draining"
	momentLast     = "last"
	momentHeld     = "held"
	momentCanary   = "canary"
	momentPaused   = "paused"
)

var rollMoments = []string{momentIdle, momentSettling, momentRotating, momentDraining, momentLast, momentHeld, momentCanary, momentPaused}

// The stories this file adds to the idle model's.
const (
	storyRejected = "pod-rejected"
	storyOperator = "operator-actions"
)

// rollImagePrefix is the registry every image of the model is named under;
// a push move names the tag alone.
const rollImagePrefix = "registry.test/serving:"

// rollingUpdateFor is the Component's rolling update under strategy at a
// budget of 10 percent, rounded up: RecreatePod
// takes one Instance in ten out of serving and leaves the surge budget
// unset, SurgeThenDrain builds one in ten beside the fleet and leaves the
// unavailability budget unset. A partition above zero keeps that many
// Instances on the old version.
func rollingUpdateFor(strategy workloadtypes.UpdateStrategyType, partition int32) *workloadtypes.RollingUpdate {
	tenth := intstr.FromString("10%")
	rolling := &workloadtypes.RollingUpdate{MaxUnavailable: &tenth}
	if strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		rolling = &workloadtypes.RollingUpdate{MaxSurge: &tenth}
	}
	if partition > 0 {
		rolling.Partition = &partition
	}
	return rolling
}

// rollMemory is what a node remembers for the checks of this file: the
// world-level faults that stand until their clearing move, whether the
// registry has the broken image again, and the retry-record accounting.
type rollMemory struct {
	faults    map[string]bool
	imageBack bool
	charges   rollCharges
}

func newRollMemory() rollMemory {
	return rollMemory{faults: map[string]bool{}, charges: newRollCharges()}
}

func (m rollMemory) clone() rollMemory {
	return rollMemory{faults: cloneMap(m.faults), imageBack: m.imageBack, charges: m.charges.clone()}
}

// noteMove records which world-level fault a move raised or cleared. A
// fault that hits one pod (an exit, a delete, an eviction, a refusal, one
// pod the kubelet cannot start) is over once the engine rebuilds the pod,
// so it is not recorded; the broken images are read off the target.
func (m *rollMemory) noteMove(mv repairMove) {
	if m.faults == nil {
		m.faults = map[string]bool{}
	}
	switch {
	case mv.kind == "node-lost":
		m.faults["node"] = true
	case mv.kind == "node-back":
		delete(m.faults, "node")
	case mv.kind == "kubelet-back":
		delete(m.faults, "kubelet")
	case strings.HasPrefix(mv.kind, "kubelet-"):
		m.faults["kubelet"] = true
	case mv.kind == "no-room":
		m.faults["room"] = true
	case mv.kind == "room-back":
		delete(m.faults, "room")
	case mv.kind == "webhook-down":
		m.faults["webhook"] = true
	case mv.kind == "webhook-back":
		delete(m.faults, "webhook")
	case mv.kind == "waiting-all":
		m.faults["start"] = true
	case mv.kind == "recover-waiting":
		delete(m.faults, "start")
	case mv.kind == "image-back":
		m.imageBack = true
	}
}

// faultStanding reports whether something in the world still stops an
// Instance from serving by design: a lost node or kubelet, no room, the
// admission webhook down, every new pod held by the kubelet, a target
// image that cannot run (until the registry has the broken image again
// or the operator pushes a sound one), or the operator's pause.
func (w *repairWorld) faultStanding(n *repairNode, h *recoveryHarness) bool {
	if len(n.mem.roll.faults) > 0 || h.desired.Paused {
		return true
	}
	image := h.desired.PodSpec.Containers[0].Image
	switch image {
	case goodImage, fixedImage:
		return false
	case badImage:
		return !n.mem.roll.imageBack
	}
	return true
}

// start is the state a configuration's exploration begins at: the idle
// Component, or the Component at the configuration's moment of a roll.
func (w *repairWorld) start() *repairNode {
	if w.startNode == nil {
		if w.cfg.moment == "" || w.cfg.moment == momentIdle {
			w.startNode = w.root()
		} else {
			w.startNode = w.rootAt(w.cfg.moment)
		}
	}
	n := *w.startNode
	n.mem = w.startNode.mem.clone()
	n.found = append([]repairFinding(nil), w.startNode.found...)
	return &n
}

// rootAt plays a push on the idle Component and runs the engine to the
// named moment of the roll, where the exploration's faults then land.
func (w *repairWorld) rootAt(moment string) *repairNode {
	w.t.Helper()
	idle := w.root()
	h := w.restore(idle.snap)
	n := &repairNode{mem: idle.mem.clone()}
	forward := repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)}
	switch moment {
	case momentHeld:
		broken := repairMove{kind: "push", arg: strings.TrimPrefix(badImage, rollImagePrefix)}
		w.play(n, h, broken)
		n.mem.roll.noteMove(broken)
		w.runUntil(n, h, moment, func() bool {
			b := h.findBlock(h.target.Name)
			return b != nil && b.State == workloadtypes.RetryBlockHeld
		}, true)
	case momentCanary:
		w.setPartition(h, h.replicas-1)
		w.play(n, h, forward)
		w.runUntil(n, h, moment, func() bool { return w.rollReached(h, moment) }, false)
		w.settle(n, h)
	case momentPaused:
		w.play(n, h, forward)
		w.runUntil(n, h, moment, func() bool { return w.rollReached(h, momentRotating) || w.rollReached(h, momentSettling) }, false)
		h.desired.Paused = true
		w.settle(n, h)
	default:
		w.play(n, h, forward)
		w.runUntil(n, h, moment, func() bool { return w.rollReached(h, moment) }, false)
	}
	w.finish(n, h)
	return n
}

// runUntil runs passes until reached holds, up to the settle bound, and
// with tickTimers moves the clock to the next timer whenever the state
// stops changing on its own. A moment the roll never reaches is a wrong
// configuration, not a finding.
func (w *repairWorld) runUntil(n *repairNode, h *recoveryHarness, moment string, reached func() bool, tickTimers bool) {
	w.t.Helper()
	prev := ""
	for i := 0; i < 4*w.settlePasses; i++ {
		w.pass(n, h)
		if reached() {
			return
		}
		key := w.key(h)
		if tickTimers && key == prev {
			if timers := w.timers(h); len(timers) > 0 {
				stepPast(h, timers[0].at)
			}
		}
		prev = key
	}
	w.t.Fatalf("[%s] the roll never reached the %s moment; picture:\n%s", w.cfg, moment, w.picture(h))
}

// rollReached reads the moment of the roll off the rows: how many
// Instances are promoted on the target, how many have an attempt open,
// how many still serve the old version untouched, and whether an attempt
// is deleting its old pods. The last moment is the roll's last batch in
// flight with no untouched Instance left, one Instance or more wide as
// the budget allows. The canary step stands once every Instance the
// partition lets move is promoted and nothing is open.
func (w *repairWorld) rollReached(h *recoveryHarness, moment string) bool {
	rows := h.irStatuses()
	var promoted, open, old int32
	draining := false
	for _, s := range rows {
		switch {
		case s.Operation != nil && s.Operation.Type == workloadtypes.InstanceOperationUpdate:
			open++
			for _, pod := range podsOfEveryPhase(h, s.Index) {
				if pod.DeletionTimestamp != nil {
					draining = true
				}
			}
		case s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil && s.RunningRevision == h.target.Name:
			promoted++
		case s.Phase == workloadtypes.InstancePhaseReady && s.Operation == nil:
			old++
		}
	}
	switch moment {
	case momentSettling:
		return open > 0 && promoted == 0
	case momentRotating:
		return open > 0 && promoted > 0 && old > 0
	case momentDraining:
		return draining
	case momentLast:
		return open > 0 && old == 0 && promoted > 0
	case momentCanary:
		return open == 0 && promoted > 0 && promoted >= h.replicas-partitionOf(h)
	}
	return false
}

// podsOfEveryPhase is every pod object of Instance idx, the ones being
// deleted included.
func podsOfEveryPhase(h *recoveryHarness, idx int32) []*corev1.Pod {
	h.t.Helper()
	list := &corev1.PodList{}
	if err := h.c.List(h.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	var out []*corev1.Pod
	for i := range list.Items {
		if i2, ok := query.InstanceIdxFromLabels(&list.Items[i]); ok && i2 == idx {
			out = append(out, &list.Items[i])
		}
	}
	return out
}

// partitionOf is the partition the Component's rolling update holds, zero
// for none.
func partitionOf(h *recoveryHarness) int32 {
	strategy := h.lifecycle.UpdateStrategy
	if strategy == nil || strategy.RollingUpdate == nil || strategy.RollingUpdate.Partition == nil {
		return 0
	}
	return *strategy.RollingUpdate.Partition
}

// setPartition writes a partition into a copy of the Component's update
// strategy, so the branches that share the earlier strategy keep it, and
// renders the spec again.
func (w *repairWorld) setPartition(h *recoveryHarness, partition int32) {
	strategy := *h.lifecycle.UpdateStrategy
	rolling := workloadtypes.RollingUpdate{}
	if strategy.RollingUpdate != nil {
		rolling = *strategy.RollingUpdate
	}
	rolling.Partition = nil
	if partition > 0 {
		rolling.Partition = &partition
	}
	strategy.RollingUpdate = &rolling
	h.lifecycle.UpdateStrategy = &strategy
	w.retarget(h, h.target, h.desired.PodSpec.Containers[0].Image)
}

// rollMoves lists the moves this file adds: the kubelet refusing a pod,
// and the operator's actions beside a lost pod or an exiting runner.
func (w *repairWorld) rollMoves(h *recoveryHarness, all bool) []repairMove {
	var out []repairMove
	story := func(name string) bool { return all || w.cfg.story == name }
	delays := []int{0, 2}
	if all {
		delays = []int{0, 1, 2, 4}
	}
	targets := w.targets(h)
	if story(storyRejected) {
		for _, tgt := range targets {
			for _, after := range delays {
				for _, reason := range []string{"OutOfcpu", "UnexpectedAdmissionError"} {
					out = append(out, repairMove{kind: "reject", idx: tgt.idx, runner: tgt.runner, arg: reason, after: after})
				}
			}
		}
	}
	if story(storyOperator) && w.cfg.moment != "" {
		image := h.desired.PodSpec.Containers[0].Image
		if image != goodImage {
			out = append(out, repairMove{kind: "push", arg: strings.TrimPrefix(goodImage, rollImagePrefix)})
		}
		if image != fixedImage {
			out = append(out, repairMove{kind: "push", arg: strings.TrimPrefix(fixedImage, rollImagePrefix)})
		}
		out = append(out, repairMove{kind: "resize", arg: "+1"})
		if h.replicas > 1 {
			out = append(out, repairMove{kind: "resize", arg: "-1"})
		}
		switch {
		case partitionOf(h) > 0:
			out = append(out, repairMove{kind: "partition", arg: "clear"})
		case h.replicas > 1:
			out = append(out, repairMove{kind: "partition", arg: strconv.Itoa(int(h.replicas - 1))})
		}
		if h.desired.Paused {
			out = append(out, repairMove{kind: "resume"})
		} else {
			out = append(out, repairMove{kind: "pause"})
		}
		for _, tgt := range targets {
			for _, after := range delays {
				out = append(out, repairMove{kind: "delete", idx: tgt.idx, runner: tgt.runner, after: after})
				out = append(out, repairMove{kind: "exit", idx: tgt.idx, runner: tgt.runner, after: after})
			}
		}
	}
	return out
}

// playRollMove lands one of this file's moves; false for a move it does
// not know.
func (w *repairWorld) playRollMove(h *recoveryHarness, mv repairMove) bool {
	w.t.Helper()
	switch mv.kind {
	case "reject":
		pod := w.podFor(h, mv.idx, mv.runner)
		if pod == nil || pod.Status.Phase != corev1.PodRunning || pod.DeletionTimestamp != nil {
			return true
		}
		if h.rejected == nil {
			h.rejected = map[string]string{}
		}
		h.rejected[string(pod.UID)] = mv.arg
		h.reportRejected(pod, mv.arg)
	case "resize":
		delta, err := strconv.Atoi(mv.arg)
		if err != nil {
			w.t.Fatalf("resize %q: %v", mv.arg, err)
		}
		if h.replicas+int32(delta) < 1 {
			return true
		}
		h.replicas += int32(delta)
		w.retarget(h, h.target, h.desired.PodSpec.Containers[0].Image)
	case "partition":
		if mv.arg == "clear" {
			w.setPartition(h, 0)
			return true
		}
		partition, err := strconv.Atoi(mv.arg)
		if err != nil {
			w.t.Fatalf("partition %q: %v", mv.arg, err)
		}
		w.setPartition(h, int32(partition))
	case "pause":
		h.desired.Paused = true
	case "resume":
		h.desired.Paused = false
	default:
		return false
	}
	return true
}

// rollCharges is the retry-record accounting carried along a path: what
// each row and record read at the previous pass, and the charges and
// losses counted per revision since the start.
type rollCharges struct {
	primed    bool
	attempts  map[string]int32
	ops       map[int32]string
	opTargets map[int32]string
	failed    map[int32]bool
	records   map[int32]string
	charged   map[string]int
	lost      map[string]int
}

func newRollCharges() rollCharges {
	return rollCharges{attempts: map[string]int32{}, ops: map[int32]string{}, opTargets: map[int32]string{}, failed: map[int32]bool{}, records: map[int32]string{}, charged: map[string]int{}, lost: map[string]int{}}
}

func (c rollCharges) clone() rollCharges {
	return rollCharges{primed: c.primed, attempts: cloneMap(c.attempts), ops: cloneMap(c.ops), opTargets: cloneMap(c.opTargets),
		failed: cloneMap(c.failed), records: cloneMap(c.records), charged: cloneMap(c.charged), lost: cloneMap(c.lost)}
}

// failureIdentity names one recorded failure: the pod, the container, the
// reason and the time, which together change once per failure.
func failureIdentity(t *workloadtypes.InstanceTermination) string {
	if t == nil {
		return ""
	}
	return fmt.Sprintf("%s/%s/%s/%d", t.PodName, t.ContainerName, t.Reason, t.Time.Unix())
}

// observeCharges runs after every pass: a row whose attempt ended, that
// turned Failed, or that recorded a new failure counts one loss for the
// revisions it runs and targets; a record whose attempts rose counts
// that many charges for its revision. Charges beyond the losses are a
// record charged twice for one loss.
func (w *repairWorld) observeCharges(n *repairNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus) {
	c := &n.mem.roll.charges
	if c.attempts == nil {
		*c = newRollCharges()
	}
	seenRows := map[int32]bool{}
	for _, s := range rows {
		seenRows[s.Index] = true
		id, target := "", ""
		if s.Operation != nil {
			id, target = s.Operation.ID, s.Operation.TargetRevision
		}
		record := failureIdentity(s.LastFailure)
		if c.primed {
			ended := c.ops[s.Index] != "" && c.ops[s.Index] != id
			failed := !c.failed[s.Index] && s.Phase == workloadtypes.InstancePhaseFailed
			lost := record != "" && record != c.records[s.Index] && !waitReason(s.LastFailure.Reason)
			if ended || failed || lost {
				for _, rev := range []string{s.RunningRevision, s.TargetRevision, target, c.opTargets[s.Index]} {
					if rev != "" {
						c.lost[rev]++
					}
				}
			}
		}
		c.ops[s.Index], c.opTargets[s.Index], c.failed[s.Index], c.records[s.Index] = id, target, s.Phase == workloadtypes.InstancePhaseFailed, record
	}
	for idx := range c.ops {
		if !seenRows[idx] {
			delete(c.ops, idx)
			delete(c.opTargets, idx)
			delete(c.failed, idx)
			delete(c.records, idx)
		}
	}
	seen := map[string]bool{}
	for _, b := range h.blocks {
		rev := b.TargetRevision
		seen[rev] = true
		if c.primed && b.AttemptsStarted > c.attempts[rev] {
			c.charged[rev] += int(b.AttemptsStarted - c.attempts[rev])
		}
		c.attempts[rev] = b.AttemptsStarted
		if c.primed && c.charged[rev] > c.lost[rev] {
			n.found = append(n.found, repairFinding{class: "charged-twice",
				message: fmt.Sprintf("the retry record of %s was charged %d time(s) for %d loss(es) (now %s, %d attempts, reason %q)", w.short(rev), c.charged[rev], c.lost[rev], b.State, b.AttemptsStarted, b.Reason)})
			c.lost[rev] = c.charged[rev]
		}
	}
	for rev := range c.attempts {
		if !seen[rev] {
			delete(c.attempts, rev)
		}
	}
	c.primed = true
}

// knownFailedAheadOfCurrent is the class of the first finding of this
// model: an Instance the roll promoted onto the target revision before the
// roll completed (a canary step, or an early batch) whose pod then cannot
// start past the start grace. The crash-loop repair reads a held pod
// against the Component's current revision only, so it skips this pod,
// and the escalation writes the row Failed with no operation: no repair
// opens, nothing counts on the target's retry record, and the roll holds
// its budget on the Instance. The row follows its pod back to Ready once
// the kubelet can start it; nothing rebuilds it before that.
// TestRepair_ACanaryInstanceWhosePodCannotStartAfterPromotionIsFailedWithoutARepair
// holds the current reading and names the checks a change flips.
const knownFailedAheadOfCurrent = "known-promoted-ahead-of-current-failed-without-repair"

// failedAheadOfTheCurrentRevision reads the picture of knownFailedAheadOfCurrent
// off a row: Failed with no operation on the target revision, which is not
// yet the Component's current revision, with no retry record for it and a
// live pod of it held in a kubelet waiting state.
func (w *repairWorld) failedAheadOfTheCurrentRevision(h *recoveryHarness, s workloadtypes.InstanceStatus) bool {
	if s.Phase != workloadtypes.InstancePhaseFailed || s.Operation != nil || s.RunningRevision != h.target.Name || h.currentRevision == h.target.Name {
		return false
	}
	if h.findBlock(h.target.Name) != nil {
		return false
	}
	for _, pod := range h.podsOf(s.Index) {
		if len(pod.Status.ContainerStatuses) > 0 && pod.Status.ContainerStatuses[0].State.Waiting != nil {
			return true
		}
	}
	return false
}

// retriesSpent reports whether the retry record of a revision the row
// runs or targets, or of the Component's target, is Held: the engine owes
// the row nothing more until an operator releases the revision or pushes
// another.
func (w *repairWorld) retriesSpent(h *recoveryHarness, s workloadtypes.InstanceStatus) bool {
	revisions := []string{s.RunningRevision, s.TargetRevision, h.target.Name}
	if s.Operation != nil {
		revisions = append(revisions, s.Operation.TargetRevision)
	}
	for _, rev := range revisions {
		if b := h.findBlock(rev); rev != "" && b != nil && b.State == workloadtypes.RetryBlockHeld {
			return true
		}
	}
	return false
}

// podHeldByTheKubelet reports whether a live pod of the row's set, or of
// the replacement set its operation names, has a container the kubelet
// still holds in a waiting state it cannot leave on its own (an image it
// cannot pull, a crash loop): the engine stops on such a pod or follows
// it, and the row names the wait.
func (w *repairWorld) podHeldByTheKubelet(h *recoveryHarness, s workloadtypes.InstanceStatus) bool {
	indices := []int32{s.Index}
	if s.Operation != nil && s.Operation.SurgeIndex != nil {
		indices = append(indices, *s.Operation.SurgeIndex)
	}
	for _, idx := range indices {
		for _, pod := range h.podsOf(idx) {
			for _, cs := range pod.Status.ContainerStatuses {
				if waiting := cs.State.Waiting; waiting != nil && waiting.Reason != "" && waiting.Reason != "ContainerCreating" && waiting.Reason != "PodInitializing" {
					return true
				}
			}
		}
	}
	return false
}

// anyPodHeldByTheKubelet reports whether the kubelet holds a pod of any
// row of the Component.
func (w *repairWorld) anyPodHeldByTheKubelet(h *recoveryHarness, rows []workloadtypes.InstanceStatus) bool {
	for _, s := range rows {
		if w.podHeldByTheKubelet(h, s) {
			return true
		}
	}
	return false
}

// attemptWaitsUnderThePause reports whether the row of Instance idx
// carries an attempt while the operator's pause stands: a repair or an
// update that stopped under the pause, with a pod of its set gone or
// terminal, goes on once the operator resumes and names nothing before.
func (w *repairWorld) attemptWaitsUnderThePause(h *recoveryHarness, idx int32) bool {
	if !h.desired.Paused {
		return false
	}
	s := h.instance(idx)
	return s != nil && s.Operation != nil
}

// waitsBehindAHeldPod names the wait of an Instance that does not serve
// while a roll is open and the kubelet holds a pod somewhere in the
// Component: the roll stops on the held pod (a surge pair that ended on it, or an
// Instance it cannot reach) and the repairs of the Instances still on the
// old revision yield to the roll, so every Instance behind it waits until
// the kubelet starts the pod. The engine publishes no hold for it.
func (w *repairWorld) waitsBehindAHeldPod(h *recoveryHarness, idx int32) bool {
	if h.currentRevision == h.target.Name {
		return false
	}
	return w.anyPodHeldByTheKubelet(h, h.irStatuses())
}

// knownStates maps every Instance whose picture is a known class of this
// file to that class, and reports whether the roll's hold names one of
// them: the other rows the hold queues wait behind a known state, not on
// a gap of their own.
func (w *repairWorld) knownStates(n *repairNode, h *recoveryHarness, rows []workloadtypes.InstanceStatus) (map[int32]string, bool) {
	known := map[int32]string{}
	holdNamesKnown := false
	for _, s := range rows {
		switch {
		case w.failedAheadOfTheCurrentRevision(h, s):
			known[s.Index] = knownFailedAheadOfCurrent
		default:
			continue
		}
		if strings.HasPrefix(w.named(n, h, s), "hold:") {
			holdNamesKnown = true
		}
	}
	return known, holdNamesKnown
}

// checkFaultsCleared reads a settled state once no fault stands in the
// world. The known classes are read first, as pictures. Then, unless the
// kubelet still holds a pod of the Component (the engine stops on such a
// pod or follows it, and the recover move clears it), every Instance
// serves whole or its retries are spent; anything else is a class that
// fails the test, named by what the row shows.
func (w *repairWorld) checkFaultsCleared(n *repairNode, h *recoveryHarness) {
	if w.faultStanding(n, h) {
		return
	}
	rows := h.irStatuses()
	known, holdNamesKnown := w.knownStates(n, h, rows)
	for _, s := range rows {
		named := w.named(n, h, s)
		switch known[s.Index] {
		case knownFailedAheadOfCurrent:
			n.found = append(n.found, repairFinding{class: knownFailedAheadOfCurrent,
				message: fmt.Sprintf("Instance %d was promoted onto %s before the roll completed; its pod could not start and the row was written Failed with no repair, no attempt and no retry record (%s)", s.Index, w.short(s.RunningRevision), named)})
		}
	}
	if w.anyPodHeldByTheKubelet(h, rows) {
		return
	}
	for _, s := range rows {
		if _, ok := known[s.Index]; ok || (s.Phase == workloadtypes.InstancePhaseReady && w.servingSet(h, s.Index)) {
			continue
		}
		named := w.named(n, h, s)
		if w.retriesSpent(h, s) {
			n.found = append(n.found, repairFinding{class: "known-retries-spent",
				message: fmt.Sprintf("Instance %d does not serve and the retries of its revision are spent (%s)", s.Index, named)})
			continue
		}
		if holdNamesKnown && strings.HasPrefix(named, "hold:") {
			n.found = append(n.found, repairFinding{class: "known-held-behind-a-known-instance",
				message: fmt.Sprintf("Instance %d (%s on %s) waits on the roll's hold, which names an Instance in a known state (%s)", s.Index, s.Phase, w.short(s.RunningRevision), named)})
			continue
		}
		class := "repair-never-starts"
		switch {
		case s.Operation != nil && s.Operation.Waiting != "":
			class = "wait-never-ends"
		case s.Phase == workloadtypes.InstancePhaseFailed:
			class = "failed-never-starts-again"
		case s.Operation != nil:
			class = "attempt-never-ends"
		}
		n.found = append(n.found, repairFinding{class: class,
			message: fmt.Sprintf("Instance %d (%s on %s) does not serve after every fault cleared; the state names %q, no deadline or grace is left to run", s.Index, s.Phase, w.short(s.RunningRevision), named)})
	}
}

// rollConfigs lists the configurations of this file: the reference
// shapes at every moment under both strategies, and a seeded sample over
// gangs of one to eight pods. The bounded mode takes one story per
// strategy and moment; the full mode takes them all.
func rollConfigs(full bool) []repairConfig {
	chart := repairKnobs{deadlines: "chart", tries: 3}
	short := repairKnobs{deadlines: "short", tries: 2, shortDelays: true, forceDelete: true}
	recreate, none := v1beta1.InstanceRestartPolicyRecreateInstance, v1beta1.InstanceRestartPolicyNone
	strategies := []workloadtypes.UpdateStrategyType{workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain}
	stories := []string{storyLost, storyNode, storyExit, storyRejected, storyWaiting, storyOperator}
	shapes := []repairShape{{8, 1}, {4, 2}, {4, 4}}
	var out []repairConfig
	i := 0
	for _, strategy := range strategies {
		for _, moment := range rollMoments {
			if full {
				for _, shape := range shapes {
					for _, story := range stories {
						out = append(out, repairConfig{shape: shape, policy: recreate, knobs: chart, story: story, moment: moment, strategy: strategy})
					}
				}
				continue
			}
			out = append(out, repairConfig{shape: shapes[i%len(shapes)], policy: recreate, knobs: chart, story: stories[i%len(stories)], moment: moment, strategy: strategy})
			i++
		}
	}
	rng := rand.New(rand.NewSource(20261102))
	sample := 8
	if full {
		sample = 64
	}
	for k := 0; k < sample; k++ {
		shape := repairShape{instances: []int32{4, 8, 12, 16}[rng.Intn(4)], pods: int32(1 + rng.Intn(8))}
		policy := recreate
		if rng.Intn(4) == 0 {
			policy = none
		}
		knobs := chart
		if rng.Intn(2) == 0 {
			knobs = short
		}
		out = append(out, repairConfig{shape: shape, policy: policy, knobs: knobs, story: stories[rng.Intn(len(stories))],
			moment: rollMoments[rng.Intn(len(rollMoments))], strategy: strategies[rng.Intn(len(strategies))]})
	}
	return out
}

// Starting work when a crash and another request reach the same pass.

// The version must reach Held at the configured attempt count, with every retry starting on time.
func requireHeldAfterTheSchedule(t *testing.T, w *crashLoopWorld, n *crashNode, h *recoveryHarness, tries int32) {
	t.Helper()
	left, early, held := w.runUntilEarlyAttemptOrHeld(n, h)
	if early {
		t.Fatalf("the record read an attempt in progress %s before its retry time; picture:\n%s", left, w.picture(h))
	}
	block := h.findBlock(n.mem.crashRev)
	if !held || block == nil || block.AttemptsStarted != tries {
		t.Fatalf("the version must be held after %d attempts; record %+v; picture:\n%s", tries, block, w.picture(h))
	}
	noFailingClass(t, n, "on the way to Held")
}

// Changing the instance count during a rollout.

// chartReplicaDefaults supplies the minimum for a follower that omits its own.
var chartReplicaDefaults = autoscaler.Defaults{MinReplicas: ptr.To(1)}

const (
	scaleRollFullEnv = "OME_SCALE_ROLL_HUNT"
	scaleRollOnlyEnv = "OME_SCALE_ROLL_HUNT_ONLY"
	// scaleRollBudget is the budget every side rolls on: ten percent on
	// the budget its strategy uses, surge or unavailability.
	scaleRollBudget = "10%"
	// scaleRollTolerance is the ratio tolerance the model uses.
	scaleRollTolerance = int32(20)
	// scaleRollKeepRatioTolerance is the chart's default tolerance, which
	// keepRatio plans batches to when the group names none.
	scaleRollKeepRatioTolerance = int32(5)
	// scaleRollThirdImage is the image of a second push during a roll.
	scaleRollThirdImage = "registry.test/serving:v3"
	// scaleRollSettleTicks and scaleRollSettleSpan are how long a state
	// must stand unchanged to read as settled while the roll is open: two
	// ticks and the longest wait the engine keeps without asking for a
	// requeue (the force-delete threshold and its slack). A complete roll
	// settles in one tick.
	scaleRollSettleTicks = 2
	scaleRollSettleSpan  = scaleRollNodeUnreachable + scaleRollOverdueSlack + time.Minute
	// scaleRollReadyType is the replica's Ready condition the Sequential
	// gate reads a member's finish time from.
	scaleRollReadyType = "Ready"
	// scaleRollOverdueSlack and scaleRollNodeUnreachable are the force
	// delete values the chart's lifecycle block documents, so a lost node
	// is cleared by the engine and the roll goes on past it.
	scaleRollOverdueSlack    = 2 * time.Minute
	scaleRollNodeUnreachable = 5 * time.Minute
	// scaleRollPodsPerNode sizes a side's node pool: a lost node takes
	// about this many pods with it.
	scaleRollPodsPerNode = 4
)

// scaleShape is a reference shape: prefill and decode Instance counts and
// the pods each Instance runs (one, or a leader with workers). A decode
// count of zero is an engine-only service: one Component, no pair.
type scaleShape struct {
	prefill, decode, pods int32
}

func (s scaleShape) String() string {
	counts := fmt.Sprintf("%d:%d", s.prefill, s.decode)
	if s.decode == 0 {
		counts = fmt.Sprintf("engine%d", s.prefill)
	}
	if s.pods > 1 {
		return fmt.Sprintf("%sx%d", counts, s.pods)
	}
	return counts
}

// scaleSettings are the operator's rollout settings for one configuration.
type scaleSettings struct {
	prefill, decode workloadtypes.UpdateStrategyType
	// maintainRatio turns the group's ratio rule on at the production
	// tolerance.
	maintainRatio bool
	// keepRatio plans both sides' batches together.
	keepRatio bool
	// firstSide names the side that moves first inside every batch.
	firstSide v1beta1.ComponentType
	// partition is the operator's partition on the prefill side at the
	// push; zero for none.
	partition int32
	// decodePartition is the operator's partition on the decode side at
	// the push; zero for none.
	decodePartition int32
	// canary rolls the pair as a canary unit stepping 25 then 100 percent.
	canary bool
	// policy makes the decoder follow the engine at the shape's ratio.
	policy bool
	// followerMax declares a maxReplicas on the follower at twice its count.
	followerMax bool
	// router adds a router of two Instances to the group.
	router bool
	// sequential rolls the pair as a Sequential chain, the decoder first.
	sequential bool
	// blueGreen rolls the members as one blueGreen group.
	blueGreen bool
	// budget is the share of each side its strategy moves at once, on
	// the count its strategy uses; empty means scaleRollBudget.
	budget string
}

func strategyShort(s workloadtypes.UpdateStrategyType) string {
	switch s {
	case workloadtypes.UpdateStrategySurgeThenDrain:
		return "surge"
	case workloadtypes.UpdateStrategyInPlaceIfPossible:
		return "inplace"
	case workloadtypes.UpdateStrategyInPlaceOnly:
		return "inplaceonly"
	}
	return "recreate"
}

func (s scaleSettings) String() string {
	parts := []string{strategyShort(s.prefill) + "/" + strategyShort(s.decode)}
	if s.maintainRatio {
		parts = append(parts, "ratio")
	}
	if s.keepRatio {
		parts = append(parts, "keepratio")
	}
	if s.firstSide != "" {
		parts = append(parts, "first="+string(s.firstSide))
	}
	if s.partition > 0 {
		parts = append(parts, fmt.Sprintf("partition=%d", s.partition))
	}
	if s.decodePartition > 0 {
		parts = append(parts, fmt.Sprintf("decode-partition=%d", s.decodePartition))
	}
	if s.canary {
		parts = append(parts, "canary")
	}
	if s.policy {
		parts = append(parts, "policy")
		if s.followerMax {
			parts = append(parts, "followermax")
		}
	}
	if s.router {
		parts = append(parts, "router")
	}
	if s.sequential {
		parts = append(parts, "sequential")
	}
	if s.blueGreen {
		parts = append(parts, "bluegreen")
	}
	if s.budget != "" {
		parts = append(parts, "budget="+s.budget)
	}
	return strings.Join(parts, "+")
}

// budgetText is the budget a configuration's sides roll on.
func (s scaleSettings) budgetText() string {
	if s.budget != "" {
		return s.budget
	}
	return scaleRollBudget
}

// scaleConfig is one configuration the model explores.
type scaleConfig struct {
	shape    scaleShape
	settings scaleSettings
}

func (c scaleConfig) String() string { return c.shape.String() + "/" + c.settings.String() }

// scaleMoment is where in the roll a move lands.
type scaleMoment uint8

const (
	scaleAtIdle scaleMoment = iota
	scaleAtSettling
	scaleAtRotating
	scaleAtDraining
	scaleAtLast
	scaleAtHeld
	scaleAtCanaryStep
)

var scaleMomentNames = [...]string{"idle", "settling", "rotating", "draining", "last", "held", "canary-step"}

func (m scaleMoment) String() string { return scaleMomentNames[m] }

// scaleMoveKind is what the operator or the world does at a moment.
type scaleMoveKind uint8

const (
	moveScale           scaleMoveKind = iota // one side's count moves by delta
	moveScaleBoth                            // both sides move by delta
	moveScaleRatio                           // the prefill side moves by delta and the decode side by delta2
	moveAnchorScale                          // the anchor of the scaling policy moves by delta; the follower follows
	movePartition                            // the operator's partition on a side becomes delta
	movePartitionTwice                       // the operator's partition on a side becomes delta, then delta2 once the roll settles
	movePolicyAdd                            // a scaling policy is added
	movePolicyEdit                           // the policy's ratio is changed
	movePolicyRemove                         // the policy is removed
	moveRatioRuleAdd                         // the group's ratio rule is added
	moveRatioRuleRemove                      // the group's ratio rule is removed
	movePause                                // the rollout is paused
	moveResume                               // the rollout is resumed
	moveRollBack                             // version 1 is pushed again
	movePush                                 // a third version is pushed
	moveLosePod                              // a pod of Instance index on a side is lost
	moveLoseNode                             // the node under a pod of Instance index on a side stops reporting, with every pod on it
	moveLoseMember                           // a worker of gang index on a side is lost
	moveCanaryPromote                        // the canary's step counter moves past its last step
	moveStrategy                             // a side's update strategy becomes strategy, its budgets written as budgets say
	moveStrategyTwice                        // a side's update strategy becomes strategy, then strategy2 once the roll settles
	moveBudget                               // a side's own maxSurge and maxUnavailable become budgets
	moveGroupBudget                          // the rolling group's maxSurge and maxUnavailable become text
)

var scaleMoveKindNames = [...]string{"scale", "scale-both", "scale-ratio", "anchor-scale", "partition", "partition-twice", "policy-add", "policy-edit", "policy-remove", "ratio-rule-add", "ratio-rule-remove", "pause", "resume", "roll-back", "push", "lose-pod", "lose-node", "lose-member", "canary-promote", "strategy", "strategy-twice", "budget", "group-budget"}

func (k scaleMoveKind) String() string { return scaleMoveKindNames[k] }

// scaleMove is one move at one moment.
type scaleMove struct {
	kind   scaleMoveKind
	side   int
	delta  int32
	delta2 int32
	index  int32
	// strategy and strategy2 are the strategies a strategy move writes on
	// the side, budgets the side's own maxSurge and maxUnavailable a
	// strategy or budget move writes, and text the rolling group's budget
	// a group budget move writes.
	strategy  workloadtypes.UpdateStrategyType
	strategy2 workloadtypes.UpdateStrategyType
	budgets   scaleRolling
	text      string
}

func (m scaleMove) String() string {
	switch m.kind {
	case moveScale:
		return fmt.Sprintf("scale side %d by %+d", m.side, m.delta)
	case moveScaleBoth:
		return fmt.Sprintf("scale both sides by %+d", m.delta)
	case moveScaleRatio:
		return fmt.Sprintf("scale prefill by %+d and decode by %+d", m.delta, m.delta2)
	case moveAnchorScale:
		return fmt.Sprintf("scale the anchor by %+d", m.delta)
	case movePartition:
		return fmt.Sprintf("partition side %d to %d", m.side, m.delta)
	case movePartitionTwice:
		return fmt.Sprintf("partition side %d to %d, then to %d once the roll settles", m.side, m.delta, m.delta2)
	case moveLosePod, moveLoseNode, moveLoseMember:
		return fmt.Sprintf("%s side %d index %d", m.kind, m.side, m.index)
	case moveStrategy:
		return fmt.Sprintf("strategy of side %d to %s with %s", m.side, strategyShort(m.strategy), m.budgets)
	case moveStrategyTwice:
		return fmt.Sprintf("strategy of side %d to %s with %s, then to %s once the roll settles", m.side, strategyShort(m.strategy), m.budgets, strategyShort(m.strategy2))
	case moveBudget:
		return fmt.Sprintf("budgets of side %d to %s", m.side, m.budgets)
	case moveGroupBudget:
		return fmt.Sprintf("group budgets to %s", m.text)
	}
	return m.kind.String()
}

// scaleFinding is one broken invariant at one state.
type scaleFinding struct {
	class   string
	message string
	// path is the moment and the moves that led to the state.
	path  string
	state string
}

// scaleSide is one Component of the service under exploration: its
// engine loop on the recovery harness, and the spec the operator wrote
// for it.
type scaleSide struct {
	comp     workloadtypes.ComponentType
	h        *recoveryHarness
	strategy workloadtypes.UpdateStrategyType
	// image is the image the spec names now; its revision is the target.
	image string
	// paused is the rollout pause as the projector writes it.
	paused bool
	// partition is the operator's partition on this side; zero for none.
	partition int32
	// rolling is the side's own maxSurge and maxUnavailable as the operator
	// last wrote them; unwritten, the configuration's budget stands on the
	// field the strategy uses.
	rolling scaleRolling
	// stable is the revision every Instance of this side ran when the run
	// opened, kept across pushes until a roll completes: a push back to it
	// while an Instance still runs another revision takes the roll back.
	stable string
	// revisions maps an image to the ControllerRevision minted for it.
	revisions map[string]*appsv1.ControllerRevision
}

func (s *scaleSide) component() v1beta1.ComponentType { return v1beta1.ComponentType(s.comp) }

// scaleWorld is the service under exploration: its sides, the service
// object the gates read, one clock for every loop, and what the run has
// found so far.
type scaleWorld struct {
	t        *testing.T
	cfg      scaleConfig
	ctx      context.Context
	clk      *clocktesting.FakeClock
	sides    []*scaleSide
	isvc     *v1beta1.InferenceService
	defaults coordination.GroupDefaults
	policy   *v1beta1.ScalingPolicy
	// maintainRatio is the group's ratio rule as the spec reads now.
	maintainRatio bool
	// canaryStep is the canary's current step while its record stands; -1
	// when none does: no canary group, or the record ended under a push
	// the operator took back.
	canaryStep int32
	// scaled is set once a move changed a side's count in this run;
	// startedAtScale keeps, per side, the Instances that had moved toward
	// the target when the last scale landed, so a wider version mix can be
	// told apart by its cause.
	scaled         bool
	startedAtScale map[*scaleSide]map[int32]bool
	indicesAtScale map[*scaleSide][]int32
	// path names the moment and the moves of this run.
	path []string

	// checking is off while the fleet first comes up on version 1.
	checking bool
	// waiting is the longest wait a pass of the last tick asked for: above
	// the cadences, an engine timer is still to run and the state is not
	// settled however still it looks.
	waiting time.Duration
	// unchanged counts the ticks the state has stood still; the clock then
	// moves by the full step, so a wait the engine keeps without asking
	// for a requeue elapses in a few ticks.
	unchanged int
	// replicas caches each side's decorated replica for one gate consult,
	// which reads it several times; consult counts the consults.
	replicas map[*scaleSide]*v1beta1.InferenceReplica
	consult  int
	cachedAt map[*scaleSide]int
	// builtOn counts the Instances the create pass built in this run by
	// the revision it chose; builtSeen keeps each build counted once.
	builtOn   map[string]int
	builtSeen map[string]struct{}
	// surging keeps, per side, the sources whose replacement was coming up
	// at the last check: a scale-down keeps such a source until its surge
	// finishes.
	surging map[*scaleSide]map[int32]struct{}
	// belowCount counts, per side, the checks in a row a side has stood
	// below its count: a scale-up is built at once, by a Sequential
	// chain's waiting member too.
	belowCount map[*scaleSide]int
	// faulted keeps, per side, the Instances a fault of this run took
	// pods from: a rebuild of one on the target is a start the batch plan
	// never made, which the version-mix reader names as its own class.
	faulted map[*scaleSide]map[int32]bool
	// moves, when set, lists the moves a hunt tries from a moment in place
	// of the scaling hunt's lists; moreChecks runs after the per-tick
	// checks and endChecks at every complete settled end, when set.
	moves      func(m scaleMoment, full bool) []scaleMove
	moreChecks func()
	endChecks  func()
	// openAttempts, when set, is told which side an edit of the strategy
	// or the budgets is about to land on, before it lands; pastBudget,
	// when set, is how many attempts beyond a side's budget a hunt allows
	// in flight on the budget kind named (surge or unavailability): the
	// attempts open when the budget was lowered, which the engine lets
	// finish.
	openAttempts func(s *scaleSide)
	pastBudget   func(s *scaleSide, surge bool, budget int32) int32
	// endClass, when set, may give a settled end that is not complete a
	// more exact class than the shape of its holds: a hunt names the
	// pictures it knows so every other picture of the same shape still
	// fails.
	endClass func(class string) string
	// tickBudget, when set, is the most ticks one configuration may spend
	// in place of scaleTickBudget.
	tickBudget int

	gateCalls, passes, ticks, probes, skipped int
	seen                                      map[string]struct{}
	findings                                  map[string]scaleFinding
	counts                                    map[string]int
}

func newScaleWorld(t *testing.T, cfg scaleConfig) *scaleWorld {
	t.Helper()
	w := &scaleWorld{
		t:             t,
		cfg:           cfg,
		ctx:           logr.NewContext(context.Background(), logr.Discard()),
		clk:           clocktesting.NewFakeClock(time.Now().Truncate(time.Second)), // status timestamps round-trip at second precision
		maintainRatio: cfg.settings.maintainRatio,
		canaryStep:    -1,
		seen:          map[string]struct{}{},
		findings:      map[string]scaleFinding{},
		counts:        map[string]int{},
		builtOn:       map[string]int{},
		builtSeen:     map[string]struct{}{},
		surging:       map[*scaleSide]map[int32]struct{}{},
		belowCount:    map[*scaleSide]int{},
		faulted:       map[*scaleSide]map[int32]bool{},
		replicas:      map[*scaleSide]*v1beta1.InferenceReplica{},
		cachedAt:      map[*scaleSide]int{},
	}
	w.addSide(workloadtypes.ComponentEngine, cfg.shape.prefill, cfg.settings.prefill, cfg.shape.pods)
	if cfg.shape.decode > 0 {
		w.addSide(workloadtypes.ComponentDecoder, cfg.shape.decode, cfg.settings.decode, cfg.shape.pods)
	}
	if cfg.settings.router {
		w.addSide(workloadtypes.ComponentRouter, 2, workloadtypes.UpdateStrategyRecreatePod, 1)
	}
	w.sides[0].partition = cfg.settings.partition
	if d := w.decode(); d != nil {
		d.partition = cfg.settings.decodePartition
	}
	w.defaults = coordination.GroupDefaults{PrefillDecode: coordination.PrefillDecodeRules{KeepRatio: cfg.settings.keepRatio, FirstSide: cfg.settings.firstSide}}
	if cfg.settings.keepRatio {
		w.defaults.RatioTolerancePercent = ptr.To(scaleRollKeepRatioTolerance)
	}
	if cfg.settings.canary {
		w.canaryStep = 0
	}
	w.isvc = w.service()
	if cfg.settings.policy {
		w.setPolicy(ptr.To(w.shapeRatio()))
	}
	w.recordPlan()
	for _, s := range w.sides {
		w.wire(s)
		w.render(s)
	}
	return w
}

// addSide builds one Component's loop: a harness on the shared clock with
// the gang size and count the shape names.
func (w *scaleWorld) addSide(comp workloadtypes.ComponentType, count int32, strategy workloadtypes.UpdateStrategyType, pods int32) {
	w.t.Helper()
	h := newComponentRecoveryHarness(w.t, pods > 1, "main", comp)
	h.ctx = logr.NewContext(context.Background(), logr.Discard())
	h.clk = w.clk
	h.workers = pods - 1
	h.replicas = count
	h.atomicStatus = true
	h.podGrace = scaleRollLeastStep
	h.forceDelete = &workloadtypes.ForceDeletePolicy{OverdueSlack: scaleRollOverdueSlack, NodeUnreachableThreshold: scaleRollNodeUnreachable}
	nodes := make([]string, 0, int(count*pods)/scaleRollPodsPerNode+2)
	for i := 0; i < cap(nodes); i++ {
		nodes = append(nodes, fmt.Sprintf("%s-node-%d", comp, i))
	}
	h.useNodes(nodes...)
	w.sides = append(w.sides, &scaleSide{
		comp:      comp,
		h:         h,
		strategy:  strategy,
		image:     goodImage,
		revisions: map[string]*appsv1.ControllerRevision{goodImage: h.revV1, badImage: h.revBad, fixedImage: h.revFixed},
	})
}

func (w *scaleWorld) prefill() *scaleSide { return w.sides[0] }

// decode is the decoder side, nil on an engine-only service.
func (w *scaleWorld) decode() *scaleSide {
	for _, s := range w.sides {
		if s.comp == workloadtypes.ComponentDecoder {
			return s
		}
	}
	return nil
}

// bounds is a Component's declared replica bounds on the service: a
// minimum of one and, when max is positive, a maximum.
func scaleBounds(max int32) v1beta1.ComponentExtensionSpec {
	out := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}
	if max > 0 {
		out.MaxReplicas = int(max)
	}
	return out
}

// service is the InferenceService the gates and the scaling coordinator
// read: the Components with their bounds, the rollout groups the settings
// name, and the canary's step while one runs.
func (w *scaleWorld) service() *v1beta1.InferenceService {
	settings := w.cfg.settings
	shape := w.cfg.shape
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: recoveryOwner, Namespace: recoveryNS, UID: "uid-1", Generation: 1}}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: scaleBounds(2 * shape.prefill)}
	pair := []v1beta1.ComponentType{v1beta1.EngineComponent}
	if shape.decode > 0 {
		followerMax := int32(0)
		if settings.followerMax {
			followerMax = 2 * shape.decode
		}
		isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: scaleBounds(followerMax)}
		pair = append(pair, v1beta1.DecoderComponent)
	}
	members := append([]v1beta1.ComponentType(nil), pair...)
	if settings.router {
		isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: scaleBounds(4)}
		members = append(members, v1beta1.RouterComponent)
	}
	var groups []v1beta1.RolloutGroup
	switch {
	case settings.blueGreen:
		groups = []v1beta1.RolloutGroup{{Components: members, BlueGreen: &v1beta1.GroupBlueGreen{}}}
	case settings.canary:
		groups = []v1beta1.RolloutGroup{{Components: pair, Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("25%"), Traffic: 25},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}}}}
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
			v1beta1.EngineComponent: {RolloutPhase: v1beta1.RolloutPhaseCanarying, Canary: &v1beta1.CanaryStatus{CurrentStep: 0}},
		}
	case settings.sequential:
		groups = []v1beta1.RolloutGroup{
			{Components: []v1beta1.ComponentType{v1beta1.DecoderComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
			{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
		}
	default:
		groups = []v1beta1.RolloutGroup{{Components: members, RollingUpdate: &v1beta1.GroupRollingUpdate{}}}
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: groups}
	w.applyRatioRule(isvc)
	return isvc
}

// applyRatioRule writes the group's ratio rule as the spec reads now.
func (w *scaleWorld) applyRatioRule(isvc *v1beta1.InferenceService) {
	group := &isvc.Spec.Rollout.Groups[0]
	group.MaintainRatio = nil
	if w.maintainRatio && group.RollingUpdate != nil {
		group.MaintainRatio = &v1beta1.MaintainRatio{Tolerance: ptr.To(scaleRollTolerance)}
	}
}

// recordPlan records the run's plan on the service, as the run layer does when
// a push opens a run: the gates read the recorded groups, not the live spec.
func (w *scaleWorld) recordPlan() {
	groups := make([]v1beta1.RolloutRunGroup, 0, len(w.isvc.Spec.Rollout.Groups))
	for i := range w.isvc.Spec.Rollout.Groups {
		groups = append(groups, v1beta1.RolloutRunGroup{Source: v1beta1.RolloutPlanSourceInline, Group: *w.isvc.Spec.Rollout.Groups[i].DeepCopy()})
	}
	w.isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "run",
		OpenedAt: metav1.NewTime(w.clk.Now()),
		Plan:     v1beta1.RolloutRunPlan{Groups: groups},
	}}
	w.recordRatioReference()
}

// recordedRatioRule reports whether the run's recorded plan carries the ratio rule.
func (w *scaleWorld) recordedRatioRule() bool {
	run := w.isvc.Status.Rollout.ActiveRun
	return len(run.Plan.Groups) > 0 && run.Plan.Groups[0].Group.MaintainRatio != nil
}

// desiredCounts is the count each side's spec asks for now.
func (w *scaleWorld) desiredCounts() map[v1beta1.ComponentType]int32 {
	out := map[v1beta1.ComponentType]int32{}
	for _, s := range w.sides {
		out[s.component()] = s.h.replicas
	}
	return out
}

// recordRatioReference writes the ratio reference the service pass records
// from the counts the spec asks for, while the recorded plan carries the rule.
func (w *scaleWorld) recordRatioReference() {
	if !w.recordedRatioRule() {
		w.isvc.Status.RolloutCoordination = nil
		return
	}
	group := w.isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group
	w.isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name:          "0",
		Components:    group.Components,
		Policy:        v1beta1.CoordinationPolicyRollingUpdate,
		ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: coordination.SnapshotOriginal(w.desiredCounts())},
	}}}
}

// shapeRatio is the largest three-decimal ratio under which the decoder's
// count follows the engine's at the shape's own counts.
func (w *scaleWorld) shapeRatio() resource.Quantity {
	milli := int64(w.cfg.shape.decode) * 1000 / int64(w.cfg.shape.prefill)
	return *resource.NewMilliQuantity(milli, resource.DecimalSI)
}

// setPolicy writes a proportional policy (the decoder follows the engine at
// ratio) on the service, or removes it when ratio is nil.
func (w *scaleWorld) setPolicy(ratio *resource.Quantity) {
	if ratio == nil {
		w.policy = nil
		w.isvc.Spec.ScalingPolicy = nil
		return
	}
	w.policy = &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent,
		Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: *ratio},
	}}
	w.isvc.Spec.ScalingPolicy = w.policy.DeepCopy()
}

// policyComponents are the component specs and modes the scaling
// coordinator resolves a policy against.
func (w *scaleWorld) policyComponents() (map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec, map[v1beta1.ComponentType]constants.DeploymentModeType) {
	components := map[v1beta1.ComponentType]*v1beta1.ComponentExtensionSpec{
		v1beta1.EngineComponent: &w.isvc.Spec.Engine.ComponentExtensionSpec,
	}
	if w.isvc.Spec.Decoder != nil {
		components[v1beta1.DecoderComponent] = &w.isvc.Spec.Decoder.ComponentExtensionSpec
	}
	if w.isvc.Spec.Router != nil {
		components[v1beta1.RouterComponent] = &w.isvc.Spec.Router.ComponentExtensionSpec
	}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{}
	for c := range components {
		modes[c] = constants.OMENative
	}
	return components, modes
}

// wire installs the coordination gates on a side's loop the way the
// replica adapter does: the start-time gate, the plan gate and the
// drain-time pairing gate, every one reading the live picture of the
// whole service.
func (w *scaleWorld) wire(s *scaleSide) {
	comp := s.component()
	s.h.gate = func(index int32, from string, strategy workloadtypes.UpdateStrategyType, inFlight workloadtypes.InFlightStarts) (bool, workloadtypes.RolloutHoldGate, string) {
		w.gateCalls++
		w.consult++
		allowed, gate, reason := coordination.EvaluateInstanceUpdateGate(w.ctx, w.reader(), w.isvc, comp, &index, from, s.h.target, nil, w.defaults, strategy, inFlight.Surge, inFlight.Unavailable, nil)
		return allowed, workloadtypes.RolloutHoldGate(gate), reason
	}
	s.h.planGate = func() (bool, workloadtypes.RolloutHoldGate, string) {
		allowed, gate, reason := coordination.EvaluatePlanGate(w.isvc, comp)
		return allowed, workloadtypes.RolloutHoldGate(gate), reason
	}
	s.h.drainGate = func(sourcePods []string) (bool, workloadtypes.RolloutHoldGate, string) {
		w.gateCalls++
		w.consult++
		allowed, gate, reason := coordination.EvaluatePairingDrain(w.ctx, w.reader(), w.isvc, comp, s.h.target, w.defaults, sourcePods)
		return allowed, workloadtypes.RolloutHoldGate(gate), reason
	}
}

// render writes a side's spec into its loop: the strategy on the
// configuration's budget, the operator's partition, the target revision
// of the image the spec names, the pause, and the partition a canary
// step projects.
func (w *scaleWorld) render(s *scaleSide) {
	w.t.Helper()
	rolling := w.rollingUpdateOf(s)
	if s.partition > 0 {
		rolling.Partition = ptr.To(s.partition)
	}
	s.h.lifecycle.UpdateStrategy = &workloadtypes.UpdateStrategy{Type: s.strategy, RollingUpdate: rolling}
	rev := s.revisions[s.image]
	if rev == nil {
		rev = s.h.pushRevision(s.image)
		s.revisions[s.image] = rev
	}
	s.h.setTarget(rev, s.image)
	s.h.desired.Paused = s.paused
	if p := w.canaryPartition(s); p != nil {
		s.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: p}
	}
}

// rollingUpdateOf is a side's rollingUpdate block before the partition:
// the fields a strategy or budget move wrote, else the configuration's
// budget on the field the strategy uses.
func (w *scaleWorld) rollingUpdateOf(s *scaleSide) *workloadtypes.RollingUpdate {
	rolling := &workloadtypes.RollingUpdate{}
	if s.rolling.written {
		rolling.MaxSurge = budgetValue(s.rolling.surge)
		rolling.MaxUnavailable = budgetValue(s.rolling.unavailable)
		return rolling
	}
	budget := intstr.Parse(w.cfg.settings.budgetText())
	if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
		rolling.MaxSurge = &budget
	} else {
		rolling.MaxUnavailable = &budget
	}
	return rolling
}

// canaryPartition is the partition the canary projects on a side of the
// canary unit, through the canary's own arithmetic over the status the
// world keeps: the current step's while a record stands; 0 while a record
// a push back ended has an Instance still coming back; step 0's once none
// is, the hold the next push lands on.
func (w *scaleWorld) canaryPartition(s *scaleSide) *int32 {
	if !w.cfg.settings.canary || s.comp == workloadtypes.ComponentRouter {
		return nil
	}
	return canary.StepPartition(w.isvc, rollout.Policies{}, s.component(), s.h.replicas)
}

// scaleReader is the client.Reader the gates and the scaling coordinator
// read through: every side's pods and revisions from its own loop, and
// every side's replica as the projector and the status writer would have
// left it.
type scaleReader struct {
	w *scaleWorld
}

func (w *scaleWorld) reader() client.Reader { return scaleReader{w: w} }

// scaleRollStepCap bounds how far one tick moves the clock when every pass
// asked for a long wait, so the kubelet model keeps running between the
// engine's waits.
const scaleRollStepCap = 2 * time.Minute

// scaleRollLeastStep is the least the clock moves between passes and the
// grace a pod gets to stop: the step the harness paces by.
const scaleRollLeastStep = 30 * time.Second

// note records a finding in its class: the first one with the path and the
// picture that reached it, every one in the count.
func (w *scaleWorld) note(class, format string, args ...any) {
	w.counts[class]++
	if _, ok := w.findings[class]; ok {
		return
	}
	w.findings[class] = scaleFinding{class: class, message: fmt.Sprintf(format, args...), path: strings.Join(w.path, " -> "), state: w.picture()}
}

// servicePass is the part of the service pass the engine loops depend on:
// the follower's count from the scaling policy, the ratio reference from
// the counts the spec asks for, and the canary step's partition on each
// side of the unit.
func (w *scaleWorld) servicePass() {
	w.t.Helper()
	w.consult++
	if w.policy != nil {
		components, modes := w.policyComponents()
		targets, err := scaling.ResolveTargets(w.ctx, w.reader(), w.isvc, w.policy, "isvc", components, modes, chartReplicaDefaults)
		if err != nil {
			w.note("error", "the scaling coordinator failed: %v", err)
		} else if n := targets.Replicas(v1beta1.DecoderComponent); n != nil && *n != w.decode().h.replicas {
			w.setReplicas(w.decode(), *n)
		}
	}
	w.recordRatioReference()
	w.settleUnitPhase()
	for _, s := range w.sides {
		if p := w.canaryPartition(s); p != nil {
			s.h.desired.Pacing = &workloadtypes.WorkloadPacing{Partition: p}
		}
	}
}

// settleUnitPhase moves a canary unit with no record from RollingBack to
// Stable once no Instance of the pair runs a revision other than its
// side's, as the canary's own pass does when the last Instance of a roll
// the operator took back is back.
func (w *scaleWorld) settleUnitPhase() {
	if !w.cfg.settings.canary || w.canaryStep >= 0 {
		return
	}
	unit := w.isvc.Status.Components[v1beta1.EngineComponent]
	if phase := w.phaseWithNoRecord(); unit.RolloutPhase != phase {
		unit.RolloutPhase = phase
		w.isvc.Status.Components[v1beta1.EngineComponent] = unit
	}
}

// setReplicas writes a side's count, as a scale of the service or the
// coordinator's follower write would.
func (w *scaleWorld) setReplicas(s *scaleSide, n int32) {
	w.t.Helper()
	if n < 1 {
		n = 1
	}
	if n == s.h.replicas {
		return
	}
	s.h.replicas = n
	w.scaled = true
	w.startedAtScale = map[*scaleSide]map[int32]bool{}
	w.indicesAtScale = map[*scaleSide][]int32{}
	for _, side := range w.sides {
		w.startedAtScale[side] = map[int32]bool{}
		if !w.sideComplete(side) {
			w.startedAtScale[side] = w.startedIndices(side)
		}
		for _, r := range w.rows(side) {
			w.indicesAtScale[side] = append(w.indicesAtScale[side], r.Index)
		}
	}
	w.render(s)
}

// tick runs the service pass, then one engine pass per side, then moves
// the clock by the shortest wait a pass asked for, at least the step. It
// returns the state's key.
func (w *scaleWorld) tick() string {
	w.t.Helper()
	w.servicePass()
	var wait time.Duration
	w.waiting = 0
	for _, s := range w.sides {
		res, err := s.h.pass()
		w.passes++
		if err != nil {
			w.note("error", "%s: Reconcile returned an error: %v", s.comp, err)
		}
		if res.RequeueAfter > w.waiting {
			w.waiting = res.RequeueAfter
		}
		advance := scaleRollLeastStep
		if res.RequeueAfter > advance {
			advance = res.RequeueAfter
		}
		if wait == 0 || advance < wait {
			wait = advance
		}
	}
	if wait > scaleRollStepCap || w.unchanged > 0 {
		wait = scaleRollStepCap
	}
	w.clk.Step(wait)
	w.ticks++
	key := w.key()
	w.seen[key] = struct{}{}
	w.check()
	return key
}

// scaleSettling watches the state across ticks and says when it has
// settled: one unchanged tick for a complete roll; otherwise
// scaleRollSettleTicks unchanged ticks spanning scaleRollSettleSpan of the
// clock, with no engine timer still to run (a pass asking for more than
// its cadence is waiting on one: a retry delay, a grace, a deadline).
type scaleSettling struct {
	prev      string
	changedAt time.Time
}

func (w *scaleWorld) startSettling() *scaleSettling {
	w.unchanged = 0
	return &scaleSettling{prev: w.key(), changedAt: w.clk.Now()}
}

// observe takes the key of the tick that just ran and reports whether the
// world has settled.
func (t *scaleSettling) observe(w *scaleWorld, key string) bool {
	if key != t.prev {
		t.prev, t.changedAt, w.unchanged = key, w.clk.Now(), 0
		return false
	}
	w.unchanged++
	if w.unchanged >= 1 && w.complete() {
		return true
	}
	return w.unchanged >= scaleRollSettleTicks && w.clk.Now().Sub(t.changedAt) >= scaleRollSettleSpan && w.waiting <= testRequeueIntervals.Operation
}

// playOut ticks until the world has settled or the bound is reached; it
// reports whether the world settled.
func (w *scaleWorld) playOut(maxTicks int) bool {
	w.t.Helper()
	settling := w.startSettling()
	for i := 0; i < maxTicks; i++ {
		if settling.observe(w, w.tick()) {
			return true
		}
	}
	return false
}

// short names a revision by the image it renders: v1, v2, v3 or bad.
func (w *scaleWorld) short(s *scaleSide, name string) string {
	for image, cr := range s.revisions {
		if cr.Name == name {
			return scaleImageShort(image)
		}
	}
	if name == "" {
		return "-"
	}
	return name
}

func scaleImageShort(image string) string {
	switch image {
	case goodImage:
		return "v1"
	case fixedImage:
		return "v2"
	case scaleRollThirdImage:
		return "v3"
	case badImage:
		return "bad"
	}
	return image
}

// rows is a side's rows in index order.
func (w *scaleWorld) rows(s *scaleSide) []workloadtypes.InstanceStatus {
	rows := s.h.irStatuses()
	sort.Slice(rows, func(i, j int) bool { return rows[i].Index < rows[j].Index })
	return rows
}

// pods is every pod object of a side, the ones being deleted included,
// in name order.
func (w *scaleWorld) pods(s *scaleSide) []*corev1.Pod {
	w.t.Helper()
	list := &corev1.PodList{}
	if err := s.h.c.List(w.ctx, list, client.InNamespace(recoveryNS)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// key is the state: every side's spec, rows, retry records and pods, and
// the service's policy, ratio rule and canary step.
func (w *scaleWorld) key() string {
	var b strings.Builder
	for _, s := range w.sides {
		fmt.Fprintf(&b, "%s[n=%d p=%d pause=%t img=%s %s %s", s.comp, s.h.replicas, s.partition, s.paused, scaleImageShort(s.image), strategyShort(s.strategy), s.rolling)
		if s.h.desired.Pacing != nil && s.h.desired.Pacing.Partition != nil {
			fmt.Fprintf(&b, " step=%d", *s.h.desired.Pacing.Partition)
		}
		b.WriteString("]")
		for _, r := range w.rows(s) {
			fmt.Fprintf(&b, "%d:%s:%s>%s:%d", r.Index, r.Phase, w.short(s, r.RunningRevision), w.short(s, r.TargetRevision), r.Incarnation)
			if r.Operation != nil {
				fmt.Fprintf(&b, ":%s/%s/%s", r.Operation.Type, r.Operation.Step, r.Operation.Waiting)
				if r.Operation.SurgeIndex != nil {
					fmt.Fprintf(&b, "/s%d", *r.Operation.SurgeIndex)
				}
			}
			b.WriteString(";")
		}
		b.WriteString("#")
		for _, blk := range s.h.blocks {
			fmt.Fprintf(&b, "%s:%s:%d;", w.short(s, blk.TargetRevision), blk.State, blk.AttemptsStarted)
		}
		b.WriteString("#")
		for _, pod := range w.pods(s) {
			fmt.Fprintf(&b, "%s:%s:%t:%t:%t;", strings.TrimPrefix(pod.Name, recoveryOwner+"-"), pod.Status.Phase,
				podConditionTrue(pod, corev1.PodReady), podreadiness.IsServing(pod), pod.DeletionTimestamp != nil)
		}
		b.WriteString("|")
	}
	fmt.Fprintf(&b, "policy=%s ratio=%t canary=%d/%s", w.policyText(), w.recordedRatioRule(), w.canaryStep, w.isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	return b.String()
}

// policyText names the scaling policy in force.
func (w *scaleWorld) policyText() string {
	if w.policy == nil {
		return "none"
	}
	ratio := w.policy.Proportional.Ratios[v1beta1.DecoderComponent]
	return "decoder=" + ratio.String()
}

// picture is one line per side a person can read: how many Instances the
// spec asks for and what the rows say.
func (w *scaleWorld) picture() string {
	var lines []string
	for _, s := range w.sides {
		kinds := map[string]int{}
		var order []string
		for _, r := range w.rows(s) {
			kind := fmt.Sprintf("%s on %s", strings.ToLower(string(r.Phase)), w.short(s, r.RunningRevision))
			if r.Operation != nil {
				kind += fmt.Sprintf(" %s/%s toward %s", strings.ToLower(string(r.Operation.Type)), r.Operation.Step, w.short(s, r.Operation.TargetRevision))
				if r.Operation.Waiting != "" {
					kind += " waiting " + string(r.Operation.Waiting)
				}
			}
			if _, seen := kinds[kind]; !seen {
				order = append(order, kind)
			}
			kinds[kind]++
		}
		var parts []string
		for _, kind := range order {
			parts = append(parts, fmt.Sprintf("%d %s", kinds[kind], kind))
		}
		line := fmt.Sprintf("%s wants %d: %s", s.comp, s.h.replicas, strings.Join(parts, ", "))
		if hold := s.h.hold; hold != nil {
			line += fmt.Sprintf("; holds on %s: %s", hold.Gate, hold.Reason)
		}
		for _, blk := range s.h.blocks {
			line += fmt.Sprintf("; retry record %s %s after %d attempt(s)", w.short(s, blk.TargetRevision), blk.State, blk.AttemptsStarted)
		}
		lines = append(lines, line)
	}
	return strings.Join(lines, " / ")
}

// effectivePartition is the partition a side rolls under: the canary
// step's when one is projected, else the operator's.
func (w *scaleWorld) effectivePartition(s *scaleSide) *int32 {
	var rolling *workloadtypes.RollingUpdate
	if s.h.lifecycle.UpdateStrategy != nil {
		rolling = s.h.lifecycle.UpdateStrategy.RollingUpdate
	}
	return workloadops.EffectivePartition(s.h.desired.Pacing, rolling)
}

// heldIndices is the set of Instances a side's partition keeps off the
// target, by the roll's own rule.
func (w *scaleWorld) heldIndices(s *scaleSide) map[int32]bool {
	rows := w.rows(s)
	observed := make([]*workloadtypes.InstanceStatus, 0, len(rows))
	for i := range rows {
		observed = append(observed, &rows[i])
	}
	return query.PartitionHeldIndices(w.effectivePartition(s), observed, s.h.target.Name)
}

// podsPerInstance is the pod count of one Instance of a side.
func (w *scaleWorld) podsPerInstance(s *scaleSide) int32 {
	var n int32
	for _, r := range s.h.desired.Runners {
		n += r.Size
	}
	return n
}

// livePodsByIndex buckets a side's live pods by Instance index, listed
// once.
func (w *scaleWorld) livePodsByIndex(s *scaleSide) map[int32][]*corev1.Pod {
	return query.BucketPodsByInstanceIdx(s.h.livePods())
}

// servingSet reports whether an Instance's whole pod set is Ready and in
// the serving gate.
func (w *scaleWorld) servingSet(s *scaleSide, pods []*corev1.Pod) bool {
	if int32(len(pods)) != w.podsPerInstance(s) {
		return false
	}
	for _, pod := range pods {
		if !podreadiness.IsServing(pod) || !podConditionTrue(pod, corev1.PodReady) {
			return false
		}
	}
	return true
}

// sideComplete reports a side at rest at the count its spec asks for:
// every Instance Ready with its whole pod set serving, on the target unless
// the partition holds it, with no operation open.
func (w *scaleWorld) sideComplete(s *scaleSide) bool {
	rows := w.rows(s)
	if int32(len(rows)) != s.h.replicas {
		return false
	}
	held := w.heldIndices(s)
	byIndex := w.livePodsByIndex(s)
	for _, r := range rows {
		if r.Phase != workloadtypes.InstancePhaseReady || r.Operation != nil {
			return false
		}
		if r.RunningRevision != s.h.target.Name && !held[r.Index] {
			return false
		}
		if !w.servingSet(s, byIndex[r.Index]) {
			return false
		}
	}
	return true
}

// complete reports every side complete.
func (w *scaleWorld) complete() bool {
	for _, s := range w.sides {
		if !w.sideComplete(s) {
			return false
		}
	}
	return true
}

// scaleSnapshot is the world at one moment, to be restored for every move
// tried from it.
type scaleSnapshot struct {
	now           time.Time
	sides         []*repairSnapshot
	specs         []scaleSide
	isvc          *v1beta1.InferenceService
	policy        *v1beta1.ScalingPolicy
	maintainRatio bool
	canaryStep    int32
	scaled        bool
	path          []string
	startedAt     []map[int32]bool
	indicesAt     [][]int32
}

func (w *scaleWorld) snapshot() *scaleSnapshot {
	w.t.Helper()
	snap := &scaleSnapshot{
		now:           w.clk.Now(),
		isvc:          w.isvc.DeepCopy(),
		policy:        w.policy.DeepCopy(),
		maintainRatio: w.maintainRatio,
		canaryStep:    w.canaryStep,
		scaled:        w.scaled,
		path:          append([]string(nil), w.path...),
	}
	for _, s := range w.sides {
		snap.sides = append(snap.sides, snapshotHarness(s.h))
		spec := *s
		spec.h = nil
		spec.revisions = cloneMap(s.revisions)
		snap.specs = append(snap.specs, spec)
		snap.startedAt = append(snap.startedAt, cloneMap(w.startedAtScale[s]))
		snap.indicesAt = append(snap.indicesAt, append([]int32(nil), w.indicesAtScale[s]...))
	}
	return snap
}

// restore puts the world back at a snapshot: new loops over copies of the
// snapshot's objects, one new clock, the gates wired again.
func (w *scaleWorld) restore(snap *scaleSnapshot) {
	w.t.Helper()
	w.clk = clocktesting.NewFakeClock(snap.now)
	rebuild := &repairWorld{t: w.t, scheme: makeScheme(w.t)}
	for i, spec := range snap.specs {
		s := w.sides[i]
		*s = spec
		s.revisions = cloneMap(spec.revisions)
		s.h = rebuild.restore(snap.sides[i])
		s.h.clk = w.clk
		s.h.recorder = nil
		w.wire(s)
	}
	w.isvc = snap.isvc.DeepCopy()
	w.policy = snap.policy.DeepCopy()
	w.maintainRatio = snap.maintainRatio
	w.canaryStep = snap.canaryStep
	w.scaled = snap.scaled
	w.belowCount = map[*scaleSide]int{}
	w.faulted = map[*scaleSide]map[int32]bool{}
	for _, s := range w.sides {
		w.surging[s] = w.surgingSources(s)
	}
	w.startedAtScale = map[*scaleSide]map[int32]bool{}
	w.indicesAtScale = map[*scaleSide][]int32{}
	for i, s := range w.sides {
		if snap.startedAt[i] != nil {
			w.startedAtScale[s] = cloneMap(snap.startedAt[i])
		}
		w.indicesAtScale[s] = append([]int32(nil), snap.indicesAt[i]...)
	}
	w.path = append([]string(nil), snap.path...)
	for k := range w.cachedAt {
		delete(w.cachedAt, k)
	}
}

// reachIdle brings every side up at its count on version 1, with the
// checks off: the first creation of a fleet is not a roll.
func (w *scaleWorld) reachIdle() {
	w.t.Helper()
	w.checking = false
	w.path = []string{"idle on v1"}
	if !w.playOut(60) || !w.complete() {
		w.t.Fatalf("%s: the service did not come up on version 1: %s", w.cfg, w.picture())
	}
	w.checking = true
	w.scaled = false
}

// push points every side at image and records the plan the spec names
// now, as the run layer does when a push opens a run; under a canary the
// record follows the push as the engine keeps it.
func (w *scaleWorld) push(image string) {
	w.t.Helper()
	w.noteStable()
	for _, s := range w.sides {
		s.image = image
	}
	w.recordPlan()
	w.canaryRecordForPush()
	for _, s := range w.sides {
		w.render(s)
	}
	w.path = append(w.path, "push "+scaleImageShort(image))
}

// noteStable records, per side, the revision the run opens from: the one
// every Instance runs when a push lands on a side at rest; a push while a
// roll is in flight keeps the one recorded, as the run layer keeps the
// stable revision across retargets.
func (w *scaleWorld) noteStable() {
	for _, s := range w.sides {
		if s.stable == "" || w.everyRowRuns(s, s.h.target.Name) {
			s.stable = s.h.target.Name
		}
	}
}

// everyRowRuns reports every Instance of a side running revision name.
func (w *scaleWorld) everyRowRuns(s *scaleSide, name string) bool {
	for _, r := range w.rows(s) {
		if r.RunningRevision != name {
			return false
		}
	}
	return true
}

// pair is the prefill side and, when the service has one, the decode
// side, at the indices a move names them by.
func (w *scaleWorld) pair() []*scaleSide {
	sides := []*scaleSide{w.prefill()}
	if d := w.decode(); d != nil {
		sides = append(sides, d)
	}
	return sides
}

// canaryRecordForPush keeps the canary's record as the engine keeps it
// across a push. A push back to the revision the run opened from ends the
// record (canary/holds.go endTakenBackCanary): the run records every
// member of the unit at its stable revision, the unit keeps no record and
// reads RollingBack while an Instance still runs another revision, so the
// canary projects partition 0 by its own rule and every Instance returns.
// A push of another revision while no record stands opens one at step 0.
// A push while the record's own roll stands changes nothing here.
func (w *scaleWorld) canaryRecordForPush() {
	if !w.cfg.settings.canary {
		return
	}
	takenBack := true
	var targets []v1beta1.RolloutRunTarget
	for _, s := range w.pair() {
		rev := s.revisions[s.image]
		if rev == nil || rev.Name != s.stable {
			takenBack = false
			break
		}
		hash := query.RevisionHashFromControllerRevisionName(rev.Name)
		targets = append(targets, v1beta1.RolloutRunTarget{Component: s.component(), Revision: hash, StableRevision: hash})
	}
	unit := w.isvc.Status.Components[v1beta1.EngineComponent]
	switch {
	case takenBack:
		w.isvc.Status.Rollout.ActiveRun.TargetRevisions = targets
		unit.Canary = nil
		unit.RolloutPhase = w.phaseWithNoRecord()
		w.canaryStep = -1
	case w.canaryStep < 0:
		unit.Canary = &v1beta1.CanaryStatus{CurrentStep: 0}
		unit.RolloutPhase = v1beta1.RolloutPhaseCanarying
		w.canaryStep = 0
	default:
		return
	}
	w.isvc.Status.Components[v1beta1.EngineComponent] = unit
}

// phaseWithNoRecord is the phase a canary unit with no record reads
// (canary/holds.go idlePhase): RollingBack while an Instance of the pair
// still runs a revision other than the one the spec names for its side,
// the Instances of a roll the operator took back coming back with no
// step; Stable once none does.
func (w *scaleWorld) phaseWithNoRecord() v1beta1.RolloutPhase {
	for _, s := range w.pair() {
		rev := s.revisions[s.image]
		if rev == nil {
			continue
		}
		for _, r := range w.rows(s) {
			if r.RunningRevision != "" && r.RunningRevision != rev.Name {
				return v1beta1.RolloutPhaseRollingBack
			}
		}
	}
	return v1beta1.RolloutPhaseStable
}

// pushHeld pushes an image no pod can pull on the decode side and version
// 2 on the prefill side; where the decoder is named to move first, both
// sides get the unpullable image, so the prefill side waits on a held
// decoder with its own push still to make.
func (w *scaleWorld) pushHeld() {
	w.t.Helper()
	w.noteStable()
	both := w.cfg.settings.firstSide == v1beta1.DecoderComponent
	for _, s := range w.sides {
		s.image = fixedImage
		if s == w.heldSide() || (both && s.comp == workloadtypes.ComponentEngine) {
			s.image = badImage
		}
		w.render(s)
	}
	w.recordPlan()
	switch {
	case both:
		w.path = append(w.path, "push an image no pod can pull, the decoder first")
	case w.decode() == nil:
		w.path = append(w.path, "push an image no pod can pull")
	default:
		w.path = append(w.path, "push v2 with the decoder's image unpullable")
	}
}

// heldSide is the side the held roll pushes to an image no pod can pull:
// the decoder, or the engine of an engine-only service.
func (w *scaleWorld) heldSide() *scaleSide {
	if d := w.decode(); d != nil {
		return d
	}
	return w.prefill()
}

// rollCounts reads a side's rows as the moments are named: attempts open,
// Instances promoted, Instances still on the old version, and whether a
// pod of an open attempt is being deleted.
func (w *scaleWorld) rollCounts(s *scaleSide) (open, promoted, old int32, draining bool) {
	deleting := map[int32]bool{}
	for _, pod := range w.pods(s) {
		if idx, ok := query.InstanceIdxFromLabels(pod); ok && pod.DeletionTimestamp != nil {
			deleting[idx] = true
		}
	}
	for _, r := range w.rows(s) {
		switch {
		case r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate:
			open++
			if deleting[r.Index] {
				draining = true
			}
		case r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil && r.RunningRevision == s.h.target.Name:
			promoted++
		case r.Phase == workloadtypes.InstancePhaseReady && r.Operation == nil:
			old++
		}
	}
	return open, promoted, old, draining
}

// momentReached reports whether the prefill side's roll stands at the
// moment: settling before any Instance serves the new version, rotating
// with new and old Instances beside an open attempt, draining while an old
// pod leaves, the last Instance moving, or the decoder held on a spent
// retry schedule.
func (w *scaleWorld) momentReached(m scaleMoment) bool {
	if m == scaleAtHeld {
		d := w.heldSide()
		return d.h.heldOn(d.h.target.Name)
	}
	s := w.prefill()
	open, promoted, old, draining := w.rollCounts(s)
	held := int32(len(w.heldIndices(s)))
	switch m {
	case scaleAtSettling:
		return open > 0 && promoted == 0
	case scaleAtRotating:
		return open > 0 && promoted > 0 && old > held
	case scaleAtDraining:
		return draining
	case scaleAtLast:
		return open > 0 && old <= held && promoted > 0
	}
	return false
}

// captureMoments plays the plain roll from idle to its end and keeps a
// snapshot at the first tick of each moment, then plays the held roll from
// idle. A plain roll that does not finish is a finding of its own.
func (w *scaleWorld) captureMoments(maxTicks int) map[scaleMoment]*scaleSnapshot {
	w.t.Helper()
	snaps := w.captureRollMoments(maxTicks)
	w.captureHeldMoment(snaps, maxTicks)
	return snaps
}

// captureRollMoments plays the plain roll from idle to its end and keeps
// a snapshot at the first tick of each moment, the canary step included
// when the pair rolls as a canary unit.
func (w *scaleWorld) captureRollMoments(maxTicks int) map[scaleMoment]*scaleSnapshot {
	w.t.Helper()
	snaps := map[scaleMoment]*scaleSnapshot{scaleAtIdle: w.snapshot()}
	w.push(fixedImage)
	settling := w.startSettling()
	settled := false
	for i := 0; i < maxTicks && !settled; i++ {
		for _, m := range []scaleMoment{scaleAtSettling, scaleAtRotating, scaleAtDraining, scaleAtLast} {
			if snaps[m] == nil && w.momentReached(m) {
				w.path = append(w.path, "at "+m.String())
				snaps[m] = w.snapshot()
				w.path = w.path[:len(w.path)-1]
			}
		}
		settled = settling.observe(w, w.tick())
	}
	w.path = append(w.path, "plain roll")
	w.classifyEnd(settled)
	if w.canaryStep >= 0 && settled && w.complete() {
		w.path = []string{"idle on v1", "push v2"}
		snaps[scaleAtCanaryStep] = w.snapshot()
	}
	return snaps
}

// captureHeldMoment plays the held roll from the idle snapshot and keeps
// the state where the held side's retry schedule is spent.
func (w *scaleWorld) captureHeldMoment(snaps map[scaleMoment]*scaleSnapshot, maxTicks int) {
	w.t.Helper()
	w.restore(snaps[scaleAtIdle])
	w.pushHeld()
	settled := w.playOut(maxTicks)
	if settled && w.momentReached(scaleAtHeld) {
		snaps[scaleAtHeld] = w.snapshot()
	} else {
		w.note("held-not-reached", "the held side's retry schedule was not spent within the bound: %s", w.picture())
	}
}

// placedNode is the node of the first placed pod among pods, or empty.
func placedNode(pods []*corev1.Pod) string {
	for _, pod := range pods {
		if pod.Spec.NodeName != "" {
			return pod.Spec.NodeName
		}
	}
	return ""
}

// stepOf is a side's step at the configuration's budget of n, rounded up
// as the budgets round.
func (w *scaleWorld) stepOf(n int32) int32 {
	budget := intstr.Parse(w.cfg.settings.budgetText())
	return max(utils.ScaledCountFromIntOrString(&budget, n, true), 1)
}

// loss picks the Instances a world move touches on a side: the lowest
// Instance still on the old version and the highest promoted one, falling
// back to any Instance with a pod.
func (w *scaleWorld) lossIndices(s *scaleSide) []int32 {
	var oldest, newest int32 = -1, -1
	byIndex := w.livePodsByIndex(s)
	for _, r := range w.rows(s) {
		if len(byIndex[r.Index]) == 0 {
			continue
		}
		if r.RunningRevision == s.h.target.Name {
			newest = r.Index
		} else if oldest < 0 {
			oldest = r.Index
		}
	}
	var out []int32
	if oldest >= 0 {
		out = append(out, oldest)
	}
	if newest >= 0 && newest != oldest {
		out = append(out, newest)
	}
	return out
}

// movesAt lists the moves tried from a moment of this configuration: the
// whole list in full mode, the bounded list otherwise.
func (w *scaleWorld) movesAt(m scaleMoment, full bool) []scaleMove {
	if w.moves != nil {
		return w.moves(m, full)
	}
	if full {
		return w.allMoves(m)
	}
	return w.boundedMoves(m)
}

// boundedMoves keeps, per moment, the moves operators make
// most, so the bounded run stays inside its time.
func (w *scaleWorld) boundedMoves(m scaleMoment) []scaleMove {
	settings := w.cfg.settings
	prefill, decode := w.prefill(), w.decode()
	stepP := w.stepOf(prefill.h.replicas)
	up := func(delta int32) scaleMove {
		if settings.policy {
			return scaleMove{kind: moveAnchorScale, delta: delta}
		}
		return scaleMove{kind: moveScale, side: 0, delta: delta}
	}
	down := func() scaleMove {
		if settings.policy {
			return scaleMove{kind: moveAnchorScale, delta: -prefill.h.replicas / 2}
		}
		return scaleMove{kind: moveScale, side: 1, delta: -1}
	}
	var out []scaleMove
	switch m {
	case scaleAtIdle:
		out = append(out, up(stepP), down(), scaleMove{kind: movePause, side: 0, delta: 1})
		if !settings.policy {
			out = append(out, scaleMove{kind: moveScaleRatio, delta: stepP, delta2: -1})
		}
	case scaleAtSettling, scaleAtLast:
		out = append(out, up(1), down(), scaleMove{kind: moveRollBack})
	case scaleAtRotating:
		out = append(out, up(stepP), scaleMove{kind: moveScale, side: 0, delta: -prefill.h.replicas / 2},
			scaleMove{kind: moveScale, side: 1, delta: 1}, scaleMove{kind: movePause, side: 0, delta: 1}, scaleMove{kind: moveRollBack})
		if !settings.policy {
			out = append(out, scaleMove{kind: moveScaleBoth, delta: -1})
		}
		if settings.partition > 0 {
			out = append(out, scaleMove{kind: movePartition, side: 0, delta: 0}, scaleMove{kind: movePartition, side: 0, delta: settings.partition + 1})
		}
		if settings.canary {
			out = append(out, scaleMove{kind: moveCanaryPromote})
		}
	case scaleAtDraining:
		out = append(out, scaleMove{kind: moveScale, side: 0, delta: -1}, scaleMove{kind: moveScale, side: 1, delta: 1})
	case scaleAtHeld:
		out = append(out, up(1), scaleMove{kind: moveScale, side: 1, delta: 1})
	case scaleAtCanaryStep:
		out = append(out, up(stepP), down(), scaleMove{kind: moveCanaryPromote})
	}
	if m == scaleAtIdle || m == scaleAtRotating {
		for _, idx := range w.lossIndices(decode) {
			out = append(out, scaleMove{kind: moveLosePod, side: 1, index: idx})
			break
		}
	}
	return out
}

// allMoves lists every move of a moment: every scale of one side, both
// sides and the ratio by one, a step, half and the whole count; the same
// through the anchor of a policy; the policy and the ratio rule added,
// edited or removed; the partition set, raised, lowered and cleared; the
// pause, the roll back, the second push; the world's losses on both
// sides; the canary promoted.
func (w *scaleWorld) allMoves(m scaleMoment) []scaleMove {
	settings := w.cfg.settings
	prefill, decode := w.prefill(), w.decode()
	stepP, stepD := w.stepOf(prefill.h.replicas), w.stepOf(decode.h.replicas)
	var out []scaleMove
	scales := func(side int, n, step int32) {
		out = append(out,
			scaleMove{kind: moveScale, side: side, delta: 1}, scaleMove{kind: moveScale, side: side, delta: -1},
			scaleMove{kind: moveScale, side: side, delta: step}, scaleMove{kind: moveScale, side: side, delta: -step},
			scaleMove{kind: moveScale, side: side, delta: n / 2}, scaleMove{kind: moveScale, side: side, delta: -n / 2},
			scaleMove{kind: moveScale, side: side, delta: n})
	}
	if settings.policy {
		out = append(out,
			scaleMove{kind: moveAnchorScale, delta: 1}, scaleMove{kind: moveAnchorScale, delta: -1},
			scaleMove{kind: moveAnchorScale, delta: stepP}, scaleMove{kind: moveAnchorScale, delta: -prefill.h.replicas / 2},
			scaleMove{kind: moveAnchorScale, delta: prefill.h.replicas},
			scaleMove{kind: movePolicyEdit}, scaleMove{kind: movePolicyRemove})
		scales(1, decode.h.replicas, stepD)
	} else {
		scales(0, prefill.h.replicas, stepP)
		scales(1, decode.h.replicas, stepD)
		out = append(out,
			scaleMove{kind: moveScaleBoth, delta: 1}, scaleMove{kind: moveScaleBoth, delta: -1},
			scaleMove{kind: moveScaleRatio, delta: stepP, delta2: -1}, scaleMove{kind: moveScaleRatio, delta: -stepP, delta2: 1},
			scaleMove{kind: movePolicyAdd})
	}
	if settings.partition > 0 {
		out = append(out,
			scaleMove{kind: movePartition, side: 0, delta: 0},
			scaleMove{kind: movePartition, side: 0, delta: settings.partition + 1},
			scaleMove{kind: movePartition, side: 0, delta: settings.partition - 1})
	} else {
		out = append(out, scaleMove{kind: movePartition, side: 0, delta: 2})
	}
	switch {
	case settings.maintainRatio:
		out = append(out, scaleMove{kind: moveRatioRuleRemove})
	case !settings.canary:
		out = append(out, scaleMove{kind: moveRatioRuleAdd})
	}
	out = append(out, scaleMove{kind: movePause, side: 0, delta: 1})
	if m != scaleAtIdle {
		out = append(out, scaleMove{kind: moveRollBack}, scaleMove{kind: movePush})
	}
	if settings.canary {
		out = append(out, scaleMove{kind: moveCanaryPromote})
	}
	for side, s := range []*scaleSide{prefill, decode} {
		for _, idx := range w.lossIndices(s) {
			out = append(out, scaleMove{kind: moveLosePod, side: side, index: idx}, scaleMove{kind: moveLoseNode, side: side, index: idx})
			if w.cfg.shape.pods > 1 {
				out = append(out, scaleMove{kind: moveLoseMember, side: side, index: idx})
			}
		}
	}
	return out
}

// apply makes one move on the world.
func (w *scaleWorld) apply(mv scaleMove) {
	w.t.Helper()
	w.path = append(w.path, mv.String())
	switch mv.kind {
	case moveScale:
		s := w.sides[mv.side]
		w.setReplicas(s, s.h.replicas+mv.delta)
	case moveScaleBoth:
		for _, s := range []*scaleSide{w.prefill(), w.decode()} {
			w.setReplicas(s, s.h.replicas+mv.delta)
		}
	case moveScaleRatio:
		w.setReplicas(w.prefill(), w.prefill().h.replicas+mv.delta)
		w.setReplicas(w.decode(), w.decode().h.replicas+mv.delta2)
	case moveAnchorScale:
		w.setReplicas(w.prefill(), w.prefill().h.replicas+mv.delta)
	case movePartition:
		w.setPartition(w.sides[mv.side], mv.delta)
	case movePartitionTwice:
		w.setPartition(w.sides[mv.side], mv.delta)
		w.playOut(scaleTickBound(false))
		w.setPartition(w.sides[mv.side], mv.delta2)
	case movePolicyAdd:
		w.setPolicy(ptr.To(w.shapeRatio()))
	case movePolicyEdit:
		ratio := w.policy.Proportional.Ratios[v1beta1.DecoderComponent]
		w.setPolicy(resource.NewMilliQuantity(ratio.MilliValue()*3/2, resource.DecimalSI))
	case movePolicyRemove:
		w.setPolicy(nil)
	case moveRatioRuleAdd, moveRatioRuleRemove:
		w.maintainRatio = mv.kind == moveRatioRuleAdd
		w.applyRatioRule(w.isvc)
	case movePause:
		// The operator pauses, scales under the pause, and resumes one
		// pass later.
		w.setPaused(true)
		s := w.sides[mv.side]
		w.setReplicas(s, s.h.replicas+mv.delta)
		w.tick()
		w.setPaused(false)
	case moveResume:
		w.setPaused(false)
	case moveRollBack:
		w.push(goodImage)
	case movePush:
		w.push(scaleRollThirdImage)
	case moveLosePod:
		w.markFaulted(w.sides[mv.side], mv.index)
		w.sides[mv.side].h.losePods(mv.index)
	case moveLoseNode:
		// The node under the Instance's first placed pod; an Instance
		// whose pods are not placed yet loses the node under the lowest
		// Instance of its side with a placed pod, the same one on every
		// run. Every Instance with a pod on that node is hit.
		s := w.sides[mv.side]
		byIndex := w.livePodsByIndex(s)
		node := placedNode(byIndex[mv.index])
		for _, idx := range slices.Sorted(maps.Keys(byIndex)) {
			if node != "" {
				break
			}
			node = placedNode(byIndex[idx])
		}
		if node != "" {
			for idx, pods := range byIndex {
				for _, pod := range pods {
					if pod.Spec.NodeName == node {
						w.markFaulted(s, idx)
						break
					}
				}
			}
			s.h.failNode(node)
		}
	case moveLoseMember:
		w.markFaulted(w.sides[mv.side], mv.index)
		w.sides[mv.side].h.loseRunner(mv.index, "worker")
	case moveStrategy:
		w.setStrategy(w.sides[mv.side], mv.strategy, mv.budgets)
	case moveStrategyTwice:
		w.setStrategy(w.sides[mv.side], mv.strategy, mv.budgets)
		w.playOut(scaleTickBound(false))
		w.setStrategy(w.sides[mv.side], mv.strategy2, scaleRolling{})
	case moveBudget:
		w.setBudgets(w.sides[mv.side], mv.budgets)
	case moveGroupBudget:
		w.setGroupBudget(mv.text)
	case moveCanaryPromote:
		// The step counter moves past the last step, the value under which
		// the canary holds nothing; a unit with no record has no step to
		// move.
		unit := w.isvc.Status.Components[v1beta1.EngineComponent]
		if unit.Canary == nil {
			return
		}
		w.canaryStep = int32(len(w.isvc.Spec.Rollout.Groups[0].Canary.Steps))
		unit.Canary.CurrentStep = w.canaryStep
		w.isvc.Status.Components[v1beta1.EngineComponent] = unit
	}
}

// setPartition writes the operator's partition on a side; zero clears it.
func (w *scaleWorld) setPartition(s *scaleSide, partition int32) {
	s.partition = max(partition, 0)
	w.render(s)
}

// markFaulted records an Instance a fault of this run took pods from.
func (w *scaleWorld) markFaulted(s *scaleSide, index int32) {
	if w.faulted[s] == nil {
		w.faulted[s] = map[int32]bool{}
	}
	w.faulted[s][index] = true
}

// rebuiltOnTarget reports an Instance a fault took pods from that now
// stands toward the target: the repair rebuilt it on the new version, a
// start the batch plan never made.
func (w *scaleWorld) rebuiltOnTarget() bool {
	for _, s := range w.sides {
		started := w.startedIndices(s)
		for index := range w.faulted[s] {
			if started[index] {
				return true
			}
		}
	}
	return false
}

// endedBatchUnseen reports a side whose attempt toward the target failed
// and left the rows: its retry record names the target and no row reads
// toward it, open, failed or retried. The batch step settled that batch
// when it ended, so the reader credits the side one step for it.
func (w *scaleWorld) endedBatchUnseen(s *scaleSide) bool {
	recorded := false
	for _, blk := range s.h.blocks {
		if blk.TargetRevision == s.h.target.Name && blk.AttemptsStarted > 0 {
			recorded = true
		}
	}
	if !recorded {
		return false
	}
	for _, r := range w.rows(s) {
		if r.TargetRevision == s.h.target.Name || (r.Operation != nil && r.Operation.TargetRevision == s.h.target.Name) {
			return false
		}
	}
	return true
}

// setPaused writes the rollout pause on every side.
func (w *scaleWorld) setPaused(paused bool) {
	for _, s := range w.sides {
		s.paused = paused
		w.render(s)
	}
}

// check runs the per-tick checks: the budgets and the version mix.
func (w *scaleWorld) check() {
	if !w.checking {
		return
	}
	w.recordBuilds()
	w.checkBudgets()
	w.checkVersionMix()
	w.checkSourcesKept()
	w.checkScaleUpBuiltAtOnce()
	if w.moreChecks != nil {
		w.moreChecks()
	}
}

// surgingSources reads the side's rows for the sources whose replacement
// is coming up: an update at the Surge step of a source that has not
// failed.
func (w *scaleWorld) surgingSources(s *scaleSide) map[int32]struct{} {
	out := map[int32]struct{}{}
	for _, r := range w.rows(s) {
		if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationUpdate && r.Operation.Step == workloadtypes.UpdateStepSurge && r.Phase != workloadtypes.InstancePhaseFailed {
			out[r.Index] = struct{}{}
		}
	}
	return out
}

// checkSourcesKept holds the rule that a scale-down keeps a source
// whose replacement is coming up until that surge finishes, so a source
// that was surging at the last check is never a scale-down's delete at
// this one.
func (w *scaleWorld) checkSourcesKept() {
	for _, s := range w.sides {
		deleting := map[int32]bool{}
		for _, r := range w.rows(s) {
			if r.Operation != nil && r.Operation.Type == workloadtypes.InstanceOperationDelete {
				deleting[r.Index] = true
			}
		}
		for index := range w.surging[s] {
			if deleting[index] {
				w.note("source-removed-under-its-surge", "%s Instance %d was a source with its replacement coming up and a scale-down removes it: %s", s.comp, index, w.picture())
			}
		}
		w.surging[s] = w.surgingSources(s)
	}
}

// A scale-up gets its new rows within three checks. Exhausted retries on
// this side or a group stop that names the waiting Instances suspend the check.
func (w *scaleWorld) checkScaleUpBuiltAtOnce() {
	for _, s := range w.sides {
		have := int32(0)
		for _, r := range w.rows(s) {
			if !replacementOrLeaving(r) {
				have++
			}
		}
		if have >= s.h.replicas || s.h.heldOn(s.h.target.Name) || slotsWaitOnTheHeldRoll(s) {
			w.belowCount[s] = 0
			continue
		}
		w.belowCount[s]++
		if w.belowCount[s] == 3 {
			w.note("scale-up-not-built-at-once", "%s stands at %d Instances for %d wanted three checks after the scale: %s", s.comp, have, s.h.replicas, w.picture())
		}
	}
}

func slotsWaitOnTheHeldRoll(s *scaleSide) bool {
	hold := s.h.hold
	if hold == nil || hold.Gate != workloadtypes.RolloutHoldGateHeld || hold.Target != s.h.target.Name {
		return false
	}
	in := s.h.buildInput()
	plan, err := workload.BuildPlan(s.h.component, in.DesiredSpec, in.ObservedState)
	if err != nil {
		s.h.t.Fatalf("build the plan for the scale request: %v", err)
	}
	var missing []int32
	for _, inst := range plan.Instances {
		if in.ObservedState.Instance(inst.Index) == nil {
			missing = append(missing, inst.Index)
		}
	}
	if len(missing) == 0 {
		return false
	}
	noun, names := workloadtypes.InstanceNoun(missing)
	action := "wait as empty slots"
	if len(missing) == 1 {
		action = "waits as an empty slot"
	}
	clause := fmt.Sprintf("%s %s %s until the roll resumes.", noun, names, action)
	return hold.Reason == clause || strings.HasSuffix(hold.Reason, ". "+clause)
}

// recordBuilds counts, per revision, the new Instances the create pass
// built in this run (a rebuild of an Instance that ran before is not a
// scale-up's build): what a reader of the report wants to know about a
// scale-up beside a roll.
func (w *scaleWorld) recordBuilds() {
	for _, s := range w.sides {
		for _, r := range w.rows(s) {
			if r.Operation == nil || r.Operation.Type != workloadtypes.InstanceOperationCreate || r.RunningRevision != "" {
				continue
			}
			key := fmt.Sprintf("%s/%d/%d", s.comp, r.Index, r.Incarnation)
			if _, seen := w.builtSeen[key]; seen {
				continue
			}
			w.builtSeen[key] = struct{}{}
			version := w.short(s, r.Operation.TargetRevision)
			switch {
			case r.Operation.TargetRevision == s.h.target.Name:
				w.builtOn["target"]++
			case r.Operation.TargetRevision == s.h.currentRevision:
				w.builtOn["current"]++
			default:
				w.builtOn[version]++
			}
		}
	}
}

// checkBudgets holds every side to its own budget on the count its strategy
// uses, read the way the engine charges it. A breach right after a scale
// is reported in a class of its own: the count the budget is a share of
// just moved under attempts already open.
func (w *scaleWorld) checkBudgets() {
	class := "budget"
	if w.scaled {
		class = "budget-after-scale"
	}
	for _, s := range w.sides {
		rows := w.rows(s)
		rolling := s.h.lifecycle.UpdateStrategy.RollingUpdate
		if s.strategy == workloadtypes.UpdateStrategySurgeThenDrain {
			budget := escalation.PerComponentMaxSurgeBudget(rolling, s.h.replicas)
			if open := escalation.CurrentSurgeInFlight(rows); budget != escalation.BudgetNoLimit && open > budget+w.allowedPastBudget(s, true, budget) {
				w.note(class, "%s has %d surges in flight against its budget of %d at %d Instances", s.comp, open, budget, s.h.replicas)
			}
			continue
		}
		budget := escalation.PerComponentMaxUnavailableBudget(rolling, s.h.replicas)
		if open := escalation.CurrentUnavailableInFlight(rows); budget != escalation.BudgetNoLimit && open > budget+w.allowedPastBudget(s, false, budget) {
			w.note(class, "%s has %d Instances out of rotation against its budget of %d at %d Instances", s.comp, open, budget, s.h.replicas)
		}
	}
}

// allowedPastBudget is how many attempts beyond budget a hunt allows a
// side in flight on one budget kind; none unless the hunt says so.
func (w *scaleWorld) allowedPastBudget(s *scaleSide, surge bool, budget int32) int32 {
	if w.pastBudget == nil {
		return 0
	}
	return w.pastBudget(s, surge, budget)
}

// startedIndices is the set of a side's Instances that have moved toward
// the target, the partition's held ones left out: promoted, open toward
// it, failed toward it, or built on it. A replacement gang's slot and a
// row a scale-down is deleting are not Instances of the count.
func (w *scaleWorld) startedIndices(s *scaleSide) map[int32]bool {
	held := w.heldIndices(s)
	out := map[int32]bool{}
	for _, r := range w.rows(s) {
		if held[r.Index] || replacementOrLeaving(r) {
			continue
		}
		toward := r.Operation != nil && r.Operation.TargetRevision == s.h.target.Name
		if r.RunningRevision == s.h.target.Name || r.TargetRevision == s.h.target.Name || toward {
			out[r.Index] = true
		}
	}
	return out
}

// replacementOrLeaving reports a row that is not an Instance of the count:
// a gang surge's replacement slot, or a row the scale-down is deleting.
func replacementOrLeaving(r workloadtypes.InstanceStatus) bool {
	if r.Operation == nil {
		return false
	}
	if r.Operation.Type == workloadtypes.InstanceOperationDelete {
		return true
	}
	return r.Operation.Step == workloadtypes.UpdateStepGangSurgeTarget || r.Operation.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup
}

// mixGap is how far apart the two sides' new-version shares are, beside
// the gap a ratio rule allows (the tolerance plus one step of each side).
// With preScaleOnly the shares are read over the Instances each side had
// when the last scale landed, so the Instances a scale-up built are left
// out.
func (w *scaleWorld) mixGap(tolerance float64, preScaleOnly bool) (gap, allowed float64, ok bool) {
	allowed = tolerance
	var shares, steps []float64
	for _, s := range []*scaleSide{w.prefill(), w.decode()} {
		held := w.heldIndices(s)
		started := w.startedIndices(s)
		existed := map[int32]bool{}
		for _, idx := range w.indicesAtScale[s] {
			existed[idx] = true
		}
		var movable, moved int32
		for _, r := range w.rows(s) {
			if held[r.Index] || replacementOrLeaving(r) || (preScaleOnly && !existed[r.Index]) {
				continue
			}
			movable++
			if started[r.Index] {
				moved++
			}
		}
		if movable <= 0 {
			return 0, 0, false
		}
		if w.endedBatchUnseen(s) {
			moved = min(moved+w.stepOf(movable), movable)
		}
		shares = append(shares, float64(moved)/float64(movable))
		steps = append(steps, float64(w.stepOf(movable))/float64(movable))
	}
	gap, allowed = shares[0]-shares[1], allowed+steps[0]
	if gap < 0 {
		gap, allowed = -gap, tolerance+steps[1]
	}
	return gap, allowed, true
}

// startedSinceScale reports a start the gates admitted since the last
// scale on an Instance that was there when it landed.
func (w *scaleWorld) startedSinceScale() bool {
	for _, s := range []*scaleSide{w.prefill(), w.decode()} {
		before := w.startedAtScale[s]
		existed := map[int32]bool{}
		for _, idx := range w.indicesAtScale[s] {
			existed[idx] = true
		}
		for idx := range w.startedIndices(s) {
			if existed[idx] && !before[idx] {
				return true
			}
		}
	}
	return false
}

// checkVersionMix holds the two sides' new-version shares within the ratio
// rule's tolerance plus one step of each other while a ratio rule governs
// the pair. A gap a scale opened is named by its cause: the Instances a
// scale-up built on the target, or the Instances a scale-down removed;
// a gap a start widened past the rule is the gates' own.
func (w *scaleWorld) checkVersionMix() {
	if w.cfg.settings.canary || w.cfg.settings.sequential || w.decode() == nil {
		return
	}
	tolerance := float64(0)
	switch {
	case w.recordedRatioRule():
		tolerance = float64(scaleRollTolerance) / 100
	case w.cfg.settings.keepRatio:
		tolerance = float64(scaleRollKeepRatioTolerance) / 100
	default:
		return
	}
	gap, allowed, ok := w.mixGap(tolerance, false)
	if !ok || gap <= allowed+1e-9 {
		return
	}
	class := "version-mix"
	switch {
	case w.rebuiltOnTarget():
		class = "version-mix-after-a-rebuild"
	case !w.cfg.settings.keepRatio:
		class = "version-mix-by-batch-number"
	}
	if w.scaled {
		switch preGap, preAllowed, preOK := w.mixGap(tolerance, true); {
		case preOK && preGap <= preAllowed+1e-9:
			class = "version-mix-from-a-scale-up"
		case !w.startedSinceScale():
			class = "version-mix-from-the-scale"
		}
	}
	w.note(class, "the two sides' new-version shares are %.0f%% apart, more than the tolerance of %.0f%% plus one step of the leading side (%.0f%%)", gap*100, tolerance*100, allowed*100)
}

// classifyEnd reads a settled state: the roll complete, or stopped for a
// reason the operator can see, or a finding.
func (w *scaleWorld) classifyEnd(settled bool) {
	if !settled {
		w.note("did-not-settle", "the world kept changing to the end of the bound: %s", w.picture())
		return
	}
	if w.complete() {
		if w.endChecks != nil {
			w.endChecks()
		}
		return
	}
	countOK := true
	for _, s := range w.sides {
		if int32(len(w.rows(s))) != s.h.replicas {
			countOK = false
		}
	}
	for _, s := range w.sides {
		if s.paused {
			w.note("ends-paused", "the run ends paused: %s", w.picture())
			return
		}
	}
	for _, s := range w.sides {
		if !s.h.heldOn(s.h.target.Name) {
			continue
		}
		if countOK {
			w.note("held", "the retry schedule is spent and the roll holds: %s", w.picture())
		} else {
			w.note("held-with-the-scale-incomplete", "the roll holds on a spent retry schedule and a side is not at its count: %s", w.picture())
		}
		return
	}
	if w.heldByThePartition() {
		w.note("held-by-the-partition", "the partition holds an Instance whose attempt toward the target failed, and the hold names the exits: %s", w.picture())
		return
	}
	var waiting []string
	peers, withoutHold := 0, 0
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		hold := s.h.hold
		if hold == nil {
			withoutHold++
			waiting = append(waiting, fmt.Sprintf("%s stands still with no hold", s.comp))
			continue
		}
		switch hold.Gate {
		case workloadtypes.RolloutHoldGateRatio, workloadtypes.RolloutHoldGatePairing, workloadtypes.RolloutHoldGateSequential:
			peers++
		}
		waiting = append(waiting, fmt.Sprintf("%s holds on %s: %s", s.comp, hold.Gate, hold.Reason))
	}
	class := "holds-for-good"
	switch {
	case !countOK:
		class = "scale-never-completes"
	case withoutHold > 0:
		class = "stands-still-without-a-hold"
	case peers >= 2:
		class = "two-gates-wait-on-each-other"
	}
	if w.endClass != nil {
		class = w.endClass(class)
	}
	w.note(class, "%s; %s", strings.Join(waiting, "; "), w.picture())
}

// heldByThePartition reports a settled end where a side holds on the
// partition's own hold (an Instance it holds whose attempt toward the
// target failed; the hold names lowering the partition and pushing
// another revision as the exits) and every other side still rolling
// holds on a gate of its own, waiting on that side.
func (w *scaleWorld) heldByThePartition() bool {
	onPartition := false
	for _, s := range w.sides {
		if w.sideComplete(s) {
			continue
		}
		hold := s.h.hold
		if hold == nil {
			return false
		}
		if hold.Gate == workloadtypes.RolloutHoldGateRetryBlock && strings.Contains(hold.Reason, "which the partition of") {
			onPartition = true
		}
	}
	return onPartition
}

// scaleTickBound is the most ticks one play may take.
func scaleTickBound(full bool) int {
	if full {
		return 200
	}
	return 120
}

// scaleTickBudget is the most ticks one configuration may spend; the moves
// left when it is spent are counted as skipped, so a run on a slower
// machine reads the same first moves.
func scaleTickBudget(full bool) int {
	if full {
		return 8000
	}
	return 4000
}

// budget is the tick budget of this world: the hunt's, else the mode's.
func (w *scaleWorld) budget(full bool) int {
	if w.tickBudget > 0 {
		return w.tickBudget
	}
	return scaleTickBudget(full)
}

// explore runs one configuration: the plain roll with its moments kept,
// every move from every moment played to its end, then the random runs.
func (w *scaleWorld) explore(full bool, seed int64, runs int) {
	w.t.Helper()
	maxTicks := scaleTickBound(full)
	w.reachIdle()
	snaps := w.captureMoments(maxTicks)
	for _, m := range []scaleMoment{scaleAtIdle, scaleAtSettling, scaleAtRotating, scaleAtDraining, scaleAtLast, scaleAtHeld, scaleAtCanaryStep} {
		snap := snaps[m]
		if snap == nil {
			continue
		}
		w.restore(snap)
		moves := w.movesAt(m, full)
		for _, mv := range moves {
			if w.ticks >= w.budget(full) {
				w.skipped++
				continue
			}
			w.restore(snap)
			w.path = append(w.path, "at "+m.String())
			w.apply(mv)
			if m == scaleAtIdle {
				w.push(fixedImage)
			}
			w.probes++
			w.classifyEnd(w.playOut(maxTicks))
		}
	}
	w.randomRuns(snaps[scaleAtIdle], seed, runs, maxTicks, full)
}

// randomRuns plays the roll from idle with up to three moves at random
// ticks, under a fixed seed.
func (w *scaleWorld) randomRuns(idle *scaleSnapshot, seed int64, runs, maxTicks int, full bool) {
	w.t.Helper()
	rng := rand.New(rand.NewSource(seed))
	for run := 0; run < runs; run++ {
		if w.ticks >= w.budget(full) {
			w.skipped++
			continue
		}
		w.restore(idle)
		w.path = append(w.path, fmt.Sprintf("random run %d", run+1))
		w.push(fixedImage)
		w.probes++
		left := 3
		settling := w.startSettling()
		settled := false
		for i := 0; i < maxTicks && !settled; i++ {
			if left > 0 && rng.Intn(5) == 0 {
				moves := w.movesAt(scaleAtRotating, full)
				w.apply(moves[rng.Intn(len(moves))])
				left--
				settling = w.startSettling()
			}
			settled = settling.observe(w, w.tick())
		}
		w.classifyEnd(settled)
	}
}

// scaleReferenceConfigs are the configurations every run explores: the
// reference shapes under their reference settings, one shape per
// setting, the gangs on the smallest shape, so the bounded run stays
// under five minutes.
func scaleReferenceConfigs() []scaleConfig {
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	return []scaleConfig{
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: surge, decode: surge, keepRatio: true}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, maintainRatio: true}},
		{shape: scaleShape{12, 4, 1}, settings: scaleSettings{prefill: surge, decode: surge, policy: true}},
		{shape: scaleShape{12, 4, 2}, settings: scaleSettings{prefill: recreate, decode: recreate, keepRatio: true, firstSide: v1beta1.DecoderComponent}},
		{shape: scaleShape{24, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, partition: 2}},
		{shape: scaleShape{30, 10, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, policy: true, followerMax: true}},
		{shape: scaleShape{20, 10, 1}, settings: scaleSettings{prefill: recreate, decode: surge, canary: true}},
		{shape: scaleShape{12, 4, 4}, settings: scaleSettings{prefill: surge, decode: surge, policy: true}},
		{shape: scaleShape{12, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, router: true}},
		{shape: scaleShape{16, 8, 1}, settings: scaleSettings{prefill: recreate, decode: recreate, sequential: true}},
	}
}

// scaleConfigs lists the configurations of a run: the reference ones, and
// in full mode a seeded sample of the whole product of shapes, gang sizes,
// strategy pairs and settings.
func scaleConfigs(full bool) []scaleConfig {
	configs := scaleReferenceConfigs()
	if !full {
		return configs
	}
	recreate, surge := workloadtypes.UpdateStrategyRecreatePod, workloadtypes.UpdateStrategySurgeThenDrain
	shapes := [][2]int32{{12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}
	pods := []int32{1, 2, 4, 8}
	strategies := [][2]workloadtypes.UpdateStrategyType{{recreate, recreate}, {surge, surge}, {recreate, surge}, {surge, recreate}}
	variants := []scaleSettings{
		{},
		{maintainRatio: true},
		{keepRatio: true},
		{keepRatio: true, firstSide: v1beta1.DecoderComponent},
		{keepRatio: true, firstSide: v1beta1.EngineComponent},
		{partition: 2},
		{canary: true},
		{policy: true},
		{policy: true, followerMax: true},
		{router: true},
		{sequential: true},
		{maintainRatio: true, policy: true},
		{keepRatio: true, policy: true},
		{partition: 2, policy: true},
	}
	var all []scaleConfig
	seen := map[string]bool{}
	for _, cfg := range configs {
		seen[cfg.String()] = true
	}
	for _, shape := range shapes {
		for _, p := range pods {
			if (shape[0]+shape[1])*p > scaleFullPodCeiling {
				continue
			}
			for _, pair := range strategies {
				for _, variant := range variants {
					settings := variant
					settings.prefill, settings.decode = pair[0], pair[1]
					cfg := scaleConfig{shape: scaleShape{shape[0], shape[1], p}, settings: settings}
					if !seen[cfg.String()] {
						all = append(all, cfg)
					}
				}
			}
		}
	}
	rng := rand.New(rand.NewSource(1))
	rng.Shuffle(len(all), func(i, j int) { all[i], all[j] = all[j], all[i] })
	if len(all) > scaleFullSample {
		all = all[:scaleFullSample]
	}
	return append(configs, all...)
}

// scaleFullSample is how many sampled configurations the full run adds to
// the reference ones; scaleFullPodCeiling keeps the sample to fleets the
// fake cluster rolls in the run's time (a tick costs about a millisecond
// per pod and a configuration spends thousands of ticks).
const (
	scaleFullSample     = 30
	scaleFullPodCeiling = 160
)

// scaleExpectedEnds are the ends a run may reach that are not findings: a
// spent retry schedule holds the roll by design, a run that ends paused
// waits for the operator, and the partition's hold on a failed attempt
// names its exits.
var scaleExpectedEnds = map[string]bool{"held": true, "ends-paused": true, "held-by-the-partition": true}

// knownScaleFindingClasses are the finding classes the model shows on
// main today, each with the picture behind it. A finding in a known class
// is reported and does not fail the run; a change of behaviour removes its entry and the
// lock test that holds the picture.
var knownScaleFindingClasses = map[string]string{
	"budget-after-scale":             "a scale-down lands under attempts already open: the engine finishes them rather than stop them, so the share the new count allows is exceeded until they serve",
	"held-with-the-scale-incomplete": "a side that exhausts its own retries leaves its new Instance unbuilt. A peer that waits for that side names its empty slot",
	"version-mix-from-the-scale":     "a scale-down removes Instances by index and rank, not by version, so the shares the two sides have moved can end further apart than the tolerance with no start admitted; the gates re-plan from the new counts and the gap closes as the roll goes on",
	"version-mix-from-a-scale-up":    "adding Instances on the target revision can take the scaled side past the ratio tolerance",
	"version-mix":                    "under keepRatio a move that changes the plan's inputs mid-roll (a resize, a partition, a roll back) re-plans the batches from the new counts, and a side's started count can fall a batch behind in the new plan, so a side the step was holding opens one more batch than it allowed before",
	"version-mix-after-a-rebuild":    "an Instance that lost its pods is rebuilt on the target revision, the repair's rule, and counts as a start the batch plan never made, so its side stands one Instance past its batch",
	"version-mix-by-batch-number":    "under maintainRatio without keepRatio the batch step pairs batch numbers, each side on its own ten-percent step, and the lockstep is not consulted for the members it governs, so wherever the two sides' shares per batch differ (after a resize, under a partition, by shape) their versions drift apart by the difference every batch, past the tolerance with no hold (held by TestScaleBesideARoll_ADecoderScaledToElevenOutrunsTheEngineUnderTheRatioRule)",
}

type scaleExample struct {
	cfg     scaleConfig
	finding scaleFinding
}

// scaleResult is what one configuration's exploration found.
type scaleResult struct {
	cfg                                               scaleConfig
	states, ticks, passes, gateCalls, probes, skipped int
	counts                                            map[string]int
	findings                                          map[string]scaleFinding
	builtOn                                           map[string]int
	took                                              time.Duration
}

// scaleHunt is one exploration of the shared world: its configurations,
// what it installs on each world (its own move lists and checks), and the
// classes it reads as expected ends or as known pictures of the current engine.
type scaleHunt struct {
	full         bool
	runs         int
	configs      []scaleConfig
	setup        func(w *scaleWorld)
	expectedEnds map[string]bool
	known        map[string]string
}

// scaleHuntMode reads a hunt's environment: full mode and the text a
// configuration's name must carry.
func scaleHuntMode(fullEnv, onlyEnv string) (full bool, only string) {
	return os.Getenv(fullEnv) == "full", os.Getenv(onlyEnv)
}

// scaleHuntRuns is the random runs per configuration: six in full mode.
func scaleHuntRuns(full bool) int {
	if full {
		return 6
	}
	return 1
}

// keepScaleConfigs keeps the configurations keep admits whose name carries
// only, when only is set.
func keepScaleConfigs(configs []scaleConfig, keep func(scaleConfig) bool, only string) []scaleConfig {
	var out []scaleConfig
	for _, cfg := range configs {
		if keep(cfg) && (only == "" || strings.Contains(cfg.String(), only)) {
			out = append(out, cfg)
		}
	}
	return out
}

// runScaleHunt runs a hunt's configurations, one subtest per configuration
// in parallel, and reports every class, failing on the classes that are
// neither expected ends nor known.
func runScaleHunt(t *testing.T, hunt scaleHunt) {
	t.Helper()
	start := time.Now()
	results := make([]scaleResult, len(hunt.configs))
	t.Run("configurations", func(t *testing.T) {
		for i, cfg := range hunt.configs {
			t.Run(strings.ReplaceAll(cfg.String(), "/", "_"), func(t *testing.T) {
				t.Parallel()
				began := time.Now()
				w := newScaleWorld(t, cfg)
				if hunt.setup != nil {
					hunt.setup(w)
				}
				w.explore(hunt.full, 1, hunt.runs)
				results[i] = scaleResult{cfg: cfg, states: len(w.seen), ticks: w.ticks, passes: w.passes, gateCalls: w.gateCalls, probes: w.probes, skipped: w.skipped,
					counts: w.counts, findings: w.findings, builtOn: w.builtOn, took: time.Since(began)}
			})
		}
	})
	reportScaleHunt(t, hunt, results, time.Since(start))
}

// scaleHuntTotals sums the counts of every configuration's result.
type scaleHuntTotals struct {
	states, ticks, passes, gateCalls, probes, skipped int
	classes                                           map[string]int
	configurations                                    map[string]int
	builtOn                                           map[string]int
	examples                                          map[string][]scaleExample
}

// reportScaleHunt logs every configuration and every class with its first
// pictures, and fails on a class that is neither an expected end nor known.
func reportScaleHunt(t *testing.T, hunt scaleHunt, results []scaleResult, took time.Duration) {
	t.Helper()
	totals := scaleHuntTotals{classes: map[string]int{}, configurations: map[string]int{}, builtOn: map[string]int{}, examples: map[string][]scaleExample{}}
	for n, res := range results {
		totals.states += res.states
		totals.ticks += res.ticks
		totals.passes += res.passes
		totals.gateCalls += res.gateCalls
		totals.probes += res.probes
		totals.skipped += res.skipped
		var parts []string
		for class, c := range res.counts {
			totals.classes[class] += c
			parts = append(parts, fmt.Sprintf("%s=%d", class, c))
		}
		sort.Strings(parts)
		for revision, c := range res.builtOn {
			totals.builtOn[revision] += c
		}
		t.Logf("config %d/%d [%s]: %d states, %d ticks, %d probes (%d skipped past the tick budget), built %v, %s: %s", n+1, len(results), res.cfg, res.states, res.ticks, res.probes, res.skipped, res.builtOn, res.took.Round(time.Second), strings.Join(parts, " "))
		for class, f := range res.findings {
			totals.configurations[class]++
			if len(totals.examples[class]) < 6 {
				totals.examples[class] = append(totals.examples[class], scaleExample{cfg: res.cfg, finding: f})
			}
		}
	}
	classes := make([]string, 0, len(totals.classes))
	for class := range totals.classes {
		classes = append(classes, class)
	}
	sort.Strings(classes)
	t.Logf("%d configurations, %d states, %d ticks, %d passes, %d gate questions, %d probes (%d skipped past the tick budget), scale-up Instances built on %v, %s", len(results), totals.states, totals.ticks, totals.passes, totals.gateCalls, totals.probes, totals.skipped, totals.builtOn, took.Round(time.Second))
	for _, class := range classes {
		t.Logf("%s: %d states in %d configurations", class, totals.classes[class], totals.configurations[class])
		for _, ex := range totals.examples[class] {
			t.Logf("  [%s]\n    %s\n    path: %s\n    state: %s", ex.cfg, ex.finding.message, ex.finding.path, ex.finding.state)
		}
		switch {
		case hunt.expectedEnds[class]:
		case hunt.known[class] != "":
			t.Logf("  known: %s", hunt.known[class])
		default:
			t.Errorf("%s: %d states (first: %s: %s)", class, totals.classes[class], totals.examples[class][0].cfg, totals.examples[class][0].finding.message)
		}
	}
}

// Choosing updates after the operator changes rollout settings.

// scaleRolling is a side's own rollingUpdate budgets as the operator wrote
// them: each field a count or a percentage, or empty for unset. Unwritten,
// the configuration's budget stands on the field the strategy uses.
type scaleRolling struct {
	written            bool
	surge, unavailable string
}

// budgetValue parses a budget field as written; an empty field is unset.
func budgetValue(v string) *intstr.IntOrString {
	if v == "" {
		return nil
	}
	parsed := intstr.Parse(v)
	return &parsed
}

// setStrategy writes a side's update strategy and the budgets the operator
// wrote with it, and records the attempts open at the edit for the
// readings that let them finish.
func (w *scaleWorld) setStrategy(s *scaleSide, strategy workloadtypes.UpdateStrategyType, budgets scaleRolling) {
	w.noteOpenAttempts(s)
	s.strategy = strategy
	s.rolling = budgets
	w.render(s)
}

// setBudgets writes a side's own maxSurge and maxUnavailable.
func (w *scaleWorld) setBudgets(s *scaleSide, budgets scaleRolling) {
	w.noteOpenAttempts(s)
	s.rolling = budgets
	w.render(s)
}

// setGroupBudget writes the rolling group's maxSurge and maxUnavailable on
// the live spec, which the coordination gates read as it is now.
func (w *scaleWorld) setGroupBudget(text string) {
	for _, s := range w.sides {
		w.noteOpenAttempts(s)
	}
	group := &w.isvc.Spec.Rollout.Groups[0]
	if group.RollingUpdate == nil {
		return
	}
	value := intstr.Parse(text)
	group.RollingUpdate.MaxSurge = &value
	group.RollingUpdate.MaxUnavailable = &value
}

// noteOpenAttempts hands the attempts a side has open to the strategy
// hunt's readings, when one is installed, before an edit changes what
// the budgets allow.
func (w *scaleWorld) noteOpenAttempts(s *scaleSide) {
	if w.openAttempts != nil {
		w.openAttempts(s)
	}
}
