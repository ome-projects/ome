package workload

import (
	"context"
	"flag"
	"strconv"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Fixtures for tests inside the workload package.

// Test-only seams for the external test package: the hold pass is
// engine-internal (invoked only by Reconcile), and the snapshot's pod
// buckets are otherwise materialized from a client.

// HoldPassForTest invokes the hold pass alone — what a paused Component
// runs without the repair that follows it.
func HoldPassForTest(ctx context.Context, deps types.Deps, input types.ReconcileInput, plan types.ComponentPlan, snapshot *ObservedSnapshot) error {
	_, err := runHoldPass(ctx, deps, input, plan, snapshot, nil)
	return err
}

// SnapshotWithPodsForTest returns a snapshot whose pod buckets are
// pre-materialized for both read sources, so tests supply the bucketed
// pods without a client.
func SnapshotWithPodsForTest(input types.ReconcileInput, byIdx map[int32][]*corev1.Pod) *ObservedSnapshot {
	return SnapshotWithDistinctPodsForTest(input, byIdx, byIdx)
}

// SnapshotWithRevisionsForTest is SnapshotWithPodsForTest with the
// running revisions' recorded PodSpecs pre-materialized by revision name,
// so a plan that judges a single-pod in-place start's diff needs no
// client either. A revision absent from specs reads as gone.
func SnapshotWithRevisionsForTest(input types.ReconcileInput, byIdx map[int32][]*corev1.Pod, specs map[string]*corev1.PodSpec) *ObservedSnapshot {
	snapshot := SnapshotWithPodsForTest(input, byIdx)
	snapshot.runningSpecs = make(map[string]memoPodSpec, len(specs))
	for name, spec := range specs {
		snapshot.runningSpecs[name] = memoPodSpec{spec: spec}
	}
	for _, row := range input.ObservedState.InstanceStatuses {
		if row.RunningRevision == "" {
			continue
		}
		if _, ok := snapshot.runningSpecs[row.RunningRevision]; !ok {
			snapshot.runningSpecs[row.RunningRevision] = memoPodSpec{}
		}
	}
	return snapshot
}

// SnapshotWithDistinctPodsForTest keeps the API-reader and cache views
// separate so tests can model informer lag.
func SnapshotWithDistinctPodsForTest(input types.ReconcileInput, liveByIdx, cachedByIdx map[int32][]*corev1.Pod) *ObservedSnapshot {
	live, err := NewDecisionObservation(input.ObservedState.InstanceStatuses,
		NewAPIReaderSelectorPodObservation(nil, liveByIdx))
	if err != nil {
		panic(err)
	}
	cached, err := NewDecisionObservation(input.ObservedState.InstanceStatuses,
		NewCachedSelectorPodObservation(nil, cachedByIdx))
	if err != nil {
		panic(err)
	}
	return &ObservedSnapshot{
		input:  input,
		insts:  input.ObservedState.InstanceStatuses,
		live:   memoObservation{done: true, observation: live},
		cached: memoObservation{done: true, observation: cached},
	}
}

// The provenance readers. Production code never reads an observation's
// epoch, source or scope back: the constructors refuse a read that does not
// fit the epoch, and the tests check which read built the observation.

func (o PodObservation) Source() PodObservationSource { return o.source }

func (o PodObservation) Scope() PodObservationScope { return o.scope }

func (o ComponentObservation) Epoch() ObservationEpoch { return o.epoch }

func (o ComponentObservation) PodSource() PodObservationSource { return o.pods.Source() }

func (o ComponentObservation) PodScope() PodObservationScope { return o.pods.Scope() }

// PlanUpdateSelectionForTest is the update selection of one plan,
// planUpdateSelection, for the tests outside the package that measure it
// alone.
func PlanUpdateSelectionForTest(ctx context.Context, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot) (UpdateSelection, time.Duration, error) {
	return planUpdateSelection(ctx, input, plan, target, snapshot)
}

// ReplacesUnservingPodSetLogKeyForTest is the key the "update selected"
// line carries the ReplacesUnservingPodSet flag under, for the tests
// outside the package that read the line.
const ReplacesUnservingPodSetLogKeyForTest = replacesUnservingPodSetLogKey

// Building the desired set of instances.

// singlePodDesired builds a single-pod WorkloadDesiredSpec for tests.
// replicas <= 0 mirrors the production path where MinReplicas=nil/0
// defaults to 1.
func singlePodDesired(replicas int32, lifecycle types.Lifecycle) types.WorkloadDesiredSpec {
	return types.WorkloadDesiredSpec{
		Replicas:  replicas,
		Runners:   []types.Runner{{Name: "default", Size: 1}},
		Lifecycle: lifecycle,
	}
}

func multiPodDesired(replicas, workerSize int32, lifecycle types.Lifecycle) types.WorkloadDesiredSpec {
	return types.WorkloadDesiredSpec{
		Replicas: replicas,
		MultiPod: true,
		Runners: []types.Runner{
			{Name: "leader", Size: 1},
			{Name: "worker", Size: workerSize},
		},
		Lifecycle: lifecycle,
	}
}

// Checking the pods of instances already updated.

// RolledSetReadingForTest reads every planned Instance for the roll's open
// work alone (updateSelectionPass.recordRolledSet), as the update selection
// does before it reads an Instance's trigger, and returns what it recorded:
// the Instances on the target that do not serve it, the crashed ones among
// them, and the crashed ones out of rotation.
func RolledSetReadingForTest(ctx context.Context, input types.ReconcileInput, plan types.ComponentPlan, target *appsv1.ControllerRevision, snapshot *ObservedSnapshot) (UpdateSelection, error) {
	p, err := readUpdateSelection(ctx, input, plan, target, snapshot)
	if err != nil {
		return UpdateSelection{}, err
	}
	for _, inst := range p.plan.Instances {
		p.recordRolledSet(p.candidate(inst))
	}
	return p.selection, nil
}

// Selecting the instance indexes to keep or create.

var updateIndexSelection = flag.Bool("update-index-selection", false, "re-record testdata/index_selection_pictures.json and testdata/index_selection_allocations.json from this run")

// indexPicture is one input of the plan's index selection: the rows a
// Component records, the count it is asked for, the retry blocks, the
// Instances on a cordoned node and the revision the roll converges to.
type indexPicture struct {
	rows       []types.InstanceStatus
	replicas   int32
	blocks     []types.RetryBlock
	cordoned   map[int32]struct{}
	rollTarget string
}

// chosen is the selection's answer on the picture.
func (pic indexPicture) chosen() []int32 {
	return instancePlanIndices(pic.rows, pic.replicas, pic.blocks, pic.cordoned, pic.rollTarget)
}

// instancePlanIndices plans from published rows when the caller has no pod observation.
func instancePlanIndices(rows []types.InstanceStatus, replicas int32, blocks []types.RetryBlock, cordoned map[int32]struct{}, rollTarget string) []int32 {
	observed := types.WorkloadObservedState{InstanceStatuses: rows, RetryBlocks: blocks, CordonedInstances: cordoned, RollTarget: rollTarget}
	return plannedInstanceIndices(&observed, replicas, nil)
}

const (
	pictureRevisionA = "comp-rev-aaaaaaaa"
	pictureRevisionB = "comp-rev-bbbbbbbb"
)

// gangSurgeReplacementRow is the row a gang surge claims its replacement's
// index with, at the step given.
func gangSurgeReplacementRow(index int32, phase types.InstancePhase, step string) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Phase: phase,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, TargetRevision: pictureRevisionB}}
}

// promotedReplacement is a replacement row that carries the proof a move
// or a surge demands: first generation, slot 0, Ready on rev, nothing open.
func promotedReplacement(index int32, rev string) types.InstanceStatus {
	return types.InstanceStatus{Index: index, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: rev}
}

// Shortening the grace period after a gang loses its leader.

// leaderGoneSidePod is one pod of Instance 0 of one side of the service
// svc. A deleted pod shows a grace of 480 s and a deletion time 480 s
// ahead of now.
func leaderGoneSidePod(component types.ComponentType, runner string, ordinal int, deleted bool, now time.Time) *corev1.Pod {
	name := "svc-" + string(component) + "-0-" + runner + "-" + strconv.Itoa(ordinal)
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: "prod",
			UID:       k8stypes.UID(name + "-uid"),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: "svc",
				constants.OMEComponentLabel:           string(component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelInstanceIdx:                "0",
				query.LabelInstanceIncarnation:        "1",
				query.LabelRunner:                     runner,
			},
		},
		Spec:   corev1.PodSpec{NodeName: "node-a", Containers: []corev1.Container{{Name: "main", Image: "test:v1"}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	if deleted {
		at := metav1.NewTime(now.Add(480 * time.Second))
		grace := int64(480)
		pod.DeletionTimestamp = &at
		pod.DeletionGracePeriodSeconds = &grace
		pod.Finalizers = []string{"test.example.com/keeps-the-object"}
	}
	return pod
}
