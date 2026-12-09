package workload_test

import (
	"context"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/holds"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Planning a move while a rollout owns the replacement.

// TestPlan_MigrationRequestWaitsForAGangSurgeToResolve: a fresh
// migration record adds one more surge Instance, so it is not driven
// while another surge is already counted. The source carries the Surge
// step for as long as the replacement gang exists — through the
// marker's own retirement — so the request waits for the pair to
// resolve rather than stacking a second lot of extra capacity, and the
// plan selects it as waiting for the roll so the pass names the wait.
//
// Cells: instance/Update/GangSurgeTarget/spec.migrateRequest/before, instance/Update/GangSurgeTargetCleanup/spec.migrateRequest/before
func TestPlan_MigrationRequestWaitsForAGangSurgeToResolve(t *testing.T) {
	for _, step := range []string{
		types.UpdateStepGangSurgeTarget,
		types.UpdateStepGangSurgeTargetCleanup,
	} {
		t.Run(step, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = gangSurgePair(time.Now(), 1, step)
			in.ObservedState.Migrations = []types.MigrationRecord{{
				RequestUUID: "request-a",
				Trigger:     types.MigrationTriggerManual,
				Phase:       types.MigrationPhaseAccepted,
			}}
			plan, err := workload.BuildPlan(types.ComponentEngine, in.DesiredSpec, in.ObservedState)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			plan.MigrationMode = types.MigrationModeSurge

			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
				Namespace: "prod", Name: gangPairTarget,
			}}
			sourcePod := enginePod("llama-70b", "prod", 0)
			surgePod := enginePod("llama-70b", "prod", 1)
			surgePod.Labels[query.LabelRevisionHash] = query.RevisionFromName(gangPairTarget).Hash()
			d := planTargetOrFail(t, in, plan, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {sourcePod}, 1: {surgePod}}))

			if a := findAction(d, workload.ActionMigrate); a == nil || a.Migration == nil || a.Migration.Head != nil ||
				a.Migration.WaitingForRoll == nil || a.Migration.WaitingForRoll.RequestUUID != "request-a" {
				t.Fatalf("the record must wait for the roll, not be driven, while the gang surge is in flight: %+v", a)
			}

			// Counter-case: the same record with no surge counted is
			// driven, so the deferral above is the surge's doing and not
			// a record the selector would have skipped anyway.
			in.ObservedState.InstanceStatuses = []types.InstanceStatus{
				{Index: 0, Incarnation: 1, Phase: types.InstancePhaseReady, RunningRevision: gangPairTarget},
			}
			free, err := workload.BuildPlan(types.ComponentEngine, in.DesiredSpec, in.ObservedState)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			free.MigrationMode = types.MigrationModeSurge
			d = planTargetOrFail(t, in, free, target, planSnapshot(in, map[int32][]*corev1.Pod{0: {sourcePod}}))
			if a := findAction(d, workload.ActionMigrate); a == nil || a.Migration == nil || a.Migration.Head == nil {
				t.Fatalf("with no surge counted the same record must be driven; got %v", actionKinds(d))
			}
		})
	}
}

// TestPlan_MigrationRequestWaitsForASurgeCycleToResolve: a fresh
// migration adds one more surge Instance, so it is not driven while a
// SurgeThenDrain cycle is already counted — at either of its steps. The
// request waits in its record rather than stacking a second lot of extra
// capacity on the Component, selected as waiting for the roll so the
// pass names the wait on it.
//
// Cells: instance/Update/Surge/spec.migrateRequest/before, instance/Update/SurgeDrain/spec.migrateRequest/before
func TestPlan_MigrationRequestWaitsForASurgeCycleToResolve(t *testing.T) {
	for _, step := range []string{types.UpdateStepSurge, types.UpdateStepSurgeDrain} {
		t.Run(step, func(t *testing.T) {
			in := minimalInput(t)
			forbidMutations(t, &in)
			in.ObservedState.InstanceStatuses = surgeSourceRow(time.Now(), step, 1)
			in.ObservedState.Migrations = []types.MigrationRecord{{
				RequestUUID: "request-a",
				Trigger:     types.MigrationTriggerManual,
				Phase:       types.MigrationPhaseAccepted,
			}}
			plan, err := workload.BuildPlan(types.ComponentEngine, in.DesiredSpec, in.ObservedState)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			plan.MigrationMode = types.MigrationModeSurge

			target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
				Namespace: "prod", Name: gangPairTarget,
			}}
			sourcePod := enginePod("llama-70b", "prod", 0)
			surgePod := enginePod("llama-70b", "prod", 1)
			surgePod.Labels[query.LabelRevisionHash] = query.RevisionFromName(gangPairTarget).Hash()
			d := planTargetOrFail(t, in, plan, target,
				planSnapshot(in, map[int32][]*corev1.Pod{0: {sourcePod}, 1: {surgePod}}))

			if a := findAction(d, workload.ActionMigrate); a == nil || a.Migration == nil || a.Migration.Head != nil ||
				a.Migration.WaitingForRoll == nil || a.Migration.WaitingForRoll.RequestUUID != "request-a" {
				t.Fatalf("the record must wait for the roll, not be driven, while the surge is in flight: %+v", a)
			}
		})
	}
}

// A scale-down keeps the rows on a sound revision ahead of the rows on a
// revision the retry ladder reads as failing, whatever the phases say: a
// Ready row there is the pause between crashes, and keeping it over the
// running revision's row would land the push by attrition and leave the
// Component on a revision the ladder has given up on. Within each class
// the serving rows are kept first, then the lowest index.
//
// Cells: instance/Ready/spec.replicasDown/before, instance/Restart/Drain/spec.replicasDown/before, instance/Failed/spec.replicasDown/before
func TestBuildPlan_ScaleDownKeepsARunningRevisionRowOverAFailingRevisionOne(t *testing.T) {
	const running, pushed = "svc-engine-aaaaaaaa", "svc-engine-bbbbbbbb"
	now := metav1.Now()
	earlier := metav1.NewTime(now.Add(-time.Minute))
	held := []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockHeld}}
	backoff := []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockBackoff, NextRetryAt: &now}}
	readyOn := func(idx int32, rev string) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: rev, PodCount: 1, ServingPodCount: 1, ReadySince: &earlier}
	}
	restartingOn := func(idx int32, rev string) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseRestarting, RunningRevision: rev, PodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationRestart, Step: types.RestartStepDrain}}
	}
	remembering := func(idx int32, rev string) types.InstanceStatus {
		row := readyOn(idx, rev)
		row.LastFailure = &types.InstanceTermination{Reason: "CrashLoopBackOff", Time: now}
		return row
	}
	failedToward := func(idx int32, from, to string) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseFailed, RunningRevision: from, TargetRevision: to, PodCount: 1}
	}
	cases := []struct {
		name   string
		rows   []types.InstanceStatus
		blocks []types.RetryBlock
		want   []int32
	}{
		{"a Ready row on a Held revision leaves before a Restarting row on the running revision",
			[]types.InstanceStatus{readyOn(0, pushed), restartingOn(1, running)}, held, []int32{1}},
		{"a Ready row on a Held revision leaves before a Ready row on the running revision whatever the index order",
			[]types.InstanceStatus{readyOn(0, pushed), readyOn(1, running)}, held, []int32{1}},
		{"a Backoff block reads the revision the same way",
			[]types.InstanceStatus{readyOn(0, pushed), restartingOn(1, running)}, backoff, []int32{1}},
		{"a Ready row remembering the crash a retry in flight answers leaves before one that does not",
			[]types.InstanceStatus{remembering(0, running), readyOn(1, running)}, []types.RetryBlock{{TargetRevision: running, State: types.RetryBlockRetryInProgress}}, []int32{1}},
		{"a failure record on a revision with no block does not rank the row down",
			[]types.InstanceStatus{remembering(0, running), readyOn(1, running)}, nil, []int32{0}},
		{"a Failed row pinned to the failing revision leaves before a serving row on it",
			[]types.InstanceStatus{failedToward(0, running, pushed), readyOn(1, pushed)}, held, []int32{1}},
		{"with every row on the failing revision the serving row is kept",
			[]types.InstanceStatus{readyOn(0, pushed), restartingOn(1, pushed)}, held, []int32{0}},
		{"rows on a sound revision keep the lowest index",
			[]types.InstanceStatus{readyOn(0, running), readyOn(1, running)}, held, []int32{0}},
		{"an attempt in flight on the revision does not read it as failing",
			[]types.InstanceStatus{readyOn(0, pushed), readyOn(1, running)}, []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockRetryInProgress}}, []int32{0}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := types.WorkloadObservedState{InstanceStatuses: tc.rows, RetryBlocks: tc.blocks}
			plan, err := workload.BuildPlan(types.ComponentEngine, types.WorkloadDesiredSpec{Replicas: 1}, observed)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			got := make([]int32, 0, len(plan.Instances))
			for _, inst := range plan.Instances {
				got = append(got, inst.Index)
			}
			if diff := cmp.Diff(tc.want, got); diff != "" {
				t.Fatalf("the plan must keep the running revision's row over a failing revision's (-want +got):\n%s", diff)
			}
		})
	}
}

// A scale-down reads the cordoned Instances the adapter projects: the
// Instance with a pod on a cordoned node leaves first even when it is the
// healthiest and lowest index, and the extras are exactly the rows the
// plan dropped.
//
// Cells: instance/Ready/spec.replicasDown/before
func TestBuildPlan_ScaleDownRemovesTheCordonedInstanceFirst(t *testing.T) {
	healthy := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, PodCount: 1, ServingPodCount: 1}
	}
	creating := types.InstanceStatus{Index: 1, Phase: types.InstancePhaseCreating, PodCount: 1,
		Operation: &types.InstanceOperation{Type: types.InstanceOperationCreate, Step: "CreatePods"}}
	rows := []types.InstanceStatus{healthy(0), creating, healthy(2), healthy(3)}
	cases := []struct {
		name     string
		rows     []types.InstanceStatus
		cordoned map[int32]struct{}
		replicas int32
		extras   []int32
	}{
		{"no cordoned node: the Creating row and then the highest index leave", rows, nil, 2, []int32{1, 3}},
		{"the healthy lowest index on a cordoned node leaves first", rows, map[int32]struct{}{0: {}}, 3, []int32{0}},
		{"then the usual order among the rest", rows, map[int32]struct{}{0: {}}, 2, []int32{0, 1}},
		{"a Creating row with no operation leaves before the cordoned row: nothing drives it",
			[]types.InstanceStatus{healthy(0), {Index: 1, Phase: types.InstancePhaseCreating, PodCount: 1}, healthy(2), healthy(3)},
			map[int32]struct{}{0: {}}, 3, []int32{1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := types.WorkloadObservedState{InstanceStatuses: tc.rows, CordonedInstances: tc.cordoned}
			plan, err := workload.BuildPlan(types.ComponentEngine, types.WorkloadDesiredSpec{Replicas: tc.replicas}, observed)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			if diff := cmp.Diff(tc.extras, workload.ScaleDownExtras(tc.rows, plan)); diff != "" {
				t.Fatalf("scale-down extras (-want +got):\n%s", diff)
			}
		})
	}
}

// A move that expires restores its source and releases its replacement
// index, leaving that row Creating with no operation. The plan that
// follows reads the released row as the one extra to retire, whatever
// else stands beside it: a Failed attempt on a revision in backoff keeps
// its place in the count, and with it the pod that could serve again.
//
// Cells: instance/Failed/timer.migrationDeadline/before, instance/Update/Drain/timer.migrationDeadline/before
func TestBuildPlan_ExpiredMoveReleasesTheExtraBesideAFailedAttempt(t *testing.T) {
	const running, pushed = "comp-rev-v1aaaaaa", "comp-rev-v2bbbbbb"
	serving := func(idx int32) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: running, PodCount: 1, ServingPodCount: 1}
	}
	rows := []types.InstanceStatus{
		{Index: 0, Phase: types.InstancePhaseFailed, RunningRevision: running, TargetRevision: pushed, PodCount: 1},
		serving(1),
		serving(2),
		{Index: 3, Phase: types.InstancePhaseCreating, PodCount: 1},
	}
	observed := types.WorkloadObservedState{
		InstanceStatuses: rows,
		RetryBlocks:      []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockBackoff}},
	}
	plan, err := workload.BuildPlan(types.ComponentEngine, types.WorkloadDesiredSpec{Replicas: 3}, observed)
	if err != nil {
		t.Fatalf("BuildPlan: %v", err)
	}
	if diff := cmp.Diff([]int32{3}, workload.ScaleDownExtras(rows, plan)); diff != "" {
		t.Fatalf("the released replacement must be the extra, not the Failed attempt whose pod still runs (-want +got):\n%s", diff)
	}
}

// A scale-down keeps a source whose SurgeThenDrain replacement is coming
// up ahead of every steady row: removing it throws the replacement's
// progress away, and the steady Instance kept in its place still owes a
// surge and a drain. The highest Instances with no replacement coming up
// leave instead, and the source stays until its surge finishes. A source
// whose target revision the retry schedule holds has no replacement
// coming up and ranks as any other row.
//
// Cells: instance/Update/Surge/spec.replicasDown/before, instance/Update/SurgeDrain/spec.replicasDown/before, instance/Ready/spec.replicasDown/before
func TestBuildPlan_ScaleDownKeepsTheSourceWhoseReplacementIsComingUp(t *testing.T) {
	const running, pushed = "svc-engine-aaaaaaaa", "svc-engine-bbbbbbbb"
	ready := func(idx int32, rev string) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseReady, RunningRevision: rev, PodCount: 1, ServingPodCount: 1}
	}
	surging := func(idx int32, step string) types.InstanceStatus {
		return types.InstanceStatus{Index: idx, Phase: types.InstancePhaseUpdating, RunningRevision: running, TargetRevision: pushed,
			PodCount: 2, ServingPodCount: 1,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: step, TargetRevision: pushed, Strategy: types.UpdateStrategySurgeThenDrain}}
	}
	fleet := func(count int32, rolling map[int32]string) []types.InstanceStatus {
		rows := make([]types.InstanceStatus, 0, count)
		for idx := int32(0); idx < count; idx++ {
			if step, surges := rolling[idx]; surges {
				rows = append(rows, surging(idx, step))
				continue
			}
			rows = append(rows, ready(idx, running))
		}
		return rows
	}
	indices := func(from, to int32) []int32 {
		out := make([]int32, 0, to-from+1)
		for idx := from; idx <= to; idx++ {
			out = append(out, idx)
		}
		return out
	}
	held := []types.RetryBlock{{TargetRevision: pushed, State: types.RetryBlockHeld}}
	cases := []struct {
		name     string
		rows     []types.InstanceStatus
		blocks   []types.RetryBlock
		cordoned map[int32]struct{}
		replicas int32
		extras   []int32
		kept     []int32
	}{
		{name: "8 engines, the replacement of Instance 7 is coming up, the count drops to 6: Instances 5 and 6 leave",
			rows: fleet(8, map[int32]string{7: types.UpdateStepSurge}), replicas: 6, extras: []int32{5, 6}, kept: []int32{0, 1, 2, 3, 4, 7}},
		{name: "the replacement of Instance 7 is serving and its old pod drains: the same two leave",
			rows: fleet(8, map[int32]string{7: types.UpdateStepSurgeDrain}), replicas: 6, extras: []int32{5, 6}, kept: []int32{0, 1, 2, 3, 4, 7}},
		{name: "16 engines, the replacements of Instances 2 and 3 are coming up, the count drops to 8: Instances 8 to 15 leave",
			rows: fleet(16, map[int32]string{2: types.UpdateStepSurge, 3: types.UpdateStepSurge}), replicas: 8, extras: indices(8, 15), kept: []int32{0, 1, 2, 3, 4, 5, 6, 7}},
		{name: "the surge finished after the drop: Instance 7 stays on the new revision and the count holds at 6",
			rows: append(fleet(5, nil), ready(7, pushed)), replicas: 6, kept: []int32{0, 1, 2, 3, 4, 7}},
		{name: "the count drops below the sources whose replacement is coming up: the lowest of them stays",
			rows: fleet(8, map[int32]string{6: types.UpdateStepSurge, 7: types.UpdateStepSurge}), replicas: 1, extras: []int32{0, 1, 2, 3, 4, 5, 7}, kept: []int32{6}},
		{name: "a source whose target revision is held has no replacement coming up: it leaves before a steady row",
			rows: fleet(8, map[int32]string{7: types.UpdateStepSurge}), blocks: held, replicas: 6, extras: []int32{6, 7}, kept: []int32{0, 1, 2, 3, 4, 5}},
		{name: "a source on a cordoned node keeps its place while its replacement is coming up",
			rows: fleet(8, map[int32]string{7: types.UpdateStepSurge}), cordoned: map[int32]struct{}{7: {}}, replicas: 6, extras: []int32{5, 6}, kept: []int32{0, 1, 2, 3, 4, 7}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			observed := types.WorkloadObservedState{InstanceStatuses: tc.rows, RetryBlocks: tc.blocks, CordonedInstances: tc.cordoned}
			plan, err := workload.BuildPlan(types.ComponentEngine, types.WorkloadDesiredSpec{Replicas: tc.replicas}, observed)
			if err != nil {
				t.Fatalf("BuildPlan: %v", err)
			}
			if diff := cmp.Diff(tc.extras, workload.ScaleDownExtras(tc.rows, plan)); diff != "" {
				t.Fatalf("the scale-down must remove the highest Instances with no replacement coming up (-want +got):\n%s", diff)
			}
			kept := make([]int32, 0, len(plan.Instances))
			for _, inst := range plan.Instances {
				kept = append(kept, inst.Index)
			}
			if diff := cmp.Diff(tc.kept, kept); diff != "" {
				t.Fatalf("the plan must keep the source whose replacement is coming up (-want +got):\n%s", diff)
			}
		})
	}
}

// A pass preserves the instance layout it receives.

// restingComponentPodObjects is every pod of a Component at rest as the renderer
// labels it: each Instance's pods named and labelled by runner and ordinal,
// serving on the revision the Instance's row names, bound to one of the
// fleet's Nodes.
func restingComponentPodObjects(input workloadtypes.ReconcileInput, plan workloadtypes.ComponentPlan, running string) []client.Object {
	key := input.Key
	var pods []client.Object
	for _, inst := range plan.Instances {
		for _, runner := range inst.Runners {
			for ordinal := int32(0); ordinal < runner.Size; ordinal++ {
				pod := testfixture.ServingPod(query.PodName(key.OwnerName, key.Component, inst.Index, runner.Name, ordinal))
				pod.Namespace = key.Namespace
				pod.Labels = testfixture.PodLabels(key.OwnerName, key.Component, inst.Index, runner.Name, inst.Incarnation, ordinal)
				pod.Labels[query.LabelRevisionHash] = query.RevisionFromName(running).Hash()
				pod.Spec.NodeName = fmt.Sprintf("node-%d", int(inst.Index)%restingFleetNodes)
				pod.Spec.Containers = input.DesiredSpec.PodSpec.DeepCopy().Containers
				pods = append(pods, pod)
			}
		}
	}
	return pods
}

// sharedLayoutShape is one Component at rest whose plan carries a layout
// with three spare slots behind its length.
type sharedLayoutShape struct {
	name            string
	instances, pods int
}

// sharedLayoutFleet is a Component at rest whose plan's layout, shared with
// every Instance's entry, is backed by an array with three spare slots
// behind its length, so a write past the end lands where the test can see
// it.
type sharedLayoutFleet struct {
	input    workloadtypes.ReconcileInput
	plan     workloadtypes.ComponentPlan
	target   *appsv1.ControllerRevision
	store    *testAtomicMutationStore
	client   client.Client
	backing  []workloadtypes.RunnerPlan
	pristine []workloadtypes.RunnerPlan
	observed []workloadtypes.InstanceStatus
}

func newSharedLayoutFleet(t *testing.T, shape sharedLayoutShape) *sharedLayoutFleet {
	t.Helper()
	const running = "svc-engine-rev-a"
	f := &sharedLayoutFleet{input: fleetInput(shape.instances, shape.instances, shape.pods, running)}
	if shape.pods > 1 {
		f.input.ObservedState.WorkerSizeByRevision = map[string]int32{running: int32(shape.pods - 1)}
	}
	f.store = installTestAtomicMutationStore(&f.input)
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, f.input.DesiredSpec, f.input.ObservedState)
	if err != nil {
		t.Fatal(err)
	}
	spare := []workloadtypes.RunnerPlan{{Name: "spare-0", Size: 70}, {Name: "spare-1", Size: 71}, {Name: "spare-2", Size: 72}}
	f.backing = append(append([]workloadtypes.RunnerPlan(nil), plan.Runners...), spare...)
	plan.Runners = f.backing[:len(plan.Runners)]
	for i := range plan.Instances {
		plan.Instances[i].Runners = plan.RunnersFor(plan.Instances[i], running)
	}
	f.plan = plan
	f.pristine = append([]workloadtypes.RunnerPlan(nil), f.backing...)
	f.observed = cloneTestInstanceStatuses(f.input.ObservedState.InstanceStatuses)
	f.target = revisionWithPodSpec(t, running, f.input.Key.Namespace, f.input.DesiredSpec.PodSpec)
	objects := []client.Object{f.target}
	for i := 0; i < restingFleetNodes; i++ {
		objects = append(objects, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("node-%d", i)}})
	}
	objects = append(objects, restingComponentPodObjects(f.input, plan, running)...)
	f.client = fakeclient.New(t, fakeclient.WithObjects(objects...),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor))
	return f
}

// pass runs one engine pass over the fleet.
func (f *sharedLayoutFleet) pass(ctx context.Context, expectations *workloadtypes.Expectations) error {
	cached := workloadtypes.NewCachedPodList(f.client)
	in := f.input
	in.CachedPods = cached
	_, err := workload.Reconcile(ctx, workloadtypes.Deps{Client: cached.Client(), Expectations: expectations}, in, f.plan, f.target)
	return err
}

// checkUntouched holds every slot of the layout's array, the plan's layout,
// every entry and the observation as they were, and the store unwritten.
func (f *sharedLayoutFleet) checkUntouched(t *testing.T, pass int) {
	t.Helper()
	if diff := cmp.Diff(f.pristine, f.backing); diff != "" {
		t.Fatalf("pass %d wrote into the shared layout or behind its length (-before +after):\n%s", pass, diff)
	}
	layout := f.pristine[:len(f.plan.Runners)]
	if diff := cmp.Diff(layout, f.plan.Runners); diff != "" {
		t.Fatalf("pass %d left the plan's layout changed (-before +after):\n%s", pass, diff)
	}
	for i := range f.plan.Instances {
		if diff := cmp.Diff(layout, f.plan.Instances[i].Runners); diff != "" {
			t.Fatalf("pass %d left Instance %d's entry changed (-before +after):\n%s", pass, f.plan.Instances[i].Index, diff)
		}
	}
	if diff := cmp.Diff(f.observed, f.input.ObservedState.InstanceStatuses); diff != "" {
		t.Fatalf("pass %d wrote into the observation the hold pass reads in place (-before +after):\n%s", pass, diff)
	}
	if f.store.writes != 0 {
		t.Fatalf("pass %d over a Component at rest wrote %d rows", pass, f.store.writes)
	}
}

// TestPlanLayoutSharedWithThePassIsNeverWritten: the plan's runner layout
// reaches every Instance's entry and the create pass as it is, and no
// reader writes into it. Three passes over a Component at rest (single-pod
// Instances, then gangs of a leader and two workers) leave every slot of
// the layout's array as it was, the spare slots behind its length
// included, with every entry still the layout and the observation the hold
// pass reads in place unchanged.
func TestPlanLayoutSharedWithThePassIsNeverWritten(t *testing.T) {
	ctx := logr.NewContext(context.Background(), logr.Discard())
	shapes := []sharedLayoutShape{{name: "3x1", instances: 3, pods: 1}, {name: "2x3", instances: 2, pods: 3}}
	for _, shape := range shapes {
		t.Run(shape.name, func(t *testing.T) {
			f := newSharedLayoutFleet(t, shape)
			expectations := workloadtypes.NewExpectations()
			for pass := 1; pass <= 3; pass++ {
				if err := f.pass(ctx, expectations); err != nil {
					t.Fatalf("pass %d: %v", pass, err)
				}
				f.checkUntouched(t, pass)
			}
		})
	}
}

// Memory use when planning from saved instance records.

var updatePlanRecordsGoldens = flag.Bool("update-plan-records", false, "re-record testdata/plan_records_allocations.json from this run")

// planRecordShape is one shape of a Component at rest: how many Instances
// it has and how many pods each runs.
type planRecordShape struct {
	name            string
	instances, pods int
}

// planRecordShapes are the budget's shapes: the largest reference replica
// of single-pod Instances and a quarter of it, 160 gangs of a leader and
// seven workers, and the largest reference gang service, 1,725 gangs
// of a leader and one worker.
func planRecordShapes() []planRecordShape {
	return []planRecordShape{
		{name: "1000x1", instances: 1000, pods: 1},
		{name: "4000x1", instances: 4000, pods: 1},
		{name: "160x8", instances: 160, pods: 8},
		{name: "1725x2", instances: 1725, pods: 2},
	}
}

// planRecordsFixture is one Component at rest as the per-row records of a
// pass read it: every row Ready on the spec revision with its pods
// serving, the rows indexed as a pass indexes them on entry, the pods as
// the cache lists them, the plan over the rows and the revision the rows
// run. The logger is the manager's, zap at the info level, which takes
// none of the pass's debug lines.
type planRecordsFixture struct {
	ctx      context.Context
	input    workloadtypes.ReconcileInput
	plan     workloadtypes.ComponentPlan
	target   *appsv1.ControllerRevision
	snapshot *workload.ObservedSnapshot
	pods     []*corev1.Pod
	byIdx    map[int32][]*corev1.Pod
	podsFn   func(context.Context) (map[int32][]*corev1.Pod, error)
	// writes counts the row mutations the fixture was asked for.
	writes int
}

// newPlanRecordsFixture builds the resting Component of one shape.
func newPlanRecordsFixture(tb testing.TB, shape planRecordShape) *planRecordsFixture {
	tb.Helper()
	const running = "svc-engine-rev-a"
	f := &planRecordsFixture{input: fleetInput(shape.instances, shape.instances, shape.pods, running)}
	f.input.MutateInstance = func(context.Context, int32, func(*workloadtypes.InstanceStatus) bool) error {
		f.writes++
		return nil
	}
	// The rows are indexed once, as a pass indexes them on entry, so every
	// lookup of a row by Instance is one map read.
	f.input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, f.input.DesiredSpec, f.input.ObservedState)
	if err != nil {
		tb.Fatal(err)
	}
	f.plan = plan
	f.target = &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: running, Namespace: f.input.Key.Namespace}}
	f.pods = restingComponentPods(f.input, plan, running)
	f.byIdx = query.BucketPodsByInstanceIdx(f.pods)
	f.podsFn = func(context.Context) (map[int32][]*corev1.Pod, error) { return f.byIdx, nil }
	f.snapshot = workload.SnapshotWithPodsForTest(f.input, f.byIdx)
	f.ctx = logr.NewContext(context.Background(), zap.New(zap.WriteTo(io.Discard)))
	return f
}

// buckets groups the Component's pods by Instance, as the plan's
// observation does once per pass, and the create pass, the promotion and
// the publication again.
func (f *planRecordsFixture) buckets() {
	query.BucketPodsByInstanceIdx(f.pods)
}

// holdPass builds the hold pass's rows and runs every authority over them,
// as the top of a pass does.
func (f *planRecordsFixture) holdPass(tb testing.TB) holds.Result {
	tb.Helper()
	result, err := holds.Run(f.ctx, holds.PassInput{
		Input: f.input,
		Plan:  f.plan,
		Rows:  holds.RowsForPlan(f.plan, f.input.ObservedState.InstanceStatuses, nil),
		Pods:  f.podsFn,
	})
	if err != nil {
		tb.Fatalf("hold pass: %v", err)
	}
	return result
}

// escalationPass runs the deadline and failure pass over every row, as the
// end of a pass does.
func (f *planRecordsFixture) escalationPass(tb testing.TB) {
	tb.Helper()
	err := escalation.Run(f.ctx, escalation.PassInput{
		Input:  f.input,
		Plan:   f.plan,
		Target: f.target,
		Pods:   f.podsFn,
	})
	if err != nil {
		tb.Fatalf("escalation pass: %v", err)
	}
}

// scaleDownScan names the rows the plan does not cover, as the plan does
// once per pass and the replica pass twice more.
func (f *planRecordsFixture) scaleDownScan() []int32 {
	return workload.ScaleDownExtras(f.input.ObservedState.InstanceStatuses, f.plan)
}

// scaleDownPicture is the shape's Component after its count fell to three
// quarters of its rows: the plan keeps three rows in four and the scan
// names the rest.
func scaleDownPicture(tb testing.TB, shape planRecordShape) *planRecordsFixture {
	tb.Helper()
	f := &planRecordsFixture{input: fleetInput(shape.instances*3/4, shape.instances, shape.pods, "svc-engine-rev-a")}
	f.input.ObservedState.IndexRows()
	plan, err := workload.BuildPlan(workloadtypes.ComponentEngine, f.input.DesiredSpec, f.input.ObservedState)
	if err != nil {
		tb.Fatal(err)
	}
	f.plan = plan
	return f
}

// checkScaleDownScan holds the scan to the plan: the rows the plan has no
// entry for, in row order, are the extras, and every other row is kept.
func (f *planRecordsFixture) checkScaleDownScan(t *testing.T, shape planRecordShape, wantExtras int) {
	t.Helper()
	planned := make(map[int32]struct{}, len(f.plan.Instances))
	for _, inst := range f.plan.Instances {
		planned[inst.Index] = struct{}{}
	}
	var want []int32
	for _, row := range f.input.ObservedState.InstanceStatuses {
		if _, ok := planned[row.Index]; !ok {
			want = append(want, row.Index)
		}
	}
	got := f.scaleDownScan()
	if len(want) != wantExtras || len(got) != len(want) {
		t.Fatalf("%s: the scan names %d rows, the plan leaves %d uncovered, want %d", shape.name, len(got), len(want), wantExtras)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("%s: extra %d is row %d, want row %d", shape.name, i, got[i], want[i])
		}
	}
}

// updateSelection reads every planned Instance for the roll, as the plan
// does.
func (f *planRecordsFixture) updateSelection(tb testing.TB) (workload.UpdateSelection, time.Duration) {
	tb.Helper()
	selection, wait, err := workload.PlanUpdateSelectionForTest(f.ctx, f.input, f.plan, f.target, f.snapshot)
	if err != nil {
		tb.Fatalf("update selection: %v", err)
	}
	return selection, wait
}

// checkAtRest holds what the records read over a Component at rest: one
// bucket per Instance holding its pods in list order, a hold pass and an
// escalation pass that write no row, a scan that names no row, and a
// selection that starts nothing and waits on nothing.
func (f *planRecordsFixture) checkAtRest(t *testing.T, shape planRecordShape) {
	t.Helper()
	byIdx := query.BucketPodsByInstanceIdx(f.pods)
	if len(byIdx) != shape.instances {
		t.Errorf("%s: %d buckets for %d Instances", shape.name, len(byIdx), shape.instances)
	}
	next := 0
	for _, inst := range f.plan.Instances {
		bucket := byIdx[inst.Index]
		if len(bucket) != shape.pods {
			t.Errorf("%s: Instance %d has %d pods in its bucket, want %d", shape.name, inst.Index, len(bucket), shape.pods)
			continue
		}
		for _, pod := range bucket {
			if pod != f.pods[next] {
				t.Errorf("%s: Instance %d's bucket holds %s where the list has %s", shape.name, inst.Index, pod.Name, f.pods[next].Name)
			}
			next++
		}
	}
	writesBefore := f.writes
	f.holdPass(t)
	if f.writes != writesBefore {
		t.Errorf("%s: the hold pass wrote %d rows; a Component at rest is not written", shape.name, f.writes-writesBefore)
	}
	f.escalationPass(t)
	if f.writes != writesBefore {
		t.Errorf("%s: the escalation pass wrote %d rows; a Component at rest is not written", shape.name, f.writes-writesBefore)
	}
	f.checkScaleDownScan(t, shape, 0)
	selection, wait := f.updateSelection(t)
	listed := len(selection.Items) + len(selection.RetryBlockDenied) + len(selection.NotServingOutsideRoll) + len(selection.RolledNotServing)
	if listed != 0 || wait != 0 {
		t.Errorf("%s: the selection lists %d Instances and waits %s; nothing moves at rest", shape.name, listed, wait)
	}
}

// BenchmarkPlanRecordsAtRest is the cost of each per-row record of one
// pass over a Component at rest, per shape, and of the scale-down scan over
// the same Component with a quarter of its rows leaving.
func BenchmarkPlanRecordsAtRest(b *testing.B) {
	for _, shape := range planRecordShapes() {
		f := newPlanRecordsFixture(b, shape)
		leaving := scaleDownPicture(b, shape)
		sites := []struct {
			name string
			run  func()
		}{
			{name: "pod-buckets", run: f.buckets},
			{name: "hold-pass", run: func() { f.holdPass(b) }},
			{name: "update-selection", run: func() { f.updateSelection(b) }},
			{name: "escalation-pass", run: func() { f.escalationPass(b) }},
			{name: "scale-down-scan-at-rest", run: func() { f.scaleDownScan() }},
			{name: "scale-down-scan-quarter-leaving", run: func() { leaving.scaleDownScan() }},
		}
		for _, site := range sites {
			b.Run(shape.name+"/"+site.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					site.run()
				}
			})
		}
	}
}

// TestPlanRecordsAtRestStayWithinBudget holds the allocations and the bytes
// of the per-row records of one pass over a Component at rest, each
// measured alone, to the recorded golden: the pod buckets by Instance, the
// hold pass over every row, the update selection over every planned
// Instance, the escalation pass over every row, and the scale-down scan
// over every row, at rest and with a quarter of the rows leaving, at 1,000
// and 4,000 single-pod Instances, 160 gangs of eight and 1,725 gangs of
// two. Beside the golden: the buckets hold every Instance's pods in list
// order, the hold pass and the escalation pass write nothing, the scan
// names the rows the plan leaves out and no other, and the selection
// starts nothing.
func TestPlanRecordsAtRestStayWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "plan_records_allocations.json"), *updatePlanRecordsGoldens)
	defer golden.Close()
	for _, shape := range planRecordShapes() {
		f := newPlanRecordsFixture(t, shape)
		f.checkAtRest(t, shape)
		leaving := scaleDownPicture(t, shape)
		leaving.checkScaleDownScan(t, shape, shape.instances-shape.instances*3/4)
		golden.Check(shape.name+"/pod-buckets/allocations", f.buckets)
		golden.CheckBytes(shape.name+"/pod-buckets/bytes", f.buckets)
		golden.Check(shape.name+"/hold-pass/allocations", func() { f.holdPass(t) })
		golden.CheckBytes(shape.name+"/hold-pass/bytes", func() { f.holdPass(t) })
		golden.Check(shape.name+"/update-selection/allocations", func() { f.updateSelection(t) })
		golden.CheckBytes(shape.name+"/update-selection/bytes", func() { f.updateSelection(t) })
		golden.Check(shape.name+"/escalation-pass/allocations", func() { f.escalationPass(t) })
		golden.CheckBytes(shape.name+"/escalation-pass/bytes", func() { f.escalationPass(t) })
		golden.Check(shape.name+"/scale-down-scan-at-rest/allocations", func() { f.scaleDownScan() })
		golden.CheckBytes(shape.name+"/scale-down-scan-at-rest/bytes", func() { f.scaleDownScan() })
		golden.Check(shape.name+"/scale-down-scan-quarter-leaving/allocations", func() { leaving.scaleDownScan() })
		golden.CheckBytes(shape.name+"/scale-down-scan-quarter-leaving/bytes", func() { leaving.scaleDownScan() })
	}
}
