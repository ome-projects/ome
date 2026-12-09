package replay

import (
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// A drain waits for every old pod of the instance the preview selected.
func TestPreviewWaitsForOldPodsBeforeCreation(t *testing.T) {
	preview := &UpdatePreviewOptions{Component: v1beta1.DecoderComponent}
	otherComponent := &UpdatePreviewOptions{Component: v1beta1.EngineComponent}
	target := &memberVersion{image: "version-2"}
	old := &memberVersion{image: "version-1"}
	revision := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "revision-2"}}
	drain := UpdateStart{Index: 2, Step: types.UpdateStepDrain, Target: revision.Name}
	otherDrain := UpdateStart{Index: 4, Step: types.UpdateStepDrain, Target: revision.Name}
	stale := UpdateStart{Index: 2, Step: types.UpdateStepDrain, Target: "revision-1"}
	surge := UpdateStart{Index: 2, Step: types.UpdateStepSurge, Target: revision.Name}
	starts := []UpdateStart{drain}
	oldPod := podState{index: 2, version: old}
	otherPod := podState{index: 4, version: old}
	newPod := podState{index: 2, version: target}
	otherTemplate := podState{index: 2, version: &memberVersion{image: target.image, args: []string{"--old"}}}
	pods := []podState{oldPod}
	const waitForTwo = "replay: decoder instance 2 must release its old pods before creating the replacement"
	const waitForFour = "replay: decoder instance 4 must release its old pods before creating the replacement"
	tests := []struct {
		name      string
		preview   *UpdatePreviewOptions
		revision  *appsv1.ControllerRevision
		starts    []UpdateStart
		index     *int32
		pods      []podState
		wantError string
	}{
		{"no preview", nil, revision, starts, nil, pods, ""},
		{"another component", otherComponent, revision, starts, nil, pods, ""},
		{"target revision is missing", preview, nil, starts, nil, pods, ""},
		{"no updates started", preview, revision, nil, nil, pods, ""},
		{"a surge can create beside the old pod", preview, revision, []UpdateStart{surge}, nil, pods, ""},
		{"a drain for a different revision", preview, revision, []UpdateStart{stale}, nil, pods, ""},
		{"creation for another instance", preview, revision, starts, &otherDrain.Index, pods, ""},
		{"the old pods have left", preview, revision, starts, &drain.Index, nil, ""},
		{"an old pod belongs to another instance", preview, revision, starts, nil, []podState{otherPod}, ""},
		{"only the target version remains", preview, revision, starts, nil, []podState{newPod}, ""},
		{"the same image on another template still waits", preview, revision, starts, nil, []podState{otherTemplate}, waitForTwo},
		{"one old pod remains beside a new pod", preview, revision, starts, &drain.Index, []podState{newPod, oldPod}, waitForTwo},
		{"a later start matches", preview, revision, []UpdateStart{surge, stale, drain}, nil, pods, waitForTwo},
		{"only the second drain still has old pods", preview, revision, []UpdateStart{otherDrain, drain}, nil, pods, waitForTwo},
		{"the first blocked start wins in preview order", preview, revision, []UpdateStart{otherDrain, drain}, nil, []podState{oldPod, otherPod}, waitForFour},
		{"an explicit index skips the other blocked start", preview, revision, []UpdateStart{otherDrain, drain}, &drain.Index, []podState{otherPod, oldPod}, waitForTwo},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			previewDriver := driver{opts: Options{UpdatePreview: test.preview}, previewStarts: test.starts}
			replicaMember := member{component: v1beta1.DecoderComponent, target: target, pods: test.pods,
				revisions: map[*memberVersion]*appsv1.ControllerRevision{target: test.revision}}
			creationError := previewDriver.checkDrainBeforePodCreation(&replicaMember, test.index)
			if test.wantError == "" {
				require.NoError(t, creationError)
				return
			}
			require.EqualError(t, creationError, test.wantError)
		})
	}
}

// A replica keeps its own settings when the walk supplies a strategy.
func TestPreviewSuppliesMissingStrategySettings(t *testing.T) {
	unavailable := ptr.To(intstr.FromString("25%"))
	surge := ptr.To(intstr.FromInt32(2))
	partition := ptr.To(int32(5))
	inPlace := &v1beta1.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: ptr.To(true)}
	walk := &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyRecreatePod, InPlaceUpdateStrategy: inPlace,
		RollingUpdate: &v1beta1.RollingUpdate{Partition: partition, MaxUnavailable: unavailable, MaxSurge: surge}}
	templateLimit := ptr.To(intstr.FromInt32(0))
	lifecycle := func(strategy *v1beta1.UpdateStrategy) *v1beta1.LifecycleSpec {
		return &v1beta1.LifecycleSpec{ReadyPolicy: ptr.To(v1beta1.InstanceReadyPolicyAllPodReady), UpdateStrategy: strategy}
	}
	withLimits := func(strategyType v1beta1.UpdateStrategyType, limits *v1beta1.RollingUpdate) *v1beta1.LifecycleSpec {
		return lifecycle(&v1beta1.UpdateStrategy{Type: strategyType, RollingUpdate: limits})
	}
	empty := lifecycle(&v1beta1.UpdateStrategy{})
	typed := withLimits(v1beta1.UpdateStrategyInPlaceOnly, nil)
	untypedWalk := &v1beta1.UpdateStrategy{}
	existing := &v1beta1.RollingUpdate{MaxUnavailable: templateLimit, MaxSurge: templateLimit}
	needsSurge := &v1beta1.RollingUpdate{MaxUnavailable: templateLimit, Partition: ptr.To(int32(4))}
	withSurge := &v1beta1.RollingUpdate{MaxUnavailable: templateLimit, MaxSurge: surge, Partition: needsSurge.Partition}
	needsUnavailable := &v1beta1.RollingUpdate{MaxSurge: templateLimit}
	withUnavailable := &v1beta1.RollingUpdate{MaxUnavailable: unavailable, MaxSurge: templateLimit}
	bothFromWalk := &v1beta1.RollingUpdate{MaxUnavailable: unavailable, MaxSurge: surge}
	tests := []struct {
		name     string
		template *v1beta1.LifecycleSpec
		walk     *v1beta1.UpdateStrategy
		want     *v1beta1.LifecycleSpec
		supplied bool
	}{
		{"neither side has a strategy", nil, nil, nil, false},
		{"no walk strategy leaves the template alone", empty, nil, empty, false},
		{"missing lifecycle takes the whole strategy", nil, walk, &v1beta1.LifecycleSpec{UpdateStrategy: walk}, true},
		{"missing strategy keeps other lifecycle settings", lifecycle(nil), walk, lifecycle(walk), true},
		{"a named strategy keeps its missing limits", typed, walk, typed, false},
		{"two untyped strategies still report a supply", empty, untypedWalk, empty, true},
		{"missing rolling settings take the whole block", empty, walk, withLimits(walk.Type, walk.RollingUpdate), true},
		{"missing walk limits keep the template limits", withLimits("", existing), &v1beta1.UpdateStrategy{Type: walk.Type}, withLimits(walk.Type, existing), true},
		{"both limits inherit without a partition", withLimits("", &v1beta1.RollingUpdate{}), walk, withLimits(walk.Type, bothFromWalk), true},
		{"only surge is missing", withLimits("", needsSurge), walk, withLimits(walk.Type, withSurge), true},
		{"only unavailable is missing", withLimits("", needsUnavailable), walk, withLimits(walk.Type, withUnavailable), true},
		{"both explicit zero limits stay", withLimits("", existing), walk, withLimits(walk.Type, existing), true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			replica := &v1beta1.InferenceReplica{}
			replica.Spec.Lifecycle = test.template.DeepCopy()
			strategy := test.walk.DeepCopy()
			require.Equal(t, test.supplied, supplyPreviewStrategy(replica, strategy))
			require.Equal(t, test.walk, strategy)
			require.Equal(t, test.want, replica.Spec.Lifecycle)
			if test.walk == walk {
				*strategy.RollingUpdate.MaxSurge = intstr.FromInt32(8)
				*strategy.RollingUpdate.MaxUnavailable = intstr.FromInt32(9)
				*strategy.RollingUpdate.Partition = 10
				*strategy.InPlaceUpdateStrategy.MarkNotReadyDuringLifecycle = false
				strategy.Type = ""
				require.Equal(t, test.want, replica.Spec.Lifecycle)
			}
		})
	}
}

// Filling limits on an existing strategy preserves the objects the template already owns.
func TestPreviewFillsExistingSettingsInPlace(t *testing.T) {
	limit := ptr.To(intstr.FromInt32(1))
	limits := &v1beta1.RollingUpdate{MaxUnavailable: limit}
	inPlace := &v1beta1.InPlaceUpdateStrategy{MarkNotReadyDuringLifecycle: ptr.To(false)}
	strategy := &v1beta1.UpdateStrategy{RollingUpdate: limits, InPlaceUpdateStrategy: inPlace}
	lifecycle := &v1beta1.LifecycleSpec{UpdateStrategy: strategy}
	replica := &v1beta1.InferenceReplica{}
	replica.Spec.Lifecycle = lifecycle
	walk := &v1beta1.UpdateStrategy{Type: v1beta1.UpdateStrategyInPlaceOnly,
		RollingUpdate: &v1beta1.RollingUpdate{MaxSurge: ptr.To(intstr.FromInt32(3))}}
	require.True(t, supplyPreviewStrategy(replica, walk))
	require.Same(t, lifecycle, replica.Spec.Lifecycle)
	require.Same(t, strategy, lifecycle.UpdateStrategy)
	require.Same(t, inPlace, strategy.InPlaceUpdateStrategy)
	require.Same(t, limits, strategy.RollingUpdate)
	require.Same(t, limit, limits.MaxUnavailable)
	require.Equal(t, walk.Type, strategy.Type)
	require.Equal(t, walk.RollingUpdate.MaxSurge, limits.MaxSurge)
}

// A status write adds only fresh starts and replaces the set of open updates.
func TestPreviewReadsUpdateStartsInWriteOrder(t *testing.T) {
	started := time.Unix(100, 0).UTC()
	attempt := updateAttempt{id: "attempt-a", target: "revision-2", started: started}
	row := func(index int32, step string, key updateAttempt) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceUpdating,
			Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: step,
				ID: key.id, TargetRevision: key.target, StartedAt: metav1.NewTime(key.started)}}
	}
	drain := row(2, types.UpdateStepDrain, attempt)
	surge := row(4, types.UpdateStepSurge, attempt)
	surge.Operation.SurgeIndex = ptr.To(int32(7))
	inPlace := row(1, types.UpdateStepInPlace, attempt)
	unknown := row(2, "WaitReady", attempt)
	failed := row(2, types.UpdateStepSurgeDrain, attempt)
	failed.Phase = v1beta1.OMENativeInstanceFailed
	restart := row(2, types.UpdateStepDrain, attempt)
	restart.Operation.Type = v1beta1.InstanceOperationRestart
	stopped := row(2, types.UpdateStepParked, attempt)
	open := map[int32]updateAttempt{2: attempt}
	closed := map[int32]updateAttempt{}
	drainStart := UpdateStart{Index: 2, Step: types.UpdateStepDrain, Target: attempt.target}
	surgeStart := UpdateStart{Index: 4, Step: types.UpdateStepSurge, Target: attempt.target, Replacement: ptr.To(int32(7))}
	inPlaceStart := UpdateStart{Index: 1, Step: types.UpdateStepInPlace, Target: attempt.target}
	zero := updateAttempt{}
	tests := []struct {
		name     string
		previous map[int32]updateAttempt
		rows     []v1beta1.OMENativeInstanceStatus
		wantOpen map[int32]updateAttempt
		wantNew  []UpdateStart
	}{
		{"missing rows close old attempts", open, nil, closed, nil},
		{"a row without an operation closes the update", open, []v1beta1.OMENativeInstanceStatus{{Index: 2}}, closed, nil},
		{"a restart closes the update", open, []v1beta1.OMENativeInstanceStatus{restart}, closed, nil},
		{"a stopped update leaves the open set", open, []v1beta1.OMENativeInstanceStatus{stopped}, closed, nil},
		{"the same attempt keeps its place even at a different step", open, []v1beta1.OMENativeInstanceStatus{row(2, types.UpdateStepInPlace, attempt)}, open, nil},
		{"an unknown step enters the open set without a start", nil, []v1beta1.OMENativeInstanceStatus{unknown}, open, nil},
		{"a failed instance keeps the update that was draining its old pod", nil, []v1beta1.OMENativeInstanceStatus{failed}, open, nil},
		{"another operation ID starts again", map[int32]updateAttempt{2: {"other", attempt.target, started}}, []v1beta1.OMENativeInstanceStatus{drain}, open, []UpdateStart{drainStart}},
		{"another target starts again", map[int32]updateAttempt{2: {attempt.id, "revision-1", started}}, []v1beta1.OMENativeInstanceStatus{drain}, open, []UpdateStart{drainStart}},
		{"another start time starts again", map[int32]updateAttempt{2: {attempt.id, attempt.target, started.Add(time.Nanosecond)}}, []v1beta1.OMENativeInstanceStatus{drain}, open, []UpdateStart{drainStart}},
		{"an unseen instance can start with an empty identity", nil, []v1beta1.OMENativeInstanceStatus{row(2, types.UpdateStepDrain, zero)}, map[int32]updateAttempt{2: zero}, []UpdateStart{{Index: 2, Step: types.UpdateStepDrain}}},
		{"new starts follow row order", nil, []v1beta1.OMENativeInstanceStatus{surge, drain, inPlace}, map[int32]updateAttempt{1: attempt, 2: attempt, 4: attempt}, []UpdateStart{surgeStart, drainStart, inPlaceStart}},
		{"other instances can start the same attempt", open, []v1beta1.OMENativeInstanceStatus{surge, drain}, map[int32]updateAttempt{4: attempt, 2: attempt}, []UpdateStart{surgeStart}},
		{"a new start follows a stopped update", open, []v1beta1.OMENativeInstanceStatus{stopped, surge}, map[int32]updateAttempt{4: attempt}, []UpdateStart{surgeStart}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			previous := []UpdateStart{{Index: 8, Target: "revision-1", Step: types.UpdateStepSurge}}
			writes := updateWrites{open: maps.Clone(test.previous), starts: slices.Clone(previous)}
			replica := &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{InstanceStatuses: test.rows}}
			require.NoError(t, writes.read(replica))
			require.Equal(t, test.wantOpen, writes.open)
			require.Equal(t, slices.Concat(previous, test.wantNew), writes.starts)
		})
	}
}

// Both stored forms preserve row order, and an unreadable write preserves the last good reading.
func TestPreviewReadsStoredStatus(t *testing.T) {
	rows := []v1beta1.OMENativeInstanceStatus{
		{Index: 3, Phase: v1beta1.OMENativeInstanceUpdating, Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepInPlace}},
		{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: types.UpdateStepDrain}},
	}
	columns, encodingError := irstatus.EncodeColumns(rows, 2)
	require.NoError(t, encodingError)
	columnar := func(payload *v1beta1.InstanceStatusColumns, replicas int32) v1beta1.InferenceReplicaStatus {
		return v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: ptr.To(v1beta1.InstanceStatusEncodingColumnarV2),
			InstanceStatusColumns: payload, Replicas: replicas}
	}
	tests := []struct {
		name    string
		status  v1beta1.InferenceReplicaStatus
		message string
		reason  irstatus.ErrorReason
	}{
		{"dense rows", v1beta1.InferenceReplicaStatus{InstanceStatuses: rows}, "", ""},
		{"columns at the replica limit", columnar(columns, 2), "", ""},
		{"unknown encoding", v1beta1.InferenceReplicaStatus{InstanceStatusEncoding: ptr.To(v1beta1.InstanceStatusEncoding("unknown"))}, "instance status encoding is unknown", irstatus.ErrorReasonUnknownEncoding},
		{"missing columns", columnar(nil, 2), "instance status representation is invalid", irstatus.ErrorReasonRepresentationUnion},
		{"too many rows", columnar(columns, 1), "instance status cardinality limit is invalid", irstatus.ErrorReasonCardinalityLimit},
		{"invalid indexes", columnar(&v1beta1.InstanceStatusColumns{Members: "x"}, 2), "instance index set syntax is invalid", irstatus.ErrorReasonRangeSyntax},
		{"descending indexes", columnar(&v1beta1.InstanceStatusColumns{Members: "3-1"}, 2), "instance index set order is invalid", irstatus.ErrorReasonRangeOrder},
		{"index out of range", columnar(&v1beta1.InstanceStatusColumns{Members: "2147483648"}, 2), "instance index set exceeds the supported index domain", irstatus.ErrorReasonRangeOverflow},
		{"missing phase", columnar(&v1beta1.InstanceStatusColumns{Members: "1"}, 2), "instance status column coverage is invalid", irstatus.ErrorReasonCoverage},
		{"adjacent index sets", columnar(&v1beta1.InstanceStatusColumns{Members: "0,1"}, 2), "instance status column order is not canonical", irstatus.ErrorReasonCanonicalOrder},
		{"unknown phase", columnar(&v1beta1.InstanceStatusColumns{Members: "1", Phases: []v1beta1.InstanceStatusPhaseGroup{{Value: "unknown", Indexes: "1"}}}, 2), "instance status value is outside its supported domain", irstatus.ErrorReasonValueDomain},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			open := map[int32]updateAttempt{8: {id: "earlier"}}
			earlier := []UpdateStart{{Index: 8, Step: types.UpdateStepSurge}}
			writes := updateWrites{open: maps.Clone(open), starts: slices.Clone(earlier)}
			readError := writes.read(&v1beta1.InferenceReplica{Status: test.status})
			if test.message != "" {
				require.EqualError(t, readError, test.message)
				reason, known := irstatus.ErrorReasonOf(readError)
				require.True(t, known)
				require.Equal(t, test.reason, reason)
				require.Equal(t, open, writes.open)
				require.Equal(t, earlier, writes.starts)
				return
			}
			require.NoError(t, readError)
			require.Equal(t, map[int32]updateAttempt{3: {}, 1: {}}, writes.open)
			require.Equal(t, append(earlier, UpdateStart{Index: 3, Step: types.UpdateStepInPlace}, UpdateStart{Index: 1, Step: types.UpdateStepDrain}), writes.starts)
		})
	}
}
