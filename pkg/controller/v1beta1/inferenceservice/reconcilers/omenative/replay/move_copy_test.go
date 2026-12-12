package replay

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const moveCopyWalk = `scenario: move-one-engine
cells: [run/example-cell]
initial:
  service:
    components:
      engine: {replicas: 2, image: example.com/runner:v1}
  replicas:
    engine: {nodeName: node-a}
  config:
    instanceReadyTimeout: 45s
    migrationAudit: {maxInFlightMigrations: 1, maxMigrationsPerWindow: 4, window: 1h}
timeline:
  - tick: 1
`

type moveCopySetup struct {
	driver *driver
	member *member
	args   EventArgs
}

// Both instances serve the requested revision before the move.
func newMoveCopySetup(t *testing.T) moveCopySetup {
	t.Helper()
	d := driverAfterWalk(t, moveCopyWalk)
	return moveCopySetup{d, d.members[v1beta1.EngineComponent], EventArgs{
		Component: "engine", Index: ptr.To(int32(1)), Replacement: ptr.To(int32(2)), UID: "request-b",
	}}
}

// Only an accepted event may change the rows and append the copy's unready pods.
func TestMoveCopyCreatedLinksTheRequestedInstances(t *testing.T) {
	const arguments = "replay: member.moveCopyCreated needs a source index, a copy index and a request ID"
	const source = "replay: member.moveCopyCreated needs a Ready source on the requested version"
	const used = "replay: member.moveCopyCreated needs a free index for the copy"
	const read = "replay: read replica svc-a-engine: read refused"
	observe := func([]MoveObservation, []MovePod) {}
	for _, test := range []struct {
		name      string
		change    func(*moveCopySetup)
		wantError string
		last      bool
	}{
		{"component before indexes", func(s *moveCopySetup) { s.args = EventArgs{} }, "replay: event member.moveCopyCreated needs a component", false},
		{"unknown component", func(s *moveCopySetup) { s.args.Component = "decoder" }, `replay: component "decoder" is not declared by the service`, false},
		{"missing source index", func(s *moveCopySetup) { s.args.Index = nil }, arguments, false},
		{"missing copy index", func(s *moveCopySetup) { s.args.Replacement = nil }, arguments, false},
		{"missing request ID", func(s *moveCopySetup) { s.args.UID = "" }, arguments, false},
		{"missing source before occupied copy", func(s *moveCopySetup) { s.args.Index, s.args.Replacement = s.args.Replacement, s.args.Index }, source, false},
		{"source still creating", func(s *moveCopySetup) { s.member.row(1).phase = v1beta1.OMENativeInstanceCreating }, source, false},
		{"source and target both lack a version", func(s *moveCopySetup) { s.member.row(1).running, s.member.target = nil, nil }, source, false},
		{"source runs a different version", func(s *moveCopySetup) { s.member.target = &memberVersion{} }, source, false},
		{"same image in another template", func(s *moveCopySetup) {
			target := *s.member.target
			target.annotations = map[string]string{"release": "next"}
			s.member.target = &target
		}, source, false},
		{"copy at the source index", func(s *moveCopySetup) { s.args.Replacement = s.args.Index }, used, false},
		{"copy at another occupied index", func(s *moveCopySetup) { s.args.Replacement = ptr.To(int32(0)) }, used, false},
		{"replica read fails", func(s *moveCopySetup) { refuseEventRead(s.driver, &v1beta1.InferenceReplica{}, 1) }, read, false},
		{"named node requires the replica decision", func(s *moveCopySetup) {
			s.args.FromNode = "node-a"
			refuseEventRead(s.driver, &corev1.PodList{}, 1)
		}, "read refused", false},
		{"request refusal precedes revision lookup", func(s *moveCopySetup) {
			s.args.FromNode = "node-a"
			delete(s.member.revisions, s.member.target)
			refuseEventRead(s.driver, &corev1.PodList{}, 1)
			refuseEventRead(s.driver, &v1beta1.InferenceReplica{}, 2)
		}, "read refused", false},
		{"source revision read fails", func(s *moveCopySetup) {
			delete(s.member.revisions, s.member.target)
			refuseEventRead(s.driver, &v1beta1.InferenceReplica{}, 2)
		}, read, false},
		{"without an observer", nil, "", false},
		{"replica approves the last source", func(s *moveCopySetup) { s.driver.opts.ObserveMoves, s.args.FromNode = observe, "node-a" }, "", true},
		{"another source rolls last", func(s *moveCopySetup) { s.driver.opts.ObserveMoves, s.args.Index = observe, ptr.To(int32(0)) }, "", false},
		{"copy includes every worker", func(s *moveCopySetup) { s.member.workers = 2 }, "", false},
		{"unused negative copy index", func(s *moveCopySetup) { s.args.Replacement = ptr.To(int32(-1)) }, "", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newMoveCopySetup(t)
			if test.change != nil {
				test.change(&s)
			}
			want := *s.member
			want.rows, want.pods = slices.Clone(want.rows), slices.Clone(want.pods)
			detail := ""
			if test.wantError == "" {
				expectMoveCopy(&want, s.args, s.driver.clock.Now(), test.last)
				detail = fmt.Sprintf("component=engine source=%d copy=%d revision=%s", *s.args.Index, *s.args.Replacement, want.revisions[want.target].Name)
			}
			checkEventResult(t, s.driver, TimelineEvent{ID: moveCopyCreated, Args: s.args}, detail, test.wantError)
			require.Equal(t, want.rows, s.member.rows)
			require.Equal(t, want.pods, s.member.pods)
		})
	}
}

func TestMoveCopyUsesTheComponentReadinessTimeout(t *testing.T) {
	walk := strings.Replace(moveCopyWalk, "engine: {replicas:", "engine: {instanceReadyTimeout: 12s, replicas:", 1)
	replay := driverAfterWalk(t, walk)
	event := TimelineEvent{ID: moveCopyCreated, Args: EventArgs{
		Component: "engine", Index: ptr.To(int32(1)), Replacement: ptr.To(int32(2)), UID: "engine-move",
	}}
	_, moveError := applyMoveCopyCreated(t.Context(), replay, event)
	require.NoError(t, moveError)

	for _, index := range []int32{1, 2} {
		row := replay.members[v1beta1.EngineComponent].row(index)
		require.NotNil(t, row)
		require.NotNil(t, row.move)
		require.Equal(t, 12*time.Second, row.move.Deadline.Sub(row.move.StartedAt.Time))
	}
}

// The replica starts both operations at the same time and gives each row its peer's index.
func expectMoveCopy(m *member, args EventArgs, start time.Time, last bool) {
	operation := func(suffix string, peer int32) *v1beta1.InstanceOperation {
		return &v1beta1.InstanceOperation{
			ID: fmt.Sprintf("migrate-%s%s-%d", args.UID, suffix, start.Unix()), Type: v1beta1.InstanceOperationMigrate,
			Step: types.MigrateStepCreateSurge, RequestUUID: args.UID, SurgeIndex: &peer,
			StartedAt: metav1.NewTime(start), LastProgressAt: metav1.NewTime(start), Deadline: metav1.NewTime(start.Add(45 * time.Second)),
		}
	}
	source, copyIndex := m.row(*args.Index), *args.Replacement
	source.lastAtMove, source.replacement = last, &copyIndex
	source.phase, source.move = v1beta1.OMENativeInstanceMigrating, operation("", copyIndex)
	m.rows = append(m.rows, rowState{index: copyIndex, replaces: args.Index, phase: v1beta1.OMENativeInstanceCreating, move: operation("-surge", *args.Index)})
	pod := podState{index: copyIndex, role: types.RunnerDefault, version: m.target}
	if m.workers == 0 {
		m.pods = append(m.pods, pod)
		return
	}
	pod.role = types.RunnerLeader
	m.pods = append(m.pods, pod)
	pod.role = types.RunnerWorker
	for pod.ordinal = 0; pod.ordinal < m.workers; pod.ordinal++ {
		m.pods = append(m.pods, pod)
	}
}

// The consultation sees the service as it stood when the replay copied the cluster.
type moveServiceRead struct {
	client.Client
	change func(*v1beta1.InferenceServiceList)
}

// The copied service can disappear, carry another request, or have a version the API rejects.
func (reader moveServiceRead) List(callContext context.Context, list client.ObjectList, options ...client.ListOption) error {
	if readError := reader.Client.List(callContext, list, options...); readError != nil {
		return readError
	}
	if services, ok := list.(*v1beta1.InferenceServiceList); ok {
		reader.change(services)
	}
	return nil
}

// A move must be consumed and match one complete record on the replica's copy of the cluster.
func TestRequestedCopyRequiresTheReplicaDecision(t *testing.T) {
	const missing = `inferenceservices.ome.io "svc-a" not found`
	changeParent := func(change func(*v1beta1.InferenceServiceList)) func(*driver, *v1beta1.InferenceReplica) {
		return func(replay *driver, _ *v1beta1.InferenceReplica) {
			replay.cluster.cli = moveServiceRead{replay.cluster.cli, change}
		}
	}
	for _, test := range []struct {
		name   string
		change func(*driver, *v1beta1.InferenceReplica)
		want   string
	}{
		{"cluster copy fails", func(replay *driver, _ *v1beta1.InferenceReplica) { refuseEventRead(replay, &corev1.PodList{}, 1) }, "read refused"},
		{"parent missing before request", changeParent(func(services *v1beta1.InferenceServiceList) { services.Items = nil }), missing},
		{"parent has no annotations", changeParent(func(services *v1beta1.InferenceServiceList) { services.Items[0].Annotations = nil }), ""},
		{"parent already has a request", changeParent(func(services *v1beta1.InferenceServiceList) {
			services.Items[0].Annotations = map[string]string{audit.MigrationRequestAnnotationPrefix + "request-a": `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"node-a"}`}
		}), "replay: the replica did not consume the move for engine instance 1"},
		{"parent update fails", changeParent(func(services *v1beta1.InferenceServiceList) { services.Items[0].ResourceVersion = "invalid" }),
			`can not convert resourceVersion "invalid" to int: strconv.ParseUint: parsing "invalid": invalid syntax`},
		{"replica pass fails", func(_ *driver, replica *v1beta1.InferenceReplica) { replica.Name = "absent" }, `inferencereplicas.ome.io "absent" not found`},
		{"parent disappears when updated", changeParent(func(services *v1beta1.InferenceServiceList) {
			services.Items[0].DeletionTimestamp = &metav1.Time{Time: time.Unix(1, 0)}
			services.Items[0].Finalizers = nil
		}), missing},
	} {
		t.Run(test.name, func(t *testing.T) {
			setup := newMoveCopySetup(t)
			replica, err := setup.driver.replica(t.Context(), setup.member.component)
			require.NoError(t, err)
			live := setup.driver.cluster.cli
			original := &v1beta1.InferenceService{}
			require.NoError(t, live.Get(t.Context(), setup.driver.isvcKey(), original))
			test.change(setup.driver, replica)
			setup.args.FromNode = "node-a"
			err = setup.driver.checkRequestedCopy(t.Context(), replica, TimelineEvent{Args: setup.args})
			requireMoveError(t, err, test.want)
			after := &v1beta1.InferenceService{}
			require.NoError(t, live.Get(t.Context(), setup.driver.isvcKey(), after))
			require.Equal(t, original, after)
		})
	}
}

func TestRequestedCopyMovesADecoder(t *testing.T) {
	walk := strings.ReplaceAll(moveCopyWalk, "engine", "decoder")
	replay := driverAfterWalk(t, walk)
	event := TimelineEvent{ID: moveCopyCreated, Args: EventArgs{
		Component: "decoder", Index: ptr.To(int32(1)), Replacement: ptr.To(int32(2)),
		FromNode: "node-a", UID: "decoder-move",
	}}
	_, moveError := applyMoveCopyCreated(t.Context(), replay, event)
	require.NoError(t, moveError)
	copyRow := replay.members[v1beta1.DecoderComponent].row(2)
	require.NotNil(t, copyRow)
	require.NotNil(t, copyRow.move)
	require.Equal(t, "decoder-move", copyRow.move.RequestUUID)
}

// A request naming a node the source already left completes without creating a copy.
func TestRequestedCopyUsesTheNodeInTheEvent(t *testing.T) {
	s := newMoveCopySetup(t)
	replica, err := s.driver.replica(t.Context(), s.member.component)
	require.NoError(t, err)
	s.args.FromNode = "node-b"
	err = s.driver.checkRequestedCopy(t.Context(), replica, TimelineEvent{Args: s.args})
	now := metav1.NewTime(s.driver.clock.Now().Local())
	records := []v1beta1.MigrationStatus{{
		RequestUUID: s.args.UID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 1, FromNode: "node-b",
		Phase: v1beta1.MigrationPhaseCompleted, StartedAt: now, CompletedAt: &now, Deadline: metav1.NewTime(now.Add(45 * time.Second)),
		Message: "component=engine instance=1 already left node-b and runs on node-a; nothing to move",
	}}
	requireMoveError(t, err, fmt.Sprintf("replay: the replica did not start the requested copy of engine instance 1 at index 2: %+v", records))
}

// All four fields must describe one move, even when another move uses the same indexes.
func TestRequestedCopyMatchesOneReportedMove(t *testing.T) {
	match := v1beta1.MigrationStatus{RequestUUID: "request-b", SourceInstance: 1, FromNode: "node-a",
		SurgeInstance: ptr.To(int32(2)), Phase: v1beta1.MigrationPhaseCompleted}
	other, wrongSource, wrongNode, queued, wrongCopy := match, match, match, match, match
	other.RequestUUID = "request-a"
	wrongSource.SourceInstance = 0
	wrongNode.FromNode = "node-b"
	queued.SurgeInstance = nil
	wrongCopy.SurgeInstance = ptr.To(int32(3))
	for _, test := range []struct {
		name     string
		moves    []v1beta1.MigrationStatus
		index    int32
		accepted bool
	}{
		{"no reported moves", nil, -1, false},
		{"copy belongs to another request", []v1beta1.MigrationStatus{other, queued}, 1, false},
		{"another source", []v1beta1.MigrationStatus{wrongSource}, 1, false},
		{"another node", []v1beta1.MigrationStatus{wrongNode}, 1, false},
		{"copy not allocated", []v1beta1.MigrationStatus{queued}, 1, false},
		{"another copy index", []v1beta1.MigrationStatus{wrongCopy}, 1, false},
		{"matching move after other moves", []v1beta1.MigrationStatus{other, match}, 1, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newMoveCopySetup(t)
			s.args.Index, s.args.FromNode = &test.index, "node-a"
			replica, err := s.driver.replica(t.Context(), s.member.component)
			require.NoError(t, err)
			replica.Status.Migrations = test.moves
			s.driver.cluster.cli = publishedReplicaClient{s.driver.cluster.cli, replica}
			err = s.driver.checkRequestedCopy(t.Context(), replica, TimelineEvent{Args: s.args})
			if test.accepted {
				require.NoError(t, err)
				return
			}
			want := fmt.Sprintf("replay: the replica did not start the requested copy of engine instance %d at index 2: %+v", test.index, test.moves)
			checkReportedMoveError(t, err, want)
		})
	}
}

// Go prints the address of each allocated copy index in the refusal. Reading the replica allocates a fresh pointer.
func checkReportedMoveError(t *testing.T, err error, want string) {
	t.Helper()
	require.Error(t, err)
	address := regexp.MustCompile(`SurgeInstance:0x[0-9a-f]+`)
	pattern := address.ReplaceAllString(regexp.QuoteMeta(want), `SurgeInstance:0x[1-9a-f][0-9a-f]*`)
	require.Regexp(t, "^"+pattern+"$", err.Error())
}

func requireMoveError(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		require.NoError(t, err)
		return
	}
	require.EqualError(t, err, want)
}

// The highest index is chosen within the best group available on the starting version.
func TestLastIndexToRollPrefersAReadyStartingGroup(t *testing.T) {
	start, other := &memberVersion{image: "same"}, &memberVersion{image: "same"}
	ready := func(i int32) podState { return podState{index: i, version: start, ready: true} }
	unready := func(i int32) podState { return podState{index: i, version: start} }
	newer := func(i int32) podState { return podState{index: i, version: other, ready: true} }
	leaving, failed, probe := newer(3), unready(3), ready(3)
	leaving.terminating, failed.failedUID, probe.probe = true, "failed-pod", &podProbe{}
	for _, test := range []struct {
		name  string
		start *memberVersion
		pods  []podState
		want  int32
	}{
		{"no version", nil, []podState{ready(4)}, -1},
		{"no pods", start, nil, -1},
		{"only failed and terminating pods", start, []podState{leaving, failed}, -1},
		{"highest ready starting group", start, []podState{newer(7), ready(3), ready(1), unready(5)}, 3},
		{"ready at zero", start, []podState{ready(0), unready(1), newer(2)}, 0},
		{"one different version in either pod order", start, []podState{ready(1), newer(2), ready(2), ready(3), newer(3)}, 1},
		{"one unready pod in either pod order", start, []podState{ready(1), unready(2), ready(2), ready(3), unready(3)}, 1},
		{"waiting for a probe report", start, []podState{ready(1), probe}, 1},
		{"ignore failed or terminating members of a ready group", start, []podState{ready(3), leaving, failed, ready(1)}, 3},
		{"highest unready starting group", start, []podState{unready(3), newer(8), unready(2)}, 3},
		{"unready starting group at zero", start, []podState{unready(0), newer(2)}, 0},
		{"only newer groups", start, []podState{newer(4), newer(0), newer(2)}, 4},
		{"negative ready index cannot win", start, []podState{ready(-2), newer(2)}, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			m := member{pods: test.pods}
			if test.start != nil {
				m.versions = []*memberVersion{test.start, other}
			}
			require.Equal(t, test.want, m.lastIndexToRoll())
		})
	}
}

// A move is reported only when both rows link the same request to a live source pod.
func TestObserveMovesReportsOnlyLinkedRows(t *testing.T) {
	const wait = "list EndpointSlices for service ns-a/%s: read refused"
	for _, test := range []struct {
		name                    string
		change                  func(*driver, *member)
		wantMove, omitSourcePod bool
		wantError               string
	}{
		{"both rows linked", nil, true, false, ""},
		{"source without a copy index", func(_ *driver, m *member) { m.row(0).replacement = nil }, false, false, ""},
		{"source without an operation", func(_ *driver, m *member) { m.row(0).move = nil }, false, false, ""},
		{"missing copy row", func(_ *driver, m *member) { m.rows = m.rows[:1] }, false, false, ""},
		{"copy without an operation", func(_ *driver, m *member) { m.row(1).move = nil }, false, false, ""},
		{"copy for another request", func(_ *driver, m *member) { m.row(1).move.RequestUUID = "other" }, false, false, ""},
		{"copy without a source index", func(_ *driver, m *member) { m.row(1).replaces = nil }, false, false, ""},
		{"copy for another source", func(_ *driver, m *member) { m.row(1).replaces = ptr.To(int32(2)) }, false, false, ""},
		{"source pod was replaced", func(_ *driver, m *member) { m.pods[0].rebuilds++ }, false, true, ""},
		{"component pods unreadable", func(d *driver, _ *member) { refuseEventRead(d, &corev1.PodList{}, 1) }, false, false, "read refused"},
		{"copy endpoints unreadable", func(d *driver, _ *member) { refuseEventRead(d, &discoveryv1.EndpointSliceList{}, 1) }, false, false, wait},
	} {
		t.Run(test.name, func(t *testing.T) {
			s := newMoveCopySetup(t)
			d, m := s.driver, s.member
			move, pods := linkedMoveObservation(t, d, m, 0, 1)
			if test.change != nil {
				test.change(d, m)
			}
			var moves []MoveObservation
			if test.wantMove {
				moves = []MoveObservation{move}
			}
			if test.omitSourcePod {
				pods = pods[1:]
			}
			wantError := test.wantError
			if wantError == wait {
				service := query.PerRevisionServiceName(d.opts.ServiceName, types.ComponentEngine, query.RevisionOf(m.revisions[m.target]).Hash())
				wantError = fmt.Sprintf(wait, service)
			}
			checkMoveObservation(t, d, moves, pods, wantError)
		})
	}
}

// Each component contributes its pods and linked rows in order. A later failure cancels the entire observation.
func TestObserveMovesCollectsAllComponents(t *testing.T) {
	const two = "      decoder: {replicas: 2, image: example.com/runner:v1}\n      engine: {replicas:"
	walk := strings.Replace(moveCopyWalk, "      engine: {replicas:", two, 1)
	walk = strings.Replace(walk, "engine: {replicas: 2", "engine: {replicas: 4", 1)
	d := driverAfterWalk(t, walk)
	m := d.members[v1beta1.EngineComponent]
	first, firstPods := linkedMoveObservation(t, d, m, 0, 1)
	second, secondPods := linkedMoveObservation(t, d, m, 2, 3)
	decoder, decoderPods := linkedMoveObservation(t, d, d.members[v1beta1.DecoderComponent], 0, 1)
	m.rows[0], m.rows[2] = m.rows[2], m.rows[0]
	pods := slices.Concat(firstPods, secondPods, decoderPods)
	checkMoveObservation(t, d, []MoveObservation{second, first, decoder}, pods, "")
	m.row(2).replacement = m.row(0).replacement
	checkMoveObservation(t, d, []MoveObservation{first, decoder}, pods, "")
	refuseEventRead(d, &corev1.PodList{}, 2)
	checkMoveObservation(t, d, nil, nil, "read refused")
	d.members = nil
	checkMoveObservation(t, d, nil, nil, "")
}

// Both instances have live pods. The source and copy report the same request and name each other.
func linkedMoveObservation(t *testing.T, d *driver, m *member, sourceIndex, copyIndex int32) (MoveObservation, []MovePod) {
	t.Helper()
	source, copyRow := m.row(sourceIndex), m.row(copyIndex)
	source.replacement, copyRow.replaces = &copyIndex, &sourceIndex
	request := fmt.Sprintf("%s-request-%d", m.component, sourceIndex)
	source.move, copyRow.move = &v1beta1.InstanceOperation{RequestUUID: request}, &v1beta1.InstanceOperation{RequestUUID: request}
	source.lastAtMove = true
	live := gangWalkPods(t, d)
	var pods []MovePod
	for _, i := range []int32{sourceIndex, copyIndex} {
		p := live[d.podName(m.component, podState{index: i})]
		require.NotNil(t, p)
		pods = append(pods, MovePod{Component: m.component, Index: i, UID: p.UID, OnStartingRevision: true})
	}
	return MoveObservation{Component: m.component, Source: sourceIndex, Copy: copyIndex, Request: request, SourceUID: pods[0].UID,
		LastAtRequest: true, CopyServing: true}, pods
}

// A complete observation calls the reader once, including when it found no moves or pods.
func checkMoveObservation(t *testing.T, d *driver, moves []MoveObservation, pods []MovePod, wantError string) {
	t.Helper()
	calls := 0
	d.opts.ObserveMoves = func(gotMoves []MoveObservation, gotPods []MovePod) {
		calls++
		require.Equal(t, moves, gotMoves)
		require.Equal(t, pods, gotPods)
	}
	requireMoveError(t, d.observeMoves(t.Context()), wantError)
	if wantError != "" {
		require.Zero(t, calls)
		return
	}
	require.Equal(t, 1, calls)
}

// Every copy pod must stay ready on the source version, and each routed pod needs its own endpoint.
func TestMoveCopyPodsWaitForAvailabilityAndEndpoints(t *testing.T) {
	const available = "replay: engine waits for every pod of copy 2 to be available"
	const endpoint = "replay: svc-a-engine-rev-aaaa1111 waits for the published endpoint of leader"
	const endpointRead = "list EndpointSlices for service ns-a/svc-a-engine-rev-aaaa1111: read refused"
	leader := fullCountPod("leader", 2, types.RunnerLeader)
	worker := fullCountPod("worker", 2, types.RunnerWorker)
	unready := countPod("extra", 2, types.RunnerWorker, false, false, false)
	other, failed, deleting := leader.DeepCopy(), leader.DeepCopy(), leader.DeepCopy()
	other.Labels[query.LabelRevisionHash], failed.Status.Phase = "bbbb2222", corev1.PodFailed
	deleting.DeletionTimestamp, deleting.Finalizers = &metav1.Time{Time: countStart}, []string{"example.com/cleanup"}
	listed := countSlice("ns-a", "svc-a-engine-rev-aaaa1111", leader.Name, true, false)
	for _, test := range []struct {
		name                  string
		objects               []client.Object
		workers, readySeconds int32
		change                func(*driver, *member)
		want                  string
	}{
		{"pod list fails before revision read", nil, 0, 0, func(d *driver, m *member) {
			m.revisions = nil
			refuseEventRead(d, &corev1.PodList{}, 1)
		}, "read refused"},
		{"revision read fails even without pods", nil, 0, 0, func(d *driver, m *member) {
			m.revisions = nil
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 1)
		}, "replay: read replica svc-a-engine: read refused"},
		{"no pods", nil, 0, 0, nil, available},
		{"only another index", []client.Object{fullCountPod("other-index", 1, types.RunnerWorker)}, 0, 0, nil, available},
		{"pod is not ready", []client.Object{unready}, 0, 0, nil, available},
		{"terminal pod still reports ready", []client.Object{failed}, 0, 0, nil, available},
		{"pod is deleting", []client.Object{deleting}, 0, 0, nil, available},
		{"pod on another revision", []client.Object{other}, 0, 0, nil, available},
		{"one second before minimum readiness", []client.Object{leader, listed}, 0, 121, nil, available},
		{"at minimum readiness", []client.Object{leader, listed}, 0, 120, nil, ""},
		{"routed pod without endpoint", []client.Object{leader}, 0, 0, nil, endpoint},
		{"endpoint read fails", []client.Object{leader}, 0, 0, func(d *driver, _ *member) { refuseEventRead(d, &discoveryv1.EndpointSliceList{}, 1) }, endpointRead},
		{"worker needs no endpoint", []client.Object{worker}, 0, 0, func(d *driver, _ *member) { refuseEventRead(d, &discoveryv1.EndpointSliceList{}, 1) }, ""},
		{"gang missing a pod", []client.Object{leader, listed}, 1, 0, nil, available},
		{"complete gang", []client.Object{leader, worker, listed}, 1, 0, nil, ""},
		{"two workers satisfy the count", []client.Object{worker, fullCountPod("second-worker", 2, types.RunnerWorker)}, 1, 0, nil, ""},
		{"every extra pod must qualify", []client.Object{unready, leader, worker, listed}, 1, 0, nil, available},
		{"endpoint refusal precedes final count", []client.Object{unready, leader}, 1, 0, nil, endpoint},
	} {
		t.Run(test.name, func(t *testing.T) {
			d, m := moveCopyPodReader(test.objects, test.workers)
			if test.change != nil {
				test.change(d, m)
			}
			requireMoveError(t, d.checkMoveCopyPods(t.Context(), m, 2, m.target, test.readySeconds), test.want)
		})
	}
}

// The service's revision and pod objects can be observed independently of its staged rows.
func moveCopyPodReader(objects []client.Object, workers int32) (*driver, *member) {
	version := &memberVersion{}
	revision := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: "svc-a-engine-aaaa1111"}}
	objects = append(slices.Clone(objects), revision)
	d := &driver{opts: DefaultOptions(), clock: clocktesting.NewFakeClock(countStart),
		cluster: &cluster{cli: fake.NewClientBuilder().WithObjects(objects...).Build()}}
	m := &member{component: v1beta1.EngineComponent, workers: workers, target: version,
		revisions: map[*memberVersion]*appsv1.ControllerRevision{version: revision}}
	return d, m
}
