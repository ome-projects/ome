package compare_test

import (
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/reading"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/reading/compare"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const podName = "engine-0-default-0"
const freshStartClass = "recreateOfDarkRow/row="

// now is the pass's clock in every test.
var now = fixture.Epoch

// base is the Context most cases read under: the pass's clock, a one-minute
// unready grace, no availability window, the pod in rotation, no pairing
// transition.
func base() reading.Context {
	return reading.Context{
		Now:          now,
		UnreadyGrace: time.Minute,
		Rotation:     reading.Rotation{podName: {}},
	}
}

// revisionA is the ControllerRevision name whose hash the fixture pods
// carry, so a row running it owns them.
const revisionA = "engine-" + fixture.RevisionHashA

// readyRow and failedRow are rows running revisionA whose persisted serving
// and available counts agree with each other, as a publication over a set
// with no availability window writes them.
func readyRow(serving int32) *types.InstanceStatus {
	return &types.InstanceStatus{Phase: types.InstancePhaseReady, RunningRevision: revisionA, PodCount: serving, ServingPodCount: serving, AvailablePodCount: serving}
}

func failedRow(serving int32) *types.InstanceStatus {
	return &types.InstanceStatus{Phase: types.InstancePhaseFailed, RunningRevision: revisionA, PodCount: 1, ServingPodCount: serving, AvailablePodCount: serving}
}

// enteredReady anchors the row's entry into Ready at the given instant.
func enteredReady(row *types.InstanceStatus, at time.Time) *types.InstanceStatus {
	t := metav1.NewTime(at)
	row.ReadySince = &t
	return row
}

// unrevisioned is a row that never recorded a running revision.
func unrevisioned(row *types.InstanceStatus) *types.InstanceStatus {
	row.RunningRevision = ""
	return row
}

// updatingRow is a row with an Update attempt in flight, carrying the
// given waiting token, whose publication one pass ago counted the given
// serving pods.
func updatingRow(serving int32, waiting string) *types.InstanceStatus {
	return &types.InstanceStatus{
		Phase:             types.InstancePhaseUpdating,
		RunningRevision:   revisionA,
		PodCount:          1,
		ServingPodCount:   serving,
		AvailablePodCount: serving,
		Operation:         &types.InstanceOperation{Type: types.InstanceOperationUpdate, Waiting: waiting},
	}
}

func classes(ds []compare.Disagreement) string {
	out := make([]string, 0, len(ds))
	for _, d := range ds {
		out = append(out, d.Reader+" "+d.Class+" ("+d.Detail+")")
	}
	return strings.Join(out, "\n")
}

func TestCompare_PlainFullyServingSetAgrees(t *testing.T) {
	ctx := base()
	ctx.Rotation = reading.Rotation{"a": {}, "b": {}}
	ctx.AvailabilityWindow = 10 * time.Minute
	set := fixture.Pods(fixture.Pod("a"), fixture.Pod("b"))
	if ds := compare.Compare(set, 2, enteredReady(readyRow(2), now.Add(-30*time.Minute)), ctx); len(ds) != 0 {
		t.Fatalf("plain fully-serving set disagrees:\n%s", classes(ds))
	}
	if ds := compare.Compare(set, 2, nil, ctx); len(ds) != 0 {
		t.Fatalf("plain fully-serving set without a row disagrees:\n%s", classes(ds))
	}
	gang := fixture.Pods(fixture.Pod("a", fixture.AsLeader), fixture.Pod("b", fixture.AsWorker))
	if ds := compare.Compare(gang, 2, readyRow(2), ctx); len(ds) != 0 {
		t.Fatalf("plain fully-serving gang disagrees:\n%s", classes(ds))
	}
}

// Each set names every reader that disagrees and the class it reports.
func TestCompare_CraftedSetsDisagreePerReader(t *testing.T) {
	// The persisted counts of a row whose pod served and then stopped: the
	// publication one pass ago counted nothing serving.
	unservingRow := func() *types.InstanceStatus { return enteredReady(readyRow(0), now.Add(-30*time.Minute)) }
	readyReplicasTerminalPod := "readyReplicas/status=true/reading=false[dead-pod]"
	cases := []struct {
		name    string
		pods    []*corev1.Pod
		desired int32
		row     *types.InstanceStatus
		window  time.Duration
		// rotation replaces the base rotation when set.
		rotation reading.Rotation
		want     map[string]string // reader -> class
	}{
		{
			name:    "gate written this pass, PodReady not folded yet",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.GateNotFolded)),
			desired: 1,
			row:     readyRow(1),
			want: map[string]string{
				compare.ReaderPodSetFullyServing:     "fullyServing/query=true/reading=false",
				compare.ReaderPersistedServingPods:   "persistedServingCount/row>reading",
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row>reading[routed-not-serving]",
				compare.ReaderReadyReplicas:          "readyReplicas/status=true/reading=false[not-serving]",
				compare.ReaderIsServing:              "gateWritten/podreadiness=true/reading=false[not-folded]",
			},
		},
		{
			// A Service publishes a gang's leader and never a worker, so the
			// counter reads a gang whose leader is out of rotation as serving
			// nothing; the reading counts the worker's own conditions.
			name:    "gang whose leader lost its node while a worker still serves",
			pods:    fixture.Pods(fixture.Pod("a", fixture.AsLeader, fixture.NodeLost), fixture.Pod("b", fixture.AsWorker)),
			desired: 2,
			want: map[string]string{
				compare.ReaderCountServingPods:   "servingCount/status<reading",
				compare.ReaderPodSetFullyServing: "fullyServing/query=true/reading=false",
				compare.ReaderReadyReplicas:      "readyReplicas/status=true/reading=false[not-serving]",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[not-folded]",
			},
		},
		{
			name:    "terminal pod whose conditions still read healthy",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.Failed)),
			desired: 1,
			row:     readyRow(1),
			want: map[string]string{
				compare.ReaderCountReadyPods:         "readyCount/status>reading",
				compare.ReaderPersistedServingPods:   "persistedServingCount/row>reading",
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row>reading",
				compare.ReaderPodCount:               "podCount/status>reading[terminal]",
				compare.ReaderReadyReplicas:          readyReplicasTerminalPod,
				compare.ReaderIsServing:              "gateWritten/podreadiness=true/reading=false[not-live]",
			},
		},
		{
			name:    "gate condition absent, PodReady true",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.GateAbsent)),
			desired: 1,
			row:     readyRow(0),
			want: map[string]string{
				compare.ReaderPodReadyAndServing: "podReadyAndServing/coordination=true/podreadiness=false",
				compare.ReaderIsPodAvailable:     "podAvailable/podreadiness=true/reading=false[not-serving]",
				compare.ReaderReadyReplicas:      "readyReplicas/status=true/reading=false[not-serving]",
				compare.ReaderPodSetPromotable:   "promotable/query=true/reading=false[not-serving]",
			},
		},
		{
			name:    "Failed row whose persisted serving count trails the held pod by a pass",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.ContainerWaiting("CrashLoopBackOff"))),
			desired: 1,
			row:     failedRow(1),
			want: map[string]string{
				compare.ReaderFreshStartOnUnservingRow: freshStartClass + "false/reading=true",
				compare.ReaderPersistedServingPods:     "persistedServingCount/row>reading",
				compare.ReaderPersistedAvailablePods:   "persistedAvailableCount/row>reading[routed-not-serving]",
				compare.ReaderIsServing:                "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
			},
		},
		{
			name:    "Failed row whose pod came back a pass after the row persisted zero",
			pods:    fixture.Pods(fixture.Pod(podName)),
			desired: 1,
			row:     failedRow(0),
			want: map[string]string{
				compare.ReaderFreshStartOnUnservingRow: freshStartClass + "true/reading=false",
				compare.ReaderPersistedServingPods:     "persistedServingCount/row<reading",
				compare.ReaderPersistedAvailablePods:   "persistedAvailableCount/row<reading",
			},
		},
		{
			// The counter and the reading both read a pod still coming up
			// as not serving; the grace the reading waits out before it
			// calls a set out of service plays no part in an unserving row.
			name:    "Failed row unserving on a pod still coming up",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.NeverReady)),
			desired: 1,
			row:     failedRow(0),
			want:    map[string]string{},
		},
		{
			// A Failed row whose source pod still serves is not unserving, by
			// the counter it published and by the pods.
			name:    "Failed row whose source still serves beside a failed replacement",
			pods:    fixture.Pods(fixture.Pod(podName)),
			desired: 1,
			row:     failedRow(1),
			want:    map[string]string{},
		},
		{
			name:    "pod came back a pass after the row persisted zero",
			pods:    fixture.Pods(fixture.Pod(podName)),
			desired: 1,
			row:     readyRow(0),
			want: map[string]string{
				compare.ReaderPersistedServingPods:   "persistedServingCount/row<reading",
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row<reading",
			},
		},
		{
			// A pod inside its availability window: PodReady for less
			// than the window, serving on the gate. Both availability
			// readers wait out the window; the persisted count, written
			// before the window elapsed, agrees.
			name:    "pod serving inside its availability window",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.ReadySince(now.Add(-time.Second)))),
			desired: 1,
			row:     readyRow(1),
			window:  time.Minute,
			want: map[string]string{
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row>reading",
			},
		},
		{
			// A serving pod no Service publishes yet: the publication
			// counts available pods out of the headless rotation, the
			// reading out of the Serving level.
			name:     "serving pod outside every rotation",
			pods:     fixture.Pods(fixture.Pod(podName)),
			desired:  1,
			row:      readyRow(0),
			rotation: reading.Rotation{},
			want: map[string]string{
				compare.ReaderPersistedServingPods:   "persistedServingCount/row<reading",
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row<reading[unrouted]",
			},
		},
		{
			// A pod being deleted keeps its conditions: the publication's
			// pod and ready counts, its availability predicate and the
			// presence count still read it, podreadiness reads the gate,
			// and the reading reads a deleting pod at no level, as
			// coordination does.
			name:    "pod being deleted with healthy conditions",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.Terminating)),
			desired: 1,
			row:     readyRow(0),
			want: map[string]string{
				compare.ReaderCountReadyPods:     "readyCount/status>reading",
				compare.ReaderPodReadyAndServing: "podReadyAndServing/coordination=false/podreadiness=true",
				compare.ReaderIsPodAvailable:     "podAvailable/podreadiness=true/reading=false[not-live]",
				compare.ReaderPodCount:           "podCount/status>reading[terminating]",
				compare.ReaderReadyReplicas:      readyReplicasTerminalPod,
				compare.ReaderLivePods:           "liveCount/query>reading",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[not-live]",
			},
		},
		{
			// The pods read fully serving while the operation reports the
			// source out of the rotation under another hand: the
			// escalation reads no capacity, the reading reads the pods.
			name:    "surge source taken out of the rotation under another hand",
			pods:    fixture.Pods(fixture.Pod(podName)),
			desired: 1,
			row:     updatingRow(1, types.WaitingReasonSourceUnrouted),
			want: map[string]string{
				compare.ReaderPodSetIsCapacity: "podSetIsCapacity/escalation=false/reading=true[source-unrouted]",
			},
		},
		{
			// The runner restarted after Ready and has failed its
			// readiness past the grace since: the roll reads a crash,
			// which the repair owns, so the Instance keeps its slot; the
			// composition reads a pod unready past the grace. The detector
			// and the reading agree the pod is broken.
			name:    "rolled Instance unserving but for a runner restarted since Ready",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.UnreadySince(now.Add(-2*time.Minute)))),
			desired: 1,
			row:     unservingRow(),
			want: map[string]string{
				compare.ReaderRolledInstanceDark: "rolledInstanceUnserving/ops=false/reading=true[crashed]",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
			},
		},
		{
			// The runner exited and the kubelet has not started it again:
			// the roll reads no pod unready past the grace, the kubelet
			// having named the failure; the composition reads one, and so
			// does the reading beside the detector, which reads no restart
			// on a container that has not run again.
			name:    "rolled Instance unserving but for a runner that exited",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.ExitedAt(now.Add(-2*time.Minute)))),
			desired: 1,
			row:     unservingRow(),
			want: map[string]string{
				compare.ReaderRolledInstanceDark: "rolledInstanceUnserving/ops=false/reading=true[exited]",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
				compare.ReaderRunnerRestarted:    "runnerRestarted/ops=false/reading=out-of-service[no-restart]",
			},
		},
		{
			// A pod unready past the grace under an update attempt the roll
			// continues: the attempt's own counts hold its slot, so the
			// roll reads no unserving Instance.
			name:    "pod unready past the grace under an update attempt in flight",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.UnreadySince(now.Add(-2*time.Minute)))),
			desired: 1,
			row:     updatingRow(0, ""),
			want: map[string]string{
				compare.ReaderRolledInstanceDark: "rolledInstanceUnserving/ops=false/reading=true[continuation]",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
			},
		},
		{
			// A promoted pod that failed its readiness past the grace
			// with its container running and no restart: the roll and
			// the composition both read the Instance unserving. The
			// detector has no Ready anchor on the row and reads no restart.
			name:    "pod unready past the grace the roll and the reading agree on",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.UnreadySince(now.Add(-2*time.Minute)))),
			desired: 1,
			row:     readyRow(0),
			want: map[string]string{
				compare.ReaderIsServing:       "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
				compare.ReaderRunnerRestarted: "runnerRestarted/ops=false/reading=out-of-service[no-anchor]",
			},
		},
		{
			name:    "runner restarted since Ready and serving again",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.ReadySince(now.Add(-4*time.Minute)))),
			desired: 1,
			row:     enteredReady(readyRow(1), now.Add(-30*time.Minute)),
			want: map[string]string{
				compare.ReaderRunnerRestarted: "runnerRestarted/ops=true/reading=serving",
			},
		},
		{
			name:    "runner restarted since Ready, coming back inside the grace",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.UnreadySince(now.Add(-10*time.Second)))),
			desired: 1,
			row:     unservingRow(),
			want: map[string]string{
				compare.ReaderRunnerRestarted: "runnerRestarted/ops=true/reading=coming-up",
				compare.ReaderIsServing:       "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
			},
		},
		{
			// A pod created after the row entered Ready is a rebuild, not
			// one of the pods that were Ready then: the detector reads no
			// restart on it, however it is held.
			name:    "pod rebuilt after the row entered Ready, held in a crash loop",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.CreatedAt(now.Add(-10*time.Minute)), fixture.ContainerWaiting("CrashLoopBackOff"))),
			desired: 1,
			row:     unservingRow(),
			want: map[string]string{
				compare.ReaderRunnerRestarted: "runnerRestarted/ops=false/reading=out-of-service[rebuilt]",
				compare.ReaderIsServing:       "gateWritten/podreadiness=true/reading=false[containers-not-ready]",
			},
		},
		{
			name:    "Failed pod of a Ready row whose runner died after Ready",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.Failed)),
			desired: 1,
			row:     enteredReady(readyRow(1), now.Add(-30*time.Minute)),
			want: map[string]string{
				compare.ReaderCountReadyPods:         "readyCount/status>reading",
				compare.ReaderPersistedServingPods:   "persistedServingCount/row>reading",
				compare.ReaderPersistedAvailablePods: "persistedAvailableCount/row>reading",
				compare.ReaderPodCount:               "podCount/status>reading[terminal]",
				compare.ReaderReadyReplicas:          readyReplicasTerminalPod,
				compare.ReaderIsServing:              "gateWritten/podreadiness=true/reading=false[not-live]",
				compare.ReaderRunnerRestarted:        "runnerRestarted/ops=true/reading=not-live",
			},
		},
		{
			// Adoption reads a set ready on its containers; the gate is
			// written and not folded yet, so nothing serves.
			name:    "Failed row with no running revision, pods ready on their containers alone",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.GateNotFolded)),
			desired: 1,
			row:     unrevisioned(failedRow(0)),
			want: map[string]string{
				compare.ReaderAdoption:           "adopt/query=true/reading=false[not-serving]",
				compare.ReaderPodSetFullyServing: "fullyServing/query=true/reading=false",
				compare.ReaderReadyReplicas:      "readyReplicas/status=true/reading=false[not-serving]",
				compare.ReaderIsServing:          "gateWritten/podreadiness=true/reading=false[not-folded]",
			},
		},
		{
			name:    "Failed row with no running revision, pods serving inside the window",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.ReadySince(now.Add(-time.Second)))),
			desired: 1,
			row:     unrevisioned(&types.InstanceStatus{Phase: types.InstancePhaseFailed, PodCount: 1, ServingPodCount: 1}),
			window:  time.Minute,
			want: map[string]string{
				compare.ReaderAdoption: "adopt/query=true/reading=false[window]",
			},
		},
		{
			// A shape no kubelet writes, pinning the classes of the
			// readers that read ContainersReady where the reading reads
			// Serving.
			name:    "containers stopped answering while PodReady and the gate read True",
			pods:    fixture.Pods(fixture.Pod(podName, fixture.ContainersUnready)),
			desired: 1,
			row:     readyRow(1),
			want: map[string]string{
				compare.ReaderPodSetFullyServing: "fullyServing/query=false/reading=true",
				compare.ReaderReadyReplicas:      "readyReplicas/status=false/reading=true",
				compare.ReaderPodSetPromotable:   "promotable/query=false/reading=true[containers-not-ready]",
			},
		},
	}
	seen := map[string]bool{}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := base()
			ctx.AvailabilityWindow = tc.window
			if tc.rotation != nil {
				ctx.Rotation = tc.rotation
			}
			ds := compare.Compare(tc.pods, tc.desired, tc.row, ctx)
			got := map[string]string{}
			for _, d := range ds {
				got[d.Reader] = d.Class
				seen[d.Reader] = true
				if d.Detail == "" {
					t.Fatalf("disagreement without detail: %+v", d)
				}
			}
			for reader, class := range tc.want {
				if got[reader] != class {
					t.Fatalf("reader %s: class %q, want %q; all:\n%s", reader, got[reader], class, classes(ds))
				}
			}
			for reader := range got {
				if _, ok := tc.want[reader]; !ok {
					t.Fatalf("unexpected disagreement from %s:\n%s", reader, classes(ds))
				}
			}
		})
	}
	for _, reader := range []string{
		compare.ReaderCountServingPods,
		compare.ReaderCountReadyPods,
		compare.ReaderPodSetFullyServing,
		compare.ReaderFreshStartOnUnservingRow,
		compare.ReaderPersistedServingPods,
		compare.ReaderPersistedAvailablePods,
		compare.ReaderPodReadyAndServing,
		compare.ReaderIsPodAvailable,
		compare.ReaderPodCount,
		compare.ReaderReadyReplicas,
		compare.ReaderLivePods,
		compare.ReaderRolledInstanceDark,
		compare.ReaderPodSetIsCapacity,
		compare.ReaderRunnerRestarted,
		compare.ReaderAdoption,
		compare.ReaderIsServing,
		compare.ReaderPodSetPromotable,
	} {
		if !seen[reader] {
			t.Errorf("no crafted set made %s disagree", reader)
		}
	}
}

// These four readers agree on the pod pairs below at both grace periods.
// The exact cases also exercise Unknown conditions and nil entries.
func TestCompare_EvidenceReadersNeverDisagree(t *testing.T) {
	shapes := map[string][]fixture.PodOption{
		"serving":           nil,
		"gate absent":       {fixture.GateAbsent},
		"gate not folded":   {fixture.GateNotFolded},
		"in-place drained":  {fixture.GateHeldBy(podreadiness.WriterUpdateInPlace, "0-1")},
		"surge drained":     {fixture.GateHeldBy(podreadiness.WriterUpdateSurgeDrain, "0-1")},
		"node lost":         {fixture.NodeLost},
		"unready past":      {fixture.UnreadySince(now.Add(-2 * time.Minute))},
		"unready inside":    {fixture.UnreadySince(now.Add(-time.Second))},
		"never ready":       {fixture.NeverReady},
		"held":              {fixture.ContainerWaiting("CrashLoopBackOff")},
		"held, deleting":    {fixture.ContainerWaiting("CrashLoopBackOff"), fixture.Terminating},
		"restarted":         {fixture.RestartedAt(now.Add(-5 * time.Minute))},
		"exited":            {fixture.ExitedAt(now.Add(-2 * time.Minute))},
		"failed":            {fixture.Failed},
		"succeeded":         {fixture.Succeeded},
		"terminating":       {fixture.Terminating},
		"pending":           {fixture.Pending},
		"no revision label": {fixture.NoRevision},
	}
	runners := map[string]fixture.PodOption{"leader": fixture.AsLeader, "worker": fixture.AsWorker, "default": func(*corev1.Pod) {}}
	sameRule := map[string]bool{
		compare.ReaderPodSetServesNothing: true,
		compare.ReaderPodSetOutOfRotation: true,
		compare.ReaderUnavailableOnParked: true,
		compare.ReaderAllPodsRuntimeReady: true,
	}
	for grace := range map[time.Duration]struct{}{0: {}, time.Minute: {}} {
		ctx := base()
		ctx.UnreadyGrace = grace
		for aName, a := range shapes {
			for bName, b := range shapes {
				for rName, runner := range runners {
					set := fixture.Pods(fixture.Pod("a", a...), fixture.Pod("b", append([]fixture.PodOption{runner}, b...)...))
					for _, desired := range []int32{0, 1, 2, 3} {
						for _, d := range compare.Compare(set, desired, nil, ctx) {
							if sameRule[d.Reader] {
								t.Fatalf("grace %s, %q beside %q as %s, desired %d: %s %s (%s)",
									grace, aName, bName, rName, desired, d.Reader, d.Class, d.Detail)
							}
						}
					}
				}
			}
		}
	}
}

// exactCase is one input and every disagreement it lists, in order, as
// "reader class (detail)" with the reader name written out.
type exactCase struct {
	name     string
	pods     []*corev1.Pod
	desired  int32
	row      *types.InstanceStatus
	window   time.Duration
	rotation reading.Rotation
	want     []string
}

// The exact cases hold the order, the reader names, the classes and the
// detail texts, including repeated readers for several pods. The crafted
// cases above hold one class per reader. These hold the empty and nil
// inputs, the guards that skip a reader, and the order of the class
// suffixes where two reasons hold at once.
func TestCompare_ExactDisagreementsInOrder(t *testing.T) {
	cases := exactSetCases()
	cases = append(cases, exactSetOrderCases()...)
	cases = append(cases, exactRowCases()...)
	cases = append(cases, exactCapacityCases()...)
	cases = append(cases, exactRolledCases()...)
	cases = append(cases, exactAdoptionCases()...)
	cases = append(cases, exactPodCases()...)
	cases = append(cases, exactPodConditionCases()...)
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			context := base()
			context.AvailabilityWindow = testCase.window
			if testCase.rotation != nil {
				context.Rotation = testCase.rotation
			}
			got := classes(compare.Compare(testCase.pods, testCase.desired, testCase.row, context))
			if want := strings.Join(testCase.want, "\n"); got != want {
				t.Fatalf("disagreements:\n%s\nwant:\n%s", got, want)
			}
		})
	}
}

// containersUnknown is a pod that served and then reported ContainersReady
// Unknown, not False, past the grace, with the gate still True.
func containersUnknown(pod *corev1.Pod) {
	fixture.UnreadySince(now.Add(-2 * time.Minute))(pod)
	fixture.SetCondition(pod, corev1.ContainersReady, corev1.ConditionUnknown, now.Add(-2*time.Minute))
}

func withOperation(row *types.InstanceStatus, operation *types.InstanceOperation) *types.InstanceStatus {
	row.Operation = operation
	return row
}

// containersUnknownLines are the two disagreements a pod with
// ContainersReady Unknown past the grace lists before the gate reader.
func containersUnknownLines() []string {
	const memberSuffix = "OnParkedMember"
	const unavailableReader = "evidence.PodSetUnavailable" + memberSuffix
	const servesNothingReader = "evidence.PodSetServesNothing"
	return []string{
		servesNothingReader + " servesNothing/evidence=true/reading=false (" +
			servesNothingReader + " reads true, the reading false)",
		unavailableReader + " unavailable" + memberSuffix + "/evidence=true/reading=false (" +
			unavailableReader + " reads true, the reading false)",
	}
}

func exactSetCases() []exactCase {
	return []exactCase{
		{name: "no pods and no row", desired: 1},
		{name: "serving pod with nothing desired", pods: fixture.Pods(fixture.Pod(podName)), desired: 0},
		{
			name: "two serving pods short of three desired", desired: 3,
			pods: fixture.Pods(fixture.Pod("a"), fixture.Pod("b")), rotation: reading.Rotation{"a": {}, "b": {}},
		},
		{
			name: "one nil pod", pods: []*corev1.Pod{nil}, desired: 1,
			want: []string{
				"InstanceCounters.PodCount podCount/status>reading[terminating] (the publication counts 1 pods, the reading 0 live)",
			},
		},
		{
			name: "nil pod beside a serving pod", pods: []*corev1.Pod{nil, fixture.Pod(podName)}, desired: 1,
			want: []string{
				"InstanceCounters.PodCount podCount/status>reading[terminating] (the publication counts 2 pods, the reading 1 live)",
				"query.AllPodsRuntimeReady gateAdmission/query=false/reading=true (query.AllPodsRuntimeReady reads false, the reading true)",
				"query.PodSetPromotable promotable/query=false/reading=true[containers-not-ready] (query reads the set promotable=false, the reading counts 1 of 1 pods available)",
			},
		},
		{
			name: "nil entry before a waiting pod", desired: 1,
			pods: []*corev1.Pod{nil, fixture.Pod(podName, fixture.ContainerWaiting("CrashLoopBackOff"))},
			want: []string{
				"InstanceCounters.PodCount podCount/status>reading[terminating] (the publication counts 2 pods, the reading 1 live)",
				"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[containers-not-ready] (pod " + podName + ": the gate reads true, the reading's Serving level is false)",
			},
		},
		{
			name: "containers unknown past the grace", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, containersUnknown)),
			want: append(containersUnknownLines(),
				"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[containers-not-ready] (pod "+podName+": the gate reads true, the reading's Serving level is false)"),
		},
		{
			name: "serving worker alone", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.AsWorker)),
			want: []string{
				"status.CountServingPods servingCount/status<reading (status counts 0 serving pods, the reading 1)",
			},
		},
	}
}

func exactSetOrderCases() []exactCase {
	gateNotLive := "podreadiness.IsServing gateWritten/podreadiness=true/reading=false[not-live] (pod " + podName + ": the gate reads true, the reading's Serving level is false)"
	readyReplicasTerminalLine := "ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[dead-pod] (readyReplicas counts the Instance as Ready=true on 1 ready pods, the reading as serving=false on 0 serving pods)"
	return []exactCase{
		{
			name: "terminal pod also being deleted", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.Failed, fixture.Terminating)),
			want: []string{
				"status.CountReadyPods readyCount/status>reading (status counts 1 ready pods, the reading 0 runtime-ready)",
				"InstanceCounters.PodCount podCount/status>reading[terminal] (the publication counts 1 pods, the reading 0 live)",
				readyReplicasTerminalLine,
				gateNotLive,
			},
		},
		{
			name: "serving worker beside a terminal pod, both counts in order", desired: 2,
			pods: fixture.Pods(fixture.Pod("a", fixture.AsWorker), fixture.Pod("b", fixture.Failed)),
			want: []string{
				"status.CountServingPods servingCount/status<reading (status counts 0 serving pods, the reading 1)",
				"status.CountReadyPods readyCount/status>reading (status counts 2 ready pods, the reading 1 runtime-ready)",
				"InstanceCounters.PodCount podCount/status>reading[terminal] (the publication counts 2 pods, the reading 1 live)",
				"ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[dead-pod] (readyReplicas counts the Instance as Ready=true on 2 ready pods, the reading as serving=false on 1 serving pods)",
				"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[not-live] (pod b: the gate reads true, the reading's Serving level is false)",
			},
		},
		{
			// The ready count is above the runtime-ready count, but the
			// counter still reads the Instance short, so no suffix is added.
			name: "ready counter short beside two serving pods and a terminal pod", desired: 2,
			pods: fixture.Pods(fixture.Pod("a", fixture.Failed), fixture.Pod("b", fixture.ContainersUnready), fixture.Pod("c", fixture.ContainersUnready)),
			want: []string{
				"status.CountReadyPods readyCount/status>reading (status counts 1 ready pods, the reading 0 runtime-ready)",
				"InstanceCounters.PodCount podCount/status>reading[terminal] (the publication counts 3 pods, the reading 2 live)",
				"ComponentCounters.ReadyReplicas readyReplicas/status=false/reading=true (readyReplicas counts the Instance as Ready=false on 1 ready pods, the reading as serving=true on 2 serving pods)",
				"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[not-live] (pod a: the gate reads true, the reading's Serving level is false)",
			},
		},
		{
			name: "pod being deleted, every reader in order", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.Terminating)),
			want: []string{
				"status.CountReadyPods readyCount/status>reading (status counts 1 ready pods, the reading 0 runtime-ready)",
				"InstanceCounters.PodCount podCount/status>reading[terminating] (the publication counts 1 pods, the reading 0 live)",
				readyReplicasTerminalLine,
				"query.ExcludeTerminalPods liveCount/query>reading (query counts 1 pods not in a terminal phase, the reading 0 live)",
				"coordination.PodReadyAndServing podReadyAndServing/coordination=false/podreadiness=true (pod " + podName + ": coordination reads serving=false, podreadiness reads true, the reading's Serving level is false)",
				"podreadiness.IsPodAvailable podAvailable/podreadiness=true/reading=false[not-live] (pod " + podName + ": podreadiness reads available=true, the reading's Available level is false)",
				gateNotLive,
			},
		},
		{
			// The window reaches the whole-second readers as one second.
			name: "serving pod inside a window of one and a half seconds", desired: 1,
			pods:   fixture.Pods(fixture.Pod(podName, fixture.ReadySince(now.Add(-1200*time.Millisecond)))),
			window: 1500 * time.Millisecond,
			want: []string{
				"query.PodSetPromotable promotable/query=true/reading=false[not-serving] (query reads the set promotable=true, the reading counts 0 of 1 pods available)",
				"podreadiness.IsPodAvailable podAvailable/podreadiness=true/reading=false[not-serving] (pod " + podName + ": podreadiness reads available=true, the reading's Available level is false)",
			},
		},
	}
}

func exactRowCases() []exactCase {
	gateContainers := "podreadiness.IsServing gateWritten/podreadiness=true/reading=false[containers-not-ready] (pod " + podName + ": the gate reads true, the reading's Serving level is false)"
	held := fixture.Pods(fixture.Pod(podName, fixture.ContainerWaiting("CrashLoopBackOff")))
	return []exactCase{
		{
			name: "no pods, Failed row persisted zero", desired: 1, row: failedRow(0),
			want: []string{
				"types.FreshStartOnUnservingRow " + freshStartClass + "true/reading=false (the Failed row persisted 0 serving pods one pass ago; this pass the pods read outOfRotation=false)",
			},
		},
		{
			name: "no pods, Failed row persisted one", desired: 1, row: failedRow(1),
			want: []string{
				"InstanceStatus.ServingPodCount persistedServingCount/row>reading (the row persisted 1 serving pods one pass ago, the reading counts 0)",
				"InstanceStatus.AvailablePodCount persistedAvailableCount/row>reading (the row persisted 1 available pods one pass ago, the reading counts 0)",
			},
		},
		{name: "empty pod list, nothing desired, Ready row persisted zero", pods: []*corev1.Pod{}, desired: 0, row: readyRow(0)},
		{
			// A Failed row that still claims an update is a continuation,
			// so the fresh-start reader is not asked.
			name: "Failed continuation row beside a held pod", pods: held, desired: 1,
			row: withOperation(failedRow(1), &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepSurge}),
			want: []string{
				"InstanceStatus.ServingPodCount persistedServingCount/row>reading (the row persisted 1 serving pods one pass ago, the reading counts 0)",
				"InstanceStatus.AvailablePodCount persistedAvailableCount/row>reading[routed-not-serving] (the row persisted 1 available pods one pass ago, the reading counts 0)",
				gateContainers,
			},
		},
		{
			name: "Ready row beside a held pod", pods: held, desired: 1, row: readyRow(0),
			want: []string{
				gateContainers,
				"ops.RunnerRestartedSinceReady runnerRestarted/ops=false/reading=out-of-service[no-anchor] (pod " + podName + ": the detector reads restarted since Ready=false, the reading serving=false, out of service=true)",
			},
		},
		{
			// An available pod outside the rotation adds no suffix while
			// the row count is the larger one.
			name: "row available count above an unrouted available pod", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName)), rotation: reading.Rotation{},
			row: &types.InstanceStatus{Phase: types.InstancePhaseReady, RunningRevision: revisionA, ServingPodCount: 1, AvailablePodCount: 2},
			want: []string{
				"InstanceStatus.AvailablePodCount persistedAvailableCount/row>reading (the row persisted 2 available pods one pass ago, the reading counts 1)",
			},
		},
		{
			// A routed pod that does not serve adds no suffix while the
			// row count is the smaller one.
			name: "row available count below beside a routed pod that does not serve", desired: 2,
			pods:     fixture.Pods(fixture.Pod("a"), fixture.Pod("b", fixture.GateNotFolded)),
			rotation: reading.Rotation{"a": {}, "b": {}},
			row:      &types.InstanceStatus{Phase: types.InstancePhaseReady, RunningRevision: revisionA, ServingPodCount: 1},
			want: []string{
				"query.PodSetFullyServing fullyServing/query=true/reading=false (query.PodSetFullyServing reads true, the reading false)",
				"ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[not-serving] (readyReplicas counts the Instance as Ready=true on 2 ready pods, the reading as serving=false on 1 serving pods)",
				"InstanceStatus.AvailablePodCount persistedAvailableCount/row<reading (the row persisted 0 available pods one pass ago, the reading counts 1)",
				"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[not-folded] (pod b: the gate reads true, the reading's Serving level is false)",
			},
		},
	}
}

func exactCapacityCases() []exactCase {
	const sourceCapacity = "escalation.podSetIsCapacity podSetIsCapacity/escalation=false/reading=true[source-unrouted] (the escalation reads the Instance as capacity=false, the reading as fully serving=true)"
	surgeIndex := int32(3)
	capacitySkipped := updatingRow(1, types.WaitingReasonSourceUnrouted)
	capacitySkipped.Operation.SurgeIndex = &surgeIndex
	previousRow := updatingRow(1, types.WaitingReasonSourceUnrouted)
	previousRow.AvailablePodCount = 0
	return []exactCase{
		{
			name: "source out of rotation beside a serving pod", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName)), row: updatingRow(1, types.WaitingReasonSourceUnrouted),
			want: []string{
				sourceCapacity,
			},
		},
		{
			name: "source out of rotation on a row naming a surge index", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName)), row: capacitySkipped,
		},
		{
			name: "source out of rotation beside a pod still coming up", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.NeverReady)), row: updatingRow(0, types.WaitingReasonSourceUnrouted),
		},
		{
			name: "published availability before source capacity", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName)), row: previousRow,
			want: []string{
				"InstanceStatus.AvailablePodCount persistedAvailableCount/row<reading (the row persisted 0 available pods one pass ago, the reading counts 1)",
				sourceCapacity,
			},
		},
	}
}

func exactRolledCases() []exactCase {
	const rolledReader = "ops.RolledInstanceDark"
	gateContainers := "podreadiness.IsServing gateWritten/podreadiness=true/reading=false[containers-not-ready] (pod " + podName + ": the gate reads true, the reading's Serving level is false)"
	rolled := func(suffix string) string {
		return rolledReader + " rolledInstanceUnserving/ops=false/reading=true" + suffix +
			" (the roll reads the Instance on " + revisionA + " as unserving=false, the reading composes unserving=true from 0 serving pods)"
	}
	unready := func(options ...fixture.PodOption) []*corev1.Pod {
		return fixture.Pods(fixture.Pod(podName, append([]fixture.PodOption{fixture.UnreadySince(now.Add(-2 * time.Minute))}, options...)...))
	}
	restartedAndExited := fixture.Pods(fixture.Pod(podName,
		fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.ExitedAt(now.Add(-2*time.Minute))))
	runnerWithoutReadyTime := "ops.RunnerRestartedSinceReady runnerRestarted/ops=false/reading=out-of-service[no-anchor] (pod " + podName + ": the detector reads restarted since Ready=false, the reading serving=false, out of service=true)"
	return []exactCase{
		{
			name: "rolled Instance with containers unknown past the grace", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, containersUnknown)),
			row:  enteredReady(readyRow(0), now.Add(-30*time.Minute)),
			want: append(containersUnknownLines(), rolledReader+" rolledInstanceUnserving/ops=true/reading=false (the roll reads the Instance on "+revisionA+" as unserving=true, the reading composes unserving=false from 0 serving pods)",
				gateContainers),
		},
		{
			name: "pod unready past the grace on a Migrating row", pods: unready(), desired: 1,
			row:  &types.InstanceStatus{Phase: types.InstancePhaseMigrating, RunningRevision: revisionA},
			want: []string{rolled("[continuation]"), gateContainers},
		},
		{
			name: "pod unready past the grace on a row a move claims", pods: unready(), desired: 1,
			row: withOperation(&types.InstanceStatus{Phase: types.InstancePhaseCreating, RunningRevision: revisionA},
				&types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: types.MigrateStepCreateSurge}),
			want: []string{rolled("[continuation]"), gateContainers},
		},
		{
			// The runner also exited, but the continuation reason is first.
			name: "restarted and exited runner under an update attempt", pods: restartedAndExited, desired: 1,
			row:  updatingRow(0, ""),
			want: []string{rolled("[continuation]"), gateContainers},
		},
		{
			// The runner also exited, but the restart reason is first. The
			// detector and the reading agree the pod is out of service.
			name: "restarted and exited runner on a Ready row", pods: restartedAndExited, desired: 1,
			row:  enteredReady(readyRow(0), now.Add(-30*time.Minute)),
			want: []string{rolled("[crashed]"), gateContainers},
		},
		{
			name: "pod unready past the grace on another revision", desired: 1,
			pods: unready(fixture.OnRevision(fixture.RevisionHashB)), row: readyRow(0),
			want: []string{gateContainers, runnerWithoutReadyTime},
		},
		{
			name: "pod unready past the grace with no revision label", desired: 1,
			pods: unready(fixture.NoRevision), row: readyRow(0),
			want: []string{gateContainers, runnerWithoutReadyTime},
		},
		{
			name: "one pod unready past the grace short of two desired", pods: unready(), desired: 2,
			row:  readyRow(0),
			want: []string{gateContainers, runnerWithoutReadyTime},
		},
		{
			name: "pod unready past the grace on a row with no running revision", desired: 1,
			pods: unready(fixture.NoRevision), row: unrevisioned(readyRow(0)),
			want: []string{gateContainers, runnerWithoutReadyTime},
		},
	}
}

func exactAdoptionCases() []exactCase {
	// Adoption reads this set Ready on its containers. The gate is written
	// and not folded, so the reading counts nothing available.
	notFolded := func() []*corev1.Pod { return fixture.Pods(fixture.Pod(podName, fixture.GateNotFolded)) }
	withoutAdoption := []string{
		"query.PodSetFullyServing fullyServing/query=true/reading=false (query.PodSetFullyServing reads true, the reading false)",
		"ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[not-serving] (readyReplicas counts the Instance as Ready=true on 1 ready pods, the reading as serving=false on 0 serving pods)",
		"podreadiness.IsServing gateWritten/podreadiness=true/reading=false[not-folded] (pod " + podName + ": the gate reads true, the reading's Serving level is false)",
	}
	withAdoption := []string{withoutAdoption[0], withoutAdoption[1],
		"ops.evaluateUpdateTriggerPods adopt/query=true/reading=false[not-serving] (adoption reads the set as Ready=true on containers alone, the reading counts 0 of 1 pods available)",
		withoutAdoption[2]}
	asked := func(name string, row *types.InstanceStatus) exactCase {
		return exactCase{name: name, pods: notFolded(), desired: 1, row: row, want: withAdoption}
	}
	notAsked := func(name string, row *types.InstanceStatus) exactCase {
		return exactCase{name: name, pods: notFolded(), desired: 1, row: row, want: withoutAdoption}
	}
	ownershipEnded := unrevisioned(withOperation(failedRow(0),
		&types.InstanceOperation{Type: types.InstanceOperationCreate}))
	ownershipEnded.LastFailure = &types.InstanceTermination{Reason: types.PodGroupOwnershipConflictReason}
	return []exactCase{
		{
			name: "adoption short on containers beside an available pod", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.ContainersUnready)),
			row:  unrevisioned(failedRow(1)),
			want: []string{
				"query.PodSetFullyServing fullyServing/query=false/reading=true (query.PodSetFullyServing reads false, the reading true)",
				"ComponentCounters.ReadyReplicas readyReplicas/status=false/reading=true (readyReplicas counts the Instance as Ready=false on 0 ready pods, the reading as serving=true on 1 serving pods)",
				"query.PodSetPromotable promotable/query=false/reading=true[containers-not-ready] (query reads the set promotable=false, the reading counts 1 of 1 pods available)",
				"ops.evaluateUpdateTriggerPods adopt/query=false/reading=true (adoption reads the set as Ready=false on containers alone, the reading counts 1 of 1 pods available)",
			},
		},
		asked("adoption asked of a Ready row with no running revision", unrevisioned(readyRow(0))),
		asked("adoption asked of a stopped update attempt", &types.InstanceStatus{
			Phase:     types.InstancePhaseUpdating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepParked},
		}),
		asked("adoption asked when a create carries a gang surge step",
			unrevisioned(withOperation(readyRow(0),
				&types.InstanceOperation{Type: types.InstanceOperationCreate, Step: types.UpdateStepGangSurgeTarget}))),
		notAsked("adoption not asked of a Migrating row",
			&types.InstanceStatus{Phase: types.InstancePhaseMigrating}),
		notAsked("adoption not asked of a row a move claims", &types.InstanceStatus{
			Phase:     types.InstancePhaseCreating,
			Operation: &types.InstanceOperation{Type: types.InstanceOperationMigrate, Step: types.MigrateStepCreateSurge},
		}),
		notAsked("adoption not asked after a PodGroup ownership conflict", ownershipEnded),
		notAsked("adoption not asked of a gang surge replacement",
			unrevisioned(withOperation(readyRow(0),
				&types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTarget}))),
		notAsked("adoption not asked of a gang surge replacement being cleaned up",
			unrevisioned(withOperation(readyRow(0),
				&types.InstanceOperation{Type: types.InstanceOperationUpdate, Step: types.UpdateStepGangSurgeTargetCleanup}))),
		notAsked("adoption not asked of a Pending row",
			&types.InstanceStatus{Phase: types.InstancePhasePending}),
	}
}

func exactPodCases() []exactCase {
	gateContainers := "podreadiness.IsServing gateWritten/podreadiness=true/reading=false[containers-not-ready] (pod " + podName + ": the gate reads true, the reading's Serving level is false)"
	runner := func(suffix string) string {
		return "ops.RunnerRestartedSinceReady runnerRestarted/ops=false/reading=out-of-service" + suffix +
			" (pod " + podName + ": the detector reads restarted since Ready=false, the reading serving=false, out of service=true)"
	}
	restartedServing := func() []*corev1.Pod {
		return fixture.Pods(fixture.Pod(podName,
			fixture.RestartedAt(now.Add(-5*time.Minute)), fixture.ReadySince(now.Add(-4*time.Minute))))
	}
	rowWithZeroReadyTime := readyRow(0)
	zero := metav1.Time{}
	rowWithZeroReadyTime.ReadySince = &zero
	gateAbsent := func(name string) []string {
		return []string{
			"coordination.PodReadyAndServing podReadyAndServing/coordination=true/podreadiness=false (pod " + name + ": coordination reads serving=true, podreadiness reads false, the reading's Serving level is false)",
			"podreadiness.IsPodAvailable podAvailable/podreadiness=true/reading=false[not-serving] (pod " + name + ": podreadiness reads available=true, the reading's Available level is false)",
		}
	}
	twoGateAbsent := []string{
		"ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[not-serving] (readyReplicas counts the Instance as Ready=true on 2 ready pods, the reading as serving=false on 0 serving pods)",
		"query.PodSetPromotable promotable/query=true/reading=false[not-serving] (query reads the set promotable=true, the reading counts 0 of 2 pods available)",
	}
	twoGateAbsent = append(twoGateAbsent, gateAbsent("b")...)
	twoGateAbsent = append(twoGateAbsent, gateAbsent("a")...)
	return []exactCase{
		{
			// Each pod lists its own readers, in the order the pods came in.
			name: "two pods with no gate, in pod order", desired: 2,
			pods:     fixture.Pods(fixture.Pod("b", fixture.GateAbsent), fixture.Pod("a", fixture.GateAbsent)),
			rotation: reading.Rotation{"a": {}, "b": {}}, want: twoGateAbsent,
		},
		{name: "restarted serving pod with no row", pods: restartedServing(), desired: 1},
		{name: "restarted serving pod on a Failed row", pods: restartedServing(), desired: 1, row: failedRow(1)},
		{
			name: "restarted serving pod on a Ready row", pods: restartedServing(), desired: 1,
			row: enteredReady(readyRow(1), now.Add(-30*time.Minute)),
			want: []string{
				"ops.RunnerRestartedSinceReady runnerRestarted/ops=true/reading=serving (pod " + podName + ": the detector reads restarted since Ready=true, the reading serving=true, out of service=false)",
			},
		},
		{
			name: "pod unready past the grace, zero time for entering Ready", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.UnreadySince(now.Add(-2*time.Minute)))),
			row:  rowWithZeroReadyTime, want: []string{gateContainers, runner("[no-anchor]")},
		},
		{
			name: "pod unready past the grace with no creation time", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.CreatedAt(time.Time{}),
				fixture.UnreadySince(now.Add(-2*time.Minute)))),
			row:  enteredReady(readyRow(0), now.Add(-30*time.Minute)),
			want: []string{gateContainers, runner("[no-restart]")},
		},
		{
			name: "held pod created when the row entered Ready", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.CreatedAt(now.Add(-30*time.Minute)),
				fixture.ContainerWaiting("CrashLoopBackOff"))),
			row:  enteredReady(readyRow(0), now.Add(-30*time.Minute)),
			want: []string{gateContainers, runner("[no-restart]")},
		},
		{
			name: "held pod on a row with no time for entering Ready", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, fixture.CreatedAt(now.Add(-10*time.Minute)),
				fixture.ContainerWaiting("CrashLoopBackOff"))),
			row: readyRow(0), want: []string{gateContainers, runner("[no-anchor]")},
		},
	}
}

func exactPodConditionCases() []exactCase {
	return []exactCase{
		{
			name: "Pending pod with healthy conditions", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodPending })),
			want: []string{
				"coordination.PodReadyAndServing podReadyAndServing/coordination=false/podreadiness=true (pod " + podName + ": coordination reads serving=false, podreadiness reads true, the reading's Serving level is true)",
			},
		},
		{
			name: "gate held false while PodReady still reads true", desired: 1,
			pods: fixture.Pods(fixture.Pod(podName, func(pod *corev1.Pod) {
				fixture.SetCondition(pod, podreadiness.ConditionType, corev1.ConditionFalse, now)
			})),
			want: []string{
				"ComponentCounters.ReadyReplicas readyReplicas/status=true/reading=false[not-serving] (readyReplicas counts the Instance as Ready=true on 1 ready pods, the reading as serving=false on 0 serving pods)",
				"query.PodSetPromotable promotable/query=true/reading=false[not-serving] (query reads the set promotable=true, the reading counts 0 of 1 pods available)",
				"podreadiness.IsPodAvailable podAvailable/podreadiness=true/reading=false[not-serving] (pod " + podName + ": podreadiness reads available=true, the reading's Available level is false)",
			},
		},
	}
}

func TestCompareFreshStartReportsPublishedServingCount(t *testing.T) {
	pods := fixture.Pods(fixture.Pod(podName, fixture.ContainerWaiting("CrashLoopBackOff")))
	for _, difference := range compare.Compare(pods, 1, failedRow(1), base()) {
		if difference.Reader != compare.ReaderFreshStartOnUnservingRow {
			continue
		}
		const want = "the Failed row persisted 1 serving pods one pass ago; this pass the pods read outOfRotation=true"
		if difference.Detail != want {
			t.Fatalf("detail = %q, want %q", difference.Detail, want)
		}
		return
	}
	t.Fatal("missing comparison for a Failed row that last reported one serving pod")
}
