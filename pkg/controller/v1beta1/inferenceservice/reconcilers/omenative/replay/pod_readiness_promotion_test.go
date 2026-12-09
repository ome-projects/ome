package replay

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/dump"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestSurgeKeepsItsSourceWhileTheEndpointWaits(t *testing.T) {
	const named = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	const delayed = "member.readyOnTarget: {component: decoder, index: 0, ordinal: 1, listedAfter: 10s}"
	walk := strings.Replace(pairingProbeWalk, named, delayed, 1)
	walk = strings.Replace(walk, "spec.pairingProtocol: {protocol: pair-v3}", "member.oldPodsGone: {component: decoder, index: 0}", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "waits for a listed replacement") {
		t.Fatalf("the source was the only listed decoder when it left: %v", err)
	}
}

func TestSurgeKeepsTheOnlyPartnerAfterPodReady(t *testing.T) {
	walk := strings.Replace(pairingProbeWalk, "spec.pairingProtocol: {protocol: pair-v3}", "member.oldPodsGone: {component: decoder, index: 0}", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "replica did not") {
		t.Fatalf("the decoder on version 1 was the only partner for the serving prefill: %v", err)
	}
}

type promotionFixture struct {
	t           *testing.T
	driver      *driver
	member      *member
	row         *rowState
	replacement podState
}

// Instance 1 has a serving source and a replacement whose Ready report is already listed.
func newPromotionFixture(t *testing.T) *promotionFixture {
	t.Helper()
	d := driverAfterWalk(t, readySurgeReplacement)
	m := d.members[v1beta1.EngineComponent]
	pod := *m.podOn(1, m.target)
	pod.probe = &podProbe{ready: corev1.PodCondition{
		Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(d.clock.Now()),
	}}
	return &promotionFixture{t: t, driver: d, member: m, row: m.row(1), replacement: pod}
}

// Every instance is ready on the target so another instance can still qualify when the selected row changes.
func (f *promotionFixture) publishReadyRows() (*v1beta1.InferenceReplica, *v1beta1.OMENativeInstanceStatus) {
	f.t.Helper()
	replica := lastPublishedReplica(f.t, f.driver, f.member)
	rows := recreateRows(f.t, replica)
	for i := range rows {
		rows[i].Phase = v1beta1.OMENativeInstanceReady
		rows[i].Operation = nil
		rows[i].RunningRevision = f.member.revisions[f.row.target].Name
	}
	require.Equal(f.t, f.row.index, rows[1].Index)
	return replica, &rows[1]
}

// A promotion check approves the event or gives its first refusal before the event changes rows or pods.
func (f *promotionFixture) requirePromotionResult(want string, promote func() error) {
	t := f.t
	t.Helper()
	// The pod and row hold pointers to reports that the caller can read again.
	rows := dump.ForHash(f.member.rows)
	pods := dump.ForHash(f.member.pods)
	replacement := dump.ForHash(f.replacement)
	err := promote()
	if want == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, want)
	}
	if read, ok := f.driver.cluster.cli.(*observerReadClient); ok && read.remaining == 0 {
		require.ErrorIs(t, err, read.cause)
	}
	require.Equal(t, rows, dump.ForHash(f.member.rows))
	require.Equal(t, pods, dump.ForHash(f.member.pods))
	require.Equal(t, replacement, dump.ForHash(f.replacement))
}

// The replay must get PodReady before checking whether the old pod can leave.
func TestProbePromotionRequiresAReadyReplacement(t *testing.T) {
	const ready = "replay: the replacement of Instance 1 still needs PodReady"
	const listed = "replay: Instance 1 waits for a listed replacement before its source leaves"
	const read = "replay: read replica svc-a-engine: read refused"
	for _, test := range []struct {
		name   string
		change func(*promotionFixture)
		want   string
	}{
		{"containers are unready", func(f *promotionFixture) { f.replacement.ready = false }, ready},
		{"probe passed before PodReady", func(f *promotionFixture) { f.replacement.probe.ready.Status = corev1.ConditionFalse }, ready},
		{"terminating before rebuild", func(f *promotionFixture) {
			f.replacement.terminating = true
			f.row.recreate = &v1beta1.InstanceOperation{}
		}, ready},
		{"rebuild before running version", func(f *promotionFixture) {
			f.row.recreate = &v1beta1.InstanceOperation{}
			f.row.running = f.replacement.version
			f.member.keepStatus = true
		}, "replay: Instance 1 waits for the replica to promote its rebuilt pod"},
		{"replica approves the rebuild before endpoint listing", func(f *promotionFixture) {
			f.row.recreate = &v1beta1.InstanceOperation{}
			f.replacement.listedAfter = time.Second
			f.publishReadyRows()
		}, ""},
		{"rebuild reports its replica read error", func(f *promotionFixture) {
			f.row.recreate = &v1beta1.InstanceOperation{}
			refuseEventRead(f.driver, &v1beta1.InferenceReplica{}, 1)
		}, read},
		{"instance has no row", func(f *promotionFixture) { f.replacement.index = 4 }, ""},
		{"replacement is the running version", func(f *promotionFixture) {
			f.replacement.version = f.row.running
			f.replacement.serving = false
		}, ""},
		{"source belongs to another instance", func(f *promotionFixture) {
			f.member.podOn(1, f.row.running).index = 4
			f.replacement.serving = false
		}, ""},
		{"source already stopped serving", func(f *promotionFixture) {
			f.member.podOn(1, f.row.running).serving = false
			f.replacement.serving = false
		}, ""},
		{"source kubelet stopped before the replacement was listed", func(fixture *promotionFixture) {
			fixture.member.podOn(fixture.row.index, fixture.row.running).stopKubelet(fixture.driver.clock.Now())
			fixture.replacement.listedAfter = time.Nanosecond
		}, listed},
		{"one instant before listing", func(f *promotionFixture) {
			f.replacement.listedAfter = time.Nanosecond
			refuseEventRead(f.driver, &v1beta1.InferenceReplica{}, 1)
		}, listed},
		{"replica read fails", func(f *promotionFixture) { refuseEventRead(f.driver, &v1beta1.InferenceReplica{}, 1) }, read},
		{"replacement revision read fails", func(f *promotionFixture) {
			delete(f.member.revisions, f.replacement.version)
			refuseEventRead(f.driver, &v1beta1.InferenceReplica{}, 2)
		}, read},
		{"drain consultation fails", func(f *promotionFixture) { refuseEventRead(f.driver, &corev1.PodList{}, 1) }, "read refused"},
		{"replica holds the drain for its budget", func(f *promotionFixture) {
			replica, _ := f.publishReadyRows()
			replica.Status.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Reason: "ServingMinimum"}
		}, "replay: the replica did not drain engine Instance 1 (component hold Budget: ServingMinimum)"},
		{"replica records the drain but the source still serves", func(f *promotionFixture) {
			_, observed := f.publishReadyRows()
			observed.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate,
				TargetRevision: observed.RunningRevision, Step: types.UpdateStepSurgeDrain}
		}, "replay: the replica did not take source pod ns-a/svc-a-engine-1-default-0 out of service"},
		{"replica refuses to drain", func(f *promotionFixture) {
			f.replacement.version = &memberVersion{image: "example.com/runner:v3"}
		}, "replay: the replica did not start draining engine Instance 1"},
		{"at listing time the replica drains for the replacement revision", func(f *promotionFixture) { f.row.target = f.row.running }, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPromotionFixture(t)
			test.change(f)
			f.requirePromotionResult(test.want, func() error { return f.driver.checkProbePromotion(t.Context(), f.member, f.replacement) })
		})
	}
}

// The replica must report the rebuilt instance Ready on its target with no open operation.
func TestRebuildPromotionRequiresTheReportedRevision(t *testing.T) {
	const wait = "replay: Instance 1 waits for the replica to promote its rebuilt pod"
	const read = "replay: read replica svc-a-engine: read refused"
	type report struct {
		*promotionFixture
		replica  *v1beta1.InferenceReplica
		observed *v1beta1.OMENativeInstanceStatus
	}
	for _, test := range []struct {
		name   string
		change func(report)
		want   string
	}{
		{"replica read before keeping status", func(r report) {
			r.member.keepStatus = true
			refuseEventRead(r.driver, &v1beta1.InferenceReplica{}, 1)
		}, read},
		{"target lookup before keeping status", func(r report) {
			r.member.keepStatus = true
			delete(r.member.revisions, r.row.target)
			refuseEventRead(r.driver, &v1beta1.InferenceReplica{}, 2)
		}, read},
		{"keeping status skips consultation", func(r report) {
			r.member.keepStatus = true
			refuseEventRead(r.driver, &corev1.PodList{}, 1)
		}, wait},
		{"replica consultation fails", func(r report) { refuseEventRead(r.driver, &corev1.PodList{}, 1) }, "read refused"},
		{"no rows published", func(r report) { r.replica.Status = v1beta1.InferenceReplicaStatus{} }, wait},
		{"only another instance is ready", func(r report) { r.observed.Index = 4 }, wait},
		{"instance is still updating", func(r report) { r.observed.Phase = v1beta1.OMENativeInstanceUpdating }, wait},
		{"instance has an open operation", func(r report) {
			r.observed.Operation = &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate}
		}, wait},
		{"instance runs another revision", func(r report) { r.observed.RunningRevision = r.member.revisions[r.row.running].Name }, wait},
		{"instance is ready after another row", func(r report) { r.member.target = r.member.current }, ""},
		{"absent target matches an empty running revision", func(r report) {
			r.row.target = nil
			r.observed.RunningRevision = ""
		}, ""},
		{"keeping status still records a new target", func(r report) {
			r.member.keepStatus = true
			r.row.target = &memberVersion{image: "example.com/runner:v3"}
		}, wait},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newPromotionFixture(t)
			replica, observed := f.publishReadyRows()
			test.change(report{f, replica, observed})
			f.requirePromotionResult(test.want, func() error { return f.driver.checkRebuildPromotion(t.Context(), f.member, f.row) })
			if f.row.target != nil && test.want != read {
				revision := f.member.revisions[f.row.target]
				require.NotNil(t, revision)
				require.NoError(t, f.driver.cluster.cli.Get(t.Context(), client.ObjectKeyFromObject(revision), &appsv1.ControllerRevision{}))
			}
		})
	}
}

func TestPromotionReadsReplicaBeforeRecreatingTheRevision(t *testing.T) {
	for _, operation := range []string{"surge", "rebuild"} {
		t.Run(operation, func(t *testing.T) {
			fixture := newPromotionFixture(t)
			if operation == "rebuild" {
				fixture.row.recreate = &v1beta1.InstanceOperation{}
			}
			*fixture.member.podOn(fixture.row.index, fixture.replacement.version) = fixture.replacement
			revision := fixture.member.revisions[fixture.replacement.version]
			store := fixture.driver.cluster.cli
			require.NoError(t, store.Delete(t.Context(), revision))
			refuseEventRead(fixture.driver, &v1beta1.InferenceReplica{}, 2)

			event := TimelineEvent{ID: "member.oldPodsGone", Args: EventArgs{Component: "engine", Index: &fixture.row.index}}
			_, err := applyOldPodsGone(t.Context(), fixture.driver, event)
			require.EqualError(t, err, "replay: read replica svc-a-engine: read refused")
			err = store.Get(t.Context(), client.ObjectKeyFromObject(revision), &appsv1.ControllerRevision{})
			require.True(t, apierrors.IsNotFound(err), "revision %s after the refused read: %v", revision.Name, err)
		})
	}
}
