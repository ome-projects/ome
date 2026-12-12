package replay

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestHealthyProbeCannotSpendARetry(t *testing.T) {
	const ready = "pod.ready: {component: decoder, index: 0, ordinal: 1}"
	for _, reason := range []string{"", ", reason: CreateContainerError"} {
		t.Run("failure"+reason, func(t *testing.T) {
			failed := "member.surgeFailed: {component: decoder, index: 0" + reason + "}"
			_, err := runWalk(t, strings.Replace(pairingProbeWalk, ready, failed, 1), nil)
			if err == nil || !strings.Contains(err.Error(), "replica to report a failure") {
				t.Fatalf("the decoder is running and its attempt has time left, got %v", err)
			}
		})
	}
}

var (
	failedReplacementReadyAt     = time.Unix(0, 0).UTC().Add(time.Minute)
	failedReplacementNow         = failedReplacementReadyAt.Add(2 * time.Minute)
	failedReplacementBefore      = failedReplacementReadyAt.Add(-2 * time.Minute)
	failedReplacementReplicaCall = "get *v1beta1.InferenceReplica ns-a/svc-a-decoder"
	failedReplacementTargetCall  = "get *v1.ControllerRevision ns-a/svc-a-decoder-target"
	failedReplacementOtherCall   = "get *v1.ControllerRevision ns-a/svc-a-decoder-other"
	failedReplacementListCalls   = []string{
		"list *v1.PodList",
		"list *v1.ServiceList",
		"list *v1.NodeList",
		"list *v1.EndpointSliceList",
		"list *v1.ControllerRevisionList",
		"list *v1beta1.InferenceReplicaList",
		"list *v1beta1.InferenceServiceList",
		"list *v1beta1.ServingRuntimeList",
		"list *v1beta1.ClusterServingRuntimeList",
		"list *v1beta1.RolloutPolicyList",
	}
	failedReplacementConsultCalls      = slices.Concat([]string{failedReplacementReplicaCall, failedReplacementTargetCall}, failedReplacementListCalls)
	failedReplacementOtherConsultCalls = slices.Concat([]string{failedReplacementReplicaCall, failedReplacementOtherCall}, failedReplacementListCalls)
	failedReplacementEngineCalls       = slices.Concat([]string{
		"get *v1beta1.InferenceReplica ns-a/svc-a-engine", "get *v1.ControllerRevision ns-a/svc-a-engine-target",
	}, failedReplacementListCalls)
	failedReplacementNoRevisionCalls      = slices.Concat([]string{failedReplacementReplicaCall}, failedReplacementListCalls)
	failedReplacementTargetRevision       = "svc-a-decoder-target"
	failedReplacementOtherRevision        = "svc-a-decoder-other"
	failedReplacementPodName              = "svc-a-decoder-2-default-1"
	failedReplacementReadyError           = "replay: member.surgeFailed: the replacement of Instance 2 of decoder is Ready; a surge that served is not a failed one"
	failedReplacementOldPodError          = "replay: member.surgeFailed: Instance 2 of decoder has no serving pod on its running revision; the publication writes Ready over a failed replacement only while the old pod serves"
	failedReplacementWaitError            = "replay: Instance 2 waits for the replica to report a failure on its replacement"
	failedReplacementReplicaReadError     = "replay: read replica svc-a-decoder: read refused"
	failedReplacementNoTargetPodError     = "replay: decoder Instance 2 has no replacement pod"
	failedReplacementMissingGraceError    = "replay: decoder needs a positive pod failure grace"
	failedReplacementMatchingObservedRows = func() []v1beta1.OMENativeInstanceStatus {
		return []v1beta1.OMENativeInstanceStatus{failedReplacementObservedRow(2, failedReplacementTargetRevision,
			failedReplacementFailure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName))}
	}
)

type failedReplacementClient struct {
	client.Client
	calls     []string
	failCall  int
	readError error
}

func (c *failedReplacementClient) record(call string) error {
	c.calls = append(c.calls, call)
	if c.failCall == len(c.calls) {
		c.readError = errors.New("read refused")
		return c.readError
	}
	return nil
}

func (c *failedReplacementClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if err := c.record(fmt.Sprintf("get %T %s/%s", object, key.Namespace, key.Name)); err != nil {
		return err
	}
	return c.Client.Get(ctx, key, object, options...)
}

func (c *failedReplacementClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if err := c.record(fmt.Sprintf("list %T", list)); err != nil {
		return err
	}
	return c.Client.List(ctx, list, options...)
}

func (c *failedReplacementClient) Create(ctx context.Context, object client.Object, options ...client.CreateOption) error {
	if err := c.record(fmt.Sprintf("create %T %s/%s", object, object.GetNamespace(), object.GetName())); err != nil {
		return err
	}
	return c.Client.Create(ctx, object, options...)
}

func (c *failedReplacementClient) Update(ctx context.Context, object client.Object, options ...client.UpdateOption) error {
	if err := c.record(fmt.Sprintf("update %T %s/%s", object, object.GetNamespace(), object.GetName())); err != nil {
		return err
	}
	return c.Client.Update(ctx, object, options...)
}

func (c *failedReplacementClient) Patch(ctx context.Context, object client.Object, patch client.Patch, options ...client.PatchOption) error {
	if err := c.record(fmt.Sprintf("patch %T %s/%s", object, object.GetNamespace(), object.GetName())); err != nil {
		return err
	}
	return c.Client.Patch(ctx, object, patch, options...)
}

func (c *failedReplacementClient) Delete(ctx context.Context, object client.Object, options ...client.DeleteOption) error {
	if err := c.record(fmt.Sprintf("delete %T %s/%s", object, object.GetNamespace(), object.GetName())); err != nil {
		return err
	}
	return c.Client.Delete(ctx, object, options...)
}

type failedReplacementFixture struct {
	driver      *driver
	member      *member
	row         *rowState
	replacement *podState
	client      *failedReplacementClient
	running     *memberVersion
	target      *memberVersion
	other       *memberVersion
}

func (f *failedReplacementFixture) pod(index, ordinal int32, version *memberVersion, ready, serving bool) podState {
	return podState{index: index, ordinal: ordinal, version: version, ready: ready, serving: serving, readyAt: failedReplacementReadyAt}
}

func failedReplacementProbe(status corev1.ConditionStatus) *podProbe {
	return &podProbe{ready: corev1.PodCondition{Type: corev1.PodReady, Status: status,
		LastTransitionTime: metav1.NewTime(failedReplacementReadyAt)}}
}

func failedReplacementFailure(at time.Time, reason, podName string) *v1beta1.InstanceTermination {
	return &v1beta1.InstanceTermination{PodName: podName, Reason: reason, Time: metav1.NewTime(at)}
}

func failedReplacementObservedRow(index int32, target string, failure *v1beta1.InstanceTermination) v1beta1.OMENativeInstanceStatus {
	return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceFailed,
		TargetRevision: target, LastFailure: failure}
}

// The replica is deleting without the replica controller's teardown finalizer.
// Its copied pass therefore writes no rows, so the check reads the rows set here.
func newFailedReplacementFixture(t *testing.T, component v1beta1.ComponentType, observed []v1beta1.OMENativeInstanceStatus, failCall int,
	setup func(*failedReplacementFixture)) *failedReplacementFixture {
	t.Helper()
	ctx := t.Context()
	clock := clocktesting.NewFakeClock(failedReplacementNow)
	cluster, err := newCluster(clock)
	if err != nil {
		t.Fatal(err)
	}
	if component == "" {
		component = v1beta1.DecoderComponent
	}
	replicaName := "svc-a-" + string(component)
	running := &memberVersion{image: "example.com/runner:v1"}
	target := &memberVersion{image: "example.com/runner:v2"}
	other := &memberVersion{image: "example.com/runner:v3"}
	revisions := map[*memberVersion]*appsv1.ControllerRevision{
		running: {ObjectMeta: metav1.ObjectMeta{Name: replicaName + "-running", Namespace: "ns-a"}},
		target:  {ObjectMeta: metav1.ObjectMeta{Name: replicaName + "-target", Namespace: "ns-a"}},
		other:   {ObjectMeta: metav1.ObjectMeta{Name: replicaName + "-other", Namespace: "ns-a"}},
	}
	for _, revision := range revisions {
		if err := cluster.cli.Create(ctx, revision); err != nil {
			t.Fatal(err)
		}
	}
	replicas := int32(3)
	replica := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: replicaName, Namespace: "ns-a", Finalizers: []string{"example.com/hold"}},
		Spec: v1beta1.InferenceReplicaSpec{Component: component, Replicas: &replicas,
			ParentRef: &v1beta1.ParentReference{Name: "svc-a"}},
	}
	if err := cluster.cli.Create(ctx, replica); err != nil {
		t.Fatal(err)
	}
	replica.Status.Replicas = max(int32(3), int32(len(observed)))
	replica.Status.InstanceStatuses = observed
	if err := cluster.cli.Status().Update(ctx, replica); err != nil {
		t.Fatal(err)
	}
	if err := cluster.cli.Delete(ctx, replica); err != nil {
		t.Fatal(err)
	}
	recording := &failedReplacementClient{Client: cluster.cli, failCall: failCall}
	cluster.cli = recording
	memberState := &member{component: component, target: target, revisions: revisions}
	row := &rowState{index: 2, phase: v1beta1.OMENativeInstanceUpdating, running: running, target: target,
		failurePod: "before", failureTime: metav1.NewTime(failedReplacementBefore)}
	replacement := &podState{index: 2, ordinal: 1, version: target, readyAt: failedReplacementReadyAt}
	memberState.rows = []rowState{*row}
	memberState.pods = []podState{
		{index: 2, ordinal: 0, version: running, ready: true, serving: true, readyAt: failedReplacementBefore},
		*replacement,
	}
	driverState := &driver{opts: DefaultOptions(), clock: clock, cluster: cluster,
		members: map[v1beta1.ComponentType]*member{component: memberState}}
	fixture := &failedReplacementFixture{driver: driverState, member: memberState, row: row, replacement: replacement,
		client: recording, running: running, target: target, other: other}
	if setup != nil {
		setup(fixture)
	}
	return fixture
}

func checkFailedReplacementError(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" {
		if err != nil {
			t.Fatalf("error = %v, want nil", err)
		}
		return
	}
	if err == nil || err.Error() != want {
		t.Fatalf("error = %v, want %q", err, want)
	}
}

func (c *failedReplacementClient) checkReadError(t *testing.T, err error) {
	t.Helper()
	if c.readError == nil || !errors.Is(err, c.readError) {
		t.Fatalf("error = %v, want the original client error %v", err, c.readError)
	}
}

func checkFailedReplacementCalls(t *testing.T, got, want []string) {
	t.Helper()
	if !slices.Equal(got, want) {
		t.Fatalf("API calls = %q, want %q", got, want)
	}
}

type checkFailedReplacementCase struct {
	name           string
	variant        string
	reason         string
	observed       []v1beta1.OMENativeInstanceStatus
	setup          func(*failedReplacementFixture)
	wantError      string
	wantCalls      []string
	wantFailurePod string
	wantFailureNow bool
	wantCause      bool
}

func failedReplacementRetrySetup(f *failedReplacementFixture) {
	f.member.retryPolicy = &types.RetryPolicy{}
}

func failedReplacementProbedSetup(f *failedReplacementFixture) {
	f.replacement.ready = true
	f.replacement.probe = failedReplacementProbe(corev1.ConditionFalse)
}

func checkFailedReplacementPodCases() []checkFailedReplacementCase {
	return []checkFailedReplacementCase{
		{name: "a Ready replacement without a probe is refused before the old pod and retry checks",
			setup: func(f *failedReplacementFixture) {
				f.replacement.ready = true
				f.member.pods = nil
				failedReplacementRetrySetup(f)
			}, wantError: failedReplacementReadyError},
		{name: "a Ready replacement with a true probe condition is refused",
			setup: func(f *failedReplacementFixture) {
				f.replacement.ready = true
				f.replacement.probe = failedReplacementProbe(corev1.ConditionTrue)
				f.member.keepStatus = true
			}, wantError: failedReplacementReadyError},
		{name: "the Ready error names the event variant component and Instance", variant: "example",
			setup: func(f *failedReplacementFixture) {
				f.replacement.ready = true
				f.member.component = v1beta1.EngineComponent
				f.row.index = 4
			}, wantError: "replay: member.surgeFailed[example]: the replacement of Instance 4 of engine is Ready; a surge that served is not a failed one"},
		{name: "a missing old pod is refused",
			setup:     func(f *failedReplacementFixture) { f.member.pods = []podState{*f.replacement} },
			wantError: failedReplacementOldPodError},
		{name: "a serving pod of another Instance is not the old pod",
			setup: func(f *failedReplacementFixture) {
				f.member.pods = []podState{f.pod(3, 0, f.running, true, true), *f.replacement}
			}, wantError: failedReplacementOldPodError},
		{name: "a serving pod on another revision is not the old pod",
			setup: func(f *failedReplacementFixture) {
				f.member.pods = []podState{f.pod(2, 0, f.other, true, true), *f.replacement}
			}, wantError: failedReplacementOldPodError},
		{name: "an old pod that is not ready is refused even when it serves",
			setup: func(f *failedReplacementFixture) {
				f.member.pods[0].ready = false
			}, wantError: failedReplacementOldPodError},
		{name: "an old pod with a false probe condition is not Ready",
			setup: func(f *failedReplacementFixture) {
				f.member.pods[0].probe = failedReplacementProbe(corev1.ConditionFalse)
			}, wantError: failedReplacementOldPodError},
		{name: "an old pod with an unknown probe condition is not Ready",
			setup: func(f *failedReplacementFixture) {
				f.member.pods[0].probe = failedReplacementProbe(corev1.ConditionUnknown)
			}, wantError: failedReplacementOldPodError},
		{name: "a Ready old pod that does not serve is refused",
			setup:     func(f *failedReplacementFixture) { f.member.pods[0].serving = false },
			wantError: failedReplacementOldPodError},
		{name: "the first old pod decides when it does not serve",
			setup: func(f *failedReplacementFixture) {
				f.member.pods = []podState{f.pod(2, 0, f.running, true, false),
					f.pod(2, 2, f.running, true, true), *f.replacement}
			}, wantError: failedReplacementOldPodError},
		{name: "the first old pod decides when it serves",
			setup: func(f *failedReplacementFixture) {
				f.member.pods = []podState{f.pod(2, 0, f.running, true, true),
					f.pod(2, 2, f.running, true, false), *f.replacement}
			}},
		{name: "a serving pod with no version matches a row with no running version",
			setup: func(f *failedReplacementFixture) {
				f.row.running = nil
				f.member.pods[0].version = nil
			}},
		{name: "the old pod check runs before the probe and retry checks", reason: "CreateContainerError",
			setup: func(f *failedReplacementFixture) {
				failedReplacementProbedSetup(f)
				f.member.keepStatus = true
				f.member.pods = nil
				failedReplacementRetrySetup(f)
			}, wantError: failedReplacementOldPodError},
	}
}

func checkFailedReplacementProbeAndRetryCases() []checkFailedReplacementCase {
	return []checkFailedReplacementCase{
		{name: "an unready replacement without a probe needs no replica failure report",
			setup: func(f *failedReplacementFixture) { f.member.keepStatus = true }},
		{name: "a replacement with a probe that is not ready needs no replica failure report",
			setup: func(f *failedReplacementFixture) {
				f.replacement.probe = failedReplacementProbe(corev1.ConditionTrue)
				f.member.keepStatus = true
			}},
		{name: "a probed replacement waits before a retry failure is recorded", reason: "CreateContainerError",
			setup: func(f *failedReplacementFixture) {
				failedReplacementProbedSetup(f)
				f.member.keepStatus = true
				failedReplacementRetrySetup(f)
			}, wantError: failedReplacementWaitError},
		{name: "a replacement with an unknown probe condition waits for a replica failure report",
			setup: func(f *failedReplacementFixture) {
				f.replacement.ready = true
				f.replacement.probe = failedReplacementProbe(corev1.ConditionUnknown)
				f.member.keepStatus = true
			}, wantError: failedReplacementWaitError},
		{name: "a matching replica failure report passes without a retry policy", reason: "CreateContainerError",
			observed: failedReplacementMatchingObservedRows(), setup: failedReplacementProbedSetup,
			wantCalls: failedReplacementConsultCalls},
		{name: "a matching replica failure report passes before a retry failure is recorded", reason: "Error",
			observed: []v1beta1.OMENativeInstanceStatus{failedReplacementObservedRow(2, failedReplacementTargetRevision,
				failedReplacementFailure(failedReplacementReadyAt, "Error", failedReplacementPodName))},
			setup:     func(f *failedReplacementFixture) { failedReplacementProbedSetup(f); failedReplacementRetrySetup(f) },
			wantCalls: failedReplacementConsultCalls, wantFailurePod: failedReplacementPodName, wantFailureNow: true},
		{name: "a failure between the PodReady condition and the container probe waits", reason: "Error",
			observed: []v1beta1.OMENativeInstanceStatus{failedReplacementObservedRow(2, failedReplacementTargetRevision,
				failedReplacementFailure(failedReplacementReadyAt.Add(time.Minute), "Error", failedReplacementPodName))},
			setup: func(f *failedReplacementFixture) {
				failedReplacementProbedSetup(f)
				f.replacement.readyAt = failedReplacementNow
				failedReplacementRetrySetup(f)
			}, wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a replica report for another reason waits and records no retry failure", reason: "Error",
			observed:  failedReplacementMatchingObservedRows(),
			setup:     func(f *failedReplacementFixture) { failedReplacementProbedSetup(f); failedReplacementRetrySetup(f) },
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a matching replica report runs before the retry check refuses a terminal reason",
			reason: "CreateContainerError", observed: failedReplacementMatchingObservedRows(),
			setup:     func(f *failedReplacementFixture) { failedReplacementProbedSetup(f); failedReplacementRetrySetup(f) },
			wantError: failedReplacementMissingGraceError, wantCalls: failedReplacementConsultCalls},
		{name: "a retry policy records the target pod and the current time",
			setup: failedReplacementRetrySetup, wantFailurePod: failedReplacementPodName, wantFailureNow: true},
		{name: "a retry policy uses the pod on the row target",
			setup: func(f *failedReplacementFixture) {
				failedReplacementRetrySetup(f)
				f.member.target = f.other
				f.replacement.index = 9
				f.replacement.ordinal = 8
				f.member.pods[1] = f.pod(2, 7, f.target, false, false)
			}, wantFailurePod: "svc-a-decoder-2-default-7", wantFailureNow: true},
		{name: "a retry policy refuses when the member has no target pod",
			setup: func(f *failedReplacementFixture) {
				failedReplacementRetrySetup(f)
				f.member.pods = f.member.pods[:1]
			}, wantError: failedReplacementNoTargetPodError},
		{name: "a retry policy refuses a terminal reason without a positive grace", reason: "CreateContainerError",
			setup: failedReplacementRetrySetup, wantError: failedReplacementMissingGraceError},
		{name: "a probed replacement returns the read error to the event",
			setup: func(f *failedReplacementFixture) {
				failedReplacementProbedSetup(f)
				f.client.failCall = 1
			}, wantError: failedReplacementReplicaReadError, wantCause: true,
			wantCalls: []string{failedReplacementReplicaCall}},
		{name: "no retry policy records nothing for a terminal reason", reason: "CreateContainerError"},
		{name: "no retry policy records nothing for an empty reason"},
	}
}

func TestCheckFailedReplacementRules(t *testing.T) {
	cases := slices.Concat(checkFailedReplacementPodCases(), checkFailedReplacementProbeAndRetryCases())
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newFailedReplacementFixture(t, v1beta1.DecoderComponent, testCase.observed, 0, testCase.setup)
			event := TimelineEvent{ID: "member.surgeFailed", Variant: testCase.variant,
				Args: EventArgs{Reason: testCase.reason}}
			err := fixture.driver.checkFailedReplacement(t.Context(), fixture.member, fixture.row,
				fixture.replacement, event)
			checkFailedReplacementError(t, err, testCase.wantError)
			checkFailedReplacementCalls(t, fixture.client.calls, testCase.wantCalls)
			if testCase.wantCause {
				fixture.client.checkReadError(t, err)
			}
			wantPod := testCase.wantFailurePod
			if wantPod == "" {
				wantPod = "before"
			}
			wantTime := failedReplacementBefore
			if testCase.wantFailureNow {
				wantTime = failedReplacementNow
			}
			if fixture.row.failurePod != wantPod || !fixture.row.failureTime.Time.Equal(wantTime) {
				t.Fatalf("recorded failure = %q at %v, want %q at %v", fixture.row.failurePod,
					fixture.row.failureTime.Time, wantPod, wantTime)
			}
		})
	}
}

type checkProbedSurgeFailureCase struct {
	component v1beta1.ComponentType
	name      string
	reason    string
	observed  []v1beta1.OMENativeInstanceStatus
	failCall  int
	wantCause bool
	setup     func(*failedReplacementFixture)
	wantError string
	wantCalls []string
}

func failedReplacementRows(index int32, target string, failure *v1beta1.InstanceTermination) []v1beta1.OMENativeInstanceStatus {
	return []v1beta1.OMENativeInstanceStatus{failedReplacementObservedRow(index, target, failure)}
}

func checkProbedSurgeFailureReadAndRowCases() []checkProbedSurgeFailureCase {
	matching, row, failure := failedReplacementMatchingObservedRows, failedReplacementRows, failedReplacementFailure
	return []checkProbedSurgeFailureCase{
		{name: "kept status waits without reading the replica", reason: "CreateContainerError",
			observed: matching(), failCall: 1,
			setup:     func(f *failedReplacementFixture) { f.member.keepStatus = true },
			wantError: failedReplacementWaitError},
		{name: "a replica read error is returned before the revision and copied pass",
			reason: "CreateContainerError", observed: matching(), failCall: 1, wantCause: true,
			wantError: failedReplacementReplicaReadError,
			wantCalls: []string{failedReplacementReplicaCall}},
		{name: "a revision read error is returned before the copied pass",
			reason: "CreateContainerError", observed: matching(), failCall: 2, wantCause: true,
			setup: func(f *failedReplacementFixture) {
				f.member.revisions = map[*memberVersion]*appsv1.ControllerRevision{}
			}, wantError: failedReplacementReplicaReadError,
			wantCalls: []string{failedReplacementReplicaCall, failedReplacementReplicaCall}},
		{name: "a copied pass list error is returned after the replica and revision reads",
			reason: "CreateContainerError", observed: matching(), failCall: 3, wantCause: true,
			wantError: "read refused",
			wantCalls: []string{failedReplacementReplicaCall, failedReplacementTargetCall, "list *v1.PodList"}},
		{name: "no observed rows waits", reason: "CreateContainerError",
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a matching failure at the ready time passes", reason: "CreateContainerError",
			observed: matching(), wantCalls: failedReplacementConsultCalls},
		{name: "a matching failure after the ready time passes", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt.Add(time.Second), "CreateContainerError", failedReplacementPodName)),
			wantCalls: failedReplacementConsultCalls},
		// Replica status stores whole seconds. The container probe clock retains nanoseconds.
		{name: "a matching failure one nanosecond after the ready time passes", reason: "CreateContainerError",
			observed: matching(),
			setup: func(f *failedReplacementFixture) {
				f.replacement.readyAt = failedReplacementReadyAt.Add(-time.Nanosecond)
			},
			wantCalls: failedReplacementConsultCalls},
		{name: "a failure before the ready time waits", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt.Add(-time.Second), "CreateContainerError", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a failure one nanosecond before the ready time waits", reason: "CreateContainerError",
			observed: matching(),
			setup: func(f *failedReplacementFixture) {
				f.replacement.readyAt = failedReplacementReadyAt.Add(time.Nanosecond)
			},
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a zero failure time matches a zero ready time", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(time.Time{}, "CreateContainerError", failedReplacementPodName)),
			setup:     func(f *failedReplacementFixture) { f.replacement.readyAt = time.Time{} },
			wantCalls: failedReplacementConsultCalls},
		{name: "a failure for another Instance waits", reason: "CreateContainerError",
			observed: row(3, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a failure on a row with an operation waits", reason: "CreateContainerError",
			observed: func() []v1beta1.OMENativeInstanceStatus {
				rows := matching()
				rows[0].Operation = &v1beta1.InstanceOperation{}
				return rows
			}(), wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a failure toward another revision waits", reason: "CreateContainerError",
			observed: row(2, failedReplacementOtherRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a failure toward no revision waits when the replacement has a revision",
			reason:    "CreateContainerError",
			observed:  row(2, "", failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a matching row without a failure waits", reason: "CreateContainerError",
			observed:  row(2, failedReplacementTargetRevision, nil),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
	}
}

func checkProbedSurgeFailureReasonAndPodCases() []checkProbedSurgeFailureCase {
	matching, row, failure := failedReplacementMatchingObservedRows, failedReplacementRows, failedReplacementFailure
	return []checkProbedSurgeFailureCase{
		{name: "an empty requested reason accepts any failure reason",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "Error", failedReplacementPodName)),
			wantCalls: failedReplacementConsultCalls},
		{name: "an empty requested reason accepts an empty failure reason and pod name",
			observed:  row(2, failedReplacementTargetRevision, failure(failedReplacementReadyAt, "", "")),
			wantCalls: failedReplacementConsultCalls},
		{name: "a requested reason refuses an empty failure reason", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a requested reason refuses another failure reason", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "Error", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "an empty failure pod name passes", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", "")),
			wantCalls: failedReplacementConsultCalls},
		{name: "a failure for another pod ordinal waits", reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", "svc-a-decoder-2-default-2")),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "the failure pod name comes from the replacement index role and ordinal",
			reason: "CreateContainerError",
			observed: row(2, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", "svc-a-decoder-5-worker-3")),
			setup: func(f *failedReplacementFixture) {
				f.replacement.index = 5
				f.replacement.role = "worker"
				f.replacement.ordinal = 3
			}, wantCalls: failedReplacementConsultCalls},
		{name: "a failure pod name from the row does not replace the replacement pod name",
			reason: "CreateContainerError", observed: matching(),
			setup: func(f *failedReplacementFixture) {
				f.replacement.index = 5
				f.replacement.role = "worker"
				f.replacement.ordinal = 3
			}, wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "a later matching row passes after another Instance row", reason: "CreateContainerError",
			observed: slices.Concat(row(3, failedReplacementTargetRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)), matching()),
			wantCalls: failedReplacementConsultCalls},
		{name: "a later matching row passes after a matching row without a failure",
			reason:    "CreateContainerError",
			observed:  slices.Concat(row(2, failedReplacementTargetRevision, nil), matching()),
			wantCalls: failedReplacementConsultCalls},
		{name: "a later matching row passes after a row with an operation", reason: "CreateContainerError",
			observed: func() []v1beta1.OMENativeInstanceStatus {
				rows := matching()
				rows[0].Operation = &v1beta1.InstanceOperation{}
				return slices.Concat(rows, matching())
			}(), wantCalls: failedReplacementConsultCalls},
		{name: "matching failures on wrong rows do not pass together", reason: "CreateContainerError",
			observed: slices.Concat(
				row(3, failedReplacementTargetRevision,
					failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
				row(2, failedReplacementOtherRevision,
					failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName))),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
	}
}

func checkProbedSurgeFailureIdentityCases() []checkProbedSurgeFailureCase {
	matching, row, failure := failedReplacementMatchingObservedRows, failedReplacementRows, failedReplacementFailure
	return []checkProbedSurgeFailureCase{
		{name: "the target revision comes from the replacement version", reason: "CreateContainerError",
			observed: matching(),
			setup: func(f *failedReplacementFixture) {
				f.row.target = f.other
				f.member.target = f.other
			}, wantCalls: failedReplacementConsultCalls},
		{name: "the row and member target revision does not replace the replacement revision",
			reason: "CreateContainerError",
			observed: row(2, failedReplacementOtherRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			setup: func(f *failedReplacementFixture) {
				f.row.target = f.other
				f.member.target = f.other
			}, wantError: failedReplacementWaitError, wantCalls: failedReplacementConsultCalls},
		{name: "another replacement version reads and matches its revision", reason: "CreateContainerError",
			observed: row(2, failedReplacementOtherRevision,
				failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			setup:     func(f *failedReplacementFixture) { f.replacement.version = f.other },
			wantCalls: failedReplacementOtherConsultCalls},
		{name: "a replacement without a version matches a row toward no revision",
			reason:    "CreateContainerError",
			observed:  row(2, "", failure(failedReplacementReadyAt, "CreateContainerError", failedReplacementPodName)),
			setup:     func(f *failedReplacementFixture) { f.replacement.version = nil },
			wantCalls: failedReplacementNoRevisionCalls},
		{name: "a replacement without a version refuses a row toward a revision",
			reason: "CreateContainerError", observed: matching(),
			setup:     func(f *failedReplacementFixture) { f.replacement.version = nil },
			wantError: failedReplacementWaitError, wantCalls: failedReplacementNoRevisionCalls},
		{name: "the wait error names the row Instance", reason: "CreateContainerError",
			observed:  matching(),
			setup:     func(f *failedReplacementFixture) { f.row.index = 7 },
			wantError: "replay: Instance 7 waits for the replica to report a failure on its replacement",
			wantCalls: failedReplacementConsultCalls},
		{name: "an engine failure names the engine replacement", component: v1beta1.EngineComponent, reason: "Error",
			observed:  row(2, "svc-a-engine-target", failure(failedReplacementReadyAt, "Error", "svc-a-engine-2-default-1")),
			wantCalls: failedReplacementEngineCalls},
		{name: "the decoder pod at the same index cannot supply an engine failure", component: v1beta1.EngineComponent, reason: "Error",
			observed:  row(2, "svc-a-engine-target", failure(failedReplacementReadyAt, "Error", failedReplacementPodName)),
			wantError: failedReplacementWaitError, wantCalls: failedReplacementEngineCalls},
		{name: "the observed phase does not decide the match", reason: "CreateContainerError",
			observed: func() []v1beta1.OMENativeInstanceStatus {
				rows := matching()
				rows[0].Phase = v1beta1.OMENativeInstanceReady
				return rows
			}(), wantCalls: failedReplacementConsultCalls},
		{name: "the replacement ready field and probe do not decide this check",
			reason: "CreateContainerError", observed: matching(),
			setup: func(f *failedReplacementFixture) {
				f.replacement.ready = true
				f.replacement.probe = failedReplacementProbe(corev1.ConditionTrue)
			}, wantCalls: failedReplacementConsultCalls},
	}
}

func TestCheckProbedSurgeFailureRules(t *testing.T) {
	cases := slices.Concat(checkProbedSurgeFailureReadAndRowCases(),
		checkProbedSurgeFailureReasonAndPodCases(), checkProbedSurgeFailureIdentityCases())
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			fixture := newFailedReplacementFixture(t, testCase.component, testCase.observed, testCase.failCall, testCase.setup)
			err := fixture.driver.checkProbedSurgeFailure(t.Context(), fixture.member, fixture.row,
				fixture.replacement, testCase.reason)
			checkFailedReplacementError(t, err, testCase.wantError)
			checkFailedReplacementCalls(t, fixture.client.calls, testCase.wantCalls)
			if testCase.wantCause {
				fixture.client.checkReadError(t, err)
			}
		})
	}
}
