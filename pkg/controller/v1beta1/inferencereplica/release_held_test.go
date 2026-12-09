package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/onsi/gomega"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Release-mailbox coverage for the ome.io/release-held-revision
// annotation: a Held block matched by full revision name or bare hash
// is removed and the annotation is consumed; non-Held or unknown
// revisions consume as an explanatory no-op; unmatched blocks are
// never touched.

// newReleaseFixture builds a fake-client Reconciler (with recorder)
// around the given IR and re-reads it so the ResourceVersion is
// stamped for the annotation-consume Update.
func newReleaseFixture(t *testing.T, ir *v1beta1.InferenceReplica) (*Reconciler, client.Client, *record.FakeRecorder, *v1beta1.InferenceReplica) {
	t.Helper()
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(ir).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()
	rec := record.NewFakeRecorder(16)
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Log:                  logf.Log.WithName("test"),
		Recorder:             rec,
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
	}
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	return r, c, rec, fresh
}

// releaseIR is baselineIR plus the release annotation and two blocks:
// a Held one for rev "llama-engine-aaaaaaaa" and a Backoff one for
// "llama-engine-bbbbbbbb" (the untouched bystander).
func releaseIR(annotationValue string) *v1beta1.InferenceReplica {
	ir := baselineIR("llama-engine", "default", 1)
	ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = annotationValue
	ir.Status.RetryBlocks = []v1beta1.RetryBlock{
		{TargetRevision: "llama-engine-aaaaaaaa", State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "ImagePullBackOff"},
		{TargetRevision: "llama-engine-bbbbbbbb", State: v1beta1.RetryBlockBackoff, AttemptsStarted: 1},
	}
	return ir
}

// assertAnnotationConsumed checks the annotation is gone from both the
// apiserver copy and the caller's in-memory IR.
func assertAnnotationConsumed(t *testing.T, g *gomega.WithT, c client.Client, ir *v1beta1.InferenceReplica) {
	t.Helper()
	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Annotations).NotTo(gomega.HaveKey(constants.ReleaseHeldRevisionAnnotationKey),
		"the annotation must be consumed on the apiserver copy")
	g.Expect(ir.Annotations).NotTo(gomega.HaveKey(constants.ReleaseHeldRevisionAnnotationKey),
		"the consumed annotation must be mirrored off the in-memory IR")
}

// TestConsumeReleaseHeld_FullNameReleasesHeldBlock pins the release
// path: a Held block named by full revision name is removed (status
// write + in-memory mirror), the bystander block survives untouched,
// the annotation is consumed, and a RetryBlockReleased event fires.
func TestConsumeReleaseHeld_FullNameReleasesHeldBlock(t *testing.T) {
	g := gomega.NewWithT(t)
	r, c, rec, ir := newReleaseFixture(t, releaseIR("llama-engine-aaaaaaaa"))

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(1))
	g.Expect(fresh.Status.RetryBlocks[0].TargetRevision).To(gomega.Equal("llama-engine-bbbbbbbb"),
		"only the matched Held block may be removed")
	g.Expect(fresh.Status.RetryBlocks[0].State).To(gomega.Equal(v1beta1.RetryBlockBackoff),
		"the bystander block must keep its state")
	g.Expect(ir.Status.RetryBlocks).To(gomega.Equal(fresh.Status.RetryBlocks),
		"the committed slice must be mirrored onto the in-memory IR")

	assertAnnotationConsumed(t, g, c, ir)

	events := drainEvents(rec)
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonRetryBlockReleased))).To(gomega.HaveLen(1))
	g.Expect(eventsContaining(events, "llama-engine-aaaaaaaa")).NotTo(gomega.BeEmpty(),
		"the event must name the released revision")
	g.Expect(eventsContaining(events, "operator request")).NotTo(gomega.BeEmpty(),
		"the event must say the release was operator-requested")
}

// The RetryHeld warning names the release annotation and the held revision.
// Setting exactly that annotation releases the hold, so an operator who fixed
// an outside cause can follow the warning without publishing a new revision.
func TestWarnRetryHeld_RevisionHeld_NamedAnnotationReleasesTheHold(t *testing.T) {
	g := gomega.NewWithT(t)
	held := releaseIR("")
	delete(held.Annotations, constants.ReleaseHeldRevisionAnnotationKey)
	r, c, rec, ir := newReleaseFixture(t, held)

	r.warnRetryHeldFunc(ir, ir)("llama-engine-aaaaaaaa", 3, "ImagePullBackOff")
	warnings := eventsContaining(drainEvents(rec), string(workloadtypes.EventReasonRetryHeld))
	g.Expect(warnings).To(gomega.HaveLen(1))
	g.Expect(warnings[0]).NotTo(gomega.ContainSubstring("updateRetry"), "raising the retry limits does not release a Held block")
	_, named, found := strings.Cut(warnings[0], constants.ReleaseHeldRevisionAnnotationKey+"=")
	g.Expect(found).To(gomega.BeTrue(), "the warning must name the release annotation: %s", warnings[0])
	value, _, _ := strings.Cut(named, " ")
	g.Expect(value).To(gomega.Equal("llama-engine-aaaaaaaa"))

	ir.Annotations[constants.ReleaseHeldRevisionAnnotationKey] = value
	g.Expect(c.Update(context.Background(), ir)).To(gomega.Succeed())
	_, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(1))
	g.Expect(fresh.Status.RetryBlocks[0].TargetRevision).To(gomega.Equal("llama-engine-bbbbbbbb"),
		"the named annotation must remove the Held block")
}

// TestConsumeReleaseHeld_BareHashMatches pins the bare-hash form: the
// annotation value "aaaaaaaa" resolves to the Held block whose revision
// name ends in that hash.
func TestConsumeReleaseHeld_BareHashMatches(t *testing.T) {
	g := gomega.NewWithT(t)
	r, c, rec, ir := newReleaseFixture(t, releaseIR("aaaaaaaa"))

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(1))
	g.Expect(fresh.Status.RetryBlocks[0].TargetRevision).To(gomega.Equal("llama-engine-bbbbbbbb"))

	assertAnnotationConsumed(t, g, c, ir)
	g.Expect(eventsContaining(drainEvents(rec), string(workloadtypes.EventReasonRetryBlockReleased))).To(gomega.HaveLen(1))
}

// TestConsumeReleaseHeld_NonHeldMatch_NoOpConsumed pins the non-Held
// branch: a Backoff block matched by the request is left exactly as it
// was, the annotation is still consumed, and the skip event explains
// why nothing changed.
func TestConsumeReleaseHeld_NonHeldMatch_NoOpConsumed(t *testing.T) {
	g := gomega.NewWithT(t)
	r, c, rec, ir := newReleaseFixture(t, releaseIR("llama-engine-bbbbbbbb"))

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(2),
		"a non-Held match must not remove anything")

	assertAnnotationConsumed(t, g, c, ir)

	events := drainEvents(rec)
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonRetryBlockReleaseSkipped))).To(gomega.HaveLen(1))
	g.Expect(eventsContaining(events, "not Held")).NotTo(gomega.BeEmpty())
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonRetryBlockReleased)+" ")).To(gomega.BeEmpty(),
		"no release event on the no-op branch")
}

// TestConsumeReleaseHeld_UnknownRevision_NoOpConsumed pins the
// no-match branch: an annotation naming a revision with no block
// consumes as a no-op with an explanatory event; all blocks survive.
func TestConsumeReleaseHeld_UnknownRevision_NoOpConsumed(t *testing.T) {
	g := gomega.NewWithT(t)
	r, c, rec, ir := newReleaseFixture(t, releaseIR("llama-engine-cccccccc"))

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(2))

	assertAnnotationConsumed(t, g, c, ir)

	events := drainEvents(rec)
	g.Expect(eventsContaining(events, string(workloadtypes.EventReasonRetryBlockReleaseSkipped))).To(gomega.HaveLen(1))
	g.Expect(eventsContaining(events, "no retryBlock exists")).NotTo(gomega.BeEmpty())
}

// TestConsumeReleaseHeld_NoAnnotation_NoOp pins the empty-mailbox fast
// path: no annotation means no writes and no events.
func TestConsumeReleaseHeld_NoAnnotation_NoOp(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := releaseIR("x")
	delete(ir.Annotations, constants.ReleaseHeldRevisionAnnotationKey)
	r, c, rec, fresh0 := newReleaseFixture(t, ir)
	rv := fresh0.ResourceVersion

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, fresh0, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.ResourceVersion).To(gomega.Equal(rv), "empty mailbox must perform zero writes")
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(2))
	g.Expect(drainEvents(rec)).To(gomega.BeEmpty())
}

// TestConsumeReleaseHeld_ParentIsEventTarget pins the event routing:
// with a resolvable parent, the release event lands on the ISVC (the
// user-facing stream), matching the rest of the IR event surface.
func TestConsumeReleaseHeld_ParentIsEventTarget(t *testing.T) {
	g := gomega.NewWithT(t)
	r, c, rec, ir := newReleaseFixture(t, releaseIR("llama-engine-aaaaaaaa"))
	parent := migrationParent(nil, false)

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, parent, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	assertAnnotationConsumed(t, g, c, ir)
	g.Expect(eventsContaining(drainEvents(rec), string(workloadtypes.EventReasonRetryBlockReleased))).To(gomega.HaveLen(1))
}

// TestConsumeReleaseHeld_LeavesInstanceRowsUntouched pins that the release
// mailbox rewrites the Component's RetryBlock and nothing else: a Failed
// row with no operation, an attempt parked after its disposition in either
// phase its set gives it, and a Create attempt kept by the gang verdict all
// keep their phase, operation and failure record. What the release changes
// for them is the gate the next pass consults.
//
// Cells: instance/Failed/spec.releaseHeldRevision/before, instance/Update/Parked/spec.releaseHeldRevision/before, instance/Failed/Parked/spec.releaseHeldRevision/before, instance/Failed/Create/spec.releaseHeldRevision/before
func TestConsumeReleaseHeld_LeavesInstanceRowsUntouched(t *testing.T) {
	g := gomega.NewWithT(t)
	seed := releaseIR("llama-engine-aaaaaaaa")
	now := metav1.Now()
	seed.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceFailed, TargetRevision: "llama-engine-aaaaaaaa", Incarnation: 1,
			LastFailure: &v1beta1.InstanceTermination{PodName: "llama-engine-0-default-0", Reason: "ImagePullBackOff", Time: now}},
		parkedAttemptRow(1, v1beta1.OMENativeInstanceUpdating),
		parkedAttemptRow(2, v1beta1.OMENativeInstanceFailed),
		{Index: 3, Phase: v1beta1.OMENativeInstanceFailed, Incarnation: 1,
			Operation: &v1beta1.InstanceOperation{
				ID: "create-3-1", Type: v1beta1.InstanceOperationCreate, Step: "CreatePods",
				StartedAt: now, LastProgressAt: now, Deadline: now, TargetRevision: "llama-engine-aaaaaaaa",
			},
			LastFailure: &v1beta1.InstanceTermination{Reason: "PodGroupOwnershipConflict", Time: now}},
	}
	r, c, _, ir := newReleaseFixture(t, seed)
	before := ir.Status.DeepCopy().InstanceStatuses

	requeue, err := r.consumeReleaseHeldRequest(context.Background(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.RetryBlocks).To(gomega.HaveLen(1), "the Held block is removed")
	g.Expect(fresh.Status.InstanceStatuses).To(gomega.Equal(before), "no Instance row is written by the release")
	g.Expect(ir.Status.InstanceStatuses).To(gomega.Equal(before), "the in-memory mirror keeps every row as it was")
	assertAnnotationConsumed(t, g, c, ir)
}

// Releasing a held revision records an answer for each request.

const releaseEventPrefix = "InferenceReplica default/llama-engine component=engine: "

const releasedMessage = releaseEventPrefix + "Held retryBlock for revision llama-engine-aaaaaaaa removed at operator request (ome.io/release-held-revision annotation)"

type releaseRequestCall struct {
	verb   string
	events int
}

type releaseRequestTest struct {
	capturingRecorder
	calls           []releaseRequestCall
	statusError     error
	annotationError error
}

// observe records each API call with the number of events that came before it.
func (test *releaseRequestTest) observe(base client.WithWatch) client.Client {
	return interceptor.NewClient(base, interceptor.Funcs{
		Get: func(requestContext context.Context, underlying client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			test.calls = append(test.calls, releaseRequestCall{"get", len(test.events)})
			return underlying.Get(requestContext, key, object, options...)
		},
		SubResourceUpdate: func(requestContext context.Context, underlying client.Client, resource string, object client.Object, options ...client.SubResourceUpdateOption) error {
			test.calls = append(test.calls, releaseRequestCall{resource, len(test.events)})
			if test.statusError != nil {
				return test.statusError
			}
			return underlying.SubResource(resource).Update(requestContext, object, options...)
		},
		Update: func(requestContext context.Context, underlying client.WithWatch, object client.Object, options ...client.UpdateOption) error {
			test.calls = append(test.calls, releaseRequestCall{"update", len(test.events)})
			if test.annotationError != nil {
				return test.annotationError
			}
			return underlying.Update(requestContext, object, options...)
		},
	})
}

// prepare puts a held block, a waiting retry and the current revision on the same replica.
func (test *releaseRequestTest) prepare(t *testing.T, value string, absent bool) (*Reconciler, client.Client, *v1beta1.InferenceReplica) {
	t.Helper()
	replica := releaseIR(value)
	if absent {
		delete(replica.Annotations, constants.ReleaseHeldRevisionAnnotationKey)
	}
	replica.Status.UpdateRevision = "llama-engine-cccccccc"
	replica.Status.RetryBlocks = append(replica.Status.RetryBlocks, v1beta1.RetryBlock{
		TargetRevision: replica.Status.UpdateRevision, State: v1beta1.RetryBlockRetryInProgress,
	})
	r, base, _, ir := newReleaseFixture(t, replica)
	r.Client = test.observe(base.(client.WithWatch))
	r.APIReader = r.Client
	r.Recorder = test
	return r, base, ir
}

// checkReleaseCopies checks what both the next pass and the rest of this pass can see.
func checkReleaseCopies(t *testing.T, base client.Client, ir *v1beta1.InferenceReplica, status *v1beta1.InferenceReplicaStatus, annotations map[string]string) {
	t.Helper()
	g := gomega.NewWithT(t)
	stored := &v1beta1.InferenceReplica{}
	g.Expect(base.Get(t.Context(), client.ObjectKeyFromObject(ir), stored)).To(gomega.Succeed())
	for _, replica := range []*v1beta1.InferenceReplica{stored, ir} {
		g.Expect(replica.Status).To(gomega.Equal(*status))
		g.Expect(replica.Annotations).To(gomega.Equal(annotations))
	}
}

type releaseRequestAnswer struct {
	name           string
	value          string
	absent         bool
	parent         bool
	noRecorder     bool
	historyLimit   *int32
	firstRemaining int
	reason         string
	message        string
	calls          []releaseRequestCall
}

// TestReleaseHeldRequestAnswers checks which requests write status and where each answer is recorded.
func TestReleaseHeldRequestAnswers(t *testing.T) {
	release := []releaseRequestCall{{"get", 0}, {"status", 0}, {"get", 1}, {"update", 1}}
	skip := []releaseRequestCall{{"get", 1}, {"update", 1}}
	const skipped = "RetryBlockReleaseSkipped"
	for _, answer := range []releaseRequestAnswer{
		{name: "release a held block by hash", value: "aaaaaaaa", parent: true, firstRemaining: 1, reason: "RetryBlockReleased", message: releasedMessage, calls: release},
		{name: "keep the current revision at zero history", value: "llama-engine-aaaaaaaa", historyLimit: ptr.To[int32](0), firstRemaining: 2, reason: "RetryBlockReleased", message: releasedMessage, calls: release},
		{name: "keep a block in backoff", value: "bbbbbbbb", reason: skipped, message: releaseEventPrefix + "retryBlock for revision llama-engine-bbbbbbbb is Backoff, not Held; nothing to release", calls: skip},
		{name: "keep a retry in progress", value: "cccccccc", parent: true, reason: skipped, message: releaseEventPrefix + "retryBlock for revision llama-engine-cccccccc is RetryInProgress, not Held; nothing to release", calls: skip},
		{name: "answer an unknown revision", value: "unknown", parent: true, reason: skipped, message: releaseEventPrefix + `release requested for revision "unknown" but no retryBlock exists for it; nothing to release`, calls: skip},
		{name: "answer an empty value", reason: skipped, message: releaseEventPrefix + `release requested for revision "" but no retryBlock exists for it; nothing to release`, calls: skip},
		{name: "quote a malformed value", value: "aa\n\"", reason: skipped, message: releaseEventPrefix + `release requested for revision "aa\n\"" but no retryBlock exists for it; nothing to release`, calls: skip},
		{name: "ignore an absent annotation", absent: true},
		{name: "release without a recorder", value: "aaaaaaaa", noRecorder: true, firstRemaining: 1, calls: []releaseRequestCall{{"get", 0}, {"status", 0}, {"get", 0}, {"update", 0}}},
	} {
		t.Run(answer.name, answer.check)
	}
}

// check compares the answer with the expected status, event and sequence of API calls.
func (answer releaseRequestAnswer) check(t *testing.T) {
	g := gomega.NewWithT(t)
	test := &releaseRequestTest{}
	r, base, ir := test.prepare(t, answer.value, answer.absent)
	var parent *v1beta1.InferenceService
	target := client.Object(ir)
	if answer.parent {
		parent = migrationParent(nil, false)
		target = parent
	}
	if answer.noRecorder {
		r.Recorder = nil
	}
	status := ir.Status.DeepCopy()
	status.RetryBlocks = status.RetryBlocks[answer.firstRemaining:]
	annotations := maps.Clone(ir.Annotations)
	delete(annotations, constants.ReleaseHeldRevisionAnnotationKey)
	requeue, err := r.consumeReleaseHeldRequest(t.Context(), r.Log, ir, parent, answer.historyLimit)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())
	g.Expect(test.calls).To(gomega.Equal(answer.calls))
	var events []capturedEvent
	if answer.reason != "" {
		events = []capturedEvent{{object: target, kind: "Normal", reason: answer.reason, message: answer.message}}
	}
	g.Expect(test.events).To(gomega.Equal(events))
	checkReleaseCopies(t, base, ir, status, annotations)
}

func TestReleaseHeldRequestKeepsEarlierHeldRevision(t *testing.T) {
	replica := releaseIR("bbbbbbbb")
	replica.Status.RetryBlocks[1].State = v1beta1.RetryBlockHeld
	reconciler, stored, _, ir := newReleaseFixture(t, replica)
	wantStatus := ir.Status.DeepCopy()
	wantStatus.RetryBlocks = wantStatus.RetryBlocks[:1]
	wantAnnotations := maps.Clone(ir.Annotations)
	delete(wantAnnotations, constants.ReleaseHeldRevisionAnnotationKey)

	requeue, err := reconciler.consumeReleaseHeldRequest(t.Context(), reconciler.Log, ir, nil, nil)
	assertions := gomega.NewWithT(t)
	assertions.Expect(err).To(gomega.Succeed())
	assertions.Expect(requeue).To(gomega.BeFalse())
	checkReleaseCopies(t, stored, ir, wantStatus, wantAnnotations)
}

// TestReleaseHeldRequestAfterRefusedStatusWrite checks that a failed removal leaves the request for the next pass.
func TestReleaseHeldRequestAfterRefusedStatusWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	test := &releaseRequestTest{statusError: errors.New("status write refused")}
	r, base, ir := test.prepare(t, "aaaaaaaa", false)
	before := ir.DeepCopy()
	requeue, err := r.consumeReleaseHeldRequest(t.Context(), r.Log, ir, nil, nil)
	g.Expect(err).To(gomega.MatchError("release Held retry block (rev=llama-engine-aaaaaaaa): update IR status: status write refused"))
	g.Expect(errors.Is(err, test.statusError)).To(gomega.BeTrue())
	g.Expect(requeue).To(gomega.BeFalse())
	g.Expect(test.calls).To(gomega.Equal([]releaseRequestCall{{"get", 0}, {"status", 0}}))
	g.Expect(test.events).To(gomega.BeEmpty())
	checkReleaseCopies(t, base, ir, &before.Status, before.Annotations)
}

func TestReleaseHeldRequestAppliesPositiveHistoryLimit(t *testing.T) {
	replica := releaseIR("aaaaaaaa")
	replica.Status.UpdateRevision = "llama-engine-cccccccc"
	replica.Status.RetryBlocks = append(replica.Status.RetryBlocks,
		v1beta1.RetryBlock{TargetRevision: replica.Status.UpdateRevision, State: v1beta1.RetryBlockRetryInProgress},
		v1beta1.RetryBlock{TargetRevision: "llama-engine-dddddddd", State: v1beta1.RetryBlockBackoff},
	)
	reconciler, stored, _, ir := newReleaseFixture(t, replica)
	wantStatus := ir.Status.DeepCopy()
	wantStatus.RetryBlocks = wantStatus.RetryBlocks[2:]
	wantAnnotations := maps.Clone(ir.Annotations)
	delete(wantAnnotations, constants.ReleaseHeldRevisionAnnotationKey)

	requeue, err := reconciler.consumeReleaseHeldRequest(t.Context(), reconciler.Log, ir, nil, ptr.To[int32](1))
	assertions := gomega.NewWithT(t)
	assertions.Expect(err).To(gomega.Succeed())
	assertions.Expect(requeue).To(gomega.BeFalse())
	checkReleaseCopies(t, stored, ir, wantStatus, wantAnnotations)
}

// TestReleaseHeldRequestAfterRefusedAnnotationWrite delivers the request again after only the status write succeeds.
func TestReleaseHeldRequestAfterRefusedAnnotationWrite(t *testing.T) {
	g := gomega.NewWithT(t)
	test := &releaseRequestTest{annotationError: errors.New("annotation write refused")}
	r, base, ir := test.prepare(t, "aaaaaaaa", false)
	status := ir.Status.DeepCopy()
	status.RetryBlocks = status.RetryBlocks[1:]
	annotations := maps.Clone(ir.Annotations)
	requeue, err := r.consumeReleaseHeldRequest(t.Context(), r.Log, ir, nil, nil)
	g.Expect(err).To(gomega.MatchError("delete consumed release-held annotation: annotation write refused"))
	g.Expect(errors.Is(err, test.annotationError)).To(gomega.BeTrue())
	g.Expect(requeue).To(gomega.BeFalse())
	g.Expect(test.calls).To(gomega.Equal([]releaseRequestCall{{"get", 0}, {"status", 0}, {"get", 1}, {"update", 1}}))
	g.Expect(test.events).To(gomega.Equal([]capturedEvent{{object: ir, kind: "Normal", reason: "RetryBlockReleased", message: releasedMessage}}))
	checkReleaseCopies(t, base, ir, status, annotations)

	next := &v1beta1.InferenceReplica{}
	g.Expect(base.Get(t.Context(), client.ObjectKeyFromObject(ir), next)).To(gomega.Succeed())
	test.calls, test.annotationError = nil, nil
	requeue, err = r.consumeReleaseHeldRequest(t.Context(), r.Log, next, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())
	g.Expect(test.calls).To(gomega.Equal([]releaseRequestCall{{"get", 2}, {"update", 2}}))
	g.Expect(test.events).To(gomega.HaveLen(2))
	g.Expect(test.events[1]).To(gomega.Equal(capturedEvent{object: next, kind: "Normal", reason: "RetryBlockReleaseSkipped",
		message: releaseEventPrefix + `release requested for revision "aaaaaaaa" but no retryBlock exists for it; nothing to release`}))
	delete(annotations, constants.ReleaseHeldRevisionAnnotationKey)
	checkReleaseCopies(t, base, next, status, annotations)
}

func TestReleaseHeldRequestReadsLatestReplica(t *testing.T) {
	assertions := gomega.NewWithT(t)
	reconciler, stored, _, ir := newReleaseFixture(t, releaseIR("aaaaaaaa"))
	cache, _ := newCountingStatusClient(t, 0, ir.DeepCopy())
	reconciler.Client = &staleReadingClient{Client: stored, reader: cache}
	latest := ir.DeepCopy()
	latest.Annotations["example.com/note"] = "added after the first read"
	assertions.Expect(stored.Update(t.Context(), latest)).To(gomega.Succeed())

	requeue, err := reconciler.consumeReleaseHeldRequest(t.Context(), reconciler.Log, ir, nil, nil)
	assertions.Expect(err).To(gomega.Succeed())
	assertions.Expect(requeue).To(gomega.BeFalse())
	assertions.Expect(stored.Get(t.Context(), client.ObjectKeyFromObject(ir), latest)).To(gomega.Succeed())
	assertions.Expect(latest.Annotations).To(gomega.HaveKeyWithValue("example.com/note", "added after the first read"))
	assertions.Expect(latest.Annotations).NotTo(gomega.HaveKey(constants.ReleaseHeldRevisionAnnotationKey))
	assertions.Expect(latest.Status.RetryBlocks).To(gomega.Equal(ir.Status.RetryBlocks))
	assertions.Expect(latest.Status.RetryBlocks).To(gomega.HaveLen(1))
	assertions.Expect(latest.Status.RetryBlocks[0].TargetRevision).To(gomega.Equal("llama-engine-bbbbbbbb"))
}

// TestReleaseHeldRequestRequeuesAfterAnnotationConflicts checks the one answer that asks for another pass.
func TestReleaseHeldRequestRequeuesAfterAnnotationConflicts(t *testing.T) {
	g := gomega.NewWithT(t)
	test := &releaseRequestTest{annotationError: apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), "llama-engine", errors.New("concurrent write"))}
	r, base, ir := test.prepare(t, "aaaaaaaa", false)
	annotations := maps.Clone(ir.Annotations)
	status := ir.Status.DeepCopy()
	status.RetryBlocks = status.RetryBlocks[1:]
	requeue, err := r.consumeReleaseHeldRequest(t.Context(), r.Log, ir, nil, nil)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeTrue())
	want := []releaseRequestCall{{"get", 0}, {"status", 0}}
	for range retry.DefaultRetry.Steps {
		want = append(want, releaseRequestCall{"get", 1}, releaseRequestCall{"update", 1})
	}
	g.Expect(test.calls).To(gomega.Equal(want))
	g.Expect(test.events).To(gomega.Equal([]capturedEvent{{object: ir, kind: "Normal", reason: "RetryBlockReleased", message: releasedMessage}}))
	checkReleaseCopies(t, base, ir, status, annotations)
}

type releaseRequestLog struct {
	Message  string `json:"msg"`
	Revision string `json:"revision"`
	State    string `json:"state"`
}

func TestReleaseHeldRequestLogsEachAnswerBeforeItsEvent(t *testing.T) {
	released := releaseRequestLog{Message: "Held RetryBlock released at operator request", Revision: "llama-engine-aaaaaaaa"}
	for _, answer := range []struct {
		name       string
		value      string
		priorCalls int
		noRecorder bool
		want       releaseRequestLog
	}{
		{"held", "aaaaaaaa", 2, false, released},
		{"in backoff", "bbbbbbbb", 0, false, releaseRequestLog{Message: "RetryBlock release requested for a non-Held block; consuming as no-op", Revision: "llama-engine-bbbbbbbb", State: "Backoff"}},
		{"missing", "missing", 0, false, releaseRequestLog{Message: "RetryBlock release requested for a revision with no block; consuming as no-op", Revision: "missing"}},
		{"without a recorder", "aaaaaaaa", 2, true, released},
	} {
		t.Run(answer.name, func(t *testing.T) {
			assertions := gomega.NewWithT(t)
			observed := &releaseRequestTest{}
			reconciler, _, ir := observed.prepare(t, answer.value, false)
			if answer.noRecorder {
				reconciler.Recorder = nil
			}
			var entries []releaseRequestLog
			logger := funcr.NewJSON(func(line string) {
				var entry releaseRequestLog
				assertions.Expect(json.Unmarshal([]byte(line), &entry)).To(gomega.Succeed())
				entries = append(entries, entry)
				assertions.Expect(observed.calls).To(gomega.HaveLen(answer.priorCalls))
				assertions.Expect(observed.events).To(gomega.BeEmpty())
			}, funcr.Options{})

			_, err := reconciler.consumeReleaseHeldRequest(t.Context(), logger, ir, nil, nil)
			assertions.Expect(err).To(gomega.Succeed())
			assertions.Expect(entries).To(gomega.Equal([]releaseRequestLog{answer.want}))
		})
	}
}
