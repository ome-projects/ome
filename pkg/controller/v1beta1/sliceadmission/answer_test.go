package sliceadmission

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	dto "github.com/prometheus/client_model/go"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/sets"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueapply "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"
	utiltesting "sigs.k8s.io/kueue/pkg/util/testing/v1beta2"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
)

// answerFixture is a Workload in a fake client that counts the status
// applies. The fake applies a list whole, where the API server merges the
// Workload's check states entry by entry, so these tests do not cover the merge.
type answerFixture struct {
	t               *testing.T
	c               client.Client
	applies         int
	appliedWorkload *kueueapply.WorkloadApplyConfiguration
}

func newAnswerFixture(t *testing.T, wl *kueue.Workload) *answerFixture {
	t.Helper()
	f := &answerFixture{t: t}
	f.c = fake.NewClientBuilder().WithScheme(kueueScheme(t)).
		WithObjects(wl).WithStatusSubresource(wl).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
				f.applies++
				f.appliedWorkload, _ = obj.(*kueueapply.WorkloadApplyConfiguration)
				return c.SubResource(sub).Apply(ctx, obj, opts...)
			},
		}).Build()
	return f
}

// answer reads the Workload and answers ours on it.
func (f *answerFixture) answer(a sliceprovision.CheckAnswer, retryDelay time.Duration, now time.Time) error {
	f.t.Helper()
	wl := f.get()
	d, ok := Decide(wl, sets.New("slice-check"))
	if !ok {
		f.t.Fatal("the Workload lists none of our checks")
	}
	return Answer(context.Background(), f.c, wl, d, a, retryDelay, now)
}

func (f *answerFixture) get() *kueue.Workload {
	f.t.Helper()
	wl := &kueue.Workload{}
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "team-a", Name: "wl"}, wl); err != nil {
		f.t.Fatalf("get Workload: %v", err)
	}
	return wl
}

func (f *answerFixture) check(name string) kueue.AdmissionCheckState {
	f.t.Helper()
	for _, s := range f.get().Status.AdmissionChecks {
		if string(s.Name) == name {
			return s
		}
	}
	f.t.Fatalf("Workload has no state for check %s", name)
	return kueue.AdmissionCheckState{}
}

func reservedWorkload() *kueue.Workload {
	return utiltesting.MakeWorkload("wl", "team-a").
		Conditions(quotaReserved(metav1.ConditionTrue, t0)).
		AdmissionChecks(
			checkState("other-check", kueue.CheckStateReady, "provisioned elsewhere", t0),
			checkState("slice-check", kueue.CheckStatePending, "slice s-0 is creating", t0),
		).Obj()
}

func TestAnswerWritesOnlyOnChange(t *testing.T) {
	f := newAnswerFixture(t, reservedWorkload())
	t1, t2 := t0.Add(time.Minute), t0.Add(2*time.Minute)

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: "slice s-0 is creating"}, 0, t1); err != nil {
		t.Fatalf("Answer with the stored state: %v", err)
	}
	if f.applies != 0 {
		t.Fatalf("an unchanged answer applied %d times, want 0", f.applies)
	}

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: "slice s-0 is ACTIVATING"}, 0, t1); err != nil {
		t.Fatalf("Answer with a new message: %v", err)
	}
	got := f.check("slice-check")
	if f.applies != 1 || got.State != kueue.CheckStatePending || got.Message != "slice s-0 is ACTIVATING" {
		t.Fatalf("after a message change: %d applies, state %+v; want 1 apply, Pending with the new message", f.applies, got)
	}
	if !got.LastTransitionTime.Time.Equal(t0) {
		t.Fatalf("a message change moved lastTransitionTime to %v, want %v", got.LastTransitionTime.Time, t0)
	}

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "slice s-0 is ready"}, 0, t2); err != nil {
		t.Fatalf("Answer Ready: %v", err)
	}
	got = f.check("slice-check")
	if got.State != kueue.CheckStateReady || !got.LastTransitionTime.Time.Equal(t2) {
		t.Fatalf("after Ready: %+v, want Ready with lastTransitionTime %v", got, t2)
	}
}

func TestAnswerReturnsTheStatusWriteTimeout(test *testing.T) {
	workload := reservedWorkload()
	decision, found := Decide(workload, sets.New("slice-check"))
	if !found {
		test.Fatal("the Workload must list the selected check")
	}
	writes := 0
	writer := fake.NewClientBuilder().WithScheme(kueueScheme(test)).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(context.Context, client.Client, string, runtime.ApplyConfiguration, ...client.SubResourceApplyOption) error {
				writes++
				return context.DeadlineExceeded
			},
		}).Build()
	before := readAnswerBefore(test)
	answer := sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "capacity is ready"}
	failure := Answer(context.Background(), writer, workload, decision, answer, 0, t0.Add(time.Minute))
	want := "set check slice-check of workload team-a/wl to Ready: " + context.DeadlineExceeded.Error()
	if !errors.Is(failure, context.DeadlineExceeded) || failure.Error() != want {
		test.Fatalf("Answer returned %v, want a timeout with text %q", failure, want)
	}
	if writes != 1 || readAnswerBefore(test) != before {
		test.Fatalf("Answer attempted %d writes, want one attempt with unchanged metrics", writes)
	}
}

func TestAnswerSetsRequeueAfterOnlyOnRetry(t *testing.T) {
	f := newAnswerFixture(t, reservedWorkload())

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckRetry, Message: "slice s-0 was released"}, 5*time.Minute, t0.Add(time.Minute)); err != nil {
		t.Fatalf("Answer Retry: %v", err)
	}
	got := f.check("slice-check")
	if got.State != kueue.CheckStateRetry || got.RequeueAfterSeconds == nil || *got.RequeueAfterSeconds != 300 {
		t.Fatalf("after Retry: %+v, want Retry with requeueAfterSeconds 300", got)
	}

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "slice s-0 is ready"}, 5*time.Minute, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("Answer Ready: %v", err)
	}
	if got := f.check("slice-check"); got.State != kueue.CheckStateReady || got.RequeueAfterSeconds != nil {
		t.Fatalf("after Ready: %+v, want Ready with no requeueAfterSeconds", got)
	}
}

func TestAnswerRefusesRetryWithoutReservation(t *testing.T) {
	wl := reservedWorkload()
	wl.Status.Conditions = []metav1.Condition{quotaReserved(metav1.ConditionFalse, t0)}
	f := newAnswerFixture(t, wl)

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckRetry, Message: "slice s-0 was released"}, 0, t0.Add(time.Minute)); err == nil {
		t.Fatal("Answer Retry on a Workload without a quota reservation returned no error")
	}
	if f.applies != 0 {
		t.Fatalf("a refused Retry applied %d times, want 0", f.applies)
	}

	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: "slice s-0 is waiting for quota"}, 0, t0.Add(time.Minute)); err != nil {
		t.Fatalf("Answer Pending: %v", err)
	}
	if got := f.check("slice-check"); got.Message != "slice s-0 is waiting for quota" {
		t.Fatalf("after Pending: %+v, want the new message", got)
	}
	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "pods need no slice"}, 0, t0.Add(2*time.Minute)); err != nil {
		t.Fatalf("Answer Ready: %v", err)
	}
	if got := f.check("slice-check"); got.State != kueue.CheckStateReady {
		t.Fatalf("after Ready: %+v, want Ready", got)
	}
}

func TestAnswerTargetsTheSelectedCheckOnTheWorkloadItRead(test *testing.T) {
	const selected = "worker-capacity"
	workload := reservedWorkload()
	workload.UID = "original-workload"
	workload.Status.AdmissionChecks[0].Name = "slice-check"
	workload.Status.AdmissionChecks[1].Name = selected
	fixture := newAnswerFixture(test, workload)
	stored := fixture.get()
	decision, found := Decide(stored, sets.New(selected))
	if !found {
		test.Fatal("the Workload must list the selected check")
	}
	answer := sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "capacity is ready"}
	if failure := Answer(context.Background(), fixture.c, stored, decision, answer, 0, t0.Add(time.Minute)); failure != nil {
		test.Fatal(failure)
	}
	request := fixture.appliedWorkload
	if fixture.applies != 1 || request == nil || request.ObjectMetaApplyConfiguration == nil {
		test.Fatalf("received %d status requests, want one Workload with metadata", fixture.applies)
	}
	if request.UID == nil || *request.UID != stored.UID {
		test.Fatalf("the status request must carry the Workload identifier %q", stored.UID)
	}
	if request.Status == nil || len(request.Status.AdmissionChecks) != 1 {
		test.Fatal("the status request must contain exactly one check")
	}
	name := request.Status.AdmissionChecks[0].Name
	if name == nil || *name != selected {
		test.Fatalf("the status request must name check %q", selected)
	}
}

func TestAnswerRefusesAStaleRead(t *testing.T) {
	f := newAnswerFixture(t, reservedWorkload())
	stale := f.get()
	newer := f.get()
	newer.Status.AdmissionChecks[0].Message = "provisioned elsewhere, again"
	if err := f.c.Status().Update(context.Background(), newer); err != nil {
		t.Fatalf("update the Workload: %v", err)
	}
	d, _ := Decide(stale, sets.New("slice-check"))
	err := Answer(context.Background(), f.c, stale, d, sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "slice s-0 is ready"}, 0, t0.Add(time.Minute))
	if !apierrors.IsConflict(err) {
		t.Fatalf("Answer from a stale read = %v, want a conflict", err)
	}
	if got := f.check("slice-check"); got.State != kueue.CheckStatePending {
		t.Fatalf("a stale answer reached the Workload: %+v", got)
	}

}

func TestAnswerMeasuresSecondsSinceQuotaReservation(test *testing.T) {
	for _, example := range []struct {
		name        string
		reservation metav1.ConditionStatus
		wantSamples uint64
		wantSeconds float64
	}{
		{name: "quota is reserved", reservation: metav1.ConditionTrue, wantSamples: 1, wantSeconds: 90.5},
		{name: "quota has been released", reservation: metav1.ConditionFalse},
	} {
		test.Run(example.name, func(test *testing.T) {
			at := t0.Add(-time.Minute)
			workload := reservedWorkload()
			workload.Status.Conditions = []metav1.Condition{quotaReserved(example.reservation, at)}
			fixture := newAnswerFixture(test, workload)
			stored := fixture.get()
			decision, found := Decide(stored, sets.New("slice-check"))
			if !found {
				test.Fatal("the Workload must list the selected check")
			}
			// A caller can supply the time of a reservation that has ended.
			decision.ReservedSince = at
			before := readReadyHistogram(test)
			answer := sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "capacity is ready"}
			if failure := Answer(context.Background(), fixture.c, stored, decision, answer, 0, t0.Add(30*time.Second+500*time.Millisecond)); failure != nil {
				test.Fatal(failure)
			}
			after := readReadyHistogram(test)
			if samples := after.GetSampleCount() - before.GetSampleCount(); samples != example.wantSamples {
				test.Fatalf("recorded %d Ready times, want %d", samples, example.wantSamples)
			}
			if seconds := after.GetSampleSum() - before.GetSampleSum(); seconds != example.wantSeconds {
				test.Fatalf("recorded %v seconds since quota reservation, want %v", seconds, example.wantSeconds)
			}
		})
	}
}

func readReadyHistogram(test *testing.T) *dto.Histogram {
	test.Helper()
	var metric dto.Metric
	if failure := readySeconds.Write(&metric); failure != nil {
		test.Fatal(failure)
	}
	return metric.GetHistogram()
}

func TestAnswerCountsEachWrittenStateAndTimesReady(t *testing.T) {
	f := newAnswerFixture(t, reservedWorkload())
	pendingBefore := testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStatePending)))
	readyBefore := testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStateReady)))

	for range 2 {
		if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: "slice s-0 is ACTIVATING"}, 0, t0.Add(time.Minute)); err != nil {
			t.Fatalf("Answer Pending: %v", err)
		}
	}
	if err := f.answer(sliceprovision.CheckAnswer{State: sliceprovision.CheckReady, Message: "slice s-0 is ready"}, 0, t0.Add(3*time.Minute)); err != nil {
		t.Fatalf("Answer Ready: %v", err)
	}
	if got := testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStatePending))) - pendingBefore; got != 1 {
		t.Errorf("Pending answers counted %v, want 1: an unchanged answer is not written", got)
	}
	if got := testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStateReady))) - readyBefore; got != 1 {
		t.Errorf("Ready answers counted %v, want 1", got)
	}
	var m dto.Metric
	if err := readySeconds.Write(&m); err != nil {
		t.Fatalf("read the ready histogram: %v", err)
	}
	if m.Histogram.GetSampleCount() < 1 || m.Histogram.GetSampleSum() < 180 {
		t.Errorf("ready histogram = %d samples summing to %vs, want the 180s from reservation to Ready recorded", m.Histogram.GetSampleCount(), m.Histogram.GetSampleSum())
	}
}

type answerBefore struct {
	pending      float64
	ready        float64
	retry        float64
	readySamples uint64
}

func readAnswerBefore(test *testing.T) answerBefore {
	test.Helper()
	var metric dto.Metric
	if failure := readySeconds.Write(&metric); failure != nil {
		test.Fatalf("read the ready histogram: %v", failure)
	}
	return answerBefore{
		pending:      testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStatePending))),
		ready:        testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStateReady))),
		retry:        testutil.ToFloat64(answersWritten.WithLabelValues(string(kueue.CheckStateRetry))),
		readySamples: metric.Histogram.GetSampleCount(),
	}
}

// The API supplies the conflict cause after the expected error prefix.
type answerCase struct {
	name            string
	workload        func() *kueue.Workload
	state           sliceprovision.CheckState
	message         string
	delay           time.Duration
	at              time.Time
	stale           bool
	wantError       string
	wantErrorPrefix string
	wantApplies     int
	wantState       kueue.CheckState
	wantMessage     string
	wantTransition  time.Time
	requeueSet      bool
	wantRequeue     int32
	wantPending     float64
	wantReady       float64
	wantRetry       float64
	wantSamples     uint64
}

func runAnswerCases(test *testing.T, cases []answerCase) {
	test.Helper()
	for _, row := range cases {
		test.Run(row.name, func(test *testing.T) {
			fixture := newAnswerFixture(test, row.workload())
			before := readAnswerBefore(test)
			answer := sliceprovision.CheckAnswer{State: row.state, Message: row.message}
			var failure error
			if row.stale {
				stale := fixture.get()
				newer := fixture.get()
				newer.Status.AdmissionChecks[0].Message += ", again"
				if failure := fixture.c.Status().Update(context.Background(), newer); failure != nil {
					test.Fatalf("update the Workload: %v", failure)
				}
				decision, _ := Decide(stale, sets.New("slice-check"))
				failure = Answer(context.Background(), fixture.c, stale, decision, answer, row.delay, row.at)
			} else {
				failure = fixture.answer(answer, row.delay, row.at)
			}
			verifyAnswerError(test, failure, row)
			if fixture.applies != row.wantApplies {
				test.Fatalf("Answer applied %d times, want %d", fixture.applies, row.wantApplies)
			}
			verifyStoredAnswer(test, fixture, row)
			verifyAnswerMetrics(test, before, row)
		})
	}
}

func verifyAnswerError(test *testing.T, failure error, row answerCase) {
	test.Helper()
	switch {
	case row.wantError != "":
		if failure == nil || failure.Error() != row.wantError {
			test.Fatalf("Answer = %v, want %q", failure, row.wantError)
		}
	case row.wantErrorPrefix != "":
		if !apierrors.IsConflict(failure) || !strings.HasPrefix(failure.Error(), row.wantErrorPrefix) {
			test.Fatalf("Answer = %v, want a conflict starting with %q", failure, row.wantErrorPrefix)
		}
	case failure != nil:
		test.Fatalf("Answer: %v", failure)
	}
}

func verifyStoredAnswer(test *testing.T, fixture *answerFixture, row answerCase) {
	test.Helper()
	got := fixture.check("slice-check")
	if got.State != row.wantState || got.Message != row.wantMessage || !got.LastTransitionTime.Time.Equal(row.wantTransition) {
		test.Fatalf("stored check = %+v, want state %s with %q at %v", got, row.wantState, row.wantMessage, row.wantTransition)
	}
	switch {
	case row.requeueSet:
		if got.RequeueAfterSeconds == nil || *got.RequeueAfterSeconds != row.wantRequeue {
			test.Fatalf("stored check = %+v, want requeueAfterSeconds %d", got, row.wantRequeue)
		}
	case got.RequeueAfterSeconds != nil:
		test.Fatalf("stored check = %+v, want no requeueAfterSeconds", got)
	}
}

func verifyAnswerMetrics(test *testing.T, before answerBefore, row answerCase) {
	test.Helper()
	pending, ready, retry, samples := before.deltas(test)
	if pending != row.wantPending || ready != row.wantReady || retry != row.wantRetry || samples != row.wantSamples {
		test.Fatalf("Answer counted (%v, %v, %v) and timed %v, want (%v, %v, %v) and %v",
			pending, ready, retry, samples, row.wantPending, row.wantReady, row.wantRetry, row.wantSamples)
	}
}

func unreservedWorkload() *kueue.Workload {
	workload := reservedWorkload()
	workload.Status.Conditions = []metav1.Condition{quotaReserved(metav1.ConditionFalse, t0)}
	return workload
}

func (before answerBefore) deltas(test *testing.T) (pending, ready, retry float64, samples uint64) {
	test.Helper()
	after := readAnswerBefore(test)
	return after.pending - before.pending, after.ready - before.ready, after.retry - before.retry, after.readySamples - before.readySamples
}

func TestAnswerRefusesWhatItCannotWrite(test *testing.T) {
	runAnswerCases(test, []answerCase{
		{
			name:           "unknown state returns an error and writes nothing",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckState("Bogus"),
			message:        "slice s-0 is bogus",
			at:             t0.Add(time.Minute),
			wantError:      `unknown admission check state "Bogus"`,
			wantState:      kueue.CheckStatePending,
			wantMessage:    "slice s-0 is creating",
			wantTransition: t0,
		},
		{
			name:           "retry without a quota reservation names the workload and writes nothing",
			workload:       unreservedWorkload,
			state:          sliceprovision.CheckRetry,
			message:        "slice s-0 was released",
			at:             t0.Add(time.Minute),
			wantError:      "workload team-a/wl holds no quota reservation, so Kueue would ignore Retry on check slice-check",
			wantState:      kueue.CheckStatePending,
			wantMessage:    "slice s-0 is creating",
			wantTransition: t0,
		},
	})
}

func TestAnswerSetsTheTransitionTime(test *testing.T) {
	withoutTransition := func() *kueue.Workload {
		return utiltesting.MakeWorkload("wl", "team-a").
			Conditions(quotaReserved(metav1.ConditionTrue, t0)).
			AdmissionChecks(
				checkState("other-check", kueue.CheckStateReady, "provisioned elsewhere", t0),
				checkState("slice-check", kueue.CheckStatePending, "slice s-0 is creating", time.Time{}),
			).Obj()
	}
	runAnswerCases(test, []answerCase{
		{
			name:           "message change without a stored transition time uses now",
			workload:       withoutTransition,
			state:          sliceprovision.CheckPending,
			message:        "slice s-0 is ACTIVATING",
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStatePending,
			wantMessage:    "slice s-0 is ACTIVATING",
			wantTransition: t0.Add(time.Minute),
			wantPending:    1,
		},
		{
			name:           "state change with the same message still writes",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckReady,
			message:        "slice s-0 is creating",
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateReady,
			wantMessage:    "slice s-0 is creating",
			wantTransition: t0.Add(time.Minute),
			wantReady:      1,
			wantSamples:    1,
		},
	})
}

func TestAnswerRequeuesRetryAfterTheDelay(test *testing.T) {
	runAnswerCases(test, []answerCase{
		{
			name:           "retry with a fractional delay truncates to whole seconds",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckRetry,
			message:        "slice s-0 was released",
			delay:          90*time.Second + 500*time.Millisecond,
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateRetry,
			wantMessage:    "slice s-0 was released",
			wantTransition: t0.Add(time.Minute),
			requeueSet:     true,
			wantRequeue:    90,
			wantRetry:      1,
		},
		{
			name:           "retry with a sub-second delay writes zero seconds",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckRetry,
			message:        "slice s-0 was released",
			delay:          500 * time.Millisecond,
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateRetry,
			wantMessage:    "slice s-0 was released",
			wantTransition: t0.Add(time.Minute),
			requeueSet:     true,
			wantRetry:      1,
		},
		{
			name:           "retry with no delay writes no requeue time",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckRetry,
			message:        "slice s-0 was released",
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateRetry,
			wantMessage:    "slice s-0 was released",
			wantTransition: t0.Add(time.Minute),
			wantRetry:      1,
		},
		{
			name:           "retry with a negative delay writes no requeue time",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckRetry,
			message:        "slice s-0 was released",
			delay:          -time.Minute,
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateRetry,
			wantMessage:    "slice s-0 was released",
			wantTransition: t0.Add(time.Minute),
			wantRetry:      1,
		},
	})
}

func TestAnswerFailsAStaleReadOnce(test *testing.T) {
	runAnswerCases(test, []answerCase{
		{
			name:            "answer from a stale read fails once with a conflict naming the check",
			workload:        reservedWorkload,
			state:           sliceprovision.CheckReady,
			message:         "slice s-0 is ready",
			at:              t0.Add(time.Minute),
			stale:           true,
			wantErrorPrefix: "set check slice-check of workload team-a/wl to Ready: ",
			wantApplies:     1,
			wantState:       kueue.CheckStatePending,
			wantMessage:     "slice s-0 is creating",
			wantTransition:  t0,
		},
	})
}

func TestAnswerCountsWritesAndTimesFirstReady(test *testing.T) {
	readyWorkload := func() *kueue.Workload {
		return utiltesting.MakeWorkload("wl", "team-a").
			Conditions(quotaReserved(metav1.ConditionTrue, t0)).
			AdmissionChecks(
				checkState("other-check", kueue.CheckStateReady, "provisioned elsewhere", t0),
				checkState("slice-check", kueue.CheckStateReady, "slice s-0 is ready", t0),
			).Obj()
	}
	withoutReservationTime := func() *kueue.Workload {
		workload := reservedWorkload()
		workload.Status.Conditions = []metav1.Condition{quotaReserved(metav1.ConditionTrue, time.Time{})}
		return workload
	}
	runAnswerCases(test, []answerCase{
		{
			name:           "pending with a reservation is counted but not timed",
			workload:       reservedWorkload,
			state:          sliceprovision.CheckPending,
			message:        "slice s-0 is ACTIVATING",
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStatePending,
			wantMessage:    "slice s-0 is ACTIVATING",
			wantTransition: t0,
			wantPending:    1,
		},
		{
			name:           "ready with only a message change is not timed",
			workload:       readyWorkload,
			state:          sliceprovision.CheckReady,
			message:        "slice s-0 is still ready",
			at:             t0.Add(time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateReady,
			wantMessage:    "slice s-0 is still ready",
			wantTransition: t0,
			wantReady:      1,
		},
		{
			name:           "ready without a quota reservation is not timed",
			workload:       unreservedWorkload,
			state:          sliceprovision.CheckReady,
			message:        "pods need no slice",
			at:             t0.Add(2 * time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateReady,
			wantMessage:    "pods need no slice",
			wantTransition: t0.Add(2 * time.Minute),
			wantReady:      1,
		},
		{
			name:           "ready with no reservation time is not timed",
			workload:       withoutReservationTime,
			state:          sliceprovision.CheckReady,
			message:        "slice s-0 is ready",
			at:             t0.Add(3 * time.Minute),
			wantApplies:    1,
			wantState:      kueue.CheckStateReady,
			wantMessage:    "slice s-0 is ready",
			wantTransition: t0.Add(3 * time.Minute),
			wantReady:      1,
		},
	})
}
