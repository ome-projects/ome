package inferencereplica

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueapply "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func replicaPod(name, replica string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: name, Namespace: "ns", UID: types.UID("uid-" + name),
		OwnerReferences: []metav1.OwnerReference{{
			APIVersion: irGVK.GroupVersion().String(), Kind: irGVK.Kind, Name: replica, UID: "uid-" + types.UID(replica), Controller: ptr.To(true),
		}},
	}}
}

func ownedWorkload(owners ...metav1.OwnerReference) *kueue.Workload {
	return &kueue.Workload{ObjectMeta: metav1.ObjectMeta{Name: "wl", Namespace: "ns", OwnerReferences: owners}}
}

func podOwner(name string) metav1.OwnerReference {
	return metav1.OwnerReference{APIVersion: "v1", Kind: "Pod", Name: name, UID: types.UID("uid-" + name)}
}

func TestWorkloadToIRMapsOwnerPodsToTheirReplica(t *testing.T) {
	stray := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "stray", Namespace: "ns", UID: "uid-stray"}}
	r, _ := newReconciler(t, replicaPod("leader", "llama-engine"), replicaPod("worker", "llama-engine"), stray)
	ctx := context.Background()
	want := []reconcile.Request{{NamespacedName: types.NamespacedName{Namespace: "ns", Name: "llama-engine"}}}

	if got := r.workloadToIR(ctx, ownedWorkload(podOwner("leader"), podOwner("worker"))); !cmp.Equal(got, want) {
		t.Errorf("a pod group's Workload maps to %v, want %v", got, want)
	}
	job := metav1.OwnerReference{APIVersion: "batch/v1", Kind: "Job", Name: "job", UID: "uid-job", Controller: ptr.To(true)}
	for name, wl := range map[string]*kueue.Workload{
		"a Job's Workload":                    ownedWorkload(job),
		"a Workload of a pod no replica owns": ownedWorkload(podOwner("stray")),
		"a Workload of a pod not cached":      ownedWorkload(podOwner("missing")),
	} {
		if got := r.workloadToIR(ctx, wl); len(got) != 0 {
			t.Errorf("%s maps to %v, want nothing", name, got)
		}
	}
}

func TestWorkloadAdmissionPredicate(t *testing.T) {
	base := func() *kueue.Workload {
		wl := ownedWorkload(podOwner("leader"))
		wl.Status.Conditions = []metav1.Condition{{Type: kueue.WorkloadQuotaReserved, Status: metav1.ConditionFalse, Reason: "Pending"}}
		wl.Status.AdmissionChecks = []kueue.AdmissionCheckState{{Name: "slice-check", State: kueue.CheckStatePending}}
		return wl
	}
	p := workloadAdmissionPredicate()

	reserved := base()
	reserved.Status.Conditions[0].Status = metav1.ConditionTrue
	checked := base()
	checked.Status.AdmissionChecks[0].State = kueue.CheckStateReady
	requeued := base()
	requeued.Status.RequeueState = &kueue.RequeueState{Count: ptr.To(int32(1))}
	for name, tc := range map[string]struct {
		next *kueue.Workload
		want bool
	}{
		"quota reserved":         {next: reserved, want: true},
		"a check state changed":  {next: checked, want: true},
		"another status changed": {next: requeued, want: false},
	} {
		if got := p.Update(event.UpdateEvent{ObjectOld: base(), ObjectNew: tc.next}); got != tc.want {
			t.Errorf("Update on %s = %v, want %v", name, got, tc.want)
		}
	}
	if !p.Create(event.CreateEvent{Object: base()}) {
		t.Error("Create = false, want true")
	}
	if p.Delete(event.DeleteEvent{Object: base()}) {
		t.Error("Delete = true, want false")
	}
}

const testCheckController = "ome.io/tpu-slice"

// answerFixture is a pass whose controller answers TPU slice admission
// checks, over a fake client that indexes Workloads by owner pod and counts
// the status applies.
type answerFixture struct {
	t       *testing.T
	pass    *replicaPass
	c       client.Client
	applies *int
}

func newAnswerFixture(t *testing.T, applyErr error, objs ...client.Object) answerFixture {
	t.Helper()
	scheme := testScheme(t)
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("kueue.AddToScheme: %v", err)
	}
	var extract client.IndexerFunc
	if err := sliceadmission.IndexWorkloadOwnerPods(context.Background(), indexerFunc(func(fn client.IndexerFunc) { extract = fn })); err != nil {
		t.Fatalf("index: %v", err)
	}
	applies := 0
	objs = append(objs, &kueue.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "slice-check"},
		Spec:       kueue.AdmissionCheckSpec{ControllerName: testCheckController},
	})
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&kueue.Workload{}).
		WithIndex(&kueue.Workload{}, sliceadmission.WorkloadOwnerPodUIDIndex, extract).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceApply: func(ctx context.Context, c client.Client, sub string, obj runtime.ApplyConfiguration, opts ...client.SubResourceApplyOption) error {
				applies++
				if applyErr != nil {
					return applyErr
				}
				return c.SubResource(sub).Apply(ctx, obj, opts...)
			},
		}).Build()
	r := &Reconciler{
		Client: c, APIReader: c, Log: logr.Discard(),
		TPUSliceProvisioning: sliceTestConfig(),
		sliceChecks:          &sliceadmission.Checks{ControllerName: testCheckController, Reader: c},
	}
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "llama-engine", Namespace: "ns"},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	return answerFixture{t: t, pass: &replicaPass{reconciler: r, ir: ir, log: logr.Discard()}, c: c, applies: &applies}
}

type indexerFunc func(client.IndexerFunc)

func (f indexerFunc) IndexField(_ context.Context, _ client.Object, _ string, fn client.IndexerFunc) error {
	f(fn)
	return nil
}

// gatedPod is a pod of the replica, gated by Kueue, confined to slice when
// slice is not empty.
func gatedPod(name, slice string, gated bool) *corev1.Pod {
	pod := replicaPod(name, "llama-engine")
	if slice != "" {
		pod.Spec.NodeSelector = map[string]string{sliceKeySlice: slice}
	}
	if gated {
		pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "kueue.x-k8s.io/admission"}}
	}
	return pod
}

// checkWorkload is a Workload owned by the pods, with slice-check in state
// and quota reserved when reserved is set.
func checkWorkload(name string, reserved bool, state kueue.CheckState, owners ...*corev1.Pod) *kueue.Workload {
	wl := &kueue.Workload{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID("uid-" + name)}}
	for _, pod := range owners {
		wl.OwnerReferences = append(wl.OwnerReferences, podOwner(pod.Name))
	}
	status := metav1.ConditionFalse
	if reserved {
		status = metav1.ConditionTrue
	}
	wl.Status.Conditions = []metav1.Condition{{Type: kueue.WorkloadQuotaReserved, Status: status, Reason: "Test", LastTransitionTime: metav1.Now()}}
	wl.Status.AdmissionChecks = []kueue.AdmissionCheckState{{Name: "slice-check", State: state, Message: "", LastTransitionTime: metav1.Now()}}
	return wl
}

func (f answerFixture) answer(pods ...*corev1.Pod) (bool, error) {
	f.t.Helper()
	out, err := f.pass.answerChecksOf(context.Background(), pods)
	return out.requeue, err
}

func (f answerFixture) state(name string) kueue.AdmissionCheckState {
	f.t.Helper()
	wl := &kueue.Workload{}
	if err := f.c.Get(context.Background(), client.ObjectKey{Namespace: "ns", Name: name}, wl); err != nil {
		f.t.Fatalf("get Workload %s: %v", name, err)
	}
	return wl.Status.AdmissionChecks[0]
}

func TestAnswerChecksOfAnswersOnlyReservedGatedConfinedPods(t *testing.T) {
	answered := gatedPod("answered", "static-slice", true)
	waiting := gatedPod("waiting", "static-slice", true)
	admitted := gatedPod("admitted", "static-slice", false)
	unconfined := gatedPod("unconfined", "", true)
	ready := gatedPod("ready", "static-slice", true)
	f := newAnswerFixture(t, nil, answered, waiting, admitted, unconfined, ready,
		checkWorkload("wl-answered", true, kueue.CheckStatePending, answered),
		checkWorkload("wl-waiting", false, kueue.CheckStatePending, waiting),
		checkWorkload("wl-admitted", true, kueue.CheckStatePending, admitted),
		checkWorkload("wl-unconfined", true, kueue.CheckStatePending, unconfined),
		checkWorkload("wl-ready", true, kueue.CheckStateReady, ready),
	)
	requeue, err := f.answer(answered, waiting, admitted, unconfined, ready)
	if err != nil || requeue {
		t.Fatalf("answerChecksOf = %v, %v; want no requeue and no error", requeue, err)
	}
	if got := f.state("wl-answered"); got.State != kueue.CheckStateReady || !strings.Contains(got.Message, "static-slice") {
		t.Errorf("a reserved gated pod on a slice OME does not provision: %+v, want Ready naming the slice", got)
	}
	for _, name := range []string{"wl-waiting", "wl-admitted", "wl-unconfined"} {
		if got := f.state(name); got.State != kueue.CheckStatePending {
			t.Errorf("%s: %+v, want it left Pending", name, got)
		}
	}
	if *f.applies != 1 {
		t.Errorf("applied %d times, want once", *f.applies)
	}
}

func TestAnswerChecksOfAnswersAPodGroupOnce(t *testing.T) {
	leader, worker := gatedPod("leader", "static-slice", true), gatedPod("worker", "static-slice", true)
	f := newAnswerFixture(t, nil, leader, worker, checkWorkload("group", true, kueue.CheckStatePending, leader, worker))
	if _, err := f.answer(leader, worker); err != nil {
		t.Fatalf("answerChecksOf: %v", err)
	}
	if *f.applies != 1 || f.state("group").State != kueue.CheckStateReady {
		t.Fatalf("%d applies, state %+v; want one apply and Ready", *f.applies, f.state("group"))
	}
}

// Each Workload can use a different check managed by the same controller.
func TestAnswerChecksOfAnswersTwoConfiguredChecks(test *testing.T) {
	first := gatedPod("first", "slice-a", true)
	second := gatedPod("second", "slice-b", true)
	secondCheck := &kueue.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: "second-check"},
		Spec:       kueue.AdmissionCheckSpec{ControllerName: testCheckController},
	}
	secondWorkload := checkWorkload("second", true, kueue.CheckStatePending, second)
	secondWorkload.Status.AdmissionChecks[0].Name = kueue.AdmissionCheckReference(secondCheck.Name)
	fixture := newAnswerFixture(test, nil, secondCheck, secondWorkload, checkWorkload("first", true, kueue.CheckStatePending, first))
	sliceCheckCase{
		pods:  []*corev1.Pod{first, second},
		order: "read checks, find uid-first, write first, find uid-second, write second",
	}.check(test, fixture)
	for _, name := range []string{first.Name, second.Name} {
		if state := fixture.state(name); state.State != kueue.CheckStateReady {
			test.Errorf("Workload %s has check %s in state %s, want Ready", name, state.Name, state.State)
		}
	}
}

func TestAnswerChecksOfRequeuesWhenTheWorkloadMovedUnderIt(t *testing.T) {
	for name, tc := range map[string]struct {
		err     error
		requeue bool
	}{
		"a newer copy exists":  {err: apierrors.NewConflict(kueue.Resource("workloads"), "wl", nil), requeue: true},
		"the Workload is gone": {err: apierrors.NewNotFound(kueue.Resource("workloads"), "wl")},
	} {
		t.Run(name, func(t *testing.T) {
			pod := gatedPod("pod", "static-slice", true)
			f := newAnswerFixture(t, tc.err, pod, checkWorkload("wl", true, kueue.CheckStatePending, pod))
			requeue, err := f.answer(pod)
			if err != nil || requeue != tc.requeue {
				t.Fatalf("answerChecksOf = %v, %v; want requeue %v and no error", requeue, err, tc.requeue)
			}
		})
	}
}

// takenPods gives the pass a cached list holding pods, as if the pass had
// listed them.
func (f answerFixture) takenPods(pods ...*corev1.Pod) {
	f.t.Helper()
	list := workloadtypes.NewCachedPodList(f.c)
	if _, err := list.Pods(context.Background(), func(context.Context) ([]*corev1.Pod, error) { return pods, nil }); err != nil {
		f.t.Fatalf("take pods: %v", err)
	}
	f.pass.input.CachedPods = list
}

func TestTendSlicesAnswersChecksAfterAnEngineError(t *testing.T) {
	pod := gatedPod("pod", "static-slice", true)
	f := newAnswerFixture(t, nil, pod, checkWorkload("wl", true, kueue.CheckStatePending, pod))
	f.takenPods(pod)
	engineErr := errors.New("create pod for Instance 2: quota exceeded")
	f.pass.err = engineErr
	if _, err := f.pass.tendSlices(context.Background()); err != nil {
		t.Fatalf("tendSlices: %v", err)
	}
	if got := f.state("wl"); got.State != kueue.CheckStateReady {
		t.Fatalf("check after a failed engine pass = %+v, want Ready", got)
	}
	if !errors.Is(f.pass.err, engineErr) {
		t.Fatalf("pass error = %v, want the engine's error kept", f.pass.err)
	}
}

// A Workload recreated between two pod lookups can need its own admission answer.
func TestAnswerChecksOfAnswersARecreatedWorkloadWithTheSameName(test *testing.T) {
	first := gatedPod("first", "slice-a", true)
	second := gatedPod("second", "slice-b", true)
	group := checkWorkload("group", true, kueue.CheckStatePending, first, second)
	replacement := group.DeepCopy()
	replacement.UID = "replacement-group"
	fixture := newAnswerFixture(test, nil, group)
	// The cache can deliver a new object with the same name after the first status write.
	fixture.c = interceptor.NewClient(fixture.c.(client.WithWatch), interceptor.Funcs{
		SubResourceApply: func(requestContext context.Context, writer client.Client, subresource string, configuration runtime.ApplyConfiguration, options ...client.SubResourceApplyOption) error {
			if failure := writer.SubResource(subresource).Apply(requestContext, configuration, options...); failure != nil {
				return failure
			}
			if *fixture.applies != 1 {
				return nil
			}
			if failure := writer.Delete(requestContext, group); failure != nil {
				return failure
			}
			return writer.Create(requestContext, replacement)
		},
	})
	sliceCheckCase{
		pods:  []*corev1.Pod{first, second},
		order: "read checks, find uid-first, write group, find uid-second, write group",
	}.check(test, fixture)
	if state := fixture.state(group.Name); state.State != kueue.CheckStateReady {
		test.Errorf("replacement Workload check is %s, want Ready", state.State)
	}
}

func TestTendSlicesReportsAnswerFailuresAndConflicts(t *testing.T) {
	pod := gatedPod("pod", "static-slice", true)
	f := newAnswerFixture(t, errors.New("apiserver unavailable"), pod, checkWorkload("wl", true, kueue.CheckStatePending, pod))
	f.takenPods(pod)
	if _, err := f.pass.tendSlices(context.Background()); err != nil {
		t.Fatalf("tendSlices: %v", err)
	}
	if f.pass.err == nil || !strings.Contains(f.pass.err.Error(), "answer TPU slice admission checks") {
		t.Fatalf("pass error = %v, want the answer's failure", f.pass.err)
	}

	f = newAnswerFixture(t, apierrors.NewConflict(kueue.Resource("workloads"), "wl", nil), pod, checkWorkload("wl", true, kueue.CheckStatePending, pod))
	f.takenPods(pod)
	if _, err := f.pass.tendSlices(context.Background()); err != nil {
		t.Fatalf("tendSlices: %v", err)
	}
	if f.pass.err != nil || !f.pass.result.Requeue {
		t.Fatalf("after a conflict: result %+v, error %v; want a requeue and no error", f.pass.result, f.pass.err)
	}
}

// A pod created before its slice whose Workload lost its quota after its
// check turned Ready would be admitted the moment quota returns, onto a
// slice OME has released: the check goes back to Pending.
func TestAnswerChecksOfResetsAReadyCheckWithoutQuota(t *testing.T) {
	pod := gatedPod("pod", "static-slice", true)
	pod.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
	sliceFirst := gatedPod("slice-first", "static-slice", true)
	f := newAnswerFixture(t, nil, pod, sliceFirst,
		checkWorkload("wl", false, kueue.CheckStateReady, pod),
		checkWorkload("wl-slice-first", false, kueue.CheckStateReady, sliceFirst))
	if _, err := f.answer(pod, sliceFirst); err != nil {
		t.Fatalf("answerChecksOf: %v", err)
	}
	if got := f.state("wl"); got.State != kueue.CheckStatePending {
		t.Fatalf("check without quota = %+v, want Pending", got)
	}
	if got := f.state("wl-slice-first"); got.State != kueue.CheckStateReady {
		t.Fatalf("check of a pod created on its slice = %+v, want it left Ready", got)
	}
}

// Only an ungated pod created before its slice that no node has taken waits
// on the pass to provision its slice; a bound pod's slice exists, and losing
// it is the lost-slice recovery's job.
func TestAwaitsSliceProvisioning(t *testing.T) {
	after := func(gated bool, node string) *corev1.Pod {
		pod := gatedPod("p", "slice-a", gated)
		pod.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
		pod.Spec.NodeName = node
		return pod
	}
	for _, tc := range []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{name: "ungated and unbound", pod: after(false, ""), want: true},
		{name: "ungated and bound", pod: after(false, "node-a")},
		{name: "gated", pod: after(true, "")},
		{name: "created after its slice", pod: gatedPod("p", "slice-a", false)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := awaitsSliceProvisioning(tc.pod); got != tc.want {
				t.Fatalf("awaitsSliceProvisioning = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestProvisionDeadline(t *testing.T) {
	reserved := time.Date(2026, 11, 20, 8, 0, 0, 0, time.UTC)
	d := sliceadmission.Decision{Reserved: true, ReservedSince: reserved}
	pending := sliceprovision.CheckAnswer{State: sliceprovision.CheckPending, Message: "slice s-0 is ACTIVATING"}
	for _, tc := range []struct {
		name         string
		a            sliceprovision.CheckAnswer
		timeout      time.Duration
		now          time.Time
		want         sliceprovision.CheckState
		wantDeadline time.Duration
		message      string
	}{
		{name: "no timeout", a: pending, now: reserved.Add(time.Hour), want: sliceprovision.CheckPending},
		{name: "within the timeout", a: pending, timeout: 20 * time.Minute, now: reserved.Add(5 * time.Minute), want: sliceprovision.CheckPending, wantDeadline: 15 * time.Minute},
		{name: "past the timeout", a: pending, timeout: 20 * time.Minute, now: reserved.Add(21 * time.Minute), want: sliceprovision.CheckRetry,
			message: "TPU slice was not ready within 20m0s of the quota reservation: slice s-0 is ACTIVATING"},
		{name: "ready in time", a: sliceprovision.CheckAnswer{State: sliceprovision.CheckReady}, timeout: 20 * time.Minute, now: reserved.Add(21 * time.Minute), want: sliceprovision.CheckReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, deadline := provisionDeadline(tc.a, d, tc.timeout, tc.now)
			if got.State != tc.want || deadline != tc.wantDeadline {
				t.Fatalf("provisionDeadline = %+v, deadline in %v; want %s, deadline in %v", got, deadline, tc.want, tc.wantDeadline)
			}
			if tc.message != "" && got.Message != tc.message {
				t.Fatalf("message = %q, want %q", got.Message, tc.message)
			}
		})
	}
}

// An ungated pod that fills a slice asks OME to create that slice before a node can take the pod.
func TestAnswerChecksOfCreatesTheSliceForAnUngatedPod(test *testing.T) {
	pod := gatedPod("direct", "slice-a", false)
	pod.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
		sliceKeyAccelerator: "tpu-a", sliceKeyProvision: sliceValueProvision,
	}}}
	fixture := newAnswerFixture(test, nil, node)
	fixture.useProvisionedPods(time.Unix(1000, 0).UTC(), pod)
	template := optedInIR(fixture.pass.ir.Name, fixture.pass.ir.Namespace, 1).Spec.Runners[0].Template
	fixture.pass.input.DesiredSpec.PodSpec = &template.Spec
	sliceCheckCase{pods: []*corev1.Pod{pod}, order: "read nodes"}.check(test, fixture)
	name := pod.Spec.NodeSelector[sliceKeySlice]
	created := getSlice(test, fixture.c, name)
	if created == nil || created.GetLabels()[sliceprovision.LabelOwnerUID] != string(fixture.pass.ir.UID) {
		test.Errorf("want slice %s owned by replica %s, got %v", name, fixture.pass.ir.Name, created)
	}
}

// Kueue resets the check to Pending when it evicts the Workload.
// OME leaves Retry in place so it neither cancels the request nor asks for it twice.
func TestAnswerChecksOfLeavesARetryAlone(t *testing.T) {
	pod := gatedPod("pod", "static-slice", true)
	f := newAnswerFixture(t, nil, pod, checkWorkload("wl", true, kueue.CheckStateRetry, pod))
	if _, err := f.answer(pod); err != nil {
		t.Fatalf("answerChecksOf: %v", err)
	}
	if got := f.state("wl"); got.State != kueue.CheckStateRetry || *f.applies != 0 {
		t.Fatalf("check = %+v after %d writes, want Retry left alone", got, *f.applies)
	}
}

// One Workload whose answer fails does not keep the pass from answering the
// others; the failure is still reported.
func TestAnswerChecksOfAnswersEveryWorkloadDespiteAFailure(t *testing.T) {
	a, b := gatedPod("a", "static-slice", true), gatedPod("b", "static-slice", true)
	f := newAnswerFixture(t, errors.New("apiserver unavailable"), a, b, checkWorkload("wl-a", true, kueue.CheckStatePending, a), checkWorkload("wl-b", true, kueue.CheckStatePending, b))
	if _, err := f.answer(a, b); err == nil || !strings.Contains(err.Error(), "apiserver unavailable") {
		t.Fatalf("answerChecksOf = %v, want the write failure", err)
	}
	if *f.applies != 2 {
		t.Fatalf("writes = %d, want one per Workload", *f.applies)
	}
}

type sliceCheckCalls struct {
	order    []string
	failures map[string]error
}

// record keeps failed attempts in the same order as successful calls.
func (calls *sliceCheckCalls) record(action string) error {
	calls.order = append(calls.order, action)
	return calls.failures[action]
}

// list records which pod the controller looks up and when it consults the provisioner.
func (calls *sliceCheckCalls) list(requestContext context.Context, reader client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
	var action string
	switch list.(type) {
	case *kueue.AdmissionCheckList:
		action = "read checks"
	case *kueue.WorkloadList:
		listOptions := (&client.ListOptions{}).ApplyOptions(options)
		podIdentifier, _ := listOptions.FieldSelector.RequiresExactMatch(sliceadmission.WorkloadOwnerPodUIDIndex)
		action = "find " + podIdentifier
	case *corev1.NodeList:
		action = "read nodes"
	}
	if answerError := calls.record(action); answerError != nil {
		return answerError
	}
	return reader.List(requestContext, list, options...)
}

// apply records the Workload that receives each attempted status write.
func (calls *sliceCheckCalls) apply(requestContext context.Context, writer client.Client, subresource string, configuration runtime.ApplyConfiguration, options ...client.SubResourceApplyOption) error {
	name := *configuration.(*kueueapply.WorkloadApplyConfiguration).Name
	if answerError := calls.record("write " + name); answerError != nil {
		return answerError
	}
	return writer.SubResource(subresource).Apply(requestContext, configuration, options...)
}

type sliceCheckCase struct {
	name            string
	pods            []*corev1.Pod
	otherController bool
	failures        map[string]error
	order           string
	result          checkAnswers
	errorText       string
	causes          []error
}

// check compares the reads and writes as well as the result delivered to the replica controller.
func (testCase sliceCheckCase) check(test *testing.T, fixture answerFixture) {
	test.Helper()
	calls := &sliceCheckCalls{failures: testCase.failures}
	recordingClient := interceptor.NewClient(fixture.c.(client.WithWatch), interceptor.Funcs{List: calls.list, SubResourceApply: calls.apply})
	fixture.pass.reconciler.Client = recordingClient
	fixture.pass.reconciler.sliceChecks.Reader = recordingClient
	if testCase.otherController {
		fixture.pass.reconciler.sliceChecks.ControllerName = "example.com/other"
	}
	if fixture.pass.slices != nil {
		fixture.pass.slices.placer = sliceprovision.NewPlacer(fixture.pass.slices.p, recordingClient, nil, nil)
	}
	got, answerError := fixture.pass.answerChecksOf(test.Context(), testCase.pods)
	if got != testCase.result || (answerError != nil) != (testCase.errorText != "") || answerError != nil && answerError.Error() != testCase.errorText {
		test.Errorf("got %+v and %v, want %+v and %q", got, answerError, testCase.result, testCase.errorText)
	}
	for _, failure := range testCase.failures {
		if errors.Is(answerError, failure) != slices.Contains(testCase.causes, failure) {
			test.Errorf("unexpected cause %q in error %v, want causes %v", failure, answerError, testCase.causes)
		}
	}
	if order := strings.Join(calls.order, ", "); order != testCase.order {
		test.Errorf("calls = %q, want %q", order, testCase.order)
	}
}

// TestAnswerChecksOfReadsWorkloadsInPodOrder checks which pods cause reads and which pod answers a shared Workload.
func TestAnswerChecksOfReadsWorkloadsInPodOrder(test *testing.T) {
	first, member, next := gatedPod("first", "a", true), gatedPod("member", "b", true), gatedPod("next", "c", true)
	old := first.DeepCopy()
	old.UID = "earlier-pod"
	deleting, succeeded, failed := first.DeepCopy(), first.DeepCopy(), first.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{}
	succeeded.Status.Phase = corev1.PodSucceeded
	failed.Status.Phase = corev1.PodFailed
	failed.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	bound := gatedPod("bound", "a", false)
	bound.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
	bound.Spec.NodeName = "node-a"
	writeError := errors.New("write refused")
	for _, testCase := range []sliceCheckCase{
		{name: "empty pass"},
		{name: "no slice selected", pods: []*corev1.Pod{gatedPod("pod", "", true)}},
		{name: "deleting pod", pods: []*corev1.Pod{deleting}},
		{name: "succeeded pod", pods: []*corev1.Pod{succeeded}},
		{name: "failed pod still reports ready", pods: []*corev1.Pod{failed}},
		{name: "ungated pods", pods: []*corev1.Pod{gatedPod("pod", "a", false), bound}},
		{name: "an empty check list is read once", pods: []*corev1.Pod{first, next}, otherController: true, order: "read checks"},
		{name: "a replaced pod cannot answer for its successor", pods: []*corev1.Pod{old, first},
			order: "read checks, find earlier-pod, find uid-first, write group"},
		{name: "a failed group answer is tried once and the next workload still runs", pods: []*corev1.Pod{first, member, next},
			failures: map[string]error{"write group": writeError}, order: "read checks, find uid-first, write group, find uid-member, find uid-next, write next",
			errorText: "set check slice-check of workload ns/group to Ready: write refused", causes: []error{writeError}},
		{name: "two refused writes report both workloads in pod order", pods: []*corev1.Pod{next, first},
			failures:  map[string]error{"write next": writeError, "write group": writeError},
			order:     "read checks, find uid-next, write next, find uid-first, write group",
			errorText: "set check slice-check of workload ns/next to Ready: write refused\nset check slice-check of workload ns/group to Ready: write refused",
			causes:    []error{writeError}},
	} {
		test.Run(testCase.name, func(test *testing.T) {
			testCase.check(test, newAnswerFixture(test, nil, checkWorkload("group", true, kueue.CheckStatePending, first, member),
				checkWorkload("next", true, kueue.CheckStatePending, next)))
		})
	}
}

// useProvisionedPods gives each pod its own planned slice and a template that selects a provision-only pool.
func (fixture answerFixture) useProvisionedPods(now time.Time, pods ...*corev1.Pod) {
	fixture.t.Helper()
	reconciler := fixture.pass.reconciler
	reconciler.sliceReader = fixture.c
	reconciler.TPUSliceProvisioning.AdmissionCheck = &controllerconfig.TPUSliceAdmissionCheck{ProvisionTimeout: "1m"}
	fixture.pass.ir.UID = "replica"
	provisioner, answerError := reconciler.sliceProvisioner(fixture.pass.ir)
	if answerError != nil {
		fixture.t.Fatal(answerError)
	}
	fixture.pass.slices = &slicePass{p: provisioner}
	fixture.pass.input.Clock = clocktesting.NewFakeClock(now)
	fixture.pass.input.DesiredSpec.PodSpec = &corev1.PodSpec{NodeSelector: map[string]string{sliceKeyAccelerator: "tpu-a", sliceKeyTopology: "2x2x1"}}
	for index, pod := range pods {
		pod.Labels = map[string]string{query.LabelInstanceIdx: strconv.Itoa(index)}
		pod.Spec.NodeSelector[sliceKeySlice] = provisioner.Name(sliceprovision.Slot{Instance: int32(index)})
		fixture.pass.plan.Instances = append(fixture.pass.plan.Instances, workloadtypes.InstancePlan{Index: int32(index),
			Runners: []workloadtypes.RunnerPlan{{Name: workloadtypes.RunnerDefault, Size: 1}}})
	}
}

// TestAnswerChecksOfReturnsResultsInPodOrder checks the earliest retry time and which failures end the pass.
func TestAnswerChecksOfReturnsResultsInPodOrder(test *testing.T) {
	now := time.Unix(1000, 0).UTC()
	direct := gatedPod("direct", "a", false)
	direct.Annotations = map[string]string{sliceprovision.AnnotationAfterQuota: "true"}
	deleting := direct.DeepCopy()
	deleting.DeletionTimestamp = &metav1.Time{}
	first, soon, last := gatedPod("first", "a", true), gatedPod("soon", "b", true), gatedPod("last", "c", true)
	external := gatedPod("external", "static", true)
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
		sliceKeyAccelerator: "tpu-a", sliceKeyProvision: sliceValueProvision,
	}}}
	reserved := func(pod *corev1.Pod, age time.Duration) *kueue.Workload {
		workload := checkWorkload(pod.Name, true, kueue.CheckStatePending, pod)
		workload.Status.Conditions[0].LastTransitionTime = metav1.NewTime(now.Add(-age))
		return workload
	}
	readError, writeError := errors.New("read refused"), errors.New("write refused")
	checkError := errors.New("checks unavailable")
	conflict := apierrors.NewConflict(kueue.Resource("workloads"), "soon", nil)
	for _, testCase := range []sliceCheckCase{
		{name: "a deleting pod never provisions its slice", pods: []*corev1.Pod{deleting}},
		{name: "direct provisioning needs no workload", pods: []*corev1.Pod{direct, external},
			order: "read nodes, read checks, find uid-external, write external"},
		{name: "direct provisioning still runs without check names", pods: []*corev1.Pod{external, direct},
			otherController: true, order: "read checks, read nodes"},
		{name: "answer failures are returned in pod order", pods: []*corev1.Pod{direct, external, direct},
			failures:  map[string]error{"read nodes": readError, "write external": writeError},
			order:     "read nodes, read checks, find uid-external, write external, read nodes",
			errorText: "list provision-only nodes: read refused\nset check slice-check of workload ns/external to Ready: write refused\nlist provision-only nodes: read refused",
			causes:    []error{readError, writeError}},
		{name: "a check list failure replaces earlier errors and stops later pods", pods: []*corev1.Pod{direct, first, external},
			failures: map[string]error{"read nodes": readError, "read checks": checkError},
			order:    "read nodes, read checks", errorText: "list admission checks: checks unavailable", causes: []error{checkError}},
		{name: "the earliest deadline and any conflict survive later answers", pods: []*corev1.Pod{first, soon, last, external},
			failures: map[string]error{"write soon": conflict, "write last": writeError},
			order:    "read checks, find uid-first, read nodes, write first, find uid-soon, write soon, find uid-last, write last, find uid-external, write external",
			result:   checkAnswers{requeue: true, deadline: 20 * time.Second}, errorText: "set check slice-check of workload ns/last to Pending: write refused", causes: []error{writeError}},
		{name: "direct provisioning preserves a prior conflict and deadline", pods: []*corev1.Pod{soon, direct},
			failures: map[string]error{"write soon": conflict}, order: "read checks, find uid-soon, read nodes, write soon",
			result: checkAnswers{requeue: true, deadline: 20 * time.Second}},
		{name: "a failed write still supplies its deadline", pods: []*corev1.Pod{soon, first},
			failures: map[string]error{"write soon": writeError}, order: "read checks, find uid-soon, read nodes, write soon, find uid-first, write first",
			result: checkAnswers{deadline: 20 * time.Second}, errorText: "set check slice-check of workload ns/soon to Pending: write refused", causes: []error{writeError}},
		{name: "a workload read failure discards prior results and stops later pods", pods: []*corev1.Pod{first, soon, last, external, direct},
			failures:  map[string]error{"write soon": conflict, "write last": writeError, "find uid-external": readError},
			order:     "read checks, find uid-first, read nodes, write first, find uid-soon, write soon, find uid-last, write last, find uid-external",
			errorText: "list the workloads of pod ns/external: read refused", causes: []error{readError}},
	} {
		test.Run(testCase.name, func(test *testing.T) {
			fixture := newAnswerFixture(test, nil, node, reserved(first, 10*time.Second), reserved(soon, 40*time.Second), reserved(last, 20*time.Second), reserved(external, 0))
			fixture.useProvisionedPods(now, direct, first, soon, last, deleting)
			testCase.check(test, fixture)
		})
	}
}
