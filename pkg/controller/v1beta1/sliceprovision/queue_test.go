package sliceprovision

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// fakeQueue is a Queue that governs every Instance when governs is set and
// reads each slot's queue state from slots.
type fakeQueue struct {
	governs bool
	err     error
	slots   map[Slot]SlotQueue
}

func (q fakeQueue) Governs(context.Context, workload.ReconcileInput, workload.ComponentPlan, workload.InstancePlan) (bool, error) {
	return q.governs, q.err
}

func (q fakeQueue) Slot(s Slot) SlotQueue { return q.slots[s] }

// afterQuota marks pod as created before its slice, and gates it when gated
// is set.
func afterQuota(pod *corev1.Pod, gated bool) *corev1.Pod {
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[AnnotationAfterQuota] = "true"
	if gated {
		pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
	}
	return pod
}

func confineOne(t *testing.T, pl *Placer, input workload.ReconcileInput, inst workload.InstancePlan, ordinal int32) (map[string]string, map[string]string, bool) {
	t.Helper()
	selector, annotations, ready, err := pl.Confine(context.Background(), input, workload.ComponentPlan{}, inst, workload.RunnerPlan{Name: workload.RunnerDefault}, ordinal)
	if err != nil {
		t.Fatalf("Confine: %v", err)
	}
	return selector, annotations, ready
}

func TestConfineSelectsTheSlotByNameWithoutTouchingSlices(t *testing.T) {
	var reads int
	f := provisioning(t)
	f.slices = fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			reads++
			return c.Get(ctx, key, obj, opts...)
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			reads++
			return c.Create(ctx, obj, opts...)
		},
	}).Build()
	f.p = newProvisioner(t, f.slices, testOwner)
	input := placerInput(podSpec("tpu-a", "2x2x1", 4), nil)

	selector, annotations, ready := confineOne(t, f.placer(), input, singlePod(2), 1)
	if !ready {
		t.Fatal("Confine withheld a pod of a valid demand")
	}
	if diff := cmp.Diff(map[string]string{keySlice: f.p.Name(Slot{Instance: 2, Ordinal: 1})}, selector); diff != "" {
		t.Fatalf("selector mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(map[string]string{AnnotationAfterQuota: "true"}, annotations); diff != "" {
		t.Fatalf("annotations mismatch (-want +got):\n%s", diff)
	}
	if reads != 0 {
		t.Fatalf("Confine read or wrote slices %d times, want none", reads)
	}

	static := newPlacerFixture(t, node("node-a", map[string]string{keyAccelerator: "tpu-a"}))
	if selector, annotations, ready := confineOne(t, static.placer(), input, singlePod(0), 0); !ready || selector != nil || annotations != nil {
		t.Fatalf("Confine on a static pool = %v, %v, %v; want the pod created unconfined", selector, annotations, ready)
	}
}

func TestConfineWithholdsInvalidDemandLikePlace(t *testing.T) {
	f := provisioning(t)
	input := placerInput(podSpec("tpu-a", "2x2x2", 4), nil)
	pl := f.placer()
	for range 2 {
		if _, _, ready := confineOne(t, pl, input, singlePod(0), 0); ready {
			t.Fatal("Confine let a pod that cannot fill a slice be created")
		}
	}
	if got := f.events(); len(got) != 1 || !strings.Contains(got[0], string(EventReasonSliceDemandInvalid)) {
		t.Fatalf("events = %v, want one %s warning", got, EventReasonSliceDemandInvalid)
	}
}

func TestQueuedFollowsTheQueue(t *testing.T) {
	f := provisioning(t)
	input := placerInput(podSpec("tpu-a", "2x2x1", 4), nil)
	queued := func(pl *Placer) (bool, error) {
		return pl.Queued(context.Background(), input, workload.ComponentPlan{}, singlePod(0))
	}
	if got, err := queued(f.placer()); got || err != nil {
		t.Fatalf("Queued without a queue = %v, %v; want false", got, err)
	}
	pl := f.placer()
	pl.SetQueue(fakeQueue{governs: true})
	if got, err := queued(pl); !got || err != nil {
		t.Fatalf("Queued under a governing queue = %v, %v; want true", got, err)
	}
	boom := errors.New("read local queue")
	pl.SetQueue(fakeQueue{err: boom})
	if _, err := queued(pl); !errors.Is(err, boom) {
		t.Fatalf("Queued = %v, want the queue's error", err)
	}
}

func TestPendingForAQueuedInstance(t *testing.T) {
	f := provisioning(t)
	pl := f.placer()
	pl.SetQueue(fakeQueue{governs: true})
	if reason, held := pending(t, pl, placerInput(podSpec("tpu-a", "2x2x1", 4), nil), singlePod(0), 0); held {
		t.Fatalf("Pending = %q for a queued Instance, want nothing withheld: its pods are created before the slice", reason)
	}
	if reason, held := pending(t, pl, placerInput(podSpec("tpu-a", "2x2x2", 4), nil), singlePod(0), 0); !held || !strings.Contains(reason, "2x2x2") {
		t.Fatalf("Pending = %q, %v; want an invalid demand withheld", reason, held)
	}
}

func TestAnswerWaitsForQuotaWithoutProvisioning(t *testing.T) {
	f := provisioning(t)
	pl := f.placer()
	pl.SetQueue(fakeQueue{governs: true, slots: map[Slot]SlotQueue{{}: {AfterQuota: true}}})
	if a := answer(t, pl, placerInput(podSpec("tpu-a", "2x2x1", 4), nil), singlePod(0), 0); a.State != CheckPending {
		t.Fatalf("Answer for a slot without quota = %+v, want Pending", a)
	}
	if held, err := f.p.Holds(context.Background()); err != nil || held {
		t.Fatalf("Holds = %v, %v; want no slice for a slot without quota", held, err)
	}

	pl = f.placer()
	pl.SetQueue(fakeQueue{governs: true, slots: map[Slot]SlotQueue{{}: {AfterQuota: true, Reserved: true}}})
	answer(t, pl, placerInput(podSpec("tpu-a", "2x2x1", 4), nil), singlePod(0), 0)
	if _, found := getSlice(t, f.slices, f.p.Name(Slot{})); !found {
		t.Fatal("Answer did not provision the slice of a slot with quota")
	}
}

// A slot whose pods wait for quota keeps its slice until Kueue has declined
// the quota, so a rebuilt or recreated Instance that Kueue admits at once
// reuses its ready slice.
func TestPlacerSweepFollowsTheQuotaOfAfterQuotaSlots(t *testing.T) {
	for _, tc := range []struct {
		name     string
		reserved bool
		declined bool
		kept     bool
	}{
		{name: "Kueue has not tried the Workload yet", kept: true},
		{name: "Kueue declined the quota", declined: true, kept: false},
		{name: "quota reserved", reserved: true, kept: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := provisioning(t)
			name := f.p.Name(Slot{})
			f.seed(t, stored(t, f.p, demand(t, "2x2x1"), Slot{}))
			f.own(afterQuota(onSlice("gated", name), true))
			input := placerInput(podSpec("tpu-a", "2x2x1", 4), nil)
			pl := f.placer()
			pl.SetQueue(fakeQueue{governs: true, slots: map[Slot]SlotQueue{{}: {AfterQuota: true, Reserved: tc.reserved, Declined: tc.declined}}})
			if err := pl.Sweep(context.Background(), input, workload.ComponentPlan{Instances: []workload.InstancePlan{singlePod(0)}}); err != nil {
				t.Fatalf("Sweep: %v", err)
			}
			if _, found := getSlice(t, f.slices, name); found != tc.kept {
				t.Fatalf("slice present = %v, want %v", found, tc.kept)
			}
		})
	}
}

func TestGatedAfterQuotaPodsHoldNoSlice(t *testing.T) {
	p := newProvisioner(t, newFakeClient(), testOwner)
	pods := []*corev1.Pod{
		afterQuota(onSlice("gated-after-quota", "s-queued"), true),
		afterQuota(onSlice("admitted-after-quota", "s-admitted"), false),
		func() *corev1.Pod {
			pod := onSlice("gated-slice-first", "s-slice-first")
			pod.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/admission"}}
			return pod
		}(),
	}
	want := map[string]struct{}{"s-admitted": {}, "s-slice-first": {}}
	if diff := cmp.Diff(want, p.Pinned(pods)); diff != "" {
		t.Errorf("slices the pods are confined to (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(want, p.Held(pods)); diff != "" {
		t.Errorf("Held mismatch (-want +got):\n%s", diff)
	}
}

func TestLostSparesGatedAfterQuotaPods(t *testing.T) {
	p := newProvisioner(t, newFakeClient(), testOwner)
	created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	gated := afterQuota(confined("gated", p.Name(Slot{}), created), true)
	lost, err := p.Lost(context.Background(), []*corev1.Pod{gated})
	if err != nil {
		t.Fatalf("Lost: %v", err)
	}
	if len(lost) != 0 {
		t.Fatalf("Lost = %v, want a gated pod waiting for its slice spared", lostPods(lost))
	}
}

// An ungated pod created before its slice that no node has taken yet never
// ran on the slice, so a missing or terminating slice is not lost under it:
// the pass provisions the slice again instead.
func TestLostSparesUnboundAfterQuotaPods(t *testing.T) {
	created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name  string
		slice func(p *Provisioner) []client.Object
	}{
		{name: "no slice", slice: func(*Provisioner) []client.Object { return nil }},
		{name: "a terminating slice", slice: func(p *Provisioner) []client.Object {
			return []client.Object{stored(t, p, demand(t, "2x2x1"), Slot{}, withPartitions("p-1"), withFinalizer, deleting)}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newProvisioner(t, newFakeClient(), testOwner)
			p = newProvisioner(t, newFakeClient(tc.slice(p)...), testOwner)
			unbound := afterQuota(confined("ungated", p.Name(Slot{}), created), false)
			lost, err := p.Lost(context.Background(), []*corev1.Pod{unbound})
			if err != nil {
				t.Fatalf("Lost: %v", err)
			}
			if len(lost) != 0 {
				t.Fatalf("Lost = %v, want an unbound pod spared", lostPods(lost))
			}
		})
	}
}

func TestLostUsesBindTimeForAfterQuotaPods(t *testing.T) {
	created := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	sliceAt, boundAt := created.Add(time.Minute), created.Add(2*time.Minute)
	scheduled := func(pod *corev1.Pod, at time.Time) *corev1.Pod {
		pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodScheduled, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(at)}}
		return pod
	}
	for _, tc := range []struct {
		name string
		pod  func(slice string) *corev1.Pod
		lost bool
	}{
		{name: "slice made before the pod was bound", pod: func(slice string) *corev1.Pod {
			return scheduled(afterQuota(confined("p", slice, created), false), boundAt)
		}},
		{name: "pod not bound yet", pod: func(slice string) *corev1.Pod {
			return afterQuota(confined("p", slice, created), false)
		}},
		{name: "slice made after the pod was bound", pod: func(slice string) *corev1.Pod {
			return scheduled(afterQuota(confined("p", slice, created), false), created.Add(30*time.Second))
		}, lost: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newProvisioner(t, newFakeClient(), testOwner)
			c := newFakeClient(stored(t, p, demand(t, "2x2x1"), Slot{}, withCreated(sliceAt), withPartitions("p-1")))
			p = newProvisioner(t, c, testOwner)
			lost, err := p.Lost(context.Background(), []*corev1.Pod{tc.pod(p.Name(Slot{}))})
			if err != nil {
				t.Fatalf("Lost: %v", err)
			}
			if got := len(lost) > 0; got != tc.lost {
				t.Fatalf("Lost = %v, want lost %v", lostPods(lost), tc.lost)
			}
		})
	}
}
