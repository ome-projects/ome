package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestADomainMoveWaitsForAGangThatIsGone: two domain moves are planned for
// one gang. Before each is journaled, the gang's InferenceService and the
// pods of its Instance are read on the lossless reader: a gang that is gone
// or being deleted, whose Instance has no pod, or a pod that does not wait
// for room (bound, being deleted, gated, nominated to a node, or not yet
// tried by the scheduler), gets no request, nor does a beneficiary that names
// no Instance. A gang whose pods all wait gets both.
func TestADomainMoveWaitsForAGangThatIsGone(t *testing.T) {
	gangPod := func(name, node string, edit ...func(*corev1.Pod)) *corev1.Pod {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "gang-engine-0-" + name, Finalizers: []string{"example.com/keep"},
			Labels: map[string]string{"ome.io/inferenceservice": "gang", "component": "engine", "ome.io/instance-index": "0"}}, Spec: corev1.PodSpec{NodeName: node},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable}}}}
		for _, e := range edit {
			e(pod)
		}
		return pod
	}
	gatedGangPod := func(name string) *corev1.Pod {
		return gangPod(name, "", func(p *corev1.Pod) { p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/quota"}} })
	}
	for _, tc := range []struct {
		name, beneficiary, want string
		objects                 []client.Object
		deleting, podDeleting   bool
	}{
		{name: "gone", beneficiary: "prod/gang/engine/0@target-zone", want: "BeneficiaryGone"},
		{name: "being deleted", beneficiary: "prod/gang/engine/0@target-zone", deleting: true, objects: []client.Object{gangPod("leader", "")}, want: "BeneficiaryGone"},
		{name: "no pod", beneficiary: "prod/gang/engine/0@target-zone", want: "BeneficiaryGone"},
		{name: "a pod bound", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""), gangPod("worker", "elsewhere")}, want: "BeneficiaryGone"},
		{name: "a pod being deleted", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""), gangPod("worker", "")}, podDeleting: true, want: "BeneficiaryGone"},
		{name: "a pod gated", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""), gatedGangPod("worker")}, want: "BeneficiaryGone"},
		{name: "a pod nominated", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""),
			gangPod("worker", "", func(p *corev1.Pod) { p.Status.NominatedNodeName = "elsewhere" })}, want: "BeneficiaryGone"},
		{name: "a pod not yet tried", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""),
			gangPod("worker", "", func(p *corev1.Pod) { p.Status.Conditions = nil })}, want: "BeneficiaryGone"},
		{name: "waiting", beneficiary: "prod/gang/engine/0@target-zone", objects: []client.Object{gangPod("leader", ""), gangPod("worker", "")}},
		{name: "beneficiary names no Instance", beneficiary: "prod/gang", want: "BeneficiaryInvalid"},
		{name: "no beneficiary", want: "BeneficiaryInvalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			d, cl, snap, moves, cfg, a := domainMovesFixture(t, "b")
			for i := range moves {
				moves[i].Beneficiary = tc.beneficiary
			}
			d.Policies = []policy.Policy{&stubPolicy{out: moves}}
			if tc.name != "gone" {
				owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "gang", UID: "gang-uid", Finalizers: []string{"example.com/keep"}}}
				createObject(t, cl.Client, owner)
				if tc.deleting {
					if err := cl.Client.Delete(ctx, owner); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, obj := range tc.objects {
				createObject(t, cl.Client, obj)
			}
			if tc.podDeleting {
				if err := cl.Client.Delete(ctx, tc.objects[1]); err != nil {
					t.Fatal(err)
				}
			}
			ownerReads, podLists := 0, 0
			d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*v1beta1.InferenceService); ok && key.Name == "gang" {
						ownerReads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					selector := (&client.ListOptions{}).ApplyOptions(opts).LabelSelector
					if _, ok := list.(*corev1.PodList); ok && selector != nil && selector.String() == "component=engine,ome.io/inferenceservice=gang,ome.io/instance-index=0" {
						podLists++
					}
					return c.List(ctx, list, opts...)
				},
			})
			_, decisions := d.Execute(ctx, snap, moves, cfg, a)
			entries := loadedJournal(t, cl.Client).Entries
			if tc.want != "" {
				if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != tc.want || cl.patches != 0 || len(entries) != 0 {
					t.Fatalf("move for the gang: %+v, %d writes, journal %+v; want it withheld %s with no intent", got, cl.patches, entries, tc.want)
				}
				return
			}
			if cl.patches != 2 || len(entries) != 2 {
				t.Fatalf("%d writes, journal %+v; want both moves requested", cl.patches, entries)
			}
			if ownerReads != 2 || podLists != 2 {
				t.Fatalf("%d reads of the gang's owner and %d lists of its pods, want one of each per write", ownerReads, podLists)
			}
		})
	}
}

// TestAGangThatBindsDuringABatchGetsNoSecondMove: two domain moves for one
// gang; a pod of the gang binds while the first request is written. The
// second move reads the gang again and waits. The control writes both.
func TestAGangThatBindsDuringABatchGetsNoSecondMove(t *testing.T) {
	for _, bind := range []bool{false, true} {
		t.Run(fmt.Sprintf("bind=%t", bind), func(t *testing.T) {
			d, cl, snap, moves, cfg, a := domainMovesFixture(t, "b")
			for i := range moves {
				moves[i].Beneficiary = "waiting/gang/engine/0@source-zone"
			}
			d.Policies = []policy.Policy{&stubPolicy{out: moves}}
			cl.beforePatch = func() {
				if bind && cl.patches == 1 {
					var pod corev1.Pod
					getObject(t, cl.Client, "waiting", "gang-engine-0-leader", &pod)
					pod.Spec.NodeName = "source"
					updateObject(t, cl.Client, &pod)
				}
			}
			_, decisions := d.Execute(context.Background(), snap, moves, cfg, a)
			second := decisionFor(t, decisions, "prod/b")
			if bind && (second.DispatchReason != "BeneficiaryGone" || cl.patches != 1) || !bind && cl.patches != 2 {
				t.Fatalf("second move %+v, %d writes; want it written only while the gang waits", second, cl.patches)
			}
		})
	}
}

// TestOnlyADomainMoveReadsItsBeneficiary: an evacuation that names a
// beneficiary is submitted without a read of that gang.
func TestOnlyADomainMoveReadsItsBeneficiary(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	evacuation := evacuations(d, moves)[0]
	evacuation.Beneficiary = "waiting/gang/engine/0@source-zone"
	reads := 0
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1beta1.InferenceService); ok && key.Name == "gang" {
			reads++
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	now := testNow
	d.Now = func() time.Time { return now }
	if got := decisionFor(t, clockedPass(t, d, cfg, a, &now, 0, evacuation), "prod/a"); got.DispatchStatus != "submitted" || reads != 0 {
		t.Fatalf("evacuation %+v, %d reads of its beneficiary; want submitted and none", got, reads)
	}
}

// TestAPreparedRequestIsDroppedWhenItsGangNoLongerWaits: a domain request is
// journaled and its write never attempted. Before the retry the gang's pod is
// bound. The retry reads the gang again, drops the request and writes
// nothing.
func TestAPreparedRequestIsDroppedWhenItsGangNoLongerWaits(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
	now := testNow
	d.Now = func() time.Time { return now }
	cl.failJournalAt = cl.journalWrites + 2
	clockedPass(t, d, cfg, a, &now, 0, moves[1])
	cl.failJournalAt = 0
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchPrepared || e.LastAttempt != nil || cl.patches != 0 {
		t.Fatalf("entry %+v after %d writes, want a prepared request never written", e, cl.patches)
	}
	var pod corev1.Pod
	getObject(t, cl.Client, "waiting", "gang-engine-0-leader", &pod)
	pod.Spec.NodeName = "elsewhere"
	updateObject(t, cl.Client, &pod)

	got := decisionFor(t, clockedPass(t, d, cfg, a, &now, time.Minute, moves[1]), "prod/b")
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if got.DispatchReason != "BeneficiaryGone" || cl.patches != 0 || len(j.Entries) != 0 {
		t.Fatalf("retry: %+v, %d writes, journal %+v; want the request dropped BeneficiaryGone and nothing written", got, cl.patches, j.Entries)
	}
}
