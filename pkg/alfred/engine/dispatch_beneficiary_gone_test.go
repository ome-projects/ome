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

// TestDomainMoveRequiresWaitingBeneficiary checks that each planned domain move
// re-reads its beneficiary's owner and Instance pods on the lossless reader
// before journaling, withholding the batch unless the beneficiary is valid and
// every pod is still waiting to schedule.
func TestDomainMoveRequiresWaitingBeneficiary(t *testing.T) {
	const validBeneficiary = "prod/gang/engine/0@target-zone"
	gangPod := func(name string) *corev1.Pod {
		return &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Namespace:  "prod",
				Name:       "gang-engine-0-" + name,
				Finalizers: []string{"example.com/keep"},
				Labels:     map[string]string{"ome.io/inferenceservice": "gang", "component": "engine", "ome.io/instance-index": "0"},
			},
			Status: corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{
				{Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable},
			}},
		}
	}
	for _, tc := range []struct {
		name          string
		beneficiary   string
		overrideEmpty bool
		noOwner       bool
		ownerDeleting bool
		noPods        bool
		editWorker    func(*corev1.Pod)
		deleteWorker  bool
		want          string
	}{
		{name: "gone", noOwner: true, noPods: true, want: "BeneficiaryGone"},
		{name: "being deleted", ownerDeleting: true, want: "BeneficiaryGone"},
		{name: "no pod", noPods: true, want: "BeneficiaryGone"},
		{name: "a pod bound", editWorker: func(p *corev1.Pod) { p.Spec.NodeName = "elsewhere" }, want: "BeneficiaryGone"},
		{name: "a pod being deleted", deleteWorker: true, want: "BeneficiaryGone"},
		{name: "a pod gated", editWorker: func(p *corev1.Pod) {
			p.Spec.SchedulingGates = []corev1.PodSchedulingGate{{Name: "example.com/quota"}}
		}, want: "BeneficiaryGone"},
		{name: "a pod nominated", editWorker: func(p *corev1.Pod) { p.Status.NominatedNodeName = "elsewhere" }, want: "BeneficiaryGone"},
		{name: "a pod not yet tried", editWorker: func(p *corev1.Pod) { p.Status.Conditions = nil }, want: "BeneficiaryGone"},
		{name: "waiting"},
		{name: "beneficiary names no Instance", beneficiary: "prod/gang", noPods: true, want: "BeneficiaryInvalid"},
		{name: "no beneficiary", overrideEmpty: true, noPods: true, want: "BeneficiaryInvalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			f := newDomainCase(t, "b")
			beneficiary := tc.beneficiary
			if beneficiary == "" && !tc.overrideEmpty {
				beneficiary = validBeneficiary
			}
			for i := range f.moves {
				f.moves[i].Beneficiary = beneficiary
			}
			f.d.Policies = []policy.Policy{&stubPolicy{out: f.moves}}
			if !tc.noOwner {
				owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "gang", UID: "gang-uid", Finalizers: []string{"example.com/keep"}}}
				createObject(t, f.cl.Client, owner)
				if tc.ownerDeleting {
					if err := f.cl.Client.Delete(ctx, owner); err != nil {
						t.Fatal(err)
					}
				}
			}
			if !tc.noPods {
				createObject(t, f.cl.Client, gangPod("leader"))
				worker := gangPod("worker")
				if tc.editWorker != nil {
					tc.editWorker(worker)
				}
				createObject(t, f.cl.Client, worker)
				if tc.deleteWorker {
					if err := f.cl.Client.Delete(ctx, worker); err != nil {
						t.Fatal(err)
					}
				}
			}
			snap := f.observe(t)
			ownerReads, podLists := 0, 0
			f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*v1beta1.InferenceService); ok && key.Namespace == "prod" && key.Name == "gang" {
						ownerReads++
					}
					return c.Get(ctx, key, obj, opts...)
				},
				List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					lo := (&client.ListOptions{}).ApplyOptions(opts)
					if _, ok := list.(*corev1.PodList); ok && lo.Namespace == "prod" && lo.LabelSelector != nil &&
						lo.LabelSelector.String() == "component=engine,ome.io/inferenceservice=gang,ome.io/instance-index=0" {
						podLists++
					}
					return c.List(ctx, list, opts...)
				},
			})
			_, decisions := f.d.Execute(ctx, snap, f.moves, f.cfg, f.leader)
			entries := loadedJournal(t, f.cl.Client).Entries
			if tc.want != "" {
				for _, workload := range []string{"prod/a", "prod/b"} {
					requireWithheld(t, decisionFor(t, decisions, workload), tc.want)
				}
				if f.cl.patches != 0 || len(entries) != 0 {
					t.Fatalf("%d writes, journal %+v; want no intent", f.cl.patches, entries)
				}
				return
			}
			if f.cl.patches != 2 || len(entries) != 2 {
				t.Fatalf("%d writes, journal %+v; want both moves requested", f.cl.patches, entries)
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
			f := newDomainCase(t, "b")
			f.cl.beforePatch = func() {
				if bind && f.cl.patches == 1 {
					var pod corev1.Pod
					getObject(t, f.cl.Client, "waiting", "gang-engine-0-leader", &pod)
					pod.Spec.NodeName = "source"
					updateObject(t, f.cl.Client, &pod)
				}
			}
			_, decisions := f.d.Execute(context.Background(), f.observe(t), f.moves, f.cfg, f.leader)
			second := decisionFor(t, decisions, "prod/b")
			if bind && (second.DispatchReason != "BeneficiaryGone" || f.cl.patches != 1) || !bind && f.cl.patches != 2 {
				t.Fatalf("second move %+v, %d writes; want it written only while the gang waits", second, f.cl.patches)
			}
		})
	}
}

// TestOnlyADomainMoveReadsItsBeneficiary: an evacuation that names a
// beneficiary is submitted without a read of that gang.
func TestOnlyADomainMoveReadsItsBeneficiary(t *testing.T) {
	f := newDomainCase(t)
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[0], policy.ReasonNodeMaintenance)
	evacuation.Beneficiary = "waiting/gang/engine/0@source-zone"
	reads := 0
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*v1beta1.InferenceService); ok && key.Namespace == "waiting" && key.Name == "gang" {
			reads++
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	if got := decisionFor(t, f.runPlanAt(t, 0, evacuation), "prod/a"); got.DispatchStatus != "submitted" || reads != 0 {
		t.Fatalf("evacuation %+v, %d reads of its beneficiary; want submitted and none", got, reads)
	}
}

// TestAPreparedRequestIsDroppedWhenItsGangNoLongerWaits: a domain request is
// journaled and its write never attempted. Before the retry the gang's pod is
// bound. The retry reads the gang again, drops the request and writes
// nothing.
func TestAPreparedRequestIsDroppedWhenItsGangNoLongerWaits(t *testing.T) {
	f := newDomainCase(t, "b")
	f.cl.failAttemptWrite()
	f.runPlanAt(t, 0, f.moves[1])
	f.cl.clearFaults()
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared || e.LastAttempt != nil || f.cl.patches != 0 {
		t.Fatalf("entry %+v after %d writes, want a prepared request never written", e, f.cl.patches)
	}
	var pod corev1.Pod
	getObject(t, f.cl.Client, "waiting", "gang-engine-0-leader", &pod)
	pod.Spec.NodeName = "elsewhere"
	updateObject(t, f.cl.Client, &pod)

	got := decisionFor(t, f.runPlanAt(t, time.Minute, f.moves[1]), "prod/b")
	_, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if got.DispatchReason != "BeneficiaryGone" || f.cl.patches != 0 || len(j.Entries) != 0 {
		t.Fatalf("retry: %+v, %d writes, journal %+v; want the request dropped BeneficiaryGone and nothing written", got, f.cl.patches, j.Entries)
	}
}
