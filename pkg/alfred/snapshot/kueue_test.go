package snapshot

import (
	"context"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/constants"
)

// quota is one resource's quota; empty borrowing or lending means no limit.
func quota(name corev1.ResourceName, nominal, borrowing, lending string) kueue.ResourceQuota {
	q := kueue.ResourceQuota{Name: name, NominalQuota: resource.MustParse(nominal)}
	if borrowing != "" {
		v := resource.MustParse(borrowing)
		q.BorrowingLimit = &v
	}
	if lending != "" {
		v := resource.MustParse(lending)
		q.LendingLimit = &v
	}
	return q
}

func flavor(name string, resources ...kueue.ResourceQuota) kueue.FlavorQuotas {
	return kueue.FlavorQuotas{Name: kueue.ResourceFlavorReference(name), Resources: resources}
}

func groups(flavors ...kueue.FlavorQuotas) []kueue.ResourceGroup {
	if len(flavors) == 0 {
		return nil
	}
	covered := map[corev1.ResourceName]bool{}
	var names []corev1.ResourceName
	for _, f := range flavors {
		for _, r := range f.Resources {
			if !covered[r.Name] {
				covered[r.Name] = true
				names = append(names, r.Name)
			}
		}
	}
	return []kueue.ResourceGroup{{CoveredResources: names, Flavors: flavors}}
}

func clusterQueue(name, cohort string, flavors ...kueue.FlavorQuotas) kueue.ClusterQueue {
	return kueue.ClusterQueue{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       kueue.ClusterQueueSpec{CohortName: kueue.CohortReference(cohort), ResourceGroups: groups(flavors...)},
		Status: kueue.ClusterQueueStatus{Conditions: []metav1.Condition{
			{Type: kueue.ClusterQueueActive, Status: metav1.ConditionTrue, Reason: "Ready"},
		}},
	}
}

func cohort(name, parent string, flavors ...kueue.FlavorQuotas) kueue.Cohort {
	return kueue.Cohort{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       kueue.CohortSpec{ParentName: kueue.CohortReference(parent), ResourceGroups: groups(flavors...)},
	}
}

// reserving sets the queue's reserved quota of one resource in one flavor.
func reserving(cq kueue.ClusterQueue, flavor string, name corev1.ResourceName, total string) kueue.ClusterQueue {
	cq.Status.FlavorsReservation = append(cq.Status.FlavorsReservation, kueue.FlavorUsage{
		Name:      kueue.ResourceFlavorReference(flavor),
		Resources: []kueue.ResourceUsage{{Name: name, Total: resource.MustParse(total)}},
	})
	return cq
}

type available map[string]map[kueue.ResourceFlavorReference]int64

// TestKueueAvailableMirrorsKueue replays the cases of Kueue's own TestAvailable
// (pkg/cache/scheduler/resource_test.go, v0.19), with usage added, and checks
// the same results, in millicores.
func TestKueueAvailableMirrorsKueue(t *testing.T) {
	const cpu = corev1.ResourceCPU
	red := func(nominal, borrowing, lending string) kueue.FlavorQuotas {
		return flavor("red", quota(cpu, nominal, borrowing, lending))
	}
	tests := []struct {
		name    string
		cohorts []kueue.Cohort
		queues  []kueue.ClusterQueue
		want    available
	}{
		{
			name: "base cqs",
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq1", "", red("0", "", "")), "red", cpu, "1"),
				reserving(reserving(clusterQueue("cq2", "", red("5", "", ""), flavor("blue", quota(cpu, "10", "", ""))),
					"red", cpu, "2500m"), "blue", cpu, "1"),
			},
			want: available{"cq1": {"red": 0}, "cq2": {"red": 2_500, "blue": 9_000}},
		},
		{
			name:    "cqs with cohort",
			cohorts: []kueue.Cohort{cohort("cohort", "", red("10", "", ""))},
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq1", "cohort", red("10", "", "")), "red", cpu, "1"),
				reserving(clusterQueue("cq2", "cohort", red("10", "", "9")), "red", cpu, "500m"),
			},
			want: available{"cq1": {"red": 28_000}, "cq2": {"red": 28_500}},
		},
		{
			name:    "cq borrows from cohort",
			cohorts: []kueue.Cohort{cohort("cohort", "", red("10", "", ""))},
			queues:  []kueue.ClusterQueue{reserving(clusterQueue("cq1", "cohort", red("10", "", "")), "red", cpu, "11")},
			want:    available{"cq1": {"red": 9_000}},
		},
		{
			name:    "cq oversubscription spills into cohort",
			cohorts: []kueue.Cohort{cohort("cohort", "", red("10", "", ""))},
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq1", "cohort", red("10", "", "")), "red", cpu, "31"),
				clusterQueue("cq2", "cohort", red("10", "0", "0")),
			},
			want: available{"cq1": {"red": 0}, "cq2": {"red": 0}},
		},
		{
			name:    "lending and borrowing limits respected",
			cohorts: []kueue.Cohort{cohort("cohort", "", red("10", "", ""))},
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq1", "cohort", red("10", "", "")), "red", cpu, "20"),
				reserving(clusterQueue("cq2", "cohort", red("10", "2", "")), "red", cpu, "10"),
				reserving(clusterQueue("cq3", "cohort", red("10", "", "5")), "red", cpu, "6"),
			},
			want: available{"cq1": {"red": 4_000}, "cq2": {"red": 2_000}, "cq3": {"red": 4_000}},
		},
		{
			name: "hierarchical cohort",
			cohorts: []kueue.Cohort{
				cohort("root", ""),
				cohort("left", "root", red("10", "", "")),
				cohort("right", "root", red("10", "", "")),
			},
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq1", "left", red("10", "", "")), "red", cpu, "10"),
				reserving(clusterQueue("cq2", "right", red("10", "", "0")), "red", cpu, "5"),
			},
			want: available{"cq1": {"red": 20_000}, "cq2": {"red": 25_000}},
		},
		{
			name: "hierarchical cohort respects borrowing limit",
			cohorts: []kueue.Cohort{
				cohort("root", ""),
				cohort("left", "root", red("10", "5", "")),
				cohort("right", "root", red("10", "", "")),
			},
			queues: []kueue.ClusterQueue{
				clusterQueue("left-cq1", "left", red("10", "", "")),
				clusterQueue("left-cq2", "left", red("10", "5", "")),
				clusterQueue("right-cq", "right", red("10", "", "")),
			},
			want: available{"left-cq1": {"red": 35_000}, "left-cq2": {"red": 15_000}, "right-cq": {"red": 50_000}},
		},
		{
			name: "hierarchical cohort respects lending limit",
			cohorts: []kueue.Cohort{
				cohort("root", ""),
				cohort("left", "root", red("0", "", "5")),
				cohort("right", "root", red("0", "", "")),
			},
			queues: []kueue.ClusterQueue{
				clusterQueue("left-cq1", "left", red("10", "", "5")),
				clusterQueue("left-cq2", "left", red("10", "", "")),
				clusterQueue("right-cq", "right", red("0", "", "")),
				clusterQueue("root-cq", "root", red("0", "", "")),
			},
			want: available{"left-cq1": {"red": 20_000}, "left-cq2": {"red": 15_000}, "right-cq": {"red": 5_000}, "root-cq": {"red": 5_000}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := available(kueueAvailable(tt.cohorts, tt.queues, cpu)); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("available = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestKueueAvailableTPUQueues covers the queue shapes a TPU move meets: a full
// queue that may not borrow, queues that admit only by borrowing from flat
// and hierarchical cohorts, implicit cohorts, and cycles.
func TestKueueAvailableTPUQueues(t *testing.T) {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	chips := func(nominal, borrowing, lending string) kueue.FlavorQuotas {
		return flavor("tpu7x", quota(tpu, nominal, borrowing, lending))
	}
	tests := []struct {
		name    string
		cohorts []kueue.Cohort
		queues  []kueue.ClusterQueue
		want    available
	}{
		{
			name: "full queue that may not borrow",
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("full", "root", chips("128", "0", "")), "tpu7x", tpu, "128"),
				clusterQueue("idle", "root", chips("64", "", "")),
			},
			want: available{"full": {"tpu7x": 0}, "idle": {"tpu7x": 64}},
		},
		{
			// A nominal-minus-usage check would freeze this queue.
			name: "queue admitting by borrowing from an implicit cohort",
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("borrower", "root", chips("1000", "7168", "")), "tpu7x", tpu, "2276"),
				reserving(clusterQueue("lender", "root", chips("8000", "", "")), "tpu7x", tpu, "3000"),
			},
			// The cohort has 9000 - 5276 left, under the borrowing limit's
			// 1000 - 2276 + 7168.
			want: available{"borrower": {"tpu7x": 3724}, "lender": {"tpu7x": 3724}},
		},
		{
			name: "borrowing limit binds before the cohort runs out",
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("borrower", "root", chips("1000", "300", "")), "tpu7x", tpu, "1200"),
				clusterQueue("lender", "root", chips("8000", "", "")),
			},
			want: available{"borrower": {"tpu7x": 100}, "lender": {"tpu7x": 7800}},
		},
		{
			// root (100) -- mid -- full (16/16, may not borrow)
			//      |          `--- borrower (0, no limit)
			//      `-- lender (64, lends 32, uses 40)
			name: "hierarchical cohorts with a quota-carrying root and a lending sibling",
			cohorts: []kueue.Cohort{
				cohort("root", "", chips("100", "", "")),
				cohort("mid", "root"),
			},
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("full", "mid", chips("16", "0", "")), "tpu7x", tpu, "16"),
				clusterQueue("borrower", "mid", chips("0", "", "")),
				reserving(clusterQueue("lender", "root", chips("64", "", "32")), "tpu7x", tpu, "40"),
			},
			// root: 100 + 16 + 32 quota, 16 + (40 - 32) used.
			want: available{"full": {"tpu7x": 0}, "borrower": {"tpu7x": 124}, "lender": {"tpu7x": 124}},
		},
		{
			name:    "a Cohort naming a parent no object defines",
			cohorts: []kueue.Cohort{cohort("team", "org", chips("8", "", ""))},
			queues:  []kueue.ClusterQueue{reserving(clusterQueue("cq", "team", chips("8", "", "")), "tpu7x", tpu, "12")},
			want:    available{"cq": {"tpu7x": 4}},
		},
		{
			name: "several flavors, and a queue without TPU quota",
			queues: []kueue.ClusterQueue{
				reserving(clusterQueue("cq", "", chips("16", "", ""), flavor("v6e", quota(tpu, "32", "", ""))), "v6e", tpu, "8"),
				clusterQueue("cpu-only", "", flavor("default", quota(corev1.ResourceCPU, "100", "", ""))),
			},
			want: available{"cq": {"tpu7x": 16, "v6e": 24}, "cpu-only": {}},
		},
		{
			name: "a cohort cycle leaves its queues out",
			cohorts: []kueue.Cohort{
				cohort("a", "b", chips("100", "", "")),
				cohort("b", "a"),
			},
			queues: []kueue.ClusterQueue{
				clusterQueue("cyclic", "a", chips("8", "", "")),
				clusterQueue("elsewhere", "c", chips("8", "", "")),
			},
			want: available{"elsewhere": {"tpu7x": 8}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := available(kueueAvailable(tt.cohorts, tt.queues, tpu)); !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("available = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestKueueAvailableReadsReservation: admission counts reserved quota, so a
// queue's flavorsReservation wins over flavorsUsage, which is read only when
// no reservation is reported.
func TestKueueAvailableReadsReservation(t *testing.T) {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	both := reserving(clusterQueue("both", "", flavor("tpu7x", quota(tpu, "16", "", ""))), "tpu7x", tpu, "12")
	both.Status.FlavorsUsage = []kueue.FlavorUsage{{Name: "tpu7x", Resources: []kueue.ResourceUsage{{Name: tpu, Total: resource.MustParse("4")}}}}
	usageOnly := clusterQueue("usage-only", "", flavor("tpu7x", quota(tpu, "16", "", "")))
	usageOnly.Status.FlavorsUsage = both.Status.FlavorsUsage
	got := available(kueueAvailable(nil, []kueue.ClusterQueue{both, usageOnly}, tpu))
	if want := (available{"both": {"tpu7x": 4}, "usage-only": {"tpu7x": 12}}); !reflect.DeepEqual(got, want) {
		t.Fatalf("available = %v, want %v", got, want)
	}
}

func TestTPUHeadroom(t *testing.T) {
	lq := types.NamespacedName{Namespace: "prod", Name: "lq"}
	base := func() *KueueQuota {
		return &KueueQuota{
			LocalQueues:   map[types.NamespacedName]KueueLocalQueue{lq: {ClusterQueue: "cq", Active: true}},
			ClusterQueues: map[string]KueueClusterQueue{"cq": {Active: true, TPUs: map[string]int64{"a": 4, "b": 12}}},
		}
	}
	tests := []struct {
		name         string
		mutate       func(*KueueQuota)
		wantChips    int64
		wantResolved bool
	}{
		{"largest flavor", nil, 12, true},
		{"list failed", func(k *KueueQuota) { k.Error = "boom" }, 0, false},
		{"no such LocalQueue", func(k *KueueQuota) { delete(k.LocalQueues, lq) }, 0, false},
		{"LocalQueue names no ClusterQueue", func(k *KueueQuota) { k.LocalQueues[lq] = KueueLocalQueue{Active: true} }, 0, false},
		{"no such ClusterQueue", func(k *KueueQuota) { delete(k.ClusterQueues, "cq") }, 0, false},
		{"LocalQueue inactive", func(k *KueueQuota) { k.LocalQueues[lq] = KueueLocalQueue{ClusterQueue: "cq"} }, 0, true},
		{"ClusterQueue inactive", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{TPUs: map[string]int64{"a": 4}} }, 0, true},
		{"no TPU flavor", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{Active: true} }, 0, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := base()
			if tt.mutate != nil {
				tt.mutate(k)
			}
			chips, resolved := k.TPUHeadroom(lq.Namespace, lq.Name)
			if chips != tt.wantChips || resolved != tt.wantResolved {
				t.Fatalf("TPUHeadroom = %d, %v; want %d, %v", chips, resolved, tt.wantChips, tt.wantResolved)
			}
		})
	}
	var unset KueueQuota
	if _, resolved := unset.TPUHeadroom("prod", "lq"); resolved {
		t.Fatal("a queue nothing was read for must not resolve")
	}
}

func kueueScheme(t *testing.T) *fake.ClientBuilder {
	t.Helper()
	scheme := testScheme(t)
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme)
}

// queuedTPUPod is a 4-chip TPU pod whose queue label names LocalQueue queue.
func queuedTPUPod(name, queue string) *corev1.Pod {
	pod := omePod("prod", name, "tpu-1", "svc-t", "engine", 0, true)
	pod.Labels[constants.KueueQueueLabelKey] = queue
	pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
		Limits: corev1.ResourceList{constants.GoogleTPUResourceType: resource.MustParse("4")},
	}}}
	return pod
}

func localQueue(name, clusterQueue string) *kueue.LocalQueue {
	return &kueue.LocalQueue{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name},
		Spec:       kueue.LocalQueueSpec{ClusterQueue: kueue.ClusterQueueReference(clusterQueue)},
		Status: kueue.LocalQueueStatus{Conditions: []metav1.Condition{
			{Type: kueue.LocalQueueActive, Status: metav1.ConditionTrue, Reason: "Ready"},
		}},
	}
}

// TestBuildReadsKueueQuota: a TPU pod naming a queue makes the snapshot read
// Kueue's queues through KueueReader and resolve the queue's headroom,
// borrowing included. Only TPU pods record their queue.
func TestBuildReadsKueueQuota(t *testing.T) {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	borrower := reserving(clusterQueue("borrower", "root", flavor("tpu7x", quota(tpu, "1000", "7168", ""))), "tpu7x", tpu, "2276")
	lender := reserving(clusterQueue("lender", "root", flavor("tpu7x", quota(tpu, "8000", "", ""))), "tpu7x", tpu, "3000")
	gpuPod := omePod("prod", "svc-g-engine-0", "tpu-1", "svc-g", "engine", 1, true)
	gpuPod.Labels[constants.KueueQueueLabelKey] = "lq"
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}
	c := kueueScheme(t).WithObjects(node, queuedTPUPod("svc-t-engine-0", "lq"), gpuPod,
		localQueue("lq", "borrower"), &borrower, &lender).Build()

	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Kueue.Error != "" {
		t.Fatalf("Kueue error = %q", snap.Kueue.Error)
	}
	if chips, resolved := snap.Kueue.TPUHeadroom("prod", "lq"); chips != 3724 || !resolved {
		t.Fatalf("TPUHeadroom = %d, %v; want 3724 chips borrowed from the cohort", chips, resolved)
	}
	queues := map[string]string{}
	for _, p := range snap.Nodes["tpu-1"].OMEPods {
		queues[p.Name] = p.KueueQueue
	}
	if queues["svc-t-engine-0"] != "lq" || queues["svc-g-engine-0"] != "" {
		t.Fatalf("recorded queues = %v, want the TPU pod's only", queues)
	}
}

// TestBuildReadsKueueOnlyForQueuedTPUPods: without a TPU pod naming a queue,
// Kueue is never listed, so a cluster without Kueue sees no error.
func TestBuildReadsKueueOnlyForQueuedTPUPods(t *testing.T) {
	gpuPod := omePod("prod", "svc-g-engine-0", "tpu-1", "svc-g", "engine", 1, true)
	gpuPod.Labels[constants.KueueQueueLabelKey] = "lq"
	plainTPU := queuedTPUPod("svc-t-engine-0", "")
	c := kueueScheme(t).WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}, gpuPod, plainTPU).Build()
	lists := 0
	counting := interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			lists++
			return cl.List(ctx, list, opts...)
		},
	})
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: counting})
	if err != nil {
		t.Fatal(err)
	}
	if lists != 0 || snap.Kueue.Error != "" {
		t.Fatalf("lists = %d, error = %q; want Kueue left unread", lists, snap.Kueue.Error)
	}
}

// TestBuildFailsClosedWhenKueueIsUnreadable: when Kueue's queues cannot be
// listed, the snapshot still builds, and every queue is unresolved.
func TestBuildFailsClosedWhenKueueIsUnreadable(t *testing.T) {
	objects := []client.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}, queuedTPUPod("svc-t-engine-0", "lq")}
	withKueue := kueueScheme(t).WithObjects(append(objects, localQueue("lq", "cq"))...).Build()
	withoutKueue := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(objects...).Build()
	for name, reader := range map[string]client.Reader{
		"no reader":           nil,
		"Kueue not in scheme": withoutKueue,
	} {
		t.Run(name, func(t *testing.T) {
			snap, err := Build(context.Background(), withKueue, Options{Now: func() time.Time { return buildNow }, KueueReader: reader})
			if err != nil {
				t.Fatal(err)
			}
			if snap.Kueue.Error == "" {
				t.Fatal("want a Kueue error")
			}
			if _, resolved := snap.Kueue.TPUHeadroom("prod", "lq"); resolved {
				t.Fatal("an unreadable queue must not resolve")
			}
		})
	}
}
