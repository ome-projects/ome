package snapshot

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	nodev1 "k8s.io/api/node/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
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

func TestClusterQueue(t *testing.T) {
	lq := types.NamespacedName{Namespace: "prod", Name: "lq"}
	base := func() *KueueQuota {
		return &KueueQuota{
			LocalQueues:   map[types.NamespacedName]KueueLocalQueue{lq: {ClusterQueue: "cq", Active: true}},
			ClusterQueues: map[string]KueueClusterQueue{"cq": {Active: true, TPUs: map[string]int64{"a": 4}}},
		}
	}
	tests := []struct {
		name         string
		mutate       func(*KueueQuota)
		wantQueue    string
		wantActive   bool
		wantResolved bool
	}{
		{"active queues", nil, "cq", true, true},
		{"list failed", func(k *KueueQuota) { k.Error = "boom" }, "", false, false},
		{"no such LocalQueue", func(k *KueueQuota) { delete(k.LocalQueues, lq) }, "", false, false},
		{"LocalQueue names no ClusterQueue", func(k *KueueQuota) { k.LocalQueues[lq] = KueueLocalQueue{Active: true} }, "", false, false},
		{"no such ClusterQueue", func(k *KueueQuota) { delete(k.ClusterQueues, "cq") }, "", false, false},
		{"LocalQueue inactive", func(k *KueueQuota) { k.LocalQueues[lq] = KueueLocalQueue{ClusterQueue: "cq"} }, "cq", false, true},
		{"ClusterQueue inactive", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{TPUs: map[string]int64{"a": 4}} }, "cq", false, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := base()
			if tt.mutate != nil {
				tt.mutate(k)
			}
			queue, active, resolved := k.ClusterQueue(lq.Namespace, lq.Name)
			if queue != tt.wantQueue || active != tt.wantActive || resolved != tt.wantResolved {
				t.Fatalf("ClusterQueue = %q, %v, %v; want %q, %v, %v", queue, active, resolved, tt.wantQueue, tt.wantActive, tt.wantResolved)
			}
		})
	}
	var unset KueueQuota
	if _, _, resolved := unset.ClusterQueue("prod", "lq"); resolved {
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

// resourceFlavor is a ResourceFlavor with no node labels or taints, which
// every pod can use.
func resourceFlavor(name string) *kueue.ResourceFlavor {
	return &kueue.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: name}}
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
		localQueue("lq", "borrower"), &borrower, &lender, resourceFlavor("tpu7x")).Build()

	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c})
	if err != nil {
		t.Fatal(err)
	}
	if snap.Kueue.Error != "" {
		t.Fatalf("Kueue error = %q", snap.Kueue.Error)
	}
	queue, active, resolved := snap.Kueue.ClusterQueue("prod", "lq")
	if queue != "borrower" || !active || !resolved {
		t.Fatalf("ClusterQueue = %q, %v, %v; want the active borrower", queue, active, resolved)
	}
	if chips := snap.Kueue.TPUHeadroom(queue, []PodInfo{{TPUs: 4}}, &KueueTemplate{}, ""); chips != 3724 {
		t.Fatalf("TPUHeadroom = %d, want 3724 chips borrowed from the cohort", chips)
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
			if _, _, resolved := snap.Kueue.ClusterQueue("prod", "lq"); resolved {
				t.Fatal("an unreadable queue must not resolve")
			}
		})
	}
}

// TestBuildBoundsKueueReads: a Kueue list that never answers ends at the
// read deadline. The snapshot is still built and every queue is unresolved,
// so one stalled request cannot hold up observation.
func TestBuildBoundsKueueReads(t *testing.T) {
	defer func(old time.Duration) { kueueReadTimeout = old }(kueueReadTimeout)
	kueueReadTimeout = 50 * time.Millisecond
	c := kueueScheme(t).WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}},
		queuedTPUPod("svc-t-engine-0", "lq"), localQueue("lq", "cq")).Build()
	stalled := interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, _ client.WithWatch, _ client.ObjectList, _ ...client.ListOption) error {
			<-ctx.Done()
			return ctx.Err()
		},
	})
	type result struct {
		snap *ClusterSnapshot
		err  error
	}
	done := make(chan result, 1)
	go func() {
		snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: stalled})
		done <- result{snap, err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatal(r.err)
		}
		if r.snap.Kueue.Error == "" {
			t.Fatal("want a Kueue error after the deadline")
		}
		if _, _, resolved := r.snap.Kueue.ClusterQueue("prod", "lq"); resolved {
			t.Fatal("a queue whose read timed out must not resolve")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Build blocked on a stalled Kueue list")
	}
}

// TestBuildReadsResourceFlavors: the snapshot keeps each ResourceFlavor's
// node labels, scheduling taints and tolerations, and a flavor list that
// fails leaves every queue unresolved.
func TestBuildReadsResourceFlavors(t *testing.T) {
	rf := resourceFlavor("tpu7x")
	rf.Spec.NodeLabels = map[string]string{"cloud.google.com/gke-tpu-accelerator": "tpu7x"}
	rf.Spec.NodeTaints = []corev1.Taint{{Key: "dedicated", Value: "tpu", Effect: corev1.TaintEffectNoSchedule}}
	rf.Spec.Tolerations = []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}
	objects := []client.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}, queuedTPUPod("svc-t-engine-0", "lq"), localQueue("lq", "cq"), rf}
	c := kueueScheme(t).WithObjects(objects...).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c})
	if err != nil {
		t.Fatal(err)
	}
	want := KueueResourceFlavor{NodeLabels: rf.Spec.NodeLabels, NodeTaints: rf.Spec.NodeTaints, Tolerations: rf.Spec.Tolerations}
	if got := snap.Kueue.ResourceFlavors["tpu7x"]; snap.Kueue.Error != "" || !reflect.DeepEqual(got, want) {
		t.Fatalf("ResourceFlavors = %+v, error %q; want %+v", snap.Kueue.ResourceFlavors, snap.Kueue.Error, want)
	}

	forbidden := interceptor.NewClient(c, interceptor.Funcs{
		List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*kueue.ResourceFlavorList); ok {
				return errors.New("resourceflavors is forbidden")
			}
			return cl.List(ctx, list, opts...)
		},
	})
	snap, err = Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: forbidden})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, resolved := snap.Kueue.ClusterQueue("prod", "lq"); snap.Kueue.Error == "" || resolved {
		t.Fatalf("Kueue = %+v, want unresolved when flavors cannot be listed", snap.Kueue)
	}
}

const (
	acceleratorLabel = "cloud.google.com/gke-tpu-accelerator"
	sliceLabel       = "cloud.google.com/gke-tpu-slice"
)

// twoFlavorQuota is a ClusterQueue with 4 chips of room in flavor tpu7x and
// 24 in flavor v6e, each flavor labelled with its accelerator.
func twoFlavorQuota() *KueueQuota {
	return &KueueQuota{
		ClusterQueues: map[string]KueueClusterQueue{"cq": {Active: true, TPUs: map[string]int64{"tpu7x": 4, "v6e": 24}}},
		ResourceFlavors: map[string]KueueResourceFlavor{
			"tpu7x": {NodeLabels: map[string]string{acceleratorLabel: "tpu7x"}},
			"v6e":   {NodeLabels: map[string]string{acceleratorLabel: "tpu-v6e"}},
		},
	}
}

func requiredAffinity(key string, op corev1.NodeSelectorOperator, values ...string) *corev1.NodeSelector {
	return &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: op, Values: values}},
	}}}
}

func taintFlavor(effect corev1.TaintEffect, tolerations ...corev1.Toleration) func(*KueueQuota) {
	return func(k *KueueQuota) {
		f := k.ResourceFlavors["v6e"]
		f.NodeTaints = []corev1.Taint{{Key: "dedicated", Value: "batch", Effect: effect}}
		f.Tolerations = tolerations
		k.ResourceFlavors["v6e"] = f
	}
}

// leaderOf is a template whose pods all render from spec.
func leaderOf(spec PodScheduling) *KueueTemplate { return &KueueTemplate{Leader: spec} }

// TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse mirrors Kueue's flavor
// assigner: a flavor counts only when its node labels match the node selector
// and required node affinity of every pod's template, on the label keys the
// flavor sets, and the templates tolerate its NoSchedule and NoExecute taints.
func TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse(t *testing.T) {
	onTPU7x := PodScheduling{NodeSelector: map[string]string{acceleratorLabel: "tpu7x"}}
	tolerant := PodScheduling{Tolerations: []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}}
	pod := []PodInfo{{TPUs: 4}}
	gang := []PodInfo{{TPUs: 4, Runner: "leader"}, {TPUs: 4, Runner: "worker"}}
	tests := []struct {
		name   string
		mutate func(*KueueQuota)
		tmpl   *KueueTemplate
		pods   []PodInfo
		want   int64
	}{
		{"the node selector picks one flavor", nil, leaderOf(onTPU7x), pod, 4},
		{"a selector on keys no flavor sets matches every flavor", nil,
			leaderOf(PodScheduling{NodeSelector: map[string]string{"cloud.google.com/gke-nodepool": "pool-1"}}), pod, 24},
		{"required affinity picks one flavor", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpIn, "tpu7x")}), pod, 4},
		{"required affinity can exclude a flavor", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpNotIn, "tpu-v6e")}), pod, 4},
		{"affinity on a key no flavor sets is ignored", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity("topology.kubernetes.io/zone", corev1.NodeSelectorOpIn, "zone-a")}), pod, 24},
		{"workers render from the worker template, and a flavor must suit every pod", nil,
			&KueueTemplate{Worker: &onTPU7x}, gang, 4},
		{"without a worker template, workers render from the leader's", nil, leaderOf(PodScheduling{}), gang, 24},
		{"pods that want different flavors fit none", nil,
			&KueueTemplate{Leader: onTPU7x, Worker: &PodScheduling{NodeSelector: map[string]string{acceleratorLabel: "tpu-v6e"}}}, gang, 0},
		{"an untolerated NoSchedule taint excludes the flavor", taintFlavor(corev1.TaintEffectNoSchedule), leaderOf(PodScheduling{}), pod, 4},
		{"an untolerated NoExecute taint excludes the flavor", taintFlavor(corev1.TaintEffectNoExecute), leaderOf(PodScheduling{}), pod, 4},
		{"a PreferNoSchedule taint does not", taintFlavor(corev1.TaintEffectPreferNoSchedule), leaderOf(PodScheduling{}), pod, 24},
		{"a taint the template tolerates does not", taintFlavor(corev1.TaintEffectNoSchedule), leaderOf(tolerant), pod, 24},
		{"a taint the flavor itself tolerates does not",
			taintFlavor(corev1.TaintEffectNoSchedule, corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpExists}), leaderOf(PodScheduling{}), pod, 24},
		{"a flavor that does not exist is never assigned", func(k *KueueQuota) { delete(k.ResourceFlavors, "v6e") }, leaderOf(PodScheduling{}), pod, 4},
		{"a slice-provisioned replacement lands on a new slice, so a flavor that names a slice is not counted",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			leaderOf(PodScheduling{NodeSelector: map[string]string{sliceLabel: "slice-1"}}), []PodInfo{{TPUs: 4, TPUSliceProvisioned: true}}, 4},
		{"a pod OME does not provision keeps its slice selector",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			leaderOf(PodScheduling{NodeSelector: map[string]string{sliceLabel: "slice-1"}}), pod, 24},
		{"no template", nil, nil, pod, 0},
		{"ClusterQueue inactive", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{TPUs: map[string]int64{"v6e": 24}} }, leaderOf(PodScheduling{}), pod, 0},
		{"no such ClusterQueue", func(k *KueueQuota) { delete(k.ClusterQueues, "cq") }, leaderOf(PodScheduling{}), pod, 0},
		{"queues could not be listed", func(k *KueueQuota) { k.Error = "boom" }, leaderOf(PodScheduling{}), pod, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := twoFlavorQuota()
			if tt.mutate != nil {
				tt.mutate(k)
			}
			if got := k.TPUHeadroom("cq", tt.pods, tt.tmpl, sliceLabel); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
	var unset *KueueQuota
	if got := unset.TPUHeadroom("cq", pod, leaderOf(PodScheduling{}), sliceLabel); got != 0 {
		t.Fatalf("TPUHeadroom on no quota = %d, want 0", got)
	}
}

// runtimeClass is a live RuntimeClass whose scheduling adds the given node
// selector and tolerations to the pods that name it.
func runtimeClass(name string, selector map[string]string, tolerations ...corev1.Toleration) *nodev1.RuntimeClass {
	rc := &nodev1.RuntimeClass{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("uid-" + name)}, Handler: "runc"}
	if selector != nil || tolerations != nil {
		rc.Scheduling = &nodev1.Scheduling{NodeSelector: selector, Tolerations: tolerations}
	}
	return rc
}

// generationKueue is ClusterQueue cq with no room in flavor tpu7x and 64
// chips in flavor other, each flavor labelling its own accelerator.
func generationKueue() []runtime.Object {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	cq := reserving(clusterQueue("cq", "", flavor("tpu7x", quota(tpu, "4", "", "")), flavor("other", quota(tpu, "64", "", ""))), "tpu7x", tpu, "4")
	tpu7x := resourceFlavor("tpu7x")
	tpu7x.Spec.NodeLabels = map[string]string{acceleratorLabel: "tpu7x"}
	other := resourceFlavor("other")
	other.Spec.NodeLabels = map[string]string{acceleratorLabel: "other"}
	return []runtime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, localQueue("lq", "cq"), &cq, tpu7x, other}
}

func named(class string) *string { return &class }

// TestTPUHeadroomAppliesTheRuntimeClass: Kubernetes adds a RuntimeClass's
// node selector and tolerations to a pod when it is created, before Kueue
// assigns it a flavor, so the replacement's flavors are those its template
// and its template's RuntimeClass allow together.
func TestTPUHeadroomAppliesTheRuntimeClass(t *testing.T) {
	for _, tt := range []struct {
		name     string
		template corev1.PodSpec
		objects  []runtime.Object
		want     int64
	}{
		{"no RuntimeClass: any generation's room counts", corev1.PodSpec{}, generationKueue(), 64},
		{"a RuntimeClass selects a full generation", corev1.PodSpec{RuntimeClassName: named("tpu")},
			append(generationKueue(), runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"})), 0},
		{"a RuntimeClass without scheduling changes nothing", corev1.PodSpec{RuntimeClassName: named("plain")},
			append(generationKueue(), runtimeClass("plain", nil)), 64},
		{"a RuntimeClass tolerates a tainted flavor", corev1.PodSpec{RuntimeClassName: named("pool-b")},
			append(twoPoolKueue(), runtimeClass("pool-b", nil, admittedToleration)), 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snap := buildWithKueue(t, queuedTPUInstance(), nil, append(tt.objects, controllerRevision(t, "rev-a", &tt.template, nil))...)
			inst := onlyInstance(t, snap)
			tmpl, resolved := snap.Kueue.Template("prod", inst.RunningRevision)
			if !resolved {
				t.Fatalf("Templates = %+v, want rev-a resolved", snap.Kueue.Templates)
			}
			queue, _, _ := snap.Kueue.ClusterQueue("prod", "lq")
			if got := snap.Kueue.TPUHeadroom(queue, inst.Pods, tmpl, ""); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestBuildAppliesEachTemplatesRuntimeClass: a gang's worker template names
// its own RuntimeClass, which applies to it alone.
func TestBuildAppliesEachTemplatesRuntimeClass(t *testing.T) {
	leader := &corev1.PodSpec{}
	worker := &corev1.PodSpec{RuntimeClassName: named("pool-b")}
	snap := buildWithKueue(t, queuedTPUInstance(), nil,
		append(twoPoolKueue(), runtimeClass("pool-b", map[string]string{"pool": "b"}, admittedToleration), controllerRevision(t, "rev-a", leader, worker))...)
	tmpl, resolved := snap.Kueue.Template("prod", onlyInstance(t, snap).RunningRevision)
	if !resolved {
		t.Fatalf("Templates = %+v, want rev-a resolved", snap.Kueue.Templates)
	}
	w := tmpl.For(v1beta1.RunnerNameWorker)
	if len(w.Tolerations) != 1 || w.NodeSelector["pool"] != "b" {
		t.Fatalf("worker scheduling = %+v, want the RuntimeClass's selector and toleration", w)
	}
	if l := tmpl.For(v1beta1.RunnerNameLeader); len(l.Tolerations) != 0 || len(l.NodeSelector) != 0 {
		t.Fatalf("leader scheduling = %+v, want none", l)
	}
}

// TestBuildLeavesAnUnresolvableRuntimeClassUnresolved: a RuntimeClass that
// cannot be read, or that conflicts with the template's node selector, so
// that Kubernetes would refuse the pod, leaves the template unresolved.
func TestBuildLeavesAnUnresolvableRuntimeClassUnresolved(t *testing.T) {
	forbidden := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*nodev1.RuntimeClass); ok {
					return errors.New("runtimeclasses is forbidden")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	tpu := runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"})
	for _, tt := range []struct {
		name     string
		reader   func(client.WithWatch) client.Reader
		template corev1.PodSpec
		objects  []runtime.Object
	}{
		{"RuntimeClass missing", nil, corev1.PodSpec{RuntimeClassName: named("tpu")}, nil},
		{"RuntimeClass unreadable", forbidden, corev1.PodSpec{RuntimeClassName: named("tpu")}, []runtime.Object{tpu}},
		{"selector conflicts with the RuntimeClass", nil,
			corev1.PodSpec{RuntimeClassName: named("tpu"), NodeSelector: map[string]string{acceleratorLabel: "other"}}, []runtime.Object{tpu}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objects := append(append(generationKueue(), tt.objects...), controllerRevision(t, "rev-a", &tt.template, nil))
			snap := buildWithKueue(t, queuedTPUInstance(), tt.reader, objects...)
			name := types.NamespacedName{Namespace: "prod", Name: onlyInstance(t, snap).RunningRevision}
			if _, resolved := snap.Kueue.Template(name.Namespace, name.Name); resolved || snap.Kueue.Templates[name].Error == "" {
				t.Fatalf("Templates = %+v, want rev-a unresolved with its error", snap.Kueue.Templates)
			}
		})
	}
}

// TestReadTemplatesReadsEachRuntimeClassOnce: revisions that name the same
// RuntimeClass share one read of it within a snapshot.
func TestReadTemplatesReadsEachRuntimeClassOnce(t *testing.T) {
	spec := &corev1.PodSpec{RuntimeClassName: named("tpu")}
	c := kueueScheme(t).WithRuntimeObjects(runtimeClass("tpu", map[string]string{acceleratorLabel: "tpu7x"}),
		controllerRevision(t, "rev-a", spec, spec), controllerRevision(t, "rev-b", spec, nil)).Build()
	gets := 0
	counting := interceptor.NewClient(c, interceptor.Funcs{
		Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if _, ok := obj.(*nodev1.RuntimeClass); ok {
				gets++
			}
			return cl.Get(ctx, key, obj, opts...)
		},
	})
	classes := newRuntimeClassReader(counting)
	for _, rev := range []string{"rev-a", "rev-b"} {
		tmpl := readTemplate(context.Background(), counting, classes, types.NamespacedName{Namespace: "prod", Name: rev})
		if tmpl.Error != "" || tmpl.Leader.NodeSelector[acceleratorLabel] != "tpu7x" {
			t.Fatalf("%s: template = %+v, want the RuntimeClass's selector", rev, tmpl)
		}
	}
	if gets != 1 {
		t.Fatalf("RuntimeClass read %d times, want once", gets)
	}
}

// admittedToleration is the toleration flavor A gives the pods Kueue admits
// to it, and the taint flavor B carries.
var admittedToleration = corev1.Toleration{Key: "pool", Operator: corev1.TolerationOpEqual, Value: "b", Effect: corev1.TaintEffectNoSchedule}

// controllerRevision is an OME ControllerRevision recording the given leader
// and worker templates, in the data shape OME writes.
func controllerRevision(t *testing.T, name string, leader, worker *corev1.PodSpec) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"podSpec": leader, "podMeta": nil, "workerPodSpec": worker})
	if err != nil {
		t.Fatal(err)
	}
	return &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name}, Data: runtime.RawExtension{Raw: raw}}
}

// queuedTPUInstance is an OMENative Instance running revision rev-a whose one
// 4-chip TPU pod names LocalQueue lq. Kueue admitted the pod to flavor A, so
// the running pod carries A's toleration, which its template does not.
func queuedTPUInstance() *omeNativeFixture {
	f := newOMENativeFixture()
	pod := f.pods[0]
	pod.Labels[constants.KueueQueueLabelKey] = "lq"
	pod.Spec.Containers = []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
		Limits: corev1.ResourceList{constants.GoogleTPUResourceType: resource.MustParse("4")},
	}}}
	pod.Spec.Tolerations = []corev1.Toleration{admittedToleration}
	return f
}

// twoPoolKueue is ClusterQueue cq with no room in flavor a, which tolerates
// its taint for the pods it admits, and 8 chips in flavor b, which is tainted
// and tolerates nothing.
func twoPoolKueue() []runtime.Object {
	const tpu = corev1.ResourceName(constants.GoogleTPUResourceType)
	cq := reserving(clusterQueue("cq", "", flavor("a", quota(tpu, "4", "", "")), flavor("b", quota(tpu, "8", "", ""))), "a", tpu, "4")
	a := resourceFlavor("a")
	a.Spec.Tolerations = []corev1.Toleration{admittedToleration}
	b := resourceFlavor("b")
	b.Spec.NodeTaints = []corev1.Taint{{Key: "pool", Value: "b", Effect: corev1.TaintEffectNoSchedule}}
	return []runtime.Object{&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}, localQueue("lq", "cq"), &cq, a, b}
}

func buildWithKueue(t *testing.T, f *omeNativeFixture, reader func(client.WithWatch) client.Reader, extra ...runtime.Object) *ClusterSnapshot {
	t.Helper()
	c := kueueScheme(t).WithRuntimeObjects(append(f.runtimeObjects(), extra...)...).Build()
	var kueueReader client.Reader = c
	if reader != nil {
		kueueReader = reader(c)
	}
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: kueueReader})
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func onlyInstance(t *testing.T, snap *ClusterSnapshot) *Instance {
	t.Helper()
	comp := snap.Workloads[types.NamespacedName{Namespace: "prod", Name: "svc"}].Components[v1beta1.EngineComponent]
	if comp == nil || len(comp.Instances) != 1 || comp.Instances[0].RunningRevision != "rev-a" {
		t.Fatalf("component = %+v, want one Instance on rev-a", comp)
	}
	return comp.Instances[0]
}

// TestTPUHeadroomReadsTheReplacementTemplate: the replacement renders from the
// revision its Instance runs, not from the running pod, which carries the
// toleration Kueue added when it admitted the pod to flavor A. Only the room
// in flavor B could admit the replacement, and its template does not tolerate
// B's taint, so there is none, unless the template itself declares the
// toleration.
func TestTPUHeadroomReadsTheReplacementTemplate(t *testing.T) {
	for _, tt := range []struct {
		name     string
		template corev1.PodSpec
		want     int64
	}{
		{"the template lacks the toleration Kueue added to the running pod", corev1.PodSpec{}, 0},
		{"the template declares it", corev1.PodSpec{Tolerations: []corev1.Toleration{admittedToleration}}, 8},
	} {
		t.Run(tt.name, func(t *testing.T) {
			snap := buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", &tt.template, nil))...)
			inst := onlyInstance(t, snap)
			tmpl, resolved := snap.Kueue.Template("prod", inst.RunningRevision)
			if !resolved {
				t.Fatalf("Templates = %+v, want rev-a resolved", snap.Kueue.Templates)
			}
			queue, _, _ := snap.Kueue.ClusterQueue("prod", "lq")
			if got := snap.Kueue.TPUHeadroom(queue, inst.Pods, tmpl, ""); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
}

// TestBuildReadsTheRunningRevisionsTemplates: the snapshot keeps the
// scheduling of both templates of the revision a queued TPU Instance runs,
// and a revision it cannot read stays unresolved.
func TestBuildReadsTheRunningRevisionsTemplates(t *testing.T) {
	leader := &corev1.PodSpec{
		NodeSelector: map[string]string{"cloud.google.com/gke-tpu-accelerator": "tpu7x"},
		Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: requiredAffinity("zone", corev1.NodeSelectorOpIn, "a"),
		}},
		Tolerations: []corev1.Toleration{{Key: "google.com/tpu", Operator: corev1.TolerationOpExists}},
	}
	worker := &corev1.PodSpec{Tolerations: []corev1.Toleration{admittedToleration}}
	snap := buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", leader, worker))...)
	tmpl, resolved := snap.Kueue.Template("prod", onlyInstance(t, snap).RunningRevision)
	if !resolved || tmpl.Leader.NodeSelector["cloud.google.com/gke-tpu-accelerator"] != "tpu7x" ||
		tmpl.Leader.RequiredNodeAffinity == nil || len(tmpl.Leader.Tolerations) != 1 ||
		tmpl.Worker == nil || len(tmpl.Worker.Tolerations) != 1 || tmpl.For(v1beta1.RunnerNameWorker) != tmpl.Worker ||
		tmpl.For(v1beta1.RunnerNameLeader) != &tmpl.Leader {
		t.Fatalf("template = %+v, resolved %v; want both templates' scheduling", tmpl, resolved)
	}

	forbidden := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*appsv1.ControllerRevision); ok {
					return errors.New("controllerrevisions is forbidden")
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	for name, build := range map[string]func() *ClusterSnapshot{
		"revision missing": func() *ClusterSnapshot { return buildWithKueue(t, queuedTPUInstance(), nil, twoPoolKueue()...) },
		"revision unreadable": func() *ClusterSnapshot {
			return buildWithKueue(t, queuedTPUInstance(), forbidden, append(twoPoolKueue(), controllerRevision(t, "rev-a", leader, nil))...)
		},
		"revision records no template": func() *ClusterSnapshot {
			return buildWithKueue(t, queuedTPUInstance(), nil, append(twoPoolKueue(), controllerRevision(t, "rev-a", nil, nil))...)
		},
	} {
		t.Run(name, func(t *testing.T) {
			snap := build()
			name := types.NamespacedName{Namespace: "prod", Name: onlyInstance(t, snap).RunningRevision}
			if _, resolved := snap.Kueue.Template(name.Namespace, name.Name); resolved || snap.Kueue.Templates[name].Error == "" {
				t.Fatalf("Templates = %+v, want rev-a unresolved with its error", snap.Kueue.Templates)
			}
			if _, _, resolved := snap.Kueue.ClusterQueue("prod", "lq"); !resolved {
				t.Fatal("an unreadable revision must leave the queues resolved")
			}
		})
	}
}

// TestBuildReadsTemplatesOnlyForQueuedInstances: an Instance whose pods name
// no queue needs no quota, so its revision is not read.
func TestBuildReadsTemplatesOnlyForQueuedInstances(t *testing.T) {
	f := queuedTPUInstance()
	delete(f.pods[0].Labels, constants.KueueQueueLabelKey)
	gets := 0
	counting := func(c client.WithWatch) client.Reader {
		return interceptor.NewClient(c, interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				gets++
				return cl.Get(ctx, key, obj, opts...)
			},
		})
	}
	// Another TPU pod names a queue, so Kueue is read.
	snap := buildWithKueue(t, f, counting, append(twoPoolKueue(), queuedTPUPod("svc-t-engine-0", "lq"), controllerRevision(t, "rev-a", &corev1.PodSpec{}, nil))...)
	if gets != 0 || len(snap.Kueue.Templates) != 0 || snap.Kueue.Error != "" {
		t.Fatalf("gets = %d, Templates = %+v, error %q; want no revision read", gets, snap.Kueue.Templates, snap.Kueue.Error)
	}
}

// TestBuildReadsGPUQuotaWhenAsked: with GPUQuota, a GPU pod's queue is
// recorded and the queue's GPU headroom is read, borrowing included.
func TestBuildReadsGPUQuotaWhenAsked(t *testing.T) {
	const gpu = corev1.ResourceName(constants.NvidiaGPUResourceType)
	borrower := reserving(clusterQueue("borrower", "root", flavor("h100", quota(gpu, "16", "", ""))), "h100", gpu, "12")
	lender := reserving(clusterQueue("lender", "root", flavor("h100", quota(gpu, "40", "", ""))), "h100", gpu, "10")
	pod := omePod("prod", "svc-g-engine-0", "node1", "svc-g", "engine", 4, true)
	pod.Labels[constants.KueueQueueLabelKey] = "lq"
	c := kueueScheme(t).WithObjects(gpuNode("node1", "8", nil), pod, localQueue("lq", "borrower"), &borrower, &lender, resourceFlavor("h100")).Build()

	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c, GPUQuota: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := snap.Nodes["node1"].OMEPods[0].KueueQueue; got != "lq" || !snap.GPUQueuesRead {
		t.Fatalf("recorded queue = %q, GPU queues read = %t; want lq and true", got, snap.GPUQueuesRead)
	}
	without, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c})
	if err != nil || without.GPUQueuesRead {
		t.Fatalf("without the option: GPU queues read = %t, %v; want false", without.GPUQueuesRead, err)
	}
	// The borrower has 4 of its own left and may borrow the lender's 30.
	if got := snap.Kueue.GPUHeadroom("borrower", gpu); got != 34 {
		t.Fatalf("GPUHeadroom = %d, want 34", got)
	}
	if got := snap.Kueue.GPUHeadroom("borrower", "example.com/other"); got != 0 {
		t.Fatalf("GPUHeadroom of a resource no node offers = %d, want 0", got)
	}
	if got := snap.Kueue.GPUHeadroom("nowhere", gpu); got != 0 {
		t.Fatalf("GPUHeadroom of an unknown queue = %d, want 0", got)
	}
}

func TestGPUHeadroomIsTheRoomOfOneFlavor(t *testing.T) {
	const gpu = corev1.ResourceName(constants.NvidiaGPUResourceType)
	k := &KueueQuota{ClusterQueues: map[string]KueueClusterQueue{
		"cq": {Active: true, GPUs: map[corev1.ResourceName]map[string]int64{gpu: {"small": 3, "large": 5}}},
	}}
	if got := k.GPUHeadroom("cq", gpu); got != 5 {
		t.Fatalf("GPUHeadroom = %d, want 5: a workload is admitted in one flavor", got)
	}
}

// TestBuildReadsNoTemplateForAQueuedGPUInstance: the revision of an Instance
// is read to match TPU flavors. A GPU Instance needs no such read.
func TestBuildReadsNoTemplateForAQueuedGPUInstance(t *testing.T) {
	f := newOMENativeFixture()
	f.pods[0].Labels[constants.KueueQueueLabelKey] = "lq"
	c := kueueScheme(t).WithRuntimeObjects(append(f.runtimeObjects(), generationKueue()...)...).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c, GPUQuota: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := onlyInstance(t, snap).Pods[0].KueueQueue; got != "lq" {
		t.Fatalf("recorded queue = %q, want lq", got)
	}
	if snap.Kueue.Error != "" || len(snap.Kueue.Templates) != 0 {
		t.Fatalf("Kueue error = %q, templates = %+v; want the queues read and no template", snap.Kueue.Error, snap.Kueue.Templates)
	}
}

func TestBuildNamesTheTopOfEachQueuesCohortChain(t *testing.T) {
	const gpu = corev1.ResourceName(constants.NvidiaGPUResourceType)
	deep := clusterQueue("deep", "leaf", flavor("h100", quota(gpu, "8", "", "")))
	direct := clusterQueue("direct", "top", flavor("h100", quota(gpu, "8", "", "")))
	alone := clusterQueue("alone", "", flavor("h100", quota(gpu, "8", "", "")))
	implicit := clusterQueue("implicit", "unlisted", flavor("h100", quota(gpu, "8", "", "")))
	leaf, middle := cohort("leaf", "middle"), cohort("middle", "top")
	pod := omePod("prod", "svc-g-engine-0", "node1", "svc-g", "engine", 4, true)
	pod.Labels[constants.KueueQueueLabelKey] = "lq"
	c := kueueScheme(t).WithObjects(gpuNode("node1", "8", nil), pod, localQueue("lq", "deep"),
		&deep, &direct, &alone, &implicit, &leaf, &middle, resourceFlavor("h100")).Build()
	snap, err := Build(context.Background(), c, Options{Now: func() time.Time { return buildNow }, KueueReader: c, GPUQuota: true})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for name, queue := range snap.Kueue.ClusterQueues {
		got[name] = queue.Cohort
	}
	// A cohort that no Cohort object defines is the top of its own chain.
	want := map[string]string{"deep": "top", "direct": "top", "alone": "", "implicit": "unlisted"}
	if !maps.Equal(got, want) {
		t.Fatalf("cohorts = %v, want %v", got, want)
	}
}
