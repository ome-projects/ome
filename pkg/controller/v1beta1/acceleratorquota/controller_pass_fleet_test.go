package acceleratorquota

import (
	"context"
	"flag"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	kueuebackend "sigs.k8s.io/ome/pkg/quota/backend/kueue"
	"sigs.k8s.io/ome/pkg/quota/capacity"
	"sigs.k8s.io/ome/pkg/quota/tree"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

// The fixture measures one workload-mode reconcile, including the fake API server.
// It records sampled memory budgets and exact request counts for two fleet sizes.
var updateQuotaPassGoldens = flag.Bool("update-quota-pass", false, "re-record testdata/pass_allocations.json from this run")

const (
	// quotaPassResource is the accelerator the fleet budgets, and
	// quotaPassFlavor the hardware class its nodes belong to.
	quotaPassResource = "nvidia.com/gpu"
	quotaPassFlavor   = "gpu-a"
	// quotaPassLeafNominal is one tenant's allowance. Every leaf carries the
	// same budget, and every grouping the sum of its leaves.
	quotaPassLeafNominal = 64
	// quotaPassFieldManager owns the Kueue objects the pass applies.
	quotaPassFieldManager = "ome-quota-manager"
)

// quotaPassNamespaces are the namespaces the cluster serves budgeted
// workloads from: every leaf gets a LocalQueue in each of them.
var quotaPassNamespaces = []string{"team-a", "team-b"}

// quotaPassShape gives the number of quotas, cluster nodes and groups in one test fleet.
type quotaPassShape struct {
	quotas  int
	nodes   int
	cohorts int
}

func (s quotaPassShape) leaves() int { return s.quotas - 1 - s.cohorts }

func (s quotaPassShape) String() string {
	return fmt.Sprintf("quotas=%d/nodes=%d", s.quotas, s.nodes)
}

// Capacity calculation reads cluster nodes. The two fixtures vary the node and quota counts.
var quotaPassShapes = []quotaPassShape{
	{quotas: 20, nodes: 1000, cohorts: 4},
	{quotas: 100, nodes: 4000, cohorts: 9},
}

// quotaPassQuota is one tree node: the name, the parent, the role and the
// nominal, one budget per leaf or the grouping's guardrail, or zero budgets.
func quotaPassQuota(name, parent string, role v1beta1.AcceleratorQuotaRole, nominal int64) *v1beta1.AcceleratorQuota {
	q := &v1beta1.AcceleratorQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec:       v1beta1.AcceleratorQuotaSpec{Role: role},
	}
	if parent != "" {
		q.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: parent}
	}
	if nominal > 0 {
		q.Spec.Budgets = []v1beta1.AcceleratorBudget{{
			ResourceName:   quotaPassResource,
			ResourceFlavor: quotaPassFlavor,
			Nominal:        *resource.NewQuantity(nominal, resource.DecimalSI),
		}}
	}
	return q
}

// quotaPassQuotas is the tree at rest: a bare root, groupings sized to the
// sum of their leaves, and one equal budget per leaf. Names nest across
// shapes, so the wider shape holds every name of the narrower one.
func quotaPassQuotas(shape quotaPassShape) []client.Object {
	objects := []client.Object{quotaPassQuota(v1beta1.AcceleratorQuotaRootName, "",
		v1beta1.AcceleratorQuotaRoleCohort, 0)}
	leaves, cohorts := shape.leaves(), shape.cohorts
	tenant := 0
	for g := 0; g < cohorts; g++ {
		// The first groupings take one leaf more when the leaves do not
		// split evenly, so every leaf has a parent.
		n := leaves / cohorts
		if g < leaves%cohorts {
			n++
		}
		group := fmt.Sprintf("group-%02d", g)
		objects = append(objects, quotaPassQuota(group, v1beta1.AcceleratorQuotaRootName,
			v1beta1.AcceleratorQuotaRoleCohort, int64(n*quotaPassLeafNominal)))
		for i := 0; i < n; i++ {
			objects = append(objects, quotaPassQuota(fmt.Sprintf("tenant-%02d", tenant), group,
				v1beta1.AcceleratorQuotaRoleClusterQueue, quotaPassLeafNominal))
			tenant++
		}
	}
	return objects
}

// quotaPassFlavorObject is the hardware class the fleet's nodes belong to.
// Its UID is fixed, because the root's capacity rows carry it.
func quotaPassFlavorObject() *kueuev1beta2.ResourceFlavor {
	return &kueuev1beta2.ResourceFlavor{
		ObjectMeta: metav1.ObjectMeta{Name: quotaPassFlavor, UID: types.UID("flavor-gpu-a")},
		Spec:       kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"accelerator": quotaPassFlavor}},
	}
}

// quotaPassNode is one fleet node: eight accelerators of the fleet's flavor,
// Ready and schedulable, with the labels every node carries.
func quotaPassNode(i int) *corev1.Node {
	name := fmt.Sprintf("gpu-node-%04d", i)
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{
			"accelerator":                      quotaPassFlavor,
			"kubernetes.io/hostname":           name,
			"kubernetes.io/arch":               "amd64",
			"kubernetes.io/os":                 "linux",
			"node.kubernetes.io/instance-type": "gpu-8x",
		}},
		Status: corev1.NodeStatus{
			Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}},
			Allocatable: corev1.ResourceList{
				quotaPassResource:     resource.MustParse("8"),
				corev1.ResourceCPU:    resource.MustParse("128"),
				corev1.ResourceMemory: resource.MustParse("1Ti"),
				corev1.ResourcePods:   resource.MustParse("110"),
			},
		},
	}
}

// quotaPassObjects seeds the fake apiserver: the tree, the flavor and every
// node of the fleet.
func quotaPassObjects(shape quotaPassShape) []client.Object {
	objects := quotaPassQuotas(shape)
	objects = append(objects, quotaPassFlavorObject())
	for i := 0; i < shape.nodes; i++ {
		objects = append(objects, quotaPassNode(i))
	}
	return objects
}

// The test registers only the types the pass reads or writes. The fake API server
// builds a REST mapper from this scheme on each apply.
func quotaPassScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	s.AddKnownTypes(corev1.SchemeGroupVersion, &corev1.Node{}, &corev1.NodeList{})
	s.AddKnownTypes(v1beta1.SchemeGroupVersion, &v1beta1.AcceleratorQuota{}, &v1beta1.AcceleratorQuotaList{})
	s.AddKnownTypes(kueuev1beta2.SchemeGroupVersion,
		&kueuev1beta2.ResourceFlavor{}, &kueuev1beta2.ResourceFlavorList{},
		&kueuev1beta2.Cohort{}, &kueuev1beta2.CohortList{},
		&kueuev1beta2.ClusterQueue{}, &kueuev1beta2.ClusterQueueList{},
		&kueuev1beta2.LocalQueue{}, &kueuev1beta2.LocalQueueList{})
	return s
}

// The workload controller and its Kueue backend read through the live reader.
// The fixture settles the tree before the first measured pass.
func newQuotaPass(tb testing.TB, shape quotaPassShape) *fleetfixture.Pass {
	tb.Helper()
	scheme := quotaPassScheme()
	base := fakeclient.New(tb, fakeclient.WithScheme(scheme),
		fakeclient.WithObjects(quotaPassObjects(shape)...),
		fakeclient.WithStatusSubresource(&v1beta1.AcceleratorQuota{}))
	ops := fakeclient.NewOperations()
	writer := fakeclient.Cached(tb, base, ops)
	live := fakeclient.CountingReader(base, ops)
	backend := &kueuebackend.Backend{
		Writer: writer,
		Reader: live,
		Options: kueuebackend.Options{
			FieldManager: quotaPassFieldManager,
			CoverResources: map[corev1.ResourceName]resource.Quantity{
				corev1.ResourceCPU:    resource.MustParse("1k"),
				corev1.ResourceMemory: resource.MustParse("1Ti"),
			},
			EnrolledNamespaces: quotaPassNamespaces,
		},
	}
	r := &Reconciler{
		Client:    writer,
		Scheme:    scheme,
		Log:       fleetfixture.Logger("quota-pass"),
		APIReader: live,
		Options:   tree.Options{RootName: v1beta1.AcceleratorQuotaRootName, MaxDepth: 5},
		Mode:      ModeWorkload,
		Capacity: CapacityOptions{
			Resources:         []string{quotaPassResource},
			HysteresisPercent: 10,
		},
		Materialize: MaterializeOptions{Backend: backend},
	}
	request := ctrl.Request{NamespacedName: client.ObjectKey{Name: v1beta1.AcceleratorQuotaRootName}}
	pass := &fleetfixture.Pass{Ops: ops, Reconcile: func(ctx context.Context) error {
		_, err := r.Reconcile(ctx, request)
		return err
	}}
	settleQuotaPass(tb, pass)
	// An apply can recreate a missing queue. Check the fleet before running the next pass.
	quotaPassAtRest(tb, base, shape)
	checkQuotaPassTargets(tb, shape, pass, backend, writer)
	quotaPassAtRest(tb, base, shape)
	return pass
}

// Every quota write must finish before the fleet is measured. The counters also include subresource calls.
func quotaWrites(requests map[string]int) int {
	var writes int
	for key, count := range requests {
		verb, kind, _ := strings.Cut(key, "/")
		if kind == "AcceleratorQuota" && verb != "get" && verb != "list" && !strings.HasSuffix(verb, "-get") {
			writes += count
		}
	}
	return writes
}

// settleQuotaPass runs passes until one writes no AcceleratorQuota object:
// the first passes claim finalizers, apply the Kueue objects and write every
// status, and the measured pass is the steady one after them.
func settleQuotaPass(tb testing.TB, pass *fleetfixture.Pass) {
	tb.Helper()
	for i := 0; i < 8; i++ {
		pass.Ops.Reset()
		pass.Run(tb)
		if quotaWrites(pass.Ops.APIServer()) == 0 {
			return
		}
	}
	tb.Fatalf("the tree did not come to rest in 8 passes; the last pass still wrote %v", pass.Ops.APIServer())
}

// The measured pass starts with Ready quotas, published capacity and the expected Kueue objects.
func quotaPassAtRest(tb testing.TB, reads client.Reader, shape quotaPassShape) {
	tb.Helper()
	ctx := context.Background()
	var list v1beta1.AcceleratorQuotaList
	if err := reads.List(ctx, &list); err != nil {
		tb.Fatalf("list the settled quotas: %v", err)
	}
	if len(list.Items) != shape.quotas {
		tb.Fatalf("the settled tree holds %d quotas, want %d", len(list.Items), shape.quotas)
	}
	_, violations, err := tree.Build(list.Items, tree.Options{RootName: v1beta1.AcceleratorQuotaRootName})
	if err != nil {
		tb.Fatalf("build the settled tree: %v", err)
	}
	if len(violations) > 0 {
		tb.Fatalf("the settled tree carries %d violations, the first %v; the budget measures a tree at rest",
			len(violations), violations[0])
	}
	for i := range list.Items {
		q := &list.Items[i]
		if !slices.Contains(q.Finalizers, v1beta1.AcceleratorQuotaFinalizer) {
			tb.Fatalf("quota %s has no cleanup finalizer", q.Name)
		}
		if !apimeta.IsStatusConditionTrue(q.Status.Conditions, v1beta1.AcceleratorQuotaMaterialized) {
			tb.Fatalf("quota %s has not applied its Kueue objects", q.Name)
		}
		if ready := apimeta.FindStatusCondition(q.Status.Conditions, v1beta1.AcceleratorQuotaReady); ready == nil ||
			ready.Status != metav1.ConditionTrue {
			tb.Fatalf("node %s is not Ready; the budget measures a tree at rest", q.Name)
		}
	}
	holdQuotaPassCapacity(tb, reads, shape)
	holdQuotaPassObjects(tb, reads, shape)
}

// The node count fixes the fleet size. The root also reports the accelerators on those nodes.
func holdQuotaPassCapacity(tb testing.TB, reads client.Reader, shape quotaPassShape) {
	tb.Helper()
	var nodes corev1.NodeList
	if err := reads.List(context.Background(), &nodes); err != nil {
		tb.Fatalf("list the fleet nodes: %v", err)
	}
	if len(nodes.Items) != shape.nodes {
		tb.Fatalf("fleet has %d nodes, want %d", len(nodes.Items), shape.nodes)
	}
	var root v1beta1.AcceleratorQuota
	if err := reads.Get(context.Background(),
		client.ObjectKey{Name: v1beta1.AcceleratorQuotaRootName}, &root); err != nil {
		tb.Fatalf("read the settled root: %v", err)
	}
	if len(root.Status.Capacity) != 1 {
		tb.Fatalf("root reports %d capacity entries, want 1", len(root.Status.Capacity))
	}
	row := root.Status.Capacity[0]
	want := int64(shape.nodes) * 8
	if row.ResourceName != quotaPassResource || row.ResourceFlavor != quotaPassFlavor || row.Allocatable.CmpInt64(want) != 0 {
		tb.Fatalf("root reports %s %s on %s, want %d %s on %s", row.Allocatable.String(),
			row.ResourceName, row.ResourceFlavor, want, quotaPassResource, quotaPassFlavor)
	}
}

// holdQuotaPassObjects requires every rendered Kueue object to stand: one
// Cohort per grouping with the root, one ClusterQueue per leaf, and one
// LocalQueue per leaf in every enrolled namespace.
func holdQuotaPassObjects(tb testing.TB, reads client.Reader, shape quotaPassShape) {
	tb.Helper()
	ctx := context.Background()
	owned := client.MatchingLabels{v1beta1.AcceleratorQuotaManagedByLabel: quotaPassFieldManager}
	var cohorts kueuev1beta2.CohortList
	if err := reads.List(ctx, &cohorts, owned); err != nil {
		tb.Fatalf("list the settled Cohorts: %v", err)
	}
	var queues kueuev1beta2.ClusterQueueList
	if err := reads.List(ctx, &queues, owned); err != nil {
		tb.Fatalf("list the settled ClusterQueues: %v", err)
	}
	var localQueues kueuev1beta2.LocalQueueList
	if err := reads.List(ctx, &localQueues, owned); err != nil {
		tb.Fatalf("list the settled LocalQueues: %v", err)
	}
	if len(cohorts.Items) != shape.cohorts+1 || len(queues.Items) != shape.leaves() ||
		len(localQueues.Items) != shape.leaves()*len(quotaPassNamespaces) {
		tb.Fatalf("the settled fleet holds %d Cohorts, %d ClusterQueues and %d LocalQueues, want %d, %d and %d",
			len(cohorts.Items), len(queues.Items), len(localQueues.Items),
			shape.cohorts+1, shape.leaves(), shape.leaves()*len(quotaPassNamespaces))
	}
}

func checkCapacityAllocations(t *testing.T, golden *allocbudget.File, shape quotaPassShape) {
	t.Helper()
	nodes := make([]corev1.Node, shape.nodes)
	for i := range nodes {
		nodes[i] = *quotaPassNode(i)
	}
	flavor := quotaPassFlavorObject()
	flavors := []capacity.Flavor{{Name: flavor.Name, UID: flavor.UID, NodeLabels: flavor.Spec.NodeLabels}}
	options := capacity.Options{AcceleratorResources: []string{quotaPassResource}}
	golden.Check(shape.String()+"/capacity-allocations", func() {
		result, err := capacity.Sum(nodes, flavors, options)
		if err != nil || len(result.Capacities) != 1 || result.Capacities[0].Nodes != shape.nodes {
			t.Fatalf("expected capacity from %d nodes, got %+v, error %v", shape.nodes, result, err)
		}
	})
}

// BenchmarkQuotaPass is the wall time, the allocations and the client calls
// of one pass over a quota tree at rest, per shape.
func BenchmarkQuotaPass(b *testing.B) {
	for _, shape := range quotaPassShapes {
		b.Run(shape.String(), func(b *testing.B) {
			pass := newQuotaPass(b, shape)
			pass.Ops.Reset()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				pass.Run(b)
			}
			b.StopTimer()
			fleetfixture.ReportOperations(b, pass.Ops)
		})
	}
}

// The budget holds memory readings within the recorded tolerance and client call counts exactly.
func TestQuotaPassAtRestStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "pass_allocations.json"), *updateQuotaPassGoldens)
	for _, shape := range quotaPassShapes {
		checkCapacityAllocations(t, golden, shape)
		pass := newQuotaPass(t, shape)
		measure := func() { pass.Run(t) }
		golden.Check(shape.String()+"/allocations", measure)
		golden.CheckBytes(shape.String()+"/bytes", measure)
		pass.Ops.Reset()
		pass.Run(t)
		fleetfixture.HoldOperations(golden, shape.String(), pass.Ops)
		holdQuotaPassApplies(t, shape, pass.Ops.APIServer())
		if n := quotaWrites(pass.Ops.APIServer()); n != 0 {
			t.Errorf("%s: the pass wrote %d AcceleratorQuota objects; a tree at rest is not written", shape, n)
		}
	}
	golden.Close()
}

// holdQuotaPassApplies requires one apply per rendered object: the pass
// applies every Cohort, ClusterQueue and LocalQueue on every pass, whether
// or not the tree moved.
func holdQuotaPassApplies(t *testing.T, shape quotaPassShape, requests map[string]int) {
	t.Helper()
	want := map[string]int{
		"apply/Cohort":       shape.cohorts + 1,
		"apply/ClusterQueue": shape.leaves(),
		"apply/LocalQueue":   shape.leaves() * len(quotaPassNamespaces),
	}
	for key, n := range want {
		if requests[key] != n {
			t.Errorf("%s: %s applied %d objects, want one per rendered object (%d)", shape, key, requests[key], n)
		}
	}
}

func TestQuotaWritesCountsEachWriteVerb(t *testing.T) {
	for _, verb := range []string{"create", "update", "patch", "delete", "deleteallof", "apply", "status-update", "status-patch", "status-apply"} {
		if got := quotaWrites(map[string]int{verb + "/AcceleratorQuota": 1}); got != 1 {
			t.Errorf("%s counted %d quota writes, want 1", verb, got)
		}
	}
	readsAndOtherKinds := map[string]int{
		"list/AcceleratorQuota": 1, "get/AcceleratorQuota": 1, "status-get/AcceleratorQuota": 1, "apply/LocalQueue": 1,
	}
	if got := quotaWrites(readsAndOtherKinds); got != 0 {
		t.Errorf("quota reads and other objects counted %d quota writes, want 0", got)
	}
}
