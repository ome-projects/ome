package projection

import (
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/quota/tree"
)

const (
	origin  = "hub-1"
	cluster = "member-a"
	tpu     = "google.com/tpu"
	flavor  = "tpu7x"
)

var cmpQuantity = cmp.Comparer(func(a, b resource.Quantity) bool { return a.Cmp(b) == 0 })

func qty(s string) resource.Quantity { return resource.MustParse(s) }

func qtyPtr(s string) *resource.Quantity {
	q := resource.MustParse(s)
	return &q
}

// budget builds a source budget, optionally with the cluster-local limits and the
// split inputs a projection must drop.
func budget(nominal string, opts ...func(*v1beta1.AcceleratorBudget)) v1beta1.AcceleratorBudget {
	b := v1beta1.AcceleratorBudget{ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty(nominal)}
	for _, o := range opts {
		o(&b)
	}
	return b
}

func withLimits(borrow, lend string) func(*v1beta1.AcceleratorBudget) {
	return func(b *v1beta1.AcceleratorBudget) {
		b.BorrowingLimit = qtyPtr(borrow)
		b.LendingLimit = qtyPtr(lend)
	}
}

func withSplit(b *v1beta1.AcceleratorBudget) {
	b.Policy = v1beta1.AcceleratorQuotaDistributionExplicit
	b.PerCluster = []v1beta1.AcceleratorClusterShare{
		{Cluster: "member-a", Nominal: qty("60")},
		{Cluster: "member-b", Nominal: qty("40")},
	}
}

func node(name, parent string, role v1beta1.AcceleratorQuotaRole,
	budgets ...v1beta1.AcceleratorBudget,
) v1beta1.AcceleratorQuota {
	q := v1beta1.AcceleratorQuota{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			UID:        types.UID("uid-" + name),
			Generation: 7,
		},
		Spec: v1beta1.AcceleratorQuotaSpec{
			Role:    role,
			Budgets: budgets,
		},
	}
	if parent != "" {
		q.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: parent}
	}
	return q
}

// fleet is root -> org -> {team-a, team-b}, the smallest tree with a grouping
// tier to project and a sibling to leave out.
func fleet(t *testing.T, leafBudgets ...v1beta1.AcceleratorBudget) *tree.Tree {
	t.Helper()
	if len(leafBudgets) == 0 {
		leafBudgets = []v1beta1.AcceleratorBudget{budget("100")}
	}
	nodes := []v1beta1.AcceleratorQuota{
		node("root", "", v1beta1.AcceleratorQuotaRoleCohort),
		node("org", "root", v1beta1.AcceleratorQuotaRoleCohort, budget("200")),
		node("team-a", "org", v1beta1.AcceleratorQuotaRoleClusterQueue, leafBudgets...),
		node("team-b", "org", v1beta1.AcceleratorQuotaRoleClusterQueue, budget("50")),
	}
	built, _, err := tree.Build(nodes, tree.Options{RootName: "root", MaxDepth: 5})
	if err != nil {
		t.Fatalf("tree.Build() error = %v", err)
	}
	return built
}

func names(objs []*v1beta1.AcceleratorQuota) []string {
	out := make([]string, 0, len(objs))
	for _, o := range objs {
		out = append(out, o.Name)
	}
	return out
}

func find(objs []*v1beta1.AcceleratorQuota, name string) *v1beta1.AcceleratorQuota {
	for _, o := range objs {
		if o.Name == name {
			return o
		}
	}
	return nil
}

// Which nodes travel is decided by the arithmetic, never by a selector. Getting
// the set wrong is silent in both directions: a missing ancestor leaves the
// leaf's parentRef dangling so the member's tree never assembles, and an extra
// leaf creates a queue for a tenant that cluster cannot serve.
func TestForSelectsTheMatchedSet(t *testing.T) {
	tests := []struct {
		name       string
		allowances []Allowance
		want       []string
	}{
		{
			name:       "a matched leaf brings its ancestors but not the root",
			allowances: []Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")}},
			want:       []string{"org", "team-a"},
		},
		{
			name: "two matched leaves share one ancestor",
			allowances: []Allowance{
				{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")},
				{Node: "team-b", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("40")},
			},
			want: []string{"org", "team-a", "team-b"},
		},
		{
			// Resolve hands over a zero share only where the leaf belongs, so it
			// is rendered like any other.
			name:       "a leaf with a zero share is projected",
			allowances: []Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("0")}},
			want:       []string{"org", "team-a"},
		},
		{
			// An org tier alone would be topology for a tenant that is not there.
			name:       "a cluster with no allowances receives nothing at all",
			allowances: nil,
			want:       []string{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := For(fleet(t), cluster, tc.allowances, Options{Origin: origin})
			if err != nil {
				t.Fatalf("For() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, names(got)); diff != "" {
				t.Errorf("projected set mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// A projection is a resolved number wearing the source's shape. Everything that
// describes how the number was reached is dropped, because a member that could
// see the split could re-derive a different one.
func TestForRendersALeaf(t *testing.T) {
	src := fleet(t, budget("100", withLimits("20", "10"), withSplit))
	got, err := For(src, cluster,
		[]Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")}},
		Options{Origin: origin})
	if err != nil {
		t.Fatalf("For() error = %v", err)
	}

	leaf := find(got, "team-a")
	if leaf == nil {
		t.Fatal("team-a was not projected")
	}

	want := v1beta1.AcceleratorQuotaSpec{
		Role:      v1beta1.AcceleratorQuotaRoleClusterQueue,
		ParentRef: &v1beta1.AcceleratorQuotaParentRef{Name: "org"},
		Budgets: []v1beta1.AcceleratorBudget{{
			ResourceName:   tpu,
			ResourceFlavor: flavor,
			// The share, not the fleet total.
			Nominal: qty("60"),
			// Cluster-local limits Kueue enforces on the member. With no limit
			// of the cluster's own and a share above the lending limit, both
			// are copied from the budget rather than split.
			BorrowingLimit: qtyPtr("20"),
			LendingLimit:   qtyPtr("10"),
			// Policy and PerCluster deliberately absent.
		}},
	}
	if diff := cmp.Diff(want, leaf.Spec, cmpQuantity); diff != "" {
		t.Errorf("projected leaf spec mismatch (-want +got):\n%s", diff)
	}

	wantMeta := map[string]string{
		v1beta1.AcceleratorQuotaOriginUIDAnnotation:        "uid-team-a",
		v1beta1.AcceleratorQuotaSourceGenerationAnnotation: "7",
		v1beta1.AcceleratorQuotaClusterAnnotation:          cluster,
	}
	if diff := cmp.Diff(wantMeta, leaf.Annotations); diff != "" {
		t.Errorf("projection marks mismatch (-want +got):\n%s", diff)
	}
	if got := leaf.Labels[v1beta1.AcceleratorQuotaOriginLabel]; got != origin {
		t.Errorf("origin label = %q, want %q", got, origin)
	}
}

// A cluster's own borrowing limit, resolved onto its allowance, replaces the
// budget's on that cluster's copy only, so one leaf can borrow more where it
// runs more of its work.
func TestForRendersEachClustersBorrowingLimit(t *testing.T) {
	tests := []struct {
		name   string
		budget v1beta1.AcceleratorBudget
		own    *resource.Quantity
		want   *resource.Quantity
	}{
		{
			name:   "the cluster's own limit replaces the budget's",
			budget: budget("100", withLimits("20", "10"), withSplit),
			own:    qtyPtr("50"),
			want:   qtyPtr("50"),
		},
		{
			name:   "a cluster without its own limit takes the budget's",
			budget: budget("100", withLimits("20", "10"), withSplit),
			want:   qtyPtr("20"),
		},
		{
			// Zero is a limit, not an absence: the cluster may not borrow even
			// though the rest of the fleet may.
			name:   "a zero cluster limit stops borrowing on that cluster",
			budget: budget("100", withLimits("20", "10"), withSplit),
			own:    qtyPtr("0"),
			want:   qtyPtr("0"),
		},
		{
			name:   "a cluster limit applies without a budget limit",
			budget: budget("100", withSplit),
			own:    qtyPtr("50"),
			want:   qtyPtr("50"),
		},
		{
			name:   "a cluster with no limit anywhere carries none",
			budget: budget("100", withSplit),
			want:   nil,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := For(fleet(t, tc.budget), cluster,
				[]Allowance{{
					Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor,
					Nominal: qty("60"), BorrowingLimit: tc.own,
				}},
				Options{Origin: origin})
			if err != nil {
				t.Fatalf("For() error = %v", err)
			}
			leaf := find(got, "team-a")
			if leaf == nil {
				t.Fatal("team-a was not projected")
			}
			budgets := leaf.Spec.Budgets
			if len(budgets) != 1 {
				t.Fatalf("projected %d budgets, want 1", len(budgets))
			}
			if diff := cmp.Diff(tc.want, budgets[0].BorrowingLimit, cmpQuantity); diff != "" {
				t.Errorf("borrowingLimit mismatch (-want +got):\n%s", diff)
			}
			if budgets[0].PerCluster != nil {
				t.Errorf("projected budget carries perCluster %v, want none", budgets[0].PerCluster)
			}
		})
	}
}

// A copy lends at most its share. Kueue rejects a ClusterQueue whose
// lendingLimit exceeds its nominalQuota, which would leave the leaf without a
// queue on that cluster, including a zero-share cluster kept for borrowing.
func TestForLendsAtMostTheShare(t *testing.T) {
	tests := []struct {
		name    string
		lending *resource.Quantity
		share   string
		want    *resource.Quantity
	}{
		{name: "a limit within the share is copied", lending: qtyPtr("10"), share: "60", want: qtyPtr("10")},
		{name: "a limit above the share lends the whole share", lending: qtyPtr("10"), share: "4", want: qtyPtr("4")},
		{name: "a zero share lends nothing", lending: qtyPtr("10"), share: "0", want: qtyPtr("0")},
		{name: "no limit stays unset", share: "4", want: nil},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			src := budget("100", withSplit, func(b *v1beta1.AcceleratorBudget) { b.LendingLimit = tc.lending })
			got, err := For(fleet(t, src), cluster,
				[]Allowance{{
					Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor,
					Nominal: qty(tc.share), BorrowingLimit: qtyPtr("50"),
				}},
				Options{Origin: origin})
			if err != nil {
				t.Fatalf("For() error = %v", err)
			}
			leaf := find(got, "team-a")
			if leaf == nil {
				t.Fatal("team-a was not projected")
			}
			if diff := cmp.Diff(tc.want, leaf.Spec.Budgets[0].LendingLimit, cmpQuantity); diff != "" {
				t.Errorf("lendingLimit mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// An ancestor travels for one reason: so the leaf's parentRef resolves. It
// carries no allowance of its own, because a fleet total means nothing on one
// cluster and a budget-less node is unconstrained for containment there.
func TestForRendersAnAncestorAsTopologyOnly(t *testing.T) {
	got, err := For(fleet(t), cluster,
		[]Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")}},
		Options{Origin: origin})
	if err != nil {
		t.Fatalf("For() error = %v", err)
	}

	org := find(got, "org")
	if org == nil {
		t.Fatal("org was not projected")
	}
	want := v1beta1.AcceleratorQuotaSpec{
		Role:      v1beta1.AcceleratorQuotaRoleCohort,
		ParentRef: &v1beta1.AcceleratorQuotaParentRef{Name: "root"},
	}
	if diff := cmp.Diff(want, org.Spec, cmpQuantity); diff != "" {
		t.Errorf("projected ancestor spec mismatch (-want +got):\n%s", diff)
	}
	if org.Labels[v1beta1.AcceleratorQuotaOriginLabel] != origin {
		t.Error("an ancestor was projected without the origin mark, so a sweep could not reap it")
	}
}

// The member's own controller creates the root and derives that cluster's
// capacity onto its status. A projected root would put two writers on one
// object, which is exactly what the origin marking exists to prevent.
func TestForNeverProjectsTheRoot(t *testing.T) {
	got, err := For(fleet(t), cluster,
		[]Allowance{
			{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")},
			{Node: "team-b", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("40")},
		},
		Options{Origin: origin})
	if err != nil {
		t.Fatalf("For() error = %v", err)
	}
	if find(got, "root") != nil {
		t.Error("the root was projected; the member creates its own")
	}
}

// What cannot be rendered must say so rather than emit a partial tree: a
// projection is applied with server-side apply, so a wrong object is not a
// failed write but a wrong budget a member will happily enforce.
func TestForRejects(t *testing.T) {
	tests := []struct {
		name       string
		cluster    string
		origin     string
		allowances []Allowance
		wantErr    string
	}{
		{
			name: "no origin to mark the copy with", cluster: cluster, origin: "",
			allowances: []Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("1")}},
			wantErr:    "no origin configured",
		},
		{
			name: "no cluster named", cluster: "", origin: origin,
			allowances: []Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("1")}},
			wantErr:    "no cluster named",
		},
		{
			name: "an allowance for a node that is not in the tree", cluster: cluster, origin: origin,
			allowances: []Allowance{{Node: "ghost", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("1")}},
			wantErr:    "not in the tree",
		},
		{
			// A grouping tier materializes no queue, so a share there has
			// nowhere to land.
			name: "an allowance on a grouping tier", cluster: cluster, origin: origin,
			allowances: []Allowance{{Node: "org", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("1")}},
			wantErr:    "not a leaf",
		},
		{
			// Resolving a budget the source never wrote would invent an
			// allowance nobody authorized.
			name: "an allowance for a budget the node does not have", cluster: cluster, origin: origin,
			allowances: []Allowance{{Node: "team-a", ResourceName: "nvidia.com/gpu", ResourceFlavor: flavor, Nominal: qty("1")}},
			wantErr:    "no budget for",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := For(fleet(t), tc.cluster, tc.allowances, Options{Origin: tc.origin})
			if err == nil {
				t.Fatalf("For() = %v, want an error naming %q", names(got), tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("For() = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

// Two passes over unchanged inputs must render the same objects, or every pass
// would rewrite every projection in the fleet and re-materialize every queue.
func TestForIsDeterministicAndDoesNotMutate(t *testing.T) {
	src := fleet(t, budget("100", withLimits("20", "10"), withSplit))
	allowances := []Allowance{
		{Node: "team-b", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("40")},
		{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")},
	}

	first, err := For(src, cluster, allowances, Options{Origin: origin})
	if err != nil {
		t.Fatalf("For() error = %v", err)
	}
	second, err := For(src, cluster, allowances, Options{Origin: origin})
	if err != nil {
		t.Fatalf("second For() error = %v", err)
	}
	if diff := cmp.Diff(first, second, cmpQuantity); diff != "" {
		t.Errorf("rendering is not deterministic (-first +second):\n%s", diff)
	}

	// The source keeps its split: rendering reads the tree, and a tree shared
	// with every other cluster's pass cannot be edited by one of them.
	team, _ := src.Node("team-a")
	if len(team.Quota.Spec.Budgets[0].PerCluster) != 2 {
		t.Error("rendering stripped the split from the source rather than from the copy")
	}
	if team.Quota.Spec.Budgets[0].Nominal.Cmp(qty("100")) != 0 {
		t.Error("rendering overwrote the source's fleet total with a share")
	}
}

// The copies are applied to a member one at a time, and the member's webhook
// rejects a node whose parentRef resolves to nothing yet — so the order For
// returns them in is part of the contract, not a presentation detail.
//
// Sorting by name alone satisfies this only when every parent happens to sort
// before its children; a parent whose name sorts after its child's breaks it.
func TestForOrdersParentsBeforeChildren(t *testing.T) {
	tests := []struct {
		name  string
		nodes []v1beta1.AcceleratorQuota
		leaf  string
		want  []string
	}{
		{
			name: "a leaf whose name sorts before its parent",
			nodes: []v1beta1.AcceleratorQuota{
				node("root", "", v1beta1.AcceleratorQuotaRoleCohort),
				node("sim-tenants", "root", v1beta1.AcceleratorQuotaRoleCohort),
				node("sim-serving", "sim-tenants", v1beta1.AcceleratorQuotaRoleClusterQueue,
					budget("100")),
			},
			leaf: "sim-serving",
			want: []string{"sim-tenants", "sim-serving"},
		},
		{
			name: "a leaf whose name sorts after its parent",
			nodes: []v1beta1.AcceleratorQuota{
				node("root", "", v1beta1.AcceleratorQuotaRoleCohort),
				node("org", "root", v1beta1.AcceleratorQuotaRoleCohort),
				node("team-a", "org", v1beta1.AcceleratorQuotaRoleClusterQueue,
					budget("100")),
			},
			leaf: "team-a",
			want: []string{"org", "team-a"},
		},
		{
			// Every tier reversed against the alphabet, so a sort that is not
			// depth-first gets all of them wrong rather than one.
			name: "every tier of a deep tree sorts against the alphabet",
			nodes: []v1beta1.AcceleratorQuota{
				node("root", "", v1beta1.AcceleratorQuotaRoleCohort),
				node("ccc", "root", v1beta1.AcceleratorQuotaRoleCohort),
				node("bbb", "ccc", v1beta1.AcceleratorQuotaRoleCohort),
				node("aaa", "bbb", v1beta1.AcceleratorQuotaRoleClusterQueue,
					budget("100")),
			},
			leaf: "aaa",
			want: []string{"ccc", "bbb", "aaa"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			built, _, err := tree.Build(tc.nodes, tree.Options{RootName: "root", MaxDepth: 5})
			if err != nil {
				t.Fatalf("tree.Build() error = %v", err)
			}
			got, err := For(built, cluster,
				[]Allowance{{Node: tc.leaf, ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("60")}},
				Options{Origin: origin})
			if err != nil {
				t.Fatalf("For() error = %v", err)
			}
			if diff := cmp.Diff(tc.want, names(got)); diff != "" {
				t.Errorf("apply order mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

// Member quotas receive independent copies of the preemption policy.

func projectPreemptionLeaf(t *testing.T, source *tree.Tree, member string) *v1beta1.AcceleratorQuota {
	t.Helper()
	got, err := For(source, member,
		[]Allowance{{Node: "team-a", ResourceName: tpu, ResourceFlavor: flavor, Nominal: qty("50")}},
		Options{Origin: origin})
	require.NoError(t, err)
	require.Nil(t, find(got, "org").Spec.Preemption, "grouping nodes must not acquire a leaf policy")
	leaf := find(got, "team-a")
	require.NotNil(t, leaf)
	return leaf
}

func TestForPreservesOptionalPreemptionPolicy(t *testing.T) {
	for name, policy := range map[string]*v1beta1.AcceleratorQuotaPreemption{
		"absent":       nil,
		"empty":        {},
		"partial":      {ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionAny},
		"nested empty": {BorrowWithinCohort: &v1beta1.AcceleratorQuotaBorrowWithinCohort{}},
	} {
		t.Run(name, func(t *testing.T) {
			source := fleet(t)
			leaf, _ := source.Node("team-a")
			leaf.Quota.Spec.Preemption = policy
			got := projectPreemptionLeaf(t, source, cluster)
			require.Equal(t, policy, got.Spec.Preemption)
		})
	}
}

func TestForCopiesPreemptionIndependentlyToEachMember(t *testing.T) {
	source := fleet(t)
	leaf, _ := source.Node("team-a")
	leaf.Quota.Spec.Preemption = &v1beta1.AcceleratorQuotaPreemption{
		ReclaimWithinCohort: v1beta1.AcceleratorQuotaPreemptionAny,
		WithinClusterQueue:  v1beta1.AcceleratorQuotaPreemptionLowerOrNewerEqualPriority,
		BorrowWithinCohort: &v1beta1.AcceleratorQuotaBorrowWithinCohort{
			Policy:               v1beta1.AcceleratorQuotaPreemptionLowerPriority,
			MaxPriorityThreshold: ptr.To[int32](0),
		},
	}
	first := projectPreemptionLeaf(t, source, "member-a").Spec.Preemption
	second := projectPreemptionLeaf(t, source, "member-b").Spec.Preemption
	require.Equal(t, leaf.Quota.Spec.Preemption, first)
	require.Equal(t, leaf.Quota.Spec.Preemption, second)

	first.ReclaimWithinCohort = v1beta1.AcceleratorQuotaPreemptionNever
	first.WithinClusterQueue = v1beta1.AcceleratorQuotaPreemptionNever
	first.BorrowWithinCohort.Policy = v1beta1.AcceleratorQuotaPreemptionNever
	*first.BorrowWithinCohort.MaxPriorityThreshold = 100
	require.Equal(t, v1beta1.AcceleratorQuotaPreemptionAny, second.ReclaimWithinCohort)
	require.Equal(t, v1beta1.AcceleratorQuotaPreemptionLowerOrNewerEqualPriority, second.WithinClusterQueue)
	require.Equal(t, v1beta1.AcceleratorQuotaPreemptionLowerPriority, second.BorrowWithinCohort.Policy)
	require.Zero(t, *second.BorrowWithinCohort.MaxPriorityThreshold)
	require.Equal(t, second, leaf.Quota.Spec.Preemption, "editing one member must not change the hub or another member")
}
