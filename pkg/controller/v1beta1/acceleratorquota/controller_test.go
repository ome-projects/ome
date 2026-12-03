package acceleratorquota

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	kueuebackend "sigs.k8s.io/ome/pkg/quota/backend/kueue"
	"sigs.k8s.io/ome/pkg/quota/capacity"
	"sigs.k8s.io/ome/pkg/quota/tree"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

const rootName = "root"

// nodeState is the slice of status this suite asserts on. Comparing a whole map
// of these with cmp.Diff reports every node that drifted in one failure, rather
// than stopping at whichever field an assertion happened to check first — which
// matters here because the controller is whole-tree: one node's edit can move
// another node's verdict, and a regression usually shows up on the node you were
// not looking at.
//
// Timestamps and messages are excluded deliberately. LastTransitionTime is not
// reproducible, and messages carry running totals that would make every table
// entry a transcription exercise; the cases that turn on message content assert
// it separately.
type nodeState struct {
	Parent   string
	Ready    metav1.ConditionStatus
	Degraded metav1.ConditionStatus
	Reason   string
}

func budget(nominal string) v1beta1.AcceleratorBudget {
	return v1beta1.AcceleratorBudget{
		ResourceName:   "google.com/tpu",
		ResourceFlavor: "tpu7x",
		Nominal:        resource.MustParse(nominal),
	}
}

func cohort(name, parent string, budgets ...v1beta1.AcceleratorBudget) *v1beta1.AcceleratorQuota {
	q := &v1beta1.AcceleratorQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec: v1beta1.AcceleratorQuotaSpec{
			Role:    v1beta1.AcceleratorQuotaRoleCohort,
			Budgets: budgets,
		},
	}
	if parent != "" {
		q.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: parent}
	}
	return q
}

func leaf(name, parent string, budgets ...v1beta1.AcceleratorBudget) *v1beta1.AcceleratorQuota {
	return &v1beta1.AcceleratorQuota{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 1},
		Spec: v1beta1.AcceleratorQuotaSpec{
			Role:      v1beta1.AcceleratorQuotaRoleClusterQueue,
			ParentRef: &v1beta1.AcceleratorQuotaParentRef{Name: parent},
			Budgets:   budgets,
		},
	}
}

func newReconciler(t *testing.T, objs ...client.Object) (*Reconciler, client.WithWatch) {
	t.Helper()
	s := fakeclient.Scheme(t)
	c := fakeclient.New(t, fakeclient.WithScheme(s), fakeclient.WithObjects(objs...), fakeclient.WithStatusSubresource(&v1beta1.AcceleratorQuota{}))
	return &Reconciler{
		Client:    c,
		Scheme:    s,
		Log:       logf.Log.WithName("test"),
		APIReader: c,
		Options:   tree.Options{RootName: rootName, MaxDepth: 5},
	}, c
}

// observe projects every node's status into the comparable shape above.
func observe(t *testing.T, c client.Client) map[string]nodeState {
	t.Helper()
	var list v1beta1.AcceleratorQuotaList
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatalf("list: %v", err)
	}
	out := make(map[string]nodeState, len(list.Items))
	for i := range list.Items {
		q := &list.Items[i]
		st := nodeState{Parent: q.Status.Parent}
		if c := apimeta.FindStatusCondition(q.Status.Conditions, v1beta1.AcceleratorQuotaReady); c != nil {
			st.Ready = c.Status
		}
		if c := apimeta.FindStatusCondition(q.Status.Conditions, v1beta1.AcceleratorQuotaDegraded); c != nil {
			st.Degraded = c.Status
			st.Reason = c.Reason
		}
		out[q.Name] = st
	}
	return out
}

func resourceVersions(t *testing.T, c client.Client) map[string]string {
	t.Helper()
	var list v1beta1.AcceleratorQuotaList
	if err := c.List(context.Background(), &list); err != nil {
		t.Fatalf("list: %v", err)
	}
	out := make(map[string]string, len(list.Items))
	for i := range list.Items {
		out[list.Items[i].Name] = list.Items[i].ResourceVersion
	}
	return out
}

func degradedMessage(t *testing.T, c client.Client, name string) string {
	t.Helper()
	var q v1beta1.AcceleratorQuota
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, &q); err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	cond := apimeta.FindStatusCondition(q.Status.Conditions, v1beta1.AcceleratorQuotaDegraded)
	if cond == nil {
		t.Fatalf("%s: no Degraded condition", name)
	}
	return cond.Message
}

// ok and bad are the two whole-node verdicts, spelled once so a table row reads
// as the shape of the tree rather than a wall of condition constants.
func ok(parent string) nodeState {
	return nodeState{
		Parent: parent,
		Ready:  metav1.ConditionTrue, Degraded: metav1.ConditionFalse,
		Reason: v1beta1.AcceleratorQuotaReasonAdmitted,
	}
}

func bad(parent, reason string) nodeState {
	return nodeState{
		Parent: parent,
		Ready:  metav1.ConditionFalse, Degraded: metav1.ConditionTrue,
		Reason: reason,
	}
}

// TestReconcile_FixedTrees_WritesPositionAndConditionsOnEveryNode drives one pass over a fixed tree and compares the resulting
// status of EVERY node at once.
func TestReconcile_FixedTrees_WritesPositionAndConditionsOnEveryNode(t *testing.T) {
	tests := []struct {
		name   string
		quotas []client.Object
		want   map[string]nodeState
		// wantMessage, when set, additionally requires the named node's Degraded
		// message to contain the substring — used where the numbers in the
		// message are the point.
		wantMessage map[string]string
	}{
		{
			name: "well-formed tree reports position and Ready",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("100")),
				leaf("team-a", "org", budget("60")),
				leaf("team-b", "org", budget("40")),
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"org":    ok(rootName),
				"team-a": ok("org"),
				"team-b": ok("org"),
			},
		},
		{
			// The parent is blamed, and the freeze reaches every descendant —
			// otherwise they would materialize under a parent that is not there.
			name: "containment bust blames the parent and freezes its subtree",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("50")),
				leaf("big", "org", budget("60")),
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"org":    bad(rootName, v1beta1.AcceleratorQuotaReasonContainmentViolated),
				"big":    bad("org", v1beta1.AcceleratorQuotaReasonContainmentViolated),
			},
			wantMessage: map[string]string{
				"org": "children total 60",
				// The descendant inherits the ancestor's cause verbatim, so an
				// operator is pointed at the node that needs the edit.
				"big": "children total 60",
			},
		},
		{
			// An unreachable node must carry no position at all; a leftover path
			// is what a materializer would act on.
			name: "dangling parent marks the node and its descendants",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("x1", "ghost"),
				leaf("x2", "x1", budget("1")),
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"x1":     bad("", v1beta1.AcceleratorQuotaReasonParentMissing),
				"x2":     bad("x1", v1beta1.AcceleratorQuotaReasonUnreachable),
			},
			wantMessage: map[string]string{"x2": `ancestor "x1" is unresolved`},
		},
		{
			// A broken node must not cost the controller its view of the sound
			// ones, or one bad edit freezes the fleet.
			name: "a broken node does not disturb a sound sibling subtree",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				leaf("good", rootName, budget("10")),
				leaf("orphan", "ghost", budget("1")),
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"good":   ok(rootName),
				"orphan": bad("", v1beta1.AcceleratorQuotaReasonParentMissing),
			},
		},
		{
			name: "leaf with no budget is rejected by the node-kind check",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				leaf("empty", rootName),
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"empty":  bad(rootName, v1beta1.AcceleratorQuotaReasonNodeKindInvalid),
			},
		},
		{
			name:   "an empty fleet is not a violation",
			quotas: nil,
			want:   map[string]nodeState{},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, c := newReconciler(t, tc.quotas...)
			if _, err := r.Reconcile(context.Background(), ctrl.Request{}); err != nil {
				t.Fatalf("Reconcile: %v", err)
			}
			if diff := cmp.Diff(tc.want, observe(t, c)); diff != "" {
				t.Errorf("node status mismatch (-want +got):\n%s", diff)
			}
			for node, want := range tc.wantMessage {
				if got := degradedMessage(t, c, node); !strings.Contains(got, want) {
					t.Errorf("%s: Degraded message = %q, want it to contain %q", node, got, want)
				}
			}
		})
	}
}

// TestReconcile_EditBetweenPasses_UpdatesAffectedNodesAndNoOpWritesNothing drives two passes with an edit in between. It is
// separate from TestReconcile_FixedTrees_WritesPositionAndConditionsOnEveryNode because the interesting property is what CHANGES:
// a verdict moving to a node the edit did not touch, a stale condition clearing,
// or — for a no-op edit — nothing being written at all.
func TestReconcile_EditBetweenPasses_UpdatesAffectedNodesAndNoOpWritesNothing(t *testing.T) {
	tests := []struct {
		name   string
		quotas []client.Object
		// edit runs between the two reconciles. Nil means the second pass sees
		// exactly what the first did.
		edit func(t *testing.T, c client.Client)
		want map[string]nodeState
		// wantUnchanged names the nodes whose resourceVersion must not move
		// across the second pass.
		wantUnchanged []string
	}{
		{
			// The edit is on the CHILD; the node whose verdict flips is the
			// PARENT. A per-object reconciler would miss this.
			name: "growing a child past its parent degrades the parent",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("100")),
				leaf("team-a", "org", budget("60")),
			},
			edit: func(t *testing.T, c client.Client) {
				setNominal(t, c, "team-a", "500")
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"org":    bad(rootName, v1beta1.AcceleratorQuotaReasonContainmentViolated),
				"team-a": bad("org", v1beta1.AcceleratorQuotaReasonContainmentViolated),
			},
		},
		{
			name: "repairing a budget clears Degraded on the whole subtree",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("50")),
				leaf("big", "org", budget("60")),
			},
			edit: func(t *testing.T, c client.Client) {
				setNominal(t, c, "big", "40")
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"org":    ok(rootName),
				"big":    ok("org"),
			},
		},
		{
			// A resync tick must not rewrite status, or the controller spins its
			// own watch forever.
			name: "a no-op pass writes nothing",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				leaf("team-a", rootName, budget("60")),
			},
			edit: nil,
			want: map[string]nodeState{
				rootName: ok(""),
				"team-a": ok(rootName),
			},
			wantUnchanged: []string{rootName, "team-a"},
		},
		{
			// Deleting a parent must clear the child's previously-written
			// position, not leave it advertising a path into a tree that is gone.
			name: "deleting a parent clears its child's position",
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("100")),
				leaf("team-a", "org", budget("60")),
			},
			edit: func(t *testing.T, c client.Client) {
				del := &v1beta1.AcceleratorQuota{ObjectMeta: metav1.ObjectMeta{Name: "org"}}
				if err := c.Delete(context.Background(), del); err != nil {
					t.Fatalf("delete org: %v", err)
				}
			},
			want: map[string]nodeState{
				rootName: ok(""),
				"team-a": bad("", v1beta1.AcceleratorQuotaReasonParentMissing),
			},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			r, c := newReconciler(t, tc.quotas...)
			if _, err := r.Reconcile(ctx, ctrl.Request{}); err != nil {
				t.Fatalf("first Reconcile: %v", err)
			}
			before := resourceVersions(t, c)

			if tc.edit != nil {
				tc.edit(t, c)
			}
			if _, err := r.Reconcile(ctx, ctrl.Request{}); err != nil {
				t.Fatalf("second Reconcile: %v", err)
			}

			if diff := cmp.Diff(tc.want, observe(t, c)); diff != "" {
				t.Errorf("node status mismatch (-want +got):\n%s", diff)
			}
			after := resourceVersions(t, c)
			for _, name := range tc.wantUnchanged {
				if before[name] != after[name] {
					t.Errorf("%s: status was rewritten on a no-op pass (resourceVersion %s -> %s)",
						name, before[name], after[name])
				}
			}
		})
	}
}

func setNominal(t *testing.T, c client.Client, name, nominal string) {
	t.Helper()
	var q v1beta1.AcceleratorQuota
	if err := c.Get(context.Background(), client.ObjectKey{Name: name}, &q); err != nil {
		t.Fatalf("get %s: %v", name, err)
	}
	q.Spec.Budgets[0].Nominal = resource.MustParse(nominal)
	if err := c.Update(context.Background(), &q); err != nil {
		t.Fatalf("update %s: %v", name, err)
	}
}

// TestReconcile_ResyncSetOrRootUnset_RequeuesOrFailsHard covers the pass-level outcome — the error and the requeue —
// independently of what any node's status says.
func TestReconcile_ResyncSetOrRootUnset_RequeuesOrFailsHard(t *testing.T) {
	tests := []struct {
		name             string
		rootName         string
		resync           time.Duration
		quotas           []client.Object
		wantErr          error
		wantRequeueAfter time.Duration
	}{
		{
			name:     "resync interval is requeued",
			rootName: rootName,
			resync:   90 * time.Second,
			quotas:   []client.Object{cohort(rootName, "", budget("1"))},

			wantRequeueAfter: 90 * time.Second,
		},
		{
			name:     "an unset interval leaves reconciles event-driven",
			rootName: rootName,
			quotas:   []client.Object{cohort(rootName, "", budget("1"))},
		},
		{
			// A violation is user-caused and unfixable by retrying, so it must
			// not become an error: that would swap a calm resync cadence for
			// backoff hot-looping and drop the tick that lets a clock-clearable
			// violation recover.
			name:     "a violating tree is not an error",
			rootName: rootName,
			resync:   30 * time.Second,
			quotas: []client.Object{
				cohort(rootName, "", budget("128")),
				cohort("org", rootName, budget("50")),
				leaf("big", "org", budget("60")),
			},
			wantRequeueAfter: 30 * time.Second,
		},
		{
			// A configuration failure must surface, not be mistaken for a fleet
			// with nothing to reconcile.
			name:     "an unset root name is a hard error",
			rootName: "",
			quotas:   []client.Object{cohort(rootName, "", budget("1"))},
			wantErr:  tree.ErrRootNameUnset,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r, _ := newReconciler(t, tc.quotas...)
			r.Options.RootName = tc.rootName
			r.ResyncInterval = tc.resync

			res, err := r.Reconcile(context.Background(), ctrl.Request{})
			switch {
			case tc.wantErr != nil && !errors.Is(err, tc.wantErr):
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			case tc.wantErr == nil && err != nil:
				t.Fatalf("unexpected error: %v", err)
			}
			if res.RequeueAfter != tc.wantRequeueAfter {
				t.Errorf("RequeueAfter = %v, want %v", res.RequeueAfter, tc.wantRequeueAfter)
			}
		})
	}
}

// TestReconcile_NodeNotYetInCache_IsStillReadAndMarked pins the reason APIReader exists: a node
// the cache has not caught up on must still be judged, or the controller clears
// a Degraded that is still true.
func TestReconcile_NodeNotYetInCache_IsStillReadAndMarked(t *testing.T) {
	r, c := newReconciler(t, cohort(rootName, "", budget("128")))
	ctx := context.Background()

	if err := c.Create(ctx, leaf("late", "ghost", budget("1"))); err != nil {
		t.Fatalf("create: %v", err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	want := map[string]nodeState{
		rootName: ok(""),
		"late":   bad("", v1beta1.AcceleratorQuotaReasonParentMissing),
	}
	if diff := cmp.Diff(want, observe(t, c)); diff != "" {
		t.Errorf("node status mismatch (-want +got):\n%s", diff)
	}
}

func TestSetupWithManager_RootNameUnset_ReturnsError(t *testing.T) {
	tests := []struct {
		name     string
		rootName string
		wantErr  error
	}{
		{name: "rejects a missing root name", rootName: "", wantErr: tree.ErrRootNameUnset},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &Reconciler{
				APIReader: fakeclient.New(t),
				Options:   tree.Options{RootName: tc.rootName},
			}
			err := r.SetupWithManager(nil)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// A projection's own generation is object-local, so it says nothing about which
// source revision the copy reflects. The echoed number is what makes remote
// progress comparable from the management plane -- and it has to mean
// "materialized", not "received", or the hub reads work that has not happened.
func TestMaterializedSourceGeneration_AnnotationAndCondition_ReportsOnlyMaterialized(t *testing.T) {
	projected := func(stamp string, held int64) *v1beta1.AcceleratorQuota {
		q := leaf("team", rootName)
		if stamp != "" {
			q.Annotations = map[string]string{
				v1beta1.AcceleratorQuotaSourceGenerationAnnotation: stamp,
			}
		}
		q.Status.SourceGeneration = held
		return q
	}
	materialized := func(ok bool) v1beta1.AcceleratorQuotaStatus {
		status := metav1.ConditionFalse
		if ok {
			status = metav1.ConditionTrue
		}
		return v1beta1.AcceleratorQuotaStatus{Conditions: []metav1.Condition{{
			Type:               v1beta1.AcceleratorQuotaMaterialized,
			Status:             status,
			Reason:             "Test",
			LastTransitionTime: metav1.Now(),
		}}}
	}

	tests := []struct {
		name    string
		current *v1beta1.AcceleratorQuota
		status  v1beta1.AcceleratorQuotaStatus
		want    int64
	}{
		{
			name:    "a materialized projection reports what it was given",
			current: projected("7", 0),
			status:  materialized(true),
			want:    7,
		},
		{
			// Received is not materialized. Reporting 9 here would tell the hub
			// its newest revision is live on a member that has not written it.
			name:    "a projection that has not materialized holds its last number",
			current: projected("9", 7),
			status:  materialized(false),
			want:    7,
		},
		{
			// An admin-authored node has no source anywhere else, so any number
			// here would be an invention.
			name:    "a locally authored node reports nothing",
			current: projected("", 0),
			status:  materialized(true),
			want:    0,
		},
		{
			// The annotation is the projector's to write, so a value that will
			// not parse was edited by hand. Zero would read as "nothing
			// materialized yet", which is worse than stale.
			name:    "an unparsable stamp holds the last number rather than resetting",
			current: projected("not-a-number", 4),
			status:  materialized(true),
			want:    4,
		},
		{
			name:    "no Materialized condition at all is not materialized",
			current: projected("9", 3),
			status:  v1beta1.AcceleratorQuotaStatus{},
			want:    3,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := materializedSourceGeneration(tc.current, tc.status); got != tc.want {
				t.Errorf("materializedSourceGeneration() = %d, want %d", got, tc.want)
			}
		})
	}
}

// The echo has to keep moving. Every field written to status needs a matching
// entry in equalStatus, because the no-op short-circuit skips the patch
// entirely when it thinks nothing changed -- so a field it does not compare is
// written once and then frozen for the life of the object. That has already
// happened once in this package, to Budgets.
func TestReconcile_SourceGenerationAnnotationMoves_StatusEchoFollows(t *testing.T) {
	stamp := func(q *v1beta1.AcceleratorQuota, gen string) *v1beta1.AcceleratorQuota {
		q.Annotations = map[string]string{
			v1beta1.AcceleratorQuotaSourceGenerationAnnotation: gen,
		}
		q.Labels = map[string]string{v1beta1.AcceleratorQuotaOriginLabel: "hub-1"}
		return q
	}

	ctx := context.Background()
	r, c := materializingReconciler(t, &recordingBackend{},
		cohort(rootName, "", budget("100")),
		stamp(leaf("team", rootName, budget("100")), "7"),
	)

	if _, err := r.Reconcile(ctx, ctrl.Request{}); err != nil {
		t.Fatalf("Reconcile() = %v", err)
	}
	var got v1beta1.AcceleratorQuota
	if err := c.Get(ctx, types.NamespacedName{Name: "team"}, &got); err != nil {
		t.Fatalf("Get() = %v", err)
	}
	if got.Status.SourceGeneration != 7 {
		t.Fatalf("first pass: SourceGeneration = %d, want 7", got.Status.SourceGeneration)
	}

	// The hub re-projects a newer revision. Nothing else about the node moves --
	// same spec, same generation, same conditions -- so this second pass is
	// exactly the one a missing comparator entry would skip.
	got.Annotations[v1beta1.AcceleratorQuotaSourceGenerationAnnotation] = "8"
	if err := c.Update(ctx, &got); err != nil {
		t.Fatalf("Update() = %v", err)
	}
	if _, err := r.Reconcile(ctx, ctrl.Request{}); err != nil {
		t.Fatalf("Reconcile() = %v", err)
	}
	if err := c.Get(ctx, types.NamespacedName{Name: "team"}, &got); err != nil {
		t.Fatalf("Get() = %v", err)
	}
	if got.Status.SourceGeneration != 8 {
		t.Errorf("second pass: SourceGeneration = %d, want 8 -- the echo froze",
			got.Status.SourceGeneration)
	}
}

// TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass holds the step runner
// to the order of a pass: every step runs while each lets the pass go on,
// and the first step that ends the pass, or fails, is the last one run. A
// step that ends the pass leaves the result the pass returns on the record.
func TestRunPassSteps_StopsAtTheFirstStepThatEndsThePass(t *testing.T) {
	var ran []string
	step := func(name string, next bool, err error) passStep {
		return func(context.Context) (bool, error) {
			ran = append(ran, name)
			return next, err
		}
	}
	run := func(steps ...passStep) (done bool, order string, err error) {
		ran = nil
		done, err = runPassSteps(context.Background(), steps)
		return done, strings.Join(ran, ","), err
	}

	done, order, err := run(step("first", true, nil), step("second", true, nil))
	if err != nil || !done || order != "first,second" {
		t.Fatalf("every step went on: done=%v err=%v ran=%q, want done=true err=nil ran=first,second", done, err, order)
	}
	done, order, err = run(step("first", true, nil), step("ends", false, nil), step("never", true, nil))
	if err != nil || done || order != "first,ends" {
		t.Fatalf("a step ended the pass: done=%v err=%v ran=%q, want done=false err=nil ran=first,ends", done, err, order)
	}
	writeFailed := errors.New("write the status")
	done, order, err = run(step("fails", true, writeFailed), step("never", true, nil))
	if !errors.Is(err, writeFailed) || done || order != "fails" {
		t.Fatalf("a step failed: done=%v err=%v ran=%q, want done=false the step's error ran=fails", done, err, order)
	}

	pass := &quotaPass{}
	requeue := ctrl.Result{Requeue: true}
	done, order, err = run(step("first", true, nil), func(context.Context) (bool, error) {
		ran = append(ran, "ends")
		return pass.end(requeue, nil)
	}, step("never", true, nil))
	if err != nil || done || order != "first,ends" || pass.result != requeue {
		t.Fatalf("a step ended the pass with a result: done=%v err=%v ran=%q result=%+v, want done=false err=nil ran=first,ends result=%+v", done, err, order, pass.result, requeue)
	}
}

// Quota reconciliation measures API writes and allocations across the quota tree.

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

// Quota writes target the expected objects.

// The counters record object names on one untimed pass. Recording names during the
// benchmark would include the test's record keeping in the allocation budget.
func checkQuotaPassTargets(tb testing.TB, shape quotaPassShape, pass *fleetfixture.Pass,
	backend *kueuebackend.Backend, writer client.WithWatch,
) {
	tb.Helper()
	cohorts := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.CohortApplyConfiguration{})
	clusterQueues := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.ClusterQueueApplyConfiguration{})
	localQueues := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.LocalQueueApplyConfiguration{})
	backend.Writer = fakeclient.Wrap(tb, writer, cohorts, clusterQueues, localQueues)
	pass.Run(tb)
	backend.Writer = writer

	groupCalls := quotaApplyCounts(cohorts)
	queueCalls := quotaApplyCounts(clusterQueues)
	localCalls := quotaApplyCounts(localQueues)
	for _, object := range quotaPassQuotas(shape) {
		quota := object.(*v1beta1.AcceleratorQuota)
		key := client.ObjectKey{Name: quota.Name}
		if quota.Spec.Role == v1beta1.AcceleratorQuotaRoleCohort {
			checkQuotaApply(tb, "Cohort", key, groupCalls)
			continue
		}
		checkQuotaApply(tb, "ClusterQueue", key, queueCalls)
		for _, namespace := range quotaPassNamespaces {
			key.Namespace = namespace
			checkQuotaApply(tb, "LocalQueue", key, localCalls)
		}
	}
	if len(groupCalls)+len(queueCalls)+len(localCalls) > 0 {
		tb.Fatalf("unexpected Kueue apply targets in the settled fleet: %v %v %v", groupCalls, queueCalls, localCalls)
	}
}

func quotaApplyCounts(calls *fakeclient.Calls) map[client.ObjectKey]int {
	counts := make(map[client.ObjectKey]int)
	for _, key := range calls.Keys() {
		counts[key]++
	}
	return counts
}

func checkQuotaApply(tb testing.TB, kind string, key client.ObjectKey, counts map[client.ObjectKey]int) {
	tb.Helper()
	if counts[key] != 1 {
		tb.Fatalf("%s %s received %d applies, want 1", kind, key, counts[key])
	}
	delete(counts, key)
}

// Quota reconciliation handles failed reads and writes.

// The reconcile loop's error paths, which the happy-path tables cannot reach.
// A pass either aborts or absorbs the failure, and getting that backwards is
// silent either way: a wrongly-absorbed error leaves every node's verdict stale
// with nothing logged, while a wrongly-surfaced one turns an ordinary mid-pass
// rewrite into endless backoff.
func TestReconcile_ListOrStatusWriteFails_AbortsOrAbsorbsByCause(t *testing.T) {
	quotas := []client.Object{
		cohort(rootName, "", budget("128")),
		cohort("org", rootName, budget("100")),
		leaf("team-a", "org", budget("60")),
	}
	patchFails := func(err error) interceptor.Funcs {
		return interceptor.Funcs{
			SubResourcePatch: func(context.Context, client.Client, string, client.Object,
				client.Patch, ...client.SubResourcePatchOption) error {
				return err
			},
		}
	}

	tests := []struct {
		name    string
		funcs   interceptor.Funcs
		options *tree.Options // nil keeps the working configuration
		wantErr string        // empty means the pass must succeed
	}{
		{
			// Without the list there is no tree, and writing a verdict derived
			// from a partial one would freeze live tenants.
			name: "a failed LIST aborts the pass",
			funcs: interceptor.Funcs{
				List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
					return apierrors.NewServiceUnavailable("apiserver down")
				},
			},
			wantErr: "listing AcceleratorQuotas",
		},
		{
			// An operator misconfiguration rather than a property of the nodes,
			// so it must requeue and say so instead of concluding there is
			// nothing to reconcile.
			name:    "an unconfigured root aborts the pass",
			options: &tree.Options{},
			wantErr: "assembling the quota tree",
		},
		{
			// Rewritten between the list and the patch. The next pass sees the
			// newer state, so failing here would only add backoff.
			name:  "a conflicted status write is absorbed",
			funcs: patchFails(apierrors.NewConflict(quotaGR, "org", errors.New("stale"))),
		},
		{
			name:  "a status write for a deleted node is absorbed",
			funcs: patchFails(apierrors.NewNotFound(quotaGR, "org")),
		},
		{
			name:    "any other status-write failure fails the pass",
			funcs:   patchFails(apierrors.NewInternalError(errors.New("etcd unavailable"))),
			wantErr: "writing status for node",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			s := fakeclient.Scheme(t)
			c := fakeclient.New(t, fakeclient.WithScheme(s), fakeclient.WithObjects(quotas...), fakeclient.WithStatusSubresource(&v1beta1.AcceleratorQuota{}), fakeclient.WithInterceptors(tc.funcs))
			r := &Reconciler{
				Client: c, Scheme: s, Log: logf.Log.WithName("test"), APIReader: c,
				Options: tree.Options{RootName: rootName, MaxDepth: 5},
			}
			if tc.options != nil {
				r.Options = *tc.options
			}

			_, err := r.Reconcile(context.Background(), ctrl.Request{})
			switch {
			case tc.wantErr == "" && err != nil:
				t.Fatalf("Reconcile() = %v, want the failure absorbed", err)
			case tc.wantErr != "" && err == nil:
				t.Fatalf("Reconcile() = nil, want an error naming %q", tc.wantErr)
			case tc.wantErr != "" && !strings.Contains(err.Error(), tc.wantErr):
				t.Errorf("Reconcile() = %q, want it to name %q", err, tc.wantErr)
			}
		})
	}
}

// One node's failed write must not skip the rest. An early return would leave
// whichever nodes sort after the failure carrying a stale verdict until
// something else touched them, and that order is not something an operator can
// see or influence.
func TestReconcile_OneStatusWriteFails_StillWritesTheOtherNodes(t *testing.T) {
	s := fakeclient.Scheme(t)
	var attempted []string
	c := fakeclient.New(t,
		fakeclient.WithScheme(s),
		fakeclient.WithObjects(cohort(rootName, "", budget("128")),
			cohort("org", rootName, budget("100")),
			leaf("team-a", "org", budget("60"))),
		fakeclient.WithStatusSubresource(&v1beta1.AcceleratorQuota{}),
		fakeclient.WithInterceptors(interceptor.Funcs{
			SubResourcePatch: func(ctx context.Context, cl client.Client, sub string,
				obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
				attempted = append(attempted, obj.GetName())
				// Fail the node that sorts first, so an early return shows up
				// as the other two never being tried.
				if obj.GetName() == "org" {
					return apierrors.NewInternalError(errors.New("etcd unavailable"))
				}
				return cl.Status().Patch(ctx, obj, patch, opts...)
			},
		}),
	)
	r := &Reconciler{
		Client: c, Scheme: s, Log: logf.Log.WithName("test"), APIReader: c,
		Options: tree.Options{RootName: rootName, MaxDepth: 5},
	}

	if _, err := r.Reconcile(context.Background(), ctrl.Request{}); err == nil {
		t.Fatal("Reconcile() = nil, want the collected failure to surface")
	}

	sort.Strings(attempted)
	if diff := cmp.Diff([]string{"org", rootName, "team-a"}, attempted); diff != "" {
		t.Errorf("nodes attempted (-want +got):\n%s", diff)
	}
	// And the two that did not fail were actually written, not just attempted.
	if got := observe(t, c)["team-a"]; got.Parent != "org" {
		t.Errorf("team-a status was not written: %+v", got)
	}
}
