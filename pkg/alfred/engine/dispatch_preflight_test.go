package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// TestPolicyReplayReadsKueueLosslessly: the snapshots the dispatcher replays
// policies on before a submission carry Kueue's queues, read through the
// lossless reader even when the rest comes from the cache, which must never
// list Kueue's types.
func TestPolicyReplayReadsKueueLosslessly(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{clientgoscheme.AddToScheme, v1beta1.AddToScheme, kueue.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine-0", Labels: map[string]string{constants.KueueQueueLabelKey: "lq"}},
		Spec: corev1.PodSpec{NodeName: "tpu-1", Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{
			Limits: corev1.ResourceList{constants.GoogleTPUResourceType: resource.MustParse("4")},
		}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
	active := []metav1.Condition{{Type: "Active", Status: metav1.ConditionTrue, Reason: "Ready"}}
	lq := &kueue.LocalQueue{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "lq"},
		Spec: kueue.LocalQueueSpec{ClusterQueue: "cq"}, Status: kueue.LocalQueueStatus{Conditions: active}}
	cq := &kueue.ClusterQueue{ObjectMeta: metav1.ObjectMeta{Name: "cq"},
		Spec: kueue.ClusterQueueSpec{ResourceGroups: []kueue.ResourceGroup{{
			CoveredResources: []corev1.ResourceName{constants.GoogleTPUResourceType},
			Flavors: []kueue.FlavorQuotas{{Name: "tpu7x", Resources: []kueue.ResourceQuota{
				{Name: constants.GoogleTPUResourceType, NominalQuota: resource.MustParse("16")},
			}}},
		}}},
		Status: kueue.ClusterQueueStatus{Conditions: active, FlavorsReservation: []kueue.FlavorUsage{{Name: "tpu7x",
			Resources: []kueue.ResourceUsage{{Name: constants.GoogleTPUResourceType, Total: resource.MustParse("4")}}}}}}
	lossless := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "tpu-1"}}, pod, lq, cq,
			&kueue.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: "tpu7x"}}).Build()
	cachedKueueLists := 0
	cache := interceptor.NewClient(lossless, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			switch list.(type) {
			case *kueue.LocalQueueList, *kueue.ClusterQueueList, *kueue.CohortList, *kueue.ResourceFlavorList:
				cachedKueueLists++
				return errors.New("Kueue listed through the cache")
			}
			return c.List(ctx, list, opts...)
		},
	})
	d := &Dispatcher{Reader: lossless, CacheReader: cache, Now: func() time.Time { return testNow }}
	for name, observe := range map[string]func(context.Context, *config.Config) (*snapshot.ClusterSnapshot, error){
		"TPU slice move": d.unsimulatedObservation,
		"simulated move": d.freshObservation,
	} {
		t.Run(name, func(t *testing.T) {
			snap, err := observe(context.Background(), config.Default())
			if err != nil {
				t.Fatal(err)
			}
			queue, _, resolved := snap.Kueue.ClusterQueue("prod", "lq")
			if chips := snap.Kueue.TPUHeadroom(queue, []snapshot.PodInfo{{TPUs: 4}}, &snapshot.KueueTemplate{}, ""); snap.Kueue.Error != "" || chips != 12 || !resolved {
				t.Fatalf("Kueue = %+v; headroom %d, %v; want 12 chips resolved", snap.Kueue, chips, resolved)
			}
		})
	}
	if cachedKueueLists != 0 {
		t.Fatalf("listed Kueue's queues through the cache %d times", cachedKueueLists)
	}
}

// holdoffProbe emits its candidate, executable unless the snapshot holds its
// workload off.
type holdoffProbe struct{ c policy.Candidate }

func (p holdoffProbe) Name() string { return "probe" }
func (p holdoffProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	c := p.c
	if s.MoveHeldOff(c.Workload, "", s.Timestamp) {
		c.Executable, c.AdvisoryReason = false, policy.AdvisoryRecentMoveFailed
	}
	return []policy.Candidate{c}
}

// TestPreflightReplaySeesTheHoldoffs: the policy replay before a submission
// judges the fresh snapshot with the holdoffs the pass read from the journal,
// as the pass's own Evaluate does. The probe's candidate is a maintenance
// move, which the arbiter never holds off, so only the replay can withhold it.
func TestPreflightReplaySeesTheHoldoffs(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	d.Policies = []policy.Policy{holdoffProbe{c: c}}
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/a", "elsewhere", policy.ReasonTPUFragmentation, false, testNow.Add(-50*time.Minute)))
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); cl.patches != 0 || got.DispatchReason != "PolicyNoLongerEligible" {
		t.Fatalf("replay ignored the holdoff: %+v patches=%d", got, cl.patches)
	}
}

// siblingProbe emits its candidate, executable only while the snapshot holds
// its sibling off, as a drain's move stays executable only while the drain
// sees the partition its held-off sibling blocks.
type siblingProbe struct {
	c       policy.Candidate
	sibling types.NamespacedName
}

func (p siblingProbe) Name() string { return "probe" }
func (p siblingProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	c := p.c
	if !s.MoveHeldOff(p.sibling, "", s.Timestamp) {
		c.Executable, c.AdvisoryReason = false, policy.AdvisoryTPUDrainFenceSettling
	}
	return []policy.Candidate{c}
}

// TestPreflightReplaysBothSeeTheHoldoffs: the re-read after simulation is
// replayed with the same holdoffs as the first read. A move whose drain is
// settled only because a held-off sibling's partition is blocked, as while
// that partition's release is partly done, is submitted.
func TestPreflightReplaysBothSeeTheHoldoffs(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	sibling := types.NamespacedName{Namespace: "prod", Name: "b"}
	d.Policies = []policy.Policy{siblingProbe{c: c, sibling: sibling}}
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/b", "elsewhere", policy.ReasonTPUFragmentation, false, testNow.Add(-50*time.Minute)))
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); cl.patches == 0 || got.DispatchReason == "PolicyNoLongerEligible" {
		t.Fatalf("a replay judged the move without the holdoffs: %+v patches=%d", got, cl.patches)
	}
}

// wireGatedProbe emits its candidate, executable only on a snapshot whose
// migration API is version 2, as a policy that needs version 2 requests does.
type wireGatedProbe struct{ c policy.Candidate }

func (p wireGatedProbe) Name() string { return "probe" }
func (p wireGatedProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	c := p.c
	c.Executable = s.OMENativeExecutor.WireVersion == "v2"
	return []policy.Candidate{c}
}

// TestFreshEvaluationSeesTheConfiguredMigrationAPIVersion: the observation the
// dispatcher replays policies on carries the configured migration API version,
// so a move executable only with version 2 is found again with v2, not v1.
func TestFreshEvaluationSeesTheConfiguredMigrationAPIVersion(t *testing.T) {
	for _, version := range []string{"v1", "v2"} {
		t.Run(version, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			d.Options.APIVersion = version
			d.Policies = []policy.Policy{wireGatedProbe{c: c}}
			fresh, err := d.freshObservation(context.Background(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			if _, found := d.freshCandidate(fresh, c, cfg); found != (version == "v2") {
				t.Fatalf("fresh evaluation found the move = %t with migration API %s", found, version)
			}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if version == "v2" && (got.DispatchStatus != "submitted" || cl.patches != 1) {
				t.Fatalf("migration API v2: %+v patches=%d, want submitted", got, cl.patches)
			}
			if version == "v1" && (got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0) {
				t.Fatalf("migration API v1: %+v patches=%d, want withheld PolicyNoLongerEligible", got, cl.patches)
			}
		})
	}
}

// beneficiaryLimitProbe emits its candidate, executable only while its beneficiary
// got fewer moves than limit in the snapshot's counts, as the domain policy
// gives a gang a bounded number of domains.
type beneficiaryLimitProbe struct {
	c     policy.Candidate
	limit int
}

func (p beneficiaryLimitProbe) Name() string { return "probe" }
func (p beneficiaryLimitProbe) Evaluate(s *snapshot.ClusterSnapshot, _ *config.Config) []policy.Candidate {
	c := p.c
	c.Executable = s.BeneficiaryMoves[c.Beneficiary] < p.limit
	return []policy.Candidate{c}
}

// TestFreshEvaluationSeesTheMovesPerBeneficiary: the policy replay before a
// submission sees the moves per beneficiary the journal holds, as the pass's
// own evaluation does.
func TestFreshEvaluationSeesTheMovesPerBeneficiary(t *testing.T) {
	earlier := journalMove(t, "prod/other", "n1", policy.ReasonDomainFragmentation, true, testNow.Add(-2*time.Hour))
	for _, limit := range []int{1, 2} {
		t.Run(fmt.Sprintf("limit=%d", limit), func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			c.Beneficiary = "waiting/gang/engine/0"
			d.Policies = []policy.Policy{beneficiaryLimitProbe{c: c, limit: limit}}
			saveEntryFor(t, cl.Client, earlier, c.Beneficiary)
			if _, err := d.LoadLedger(context.Background(), a.Ledger); err != nil {
				t.Fatal(err)
			}
			if got := a.Ledger.BeneficiaryMoves(testNow)[c.Beneficiary]; got != 1 {
				t.Fatalf("the ledger counts %d moves for the beneficiary, want 1", got)
			}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if limit == 2 && (got.DispatchStatus != "submitted" || cl.patches != 1) {
				t.Fatalf("one earlier move, a limit of 2: %+v patches=%d, want submitted", got, cl.patches)
			}
			if limit == 1 && (got.DispatchReason != "PolicyNoLongerEligible" || cl.patches != 0) {
				t.Fatalf("one earlier move, a limit of 1: %+v patches=%d, want withheld PolicyNoLongerEligible", got, cl.patches)
			}
		})
	}
}
