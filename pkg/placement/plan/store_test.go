package plan

import (
	"context"
	"errors"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestPersistPlanAcrossRestartAndRetarget(t *testing.T) {
	source := sourceFixture()
	store := storeFixture(t, source)
	proposal := proposalFixture()
	first := mustPersist(t, store, source, proposal)
	want := &v1beta1.PlacementPlanStatus{ID: first.Status.Placement.Plan.ID, Revision: 1, SourceUID: source.UID, ObservedGeneration: 1, InputDigest: "intent-a", RequestedReplicas: 6, AssignedReplicas: 6}
	if diff := cmp.Diff(want, first.Status.Placement.Plan); diff != "" {
		t.Fatalf("plan (-want +got):\n%s", diff)
	}
	if first.Status.Placement.Plan.ID == "" {
		t.Fatal("missing plan ID")
	}
	seen := map[string]bool{first.Status.Placement.Plan.ID: true}
	for _, tt := range []struct {
		name         string
		mutate       func(*Proposal)
		wantRevision int64
	}{
		{name: "restart with identical input", wantRevision: 1},
		{name: "step changes current floor", wantRevision: 2, mutate: func(p *Proposal) {
			a := p.Assignments["member-b"]
			a.CurrentReplicas = 2
			p.Assignments["member-b"] = a
		}},
		{name: "retarget preserves original floor", wantRevision: 3, mutate: func(p *Proposal) {
			a := p.Assignments["member-b"]
			a.DesiredReplicas = 4
			p.Assignments["member-b"] = a
		}},
		{name: "drain instruction gets authority", wantRevision: 4, mutate: func(p *Proposal) {
			a := p.Assignments["member-a"]
			a.DrainRequested = true
			p.Assignments["member-a"] = a
		}},
		{name: "return to earlier allocation", wantRevision: 5, mutate: func(p *Proposal) { *p = proposalFixture() }},
		{name: "pause acquires new authority", wantRevision: 6, mutate: func(p *Proposal) { p.PauseSurge = true }},
		{name: "release acquires new authority", wantRevision: 7, mutate: func(p *Proposal) { p.PauseSurge = false }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if tt.mutate != nil {
				tt.mutate(&proposal)
			}
			got := mustPersist(t, Store{Client: store.Client, Reader: store.Reader}, first, proposal)
			if diff := cmp.Diff(tt.wantRevision, got.Status.Placement.Plan.Revision); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(int32(6), got.Status.Placement.Candidates[0].Allocation.OriginalReplicas); diff != "" {
				t.Fatal(diff)
			}
			if tt.wantRevision == 1 {
				if diff := cmp.Diff(first, got); diff != "" {
					t.Fatalf("idempotent retry wrote status:\n%s", diff)
				}
			} else if seen[got.Status.Placement.Plan.ID] {
				t.Fatal("changed allocation reused authority")
			}
			seen[got.Status.Placement.Plan.ID] = true
			first = got
		})
	}
}

func TestPersistFencesConcurrentChanges(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*v1beta1.InferenceService)
		want   error
	}{
		{name: "source recreation", mutate: func(s *v1beta1.InferenceService) { s.UID = "source-b" }, want: ErrStaleSnapshot},
		{name: "intent annotation changes", mutate: func(s *v1beta1.InferenceService) {
			s.Annotations = map[string]string{"example.com/runtime-sync": "next"}
		}, want: ErrStaleSnapshot},
		{name: "source label changes", mutate: func(s *v1beta1.InferenceService) { s.Labels = map[string]string{"app": "updated"} }, want: ErrStaleSnapshot},
		{name: "new source generation", mutate: func(s *v1beta1.InferenceService) { s.Generation++ }, want: ErrStaleSnapshot},
		{name: "new plan revision", mutate: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Revision++ }, want: ErrStaleSnapshot},
		{name: "new plan identity", mutate: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.ID = "different" }, want: ErrStaleSnapshot},
		{name: "deletion in progress", mutate: func(s *v1beta1.InferenceService) {
			s.DeletionTimestamp = ptr.To(metav1.Now())
			s.Finalizers = []string{"example.com/retain"}
		}, want: ErrStaleSnapshot},
		{name: "unrelated status writer", mutate: func(s *v1beta1.InferenceService) { s.Status.Placement.Phase = v1beta1.PlacementPhasePlaced }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			initial := storeFixture(t, source)
			source = mustPersist(t, initial, source, proposalFixture())
			current := source.DeepCopy()
			tt.mutate(current)
			store := storeFixture(t, current)
			got, err := store.Persist(t.Context(), source, proposalFixture())
			if !errors.Is(err, tt.want) {
				t.Fatalf("want %v, got %v", tt.want, err)
			}
			if tt.want != nil && got != nil {
				t.Fatal("stale plan authorized member writes")
			}
			if tt.want == nil {
				if diff := cmp.Diff(current.Status, got.Status); diff != "" {
					t.Fatal(diff)
				}
			}
		})
	}
}

func TestPersistConflictAndReadback(t *testing.T) {
	failure := errors.New("API unavailable")
	for _, tt := range []struct {
		name       string
		change     func(*v1beta1.InferenceService)
		conflict   bool
		writeError bool
		readError  bool
		want       error
		wantWrites int
	}{
		{name: "status contention", conflict: true, wantWrites: 2},
		{name: "intent changes during conflict", conflict: true, change: func(s *v1beta1.InferenceService) { s.Generation++ }, want: ErrStaleSnapshot, wantWrites: 1},
		{name: "whole plan pruned", change: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan = nil }, want: ErrSchemaUnsupported, wantWrites: 1},
		{name: "assignment pruned", change: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation = nil }, want: ErrSchemaUnsupported, wantWrites: 1},
		{name: "partial assignment pruned", change: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.CurrentReplicas = 0 }, want: ErrSchemaUnsupported, wantWrites: 1},
		{name: "new plan before readback", change: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Revision++ }, want: ErrStaleSnapshot, wantWrites: 1},
		{name: "write failure", writeError: true, want: failure, wantWrites: 1},
		{name: "readback failure", readError: true, want: failure, wantWrites: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			writes := fakeclient.CountingVerb(fakeclient.StatusUpdate)
			reads := 0
			faults := []fakeclient.Option{writes, fakeclient.EditedRead(func(member *v1beta1.InferenceService) {
				reads++
				if tt.change != nil && reads == 2 {
					tt.change(member)
				}
			})}
			if tt.readError {
				faults = append(faults, fakeclient.FailingVerb(fakeclient.Get, 2, failure))
			}
			if tt.writeError {
				faults = append(faults, fakeclient.FailingVerb(fakeclient.StatusUpdate, fakeclient.EveryCall, failure))
			}
			if tt.conflict {
				conflict := apierrors.NewConflict(schema.GroupResource{Group: "ome.io", Resource: "inferenceservices"}, source.Name, failure)
				faults = append(faults, fakeclient.FailingVerb(fakeclient.StatusUpdate, 1, conflict))
			}
			store := storeFixture(t, source, faults...)
			got, err := store.Persist(t.Context(), source, proposalFixture())
			if !errors.Is(err, tt.want) {
				t.Fatalf("want %v, got %v", tt.want, err)
			}
			if tt.want != nil && got != nil {
				t.Fatal("failed verification authorized member writes")
			}
			if diff := cmp.Diff(tt.wantWrites, writes.Count()); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestPersistPreservesObservationsByClusterIdentity(t *testing.T) {
	for _, tt := range []struct {
		name      string
		replace   bool
		wantKnown bool
	}{
		{name: "same incarnation", wantKnown: true}, {name: "replacement registration", replace: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			store := storeFixture(t, source)
			source = mustPersist(t, store, source, proposalFixture())
			source.Status.Placement.Candidates[0].ObservationKnown = true
			source.Status.Placement.Candidates[0].AppliedPlanID = source.Status.Placement.Plan.ID
			if err := store.Client.Status().Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
			proposal := proposalFixture()
			proposal.InputDigest = "intent-b"
			if tt.replace {
				a := proposal.Assignments["member-a"]
				a.ClusterUID = "registration-new"
				proposal.Assignments["member-a"] = a
			}
			got := mustPersist(t, store, source, proposal)
			if diff := cmp.Diff(tt.wantKnown, got.Status.Placement.Candidates[0].ObservationKnown); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestPersistRejectsInvalidStoreOrSource(t *testing.T) {
	for _, tt := range []struct {
		name   string
		mutate func(*Store, **v1beta1.InferenceService)
	}{
		{name: "missing client", mutate: func(s *Store, _ **v1beta1.InferenceService) { s.Client = nil }},
		{name: "missing direct reader", mutate: func(s *Store, _ **v1beta1.InferenceService) { s.Reader = nil }},
		{name: "nil source", mutate: func(_ *Store, s **v1beta1.InferenceService) { *s = nil }},
		{name: "unidentified source", mutate: func(_ *Store, s **v1beta1.InferenceService) { (*s).UID = "" }},
		{name: "derived label with typed intent", mutate: func(_ *Store, s **v1beta1.InferenceService) {
			(*s).Labels = map[string]string{constants.PlacementOrigin: "parent-a"}
		}},
		{name: "derived annotation with typed intent", mutate: func(_ *Store, s **v1beta1.InferenceService) {
			(*s).Annotations = map[string]string{constants.PlacementOriginUID: "parent-a"}
		}},
		{name: "local service", mutate: func(_ *Store, s **v1beta1.InferenceService) { (*s).Spec.Placement = nil }},
		{name: "revision exhausted", mutate: func(s *Store, source **v1beta1.InferenceService) {
			*source = mustPersist(t, *s, *source, proposalFixture())
			(*source).Status.Placement.Plan.Revision = math.MaxInt64
			if err := s.Client.Status().Update(t.Context(), *source); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			store := storeFixture(t, source)
			tt.mutate(&store, &source)
			proposal := proposalFixture()
			proposal.InputDigest = "intent-b"
			got, err := store.Persist(t.Context(), source, proposal)
			if err == nil || got != nil {
				t.Fatalf("want rejection, got %v, %v", got, err)
			}
		})
	}
}

func TestPersistRejectsDamagedAcceptedAuthority(t *testing.T) {
	for _, tt := range []struct {
		name   string
		damage func(*v1beta1.PlacementStatus)
	}{
		{name: "missing candidate", damage: func(s *v1beta1.PlacementStatus) { s.Candidates = s.Candidates[:1] }},
		{name: "duplicate candidate", damage: func(s *v1beta1.PlacementStatus) { s.Candidates[1] = s.Candidates[0] }},
		{name: "missing allocation", damage: func(s *v1beta1.PlacementStatus) { s.Candidates[0].Allocation = nil }},
		{name: "changed floor", damage: func(s *v1beta1.PlacementStatus) { s.Candidates[0].Allocation.OriginalReplicas = 0 }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			store := storeFixture(t, source)
			source = mustPersist(t, store, source, proposalFixture())
			tt.damage(source.Status.Placement)
			if err := store.Client.Status().Update(t.Context(), source); err != nil {
				t.Fatal(err)
			}
			got, err := store.Persist(t.Context(), source, proposalFixture())
			if !errors.Is(err, ErrSchemaUnsupported) || got != nil {
				t.Fatalf("want unsupported authority, got %v, %v", got, err)
			}
		})
	}
}

func TestPersistEmptyAllocation(t *testing.T) {
	for _, tt := range []struct {
		name       string
		unassigned int32
	}{
		{name: "zero floor"}, {name: "all replicas unassigned", unassigned: 6},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			store := storeFixture(t, source)
			proposal := Proposal{InputDigest: "empty-match", UnassignedReplicas: tt.unassigned}
			got := mustPersist(t, store, source, proposal)
			if diff := cmp.Diff(int64(tt.unassigned), got.Status.Placement.Plan.RequestedReplicas); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(int64(0), got.Status.Placement.Plan.AssignedReplicas); diff != "" {
				t.Fatal(diff)
			}
			again := mustPersist(t, store, got, proposal)
			if diff := cmp.Diff(got, again); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// withMinWeight copies a proposal and sets MinWeight to Weight on every
// assignment and component match.
func withMinWeight(p Proposal) Proposal {
	out := p
	out.Assignments = map[string]v1beta1.CandidateAllocationStatus{}
	for name, stored := range p.Assignments {
		a := *stored.DeepCopy()
		a.MinWeight = a.Weight
		for i := range a.ComponentMatches {
			a.ComponentMatches[i].MinWeight = a.ComponentMatches[i].Weight
		}
		out.Assignments[name] = a
	}
	return out
}

// TestPersistMinWeightKeepsPlanIdentity persists a plan without MinWeight, as
// a stored plan of an earlier release has, then the same plan with MinWeight:
// the plan keeps its ID and revision and the stored status is not rewritten.
// A fresh plan with MinWeight gets the same ID and stores MinWeight.
func TestPersistMinWeightKeepsPlanIdentity(t *testing.T) {
	proposal := proposalFixture()
	a := proposal.Assignments["member-a"]
	a.ComponentMatches = []v1beta1.ComponentAffinityMatch{{Component: v1beta1.DecoderComponent, Weight: ptr.To(int64(3))}}
	proposal.Assignments["member-a"] = a

	source := sourceFixture()
	store := storeFixture(t, source)
	first := mustPersist(t, store, source, proposal)
	again := mustPersist(t, store, first, withMinWeight(proposal))
	if diff := cmp.Diff(first, again); diff != "" {
		t.Fatalf("adding MinWeight rewrote the stored plan (-first +again):\n%s", diff)
	}

	// A stored plan's identity must not change: a different plan ID gives every
	// stored plan a new revision on upgrade.
	const wantID = "eca69b41b0fd94e78a3a13d55c357d8ccfb2bffb20af3a9d264604114f33d623.1"
	if first.Status.Placement.Plan.ID != wantID {
		t.Fatalf("plan ID %s without MinWeight, want %s", first.Status.Placement.Plan.ID, wantID)
	}
	fresh := sourceFixture()
	got := mustPersist(t, storeFixture(t, fresh), fresh, withMinWeight(proposal))
	if got.Status.Placement.Plan.ID != wantID {
		t.Fatalf("plan ID %s with MinWeight, want %s", got.Status.Placement.Plan.ID, wantID)
	}
	for _, c := range got.Status.Placement.Candidates {
		if c.Allocation.MinWeight == nil || *c.Allocation.MinWeight != *c.Allocation.Weight {
			t.Fatalf("%s: minWeight %v not stored", c.Cluster, c.Allocation.MinWeight)
		}
	}
}

// Capacity assignments require a complete specification of component demand.

func TestSameAllocation(t *testing.T) {
	for _, tt := range []struct {
		name string
		edit func(*v1beta1.InferenceService)
		want bool
	}{
		{name: "identical allocation", want: true},
		{name: "observation changes", edit: func(s *v1beta1.InferenceService) {
			s.ResourceVersion = "changed"
			s.Status.Placement.Candidates[0].ReadyReplicas++
			s.Status.Placement.Candidates[0].AppliedPlanID = "observed"
		}, want: true},
		{name: "candidate ordering", edit: func(s *v1beta1.InferenceService) { slices.Reverse(s.Status.Placement.Candidates) }, want: true},
		{name: "pruned contract", edit: func(s *v1beta1.InferenceService) {
			s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract = nil
		}},
		{name: "changed contract", edit: func(s *v1beta1.InferenceService) {
			s.Status.Placement.Candidates[0].Allocation.Capacity.DemandContract.Components[0].RenderingHash = strings.Repeat("e", 64)
		}},
		{name: "pruned pool", edit: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.Capacity.Pools = nil }},
		{name: "changed floor", edit: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation.CurrentReplicas++ }},
		{name: "changed pause", edit: func(s *v1beta1.InferenceService) {
			s.Status.Placement.Plan.PauseSurge = !s.Status.Placement.Plan.PauseSurge
		}},
		{name: "duplicate candidate", edit: func(s *v1beta1.InferenceService) {
			s.Status.Placement.Candidates[1] = *s.Status.Placement.Candidates[0].DeepCopy()
		}},
		{name: "missing allocation", edit: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[0].Allocation = nil }},
		{name: "missing plan", edit: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan = nil }},
		{name: "missing status", edit: func(s *v1beta1.InferenceService) { s.Status.Placement = nil }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			proposal := proposalFixture()
			a := proposal.Assignments["member-a"]
			a.Weight, a.Capacity = nil, capacityFixture()
			proposal.Assignments["member-a"] = a
			status, err := prepare(source, proposal)
			if err != nil {
				t.Fatal(err)
			}
			source.Status.Placement = status
			live := source.DeepCopy()
			if tt.edit != nil {
				tt.edit(live)
			}
			if diff := cmp.Diff(tt.want, SameAllocation(source, live)); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(tt.want, SameAllocation(live, source)); diff != "" {
				t.Fatalf("reverse: %s", diff)
			}
			if SameAllocation(nil, live) || SameAllocation(source, nil) {
				t.Fatal("nil source authorized")
			}
		})
	}
}

// Each assigned cluster retains the replica counts its components require.

func TestFullHomeAuthoritySurvivesStorage(t *testing.T) {
	for _, tt := range []struct {
		name  string
		prune func(*v1beta1.PlacementStatus)
	}{
		{name: "complete authority"},
		{name: "current home pruned", prune: func(s *v1beta1.PlacementStatus) { s.Candidates[0].Allocation.CurrentHome = nil }},
		{name: "desired home pruned", prune: func(s *v1beta1.PlacementStatus) { s.Candidates[0].Allocation.DesiredHome = nil }},
		{name: "matched intent pruned", prune: func(s *v1beta1.PlacementStatus) { s.Candidates[0].Allocation.Matched = false }},
		{name: "bootstrap intent pruned", prune: func(s *v1beta1.PlacementStatus) { s.Plan.AdoptionDigest = "" }},
		{name: "mode pruned", prune: func(s *v1beta1.PlacementStatus) { s.Plan.Mode = "" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			source.Spec.Placement.Mode = v1beta1.PlacementModeAll
			hooks := interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if tt.prune != nil {
					tt.prune(obj.(*v1beta1.InferenceService).Status.Placement)
				}
				return cl.SubResource(sub).Update(ctx, obj, opts...)
			}}
			store := storeFixture(t, source, fakeclient.WithInterceptors(hooks))
			got, err := store.Persist(t.Context(), source, fullHomeProposal())
			if tt.prune != nil {
				if !errors.Is(err, ErrSchemaUnsupported) {
					t.Fatalf("pruned authority accepted: %v", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(fullHomeProposal().Assignments["member-a"], *got.Status.Placement.Candidates[0].Allocation); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// A single-cluster plan records which cluster can serve during selection and replacement.

func chooseSingleWinner(p *Proposal, name string) {
	p.Winner = name
	for cluster, a := range p.Assignments {
		if cluster == name {
			a.RaceCandidate = false
			a.OriginalReplicas = a.DesiredReplicas
		} else {
			a.CurrentReplicas, a.DesiredReplicas = 0, 0
			a.DesiredHome = nil
			a.DrainRequested = true
		}
		p.Assignments[cluster] = a
	}
}

func TestSinglePlanAuthority(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*Proposal)
		wantErr bool
	}{
		{name: "distributed race"},
		{name: "committed winner", edit: func(p *Proposal) { chooseSingleWinner(p, "member-b") }},
		{name: "missing winner", edit: func(p *Proposal) { p.Winner = "member-c" }, wantErr: true},
		{name: "race loser cannot be winner", edit: func(p *Proposal) { p.Winner = "member-a" }, wantErr: true},
		{name: "only winner retains desired authority", edit: func(p *Proposal) {
			p.Winner = "member-a"
			a := p.Assignments["member-a"]
			a.RaceCandidate = false
			p.Assignments["member-a"] = a
		}, wantErr: true},
		{name: "unnominated positive authority", edit: func(p *Proposal) {
			a := p.Assignments["member-a"]
			a.RaceCandidate = false
			p.Assignments["member-a"] = a
		}, wantErr: true},
		{name: "winner cannot belong to All", edit: func(p *Proposal) { chooseSingleWinner(p, "member-a"); p.Mode = v1beta1.PlacementModeAll }, wantErr: true},
		{name: "full floor requires resolved policy", edit: func(p *Proposal) { a := p.Assignments["member-a"]; a.CurrentHome = nil; p.Assignments["member-a"] = a }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := singleProposalFixture()
			if tt.edit != nil {
				tt.edit(&p)
			}
			source := sourceFixture()
			source.Spec.Placement.Mode = p.Mode
			store := storeFixture(t, source)
			got, err := store.Persist(t.Context(), source, p)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error %v: %s", err, diff)
			}
			if tt.wantErr {
				return
			}
			if diff := cmp.Diff(p.Winner, got.Status.Placement.Cluster); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(p.Winner, got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			before := got.DeepCopy()
			got = mustPersist(t, store, got, p)
			if diff := cmp.Diff(before, got); diff != "" {
				t.Fatalf("restart changed authority: %s", diff)
			}
		})
	}
}

func TestSingleWinnerPersistenceReadback(t *testing.T) {
	for _, tt := range []struct {
		name  string
		prune func(*v1beta1.InferenceService)
	}{
		{name: "winner retained"},
		{name: "winner pruned", prune: func(s *v1beta1.InferenceService) { s.Status.Placement.Plan.Winner = "" }},
		{name: "race permission pruned", prune: func(s *v1beta1.InferenceService) { s.Status.Placement.Candidates[1].Allocation.RaceCandidate = false }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := sourceFixture()
			source.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			store := storeFixture(t, source)
			p := singleProposalFixture()
			race := mustPersist(t, store, source, p)
			chooseSingleWinner(&p, "member-a")
			base := store.Client.(client.WithWatch)
			store.Client = interceptor.NewClient(base, interceptor.Funcs{SubResourceUpdate: func(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				copy := obj.(*v1beta1.InferenceService).DeepCopy()
				if tt.prune != nil {
					tt.prune(copy)
				}
				return cl.SubResource(sub).Update(ctx, copy, opts...)
			}})
			got, err := store.Persist(t.Context(), race, p)
			if tt.prune != nil {
				if !errors.Is(err, ErrSchemaUnsupported) || got != nil {
					t.Fatalf("pruned authority accepted: %v, %v", got, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(race.Status.Placement.Plan.Revision+1, got.Status.Placement.Plan.Revision); diff != "" {
				t.Fatal(diff)
			}
			if race.Status.Placement.Plan.ID == got.Status.Placement.Plan.ID {
				t.Fatal("winner reused race authority")
			}
			if diff := cmp.Diff(int64(3), got.Status.Placement.Plan.AssignedReplicas); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestZeroFloorSingleAuthority(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*Proposal)
		wantErr bool
	}{
		{name: "zero nominations"},
		{name: "retained zero winner", edit: func(p *Proposal) { chooseSingleWinner(p, "member-a") }},
		{name: "zero home needs nomination", wantErr: true, edit: func(p *Proposal) {
			a := p.Assignments["member-a"]
			a.RaceCandidate = false
			p.Assignments["member-a"] = a
		}},
		{name: "zero loser cannot retain desired home", wantErr: true, edit: func(p *Proposal) {
			chooseSingleWinner(p, "member-a")
			a := p.Assignments["member-b"]
			a.DesiredHome = a.CurrentHome.DeepCopy()
			p.Assignments["member-b"] = a
		}},
		{name: "zero winner needs home authority", wantErr: true, edit: func(p *Proposal) {
			chooseSingleWinner(p, "member-a")
			a := p.Assignments["member-a"]
			a.DesiredHome = nil
			p.Assignments["member-a"] = a
		}},
		{name: "zero cannot reserve movement", wantErr: true, edit: func(p *Proposal) {
			chooseSingleWinner(p, "member-a")
			p.PauseSurge = true
			p.SingleMove = &v1beta1.PlacementSingleMoveStatus{}
		}},
		{name: "zero router cannot reserve movement", wantErr: true, edit: func(p *Proposal) {
			*p = singleProposalFixture()
			chooseSingleWinner(p, "member-a")
			a := p.Assignments["member-a"]
			a.CurrentHome.ReplicaFloors = append(a.CurrentHome.ReplicaFloors, v1beta1.PlacementComponentFloor{Component: v1beta1.RouterComponent})
			p.Assignments["member-a"] = a
			p.PauseSurge = true
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := singleProposalFixture()
			for name, a := range p.Assignments {
				a.CurrentReplicas, a.DesiredReplicas = 0, 0
				a.CurrentHome.ReplicaFloors[0].Replicas, a.DesiredHome.ReplicaFloors[0].Replicas = 0, 0
				p.Assignments[name] = a
			}
			if tt.edit != nil {
				tt.edit(&p)
			}
			source := sourceFixture()
			source.Spec.Placement.Mode = v1beta1.PlacementModeSingle
			store := storeFixture(t, source)
			got, err := store.Persist(t.Context(), source, p)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("%s: %v", diff, err)
			}
			if tt.wantErr {
				return
			}
			if diff := cmp.Diff(int64(0), got.Status.Placement.Plan.AssignedReplicas); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(p.Winner, got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(got, mustPersist(t, store, got, p)); diff != "" {
				t.Fatalf("restart changed authority: %s", diff)
			}
		})
	}
}

func TestSingleMoveAuthority(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*Proposal)
		wantErr bool
	}{
		{name: "bounded replacement race"},
		{name: "selected replacement retains serving winner", edit: func(p *Proposal) {
			p.SingleMove.Selected = "member-b"
			a := p.Assignments["member-b"]
			a.RaceCandidate = false
			p.Assignments["member-b"] = a
		}},
		{name: "movement needs pause", edit: func(p *Proposal) { p.PauseSurge = false }, wantErr: true},
		{name: "movement needs winner", edit: func(p *Proposal) { p.Winner = "" }, wantErr: true},
		{name: "movement is Single only", edit: func(p *Proposal) { p.Mode = v1beta1.PlacementModeAll }, wantErr: true},
		{name: "missing selection has no authority", edit: func(p *Proposal) { p.SingleMove.Selected = "member-c" }, wantErr: true},
		{name: "selection cannot retain race deletion permission", edit: func(p *Proposal) { p.SingleMove.Selected = "member-b" }, wantErr: true},
		{name: "unmaterialized selection has no authority", edit: func(p *Proposal) {
			p.SingleMove.Selected = "member-b"
			a := p.Assignments["member-b"]
			a.RaceCandidate = false
			a.CurrentReplicas = 0
			a.CurrentHome = nil
			p.Assignments["member-b"] = a
		}, wantErr: true},
		{name: "absent original retains identity until handoff", edit: func(p *Proposal) {
			a := p.Assignments["member-a"]
			a.CurrentReplicas = 0
			a.CurrentHome = nil
			p.Assignments["member-a"] = a
		}},
		{name: "cancelled move can restore absent original", edit: func(p *Proposal) {
			p.SingleMove.Selected = p.Winner
			a := p.Assignments["member-a"]
			a.DesiredReplicas, a.DesiredHome = a.CurrentReplicas, a.CurrentHome.DeepCopy()
			a.CurrentReplicas, a.CurrentHome = 0, nil
			p.Assignments["member-a"] = a
			b := p.Assignments["member-b"]
			b.DesiredReplicas, b.DesiredHome = 0, nil
			p.Assignments["member-b"] = b
		}},
		{name: "absent winner without original authority cannot restore", wantErr: true, edit: func(p *Proposal) {
			p.SingleMove.Selected = p.Winner
			a := p.Assignments["member-a"]
			a.DesiredReplicas, a.DesiredHome = a.CurrentReplicas, a.CurrentHome.DeepCopy()
			a.OriginalReplicas, a.CurrentReplicas, a.CurrentHome = 0, 0, nil
			p.Assignments["member-a"] = a
			b := p.Assignments["member-b"]
			b.DesiredReplicas, b.DesiredHome = 0, nil
			p.Assignments["member-b"] = b
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			p := singleProposalFixture()
			p.Winner, p.PauseSurge, p.SingleMove = "member-a", true, &v1beta1.PlacementSingleMoveStatus{Cursor: "member-b"}
			a := p.Assignments["member-a"]
			a.RaceCandidate, a.OriginalReplicas, a.DesiredReplicas, a.DesiredHome = false, a.CurrentReplicas, 0, nil
			p.Assignments["member-a"] = a
			if tt.edit != nil {
				tt.edit(&p)
			}
			source := sourceFixture()
			source.Spec.Placement.Mode = p.Mode
			store := storeFixture(t, source)
			got, err := store.Persist(t.Context(), source, p)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error %v: %s", err, diff)
			}
			if tt.wantErr {
				return
			}
			if diff := cmp.Diff(p.SingleMove, got.Status.Placement.Plan.SingleMove); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(p.Winner, got.Status.Placement.Plan.Winner); diff != "" {
				t.Fatal(diff)
			}
			if diff := cmp.Diff(got, mustPersist(t, store, got, p)); diff != "" {
				t.Fatalf("restart changed movement: %s", diff)
			}
		})
	}
}
