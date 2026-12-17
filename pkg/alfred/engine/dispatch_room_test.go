package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// domainHistory is n finished domain moves of distinct workloads, the newest
// at newest, one every three minutes before it.
func domainHistory(t *testing.T, n int, succeeded bool, newest time.Time) []dispatchEntry {
	t.Helper()
	var entries []dispatchEntry
	for i := range n {
		entries = append(entries, journalMove(t, fmt.Sprintf("prod/x%d", i), fmt.Sprintf("n%d", i), policy.ReasonDomainFragmentation, succeeded, newest.Add(-time.Duration(i)*3*time.Minute)))
	}
	return entries
}

func assertJournalSurvivors(t *testing.T, entries, history []dispatchEntry, evicted, added string) {
	t.Helper()
	kept := map[string]bool{}
	for _, e := range entries {
		kept[e.UUID] = true
	}
	wantLen := len(history)
	if evicted != "" {
		wantLen--
	}
	if added != "" {
		wantLen++
	}
	if len(entries) != wantLen || len(kept) != wantLen {
		t.Fatalf("journal size = %d (unique %d), want %d", len(entries), len(kept), wantLen)
	}
	if added != "" && !kept[added] {
		t.Errorf("added entry %s missing from journal", added)
	}
	for _, e := range history {
		if want := e.UUID != evicted; kept[e.UUID] != want {
			t.Errorf("kept %s = %t, want %t", e.UUID, kept[e.UUID], want)
		}
	}
}

// TestFinishedDomainMovesNeverWithholdAnEvacuation: a workload's day-long
// cooldown override keeps every finished move in the journal, and domain
// moves at their hourly cap filled all of it. A health evacuation is still
// journaled and submitted; without the override the same journal is pruned.
func TestFinishedDomainMovesNeverWithholdAnEvacuation(t *testing.T) {
	for _, override := range []string{"", "1440"} {
		t.Run("cooldown-minutes="+override, func(t *testing.T) {
			d, cl, snap, c, cfg, a := healthFixture(t)
			d.Options.APIVersion = "v2"
			other := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "slow", UID: "slow-uid"}}
			if override != "" {
				other.Annotations = map[string]string{constants.AlfredCooldownMinutesAnnotationKey: override}
			}
			if err := cl.Client.Create(context.Background(), other); err != nil {
				t.Fatal(err)
			}
			history := domainHistory(t, dispatchMaxEntries, true, testNow.Add(-61*time.Minute))
			saveJournalEntries(t, cl.Client, history...)
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" {
				t.Fatalf("health evacuation with a journal full of finished domain moves: %+v, want submitted", got)
			}
			entries := loadedJournal(t, cl.Client).Entries
			if override == "" {
				if len(entries) != 1 || entries[0].UUID != got.RequestUUID {
					t.Fatalf("entries = %+v, want only %s after pruning", entries, got.RequestUUID)
				}
				return
			}
			assertJournalSurvivors(t, entries, history, history[len(history)-1].UUID, got.RequestUUID)
		})
	}
}

// TestTheDomainLaneKeepsToItsShareOfTheJournal: half the journal holds
// domain moves that failed in the last hours, each holding its workload off.
// A domain move is withheld rather than evict them, and an evacuation is
// submitted beside them. Finished domain moves that hold nothing off make
// room for the domain move.
func TestTheDomainLaneKeepsToItsShareOfTheJournal(t *testing.T) {
	for _, succeeded := range []bool{false, true} {
		t.Run(fmt.Sprintf("succeeded=%t", succeeded), func(t *testing.T) {
			f := newDomainCase(t, "b")
			// A long node cooldown keeps the history past the failure backoff.
			f.cfg.PerNodeCooldownMinutes = 480
			history := domainHistory(t, dispatchDomainEntriesMax, succeeded, testNow.Add(-6*time.Minute))
			saveJournalEntries(t, f.cl.Client, history...)
			got := decisionFor(t, f.runPlanAt(t, 0, f.moves[0]), "prod/a")
			if !succeeded {
				if got.DispatchReason != "DomainJournalFull" || f.cl.patches != 0 {
					t.Fatalf("domain move beside a full share of holding failures: %+v patches=%d, want withheld DomainJournalFull", got, f.cl.patches)
				}
				assertJournalSurvivors(t, loadedJournal(t, f.cl.Client).Entries, history, "", "")
				f.d.Simulator = feasibleSimulator(nil)
				evacuation := evacuationOf(f.moves[1], policy.ReasonNodeMaintenance)
				evac := decisionFor(t, f.runPlanAt(t, 0, evacuation), "prod/b")
				if evac.DispatchStatus != dispatchSubmitted || evac.RequestUUID == "" {
					t.Fatalf("evacuation beside the domain lane's full share: %+v, want submitted", evac)
				}
				assertJournalSurvivors(t, loadedJournal(t, f.cl.Client).Entries, history, "", evac.RequestUUID)
				return
			}
			if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" {
				t.Fatalf("domain move beside finished domain moves: %+v, want submitted", got)
			}
			assertJournalSurvivors(t, loadedJournal(t, f.cl.Client).Entries, history, history[dispatchDomainEntriesMax-1].UUID, got.RequestUUID)
		})
	}
}

// TestAnEvacuationEvictsDomainFailuresWhenTheJournalIsFull: the domain lane's
// share holds failures that hold their workloads off, and the rest holds the
// evacuations' own history, which their cooldowns still need. An evacuation
// takes the oldest domain failure's place.
func TestAnEvacuationEvictsDomainFailuresWhenTheJournalIsFull(t *testing.T) {
	d, cl, snap, c, cfg, a := healthFixture(t)
	d.Options.APIVersion = "v2"
	cfg.PerNodeCooldownMinutes = 480
	history := domainHistory(t, dispatchDomainEntriesMax, false, testNow.Add(-6*time.Minute))
	for i := range dispatchMaxEntries - dispatchDomainEntriesMax {
		history = append(history, journalMove(t, fmt.Sprintf("prod/e%d", i), fmt.Sprintf("e%d", i), policy.ReasonNodeMaintenance, true, testNow.Add(-61*time.Minute-time.Duration(i)*3*time.Minute)))
	}
	saveJournalEntries(t, cl.Client, history...)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	got := decisionFor(t, decisions, "prod/a")
	if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" {
		t.Fatalf("health evacuation with a full journal: %+v, want submitted", got)
	}
	assertJournalSurvivors(t, loadedJournal(t, cl.Client).Entries, history, history[dispatchDomainEntriesMax-1].UUID, got.RequestUUID)
}
