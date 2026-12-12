package gangplacement

import (
	"encoding/csv"
	"maps"
	"os"
	"slices"
	"testing"
)

func compareBatch(t *testing.T, r roll) {
	t.Helper()
	got, want := map[arrangement]bool{}, map[arrangement]bool{}
	compact := r.searchBatch(func(a arrangement) { got[a] = true })
	literal := r.search(func(s state, _ []event) {
		var a arrangement
		for i := range r.batches[0] {
			if s.members[i] < waiting {
				a[i] = waiting - s.members[i]
			}
		}
		want[a] = true
	})
	if !maps.Equal(got, want) || compact.total != literal.total || compact.stranded != literal.stranded || len(compact.shortest) != len(literal.shortest) {
		t.Fatalf("%s, %v spare, batch %v: grouped departures gave %+v and %v, individual events gave %+v and %v",
			r.policy.name, r.spare, r.batches[0], compact, got, literal, want)
	}
	if compact.stranded > 0 {
		r.words(t, compact.shortest)
	}
}

func TestBatchSearchAgreesWithIndividualPodEvents(t *testing.T) {
	for _, p := range []pool{{2, 4, 1, 2, 0}, {2, 4, 1, 2, 1}, {3, 3, 1, 2, 2}, {3, 4, 2, 2, 2}, {3, 6, 2, 4, 2}} {
		for n := 0; n <= 2; n++ {
			for w := 0; w <= 1; w++ {
				p.layouts(batchSize{n, w}, func(r roll) {
					for _, r.policy = range policies {
						compareBatch(t, r)
					}
				})
			}
		}
	}
	// Two wide gangs in different domains let several large plans compete.
	r := roll{domains: 3, batches: [][]gang{{{"N1", 2, 0}, {"N2", 2, 1}, {"W1", 4, 1}, {"W2", 4, 2}}}}
	for _, r.policy = range policies {
		compareBatch(t, r)
	}
	r.batches = [][]gang{{{"N1", 2, 1}, {"N2", 2, 1}, {"M1", 3, 1}, {"W1", 4, 0}}}
	for _, r.policy = range policies {
		compareBatch(t, r)
	}
}

func TestEqualWidthsFinishOnEveryPoolWithoutOutsideEvents(t *testing.T) {
	f, err := os.Open(tableFile)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	reader := csv.NewReader(f)
	reader.Comma = '\t'
	rows, err := reader.ReadAll()
	if err != nil {
		t.Fatal(err)
	}
	columns := map[string]int{}
	for i, key := range rows[0] {
		columns[key] = i
	}
	for _, key := range []string{"suite", "narrow", "wide", "policy", "layouts", waitingColumn} {
		if _, ok := columns[key]; !ok {
			t.Fatalf("table lacks %q", key)
		}
	}
	checkPublishedPlacement(t, rows[1:], columns)
	reachable, equal, feasible := map[string]int{}, map[string]int{}, map[string]int{}
	for _, row := range rows[1:] {
		if row[columns["suite"]] != "batch" || row[columns["layouts"]] == "0" {
			continue
		}
		p := row[columns["policy"]]
		feasible[p]++
		strands := row[columns[waitingColumn]] == "yes"
		if strands {
			reachable[p]++
		}
		if row[columns["narrow"]] == row[columns["wide"]] {
			equal[p]++
			if strands {
				t.Fatalf("gangs of the same width stopped: %v", row)
			}
		}
	}
	for _, p := range policies {
		if feasible[p.name] != 1686 || equal[p.name] != 580 {
			t.Errorf("%s covers %d feasible batches and %d equal-width batches", p.name, feasible[p.name], equal[p.name])
		}
	}
	if !maps.Equal(reachable, map[string]int{"best-fit": 371, "prefer": 197}) {
		t.Fatalf("cells with a stranded replacement by policy: %v", reachable)
	}
}

func TestWhatProtectsTheRollWhenRoomOrMemoryChanges(t *testing.T) {
	cases := []struct {
		name                string
		events              disruptions
		spare               room
		rollWaits, anyWaits []string
	}{
		{"a restart loses the scheduler's memory", restart, room{}, []string{"best-fit", "prefer", "prefer+hold", "prefer+nodes"}, []string{"best-fit", "prefer", "prefer+hold", "prefer+nodes"}},
		{"a newcomer fits beside held nodes", newcomer, room{0, 2}, []string{"best-fit", "prefer", "old-only", "prefer+nodes"}, []string{"best-fit", "prefer", "old-only", "prefer+nodes"}},
		{"the roll takes its nodes back on a full pool", newcomer, room{}, []string{"best-fit", "prefer", "old-only", "prefer+nodes"}, nil},
		{"a node of the old gang is lost", loss, room{}, nil, nil},
		{"a restart lets a newcomer take the old nodes", restart | newcomer, room{}, nil, nil},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r := roll{domains: 2, spare: c.spare, events: c.events, newWidth: 2, batches: [][]gang{{{"N1", 2, 1}, {"W1", 4, 0}}}}
			for _, p := range policies {
				r.policy = p
				got := r.search(nil)
				rollWaits := c.rollWaits == nil || slices.Contains(c.rollWaits, p.name)
				anyWaits := c.anyWaits == nil || slices.Contains(c.anyWaits, p.name)
				if got.total == 0 || (got.rollStranded > 0) != rollWaits || (got.stranded > 0) != anyWaits {
					t.Errorf("%s: got %d endings, %d stranding a replacement, %d stranding any gang", p.name, got.total, got.rollStranded, got.stranded)
				}
			}
		})
	}
}

func TestRatioBatchesUseTheDrainsEachSideCanAfford(t *testing.T) {
	cases := []struct {
		total, step batchSize
		tolerance   int
		want        []batchSize
	}{
		{batchSize{17, 5}, batchSize{4, 1}, 3, []batchSize{{3, 1}, {4, 1}, {3, 1}, {4, 1}, {3, 1}}},
		{batchSize{12, 8}, batchSize{2, 1}, 10, []batchSize{{2, 1}, {2, 1}, {1, 1}, {2, 1}, {1, 1}, {2, 1}, {1, 1}, {1, 1}}},
		{batchSize{12, 4}, batchSize{1, 1}, 5, []batchSize{{1, 0}, {1, 1}, {1, 0}, {1, 0}, {1, 1}, {1, 0}, {1, 0}, {1, 1}, {1, 0}, {1, 0}, {1, 1}, {1, 0}}},
		{batchSize{12, 8}, batchSize{0, 1}, 5, nil},
	}
	for _, c := range cases {
		if got := ratioBatches(c.total, c.step, c.tolerance); !slices.Equal(got, c.want) {
			t.Errorf("counts %v, steps %v and tolerance %d: got %v, want %v", c.total, c.step, c.tolerance, got, c.want)
		}
	}
}

func TestTheFiveBatchesAccountForEveryNodeAndGang(t *testing.T) {
	r := exampleRoll()
	counts := map[int8]int{}
	names := map[string]bool{}
	var occupied room
	for _, batch := range r.batches {
		for _, g := range batch {
			counts[g.width]++
			if names[g.name] {
				t.Fatalf("%s occurs in two batches", g.name)
			}
			names[g.name] = true
			occupied[g.old] += g.width
		}
	}
	if counts[2] != 17 || counts[4] != 5 || occupied != (room{18, 18, 18}) {
		t.Fatalf("found %v gangs and %v occupied nodes", counts, occupied)
	}
}
