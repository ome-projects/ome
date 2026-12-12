package gangplacement

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

const tableFile = "placement.tsv"
const waitingColumn = "can an ending leave a gang waiting with the gate"

var updateTable = flag.Bool("update-placement", false, "rewrite "+tableFile+" from the placement search")

type cell struct {
	pool
	suite, batches string
	events         disruptions
	newWidth       int8
	middle         int8
}

func (c cell) eventNames() string {
	var names []string
	if c.events&restart != 0 {
		names = append(names, "restart")
	}
	if c.events&loss != 0 {
		names = append(names, "lose-node")
	}
	if c.events&newcomer != 0 {
		names = append(names, fmt.Sprintf("new-%d", c.newWidth))
	}
	if len(names) == 0 {
		return "none"
	}
	return strings.Join(names, "+")
}

type examplePath struct {
	r      roll
	events []event
}

func (p *examplePath) consider(r roll, events []event) {
	if len(events) > 0 && (len(p.events) == 0 || len(events) < len(p.events)) {
		p.r, p.events = r, events
	}
}

type totals struct {
	layouts, layoutsStranded     int
	ends, stranded, rollStranded int
	anyGang, rollingGang         examplePath
	orders                       orderCounts
}

func (s *totals) add(r roll, end endStates) {
	s.layouts++
	s.ends += end.total
	s.stranded += end.stranded
	s.rollStranded += end.rollStranded
	if end.stranded > 0 {
		s.layoutsStranded++
	}
	s.anyGang.consider(r, end.shortest)
	s.rollingGang.consider(r, end.shortestRoll)
}

type table struct {
	bytes.Buffer
	rows int
}

func (tab *table) row(t *testing.T, c cell, p policy, s totals) {
	reachable, order, rollOrder := "no", "-", "-"
	if s.layouts == 0 {
		reachable = "infeasible"
	}
	if s.stranded > 0 {
		reachable = "yes"
		order = s.anyGang.r.words(t, s.anyGang.events)
	}
	if s.rollStranded > 0 {
		rollOrder = "same"
		if s.rollingGang.r.spare != s.anyGang.r.spare || !slices.Equal(s.rollingGang.events, s.anyGang.events) {
			rollOrder = s.rollingGang.r.words(t, s.rollingGang.events)
		}
	}
	fmt.Fprintf(tab, "%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%s\t%d\t%s\t%d\t%d\t%d\t%d\t%d\t%s\t%s\t%d\t%d\t%d\n",
		c.suite, c.domains, c.size, c.narrow, c.wide, c.spare, c.batches, c.eventNames(), p.name,
		s.layouts, reachable, s.layoutsStranded, s.ends, s.stranded, s.rollStranded, len(s.anyGang.events), order, rollOrder,
		c.middle, s.orders.tried, s.orders.stranded)
	tab.rows++
}

func (tab *table) batch(t *testing.T, c cell, count batchSize) {
	c.batches = fmt.Sprintf("%d:%d", count.narrow, count.wide)
	tab.batchLayouts(t, c, func(visit func(roll)) { c.layouts(count, visit) })
}

func (tab *table) batchLayouts(t *testing.T, c cell, layouts func(func(roll))) {
	results := make([]totals, len(policies))
	layouts(func(r roll) {
		r.events, r.newWidth = c.events, c.newWidth
		for i, p := range policies {
			r.policy = p
			var end endStates
			if c.events == 0 {
				end = r.searchBatch(nil)
			} else {
				end = r.search(nil)
			}
			results[i].add(r, end)
		}
	})
	for i, p := range policies {
		tab.row(t, c, p, results[i])
	}
}

func (tab *table) threeWidths(t *testing.T, domains, size int8) {
	c := cell{pool: pool{domains: domains, size: size, narrow: 2, wide: 4}, middle: 3, suite: "three-widths"}
	for _, counts := range [][3]int{{1, 1, 1}, {2, 1, 1}, {1, 2, 1}, {1, 1, 2}} {
		var batch []gang
		for i, n := range counts {
			for j := range n {
				batch = append(batch, gang{fmt.Sprintf("%c%d", "NMW"[i], j+1), int8(2 + i), 0})
			}
		}
		c.batches = fmt.Sprintf("%d:%d:%d", counts[0], counts[1], counts[2])
		for c.spare = 0; c.spare <= 4; c.spare++ {
			tab.batchLayouts(t, c, func(visit func(roll)) {
				// All three widths are in the batch. Any remaining room except
				// one node can be filled by non-rolling gangs of two and three.
				c.placeBatch(batch, counts[0], func(left room) bool { return !slices.Contains(left[:], 1) }, visit)
			})
		}
	}
}

func (tab *table) orderSample(t *testing.T) {
	c := cell{pool: pool{3, 18, 2, 4, 0}, suite: "gate-orders"}
	for _, pairs := range []int{3, 4} {
		c.batches = fmt.Sprintf("%d:1", pairs)
		for _, p := range policies {
			r := orderRoll(pairs, p)
			result := totals{orders: r.sampleOrders(t, nil)}
			result.add(r, r.searchBatch(nil))
			tab.row(t, c, p, result)
		}
	}
}

func spareCounts(narrow, wide int8) []int8 {
	counts := []int8{0, 1, narrow, wide}
	return slices.Compact(counts)
}

func (tab *table) ordinary(t *testing.T, p pool) {
	for _, spare := range spareCounts(p.narrow, p.wide) {
		p.spare = spare
		for narrow := 0; narrow <= 4; narrow++ {
			for wide := 0; wide <= 2; wide++ {
				tab.batch(t, cell{pool: p, suite: "batch"}, batchSize{narrow, wide})
			}
		}
	}
}

// Run each subset of outside events separately so a missing node or an extra
// gang on a full pool cannot hide which rolls fail without either change.
func (tab *table) disruptions(t *testing.T, p pool) {
	for mask := restart; mask <= restart|loss|newcomer; mask++ {
		c := cell{pool: p, suite: "outside", events: mask}
		if mask&newcomer == 0 {
			tab.batch(t, c, batchSize{1, 1})
			continue
		}
		for _, width := range []int8{p.narrow, p.wide} {
			c.newWidth = width
			tab.batch(t, c, batchSize{1, 1})
		}
	}
}

func (tab *table) fullRoll(t *testing.T) {
	r := exampleRoll()
	c := cell{pool: pool{3, 18, 2, 4, 0}, suite: "ratio-roll"}
	var steps []string
	for _, batch := range r.batches {
		n := 0
		for _, g := range batch {
			if g.width == c.narrow {
				n++
			}
		}
		steps = append(steps, fmt.Sprintf("%d:%d", n, len(batch)-n))
	}
	c.batches = strings.Join(steps, ",")
	for _, p := range policies {
		r.policy = p
		var result totals
		result.add(r, r.searchRoll())
		tab.row(t, c, p, result)
	}
}

func makeTable(t *testing.T) *table {
	tab := &table{}
	tab.WriteString("suite\tdomains\tnodes/domain\tnarrow\twide\tspare\tbatch counts by width\toutside events\tpolicy\tlayouts\t" + waitingColumn + "\tstranded layouts\tend states\tstranded ends\troll stranded ends\tevents to strand\tshortest order\tshortest order stranding the roll\tmiddle width\tsampled orders\tstranded orders\n")
	for _, domains := range []int8{2, 3} {
		for _, size := range []int8{2, 3, 4, 5, 6, 18} {
			for _, pair := range widths {
				tab.ordinary(t, pool{domains: domains, size: size, narrow: pair[0], wide: pair[1]})
			}
		}
		for _, spare := range []int8{0, 2, 4} {
			tab.disruptions(t, pool{domains, 4, 2, 4, spare})
		}
		tab.threeWidths(t, domains, 12/domains)
		tab.threeWidths(t, domains, 12)
	}
	tab.fullRoll(t)
	tab.orderSample(t)
	return tab
}

func TestPlacementTable(t *testing.T) {
	start := time.Now()
	tab := makeTable(t)
	t.Logf("%d cells in %v", tab.rows, time.Since(start).Round(time.Millisecond))
	if *updateTable {
		if err := os.WriteFile(tableFile, tab.Bytes(), 0644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(tableFile)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(want, tab.Bytes()) {
		return
	}
	stored, computed := strings.Split(string(want), "\n"), strings.Split(tab.String(), "\n")
	for n := range min(len(stored), len(computed)) {
		if stored[n] != computed[n] {
			t.Fatalf("%s line %d\nrecorded: %s\ncomputed: %s\nreview the change and run with -update-placement", tableFile, n+1, stored[n], computed[n])
		}
	}
	t.Fatalf("%s has %d lines, computed %d", tableFile, len(stored), len(computed))
}

type policyCounts struct {
	batches, outside, equalWidths                     int
	batchesWaiting, outsideWaiting                    int
	onlyNewcomerWaiting                               int
	startingLayouts, layoutsWaiting                   int
	rollEndings, rollWaiting, firstWait               int
	threeWidthCells, threeWidthPools, threeWidthWaits int
	smallPools                                        map[int]int
	smallPoolsWaiting                                 int
	samples                                           [2]orderCounts
}

func resultCount(t *testing.T, row []string, columns map[string]int, key string) int {
	t.Helper()
	index, ok := columns[key]
	if !ok {
		t.Fatalf("placement table lacks column %q", key)
	}
	n, err := strconv.Atoi(row[index])
	if err != nil {
		t.Fatalf("placement table has %q in column %q", row[index], key)
	}
	return n
}

// In the combined model policy, a node loss or a restart with a newcomer can stop the roll.
// A newcomer on its own can wait for four nodes, or for two nodes on a full pool.
func checkOutsideEnding(t *testing.T, row []string, columns map[string]int, replacementWaits, anyWait bool) {
	t.Helper()
	events := row[columns["outside events"]]
	wantReplacement := strings.Contains(events, "lose-node") ||
		strings.Contains(events, "restart") && strings.Contains(events, "new-")
	wantAny := wantReplacement || events == "new-4" || events == "new-2" && row[columns["spare"]] == "0"
	if replacementWaits != wantReplacement || anyWait != wantAny {
		t.Errorf("%s domains, %s spare nodes, %s: a replacement can wait = %t, any gang can wait = %t, want %t and %t",
			row[columns["domains"]], row[columns["spare"]], events, replacementWaits, anyWait, wantReplacement, wantAny)
	}
}

func (p *policyCounts) add(t *testing.T, row []string, columns map[string]int) {
	t.Helper()
	suite := row[columns["suite"]]
	if suite == "three-widths" {
		p.threeWidthCells++
	}
	layouts := resultCount(t, row, columns, "layouts")
	if layouts == 0 {
		return
	}
	wait := resultCount(t, row, columns, "roll stranded ends")
	switch suite {
	case "batch":
		p.batches++
		p.startingLayouts += layouts
		p.layoutsWaiting += resultCount(t, row, columns, "stranded layouts")
		if wait > 0 {
			p.batchesWaiting++
		}
		if row[columns["narrow"]] == row[columns["wide"]] {
			p.equalWidths++
		}
	case "outside":
		p.outside++
		anyWait := resultCount(t, row, columns, "stranded ends") > 0
		if wait > 0 {
			p.outsideWaiting++
		} else if anyWait {
			p.onlyNewcomerWaiting++
		}
		if row[columns["policy"]] == "all" {
			checkOutsideEnding(t, row, columns, wait > 0, anyWait)
		}
	case "ratio-roll":
		p.rollEndings = resultCount(t, row, columns, "end states")
		p.rollWaiting = wait
		p.firstWait = resultCount(t, row, columns, "events to strand")
	case "three-widths":
		p.addThreeWidthPool(t, row, columns, wait > 0)
	case "gate-orders":
		i := slices.Index([]string{"3:1", "4:1"}, row[columns["batch counts by width"]])
		if i < 0 || p.samples[i].tried != 0 {
			t.Fatalf("unexpected scheduler order sample: %v", row)
		}
		p.samples[i] = orderCounts{resultCount(t, row, columns, "sampled orders"), resultCount(t, row, columns, "stranded orders")}
	}
}

const smallPoolNodes = 12

func (p *policyCounts) addThreeWidthPool(t *testing.T, row []string, columns map[string]int, waits bool) {
	t.Helper()
	p.threeWidthPools++
	if waits {
		p.threeWidthWaits++
	}
	domains := resultCount(t, row, columns, "domains")
	nodes := resultCount(t, row, columns, "nodes/domain")
	if domains*nodes == smallPoolNodes {
		p.smallPools[domains]++
		if waits {
			p.smallPoolsWaiting++
		}
	} else if nodes != 12 {
		t.Errorf("the README lists the remaining pools with 12 nodes per domain, but this pool has %d nodes per domain", nodes)
	}
}

func checkPublishedPlacement(t *testing.T, rows [][]string, columns map[string]int) {
	t.Helper()
	data, err := os.ReadFile("README.md")
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]*policyCounts{}
	for _, p := range policies {
		counts[p.name] = &policyCounts{smallPools: make(map[int]int)}
	}
	for _, row := range rows {
		name := row[columns["policy"]]
		p := counts[name]
		if p == nil {
			t.Fatalf("placement table names unknown policy %q", name)
		}
		p.add(t, row, columns)
	}
	doc := strings.ReplaceAll(string(data), ",", "")
	_, table, ok := strings.Cut(doc, "| --- | ---: | ---: |\n")
	if !ok {
		t.Fatal("README.md has no placement results table")
	}
	got, _, _ := strings.Cut(table, "\n\n")
	var want []string
	for _, p := range policies {
		c := counts[p.name]
		requirePlacementFigure(t, doc, fmt.Sprintf("out of %d | Outside-event configurations that can strand a replacement out of %d |", c.batches, c.outside))
		want = append(want, fmt.Sprintf("| %s | %d | %d |", "`"+p.name+"`", c.batchesWaiting, c.outsideWaiting))
	}
	if expected := strings.Join(want, "\n"); got != expected {
		t.Errorf("README.md reports\n%s\nplacement.tsv gives\n%s", got, expected)
	}
	checkGateFigures(t, doc, counts)
	checkSmallPoolFigures(t, doc, counts)
	checkPlacementFigures(t, doc, len(rows), counts[baselinePolicy.name], counts["all"])
}

func checkGateFigures(t *testing.T, doc string, counts map[string]*policyCounts) {
	t.Helper()
	for name, c := range counts {
		if c.threeWidthCells != 80 || c.threeWidthPools != 48 || c.samples[0].tried != 2048 || c.samples[1].tried != 2048 {
			t.Errorf("%s covers %d three-width cells with %d feasible, and samples %v", name, c.threeWidthCells, c.threeWidthPools, c.samples)
		}
		row := fmt.Sprintf("| `%s` | %d | %d | %d |", name, c.threeWidthWaits, c.samples[0].stranded, c.samples[1].stranded)
		if !strings.Contains(doc, "\n"+row+"\n") {
			t.Errorf("README.md is missing the gate result %q", row)
		}
	}
	current := counts[wholeDomain.name]
	first, second := current.samples[0], current.samples[1]
	for _, figure := range []string{
		fmt.Sprintf("still leaves %d configurations at risk", current.batchesWaiting),
		fmt.Sprintf("strand a replacement in %d of %d endings", current.rollWaiting, current.rollEndings),
		fmt.Sprintf("in %d of %d orders", first.stranded+second.stranded, first.tried+second.tried),
		fmt.Sprintf("out of %d | Stranded orders with 3 pairs out of %d | Stranded orders with 4 pairs out of %d |", current.threeWidthPools, first.tried, second.tried),
	} {
		requirePlacementFigure(t, doc, figure)
	}
}

func checkSmallPoolFigures(t *testing.T, doc string, counts map[string]*policyCounts) {
	t.Helper()
	best, prefer, named := counts[baselinePolicy.name], counts[wholeDomain.name], counts[memberNodes.name]
	small := best.smallPools[2] + best.smallPools[3]
	for _, figure := range []string{
		fmt.Sprintf("With %d nodes in total %d configurations fit in two domains of six and %d fit in three domains of four.",
			smallPoolNodes, best.smallPools[2], best.smallPools[3]),
		fmt.Sprintf("Among these %d configurations `best-fit` can strand a gang in %d `prefer` in %d and `prefer+nodes` in %d.",
			small, best.smallPoolsWaiting, prefer.smallPoolsWaiting, named.smallPoolsWaiting),
		fmt.Sprintf("The other %d feasible configurations use 12 nodes per domain", best.threeWidthPools-small),
		fmt.Sprintf("With named-node reservations the model finds %d ending and %d endings with a replacement waiting", named.rollEndings, named.rollWaiting),
	} {
		requirePlacementFigure(t, doc, figure)
	}
}

func checkPlacementFigures(t *testing.T, doc string, cells int, bestFit, combined *policyCounts) {
	t.Helper()
	for _, figure := range []string{
		fmt.Sprintf("%d cells", cells),
		fmt.Sprintf("%d starting layouts per policy", bestFit.startingLayouts),
		fmt.Sprintf("%d of them", bestFit.layoutsWaiting),
		fmt.Sprintf("%d feasible equal-width configurations", bestFit.equalWidths),
		fmt.Sprintf("%d reachable endings", bestFit.rollEndings),
		fmt.Sprintf("%d leave a replacement waiting", bestFit.rollWaiting),
		fmt.Sprintf("%d events", bestFit.firstWait),
		fmt.Sprintf("counts %d open configurations under `all`", combined.outsideWaiting),
		fmt.Sprintf("Only the newcomer can wait in %d more model configurations under `all`", combined.onlyNewcomerWaiting),
	} {
		requirePlacementFigure(t, doc, figure)
	}
}

func requirePlacementFigure(t *testing.T, doc, figure string) {
	t.Helper()
	if !regexp.MustCompile(`\b` + regexp.QuoteMeta(figure)).MatchString(doc) {
		t.Errorf("README.md is missing the placement result %q", figure)
	}
}
