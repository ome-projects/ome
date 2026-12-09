package isvcreplay_test

import (
	"maps"
	"slices"
	"strings"
	"testing"

	"sigs.k8s.io/ome/tests/rolloutspec"
)

// TestCellCitationsResolve holds the join between a scenario and the four
// tables: every cell id a scenario claims to drive is a key of its
// machine's expanded grid. The count per machine is the coverage the lane
// reports.
func TestCellCitationsResolve(t *testing.T) {
	vocab := vocabularyOf(t)
	cited := map[string]int{}
	total := map[string]int{}
	for cell := range vocab.Cells {
		total[strings.SplitN(cell, "/", 2)[0]]++
	}
	for _, tc := range loadScenarios(t) {
		for _, cell := range tc.scenario.Cells {
			machine := strings.SplitN(cell, "/", 2)[0]
			if _, ok := vocab.Cells[cell]; !ok {
				t.Errorf("%s: cell %q is not a key of the expanded %s grid", tc.path, cell, machine)
				continue
			}
			cited[machine]++
		}
	}
	for _, machine := range machines {
		t.Logf("%s: cells cited %d of %d", machine, cited[machine], total[machine])
	}
}

func TestRolloutCitationsNameRecordedPasses(t *testing.T) {
	cells := rolloutCitationCells(t)
	walks := observedCorpus(t)
	missing := maps.Clone(rolloutCitationWalks)
	for i, tc := range loadScenarios(t) {
		if _, ok := missing[tc.name]; !ok {
			continue
		}
		delete(missing, tc.name)
		t.Run(tc.name, func(t *testing.T) {
			walk := walks[i]
			if walk.err != nil {
				t.Fatal(walk.err)
			}
			checkRolloutCitations(t, tc, walk.units, cells)
		})
	}
	for name := range missing {
		t.Errorf("the required scenario %s is missing", name)
	}
}

type rolloutCitation struct {
	machine *rolloutspec.Machine
	key     rolloutspec.GridCell
}

func rolloutCitationCells(t *testing.T) map[string]rolloutCitation {
	t.Helper()
	cells := map[string]rolloutCitation{}
	for _, name := range []string{machineRun, machineCoordination} {
		machine, err := rolloutspec.Load(name)
		if err != nil {
			t.Fatal(err)
		}
		grid, err := machine.Expand()
		if err != nil {
			t.Fatal(err)
		}
		for _, key := range grid.Cells {
			cells[name+"/"+key.Key()] = rolloutCitation{machine, key}
		}
	}
	return cells
}

func checkRolloutCitations(t *testing.T, tc loaded, walk *serviceTrace, cells map[string]rolloutCitation) {
	t.Helper()
	required := rolloutCitationWalks[tc.name]
	for _, name := range required {
		if !slices.Contains(tc.scenario.Cells, name) {
			t.Errorf("the scenario must cite %s", name)
		}
	}
	for _, name := range tc.scenario.Cells {
		cite, ok := cells[name]
		if !ok {
			continue
		}
		if cite.key.Event == "ratio.batchWait" && cite.key.Window == rolloutspec.WindowBefore {
			// The batch gate has its own reader. Its group must still visit the cited phase.
			seen, _ := cite.read(walk)
			if !seen {
				t.Errorf("%s names a group phase the recording never shows", name)
			}
			continue
		}
		if !slices.ContainsFunc(required, func(name string) bool { return cite.sameEvent(cells[name]) }) {
			continue
		}
		if _, shown := cite.read(walk); !shown {
			t.Errorf("no pass shows %s", name)
		}
	}
}

func (c rolloutCitation) sameEvent(other rolloutCitation) bool {
	return c.machine == other.machine && c.key.Event == other.key.Event && c.key.Variant == other.key.Variant
}

func (c rolloutCitation) read(walk *serviceTrace) (seen, shown bool) {
	k := c.key
	cell := rolloutspec.Cell{State: k.State, Event: k.Event, Windows: []string{k.Window}, Transition: k.Transition}
	if k.Variant != "" {
		cell.Variants = []string{k.Variant}
	}
	row := rolloutspec.CreditRow{Cell: &cell}
	seen, _, shown = walk.reach(c.machine, row, rolloutspec.WindowsOf(c.machine, row))
	return seen, shown
}

const (
	finishDuringScalingDown = "coordination/ScalingDown/member.converged/before"
	finishDuringShifting    = "coordination/Shifting/member.converged/before"
	finishFromScalingDown   = "coordination/ScalingDown/member.converged/boundary@T-sd-idle"
	finishFromShifting      = "coordination/Shifting/member.converged/boundary@T-shifting-idle"
	finishFromSurging       = "coordination/Surging/member.converged/boundary@T-surging-idle"
	oldPodsGoneInSurging    = "coordination/Surging/member.oldPodsGone/before"
	podCreatedInSurging     = "coordination/Surging/member.surgePodCreated/before"
	removeFromFailed        = "coordination/Failed/spec.groupEdited[groupRemoved]/boundary@T-failed-removed"
	removeFromIdle          = "coordination/Idle/spec.groupEdited[groupRemoved]/boundary@T-idle-removed"
	removeFromPaused        = "coordination/Paused/spec.groupEdited[groupRemoved]/boundary@T-paused-removed"
	removeFromScalingDown   = "coordination/ScalingDown/spec.groupEdited[groupRemoved]/boundary@T-sd-removed"
	removeFromSeqAwaiting   = "coordination/SeqAwaiting/spec.groupEdited[groupRemoved]/boundary@T-await-removed"
	revertInAdopted         = "run/Adopted/spec.revision[revert]/before"
	revertInOpen            = "run/Open/spec.revision[revert]/before"
)

// Each walk keeps a citation for the pass where the named rollout event happens.
var rolloutCitationWalks = map[string][]string{
	"canary-push-reverted-before-any-pod-moved-ends-with-its-run":                    {revertInOpen},
	"failed-row-at-each-phase-and-its-recovery":                                      {removeFromFailed},
	"group-removed-from-each-rolling-phase":                                          {removeFromScalingDown},
	"idle-group-reads-each-fact-on-the-next-pass":                                    {removeFromIdle},
	"pause-at-each-rolling-phase":                                                    {removeFromPaused},
	"prefill-decode-bluegreen-recreate-eight-eight-keep-ratio-decoder-first":         {podCreatedInSurging, finishDuringShifting, finishFromShifting},
	"prefill-decode-canary-push-reverted-after-the-crash-loop-stop":                  {revertInOpen},
	"prefill-decode-canary-push-reverted-at-the-analysis-step":                       {revertInOpen},
	"prefill-decode-canary-push-reverted-at-the-manual-step":                         {revertInOpen},
	"prefill-decode-canary-push-reverted-behind-the-held-final-gate":                 {revertInOpen},
	"prefill-decode-canary-push-reverted-during-the-timed-pause":                     {revertInOpen},
	"prefill-decode-canary-push-reverted-in-the-drain-window":                        {revertInOpen},
	"prefill-decode-canary-push-reverted-under-the-pre-step-hold":                    {revertInOpen},
	"prefill-decode-canary-push-reverted-while-the-drain-is-short-after-its-window":  {revertInOpen},
	"prefill-decode-canary-push-reverted-while-the-drain-is-short-inside-its-window": {revertInOpen},
	"prefill-decode-canary-push-reverted-while-the-final-step-stages":                {revertInOpen},
	"prefill-decode-protocol-change-decoder-surge-waits-for-the-rebuilt-prefill":     {oldPodsGoneInSurging},
	"prefill-decode-ratio-decode-scaled-to-two-rolls-one-step-at-a-time":             {finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-recreate-eight-two-keep-ratio-decoder-first":                     {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-recreate-partition-holds-two-prefill":                            {podCreatedInSurging},
	"prefill-decode-recreate-ratio-scaled-to-seven-three-at-the-first-new-pod":       {finishFromSurging},
	"prefill-decode-recreate-six-two-keep-ratio-decoder-first":                       {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-recreate-twelve-eight-keep-ratio-slow-decode":                    {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-recreate-twenty-four-eight-keep-ratio-decoder-first":             {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-surge-per-component-fast-prefill-slow-decode":                    {podCreatedInSurging, finishDuringShifting, finishFromShifting},
	"prefill-decode-surge-thirty-ten-keep-ratio-decoder-first":                       {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"prefill-decode-surge-twelve-eight-keep-ratio-slow-decode":                       {podCreatedInSurging, finishDuringScalingDown, finishFromScalingDown},
	"sequential-chain-starts-the-next-member-from-each-phase":                        {removeFromSeqAwaiting},
	"taken-over-canary-push-reverted-before-any-pod-moved-ends-with-its-run":         {revertInAdopted},
}
