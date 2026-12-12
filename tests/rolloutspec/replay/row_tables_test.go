package replay_test

import "testing"

// TestRowTablesListEachScenarioOnce holds the lane's row tables, the rows
// their own files declare and the rows every family's file registers, to
// one row per scenario.
func TestRowTablesListEachScenarioOnce(t *testing.T) {
	budget := make([]string, 0, len(rollBudgetScenarios))
	for _, row := range rollBudgetScenarios {
		budget = append(budget, row.name)
	}
	for table, rows := range map[string][]string{"rollEndScenarios": rollEndScenarios, "rollBudgetScenarios": budget} {
		seen := map[string]bool{}
		for _, name := range rows {
			if seen[name] {
				t.Errorf("%s lists %s twice", table, name)
			}
			seen[name] = true
		}
		t.Logf("%s: %d rows", table, len(rows))
	}
}
