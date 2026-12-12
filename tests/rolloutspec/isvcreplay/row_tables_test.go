package isvcreplay_test

import "testing"

// TestRowTablesListEachScenarioOnce holds the lane's row tables, the rows
// their own files declare and the rows other files append to them, to one
// row per scenario.
func TestRowTablesListEachScenarioOnce(t *testing.T) {
	budget := make([]string, 0, len(serviceBudgetScenarios))
	for _, row := range serviceBudgetScenarios {
		budget = append(budget, row.name)
	}
	canary := make([]string, 0, len(canaryEndScenarios))
	for _, row := range canaryEndScenarios {
		canary = append(canary, row.name)
	}
	tables := map[string][]string{"serviceBudgetScenarios": budget, "settledEndScenarios": settledEndScenarios, "canaryEndScenarios": canary}
	for table, rows := range tables {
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
