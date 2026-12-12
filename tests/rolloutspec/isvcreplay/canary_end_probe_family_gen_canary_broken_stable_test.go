package isvcreplay_test

import (
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// The gen-canary-broken-stable family's rows of the canary-end table: the
// operator rolls the canary back at a step, the revert drains every canary
// engine onto the stable revision, and the run closes RolledBack with the
// rejected revision recorded. The key-kept walk rolls back with nothing on
// version 2 and engine 0 still down on version 1.
func init() {
	canaryEndScenarios = append(canaryEndScenarios, []canaryEndScenario{
		{"gen-canary-broken-stable-service-crash-start-rollback-mid-auto", canaryRolledBack},
		{"gen-canary-broken-stable-service-crash-start-rollback-late-manual", canaryRolledBack},
		{"gen-canary-broken-stable-service-crash-load-rollback-final-manual", canaryRolledBack},
		{"gen-canary-broken-stable-service-crash-load-rollback-final-moved-manual", canaryRolledBack},
		{"gen-canary-broken-stable-service-configkey-kept-rollback-after-timeout", canaryRolledBackStableDown},
	}...)
}

func TestMissingConfigKeyRollbackNamesTheEngineOnTheService(t *testing.T) {
	const name = "gen-canary-broken-stable-service-configkey-kept-rollback-after-timeout"
	closed := 0
	for _, view := range operationViews(t, scenarioNamed(t, name).scenario) {
		run := view.Service.Status.Rollout
		if run == nil || run.ActiveRun != nil || run.LastRun == nil || run.LastRun.Outcome != v1beta1.RolloutRunRolledBack {
			continue
		}
		closed++
		engine := view.Service.Status.Components[v1beta1.EngineComponent]
		if engine.Canary == nil || engine.Canary.StableRevisionHash == "" || engine.Lifecycle == nil || engine.Lifecycle.RolloutHold == nil {
			t.Fatalf("tick %d: the service must report which engine is down on its stable revision", view.Tick)
		}
		hold := engine.Lifecycle.RolloutHold
		if hold.Gate != v1beta1.RolloutHoldGateBudget || query.RevisionHashFromControllerRevisionName(hold.Target) != engine.Canary.StableRevisionHash ||
			!strings.Contains(hold.Reason, "Instance 0 on revision "+hold.Target+" not serving") {
			t.Errorf("tick %d: the budget hold must name engine 0 on the stable revision, got %+v", view.Tick, hold)
		}
	}
	if closed == 0 {
		t.Fatal("the service must close its rollback")
	}
}
