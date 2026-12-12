package isvcreplay_test

// The ungrouped roll emits no event for the opening of a rollout.
var eventReadingsGenGangSchedulerPressure = []eventReading{
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-2-leader-lost-forming", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-2-quota-fits", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-8-cordon-waits", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-8-push", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-8-quota-fits", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-draining", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-2-gangs-of-8-worker-lost-forming", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-2-cordon-waits", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-2-worker-lost-draining", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-draining", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-4-leader-lost-forming", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-4-push", forbids: []string{"RolloutRunOpened"}},
	{scenario: "gen-gang-scheduler-pressure-3-gangs-of-4-worker-lost-forming", forbids: []string{"RolloutRunOpened"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenGangSchedulerPressure...)
}
