package replay_test

// A crashing Instance is rebuilt once on the new revision: one attempt
// per Instance on every gen-budget crash walk.
var retryTriesGenBudget = []retryTryReading{
	{scenario: "gen-budget-four-recreate-ten-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-recreate-ten-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-fifty-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-fifty-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-ten-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-ten-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-twenty-five-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-gangs-recreate-twenty-five-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-recreate-fifty-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-recreate-fifty-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-recreate-ten-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-recreate-ten-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-eight-recreate-twenty-five-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-eight-recreate-twenty-five-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-fifty-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-fifty-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-ten-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-ten-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-twenty-five-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-gangs-recreate-twenty-five-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-four-recreate-fifty-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-recreate-fifty-percent-crash-once-the-roll-runs", most: 1},
	{scenario: "gen-budget-four-recreate-twenty-five-percent-crash-as-the-push-lands", most: 1},
	{scenario: "gen-budget-four-recreate-twenty-five-percent-crash-once-the-roll-runs", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenBudget...)
	for _, row := range retryTriesGenBudget {
		crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReading{
			scenario: row.scenario, forbids: []string{"RestartTriggered"}, owes: []string{"RecreateUpdateStarted"},
		})
	}
}
