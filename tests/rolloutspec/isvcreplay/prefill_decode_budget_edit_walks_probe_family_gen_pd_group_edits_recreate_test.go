package isvcreplay_test

// The gen-pd-group-edits walks that edit the group at idle and then
// recreate: the operator edits the group on the settled service, pushes
// version 2 to both sides 31 seconds later, and both sides roll drain-first
// under their own 10 percent budgets with the probe interval on the
// replacements.
const (
	driftTwelveEightRecreateNoRatio = "with no ratio rule the sides step 2 prefill beside 1 decode on a 3:2 pair, so between batches version 2 runs two prefill for each decode: 20.8 points off at 10:5 and 25 at 12:6, past the tolerance of 20, until the decode side finishes"
	driftTwelveEightRecreateRatio20 = "the plan sizes each side's batch from its own budget, 2 prefill beside 1 decode on a 3:2 pair, so between batches version 2 runs two prefill for each decode: 20.8 points off at 10:5 and 25 at 12:6, past the tolerance of 20, until the decode side finishes"
)

var budgetEditWalksGenPDGroupEditsRecreate = []budgetEditWalk{
	{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-idle", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
	{name: "gen-pd-group-edits-twelve-eight-add-rolling-group-at-idle-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-idle", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
	{name: "gen-pd-group-edits-twelve-eight-remove-ratio-rule-at-idle-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateNoRatio), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
	{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-idle", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-twelve-eight-add-ratio-rule-at-idle-named-scheduler", shape: recreateTen(20, driftTwelveEightRecreateRatio20), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-twenty-four-eight-tolerance-five-to-twenty-at-idle", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-twenty-four-eight-tolerance-five-to-twenty-at-idle-named-scheduler", shape: recreateTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-thirty-ten-remove-ratio-rule-at-idle", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
	{name: "gen-pd-group-edits-thirty-ten-remove-ratio-rule-at-idle-named-scheduler", shape: recreateTen(20, ""), rules: noGroupRules, owes: []string{"RolloutRunOpened", "RolloutRunClosed"}},
}

func init() {
	budgetEditWalks = append(budgetEditWalks, budgetEditWalksGenPDGroupEditsRecreate...)
}
