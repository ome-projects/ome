package isvcreplay_test

var budgetEditWalksGenPDGroupEdits = []budgetEditWalk{
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-decode-ready-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-decode-serves-before-prefill", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-decode-starts-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-prefill-ready-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-prefill-serves-before-decode", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-prefill-starts-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-fifteen-fifteen-add-ratio-together", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-decode-ready-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-decode-serves-before-prefill", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-decode-starts-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-prefill-ready-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-prefill-serves-before-decode", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-prefill-starts-first", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
	{name: "gen-pd-group-edits-sixteen-eight-add-ratio-together", shape: surgeTen(20, ""), rules: chartRules(), owes: []string{"RolloutRunOpened", "RolloutRunClosed"}, forbids: []string{"RatioGateBypassed"}},
}

func init() {
	budgetEditWalks = append(budgetEditWalks, budgetEditWalksGenPDGroupEdits...)
}
