package replay_test

var retryTryReadingsGenPDGroupEdits = []retryTryReading{
	{scenario: "gen-pd-group-edits-eight-surge-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-fifteen-surge-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-sixteen-surge-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-twelve-recreate-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-twelve-recreate-after-idle-edit-no-group", most: 1},
	{scenario: "gen-pd-group-edits-eight-recreate-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-eight-recreate-after-idle-edit-no-group", most: 1},
	{scenario: "gen-pd-group-edits-twenty-recreate-after-idle-edit-no-group", most: 1},
	{scenario: "gen-pd-group-edits-ten-recreate-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-ten-recreate-after-idle-edit-no-group", most: 1},
	{scenario: "gen-pd-group-edits-twenty-four-recreate-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-thirty-recreate-after-idle-edit", most: 1},
	{scenario: "gen-pd-group-edits-four-recreate-after-idle-edit-no-group", most: 1},
	{scenario: "gen-pd-group-edits-fifteen-recreate-after-mid-roll-edit", most: 1},
	{scenario: "gen-pd-group-edits-fifteen-decode-recreate-after-mid-roll-edit", most: 1},
	{scenario: "gen-pd-group-edits-twenty-recreate-after-mid-roll-edit", most: 1},
	{scenario: "gen-pd-group-edits-four-recreate-after-mid-roll-edit", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenPDGroupEdits...)
}
