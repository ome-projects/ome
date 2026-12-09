package replay_test

// A writer on the service must leave each replica with one attempt per Instance.
var retryTriesGenFaultGroups = []retryTryReading{
	{scenario: "gen-fault-groups-eight-engines-surge-one", most: 1},
	{scenario: "gen-fault-groups-two-routers-after-engine-surge-one", most: 1},
	{scenario: "gen-fault-groups-two-routers-first-surge-one", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTriesGenFaultGroups...)
}
