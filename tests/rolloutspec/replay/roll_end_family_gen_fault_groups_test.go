package replay_test

// After the push, every Instance must serve version 2.
var rollEndsGenFaultGroups = []string{
	"gen-fault-groups-eight-engines-surge-one",
	"gen-fault-groups-two-routers-after-engine-surge-one",
	"gen-fault-groups-two-routers-first-surge-one",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndsGenFaultGroups...)
}
