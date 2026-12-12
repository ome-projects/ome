package isvcreplay_test

// The group must finish the roll with every requested pod serving.
var serviceEndsGenFaultGroups = []string{
	"gen-fault-groups-eight-rolling-writer-between-writes",
	"gen-fault-groups-eight-rolling-writer-first-write",
	"gen-fault-groups-eight-rolling-writer-after-open",
	"gen-fault-groups-eight-rolling-writer-every-write",
	"gen-fault-groups-eight-bluegreen-writer-between-writes",
	"gen-fault-groups-eight-bluegreen-writer-first-write",
	"gen-fault-groups-eight-bluegreen-writer-after-open",
	"gen-fault-groups-eight-bluegreen-writer-every-write",
	"gen-fault-groups-engine-then-router-writer-between-writes",
	"gen-fault-groups-engine-then-router-writer-first-write",
	"gen-fault-groups-engine-then-router-writer-after-open",
	"gen-fault-groups-engine-then-router-writer-every-write",
	"gen-fault-groups-router-alone-writer-between-writes",
	"gen-fault-groups-router-alone-writer-first-write",
	"gen-fault-groups-router-alone-writer-after-open",
	"gen-fault-groups-router-alone-writer-every-write",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndsGenFaultGroups...)
}
