package rolloutspec

// ScenarioLanes maps the lane prefix of a covered_by.scenarios entry to the
// directory that holds the lane's scenario files, relative to the
// repository root.
var ScenarioLanes = map[string]string{
	"replay":     "tests/rolloutspec/replay/scenarios",
	"isvcreplay": "tests/rolloutspec/isvcreplay/scenarios",
}

// laneWords name each lane as a person reads the report: the Instance
// lane replays the Instance controller, the service lane the service
// reconcilers.
var laneWords = map[string]string{"replay": "Instance", "isvcreplay": "service"}
