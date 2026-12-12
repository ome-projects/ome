package isvcreplay_test

// Both services start Ready. The end check counts every instance and its pods.
var settledEndScenariosGenEventsRefusals = []string{
	"gen-events-refusals-two-engines-stand-still-after-a-refused-update",
	"gen-events-refusals-two-engines-two-decoders-stay-ready",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenEventsRefusals...)
}
