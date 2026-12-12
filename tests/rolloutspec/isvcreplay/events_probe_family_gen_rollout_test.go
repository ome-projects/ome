package isvcreplay_test

// The gen-rollout family's rows of the events table: the engine pushed
// alone with no rollout group opens no run and records no group event; a
// service of two or three OMENative Components with no group says so once
// (ConsiderCoordinationGroup), a service of the engine alone has nothing
// to say.
var eventReadingsGenRollout = []eventReading{
	{scenario: "four-engines-no-group-pushed-by-surge-one-at-a-time", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "two-engines-no-group-pushed-by-surge-one-at-a-time", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "four-engines-and-two-routers-no-group-engine-pushed-alone-surge", owes: []string{"ConsiderCoordinationGroup:1"}, forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "prefill-decode-four-four-and-two-routers-no-group-engine-pushed-alone-surge", owes: []string{"ConsiderCoordinationGroup:1"}, forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "prefill-decode-two-two-and-two-routers-no-group-engine-pushed-alone-surge", owes: []string{"ConsiderCoordinationGroup:1"}, forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenRollout...)
}
