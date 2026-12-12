package isvcreplay_test

// An engine rolling without a group opens no rollout run and emits no group surge event.
var eventReadingsGenCompetingGang = []eventReading{
	{scenario: "three-engines-no-group-pushed-by-surge-one-at-a-time", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "two-engine-gangs-recreate-push-tight-room", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "three-engine-gangs-recreate-push-tight-room", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
}

// The gen-competing-gang family's rows of the events table for the
// held-then-placed walks. Engine gangs with no rollout group are pushed
// by pod annotation while a competing gang holds freed room. OME opens
// no rollout run and records no group event.
var eventReadingsGenCompetingGangHeldPlaced = []eventReading{
	{scenario: "gen-competing-gang-three-gangs-four-pods-in-place-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-three-gangs-four-pods-recreate-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-three-gangs-two-pods-in-place-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-three-gangs-two-pods-recreate-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-eight-pods-in-place-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-eight-pods-in-place-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-eight-pods-recreate-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-eight-pods-recreate-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-four-pods-in-place-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-four-pods-in-place-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-four-pods-recreate-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-four-pods-recreate-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-two-pods-in-place-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-two-pods-in-place-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-two-pods-recreate-first-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-competing-gang-two-gangs-two-pods-recreate-second-held-placed-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenCompetingGang...)
	eventReadings = append(eventReadings, eventReadingsGenCompetingGangHeldPlaced...)
}
