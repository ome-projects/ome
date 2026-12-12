package isvcreplay_test

// The gen-competitor-kept-and-closed family's rows of the events table. Two
// engine gangs with no rollout group are pushed by pod annotation. OME opens
// no rollout run and records no group event.
var eventReadingsGenCompetitorKeptAndClosed = []eventReading{
	{scenario: "kept-competitor-service-two-pods-recreate-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-two-pods-recreate-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-two-pods-recreate-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-two-pods-in-place-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-two-pods-in-place-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-two-pods-in-place-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-recreate-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-recreate-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-recreate-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-in-place-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-in-place-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-four-pods-in-place-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-recreate-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-recreate-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-recreate-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-in-place-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-in-place-second-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "kept-competitor-service-eight-pods-in-place-first-held-push-no-group", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenCompetitorKeptAndClosed...)
}
