package isvcreplay_test

// The rotating-loss service walks of the gen-gang-width family, read by the
// events table: the engine pushed alone with no rollout group opens no run
// and records no group event.
var eventReadingsGenGangWidthRotating = []eventReading{
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-service-policy-none", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-service-policy-none", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-service-policy-none", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
	{scenario: "gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-service-policy-none", forbids: []string{"CoordinationGroupSurging", "RolloutRunOpened"}},
}

func init() {
	eventReadings = append(eventReadings, eventReadingsGenGangWidthRotating...)
}
