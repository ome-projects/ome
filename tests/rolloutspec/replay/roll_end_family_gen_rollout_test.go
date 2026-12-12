// The gen-rollout family's rows of the roll-end table: every plain push of
// four single pods or two gangs ends settled on version 2, under every
// strategy and budget the family's walks name.

package replay_test

var rollEndScenariosGenRollout = []string{
	"four-instances-plain-push-recreate-one-at-a-time",
	"four-instances-plain-push-recreate-two-at-a-time",
	"four-instances-plain-push-recreate-half-at-a-time",
	"four-instances-plain-push-in-place-one-at-a-time",
	"four-instances-plain-push-in-place-two-at-a-time",
	"four-instances-plain-push-in-place-half-at-a-time",
	"four-instances-plain-push-in-place-only-one-at-a-time",
	"four-instances-plain-push-in-place-only-two-at-a-time",
	"four-instances-plain-push-in-place-only-half-at-a-time",
	"two-gangs-plain-push-surge-both-at-once",
	"two-gangs-plain-push-surge-a-quarter-at-a-time",
	"two-gangs-plain-push-recreate-both-at-once",
	"two-gangs-plain-push-recreate-half-at-a-time",
	"two-gangs-plain-push-in-place-rebuilds-both-gangs-at-once",
	"two-gangs-plain-push-in-place-rebuilds-half-the-gangs-at-a-time",
	"two-gangs-plain-push-in-place-only-rebuilds-both-gangs-at-once",
	"two-gangs-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time",
	"two-gangs-of-three-plain-push-surge-both-at-once",
	"two-gangs-of-three-plain-push-surge-a-quarter-at-a-time",
	"two-gangs-of-three-plain-push-recreate-both-at-once",
	"two-gangs-of-three-plain-push-recreate-half-at-a-time",
	"two-gangs-of-three-plain-push-in-place-rebuilds-each-gang",
	"two-gangs-of-three-plain-push-in-place-rebuilds-both-gangs-at-once",
	"two-gangs-of-three-plain-push-in-place-rebuilds-half-the-gangs-at-a-time",
	"two-gangs-of-three-plain-push-in-place-only-rebuilds-each-gang",
	"two-gangs-of-three-plain-push-in-place-only-rebuilds-both-gangs-at-once",
	"two-gangs-of-three-plain-push-in-place-only-rebuilds-half-the-gangs-at-a-time",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenRollout...)
}
