// The gen-inplaceonly family's rows of the table, written from the walks' facts.

package replay_test

// The in-place-only walks: an image push patched in place or rebuilt gang
// by gang, an environment edit or a request edit refused and corrected or
// rebuilt gang by gang, a crash at rest repaired, and a crash as the
// environment edit lands; each ends with every Instance Ready and serving
// on the revision it was last given, under either restart policy.
var rollEndScenariosGenInplaceonly = []string{
	"in-place-only-four-instances-image-push-none",
	"in-place-only-four-instances-env-edit-refused-then-corrected-none",
	"in-place-only-four-instances-request-edit-refused-then-corrected-none",
	"in-place-only-four-instances-image-push-recreate-instance",
	"in-place-only-four-instances-env-edit-refused-then-corrected-recreate-instance",
	"in-place-only-four-instances-request-edit-refused-then-corrected-recreate-instance",
	"in-place-only-four-instances-crash-at-start-at-rest-none",
	"in-place-only-four-instances-crash-at-start-at-rest-recreate-instance",
	"in-place-only-four-instances-crash-after-load-at-rest-recreate-instance",
	"in-place-only-four-instances-crash-under-refused-env-edit-none",
	"in-place-only-four-instances-crash-under-refused-env-edit-recreate-instance",
	"in-place-only-four-gangs-image-push-rebuilds-each-gang-none",
	"in-place-only-four-gangs-env-edit-rebuilds-each-gang-none",
	"in-place-only-four-gangs-request-edit-rebuilds-each-gang-none",
	"in-place-only-four-gangs-image-push-rebuilds-each-gang-recreate-instance",
	"in-place-only-four-gangs-env-edit-rebuilds-each-gang-recreate-instance",
	"in-place-only-four-gangs-request-edit-rebuilds-each-gang-recreate-instance",
	"in-place-only-four-gangs-leader-crash-at-start-at-rest-none",
	"in-place-only-four-gangs-leader-crash-at-start-at-rest-recreate-instance",
	"in-place-only-four-gangs-leader-crash-after-load-at-rest-recreate-instance",
	"in-place-only-four-gangs-leader-crash-under-env-edit-none",
	"in-place-only-four-gangs-leader-crash-under-env-edit-recreate-instance",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenInplaceonly...)
}
