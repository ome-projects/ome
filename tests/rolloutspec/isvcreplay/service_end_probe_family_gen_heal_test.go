// The gen-heal family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The missing-key walks of the family: engines alone under a rolling group,
// a prefill/decode pair beside two routers with and without a group, and
// engines beside two routers. Each removes the key of the highest engine
// Instance at rest and puts it back. Every one settles on version 1 with no
// run ever opened and a group, where one is declared, Idle.
var settledEndScenariosKeyPutBack = []string{
	"four-engines-grouped-key-back-same-pod-serves",
	"four-engines-grouped-key-back-rebuilt-pod-serves",
	"four-engines-grouped-key-back-pod-serves-then-rebuilt",
	"four-engines-grouped-key-away-rebuilt-late-failed",
	"four-engines-grouped-key-away-rebuilt-at-once-failed",
	"two-engines-grouped-key-back-same-pod-serves",
	"two-engines-grouped-key-back-rebuilt-pod-serves",
	"two-engines-grouped-key-back-pod-serves-then-rebuilt",
	"two-engines-grouped-key-away-rebuilt-late-failed",
	"two-engines-grouped-key-away-rebuilt-at-once-failed",
	"prefill-decode-router-four-four-two-no-group-key-back-same-pod-serves",
	"prefill-decode-router-four-four-two-no-group-key-back-rebuilt-pod-serves",
	"prefill-decode-router-four-four-two-no-group-key-back-pod-serves-then-rebuilt",
	"prefill-decode-router-four-four-two-no-group-key-away-rebuilt-late-failed",
	"prefill-decode-router-four-four-two-no-group-key-away-rebuilt-at-once-failed",
	"prefill-decode-router-four-four-two-grouped-key-back-same-pod-serves",
	"prefill-decode-router-four-four-two-grouped-key-back-rebuilt-pod-serves",
	"prefill-decode-router-four-four-two-grouped-key-back-pod-serves-then-rebuilt",
	"prefill-decode-router-four-four-two-grouped-key-away-rebuilt-late-failed",
	"prefill-decode-router-four-four-two-grouped-key-away-rebuilt-at-once-failed",
	"prefill-decode-router-two-two-two-no-group-key-back-same-pod-serves",
	"prefill-decode-router-two-two-two-no-group-key-back-rebuilt-pod-serves",
	"prefill-decode-router-two-two-two-no-group-key-back-pod-serves-then-rebuilt",
	"prefill-decode-router-two-two-two-no-group-key-away-rebuilt-late-failed",
	"prefill-decode-router-two-two-two-no-group-key-away-rebuilt-at-once-failed",
	"prefill-decode-router-two-two-two-grouped-key-back-same-pod-serves",
	"prefill-decode-router-two-two-two-grouped-key-back-rebuilt-pod-serves",
	"prefill-decode-router-two-two-two-grouped-key-back-pod-serves-then-rebuilt",
	"prefill-decode-router-two-two-two-grouped-key-away-rebuilt-late-failed",
	"prefill-decode-router-two-two-two-grouped-key-away-rebuilt-at-once-failed",
	"four-engines-two-routers-no-group-key-back-same-pod-serves",
	"four-engines-two-routers-no-group-key-back-rebuilt-pod-serves",
	"two-engines-two-routers-no-group-key-back-same-pod-serves",
	"two-engines-two-routers-no-group-key-back-rebuilt-pod-serves",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosKeyPutBack...)
}
