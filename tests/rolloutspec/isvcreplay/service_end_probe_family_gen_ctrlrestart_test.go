// The gen-ctrlrestart family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The gen-ctrlrestart family's rows of the settled-end table: a prefill/decode
// pair behind two routers in one rollingUpdate group, both sides pushed, the
// manager pod deleted once before batch 1 starts or as batch 1 serves; every
// walk completes with each side on version 2 and the run closed.
var settledEndScenariosGenCtrlrestart = []string{
	"prefill-decode-four-four-rolling-surge-manager-restart-before-batch-one",
	"prefill-decode-four-four-rolling-surge-manager-restart-as-batch-one-serves",
	"prefill-decode-four-four-rolling-recreate-manager-restart-before-batch-one",
	"prefill-decode-four-four-rolling-recreate-manager-restart-as-batch-one-serves",
	"prefill-decode-two-two-rolling-surge-manager-restart-before-batch-one",
	"prefill-decode-two-two-rolling-surge-manager-restart-as-batch-one-serves",
	"prefill-decode-two-two-rolling-recreate-manager-restart-before-batch-one",
	"prefill-decode-two-two-rolling-recreate-manager-restart-as-batch-one-serves",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCtrlrestart...)
}
