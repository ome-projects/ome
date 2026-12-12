package isvcreplay_test

// The gen-preempt family's rows of the settled-end table: the walks in
// which the nodes open again twenty seconds after the wait first showed.
// The pod that waited is placed, and every walk ends with each Component
// at its count, every row Ready on the revision the operator left it on
// and nothing held.
var settledEndScenariosGenPreempt = []string{
	"four-engines-two-routers-no-group-recreate-new-pod-preempted-reopen",
	"four-engines-two-routers-no-group-rollback-old-pod-preempted-reopen",
	"four-engines-two-routers-no-group-scale-down-pod-preempted-reopen",
	"four-engines-two-routers-no-group-scale-up-pod-preempted-reopen",
	"four-engines-two-routers-no-group-settled-pod-preempted-reopen",
	"four-engines-two-routers-no-group-surge-new-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-recreate-new-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-rollback-old-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-scale-down-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-scale-up-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-settled-pod-preempted-reopen",
	"prefill-decode-four-four-two-routers-no-group-surge-new-pod-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-recreate-decoder-preempted-open-soon",
	"prefill-decode-two-two-two-routers-no-group-recreate-decoder-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-rollback-old-pod-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-scale-down-pod-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-scale-up-pod-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-settled-pod-preempted-reopen",
	"prefill-decode-two-two-two-routers-no-group-surge-decoder-preempted-open-soon",
	"prefill-decode-two-two-two-routers-no-group-surge-decoder-preempted-reopen",
	"two-engines-two-routers-no-group-recreate-new-pod-preempted-reopen",
	"two-engines-two-routers-no-group-rollback-old-pod-preempted-reopen",
	"two-engines-two-routers-no-group-scale-down-pod-preempted-reopen",
	"two-engines-two-routers-no-group-scale-up-pod-preempted-reopen",
	"two-engines-two-routers-no-group-settled-pod-preempted-reopen",
	"two-engines-two-routers-no-group-surge-old-pod-preempted-reopen",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenPreempt...)
}
