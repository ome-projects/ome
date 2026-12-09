// The gen-two-faults family's rows of the table, written from the walks' facts.

package isvcreplay_test

// The two-fault walks of the service lane: four prefill and four decode
// single pods beside two routers, both sides pushed under one rollingUpdate
// group, plain or keeping the ratio, with the pair of faults the service
// lane can stage. Every one settles with both sides on version 2, the run
// closed and the routers untouched.
var settledEndScenariosGenTwoFaults = []string{
	"prefill-decode-four-four-ratio-in-place-crash-manager-restart-at-first-new-pod",
	"prefill-decode-four-four-ratio-in-place-crash-manager-restart-at-last-instance",
	"prefill-decode-four-four-ratio-in-place-crash-node-lost-at-first-new-pod",
	"prefill-decode-four-four-ratio-in-place-writer-config-key-at-first-new-pod",
	"prefill-decode-four-four-ratio-in-place-writer-config-key-at-last-instance",
	"prefill-decode-four-four-ratio-recreate-crash-manager-restart-at-first-drain",
	"prefill-decode-four-four-ratio-recreate-crash-node-lost-at-first-drain",
	"prefill-decode-four-four-ratio-recreate-crash-node-lost-at-last-instance",
	"prefill-decode-four-four-ratio-recreate-crash-node-lost-before-push",
	"prefill-decode-four-four-ratio-recreate-podkill-webhook-at-first-drain",
	"prefill-decode-four-four-ratio-recreate-podkill-webhook-at-first-new-pod",
	"prefill-decode-four-four-ratio-recreate-podkill-webhook-at-last-instance",
	"prefill-decode-four-four-ratio-recreate-preempt-readiness-at-first-drain",
	"prefill-decode-four-four-ratio-recreate-preempt-readiness-at-first-new-pod",
	"prefill-decode-four-four-ratio-recreate-pull-failure-quota-before-push",
	"prefill-decode-four-four-ratio-recreate-writer-config-key-at-first-drain",
	"prefill-decode-four-four-ratio-recreate-writer-config-key-before-push",
	"prefill-decode-four-four-ratio-surge-crash-manager-restart-at-first-new-pod",
	"prefill-decode-four-four-ratio-surge-crash-manager-restart-at-last-instance",
	"prefill-decode-four-four-ratio-surge-crash-node-lost-at-first-new-pod",
	"prefill-decode-four-four-ratio-surge-writer-config-key-at-first-new-pod",
	"prefill-decode-four-four-ratio-surge-writer-config-key-at-last-instance",
	"prefill-decode-four-four-rolling-in-place-crash-node-lost-at-last-instance",
	"prefill-decode-four-four-rolling-in-place-crash-node-lost-before-push",
	"prefill-decode-four-four-rolling-in-place-writer-config-key-before-push",
	"prefill-decode-four-four-rolling-recreate-crash-manager-restart-at-first-new-pod",
	"prefill-decode-four-four-rolling-recreate-crash-manager-restart-at-last-instance",
	"prefill-decode-four-four-rolling-recreate-crash-node-lost-at-first-new-pod",
	"prefill-decode-four-four-rolling-recreate-writer-config-key-at-first-new-pod",
	"prefill-decode-four-four-rolling-recreate-writer-config-key-at-last-instance",
	"prefill-decode-four-four-rolling-surge-crash-manager-restart-at-first-drain",
	"prefill-decode-four-four-rolling-surge-crash-node-lost-at-first-drain",
	"prefill-decode-four-four-rolling-surge-crash-node-lost-at-last-instance",
	"prefill-decode-four-four-rolling-surge-crash-node-lost-before-push",
	"prefill-decode-four-four-rolling-surge-podkill-webhook-at-first-drain",
	"prefill-decode-four-four-rolling-surge-podkill-webhook-at-first-new-pod",
	"prefill-decode-four-four-rolling-surge-podkill-webhook-at-last-instance",
	"prefill-decode-four-four-rolling-surge-preempt-readiness-at-first-drain",
	"prefill-decode-four-four-rolling-surge-preempt-readiness-at-first-new-pod",
	"prefill-decode-four-four-rolling-surge-preempt-readiness-at-last-instance",
	"prefill-decode-four-four-rolling-surge-preempt-readiness-before-push",
	"prefill-decode-four-four-rolling-surge-pull-failure-quota-before-push",
	"prefill-decode-four-four-rolling-surge-writer-config-key-at-first-drain",
	"prefill-decode-four-four-rolling-surge-writer-config-key-before-push",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenTwoFaults...)
}
