// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The wide-gang walks of the Instance lane. A push ends with every gang
// on the pushed version. A push set back ends with every gang on the
// starting version. A scale ends at the new count, and a gang that lost
// a member ends whole on the version it ran, whichever way the deleted
// pod left.
var rollEndScenariosGenGangWidth = []string{
	"two-gangs-of-eight-surge-push-one-gang-at-a-time",
	"three-gangs-of-eight-surge-push-one-gang-at-a-time",
	"two-gangs-of-eight-recreate-push-one-gang-at-a-time",
	"three-gangs-of-eight-recreate-push-one-gang-at-a-time",
	"two-gangs-of-eight-in-place-push-one-gang-at-a-time",
	"three-gangs-of-eight-in-place-push-one-gang-at-a-time",
	"two-gangs-of-eight-leader-deleted-at-rest-policy-none",
	"two-gangs-of-eight-leader-deleted-at-rest-policy-recreate",
	"two-gangs-of-eight-worker-deleted-at-rest-policy-none",
	"two-gangs-of-eight-worker-deleted-at-rest-policy-recreate",
	"three-gangs-of-eight-scaled-down-to-two-under-surge",
	"three-gangs-of-eight-scaled-down-to-two-under-recreate",
	"two-gangs-of-eight-scaled-up-to-three-under-surge",
	"two-gangs-of-eight-scaled-up-to-three-under-recreate",
	"two-gangs-of-eight-surge-push-set-back-at-the-first-new-pod",
	"two-gangs-of-eight-recreate-push-set-back-at-the-first-new-pod",
	"one-gang-of-eight-recreate-push-one-gang-at-a-time",
	"one-gang-of-eight-in-place-push-one-gang-at-a-time",
	"one-gang-of-eight-leader-deleted-at-rest-policy-none",
	"one-gang-of-eight-leader-deleted-at-rest-policy-recreate",
	"one-gang-of-eight-worker-deleted-at-rest-policy-none",
	"one-gang-of-eight-worker-deleted-at-rest-policy-recreate",
	"one-gang-of-eight-recreate-push-set-back-at-the-first-new-pod",
	"two-gangs-of-sixteen-surge-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-surge-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-recreate-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-recreate-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-in-place-push-one-gang-at-a-time",
	"three-gangs-of-sixteen-in-place-push-one-gang-at-a-time",
	"two-gangs-of-sixteen-leader-deleted-at-rest-policy-none",
	"two-gangs-of-sixteen-leader-deleted-at-rest-policy-recreate",
	"two-gangs-of-sixteen-worker-deleted-at-rest-policy-none",
	"two-gangs-of-sixteen-worker-deleted-at-rest-policy-recreate",
	"three-gangs-of-sixteen-scaled-down-to-two-under-surge",
	"three-gangs-of-sixteen-scaled-down-to-two-under-recreate",
	"two-gangs-of-sixteen-scaled-up-to-three-under-surge",
	"two-gangs-of-sixteen-scaled-up-to-three-under-recreate",
	"two-gangs-of-sixteen-surge-push-set-back-at-the-first-new-pod",
	"two-gangs-of-sixteen-recreate-push-set-back-at-the-first-new-pod",
	"one-gang-of-sixteen-recreate-push-one-gang-at-a-time",
	"one-gang-of-sixteen-in-place-push-one-gang-at-a-time",
	"one-gang-of-sixteen-leader-deleted-at-rest-policy-none",
	"one-gang-of-sixteen-leader-deleted-at-rest-policy-recreate",
	"one-gang-of-sixteen-worker-deleted-at-rest-policy-none",
	"one-gang-of-sixteen-worker-deleted-at-rest-policy-recreate",
	"one-gang-of-sixteen-recreate-push-set-back-at-the-first-new-pod",
	"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
	"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
	"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
	"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
}

// A push with the first new pod of one runner deleted by hand on gang 0:
// every gang ends whole on the pushed version.
var rollEndScenariosGenGangWidthRotatingLosses = []string{
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-recreate",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none",
	"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate",
	"gen-gang-width-two-gangs-of-eight-recreate-two-step-timed-canary-completes",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenGangWidth...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenGangWidthRotatingLosses...)
}
