// The gen-evict family's rows of the table, written from the walks' facts.

package replay_test

// The single-eviction walks: one pod evicted through the Eviction API at
// rest, as the first new pod of a push appears, or as a rollback, a
// strategy switch, a runtime edit or a scale lands, once or twice; every
// walk ends with every row Ready and serving at the count, with no
// operation open and nothing held.
var rollEndScenariosGenEvict = []string{
	"four-instances-pod-evicted-once-at-rest-policy-none",
	"four-instances-pod-evicted-once-at-rest-recreate-on-restart",
	"four-instances-surge-push-new-pod-evicted-as-it-appears-policy-none",
	"four-instances-recreate-push-new-pod-evicted-as-it-appears-policy-none",
	"four-instances-surge-push-new-pod-evicted-as-it-appears-recreate-on-restart",
	"four-instances-recreate-push-new-pod-evicted-as-it-appears-recreate-on-restart",
	"four-instances-rollback-pod-evicted-in-the-same-pass",
	"four-instances-rollback-pod-evicted-in-the-same-pass-and-once-more",
	"four-instances-rollback-pod-evicted-a-pass-later",
	"four-instances-rollback-pod-evicted-a-pass-later-and-once-more",
	"four-instances-switch-to-recreate-pod-evicted-in-the-same-pass",
	"four-instances-switch-to-recreate-pod-evicted-in-the-same-pass-and-last-new-pod",
	"four-instances-switch-to-recreate-pod-evicted-a-pass-later",
	"four-instances-switch-to-recreate-pod-evicted-a-pass-later-and-last-new-pod",
	"four-instances-runtime-edit-pod-evicted-in-the-same-pass",
	"four-instances-runtime-edit-pod-evicted-in-the-same-pass-and-once-more",
	"four-instances-runtime-edit-pod-evicted-a-pass-later",
	"four-instances-runtime-edit-pod-evicted-a-pass-later-and-once-more",
	"four-instances-scale-to-three-pod-evicted-in-the-same-pass",
	"four-instances-scale-to-three-pod-evicted-in-the-same-pass-and-once-more",
	"four-instances-scale-to-three-pod-evicted-a-pass-later",
	"four-instances-scale-to-three-pod-evicted-a-pass-later-and-once-more",
	"four-instances-scale-to-five-pod-evicted-in-the-same-pass",
	"four-instances-scale-to-five-pod-evicted-a-pass-later",
	"four-instances-switch-to-recreate-last-pod-evicted-as-it-starts",
	"four-instances-switch-to-recreate-last-pod-evicted-as-it-starts-and-once-more",
	"four-instances-switch-to-recreate-pod-evicted-again-between-two-recreations",
	"four-instances-switch-to-recreate-pod-evicted-between-two-recreations",
	"four-instances-scale-to-five-pod-evicted-after-the-new-instance-serves",
	"two-gangs-leader-evicted-once-at-rest-policy-none",
	"two-gangs-worker-evicted-once-at-rest-policy-none",
	"two-gangs-leader-evicted-once-at-rest-recreate-on-restart",
	"two-gangs-worker-evicted-once-at-rest-recreate-on-restart",
	"two-gangs-surge-push-leader-evicted-as-the-new-gang-appears-policy-none",
	"two-gangs-recreate-push-new-leader-evicted-as-it-appears-policy-none",
	"two-gangs-surge-push-leader-evicted-as-the-new-gang-appears-recreate-on-restart",
	"two-gangs-recreate-push-new-leader-evicted-as-it-appears-recreate-on-restart",
	"two-gangs-rollback-leader-evicted-in-the-same-pass",
	"two-gangs-rollback-leader-evicted-in-the-same-pass-and-once-more",
	"two-gangs-rollback-leader-evicted-a-pass-later",
	"two-gangs-rollback-leader-evicted-a-pass-later-and-once-more",
	"two-gangs-switch-to-recreate-leader-evicted-in-the-same-pass",
	"two-gangs-switch-to-recreate-leader-evicted-in-the-same-pass-and-at-the-end",
	"two-gangs-switch-to-recreate-leader-evicted-a-pass-later",
	"two-gangs-switch-to-recreate-leader-evicted-a-pass-later-and-at-the-end",
	"two-gangs-runtime-edit-leader-evicted-in-the-same-pass",
	"two-gangs-runtime-edit-leader-evicted-in-the-same-pass-and-once-more",
	"two-gangs-runtime-edit-leader-evicted-a-pass-later",
	"two-gangs-runtime-edit-leader-evicted-a-pass-later-and-once-more",
	"two-gangs-scale-to-one-leader-evicted-in-the-same-pass",
	"two-gangs-scale-to-one-leader-evicted-in-the-same-pass-and-once-more",
	"two-gangs-scale-to-one-leader-evicted-a-pass-later",
	"two-gangs-scale-to-one-leader-evicted-a-pass-later-and-once-more",
	"two-gangs-scale-to-three-leader-evicted-in-the-same-pass",
	"two-gangs-scale-to-three-leader-evicted-a-pass-later",
	"two-gangs-switch-to-recreate-leader-evicted-after-the-roll",
	"two-gangs-switch-to-recreate-leader-evicted-after-the-roll-and-once-more",
	"two-gangs-scale-to-three-leader-evicted-after-the-new-gang-serves",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenEvict...)
}
