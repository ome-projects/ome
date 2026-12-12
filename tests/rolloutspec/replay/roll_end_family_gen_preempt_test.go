// The gen-preempt family's rows of the table, written from the walks' facts.

package replay_test

// The preemption walks whose nodes open again twenty seconds after the
// wait first shows: the pod that waited is placed, the operation plays to
// its end, and every row ends Ready and serving at the count with no
// operation open and nothing held.
var rollEndScenariosGenPreempt = []string{
	"four-instances-pod-preempted-at-rest-nodes-reopen-policy-none",
	"four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-none",
	"four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-none",
	"four-instances-pod-preempted-at-rest-nodes-reopen-policy-recreate",
	"four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-recreate",
	"four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-recreate",
	"four-instances-rollback-old-pod-preempted-nodes-reopen",
	"four-instances-switch-to-recreate-new-pod-preempted-nodes-reopen",
	"four-instances-runtime-edit-new-pod-preempted-nodes-reopen",
	"four-instances-scale-to-three-pod-preempted-nodes-reopen",
	"four-instances-scale-to-five-pod-preempted-nodes-reopen",
	"two-gangs-leader-preempted-at-rest-nodes-reopen-policy-none",
	"two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-none",
	"two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-none",
	"two-gangs-leader-preempted-at-rest-nodes-reopen-policy-recreate",
	"two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-recreate",
	"two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-recreate",
	"two-gangs-rollback-old-leader-preempted-nodes-reopen",
	"two-gangs-switch-to-recreate-new-leader-preempted-nodes-reopen",
	"two-gangs-runtime-edit-new-leader-preempted-nodes-reopen",
	"two-gangs-scale-to-one-leader-preempted-nodes-reopen",
	"two-gangs-scale-to-three-leader-preempted-nodes-reopen",
	"two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-none",
	"two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-none",
	"two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-recreate",
	"two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-recreate",
	"four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-none",
	"four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-recreate",
	"four-instances-surge-push-new-pod-preempted-seen-stopped-policy-none",
	"four-instances-surge-push-new-pod-preempted-seen-stopped-policy-recreate",
	"two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-none",
	"two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-recreate",
	"four-instances-switch-to-recreate-new-pod-preempted-seen-stopped",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenPreempt...)
}
