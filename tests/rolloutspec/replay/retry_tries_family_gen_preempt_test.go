// The gen-preempt family's rows of the table, written from the walks' facts.

package replay_test

// The Instance walks of the family that roll, read for their tries: how
// often one Instance starts toward one version.
// Each declares a retry budget of three, and none starts more than twice.
//
// The scheduler preempts the first new pod of Instance 0 before it serves,
// and the engine builds that pod again inside the same update. So Instance
// 0 starts toward the pushed version twice: once with the pod the
// scheduler took, once with its rebuild. No other Instance starts twice.
var retryTryReadingsGenPreemptNewPodBuiltTwice = []retryTryReading{
	{scenario: "four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-none", most: 2},
	{scenario: "four-instances-recreate-push-new-pod-preempted-nodes-reopen-policy-recreate", most: 2},
	{scenario: "four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-none", most: 2},
	{scenario: "four-instances-recreate-push-new-pod-preempted-nodes-stay-closed-policy-recreate", most: 2},
	{scenario: "four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-none", most: 2},
	{scenario: "four-instances-recreate-push-new-pod-preempted-seen-stopped-policy-recreate", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-none", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-nodes-reopen-policy-recreate", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-none", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-nodes-stay-closed-policy-recreate", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-seen-stopped-policy-none", most: 2},
	{scenario: "four-instances-surge-push-new-pod-preempted-seen-stopped-policy-recreate", most: 2},
	{scenario: "four-instances-switch-to-recreate-new-pod-preempted-nodes-reopen", most: 2},
	{scenario: "four-instances-switch-to-recreate-new-pod-preempted-seen-stopped", most: 2},
}

// Two gangs roll by surge, and each replacement gang is built at a spare
// index. Index 0 opens two update operations toward the pushed version:
// one for the old gang 0 that the surge replaces, and one for the
// replacement of gang 1, which the surge builds at index 0. The count is
// the same with no preemption: here the scheduler takes an old leader or
// no pod of the engine, and neither adds a try.
var retryTryReadingsGenPreemptGangSurge = []retryTryReading{
	{scenario: "two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-none", most: 2},
	{scenario: "two-gangs-surge-push-nodes-close-mid-roll-reopen-policy-recreate", most: 2},
	{scenario: "two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-none", most: 2},
	{scenario: "two-gangs-surge-push-nodes-close-mid-roll-stay-closed-policy-recreate", most: 2},
	{scenario: "two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-none", most: 2},
	{scenario: "two-gangs-surge-push-old-leader-preempted-nodes-reopen-policy-recreate", most: 2},
	{scenario: "two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-none", most: 2},
	{scenario: "two-gangs-surge-push-old-leader-preempted-nodes-stay-closed-policy-recreate", most: 2},
}

// These walks read one. Under RecreatePod the preempted new leader is
// built again beside its worker, which still stands on the pushed
// version, so the rebuild joins the gang's one try. Where the nodes close
// in the middle of a gang's RecreatePod roll, the scheduler takes no pod
// of the engine. In a rollback the preempted pod is an old one, and its
// rebuild runs the version its row already runs: a repair, not a try.
var retryTryReadingsGenPreemptOneTry = []retryTryReading{
	{scenario: "four-instances-rollback-old-pod-preempted-nodes-reopen", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-none", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-nodes-reopen-policy-recreate", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-none", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-nodes-stay-closed-policy-recreate", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-none", most: 1},
	{scenario: "two-gangs-recreate-push-new-leader-preempted-seen-stopped-policy-recreate", most: 1},
	{scenario: "two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-none", most: 1},
	{scenario: "two-gangs-recreate-push-nodes-close-mid-roll-reopen-policy-recreate", most: 1},
	{scenario: "two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-none", most: 1},
	{scenario: "two-gangs-recreate-push-nodes-close-mid-roll-stay-closed-policy-recreate", most: 1},
	{scenario: "two-gangs-rollback-old-leader-preempted-nodes-reopen", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenPreemptNewPodBuiltTwice...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenPreemptGangSurge...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenPreemptOneTry...)
}
