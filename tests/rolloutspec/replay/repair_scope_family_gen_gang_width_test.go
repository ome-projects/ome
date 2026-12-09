// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The wide-gang walks of a settled service that loses one pod of gang 0
// to a deletion by hand. Under restart policy None the engine creates
// that one pod again and records no RestartTriggered. Under
// RecreateInstanceOnPodRestart it creates every pod of the gang again and
// records RestartTriggered and RestartCompleted. No pod of another gang
// is created or deleted.
//
// Each deletion is walked twice. In the first walk the pod is gone before
// a pass lists it. In the second the pod stays listed while it stops, and
// one pass lists it stopped. Under policy None the engine then records
// TerminalPodRecycled and writes retryCount=1 on the gang's row, and it
// creates that one pod again once the stopped pod is gone. Under
// RecreateInstanceOnPodRestart it starts the rebuild in that pass.
var repairScopesGenGangWidth = []repairScope{
	{scenario: "two-gangs-of-eight-leader-deleted-at-rest-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-eight-leader-deleted-at-rest-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-eight-worker-deleted-at-rest-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-eight-worker-deleted-at-rest-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-eight-leader-deleted-at-rest-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-eight-leader-deleted-at-rest-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-eight-worker-deleted-at-rest-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-eight-worker-deleted-at-rest-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-sixteen-leader-deleted-at-rest-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-sixteen-leader-deleted-at-rest-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-sixteen-worker-deleted-at-rest-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-sixteen-worker-deleted-at-rest-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-sixteen-leader-deleted-at-rest-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-sixteen-leader-deleted-at-rest-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-sixteen-worker-deleted-at-rest-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-sixteen-worker-deleted-at-rest-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
}

// The second walks under restart policy None: the pod is listed stopped
// before it is gone.
var repairScopesGenGangWidthSeenStoppedNone = []repairScope{
	{scenario: "two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
		deleted: "leader", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
		deleted: "worker", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-none",
		deleted: "leader", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-none",
		deleted: "worker", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
		deleted: "leader", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
		deleted: "worker", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none",
		deleted: "leader", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
	{scenario: "one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none",
		deleted: "worker", owes: []string{"TerminalPodRecycled"},
		forbids: []string{"RestartTriggered"}},
}

// The second walks under RecreateInstanceOnPodRestart.
var repairScopesGenGangWidthSeenStoppedRecreate = []repairScope{
	{scenario: "two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
}

func init() {
	repairScopes = append(repairScopes, repairScopesGenGangWidth...)
	repairScopes = append(repairScopes, repairScopesGenGangWidthSeenStoppedNone...)
	repairScopes = append(repairScopes, repairScopesGenGangWidthSeenStoppedRecreate...)
}
