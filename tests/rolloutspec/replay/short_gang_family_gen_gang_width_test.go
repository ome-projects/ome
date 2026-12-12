// The gen-gang-width family's rows of the table, written from the walks' facts.

package replay_test

// The walks of a member deleted at rest, read for what the row of the
// short gang publishes. Gang 0 loses the member in each. In these the
// pod is gone before a pass lists it.
var shortGangScenariosGenGangWidth = []shortGang{
	{"two-gangs-of-eight-leader-deleted-at-rest-policy-none", 0},
	{"two-gangs-of-eight-leader-deleted-at-rest-policy-recreate", 0},
	{"two-gangs-of-eight-worker-deleted-at-rest-policy-none", 0},
	{"two-gangs-of-eight-worker-deleted-at-rest-policy-recreate", 0},
	{"one-gang-of-eight-leader-deleted-at-rest-policy-none", 0},
	{"one-gang-of-eight-leader-deleted-at-rest-policy-recreate", 0},
	{"one-gang-of-eight-worker-deleted-at-rest-policy-none", 0},
	{"one-gang-of-eight-worker-deleted-at-rest-policy-recreate", 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-policy-none", 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-policy-recreate", 0},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-policy-none", 0},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-policy-recreate", 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-policy-none", 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-policy-recreate", 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-policy-none", 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-policy-recreate", 0},
}

// The same deletions with the pod listed for two passes while it is
// being deleted, and for one pass stopped. On those two passes the pod
// keeps its Ready condition, and the row leaves it out all the same.
var shortGangScenariosGenGangWidthSeenStopped = []shortGang{
	{"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-none", 0},
	{"two-gangs-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-none", 0},
	{"two-gangs-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-none", 0},
	{"one-gang-of-eight-leader-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-none", 0},
	{"one-gang-of-eight-worker-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none", 0},
	{"two-gangs-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none", 0},
	{"two-gangs-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-none", 0},
	{"one-gang-of-sixteen-leader-deleted-at-rest-seen-stopped-policy-recreate", 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-none", 0},
	{"one-gang-of-sixteen-worker-deleted-at-rest-seen-stopped-policy-recreate", 0},
}

// A push with the first new pod of one runner deleted by hand on gang 0,
// read for what the row of the short gang publishes. Gang 0 loses the
// member in each, gone before a pass lists it or listed while it stops.
var shortGangScenariosGenGangWidthRotatingLosses = []shortGang{
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-none", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-none", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", 0},
	{"gen-gang-width-three-gangs-of-eight-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-none", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-none", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-leader-lost-at-first-new-pod-seen-stopped-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-none", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-policy-recreate", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-none", 0},
	{"gen-gang-width-three-gangs-of-sixteen-recreate-worker-lost-at-first-new-pod-seen-stopped-policy-recreate", 0},
}

func init() {
	shortGangScenarios = append(shortGangScenarios, shortGangScenariosGenGangWidth...)
	shortGangScenarios = append(shortGangScenarios, shortGangScenariosGenGangWidthSeenStopped...)
	shortGangScenarios = append(shortGangScenarios, shortGangScenariosGenGangWidthRotatingLosses...)
}
