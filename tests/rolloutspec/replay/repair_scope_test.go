package replay_test

import (
	"context"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// repairScope is what one walk's golden shows of a pod deleted by hand on
// a settled service: the pod that went (the Instance's one pod, a gang's
// leader or its first worker), whether the engine created the whole
// Instance again (RecreateInstanceOnPodRestart) or that pod alone (restart
// policy None), the tick whose pause change released the repair when a
// pause held it (zero when nothing held it), whether the Component is
// still paused at the end, and the events the golden owes and forbids.
type repairScope struct {
	scenario      string
	deleted       string
	wholeInstance bool
	releasedAt    int
	pausedAtEnd   bool
	owes          []string
	forbids       []string
}

// repairScopes are the walks of the settled service that loses one pod to
// a deletion by hand, under each update strategy (which a repair never
// consults), each restart policy and each pause. Under restart policy None
// the Create pass puts the one pod back; under RecreateInstanceOnPodRestart
// the restart pass rebuilds the whole Instance and the golden records
// RestartTriggered and RestartCompleted. A plain pause holds the Create
// pass and not the repairs, so a pod under policy None comes back only
// at the unpause while an Instance under the rebuild policy is rebuilt
// with the pause still set; the deeper pause holds the repairs too, until
// it is made a plain pause, and the Instance is rebuilt without the pause
// ever being cleared. No pod of any other Instance is created or deleted.
var repairScopes = []repairScope{
	{scenario: "four-instances-on-the-in-place-strategy-settled-pod-deleted-by-hand-under-restart-policy-none",
		deleted: "pod",
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-in-place-strategy-settled-pod-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "pod", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-in-place-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy",
		deleted: "pod", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-in-place-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "pod", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-in-place-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "pod", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-in-place-only-strategy-settled-pod-deleted-by-hand-under-restart-policy-none",
		deleted: "pod",
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-in-place-only-strategy-settled-pod-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "pod", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-in-place-only-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy",
		deleted: "pod", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-in-place-only-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "pod", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-in-place-only-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "pod", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-recreate-strategy-settled-pod-deleted-by-hand-under-restart-policy-none",
		deleted: "pod",
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-recreate-strategy-settled-pod-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "pod", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-recreate-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy",
		deleted: "pod", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-recreate-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "pod", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-recreate-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "pod", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-surge-strategy-settled-pod-deleted-by-hand-under-restart-policy-none",
		deleted: "pod",
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-surge-strategy-settled-pod-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "pod", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "four-instances-on-the-surge-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy",
		deleted: "pod", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-surge-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "pod", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "four-instances-on-the-surge-strategy-settled-pod-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "pod", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-two-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-in-place-only-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-recreate-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-leader-deleted-by-hand-under-restart-policy-none",
		deleted: "leader",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-worker-deleted-by-hand-under-restart-policy-none",
		deleted: "worker",
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-leader-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "leader", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-worker-deleted-by-hand-under-restart-policy-none-while-paused-put-back-at-the-unpause",
		deleted: "worker", releasedAt: 5,
		forbids: []string{"RestartTriggered"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy",
		deleted: "leader", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy",
		deleted: "worker", wholeInstance: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "leader", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-while-paused",
		deleted: "worker", wholeInstance: true, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-leader-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "leader", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
	{scenario: "two-gangs-of-three-on-the-surge-strategy-settled-worker-deleted-by-hand-under-recreate-instance-policy-held-by-the-deeper-pause-rebuilt-once-it-is-a-plain-pause",
		deleted: "worker", wholeInstance: true, releasedAt: 5, pausedAtEnd: true,
		owes: []string{"RestartTriggered", "RestartCompleted"}},
}

// TestRepairRebuildsOnlyThePolicysScope runs each walk with the observer
// on and reads every tick: the pods the engine creates and deletes all
// belong to the Instance that lost its pod, none is created while a pause
// holds the repair, the created set is exactly the policy's scope, each
// name once, and at the end every row is Ready at its pod count with no
// operation open, no retry record is written, the pause reads as the walk
// leaves it, the pods of every other Instance are the ones the walk began
// with, and the golden records the owed events and none of the forbidden.
func TestRepairRebuildsOnlyThePolicysScope(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range repairScopes {
		scenario, ok := byName[tc.scenario]
		if !ok {
			t.Fatalf("scenario %s not found", tc.scenario)
		}
		t.Run(tc.scenario, func(t *testing.T) {
			t.Parallel()
			checkRepairScope(t, scenario, tc)
		})
	}
}

// checkRepairScope runs one walk and holds its pod writes, its last tick
// and its events to the reading.
func checkRepairScope(t *testing.T, scenario *replay.Scenario, want repairScope) {
	t.Helper()
	var first, last replay.TickView
	seen := false
	writes := &repairWrites{created: map[string]int{}}
	observe := func(view replay.TickView) {
		if !seen {
			first, seen = view, true
		}
		last = view
		writes.read(t, view, instanceZeroPrefix(first), want.releasedAt)
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if len(writes.outside) > 0 {
		t.Errorf("pods of other Instances created or deleted: %s", strings.Join(writes.outside, ", "))
	}
	wantCreated := scopeOf(first, want)
	gotCreated := make([]string, 0, len(writes.created))
	for name, n := range writes.created {
		if n != 1 {
			t.Errorf("%s created %d times, want once", name, n)
		}
		gotCreated = append(gotCreated, name)
	}
	sort.Strings(gotCreated)
	if strings.Join(gotCreated, " ") != strings.Join(wantCreated, " ") {
		t.Errorf("created %v, want the policy's scope %v", gotCreated, wantCreated)
	}
	checkRepairEnd(t, first, last, want)
	recorded := goldenEventReasons(trace)
	for _, term := range want.owes {
		if !recorded[term] {
			t.Errorf("no %s event is recorded; the golden records %s", term, strings.Join(sortedReasons(recorded), ", "))
		}
	}
	for _, term := range want.forbids {
		if recorded[term] {
			t.Errorf("%s is recorded where the reading forbids it", term)
		}
	}
}

// repairWrites are the pod creates and deletes a walk's passes made: how
// many times each pod was created, and the pods written that belong to
// another Instance than the one that lost its pod.
type repairWrites struct {
	created map[string]int
	outside []string
}

// read takes one tick's pod writes: a create or delete of a pod outside
// Instance 0 is noted, and a create before the tick that released the
// repair is a repair that ran while a pause held it.
func (w *repairWrites) read(t *testing.T, view replay.TickView, prefix string, releasedAt int) {
	t.Helper()
	for _, write := range view.PodWrites {
		if write.Verb != "create" && write.Verb != "delete" {
			continue
		}
		if !strings.HasPrefix(write.Pod.Name, prefix) {
			w.outside = append(w.outside, write.Pod.Name)
		}
		if write.Verb != "create" {
			continue
		}
		w.created[write.Pod.Name]++
		if releasedAt > 0 && view.Tick < releasedAt {
			t.Errorf("tick %d: %s created while the pause still held the repair (released at tick %d)", view.Tick, write.Pod.Name, releasedAt)
		}
	}
}

// checkRepairEnd holds the last tick: every row Ready at its pod count
// with no operation open, no retry record, the pause as the walk leaves
// it, and every other Instance's pods the ones the walk began with.
func checkRepairEnd(t *testing.T, first, last replay.TickView, want repairScope) {
	t.Helper()
	podsPerInstance := last.Spec.PodsPerInstance
	for _, row := range last.Rows {
		if row.Phase != types.InstancePhaseReady || row.Operation != nil || row.PodCount != podsPerInstance || row.ServingPodCount != podsPerInstance {
			t.Errorf("tick %d: row %d reads phase=%s op=%+v pods=%d serving=%d, want Ready with no operation and %d of each", last.Tick, row.Index, row.Phase, row.Operation, row.PodCount, row.ServingPodCount, podsPerInstance)
		}
	}
	if len(last.RetryBlocks) != 0 {
		t.Errorf("tick %d: %d retry record(s) written, want none: a deletion by hand is counted against no revision", last.Tick, len(last.RetryBlocks))
	}
	if last.Spec.Paused != want.pausedAtEnd {
		t.Errorf("tick %d: paused=%v at the end, want %v", last.Tick, last.Spec.Paused, want.pausedAtEnd)
	}
	for index, pods := range first.Pods {
		if index == 0 {
			continue
		}
		if before, after := podNames(pods), podNames(last.Pods[index]); before != after {
			t.Errorf("Instance %d began with %s and ends with %s; a repair of Instance 0 moves no other Instance", index, before, after)
		}
	}
}

// instanceZeroPrefix is the name prefix of every pod of Instance 0, read
// off the pods the walk begins with.
func instanceZeroPrefix(first replay.TickView) string {
	name := first.Pods[0][0].Name
	return name[:strings.LastIndex(name, "-0-")+3]
}

// scopeOf lists, sorted, the pods the policy creates again: every pod of
// Instance 0 under RecreateInstanceOnPodRestart, else the deleted one alone.
func scopeOf(first replay.TickView, want repairScope) []string {
	var out []string
	for _, pod := range first.Pods[0] {
		switch {
		case want.wholeInstance,
			want.deleted == "pod",
			want.deleted == "leader" && strings.Contains(pod.Name, "-leader-"),
			want.deleted == "worker" && strings.HasSuffix(pod.Name, "-worker-0"):
			out = append(out, pod.Name)
		}
	}
	sort.Strings(out)
	return out
}

// podNames joins an Instance's pod names, sorted.
func podNames(pods []*corev1.Pod) string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	sort.Strings(names)
	return strings.Join(names, " ")
}
