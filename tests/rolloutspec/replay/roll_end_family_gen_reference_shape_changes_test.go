// The gen-reference-shape-changes family's rows of the table, written from the walks' facts.

package replay_test

import (
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// The reference-shape walks of the Instance lane: every one plays to the
// end its header states, read by the roll end probe.
var rollEndScenariosGenReferenceShapeChanges = []string{
	"eight-gangs-recreate-ten-percent-push",
	"eight-gangs-recreate-ten-percent-rollback-at-the-first-new-pod",
	"eight-gangs-recreate-ten-percent-runtime-edit",
	"eight-gangs-recreate-twenty-percent-push",
	"eight-gangs-recreate-twenty-percent-rollback-at-the-first-new-pod",
	"eight-gangs-recreate-twenty-percent-runtime-edit",
	"eight-gangs-surge-ten-percent-push",
	"eight-gangs-surge-ten-percent-rollback-at-the-first-new-pod",
	"eight-gangs-surge-ten-percent-runtime-edit",
	"eleven-gangs-recreate-whole-push",
	"eleven-gangs-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"eleven-gangs-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"eleven-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"eleven-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"eleven-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod",
	"five-gangs-recreate-whole-push",
	"five-gangs-recreate-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"five-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"five-gangs-recreate-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"five-gangs-recreate-whole-runtime-edit",
	"five-gangs-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"five-gangs-recreate-whole-scaled-down-to-four",
	"five-gangs-recreate-whole-scaled-down-to-four-the-manager-restarted-while-settling",
	"five-gangs-recreate-whole-scaled-up-to-six",
	"five-gangs-recreate-whole-scaled-up-to-six-a-node-lost-while-settling",
	"five-routers-surge-ten-percent-five-step-canary",
	"five-routers-surge-ten-percent-five-step-canary-each-new-pod-ready-a-pass-later",
	"forty-engines-recreate-ten-percent-four-step-canary",
	"forty-engines-recreate-ten-percent-four-step-canary-a-crash-at-every-start-before-the-push",
	"forty-engines-recreate-ten-percent-four-step-canary-a-node-lost-under-a-canary-pod-while-the-second-step-serves",
	"forty-engines-recreate-ten-percent-four-step-canary-first-canary-pod-cannot-pull-until-the-image-is-put-back",
	"forty-engines-recreate-ten-percent-four-step-canary-rolled-back-at-the-third-step",
	"forty-engines-recreate-ten-percent-four-step-canary-the-manager-restarted-while-the-second-step-serves",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-deleted-pod-listed-for-a-pass",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-restarted-while-settling",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-restarted-before-rotation-out",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-restarted-before-the-delete",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-back-before-the-pod-is-gone",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-back-after-the-pod-is-gone",
	"forty-engines-recreate-ten-percent-scaled-down-to-thirty-nine-the-manager-restarted-after-the-scale",
	"forty-engines-recreate-ten-percent-scaled-up-to-forty-one",
	"forty-engines-recreate-ten-percent-scaled-up-to-forty-one-the-new-pod-ready-a-pass-later",
	"forty-engines-recreate-ten-percent-scaled-up-to-forty-one-a-node-lost-while-settling",
	"forty-engines-recreate-three-percent-four-step-canary",
	"forty-engines-recreate-three-percent-four-step-canary-a-crash-at-every-start-before-the-push",
	"forty-engines-recreate-three-percent-four-step-canary-a-node-lost-under-a-canary-pod-while-the-second-step-serves",
	"forty-engines-recreate-three-percent-four-step-canary-first-canary-pod-cannot-pull-until-the-image-is-put-back",
	"forty-engines-recreate-three-percent-four-step-canary-rolled-back-at-the-third-step",
	"forty-engines-recreate-three-percent-four-step-canary-the-manager-restarted-while-the-second-step-serves",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-deleted-pod-listed-for-a-pass",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-restarted-while-settling",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-restarted-before-rotation-out",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-restarted-before-the-delete",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-back-before-the-pod-is-gone",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-back-after-the-pod-is-gone",
	"forty-engines-recreate-three-percent-scaled-down-to-thirty-nine-the-manager-restarted-after-the-scale",
	"forty-engines-recreate-three-percent-scaled-up-to-forty-one",
	"forty-engines-recreate-three-percent-scaled-up-to-forty-one-the-new-pod-ready-a-pass-later",
	"forty-engines-recreate-three-percent-scaled-up-to-forty-one-a-node-lost-while-settling",
	"four-gangs-surge-whole-push",
	"four-gangs-surge-whole-rollback-at-the-first-new-pod",
	"four-gangs-surge-whole-runtime-edit",
	"four-routers-surge-ten-percent-five-step-canary",
	"four-routers-surge-ten-percent-five-step-canary-each-new-pod-ready-a-pass-later",
	"one-engine-in-place-a-quarter-push",
	"one-engine-in-place-a-quarter-push-the-manager-restarted-at-the-first-new-pod",
	"one-engine-in-place-a-quarter-rollback-at-the-first-new-pod",
	"one-engine-in-place-a-quarter-rollback-before-the-patched-pod-restarts",
	"one-engine-in-place-a-quarter-rollback-while-the-patched-pod-restarts",
	"one-engine-in-place-a-quarter-runtime-edit",
	"one-engine-in-place-a-quarter-runtime-edit-a-crash-at-every-start-before-the-change",
	"one-engine-in-place-a-quarter-scaled-up-to-two",
	"one-engine-in-place-a-quarter-scaled-up-to-two-the-new-pod-ready-a-pass-later",
	"one-engine-in-place-a-quarter-scaled-up-to-two-a-node-lost-while-settling",
	"one-engine-recreate-a-quarter-push",
	"one-engine-recreate-a-quarter-rollback-at-the-first-new-pod",
	"one-engine-recreate-a-quarter-rollback-from-a-held-push",
	"one-engine-recreate-a-quarter-runtime-edit",
	"one-engine-recreate-a-quarter-runtime-edit-a-crash-at-every-start-before-the-change",
	"one-engine-recreate-a-quarter-scaled-up-to-two",
	"one-engine-recreate-a-quarter-scaled-up-to-two-a-node-lost-while-settling",
	"one-engine-recreate-a-quarter-scaled-up-to-two-the-manager-restarted-while-settling",
	"one-gang-of-three-workers-recreate-a-quarter-push",
	"one-gang-of-three-workers-recreate-a-quarter-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"one-gang-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"one-gang-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"one-gang-of-three-workers-recreate-a-quarter-rollback-before-the-first-new-pod-is-ready",
	"one-gang-of-three-workers-recreate-a-quarter-runtime-edit",
	"one-gang-of-three-workers-recreate-a-quarter-runtime-edit-a-crash-at-every-start-before-the-change",
	"one-gang-of-three-workers-recreate-a-quarter-runtime-edit-the-manager-restarted-at-the-first-new-pod",
	"one-gang-of-three-workers-recreate-a-quarter-scaled-up-to-two",
	"one-gang-of-three-workers-recreate-a-quarter-scaled-up-to-two-the-new-gang-ready-a-pass-later",
	"one-gang-of-three-workers-recreate-a-quarter-scaled-up-to-two-a-node-lost-while-settling",
	"one-gang-recreate-whole-push",
	"one-gang-recreate-whole-push-a-stable-gang-worker-deleted-by-hand-at-the-first-new-pod",
	"one-gang-recreate-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"one-gang-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"one-gang-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"one-gang-recreate-whole-rollback-at-the-first-new-pod",
	"one-gang-recreate-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"one-gang-recreate-whole-rollback-before-the-first-new-pod-is-ready",
	"one-gang-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod",
	"one-gang-recreate-whole-rollback-from-a-held-push",
	"one-gang-recreate-whole-runtime-edit",
	"one-gang-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"one-gang-recreate-whole-runtime-edit-the-manager-restarted-at-the-first-new-pod",
	"one-gang-recreate-whole-scaled-up-to-two",
	"one-gang-recreate-whole-scaled-up-to-two-the-new-gang-ready-a-pass-later",
	"one-gang-recreate-whole-scaled-up-to-two-a-node-lost-while-settling",
	"one-gang-recreate-whole-scaled-up-to-two-the-manager-restarted-while-settling",
	"one-gang-recreate-whole-scaled-up-to-two-the-manager-restarted-between-two-creations",
	"one-gang-recreate-whole-scaled-up-to-two-the-manager-back-with-half-the-gang-ready",
	"one-gang-recreate-whole-scaled-up-to-two-the-manager-back-after-the-gang-is-ready",
	"one-gang-recreate-whole-scaled-up-to-two-the-manager-restarted-after-the-scale",
	"one-router-under-restart-policy-none-surge-a-quarter-with-a-quarter-unavailable-runtime-edit",
	"one-router-under-restart-policy-none-surge-a-quarter-with-a-quarter-unavailable-runtime-edit-the-new-pod-ready-a-pass-later",
	"six-engines-recreate-ten-percent-four-step-canary",
	"six-engines-recreate-ten-percent-four-step-canary-a-crash-at-every-start-before-the-push",
	"six-engines-recreate-ten-percent-four-step-canary-a-node-lost-under-a-canary-pod-while-the-second-step-serves",
	"six-engines-recreate-ten-percent-four-step-canary-first-canary-pod-cannot-pull-until-the-image-is-put-back",
	"six-engines-recreate-ten-percent-four-step-canary-rolled-back-at-the-third-step",
	"six-engines-recreate-ten-percent-four-step-canary-the-manager-restarted-while-the-second-step-serves",
	"six-engines-recreate-ten-percent-scaled-down-to-five",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-deleted-pod-listed-for-a-pass",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-restarted-while-settling",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-restarted-before-rotation-out",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-restarted-before-the-delete",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-back-before-the-pod-is-gone",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-back-after-the-pod-is-gone",
	"six-engines-recreate-ten-percent-scaled-down-to-five-the-manager-restarted-after-the-scale",
	"six-engines-recreate-ten-percent-scaled-up-to-seven",
	"six-engines-recreate-ten-percent-scaled-up-to-seven-the-new-pod-ready-a-pass-later",
	"six-engines-recreate-ten-percent-scaled-up-to-seven-a-node-lost-while-settling",
	"six-engines-recreate-whole-push",
	"six-engines-recreate-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"six-engines-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"six-engines-recreate-whole-rollback-as-the-first-instance-serves-pod-by-pod",
	"six-engines-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"six-engines-recreate-whole-rollback-at-the-first-new-pod",
	"six-engines-recreate-whole-rollback-at-the-first-new-pod-a-crash-at-every-start-before-the-change",
	"six-engines-recreate-whole-runtime-edit",
	"six-engines-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"six-engines-recreate-whole-runtime-edit-a-node-lost-at-the-first-new-pod",
	"six-engines-recreate-whole-runtime-edit-the-manager-restarted-at-the-first-new-pod",
	"six-engines-recreate-whole-scaled-down-to-five",
	"six-engines-recreate-whole-scaled-down-to-five-the-deleted-pod-listed-for-a-pass",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-restarted-while-settling",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-restarted-before-rotation-out",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-restarted-before-the-delete",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-back-before-the-pod-is-gone",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-back-after-the-pod-is-gone",
	"six-engines-recreate-whole-scaled-down-to-five-the-manager-restarted-after-the-scale",
	"six-engines-recreate-whole-scaled-up-to-seven",
	"six-engines-recreate-whole-scaled-up-to-seven-the-new-pod-ready-a-pass-later",
	"six-engines-recreate-whole-scaled-up-to-seven-a-node-lost-while-settling",
	"six-gangs-of-three-workers-recreate-a-quarter-push",
	"six-gangs-of-three-workers-recreate-a-quarter-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"six-gangs-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"six-gangs-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"six-gangs-of-three-workers-recreate-a-quarter-runtime-edit",
	"six-gangs-of-three-workers-recreate-a-quarter-runtime-edit-a-crash-at-every-start-before-the-change",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-deleted-gang-listed-for-a-pass",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-while-settling",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-between-two-gate-writes",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-before-rotation-out",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-before-the-delete",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-between-two-deletes",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-back-before-the-gang-is-gone",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-back-with-half-the-gang-gone",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-back-after-the-gang-is-gone",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-five-the-manager-restarted-after-the-scale",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-seven",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-seven-the-new-gang-ready-a-pass-later",
	"six-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-seven-a-node-lost-while-settling",
	"six-gangs-surge-whole-push",
	"six-gangs-surge-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"six-gangs-surge-whole-push-the-manager-restarted-at-the-first-new-pod",
	"six-gangs-surge-whole-rollback-at-the-first-new-pod",
	"six-gangs-surge-whole-rollback-at-the-first-new-pod-a-node-lost-while-settling",
	"six-gangs-surge-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"six-gangs-surge-whole-runtime-edit",
	"six-gangs-surge-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"six-gangs-surge-whole-scaled-down-to-five",
	"six-gangs-surge-whole-scaled-down-to-five-the-deleted-gang-listed-for-a-pass",
	"six-gangs-surge-whole-scaled-down-to-five-a-node-lost-while-settling",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-while-settling",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-between-two-gate-writes",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-before-rotation-out",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-before-the-delete",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-between-two-deletes",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-back-before-the-gang-is-gone",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-back-with-half-the-gang-gone",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-back-after-the-gang-is-gone",
	"six-gangs-surge-whole-scaled-down-to-five-the-manager-restarted-after-the-scale",
	"six-gangs-surge-whole-scaled-up-to-seven",
	"six-gangs-surge-whole-scaled-up-to-seven-the-new-gang-ready-a-pass-later",
	"sixteen-engines-recreate-ten-percent-push",
	"sixteen-engines-recreate-ten-percent-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"sixteen-engines-recreate-ten-percent-rollback-as-the-first-instance-serves-pod-by-pod",
	"sixteen-engines-recreate-ten-percent-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"sixteen-engines-recreate-ten-percent-rollback-at-the-first-new-pod",
	"sixteen-engines-recreate-ten-percent-rollback-at-the-first-new-pod-a-crash-at-every-start-before-the-change",
	"sixteen-engines-recreate-ten-percent-runtime-edit",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-deleted-pod-listed-for-a-pass",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-a-node-lost-while-settling",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-restarted-while-settling",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-restarted-before-rotation-out",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-restarted-before-the-delete",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-back-before-the-pod-is-gone",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-back-after-the-pod-is-gone",
	"sixteen-engines-recreate-ten-percent-scaled-down-to-fifteen-the-manager-restarted-after-the-scale",
	"sixteen-engines-recreate-ten-percent-scaled-up-to-seventeen",
	"sixteen-engines-recreate-ten-percent-scaled-up-to-seventeen-the-new-pod-ready-a-pass-later",
	"ten-gangs-recreate-ten-percent-four-step-canary",
	"ten-gangs-recreate-ten-percent-four-step-canary-a-canary-gang-worker-deleted-by-hand-while-the-second-step-serves",
	"ten-gangs-recreate-ten-percent-four-step-canary-a-crash-at-every-start-before-the-push",
	"ten-gangs-recreate-ten-percent-four-step-canary-a-node-lost-under-a-canary-pod-while-the-second-step-serves",
	"ten-gangs-recreate-ten-percent-four-step-canary-first-canary-pod-cannot-pull-until-the-image-is-put-back",
	"ten-gangs-recreate-ten-percent-four-step-canary-rolled-back-at-the-third-step",
	"ten-gangs-recreate-ten-percent-four-step-canary-the-manager-restarted-while-the-second-step-serves",
	"ten-gangs-recreate-ten-percent-push",
	"ten-gangs-recreate-ten-percent-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"ten-gangs-recreate-ten-percent-rollback-as-the-first-gang-serves-pod-by-pod",
	"ten-gangs-recreate-ten-percent-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"ten-gangs-recreate-ten-percent-rollback-at-the-first-new-pod",
	"ten-gangs-recreate-ten-percent-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"ten-gangs-recreate-ten-percent-rollback-before-the-first-new-pod-pod-by-pod",
	"ten-gangs-recreate-ten-percent-runtime-edit",
	"ten-gangs-recreate-ten-percent-runtime-edit-a-crash-at-every-start-before-the-change",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-deleted-gang-listed-for-a-pass",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-while-settling",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-between-two-gate-writes",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-before-rotation-out",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-before-the-delete",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-between-two-deletes",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-back-before-the-gang-is-gone",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-back-with-half-the-gang-gone",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-back-after-the-gang-is-gone",
	"ten-gangs-recreate-ten-percent-scaled-down-to-nine-the-manager-restarted-after-the-scale",
	"ten-gangs-recreate-ten-percent-scaled-up-to-eleven",
	"ten-gangs-recreate-ten-percent-scaled-up-to-eleven-the-new-gang-ready-a-pass-later",
	"ten-gangs-recreate-ten-percent-scaled-up-to-eleven-a-node-lost-while-settling",
	"ten-gangs-recreate-whole-push",
	"ten-gangs-recreate-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"ten-gangs-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"ten-gangs-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"ten-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"ten-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"ten-gangs-recreate-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"ten-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod",
	"ten-gangs-recreate-whole-runtime-edit",
	"ten-gangs-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"ten-gangs-recreate-whole-scaled-down-to-nine",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-deleted-gang-listed-for-a-pass",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-while-settling",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-between-two-gate-writes",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-before-rotation-out",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-before-the-delete",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-between-two-deletes",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-back-before-the-gang-is-gone",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-back-with-half-the-gang-gone",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-back-after-the-gang-is-gone",
	"ten-gangs-recreate-whole-scaled-down-to-nine-the-manager-restarted-after-the-scale",
	"ten-gangs-recreate-whole-scaled-up-to-eleven",
	"ten-gangs-recreate-whole-scaled-up-to-eleven-the-new-gang-ready-a-pass-later",
	"ten-gangs-recreate-whole-scaled-up-to-eleven-a-node-lost-while-settling",
	"ten-gangs-surge-whole-push",
	"ten-gangs-surge-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"ten-gangs-surge-whole-rollback-at-the-first-new-pod",
	"ten-gangs-surge-whole-rollback-at-the-first-new-pod-a-crash-at-every-start-before-the-change",
	"ten-gangs-surge-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"ten-gangs-surge-whole-runtime-edit",
	"ten-gangs-surge-whole-scaled-down-to-nine",
	"ten-gangs-surge-whole-scaled-down-to-nine-the-deleted-gang-listed-for-a-pass",
	"ten-gangs-surge-whole-scaled-down-to-nine-a-node-lost-while-settling",
	"ten-gangs-surge-whole-scaled-up-to-eleven",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-new-gang-ready-a-pass-later",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-manager-restarted-while-settling",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-manager-restarted-between-two-creations",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-manager-back-with-half-the-gang-ready",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-manager-back-after-the-gang-is-ready",
	"ten-gangs-surge-whole-scaled-up-to-eleven-the-manager-restarted-after-the-scale",
	"ten-routers-surge-ten-percent-five-step-canary",
	"ten-routers-surge-ten-percent-five-step-canary-each-new-pod-ready-a-pass-later",
	"thirteen-gangs-recreate-whole-push",
	"thirteen-gangs-recreate-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"thirteen-gangs-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"thirteen-gangs-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"thirteen-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"thirteen-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"thirteen-gangs-recreate-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"thirteen-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod",
	"thirteen-gangs-recreate-whole-runtime-edit",
	"thirteen-gangs-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-deleted-gang-listed-for-a-pass",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-a-node-lost-while-settling",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-while-settling",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-between-two-gate-writes",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-before-rotation-out",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-before-the-delete",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-between-two-deletes",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-back-before-the-gang-is-gone",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-back-with-half-the-gang-gone",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-back-after-the-gang-is-gone",
	"thirteen-gangs-recreate-whole-scaled-down-to-twelve-the-manager-restarted-after-the-scale",
	"thirteen-gangs-recreate-whole-scaled-up-to-fourteen",
	"thirteen-gangs-recreate-whole-scaled-up-to-fourteen-the-new-gang-ready-a-pass-later",
	"three-gangs-of-seven-workers-recreate-a-quarter-push",
	"three-gangs-of-seven-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"three-gangs-of-three-workers-recreate-a-quarter-push",
	"three-gangs-of-three-workers-recreate-a-quarter-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"three-gangs-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"three-gangs-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"three-gangs-of-three-workers-recreate-a-quarter-runtime-edit",
	"three-gangs-of-three-workers-recreate-a-quarter-runtime-edit-a-crash-at-every-start-before-the-change",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-deleted-gang-listed-for-a-pass",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-while-settling",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-between-two-gate-writes",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-before-rotation-out",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-before-the-delete",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-between-two-deletes",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-back-before-the-gang-is-gone",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-back-with-half-the-gang-gone",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-back-after-the-gang-is-gone",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-down-to-two-the-manager-restarted-after-the-scale",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-four",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-four-the-new-gang-ready-a-pass-later",
	"three-gangs-of-three-workers-recreate-a-quarter-scaled-up-to-four-a-node-lost-while-settling",
	"three-routers-under-restart-policy-none-surge-ten-percent-five-step-canary",
	"three-routers-under-restart-policy-none-surge-ten-percent-five-step-canary-each-new-pod-ready-a-pass-later",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-deleted-pod-listed-for-a-pass",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-restarted-while-settling",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-restarted-before-rotation-out",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-restarted-before-the-delete",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-back-before-the-pod-is-gone",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-back-after-the-pod-is-gone",
	"twelve-engines-recreate-ten-percent-scaled-down-to-eleven-the-manager-restarted-after-the-scale",
	"twelve-engines-recreate-ten-percent-scaled-up-to-thirteen",
	"twelve-engines-recreate-ten-percent-scaled-up-to-thirteen-the-new-pod-ready-a-pass-later",
	"twelve-engines-recreate-ten-percent-scaled-up-to-thirteen-a-node-lost-while-settling",
	"twelve-gangs-recreate-ten-percent-push",
	"twelve-gangs-recreate-ten-percent-push-a-crash-at-every-start-before-the-change",
	"twelve-gangs-recreate-ten-percent-push-a-stable-gang-worker-deleted-by-hand-at-the-first-new-pod",
	"twelve-gangs-recreate-ten-percent-rollback-at-the-first-new-pod",
	"twelve-gangs-recreate-ten-percent-rollback-from-a-held-push",
	"twelve-gangs-recreate-ten-percent-runtime-edit",
	"twelve-gangs-recreate-ten-percent-scaled-down-to-eleven",
	"twelve-gangs-recreate-ten-percent-scaled-down-to-eleven-the-manager-restarted-while-settling",
	"twelve-gangs-recreate-ten-percent-scaled-up-to-thirteen",
	"twelve-gangs-recreate-ten-percent-scaled-up-to-thirteen-a-node-lost-while-settling",
	"twelve-gangs-recreate-twenty-percent-push",
	"twelve-gangs-recreate-twenty-percent-push-a-node-lost-at-the-first-new-pod",
	"twelve-gangs-recreate-twenty-percent-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"twelve-gangs-recreate-twenty-percent-rollback-at-the-first-new-pod",
	"twelve-gangs-recreate-twenty-percent-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"twelve-gangs-recreate-twenty-percent-rollback-at-the-first-new-pod-the-manager-restarted-while-settling",
	"twelve-gangs-recreate-twenty-percent-runtime-edit",
	"twelve-gangs-recreate-twenty-percent-runtime-edit-a-crash-at-every-start-before-the-change",
	"twelve-gangs-recreate-twenty-percent-scaled-down-to-eleven",
	"twelve-gangs-recreate-twenty-percent-scaled-up-to-thirteen",
	"twelve-gangs-surge-ten-percent-push",
	"twelve-gangs-surge-ten-percent-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"twelve-gangs-surge-ten-percent-rollback-at-the-first-new-pod",
	"twelve-gangs-surge-ten-percent-rollback-at-the-first-new-pod-a-crash-at-every-start-before-the-change",
	"twelve-gangs-surge-ten-percent-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"twelve-gangs-surge-ten-percent-runtime-edit",
	"twelve-gangs-surge-ten-percent-runtime-edit-a-crash-at-every-start-before-the-change",
	"twelve-gangs-surge-ten-percent-runtime-edit-a-node-lost-at-the-first-new-pod",
	"twelve-gangs-surge-ten-percent-runtime-edit-the-manager-restarted-at-the-first-new-pod",
	"twelve-gangs-surge-ten-percent-scaled-down-to-eleven",
	"twelve-gangs-surge-ten-percent-scaled-down-to-eleven-a-node-lost-while-settling",
	"twelve-gangs-surge-ten-percent-scaled-up-to-thirteen",
	"twelve-gangs-surge-ten-percent-scaled-up-to-thirteen-the-manager-restarted-while-settling",
	"twenty-five-gangs-recreate-whole-push",
	"twenty-five-gangs-recreate-whole-push-a-stable-gang-worker-deleted-by-hand-at-the-first-new-pod",
	"twenty-five-gangs-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"twenty-five-gangs-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"twenty-five-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"twenty-five-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"twenty-five-gangs-recreate-whole-rollback-from-a-held-push",
	"twenty-five-gangs-recreate-whole-runtime-edit",
	"twenty-five-gangs-recreate-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-deleted-gang-listed-for-a-pass",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-while-settling",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-between-two-gate-writes",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-before-rotation-out",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-before-the-delete",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-between-two-deletes",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-back-before-the-gang-is-gone",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-back-with-half-the-gang-gone",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-back-after-the-gang-is-gone",
	"twenty-five-gangs-recreate-whole-scaled-down-to-twenty-four-the-manager-restarted-after-the-scale",
	"twenty-five-gangs-recreate-whole-scaled-up-to-twenty-six",
	"twenty-five-gangs-recreate-whole-scaled-up-to-twenty-six-the-new-gang-ready-a-pass-later",
	"twenty-five-gangs-recreate-whole-scaled-up-to-twenty-six-a-node-lost-while-settling",
	"twenty-gangs-recreate-ten-percent-four-step-canary",
	"twenty-gangs-recreate-ten-percent-four-step-canary-a-canary-gang-worker-deleted-by-hand-while-the-second-step-serves",
	"twenty-gangs-recreate-ten-percent-four-step-canary-a-crash-at-every-start-before-the-push",
	"twenty-gangs-recreate-ten-percent-four-step-canary-a-node-lost-under-a-canary-pod-while-the-second-step-serves",
	"twenty-gangs-recreate-ten-percent-four-step-canary-first-canary-pod-cannot-pull-until-the-image-is-put-back",
	"twenty-gangs-recreate-ten-percent-four-step-canary-rolled-back-at-the-third-step",
	"twenty-gangs-recreate-ten-percent-four-step-canary-the-manager-restarted-while-the-second-step-serves",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-deleted-gang-listed-for-a-pass",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-while-settling",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-between-two-gate-writes",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-before-rotation-out",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-before-the-delete",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-between-two-deletes",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-back-before-the-gang-is-gone",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-back-with-half-the-gang-gone",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-back-after-the-gang-is-gone",
	"twenty-gangs-recreate-ten-percent-scaled-down-to-nineteen-the-manager-restarted-after-the-scale",
	"twenty-gangs-recreate-ten-percent-scaled-up-to-twenty-one",
	"twenty-gangs-recreate-ten-percent-scaled-up-to-twenty-one-the-new-gang-ready-a-pass-later",
	"twenty-gangs-recreate-ten-percent-scaled-up-to-twenty-one-a-node-lost-while-settling",
	"two-gangs-of-seven-workers-recreate-a-quarter-push",
	"two-gangs-of-seven-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"two-gangs-of-three-workers-recreate-a-quarter-push",
	"two-gangs-of-three-workers-recreate-a-quarter-rollback-at-the-first-new-pod",
	"two-gangs-recreate-whole-push",
	"two-gangs-recreate-whole-rollback-after-the-roll-pod-by-pod",
	"two-gangs-recreate-whole-rollback-as-the-first-gang-serves-pod-by-pod",
	"two-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod",
	"two-gangs-recreate-whole-rollback-at-the-first-new-pod",
	"two-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod",
	"two-gangs-surge-whole-push",
	"two-gangs-surge-whole-push-first-new-pod-cannot-pull-until-the-image-is-put-back",
	"two-gangs-surge-whole-rollback-at-the-first-new-pod",
	"two-gangs-surge-whole-rollback-at-the-first-new-pod-a-stable-gang-worker-deleted-by-hand-while-settling",
	"two-gangs-surge-whole-runtime-edit",
	"two-gangs-surge-whole-runtime-edit-a-crash-at-every-start-before-the-change",
	"two-gangs-surge-whole-scaled-down-to-one",
	"two-gangs-surge-whole-scaled-down-to-one-the-deleted-gang-listed-for-a-pass",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-while-settling",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-between-two-gate-writes",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-between-two-gate-writes-and-the-leader-left-rotation-first",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-before-rotation-out",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-before-the-delete",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-between-two-deletes",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-back-before-the-gang-is-gone",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-back-with-half-the-gang-gone",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-back-after-the-gang-is-gone",
	"two-gangs-surge-whole-scaled-down-to-one-the-manager-restarted-after-the-scale",
	"two-gangs-surge-whole-scaled-up-to-three",
	"two-gangs-surge-whole-scaled-up-to-three-the-new-gang-ready-a-pass-later",
	"two-gangs-surge-whole-scaled-up-to-three-a-node-lost-while-settling",
}

var rollbackOrderWalks = []string{
	"eleven-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"eleven-gangs-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"eleven-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"one-gang-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"one-gang-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"six-engines-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"six-engines-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"sixteen-engines-recreate-ten-percent-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"sixteen-engines-recreate-ten-percent-rollback-as-the-whole-first-batch-has-new-pods",
	"ten-gangs-recreate-ten-percent-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"ten-gangs-recreate-ten-percent-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"ten-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"ten-gangs-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"ten-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"thirteen-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"thirteen-gangs-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"thirteen-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"twenty-five-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"twenty-five-gangs-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"two-gangs-recreate-whole-rollback-as-the-first-new-pod-is-listed-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
	"two-gangs-recreate-whole-rollback-as-the-whole-first-batch-has-new-pods",
	"two-gangs-recreate-whole-rollback-before-the-first-new-pod-pod-by-pod-the-service-lists-each-pod-a-pass-after-it-reports-ready",
}

func init() {
	rollEndScenariosGenReferenceShapeChanges = append(rollEndScenariosGenReferenceShapeChanges, rollbackOrderWalks...)
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenReferenceShapeChanges...)
}

func TestRollbackOrdersUseThePodAnnotation(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollbackOrderWalks, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			versions := []string{tc.scenario.Initial.Spec.PodAnnotations["perm.test/rev"]}
			for _, tick := range tc.scenario.Timeline {
				for _, event := range tick.Events {
					if event.ID == "spec.revision" {
						versions = append(versions, event.Args.Annotations["perm.test/rev"])
						if event.Args.Image != "" {
							t.Errorf("tick %d changes the container image during an annotation rollout", tick.Tick)
						}
					}
				}
			}
			if !slices.Equal(versions, []string{"v1", "v2", "v1"}) {
				t.Errorf("the starting, requested and restored annotations are %q", versions)
			}
		})
	}
}

func checkRestoredRollbackVersion(t *testing.T, first, last replay.TickView) {
	t.Helper()
	revision := first.RollTarget
	hash := query.RevisionHashFromControllerRevisionName(revision)
	if last.RollTarget != revision || last.Revisions[hash].Annotations["perm.test/rev"] != "v1" {
		t.Errorf("tick %d: expected the starting revision %s with annotation v1", last.Tick, revision)
	}
	for _, row := range last.Rows {
		if row.RunningRevision != revision {
			t.Errorf("tick %d: Instance %d runs %s, want %s", last.Tick, row.Index, row.RunningRevision, revision)
		}
	}
	for _, pod := range podsInNameOrder(last.Pods) {
		if got := pod.Labels[query.LabelRevisionHash]; got != hash {
			t.Errorf("tick %d: pod %s has revision %q, want %q", last.Tick, pod.Name, got, hash)
		}
		if got := pod.Annotations["perm.test/rev"]; got != "v1" {
			t.Errorf("tick %d: pod %s has annotation perm.test/rev=%q, want v1", last.Tick, pod.Name, got)
		}
	}
}

func TestRollbackOrdersRecordRecoveryReadings(t *testing.T) {
	data, err := os.ReadFile(rolloutspec.HeldReadingsFileName)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := rolloutspec.ParseHeldReadings(data)
	if err != nil {
		t.Fatal(err)
	}
	type claim struct{ walk, reading string }
	recorded := map[claim]bool{}
	for _, line := range lines {
		if line.Probe == "TestInstanceRecoveryReadings" && line.Counted == rolloutspec.CountedEveryTick && line.Limit == rolloutspec.HeldForAnyCase {
			recorded[claim{line.Walk, line.Reading}] = true
		}
	}
	for _, walk := range rollbackOrderWalks {
		for _, reading := range []string{"J auto-recover", "K node-exclusion"} {
			if !recorded[claim{walk, reading}] {
				t.Errorf("%s is missing the every-tick check for %s", walk, reading)
			}
		}
	}
}

func TestRollbackOrdersObserveThePods(t *testing.T) {
	for _, tc := range loadScenarios(t) {
		if !slices.Contains(rollbackOrderWalks, tc.name) {
			continue
		}
		t.Run(tc.name, func(t *testing.T) {
			readyAt := map[k8stypes.UID]int{}
			delay := 0
			if strings.HasSuffix(tc.name, "a-pass-after-it-reports-ready") {
				delay = 1
			}
			observe := func(view replay.TickView) {
				checkRollbackListings(t, view, readyAt, delay)
				checkRollbackServices(t, view)
				checkRollbackProbes(t, view, tc.scenario.Timeline[view.Tick-1])
				if view.Tick < len(tc.scenario.Timeline) {
					next := tc.scenario.Timeline[view.Tick]
					checkNextRollbackReports(t, view, next)
					for _, event := range next.Events {
						if event.ID == "spec.revision" && event.Args.Annotations["perm.test/rev"] == "v1" {
							checkPodsAtRollback(t, tc.name, view)
						}
					}
				}
			}
			if _, err := replay.Run(t.Context(), tc.scenario, replay.Options{ReadServices: true, Observer: observe}); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Each replacement keeps its own readiness time even when it takes the old pod's name.
func checkRollbackListings(t *testing.T, view replay.TickView, readyAt map[k8stypes.UID]int, delay int) {
	t.Helper()
	for _, pod := range podsInNameOrder(view.Pods) {
		if !query.RoutedRunner(pod) || !podreadiness.ReadyAndServing(pod) {
			continue
		}
		if view.Tick == 1 {
			readyAt[pod.UID] = view.Tick - delay
		}
		if _, seen := readyAt[pod.UID]; !seen {
			readyAt[pod.UID] = view.Tick
		}
		want := view.Tick >= readyAt[pod.UID]+delay
		if listed := view.Routed[pod.Name] != ""; listed != want {
			t.Errorf("tick %d lists %s = %t, want %t after readiness on tick %d", view.Tick, pod.Name, listed, want, readyAt[pod.UID])
		}
	}
}

func checkRollbackServices(t *testing.T, view replay.TickView) {
	t.Helper()
	for _, pod := range podsInNameOrder(view.Pods) {
		name := view.Routed[pod.Name]
		if name == "" {
			continue
		}
		selected := slices.ContainsFunc(view.Services, func(svc corev1.Service) bool {
			return svc.Name == name && svc.Spec.ClusterIP != corev1.ClusterIPNone &&
				len(svc.Spec.Ports) > 0 && len(svc.Spec.Selector) > 0 &&
				labels.SelectorFromSet(svc.Spec.Selector).Matches(labels.Set(pod.Labels))
		})
		if !selected {
			t.Errorf("tick %d lists pod %s without a routing Service selecting it", view.Tick, pod.Name)
		}
	}
}

func checkRollbackProbes(t *testing.T, view replay.TickView, step replay.Tick) {
	t.Helper()
	opts := replay.DefaultOptions()
	for _, event := range step.Events {
		if event.ID != "pod.containersReady" {
			continue
		}
		ref := event.Args.Pod
		name := query.PodName(opts.OwnerName, opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
		pod := query.IndexPodsByName(view.Pods[ref.Index])[name]
		if pod == nil || len(pod.Status.ContainerStatuses) != 1 {
			t.Fatalf("tick %d needs one running container in %s", view.Tick, name)
		}
		checkRollbackRunnerStartup(t, pod, view.Now)
		scheduled := slices.IndexFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodScheduled && c.Status == corev1.ConditionTrue
		})
		run := pod.Status.ContainerStatuses[0].State.Running
		if scheduled < 0 || run == nil || run.StartedAt.Before(&pod.Status.Conditions[scheduled].LastTransitionTime) {
			t.Errorf("tick %d starts %s before the scheduler assigns its node", view.Tick, name)
		}
	}
}

func checkPodsAtRollback(t *testing.T, walk string, view replay.TickView) {
	t.Helper()
	want := int32(1)
	switch {
	case strings.Contains(walk, "before-the-first-new-pod"):
		want = 0
	case strings.HasSuffix(walk, "as-the-whole-first-batch-has-new-pods"):
		budget := view.Spec.MaxUnavailable
		want = escalation.PerComponentMaxUnavailableBudget(&workloadtypes.RollingUpdate{MaxUnavailable: budget}, view.Spec.Replicas)
	}
	instances := map[int32]bool{}
	count := int32(0)
	for index, pods := range view.Pods {
		for _, pod := range pods {
			if pod.Annotations["perm.test/rev"] != "v2" || pod.DeletionTimestamp != nil {
				continue
			}
			instances[index] = true
			count++
			if conditionTrue(pod, corev1.PodReady) {
				t.Errorf("pod %s already reports Ready before rollback on tick %d", pod.Name, view.Tick+1)
			}
		}
	}
	if int32(len(instances)) != want || count != want*view.Spec.PodsPerInstance {
		t.Errorf("before rollback on tick %d, %d Instances have %d new pods, want %d Instances of %d pods",
			view.Tick+1, len(instances), count, want, view.Spec.PodsPerInstance)
	}
}

func checkRollbackRunnerStartup(t *testing.T, pod *corev1.Pod, now time.Time) {
	t.Helper()
	checkRunnerStartup(t, pod, now)
	delay := slices.ContainsFunc(pod.Spec.Containers[0].Env, func(env corev1.EnvVar) bool {
		return env.Name == "TEST_STARTUP_DELAY" && env.Value == "15"
	})
	if !delay {
		t.Errorf("pod %s needs the runtime's 15-second startup delay", pod.Name)
	}
}

func checkNextRollbackReports(t *testing.T, view replay.TickView, next replay.Tick) {
	t.Helper()
	checkNextServingReports(t, view, next)
	opts := replay.DefaultOptions()
	for _, event := range next.Events {
		if event.ID != "pod.deleted" {
			continue
		}
		ref := event.Args.Pod
		name := query.PodName(opts.OwnerName, opts.Component, ref.Index, ref.RunnerName(), ref.Ordinal)
		pod := query.IndexPodsByName(view.Pods[ref.Index])[name]
		if pod == nil || !batchPodCanReport(pod, event) {
			t.Errorf("tick %d reports %s for %s before its pod conditions permit it", next.Tick, event.ID, name)
		}
	}
}
