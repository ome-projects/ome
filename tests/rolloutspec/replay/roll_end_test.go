package replay_test

import (
	"context"
	"slices"
	"sort"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// rollEndScenarios are the scenarios held to the end state of a finished
// operation on a settled Component: a push, alone, beside a competing
// writer, reverted, switched to another strategy or pushed again; a
// scale up or down; a move off a node; a push under a partition; or a
// resync that changes nothing. Each walks until the engine has nothing
// left to do.
var rollEndScenarios = []string{
	"eight-instances-plain-push-surge-one-at-a-time",
	"eight-instances-plain-push-surge-two-at-a-time",
	"four-instances-plain-annotation-push-surge-one-at-a-time",
	"four-instances-plain-push-surge-one-at-a-time",
	"four-instances-plain-push-surge-twenty-five-percent",
	"four-instances-plain-push-surge-two-at-a-time",
	// The pushes that raise a resource request and change nothing else.
	"four-instances-cpu-request-edit-recreate-one-at-a-time",
	"four-instances-cpu-request-edit-under-in-place-rebuilds-one-at-a-time",
	"four-instances-memory-request-edit-surge-one-at-a-time",
	"four-instances-memory-request-edit-under-in-place-rebuilds-one-at-a-time",
	"six-instances-cpu-request-edit-surge-one-at-a-time",
	"six-instances-memory-request-edit-recreate-one-at-a-time",
	"two-instances-cpu-request-edit-surge-one-at-a-time",
	"two-instances-memory-request-edit-recreate-one-at-a-time",
	"two-instances-memory-request-edit-surge-one-at-a-time",
	"one-engine-recreate-a-larger-memory-request",
	"surgedrain-gang-complete",
	// The competing-writer walks: a status write refused once per batch,
	// re-applied in the same pass, over a push, a revert, a strategy edit,
	// a scale, a move and a resync that changes nothing.
	"four-instances-one-moved-off-its-node-every-status-write-refused-once",
	"four-instances-push-reverted-at-the-first-new-pod-every-write-refused-once",
	"four-instances-scaled-down-to-three-every-status-write-refused-once",
	"four-instances-scaled-up-to-five-every-status-write-refused-once",
	"four-instances-settled-resync-writes-nothing",
	"four-instances-surge-push-every-status-write-refused-once",
	"four-instances-surge-push-first-replacement-ready-write-refused-once",
	"four-instances-surge-push-first-source-gone-write-refused-once",
	"four-instances-surge-push-status-write-refused-once-at-the-start",
	"four-instances-surge-push-switched-to-recreate-every-write-refused-once",
	"two-gangs-one-moved-off-its-node-every-status-write-refused-once",
	"two-gangs-push-reverted-at-the-first-new-pod-every-write-refused-once",
	"two-gangs-scaled-down-to-one-every-status-write-refused-once",
	"two-gangs-scaled-up-to-three-every-status-write-refused-once",
	"two-gangs-settled-resync-writes-nothing",
	"two-gangs-surge-push-every-status-write-refused-once",
	"two-gangs-surge-push-status-write-refused-once-at-the-start",
	"two-gangs-surge-push-switched-to-recreate-every-write-refused-once",
	// The budget-edit walks: the Component's own maxSurge or maxUnavailable
	// moved while sixteen or twenty-four Instances roll.
	"sixteen-surge-max-surge-one-to-twenty-five-percent-as-the-push-lands",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands",
	"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-as-the-push-lands",
	"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-new-pod",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod",
	"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod",
	"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-first-drain",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-drain",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-as-the-push-lands",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-as-the-push-lands",
	"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-as-the-push-lands",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-first-drain",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-drain",
	"sixteen-surge-max-surge-two-to-one-as-the-push-lands",
	"sixteen-recreate-max-unavailable-two-to-one-as-the-push-lands",
	"sixteen-in-place-max-unavailable-two-to-one-as-the-push-lands",
	"sixteen-surge-max-surge-two-to-one-at-the-first-new-pod",
	"sixteen-recreate-max-unavailable-two-to-one-at-the-first-new-pod",
	"sixteen-in-place-max-unavailable-two-to-one-at-the-first-new-pod",
	"sixteen-surge-max-surge-two-to-one-at-the-first-drain",
	"sixteen-recreate-max-unavailable-two-to-one-at-the-first-drain",
	"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-new-pod",
	"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod",
	"sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-new-pod",
	"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-at-the-first-drain",
	"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-at-the-first-drain",
	"sixteen-surge-max-surge-one-to-twenty-five-percent-at-the-last-batch",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-last-batch",
	"sixteen-in-place-max-unavailable-one-to-twenty-five-percent-at-the-last-batch",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-at-the-last-batch",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-at-the-last-batch",
	"sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-last-batch",
	"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-first-canary-step-comes-up",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-first-canary-step-comes-up",
	"sixteen-surge-max-surge-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-while-the-first-canary-step-comes-up",
	"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-second-canary-step-serves",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-second-canary-step-serves",
	"sixteen-surge-max-surge-two-to-one-while-the-second-canary-step-serves",
	"sixteen-recreate-max-unavailable-two-to-one-while-the-second-canary-step-serves",
	"sixteen-surge-max-unavailable-one-to-twenty-five-percent-as-the-push-lands",
	"sixteen-surge-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	"twenty-four-surge-max-surge-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"twenty-four-surge-max-surge-twenty-five-percent-to-one-at-the-first-new-pod",
	"twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"twenty-four-recreate-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	"twenty-four-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"twenty-four-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	"twenty-four-recreate-max-unavailable-one-to-twenty-five-percent-as-the-push-lands",
	"grouped-sixteen-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"grouped-sixteen-recreate-max-unavailable-one-to-twenty-five-percent-at-the-first-new-pod",
	"grouped-sixteen-in-place-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	"grouped-sixteen-in-place-max-unavailable-twenty-five-percent-to-one-at-the-first-new-pod",
	// The same edits made while the pushed revision is held, resumed by a corrected push.
	"sixteen-surge-max-surge-one-to-twenty-five-percent-while-the-revision-is-held",
	"sixteen-surge-max-surge-twenty-five-percent-to-one-while-the-revision-is-held",
	"sixteen-recreate-max-unavailable-one-to-twenty-five-percent-while-the-revision-is-held",
	"sixteen-recreate-max-unavailable-twenty-five-percent-to-one-while-the-revision-is-held",
	"grouped-twenty-four-recreate-max-unavailable-ten-percent-to-thirty-four-percent-as-the-push-lands",
	// The percent-budget walks: 3, 5, 7, 9, 11 and 13 single-pod Instances or
	// leader-and-worker gangs pushed under in-place, recreate and surge with
	// a budget the count does not divide.
	"gang-inplace-eleven-gangs-max-unavailable-thirty-four-percent",
	"gang-inplace-eleven-gangs-max-unavailable-twenty-five-percent",
	"gang-inplace-five-gangs-max-unavailable-fifty-percent",
	"gang-inplace-five-gangs-max-unavailable-ten-percent",
	"gang-inplace-seven-gangs-max-unavailable-fifty-percent",
	"gang-inplace-seven-gangs-max-unavailable-ten-percent",
	"gang-inplace-seven-gangs-max-unavailable-thirty-four-percent",
	"gang-inplace-seven-gangs-max-unavailable-twenty-five-percent",
	"gang-inplace-thirteen-gangs-max-unavailable-fifty-percent",
	"gang-inplace-thirteen-gangs-max-unavailable-ten-percent",
	"gang-inplace-three-gangs-max-unavailable-thirty-four-percent",
	"gang-recreate-eleven-gangs-max-unavailable-fifty-percent",
	"gang-recreate-five-gangs-max-unavailable-thirty-four-percent",
	"gang-recreate-nine-gangs-max-unavailable-ten-percent",
	"gang-recreate-nine-gangs-max-unavailable-twenty-five-percent",
	"gang-recreate-seven-gangs-max-unavailable-fifty-percent",
	"gang-recreate-seven-gangs-max-unavailable-ten-percent",
	"gang-recreate-thirteen-gangs-max-unavailable-thirty-four-percent",
	"gang-recreate-three-gangs-max-unavailable-twenty-five-percent",
	"gang-surge-eleven-gangs-max-surge-fifty-percent",
	"gang-surge-eleven-gangs-max-surge-ten-percent",
	"gang-surge-eleven-gangs-max-surge-thirty-four-percent",
	"gang-surge-eleven-gangs-max-surge-twenty-five-percent",
	"gang-surge-five-gangs-max-surge-and-max-unavailable-twenty-five-percent",
	"gang-surge-five-gangs-max-surge-ten-percent",
	"gang-surge-five-gangs-max-surge-thirty-four-max-unavailable-ten-percent",
	"gang-surge-five-gangs-max-surge-twenty-five-percent",
	"gang-surge-nine-gangs-max-surge-and-max-unavailable-twenty-five-percent",
	"gang-surge-seven-gangs-max-surge-fifty-percent",
	"gang-surge-thirteen-gangs-max-surge-thirty-four-max-unavailable-ten-percent",
	"gang-surge-three-gangs-max-surge-thirty-four-percent",
	"inplace-eleven-instances-max-unavailable-fifty-percent",
	"inplace-eleven-instances-max-unavailable-ten-percent",
	"inplace-five-instances-max-unavailable-thirty-four-percent",
	"inplace-five-instances-max-unavailable-twenty-five-percent",
	"inplace-nine-instances-max-unavailable-fifty-percent",
	"inplace-nine-instances-max-unavailable-ten-percent",
	"inplace-nine-instances-max-unavailable-thirty-four-percent",
	"inplace-nine-instances-max-unavailable-twenty-five-percent",
	"inplace-seven-instances-max-unavailable-fifty-percent",
	"inplace-seven-instances-max-unavailable-ten-percent",
	"inplace-seven-instances-max-unavailable-thirty-four-percent",
	"inplace-seven-instances-max-unavailable-twenty-five-percent",
	"inplace-thirteen-instances-max-unavailable-thirty-four-percent",
	"inplace-thirteen-instances-max-unavailable-twenty-five-percent",
	"inplace-three-instances-max-unavailable-fifty-percent",
	"inplace-three-instances-max-unavailable-ten-percent",
	"inplace-three-instances-max-unavailable-twenty-five-percent",
	"recreate-eleven-instances-max-unavailable-fifty-percent",
	"recreate-eleven-instances-max-unavailable-ten-percent",
	"recreate-eleven-instances-max-unavailable-thirty-four-percent",
	"recreate-eleven-instances-max-unavailable-twenty-five-percent",
	"recreate-five-instances-max-unavailable-fifty-percent",
	"recreate-five-instances-max-unavailable-ten-percent",
	"recreate-five-instances-max-unavailable-thirty-four-percent",
	"recreate-five-instances-max-unavailable-twenty-five-percent",
	"recreate-nine-instances-max-unavailable-fifty-percent",
	"recreate-nine-instances-max-unavailable-ten-percent",
	"recreate-nine-instances-max-unavailable-thirty-four-percent",
	"recreate-nine-instances-max-unavailable-twenty-five-percent",
	"recreate-seven-instances-max-unavailable-fifty-percent",
	"recreate-seven-instances-max-unavailable-ten-percent",
	"recreate-seven-instances-max-unavailable-thirty-four-percent",
	"recreate-seven-instances-max-unavailable-twenty-five-percent",
	"recreate-thirteen-instances-max-unavailable-fifty-percent",
	"recreate-thirteen-instances-max-unavailable-ten-percent",
	"recreate-thirteen-instances-max-unavailable-thirty-four-percent",
	"recreate-thirteen-instances-max-unavailable-twenty-five-percent",
	"recreate-three-instances-max-unavailable-fifty-percent",
	"recreate-three-instances-max-unavailable-ten-percent",
	"recreate-three-instances-max-unavailable-thirty-four-percent",
	"recreate-three-instances-max-unavailable-twenty-five-percent",
	"surge-eleven-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-eleven-instances-max-surge-fifty-percent",
	"surge-eleven-instances-max-surge-ten-percent",
	"surge-eleven-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-eleven-instances-max-surge-thirty-four-percent",
	"surge-eleven-instances-max-surge-twenty-five-percent",
	"surge-five-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-five-instances-max-surge-fifty-percent",
	"surge-five-instances-max-surge-ten-percent",
	"surge-five-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-five-instances-max-surge-thirty-four-percent",
	"surge-five-instances-max-surge-twenty-five-percent",
	"surge-nine-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-nine-instances-max-surge-fifty-percent",
	"surge-nine-instances-max-surge-ten-percent",
	"surge-nine-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-nine-instances-max-surge-thirty-four-percent",
	"surge-nine-instances-max-surge-twenty-five-percent",
	"surge-seven-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-seven-instances-max-surge-fifty-percent",
	"surge-seven-instances-max-surge-ten-percent",
	"surge-seven-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-seven-instances-max-surge-thirty-four-percent",
	"surge-seven-instances-max-surge-twenty-five-percent",
	"surge-thirteen-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-thirteen-instances-max-surge-fifty-percent",
	"surge-thirteen-instances-max-surge-ten-percent",
	"surge-thirteen-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-thirteen-instances-max-surge-thirty-four-percent",
	"surge-thirteen-instances-max-surge-twenty-five-percent",
	"surge-three-instances-max-surge-and-max-unavailable-twenty-five-percent",
	"surge-three-instances-max-surge-fifty-percent",
	"surge-three-instances-max-surge-ten-percent",
	"surge-three-instances-max-surge-thirty-four-max-unavailable-ten-percent",
	"surge-three-instances-max-surge-thirty-four-percent",
	"surge-three-instances-max-surge-twenty-five-percent",
	// The scale-under-a-fault walks: one Instance broken (a crash at
	// start or after Ready, an image that cannot be pulled, a readiness
	// loss, a missing config key), kept or removed once the scale has
	// landed, and the Component scaled down to its count less one or two,
	// to one, or up by one; the scales under a full quota or under a
	// taint that stands or is removed; and the plain scales. Every row
	// ends Ready with no operation
	// open: a scale-down retires the broken Instance first, a scale-up
	// leaves it to its repair or to the cause's removal.
	"four-instances-one-broken-by-config-key-missing-cause-removed-after-the-scale-down-to-three",
	"four-instances-one-broken-by-config-key-missing-cause-removed-after-the-scale-up-to-five",
	"four-instances-one-broken-by-config-key-missing-scaled-down-to-three",
	"four-instances-one-broken-by-crash-after-ready-cause-removed-after-the-scale-down-to-three",
	"four-instances-one-broken-by-crash-after-ready-cause-removed-after-the-scale-up-to-five",
	"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-one",
	"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-three",
	"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-down-to-two",
	"four-instances-one-broken-by-crash-after-ready-policy-none-scaled-up-to-five",
	"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-one",
	"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-three",
	"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-two",
	"four-instances-one-broken-by-crash-after-ready-recreate-on-restart-scaled-up-to-five",
	"four-instances-one-broken-by-crash-at-start-cause-removed-after-the-scale-down-to-three",
	"four-instances-one-broken-by-crash-at-start-cause-removed-after-the-scale-up-to-five",
	"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-one",
	"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-three",
	"four-instances-one-broken-by-crash-at-start-policy-none-scaled-down-to-two",
	"four-instances-one-broken-by-crash-at-start-policy-none-scaled-up-to-five",
	"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-one",
	"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-three",
	"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-two",
	"four-instances-one-broken-by-crash-at-start-recreate-on-restart-scaled-up-to-five",
	"four-instances-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-down-to-three",
	"four-instances-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-up-to-five",
	"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-one",
	"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-three",
	"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-two",
	"four-instances-one-broken-by-image-cannot-be-pulled-policy-none-scaled-up-to-five",
	"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-one",
	"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-three",
	"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-two",
	"four-instances-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-up-to-five",
	"four-instances-one-broken-by-readiness-lost-cause-removed-after-the-scale-down-to-three",
	"four-instances-one-broken-by-readiness-lost-cause-removed-after-the-scale-up-to-five",
	"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-one",
	"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-three",
	"four-instances-one-broken-by-readiness-lost-policy-none-scaled-down-to-two",
	"four-instances-scaled-down-to-three",
	"four-instances-scaled-down-to-three-under-a-full-quota",
	"four-instances-scaled-down-to-three-under-a-standing-taint",
	"four-instances-scaled-up-to-five",
	"four-instances-scaled-up-to-five-new-pod-unplaceable-until-the-taint-is-removed",
	"four-instances-scaled-up-to-five-under-a-full-quota-until-it-is-raised",
	"two-gangs-one-broken-by-config-key-missing-cause-removed-after-the-scale-down-to-one",
	"two-gangs-one-broken-by-config-key-missing-cause-removed-after-the-scale-up-to-three",
	"two-gangs-one-broken-by-config-key-missing-scaled-down-to-one",
	"two-gangs-one-broken-by-crash-after-ready-cause-removed-after-the-scale-down-to-one",
	"two-gangs-one-broken-by-crash-after-ready-cause-removed-after-the-scale-up-to-three",
	"two-gangs-one-broken-by-crash-after-ready-policy-none-scaled-down-to-one",
	"two-gangs-one-broken-by-crash-after-ready-policy-none-scaled-up-to-three",
	"two-gangs-one-broken-by-crash-after-ready-recreate-on-restart-scaled-down-to-one",
	"two-gangs-one-broken-by-crash-after-ready-recreate-on-restart-scaled-up-to-three",
	"two-gangs-one-broken-by-crash-at-start-cause-removed-after-the-scale-down-to-one",
	"two-gangs-one-broken-by-crash-at-start-cause-removed-after-the-scale-up-to-three",
	"two-gangs-one-broken-by-crash-at-start-policy-none-scaled-down-to-one",
	"two-gangs-one-broken-by-crash-at-start-policy-none-scaled-up-to-three",
	"two-gangs-one-broken-by-crash-at-start-recreate-on-restart-scaled-down-to-one",
	"two-gangs-one-broken-by-crash-at-start-recreate-on-restart-scaled-up-to-three",
	"two-gangs-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-down-to-one",
	"two-gangs-one-broken-by-image-cannot-be-pulled-cause-removed-after-the-scale-up-to-three",
	"two-gangs-one-broken-by-image-cannot-be-pulled-policy-none-scaled-down-to-one",
	"two-gangs-one-broken-by-image-cannot-be-pulled-policy-none-scaled-up-to-three",
	"two-gangs-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-down-to-one",
	"two-gangs-one-broken-by-image-cannot-be-pulled-recreate-on-restart-scaled-up-to-three",
	"two-gangs-one-broken-by-readiness-lost-cause-removed-after-the-scale-down-to-one",
	"two-gangs-one-broken-by-readiness-lost-cause-removed-after-the-scale-up-to-three",
	"two-gangs-one-broken-by-readiness-lost-policy-none-scaled-down-to-one",
	"two-gangs-scaled-down-to-one",
	"two-gangs-scaled-down-to-one-under-a-full-quota",
	"two-gangs-scaled-down-to-one-under-a-standing-taint",
	"two-gangs-scaled-up-to-three",
	"two-gangs-scaled-up-to-three-new-pod-unplaceable-until-the-taint-is-removed",
	"two-gangs-scaled-up-to-three-under-a-full-quota-until-it-is-raised",
	// The plain-operation walks: one to twelve Instances or gangs pushed
	// under each strategy and budget, pushed again mid-roll, pushed under a
	// partition, scaled up or down, or moved off a node.
	"eight-gangs-move-one-off-its-node",
	"eight-gangs-move-one-off-its-node-under-mode-surge",
	"eight-gangs-of-four-scaled-down-to-four-under-in-place",
	"eight-gangs-of-four-scaled-down-to-four-under-recreate",
	"eight-gangs-of-four-scaled-down-to-four-under-surge",
	"eight-gangs-of-four-scaled-down-to-four-under-the-default-strategy",
	"eight-gangs-of-four-scaled-up-to-sixteen-under-in-place",
	"eight-gangs-of-four-scaled-up-to-sixteen-under-recreate",
	"eight-gangs-of-four-scaled-up-to-sixteen-under-surge",
	"eight-gangs-of-three-plain-push-recreate-two-at-a-time",
	"eight-gangs-partition-two-push-recreate-one-at-a-time",
	"eight-gangs-partition-two-push-surge-one-at-a-time",
	"eight-gangs-plain-push-in-place-only-rebuilds-each-gang",
	"eight-gangs-plain-push-surge-half-at-a-time",
	"eight-gangs-plain-push-surge-one-at-a-time",
	"eight-gangs-plain-push-surge-three-at-a-time",
	"eight-gangs-plain-push-surge-two-at-a-time",
	"eight-gangs-scaled-down-to-two",
	"eight-gangs-second-push-while-the-replacement-gang-starts",
	"eight-instances-env-edit-under-in-place-rebuilds-three-at-a-time",
	"eight-instances-move-one-off-its-node",
	"eight-instances-move-one-off-its-node-under-mode-surge",
	"eight-instances-move-refused-under-mode-never",
	"eight-instances-move-the-third-off-its-node",
	"eight-instances-partition-four-push-surge-one-at-a-time",
	"eight-instances-partition-four-push-surge-under-no-budget",
	"eight-instances-partition-one-push-surge-one-at-a-time",
	"eight-instances-partition-six-push-surge-one-at-a-time",
	"eight-instances-partition-three-push-surge-one-at-a-time",
	"eight-instances-partition-two-push-in-place-one-at-a-time",
	"eight-instances-partition-two-push-recreate-one-at-a-time",
	"eight-instances-partition-two-push-surge-one-at-a-time",
	"eight-instances-plain-push-in-place-one-at-a-time",
	"eight-instances-plain-push-in-place-only-one-at-a-time",
	"eight-instances-plain-push-in-place-without-leaving-rotation",
	"eight-instances-plain-push-recreate-all-at-once",
	"eight-instances-plain-push-recreate-a-quarter-at-a-time",
	"eight-instances-plain-push-recreate-half-at-a-time",
	"eight-instances-plain-push-recreate-one-at-a-time",
	"eight-instances-plain-push-recreate-three-at-a-time",
	"eight-instances-plain-push-recreate-two-at-a-time",
	"eight-instances-plain-push-surge-all-at-once",
	"eight-instances-plain-push-surge-all-with-one-unavailable",
	"eight-instances-plain-push-surge-a-quarter-at-a-time",
	"eight-instances-plain-push-surge-a-quarter-with-a-quarter-unavailable",
	"eight-instances-plain-push-surge-half-at-a-time",
	"eight-instances-plain-push-surge-half-with-a-quarter-unavailable",
	"eight-instances-plain-push-surge-half-with-half-unavailable",
	"eight-instances-plain-push-surge-one-with-one-unavailable",
	"eight-instances-plain-push-surge-three-at-a-time",
	"eight-instances-plain-push-surge-two-with-one-unavailable",
	"eight-instances-plain-push-surge-two-with-two-unavailable",
	"eight-instances-scaled-down-to-two",
	"eight-instances-second-push-while-the-first-replacement-starts",
	"eight-instances-two-moves-requested-at-once",
	"four-gangs-scaled-down-to-one",
	"four-gangs-scaled-down-to-two",
	"four-instances-scaled-down-to-one",
	"four-instances-scaled-down-to-two",
	"one-gang-plain-push-recreate",
	"one-instance-plain-push-surge",
	"three-gangs-of-three-plain-push-surge-one-at-a-time",
	"three-gangs-plain-push-recreate-one-at-a-time",
	"three-gangs-plain-push-surge-one-at-a-time",
	"three-instances-plain-push-surge-one-at-a-time",
	"twelve-gangs-of-three-plain-push-surge-two-at-a-time",
	"two-gangs-of-four-plain-push-recreate-one-at-a-time",
	"two-gangs-of-four-plain-push-surge-one-at-a-time",
	"two-gangs-of-three-plain-push-recreate-one-at-a-time",
	"two-gangs-of-three-plain-push-surge-one-at-a-time",
	"two-gangs-plain-push-in-place-only-rebuilds-each-gang",
	"two-gangs-plain-push-in-place-rebuilds-each-gang",
	"two-gangs-plain-push-recreate-one-at-a-time",
	"two-gangs-plain-annotation-push-surge-one-at-a-time",
	"two-gangs-plain-push-surge-one-at-a-time",
	"two-gangs-scaled-up-to-eight",
	"two-gangs-scaled-up-to-four",
	"two-gangs-second-push-while-the-replacement-gang-starts",
	"two-instances-plain-push-surge-both-at-once",
	"two-instances-plain-push-surge-half-at-a-time",
	"two-instances-plain-push-surge-one-at-a-time",
	"two-instances-scaled-up-to-four",
	"one-gang-plain-push-surge",
}

// TestRollPlaysToItsEnd replays each scenario with the observer on and
// holds its last tick to the end state an operator expects: the replica
// count of rows, every one Ready with no operation and no target, all on
// one revision whose template carries the image the final spec names,
// except the Instances a partition holds, which stay on the revision they
// kept; every row publishing its pods present and serving; no pod at an
// index without a row and none being deleted; no move still in flight,
// and a completed move's Instance standing at the index its record names;
// and no hold recorded.
//
// With ROLLOUT_LOCK_SCENARIO_SHARD=k/n the test replays the k-th of n parts
// of rollEndScenarios, dealt out by position. Every run builds the list in
// the same order, so the n parts together replay every row once.
func TestRollPlaysToItsEnd(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	shard := scenarioShard(t)
	for i, name := range rollEndScenarios {
		if !shard.Owns(i) {
			continue
		}
		scenario, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s not found", name)
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			checkRollEnd(t, scenario)
		})
	}
}

// checkRollEnd runs one scenario and checks the view of its last tick.
func checkRollEnd(t *testing.T, scenario *replay.Scenario) {
	t.Helper()
	var first, last replay.TickView
	seen := false
	observe := func(view replay.TickView) {
		if !seen {
			first, seen = view, true
		}
		last = view
	}
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	if slices.Contains(rollbackOrderWalks, scenario.Scenario) {
		checkRestoredRollbackVersion(t, first, last)
	}
	checkSettledAnnotations(t, scenario, last)
	checkFinalRevision(t, scenario, last)
	replicas := int(last.Spec.Replicas)
	podsPerInstance := last.Spec.PodsPerInstance
	startImage, finalImage, namedRollback := imagesOf(scenario)
	// A partition holds its Instances on the revision they ran; with no
	// template change every row ends on the one revision anyway. A canary
	// step's partition is projected on the Component rather than written
	// in its strategy, so it is read off the scenario.
	held := 0
	if partition := partitionOf(scenario, last.Spec.Partition); partition != nil && finalImage != startImage {
		held = min(int(*partition), replicas)
	}

	if len(last.Rows) != replicas {
		t.Fatalf("tick %d: %d rows, want the replica count %d:\n%+v", last.Tick, len(last.Rows), replicas, last.Rows)
	}
	rowAt := map[int32]types.InstanceStatus{}
	onFinal, kept := map[string]int{}, map[string]int{}
	for _, row := range last.Rows {
		rowAt[row.Index] = row
		switch {
		case row.Phase != types.InstancePhaseReady || row.Operation != nil:
			t.Errorf("tick %d: row %d reads phase=%s op=%+v, want Ready with no operation", last.Tick, row.Index, row.Phase, row.Operation)
		case row.TargetRevision != "":
			t.Errorf("tick %d: row %d still targets %q", last.Tick, row.Index, row.TargetRevision)
		case row.PodCount != podsPerInstance || row.ServingPodCount != podsPerInstance:
			t.Errorf("tick %d: row %d publishes pods=%d serving=%d, want %d of each", last.Tick, row.Index, row.PodCount, row.ServingPodCount, podsPerInstance)
		}
		// A rollback can name the stored revision when both versions share one image.
		switch image := imageOfRevision(last, row.RunningRevision); {
		case image == finalImage || (namedRollback && row.RunningRevision == finalImage):
			onFinal[row.RunningRevision]++
		case image == startImage:
			kept[row.RunningRevision]++
		default:
			t.Errorf("tick %d: row %d runs %q, whose template carries %q; the final spec names %q and the Instances started on %q",
				last.Tick, row.Index, row.RunningRevision, image, finalImage, startImage)
		}
	}
	if n := sum(onFinal); n != replicas-held || len(onFinal) > 1 {
		t.Errorf("tick %d: %d row(s) on %d revision(s) carrying the final image %q, want %d on one: %v", last.Tick, n, len(onFinal), finalImage, replicas-held, onFinal)
	}
	if n := sum(kept); n != held || len(kept) > 1 {
		t.Errorf("tick %d: %d row(s) on %d revision(s) carrying the start image %q, want the partition's %d on one: %v", last.Tick, n, len(kept), startImage, held, kept)
	}

	for index, pods := range last.Pods {
		if _, ok := rowAt[index]; !ok && len(pods) != 0 {
			t.Errorf("tick %d: index %d has no row and still holds %d pod(s)", last.Tick, index, len(pods))
		}
		for _, pod := range pods {
			if pod.DeletionTimestamp != nil {
				t.Errorf("tick %d: pod %s is still being deleted", last.Tick, pod.Name)
			}
		}
	}

	// A gang surge rebuilds each gang under the lowest free index, so after
	// the roll the indices a record names need not be where the gangs
	// stand; every other shape keeps the moved Instance at the record's
	// index and leaves the source index empty unless a later move took it.
	gangSurge := podsPerInstance > 1 && last.Spec.MaxSurge != nil
	movedInto := map[int32]bool{}
	for _, record := range last.Migrations {
		if record.Phase == types.MigrationPhaseCompleted && record.SurgeInstance != nil {
			movedInto[*record.SurgeInstance] = true
		}
	}
	for _, record := range last.Migrations {
		switch record.Phase {
		case types.MigrationPhaseSurgePending, types.MigrationPhaseSurgeReady, types.MigrationPhaseDraining:
			t.Errorf("tick %d: the move of index %d is still %s", last.Tick, record.SourceInstance, record.Phase)
		case types.MigrationPhaseCompleted:
			if move, ok := movesFinishedByRebuild[scenario.Scenario]; ok {
				checkRebuiltMove(t, last, record, move)
				continue
			}
			if record.SurgeInstance == nil {
				t.Errorf("tick %d: the Completed record of index %d names no index the Instance moved to", last.Tick, record.SourceInstance)
				continue
			}
			movedTo := *record.SurgeInstance
			if _, ok := rowAt[movedTo]; !ok && !gangSurge {
				t.Errorf("tick %d: the record says index %d moved to %d, and no row stands there", last.Tick, record.SourceInstance, movedTo)
			}
			// A later move may have taken the freed index for its own
			// replacement.
			if _, ok := rowAt[record.SourceInstance]; ok && record.SourceInstance != movedTo && !movedInto[record.SourceInstance] && !gangSurge {
				t.Errorf("tick %d: the source index %d the record left still holds a row", last.Tick, record.SourceInstance)
			}
		}
	}
	if len(last.Holds) != 0 {
		t.Errorf("tick %d: %d hold(s) recorded at the end, want none: %+v", last.Tick, len(last.Holds), last.Holds)
	}
	if t.Failed() {
		t.Logf("first tick %d: %d rows; last tick %d: %+v", first.Tick, len(first.Rows), last.Tick, last.Rows)
	}
}

// An annotation edit can leave both revisions on the same image. Each settled row and its pods must carry the requested values.
func checkSettledAnnotations(t *testing.T, scenario *replay.Scenario, last replay.TickView) {
	t.Helper()
	if partition := partitionOf(scenario, last.Spec.Partition); partition != nil && *partition > 0 {
		return
	}
	var want map[string]string
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			switch event.ID {
			case "spec.rollbackTarget":
				return
			case "spec.revision":
				if event.Args.Annotations != nil {
					want = event.Args.Annotations
				}
			}
		}
	}
	for _, row := range last.Rows {
		template := last.Revisions[query.RevisionHashFromControllerRevisionName(row.RunningRevision)]
		for key, value := range want {
			checkFinalAnnotation(t, row.RunningRevision, template.Annotations, key, value)
			for _, pod := range last.Pods[row.Index] {
				checkFinalAnnotation(t, pod.Name, pod.Annotations, key, value)
			}
		}
	}
}

func checkFinalAnnotation(t *testing.T, name string, annotations map[string]string, key, want string) {
	t.Helper()
	if got, ok := annotations[key]; !ok || got != want {
		t.Errorf("%s ends with annotation %s = %q (present %t), want %q", name, key, got, ok, want)
	}
}

// An unpartitioned rollout puts every row on the target, even when the images match.
func checkFinalRevision(t *testing.T, scenario *replay.Scenario, last replay.TickView) {
	t.Helper()
	if partition := partitionOf(scenario, last.Spec.Partition); partition != nil && *partition > 0 {
		return
	}
	for _, row := range last.Rows {
		if row.RunningRevision != last.RollTarget {
			t.Errorf("tick %d: instance %d runs revision %q, want %q", last.Tick, row.Index, row.RunningRevision, last.RollTarget)
		}
	}
}

// imagesOf reads the image the Instances start on and the image the final
// spec names: the last image a spec.revision wrote, or the image a
// rollback target still names at the end.
func imagesOf(scenario *replay.Scenario) (start, final string, rollback bool) {
	start = scenario.Initial.Spec.Image
	image, target := start, ""
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			switch event.ID {
			case "spec.revision":
				if event.Args.Image != "" {
					image = event.Args.Image
				}
			case "spec.rollbackTarget":
				target = ""
				if event.Variant == "set" {
					target = event.Args.Image
				}
			}
		}
	}
	if target != "" {
		return start, target, true
	}
	return start, image, false
}

// partitionOf is the partition the Instances end under: the strategy's own
// when the pass reports one, else the canary step's, seeded in the initial
// spec or set by the last spec.partition edit.
func partitionOf(scenario *replay.Scenario, fromStrategy *int32) *int32 {
	if fromStrategy != nil {
		return fromStrategy
	}
	partition := scenario.Initial.Spec.CanaryPartition
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			if event.ID == "spec.partition" && event.Args.To != nil {
				partition = event.Args.To
			}
		}
	}
	return partition
}

// imageOfRevision is the image a stored revision's template carries, read
// off the pass's view by the hash the revision name ends in; several
// images are joined in name order.
func imageOfRevision(view replay.TickView, revision string) string {
	template := view.Revisions[query.RevisionHashFromControllerRevisionName(revision)]
	seen := map[string]bool{}
	for _, images := range []map[string]string{template.Images, template.WorkerImages} {
		for _, image := range images {
			seen[image] = true
		}
	}
	images := make([]string, 0, len(seen))
	for image := range seen {
		images = append(images, image)
	}
	sort.Strings(images)
	return strings.Join(images, ",")
}

func sum(counts map[string]int) int {
	n := 0
	for _, c := range counts {
		n += c
	}
	return n
}
