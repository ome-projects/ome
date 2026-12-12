// This file holds the gen-competing-gang family's rows of the table, written from the walks' facts.

package replay_test

import (
	"maps"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under SurgeThenDrain while a competing gang takes the cluster's spare
// room ahead of the first replacement gang. That gang finds no node until
// the competitor is removed. Each row holds its walk to two limits. The
// first is a ceiling on the Instances' worth of live pods. The second is
// the fewest Instances that may serve once the set stood. Under a surge the
// ceiling is one gang over the count, and the minimum is the count.
var rollBudgetScenariosGenCompetingGangSurgeFirst = []rollBudget{
	{"three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 4, 3},
	{"three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", 4, 3},
	{"three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", 4, 3},
	{"three-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", 4, 3},
	{"three-gangs-of-four-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 4, 3},
	{"three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 4, 3},
	{"three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", 4, 3},
	{"three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", 4, 3},
	{"three-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", 4, 3},
	{"three-gangs-of-two-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 4, 3},
	{"two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", 3, 2},
	{"two-gangs-of-eight-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", 3, 2},
	{"two-gangs-of-eight-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", 3, 2},
	{"two-gangs-of-four-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-in-part", 3, 2},
	{"two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-placed-whole", 3, 2},
	{"two-gangs-of-two-surge-competitor-holds-the-spare-room-first-new-gang-waits-then-worker-placed-first", 3, 2},
	{"two-gangs-of-two-surge-competitor-takes-the-spare-room-as-the-push-lands-first-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under SurgeThenDrain while a competing gang takes the room the first old
// gang leaves. The second replacement gang finds no node until the
// competitor is removed. Each row holds its walk to two limits. The first
// is a ceiling on the Instances' worth of live pods. The second is the
// fewest Instances that may serve once the set stood. Under a surge the
// ceiling is one gang over the count, and the minimum is the count.
var rollBudgetScenariosGenCompetingGangSurgeSecond = []rollBudget{
	{"two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-worker-placed-first", 3, 2},
	{"two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-whole", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-worker-placed-first", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-in-part", 3, 2},
	{"two-gangs-of-four-surge-competitor-takes-the-first-freed-room-second-new-gang-waits-then-placed-whole", 3, 2},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the first old gang leaves. The rebuilt gang finds no node until the
// competitor is removed. Each row holds its walk to two limits. The first
// is a ceiling on the Instances' worth of live pods. The second is the
// fewest Instances that may serve once the set stood. Under a rebuild the
// ceiling is the count, and the minimum is one gang under it.
var rollBudgetScenariosGenCompetingGangRebuiltFirst = []rollBudget{
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 3, 2},
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 3, 2},
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 3, 2},
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 3, 2},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the second old gang leaves. The second rebuilt gang finds no node
// until the competitor is removed. Each row holds its walk to two limits.
// The first is a ceiling on the Instances' worth of live pods. The second
// is the fewest Instances that may serve once the set stood. Under a
// rebuild the ceiling is the count, and the minimum is one gang under it.
var rollBudgetScenariosGenCompetingGangRebuiltSecond = []rollBudget{
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-worker-placed-first", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole", 2, 1},
}

// These walks of gen-competing-gang and gen-competitor-kept-and-closed push
// under RecreatePod or InPlaceIfPossible while a competing gang takes the
// room the first old gang leaves. The competitor stays to the end of the
// walk. Each row holds its walk to two limits. The first is a ceiling on
// the Instances' worth of live pods. The second is the fewest Instances
// that may serve once the set stood. Under a rebuild the ceiling is the
// count, and the minimum is one gang under it.
var rollBudgetScenariosGenCompetingGangKept = []rollBudget{
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-default-scheduler", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-to-the-end-gang-scheduler", 2, 1},
}

// These annotation-push walks of gen-competing-gang push three gangs while a competing gang takes the room the first old gang leaves. The first rebuilt gang waits for it.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationFirstThree = []rollBudget{
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 3, 2},
}

// These annotation-push walks of gen-competing-gang push two gangs while a competing gang takes the room the first old gang leaves. The first rebuilt gang waits for it.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationFirstTwoWide = []rollBudget{
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
}

// These annotation-push walks of gen-competing-gang push two gangs while a competing gang takes the room the first old gang leaves. The first rebuilt gang waits for it.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationFirstTwoNarrow = []rollBudget{
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
}

// These annotation-push walks of gen-competing-gang push while a competing gang takes the room the second old gang leaves. The second rebuilt gang waits for it.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationSecondTwoWide = []rollBudget{
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-eight-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-eight-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-four-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
}

// These annotation-push walks of gen-competing-gang push while a competing gang takes the room the second old gang leaves. The second rebuilt gang waits for it.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationSecondTwoNarrow = []rollBudget{
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-then-placed-whole-annotation-push", 2, 1},
}

// These annotation-push walks of gen-competing-gang stage the orders a scheduler can show when room is short: the pods of a drained gang end apart, a worker is told no node first, or a worker is placed first.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationOrdersThree = []rollBudget{
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", 3, 2},
	{"three-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", 3, 2},
	{"three-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", 3, 2},
}

// These annotation-push walks of gen-competing-gang stage the orders a scheduler can show when room is short: the pods of a drained gang end apart, a worker is told no node first, or a worker is placed first.
// Each row holds its walk to a ceiling on the Instances' worth of
// live pods and the fewest Instances that may serve once the set stood.
var rollBudgetScenariosGenCompetingGangAnnotationOrdersTwo = []rollBudget{
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", 2, 1},
	{"two-gangs-of-two-in-place-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-old-gang-ends-pod-by-pod-then-placed-in-part-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-then-worker-placed-first-annotation-push", 2, 1},
	{"two-gangs-of-two-recreate-competitor-takes-the-first-freed-room-first-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part-annotation-push", 2, 1},
}

func init() {
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangSurgeFirst...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangSurgeSecond...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangRebuiltFirst...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangRebuiltSecond...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangKept...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationFirstThree...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationFirstTwoWide...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationFirstTwoNarrow...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationSecondTwoWide...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationSecondTwoNarrow...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationOrdersThree...)
	rollBudgetScenarios = append(rollBudgetScenarios, rollBudgetScenariosGenCompetingGangAnnotationOrdersTwo...)
}

func TestServingGangNeedsItsWorkerWhileTheNextGangWaits(t *testing.T) {
	const name = "two-gangs-of-four-in-place-competitor-takes-the-second-freed-room-second-rebuilt-gang-waits-worker-told-no-node-first-then-placed-in-part"
	reader := rollBudgetReader{want: rollBudget{name, 2, 1}}
	sawWait := false
	observeWalk(t, name, func(view replay.TickView) {
		if got := reader.read(view); len(got) != 0 {
			t.Fatalf("the recorded gangs exceeded their budget: %v", got)
		}
		if view.Tick != 11 {
			return
		}
		sawWait = true
		view.Pods = maps.Clone(view.Pods)
		view.Pods[0] = slices.DeleteFunc(slices.Clone(view.Pods[0]), func(pod *corev1.Pod) bool {
			return pod.Labels[query.LabelRunner] == workloadtypes.RunnerWorker && pod.Labels[query.LabelPodOrdinal] == "0"
		})
		want := []string{"tick 11: 0 complete gangs serve, below the minimum of 1"}
		if got := reader.read(view); !slices.Equal(got, want) {
			t.Errorf("gang 0 has only %d pods while gang 1 waits: got %v, want %v", len(view.Pods[0]), got, want)
		}
	})
	if !sawWait {
		t.Fatal("the scheduler must refuse gang 1 during the walk")
	}
}
