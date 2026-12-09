// The gen-tight family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-tight run to their end. Two gangs of two or three pods
// are pushed under SurgeThenDrain or RecreatePod. Every node is cordoned
// until the wait has shown, or a quota stands that each rebuilt gang fits.
// Each walk ends with every gang Ready on version 2 and nothing held.
var rollEndScenariosGenTight = []string{
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-a-gang-ends-pod-by-pod-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-after-one-refused-create-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenTight...)
}
