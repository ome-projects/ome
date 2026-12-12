// The gen-tight family's rows of the table, written from the walks' facts.

package replay_test

// Every walk of gen-tight's engine half is read for the gang's unity, at
// two and three pods a gang. In most of them a gang waits for a node. In
// some the scheduler places one member a tick before another, or the pods
// of a gang end a tick apart. No gang holds live pods of two versions or
// more pods than its width.
var wideGangUnityWalksGenTight = []string{
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-three-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-three-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-recreate-every-node-cordoned-first-rebuilt-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-a-gang-ends-pod-by-pod-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-after-one-refused-create-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-default-scheduler",
	"two-gangs-of-two-recreate-quota-one-pod-short-of-a-gang-each-rebuilt-gang-fits-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-a-gang-ends-pod-by-pod-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-past-the-placement-grace-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-placed-whole-gang-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-then-worker-placed-first-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-past-the-placement-grace-default-scheduler",
	"two-gangs-of-two-surge-every-node-cordoned-first-new-gang-waits-worker-told-first-then-placed-in-part-default-scheduler",
	"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-default-scheduler",
	"two-gangs-of-two-surge-quota-one-pod-short-of-a-gang-nothing-created-to-the-end-gang-scheduler",
}

func init() {
	wideGangUnityWalks = append(wideGangUnityWalks, wideGangUnityWalksGenTight...)
}
