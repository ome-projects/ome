// The gen-size family's rows of the table, written from the walks' facts.

package replay_test

// The walks of one and two Instances: one Instance pushed by recreate and
// in place, a scale between one and two Instances under every strategy, and
// a crash loop on the running revision beside a push at one and two
// Instances. Each ends with every Instance Ready and serving on one revision
// with no operation open. The plain surge pushes of one and two Instances
// have their rows in roll_end_test.go. The two drain-first walks at two
// Instances take their rows here.
var rollEndScenariosGenSize = []string{
	"one-instance-plain-push-recreate",
	"one-instance-plain-push-in-place",
	"one-instance-scaled-up-to-two-under-surge",
	"two-instances-scaled-down-to-one-under-surge",
	"one-instance-scaled-up-to-two-under-recreate",
	"two-instances-scaled-down-to-one-under-recreate",
	"one-instance-scaled-up-to-two-under-in-place",
	"two-instances-scaled-down-to-one-under-in-place",
	"one-instance-surge-push-crashing-at-start-policy-none",
	"one-instance-surge-push-crashing-at-start-recreate-instance",
	"one-instance-surge-push-crashing-after-load-policy-none",
	"one-instance-surge-push-crashing-after-load-recreate-instance",
	"one-instance-crashing-at-start-then-recreate-push-policy-none",
	"one-instance-crashing-at-start-then-recreate-push-recreate-instance",
	"one-instance-crashing-after-load-then-recreate-push-policy-none",
	"one-instance-crashing-after-load-then-recreate-push-recreate-instance",
	"one-instance-crashing-at-start-then-in-place-push-policy-none",
	"one-instance-crashing-at-start-then-in-place-push-recreate-instance",
	"one-instance-crashing-after-load-then-in-place-push-policy-none",
	"one-instance-crashing-after-load-then-in-place-push-recreate-instance",
	"two-instances-surge-push-last-crashing-at-start-policy-none",
	"two-instances-surge-push-last-crashing-at-start-recreate-instance",
	"two-instances-surge-push-last-crashing-after-load-policy-none",
	"two-instances-surge-push-last-crashing-after-load-recreate-instance",
	"two-instances-recreate-push-last-crashing-at-start-policy-none",
	"two-instances-recreate-push-last-crashing-at-start-recreate-instance",
	"two-instances-recreate-push-last-crashing-after-load-policy-none",
	"two-instances-recreate-push-last-crashing-after-load-recreate-instance",
	"two-instances-in-place-push-last-crashing-at-start-policy-none",
	"two-instances-in-place-push-last-crashing-at-start-recreate-instance",
	"two-instances-in-place-push-last-crashing-after-load-policy-none",
	"two-instances-in-place-push-last-crashing-after-load-recreate-instance",
	"two-instances-plain-push-in-place-one-at-a-time",
	"two-instances-plain-push-recreate-one-at-a-time",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenSize...)
}
