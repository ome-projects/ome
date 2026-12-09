package isvcreplay_test

// The gen-canary-fault-new family's rows of the settled-end table: a canary
// whose first new pod breaks and that completes all the same, after a fix
// push toward version 3 or once the break goes away.
var settledEndScenariosGenCanaryFaultNew = []string{
	// Every walk ends with the run closed and each pushed member on its
	// final revision: version 3 after a fix push, version 2 when the first
	// pod was only late, placed late, or never broke.
	"eight-engines-canary-never-ready-stop-fix-push",
	"eight-engines-canary-pod-dies-in-the-pause-fix-push",
	"eight-engines-canary-first-pod-late-completes",
	"eight-engines-canary-four-steps-complete",
	"eight-engines-canary-pod-unplaceable-then-placed",
	"prefill-decode-router-eight-eight-two-canary-never-ready-stop-fix-push",
	"prefill-decode-router-eight-eight-two-canary-pod-dies-in-the-pause-fix-push",
	"prefill-decode-router-eight-eight-two-canary-first-pod-late-completes",
	"prefill-decode-router-eight-eight-two-canary-four-steps-complete",
	"eight-prefill-eight-decode-canary-pod-unplaceable-then-placed",
	"eight-routed-engines-canary-never-ready-stop-fix-push",
	"eight-routed-engines-canary-pod-dies-in-the-pause-fix-push",
	"eight-routed-engines-canary-first-pod-late-completes",
	"eight-routed-engines-canary-four-steps-complete",
	"eight-routed-engines-canary-pod-unplaceable-then-placed",
	"two-engines-canary-never-ready-stop-fix-push",
	"two-engines-canary-pod-dies-in-the-pause-fix-push",
	"two-engines-canary-first-pod-late-completes",
	"two-engines-canary-four-steps-complete",
	"two-engines-canary-pod-unplaceable-then-placed",
	"two-routed-engines-canary-never-ready-stop-fix-push",
	"two-routed-engines-canary-pod-dies-in-the-pause-fix-push",
	"two-routed-engines-canary-first-pod-late-completes",
	"two-routed-engines-canary-four-steps-complete",
	"two-routed-engines-canary-pod-unplaceable-then-placed",
	"two-prefill-two-decode-canary-never-ready-stop-fix-push",
	"two-prefill-two-decode-canary-pod-dies-in-the-pause-fix-push",
	"two-prefill-two-decode-canary-first-pod-late-completes",
	"two-prefill-two-decode-canary-four-steps-complete",
	"two-prefill-two-decode-canary-pod-unplaceable-then-placed",
	"eight-engines-gated-canary-never-ready-stop-fix-push",
	"eight-engines-canary-pod-dies-after-the-pause-fix-push",
	"prefill-decode-router-eight-eight-two-gated-canary-never-ready-stop-fix-push",
	"prefill-decode-router-eight-eight-two-canary-pod-dies-after-the-pause-fix-push",
	"eight-engines-policy-canary-never-ready-stop-fix-push",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryFaultNew...)
}
