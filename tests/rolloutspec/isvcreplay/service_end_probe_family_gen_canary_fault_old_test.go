package isvcreplay_test

// The gen-canary-fault-old family's rows of the settled-end table: the stable side of a canary with pods that cannot pull their image.
var settledEndScenariosGenCanaryFaultOld = []string{
	// The stable side of a canary with pods that cannot pull their image: every
	// walk completes with each member on version 2 and the run closed.
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
	"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push",
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages",
	"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages",
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause",
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate",
	"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate",
	"eight-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate",
	"eight-engines-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
	"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-before-the-push",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-while-the-first-step-stages",
	"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-while-the-first-step-stages",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-during-the-second-steps-pause",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-under-the-second-steps-analysis-gate",
	"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-under-the-second-steps-analysis-gate",
	"eight-prefill-eight-decode-and-two-routers-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-last-manual-gate",
	"eight-prefill-eight-decode-and-two-routers-canary-three-stable-engine-pods-cannot-pull-their-image-at-the-last-manual-gate",
	"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-during-the-second-steps-pause",
	"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
	// gen-canary-fault-old: the held Instance's own faults
	// The same loss of one stable pod on the two-Instance shapes and at the
	// eight routed engines' manual gate: every walk completes with each
	// member on version 2 and the run closed.
	"eight-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-at-the-second-steps-manual-gate",
	"two-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
	"two-routed-engines-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
	"two-prefill-two-decode-canary-one-stable-engine-pod-cannot-pull-its-image-before-the-push",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryFaultOld...)
}
