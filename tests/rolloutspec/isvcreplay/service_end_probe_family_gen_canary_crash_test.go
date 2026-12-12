package isvcreplay_test

// The canary ends with all eight engines serving version 2.
var settledEndScenariosGenCanaryCrash = []string{
	"gen-canary-crash-service-pod-back-after-step-starts-surge-one-policy-none",
	"gen-canary-crash-service-pod-back-after-step-starts-surge-two-policy-none",
	"gen-canary-crash-service-pod-back-at-second-step-surge-one-policy-none",
	"gen-canary-crash-service-pod-back-at-second-step-surge-one-recreate-on-restart",
	"gen-canary-crash-service-pod-back-at-second-step-surge-two-policy-none",
	"gen-canary-crash-service-pod-back-at-second-step-surge-two-recreate-on-restart",
	"gen-canary-crash-service-pod-back-in-first-pause-surge-one-policy-none",
	"gen-canary-crash-service-pod-back-in-first-pause-surge-one-recreate-on-restart",
	"gen-canary-crash-service-pod-back-in-first-pause-surge-two-policy-none",
	"gen-canary-crash-service-pod-back-in-first-pause-surge-two-recreate-on-restart",
	"gen-canary-crash-service-pull-back-after-starts-surge-one-recreate-on-restart",
	"gen-canary-crash-service-pull-back-after-starts-surge-two-recreate-on-restart",
	"gen-canary-crash-service-pull-back-at-second-step-surge-one-recreate-on-restart",
	"gen-canary-crash-service-pull-back-at-second-step-surge-two-recreate-on-restart",
	"gen-canary-crash-service-pull-back-in-first-pause-surge-one-recreate-on-restart",
	"gen-canary-crash-service-pull-back-in-first-pause-surge-two-recreate-on-restart",
	"gen-canary-crash-service-pull-pod-back-after-step-starts-surge-two-policy-none",
	"gen-canary-crash-service-pull-pod-back-at-second-step-surge-two-policy-none",
	"gen-canary-crash-service-pull-pod-back-in-first-pause-surge-two-policy-none",
	"gen-canary-crash-service-start-back-after-step-starts-surge-two-policy-none",
	"gen-canary-crash-service-start-back-at-second-step-surge-one-recreate-on-restart",
	"gen-canary-crash-service-start-back-at-second-step-surge-two-policy-none",
	"gen-canary-crash-service-start-back-at-second-step-surge-two-recreate-on-restart",
	"gen-canary-crash-service-start-back-in-first-pause-surge-one-recreate-on-restart",
	"gen-canary-crash-service-start-back-in-first-pause-surge-two-policy-none",
	"gen-canary-crash-service-start-back-in-first-pause-surge-two-recreate-on-restart",
}

var stableReturnsDuringSecondSplit = []string{
	"gen-canary-crash-service-start-second-split-before-stable-return-surge-two-policy-none",
	"gen-canary-crash-service-pull-second-split-before-stable-return-surge-two-policy-none",
	"gen-canary-crash-service-pull-second-split-before-stable-return-surge-two-recreate-on-restart",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenCanaryCrash...)
	settledEndScenarios = append(settledEndScenarios, stableReturnsDuringSecondSplit...)
}
