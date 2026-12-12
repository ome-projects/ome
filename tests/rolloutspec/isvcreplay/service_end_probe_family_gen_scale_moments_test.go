package isvcreplay_test

var serviceEndGenScaleMoments = []string{
	"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-closed-roll",
	"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-finished",
	"gen-scale-moments-bluegreen-16-recreate-25pct-to-24-one-left",
	"gen-scale-moments-canary-16-recreate-10pct-to-8-before-close",
	"gen-scale-moments-canary-16-recreate-10pct-to-8-run-closed",
	"gen-scale-moments-canary-16-surge-10pct-to-24-before-close",
	"gen-scale-moments-canary-16-surge-10pct-to-24-run-closed",
	"gen-scale-moments-canary-8-in-place-2-to-4-before-close",
	"gen-scale-moments-canary-8-in-place-2-to-4-run-closed",
	"gen-scale-moments-canary-8-in-place-25pct-to-6-second-split",
	"gen-scale-moments-canary-8-in-place-25pct-to-6-pause-expired",
	"gen-scale-moments-canary-8-in-place-25pct-to-6-timer-first",
	"gen-scale-moments-canary-8-recreate-2-to-12-before-close",
	"gen-scale-moments-canary-8-recreate-2-to-12-run-closed",
	"gen-scale-moments-canary-8-recreate-25pct-to-6-second-split",
	"gen-scale-moments-canary-8-recreate-25pct-to-6-pause-expired",
	"gen-scale-moments-canary-8-recreate-25pct-to-6-timer-first",
	"gen-scale-moments-canary-8-surge-1-to-12-before-close",
	"gen-scale-moments-canary-8-surge-1-to-12-run-closed",
	"gen-scale-moments-canary-8-surge-1-to-4-before-close",
	"gen-scale-moments-canary-8-surge-1-to-4-run-closed",
	"gen-scale-moments-canary-8-surge-1-to-4-second-split",
	"gen-scale-moments-canary-8-surge-1-to-4-pause-expired",
	"gen-scale-moments-canary-8-surge-1-to-4-timer-first",
	"gen-scale-moments-canary-8-surge-1-to-7-before-close",
	"gen-scale-moments-canary-8-surge-1-to-7-run-closed",
	"gen-scale-moments-canary-8-surge-1-to-7-second-split",
	"gen-scale-moments-canary-8-surge-1-to-7-pause-expired",
	"gen-scale-moments-canary-8-surge-1-to-7-timer-first",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndGenScaleMoments...)
}
