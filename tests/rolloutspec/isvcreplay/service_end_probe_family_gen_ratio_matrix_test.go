package isvcreplay_test

// The group finishes the roll with 16 pods serving on the 8:8 walk and
// 8 pods serving on the four 6:2 walks (TestServiceSettlesAtItsEnd).
var serviceEndsGenRatioMatrix = []string{
	"gen-ratio-matrix-eight-eight-recreate-one-slow-decode",
	"gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-twenty",
	"gen-ratio-matrix-six-two-recreate-three-one-slow-engine-tol-twenty",
	"gen-ratio-matrix-six-two-recreate-three-one-slow-decode-tol-fifty",
	"gen-ratio-matrix-six-two-recreate-six-two-slow-decode-tol-twenty",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, serviceEndsGenRatioMatrix...)
}
