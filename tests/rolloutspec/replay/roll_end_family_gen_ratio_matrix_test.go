package replay_test

// After the push, the side must finish on version 2 with its pods serving.
var rollEndsGenRatioMatrix = []string{
	"gen-ratio-matrix-eight-engines-recreate-one",
	"gen-ratio-matrix-eight-decoders-recreate-one-slow",
	"gen-ratio-matrix-six-engines-recreate-three",
	"gen-ratio-matrix-two-decoders-recreate-one-slow",
	"gen-ratio-matrix-six-engines-recreate-three-slow",
	"gen-ratio-matrix-two-decoders-recreate-one",
	"gen-ratio-matrix-six-engines-recreate-six",
	"gen-ratio-matrix-two-decoders-recreate-two-slow",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndsGenRatioMatrix...)
}
