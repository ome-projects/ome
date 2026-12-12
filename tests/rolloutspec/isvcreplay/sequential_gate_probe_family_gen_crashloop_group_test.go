// Rows of the Sequential gate probe for walks that break a prefill Instance under a chain, written from the walks' facts.

package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// The rows of the Sequential gate probe for these walks: both sides pushed
// under a chain, the engine first, with a prefill Instance broken on version 1
// as the push lands or one pass after the roll's first start. Every walk's
// record is held to its golden; the ticks named here are held to the
// chain's rule: the decoder is held from the pass that opens the run to
// the pass before the engine's last Instance lands, and is admitted on the
// pass that reads the engine done, with the engine then waiting on it.
var sequentialGateExpectationsGenCrashloopGroup = map[string]map[int]map[v1beta1.ComponentType]sequentialGateExpectation{
	"four-four-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		10: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		11: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"four-four-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		11: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		12: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"four-four-sequential-surge-one-highest-prefill-crash-as-the-push-lands": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		14: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		15: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"four-four-sequential-surge-one-highest-prefill-crash-once-the-roll-runs": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		15: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		16: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"three-three-sequential-drain-first-one-highest-prefill-crash-as-the-push-lands": {
		3: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		8: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		9: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"three-three-sequential-drain-first-one-highest-prefill-crash-once-the-roll-runs": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		9:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		10: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"two-two-sequential-surge-one-highest-prefill-crash-as-the-push-lands": {
		3: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		8: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		9: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"two-two-sequential-surge-one-highest-prefill-crash-once-the-roll-runs": {
		3:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		9:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		10: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
}

func init() {
	for name, ticks := range sequentialGateExpectationsGenCrashloopGroup {
		sequentialGateExpectations[name] = ticks
	}
}
