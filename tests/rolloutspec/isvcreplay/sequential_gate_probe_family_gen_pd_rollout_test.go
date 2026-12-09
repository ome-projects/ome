package isvcreplay_test

import "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"

// Rows of the Sequential gate probe for walks that push both sides of a
// prefill/decode service under a chain. Every walk's record is held to its
// golden. The ticks named here are held to the chain's rule: the later
// side is held while the first rolls and admitted once the first
// converges, and after a push back the first side is active again.
var sequentialGateExpectationsGenPdRollout = map[string]map[int]map[v1beta1.ComponentType]sequentialGateExpectation{
	"chain-prefill-first-four-four-surge-one-beside-surge-one-slow-decode-first-new-prefill-pod-crash-loops-at-start-set-back-while-held": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-two-two-recreate-one-beside-recreate-one-manager-restarted-as-the-push-lands-set-back-at-the-first-new-pod": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-four-two-recreate-one-beside-in-place-one-two-routers-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-four-four-in-place-one-beside-in-place-one-two-routers-slow-prefill-first-new-decode-pod-crash-loops-after-ready-set-back-while-held": {
		4:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		12: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-two-two-surge-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-never-passes-readiness-set-back-while-held": {
		4: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-two-six-surge-one-beside-in-place-two-two-routers-slow-decode-manager-restarted-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		11: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-decode-first-two-two-in-place-one-beside-surge-one-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {},
	"chain-decode-first-four-four-in-place-one-beside-in-place-one-manager-restarted-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		13: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-eight-four-surge-two-beside-in-place-one-two-routers-slow-decode-runtime-edited-at-the-first-new-pod": {
		4:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		16: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-four-four-recreate-one-beside-in-place-one-two-routers-third-revision-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		16: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-four-four-in-place-one-beside-recreate-one-two-routers-slow-decode-third-revision-at-the-first-new-pod": {
		4:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		16: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-two-six-recreate-one-beside-recreate-two-runtime-edited-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		14: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-after-ready-set-back-while-held": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		8: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-four-two-in-place-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-cannot-pull-its-image-set-back-while-held": {
		4: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-one-three-surge-one-beside-recreate-one-slow-prefill-runtime-edited-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		14: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-one-three-in-place-one-beside-surge-one-two-routers-slow-prefill-third-revision-at-the-first-new-pod": {
		4:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		10: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-one-three-in-place-one-beside-surge-one-slow-decode-runtime-edited-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		14: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-four-four-surge-one-beside-recreate-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-one-three-surge-one-beside-in-place-one-slow-prefill-manager-restarted-at-the-first-new-pod": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		7: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-prefill-first-two-two-recreate-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		8: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-prefill-first-two-six-recreate-one-beside-recreate-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {
		4: {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-prefill-first-four-four-in-place-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod": {
		4:  {v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
		13: {v1beta1.DecoderComponent: {allowed: true}, v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-four-two-surge-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held": {
		4: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-four-four-surge-one-beside-in-place-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {},
	"chain-decode-first-one-three-recreate-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		11: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-decode-first-two-two-recreate-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held": {
		4: {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
	},
	"chain-decode-first-two-six-in-place-one-beside-in-place-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {},
	"chain-decode-first-two-six-recreate-one-beside-recreate-two-two-routers-plain-push": {
		4:  {v1beta1.EngineComponent: {reason: "Sequential waiting on decoder"}},
		10: {v1beta1.EngineComponent: {allowed: true}, v1beta1.DecoderComponent: {reason: "Sequential waiting on engine"}},
	},
	"chain-decode-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod": {},
}

func init() {
	for name, ticks := range sequentialGateExpectationsGenPdRollout {
		sequentialGateExpectations[name] = ticks
	}
}
