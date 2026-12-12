package isvcreplay_test

// The gen-pd-rollout family's rows of the settled-end table: both sides of
// a prefill/decode service pushed under a Sequential chain, plain, with a
// manager restart, a node loss or a pod deleted by hand on the roll, a
// third revision or a runtime edit landing on it, or version 1 set back at
// the first new pod or on a held roll; every walk ends with each member
// settled on the revision it was left on.
var settledEndScenariosGenPdRollout = []string{
	"chain-prefill-first-four-four-surge-one-beside-surge-one-slow-decode-first-new-prefill-pod-crash-loops-at-start-set-back-while-held",
	"chain-prefill-first-two-two-recreate-one-beside-recreate-one-manager-restarted-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-prefill-first-four-two-recreate-one-beside-in-place-one-two-routers-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-prefill-first-four-four-in-place-one-beside-in-place-one-two-routers-slow-prefill-first-new-decode-pod-crash-loops-after-ready-set-back-while-held",
	"chain-decode-first-two-two-surge-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-never-passes-readiness-set-back-while-held",
	"chain-decode-first-two-six-surge-one-beside-in-place-two-two-routers-slow-decode-manager-restarted-at-the-first-new-pod",
	"chain-decode-first-two-two-in-place-one-beside-surge-one-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-decode-first-four-four-in-place-one-beside-in-place-one-manager-restarted-at-the-first-new-pod",
	"chain-prefill-first-eight-four-surge-two-beside-in-place-one-two-routers-slow-decode-runtime-edited-at-the-first-new-pod",
	"chain-decode-first-four-four-recreate-one-beside-in-place-one-two-routers-third-revision-at-the-first-new-pod",
	"chain-prefill-first-four-four-in-place-one-beside-recreate-one-two-routers-slow-decode-third-revision-at-the-first-new-pod",
	"chain-decode-first-two-six-recreate-one-beside-recreate-two-runtime-edited-at-the-first-new-pod",
	"chain-prefill-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-after-ready-set-back-while-held",
	"chain-decode-first-four-two-in-place-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-cannot-pull-its-image-set-back-while-held",
	"chain-decode-first-one-three-surge-one-beside-recreate-one-slow-prefill-runtime-edited-at-the-first-new-pod",
	"chain-prefill-first-one-three-in-place-one-beside-surge-one-two-routers-slow-prefill-third-revision-at-the-first-new-pod",
	"chain-decode-first-one-three-in-place-one-beside-surge-one-slow-decode-runtime-edited-at-the-first-new-pod",
	"chain-prefill-first-four-four-surge-one-beside-recreate-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-prefill-first-one-three-surge-one-beside-in-place-one-slow-prefill-manager-restarted-at-the-first-new-pod",
	"chain-prefill-first-two-two-recreate-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held",
	"chain-prefill-first-two-six-recreate-one-beside-recreate-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-prefill-first-four-four-in-place-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod",
	"chain-decode-first-four-two-surge-one-beside-surge-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held",
	"chain-decode-first-four-four-surge-one-beside-in-place-one-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-decode-first-one-three-recreate-one-beside-surge-one-slow-prefill-manager-restarted-at-the-first-new-pod",
	"chain-decode-first-two-two-recreate-one-beside-recreate-one-two-routers-slow-decode-first-new-decode-pod-crash-loops-at-start-set-back-while-held",
	"chain-decode-first-two-six-in-place-one-beside-in-place-two-slow-decode-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
	"chain-decode-first-two-six-recreate-one-beside-recreate-two-two-routers-plain-push",
	"chain-decode-first-two-two-recreate-one-beside-in-place-one-two-routers-slow-prefill-prefill-node-lost-as-the-push-lands-set-back-at-the-first-new-pod",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenPdRollout...)
}
