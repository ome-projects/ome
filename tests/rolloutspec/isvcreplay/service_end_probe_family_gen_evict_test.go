package isvcreplay_test

// The gen-evict family's rows of the settled-end table: one pod evicted
// beside an engine operation, with the routers and the decode side in
// view. Every walk ends with each Component at its count, every row
// Ready on the revision the operator left it on and nothing held.
var settledEndScenariosGenEvict = []string{
	"four-engines-two-routers-no-group-recreate-push-new-pod-evicted",
	"four-engines-two-routers-no-group-rollback-pod-evicted",
	"four-engines-two-routers-no-group-rollback-pod-evicted-twice",
	"four-engines-two-routers-no-group-runtime-edit-pod-evicted",
	"four-engines-two-routers-no-group-runtime-edit-pod-evicted-twice",
	"four-engines-two-routers-no-group-scale-down-pod-evicted",
	"four-engines-two-routers-no-group-scale-down-pod-evicted-twice",
	"four-engines-two-routers-no-group-scale-up-pod-evicted",
	"four-engines-two-routers-no-group-settled-engine-pod-evicted-once",
	"four-engines-two-routers-no-group-surge-push-new-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-recreate-push-new-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-rollback-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-rollback-pod-evicted-twice",
	"prefill-decode-four-four-two-routers-no-group-runtime-edit-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-runtime-edit-pod-evicted-twice",
	"prefill-decode-four-four-two-routers-no-group-scale-down-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-scale-down-pod-evicted-twice",
	"prefill-decode-four-four-two-routers-no-group-scale-up-pod-evicted",
	"prefill-decode-four-four-two-routers-no-group-surge-push-new-pod-evicted",
	"prefill-decode-two-two-no-group-recreate-push-decoder-evicted-at-first-new-pod",
	"prefill-decode-two-two-no-group-surge-push-decoder-evicted-at-first-new-pod",
	"prefill-decode-two-two-two-routers-no-group-rollback-pod-evicted",
	"prefill-decode-two-two-two-routers-no-group-rollback-pod-evicted-twice",
	"prefill-decode-two-two-two-routers-no-group-runtime-edit-pod-evicted",
	"prefill-decode-two-two-two-routers-no-group-runtime-edit-pod-evicted-twice",
	"prefill-decode-two-two-two-routers-no-group-scale-down-pod-evicted",
	"prefill-decode-two-two-two-routers-no-group-scale-down-pod-evicted-twice",
	"prefill-decode-two-two-two-routers-no-group-scale-up-pod-evicted",
	"two-engines-two-routers-no-group-recreate-push-new-pod-evicted",
	"two-engines-two-routers-no-group-rollback-pod-evicted",
	"two-engines-two-routers-no-group-rollback-pod-evicted-twice",
	"two-engines-two-routers-no-group-runtime-edit-pod-evicted",
	"two-engines-two-routers-no-group-runtime-edit-pod-evicted-twice",
	"two-engines-two-routers-no-group-scale-down-pod-evicted",
	"two-engines-two-routers-no-group-scale-down-pod-evicted-twice",
	"two-engines-two-routers-no-group-scale-up-pod-evicted",
	"two-engines-two-routers-no-group-settled-engine-pod-evicted-once",
	"two-engines-two-routers-no-group-surge-push-old-pod-evicted",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenEvict...)
}
