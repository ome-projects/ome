package isvcreplay_test

// The gen-fault family's rows of the settled-end table: a decoder pod lost while the engine rolls.
var settledEndScenariosGenFault = []string{
	// The pod-deleted-by-hand walks: a decoder pod lost while the engine rolls with no group.
	"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands",
	"prefill-decode-two-two-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod",
	"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands",
	"prefill-decode-four-four-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod",
	"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-as-the-push-lands",
	"prefill-decode-eight-eight-no-group-beside-two-routers-engine-pushed-a-decoder-pod-lost-at-the-first-new-engine-pod",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenFault...)
}
