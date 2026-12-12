package isvcreplay_test

// The gen-restart family's rows of the settled-end table: a prefill/decode
// service with two routers and no rollout group, settled, while the pod of
// one engine Instance is deleted by hand and the Instance is rebuilt on its
// running revision; no run opens and every other Instance keeps its pods.
var settledEndScenariosGenRestart = []string{
	"four-engines-four-decoders-and-two-routers-with-no-group-settled-engine-instance-three-pod-deleted-by-hand-and-rebuilt",
	"two-engines-two-decoders-and-two-routers-with-no-group-settled-engine-instance-one-pod-deleted-by-hand-and-rebuilt",
}

func init() {
	settledEndScenarios = append(settledEndScenarios, settledEndScenariosGenRestart...)
}
