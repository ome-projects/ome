package replay_test

// Each Instance must settle on the desired revision with no operation open.
var rollEndScenariosGenRuntimeEditsBatch2 = []string{
	"gen-runtime-edits-four-engines-env-after-the-last-pod-is-patched",
	"gen-runtime-edits-four-engines-in-place-push-then-image-edit-at-rotating-first-new-pod",
	"gen-runtime-edits-four-engines-in-place-scale-four-to-five",
	"gen-runtime-edits-four-engines-in-place-image-edit-at-idle",
	"gen-runtime-edits-four-engines-recreate-image-edit-at-idle",
	"gen-runtime-edits-four-engines-recreate-crash-repair-at-idle",
	"gen-runtime-edits-four-engines-recreate-push-at-idle",
	"gen-runtime-edits-four-engines-recreate-still-at-idle",
	"gen-runtime-edits-three-decoders-in-place-still-at-idle",
	"gen-runtime-edits-three-decoders-recreate-push-at-idle",
	"gen-runtime-edits-three-decoders-recreate-still-at-idle",
	"gen-runtime-edits-three-engines-in-place-still-at-idle",
	"gen-runtime-edits-three-engines-recreate-crash-repair-at-idle",
	"gen-runtime-edits-three-engines-recreate-push-at-idle",
	"gen-runtime-edits-two-gangs-in-place-crash-repair-at-idle",
	"gen-runtime-edits-two-gangs-in-place-held-then-image-edit",
	"gen-runtime-edits-two-gangs-in-place-still-at-idle",
	"gen-runtime-edits-two-gangs-in-place-width-one-to-two-at-idle",
	"gen-runtime-edits-two-gangs-recreate-crash-then-image-edit",
	"gen-runtime-edits-two-gangs-recreate-held-then-image-edit",
	"gen-runtime-edits-two-gangs-recreate-push-at-idle",
	"gen-runtime-edits-two-gangs-recreate-width-one-to-two-at-idle",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenRuntimeEditsBatch2...)
}
