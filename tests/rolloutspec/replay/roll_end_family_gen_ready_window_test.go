// The gen-ready-window family's rows of the table, written from the walks' facts.

package replay_test

// The walks of the Instance lane this family adds: three single-pod
// Instances or three gangs of a leader and one worker under
// minReadySeconds, pushed, edited in place, scaled up, or pushed onto a
// version that keeps exiting and then fixed. Each ends with every Instance
// Ready on the last version pushed and nothing held.
var rollEndScenariosGenReadyWindow = []string{
	"three-gangs-of-two-recreate-ninety-second-window-plain-push",
	"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up",
	"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up",
	"three-gangs-of-two-recreate-thirty-second-window-plain-push",
	"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up",
	"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up",
	"three-gangs-of-two-surge-ninety-second-window-plain-push",
	"three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-one-down-ninety-second-window-plain-push",
	"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-one-down-no-window-plain-push",
	"three-gangs-of-two-surge-one-down-thirty-second-window-plain-push",
	"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-thirty-second-window-plain-push",
	"three-gangs-of-two-surge-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-gangs-of-two-surge-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-instances-in-place-ninety-second-window-image-edit",
	"three-instances-recreate-ninety-second-window-plain-push",
	"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-recreate-ninety-second-window-scaled-up-to-four",
	"three-instances-recreate-thirty-second-window-plain-push",
	"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-recreate-thirty-second-window-scaled-up-to-four",
	"three-instances-surge-ninety-second-window-plain-push",
	"three-instances-surge-one-down-ninety-second-window-plain-push",
	"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-surge-one-down-no-window-plain-push",
	"three-instances-surge-one-down-thirty-second-window-plain-push",
	"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed",
	"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed",
	"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up",
	"three-instances-surge-thirty-second-window-plain-push",
}

func init() {
	rollEndScenarios = append(rollEndScenarios, rollEndScenariosGenReadyWindow...)
}
