// This file holds the gen-competitor-kept-and-closed family's rows of the table, written from the walks' facts.

package replay_test

// Every walk of gen-competitor-kept-and-closed is read for the gang's
// unity, at two, four and eight pods a gang. No gang holds live pods of
// two versions or more pods than its width. That holds while a gang
// waits for a node. It holds where a drained gang ends pod by pod, or a
// worker hears no node a tick before its leader.
var wideGangUnityWalksGenCompetitorKeptAndClosed = []string{
	"kept-competitor-gangs-of-two-recreate-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-two-recreate-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-two-recreate-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-two-recreate-second-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-two-in-place-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-two-in-place-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-two-in-place-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-two-in-place-second-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-four-recreate-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-four-recreate-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-four-recreate-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-four-recreate-second-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-four-in-place-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-four-in-place-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-four-in-place-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-four-in-place-second-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-eight-recreate-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-eight-recreate-second-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-eight-in-place-first-waits-to-end-default-scheduler",
	"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-gang-scheduler",
	"kept-competitor-gangs-of-eight-in-place-second-waits-to-end-default-scheduler",
}

func init() {
	wideGangUnityWalks = append(wideGangUnityWalks, wideGangUnityWalksGenCompetitorKeptAndClosed...)
}
