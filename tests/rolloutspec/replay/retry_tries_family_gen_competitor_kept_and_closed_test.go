// This file holds the gen-competitor-kept-and-closed family's rows of the table, written from the walks' facts.

package replay_test

// These walks of gen-competitor-kept-and-closed push while a competing gang
// takes freed room and stays to the end of the walk. The rows read these
// walks for their tries. Each gang opens one try, and the wait for a node
// opens no further try: the pod set stands still while the wait shows.
var retryTryReadingsGenCompetitorKeptAndClosed = []retryTryReading{
	{scenario: "kept-competitor-gangs-of-two-recreate-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-recreate-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-recreate-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-recreate-second-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-in-place-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-in-place-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-in-place-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-two-in-place-second-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-recreate-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-recreate-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-recreate-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-recreate-second-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-in-place-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-in-place-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-in-place-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-four-in-place-second-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-recreate-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-recreate-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-recreate-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-recreate-second-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-in-place-first-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-in-place-first-waits-to-end-default-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-in-place-second-waits-to-end-gang-scheduler", most: 1},
	{scenario: "kept-competitor-gangs-of-eight-in-place-second-waits-to-end-default-scheduler", most: 1},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenCompetitorKeptAndClosed...)
}
