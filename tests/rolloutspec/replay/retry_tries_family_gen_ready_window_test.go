// The gen-ready-window family's rows of the table, written from the walks' facts.

package replay_test

// The family's walks of three single-pod Instances and a healthy change: a
// push under each strategy and budget, an image edit applied in place, a
// scale from three to four, read for their tries. A healthy roll starts
// each Instance once. A gang surge counts two for one slot: the slot is
// first the gang that leaves and later the place of the next replacement.
var retryTryReadingsGenReadyWindowSinglePodsPlain = []retryTryReading{
	{scenario: "three-instances-recreate-ninety-second-window-plain-push", most: 1},
	{scenario: "three-instances-recreate-thirty-second-window-plain-push", most: 1},
	{scenario: "three-instances-surge-ninety-second-window-plain-push", most: 1},
	{scenario: "three-instances-surge-one-down-ninety-second-window-plain-push", most: 1},
	{scenario: "three-instances-surge-one-down-no-window-plain-push", most: 1},
	{scenario: "three-instances-surge-one-down-thirty-second-window-plain-push", most: 1},
	{scenario: "three-instances-surge-thirty-second-window-plain-push", most: 1},
}

// The family's walks of three single-pod Instances rebuilt in place of the
// old pod, pushed onto a version whose runner exits a few seconds after it
// is up, held after three tries and then fixed, read for their tries. Each
// declares updateRetry.maxAttempts 3. One slot starts toward the pushed
// version three times, the retry record then reads Held, and nothing more
// starts toward that version. The fix is a version with a count of its own.
var retryTryReadingsGenReadyWindowSinglePodsRecreateCrash = []retryTryReading{
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
}

// The family's walks of three single-pod Instances replaced by a surge,
// pushed onto a version whose runner exits a few seconds after it is up,
// held after three tries and then fixed, read for their tries. Each
// declares updateRetry.maxAttempts 3. One slot starts toward the pushed
// version three times, the retry record then reads Held, and nothing more
// starts toward that version. The fix is a version with a count of its own.
var retryTryReadingsGenReadyWindowSinglePodsSurgeCrash = []retryTryReading{
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", most: 3},
}

// The family's walks of three gangs of a leader and one worker and a
// healthy push under each strategy and budget, read for their tries. A
// healthy roll starts each Instance once. A gang surge counts two for one
// slot: the slot is first the gang that leaves and later the place of the
// next replacement.
var retryTryReadingsGenReadyWindowGangsPlain = []retryTryReading{
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-plain-push", most: 1},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-plain-push", most: 1},
	{scenario: "three-gangs-of-two-surge-ninety-second-window-plain-push", most: 2},
	{scenario: "three-gangs-of-two-surge-one-down-ninety-second-window-plain-push", most: 2},
	{scenario: "three-gangs-of-two-surge-one-down-no-window-plain-push", most: 2},
	{scenario: "three-gangs-of-two-surge-one-down-thirty-second-window-plain-push", most: 2},
	{scenario: "three-gangs-of-two-surge-thirty-second-window-plain-push", most: 2},
}

// The family's walks of three gangs of a leader and one worker rebuilt in
// place of the old gang, pushed onto a version whose runners exit a few
// seconds after they are up, held after three tries and then fixed, read
// for their tries. Each declares updateRetry.maxAttempts 3. One slot starts
// toward the pushed version three times, the retry record then reads Held,
// and nothing more starts toward that version. The fix is a version with a
// count of its own.
var retryTryReadingsGenReadyWindowGangsRecreateCrash = []retryTryReading{
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", most: 3},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", most: 3},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", most: 3},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", most: 3},
}

// The family's walks of three gangs of a leader and one worker replaced by
// a surge, pushed onto a version whose runners exit a few seconds after
// they are up, held after three tries and then fixed, read for their tries.
// Each declares updateRetry.maxAttempts 3. One slot starts toward the
// pushed version three times, the retry record then reads Held, and nothing
// more starts toward that version. The fix is a version with a count of its
// own.
var retryTryReadingsGenReadyWindowGangsSurgeCrash = []retryTryReading{
	{scenario: "three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", most: 3},
	{scenario: "three-gangs-of-two-surge-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", most: 3},
}

func init() {
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowSinglePodsPlain...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowSinglePodsRecreateCrash...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowSinglePodsSurgeCrash...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowGangsPlain...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowGangsRecreateCrash...)
	retryTryReadings = append(retryTryReadings, retryTryReadingsGenReadyWindowGangsSurgeCrash...)
}
