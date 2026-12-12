// The gen-ready-window family's rows of the table, written from the walks' facts.

package replay_test

// The family's walks of three single-pod Instances rebuilt in place of the
// old pod, pushed onto a version whose runner exits a few seconds after it
// is up, held after three tries and then fixed, read for their events. No
// pod of the pushed version is ever promoted, so the roll owns every failed
// try and no repair is recorded.
var crashLoopEventReadingsGenReadyWindowSinglePodsRecreateCrash = []crashLoopEventReading{
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
}

// The family's walks of three single-pod Instances replaced by a surge,
// pushed onto a version whose runner exits a few seconds after it is up,
// held after three tries and then fixed, read for their events. No pod of
// the pushed version is ever promoted, so the roll owns every failed try
// and no repair is recorded.
var crashLoopEventReadingsGenReadyWindowSinglePodsSurgeCrash = []crashLoopEventReading{
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", forbids: []string{"RestartTriggered"}},
}

// The family's walks of three gangs of a leader and one worker rebuilt in
// place of the old gang, pushed onto a version whose runners exit a few
// seconds after they are up, held after three tries and then fixed, read
// for their events. No pod of the pushed version is ever promoted, so the
// roll owns every failed try and no repair is recorded.
var crashLoopEventReadingsGenReadyWindowGangsRecreateCrash = []crashLoopEventReading{
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", forbids: []string{"RestartTriggered"}},
}

// The family's walks of three gangs of a leader and one worker replaced by
// a surge, pushed onto a version whose runners exit a few seconds after
// they are up, held after three tries and then fixed, read for their
// events. No pod of the pushed version is ever promoted, so the roll owns
// every failed try and no repair is recorded.
var crashLoopEventReadingsGenReadyWindowGangsSurgeCrash = []crashLoopEventReading{
	{scenario: "three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
	{scenario: "three-gangs-of-two-surge-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", forbids: []string{"RestartTriggered"}},
}

func init() {
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenReadyWindowSinglePodsRecreateCrash...)
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenReadyWindowSinglePodsSurgeCrash...)
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenReadyWindowGangsRecreateCrash...)
	crashLoopEventReadings = append(crashLoopEventReadings, crashLoopEventReadingsGenReadyWindowGangsSurgeCrash...)
}
