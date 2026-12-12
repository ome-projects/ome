// The gen-ready-window family's rows of the table, written from the walks' facts.

package replay_test

// The family's walks of three single-pod Instances and a healthy change: a
// push under each strategy and budget, an image edit applied in place, a
// scale from three to four, read for their pace: the window in seconds, the
// Instances the budgets allow in flight, the pod sets the walk builds, the
// shortest wait from one set turning Ready to a later Instance being taken,
// and the shortest wait from a set turning Ready to its row reading Ready.
var readyWindowPacesGenReadyWindowSinglePodsPlain = []readyWindowPace{
	{"three-instances-in-place-ninety-second-window-image-edit", 90, 1, 3, 93, 90},
	{"three-instances-recreate-ninety-second-window-plain-push", 90, 1, 3, 92, 90},
	{"three-instances-recreate-ninety-second-window-scaled-up-to-four", 90, 1, 1, 0, 90},
	{"three-instances-recreate-thirty-second-window-plain-push", 30, 1, 3, 32, 30},
	{"three-instances-recreate-thirty-second-window-scaled-up-to-four", 30, 1, 1, 0, 30},
	{"three-instances-surge-ninety-second-window-plain-push", 90, 1, 3, 94, 90},
	{"three-instances-surge-one-down-ninety-second-window-plain-push", 90, 2, 3, 94, 90},
	{"three-instances-surge-one-down-thirty-second-window-plain-push", 30, 2, 3, 34, 30},
	{"three-instances-surge-thirty-second-window-plain-push", 30, 1, 3, 34, 30},
}

// The family's walks of three single-pod Instances rebuilt in place of the
// old pod, pushed onto a version whose runner exits a few seconds after it
// is up, held after three tries and then fixed, read for their pace: the
// window in seconds, the Instances the budgets allow in flight, the pod
// sets the walk builds, the shortest wait from one set turning Ready to a
// later Instance being taken, and the shortest wait from a set turning
// Ready to its row reading Ready.
var readyWindowPacesGenReadyWindowSinglePodsRecreateCrash = []readyWindowPace{
	{"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 90, 1, 4, 92, 90},
	{"three-instances-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 90, 1, 4, 92, 90},
	{"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 90, 1, 4, 92, 90},
	{"three-instances-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 90, 1, 4, 92, 90},
	{"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 30, 1, 4, 32, 30},
	{"three-instances-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 30, 1, 4, 32, 30},
	{"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 30, 1, 4, 32, 30},
	{"three-instances-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 30, 1, 4, 32, 30},
}

// The family's walks of three single-pod Instances replaced by a surge,
// pushed onto a version whose runner exits a few seconds after it is up,
// held after three tries and then fixed, read for their pace: the window in
// seconds, the Instances the budgets allow in flight, the pod sets the walk
// builds, the shortest wait from one set turning Ready to a later Instance
// being taken, and the shortest wait from a set turning Ready to its row
// reading Ready.
var readyWindowPacesGenReadyWindowSinglePodsSurgeCrash = []readyWindowPace{
	{"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 90, 2, 4, 94, 90},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 90, 2, 4, 94, 90},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 90, 2, 4, 94, 90},
	{"three-instances-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 90, 2, 4, 94, 90},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 30, 2, 4, 34, 30},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-pod-is-up", 30, 2, 4, 34, 30},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 30, 2, 4, 34, 30},
	{"three-instances-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-pod-is-up", 30, 2, 4, 34, 30},
}

// The family's walks of three gangs of a leader and one worker and a
// healthy push under each strategy and budget, read for their pace: the
// window in seconds, the Instances the budgets allow in flight, the pod
// sets the walk builds, the shortest wait from one set turning Ready to a
// later Instance being taken, and the shortest wait from a set turning
// Ready to its row reading Ready.
var readyWindowPacesGenReadyWindowGangsPlain = []readyWindowPace{
	{"three-gangs-of-two-recreate-ninety-second-window-plain-push", 90, 1, 3, 92, 90},
	{"three-gangs-of-two-recreate-thirty-second-window-plain-push", 30, 1, 3, 32, 30},
	{"three-gangs-of-two-surge-ninety-second-window-plain-push", 90, 1, 3, 91, 90},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-plain-push", 90, 2, 3, 91, 90},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-plain-push", 30, 2, 3, 31, 30},
	{"three-gangs-of-two-surge-thirty-second-window-plain-push", 30, 1, 3, 31, 30},
}

// The family's walks of three gangs of a leader and one worker rebuilt in
// place of the old gang, pushed onto a version whose runners exit a few
// seconds after they are up, held after three tries and then fixed, read
// for their pace: the window in seconds, the Instances the budgets allow in
// flight, the pod sets the walk builds, the shortest wait from one set
// turning Ready to a later Instance being taken, and the shortest wait from
// a set turning Ready to its row reading Ready.
var readyWindowPacesGenReadyWindowGangsRecreateCrash = []readyWindowPace{
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 90, 1, 4, 92, 90},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", 90, 1, 4, 92, 90},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 90, 1, 4, 92, 90},
	{"three-gangs-of-two-recreate-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", 90, 1, 4, 92, 90},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 30, 1, 4, 32, 30},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed-while-the-gang-is-up", 30, 1, 4, 32, 30},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 30, 1, 4, 32, 30},
	{"three-gangs-of-two-recreate-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed-while-the-gang-is-up", 30, 1, 4, 32, 30},
}

// The family's walks of three gangs of a leader and one worker replaced by
// a surge, pushed onto a version whose runners exit a few seconds after
// they are up, held after three tries and then fixed, read for their pace:
// the window in seconds, the Instances the budgets allow in flight, the pod
// sets the walk builds, the shortest wait from one set turning Ready to a
// later Instance being taken, and the shortest wait from a set turning
// Ready to its row reading Ready.
var readyWindowPacesGenReadyWindowGangsSurgeCrash = []readyWindowPace{
	{"three-gangs-of-two-surge-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 90, 1, 4, 91, 90},
	{"three-gangs-of-two-surge-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 90, 1, 4, 91, 90},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-five-seconds-after-ready-then-fixed", 90, 2, 4, 91, 90},
	{"three-gangs-of-two-surge-one-down-ninety-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 90, 2, 4, 91, 90},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 30, 2, 4, 31, 30},
	{"three-gangs-of-two-surge-one-down-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 30, 2, 4, 31, 30},
	{"three-gangs-of-two-surge-thirty-second-window-push-exits-five-seconds-after-ready-then-fixed", 30, 1, 4, 31, 30},
	{"three-gangs-of-two-surge-thirty-second-window-push-exits-twenty-seconds-after-ready-then-fixed", 30, 1, 4, 31, 30},
}

func init() {
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowSinglePodsPlain...)
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowSinglePodsRecreateCrash...)
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowSinglePodsSurgeCrash...)
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowGangsPlain...)
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowGangsRecreateCrash...)
	readyWindowPaces = append(readyWindowPaces, readyWindowPacesGenReadyWindowGangsSurgeCrash...)
}
