package replay_test

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
)

// gangTakenDown is one way the engine takes down a serving gang of one
// leader and three workers whose pods have a termination grace of 480 s.
// In each walk the leader's pod is gone some seconds after the delete, and
// the three workers stay Terminating until their kubelet sends SIGKILL.
type gangTakenDown struct {
	walk string
	// index is the Instance whose pods the engine deletes.
	index int32
	// grace is the grace each of the four pods shows once the engine has
	// deleted it, in seconds: the pod's own 480 when the delete names none.
	grace int64
	// leaderAfter is how long after the delete the walk has the leader's
	// pod go. Zero stands for 5 s.
	leaderAfter time.Duration
	// workerGrace is the grace each worker shows after the pass that finds
	// the leader's pod gone, in seconds.
	workerGrace int64
	// workerDeadline is each worker's deletion time after that pass,
	// counted from the delete. Zero stands for workerGrace seconds.
	workerDeadline time.Duration
	// waited is how many seconds after the delete the walk has the last
	// worker go: one second after its kubelet sends SIGKILL.
	waited int64
}

// leaderGoneAfter is how long after the delete the walk has the leader's pod
// go.
func (g gangTakenDown) leaderGoneAfter() time.Duration {
	if g.leaderAfter == 0 {
		return 5 * time.Second
	}
	return g.leaderAfter
}

// workerDeletionTime is each worker's deletion time after the pass that finds
// the leader gone, counted from the delete.
func (g gangTakenDown) workerDeletionTime() time.Duration {
	if g.workerDeadline == 0 {
		return time.Duration(g.workerGrace) * time.Second
	}
	return g.workerDeadline
}

// gangsTakenDown are the five ways, each without and with
// lifecycle.leaderGoneGracePeriod, and one walk whose leader goes late.
//
// Without the key, a drain-first roll, the drain of the old gang under a
// surge, a scale-down and the delete of the owner name no grace, so the
// workers keep their own 480 s. A rebuild of a gang that lost a member gives
// every old pod lifecycle.gangRestartGracePeriod, 30 s here.
//
// With the key at 30 s, the pass that finds the leader's pod gone sends each
// worker one more delete with 30 s, and a worker's deletion time then reads
// 30 s after the first delete. A kubelet counts a shortened grace from the
// instant it learns of it, which is 5 s after the first delete here, so the
// walks have the last worker go 36 s after the delete. A rebuild whose old
// pods were deleted with 30 s already gets no second delete.
//
// In the last walk the leader's pod is gone 60 s after the delete, later
// than the 30 s. The API server counts the 30 s from the first delete, so
// it leaves each worker a grace of 1 s with a deletion time at the request.
// A kubelet gives a container 2 s at the least, so the walk has the last
// worker go 62 s after the delete.
var gangsTakenDown = []gangTakenDown{
	{walk: "gang-recreate-push-leader-gone-workers-keep-their-grace", index: 0, grace: 480, workerGrace: 480, waited: 481},
	{walk: "gang-surge-push-leader-gone-workers-keep-their-grace", index: 0, grace: 480, workerGrace: 480, waited: 481},
	{walk: "gang-scaled-down-leader-gone-workers-keep-their-grace", index: 1, grace: 480, workerGrace: 480, waited: 481},
	{walk: "gang-teardown-leader-gone-workers-keep-their-grace", index: 0, grace: 480, workerGrace: 480, waited: 481},
	{walk: "gang-restart-leader-gone-workers-on-the-restart-grace", index: 0, grace: 30, workerGrace: 30, waited: 31},
	{walk: "gang-recreate-push-leader-gone-workers-on-the-leader-gone-grace", index: 0, grace: 480, workerGrace: 30, waited: 36},
	{walk: "gang-surge-push-leader-gone-workers-on-the-leader-gone-grace", index: 0, grace: 480, workerGrace: 30, waited: 36},
	{walk: "gang-scaled-down-leader-gone-workers-on-the-leader-gone-grace", index: 1, grace: 480, workerGrace: 30, waited: 36},
	{walk: "gang-teardown-leader-gone-workers-on-the-leader-gone-grace", index: 0, grace: 480, workerGrace: 30, waited: 36},
	{walk: "gang-restart-leader-gone-workers-on-the-leader-gone-grace", index: 0, grace: 480, workerGrace: 30, waited: 36},
	{walk: "gang-restart-leader-gone-both-graces-set-no-second-delete", index: 0, grace: 30, workerGrace: 30, waited: 31},
	{walk: "gang-recreate-push-leader-gone-after-60s-workers-get-about-2s", index: 0, grace: 480, leaderAfter: 60 * time.Second,
		workerGrace: 1, workerDeadline: 60 * time.Second, waited: 62},
}

// TestAGangTakenDownWaitsForItsWorkers reads, for each way of taking a gang
// down, what the engine does once the gang's leader is gone. The engine
// deletes the four pods in one pass, and the leader's pod is gone 5 s later.
// From that pass until the last worker is gone the engine changes no row
// and creates no pod. So the roll, the scale-down or the owner's delete
// waits for the grace the workers were deleted with: their own 480 s, or
// the 30 s a rebuild gives its old pods. With
// lifecycle.leaderGoneGracePeriod at 30 s the pass that finds the leader
// gone shortens the workers' grace to it, and the wait drops from 481 s to
// 36 s. With a leader that goes 60 s after the delete the wait is 62 s.
func TestAGangTakenDownWaitsForItsWorkers(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, tc := range gangsTakenDown {
		scenario, ok := byName[tc.walk]
		if !ok {
			t.Fatalf("scenario %s not found", tc.walk)
		}
		t.Run(tc.walk, func(t *testing.T) {
			t.Parallel()
			checkGangTakenDown(t, scenario, tc)
		})
	}
}

// gangTakeDown is what one walk shows of a gang on its way out.
type gangTakeDown struct {
	// deleted is the clock of the pass that deleted the gang's pods, and
	// graces the grace each deleted pod shows after it.
	deleted time.Time
	graces  []int64
	// leaderGone is the clock of the first pass that finds the leader's
	// pod gone. workerGraces and workerDeadlines are what each worker
	// shows after that pass: its grace, and its deletion time counted from
	// the delete.
	leaderGone      time.Time
	workerGraces    []int64
	workerDeadlines []time.Duration
	// movedEarly lists the ticks, with a worker still there, at which a
	// row or a standing pod differs from the pass that found the leader
	// gone.
	movedEarly []int
	// workersGone is the clock of the first pass that finds no worker,
	// and movedThen whether that pass changed a row or created a pod.
	workersGone time.Time
	movedThen   bool
}

func checkGangTakenDown(t *testing.T, scenario *replay.Scenario, want gangTakenDown) {
	t.Helper()
	got := readGangTakeDown(t, scenario, want.index)
	if got.deleted.IsZero() || got.leaderGone.IsZero() || got.workersGone.IsZero() {
		t.Fatalf("the walk does not show the gang deleted, then its leader gone, then its workers gone: %+v", got)
	}
	if len(got.graces) != 4 {
		t.Fatalf("the engine deleted %d pods of Instance %d in one pass, want the leader and three workers", len(got.graces), want.index)
	}
	for _, grace := range got.graces {
		if grace != want.grace {
			t.Errorf("a deleted pod shows a grace of %d s, want %d s: all four read %v", grace, want.grace, got.graces)
		}
	}
	if after := got.leaderGone.Sub(got.deleted); after != want.leaderGoneAfter() {
		t.Errorf("the leader's pod is gone %s after the delete, want %s", after, want.leaderGoneAfter())
	}
	if len(got.workerGraces) != 3 {
		t.Fatalf("%d workers are still there once the leader is gone, want three", len(got.workerGraces))
	}
	for i, grace := range got.workerGraces {
		if grace != want.workerGrace {
			t.Errorf("a worker shows a grace of %d s once the leader is gone, want %d s: all three read %v", grace, want.workerGrace, got.workerGraces)
		}
		if deadline := want.workerDeletionTime(); got.workerDeadlines[i] != deadline {
			t.Errorf("a worker's deletion time is %s after the delete, want %s", got.workerDeadlines[i], deadline)
		}
		if waited := time.Duration(want.waited) * time.Second; waited < got.workerDeadlines[i] {
			t.Errorf("the walk ends a worker %s after the delete, before its deletion time at %s", waited, got.workerDeadlines[i])
		}
	}
	if len(got.movedEarly) != 0 {
		t.Errorf("the engine changed a row or created a pod at ticks %v, while a worker of the old gang was still there", got.movedEarly)
	}
	if waited := got.workersGone.Sub(got.deleted); waited != time.Duration(want.waited)*time.Second {
		t.Errorf("the last worker is gone %s after the delete, want %d s", waited, want.waited)
	}
	if !got.movedThen {
		t.Errorf("the pass that found the last worker gone changed no row and created no pod")
	}
}

// readGangTakeDown replays the walk and follows the pods of one Instance
// from the pass that deletes them to the pass that finds the last one gone.
func readGangTakeDown(t *testing.T, scenario *replay.Scenario, index int32) gangTakeDown {
	t.Helper()
	var views []replay.TickView
	observe := func(view replay.TickView) { views = append(views, view) }
	trace, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe})
	if err != nil {
		t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
	}
	var got gangTakeDown
	var standing string
	for _, view := range views {
		leaving := podsBeingDeleted(view.Pods[index])
		switch {
		case got.deleted.IsZero():
			if len(leaving) == 0 {
				continue
			}
			got.deleted = view.Now
			for _, pod := range leaving {
				got.graces = append(got.graces, deletionGrace(pod))
			}
		case got.leaderGone.IsZero():
			if anyLeader(leaving) {
				continue
			}
			got.leaderGone = view.Now
			for _, pod := range leaving {
				got.workerGraces = append(got.workerGraces, deletionGrace(pod))
				got.workerDeadlines = append(got.workerDeadlines, pod.DeletionTimestamp.Sub(got.deleted))
			}
			standing = rowsAndStandingPods(view)
		case got.workersGone.IsZero():
			if len(leaving) > 0 {
				if rowsAndStandingPods(view) != standing {
					got.movedEarly = append(got.movedEarly, view.Tick)
				}
				continue
			}
			got.workersGone = view.Now
			got.movedThen = rowsAndStandingPods(view) != standing
		}
	}
	return got
}

// podsBeingDeleted are the pods that carry a deletion time.
func podsBeingDeleted(pods []*corev1.Pod) []*corev1.Pod {
	var leaving []*corev1.Pod
	for _, pod := range pods {
		if pod.DeletionTimestamp != nil {
			leaving = append(leaving, pod)
		}
	}
	return leaving
}

func anyLeader(pods []*corev1.Pod) bool {
	for _, pod := range pods {
		if pod.Labels[query.LabelRunner] == replay.RunnerLeader {
			return true
		}
	}
	return false
}

// deletionGrace is the grace a deleted pod shows, and -1 when it shows none.
func deletionGrace(pod *corev1.Pod) int64 {
	if pod.DeletionGracePeriodSeconds == nil {
		return -1
	}
	return *pod.DeletionGracePeriodSeconds
}

// rowsAndStandingPods renders what a roll can move in one tick: every row
// with its phase and the step of its operation, and every pod that is not
// being deleted, by name and UID.
func rowsAndStandingPods(view replay.TickView) string {
	var lines []string
	for _, row := range view.Rows {
		step := "none"
		if row.Operation != nil {
			step = fmt.Sprintf("%s/%s", row.Operation.Type, row.Operation.Step)
		}
		lines = append(lines, fmt.Sprintf("row %d %s %s", row.Index, row.Phase, step))
	}
	for _, pods := range view.Pods {
		for _, pod := range pods {
			if pod.DeletionTimestamp == nil {
				lines = append(lines, fmt.Sprintf("pod %s %s", pod.Name, pod.UID))
			}
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

// gangMovesBehindAShortenedWorker are walks of eight gangs of a leader and
// a worker, with lifecycle.leaderGoneGracePeriod at 30 s and one gang move
// allowed at a time. Gang 0 moves to another node, and its old leader's pod
// is gone 5 s or 10 s after the delete. The engine sends the old worker one
// more delete with 30 s, and a second move, asked for gang 1, waits.
var gangMovesBehindAShortenedWorker = []string{
	"gang-move-leader-gone-second-move-waits-for-the-workers",
	"gang-move-leader-gone-after-10s-no-warning-on-the-first-move",
	"gang-move-leader-gone-three-moves-allowed-second-move-still-waits",
}

// TestAGangMoveReadsAShortenedWorkerOnItsKubeletsCount: the old worker's
// deletion time reads 30 s after the first delete, and its kubelet counts
// the 30 s from the moment it learns of them, 5 s or 10 s later. For those
// seconds the worker stands past the deletion time the API server shows
// while its kubelet is not late. The engine keeps the first move ahead of
// the second through them: it writes no warning, refuses no request, and
// starts the second move once the first has completed, whether one move
// or three may run at a time.
func TestAGangMoveReadsAShortenedWorkerOnItsKubeletsCount(t *testing.T) {
	byName := map[string]*replay.Scenario{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc.scenario
	}
	for _, walk := range gangMovesBehindAShortenedWorker {
		scenario, ok := byName[walk]
		if !ok {
			t.Fatalf("scenario %s not found", walk)
		}
		t.Run(walk, func(t *testing.T) {
			t.Parallel()
			trace, err := replay.Run(context.Background(), scenario, replay.Options{})
			if err != nil {
				t.Fatalf("run: %v\npartial trace:\n%s", err, trace)
			}
			for _, want := range []struct {
				text  string
				count int
				what  string
			}{
				{text: "event Normal LeaderGoneGraceShortened", count: 1, what: "the engine shortens the old worker once"},
				{text: "phase=Draining→Completed", count: 1, what: "the first move completes"},
				{text: "phase=Accepted→SurgePending", count: 2, what: "both moves start"},
				{text: "event Warning", count: 0, what: "the engine writes no warning"},
				{text: "→Failed", count: 0, what: "no move fails"},
			} {
				if got := strings.Count(trace, want.text); got != want.count {
					t.Errorf("%q is in the trace %d times, want %d: %s", want.text, got, want.count, want.what)
				}
			}
			completed := strings.Index(trace, "phase=Draining→Completed")
			if second := strings.LastIndex(trace, "phase=Accepted→SurgePending"); completed < 0 || second < completed {
				t.Errorf("the second move starts before the first has completed")
			}
		})
	}
}

// singlePodSampleStep picks every so-manyth walk of the corpus for
// TestASinglePodWalkReadsTheSameWithTheLeaderGoneGraceSet.
const singlePodSampleStep = 61

// TestASinglePodWalkReadsTheSameWithTheLeaderGoneGraceSet replays a sample
// of the corpus's single-pod walks with lifecycle.leaderGoneGracePeriod at
// 30 s. A single-pod Instance has no leader, so the engine reads the field
// nowhere: each walk gives the trace it has in golden/, byte for byte, with
// the same revision names, the same pods and no further delete.
func TestASinglePodWalkReadsTheSameWithTheLeaderGoneGraceSet(t *testing.T) {
	picked := 0
	for i, tc := range loadScenarios(t) {
		spec := tc.scenario.Initial.Spec
		if i%singlePodSampleStep != 0 || spec.Workers != 0 || spec.LeaderGoneGracePeriod != "" {
			continue
		}
		picked++
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			withField := *tc.scenario
			withField.Initial.Spec.LeaderGoneGracePeriod = "30s"
			got := runScenario(t, &withField)
			want, err := os.ReadFile(tc.golden)
			if err != nil {
				t.Fatalf("read golden: %v", err)
			}
			if got != string(want) {
				t.Fatalf("with lifecycle.leaderGoneGracePeriod at 30 s the walk no longer reads as %s\n--- got ---\n%s", tc.golden, got)
			}
		})
	}
	if picked == 0 {
		t.Fatalf("the sample holds no single-pod walk")
	}
}
