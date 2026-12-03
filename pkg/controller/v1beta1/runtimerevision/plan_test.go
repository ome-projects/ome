package runtimerevision

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

const gcKey = "ome.io/gc-eligible-since"

func rev(name, runtimeOf string, ageSec int, gcSince *time.Time) appsv1.ControllerRevision {
	created := time.Now().Add(time.Duration(-ageSec) * time.Second)
	out := appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.Time{Time: created},
			Labels:            map[string]string{"ome.io/runtime-of": runtimeOf},
			Annotations:       map[string]string{},
		},
	}
	if gcSince != nil {
		out.Annotations[gcKey] = gcSince.Format(time.RFC3339)
	}
	return out
}

func decisionsByName(ds []Decision) map[string]Decision {
	m := make(map[string]Decision, len(ds))
	for _, d := range ds {
		m[d.Revision.Name] = d
	}
	return m
}

func TestPlan_KeepAllWhenUnderRetention(t *testing.T) {
	now := time.Now()
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 100, nil),
		rev("r2", "rtA", 50, nil),
		rev("r3", "rtA", 10, nil),
	}
	got := decisionsByName(Plan(revs, nil, now, 10, time.Hour, gcKey))
	for _, name := range []string{"r1", "r2", "r3"} {
		if got[name].Action != Keep {
			t.Errorf("%s: want Keep, got %v", name, got[name].Action)
		}
	}
}

func TestPlan_MarksOldestBeyondRetention(t *testing.T) {
	now := time.Now()
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 300, nil),
		rev("r2", "rtA", 200, nil),
		rev("r3", "rtA", 100, nil),
		rev("r4", "rtA", 50, nil),
	}
	got := decisionsByName(Plan(revs, nil, now, 2, time.Hour, gcKey))
	if got["r4"].Action != Keep || got["r3"].Action != Keep {
		t.Fatal("expected newest two retained")
	}
	if got["r2"].Action != Mark || got["r1"].Action != Mark {
		t.Fatalf("expected oldest two marked, got r1=%v r2=%v", got["r1"].Action, got["r2"].Action)
	}
}

func TestPlan_ReferencedAlwaysKept(t *testing.T) {
	now := time.Now()
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 300, nil), // oldest — would be marked, but referenced
		rev("r2", "rtA", 200, nil),
		rev("r3", "rtA", 100, nil),
		rev("r4", "rtA", 50, nil),
	}
	got := decisionsByName(Plan(revs, map[string]bool{"r1": true}, now, 2, time.Hour, gcKey))
	if got["r1"].Action != Keep {
		t.Fatalf("referenced r1 must be kept, got %v", got["r1"].Action)
	}
	// Still mark r2 (next-oldest, unreferenced).
	if got["r2"].Action != Mark {
		t.Fatalf("r2 should still be marked, got %v", got["r2"].Action)
	}
}

func TestPlan_WaitsDuringGrace(t *testing.T) {
	now := time.Now()
	marked := now.Add(-30 * time.Minute) // marked 30m ago, grace is 1h
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 300, &marked),
		rev("r2", "rtA", 50, nil),
	}
	got := decisionsByName(Plan(revs, nil, now, 1, time.Hour, gcKey))
	if got["r1"].Action != Wait {
		t.Fatalf("r1 within grace should Wait, got %v", got["r1"].Action)
	}
}

func TestPlan_DeletesAfterGrace(t *testing.T) {
	now := time.Now()
	marked := now.Add(-2 * time.Hour) // grace is 1h → expired
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 300, &marked),
		rev("r2", "rtA", 50, nil),
	}
	got := decisionsByName(Plan(revs, nil, now, 1, time.Hour, gcKey))
	if got["r1"].Action != Delete {
		t.Fatalf("r1 past grace should Delete, got %v", got["r1"].Action)
	}
}

func TestPlan_ClearsAnnotationWhenBackInRetainSet(t *testing.T) {
	now := time.Now()
	marked := now.Add(-30 * time.Minute)
	// Only 1 revision; retention is 5; was previously marked (somehow),
	// must now Keep and the controller will clear the annotation.
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 100, &marked),
	}
	got := decisionsByName(Plan(revs, nil, now, 5, time.Hour, gcKey))
	if got["r1"].Action != Keep {
		t.Fatalf("r1 in retain set should Keep, got %v", got["r1"].Action)
	}
	if !got["r1"].HadAnnotation {
		t.Fatal("HadAnnotation should signal the controller to clear")
	}
}

func TestPlan_PerRuntimeIndependentRetention(t *testing.T) {
	// rtA has 3 revisions, rtB has 3. Retention is 2.
	// Each runtime should mark its own oldest, not share the budget.
	now := time.Now()
	revs := []appsv1.ControllerRevision{
		rev("a1", "rtA", 300, nil), rev("a2", "rtA", 200, nil), rev("a3", "rtA", 100, nil),
		rev("b1", "rtB", 300, nil), rev("b2", "rtB", 200, nil), rev("b3", "rtB", 100, nil),
	}
	got := decisionsByName(Plan(revs, nil, now, 2, time.Hour, gcKey))
	// Newest two per runtime are kept; oldest is marked.
	for _, kept := range []string{"a2", "a3", "b2", "b3"} {
		if got[kept].Action != Keep {
			t.Errorf("%s: want Keep, got %v", kept, got[kept].Action)
		}
	}
	for _, marked := range []string{"a1", "b1"} {
		if got[marked].Action != Mark {
			t.Errorf("%s: want Mark, got %v", marked, got[marked].Action)
		}
	}
}

func TestPlan_CorruptAnnotationReMarks(t *testing.T) {
	now := time.Now()
	revs := []appsv1.ControllerRevision{
		rev("r1", "rtA", 300, nil),
		rev("r2", "rtA", 50, nil),
	}
	revs[0].Annotations[gcKey] = "not-a-timestamp"
	got := decisionsByName(Plan(revs, nil, now, 1, time.Hour, gcKey))
	if got["r1"].Action != Mark {
		t.Fatalf("corrupt annotation should re-Mark, got %v", got["r1"].Action)
	}
}

// Revision history decisions respect age and the retention limit.

const testDeletionTimeKey = "example.com/eligible-since"

type revisionExpectation struct {
	revision      appsv1.ControllerRevision
	position      int
	action        Action
	hadAnnotation bool
}

// historyRevision sets creation time and revision number independently so either can vary in a test.
func historyRevision(name, runtimeName string, created time.Time, number int64) appsv1.ControllerRevision {
	return appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Labels:            map[string]string{constants.RuntimeRevisionOfLabelKey: runtimeName},
			CreationTimestamp: metav1.NewTime(created),
		},
		Revision: number,
	}
}

// withDeletionTime gives one revision the annotation the planner was asked to read.
func withDeletionTime(revision appsv1.ControllerRevision, timestamp string) appsv1.ControllerRevision {
	revision.Annotations = map[string]string{testDeletionTimeKey: timestamp}
	return revision
}

// interleavedHistory gives many revisions each of two creation times. A limit of one keeps the first newer revision.
func interleavedHistory(older, newer appsv1.ControllerRevision) []revisionExpectation {
	const pairs = 8
	var history []revisionExpectation
	for i := range pairs {
		older.Name = "older-" + strconv.Itoa(i)
		newer.Name = "newer-" + strconv.Itoa(i)
		newerAction := Mark
		if i == 0 {
			newerAction = Keep
		}
		history = append(history,
			revisionExpectation{older, pairs + i, Mark, false},
			revisionExpectation{newer, i, newerAction, false},
		)
	}
	return history
}

func TestPlanGraceOfZeroOrLess(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	unmarked := historyRevision("unmarked", "runtime-a", now, 1)
	marked := withDeletionTime(historyRevision("marked", "runtime-a", now, 1), now.Format(time.RFC3339))
	history := []revisionExpectation{{unmarked, 0, Mark, false}, {marked, 1, Delete, true}}
	for _, grace := range []time.Duration{0, -time.Second} {
		t.Run(grace.String(), func(t *testing.T) {
			checkRevisionHistory(t, history, 0, nil, now, grace)
		})
	}
}

// TestPlanRevisionDecisions checks which revisions survive and when their deletion annotations need attention.
func TestPlanRevisionDecisions(t *testing.T) {
	now := time.Unix(0, 0).UTC()
	grace := 2 * time.Hour
	oldest := historyRevision("oldest", "runtime-a", now.Add(-3*grace), 3)
	middle := historyRevision("middle", "runtime-a", now.Add(-2*grace), 2)
	newest := historyRevision("newest", "runtime-a", now.Add(-grace), 1)
	other := historyRevision("other", "runtime-b", middle.CreationTimestamp.Time, 3)
	sameTimeAsOther := historyRevision("same-time-as-other", "runtime-a", other.CreationTimestamp.Time, other.Revision)
	otherNamespace := historyRevision("other-namespace", "runtime-a", oldest.CreationTimestamp.Time, 2)
	otherNamespace.Labels[constants.RuntimeRevisionOfNamespaceLabelKey] = "namespace-b"
	emptyRuntime := historyRevision("empty-runtime", "", newest.CreationTimestamp.Time, 1)
	missingRuntime := oldest
	missingRuntime.Labels = nil
	sameNumber := historyRevision("same-number", "runtime-a", newest.CreationTimestamp.Time, oldest.Revision)
	sameTime := historyRevision("equal-time", "runtime-a", oldest.CreationTimestamp.Time, 9)
	beforeExpiry := now.Add(-grace + time.Nanosecond).Format(time.RFC3339Nano)
	atExpiry := now.Add(-grace).Format(time.RFC3339)
	afterExpiry := now.Add(-grace - time.Nanosecond).Format(time.RFC3339Nano)
	anotherKey := oldest
	anotherKey.Annotations = map[string]string{constants.RuntimeRevisionGCEligibleSinceKey: afterExpiry}
	namedOldest := map[string]bool{oldest.Name: true}

	for _, test := range []struct {
		name            string
		limit           int
		referencedNames map[string]bool
		history         []revisionExpectation
	}{
		{"an empty history returns an empty plan", 1, nil, nil},
		{"the newest revision stays", 1, nil, []revisionExpectation{
			{oldest, 1, Mark, false}, {newest, 0, Keep, false}}},
		{"a service keeps an older revision", 1, namedOldest, []revisionExpectation{
			{oldest, 2, Keep, false}, {middle, 1, Mark, false}, {newest, 0, Keep, false}}},
		{"a referenced newest revision counts toward the history limit", 2, map[string]bool{newest.Name: true}, []revisionExpectation{
			{middle, 1, Keep, false}, {newest, 0, Keep, false}, {oldest, 2, Mark, false}}},
		{"another annotation leaves the deletion time unset", 0, nil, []revisionExpectation{{anotherKey, 0, Mark, false}}},
		{"a marked revision waits until its own grace ends", 0, nil, []revisionExpectation{
			{withDeletionTime(oldest, beforeExpiry), 1, Wait, true}, {withDeletionTime(newest, afterExpiry), 0, Delete, true}}},
		{"a revision past grace is deleted", 0, nil, []revisionExpectation{{withDeletionTime(oldest, afterExpiry), 0, Delete, true}}},
		{"a revision is deleted exactly at its deadline", 0, nil, []revisionExpectation{{withDeletionTime(oldest, atExpiry), 0, Delete, true}}},
		{"a service naming an expired revision clears its annotation", 0, namedOldest, []revisionExpectation{
			{withDeletionTime(oldest, afterExpiry), 0, Keep, true}}},
		{"a revision back inside history clears an invalid annotation", 1, nil, []revisionExpectation{
			{withDeletionTime(oldest, "invalid"), 0, Keep, true}}},
		{"a zero limit marks even the newest unreferenced revision", 0, nil, []revisionExpectation{{newest, 0, Mark, false}}},
		{"a negative limit retains only named revisions", -1, namedOldest, []revisionExpectation{
			{newest, 0, Mark, false}, {oldest, 1, Keep, false}}},
		{"equal numbers still follow creation time", 1, nil, []revisionExpectation{{oldest, 1, Mark, false}, {sameNumber, 0, Keep, false}}},
		{"equal creation times keep their input order", 1, nil, []revisionExpectation{{oldest, 0, Keep, false}, {sameTime, 1, Mark, false}}},
		{"tied revisions keep their order across a larger history", 1, nil, interleavedHistory(oldest, newest)},
		{"a name outside the history protects nothing", 0, map[string]bool{"absent": true}, []revisionExpectation{{oldest, 0, Mark, false}}},
		{"a false reference protects nothing", 0, map[string]bool{oldest.Name: false}, []revisionExpectation{{oldest, 0, Mark, false}}},
		{"an unreadable deletion time is marked again", 0, nil, []revisionExpectation{{withDeletionTime(oldest, "invalid"), 0, Mark, true}}},
		{"an empty deletion time is present and is marked again", 0, nil, []revisionExpectation{{withDeletionTime(oldest, ""), 0, Mark, true}}},
		{"a future deletion time keeps the revision waiting", 0, nil, []revisionExpectation{
			{withDeletionTime(oldest, now.Add(grace).Format(time.RFC3339)), 0, Wait, true}}},
		{"each runtime has its own history limit", 1, nil, []revisionExpectation{
			{oldest, 2, Mark, false}, {sameTimeAsOther, 1, Mark, false},
			{other, 0, Keep, false}, {newest, 0, Keep, false}}},
		{"equal runtime names share history across source namespaces", 1, nil, []revisionExpectation{
			{otherNamespace, 1, Mark, false}, {newest, 0, Keep, false}}},
		{"empty and absent runtime labels share history", 1, nil, []revisionExpectation{
			{missingRuntime, 1, Mark, false}, {emptyRuntime, 0, Keep, false}}},
	} {
		t.Run(test.name, func(t *testing.T) {
			checkRevisionHistory(t, test.history, test.limit, test.referencedNames, now, grace)
		})
	}
}

// checkRevisionHistory checks one decision per original revision and its position within its own runtime.
func checkRevisionHistory(t *testing.T, history []revisionExpectation, limit int, references map[string]bool, now time.Time, grace time.Duration) {
	t.Helper()
	revisions := make([]appsv1.ControllerRevision, len(history))
	want := make(map[*appsv1.ControllerRevision]revisionExpectation, len(history))
	for i, entry := range history {
		entry.revision.DeepCopyInto(&revisions[i])
		want[&revisions[i]] = entry
	}

	decisions := Plan(revisions, references, now, limit, grace, testDeletionTimeKey)
	require.NotNil(t, decisions)
	require.Len(t, decisions, len(history))
	positions := map[string]int{}
	var previousRuntime string
	for _, decision := range decisions {
		entry, ok := want[decision.Revision]
		require.True(t, ok, "each decision must point to a distinct input revision")
		delete(want, decision.Revision)
		require.Equal(t, entry.revision, *decision.Revision, entry.revision.Name)
		runtimeName := entry.revision.Labels[constants.RuntimeRevisionOfLabelKey]
		require.Equal(t, entry.position, positions[runtimeName], entry.revision.Name)
		require.Equal(t, entry.action, decision.Action, entry.revision.Name)
		require.Equal(t, entry.hadAnnotation, decision.HadAnnotation, entry.revision.Name)
		positions[runtimeName]++
		if entry.position > 0 {
			require.Equal(t, previousRuntime, runtimeName, entry.revision.Name)
		}
		previousRuntime = runtimeName
	}
}
