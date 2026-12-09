package rolloutspec

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// listTestGate is the readiness gate the pods of these tests declare.
const listTestGate = corev1.PodConditionType("example.com/gate")

// listTestPod is a running pod of one version that is Ready with its gate
// True, changed as the test asks.
func listTestPod(name, version string, change func(*corev1.Pod)) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns-a", Name: name, Labels: map[string]string{query.LabelRevisionHash: version}},
		Spec:       corev1.PodSpec{ReadinessGates: []corev1.PodReadinessGate{{ConditionType: listTestGate}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			{Type: listTestGate, Status: corev1.ConditionTrue},
		}},
	}
	if change != nil {
		change(pod)
	}
	return pod
}

// TestAPodIsListedByItsOwnState holds the endpoints controller's rule: a
// selected pod is published while it is Ready, every gate it declares is
// True, nobody asked for its deletion and its containers still run.
func TestAPodIsListedByItsOwnState(t *testing.T) {
	asked := metav1.Now()
	cases := map[string]struct {
		change func(*corev1.Pod)
		key    string
	}{
		"Ready with its gate True":    {nil, ""},
		"being deleted":               {func(pod *corev1.Pod) { pod.DeletionTimestamp = &asked }, "being-deleted"},
		"containers stopped for good": {func(pod *corev1.Pod) { pod.Status.Phase = corev1.PodFailed }, "ended"},
		"a gate that is False":        {func(pod *corev1.Pod) { pod.Status.Conditions[1].Status = corev1.ConditionFalse }, "gate-closed"},
		"a gate with no condition":    {func(pod *corev1.Pod) { pod.Status.Conditions = pod.Status.Conditions[:1] }, "gate-closed"},
		"not Ready":                   {func(pod *corev1.Pod) { pod.Status.Conditions[0].Status = corev1.ConditionFalse }, "not-ready"},
	}
	for name, tc := range cases {
		if key, _ := notPublished(listTestPod("pod-a", "v1", tc.change)); key != tc.key {
			t.Errorf("%s: the pod is kept out for %q, want %q", name, key, tc.key)
		}
	}
}

// TestAnEntryOfAnotherVersionIsFound hands the comparison a Service of
// version 1 that keeps an entry for a pod of version 2.
func TestAnEntryOfAnotherVersionIsFound(t *testing.T) {
	pods := []*corev1.Pod{listTestPod("pod-a", "v1", nil), listTestPod("pod-b", "v2", nil)}
	lists := &DerivedLists{Lists: []ServiceList{
		{Name: "svc-v1", Version: "v1", Entries: []string{"pod-a", "pod-b"}, Listed: []string{"pod-a", "pod-b"}},
		{Name: "svc-v2", Version: "v2"},
	}}
	var found []string
	for _, finding := range lists.Findings(pods) {
		found = append(found, finding.Class+" "+finding.Pod)
	}
	if !slices.Contains(found, ListOtherVersion+" pod-b") {
		t.Errorf("a Service of version 1 with an entry for a pod of version 2 gives %v, want %s for pod-b", found, ListOtherVersion)
	}
	if slices.Contains(found, ListOtherVersion+" pod-a") {
		t.Errorf("the entry for the Service's own pod is found as well: %v", found)
	}
}

// TestAPodDeletedWhileListedIsTold tells a pod that only its deletion
// keeps out of its Service from one that had left the list before.
func TestAPodDeletedWhileListedIsTold(t *testing.T) {
	asked := metav1.Now()
	lists := &DerivedLists{Lists: []ServiceList{{Name: "svc-v1", Version: "v1", Selector: map[string]string{query.LabelRevisionHash: "v1"}}}}
	deleted := func(pod *corev1.Pod) { pod.DeletionTimestamp = &asked }
	if !lists.ListedButForDeletion(listTestPod("pod-a", "v1", deleted)) {
		t.Error("a pod deleted with its gate True and Ready is not told as listed but for the deletion")
	}
	gateOff := func(pod *corev1.Pod) {
		deleted(pod)
		pod.Status.Conditions[1].Status = corev1.ConditionFalse
	}
	if lists.ListedButForDeletion(listTestPod("pod-a", "v1", gateOff)) {
		t.Error("a pod deleted after its gate went False is told as listed but for the deletion")
	}
	if lists.ListedButForDeletion(listTestPod("pod-a", "v1", nil)) {
		t.Error("a pod nobody deletes is told as listed but for a deletion")
	}
}

// TestListWatchChargesAPictureThatStands holds the allowance: a picture
// charged from the second tick in a row is no finding on one tick, is one
// from the second, and starts over once a tick does not show it.
func TestListWatchChargesAPictureThatStands(t *testing.T) {
	watch := &ListWatch{}
	for tick, stands := range []bool{true, true, false, true, true, true} {
		watch.Begin(tick + 1)
		if stands {
			watch.Stands("count-keeps-a-pod", "row 0", "row 0 keeps a pod", 2)
		}
		watch.End()
	}
	var ticks []int
	for _, seen := range watch.Seen {
		ticks = append(ticks, seen.Tick)
	}
	if want := []int{2, 5, 6}; !slices.Equal(ticks, want) {
		t.Errorf("a picture that stands on ticks 1, 2, 4, 5 and 6 is charged on %v, want %v", ticks, want)
	}
	if len(watch.Seen) > 0 && !strings.HasSuffix(watch.Seen[0].Picture, "on 2 ticks in a row") {
		t.Errorf("the first charge does not say how long the picture stood: %s", watch.Seen[0].Picture)
	}
}

// Every walk needs a row, including a walk on which no pod serves.
func TestListWatchIsHeldToItsLines(t *testing.T) {
	found := &ListWatch{ServingTicks: 3}
	found.Begin(4)
	found.Find("class-a", "pod-a is off")
	found.End()
	if problems := found.Hold("walk-a", nil); len(problems) != 1 || !strings.HasPrefix(problems[0], "tick 4: class-a: pod-a is off") {
		t.Errorf("a finding the record does not name gives %v, want one problem that names tick 4", problems)
	}
	named := found.Lines("walk-a")
	if problems := found.Hold("walk-a", named); len(problems) != 0 {
		t.Errorf("a finding the record names gives %v", problems)
	}
	serving := &ListWatch{ServingTicks: 1}
	if problems := serving.Hold("walk-a", named); len(problems) != 1 || !strings.Contains(problems[0], listWords(named)) || !strings.Contains(problems[0], CountedEveryTick) {
		t.Errorf("a named line the replay does not show gives %v, want one problem that quotes the record", problems)
	}
	idle := &ListWatch{}
	if problems := idle.Hold("walk-a", nil); len(problems) != 1 || !strings.Contains(problems[0], "walk-a") {
		t.Errorf("the record is missing walk-a, want a problem naming the walk, got %v", problems)
	}
	if problems := idle.Hold("walk-a", serving.Lines("walk-a")); len(problems) != 1 || !strings.Contains(problems[0], ListNoPodServes) {
		t.Errorf("a walk recorded as %s on which no pod serves gives %v", CountedEveryTick, problems)
	}
}

// TestListRecordIsReadAsWritten writes a record and reads it back, and
// refuses each way a line can be off its form.
func TestListRecordIsReadAsWritten(t *testing.T) {
	plain := func(walk, counted string) ListLine {
		return ListLine{Walk: walk, Counted: counted, Class: "-", First: "-", Ticks: "-", Picture: "-"}
	}
	lines := []ListLine{
		plain("walk-b", CountedEveryTick),
		{Walk: "walk-a", Counted: CountedNamed, Class: "class-a", First: "4", Ticks: "2", Picture: "pod-a is off"},
		plain("walk-c", ListNoPodServes),
	}
	record := ParseListRecord(RenderListRecord(ListLane{Lane: "replay", Classes: "#\n# A class of the lane.\n"}, lines))
	if record.Err != nil {
		t.Fatalf("the record as written does not read back: %v", record.Err)
	}
	if len(record.Lines) != 3 || record.Lines[0].Walk != "walk-a" || len(record.Of("walk-a")) != 1 {
		t.Errorf("the record reads back as %v", record.Lines)
	}
	every := func(string) bool { return true }
	if got := record.Walks(CountedEveryTick, every); !slices.Equal(got, []string{"walk-b"}) {
		t.Errorf("the walks counted on every tick are %v, want walk-b", got)
	}
	if got := record.Walks(CountedNamed, func(walk string) bool { return walk != "walk-a" }); len(got) != 0 {
		t.Errorf("a walk that left the lane is still listed: %v", got)
	}
	if got := record.walksWithoutScenarios([]string{"walk-c", "walk-a"}); !slices.Equal(got, []string{"walk-b"}) {
		t.Errorf("walk-b has a saved row without a scenario, got %v", got)
	}
	head := strings.Join(listColumns, "\t") + "\n"
	off := map[string]string{
		"no line that names the columns": "walk-a\tevery-tick\t-\t-\t-\t-\n",
		"a counted word nobody knows":    head + "walk-a\tsometimes\t-\t-\t-\t-\n",
		"a named line with no class":     head + "walk-a\tnamed-not-held\t-\t4\t2\tpod-a is off\n",
		"a plain line with a class":      head + "walk-a\tevery-tick\tclass-a\t-\t-\t-\n",
		"a first tick that is no number": head + "walk-a\tnamed-not-held\tclass-a\tfour\t2\tpod-a is off\n",
		"lines out of order":             head + "walk-b\tevery-tick\t-\t-\t-\t-\nwalk-a\tevery-tick\t-\t-\t-\t-\n",
		"a line that stands twice":       head + "walk-a\tevery-tick\t-\t-\t-\t-\nwalk-a\tevery-tick\t-\t-\t-\t-\n",
		"five fields":                    head + "walk-a\tevery-tick\t-\t-\t-\n",
	}
	for name, text := range off {
		if ParseListRecord([]byte(text)).Err == nil {
			t.Errorf("%s: the record reads without a problem", name)
		}
	}
}

type serviceListCheck struct {
	*testing.T
	errors []string
}

func (c *serviceListCheck) Errorf(format string, args ...any) {
	c.errors = append(c.errors, fmt.Sprintf(format, args...))
}

func (c *serviceListCheck) Run(_ string, f func(*serviceListCheck)) bool {
	before := len(c.errors)
	f(c)
	return len(c.errors) == before
}

func TestServiceListFileMatchesWhatTheLaneWrites(t *testing.T) {
	t.Chdir(t.TempDir())
	watch := &ListWatch{ServingTicks: 1}
	lane := ListLane{Lane: "replay", Walks: []string{"walk-a"}, Observed: func(int) (*ListWatch, error) { return watch, nil }}
	full := string(RenderListRecord(lane, watch.Lines("walk-a")))
	_, noHeading, ok := strings.Cut(full, "\n")
	if !ok {
		t.Fatal("the generated file needs a heading")
	}
	for _, tc := range []struct{ name, text, want string }{
		{"as written", full, ""},
		{"missing row", string(RenderListRecord(lane, nil)), "missing walk-a"},
		{"extra walk", string(RenderListRecord(lane, append(watch.Lines("walk-a"), watch.Lines("walk-b")...))), "walk-b"},
		{"missing heading", noHeading, lane.rewrite()},
		{"extra blank line", full + "\n", lane.rewrite()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(ServiceListWalksFileName, []byte(tc.text), 0o644); err != nil {
				t.Fatal(err)
			}
			check := &serviceListCheck{T: t}
			HoldServiceLists(check, lane, false, "")
			if tc.want == "" && len(check.errors) == 0 {
				return
			}
			if tc.want == "" || len(check.errors) != 1 || !strings.Contains(check.errors[0], tc.want) {
				t.Errorf("expected a result matching %q, got %v", tc.want, check.errors)
			}
		})
	}
}

// TestListControlComplaints holds the check the controls share: the
// problems of a control name the broken tick and the class, and no other
// tick.
func TestListControlComplaints(t *testing.T) {
	onTick := []string{"tick 4: class-a: pod-a is off; the record names no such finding"}
	if complaints := ListControlComplaints(onTick, 4, "class-a"); len(complaints) != 0 {
		t.Errorf("problems that name the broken tick and class give %v", complaints)
	}
	if complaints := ListControlComplaints(onTick, 4, "class-b"); len(complaints) != 1 {
		t.Errorf("problems that lack the class give %v, want one complaint", complaints)
	}
	elsewhere := append([]string{"tick 5: class-a: pod-b is off"}, onTick...)
	if complaints := ListControlComplaints(elsewhere, 4, "class-a"); len(complaints) != 1 {
		t.Errorf("a problem on another tick gives %v, want one complaint", complaints)
	}
	if complaints := ListControlComplaints(nil, 4, "class-a"); len(complaints) != 1 {
		t.Errorf("no problem at all gives %v, want one complaint", complaints)
	}
}
