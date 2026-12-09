package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func operationScenario(t *testing.T, name string) *replay.Scenario {
	t.Helper()
	b, err := os.ReadFile("testdata/" + name + ".yaml")
	if err != nil {
		t.Fatal(err)
	}
	vocab, err := vocabulary()
	if err != nil {
		t.Fatal(err)
	}
	sc, err := replay.Parse(b, vocab)
	if err != nil {
		t.Fatal(err)
	}
	return sc
}

func operationViews(t *testing.T, sc *replay.Scenario) []replay.TickView {
	t.Helper()
	var views []replay.TickView
	_, err := replay.Run(context.Background(), sc, replay.Options{Observer: func(view replay.TickView) {
		views = append(views, view)
	}})
	if err != nil {
		t.Fatal(err)
	}
	return views
}

// At startup a replacement can wait for its runner while its operation still has time.
func checkStartingUpdate(row *v1beta1.OMENativeInstanceStatus, now time.Time) error {
	if row == nil || row.Operation == nil || row.Operation.Type != v1beta1.InstanceOperationUpdate {
		return fmt.Errorf("the replica has no open update")
	}
	op := row.Operation
	if op.Deadline.IsZero() && op.Waiting == "" {
		return fmt.Errorf("Instance %d has no deadline or waiting reason", row.Index)
	}
	if op.ID == "" || op.StartedAt.IsZero() || op.StartedAt.After(now) ||
		op.LastProgressAt.Before(&op.StartedAt) || op.LastProgressAt.After(now) || !op.Deadline.After(now) {
		return fmt.Errorf("Instance %d has an incomplete or expired update clock: %+v", row.Index, op)
	}
	return nil
}

func checkOpeningClocks(t *testing.T, first, next replay.TickView) {
	t.Helper()
	if next.Now.Sub(first.Now) != 5*time.Second {
		t.Fatalf("the passes are %s apart", next.Now.Sub(first.Now))
	}
	for _, c := range pairingSides {
		instance := memberInstance{component: c, index: 0}
		before, after := memberRow(first, instance), memberRow(next, instance)
		if err := checkStartingUpdate(before, first.Now); err != nil {
			t.Errorf("first %s start: %v", c, err)
			continue
		}
		if err := checkStartingUpdate(after, next.Now); err != nil {
			t.Errorf("%s five seconds later: %v", c, err)
			continue
		}
		a, b := before.Operation, after.Operation
		if a.Step != "Surge" || a.Waiting != "" || b.Waiting != "" || a.ID != b.ID ||
			!a.StartedAt.Equal(&b.StartedAt) || !a.LastProgressAt.Equal(&b.LastProgressAt) || !a.Deadline.Equal(&b.Deadline) ||
			b.TargetRevision != next.Replicas[c].Status.UpdateRevision || instanceServesRevision(next.Pods[c], 0, b.TargetRevision) {
			t.Errorf("%s changed an update still waiting for its runner: first %+v, next %+v", c, a, b)
		}
		copy := after.DeepCopy()
		copy.Operation.Deadline = metav1.Time{}
		if err := checkStartingUpdate(copy, next.Now); err == nil || !strings.Contains(err.Error(), "no deadline") {
			t.Errorf("%s with only its deadline removed returned %v", c, err)
		}
	}
}

func TestPublishedOperationClocksDuringStartup(t *testing.T) {
	views := operationViews(t, operationScenario(t, "operation-starts"))
	checkOpeningClocks(t, views[4], views[5])
	first := memberRow(views[5], memberInstance{v1beta1.EngineComponent, 0})
	second := memberRow(views[4], memberInstance{v1beta1.EngineComponent, 1})
	later := memberRow(views[5], memberInstance{v1beta1.EngineComponent, 1})
	if err := checkStartingUpdate(second, views[4].Now); err != nil {
		t.Fatal(err)
	}
	if first == nil || first.Operation == nil || first.Operation.ID == second.Operation.ID ||
		!second.Operation.StartedAt.Time.Equal(views[4].Now) || second.Operation.Deadline.Sub(second.Operation.StartedAt.Time) != 30*time.Minute ||
		later == nil || !equality.Semantic.DeepEqual(second.Operation, later.Operation) {
		t.Fatalf("the second engine must keep its own start and deadline: %+v, then %+v", second, later)
	}
	for _, item := range []struct {
		ref   memberInstance
		start int
	}{
		{memberInstance{v1beta1.DecoderComponent, 0}, 3},
		{memberInstance{v1beta1.EngineComponent, 0}, 4},
		{memberInstance{v1beta1.EngineComponent, 1}, 4},
	} {
		checkRunnerStartup(t, views, item.ref, item.start)
	}
}

func TestPrefillsKeepTheirOwnClocksWithinOnePass(t *testing.T) {
	sc := operationScenario(t, "operation-starts")
	sc.Timeline = sc.Timeline[:6]
	// Both prefills can start on this pass. A second between their pods makes their clocks distinguishable.
	arrivals := &sc.Timeline[4]
	arrivals.Events = slices.Insert(arrivals.Events, 2, replay.TimelineEvent{
		ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: "1s"},
	})
	views := operationViews(t, sc)
	lastStart := views[4].Now
	for i, opened := range []time.Time{lastStart.Add(-time.Second), lastStart} {
		for _, view := range views[4:] {
			row := memberRow(view, memberInstance{v1beta1.EngineComponent, int32(i)})
			if err := checkStartingUpdate(row, view.Now); err != nil {
				t.Fatal(err)
			}
			op := row.Operation
			if !op.StartedAt.Time.Equal(opened) || !op.Deadline.Time.Equal(opened.Add(30*time.Minute)) {
				t.Errorf("tick %d prefill %d opened at %s with deadline %s, want %s and %s",
					view.Tick, i, op.StartedAt, op.Deadline, opened, opened.Add(30*time.Minute))
			}
		}
	}
}

func checkRunnerStartup(t *testing.T, views []replay.TickView, instance memberInstance, opened int) {
	t.Helper()
	row := memberRow(views[opened], instance)
	if row == nil || row.Operation == nil {
		t.Fatalf("tick %d has no opening for %+v", views[opened].Tick, instance)
	}
	for _, v := range views[opened : opened+5] {
		elapsed := v.Now.Sub(row.Operation.StartedAt.Time)
		pod := startupPod(t, v, instance, row.Operation.TargetRevision)
		serving := servingPod(pod)
		running := podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue
		if running != (elapsed >= 15*time.Second) || serving != (elapsed >= 20*time.Second) {
			t.Fatalf("tick %d %+v after %s: containersReady=%t serving=%t", v.Tick, instance, elapsed, running, serving)
		}
	}
}

func startupPod(t *testing.T, v replay.TickView, instance memberInstance, revision string) *corev1.Pod {
	t.Helper()
	var replacement *corev1.Pod
	for _, pod := range v.Pods[instance.component] {
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok || index != instance.index || !query.RevisionFromPod(pod).Same(query.RevisionFromName(revision)) {
			continue
		}
		if replacement != nil {
			t.Fatalf("tick %d %s Instance %d has two replacements for revision %s", v.Tick, instance.component, index, revision)
		}
		replacement = pod
	}
	if replacement == nil {
		t.Fatalf("tick %d %s Instance %d has no replacement for revision %s", v.Tick, instance.component, instance.index, revision)
	}
	return replacement
}

// An observed release includes the interval since the last published hold.
func checkPairingHoldSpan(since, released time.Time, limit time.Duration) error {
	if elapsed := released.Sub(since); elapsed > limit {
		return fmt.Errorf("Pairing hold lasted %s, limit %s", elapsed, limit)
	}
	return nil
}

func TestPublishedPairingHoldUntilDecoderServes(t *testing.T) {
	views := operationViews(t, operationScenario(t, "pairing-hold"))
	c := v1beta1.EngineComponent
	began := views[8].Now
	source := views[0].Replicas[c].Status.CurrentRevision
	for _, v := range views[8:16] {
		ir := v.Replicas[c]
		if !instanceServesRevision(v.Pods[c], 3, source) || !instanceServesRevision(v.Pods[c], 3, ir.Status.UpdateRevision) {
			t.Fatalf("tick %d must keep the old engine and its replacement serving during the wait", v.Tick)
		}
		hold := ir.Status.RolloutHold
		if hold == nil || hold.Gate != v1beta1.RolloutHoldGatePairing || hold.Target != ir.Status.UpdateRevision ||
			!strings.Contains(hold.Reason, "decoder") || !hold.Since.Time.Equal(began) {
			t.Fatalf("tick %d needs the replica's Pairing hold since %s for its new decoder: %+v", v.Tick, began, hold)
		}
		if lc := v.Service.Status.Components[c].Lifecycle; lc == nil || !equality.Semantic.DeepEqual(lc.RolloutHold, hold) {
			t.Fatalf("tick %d service and replica disagree about the hold", v.Tick)
		}
	}
	released := views[16]
	if instanceServesRevision(released.Pods[c], 3, source) || !instanceServesRevision(released.Pods[c], 3, released.Replicas[c].Status.UpdateRevision) {
		t.Fatalf("tick %d must take only the old engine out of service", released.Tick)
	}
	if hold := released.Replicas[c].Status.RolloutHold; hold != nil || released.Service.Status.Components[c].Lifecycle.RolloutHold != nil {
		t.Fatalf("the decoder serves but the hold remains: %+v", hold)
	}
	since := views[8].Replicas[c].Status.RolloutHold.Since.Time
	if elapsed := released.Now.Sub(since); elapsed != 40*time.Second {
		t.Fatalf("the published hold lasted %s, want 40s", elapsed)
	}
	limit := genPairingLimitsFromFixture(t).Hold.Duration
	if err := checkPairingHoldSpan(since, released.Now, limit); err != nil {
		t.Fatal(err)
	}
}

func TestPublishedPairingHoldTimeLimit(t *testing.T) {
	limit := genPairingLimitsFromFixture(t).Hold.Duration
	for _, extra := range []time.Duration{0, time.Second} {
		t.Run((limit + extra).String(), func(t *testing.T) {
			sc := operationScenario(t, "pairing-hold")
			partner := &sc.Timeline[len(sc.Timeline)-2]
			delay := limit + extra - 40*time.Second
			advance := replay.TimelineEvent{ID: replay.ClockAdvance, Args: replay.EventArgs{Duration: delay.String()}}
			partner.Events = append([]replay.TimelineEvent{advance}, partner.Events...)
			views := operationViews(t, sc)
			held, released := views[len(views)-2], views[len(views)-1]
			before := held.Replicas[v1beta1.EngineComponent].Status.RolloutHold
			after := released.Replicas[v1beta1.EngineComponent].Status.RolloutHold
			target := released.Replicas[v1beta1.DecoderComponent].Status.UpdateRevision
			if instanceServesRevision(views[len(views)-3].Pods[v1beta1.DecoderComponent], 3, target) ||
				!instanceServesRevision(held.Pods[v1beta1.DecoderComponent], 3, target) ||
				!instanceServesRevision(released.Pods[v1beta1.DecoderComponent], 3, target) {
				t.Fatal("the engine can release on its first pass after the decoder starts serving")
			}
			if before == nil || before.Gate != v1beta1.RolloutHoldGatePairing || after != nil {
				t.Fatalf("the replica should publish Pairing until release: before %+v, after %+v", before, after)
			}
			if span := released.Now.Sub(before.Since.Time); span != limit+extra {
				t.Fatalf("the wait lasted %s, want %s", span, limit+extra)
			}
			err := checkPairingHoldSpan(before.Since.Time, released.Now, limit)
			if (err != nil) != (extra > 0) {
				t.Fatalf("the hold limit accepted exactly %s and must reject every longer wait: %v", limit, err)
			}
		})
	}
}

func TestPublishedSiblingFailureKeepsOneAttempt(t *testing.T) {
	views := operationViews(t, operationScenario(t, "sibling-failures"))
	c := v1beta1.EngineComponent
	for _, v := range views[4:6] {
		ir := v.Replicas[c]
		if ir.Status.ServingReplicas != 8 {
			t.Errorf("tick %d has %d serving engines, want all eight original sources", v.Tick, ir.Status.ServingReplicas)
		}
		blocks := ir.Status.RetryBlocks
		if len(blocks) != 1 || blocks[0].AttemptsStarted != 1 || blocks[0].State != v1beta1.RetryBlockBackoff ||
			blocks[0].TargetRevision != ir.Status.UpdateRevision {
			t.Fatalf("tick %d needs one spent attempt on the failed revision, got %+v", v.Tick, blocks)
		}
		for idx := int32(0); idx <= int32(v.Tick-5); idx++ {
			row := memberRow(v, memberInstance{c, idx})
			if row == nil || row.LastFailure == nil || row.LastFailure.Reason != "ImagePullBackOff" || row.PodCount != 2 || row.ServingPodCount != 1 {
				t.Errorf("tick %d engine %d lost its failed replacement or serving source: %+v", v.Tick, idx, row)
			}
		}
	}
	first := views[4].Replicas[c].Status.RetryBlocks[0]
	second := views[5].Replicas[c].Status.RetryBlocks[0]
	for idx := int32(0); idx < 2; idx++ {
		v := views[4+idx]
		ref := memberInstance{c, idx}
		row := memberRow(v, ref)
		failed := startupPod(t, v, ref, v.Replicas[c].Status.UpdateRevision)
		if row == nil || row.LastFailure == nil || row.LastFailure.PodName != failed.Name || !row.LastFailure.Time.Time.Equal(v.Now) {
			t.Fatalf("tick %d engine %d lost the pod or time of its failure", v.Tick, idx)
		}
	}
	if first.NextRetryAt == nil || second.NextRetryAt == nil || !first.NextRetryAt.Equal(second.NextRetryAt) ||
		first.NextRetryAt.Sub(views[4].Now) != time.Minute || second.LastFailureAt == nil || !second.LastFailureAt.Time.Equal(views[5].Now) ||
		second.FirstFailureAt == nil || !second.FirstFailureAt.Time.Equal(views[4].Now) || second.Reason != "ImagePullBackOff" {
		t.Fatalf("the sibling should refresh the failure and keep the first retry time: first %+v, second %+v", first, second)
	}
	checkRetryStarts(t, views)
	checkServingSources(t, views)
	last := views[len(views)-1].Replicas[c]
	if last.Status.Replicas != 4 || last.Status.ServingReplicas != 4 || len(last.Status.RetryBlocks) != 1 ||
		last.Status.RetryBlocks[0].State != v1beta1.RetryBlockHeld || last.Status.RetryBlocks[0].AttemptsStarted != 3 {
		t.Errorf("the held push should keep four serving engines after the scale: %+v", last.Status)
	}
}

func checkServingSources(t *testing.T, views []replay.TickView) {
	t.Helper()
	c := v1beta1.EngineComponent
	source := views[0].Replicas[c].Status.CurrentRevision
	for i := range int32(8) {
		ref := memberInstance{c, i}
		old := startupPod(t, views[0], ref, source)
		for _, v := range views[1 : len(views)-1] {
			pod := startupPod(t, v, ref, source)
			if old.UID == "" || pod.UID != old.UID || !servingPod(pod) || pod.DeletionTimestamp != nil {
				t.Fatalf("tick %d: original engine %d with UID %q must still serve", v.Tick, i, old.UID)
			}
		}
	}
}

func checkRetryStarts(t *testing.T, views []replay.TickView) {
	t.Helper()
	ref := memberInstance{v1beta1.EngineComponent, 0}
	for _, i := range []int{6, 10} {
		v := views[i]
		before, after := views[i-1].Replicas[ref.component].Status.RetryBlocks, v.Replicas[ref.component].Status.RetryBlocks
		if len(before) != 1 || before[0].State != v1beta1.RetryBlockBackoff || before[0].NextRetryAt == nil || !before[0].NextRetryAt.Time.Equal(v.Now) ||
			len(after) != 1 || after[0].State != v1beta1.RetryBlockRetryInProgress {
			t.Fatalf("tick %d must start the retry when it is due: before %+v, after %+v", v.Tick, before, after)
		}
		target := v.Replicas[ref.component].Status.UpdateRevision
		for index := range int32(2) {
			instance := memberInstance{ref.component, index}
			failed := startupPod(t, views[i-1], instance, target)
			deleting := startupPod(t, v, instance, target)
			row := memberRow(v, instance)
			if row == nil || row.Operation == nil || !row.Operation.StartedAt.Time.Equal(v.Now) || row.Operation.TargetRevision != target ||
				failed.UID == "" || failed.UID != deleting.UID || failed.DeletionTimestamp != nil || deleting.DeletionTimestamp == nil {
				t.Fatalf("tick %d must open engine %d's retry over the failed pod %s and request its deletion", v.Tick, index, failed.UID)
			}
			for _, pod := range views[i+1].Pods[ref.component] {
				if pod.Name == failed.Name {
					t.Fatalf("tick %d still has pod %s", views[i+1].Tick, pod.Name)
				}
			}
			created := views[i+2]
			newPod := startupPod(t, created, instance, target)
			if newPod.Name != failed.Name || newPod.UID == "" || newPod.UID == failed.UID || !newPod.CreationTimestamp.Time.Equal(created.Now) {
				t.Fatalf("tick %d engine %d: failed UID %q, new pod %s UID %q, created %s", created.Tick, index, failed.UID, newPod.Name, newPod.UID, newPod.CreationTimestamp)
			}
		}
	}
}

func TestRetryRequiresADueAttemptAndAFreshPod(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func(*replay.Scenario)
		want string
	}{
		{"one second early", func(s *replay.Scenario) { s.Timeline[6].Events[0].Args.Duration = "54s" }, "cannot start before"},
		{"failed pod still present", func(s *replay.Scenario) { s.Timeline[7].Events = nil }, "must remove the failed replacement"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc := operationScenario(t, "sibling-failures")
			sc.Timeline = sc.Timeline[:9]
			tc.edit(sc)
			_, err := replay.Run(context.Background(), sc, replay.Options{})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("retry returned %v, want %q", err, tc.want)
			}
		})
	}
	t.Run("disappearance and creation in one pass", func(t *testing.T) {
		sc := operationScenario(t, "sibling-failures")
		sc.Timeline = sc.Timeline[:9]
		gone := sc.Timeline[7].Events[1:]
		sc.Timeline[7].Events = sc.Timeline[7].Events[:1]
		sc.Timeline[8].Events = append(gone, sc.Timeline[8].Events...)
		// A staged disappearance frees the name, so the retry in the same pass proceeds.
		if _, err := replay.Run(context.Background(), sc, replay.Options{}); err != nil {
			t.Fatalf("retry returned %v, want success", err)
		}
	})
}
