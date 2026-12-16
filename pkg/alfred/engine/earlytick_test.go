package engine

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestEarlyTickMaintenanceMatchChanges(t *testing.T) {
	store := config.NewStore()
	_, err := store.Update([]byte(`
schemaVersion: 1
earlyTickOn: [NodeMaintenanceChange]
policies:
  nodeHealth:
    maintenance:
      triggers:
      - name: label
        label: {key: ops.example/patch, value: ""}
      - name: taint
        taint: {key: ops.example/patch, value: planned, effect: NoSchedule}
      - name: condition
        condition: {type: Patching, status: "True"}
`))
	if err != nil {
		t.Fatal(err)
	}
	ticker := &EarlyTicker{Store: store, Log: logr.Discard(), C: make(chan struct{}, 1)}
	base := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
	label := base.DeepCopy()
	label.Labels = map[string]string{"ops.example/patch": ""}
	labelWrong := base.DeepCopy()
	labelWrong.Labels = map[string]string{"ops.example/patch": "wrong"}
	taint := base.DeepCopy()
	taint.Spec.Taints = []corev1.Taint{{Key: "ops.example/patch", Value: "planned", Effect: corev1.TaintEffectNoSchedule}}
	taintWrong := taint.DeepCopy()
	taintWrong.Spec.Taints[0].Effect = corev1.TaintEffectNoExecute
	condition := base.DeepCopy()
	condition.Status.Conditions = []corev1.NodeCondition{{Type: "Patching", Status: corev1.ConditionTrue}}
	heartbeat := condition.DeepCopy()
	heartbeat.Status.Conditions[0].LastHeartbeatTime = metav1.Now()
	heartbeat.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Now())
	conditionFalse := condition.DeepCopy()
	conditionFalse.Status.Conditions[0].Status = corev1.ConditionFalse
	unrelated := base.DeepCopy()
	unrelated.Labels = map[string]string{"unrelated": "value"}
	unrelated.Spec.Taints = []corev1.Taint{{Key: "unrelated", Effect: corev1.TaintEffectNoSchedule}}
	tests := []struct {
		name      string
		old, next *corev1.Node
		want      bool
	}{
		{"label match", base, label, true},
		{"label clear", label, base, true},
		{"label stops matching", label, labelWrong, true},
		{"label mismatch", base, labelWrong, false},
		{"taint match", base, taint, true},
		{"taint clear", taint, base, true},
		{"taint stops matching", taint, taintWrong, true},
		{"taint mismatch", base, taintWrong, false},
		{"condition match", base, condition, true},
		{"condition clear", condition, conditionFalse, true},
		{"condition removed", condition, base, true},
		{"condition mismatch", base, conditionFalse, false},
		{"heartbeat only", condition, heartbeat, false},
		{"unrelated metadata", base, unrelated, false},
		{"different evidence remains requested", label, taint, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticker.observe(tt.old, tt.next)
			got := false
			select {
			case <-ticker.C:
				got = true
			default:
			}
			if got != tt.want {
				t.Fatalf("early tick=%t, want=%t", got, tt.want)
			}
		})
	}
	ticker.observe(base, label)
	ticker.observe(base, taint)
	ticker.observe(base, condition)
	if len(ticker.C) != 1 {
		t.Fatalf("signals not coalesced: %d", len(ticker.C))
	}
	<-ticker.C
	if _, err := store.Update([]byte("schemaVersion: 1\nearlyTickOn: []")); err != nil {
		t.Fatal(err)
	}
	ticker.observe(base, label)
	ticker.observe(base, condition)
	if len(ticker.C) != 0 {
		t.Fatal("explicit empty earlyTickOn did not disable events")
	}
	if _, err := store.Update([]byte("schemaVersion: 1\npolicies:\n  nodeHealth:\n    maintenance:\n      triggers: [{name: new-label, label: {key: ops.example/patch}}]")); err != nil {
		t.Fatal(err)
	}
	ticker.observe(base, labelWrong)
	if len(ticker.C) != 1 {
		t.Fatal("hot reload did not apply new maintenance matcher and default event")
	}
	<-ticker.C
	if _, err := store.Update([]byte("schemaVersion: 1")); err != nil {
		t.Fatal(err)
	}
	ticker.observe(base, label)
	if len(ticker.C) != 0 {
		t.Fatal("maintenance rules must be disabled by default")
	}
}

func TestEarlyTickMaintenanceStartTime(t *testing.T) {
	store := config.NewStore()
	if _, err := store.Update([]byte(`
schemaVersion: 1
earlyTickOn: [NodeMaintenanceChange]
policies:
  nodeHealth:
    maintenance:
      triggers:
      - name: leaving
        label: {key: ops.example/leave-at, valueIsStartTime: true}
`)); err != nil {
		t.Fatal(err)
	}
	ticker := &EarlyTicker{Store: store, Log: logr.Discard(), C: make(chan struct{}, 1)}
	base := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
	withValue := func(value string) *corev1.Node {
		node := base.DeepCopy()
		node.Labels = map[string]string{"ops.example/leave-at": value}
		return node
	}
	// One second after 1970 has passed; the last second of 9999 has not.
	past, future := withValue("1"), withValue("253402300799")
	tests := []struct {
		name      string
		old, next *corev1.Node
		want      bool
	}{
		{"start time already passed", base, past, true},
		{"start time in the future", base, future, false},
		{"future start time moved to the past", future, past, true},
		{"past start time moved to the future", past, future, true},
		{"future start time removed", future, base, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticker.observe(tt.old, tt.next)
			got := false
			select {
			case <-ticker.C:
				got = true
			default:
			}
			if got != tt.want {
				t.Fatalf("early tick=%t, want=%t", got, tt.want)
			}
		})
	}
}

func TestEarlyTickHealthTransitionTimeChanges(t *testing.T) {
	ticker := &EarlyTicker{Store: config.NewStore(), Log: logr.Discard(), C: make(chan struct{}, 1)}
	old := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}, Status: corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: "GpuUnhealthy", Status: corev1.ConditionFalse, LastTransitionTime: metav1.NewTime(time.Unix(1, 0))}}}}
	next := old.DeepCopy()
	next.Status.Conditions[0].LastTransitionTime = metav1.NewTime(time.Unix(2, 0))
	ticker.observe(old, next)
	if len(ticker.C) != 1 {
		t.Fatal("recovery boundary change did not wake decision loop")
	}
}

func TestEarlyTickConditionChangeIgnoresUnreadConditions(t *testing.T) {
	store := config.NewStore()
	if _, err := store.Update([]byte(`
schemaVersion: 1
earlyTickOn: [NodeConditionChange]
policies:
  nodeHealth:
    triggerConditions: [AcceleratorUnhealthy]
    maintenance:
      triggers:
      - name: patching
        condition: {type: Patching, status: "True"}
`)); err != nil {
		t.Fatal(err)
	}
	ticker := &EarlyTicker{Store: store, Log: logr.Discard(), C: make(chan struct{}, 1)}
	at := func(sec int64) metav1.Time { return metav1.NewTime(time.Unix(sec, 0)) }
	node := func(conditions ...corev1.NodeCondition) *corev1.Node {
		return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}, Status: corev1.NodeStatus{Conditions: conditions}}
	}
	cond := func(conditionType string, status corev1.ConditionStatus, sec int64) corev1.NodeCondition {
		return corev1.NodeCondition{Type: corev1.NodeConditionType(conditionType), Status: status, LastTransitionTime: at(sec)}
	}
	healthy := cond("AcceleratorUnhealthy", corev1.ConditionFalse, 1)
	busy := cond("WorkloadRunning", corev1.ConditionTrue, 1)
	idle := cond("WorkloadRunning", corev1.ConditionFalse, 2)
	tests := []struct {
		name      string
		old, next *corev1.Node
		want      bool
	}{
		{"unread condition flips", node(healthy, busy), node(healthy, idle), false},
		{"unread condition appears", node(healthy), node(healthy, busy), false},
		{"unread condition disappears", node(healthy, busy), node(healthy), false},
		{"unread condition flips to unknown", node(healthy, busy), node(healthy, cond("WorkloadRunning", corev1.ConditionUnknown, 3)), false},
		{"trigger condition turns true", node(healthy, busy), node(cond("AcceleratorUnhealthy", corev1.ConditionTrue, 2), busy), true},
		{"trigger condition transition time moves", node(healthy), node(cond("AcceleratorUnhealthy", corev1.ConditionFalse, 2)), true},
		{"trigger condition appears", node(busy), node(busy, healthy), true},
		{"trigger condition disappears", node(healthy, busy), node(busy), true},
		{"maintenance condition turns true", node(healthy), node(healthy, cond("Patching", corev1.ConditionTrue, 2)), true},
		{"heartbeat only", node(healthy), func() *corev1.Node {
			n := node(healthy)
			n.Status.Conditions[0].LastHeartbeatTime = at(9)
			n.Status.Conditions[0].Reason = "Rechecked"
			return n
		}(), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticker.observe(tt.old, tt.next)
			got := false
			select {
			case <-ticker.C:
				got = true
			default:
			}
			if got != tt.want {
				t.Fatalf("early tick=%t, want=%t", got, tt.want)
			}
		})
	}
}

// earlyTicker is a ticker on a store loaded from yaml.
func earlyTicker(t *testing.T, yaml string) *EarlyTicker {
	t.Helper()
	store := config.NewStore()
	if _, err := store.Update([]byte(yaml)); err != nil {
		t.Fatal(err)
	}
	return &EarlyTicker{Store: store, Log: logr.Discard(), Namespace: "ome", C: make(chan struct{}, 1)}
}

// ticked reports and drains the ticker's signal.
func ticked(e *EarlyTicker) bool {
	select {
	case <-e.C:
		return true
	default:
		return false
	}
}

func TestEarlyTickGangWaitingSignalsOnceWhenAGangStartsToWait(t *testing.T) {
	waiting := func(keys ...string) *snapshot.ClusterSnapshot {
		s := &snapshot.ClusterSnapshot{}
		for _, key := range keys {
			s.WaitingGangs = append(s.WaitingGangs, snapshot.WaitingGang{Key: key, Nodes: 16})
		}
		return s
	}
	tests := []struct {
		name              string
		previous, current *snapshot.ClusterSnapshot
		want              bool
	}{
		{"first observation", nil, waiting("prod/a/engine/0"), true},
		{"first observation, no gang waits", nil, waiting(), false},
		{"a gang starts to wait", waiting(), waiting("prod/a/engine/0"), true},
		{"the gang still waits", waiting("prod/a/engine/0"), waiting("prod/a/engine/0"), false},
		{"another gang starts to wait", waiting("prod/a/engine/0"), waiting("prod/a/engine/0", "prod/b/engine/1"), true},
		{"a gang stops waiting", waiting("prod/a/engine/0", "prod/b/engine/1"), waiting("prod/b/engine/1"), false},
		{"no gang waits", waiting(), waiting(), false},
	}
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [GangWaiting]")
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticker.ObserveSnapshot(tt.previous, tt.current)
			if got := ticked(ticker); got != tt.want {
				t.Fatalf("early tick=%t, want=%t", got, tt.want)
			}
		})
	}
	ticker.ObserveSnapshot(waiting(), waiting("prod/a/engine/0", "prod/b/engine/1"))
	ticker.ObserveSnapshot(waiting(), waiting("prod/c/engine/0"))
	if len(ticker.C) != 1 {
		t.Fatalf("signals not coalesced: %d", len(ticker.C))
	}
	for _, yaml := range []string{"schemaVersion: 1", "schemaVersion: 1\nearlyTickOn: [NodeConditionChange, MigrationEnded]"} {
		ticker := earlyTicker(t, yaml)
		ticker.ObserveSnapshot(waiting(), waiting("prod/a/engine/0"))
		if ticked(ticker) {
			t.Fatalf("%q: a trigger earlyTickOn does not list signalled", yaml)
		}
	}
}

// readerCache is a cache whose reads go to a client.
type readerCache struct {
	ctrlcache.Cache
	reader client.Reader
}

func (c readerCache) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return c.reader.Get(ctx, key, obj, opts...)
}

func TestEarlyTickMigrationEndedSignalsOnceForAlfredsRequests(t *testing.T) {
	requested := journalMove(t, "prod/a", "node1", "DomainFragmentation", false, testNow)
	requested.Phase, requested.CompletedAt, requested.Reason = dispatchAcknowledged, nil, "UUIDStatusObserved"
	cl := fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).
		WithObjects(dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{requested}})).Build()
	replica := func(rows map[string]v1beta1.MigrationPhase) *v1beta1.InferenceReplica {
		ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine"}}
		for id, phase := range rows {
			ir.Status.Migrations = append(ir.Status.Migrations, v1beta1.MigrationStatus{RequestUUID: id, Phase: phase})
		}
		return ir
	}
	alfred, other := requested.UUID, "f4f9e8c2-8e44-4a41-9e8a-6a2a0f3c2d10"
	tests := []struct {
		name      string
		old, next map[string]v1beta1.MigrationPhase
		want      bool
	}{
		{"Alfred's migration completes", map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseDraining}, map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseCompleted}, true},
		{"Alfred's migration fails", map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseSurgePending}, map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseFailed}, true},
		{"Alfred's request is refused at once", nil, map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseFailed}, true},
		{"Alfred's migration progresses", map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseAccepted}, map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseSurgePending}, false},
		{"Alfred's migration had ended", map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseCompleted}, map[string]v1beta1.MigrationPhase{alfred: v1beta1.MigrationPhaseCompleted}, false},
		{"another requester's migration completes", map[string]v1beta1.MigrationPhase{other: v1beta1.MigrationPhaseDraining}, map[string]v1beta1.MigrationPhase{other: v1beta1.MigrationPhaseCompleted}, false},
	}
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: cl}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ticker.observeReplica(replica(tt.old), replica(tt.next))
			if got := ticked(ticker); got != tt.want {
				t.Fatalf("early tick=%t, want=%t", got, tt.want)
			}
		})
	}
	ended := []map[string]v1beta1.MigrationPhase{{alfred: v1beta1.MigrationPhaseDraining}, {alfred: v1beta1.MigrationPhaseCompleted}}
	for _, yaml := range []string{"schemaVersion: 1", "schemaVersion: 1\nearlyTickOn: [NodeConditionChange, GangWaiting]"} {
		ticker := earlyTicker(t, yaml)
		ticker.Cache = readerCache{reader: cl}
		ticker.observeReplica(replica(ended[0]), replica(ended[1]))
		if ticked(ticker) {
			t.Fatalf("%q: a trigger earlyTickOn does not list signalled", yaml)
		}
	}
	ticker = earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).Build()}
	ticker.observeReplica(replica(ended[0]), replica(ended[1]))
	if ticked(ticker) {
		t.Fatal("without a dispatch journal no migration is Alfred's")
	}
}

// TestEarlyTickSignalsAMigrationEndedBeforeTheJournalListedIt: the replica
// update that ends Alfred's migration arrives before the cached journal lists
// its request. The journal's update that lists it signals the end, once.
func TestEarlyTickSignalsAMigrationEndedBeforeTheJournalListedIt(t *testing.T) {
	e := journalMove(t, "prod/a", "source", "DomainFragmentation", true, testNow)
	listed := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{e}})
	running := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine"}}
	ended := running.DeepCopy()
	ended.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Phase: v1beta1.MigrationPhaseCompleted}}
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).
		WithObjects(dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{}})).Build()}
	ticker.observeReplica(running, ended)
	if ticked(ticker) {
		t.Fatal("signalled before the journal listed the request")
	}
	ticker.observeJournal(listed)
	if !ticked(ticker) {
		t.Fatal("no signal on the journal update that lists the request")
	}
	ticker.observeJournal(listed)
	if ticked(ticker) {
		t.Fatal("the end was signalled twice")
	}
}

// TestEarlyTickReadsTheJournalAgainForAnEndItDoesNotList: the cached journal
// lists a new request before its update reaches the ticker. The replica
// update that ends that request's migration signals at once.
func TestEarlyTickReadsTheJournalAgainForAnEndItDoesNotList(t *testing.T) {
	first := journalMove(t, "prod/a", "source", "DomainFragmentation", true, testNow)
	second := journalMove(t, "prod/b", "source", "DomainFragmentation", true, testNow)
	cl := fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).
		WithObjects(dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{first}})).Build()
	ends := func(name, id string) (running, done *v1beta1.InferenceReplica) {
		running = &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: name}}
		done = running.DeepCopy()
		done.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Phase: v1beta1.MigrationPhaseCompleted}}
		return running, done
	}
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: cl}
	ticker.observeReplica(ends("a-engine", first.UUID))
	if !ticked(ticker) {
		t.Fatal("no signal for the request the journal listed first")
	}
	listed := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{first, second}})
	cm := &corev1.ConfigMap{}
	if err := cl.Get(context.Background(), client.ObjectKeyFromObject(listed), cm); err != nil {
		t.Fatal(err)
	}
	cm.Data = listed.Data
	if err := cl.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	ticker.observeReplica(ends("b-engine", second.UUID))
	if !ticked(ticker) {
		t.Fatal("no signal for a request the cached journal lists")
	}
}

// TestEarlyTickKeepsFewEndsOfOtherRequests: an end of a request the journal
// lists signals at once and is not kept, even after many other requesters'
// migrations ended. Ends the journal does not list are kept for at most
// endedPendingTTL, endedPendingMax of them, the oldest dropped first: with as
// many others kept, Alfred's next end, which the journal lists only later, is
// still signalled.
func TestEarlyTickKeepsFewEndsOfOtherRequests(t *testing.T) {
	e := journalMove(t, "prod/a", "source", "DomainFragmentation", true, testNow)
	listed := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{e}})
	unlisted := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{}})
	ends := func(id string) (*v1beta1.InferenceReplica, *v1beta1.InferenceReplica) {
		running := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "a-engine"}}
		ended := running.DeepCopy()
		ended.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Phase: v1beta1.MigrationPhaseCompleted}}
		return running, ended
	}
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).WithObjects(unlisted.DeepCopy()).Build()}
	for i := range endedPendingMax + 10 {
		ticker.observeReplica(ends(fmt.Sprintf("other-%d", i)))
	}
	if ticked(ticker) || len(ticker.ended) != endedPendingMax {
		t.Fatalf("others' ends: %d kept, want %d and no signal", len(ticker.ended), endedPendingMax)
	}
	ticker.observeReplica(ends(e.UUID))
	ticker.observeJournal(listed)
	if !ticked(ticker) {
		t.Fatal("Alfred's end, kept beside as many others, was not signalled once the journal listed it")
	}
	kept := len(ticker.ended)
	ticker.observeReplica(ends(e.UUID))
	if !ticked(ticker) || len(ticker.ended) != kept {
		t.Fatalf("an end the journal lists: %d kept, want %d and a signal", len(ticker.ended), kept)
	}
	for id := range ticker.ended {
		ticker.ended[id] = time.Now().Add(-endedPendingTTL - time.Second)
	}
	ticker.observeJournal(unlisted)
	if len(ticker.ended) != 0 {
		t.Fatalf("%d ends kept past endedPendingTTL", len(ticker.ended))
	}
}

// TestEarlyTickSignalsOnceForAnEndItDropped: Alfred's migration ends before
// the journal lists its request, and endedPendingMax ends of other requests
// follow, which drop it from the ends kept. The journal update that lists
// the request still signals, once.
func TestEarlyTickSignalsOnceForAnEndItDropped(t *testing.T) {
	e := journalMove(t, "prod/a", "source", "DomainFragmentation", true, testNow)
	unlisted := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{}})
	ticker := earlyTicker(t, "schemaVersion: 1\nearlyTickOn: [MigrationEnded]")
	ticker.Cache = readerCache{reader: fake.NewClientBuilder().WithScheme(dispatchTestScheme(t)).WithObjects(unlisted).Build()}
	end := func(id string) {
		running := &v1beta1.InferenceReplica{}
		ended := running.DeepCopy()
		ended.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Phase: v1beta1.MigrationPhaseCompleted}}
		ticker.observeReplica(running, ended)
	}
	end(e.UUID)
	for i := range endedPendingMax {
		end(fmt.Sprintf("other-%d", i))
	}
	if _, kept := ticker.ended[e.UUID]; kept || ticked(ticker) {
		t.Fatalf("Alfred's end kept: %t; want it dropped for the newer ends, and no signal yet", kept)
	}
	listed := dispatchStateConfigMap(t, "ome", &dispatchJournal{Version: "v1", Entries: []dispatchEntry{e}})
	ticker.observeJournal(listed)
	if !ticked(ticker) {
		t.Fatal("the journal update after an end was dropped did not signal")
	}
	ticker.observeJournal(listed)
	if ticked(ticker) {
		t.Fatal("a second journal update signalled again for the dropped end")
	}
}
