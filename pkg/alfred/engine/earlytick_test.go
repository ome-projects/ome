package engine

import (
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/ome/pkg/alfred/config"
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
	ticker := &EarlyTicker{Store: acceptedDefaults(t), Log: logr.Discard(), C: make(chan struct{}, 1)}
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

// acceptedDefaults is a store that accepted a document which sets nothing:
// the built-in defaults are in force.
func acceptedDefaults(t *testing.T) *config.Store {
	t.Helper()
	store := config.NewStore()
	if _, err := store.Update([]byte("schemaVersion: 1")); err != nil {
		t.Fatal(err)
	}
	return store
}

// TestEarlyTickIgnoresNodesBeforeAConfigIsAccepted: a node turns unhealthy
// while no document is accepted. It signals nothing, although the built-in
// defaults name its condition: the first pass after acceptance reads the
// node anyway, and the accepted document may turn early passes off.
func TestEarlyTickIgnoresNodesBeforeAConfigIsAccepted(t *testing.T) {
	ticker := &EarlyTicker{Store: config.NewStore(), Log: logr.Discard(), C: make(chan struct{}, 1)}
	healthy := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node"}}
	unhealthy := healthy.DeepCopy()
	unhealthy.Status.Conditions = []corev1.NodeCondition{{Type: "GpuUnhealthy", Status: corev1.ConditionTrue}}
	ticker.observe(healthy, unhealthy)
	if len(ticker.C) != 0 {
		t.Fatal("a node change signalled before a configuration was accepted")
	}
	if _, err := ticker.Store.Update([]byte("schemaVersion: 1")); err != nil {
		t.Fatal(err)
	}
	ticker.observe(healthy, unhealthy)
	if len(ticker.C) != 1 {
		t.Fatal("the same change did not signal once a configuration was accepted")
	}
}
