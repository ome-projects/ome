package tpudefrag

import (
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/alfred/testutil"
)

// queued makes every pod of workload's Instances name LocalQueue prod/lq.
func queued(snap *snapshot.ClusterSnapshot, workload string) {
	for _, comp := range snap.Workloads[key(workload, 0).Workload].Components {
		for _, inst := range comp.Instances {
			for i := range inst.Pods {
				inst.Pods[i].KueueQueue = "lq"
			}
		}
	}
}

// runningRevision is the ControllerRevision the test Instances run.
var runningRevision = types.NamespacedName{Namespace: "prod", Name: "revision-1"}

// headroom gives LocalQueue prod/lq a ClusterQueue that can admit chips more
// TPU chips, and records the pod template the Instances run.
func headroom(chips int64) snapshot.KueueQuota {
	return snapshot.KueueQuota{
		LocalQueues:     map[types.NamespacedName]snapshot.KueueLocalQueue{{Namespace: "prod", Name: "lq"}: {ClusterQueue: "cq", Active: true}},
		ClusterQueues:   map[string]snapshot.KueueClusterQueue{"cq": {Active: true, TPUs: map[string]int64{"tpu7x": chips}}},
		ResourceFlavors: map[string]snapshot.KueueResourceFlavor{"tpu7x": {}},
		Templates:       map[types.NamespacedName]snapshot.KueueTemplate{runningRevision: {}},
	}
}

// quotaCases are the queue states one 4-chip Instance meets. want is the
// advisory reason the Instance gets; "" means it may move.
var quotaCases = []struct {
	name   string
	queued bool
	kueue  snapshot.KueueQuota
	want   string
}{
	{"pods name no queue", false, snapshot.KueueQuota{Error: "Kueue is not installed"}, ""},
	{"queue has room for exactly one Instance", true, headroom(4), ""},
	{"queue full and may not borrow", true, headroom(0), policy.AdvisoryNoQuotaHeadroom},
	{"queue one chip short", true, headroom(3), policy.AdvisoryNoQuotaHeadroom},
	{"ClusterQueue inactive", true, func() snapshot.KueueQuota {
		k := headroom(64)
		k.ClusterQueues["cq"] = snapshot.KueueClusterQueue{TPUs: map[string]int64{"tpu7x": 64}}
		return k
	}(), policy.AdvisoryNoQuotaHeadroom},
	{"queues could not be listed", true, snapshot.KueueQuota{Error: "list localqueues: forbidden"}, policy.AdvisoryQuotaUnresolved},
	{"LocalQueue missing", true, func() snapshot.KueueQuota {
		k := headroom(64)
		k.LocalQueues = nil
		return k
	}(), policy.AdvisoryQuotaUnresolved},
	{"ClusterQueue missing", true, func() snapshot.KueueQuota {
		k := headroom(64)
		k.ClusterQueues = nil
		return k
	}(), policy.AdvisoryQuotaUnresolved},
	{"running revision unreadable", true, func() snapshot.KueueQuota {
		k := headroom(64)
		k.Templates[runningRevision] = snapshot.KueueTemplate{Error: "controllerrevisions is forbidden"}
		return k
	}(), policy.AdvisoryQuotaUnresolved},
	{"running revision not read", true, func() snapshot.KueueQuota {
		k := headroom(64)
		k.Templates = nil
		return k
	}(), policy.AdvisoryQuotaUnresolved},
}

// TestBuildDrainsOnlyWhereQuotaAdmitsTheReplacement: partition A's only
// Instance moves into B's free half. The drain is planned only when Kueue can
// admit the replacement beside the original, or the pods name no queue.
func TestBuildDrainsOnlyWhereQuotaAdmitsTheReplacement(t *testing.T) {
	for _, tt := range quotaCases {
		t.Run(tt.name, func(t *testing.T) {
			snap := newCluster(t).partition("pod-a", "A").partition("pod-a", "B").full("C").full("D").
				instance("prod/a", "A-0").instance("prod/b", "B-0").build()
			snap.Workloads[key("prod/b", 0).Workload].Movable = false
			if tt.queued {
				queued(snap, "prod/a")
			}
			snap.Kueue = tt.kueue
			if reason, _ := movableReason(snap, testConfig(), key("prod/a", 0)); reason != tt.want {
				t.Fatalf("movableReason = %q, want %q", reason, tt.want)
			}
			plan := Build(snap, testConfig(), now, nil)
			if tt.want == "" && (len(plan.Intents) != 1 || !reflect.DeepEqual(plan.Intents[0].Partitions, []string{"A"})) {
				t.Fatalf("intents = %+v, want A drained", plan.Intents)
			}
			if tt.want != "" && len(plan.Intents) != 0 {
				t.Fatalf("intents = %+v, want none: the replacement would not be admitted", plan.Intents)
			}
		})
	}
}

// TestEvaluateWithholdsDrainMovesWithoutQuota: a settled drain's move is
// executable only while its queue can admit the replacement. The dispatcher
// replays Evaluate on a fresh snapshot before each submission, so a queue that
// fills up after the drain opened withholds the move there too. A full queue
// is a lasting reason: the partition cannot empty, so the drain ends
// unmovable and emits no move.
func TestEvaluateWithholdsDrainMovesWithoutQuota(t *testing.T) {
	for _, tt := range quotaCases {
		t.Run(tt.name, func(t *testing.T) {
			snap := newCluster(t).
				partition("pod-a", "A", func(i int) []testutil.NodeOption {
					return fenced("d1", "A", now.Add(-2*time.Minute), i != 0)(i)
				}).
				partition("pod-a", "E").full("C").
				instance("prod/a", "A-0").build()
			if tt.queued {
				queued(snap, "prod/a")
			}
			snap.Kueue = tt.kueue
			got := (&Policy{}).Evaluate(snap, executeConfig())
			if lastingReasons[tt.want] {
				if end := Build(snap, executeConfig(), now, nil).Open[0].End; len(got) != 0 || end != OutcomeUnmovable {
					t.Fatalf("candidates = %+v, End = %q; want none and %s", got, end, OutcomeUnmovable)
				}
				return
			}
			if len(got) != 1 {
				t.Fatalf("candidates = %+v, want one", got)
			}
			c := got[0]
			if tt.want == "" && (!c.Executable || c.TPUSlice == nil || c.AdvisoryReason != "") {
				t.Fatalf("candidate = %+v, want an executable TPU slice move", c)
			}
			if tt.want != "" && (c.Executable || c.TPUSlice != nil || c.AdvisoryReason != tt.want) {
				t.Fatalf("candidate = %+v, want a %s advisory", c, tt.want)
			}
			if again := (&Policy{}).Evaluate(snap, executeConfig()); !reflect.DeepEqual(got, again) {
				t.Fatalf("Evaluate is not a pure function of the snapshot:\n%+v\n%+v", got, again)
			}
		})
	}
}

// TestQuotaCountsEveryQueuedPodOfTheInstance: the replacement needs quota for
// the chips of every pod that names the queue, here two 4-chip pods; a pod
// that names no queue needs none.
func TestQuotaCountsEveryQueuedPodOfTheInstance(t *testing.T) {
	build := func(chips int64) *snapshot.ClusterSnapshot {
		snap := newCluster(t).partition("pod-a", "A").partition("pod-a", "B").
			instance("prod/a", "A-0", "A-1").build()
		queued(snap, "prod/a")
		snap.Kueue = headroom(chips)
		return snap
	}
	if reason, _ := movableReason(build(7), testConfig(), key("prod/a", 0)); reason != policy.AdvisoryNoQuotaHeadroom {
		t.Fatalf("7 chips for an 8-chip Instance: reason = %q, want %s", reason, policy.AdvisoryNoQuotaHeadroom)
	}
	if reason, plan := movableReason(build(8), testConfig(), key("prod/a", 0)); reason != "" || plan == nil {
		t.Fatalf("8 chips for an 8-chip Instance: reason = %q, plan = %+v", reason, plan)
	}
	snap := build(4)
	snap.Workloads[key("prod/a", 0).Workload].Components["engine"].Instances[0].Pods[1].KueueQueue = ""
	if reason, _ := movableReason(snap, testConfig(), key("prod/a", 0)); reason != "" {
		t.Fatalf("one queued 4-chip pod with 4 chips of room: reason = %q, want movable", reason)
	}
}

// TestQuotaSumsDemandPerClusterQueue: two LocalQueues feeding one
// ClusterQueue draw on the same headroom, so the replacement needs room for
// the chips of every pod charged to that ClusterQueue together.
func TestQuotaSumsDemandPerClusterQueue(t *testing.T) {
	build := func(chips int64) *snapshot.ClusterSnapshot {
		snap := newCluster(t).partition("pod-a", "A").partition("pod-a", "B").
			instance("prod/a", "A-0", "A-1").build()
		pods := snap.Workloads[key("prod/a", 0).Workload].Components["engine"].Instances[0].Pods
		pods[0].KueueQueue, pods[1].KueueQueue = "lq-a", "lq-b"
		snap.Kueue = headroom(chips)
		snap.Kueue.LocalQueues = map[types.NamespacedName]snapshot.KueueLocalQueue{
			{Namespace: "prod", Name: "lq-a"}: {ClusterQueue: "cq", Active: true},
			{Namespace: "prod", Name: "lq-b"}: {ClusterQueue: "cq", Active: true},
		}
		return snap
	}
	if reason, _ := movableReason(build(4), testConfig(), key("prod/a", 0)); reason != policy.AdvisoryNoQuotaHeadroom {
		t.Fatalf("two 4-chip pods on one ClusterQueue with 4 chips of room: reason = %q, want %s", reason, policy.AdvisoryNoQuotaHeadroom)
	}
	if reason, plan := movableReason(build(8), testConfig(), key("prod/a", 0)); reason != "" || plan == nil {
		t.Fatalf("8 chips for two 4-chip pods: reason = %q, plan = %+v", reason, plan)
	}
}

// TestQuotaCountsOnlyFlavorsTheReplacementCanUse: room in a flavor whose node
// labels the replacement's template rules out does not admit it.
func TestQuotaCountsOnlyFlavorsTheReplacementCanUse(t *testing.T) {
	const accelerator = "node.kubernetes.io/instance-type"
	build := func(compatibleChips int64) *snapshot.ClusterSnapshot {
		snap := newCluster(t).partition("pod-a", "A").partition("pod-a", "B").
			instance("prod/a", "A-0").build()
		queued(snap, "prod/a")
		snap.Kueue = headroom(0)
		snap.Kueue.Templates[runningRevision] = snapshot.KueueTemplate{Leader: snapshot.PodScheduling{NodeSelector: map[string]string{accelerator: "tpu7x"}}}
		snap.Kueue.ClusterQueues["cq"] = snapshot.KueueClusterQueue{Active: true, TPUs: map[string]int64{"tpu7x": compatibleChips, "v6e": 64}}
		snap.Kueue.ResourceFlavors = map[string]snapshot.KueueResourceFlavor{
			"tpu7x": {NodeLabels: map[string]string{accelerator: "tpu7x"}},
			"v6e":   {NodeLabels: map[string]string{accelerator: "other"}},
		}
		return snap
	}
	if reason, _ := movableReason(build(0), testConfig(), key("prod/a", 0)); reason != policy.AdvisoryNoQuotaHeadroom {
		t.Fatalf("room only in an incompatible flavor: reason = %q, want %s", reason, policy.AdvisoryNoQuotaHeadroom)
	}
	if reason, plan := movableReason(build(4), testConfig(), key("prod/a", 0)); reason != "" || plan == nil {
		t.Fatalf("room in the compatible flavor: reason = %q, plan = %+v", reason, plan)
	}
}
