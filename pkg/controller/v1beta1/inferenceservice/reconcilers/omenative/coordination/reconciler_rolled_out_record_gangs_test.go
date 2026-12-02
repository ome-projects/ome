package coordination

import (
	"context"
	"maps"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// Each gang serves through its leader. One serving version can replace a stale
// record once both gangs run that version.
func TestRolledOutRecordReadsGangsByTheirServingLeader(t *testing.T) {
	t.Parallel()
	leader, worker := v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker
	const writtenBack = "llama-engine-rev-v1"
	for _, row := range []struct {
		name string
		// pods are the gang pods the pass lists.
		pods []countedPod
		// target is the version the replica is headed for.
		target  string
		updated int32
		serving map[string]int32
		// latest is the version the record names as rolled out after the pass.
		latest string
	}{
		{
			name:    "two gangs serve version 2, so the pass records version 2",
			pods:    []countedPod{{"v2", 0, leader, podServing}, {"v2", 0, worker, podServing}, {"v2", 1, leader, podServing}, {"v2", 1, worker, podServing}},
			target:  "v2",
			updated: 2,
			serving: map[string]int32{"v2": 4},
			latest:  "llama-engine-rev-v2",
		},
		{
			name:    "a gang of version 2 and a gang of version 3 serve through their leaders, so the pass leaves the record alone",
			pods:    []countedPod{{"v2", 0, leader, podServing}, {"v2", 0, worker, podServing}, {"v3", 1, leader, podServing}, {"v3", 1, worker, podServing}},
			target:  "v3",
			updated: 1,
			serving: map[string]int32{"v2": 2, "v3": 2},
			latest:  writtenBack,
		},
		{
			name:    "one gang still runs version 2 with its leader out of rotation",
			pods:    []countedPod{{"v2", 0, leader, podHeldOut}, {"v2", 0, worker, podServing}, {"v3", 1, leader, podServing}, {"v3", 1, worker, podServing}},
			target:  "v3",
			updated: 1,
			serving: map[string]int32{"v3": 2},
			latest:  writtenBack,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			isvc := testOMENativeISVC()
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {LatestRolledoutRevision: writtenBack},
			}
			replica := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
				Status:     v1beta1.InferenceReplicaStatus{UpdateRevision: isvc.Name + "-engine-" + row.target, Replicas: 2, UpdatedReplicas: row.updated},
			}
			for _, pod := range row.pods {
				if pod.runner == leader {
					replica.Status.InstanceStatuses = append(replica.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
						Index: int32(pod.index), RunningRevision: replica.Name + "-" + pod.hash,
					})
				}
			}
			counts := servingPodsByRevision(servingCountPods(isvc, row.pods))
			if !maps.Equal(counts, row.serving) {
				t.Errorf("serving pods by version = %v, want %v", counts, row.serving)
			}
			err := updateTrafficStatus(context.Background(), testClient(replica), isvc,
				[]v1beta1.ComponentType{v1beta1.EngineComponent},
				map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: counts}, 1)
			if err != nil {
				t.Fatalf("the pass failed: %v", err)
			}
			if got := isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision; got != row.latest {
				t.Errorf("the record names %q as rolled out, want %q (the pass counted %v)", got, row.latest, counts)
			}
		})
	}
}
