package snapshot

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
)

const (
	acceleratorLabel = "cloud.google.com/gke-tpu-accelerator"
	sliceLabel       = "cloud.google.com/gke-tpu-slice"
)

// twoFlavorQuota is a ClusterQueue with 4 chips of room in flavor tpu7x and
// 24 in flavor v6e, each flavor labelled with its accelerator.
func twoFlavorQuota() *KueueQuota {
	return &KueueQuota{
		ClusterQueues: map[string]KueueClusterQueue{"cq": {Active: true, TPUs: map[string]int64{"tpu7x": 4, "v6e": 24}}},
		ResourceFlavors: map[string]KueueResourceFlavor{
			"tpu7x": {NodeLabels: map[string]string{acceleratorLabel: "tpu7x"}},
			"v6e":   {NodeLabels: map[string]string{acceleratorLabel: "tpu-v6e"}},
		},
	}
}

func requiredAffinity(key string, op corev1.NodeSelectorOperator, values ...string) *corev1.NodeSelector {
	return &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: op, Values: values}},
	}}}
}

func taintFlavor(effect corev1.TaintEffect, tolerations ...corev1.Toleration) func(*KueueQuota) {
	return func(k *KueueQuota) {
		f := k.ResourceFlavors["v6e"]
		f.NodeTaints = []corev1.Taint{{Key: "dedicated", Value: "batch", Effect: effect}}
		f.Tolerations = tolerations
		k.ResourceFlavors["v6e"] = f
	}
}

// TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse mirrors Kueue's flavor
// assigner: a flavor counts only when its node labels match every pod's node
// selector and required node affinity, on the label keys the flavor sets, and
// the pods tolerate its NoSchedule and NoExecute taints.
func TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse(t *testing.T) {
	onTPU7x := PodInfo{TPUs: 4, NodeSelector: map[string]string{acceleratorLabel: "tpu7x"}}
	anywhere := PodInfo{TPUs: 4}
	tolerant := PodInfo{TPUs: 4, Tolerations: []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}}
	tests := []struct {
		name   string
		mutate func(*KueueQuota)
		pods   []PodInfo
		want   int64
	}{
		{"the node selector picks one flavor", nil, []PodInfo{onTPU7x}, 4},
		{"a selector on keys no flavor sets matches every flavor", nil,
			[]PodInfo{{TPUs: 4, NodeSelector: map[string]string{"cloud.google.com/gke-nodepool": "pool-1"}}}, 24},
		{"required affinity picks one flavor", nil,
			[]PodInfo{{TPUs: 4, RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpIn, "tpu7x")}}, 4},
		{"required affinity can exclude a flavor", nil,
			[]PodInfo{{TPUs: 4, RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpNotIn, "tpu-v6e")}}, 4},
		{"affinity on a key no flavor sets is ignored", nil,
			[]PodInfo{{TPUs: 4, RequiredNodeAffinity: requiredAffinity("topology.kubernetes.io/zone", corev1.NodeSelectorOpIn, "zone-a")}}, 24},
		{"a flavor must suit every pod", nil, []PodInfo{onTPU7x, anywhere}, 4},
		{"pods that want different flavors fit none", nil,
			[]PodInfo{onTPU7x, {TPUs: 4, NodeSelector: map[string]string{acceleratorLabel: "tpu-v6e"}}}, 0},
		{"an untolerated NoSchedule taint excludes the flavor", taintFlavor(corev1.TaintEffectNoSchedule), []PodInfo{anywhere}, 4},
		{"an untolerated NoExecute taint excludes the flavor", taintFlavor(corev1.TaintEffectNoExecute), []PodInfo{anywhere}, 4},
		{"a PreferNoSchedule taint does not", taintFlavor(corev1.TaintEffectPreferNoSchedule), []PodInfo{anywhere}, 24},
		{"a taint the pod tolerates does not", taintFlavor(corev1.TaintEffectNoSchedule), []PodInfo{tolerant}, 24},
		{"a taint the flavor itself tolerates does not",
			taintFlavor(corev1.TaintEffectNoSchedule, corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpExists}), []PodInfo{anywhere}, 24},
		{"a flavor that does not exist is never assigned", func(k *KueueQuota) { delete(k.ResourceFlavors, "v6e") }, []PodInfo{anywhere}, 4},
		{"a slice-provisioned replacement lands on a new slice, so a flavor that names a slice is not counted",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			[]PodInfo{{TPUs: 4, TPUSliceProvisioned: true, NodeSelector: map[string]string{sliceLabel: "slice-1"}}}, 4},
		{"a pod OME does not provision keeps its slice selector",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			[]PodInfo{{TPUs: 4, NodeSelector: map[string]string{sliceLabel: "slice-1"}}}, 24},
		{"ClusterQueue inactive", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{TPUs: map[string]int64{"v6e": 24}} }, []PodInfo{anywhere}, 0},
		{"no such ClusterQueue", func(k *KueueQuota) { delete(k.ClusterQueues, "cq") }, []PodInfo{anywhere}, 0},
		{"queues could not be listed", func(k *KueueQuota) { k.Error = "boom" }, []PodInfo{anywhere}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := twoFlavorQuota()
			if tt.mutate != nil {
				tt.mutate(k)
			}
			if got := k.TPUHeadroom("cq", tt.pods, sliceLabel); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
	var unset *KueueQuota
	if got := unset.TPUHeadroom("cq", []PodInfo{anywhere}, sliceLabel); got != 0 {
		t.Fatalf("TPUHeadroom on no quota = %d, want 0", got)
	}
}
