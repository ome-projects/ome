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

// leaderOf is a template whose pods all render from spec.
func leaderOf(spec PodScheduling) *KueueTemplate { return &KueueTemplate{Leader: spec} }

// TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse mirrors Kueue's flavor
// assigner: a flavor counts only when its node labels match the node selector
// and required node affinity of every pod's template, on the label keys the
// flavor sets, and the templates tolerate its NoSchedule and NoExecute taints.
func TestTPUHeadroomCountsOnlyFlavorsThePodsCanUse(t *testing.T) {
	onTPU7x := PodScheduling{NodeSelector: map[string]string{acceleratorLabel: "tpu7x"}}
	tolerant := PodScheduling{Tolerations: []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpExists}}}
	pod := []PodInfo{{TPUs: 4}}
	gang := []PodInfo{{TPUs: 4, Runner: "leader"}, {TPUs: 4, Runner: "worker"}}
	tests := []struct {
		name   string
		mutate func(*KueueQuota)
		tmpl   *KueueTemplate
		pods   []PodInfo
		want   int64
	}{
		{"the node selector picks one flavor", nil, leaderOf(onTPU7x), pod, 4},
		{"a selector on keys no flavor sets matches every flavor", nil,
			leaderOf(PodScheduling{NodeSelector: map[string]string{"cloud.google.com/gke-nodepool": "pool-1"}}), pod, 24},
		{"required affinity picks one flavor", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpIn, "tpu7x")}), pod, 4},
		{"required affinity can exclude a flavor", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity(acceleratorLabel, corev1.NodeSelectorOpNotIn, "tpu-v6e")}), pod, 4},
		{"affinity on a key no flavor sets is ignored", nil,
			leaderOf(PodScheduling{RequiredNodeAffinity: requiredAffinity("topology.kubernetes.io/zone", corev1.NodeSelectorOpIn, "zone-a")}), pod, 24},
		{"workers render from the worker template, and a flavor must suit every pod", nil,
			&KueueTemplate{Worker: &onTPU7x}, gang, 4},
		{"without a worker template, workers render from the leader's", nil, leaderOf(PodScheduling{}), gang, 24},
		{"pods that want different flavors fit none", nil,
			&KueueTemplate{Leader: onTPU7x, Worker: &PodScheduling{NodeSelector: map[string]string{acceleratorLabel: "tpu-v6e"}}}, gang, 0},
		{"an untolerated NoSchedule taint excludes the flavor", taintFlavor(corev1.TaintEffectNoSchedule), leaderOf(PodScheduling{}), pod, 4},
		{"an untolerated NoExecute taint excludes the flavor", taintFlavor(corev1.TaintEffectNoExecute), leaderOf(PodScheduling{}), pod, 4},
		{"a PreferNoSchedule taint does not", taintFlavor(corev1.TaintEffectPreferNoSchedule), leaderOf(PodScheduling{}), pod, 24},
		{"a taint the template tolerates does not", taintFlavor(corev1.TaintEffectNoSchedule), leaderOf(tolerant), pod, 24},
		{"a taint the flavor itself tolerates does not",
			taintFlavor(corev1.TaintEffectNoSchedule, corev1.Toleration{Key: "dedicated", Operator: corev1.TolerationOpExists}), leaderOf(PodScheduling{}), pod, 24},
		{"a flavor that does not exist is never assigned", func(k *KueueQuota) { delete(k.ResourceFlavors, "v6e") }, leaderOf(PodScheduling{}), pod, 4},
		{"a slice-provisioned replacement lands on a new slice, so a flavor that names a slice is not counted",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			leaderOf(PodScheduling{NodeSelector: map[string]string{sliceLabel: "slice-1"}}), []PodInfo{{TPUs: 4, TPUSliceProvisioned: true}}, 4},
		{"a pod OME does not provision keeps its slice selector",
			func(k *KueueQuota) { k.ResourceFlavors["v6e"].NodeLabels[sliceLabel] = "slice-1" },
			leaderOf(PodScheduling{NodeSelector: map[string]string{sliceLabel: "slice-1"}}), pod, 24},
		{"no template", nil, nil, pod, 0},
		{"ClusterQueue inactive", func(k *KueueQuota) { k.ClusterQueues["cq"] = KueueClusterQueue{TPUs: map[string]int64{"v6e": 24}} }, leaderOf(PodScheduling{}), pod, 0},
		{"no such ClusterQueue", func(k *KueueQuota) { delete(k.ClusterQueues, "cq") }, leaderOf(PodScheduling{}), pod, 0},
		{"queues could not be listed", func(k *KueueQuota) { k.Error = "boom" }, leaderOf(PodScheduling{}), pod, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			k := twoFlavorQuota()
			if tt.mutate != nil {
				tt.mutate(k)
			}
			if got := k.TPUHeadroom("cq", tt.pods, tt.tmpl, sliceLabel); got != tt.want {
				t.Fatalf("TPUHeadroom = %d, want %d", got, tt.want)
			}
		})
	}
	var unset *KueueQuota
	if got := unset.TPUHeadroom("cq", pod, leaderOf(PodScheduling{}), sliceLabel); got != 0 {
		t.Fatalf("TPUHeadroom on no quota = %d, want 0", got)
	}
}
