package isvcreplay_test

import (
	_ "embed"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

func pairingRouterPods(v replay.TickView) map[string]types.UID {
	found := map[string]types.UID{}
	for _, p := range v.Pods[v1beta1.RouterComponent] {
		found[p.Name] = p.UID
	}
	return found
}
