//go:build !kube137

package integration

import (
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler"

	"sigs.k8s.io/ome/scheduler/pkg/plugins/gangpack"
)

type testedGangPack = gangpack.GangPack

var newGangPack = gangpack.New

const discardedPodLogLine = "The same pod is tracked in multiple places in the scheduler"

func newTestInformers(client clientset.Interface) informers.SharedInformerFactory {
	return scheduler.NewInformerFactory(client, 0)
}

func (s *topologyChange) waitOnProfile(c waitingMember) *fwk.Status {
	return s.profile.RunPermitPlugins(s.Ctx, c.state, c.pod, c.pod.Spec.NodeName)
}
