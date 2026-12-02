//go:build kube137

package integration

import (
	"k8s.io/client-go/informers"
	clientset "k8s.io/client-go/kubernetes"
	fwk "k8s.io/kube-scheduler/framework"
	"k8s.io/kubernetes/pkg/scheduler"

	"sigs.k8s.io/ome/scheduler/pkg/plugins/gangpack"
)

type testedGangPack = gangpack.Kube137

var newGangPack = gangpack.NewKube137

const discardedPodLogLine = "Discarding the popped entity"

func newTestInformers(client clientset.Interface) informers.SharedInformerFactory {
	return scheduler.NewInformerFactory(client, 0, nil)
}

func (s *topologyChange) waitOnProfile(c waitingMember) *fwk.Status {
	waitTimes, status := s.profile.RunPermitPlugins(s.Ctx, c.state, c.pod, c.pod.Spec.NodeName)
	if status.IsWait() {
		s.profile.AddWaitingPod(c.pod, waitTimes)
	}
	return status
}
