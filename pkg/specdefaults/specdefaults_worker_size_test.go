package specdefaults

import (
	"testing"

	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

// A group inherits the configured worker count when both the service and runtime omit it.
func TestWorkerSizeComesFromTheDeployBlock(t *testing.T) {
	gang := func() *v1beta1.EngineSpec {
		return &v1beta1.EngineSpec{Leader: &v1beta1.LeaderSpec{}, Worker: &v1beta1.WorkerSpec{}}
	}
	three := &controllerconfig.DeployConfig{Replicas: &controllerconfig.ReplicasDefaultsConfig{DefaultWorkerSize: ptr.To(3)}}

	engine := gang()
	Engine(engine, constants.OMENative, three)
	if engine.Worker.Size == nil || *engine.Worker.Size != 3 {
		t.Fatalf("configured size 3: got %v", engine.Worker.Size)
	}

	engine = gang()
	Engine(engine, constants.OMENative, &controllerconfig.DeployConfig{})
	if engine.Worker.Size != nil {
		t.Fatalf("no configured size: want unset, got %d", *engine.Worker.Size)
	}

	sized := gang()
	sized.Worker.Size = ptr.To(5)
	Engine(sized, constants.OMENative, three)
	if *sized.Worker.Size != 5 {
		t.Fatalf("an authored size wins: got %d", *sized.Worker.Size)
	}
}
