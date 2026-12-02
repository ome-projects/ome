package render

import (
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
)

// A stored multi-node service keeps its pods: an omitted worker count takes
// the configured default, an explicit zero renders a leader-only group, and
// a positive count is kept.
func TestWorkerCountUnsetZeroAndPositive(t *testing.T) {
	mode := constants.MultiNode
	deploy := &controllerconfig.DeployConfig{Replicas: &controllerconfig.ReplicasDefaultsConfig{DefaultWorkerSize: ptr.To(3)}}
	for _, tt := range []struct {
		name string
		size *int
		want int
	}{
		{name: "omitted size takes the configured count", size: nil, want: 3},
		{name: "explicit zero renders leader-only", size: ptr.To(0), want: 0},
		{name: "positive size is kept", size: ptr.To(2), want: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner := &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1"}}
			res := &Resolved{Specs: Specs{Engine: &v1beta1.EngineSpec{
				Leader: &v1beta1.LeaderSpec{Runner: runner},
				Worker: &v1beta1.WorkerSpec{Runner: runner, Size: tt.size},
			}}}
			if err := PrepareRole(res, v1beta1.EngineComponent, &mode, deploy); err != nil {
				t.Fatal(err)
			}
			if got := res.Specs.Engine.Worker.Size; got == nil || *got != tt.want {
				t.Fatalf("prepared size = %v, want %d", got, tt.want)
			}
			service := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "team-a"}}
			piece := &Piece{Client: newRenderClient(t), DeploymentMode: res.Modes[v1beta1.EngineComponent], InferenceServiceConfig: &controllerconfig.InferenceServicesConfig{}}
			got, err := RenderComponent(t.Context(), piece, service, res.Specs, v1beta1.EngineComponent)
			if err != nil {
				t.Fatalf("render with size %d: %v", tt.want, err)
			}
			if got.WorkerSize != tt.want {
				t.Errorf("rendered workers = %d, want %d", got.WorkerSize, tt.want)
			}
			if !got.MultiPod {
				t.Error("a declared leader and worker must stay a gang")
			}
		})
	}
}
