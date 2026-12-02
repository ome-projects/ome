package inferenceservice

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/render"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestOverlayStatusRequiresItsMountPath(t *testing.T) {
	overlay := &v1beta1.BaseModel{
		ObjectMeta: metav1.ObjectMeta{Name: "adapter", Namespace: "team-a"},
		Spec:       v1beta1.BaseModelSpec{Storage: &v1beta1.StorageSpec{StorageUri: ptr.To("pvc://weights/version")}},
	}
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: overlay.Namespace},
		Spec:       v1beta1.InferenceServiceSpec{Model: &v1beta1.ModelRef{Overlays: []v1beta1.ModelOverlayRef{{Name: overlay.Name}}}},
	}
	pass := servicePass{
		isvc: service, isvcConfig: &controllerconfig.InferenceServicesConfig{},
		in: render.Inputs{Service: service, Client: fakeclient.New(t, fakeclient.WithObjects(overlay))},
	}
	for _, step := range []struct {
		prefix, publishedPath string
		ready                 corev1.ConditionStatus
	}{
		{"", "", corev1.ConditionFalse},
		{"/addons", "/addons/adapter", corev1.ConditionTrue},
		{"", "/addons/adapter", corev1.ConditionFalse},
	} {
		pass.isvcConfig.ModelPaths.OverlayMountPathPrefix = step.prefix
		proceed, err := pass.resolveOverlays(t.Context())
		if err != nil || !proceed {
			t.Fatalf("resolve overlays with prefix %q: proceed=%t, err=%v", step.prefix, proceed, err)
		}
		condition := service.Status.GetCondition(v1beta1.OverlaysReady)
		if condition == nil || condition.Status != step.ready {
			t.Fatalf("prefix %q: wanted OverlaysReady=%s, got %+v, mounted=%+v", step.prefix, step.ready, condition, service.Status.MountedOverlays)
		}
		if step.ready == corev1.ConditionFalse && !strings.Contains(condition.Message, "modelPaths.overlayMountPathPrefix") {
			t.Fatalf("condition does not name the missing setting: %+v", condition)
		}
		mounted := service.Status.MountedOverlays
		if step.publishedPath == "" {
			if len(mounted) != 0 {
				t.Fatalf("the service has no pod template yet, got %+v", mounted)
			}
		} else if len(mounted) != 1 || mounted[0].Name != overlay.Name || mounted[0].MountPath != step.publishedPath {
			t.Fatalf("wanted the published mount at %s, got %+v", step.publishedPath, mounted)
		}
	}
}
