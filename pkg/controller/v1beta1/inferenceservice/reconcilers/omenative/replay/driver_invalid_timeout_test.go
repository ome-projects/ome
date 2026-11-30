package replay

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestComponentTimeoutProjectsOnItsOwnAndKeepsTheInputIndependent(t *testing.T) {
	const window = 47 * time.Second
	original := ServiceState{Components: map[string]ComponentState{"engine": {InstanceReadyTimeout: &metav1.Duration{Duration: window}}}}
	d := &driver{service: cloneService(original)}
	projected := d.componentExt(v1beta1.EngineComponent)
	if projected.Lifecycle == nil || projected.Lifecycle.InstanceReadyTimeout == nil || projected.Lifecycle.InstanceReadyTimeout.Duration != window {
		t.Fatalf("the component supplied a readiness window of %s, got %+v", window, projected.Lifecycle)
	}
	projected.Lifecycle.InstanceReadyTimeout.Duration = time.Second
	if d.service.Components["engine"].InstanceReadyTimeout.Duration != window {
		t.Error("changing the projected replica also changed the service")
	}
	d.service.Components["engine"].InstanceReadyTimeout.Duration = 2 * time.Second
	if original.Components["engine"].InstanceReadyTimeout.Duration != window {
		t.Error("changing one run also changed the next run's starting service")
	}
}

func TestInvalidOperatorTimeoutLeavesTheComponentWindowInForce(t *testing.T) {
	for _, value := range []string{"0s", "invalid"} {
		walk := strings.Replace(pairedRebuildWalk, "instanceReadyTimeout: 30m", "instanceReadyTimeout: "+value, 1)
		t.Run(value, func(t *testing.T) {
			checkSurgeDeadlines(t, recreateViews(t, walk), 0)
			override := strings.Replace(walk, "decoder: {replicas: 6", "decoder: {instanceReadyTimeout: 47s, replicas: 6", 1)
			checkSurgeDeadlines(t, recreateViews(t, override), 47*time.Second)
		})
	}
}
