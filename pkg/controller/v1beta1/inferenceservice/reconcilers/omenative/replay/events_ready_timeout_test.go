package replay

import (
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const engineWaitsAfterDecoderServes = `scenario: engine-waits-after-decoder-serves
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: {replicas: 2, image: registry.example.com/engine:v1}
      decoder: {replicas: 2, image: registry.example.com/decoder:v1}
    groups:
      - components: [engine, decoder]
        canary:
          readyTimeout: 90s
          steps:
            - {capacity: "50%", traffic: 50}
            - {capacity: "100%", traffic: 100}
  config: {requeue: 10s}
timeline:
  - tick: 1
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/engine:v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/decoder:v2}
  - tick: 3
  - tick: 4
    events:
      - clock.advance: 60s
      - capacity.reached: {component: decoder}
  - tick: 5
    events:
      - clock.advance: 89s
  - tick: 6
    events:
      - timer.readyTimeout: {slack: 0s}
`

func TestReadyTimeoutTimerUsesTheLastInstanceToFirstServe(t *testing.T) {
	trace, err := runWalk(t, engineWaitsAfterDecoderServes, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(trace, "tick=5 dispatch unit=engine state=Staging") ||
		!strings.Contains(trace, "tick=6 apply timer.readyTimeout deadline=t+2m30s now=t+2m30s") ||
		!strings.Contains(trace, "tick=6 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)") {
		t.Fatalf("the engine must wait 90 seconds after the decoder first served at second 60:\n%s", trace)
	}
}

func TestReadyTimeoutTimerUsesTheWaitingGroupsTimeout(t *testing.T) {
	for _, tc := range []struct{ name, annotation, deadline string }{
		{"group setting", "", "2m30s"},
		{"service annotation", "2m", "3m0s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			scenario, err := Parse([]byte(engineWaitsAfterDecoderServes), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			service := &scenario.Initial.Service
			service.Components["router"] = ComponentState{Replicas: 2, Image: "registry.example.com/router:v1"}
			router := service.Groups[0].DeepCopy()
			router.Components = []v1beta1.ComponentType{v1beta1.RouterComponent}
			router.Canary.ReadyTimeout = &metav1.Duration{Duration: 5 * time.Minute}
			service.Groups = append(service.Groups, *router)
			if tc.annotation != "" {
				service.Annotations = map[string]string{constants.RolloutReadyTimeoutAnnotation: tc.annotation}
			}
			trace, err := Run(t.Context(), scenario, Options{})
			if err != nil {
				t.Fatal(err)
			}
			want := "tick=6 apply timer.readyTimeout deadline=t+" + tc.deadline
			if !strings.Contains(trace, want) || !strings.Contains(trace, "tick=6 event Warning CanaryRollHeld engine canary stopped at step 0 (CapacityTimeout)") {
				t.Fatalf("the decoder first served at 60 seconds. Expected %s and an engine timeout:\n%s", want, trace)
			}
		})
	}
}
