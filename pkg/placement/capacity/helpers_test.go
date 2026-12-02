package capacity

import (
	"encoding/json"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

// Capacity tests build resource requests for containers and placement units.

const (
	demandGPU = "example.com/gpu"
	demandTPU = "example.com/tpu"
)

func demandContainer(name string, requests map[string]string) corev1.Container {
	values := corev1.ResourceList{}
	for name, quantity := range requests {
		values[corev1.ResourceName(name)] = resource.MustParse(quantity)
	}
	return corev1.Container{Name: name, Image: "example.com/serving:v1", Resources: corev1.ResourceRequirements{Requests: values.DeepCopy(), Limits: values}}
}

func gpuContainer(name, quantity string) corev1.Container {
	return demandContainer(name, map[string]string{demandGPU: quantity})
}

func demandSet(name string, count int64, containers ...corev1.Container) PodSet {
	return PodSet{Name: name, Count: count, Spec: &corev1.PodSpec{Containers: containers}}
}

func demandUnit() ReplicaUnit {
	return ReplicaUnit{InputFingerprint: "resolved-inputs", Engine: []PodSet{demandSet("primary", 1, gpuContainer("runner", "2"))}}
}

func demandJSON(t *testing.T, value any) string {
	t.Helper()
	encoded, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(encoded)
}
