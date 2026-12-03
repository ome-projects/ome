package v1beta1testing

import (
	"os"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// ReferencingService builds a service that references an engine and an optional router.
func ReferencingService(engine, router string) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a", UID: "svc-uid", Generation: 3},
		Spec:       v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{engine}}},
		Status:     v1beta1.InferenceServiceStatus{Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}},
	}
	if router != "" {
		isvc.Spec.ReplicaRefs.Router = []string{router}
	}
	return isvc
}

// RunnerReplica builds a standalone replica with one runner serving the given port.
func RunnerReplica(name string, c v1beta1.ComponentType, port int32) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-a"},
		Spec: v1beta1.InferenceReplicaSpec{
			Component: c,
			Runners: []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
				Containers: []corev1.Container{{Name: "server", Image: "example.com/serving:1.0", Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: port}}}},
			}}}},
		},
	}
}

// RoleGroup builds a rollout group with an optional single canary step.
func RoleGroup(role v1beta1.ComponentType, steps bool) v1beta1.RolloutGroup {
	g := v1beta1.RolloutGroup{Components: []v1beta1.ComponentType{role}}
	if steps {
		g.Canary = &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}}
	}
	return g
}

// SelectOwnershipCases keeps the first case for each pair of settings.
// OME_REPLICA_OWNERSHIP_HUNT=full runs every combination.
func SelectOwnershipCases() func([]string) bool {
	full := os.Getenv("OME_REPLICA_OWNERSHIP_HUNT") == "full"
	type pair struct {
		first, second int
		left, right   string
	}
	seen := make(map[pair]bool)
	return func(row []string) bool {
		if full {
			return true
		}
		include := false
		for j, right := range row {
			for i, left := range row[:j] {
				choice := pair{i, j, left, right}
				if !seen[choice] {
					seen[choice] = true
					include = true
				}
			}
		}
		return include
	}
}
