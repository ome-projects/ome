package replay

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
)

func TestGangEditPreservesDeclaredWorkerFields(t *testing.T) {
	for _, tc := range []struct {
		name, workerFields, workerImage string
		shared                          bool
	}{
		{"independent", "workerImage: example:v1, workerEnv: {}, ", "example:v1", false},
		{"shared", "", "example:v2", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const walk = `scenario: gang-template
arrows: [T-001]
initial:
  spec: {replicas: 2, workers: 1, IMAGE_FIELDSimage: example:v1, strategy: RecreatePod}
timeline:
  - tick: 1
`
			d := mustDriver(t, strings.Replace(walk, "IMAGE_FIELDS", tc.workerFields, 1))
			var edit TimelineEvent
			if err := edit.UnmarshalJSON([]byte(`{"spec.revision":{"image":"example:v2","env":{"TEST_EXIT_AFTER":"20"},"annotations":{"example.com/rev":"v2"}}}`)); err != nil {
				t.Fatal(err)
			}
			if _, err := applySpecRevision(t.Context(), d, edit); err != nil {
				t.Fatal(err)
			}
			tmpl := d.template(d.spec.Image)
			leader, worker := tmpl.PodSpec.Containers[0], tmpl.WorkerPodSpec.Containers[0]
			exit := corev1.EnvVar{Name: "TEST_EXIT_AFTER", Value: "20"}
			if leader.Image != "example:v2" || !slices.Contains(leader.Env, exit) {
				t.Fatalf("leader = %+v", leader)
			}
			if worker.Image != tc.workerImage || slices.Contains(worker.Env, exit) != tc.shared {
				t.Fatalf("worker = %+v", worker)
			}
		})
	}
}
