package integration

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	configv1 "k8s.io/kube-scheduler/config/v1"
	schedconfig "k8s.io/kubernetes/pkg/scheduler/apis/config"
	"k8s.io/kubernetes/pkg/scheduler/apis/config/scheme"
	groupv1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
)

// testPodGroup gives the synthetic gang ten seconds to reach the gate.
func testPodGroup(name, namespace string, minMember int32) *groupv1.PodGroup {
	seconds := int32(10)
	return &groupv1.PodGroup{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       groupv1.PodGroupSpec{MinMember: minMember, ScheduleTimeoutSeconds: &seconds},
	}
}

// defaultSchedulerConfig uses the defaults of the scheduler binary under test.
func defaultSchedulerConfig() (schedconfig.KubeSchedulerConfiguration, error) {
	versioned := configv1.KubeSchedulerConfiguration{}
	scheme.Scheme.Default(&versioned)
	cfg := schedconfig.KubeSchedulerConfiguration{}
	err := scheme.Scheme.Convert(&versioned, &cfg, nil)
	return cfg, err
}
