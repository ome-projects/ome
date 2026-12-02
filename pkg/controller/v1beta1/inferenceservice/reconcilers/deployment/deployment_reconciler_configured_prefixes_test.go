package deployment

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func ownAnnotations() map[string]string {
	return map[string]string{
		"rdma.ome.io/auto-inject":          "true",
		"runtime.ome.io/shm-profile":       "default",
		"ome.io/inject-model-init":         "true",
		"ome.io/inject-fine-tuned-adapter": "adapter-a",
		"ome.io/inject-serving-sidecar":    "true",
	}
}

func TestReconcileRewritesTheTemplateWhenThePrefixListChanges(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, appsv1.AddToScheme(scheme))
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	key := types.NamespacedName{Name: "service-engine", Namespace: "team-a"}
	// reconcile runs one pass under the given list and returns the stored
	// Deployment.
	reconcile := func(prefixes []string) *appsv1.Deployment {
		componentMeta := metav1.ObjectMeta{Name: key.Name, Namespace: key.Namespace, Labels: map[string]string{"app": key.Name}, Annotations: listedAnnotations()}
		podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
		_, err := NewDeploymentReconciler(cl, scheme, componentMeta, &v1beta1.ComponentExtensionSpec{}, podSpec, nil, prefixes).Reconcile()
		assert.NoError(t, err)
		stored := &appsv1.Deployment{}
		assert.NoError(t, cl.Get(context.TODO(), key, stored))
		return stored
	}

	listed := reconcile(testingutils.ShippedPodOnlyAnnotationPrefixes(t))
	assert.Equal(t, listedAnnotations(), listed.Spec.Template.Annotations, "under the chart's list the pod template carries all nine")

	absent := reconcile(nil)
	assert.Equal(t, ownAnnotations(), absent.Spec.Template.Annotations, "with no configured prefix the pod template carries OME's own five only")
	assert.Equal(t, listedAnnotations(), absent.Annotations, "the Deployment's own metadata keeps all nine")
	assert.NotEqual(t, listed.ResourceVersion, absent.ResourceVersion, "the changed template is written")

	back := reconcile(testingutils.ShippedPodOnlyAnnotationPrefixes(t))
	assert.Equal(t, listedAnnotations(), back.Spec.Template.Annotations, "the list's return writes all nine back")
	assert.NotEqual(t, absent.ResourceVersion, back.ResourceVersion, "the changed template is written again")
}
