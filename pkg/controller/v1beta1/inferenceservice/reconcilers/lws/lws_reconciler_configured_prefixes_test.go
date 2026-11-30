package lws

import (
	"context"
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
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

func TestCreateLWSTemplatesFollowTheConfiguredPrefixes(t *testing.T) {
	annotations := listedAnnotations()
	maps.Copy(annotations, map[string]string{"editor.example.com/write-counter": "1", "scrape.example.com/port": "8080"})
	// templates builds the set under the given list and returns its two pod
	// templates.
	templates := func(prefixes []string) lws.LeaderWorkerTemplate {
		componentMeta := metav1.ObjectMeta{
			Name: "service-engine", Namespace: "team-a",
			Labels:      map[string]string{"app": "service-engine"},
			Annotations: maps.Clone(annotations),
		}
		podSpec := func() *corev1.PodSpec {
			return &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
		}
		return createLWS(podSpec(), podSpec(), 7, &v1beta1.ComponentExtensionSpec{}, componentMeta, prefixes).Spec.LeaderWorkerTemplate
	}

	absent := templates(nil)
	assert.Equal(t, ownAnnotations(), absent.LeaderTemplate.Annotations, "with no configured prefix the leader template carries OME's own five only")
	assert.Equal(t, ownAnnotations(), absent.WorkerTemplate.Annotations, "with no configured prefix the worker template carries OME's own five only")

	added := templates([]string{"scrape.example.com/"})
	want := ownAnnotations()
	want["scrape.example.com/port"] = "8080"
	assert.Equal(t, want, added.LeaderTemplate.Annotations, "the leader template gains the key under the configured prefix")
	assert.Equal(t, want, added.WorkerTemplate.Annotations, "the worker template gains the key under the configured prefix")
}

func TestReconcileRewritesTheLeaderWorkerSetWhenThePrefixListChanges(t *testing.T) {
	scheme := runtime.NewScheme()
	assert.NoError(t, lws.AddToScheme(scheme))
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	key := types.NamespacedName{Name: constants.LWSName("service-engine"), Namespace: "team-a"}
	// reconcile runs one pass under the given list and returns the two pod
	// templates and the version of the stored set.
	reconcile := func(prefixes []string) (lws.LeaderWorkerTemplate, string) {
		componentMeta := metav1.ObjectMeta{
			Name: "service-engine", Namespace: "team-a",
			Labels:      map[string]string{"app": "service-engine"},
			Annotations: listedAnnotations(),
		}
		podSpec := func() *corev1.PodSpec {
			return &corev1.PodSpec{Containers: []corev1.Container{{Name: "runner", Image: "example.com/serving:v1"}}}
		}
		_, err := NewLWSReconciler(cl, scheme, podSpec(), podSpec(), 7, &v1beta1.ComponentExtensionSpec{}, componentMeta, prefixes).Reconcile()
		assert.NoError(t, err)
		stored := &lws.LeaderWorkerSet{}
		assert.NoError(t, cl.Get(context.TODO(), key, stored))
		return stored.Spec.LeaderWorkerTemplate, stored.ResourceVersion
	}

	listed, listedVersion := reconcile(testingutils.ShippedPodOnlyAnnotationPrefixes(t))
	assert.Equal(t, listedAnnotations(), listed.LeaderTemplate.Annotations, "under the chart's list the leader template carries all nine")

	absent, absentVersion := reconcile(nil)
	assert.Equal(t, ownAnnotations(), absent.LeaderTemplate.Annotations, "with no configured prefix the leader template carries OME's own five only")
	assert.Equal(t, ownAnnotations(), absent.WorkerTemplate.Annotations, "with no configured prefix the worker template carries OME's own five only")
	assert.NotEqual(t, listedVersion, absentVersion, "the changed templates are written")

	back, backVersion := reconcile(testingutils.ShippedPodOnlyAnnotationPrefixes(t))
	assert.Equal(t, listedAnnotations(), back.LeaderTemplate.Annotations, "the list's return writes all nine back")
	assert.NotEqual(t, absentVersion, backVersion, "the changed templates are written again")
}
