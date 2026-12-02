package components

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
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

// storedTemplates reads the pod templates that the controller stored for this component.
func storedTemplates(t *testing.T, cl client.Client, mode constants.DeploymentModeType, key types.NamespacedName) map[string]map[string]string {
	t.Helper()
	ctx := context.Background()
	out := map[string]map[string]string{}
	switch mode {
	case constants.OMENative:
		replica := &v1beta1.InferenceReplica{}
		require.NoError(t, cl.Get(ctx, key, replica))
		for _, runner := range replica.Spec.Runners {
			out[string(runner.Name)+" runner"] = runner.Template.Annotations
		}
	case constants.RawDeployment:
		deployment := &appsv1.Deployment{}
		require.NoError(t, cl.Get(ctx, key, deployment))
		out["Deployment"] = deployment.Spec.Template.Annotations
	case constants.MultiNode:
		set := &lws.LeaderWorkerSet{}
		require.NoError(t, cl.Get(ctx, types.NamespacedName{Namespace: key.Namespace, Name: constants.LWSName(key.Name)}, set))
		out["leader"] = set.Spec.LeaderWorkerTemplate.LeaderTemplate.Annotations
		out["worker"] = set.Spec.LeaderWorkerTemplate.WorkerTemplate.Annotations
	}
	return out
}

func TestRolesWithoutConfiguredPrefixes(t *testing.T) {
	ctx := context.Background()
	onService := unlistedAnnotations()
	for key, value := range listedAnnotations() {
		if _, own := ownAnnotations()[key]; !own {
			onService[key] = value
		}
	}
	for _, mode := range []constants.DeploymentModeType{constants.OMENative, constants.RawDeployment, constants.MultiNode} {
		cl := componentClient(t, fakeclient.WithTypes(lws.AddToScheme))
		roles := rolesUnderTest(cl, mode, &controllerconfig.InferenceServicesConfig{})
		if mode == constants.MultiNode {
			// The router and the encoder run no gang.
			roles = roles[:2]
		}
		for _, role := range roles {
			if mode == constants.OMENative {
				role.seedReplica(t, cl)
			}
			key := role.deploy(t, mode)
			templates := storedTemplates(t, cl, mode, key)
			require.NotEmpty(t, templates, "%s %s pod templates", mode, role.component)
			for name, got := range templates {
				require.Equal(t, ownAnnotations(), got, "%s %s %s template", mode, role.component, name)
			}
			if mode == constants.OMENative {
				isvc, meta := role.service()
				require.NoError(t, role.steps.reconcileOMENativeSubresources(ctx, isvc, meta, servingPod()), "%s Service step", role.component)
			}
			service := &corev1.Service{}
			require.NoError(t, cl.Get(ctx, key, service))
			require.Equal(t, onService, service.Annotations, "%s %s Service", mode, role.component)
		}
	}
}

func TestPrefixListChangesMintNoRevision(t *testing.T) {
	ctx := context.Background()
	const key = "prometheus.io/port"
	tc := goldenCases()[0]
	tc.service.Annotations[key] = "8080"
	c := goldenClient(t, tc)
	configKey := client.ObjectKey{Namespace: goldenNamespace, Name: constants.InferenceServiceConfigMapName}
	// setList writes the operator ConfigMap with the given list, or without
	// the key when the list is empty.
	setList := func(list string) {
		cm := &corev1.ConfigMap{}
		require.NoError(t, c.Get(ctx, configKey, cm))
		delete(cm.Data, controllerconfig.PodOnlyAnnotationPrefixesConfigName)
		if list != "" {
			cm.Data[controllerconfig.PodOnlyAnnotationPrefixesConfigName] = list
		}
		require.NoError(t, c.Update(ctx, cm))
	}

	listed := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", listed.Runners[0].Template.Annotations[key], "under the chart's list the annotation reaches the runner template")

	setList("")
	absent := renderThroughProjector(t, ctx, c, tc)
	require.NotContains(t, absent.Runners[0].Template.Annotations, key, "with no configured prefix the stored template loses the annotation")
	require.Equal(t, listed.RevisionHash, absent.RevisionHash, "the missing list mints no revision")

	setList(chartPodOnlyPrefixesJSON(t))
	back := renderThroughProjector(t, ctx, c, tc)
	require.Equal(t, "8080", back.Runners[0].Template.Annotations[key], "the list's return writes the annotation back")
	require.Equal(t, listed.RevisionHash, back.RevisionHash, "the list's return mints no revision")
}
