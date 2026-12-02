package controllerconfig

import (
	"sync"
	"testing"

	"github.com/go-logr/logr/funcr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"sigs.k8s.io/ome/pkg/constants"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func otherSystemPrefixes() []string {
	return []string{"k8s.grafana.com/", "loki.grafana.com/", "prometheus.io/", "networking.gke.io/"}
}

func TestPodOnlyAnnotationPrefixesComeFromTheConfigMapOnly(t *testing.T) {
	for name, tc := range map[string]struct {
		data map[string]string
		want []string
	}{
		"absent key":  {data: map[string]string{}},
		"blank value": {data: map[string]string{PodOnlyAnnotationPrefixesConfigName: "  \n"}},
		"null":        {data: map[string]string{PodOnlyAnnotationPrefixesConfigName: "null"}},
		"empty list":  {data: map[string]string{PodOnlyAnnotationPrefixesConfigName: "[]"}, want: []string{}},
		"a domain prefix and a full key": {
			data: map[string]string{PodOnlyAnnotationPrefixesConfigName: `["scrape.example.com/", "example.com/exact-key"]`},
			want: []string{"scrape.example.com/", "example.com/exact-key"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			cfg, err := inferenceServicesConfigFromConfigMap(&corev1.ConfigMap{Data: tc.data})
			require.NoError(t, err)
			require.Equal(t, tc.want, cfg.PodOnlyAnnotationPrefixes)
			require.Equal(t, tc.want, cfg.PodOnlyPrefixes())
		})
	}

	cfg, err := inferenceServicesConfigFromConfigMap(nil)
	require.NoError(t, err)
	require.Empty(t, cfg.PodOnlyPrefixes(), "no ConfigMap lists no prefix")
	var none *InferenceServicesConfig
	require.Empty(t, none.PodOnlyPrefixes(), "a nil configuration lists no prefix")
}

func TestPodOnlyAnnotationPrefixesRefuseAMalformedList(t *testing.T) {
	for name, data := range map[string]string{
		"not json":       `[`,
		"an object":      `{"prefix": "scrape.example.com/"}`,
		"a number entry": `[1]`,
		"an empty entry": `["scrape.example.com/", ""]`,
		"a blank entry":  `[" "]`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := inferenceServicesConfigFromConfigMap(&corev1.ConfigMap{Data: map[string]string{PodOnlyAnnotationPrefixesConfigName: data}})
			require.ErrorContains(t, err, PodOnlyAnnotationPrefixesConfigName)
		})
	}
}

func TestShippedConfigurationsCarryThePodOnlyAnnotationPrefixes(t *testing.T) {
	shipped, err := testingutils.ShippedInferenceServiceConfigMap()
	require.NoError(t, err)
	cfg, err := inferenceServicesConfigFromConfigMap(shipped)
	require.NoError(t, err)
	require.Equal(t, otherSystemPrefixes(), cfg.PodOnlyPrefixes(), "config/configmap/inferenceservice.yaml")
	require.Equal(t, otherSystemPrefixes(), testingutils.ShippedPodOnlyAnnotationPrefixes(t), "charts/ome-resources/values.yaml")

	rendering, _, err := RenderingConfig(shipped)
	require.NoError(t, err)
	require.Equal(t, otherSystemPrefixes(), rendering.PodOnlyPrefixes(), "RenderingConfig of the shipped ConfigMap")
}

func TestManagerLogsOnceThatNoPodOnlyAnnotationPrefixIsListed(t *testing.T) {
	var lines []string
	previous := podOnlyPrefixesLog
	podOnlyPrefixesLog = funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{})
	podOnlyPrefixesEmptyOnce = sync.Once{}
	t.Cleanup(func() {
		podOnlyPrefixesLog = previous
		podOnlyPrefixesEmptyOnce = sync.Once{}
	})
	// load reads the manager's configuration from a ConfigMap with the given data.
	load := func(data map[string]string) {
		clientset := fake.NewClientset(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
			Data:       data,
		})
		_, err := NewInferenceServicesConfigCached(NewConfigCache(0), clientset)
		require.NoError(t, err)
	}

	load(map[string]string{PodOnlyAnnotationPrefixesConfigName: `["scrape.example.com/"]`})
	require.Empty(t, lines, "a configured list is not logged")

	load(map[string]string{})
	load(map[string]string{PodOnlyAnnotationPrefixesConfigName: "[]"})
	require.Len(t, lines, 1, "the missing list is logged once per process")
	require.Contains(t, lines[0], "inferenceservice-config lists no podOnlyAnnotationPrefixes")
	require.Contains(t, lines[0], "reaches a pod only when a Component declares it")
}
