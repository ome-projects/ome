package controllerconfig

import (
	"testing"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"

	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestParseServingRuntimeConfig(t *testing.T) {
	for _, tc := range []struct {
		input string
		depth int
	}{
		{`{"inheritMaxDepth":7}`, 7},
		{`{"inheritMaxDepth":0}`, 0},
		{"", 0},
	} {
		cm := &corev1.ConfigMap{}
		if tc.input != "" {
			cm.Data = map[string]string{ServingRuntimeConfigName: tc.input}
		}
		cfg, err := ParseServingRuntimeConfig(cm)
		require.NoError(t, err)
		require.Equal(t, tc.depth, cfg.InheritMaxDepth)
	}
	for _, raw := range []string{`{"inheritMaxDepth":-1}`, `{"inheritMaxDepth":"five"}`, `{`} {
		_, err := ParseServingRuntimeConfig(&corev1.ConfigMap{Data: map[string]string{ServingRuntimeConfigName: raw}})
		require.ErrorContains(t, err, ServingRuntimeConfigName)
	}
}

func TestRuntimeDepthWhenAnInstallationKeepsItsConfigMap(t *testing.T) {
	checkInstallationSettings(t, ServingRuntimeConfigName, ParseServingRuntimeConfig)
	cfg, err := ParseServingRuntimeConfig(settings.EarlierConfigMap())
	require.NoError(t, err)
	require.Zero(t, cfg.InheritMaxDepth)
}

func TestShippedRuntimeInheritanceLimit(t *testing.T) {
	shipped, err := testingutils.ShippedInferenceServiceConfigMap()
	require.NoError(t, err)
	cfg, err := ParseServingRuntimeConfig(shipped)
	require.NoError(t, err)
	require.Equal(t, 5, cfg.InheritMaxDepth)
	var chart ServingRuntimeConfig
	require.NoError(t, testingutils.ShippedChartValue("ome.controller.servingRuntime", &chart))
	require.Equal(t, *cfg, chart)
}
