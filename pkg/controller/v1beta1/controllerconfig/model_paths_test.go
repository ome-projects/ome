package controllerconfig

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	v1 "k8s.io/api/core/v1"

	pkgtest "sigs.k8s.io/ome/pkg/utils/testing"
)

func TestParseModelPathsConfig(t *testing.T) {
	paths, err := ParseModelPathsConfig(&v1.ConfigMap{Data: map[string]string{ModelPathsConfigName: `{"modelMountPath": "/models/primary", "overlayMountPathPrefix": "/overlays"}`}})
	if err != nil {
		t.Fatal(err)
	}
	if paths.ModelMountPath != "/models/primary" || paths.OverlayMountPathPrefix != "/overlays" || paths.TFewWeightPath != "" {
		t.Fatalf("got %+v", paths)
	}
	empty, err := ParseModelPathsConfig(&v1.ConfigMap{Data: map[string]string{}})
	if err != nil || empty != (ModelPathsConfig{}) {
		t.Fatalf("absent key: got %+v, %v", empty, err)
	}
	for _, block := range []string{`{"modelMountPath": "models/primary"}`, `{"tfewWeightPath": "/opt/ml/tfew/../x"}`} {
		if _, err := ParseModelPathsConfig(&v1.ConfigMap{Data: map[string]string{ModelPathsConfigName: block}}); err == nil || !strings.Contains(err.Error(), "absolute clean path") {
			t.Fatalf("%s: want a refusal, got %v", block, err)
		}
	}
}

func TestShippedModelPaths(t *testing.T) {
	cm, err := pkgtest.ShippedInferenceServiceConfigMap()
	require.NoError(t, err)
	installed, err := inferenceServicesConfigFromConfigMap(cm)
	require.NoError(t, err)
	var chart ModelPathsConfig
	require.NoError(t, pkgtest.ShippedChartValue("ome.controller.modelPaths", &chart))
	require.Equal(t, ModelPathsConfig{
		ModelMountPath: "/opt/ml/model", FineTunedWeightMountPathPrefix: "/opt/ml",
		FineTunedWeightDownloadPath: "/mnt/finetuned/download", TFewWeightMountPath: "/opt/ml/tfew",
		TFewWeightPath: "/opt/ml/tfew/fastertransformer/1", ServedModelNamePrefix: "/data",
		OverlayMountPathPrefix: "/opt/ml/model-overlays",
	}, installed.ModelPaths)
	require.Equal(t, installed.ModelPaths, chart)
}
