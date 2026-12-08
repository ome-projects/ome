package modelagent

import (
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/utils"
)

// Scout and recovery select the same model type and shape-specific file subset.
func newModelShapeFilter(spec v1beta1.BaseModelSpec, shapeAlias string) *TensorRTLLMShapeFilter {
	modelType := string(constants.ServingBaseModel)
	if value, present := spec.AdditionalMetadata["type"]; present {
		modelType = value
	}
	return &TensorRTLLMShapeFilter{
		IsTensorrtLLMModel: spec.ModelFormat.Name == constants.TensorRTLLM,
		ShapeAlias:         shapeAlias, ModelType: modelType,
	}
}

// On one node, a full OCI download covers any shape subset. A filtered
// serving model only covers consumers using the same node-shape selection.
func objectStorageFilesCover(provider, consumer v1beta1.BaseModelSpec) bool {
	selected := func(spec v1beta1.BaseModelSpec) bool {
		filter := newModelShapeFilter(spec, "")
		return filter.IsTensorrtLLMModel && filter.ModelType == string(constants.ServingBaseModel)
	}
	return !selected(provider) || selected(consumer)
}

func modelNodeShapeAlias(node *corev1.Node) (string, error) {
	instanceType, present := node.Labels[constants.NodeInstanceShapeLabel]
	if !present {
		instanceType = node.Labels[constants.DeprecatedNodeInstanceShapeLabel]
	}
	return utils.GetInstanceTypeShortName(instanceType)
}
