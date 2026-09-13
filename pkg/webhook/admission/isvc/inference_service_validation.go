package isvc

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	isvcutils "sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/utils"
	"sigs.k8s.io/ome/pkg/runtimerevision"
	"sigs.k8s.io/ome/pkg/runtimeselector"
)

// regular expressions for validation of isvc name
const (
	IsvcNameFmt                string = "[a-z]([-a-z0-9]*[a-z0-9])?"
	InvalidISVCNameFormatError string = "invalid InferenceService name %q, must match %q"
)

var (
	// logger for the validation webhook.
	validatorLogger = logf.Log.WithName("inferenceservice-v1beta1-validation-webhook")
	// IsvcRegexp regular expressions for validation of isvc name
	IsvcRegexp = regexp.MustCompile("^" + IsvcNameFmt + "$")
)

// InferenceServiceValidator is responsible for validating the InferenceService resource
// when it is created, updated, or deleted.
//
// NOTE: The +kubebuilder:object:generate=false marker prevents controller-gen from generating DeepCopy methods,
// as this struct is used only for temporary operations and does not need to be deeply copied.
// +kubebuilder:object:generate=false
// +k8s:openapi-gen=false
type InferenceServiceValidator struct {
	Client          client.Client
	RuntimeSelector runtimeselector.Selector
}

// +kubebuilder:webhook:verbs=create;update,path=/validate-ome-io-v1beta1-inferenceservice,mutating=false,failurePolicy=fail,groups=ome.io,resources=inferenceservices,versions=v1beta1,name=inferenceservice.ome-webhook-server.validator
var _ webhook.CustomValidator = &InferenceServiceValidator{}

// ValidateCreate implements webhook.Validator so a webhook will be registered for the type
func (v *InferenceServiceValidator) ValidateCreate(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	isvc, err := convertToInferenceService(obj)
	if err != nil {
		validatorLogger.Error(err, "Unable to convert object to InferenceService")
		return nil, err
	}
	validatorLogger.Info("validate create", "name", isvc.Name)
	return v.validateInferenceService(ctx, isvc)
}

// ValidateUpdate implements webhook.Validator so a webhook will be registered for the type
func (v *InferenceServiceValidator) ValidateUpdate(ctx context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	isvc, err := convertToInferenceService(newObj)
	if err != nil {
		validatorLogger.Error(err, "Unable to convert object to InferenceService")
		return nil, err
	}
	oldIsvc, err := convertToInferenceService(oldObj)
	if err != nil {
		return nil, err
	}
	// Finalizer removal is an UPDATE. Once deletion has started, spec
	// validation must not prevent the controller from completing teardown.
	if !oldIsvc.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	validatorLogger.Info("validate update", "name", isvc.Name)
	return v.validateInferenceService(ctx, isvc)
}

// ValidateDelete implements webhook.Validator so a webhook will be registered for the type
func (v *InferenceServiceValidator) ValidateDelete(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	isvc, err := convertToInferenceService(obj)
	if err != nil {
		validatorLogger.Error(err, "Unable to convert object to InferenceService")
		return nil, err
	}
	validatorLogger.Info("validate delete", "name", isvc.Name)
	return nil, nil
}

// GetIntReference returns the pointer for the integer input
func GetIntReference(number int) *int {
	num := number
	return &num
}

func (v *InferenceServiceValidator) validateInferenceService(ctx context.Context, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	var allWarnings admission.Warnings

	if err := validateInferenceServiceName(isvc); err != nil {
		return allWarnings, err
	}

	if err := validateInferenceServiceAutoscaler(isvc); err != nil {
		return allWarnings, err
	}

	if err := validateAutoscalerTargetUtilizationPercentage(isvc); err != nil {
		return allWarnings, err
	}

	// New validation logic for Engine/Decoder architecture
	if err := validateEngineDecoderConfiguration(isvc); err != nil {
		return allWarnings, err
	}

	// Reject malformed explicit runtime-revision pins early.
	if err := validateRuntimePin(isvc); err != nil {
		return allWarnings, err
	}

	// Validate that referenced model exists (for new Engine architecture using isvc.Spec.Model)
	if err := v.validateModelExists(ctx, isvc); err != nil {
		return allWarnings, err
	}

	// Validate runtime and model resolution for new architecture
	if isvc.Spec.Engine != nil {
		warnings, err := v.validateRuntimeAndModelResolution(ctx, isvc)
		if err != nil {
			return allWarnings, err
		}
		allWarnings = append(allWarnings, warnings...)
	}
	return allWarnings, nil
}

// Validation of isvc name
func validateInferenceServiceName(isvc *v1beta1.InferenceService) error {
	if !IsvcRegexp.MatchString(isvc.Name) {
		return fmt.Errorf(InvalidISVCNameFormatError, isvc.Name, IsvcNameFmt)
	}
	return nil
}

// Validation of isvc autoscaler class
func validateInferenceServiceAutoscaler(isvc *v1beta1.InferenceService) error {
	annotations := isvc.ObjectMeta.Annotations
	value, ok := annotations[constants.AutoscalerClass]
	class := constants.AutoscalerClassType(value)
	if ok {
		for _, item := range constants.AutoscalerAllowedClassList {
			if class == item {
				switch class {
				case constants.AutoscalerClassHPA:
					if metric, ok := annotations[constants.AutoscalerMetrics]; ok {
						return validateHPAMetrics(v1beta1.ScaleMetric(metric))
					} else {
						return nil
					}
				case constants.AutoscalerClassKEDA:
					_, err := validateKEDAConfig(isvc)
					return err
				case constants.AutoscalerClassExternal:
					return nil
				default:
					return fmt.Errorf("unknown autoscaler class [%s]", class)
				}
			}
		}
		return fmt.Errorf("[%s] is not a supported autoscaler class type", value)
	}

	return nil
}

// Validate of autoscaler HPA metrics
func validateHPAMetrics(metric v1beta1.ScaleMetric) error {
	for _, item := range constants.AutoscalerAllowedMetricsList {
		if item == constants.AutoscalerMetricsType(metric) {
			return nil
		}
	}
	return fmt.Errorf("[%s] is not a supported metric", metric)
}

// kedaValidScalingOperators defines the valid KEDA scaling operators
var kedaValidScalingOperators = []string{
	"GreaterThan",
	"GreaterThanOrEqual",
	"LessThan",
	"LessThanOrEqual",
}

// kedaValidAuthModes defines the valid KEDA authentication modes
var kedaValidAuthModes = []string{
	"basic",
	"tls",
	"bearer",
	"custom",
}

// validateKEDAConfig validates KEDA-specific configuration in KedaConfig and annotations
func validateKEDAConfig(isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	var warnings admission.Warnings
	kedaConfig := isvc.Spec.KedaConfig
	annotations := isvc.ObjectMeta.Annotations

	// Validate scaling operator from KedaConfig
	if kedaConfig != nil && kedaConfig.ScalingOperator != "" {
		if err := validateKEDAScalingOperator(kedaConfig.ScalingOperator); err != nil {
			return warnings, err
		}
	}

	// Validate scaling operator from annotations (takes precedence)
	if operatorAnnotation, ok := annotations[constants.KedaScalingOperator]; ok {
		if err := validateKEDAScalingOperator(operatorAnnotation); err != nil {
			return warnings, err
		}
	}

	// Validate scaling threshold from KedaConfig
	if kedaConfig != nil && kedaConfig.ScalingThreshold != "" {
		if err := validateKEDAScalingThreshold(kedaConfig.ScalingThreshold); err != nil {
			return warnings, err
		}
	}

	// Validate scaling threshold from annotations
	if thresholdAnnotation, ok := annotations[constants.KedaScalingThreshold]; ok {
		if err := validateKEDAScalingThreshold(thresholdAnnotation); err != nil {
			return warnings, err
		}
	}

	// Validate Prometheus server address from KedaConfig
	if kedaConfig != nil && kedaConfig.PromServerAddress != "" {
		if err := validateKEDAPrometheusServerAddress(kedaConfig.PromServerAddress); err != nil {
			return warnings, err
		}
	}

	// Validate Prometheus server address from annotations
	if promAddrAnnotation, ok := annotations[constants.KedaPrometheusServerAddress]; ok {
		if err := validateKEDAPrometheusServerAddress(promAddrAnnotation); err != nil {
			return warnings, err
		}
	}

	// Validate authModes if provided
	if kedaConfig != nil && kedaConfig.AuthModes != "" {
		if err := validateKEDAAuthModes(kedaConfig.AuthModes); err != nil {
			return warnings, err
		}

		// Warn if authModes is set without authenticationRef
		if kedaConfig.AuthenticationRef == nil {
			warnings = append(warnings, "KEDA authModes is specified but authenticationRef is not set; authModes will be ignored by KEDA")
		}
	}

	return warnings, nil
}

// validateKEDAScalingOperator validates that the scaling operator is one of the valid KEDA operators
func validateKEDAScalingOperator(operator string) error {
	for _, valid := range kedaValidScalingOperators {
		if operator == valid {
			return nil
		}
	}
	return fmt.Errorf("invalid KEDA scaling operator %q, must be one of: %s", operator, strings.Join(kedaValidScalingOperators, ", "))
}

// validateKEDAScalingThreshold validates that the scaling threshold is a valid number
func validateKEDAScalingThreshold(threshold string) error {
	_, err := strconv.ParseFloat(threshold, 64)
	if err != nil {
		return fmt.Errorf("invalid KEDA scaling threshold %q: must be a valid number", threshold)
	}
	return nil
}

// validateKEDAPrometheusServerAddress validates that the Prometheus server address is a valid URL
func validateKEDAPrometheusServerAddress(address string) error {
	parsedURL, err := url.Parse(address)
	if err != nil {
		return fmt.Errorf("invalid KEDA Prometheus server address %q: %v", address, err)
	}

	// Check that scheme is http or https
	if parsedURL.Scheme != "http" && parsedURL.Scheme != "https" {
		return fmt.Errorf("invalid KEDA Prometheus server address %q: scheme must be http or https", address)
	}

	// Check that host is not empty
	if parsedURL.Host == "" {
		return fmt.Errorf("invalid KEDA Prometheus server address %q: host is required", address)
	}

	return nil
}

// validateKEDAAuthModes validates that all auth modes are valid
func validateKEDAAuthModes(authModes string) error {
	modes := strings.Split(authModes, ",")
	for _, mode := range modes {
		mode = strings.TrimSpace(mode)
		if mode == "" {
			continue
		}
		valid := false
		for _, validMode := range kedaValidAuthModes {
			if mode == validMode {
				valid = true
				break
			}
		}
		if !valid {
			return fmt.Errorf("invalid KEDA auth mode %q, must be one of: %s", mode, strings.Join(kedaValidAuthModes, ", "))
		}
	}
	return nil
}

// Validate of autoscaler targetUtilizationPercentage
func validateAutoscalerTargetUtilizationPercentage(isvc *v1beta1.InferenceService) error {
	annotations := isvc.ObjectMeta.Annotations
	if value, ok := annotations[constants.TargetUtilizationPercentage]; ok {
		t, err := strconv.Atoi(value)
		if err != nil {
			return fmt.Errorf("the target utilization percentage should be a [1-100] integer")
		} else if t < 1 || t > 100 {
			return fmt.Errorf("the target utilization percentage should be a [1-100] integer")
		}
	}

	return nil
}

// Convert runtime.Object into InferenceService
func convertToInferenceService(obj runtime.Object) (*v1beta1.InferenceService, error) {
	isvc, ok := obj.(*v1beta1.InferenceService)
	if !ok {
		return nil, fmt.Errorf("expected an InferenceService object but got %T", obj)
	}
	return isvc, nil
}

// validateEngineDecoderConfiguration validates Engine/Decoder configuration rules
func validateEngineDecoderConfiguration(isvc *v1beta1.InferenceService) error {
	// Rule 1: If inference service has decoder defined, but not engine, fail
	if isvc.Spec.Decoder != nil && isvc.Spec.Engine == nil {
		return fmt.Errorf("decoder cannot be specified without engine")
	}

	return nil
}

// validateModelExists validates that the referenced model (BaseModel or ClusterBaseModel) exists
func (v *InferenceServiceValidator) validateModelExists(ctx context.Context, isvc *v1beta1.InferenceService) error {
	// Check new architecture model reference (isvc.Spec.Model)
	if isvc.Spec.Model != nil && isvc.Spec.Model.Name != "" {
		_, _, err := isvcutils.GetBaseModel(v.Client, isvc.Spec.Model.Name, isvc.Namespace)
		if err != nil {
			return fmt.Errorf("referenced model %q not found in namespace %q: ensure a BaseModel exists in this namespace or a ClusterBaseModel exists cluster-wide with this name",
				isvc.Spec.Model.Name, isvc.Namespace)
		}
	}

	return nil
}

// validateRuntimePin rejects malformed explicit ControllerRevision pins
// at admission. The full existence check is left to reconcile (the
// webhook can't reliably reach across cluster scope), but the cheap
// shape checks happen here:
//
//   - spec.runtime.revision is meaningful only when autoSync is false;
//     setting it with autoSync=true (default) is a confused-user
//     signal worth surfacing immediately.
//   - The revision name must conform to the convention for the named
//     runtime's kind + scope; an obviously-wrong name (e.g., pinning
//     to runtime A but naming a revision of runtime B) is rejected
//     before the controller ever sees it.
func validateRuntimePin(isvc *v1beta1.InferenceService) error {
	if isvc.Spec.Runtime == nil || isvc.Spec.Runtime.Revision == nil || *isvc.Spec.Runtime.Revision == "" {
		return nil
	}
	if isvc.Spec.Runtime.AutoSync == nil || *isvc.Spec.Runtime.AutoSync {
		return fmt.Errorf(
			"spec.runtime.revision requires spec.runtime.autoSync=false; AutoSync=true would silently ignore the pin")
	}
	kind := runtimerevision.KindClusterServingRuntime
	sourceNS := ""
	if isvc.Spec.Runtime.Kind != nil && *isvc.Spec.Runtime.Kind == string(runtimerevision.KindServingRuntime) {
		kind = runtimerevision.KindServingRuntime
		sourceNS = isvc.Namespace
	}
	revName := *isvc.Spec.Runtime.Revision
	if !runtimerevision.MatchesRuntime(revName, kind, sourceNS, isvc.Spec.Runtime.Name) {
		return fmt.Errorf(
			"spec.runtime.revision %q does not match the expected naming convention for runtime %q (%s); "+
				"expected the form %s",
			revName, isvc.Spec.Runtime.Name, kind, expectedPinPattern(kind, sourceNS, isvc.Spec.Runtime.Name))
	}
	return nil
}

func expectedPinPattern(kind runtimerevision.SourceKind, sourceNS, runtimeName string) string {
	switch kind {
	case runtimerevision.KindClusterServingRuntime:
		return fmt.Sprintf("cr-%s-<8 lowercase hex chars>", runtimeName)
	case runtimerevision.KindServingRuntime:
		return fmt.Sprintf("r-%s-%s-<8 lowercase hex chars>", sourceNS, runtimeName)
	default:
		return "<unknown kind>"
	}
}

// validateRuntimeAndModelResolution validates runtime and model resolution for new architecture
func (v *InferenceServiceValidator) validateRuntimeAndModelResolution(ctx context.Context, isvc *v1beta1.InferenceService) (admission.Warnings, error) {
	var warnings admission.Warnings

	// Only validate new architecture if Engine is specified (focusing on new spec)
	if isvc.Spec.Engine == nil {
		return warnings, nil
	}

	// Rule 2: If inference service does not have runtime defined in isvc.runtime
	if isvc.Spec.Runtime == nil {
		// Check if engine has full runner config
		if !hasFullRunnerConfig(isvc.Spec.Engine) {
			// Model reference is required when runtime is not specified and engine doesn't have full config
			if isvc.Spec.Model == nil {
				return warnings, fmt.Errorf("model reference is required when runtime is not specified and engine does not have complete runner configuration")
			}

			return v.resolveModelAndRuntime(ctx, isvc, warnings)
		}
	}

	return warnings, nil
}

// resolveModelAndRuntime performs actual model and runtime resolution
func (v *InferenceServiceValidator) resolveModelAndRuntime(ctx context.Context, isvc *v1beta1.InferenceService, warnings admission.Warnings) (admission.Warnings, error) {
	// Resolve model using the new architecture approach
	baseModel, _, err := isvcutils.GetBaseModel(v.Client, isvc.Spec.Model.Name, isvc.Namespace)
	if err != nil {
		return warnings, fmt.Errorf("failed to resolve model %s: %w", isvc.Spec.Model.Name, err)
	}

	// Validate model is not disabled
	if baseModel.Disabled != nil && *baseModel.Disabled {
		return warnings, fmt.Errorf("model %s is disabled", isvc.Spec.Model.Name)
	}

	// Check runtime selection/validation
	if isvc.Spec.Runtime != nil && isvc.Spec.Runtime.Name != "" {
		// Validate specified runtime
		if err := v.RuntimeSelector.ValidateRuntime(ctx, isvc.Spec.Runtime.Name, baseModel, isvc); err != nil {
			// The operator named this runtime explicitly, so OME should not
			// block on the runtime's *declared* supportedModelFormats: a
			// generic runtime (e.g. sglang) can serve many architectures it
			// never enumerates. Downgrade a pure compatibility mismatch
			// (format / architecture / framework) to an advisory warning and
			// admit — the deliberate choice wins over the declaration.
			//
			// Everything else stays a hard error: a not-found / disabled
			// runtime or a malformed model genuinely cannot run, so admitting
			// would only produce a broken ISVC.
			if runtimeselector.IsRuntimeCompatibilityError(err) {
				warnings = append(warnings, fmt.Sprintf(
					"runtime %q does not declare support for model %q (%v); proceeding because the runtime was named explicitly",
					isvc.Spec.Runtime.Name, isvc.Spec.Model.Name, err))
				return warnings, nil
			}
			return warnings, fmt.Errorf("runtime %s does not support model %s: %w",
				isvc.Spec.Runtime.Name, isvc.Spec.Model.Name, err)
		}
		warnings = append(warnings, fmt.Sprintf("Runtime %s is valid for model %s",
			isvc.Spec.Runtime.Name, isvc.Spec.Model.Name))
	} else {
		// Check if runtime can be auto-selected
		selection, err := v.RuntimeSelector.SelectRuntime(ctx, baseModel, isvc)
		if err != nil {
			return warnings, fmt.Errorf("no supporting runtime found for model %s and engine does not have complete runner configuration: %w", isvc.Spec.Model.Name, err)
		}
		// Success - runtime will be auto-selected
		warnings = append(warnings, fmt.Sprintf("Runtime %s will be auto-selected for model %s",
			selection.Name, isvc.Spec.Model.Name))
	}
	return warnings, nil
}

// hasFullRunnerConfig checks if the engine has complete runner configuration
func hasFullRunnerConfig(engine *v1beta1.EngineSpec) bool {
	if engine == nil {
		return false
	}

	// Check if main runner is defined with required fields
	if engine.Runner != nil && engine.Runner.Image != "" {
		return true
	}

	// Check if both leader and worker runners are defined for multi-node
	if engine.Leader != nil && engine.Worker != nil {
		leaderHasRunner := engine.Leader.Runner != nil && engine.Leader.Runner.Image != ""
		workerHasRunner := engine.Worker.Runner != nil && engine.Worker.Runner.Image != ""
		return leaderHasRunner && workerHasRunner
	}

	return false
}
