package modelparser

import (
	"strings"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// exactQuantizationNames holds the five spellings that match a full input.
// The compressed tensors entries name the container format, not the precision.
var exactQuantizationNames = map[string]v1beta1.ModelQuantization{
	"fbgemm_fp8":         v1beta1.ModelQuantizationFbgemmFP8,
	"nvfp4":              v1beta1.ModelQuantizationNVFP4,
	"mxfp4":              v1beta1.ModelQuantizationMXFP4,
	"compressed-tensors": v1beta1.ModelQuantizationCompressedTensors,
	"compressed_tensors": v1beta1.ModelQuantizationCompressedTensors,
}

// partialQuantizationRule pairs a substring with the value it reports.
// Entries run in order, so the four-bit spellings win over the eight-bit one.
type partialQuantizationRule struct {
	spelling string
	value    v1beta1.ModelQuantization
}

var partialQuantizationRules = []partialQuantizationRule{
	{spelling: "int4", value: v1beta1.ModelQuantizationINT4},
	{spelling: "w4a", value: v1beta1.ModelQuantizationINT4},
	{spelling: "fp8", value: v1beta1.ModelQuantizationFP8},
}

// QuantAlgoToOMEEnum maps a quantization algorithm name (from either
// config.json's quantization_config.quant_method or hf_quant_config.json's
// quantization.quant_algo) to the OME enum.
//
// Returns "" for unrecognized values so callers leave spec.quantization
// nil rather than write a misleading placeholder. Matching is fuzzy
// (case-insensitive, contains) because third-party tools mix conventions:
// "fp8" / "FP8" / "fp8_per_tensor" / "INT4_AWQ" / "w4a16_awq" all
// collapse to the same enum.
func QuantAlgoToOMEEnum(s string) v1beta1.ModelQuantization {
	normalized := normalizeQuantizationSpelling(s)
	if normalized == "" {
		return ""
	}
	if value, found := exactQuantizationNames[normalized]; found {
		return value
	}
	return matchPartialQuantization(normalized)
}

// normalizeQuantizationSpelling trims surrounding space and ignores case,
// because third-party tools mix both conventions.
func normalizeQuantizationSpelling(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

// matchPartialQuantization reports the value of the first rule whose
// spelling the input contains, or empty when no rule matches.
func matchPartialQuantization(normalized string) v1beta1.ModelQuantization {
	for _, rule := range partialQuantizationRules {
		if strings.Contains(normalized, rule.spelling) {
			return rule.value
		}
	}
	return ""
}
