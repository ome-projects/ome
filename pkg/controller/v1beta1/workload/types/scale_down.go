package types

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// ScaleDownPodFootprint counts authoritative Pods and one unit for each
// Podless status, so cleanup work contributes to a percentage budget.
func ScaleDownPodFootprint(statuses []InstanceStatus, podsByInstance map[int32][]*corev1.Pod) int32 {
	seen := make(map[int32]struct{}, len(statuses))
	var total int64
	for _, status := range statuses {
		seen[status.Index] = struct{}{}
		total += int64(max(1, len(podsByInstance[status.Index])))
	}
	for index, pods := range podsByInstance {
		if _, ok := seen[index]; !ok {
			total += int64(len(pods))
		}
	}
	return int32(min(total, math.MaxInt32))
}

// ResolveScaleDownPodBatchSize returns the pod limit for one scale-down pass.
// An absent policy leaves the pass unbounded.
func ResolveScaleDownPodBatchSize(configured *intstr.IntOrString, footprint int32) (*int32, error) {
	if configured == nil {
		return nil, nil
	}
	switch configured.Type {
	case intstr.Int:
		return fixedScaleDownPodBatchSize(configured.IntVal)
	case intstr.String:
		return percentageScaleDownPodBatchSize(configured.StrVal, footprint)
	default:
		return nil, fmt.Errorf("scaleDownPodBatchSize has unsupported IntOrString type %d", configured.Type)
	}
}

// fixedScaleDownPodBatchSize accepts any positive pod count, even when fewer pods remain.
func fixedScaleDownPodBatchSize(pods int32) (*int32, error) {
	if pods <= 0 {
		return nil, fmt.Errorf("scaleDownPodBatchSize: must be > 0, got %d", pods)
	}
	return &pods, nil
}

// percentageScaleDownPodBatchSize rounds the requested share up and allows at least one unit of cleanup.
func percentageScaleDownPodBatchSize(value string, footprint int32) (*int32, error) {
	digits, valid := wholePercentageDigits(value)
	if !valid {
		return nil, fmt.Errorf("scaleDownPodBatchSize %q must be a positive integer or percentage from 1%% to 100%%", value)
	}
	percent, err := strconv.Atoi(digits)
	if err != nil || percent < 1 || percent > 100 {
		return nil, fmt.Errorf("scaleDownPodBatchSize %q must be between 1%% and 100%%", value)
	}
	pods := int32(max(1, (int64(footprint)*int64(percent)+99)/100))
	return &pods, nil
}

// wholePercentageDigits accepts the characters '0' through '9' followed by one percent sign.
func wholePercentageDigits(value string) (string, bool) {
	digits, found := strings.CutSuffix(value, "%")
	if !found || digits == "" {
		return "", false
	}
	for _, digit := range digits {
		if digit < '0' || digit > '9' {
			return "", false
		}
	}
	return digits, true
}
