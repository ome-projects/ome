package types

import (
	"math"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

func TestScaleDownPodFootprint(t *testing.T) {
	now := metav1.Now()
	statuses := []InstanceStatus{{Index: 0}, {Index: 1}, {Index: 2}}
	pods := map[int32][]*corev1.Pod{
		0: {{}, {ObjectMeta: metav1.ObjectMeta{DeletionTimestamp: &now}}},
		1: nil,
		9: {{}},
	}
	if got := ScaleDownPodFootprint(statuses, pods); got != 5 {
		t.Fatalf("footprint = %d, want 5 including Terminating, Podless and statusless work", got)
	}
	if got := ScaleDownPodFootprint(nil, nil); got != 0 {
		t.Fatalf("empty footprint = %d, want 0", got)
	}
}

func TestResolveScaleDownPodBatchSize(t *testing.T) {
	const (
		percentageSyntax = " must be a positive integer or percentage from 1% to 100%"
		percentageRange  = " must be between 1% and 100%"
	)
	tests := []struct {
		name       string
		configured *intstr.IntOrString
		footprint  int32
		want       int32
		wantError  string
	}{
		{name: "unconfigured", footprint: 2000},
		{name: "absolute", configured: ptr.To(intstr.FromInt32(100)), footprint: 2000, want: 100},
		{name: "one pod with no footprint", configured: ptr.To(intstr.FromInt32(1)), want: 1},
		{name: "large percentage", configured: ptr.To(intstr.FromString("10%")), footprint: 2000, want: 200},
		{name: "small percentage rounds up", configured: ptr.To(intstr.FromString("10%")), footprint: 8, want: 1},
		{name: "fraction rounds up", configured: ptr.To(intstr.FromString("10%")), footprint: 101, want: 11},
		{name: "whole footprint", configured: ptr.To(intstr.FromString("100%")), footprint: 2000, want: 2000},
		{name: "empty snapshot cleanup", configured: ptr.To(intstr.FromString("10%")), want: 1},
		{name: "negative footprint cleanup", configured: ptr.To(intstr.FromString("100%")), footprint: math.MinInt32, want: 1},
		{name: "one percent", configured: ptr.To(intstr.FromString("1%")), footprint: 101, want: 2},
		{name: "leading zeroes are decimal", configured: ptr.To(intstr.FromString("009%")), footprint: 100, want: 9},
		{name: "maximum integer", configured: ptr.To(intstr.FromInt32(math.MaxInt32)), footprint: 1, want: math.MaxInt32},
		{name: "maximum footprint", configured: ptr.To(intstr.FromString("100%")), footprint: math.MaxInt32, want: math.MaxInt32},
		{name: "maximum footprint fraction", configured: ptr.To(intstr.FromString("99%")), footprint: math.MaxInt32, want: 2126008811},
		{name: "zero integer", configured: ptr.To(intstr.FromInt32(0)), wantError: "scaleDownPodBatchSize: must be > 0, got 0"},
		{name: "negative integer", configured: ptr.To(intstr.FromInt32(-1)), wantError: "scaleDownPodBatchSize: must be > 0, got -1"},
		{name: "zero percentage", configured: ptr.To(intstr.FromString("0%")), wantError: `scaleDownPodBatchSize "0%"` + percentageRange},
		{name: "over percentage", configured: ptr.To(intstr.FromString("101%")), wantError: `scaleDownPodBatchSize "101%"` + percentageRange},
		{name: "negative percentage", configured: ptr.To(intstr.FromString("-1%")), wantError: `scaleDownPodBatchSize "-1%"` + percentageSyntax},
		{name: "fractional percentage", configured: ptr.To(intstr.FromString("0.5%")), wantError: `scaleDownPodBatchSize "0.5%"` + percentageSyntax},
		{name: "quoted integer", configured: ptr.To(intstr.FromString("100")), wantError: `scaleDownPodBatchSize "100"` + percentageSyntax},
		{name: "signed percentage", configured: ptr.To(intstr.FromString("+10%")), wantError: `scaleDownPodBatchSize "+10%"` + percentageSyntax},
		{name: "whitespace", configured: ptr.To(intstr.FromString(" 10%")), wantError: `scaleDownPodBatchSize " 10%"` + percentageSyntax},
		{name: "empty string", configured: ptr.To(intstr.FromString("")), wantError: `scaleDownPodBatchSize ""` + percentageSyntax},
		{name: "empty percentage", configured: ptr.To(intstr.FromString("%")), wantError: `scaleDownPodBatchSize "%"` + percentageSyntax},
		{name: "two percent signs", configured: ptr.To(intstr.FromString("2%%")), wantError: `scaleDownPodBatchSize "2%%"` + percentageSyntax},
		{name: "full-width nine", configured: ptr.To(intstr.FromString("９%")), wantError: `scaleDownPodBatchSize "９%"` + percentageSyntax},
		{name: "overflow percentage", configured: ptr.To(intstr.FromString("9999999999999999999999%")), wantError: `scaleDownPodBatchSize "9999999999999999999999%"` + percentageRange},
		{name: "unknown type", configured: &intstr.IntOrString{Type: 2}, wantError: "scaleDownPodBatchSize has unsupported IntOrString type 2"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := ResolveScaleDownPodBatchSize(test.configured, test.footprint)
			if test.wantError != "" {
				if got != nil || err == nil || err.Error() != test.wantError {
					t.Fatalf("budget = %v, error = %v, want nil and %q", got, err, test.wantError)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if test.configured == nil {
				if got != nil {
					t.Fatalf("unconfigured budget = %d, want nil", *got)
				}
				return
			}
			if got == nil || *got != test.want {
				t.Fatalf("budget = %v, want %d", got, test.want)
			}
			if got == &test.configured.IntVal {
				t.Fatal("changing the returned budget would change the policy")
			}
		})
	}
}
