package servingruntime

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/validation"
)

func TestAreModelSizeRangesEqual(t *testing.T) {
	testcases := []struct {
		name     string
		range1   *v1beta1.ModelSizeRangeSpec
		range2   *v1beta1.ModelSizeRangeSpec
		expected bool
	}{
		{name: "Both nil", expected: true},
		{name: "First nil, second not nil", range2: &v1beta1.ModelSizeRangeSpec{}},
		{name: "First not nil, second nil", range1: &v1beta1.ModelSizeRangeSpec{}},
		{name: "Both empty", range1: &v1beta1.ModelSizeRangeSpec{}, range2: &v1beta1.ModelSizeRangeSpec{}, expected: true},
		{
			name:   "Different Min values",
			range1: &v1beta1.ModelSizeRangeSpec{Min: ptr.To("10")},
			range2: &v1beta1.ModelSizeRangeSpec{Min: ptr.To("20")},
		},
		{
			name:   "Different Max values",
			range1: &v1beta1.ModelSizeRangeSpec{Max: ptr.To("100")},
			range2: &v1beta1.ModelSizeRangeSpec{Max: ptr.To("200")},
		},
		{
			name:   "First Min nil, second Min not nil",
			range1: &v1beta1.ModelSizeRangeSpec{},
			range2: &v1beta1.ModelSizeRangeSpec{Min: ptr.To("10")},
		},
		{
			name:   "First Max nil, second Max not nil",
			range1: &v1beta1.ModelSizeRangeSpec{},
			range2: &v1beta1.ModelSizeRangeSpec{Max: ptr.To("100")},
		},
		{
			name:     "Equal Min and Max values",
			range1:   &v1beta1.ModelSizeRangeSpec{Min: ptr.To("10"), Max: ptr.To("100")},
			range2:   &v1beta1.ModelSizeRangeSpec{Min: ptr.To("10"), Max: ptr.To("100")},
			expected: true,
		},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			result := areModelSizeRangesEqual(tc.range1, tc.range2)
			g.Expect(result).To(gomega.Equal(tc.expected))
		})
	}
}

func TestContains(t *testing.T) {
	testcases := []struct {
		name     string
		slice    []string
		element  string
		expected bool
	}{
		{name: "Empty slice", slice: []string{}, element: "test"},
		{name: "Element not in slice", slice: []string{"a", "b", "c"}, element: "d"},
		{name: "Element in slice", slice: []string{"a", "b", "c"}, element: "b", expected: true},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			result := contains(tc.slice, tc.element)
			g.Expect(result).To(gomega.Equal(tc.expected))
		})
	}
}

func TestContainsComplete(t *testing.T) {
	testcases := []struct {
		name     string
		slice    []string
		element  string
		expected bool
	}{
		{name: "Empty slice", slice: []string{}, element: "test"},
		{name: "Element not in slice", slice: []string{"a", "b", "c"}, element: "d"},
		{name: "Element in slice", slice: []string{"a", "b", "c"}, element: "b", expected: true},
		{name: "Edge case - nil slice", slice: nil, element: "test"},
		{name: "Edge case - empty string", slice: []string{"a", "", "c"}, element: "", expected: true},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			result := contains(tc.slice, tc.element)
			g.Expect(result).To(gomega.Equal(tc.expected))
		})
	}
}

// Runtime admission checks the requested accelerator classes.

// Every accelerator class a runtime names must exist; the refusal lists the
// unknown ones.
func TestValidateAcceleratorClasses(t *testing.T) {
	c := fakeclient.New(t, fakeclient.WithObjects(
		&v1beta1.AcceleratorClass{ObjectMeta: metav1.ObjectMeta{Name: "nvidia-h100-80gb"}},
		&v1beta1.AcceleratorClass{ObjectMeta: metav1.ObjectMeta{Name: "nvidia-a100-80gb"}},
	))
	requires := func(classes ...string) *v1beta1.ServingRuntimeSpec {
		return &v1beta1.ServingRuntimeSpec{
			AcceleratorRequirements: &v1beta1.AcceleratorRequirements{AcceleratorClasses: classes},
		}
	}

	testcases := []struct {
		name     string
		spec     *v1beta1.ServingRuntimeSpec
		errorMsg string
	}{
		{name: "No accelerator requirements", spec: &v1beta1.ServingRuntimeSpec{}},
		{name: "Empty accelerator classes list", spec: requires()},
		{name: "Valid accelerator class - nvidia-h100-80gb", spec: requires("nvidia-h100-80gb")},
		{name: "Unknown accelerator class", spec: requires("unknown-accelerator"), errorMsg: "unknown accelerator classes"},
		{name: "Multiple accelerator classes - all valid", spec: requires("nvidia-h100-80gb", "nvidia-a100-80gb")},
		{name: "Multiple accelerator classes - one invalid", spec: requires("nvidia-h100-80gb", "invalid-class"), errorMsg: "unknown accelerator classes"},
		{name: "Multiple accelerator classes - all invalid", spec: requires("invalid-class-1", "invalid-class-2"), errorMsg: "unknown accelerator classes"},
	}

	for _, tc := range testcases {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			err := validateAcceleratorClasses(context.Background(), c, tc.spec)

			if tc.errorMsg == "" {
				g.Expect(err).To(gomega.BeNil())
				return
			}
			g.Expect(err).ToNot(gomega.BeNil())
			g.Expect(err.Error()).To(gomega.ContainSubstring(tc.errorMsg))
		})
	}
}

// Runtime admission checks component autoscaler settings.

func withEngineAutoscaler(autoscaler *v1beta1.ComponentAutoscaler) runtimeOption {
	return func(_ *metav1.ObjectMeta, spec *v1beta1.ServingRuntimeSpec) {
		spec.EngineConfig = &v1beta1.EngineSpec{
			ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{Autoscaler: autoscaler},
		}
	}
}

// A runtime's per-component autoscaler block meets the same shape check as
// an InferenceService's, so a malformed default is refused at admission
// instead of being inherited.
func TestClusterServingRuntimeValidator_AutoscalerShape(t *testing.T) {
	tests := []struct {
		name        string
		csr         *v1beta1.ClusterServingRuntime
		wantAllowed bool
		wantSubstr  string
	}{
		{
			name:        "valid engineConfig.autoscaler hpa default",
			csr:         clusterServingRuntime("rt-hpa", withEngineAutoscaler(&v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerHPA})),
			wantAllowed: true,
		},
		{
			name: "engineConfig.autoscaler keda with empty Triggers → denied",
			csr: clusterServingRuntime("rt-bad-keda", withEngineAutoscaler(&v1beta1.ComponentAutoscaler{
				Class: v1beta1.AutoscalerKEDA,
				Keda:  &v1beta1.KedaAutoscaler{},
			})),
			wantSubstr: "engineConfig",
		},
		{
			name: "engineConfig.autoscaler unknown class → denied",
			csr: clusterServingRuntime("rt-bad-class", withEngineAutoscaler(&v1beta1.ComponentAutoscaler{
				Class: v1beta1.AutoscalerClass("knative"),
			})),
			wantSubstr: "is not one of HPA|KEDA|External|None",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			resp := newClusterServingRuntimeValidator(t).Handle(context.Background(), createReq(t, tc.csr))

			g.Expect(resp.Allowed).To(gomega.Equal(tc.wantAllowed), "resp=%v", resp.Result)
			if tc.wantSubstr != "" {
				g.Expect(resp.Result).NotTo(gomega.BeNil())
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(tc.wantSubstr))
			}
		})
	}
}

// Runtime admission checks references to autoscaler policies.

// withPolicyRef puts an autoscaler policy reference on one component config;
// an empty component leaves the runtime without one.
func withPolicyRef(component string) runtimeOption {
	return func(_ *metav1.ObjectMeta, spec *v1beta1.ServingRuntimeSpec) {
		ext := v1beta1.ComponentExtensionSpec{AutoscalerPolicyRef: &v1beta1.AutoscalerPolicyRef{Name: "request-activity-v1"}}
		switch component {
		case "engineConfig":
			spec.EngineConfig = &v1beta1.EngineSpec{ComponentExtensionSpec: ext}
		case "decoderConfig":
			spec.DecoderConfig = &v1beta1.DecoderSpec{ComponentExtensionSpec: ext}
		case "routerConfig":
			spec.RouterConfig = &v1beta1.RouterSpec{ComponentExtensionSpec: ext}
		}
	}
}

// Policy references attach on the InferenceService only; one stored on a
// runtime component would be admitted and never read, so both runtime
// webhooks refuse it and say where it belongs.
func TestServingRuntime_AutoscalerPolicyRefRejected(t *testing.T) {
	tests := []struct {
		name        string
		component   string
		wantAllowed bool
	}{
		{name: "no ref allowed", component: "", wantAllowed: true},
		{name: "engineConfig ref denied", component: "engineConfig"},
		{name: "decoderConfig ref denied", component: "decoderConfig"},
		{name: "routerConfig ref denied", component: "routerConfig"},
	}
	for _, tt := range tests {
		t.Run("SR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			sr := servingRuntime("rt-ref", "default", withPolicyRef(tt.component))
			resp := newServingRuntimeValidator(t).Handle(context.Background(), createReq(t, sr))
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(tt.component))
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring("policy refs attach on the InferenceService only"))
			}
		})
		t.Run("CSR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			csr := clusterServingRuntime("crt-ref", withPolicyRef(tt.component))
			resp := newClusterServingRuntimeValidator(t).Handle(context.Background(), createReq(t, csr))
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(tt.component))
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring("policy refs attach on the InferenceService only"))
			}
		})
	}
}

// The check runs before the disabled shortcut, so a disabled runtime cannot
// store a reference that re-enabling would bring back.
func TestServingRuntime_AutoscalerPolicyRefCheckedWhileDisabled(t *testing.T) {
	g := gomega.NewWithT(t)

	sr := servingRuntime("rt-ref-disabled", "default", withDisabled(true), withPolicyRef("engineConfig"))
	resp := newServingRuntimeValidator(t).Handle(context.Background(), createReq(t, sr))
	g.Expect(resp.Allowed).To(gomega.BeFalse(), "resp=%v", resp.Result)

	csr := clusterServingRuntime("crt-ref-disabled", withDisabled(true), withPolicyRef("engineConfig"))
	resp = newClusterServingRuntimeValidator(t).Handle(context.Background(), createReq(t, csr))
	g.Expect(resp.Allowed).To(gomega.BeFalse(), "resp=%v", resp.Result)
}

// Runtime admission checks model format priorities within and across runtimes.

// Two runtimes conflict when both auto-select the same format, version,
// architecture, framework and size range at the same priority; a disabled
// runtime and a runtime's own earlier state never conflict.
func TestValidateServingRuntimePriority(t *testing.T) {
	samePriority := gomega.Equal(fmt.Errorf(InvalidPriorityError, "vllm"))
	tests := []struct {
		name            string
		newRuntime      *v1beta1.ServingRuntime
		existingRuntime *v1beta1.ServingRuntime
		want            gomega.OmegaMatcher
	}{
		{
			name:            "When existing serving runtime is disabled it should return nil",
			newRuntime:      servingRuntime("new-runtime", "test"),
			existingRuntime: servingRuntime("existing-runtime", "test", withDisabled(true)),
			want:            gomega.BeNil(),
		},
		{
			name:            "When new serving runtime and existing runtime are same it should return nil",
			newRuntime:      servingRuntime("example-runtime", "test"),
			existingRuntime: servingRuntime("example-runtime", "test"),
			want:            gomega.BeNil(),
		},
		{
			name:            "When model format is different it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test"),
			existingRuntime: servingRuntime("example-runtime-2", "test", withFormat("lightgbm")),
			want:            gomega.BeNil(),
		},
		{
			name:            "When autoselect is false in the new serving runtime it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withAutoSelect(false)),
			existingRuntime: servingRuntime("example-runtime-2", "test"),
			want:            gomega.BeNil(),
		},
		{
			name:            "When autoselect is not specified in the new serving runtime it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutAutoSelect()),
			existingRuntime: servingRuntime("example-runtime-2", "test"),
			want:            gomega.BeNil(),
		},
		{
			name:            "When autoselect is false in the existing serving runtime it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test"),
			existingRuntime: servingRuntime("example-runtime-2", "test", withAutoSelect(false)),
			want:            gomega.BeNil(),
		},
		{
			name:            "When model version is nil in both serving runtime and priority is same then it should return error",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutVersion()),
			existingRuntime: servingRuntime("example-runtime-2", "test", withoutVersion()),
			want:            samePriority,
		},
		{
			name:            "When model version is nil in both serving runtime and priority is not same then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutVersion(), withPriority(2)),
			existingRuntime: servingRuntime("example-runtime-2", "test", withoutVersion()),
			want:            gomega.BeNil(),
		},
		{
			name:            "When model version is nil in new serving runtime and priority is same then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutVersion()),
			existingRuntime: servingRuntime("example-runtime-2", "test"),
			want:            gomega.BeNil(),
		},
		{
			name:            "When model version is nil in existing serving runtime and priority is same then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test"),
			existingRuntime: servingRuntime("example-runtime-2", "test", withoutVersion()),
			want:            gomega.BeNil(),
		},
		{
			name:            "When two serving runtime has the same supported model format then it should return error",
			newRuntime:      servingRuntime("example-runtime-1", "test", withArchitecture("CohereForCausalLM")),
			existingRuntime: servingRuntime("example-runtime-2", "test", withArchitecture("CohereForCausalLM")),
			want:            samePriority,
		},
		{
			name:            "When two serving runtime has the same supported model format but different architecture then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withArchitecture("CohereForCausalLM")),
			existingRuntime: servingRuntime("example-runtime-2", "test", withArchitecture("Cohere2ForCasualLM")),
			want:            gomega.BeNil(),
		},
		{
			name: "When two serving runtime has the same supported model format but different framework then it should return nil",
			newRuntime: servingRuntime("example-runtime-1", "test",
				withArchitecture("LlamaForCasualLM"), withModelFormat("safetensors", "1.0.0"), withFramework("Transformers", "1.0.0")),
			existingRuntime: servingRuntime("example-runtime-2", "test",
				withArchitecture("LlamaForCasualLM"), withModelFormat("safetensors", "1.0.0"), withFramework("Transformers", "1.2.0")),
			want: gomega.BeNil(),
		},
		{
			name: "When two serving runtime has the same supported model format but different size then it should return nil",
			newRuntime: servingRuntime("example-runtime-1", "test",
				withFormat("safetensors"), withArchitecture("LlamaForCasualLM"), withSizeRange("100B", "200B")),
			existingRuntime: servingRuntime("example-runtime-2", "test",
				withFormat("safetensors"), withArchitecture("LlamaForCasualLM"), withSizeRange("300B", "600B")),
			want: gomega.BeNil(),
		},
		{
			name:            "When model version is same in both serving runtime and priority is same then it should return error",
			newRuntime:      servingRuntime("example-runtime-1", "test"),
			existingRuntime: servingRuntime("example-runtime-2", "test"),
			want:            samePriority,
		},
		{
			name:            "When model version is different but priority is same then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withVersion("1.3")),
			existingRuntime: servingRuntime("example-runtime-2", "test", withVersion("1.0")),
			want:            gomega.BeNil(),
		},
		{
			name:            "When priority is nil in both serving runtime then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutPriority()),
			existingRuntime: servingRuntime("example-runtime-2", "test", withoutPriority()),
			want:            gomega.BeNil(),
		},
		{
			name:            "When priority is nil in new serving runtime and priority is specified in existing serving runtime then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test", withoutPriority()),
			existingRuntime: servingRuntime("example-runtime-2", "test"),
			want:            gomega.BeNil(),
		},
		{
			name:            "When priority is nil in existing serving runtime and priority is specified in new serving runtime then it should return nil",
			newRuntime:      servingRuntime("example-runtime-1", "test"),
			existingRuntime: servingRuntime("example-runtime-2", "test", withoutPriority()),
			want:            gomega.BeNil(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			err := validateServingRuntimePriority(&tt.newRuntime.Spec, &tt.existingRuntime.Spec,
				tt.newRuntime.Name, tt.existingRuntime.Name)
			g.Expect(err).To(tt.want)
		})
	}
}

func TestValidateModelFormatPrioritySame(t *testing.T) {
	tests := []struct {
		name    string
		runtime *v1beta1.ServingRuntime
		want    gomega.OmegaMatcher
	}{
		{
			name:    "When different priority assigned for the same model format in the runtime then it should return error",
			runtime: servingRuntime("example-runtime-1", "test", withFormats(autoSelectedFormat("vllm", 1), autoSelectedFormat("vllm", 2))),
			want:    gomega.Equal(fmt.Errorf("different priorities assigned for the model format %s", "vllm")),
		},
		{
			name:    "When same priority assigned for the same model format in the runtime then it should return nil",
			runtime: servingRuntime("example-runtime-1", "test", withFormats(autoSelectedFormat("vllm", 2), autoSelectedFormat("vllm", 2))),
			want:    gomega.BeNil(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			g := gomega.NewGomegaWithT(t)
			err := validation.ValidateModelFormatPrioritySame(&tt.runtime.Spec)
			g.Expect(err).To(tt.want)
		})
	}
}

// safetensorsAt is a cluster runtime that auto-selects safetensors at the
// given priority.
func safetensorsAt(name string, priority int32) *v1beta1.ClusterServingRuntime {
	return clusterServingRuntime(name, withFormat("safetensors"), withPriority(priority))
}

// The cluster validator compares the admitted runtime with every other
// cluster runtime, so a priority taken by another one is refused.
func TestClusterServingRuntimeValidator_PriorityConflictAcrossCSRs(t *testing.T) {
	g := gomega.NewWithT(t)
	validator := newClusterServingRuntimeValidator(t, safetensorsAt("rt-a", 1), safetensorsAt("rt-b", 2))

	resp := validator.Handle(context.Background(), createReq(t, safetensorsAt("rt-c", 1)))

	g.Expect(resp.Allowed).To(gomega.BeFalse(), "a priority another cluster runtime holds must be refused")
	g.Expect(resp.Result).NotTo(gomega.BeNil())
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring("safetensors"), "the refusal names the format")
}

func TestClusterServingRuntimeValidator_NoPriorityConflict(t *testing.T) {
	g := gomega.NewWithT(t)
	validator := newClusterServingRuntimeValidator(t, safetensorsAt("rt-a", 1), safetensorsAt("rt-b", 2))

	resp := validator.Handle(context.Background(), createReq(t, safetensorsAt("rt-c", 3)))

	g.Expect(resp.Allowed).To(gomega.BeTrue(), "a free priority is admitted; got refusal: %v", resp.Result)
}

// A runtime's own stored state is skipped, so an update at the same priority
// is not a conflict with itself.
func TestClusterServingRuntimeValidator_SelfUpdateNotFlagged(t *testing.T) {
	g := gomega.NewWithT(t)
	original := safetensorsAt("rt-a", 1)
	validator := newClusterServingRuntimeValidator(t, original)

	updated := clusterServingRuntime("rt-a", withFormat("safetensors"), withPriority(1), withImage("ome/vllm:newer"))
	resp := validator.Handle(context.Background(), updateReq(t, original, updated))

	g.Expect(resp.Allowed).To(gomega.BeTrue(), "a self-update is not a priority conflict; got refusal: %v", resp.Result)
}

// The per-format priority check runs with no other runtime present, so the
// first runtime admitted cannot carry one format at two priorities.
func TestValidator_SpecOnlyChecksRunWithNoExistingRuntimes(t *testing.T) {
	conflicting := withFormats(autoSelectedFormat("safetensors", 1), autoSelectedFormat("safetensors", 2))

	t.Run("clusterservingruntime", func(t *testing.T) {
		g := gomega.NewWithT(t)
		resp := newClusterServingRuntimeValidator(t).Handle(context.Background(),
			createReq(t, clusterServingRuntime("rt-solo", conflicting)))

		g.Expect(resp.Allowed).To(gomega.BeFalse(), "one format at two priorities is refused with no other cluster runtime")
		g.Expect(resp.Result.Message).To(gomega.ContainSubstring("safetensors"))
	})

	t.Run("servingruntime", func(t *testing.T) {
		g := gomega.NewWithT(t)
		resp := newServingRuntimeValidator(t).Handle(context.Background(),
			createReq(t, servingRuntime("rt-solo", "test", conflicting)))

		g.Expect(resp.Allowed).To(gomega.BeFalse(), "one format at two priorities is refused with no other runtime in the namespace")
		g.Expect(resp.Result.Message).To(gomega.ContainSubstring("safetensors"))
	})
}

// A namespaced runtime's refusals name the runtime and its namespace.
func TestServingRuntimeValidator_RefusalsNameTheNamespace(t *testing.T) {
	t.Run("priority tie with a peer", func(t *testing.T) {
		g := gomega.NewWithT(t)
		peer := servingRuntime("rt-a", "team-a", withFormat("safetensors"), withPriority(1))
		resp := newServingRuntimeValidator(t, peer).Handle(context.Background(),
			createReq(t, servingRuntime("rt-b", "team-a", withFormat("safetensors"), withPriority(1))))

		g.Expect(resp.Allowed).To(gomega.BeFalse())
		g.Expect(resp.Result.Message).To(gomega.Equal(fmt.Sprintf(InvalidPriorityServingRuntimeError,
			fmt.Sprintf(InvalidPriorityError, "safetensors"), "rt-a", "rt-b", "team-a")))
	})

	t.Run("one format at two priorities", func(t *testing.T) {
		g := gomega.NewWithT(t)
		conflicting := withFormats(autoSelectedFormat("safetensors", 1), autoSelectedFormat("safetensors", 2))
		resp := newServingRuntimeValidator(t).Handle(context.Background(),
			createReq(t, servingRuntime("rt-solo", "team-a", conflicting)))

		g.Expect(resp.Allowed).To(gomega.BeFalse())
		g.Expect(resp.Result.Message).To(gomega.HaveSuffix(" under the servingruntime rt-solo"))
	})
}

// A disabled runtime is admitted without the peer and shape rules: it takes
// no part in auto-selection, so a priority tie with a peer is no conflict.
func TestValidator_DisabledRuntimeSkipsPeerRules(t *testing.T) {
	g := gomega.NewWithT(t)
	peer := servingRuntime("rt-a", "team-a", withFormat("safetensors"), withPriority(1))
	resp := newServingRuntimeValidator(t, peer).Handle(context.Background(),
		createReq(t, servingRuntime("rt-b", "team-a", withFormat("safetensors"), withPriority(1), withDisabled(true))))

	g.Expect(resp.Allowed).To(gomega.BeTrue(), "a disabled runtime is admitted; got refusal: %v", resp.Result)
}

// The spec-only rules run before the peers are read, so a spec refusal
// stands even when the peer read fails.
func TestValidator_SpecRulesRunBeforeThePeerRead(t *testing.T) {
	g := gomega.NewWithT(t)
	refusing := fakeclient.New(t, fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall, errors.New("list refused")))
	validator := &ServingRuntimeValidator{Client: refusing, Decoder: newDecoder(t)}
	withCapacityEndpoint := func(_ *metav1.ObjectMeta, spec *v1beta1.ServingRuntimeSpec) {
		spec.RouterConfig = &v1beta1.RouterSpec{CapacityEndpoint: &v1beta1.RouterCapacityEndpoint{}}
	}

	resp := validator.Handle(context.Background(), createReq(t, servingRuntime("rt-a", "team-a", withCapacityEndpoint)))
	g.Expect(resp.Allowed).To(gomega.BeFalse())
	g.Expect(resp.Result.Code).To(gomega.Equal(int32(http.StatusForbidden)), "a spec refusal, not the failed read; got %v", resp.Result)
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring("capacityEndpoint"))

	resp = validator.Handle(context.Background(), createReq(t, servingRuntime("rt-a", "team-a")))
	g.Expect(resp.Result.Code).To(gomega.Equal(int32(http.StatusInternalServerError)), "a clean spec reaches the peer read; got %v", resp.Result)
}

// Runtime admission checks the scaling policy on creation and updates.

func runtimeProportionalPolicy(decoderRatio string) *v1beta1.ScalingPolicy {
	return &v1beta1.ScalingPolicy{
		Mode: v1beta1.ScalingProportional,
		Proportional: &v1beta1.ProportionalPolicy{
			Anchor: v1beta1.EngineComponent,
			Ratios: map[v1beta1.ComponentType]resource.Quantity{
				v1beta1.DecoderComponent: resource.MustParse(decoderRatio),
			},
		},
	}
}

func TestServingRuntime_ScalingPolicyCreate(t *testing.T) {
	tests := []struct {
		name        string
		policy      *v1beta1.ScalingPolicy
		wantAllowed bool
	}{
		{name: "nil policy allowed", policy: nil, wantAllowed: true},
		{name: "Independent allowed", policy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}, wantAllowed: true},
		{name: "Proportional allowed", policy: runtimeProportionalPolicy("1"), wantAllowed: true},
		{name: "Pinned denied", policy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}},
	}
	for _, tt := range tests {
		t.Run("SR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			resp := newServingRuntimeValidator(t).Handle(context.Background(),
				createReq(t, servingRuntime("rt-sp", "default", withScalingPolicy(tt.policy))))
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(validation.ReasonScalingModeNotImplemented))
			}
		})
		t.Run("CSR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			resp := newClusterServingRuntimeValidator(t).Handle(context.Background(),
				createReq(t, clusterServingRuntime("crt-sp", withScalingPolicy(tt.policy))))
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(validation.ReasonScalingModeNotImplemented))
			}
		})
	}
}

func TestServingRuntime_ScalingPolicyUpdate(t *testing.T) {
	tests := []struct {
		name        string
		oldPolicy   *v1beta1.ScalingPolicy
		newPolicy   *v1beta1.ScalingPolicy
		wantAllowed bool
	}{
		{name: "nil to nil allowed", wantAllowed: true},
		{name: "nil to Independent allowed", newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}, wantAllowed: true},
		{name: "newly set Proportional allowed", newPolicy: runtimeProportionalPolicy("1"), wantAllowed: true},
		{name: "newly set Pinned denied", newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}},
		{name: "Independent to Proportional allowed", oldPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}, newPolicy: runtimeProportionalPolicy("1"), wantAllowed: true},
		{name: "unchanged stored Proportional ratchets through", oldPolicy: runtimeProportionalPolicy("1"), newPolicy: runtimeProportionalPolicy("1"), wantAllowed: true},
		{name: "unchanged stored Pinned ratchets through", oldPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}, newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingPinned}, wantAllowed: true},
		{name: "changed Proportional ratio allowed", oldPolicy: runtimeProportionalPolicy("1"), newPolicy: runtimeProportionalPolicy("2"), wantAllowed: true},
		{name: "Proportional to Independent allowed", oldPolicy: runtimeProportionalPolicy("1"), newPolicy: &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingIndependent}, wantAllowed: true},
		{name: "Proportional removed allowed", oldPolicy: runtimeProportionalPolicy("1"), newPolicy: nil, wantAllowed: true},
	}
	for _, tt := range tests {
		t.Run("SR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			req := updateReq(t,
				servingRuntime("rt-sp", "default", withScalingPolicy(tt.oldPolicy)),
				servingRuntime("rt-sp", "default", withScalingPolicy(tt.newPolicy)))
			resp := newServingRuntimeValidator(t).Handle(context.Background(), req)
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(validation.ReasonScalingModeNotImplemented))
			}
		})
		t.Run("CSR "+tt.name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			req := updateReq(t,
				clusterServingRuntime("crt-sp", withScalingPolicy(tt.oldPolicy)),
				clusterServingRuntime("crt-sp", withScalingPolicy(tt.newPolicy)))
			resp := newClusterServingRuntimeValidator(t).Handle(context.Background(), req)
			g.Expect(resp.Allowed).To(gomega.Equal(tt.wantAllowed), "resp=%v", resp.Result)
			if !tt.wantAllowed {
				g.Expect(resp.Result.Message).To(gomega.ContainSubstring(validation.ReasonScalingModeNotImplemented))
			}
		})
	}
}

// A disabled runtime still validates a newly declared scaling policy.
func TestServingRuntime_ScalingPolicyCheckedWhileDisabled(t *testing.T) {
	g := gomega.NewWithT(t)
	sr := servingRuntime("rt-disabled", "default", withScalingPolicy(runtimeProportionalPolicy("0")), withDisabled(true))
	resp := newServingRuntimeValidator(t).Handle(context.Background(), createReq(t, sr))
	g.Expect(resp.Allowed).To(gomega.BeFalse(), "resp=%v", resp.Result)
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring("ratios"))

	csr := clusterServingRuntime("crt-disabled", withScalingPolicy(runtimeProportionalPolicy("0")), withDisabled(true))
	resp = newClusterServingRuntimeValidator(t).Handle(context.Background(), createReq(t, csr))
	g.Expect(resp.Allowed).To(gomega.BeFalse(), "resp=%v", resp.Result)
	g.Expect(resp.Result.Message).To(gomega.ContainSubstring("ratios"))
}

// A stored runtime keeps accepting writes that leave its scaling policy as
// it is.
func TestServingRuntime_ScalingPolicyRatchetAllowsUnrelatedUpdate(t *testing.T) {
	g := gomega.NewWithT(t)
	oldSR := servingRuntime("rt-ratchet", "default", withScalingPolicy(runtimeProportionalPolicy("1")))
	newSR := servingRuntime("rt-ratchet", "default", withScalingPolicy(runtimeProportionalPolicy("1")), withImage("ome/vllm:newer"))
	resp := newServingRuntimeValidator(t).Handle(context.Background(), updateReq(t, oldSR, newSR))
	g.Expect(resp.Allowed).To(gomega.BeTrue(), "resp=%v", resp.Result)
}
