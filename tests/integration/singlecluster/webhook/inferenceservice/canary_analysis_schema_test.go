package inferenceservice

import (
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The CRD schema bounds a canary step's analysis at the apiserver, before
// the webhook runs: the metrics list needs one item, failureLimit is at
// least 1 and the operator is one of the enum. Each refusal carries the
// schema's own message and no reason code, so these specs read the field
// name and the bound, and prove the refusal is not the webhook's.
var _ = ginkgo.Describe("InferenceService schema validation (CREATE) — canary analysis bounds", ginkgo.Ordered, func() {

	ginkgo.BeforeAll(setupCoordCBMandCSR)

	ginkgo.BeforeEach(ensureNamespace)

	metric := func(operator v1beta1.ComparisonOperator) v1beta1.AnalysisMetric {
		return v1beta1.AnalysisMetric{Name: "m", Query: "vector(1)", Operator: operator, Threshold: "0.5"}
	}
	analysisISVC := func(name string, analysis *v1beta1.RolloutAnalysis) *v1beta1.InferenceService {
		return coordISVC(name, v1beta1.RolloutGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
				{Capacity: intstr.FromString("100%"), Traffic: 100, Analysis: analysis},
			}},
		})
	}
	schemaRefusal := func(err error, field string) {
		ginkgo.GinkgoHelper()
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(field), "the refusal names the field: %v", err)
		Expect(err.Error()).NotTo(ContainSubstring("admission webhook"), "the schema answers before the webhook: %v", err)
	}

	ginkgo.It("refuses an analysis step with an empty metrics list at the schema", func() {
		isvc := analysisISVC("analysis-no-metrics", &v1beta1.RolloutAnalysis{
			Interval: metav1.Duration{Duration: 20 * time.Second}, FailureLimit: 1, Metrics: []v1beta1.AnalysisMetric{},
		})
		schemaRefusal(k8sClient.Create(suiteCtx, isvc), "metrics")
	})

	ginkgo.It("refuses an analysis failureLimit of 0 at the schema", func() {
		isvc := analysisISVC("analysis-failure-limit-zero", &v1beta1.RolloutAnalysis{
			Interval: metav1.Duration{Duration: 20 * time.Second}, FailureLimit: 0, Metrics: []v1beta1.AnalysisMetric{metric(v1beta1.ComparisonLTE)},
		})
		err := k8sClient.Create(suiteCtx, isvc)
		schemaRefusal(err, "failureLimit")
		Expect(err.Error()).To(ContainSubstring("greater than or equal to 1"))
	})

	ginkgo.It("refuses an analysis operator outside the enum at the schema", func() {
		isvc := analysisISVC("analysis-operator-eq", &v1beta1.RolloutAnalysis{
			Interval: metav1.Duration{Duration: 20 * time.Second}, FailureLimit: 1, Metrics: []v1beta1.AnalysisMetric{metric(v1beta1.ComparisonOperator("EQ"))},
		})
		err := k8sClient.Create(suiteCtx, isvc)
		schemaRefusal(err, "operator")
		Expect(err.Error()).To(ContainSubstring("Unsupported value"))
	})
})
