package servingruntime

import (
	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

var _ = ginkgo.Describe("ClusterServingRuntime proportional scaling admission", func() {
	newRuntime := func() *v1beta1.ClusterServingRuntime {
		spec := minimalRuntimeSpec()
		spec.EngineConfig = &v1beta1.EngineSpec{}
		spec.DecoderConfig = &v1beta1.DecoderSpec{}
		spec.ScalingPolicy = &v1beta1.ScalingPolicy{
			Mode: v1beta1.ScalingProportional,
			Proportional: &v1beta1.ProportionalPolicy{
				Anchor: v1beta1.EngineComponent,
				Ratios: map[v1beta1.ComponentType]resource.Quantity{
					v1beta1.DecoderComponent: resource.MustParse("0.25"),
				},
			},
		}
		return &v1beta1.ClusterServingRuntime{
			ObjectMeta: metav1.ObjectMeta{GenerateName: "proportional-runtime-"},
			Spec:       spec,
		}
	}

	ginkgo.It("stores a complete policy on declared engine and decoder components", func() {
		runtime := newRuntime()
		Expect(k8sClient.Create(suiteCtx, runtime)).To(Succeed())
		ginkgo.DeferCleanup(func() { _ = k8sClient.Delete(suiteCtx, runtime) })
		stored := &v1beta1.ClusterServingRuntime{}
		Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Name: runtime.Name}, stored)).To(Succeed())
		Expect(stored.Spec.ScalingPolicy.Proportional.Ratios).To(HaveKey(v1beta1.DecoderComponent))
	})

	ginkgo.It("rejects an explicitly autoscaled follower", func() {
		runtime := newRuntime()
		runtime.Spec.DecoderConfig.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
		err := k8sClient.Create(suiteCtx, runtime)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("follower autoscaler"))
	})
})
