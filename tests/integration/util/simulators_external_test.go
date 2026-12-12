package util_test

import (
	"context"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/tests/integration/util"
)

var _ = ginkgo.It("keeps a replacement pod when a delayed delete arrives for the original", func() {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: metav1.NamespaceDefault, GenerateName: "runner-"},
		Spec: corev1.PodSpec{
			NodeName:   "node-a",
			Containers: []corev1.Container{{Name: "runner", Image: "example.com/runner:v1"}},
		},
	}
	replacement := pod.DeepCopy()
	Expect(suiteClient.Create(suiteCtx, pod)).To(Succeed())
	key := client.ObjectKeyFromObject(pod)
	Expect(suiteClient.Delete(suiteCtx, pod)).To(Succeed())
	Expect(suiteClient.Get(suiteCtx, key, pod)).To(Succeed())
	Expect(pod.DeletionTimestamp).NotTo(BeNil())
	Expect(util.FinishPodDeletion(suiteCtx, suiteClient, pod)).To(Succeed())
	Expect(util.FinishPodDeletion(suiteCtx, suiteClient, pod)).To(Succeed(), "the original pod is already gone")

	replacement.Name = pod.Name
	Expect(suiteClient.Create(suiteCtx, replacement)).To(Succeed())
	Expect(replacement.UID).NotTo(Equal(pod.UID))
	kubelet := util.NewPodKubeletSimulator(suiteClient, nil)
	util.AdvancePod(kubelet, suiteCtx, pod)
	Expect(util.FinishPodDeletion(suiteCtx, suiteClient, pod)).To(Succeed(), "the name now belongs to the replacement")
	current := &corev1.Pod{}
	Expect(suiteClient.Get(suiteCtx, key, current)).To(Succeed())
	Expect(current.UID).To(Equal(replacement.UID))
	Expect(current.DeletionTimestamp).To(BeNil())

	Expect(suiteClient.Delete(suiteCtx, current)).To(Succeed())
	Expect(suiteClient.Get(suiteCtx, key, current)).To(Succeed())
	observed := current.DeepCopy()
	current.Annotations = map[string]string{"example.com/note": "terminating"}
	Expect(suiteClient.Patch(suiteCtx, current, client.MergeFrom(observed))).To(Succeed())
	Expect(current.ResourceVersion).NotTo(Equal(observed.ResourceVersion))
	util.AdvancePod(kubelet, suiteCtx, observed)
	Expect(apierrors.IsNotFound(suiteClient.Get(suiteCtx, key, current))).To(BeTrue())

	ctx, cancel := context.WithCancel(suiteCtx)
	cancel()
	Expect(util.FinishPodDeletion(ctx, suiteClient, observed)).To(MatchError(context.Canceled))
})
