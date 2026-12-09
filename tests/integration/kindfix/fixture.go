package kindfix

import (
	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/kindutil"
)

// Fixture is what one KIND spec creates to run an InferenceService: the
// model, the runtime that serves it, and the service itself. A suite builds
// the three objects its way and hands them here to apply and tear down.
type Fixture struct {
	CBM  *v1beta1.ClusterBaseModel
	CSR  *v1beta1.ClusterServingRuntime
	ISVC *v1beta1.InferenceService
}

// ApplyFixture creates the model and runtime, waits for the in-process
// manager's cache to see them, then creates the InferenceService, so its
// first reconcile finds both (see ApplyModelRuntime). Assertions go through
// g. The suite tears the objects down through DeferFixtureCleanup.
func ApplyFixture(g gomega.Gomega, f *Fixture) {
	s := kindutil.Suite()
	g.ExpectWithOffset(1, s.Manager).NotTo(gomega.BeNil(), "controller manager not running (an earlier restart failed)")
	ApplyModelRuntime(s.Ctx, g, s.Client, f.CBM, f.CSR, ApplyModelRuntimeOpts{
		CachedReader: s.Manager.GetClient(),
	})
	g.ExpectWithOffset(1, s.Client.Create(s.Ctx, f.ISVC)).To(gomega.Succeed(), "create ISVC")
}

// DeferFixtureCleanup registers one DeferCleanup on the running spec that
// deletes the InferenceService first, waits for it to be gone, then deletes
// the model and runtime (CleanupModelRuntime says why the order matters). A
// nil f registers a cleanup that does nothing.
func DeferFixtureCleanup(f *Fixture) {
	s := kindutil.Suite()
	ginkgo.DeferCleanup(func() {
		if f == nil {
			return
		}
		CleanupModelRuntime(s.Ctx, s.Client, f.CBM, f.CSR, f.ISVC)
	})
}

// FakeServingPorts is the listener the fake-serving image opens. Every
// fixture container declares it so the per-revision routing Service has a
// real port to publish; an undeclared port yields no routing Service.
func FakeServingPorts() []corev1.ContainerPort {
	return []corev1.ContainerPort{{Name: "http", ContainerPort: 8080, Protocol: corev1.ProtocolTCP}}
}
