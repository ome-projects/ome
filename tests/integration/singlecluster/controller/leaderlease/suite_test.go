// Package leaderlease runs two managers against one envtest API server and
// reads who holds the leader Lease when the leader stops on purpose: with the
// release on, the standby leads at its next poll of the Lease; without it,
// the standby waits for the Lease to expire.
package leaderlease

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

func TestLeaderLeaseRelease(t *testing.T) {
	util.RunSuite(t, "Leader Lease Release Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	suiteCfg    *rest.Config
	k8sClient   client.Client

	// leaseNamespace holds the Leases the managers of this suite compete for.
	leaseNamespace string
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	s, err := framework.NewSuite(&framework.Framework{})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	suiteCfg = s.Cfg
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	namespace, err := util.CreateNamespaceFromPrefix(suiteCtx, k8sClient, "leader-lease")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	leaseNamespace = namespace.Name
})

var _ = ginkgo.AfterSuite(func() {
	if suiteCancel != nil {
		suiteCancel()
	}
	if suiteFwk != nil {
		_ = suiteFwk.Teardown()
	}
})
