// Package scheduler_failover_kind proves on a real KIND cluster what the gang
// scheduler does across real pod lifecycles: its standby takes over when the
// node under its leader dies, and gang preemption frees one whole domain while
// the evicted pods really shut down. It skips unless a scheduler is requested,
// since every spec here needs one.
package scheduler_failover_kind

import (
	"context"
	"testing"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/tests/integration/kindfix"
	"sigs.k8s.io/ome/tests/integration/kindutil"
)

// Per-spec timeouts — local aliases of the shared kindfix KIND tier.
const (
	kindMediumTimeout = kindfix.MediumTimeout
	kindLongTimeout   = kindfix.LongTimeout
	kindPollInterval  = kindfix.PollInterval
)

// The production shape of the scheduler: one leader and one standby, each on
// its own worker node under the chart's required anti-affinity.
const schedulerReplicas = 2

// The gang under test is one leader pod and one worker pod.
const gangWorkerSize = 1

// preemptionMaxInFlight turns gang preemption on for the suite. The failover
// spec runs every pod at one priority, so nothing there can be evicted.
const preemptionMaxInFlight = 1

// failoverWorkers is the worker count the story needs: one node per scheduler
// replica plus one node per gang member, so the gang lands on nodes that
// carry no scheduler at all once the leader's node is dead.
const failoverWorkers = schedulerReplicas + gangWorkerSize + 1

// Suite-wide state populated by RunKindSuite + BeforeSuite.
var (
	suiteCtx  context.Context
	k8sClient client.Client
	// scheduler is the install the suite made; specs read the Lease and the
	// Deployment it names.
	scheduler *kindutil.SchedulerInstall
)

// TestSchedulerFailoverKindController is the Go entrypoint Ginkgo hooks into.
func TestSchedulerFailoverKindController(t *testing.T) {
	scheduler = kindfix.SchedulerFromEnv()
	if scheduler == nil {
		t.Skipf("the scheduler failover suite needs the gang scheduler; set %s to run it", kindfix.EnvScheduler)
	}
	scheduler.Replicas = schedulerReplicas
	scheduler.PreemptionMaxInFlight = preemptionMaxInFlight
	if scheduler.MinWorkers < failoverWorkers {
		scheduler.MinWorkers = failoverWorkers
	}
	state := kindutil.RunKindSuite(t, kindutil.SuiteOpts{
		ClusterName: kindfix.SchedulerFailoverClusterName,
		Workers:     failoverWorkers,
		BuildImages: kindfix.FakeServingImages(),
		// The gang is a multi-pod Instance, so the PodGroup API is installed
		// and registered; the gang scheduler consumes it.
		CRDPaths: kindfix.GangCRDPaths(),
		Scheme:   kindfix.GangScheme(),
		// OMENative Components are driven through the InferenceReplica
		// controller, which turns the projected gang into pods.
		Setup:     kindfix.StandardOMESetup(kindfix.SetupOpts{WireInferenceReplica: true}),
		Scheduler: scheduler,
	})

	gomega.RegisterFailHandler(ginkgo.Fail)
	suiteCtx = state.Ctx
	k8sClient = state.Client

	ginkgo.RunSpecs(t, "Scheduler Leader Failover KIND Suite")
}
