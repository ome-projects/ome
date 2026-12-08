package leaderlease

import (
	"context"
	"time"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"sigs.k8s.io/ome/pkg/leaderelection"
)

// The timing is small so the suite runs in seconds, and it passes the rule the
// binaries check at start with the release on: one request timeout (2s) plus
// the retry period plus twice the renew deadline, 11s, is under the 15s lease.
const (
	leaseDuration = 15 * time.Second
	renewDeadline = 4 * time.Second
	retryPeriod   = time.Second
	// pollWindow is the longest gap between two polls of the Lease by a
	// standby: the retry period plus client-go's jitter of 1.2 times it.
	pollWindow = retryPeriod + retryPeriod*12/10
	// stopTimeout bounds a manager's stop in this suite; controller-runtime
	// itself waits 30s for the runnables before it releases the Lease.
	stopTimeout = 40 * time.Second
)

// runningManager is one manager started in the background.
type runningManager struct {
	manager.Manager
	cancel context.CancelFunc
	done   chan struct{}
	err    error
}

// startManager starts a manager that competes for the named Lease, giving it
// back at the end of a clean stop when releaseOnCancel is set.
func startManager(ctx context.Context, leaseName string, releaseOnCancel bool) *runningManager {
	timing := leaderelection.Timing{LeaseDuration: leaseDuration, RenewDeadline: renewDeadline, RetryPeriod: retryPeriod}
	settings := leaderelection.Settings{Enabled: true, ReleaseOnCancel: releaseOnCancel, Timing: timing}
	Expect(settings.Validate()).To(Succeed(), "the suite's timing must pass the start-up rule of the binaries")

	opts := manager.Options{
		Scheme:                        suiteFwk.Scheme(),
		Metrics:                       metricsserver.Options{BindAddress: "0"},
		LeaderElection:                true,
		LeaderElectionID:              leaseName,
		LeaderElectionNamespace:       leaseNamespace,
		LeaderElectionReleaseOnCancel: releaseOnCancel,
	}
	timing.Apply(&opts)
	mgr, err := manager.New(suiteCfg, opts)
	Expect(err).NotTo(HaveOccurred())

	mgrCtx, cancel := context.WithCancel(ctx)
	running := &runningManager{Manager: mgr, cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(running.done)
		running.err = mgr.Start(mgrCtx)
	}()
	return running
}

// stop cancels the manager and returns how long Start took to return: the
// stop of everything it runs and, with the release on, the write that gives
// the Lease back.
func (r *runningManager) stop() time.Duration {
	started := time.Now()
	r.cancel()
	Eventually(r.done).WithTimeout(stopTimeout).Should(BeClosed(), "the manager must stop")
	return time.Since(started)
}

// leaseHolder reads who holds the named Lease, empty when nobody does.
func leaseHolder(g Gomega, leaseName string) string {
	lease := &coordinationv1.Lease{}
	g.Expect(k8sClient.Get(suiteCtx, client.ObjectKey{Namespace: leaseNamespace, Name: leaseName}, lease)).To(Succeed())
	return ptr.Deref(lease.Spec.HolderIdentity, "")
}

// leaderAndStandby starts a leader and a standby on the named Lease and
// returns them once the leader holds the Lease and the standby has polled it
// at least once without taking it.
func leaderAndStandby(leaseName string, releaseOnCancel bool) (leader, standby *runningManager, leaderIdentity string) {
	leader = startManager(suiteCtx, leaseName, releaseOnCancel)
	Eventually(leader.Elected()).WithTimeout(leaseDuration).Should(BeClosed(), "the first manager leads")
	Eventually(func(g Gomega) {
		leaderIdentity = leaseHolder(g, leaseName)
		g.Expect(leaderIdentity).NotTo(BeEmpty(), "the Lease names the leader")
	}).WithTimeout(renewDeadline).Should(Succeed())

	standby = startManager(suiteCtx, leaseName, releaseOnCancel)
	Consistently(standby.Elected()).WithTimeout(2*pollWindow).ShouldNot(BeClosed(),
		"the standby waits while the leader renews")
	return leader, standby, leaderIdentity
}

var _ = ginkgo.Describe("Leader lease release on a clean stop", func() {
	ginkgo.It("gives the Lease to the standby at its next poll when the leader stops with the release on", func() {
		leaseName := "leader-lease-released-on-stop"
		leader, standby, leaderIdentity := leaderAndStandby(leaseName, true)
		defer standby.stop()

		stopTook := leader.stop()
		Expect(leader.err).NotTo(HaveOccurred(), "a clean stop returns no error")
		stopped := time.Now()
		Eventually(standby.Elected()).WithTimeout(2*pollWindow).Should(BeClosed(),
			"the standby leads at its next poll of the released Lease, not after the %s lease", leaseDuration)
		ginkgo.GinkgoWriter.Printf("the leader stopped and released the Lease in %s; the standby led %s after that\n",
			stopTook, time.Since(stopped))
		Expect(stopTook).To(BeNumerically("<", leaseDuration), "the stop and the release finish well inside the lease")
		Eventually(func(g Gomega) {
			holder := leaseHolder(g, leaseName)
			g.Expect(holder).NotTo(BeEmpty(), "the Lease names the standby")
			g.Expect(holder).NotTo(Equal(leaderIdentity), "the Lease no longer names the stopped leader")
		}).WithTimeout(renewDeadline).Should(Succeed())
	})

	ginkgo.It("leaves the standby waiting for the Lease to expire when the leader stops with the release off", func() {
		leaseName := "leader-lease-kept-on-stop"
		leader, standby, _ := leaderAndStandby(leaseName, false)
		defer standby.stop()

		stopTook := leader.stop()
		Expect(leader.err).NotTo(HaveOccurred(), "a clean stop returns no error")
		stopped := time.Now()
		Consistently(standby.Elected()).WithTimeout(leaseDuration/2).ShouldNot(BeClosed(),
			"without the release the standby cannot lead before the Lease expires")
		Eventually(standby.Elected()).WithTimeout(leaseDuration+2*pollWindow).Should(BeClosed(),
			"the standby leads once the Lease has expired")
		ginkgo.GinkgoWriter.Printf("the leader stopped in %s; the standby led %s after that\n",
			stopTook, time.Since(stopped))
	})
})
