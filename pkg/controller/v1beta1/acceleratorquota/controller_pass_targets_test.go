package acceleratorquota

import (
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	kueueac "sigs.k8s.io/kueue/client-go/applyconfiguration/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	kueuebackend "sigs.k8s.io/ome/pkg/quota/backend/kueue"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/utils/testing/fleetfixture"
)

// The counters record object names on one untimed pass. Recording names during the
// benchmark would include the test's record keeping in the allocation budget.
func checkQuotaPassTargets(tb testing.TB, shape quotaPassShape, pass *fleetfixture.Pass,
	backend *kueuebackend.Backend, writer client.WithWatch,
) {
	tb.Helper()
	cohorts := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.CohortApplyConfiguration{})
	clusterQueues := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.ClusterQueueApplyConfiguration{})
	localQueues := fakeclient.CountingVerb(fakeclient.Apply).OnKind(&kueueac.LocalQueueApplyConfiguration{})
	backend.Writer = fakeclient.Wrap(tb, writer, cohorts, clusterQueues, localQueues)
	pass.Run(tb)
	backend.Writer = writer

	groupCalls := quotaApplyCounts(cohorts)
	queueCalls := quotaApplyCounts(clusterQueues)
	localCalls := quotaApplyCounts(localQueues)
	for _, object := range quotaPassQuotas(shape) {
		quota := object.(*v1beta1.AcceleratorQuota)
		key := client.ObjectKey{Name: quota.Name}
		if quota.Spec.Role == v1beta1.AcceleratorQuotaRoleCohort {
			checkQuotaApply(tb, "Cohort", key, groupCalls)
			continue
		}
		checkQuotaApply(tb, "ClusterQueue", key, queueCalls)
		for _, namespace := range quotaPassNamespaces {
			key.Namespace = namespace
			checkQuotaApply(tb, "LocalQueue", key, localCalls)
		}
	}
	if len(groupCalls)+len(queueCalls)+len(localCalls) > 0 {
		tb.Fatalf("unexpected Kueue apply targets in the settled fleet: %v %v %v", groupCalls, queueCalls, localCalls)
	}
}

func quotaApplyCounts(calls *fakeclient.Calls) map[client.ObjectKey]int {
	counts := make(map[client.ObjectKey]int)
	for _, key := range calls.Keys() {
		counts[key]++
	}
	return counts
}

func checkQuotaApply(tb testing.TB, kind string, key client.ObjectKey, counts map[client.ObjectKey]int) {
	tb.Helper()
	if counts[key] != 1 {
		tb.Fatalf("%s %s received %d applies, want 1", kind, key, counts[key])
	}
	delete(counts, key)
}
