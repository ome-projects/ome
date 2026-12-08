package schedulerrollout

import (
	"context"
	"strings"
	"testing"

	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/tests/integration/framework"
)

// The two watches can arrive in either order. Read the second service as it
// stood when the first reported its active rollout.
func (r *roll) peerRollingAt(t *testing.T, peer *roll) bool {
	t.Helper()
	if peer == nil || peer.pushedGeneration == 0 || !r.rolling() {
		return false
	}
	services := &api.InferenceServiceList{}
	require.NoError(t, r.Client.List(t.Context(), services, client.InNamespace(peer.ns), client.MatchingFields{"metadata.name": name},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: r.service.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact}}))
	require.Len(t, services.Items, 1)
	s := &services.Items[0]
	if s.Generation < peer.pushedGeneration || s.Status.Rollout == nil || s.Status.Rollout.ActiveRun == nil {
		return false
	}
	id := s.Status.Rollout.ActiveRun.RunID
	return id != "" && (peer.runID == "" || peer.runID == id)
}

func TestSharedRollsNeedOneCommonServiceSnapshot(t *testing.T) {
	active := &api.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 2, ResourceVersion: "20"}}
	active.Status.Rollout = &api.RolloutStatus{ActiveRun: &api.RolloutRun{RunID: "first"}}
	second := active.DeepCopy()
	second.Namespace = "team-b"
	second.Status.Rollout.ActiveRun.RunID = "second"
	peer := &roll{ns: second.Namespace, service: second.DeepCopy(), runID: "second", pushedGeneration: 2}
	c := fake.NewClientBuilder().WithInterceptorFuncs(interceptor.Funcs{
		List: func(_ context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			o := (&client.ListOptions{}).ApplyOptions(opts)
			require.Equal(t, peer.ns, o.Namespace)
			require.Equal(t, "metadata.name="+name, o.AsListOptions().FieldSelector)
			require.Equal(t, active.ResourceVersion, o.Raw.ResourceVersion)
			require.Equal(t, metav1.ResourceVersionMatchExact, o.Raw.ResourceVersionMatch)
			list.(*api.InferenceServiceList).Items = []api.InferenceService{*second}
			return nil
		},
	}).Build()
	r := &roll{pool: &pool{Suite: &framework.Suite{Client: c}}, service: active, runID: "first"}
	require.True(t, r.peerRollingAt(t, peer))
	second.Status.Rollout.ActiveRun = nil
	require.False(t, r.peerRollingAt(t, peer), "the second roll ended before this publication")
}

func testSharedPools(t *testing.T, files schedulerFiles) {
	t.Helper()
	for _, row := range []struct {
		name         string
		prefillWidth int
	}{{"two-services", 2}, {"three-widths", 3}} {
		t.Run(row.name+"/seed-1", func(t *testing.T) {
			skipOutsideShard(t, row.name)
			gomega.RegisterTestingT(t)
			t.Log("team-a uses seed 1 and team-b uses seed 2")
			p := startPool(t, files)
			s := shape{prefill: 1, decode: 1, domains: 4, nodesPerDomain: 6}
			p.createNodes(t, []int{6, 6, 6, 6})
			a := newRoll(t, p, namespace, 2, 1)
			b := newRoll(t, p, "team-b", row.prefillWidth, 2)
			t.Cleanup(func() {
				if t.Failed() {
					t.Log(strings.Join(a.trace, "\n"))
					t.Log(strings.Join(b.trace, "\n"))
				}
			})
			a.createService(t, s)
			b.createService(t, s)
			want := target{prefill: 1, decode: 1}
			a.awaitTogether(t, want, b)
			a.begin(t, false)
			b.begin(t, false)
			want.rolling = true
			require.Empty(t, a.awaitTogether(t, want, b))
		})
	}
}
