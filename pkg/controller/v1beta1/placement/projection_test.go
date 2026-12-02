package placement

import (
	"math"
	"reflect"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// The WorkloadClusters have no metadata.uid, and the source's status holds a
// plan for another source. ProjectSplitReplicas plans from the spec alone. Its
// copy has an empty status and differs from the source only in the replica
// bounds, and neither input changes.
func TestProjectSplitReplicasUsesOfflineSnapshot(t *testing.T) {
	source := ratioSplitSource(60, ptr.To(40))
	source.Spec.Placement.ClusterAffinity = weightedAffinity(map[string]int32{"member-a": 2, "member-b": 1})
	source.Status.Placement = &v1beta1.PlacementStatus{Plan: &v1beta1.PlacementPlanStatus{SourceUID: "different-source"}}
	before := source.DeepCopy()
	clusters := registeredClusters("member-a", "member-b")

	projected, err := ProjectSplitReplicas(source, clusters, "member-a")
	require.NoError(t, err)
	want := before.DeepCopy()
	want.Status = v1beta1.InferenceServiceStatus{}
	want.Spec.Engine.MinReplicas, want.Spec.Engine.MaxReplicas = ptr.To(40), 40
	want.Spec.Decoder.MinReplicas, want.Spec.Decoder.MaxReplicas = ptr.To(27), 27
	require.Equal(t, want, projected)
	require.Equal(t, before, source)
	require.Equal(t, registeredClusters("member-a", "member-b"), clusters)
}

// The source's cluster affinity selects only member-a, so member-b gets no
// replicas. ProjectSplitReplicas returns nil and no error for member-b, and
// gives member-a all 6 engine replicas.
func TestProjectSplitReplicasIsNilForUnselectedCluster(t *testing.T) {
	source := ratioSplitSource(6, nil)
	source.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-a")
	clusters := registeredClusters("member-a", "member-b")

	projected, err := ProjectSplitReplicas(source, clusters, "member-b")
	require.NoError(t, err)
	require.Nil(t, projected)

	projected, err = ProjectSplitReplicas(source, clusters, "member-a")
	require.NoError(t, err)
	require.Equal(t, 6, *projected.Spec.Engine.MinReplicas)
}

// Each input below gets an error and no copy. Components are checked in name
// order, so a source with several invalid bounds always gets the same error.
// Only replicas that match no WorkloadCluster give an *UnassignedReplicasError,
// the one error the Split plan webhook admits.
func TestProjectSplitReplicasErrors(t *testing.T) {
	for _, tt := range []struct {
		name    string
		edit    func(*v1beta1.InferenceService)
		member  string
		wantErr string
		// unassigned is the Replicas of the *UnassignedReplicasError, or 0 when
		// the error is another kind.
		unassigned int32
	}{
		{name: "mode other than Split", member: "member-a", edit: func(s *v1beta1.InferenceService) { s.Spec.Placement.Mode = v1beta1.PlacementModeSplitByCapacity },
			wantErr: "projection supports only explicit ClusterAffinity placement with mode Split"},
		{name: "no engine", member: "member-a", edit: func(s *v1beta1.InferenceService) { s.Spec.Engine = nil },
			wantErr: "projection requires a declared engine component"},
		{name: "negative engine minimum", member: "member-a", edit: func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(-1) },
			wantErr: "invalid source engine replica bounds: minReplicas must be >= 0"},
		{name: "engine minimum past the int32 range", member: "member-a", edit: func(s *v1beta1.InferenceService) { s.Spec.Engine.MinReplicas = ptr.To(int(int64(math.MaxInt32) + 1)) },
			wantErr: "engine.minReplicas must fit a nonnegative int32 replica count"},
		{name: "negative router minimum", member: "member-a", edit: func(s *v1beta1.InferenceService) {
			s.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(-1)}}
		}, wantErr: "invalid source router replica bounds: minReplicas must be >= 0"},
		{name: "the decoder is checked before the engine", member: "member-a", edit: func(s *v1beta1.InferenceService) {
			s.Spec.Engine.MinReplicas, s.Spec.Decoder.MaxReplicas = ptr.To(-1), -1
		}, wantErr: "invalid source decoder replica bounds: maxReplicas must be >= 1"},
		{name: "member without a WorkloadCluster", member: "member-c",
			wantErr: `member "member-c" has no WorkloadCluster registration in the inputs`},
		{name: "terms that match no WorkloadCluster", member: "member-a", edit: func(s *v1beta1.InferenceService) {
			s.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-c")
		}, wantErr: "6 replicas are unassigned: supply the complete matching WorkloadCluster inventory", unassigned: 6},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := ratioSplitSource(6, nil)
			source.Spec.Placement.ClusterAffinity = testAffinity("metadata.name=member-a")
			if tt.edit != nil {
				tt.edit(source)
			}
			projected, err := ProjectSplitReplicas(source, registeredClusters("member-a", "member-b"), tt.member)
			require.EqualError(t, err, tt.wantErr)
			require.Nil(t, projected)
			var unassigned *UnassignedReplicasError
			if tt.unassigned == 0 {
				require.NotErrorAs(t, err, &unassigned)
				return
			}
			require.ErrorAs(t, err, &unassigned)
			require.Equal(t, tt.unassigned, unassigned.Replicas)
		})
	}
}

// The source divides its routers across member-a and member-b but asks for
// only 1 router, so the controller's planning code refuses the plan.
// ProjectSplitReplicas returns that error for both clusters, and it is not an
// *UnassignedReplicasError.
func TestProjectSplitReplicasReturnsPlanningErrors(t *testing.T) {
	source := ratioSplitSource(6, nil)
	source.Spec.Placement.ClusterAffinity = weightedTermsOn(map[string]v1beta1.ClusterAffinityWeights{"member-a": {Default: ratio(1), Router: ratio(1)}, "member-b": {Default: ratio(1), Router: ratio(1)}})
	source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(1)}}
	for _, member := range []string{"member-a", "member-b"} {
		projected, err := ProjectSplitReplicas(source, registeredClusters("member-a", "member-b"), member)
		require.ErrorContains(t, err, "router minimum 1 cannot give each of the 2", member)
		require.Nil(t, projected, member)
		var unassigned *UnassignedReplicasError
		require.NotErrorAs(t, err, &unassigned, member)
	}
}

var threeClusters = []string{"cluster-a", "cluster-b", "cluster-c"}

func registeredClusters(names ...string) []v1beta1.WorkloadCluster {
	var out []v1beta1.WorkloadCluster
	for _, name := range names {
		out = append(out, v1beta1.WorkloadCluster{ObjectMeta: metav1.ObjectMeta{Name: name}})
	}
	return out
}

// projectionSource is a Split source with an engine, a decoder and a router
// whose minimums are 6, 5 and 3, matched to clusters by terms.
func projectionSource(terms []v1beta1.ClusterAffinityTerm) *v1beta1.InferenceService {
	source := srcISVCSplit("", 0)
	source.Spec.Placement.Split = nil
	source.Spec.Placement.ClusterAffinity = terms
	runner := func() *v1beta1.RunnerSpec {
		return &v1beta1.RunnerSpec{Container: corev1.Container{Name: "ome-container", Image: "img"}}
	}
	source.Spec.Engine.MinReplicas = ptr.To(6)
	source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(5)}, Runner: runner()}
	source.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(3)}, Runner: runner()}
	return source
}

func TestProjectRatioFormSummaryExample(t *testing.T) {
	source := srcISVCSplit("", 0)
	source.Spec.Placement.Split = nil
	source.Spec.Engine.MinReplicas, source.Spec.Engine.MaxReplicas = ptr.To(12), 40
	source.Spec.Placement.ClusterAffinity = weightedTermsOn(map[string]v1beta1.ClusterAffinityWeights{"cluster-a": {Engine: ratio(2, 3)}, "cluster-b": {Engine: ratio(1, 1)}})
	for name, want := range map[string][2]int{"cluster-a": {8, 30}, "cluster-b": {4, 10}} {
		member, err := ProjectSplitReplicas(source, registeredClusters("cluster-a", "cluster-b"), name)
		if err != nil {
			t.Fatal(err)
		}
		if got := [2]int{*member.Spec.Engine.MinReplicas, member.Spec.Engine.MaxReplicas}; got != want {
			t.Errorf("%s engine min and max = %v, want %v", name, got, want)
		}
	}
}

// equalRatios gives every component a {min: 1, max: 1} ratio through the
// plain keys.
func equalRatios() v1beta1.ClusterAffinityWeights {
	return v1beta1.ClusterAffinityWeights{Default: ratio(1, 1), Decoder: ratio(1, 1), Router: ratio(1, 1)}
}

// TestUnweightedSplitBlockMigratesToRatios converts unweighted sources with a
// split block to equal ratios and checks that every cluster's projected member
// is the same. Each component's maxReplicas is its per-cluster cap times the 3
// matched clusters; a component without a cap of its own takes the primary's
// cap scaled by its ratio of minimums.
func TestUnweightedSplitBlockMigratesToRatios(t *testing.T) {
	allCaps := &v1beta1.SplitCeilings{Engine: ptr.To[int32](6), Decoder: ptr.To[int32](4), Router: ptr.To[int32](6)}
	for _, tt := range []struct {
		name string
		caps *v1beta1.SplitCeilings
		// maxReplicas of the engine, decoder and router in the ratio form.
		maxReplicas [3]int
	}{
		{name: "a cap for every component", caps: allCaps, maxReplicas: [3]int{18, 12, 18}},
		// Decoder and router caps scale from the engine's 6: ceil(6*5/6)=5 and ceil(6*3/6)=3.
		{name: "engine cap only", caps: &v1beta1.SplitCeilings{Engine: ptr.To[int32](6)}, maxReplicas: [3]int{18, 15, 9}},
		// Without caps the ratio form leaves maxReplicas unset, so each member
		// stays at its share.
		{name: "no caps"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			unweighted := map[string]v1beta1.ClusterAffinityWeights{}
			ratios := map[string]v1beta1.ClusterAffinityWeights{}
			for _, name := range threeClusters {
				unweighted[name], ratios[name] = v1beta1.ClusterAffinityWeights{}, equalRatios()
			}
			before := projectionSource(weightedTermsOn(unweighted))
			for i := range before.Spec.Placement.ClusterAffinity {
				before.Spec.Placement.ClusterAffinity[i].Weights = nil
			}
			if tt.caps != nil {
				before.Spec.Placement.Split = &v1beta1.SplitSpec{MaxPerCluster: tt.caps}
			}
			after := projectionSource(weightedTermsOn(ratios))
			after.Spec.Engine.MaxReplicas = tt.maxReplicas[0]
			after.Spec.Decoder.MaxReplicas = tt.maxReplicas[1]
			after.Spec.Router.MaxReplicas = tt.maxReplicas[2]
			want, got := projectedMembers(t, before, threeClusters...), projectedMembers(t, after, threeClusters...)
			for _, name := range threeClusters {
				if !reflect.DeepEqual(want[name], got[name]) {
					t.Errorf("%s member differs after migration (-split block +ratios):\n%s", name, cmp.Diff(want[name], got[name]))
				}
			}
		})
	}
}

// projectedMembers projects every named cluster's member with the placement
// block cleared, so members compare by everything else.
func projectedMembers(t *testing.T, source *v1beta1.InferenceService, names ...string) map[string]*v1beta1.InferenceService {
	t.Helper()
	out := map[string]*v1beta1.InferenceService{}
	for _, name := range names {
		member, err := ProjectSplitReplicas(source, registeredClusters(names...), name)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if member != nil {
			member.Spec.Placement = nil
		}
		out[name] = member
	}
	return out
}
