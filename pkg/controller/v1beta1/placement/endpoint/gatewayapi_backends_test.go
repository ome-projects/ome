package endpoint

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"

	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// pruneTestLabels selects the objects one prune test owns: the managed-by
// value with the source name and namespace the prune lists by.
func pruneTestLabels() map[string]string {
	return map[string]string{
		ManagedByLabel:                      ManagedByValue,
		PlacementEndpointISVCLabel:          "svc",
		PlacementEndpointISVCNamespaceLabel: "prod",
	}
}

// pruneTestSlice is an observed EndpointSlice the prune may delete: it
// carries the server identity deletion requires.
func pruneTestSlice(name string) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod", Name: name, Labels: pruneTestLabels(),
		UID: types.UID("uid-" + name), ResourceVersion: "1",
	}}
}

// pruneTestPolicy is an observed BackendTLSPolicy the prune may delete.
func pruneTestPolicy(name string) *gatewayapiv1.BackendTLSPolicy {
	return &gatewayapiv1.BackendTLSPolicy{ObjectMeta: metav1.ObjectMeta{
		Namespace: "prod", Name: name, Labels: pruneTestLabels(),
		UID: types.UID("uid-" + name), ResourceVersion: "1",
	}}
}

// pruneCallLog records list and delete calls in the order the prune makes
// them, so a test reads the order of side effects off one list.
type pruneCallLog struct {
	calls []string
}

// pruneTestClient answers lists from objects and records every list and
// delete. Each error replaces the matching call's result; a nil error lets
// the call reach the store.
func pruneTestClient(t *testing.T, log *pruneCallLog, objects []client.Object, listSlicesErr, listPoliciesErr, deleteSlicesErr, deletePoliciesErr error) client.WithWatch {
	t.Helper()
	return gatewayClient(t,
		fakeclient.WithObjects(objects...),
		fakeclient.WithInterceptors(interceptor.Funcs{
			List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				switch list.(type) {
				case *discoveryv1.EndpointSliceList:
					log.calls = append(log.calls, "list slices")
					if listSlicesErr != nil {
						return listSlicesErr
					}
				case *gatewayapiv1.BackendTLSPolicyList:
					log.calls = append(log.calls, "list policies")
					if listPoliciesErr != nil {
						return listPoliciesErr
					}
				}
				return c.List(ctx, list, opts...)
			},
			Delete: func(ctx context.Context, c client.WithWatch, object client.Object, opts ...client.DeleteOption) error {
				switch object.(type) {
				case *discoveryv1.EndpointSlice:
					log.calls = append(log.calls, "delete slice "+object.GetName())
					if deleteSlicesErr != nil {
						return deleteSlicesErr
					}
				case *gatewayapiv1.BackendTLSPolicy:
					log.calls = append(log.calls, "delete policy "+object.GetName())
					if deletePoliciesErr != nil {
						return deletePoliciesErr
					}
				}
				return c.Delete(ctx, object, opts...)
			},
		}),
	)
}

// pruneNameSet is the desired-name set the prune reads.
func pruneNameSet(names []string) map[string]struct{} {
	set := make(map[string]struct{}, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}

// pruneRulesCase is one prune rule: the observed and desired names, the
// failures to inject, and the calls, error text and survivors expected.
type pruneRulesCase struct {
	name              string
	invokeDeleteAll   bool
	slices            []string
	policies          []string
	desiredSlices     []string
	desiredPolicies   []string
	listSlicesErr     error
	listPoliciesErr   error
	deleteSlicesErr   error
	deletePoliciesErr error
	wantCalls         []string
	wantErr           string
	wantGoneSlices    []string
	wantKeptSlices    []string
	wantGonePolicies  []string
	wantKeptPolicies  []string
}

// The injected prune failures read the same in every row.
var (
	pruneSliceListErr    = errors.New("slice list broke")
	prunePolicyListErr   = errors.New("policy list broke")
	pruneSliceDeleteErr  = errors.New("slice delete broke")
	prunePolicyDeleteErr = errors.New("policy delete broke")
	pruneNoPolicyKind    = &apimeta.NoResourceMatchError{PartialResource: schema.GroupVersionResource{
		Group: "gateway.networking.k8s.io", Version: "v1", Resource: "backendtlspolicies",
	}}
	prunePolicyListGone = apierrors.NewNotFound(
		schema.GroupResource{Group: "gateway.networking.k8s.io", Resource: "backendtlspolicies"}, "")
)

// runPruneRulesCase drives the prune for one row and checks its calls,
// its error text, and which objects stay and which go.
func runPruneRulesCase(t *testing.T, tc pruneRulesCase) {
	t.Helper()
	var objects []client.Object
	for _, name := range tc.slices {
		objects = append(objects, pruneTestSlice(name))
	}
	for _, name := range tc.policies {
		objects = append(objects, pruneTestPolicy(name))
	}
	var log pruneCallLog
	c := pruneTestClient(t, &log, objects, tc.listSlicesErr, tc.listPoliciesErr, tc.deleteSlicesErr, tc.deletePoliciesErr)
	p := NewGatewayAPIPublisher(c, baseConfig())
	ctx := context.Background()
	sourceKey := types.NamespacedName{Namespace: "prod", Name: "svc"}
	var err error
	if tc.invokeDeleteAll {
		err = p.deleteGatewayBackendResourcesForSource(ctx, "prod", sourceKey)
	} else {
		err = p.pruneGatewayBackendResourcesForSource(ctx, "prod", sourceKey, pruneNameSet(tc.desiredSlices), pruneNameSet(tc.desiredPolicies))
	}
	if tc.wantErr == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, tc.wantErr)
	}
	assert.Equal(t, tc.wantCalls, log.calls)
	for _, name := range tc.wantGoneSlices {
		assert.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Namespace: "prod", Name: name}, &discoveryv1.EndpointSlice{})), "slice %s is gone", name)
	}
	for _, name := range tc.wantKeptSlices {
		assert.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: "prod", Name: name}, &discoveryv1.EndpointSlice{}), "slice %s is kept", name)
	}
	for _, name := range tc.wantGonePolicies {
		assert.True(t, apierrors.IsNotFound(c.Get(ctx, types.NamespacedName{Namespace: "prod", Name: name}, &gatewayapiv1.BackendTLSPolicy{})), "policy %s is gone", name)
	}
	for _, name := range tc.wantKeptPolicies {
		assert.NoError(t, c.Get(ctx, types.NamespacedName{Namespace: "prod", Name: name}, &gatewayapiv1.BackendTLSPolicy{}), "policy %s is kept", name)
	}
}

// TestPruneGatewayBackendResourcesForSource_KeepAndDelete holds which names
// stay and which go when every read and delete works.
func TestPruneGatewayBackendResourcesForSource_KeepAndDelete(t *testing.T) {
	for _, tc := range []pruneRulesCase{
		{
			// The desired names sort before the stale ones, so the prune
			// meets a kept object first and must still delete what follows.
			name:            "stale names go, desired names stay",
			slices:          []string{"zz-drop-slice", "aa-keep-slice"},
			policies:        []string{"zz-drop-policy", "aa-keep-policy"},
			desiredSlices:   []string{"aa-keep-slice"},
			desiredPolicies: []string{"aa-keep-policy"},
			wantCalls: []string{
				"list slices", "delete slice zz-drop-slice",
				"list policies", "delete policy zz-drop-policy",
			},
			wantGoneSlices:   []string{"zz-drop-slice"},
			wantKeptSlices:   []string{"aa-keep-slice"},
			wantGonePolicies: []string{"zz-drop-policy"},
			wantKeptPolicies: []string{"aa-keep-policy"},
		},
		{
			name:             "nothing stale deletes nothing",
			slices:           []string{"keep-slice"},
			policies:         []string{"keep-policy"},
			desiredSlices:    []string{"keep-slice"},
			desiredPolicies:  []string{"keep-policy"},
			wantCalls:        []string{"list slices", "list policies"},
			wantKeptSlices:   []string{"keep-slice"},
			wantKeptPolicies: []string{"keep-policy"},
		},
		{
			name:           "every stale slice is deleted",
			slices:         []string{"drop-a", "drop-b"},
			wantCalls:      []string{"list slices", "delete slice drop-a", "delete slice drop-b", "list policies"},
			wantGoneSlices: []string{"drop-a", "drop-b"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) { runPruneRulesCase(t, tc) })
	}
}

// TestPruneGatewayBackendResourcesForSource_ReadFailures holds the prune
// when a read fails: the other kind is still attempted, an uninstalled
// policy kind reads as empty, and joined errors name slices first.
func TestPruneGatewayBackendResourcesForSource_ReadFailures(t *testing.T) {
	for _, tc := range []pruneRulesCase{
		{
			name:             "a failed slice read still prunes policies",
			slices:           []string{"drop-slice"},
			policies:         []string{"drop-policy"},
			listSlicesErr:    pruneSliceListErr,
			wantCalls:        []string{"list slices", "list policies", "delete policy drop-policy"},
			wantErr:          "list global backend EndpointSlices for prod/svc: slice list broke",
			wantKeptSlices:   []string{"drop-slice"},
			wantGonePolicies: []string{"drop-policy"},
		},
		{
			name:            "a failed policy read keeps earlier slice deletions",
			slices:          []string{"drop-slice"},
			policies:        []string{"drop-policy"},
			listPoliciesErr: prunePolicyListErr,
			wantCalls: []string{
				"list slices", "delete slice drop-slice", "list policies",
			},
			wantErr:          "list global BackendTLSPolicies for prod/svc: policy list broke",
			wantGoneSlices:   []string{"drop-slice"},
			wantKeptPolicies: []string{"drop-policy"},
		},
		{
			name:            "both failed reads join with the slice error first",
			slices:          []string{"drop-slice"},
			policies:        []string{"drop-policy"},
			listSlicesErr:   pruneSliceListErr,
			listPoliciesErr: prunePolicyListErr,
			wantCalls:       []string{"list slices", "list policies"},
			wantErr: "list global backend EndpointSlices for prod/svc: slice list broke\n" +
				"list global BackendTLSPolicies for prod/svc: policy list broke",
			wantKeptSlices:   []string{"drop-slice"},
			wantKeptPolicies: []string{"drop-policy"},
		},
		{
			name:            "an uninstalled policy kind reads as empty",
			slices:          []string{"drop-slice"},
			listPoliciesErr: pruneNoPolicyKind,
			wantCalls: []string{
				"list slices", "delete slice drop-slice", "list policies",
			},
			wantGoneSlices: []string{"drop-slice"},
		},
		{
			name:            "a missing policy list reads as empty",
			slices:          []string{"drop-slice"},
			listPoliciesErr: prunePolicyListGone,
			wantCalls: []string{
				"list slices", "delete slice drop-slice", "list policies",
			},
			wantGoneSlices: []string{"drop-slice"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) { runPruneRulesCase(t, tc) })
	}
}

// TestPruneGatewayBackendResourcesForSource_DeleteFailures holds the prune
// when a deletion fails: the other kind is still attempted and the error
// names the object that could not be deleted.
func TestPruneGatewayBackendResourcesForSource_DeleteFailures(t *testing.T) {
	for _, tc := range []pruneRulesCase{
		{
			name:             "a failed slice deletion still attempts policy deletion",
			slices:           []string{"drop-slice"},
			policies:         []string{"drop-policy"},
			deleteSlicesErr:  pruneSliceDeleteErr,
			wantCalls:        []string{"list slices", "delete slice drop-slice", "list policies", "delete policy drop-policy"},
			wantErr:          "delete stale global backend EndpointSlice prod/drop-slice: slice delete broke",
			wantKeptSlices:   []string{"drop-slice"},
			wantGonePolicies: []string{"drop-policy"},
		},
		{
			name:              "a failed policy deletion reports the wrapped error",
			slices:            []string{"keep-slice"},
			policies:          []string{"drop-policy"},
			desiredSlices:     []string{"keep-slice"},
			deletePoliciesErr: prunePolicyDeleteErr,
			wantCalls:         []string{"list slices", "list policies", "delete policy drop-policy"},
			wantErr:           "delete stale global BackendTLSPolicy prod/drop-policy: policy delete broke",
			wantKeptSlices:    []string{"keep-slice"},
			wantKeptPolicies:  []string{"drop-policy"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) { runPruneRulesCase(t, tc) })
	}
}

// TestPruneGatewayBackendResourcesForSource_DeletePath holds the teardown
// caller: with no desired names every observed object is deleted.
func TestPruneGatewayBackendResourcesForSource_DeletePath(t *testing.T) {
	for _, tc := range []pruneRulesCase{
		{
			name:             "the delete path removes every observed object",
			invokeDeleteAll:  true,
			slices:           []string{"gone-slice"},
			policies:         []string{"gone-policy"},
			wantCalls:        []string{"list slices", "delete slice gone-slice", "list policies", "delete policy gone-policy"},
			wantGoneSlices:   []string{"gone-slice"},
			wantGonePolicies: []string{"gone-policy"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) { runPruneRulesCase(t, tc) })
	}
}

// TestPruneGatewayBackendResourcesForSource_BothKindsFail checks the prune's
// failure order: both kinds are read, deletions are attempted after a
// failure, and the joined errors name the slice failure first.
func TestPruneGatewayBackendResourcesForSource_BothKindsFail(t *testing.T) {
	for _, tc := range []struct {
		name              string
		listSlicesErr     error
		listPoliciesErr   error
		deleteSlicesErr   error
		deletePoliciesErr error
		wantDeletes       []string
		wantErr           string
	}{
		{
			name:              "both deletions fail",
			deleteSlicesErr:   errors.New("slice delete broke"),
			deletePoliciesErr: errors.New("policy delete broke"),
			wantDeletes:       []string{"delete slice drop-slice", "delete policy drop-policy"},
			wantErr: "delete stale global backend EndpointSlice prod/drop-slice: slice delete broke\n" +
				"delete stale global BackendTLSPolicy prod/drop-policy: policy delete broke",
		},
		{
			name:              "a failed slice read still attempts policy deletion",
			listSlicesErr:     errors.New("slice list broke"),
			deletePoliciesErr: errors.New("policy delete broke"),
			wantDeletes:       []string{"delete policy drop-policy"},
			wantErr: "list global backend EndpointSlices for prod/svc: slice list broke\n" +
				"delete stale global BackendTLSPolicy prod/drop-policy: policy delete broke",
		},
		{
			name:            "a failed slice deletion still reads policies",
			deleteSlicesErr: errors.New("slice delete broke"),
			listPoliciesErr: errors.New("policy list broke"),
			wantDeletes:     []string{"delete slice drop-slice"},
			wantErr: "delete stale global backend EndpointSlice prod/drop-slice: slice delete broke\n" +
				"list global BackendTLSPolicies for prod/svc: policy list broke",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []client.Object{pruneTestSlice("drop-slice"), pruneTestPolicy("drop-policy")}
			var log pruneCallLog
			c := pruneTestClient(t, &log, objects, tc.listSlicesErr, tc.listPoliciesErr, tc.deleteSlicesErr, tc.deletePoliciesErr)
			p := NewGatewayAPIPublisher(c, baseConfig())
			err := p.pruneGatewayBackendResourcesForSource(context.Background(), "prod",
				types.NamespacedName{Namespace: "prod", Name: "svc"},
				map[string]struct{}{}, map[string]struct{}{})
			require.EqualError(t, err, tc.wantErr)
			assert.Contains(t, log.calls, "list slices", "slices are read")
			assert.Contains(t, log.calls, "list policies", "policies are read after a slice failure")
			assert.Less(t, slices.Index(log.calls, "list slices"), slices.Index(log.calls, "list policies"),
				"slices are read before policies")
			for _, wantDelete := range tc.wantDeletes {
				assert.Contains(t, log.calls, wantDelete, "deletion is attempted after a failure")
			}
		})
	}
}
