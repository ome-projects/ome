package pernode

import (
	"context"
	"fmt"
	"testing"

	"github.com/go-logr/logr"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/basemodel/shared"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReconcileStatusFromConfigMaps_Lock(t *testing.T) {
	t.Run("a report without configuration writes status and never writes spec", checkReportWithoutConfigSkipsSpecWrite)
	t.Run("a replaced model identity stops the pass with an error", checkReplacedIdentityStopsPass)
	t.Run("an unchanged status performs no status write", checkUnchangedStatusWritesNothing)
	t.Run("a failed fill on one report does not stop the next report", checkFailedFillDoesNotStopNextReport)
	t.Run("a status conflict followed by a failed report read returns the read error", checkConflictThenFailedRereadReturnsReadError)
	t.Run("an object that is not a model returns an unsupported type error", checkUnsupportedTypeReturnsError)
	t.Run("a failed initial report read returns the error and writes nothing", checkFailedInitialReadWritesNothing)
}

func checkReportWithoutConfigSkipsSpecWrite(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj, node := restorationModel(false), restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), ArtifactRehydrationID: "restore-001", Status: shared.ModelStatusReady}
	live := restorationClient(t, obj, node, restorationReport(t, obj, node, entry))
	modelReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(obj)
	specWrites := fakeclient.CountingVerb(fakeclient.Update)
	statusWrites := fakeclient.CountingVerb(fakeclient.StatusUpdate)
	c := fakeclient.Wrap(t, live.(client.WithWatch), modelReads, specWrites, statusWrites)
	require.NoError(t, ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel"))
	require.Zero(t, specWrites.Count(), "a report without configuration must not write the spec")
	require.Equal(t, 1, modelReads.Count(), "a skipped report must not re-read the model for a fill")
	require.Equal(t, 1, statusWrites.Count(), "the status must be written once")
	require.NoError(t, live.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	_, status, err := shared.ModelSpecAndStatus(obj)
	require.NoError(t, err)
	require.Equal(t, v1beta1.LifeCycleStateReady, status.State)
	require.NotNil(t, status.Rehydration)
	require.Equal(t, "restore-001", status.Rehydration.CompletedRequestID)
}

func checkReplacedIdentityStopsPass(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj, node := restorationModel(false), restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), ArtifactRehydrationID: "restore-001", Status: shared.ModelStatusReady, Config: &shared.ModelConfig{ModelType: "model-type"}}
	stored := restorationModel(false)
	stored.SetUID("replacement")
	live := restorationClient(t, stored, node, restorationReport(t, stored, node, entry))
	writes := fakeclient.CountingWrites()
	c := fakeclient.Wrap(t, live.(client.WithWatch), writes)
	err := ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel")
	require.ErrorContains(t, err, "identity changed during reconciliation")
	require.Zero(t, writes.Count(), "a replaced model must receive no writes")
}

func checkUnchangedStatusWritesNothing(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj, node := restorationModel(false), restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), ArtifactRehydrationID: "restore-001", Status: shared.ModelStatusReady, Config: &shared.ModelConfig{ModelType: "model-type"}}
	live := restorationClient(t, obj, node, restorationReport(t, obj, node, entry))
	require.NoError(t, ReconcileStatusFromConfigMaps(ctx, live, live, logr.Discard(), obj, false, "BaseModel"))
	writes := fakeclient.CountingWrites()
	c := fakeclient.Wrap(t, live.(client.WithWatch), writes)
	require.NoError(t, live.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	require.NoError(t, ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel"))
	require.Zero(t, writes.Count(), "an unchanged model must receive no writes")
}

func checkFailedFillDoesNotStopNextReport(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj := restorationModel(false)
	first, second := restorationNode("node-a"), restorationNode("node-b")
	firstEntry := shared.ModelEntry{ModelUID: obj.GetUID(), Status: shared.ModelStatusReady, Config: &shared.ModelConfig{ModelType: "first-type"}}
	secondEntry := shared.ModelEntry{ModelUID: obj.GetUID(), Status: shared.ModelStatusReady, Config: &shared.ModelConfig{ModelArchitecture: "second-architecture"}}
	live := restorationClient(t, obj, first, second,
		restorationReport(t, obj, first, firstEntry), restorationReport(t, obj, second, secondEntry))
	updates := 0
	c := interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			updates++
			if updates == 1 {
				return apierrors.NewForbidden(schema.GroupResource{Resource: "basemodels"}, obj.GetName(), fmt.Errorf("first fill rejected"))
			}
			return c.Update(ctx, obj, opts...)
		},
		SubResourceUpdate: func(ctx context.Context, next client.Client, name string, model client.Object, options ...client.SubResourceUpdateOption) error {
			stored := &v1beta1.BaseModel{}
			require.NoError(t, next.Get(ctx, client.ObjectKeyFromObject(model), stored))
			require.Equal(t, &secondEntry.Config.ModelArchitecture, stored.Spec.ModelArchitecture,
				"the second node's configuration must be stored before Ready is published")
			return next.SubResource(name).Update(ctx, model, options...)
		},
	})
	require.NoError(t, ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel"))
	require.NoError(t, live.Get(ctx, client.ObjectKeyFromObject(obj), obj))
	spec, status, err := shared.ModelSpecAndStatus(obj)
	require.NoError(t, err)
	require.Nil(t, spec.ModelType, "the rejected fill must not land")
	require.NotNil(t, spec.ModelArchitecture)
	require.Equal(t, "second-architecture", *spec.ModelArchitecture)
	require.Equal(t, v1beta1.LifeCycleStateReady, status.State)
}

func checkConflictThenFailedRereadReturnsReadError(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj, node := restorationModel(false), restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), Status: shared.ModelStatusReady}
	live := restorationClient(t, obj, node, restorationReport(t, obj, node, entry))
	conflicted, lists := false, 0
	c := interceptor.NewClient(live.(client.WithWatch), interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, current client.Object, opts ...client.SubResourceUpdateOption) error {
			if !conflicted {
				conflicted = true
				return apierrors.NewConflict(schema.GroupResource{Resource: "basemodels"}, obj.GetName(), fmt.Errorf("status changed"))
			}
			return c.SubResource(sub).Update(ctx, current, opts...)
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, reports := list.(*corev1.ConfigMapList); reports {
				lists++
				if lists == 2 {
					return apierrors.NewServiceUnavailable("report store unavailable")
				}
			}
			return c.List(ctx, list, opts...)
		},
	})
	err := ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel")
	require.ErrorContains(t, err, "report store unavailable")
	require.True(t, conflicted)
	require.Equal(t, 2, lists)
}

func checkUnsupportedTypeReturnsError(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "model", Namespace: "default", UID: "model-uid"}}
	node := restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), Status: shared.ModelStatusReady, Config: &shared.ModelConfig{ModelType: "model-type"}}
	live := restorationClient(t, obj, node, restorationReport(t, obj, node, entry))
	err := ReconcileStatusFromConfigMaps(ctx, live, live, logr.Discard(), obj, false, "BaseModel")
	require.ErrorContains(t, err, "unsupported model type")
}

func checkFailedInitialReadWritesNothing(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	obj, node := restorationModel(false), restorationNode("node-a")
	entry := shared.ModelEntry{ModelUID: obj.GetUID(), Status: shared.ModelStatusReady}
	live := restorationClient(t, obj, node, restorationReport(t, obj, node, entry))
	writes := fakeclient.CountingWrites()
	readFailure := fakeclient.FailingVerb(fakeclient.List, fakeclient.EveryCall,
		apierrors.NewServiceUnavailable("report store unavailable")).OnKind(&corev1.ConfigMapList{})
	c := fakeclient.Wrap(t, live.(client.WithWatch), writes, readFailure)
	err := ReconcileStatusFromConfigMaps(ctx, c, live, logr.Discard(), obj, false, "BaseModel")
	require.ErrorContains(t, err, "report store unavailable")
	require.Zero(t, writes.Count())
}
