package inferenceservice

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	knapis "knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/status"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestFinalFlushKeepsTheWaitingDecodersMessage(t *testing.T) {
	for _, tc := range []struct {
		name        string
		gap         time.Duration
		staleRouter bool
	}{
		{"same second", 0, false},
		{"one second apart", time.Second, false},
		{"cached router is still starting", time.Second, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			service, objects, modes := serviceWithWaitingSides(tc.gap)
			writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
			store := fakeclient.New(t, fakeclient.WithObjects(objects...),
				fakeclient.WithStatusSubresource(service, &v1beta1.InferenceReplica{}), writes)
			key := client.ObjectKeyFromObject(service)
			working := &v1beta1.InferenceService{}
			require.NoError(t, store.Get(ctx, key, working))
			if tc.staleRouter {
				router := working.Status.Components[v1beta1.RouterComponent].Lifecycle
				router.ReadyReplicas, router.ServingReplicas = 1, 1
				working.Status.SetCondition(v1beta1.RouterReady, &knapis.Condition{
					Status: corev1.ConditionFalse, Reason: "InsufficientAvailable", Message: "1/2 Instances serving, need 2",
				})
			}
			base := canary.NewBase(working)
			require.NoError(t, irprojector.AggregateIRStatus(ctx, store, store, working, modes))
			before := writes.Count()
			reconciler := &InferenceServiceReconciler{Client: store, APIReader: store}
			require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
			require.NoError(t, store.Get(ctx, key, service))
			ready := service.Status.GetCondition(knapis.ConditionReady)
			require.NotNil(t, ready)
			t.Logf("final flush wrote %d times and reported %q", writes.Count()-before, ready.Message)
			require.Equal(t, "2/3 Instances serving, need 3", ready.Message)
			require.Equal(t, before, writes.Count())
		})
	}
}

func serviceWithWaitingSides(gap time.Duration) (*v1beta1.InferenceService, []client.Object, map[v1beta1.ComponentType]constants.DeploymentModeType) {
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "service", Namespace: "default", Generation: 1},
		Spec: v1beta1.InferenceServiceSpec{
			Engine:  &v1beta1.EngineSpec{},
			Decoder: &v1beta1.DecoderSpec{},
			Router:  &v1beta1.RouterSpec{},
		},
	}
	service.Status.Components = make(map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec)
	service.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{Status: corev1.ConditionTrue})
	objects := []client.Object{service}
	modes := make(map[v1beta1.ComponentType]constants.DeploymentModeType)
	for _, role := range v1beta1.ServiceRoles(&service.Spec).Declared() {
		total, serving := int32(3), int32(2)
		switch role.Type {
		case v1beta1.EngineComponent:
			serving = 1
		case v1beta1.RouterComponent:
			total = 2
		}
		minimum := int(total)
		role.Extension.MinReplicas = &minimum
		replica := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{
				Name:        irprojector.InferenceReplicaName(service.Name, role.Type),
				Namespace:   service.Namespace,
				Generation:  1,
				Annotations: map[string]string{constants.InferenceReplicaParentGenerationAnnotationKey: "1"},
			},
			Spec: v1beta1.InferenceReplicaSpec{
				Component: role.Type,
				Replicas:  &total,
				ParentRef: &v1beta1.ParentReference{Name: service.Name},
			},
			Status: v1beta1.InferenceReplicaStatus{
				ObservedGeneration: 1,
				Replicas:           total,
				ReadyReplicas:      serving,
				ServingReplicas:    serving,
				AvailableReplicas:  serving,
			},
		}
		summary := irprojector.IRStatusToComponentStatus(replica, nil)
		service.Status.Components[role.Type] = v1beta1.ComponentStatusSpec{Lifecycle: summary}
		condition := status.TopLevelComponentReadyFromLifecycle(role.Type, summary, nil, &total)
		service.Status.SetCondition(condition.Type, condition)
		objects = append(objects, replica)
		modes[role.Type] = constants.OMENative
	}
	service.Status.SetCondition(v1beta1.DecoderReady, service.Status.GetCondition(v1beta1.DecoderReady))
	for i := range service.Status.Conditions {
		at := time.Unix(100, 0).UTC()
		if service.Status.Conditions[i].Type == v1beta1.EngineReady {
			at = at.Add(gap)
		}
		service.Status.Conditions[i].LastTransitionTime = knapis.VolatileTime{Inner: metav1.NewTime(at)}
	}
	return service, objects, modes
}

func TestFinalFlushWithOnlyTheRouterInCache(t *testing.T) {
	for _, tc := range []struct {
		name        string
		change      knapis.ConditionType
		detail      string
		wantMessage string
		wantWrites  int
		cacheBehind bool
	}{
		{"cached prefill message", "", "", "2/3 Instances serving, need 3", 0, false},
		{"new advisory condition", v1beta1.OverlaysReady, "An overlay is unavailable", "2/3 Instances serving, need 3", 1, false},
		{"new ingress failure", v1beta1.IngressReady, "The route is starting", "The route is starting", 1, false},
		{"new advisory while the cache is behind", v1beta1.OverlaysReady, "An overlay is unavailable", "2/3 Instances serving, need 3", 1, true},
		{"new ingress failure while the cache is behind", v1beta1.IngressReady, "The route is starting", "The route is starting", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			service, modes, store, writes := newRouterOnlyStore(t)
			key := client.ObjectKeyFromObject(service)
			working := &v1beta1.InferenceService{}
			require.NoError(t, store.Get(ctx, key, working))
			cache := store
			if tc.cacheBehind {
				cache = fakeclient.Wrap(t, store, fakeclient.StaleRead(working.DeepCopy()))
			}
			base := canary.NewBase(working)
			live := working.DeepCopy()
			live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
			require.NoError(t, store.Status().Update(ctx, live))
			require.Equal(t, "1/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
			require.Equal(t, "2/3 Instances serving, need 3", live.Status.GetCondition(knapis.ConditionReady).Message)
			if tc.change != "" {
				working.Status.SetCondition(tc.change, &knapis.Condition{
					Status: corev1.ConditionFalse, Reason: "Pending", Message: tc.detail,
				})
			}
			before := writes.Count()
			require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
			require.Equal(t, before, writes.Count())
			reconciler := &InferenceServiceReconciler{Client: cache, APIReader: store}
			require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
			require.NoError(t, store.Get(ctx, key, live))
			require.Equal(t, tc.wantMessage, live.Status.GetCondition(knapis.ConditionReady).Message)
			require.Equal(t, tc.wantWrites, writes.Count()-before)
			if tc.change != "" {
				require.Equal(t, tc.detail, live.Status.GetCondition(tc.change).Message)
			}
		})
	}
}

func newRouterOnlyStore(t *testing.T) (*v1beta1.InferenceService, map[v1beta1.ComponentType]constants.DeploymentModeType, client.WithWatch, *fakeclient.Calls) {
	t.Helper()
	service, objects, modes := serviceWithWaitingSides(time.Second)
	service.Status.SetCondition(v1beta1.EngineReady, service.Status.GetCondition(v1beta1.EngineReady))
	objects = slices.DeleteFunc(objects, func(object client.Object) bool {
		replica, ok := object.(*v1beta1.InferenceReplica)
		return ok && replica.Spec.Component != v1beta1.RouterComponent
	})
	writes := fakeclient.CountingVerb(fakeclient.StatusUpdate).OnKind(service)
	store := fakeclient.New(t, fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(service, &v1beta1.InferenceReplica{}), writes)
	return service, modes, store, writes
}

func TestFinalFlushAfterTheRouterReadsANewerService(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update knapis.ConditionType
	}{
		{"the cache still has the first message", ""},
		{"the route fails before the final write", v1beta1.IngressReady},
		{"the API reports prefill again", v1beta1.EngineReady},
	} {
		t.Run(tc.name, func(t *testing.T) {
			checkFinalRouterStatus(t, routerCacheRead{condition: tc.update})
		})
	}
}

func TestFinalFlushWhenTheServiceCacheAdvances(t *testing.T) {
	t.Run("the cache reports the route failure", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesLastUpdate: true})
	})
	t.Run("the cache reports prefill again", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.EngineReady, includesLastUpdate: true})
	})
	t.Run("the cache reports decoder while the API reports the route failure", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesDecoder: true})
	})
	t.Run("the cache includes a warning already published by this pass", func(t *testing.T) {
		checkFinalRouterStatus(t, routerCacheRead{condition: v1beta1.IngressReady, includesWarning: true})
	})
}

func TestFinalFlushAfterEarlierStatusWrites(t *testing.T) {
	for _, timing := range []struct {
		name string
		read routerCacheRead
	}{
		{"the cache has the first service version", routerCacheRead{cacheAtStart: true}},
		{"the cache has the earlier write", routerCacheRead{}},
		{"the cache reports the decoder count", routerCacheRead{includesDecoder: true}},
		{"the cache reports the route failure", routerCacheRead{includesLastUpdate: true}},
	} {
		t.Run("warning/"+timing.name, func(t *testing.T) {
			read := timing.read
			read.condition, read.includesWarning = v1beta1.IngressReady, true
			checkFinalRouterStatus(t, read)
		})
		t.Run("rollout/"+timing.name, func(t *testing.T) {
			read := timing.read
			read.condition, read.savedRun = v1beta1.IngressReady, true
			checkFinalRouterStatus(t, read)
		})
	}
}

type routerCacheRead struct {
	cacheAtStart       bool
	condition          knapis.ConditionType
	includesWarning    bool
	savedRun           bool
	includesDecoder    bool
	includesLastUpdate bool
}

func checkFinalRouterStatus(t *testing.T, read routerCacheRead) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	observed := working.DeepCopy()
	cache := fakeclient.Wrap(t, store, fakeclient.StaleRead(observed))
	base := canary.NewBase(working)
	live := read.saveEarlierStatus(t, ctx, store, working, base)
	if !read.cacheAtStart {
		live.DeepCopyInto(observed)
	}
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))
	before := writes.Count()
	require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
	require.Equal(t, before, writes.Count())
	require.Equal(t, "2/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
	if read.includesDecoder {
		live.DeepCopyInto(observed)
	}
	switch read.condition {
	case v1beta1.IngressReady:
		live.Status.SetCondition(read.condition, &knapis.Condition{
			Status: corev1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting",
		})
	case v1beta1.EngineReady:
		live.Status.SetCondition(read.condition, live.Status.GetCondition(read.condition))
	}
	if read.condition != "" {
		require.NoError(t, store.Status().Update(ctx, live))
	}
	if read.includesLastUpdate {
		live.DeepCopyInto(observed)
	}
	want := live.Status.DeepCopy()
	before = writes.Count()
	r := &InferenceServiceReconciler{Client: cache, APIReader: store}
	require.NoError(t, r.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, before, writes.Count())
	require.Equal(t, want.Conditions, live.Status.Conditions)
	require.Equal(t, live.Status.Conditions, working.Status.Conditions)
	require.Equal(t, want.Rollout, live.Status.Rollout)
	require.Equal(t, live.Status.Rollout, working.Status.Rollout)
}

func (read routerCacheRead) saveEarlierStatus(t *testing.T, ctx context.Context, store client.Client, working *v1beta1.InferenceService, base *canary.Base) *v1beta1.InferenceService {
	t.Helper()
	if read.includesWarning {
		working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
			Status: corev1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
		})
		require.NoError(t, store.Status().Update(ctx, working))
	}
	if !read.savedRun {
		return working.DeepCopy()
	}
	working.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{RunID: "run-a"}}
	reconciler := &InferenceServiceReconciler{Client: store, APIReader: store}
	require.NoError(t, reconciler.FlushRunBoundary(working, constants.OMENative, base))
	live := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(working), live))
	require.NotNil(t, live.Status.Rollout)
	require.NotNil(t, live.Status.Rollout.ActiveRun)
	require.Equal(t, "run-a", live.Status.Rollout.ActiveRun.RunID)
	return live
}

func TestFinalFlushWritesANewAddressAfterSavingTheRun(t *testing.T) {
	for _, tc := range []struct {
		name string
		read addressWriteRead
	}{
		{"the route stays healthy", addressWriteRead{}},
		{"the decoder count stays the same while the route fails", addressWriteRead{routeFails: true, decoderAtStart: true}},
		{"the decoder count stays the same and the cache misses the route failure", addressWriteRead{routeFails: true, decoderAtStart: true, cacheBehind: true}},
		{"the API and cache report the route failure", addressWriteRead{routeFails: true}},
		{"only the API reports the route failure", addressWriteRead{routeFails: true, cacheBehind: true}},
		{"the run saved a warning that the API cleared", addressWriteRead{routeFails: true, warningBeforeRun: true}},
		{"the cache saw a warning that the API cleared", addressWriteRead{routeFails: true, cacheBehind: true, warningAfterRun: true}},
	} {
		t.Run(tc.name, func(t *testing.T) { tc.read.checkAddressAfterSavingTheRun(t) })
	}
}

type addressWriteRead struct {
	routeFails       bool
	cacheBehind      bool
	warningBeforeRun bool
	warningAfterRun  bool
	decoderAtStart   bool
}

func (tc addressWriteRead) checkAddressAfterSavingTheRun(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	if tc.decoderAtStart {
		working.Status.SetCondition(v1beta1.DecoderReady, working.Status.GetCondition(v1beta1.DecoderReady))
		require.NoError(t, store.Status().Update(ctx, working))
	}
	base := canary.NewBase(working)
	read := routerCacheRead{savedRun: true, includesWarning: tc.warningBeforeRun}
	live := read.saveEarlierStatus(t, ctx, store, working, base)
	if tc.warningAfterRun {
		live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
			Status: corev1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
		})
		require.NoError(t, store.Status().Update(ctx, live))
		live.DeepCopyInto(working)
	}
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))

	address := &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.URL = address
	before := writes.Count()
	require.NoError(t, irprojector.AggregateIRStatus(ctx, store, store, working, modes))
	require.Equal(t, before, writes.Count())
	require.Equal(t, "2/3 Instances serving, need 3", working.Status.GetCondition(knapis.ConditionReady).Message)
	require.Nil(t, live.Status.URL)
	cache := store
	if tc.cacheBehind {
		cache = fakeclient.Wrap(t, store, fakeclient.StaleRead(live.DeepCopy()))
	}
	if tc.warningBeforeRun || tc.warningAfterRun {
		live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: corev1.ConditionTrue})
	}
	if tc.routeFails {
		live.Status.SetCondition(v1beta1.IngressReady, &knapis.Condition{
			Status: corev1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting",
		})
		require.NoError(t, store.Status().Update(ctx, live))
	}
	want := live.Status.Conditions.DeepCopy()
	before = writes.Count()
	reconciler := &InferenceServiceReconciler{Client: cache, APIReader: store}
	require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, address, live.Status.URL)
	require.Equal(t, before+1, writes.Count())
	require.Equal(t, address, working.Status.URL)
	require.Equal(t, want, live.Status.Conditions)
	require.Equal(t, want, working.Status.Conditions)
}

func TestAddressRetryKeepsAWarningTheAPICleared(t *testing.T) {
	addressRetryCase{firstWarning: "An overlay is unavailable"}.check(t)
}

func TestAddressRetryKeepsConditionsFromTheNewerRead(t *testing.T) {
	t.Run("the first read names a different overlay", func(t *testing.T) {
		addressRetryCase{firstWarning: "Another overlay is unavailable"}.check(t)
	})
	t.Run("another writer reports the same route failure one second later", func(t *testing.T) {
		addressRetryCase{firstWarning: "An overlay is unavailable", routeGap: time.Second}.check(t)
	})
}

type addressRetryCase struct {
	firstWarning string
	routeGap     time.Duration
}

func (tc addressRetryCase) check(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	service, modes, store, writes := newRouterOnlyStore(t)
	key := client.ObjectKeyFromObject(service)
	working := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, key, working))
	base := canary.NewBase(working)
	live := (routerCacheRead{savedRun: true}).saveEarlierStatus(t, ctx, store, working, base)
	live.Status.SetCondition(v1beta1.DecoderReady, live.Status.GetCondition(v1beta1.DecoderReady))
	require.NoError(t, store.Status().Update(ctx, live))
	cache := fakeclient.Wrap(t, store, fakeclient.StaleRead(live.DeepCopy()))

	address := &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.URL = address
	working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: corev1.ConditionFalse, Reason: "Pending", Message: "An overlay is unavailable",
	})
	route := &knapis.Condition{Status: corev1.ConditionFalse, Reason: "RoutePending", Message: "The route is starting"}
	if tc.routeGap != 0 {
		working.Status.SetCondition(v1beta1.IngressReady, route)
	}
	require.NoError(t, irprojector.AggregateIRStatus(ctx, cache, store, working, modes))
	live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: corev1.ConditionFalse, Reason: "Pending", Message: tc.firstWarning,
	})
	require.NoError(t, store.Status().Update(ctx, live))

	reads := 0
	want := live.Status.Conditions.DeepCopy()
	api := fakeclient.Wrap(t, store, fakeclient.EditedRead(func(first *v1beta1.InferenceService) {
		reads++
		if reads == 1 {
			require.Equal(t, corev1.ConditionFalse, first.Status.GetCondition(v1beta1.OverlaysReady).Status)
			require.Equal(t, tc.firstWarning, first.Status.GetCondition(v1beta1.OverlaysReady).Message)
			changed := first.DeepCopy()
			changed.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: corev1.ConditionTrue})
			changed.Status.SetCondition(v1beta1.IngressReady, route)
			tc.setRouteTimes(changed, working)
			require.NoError(t, store.Status().Update(ctx, changed))
			want = changed.Status.Conditions.DeepCopy()
		}
	}))
	before := writes.Count()
	reconciler := &InferenceServiceReconciler{Client: cache, APIReader: api}
	require.NoError(t, reconciler.FlushStatusThenConsume(ctx, working, constants.OMENative, nil, base))
	require.NoError(t, store.Get(ctx, key, live))
	require.Equal(t, 2, reads)
	require.Equal(t, before+3, writes.Count())
	require.Equal(t, address, live.Status.URL)
	require.Equal(t, address, working.Status.URL)
	require.Equal(t, want, live.Status.Conditions)
	require.Equal(t, want, working.Status.Conditions)
}

func (tc addressRetryCase) setRouteTimes(changed, working *v1beta1.InferenceService) {
	if tc.routeGap == 0 {
		return
	}
	at := working.Status.GetCondition(v1beta1.IngressReady).LastTransitionTime.Inner.Add(tc.routeGap)
	for i := range changed.Status.Conditions {
		c := &changed.Status.Conditions[i]
		if c.Type == v1beta1.IngressReady || c.Type == knapis.ConditionReady {
			c.LastTransitionTime.Inner = metav1.NewTime(at)
		}
	}
}

func TestAddressRetryAfterReadingTheStartingServiceVersion(t *testing.T) {
	service, _, _ := serviceWithWaitingSides(0)
	service.ResourceVersion = "1"
	service.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: corev1.ConditionFalse, Reason: "OverlaysSkipped", Message: "Overlay A is unavailable",
	})
	working := service.DeepCopy()
	working.Status.URL = &knapis.URL{Scheme: "https", Host: "service.example.com"}
	working.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{
		Status: corev1.ConditionFalse, Reason: "OverlaysSkipped", Message: "Overlay B is unavailable",
	})
	working.Status.SetCondition(v1beta1.RuntimeReady, &knapis.Condition{Status: corev1.ConditionTrue})
	merge := canary.NewBase(service).WaitingStatusForWrite(service, working)
	require.NotNil(t, merge)
	require.Nil(t, merge(service))

	live := service.DeepCopy()
	live.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: corev1.ConditionTrue, Reason: "AllOverlaysMounted"})
	for _, version := range []string{"2", "3"} {
		live.ResourceVersion = version
		merged := merge(live)
		require.NotNil(t, merged)
		condition := merged.GetCondition(v1beta1.OverlaysReady)
		require.True(t, condition.IsTrue())
		require.Equal(t, "AllOverlaysMounted", condition.Reason)
		require.Empty(t, condition.Message)
		require.True(t, merged.GetCondition(v1beta1.RuntimeReady).IsTrue())
		require.Equal(t, working.Status.URL, merged.URL)
	}
}

func TestAddressRetryKeepsANewConditionWhileRemovingAnother(t *testing.T) {
	service, _, _ := serviceWithWaitingSides(0)
	service.ResourceVersion = "1"
	service.Status.SetCondition(v1beta1.OverlaysReady, &knapis.Condition{Status: corev1.ConditionFalse, Reason: "OverlaysSkipped"})
	working := service.DeepCopy()
	working.Status.RemoveCondition(v1beta1.OverlaysReady)
	working.Status.URL = &knapis.URL{Scheme: "https", Host: "service.example.com"}
	merge := canary.NewBase(service).WaitingStatusForWrite(service, working)
	require.NotNil(t, merge)

	first := service.DeepCopy()
	first.ResourceVersion = "2"
	first.Status.SetConditions(knapis.Conditions{*service.Status.GetCondition(v1beta1.OverlaysReady)})
	require.NotNil(t, merge(first))
	live := first.DeepCopy()
	live.ResourceVersion = "3"
	runtime := knapis.Condition{Type: v1beta1.RuntimeReady, Status: corev1.ConditionTrue}
	live.Status.SetConditions(append(live.Status.GetConditions(), runtime))
	merged := merge(live)
	require.NotNil(t, merged)
	require.Equal(t, working.Status.URL, merged.URL)
	require.Nil(t, merged.GetCondition(v1beta1.OverlaysReady))
	require.Equal(t, &runtime, merged.GetCondition(v1beta1.RuntimeReady))
}
