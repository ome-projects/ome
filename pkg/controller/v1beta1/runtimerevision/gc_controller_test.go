package runtimerevision

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"sigs.k8s.io/controller-runtime/pkg/source"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestRevisionCleanupWithNoIntervalWaitsForAnEvent(t *testing.T) {
	row := settings.Rows(t)["--runtime-revision-resync"]
	for _, tc := range []struct {
		name, value string
		want        time.Duration
	}{
		{"shipped", row.Chart, 5 * time.Minute},
		{"absent", row.Absent, 0},
		{"zero", row.Zero, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resync, err := time.ParseDuration(tc.value)
			require.NoError(t, err)
			r := GCReconciler{Client: fakeclient.New(t), RetentionPerRuntime: 10, GracePeriod: 24 * time.Hour, Resync: resync}
			result, err := r.Reconcile(t.Context(), ctrl.Request{})
			require.NoError(t, err)
			require.Equal(t, ctrl.Result{RequeueAfter: tc.want}, result)
		})
	}
}

type cleanupWatches interface {
	Watch(source.Source) error
	Warmup(context.Context) error
}

type cleanupWatchManager struct {
	manager.Manager
	controller cleanupWatches
}

func (m *cleanupWatchManager) Add(r manager.Runnable) error {
	m.controller = r.(cleanupWatches)
	return nil
}

// Starting the watches leaves each request in the queue until the test reads it.
func cleanupQueue(t *testing.T, events *informertest.FakeInformers) workqueue.TypedRateLimitingInterface[ctrl.Request] {
	t.Helper()
	base, err := manager.New(&rest.Config{Host: "http://localhost"}, manager.Options{
		Scheme:   events.Scheme,
		NewCache: func(*rest.Config, cache.Options) (cache.Cache, error) { return events, nil },
		Metrics:  metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
		Controller: config.Controller{SkipNameValidation: ptr.To(true), EnableWarmup: ptr.To(true)},
	})
	require.NoError(t, err)
	mgr := &cleanupWatchManager{Manager: base}
	r := &GCReconciler{Client: base.GetClient()}
	require.NoError(t, r.SetupWithManager(mgr))
	require.NotNil(t, mgr.controller)
	require.NoError(t, mgr.controller.Warmup(t.Context()))
	var queue workqueue.TypedRateLimitingInterface[ctrl.Request]
	err = mgr.controller.Watch(source.Func(func(_ context.Context, q workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
		queue = q
		return nil
	}))
	require.NoError(t, err)
	require.NotNil(t, queue)
	return queue
}

func TestCleanupWithoutATimerGetsRevisionAndServiceEvents(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))
	events := &informertest.FakeInformers{Scheme: scheme}
	revisions, err := events.FakeInformerFor(t.Context(), &appsv1.ControllerRevision{})
	require.NoError(t, err)
	services, err := events.FakeInformerFor(t.Context(), &v1beta1.InferenceService{})
	require.NoError(t, err)
	revisions.Synced, services.Synced = true, true
	q := cleanupQueue(t, events)
	checkRequest := func() {
		t.Helper()
		require.Equal(t, 1, q.Len())
		req, _ := q.Get()
		q.Done(req)
		require.Equal(t, gcRequestKey, req.NamespacedName)
	}
	revisions.Add(&appsv1.ControllerRevision{})
	require.Zero(t, q.Len())
	owned := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Annotations: map[string]string{constants.RuntimeRevisionCreatedByKey: constants.RuntimeRevisionCreatedByOMEValue},
	}}
	revisions.Add(owned)
	checkRequest()
	services.Add(&v1beta1.InferenceService{})
	checkRequest()
}

// The collector waits for events when the manager sets no resync interval.
func TestSetupWithManagerKeepsTheResyncItIsGiven(t *testing.T) {
	scheme := runtime.NewScheme()
	require.NoError(t, clientgoscheme.AddToScheme(scheme))
	require.NoError(t, v1beta1.AddToScheme(scheme))

	for _, resync := range []time.Duration{0, 90 * time.Second} {
		mgr, err := manager.New(&rest.Config{Host: "http://localhost:8080"}, manager.Options{
			Scheme:                 scheme,
			Metrics:                metricsserver.Options{BindAddress: "0"},
			HealthProbeBindAddress: "0",
			// Each loop turn registers the same controller name in a new manager.
			Controller: config.Controller{SkipNameValidation: ptr.To(true)},
		})
		require.NoError(t, err)

		r := &GCReconciler{Client: mgr.GetClient(), Log: ctrl.Log, Resync: resync}
		require.NoError(t, r.SetupWithManager(mgr))
		require.Equal(t, resync, r.Resync, "resync %s", resync)
	}
}
