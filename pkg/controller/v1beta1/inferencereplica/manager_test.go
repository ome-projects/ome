package inferencereplica

import (
	"context"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllertest"
	"sigs.k8s.io/controller-runtime/pkg/controller/priorityqueue"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/source"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceadmission"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/sliceprovision"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/tpuslice/gke"
	"sigs.k8s.io/ome/pkg/utils"
)

// validateWiring is the composition-root guard: production setup must
// fail fast when the authoritative reader is missing instead of
// silently degrading every live read to the lagging cache, and when the
// status write target was never loaded from configuration.

func TestValidateWiring(t *testing.T) {
	r := &Reconciler{}
	if err := r.validateWiring(); err == nil {
		t.Fatal("nil APIReader must be rejected at setup")
	}
	r.APIReader = &podListFailingReader{}
	err := r.validateWiring()
	if err == nil || !strings.Contains(err.Error(), "InstanceStatusTarget") {
		t.Fatalf("an unset status write target must be rejected at setup, got %v", err)
	}
	r.InstanceStatusTarget = irstatus.Encoding("Sparse")
	if err := r.validateWiring(); err == nil {
		t.Fatal("an unknown status write target must be rejected at setup")
	}
	r.InstanceStatusTarget = irstatus.EncodingDenseV1
	if err := r.validateWiring(); err != nil {
		t.Fatalf("wired APIReader and DenseV1 target must pass: %v", err)
	}
	r.InstanceStatusTarget = irstatus.EncodingColumnarV2
	if err := r.validateWiring(); err == nil || !strings.Contains(err.Error(), "maxDecodedInstances") {
		t.Fatalf("a ColumnarV2 target without a decode bound must be rejected at setup, got %v", err)
	}
	r.InstanceStatusDecoder = irstatus.NewDecoder(1)
	if err := r.validateWiring(); err != nil {
		t.Fatalf("wired APIReader, ColumnarV2 target, and bound must pass: %v", err)
	}
}

// newSetupManager builds a manager that never contacts an apiserver: the
// REST mapper is static, the CRD probes read a process-wide discovery cache
// the test seeds, and nothing is started. That is exactly the surface
// SetupWithManager touches: it registers watches and indexes but runs none
// of them.
//
// Controller names are unique per process unless validation is skipped, so
// every case but the one that proves registration through that uniqueness
// skips it.
func newSetupManager(t *testing.T, skipNameValidation bool) ctrl.Manager {
	t.Helper()
	scheme := testScheme(t)
	for name, add := range map[string]func(*k8sruntime.Scheme) error{
		"autoscalingv2": autoscalingv2.AddToScheme,
		"kedav1":        kedav1.AddToScheme,
		"kueue":         kueue.AddToScheme,
	} {
		if err := add(scheme); err != nil {
			t.Fatalf("%s.AddToScheme: %v", name, err)
		}
	}
	mapper := meta.NewDefaultRESTMapper(nil)
	for _, gvk := range []schema.GroupVersionKind{
		v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"),
		v1beta1.SchemeGroupVersion.WithKind("InferenceService"),
		corev1.SchemeGroupVersion.WithKind("Pod"),
		appsv1.SchemeGroupVersion.WithKind("ControllerRevision"),
		autoscalingv2.SchemeGroupVersion.WithKind("HorizontalPodAutoscaler"),
		discoveryv1.SchemeGroupVersion.WithKind("EndpointSlice"),
		schedulingv1alpha1.SchemeGroupVersion.WithKind(constants.PodGroupKind),
		kedav1.SchemeGroupVersion.WithKind(constants.KEDAScaledObjectKind),
		kueue.SchemeGroupVersion.WithKind("Workload"),
	} {
		mapper.Add(gvk, meta.RESTScopeNamespace)
	}
	mapper.Add(corev1.SchemeGroupVersion.WithKind("Node"), meta.RESTScopeRoot)
	mgr, err := ctrl.NewManager(&rest.Config{Host: "http://127.0.0.1:0"}, manager.Options{
		Scheme:                 scheme,
		Logger:                 logr.Discard(),
		Metrics:                metricsserver.Options{BindAddress: "0"},
		HealthProbeBindAddress: "0",
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			return mapper, nil
		},
		Controller: config.Controller{SkipNameValidation: ptr.To(skipNameValidation)},
	})
	if err != nil {
		t.Fatalf("new manager: %v", err)
	}
	return mgr
}

// seedCRDDiscovery answers the two CRD probes SetupWithManager makes from
// the process-wide discovery cache instead of an apiserver.
func seedCRDDiscovery(podGroup, scaledObject bool) {
	seed := func(gv, kind string, present bool) {
		list := &metav1.APIResourceList{GroupVersion: gv}
		if present {
			list.APIResources = []metav1.APIResource{{Kind: kind}}
		}
		utils.SetAvailableResourcesForApi(gv, list)
	}
	seed(schedulingv1alpha1.SchemeGroupVersion.String(), constants.PodGroupKind, podGroup)
	seed(kedav1.SchemeGroupVersion.String(), constants.KEDAScaledObjectKind, scaledObject)
}

func wiredReconciler(mgr ctrl.Manager) *Reconciler {
	return &Reconciler{
		Client:               mgr.GetClient(),
		Log:                  logr.Discard(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
		ConfigCacheTTL:       time.Minute,
	}
}

// TestSetupWithManager_RejectsAMiswiredReconciler pins that the wiring
// guard runs inside setup: a reconciler whose status write target was never
// configured must not register, whatever the cluster offers.
func TestSetupWithManager_RejectsAMiswiredReconciler(t *testing.T) {
	seedCRDDiscovery(false, false)
	mgr := newSetupManager(t, true)
	r := wiredReconciler(mgr)
	r.InstanceStatusTarget = ""
	err := r.SetupWithManager(mgr)
	if err == nil || !strings.Contains(err.Error(), "InstanceStatusTarget") {
		t.Fatalf("setup must surface the wiring guard's rejection, got %v", err)
	}
}

// TestSetupWithManager_DefaultsProcessDependencies pins the defaults setup
// fills for a reconciler the composition root left bare: the expectations
// cache, the clock, the authoritative reader and the config cache; and that
// a cache the root did supply is kept, since the pod handler must feed the
// same instance the dispatcher reads.
func TestSetupWithManager_DefaultsProcessDependencies(t *testing.T) {
	seedCRDDiscovery(false, false)

	t.Run("bare reconciler is defaulted", func(t *testing.T) {
		mgr := newSetupManager(t, true)
		r := wiredReconciler(mgr)
		if err := r.SetupWithManager(mgr); err != nil {
			t.Fatalf("setup: %v", err)
		}
		if r.Expectations == nil || r.Clock == nil || r.APIReader == nil || r.ConfigCache == nil {
			t.Fatalf("setup must default Expectations, Clock, APIReader and ConfigCache; got %+v", r)
		}
		if r.GangSchedulingAvailable {
			t.Fatal("without the PodGroup CRD gang scheduling must be reported unavailable")
		}
	})

	t.Run("supplied expectations cache is kept", func(t *testing.T) {
		mgr := newSetupManager(t, true)
		r := wiredReconciler(mgr)
		supplied := workloadtypes.NewExpectations()
		r.Expectations = supplied
		if err := r.SetupWithManager(mgr); err != nil {
			t.Fatalf("setup: %v", err)
		}
		if r.Expectations != supplied {
			t.Fatal("setup replaced the supplied Expectations cache; the pod handler and the dispatcher would then disagree")
		}
	})
}

// TestSetupWithManager_RegistersTheController proves setup registered a
// controller by the one observable side effect registration has before
// Start: the controller name is taken, so a second setup on the same
// manager is rejected as a duplicate.
func TestSetupWithManager_RegistersTheController(t *testing.T) {
	seedCRDDiscovery(false, false)
	mgr := newSetupManager(t, false)
	if err := wiredReconciler(mgr).SetupWithManager(mgr); err != nil {
		t.Fatalf("first setup: %v", err)
	}
	err := wiredReconciler(mgr).SetupWithManager(mgr)
	if err == nil || !strings.Contains(err.Error(), "already exists") || !strings.Contains(err.Error(), "inferencereplica") {
		t.Fatalf("second setup must collide on the registered controller name, got %v", err)
	}
}

// TestControllerOptions_QueueIsFirstInFirstOut pins the replica queue's order.
// controller-runtime's priority queue serves an item the manager listed at
// startup only when no item with a higher priority is ready, and a requeue
// keeps its priority. Two replicas that requeue after every pass would keep a
// re-listed replica, such as one whose teardown was in flight when the manager
// restarted, waiting for as long as they run.
func TestControllerOptions_QueueIsFirstInFirstOut(t *testing.T) {
	opts := (&Reconciler{MaxConcurrentReconciles: 4}).controllerOptions()
	if opts.UsePriorityQueue == nil || *opts.UsePriorityQueue {
		t.Fatalf("UsePriorityQueue = %v, want false", opts.UsePriorityQueue)
	}
	if opts.MaxConcurrentReconciles != 4 {
		t.Fatalf("MaxConcurrentReconciles = %d, want 4", opts.MaxConcurrentReconciles)
	}

	// The behavior the option avoids: with a priority queue, the re-listed
	// replica is never served while the two busy replicas keep requeueing.
	q := priorityqueue.New[string]("replica-order")
	defer q.ShutDown()
	q.AddWithOpts(priorityqueue.AddOpts{Priority: ptr.To(handler.LowPriority)}, "relisted")
	q.AddWithOpts(priorityqueue.AddOpts{}, "busy-a", "busy-b")
	for range 20 {
		item, _ := q.Get()
		if item == "relisted" {
			t.Fatal("the priority queue served a startup item ahead of ready requeues; revisit whether the replica queue still needs to be first in, first out")
		}
		q.Done(item)
		q.AddWithOpts(priorityqueue.AddOpts{}, item)
	}
}

// TestSetupWithManager_GangSchedulingFollowsThePodGroupCRD pins the
// discovery-gated half of setup: with the PodGroup CRD present the
// reconciler reports gang scheduling available and registers the
// controller-UID index the PodGroup inventory lists by; without it,
// neither happens.
func TestSetupWithManager_GangSchedulingFollowsThePodGroupCRD(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		present bool
	}{
		{"PodGroup CRD present", true},
		{"PodGroup CRD absent", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedCRDDiscovery(tc.present, tc.present)
			mgr := newSetupManager(t, true)
			r := wiredReconciler(mgr)
			if err := r.SetupWithManager(mgr); err != nil {
				t.Fatalf("setup: %v", err)
			}
			if r.GangSchedulingAvailable != tc.present {
				t.Fatalf("GangSchedulingAvailable = %v, want %v", r.GangSchedulingAvailable, tc.present)
			}
			// The index can be registered exactly once per cache: a second
			// registration fails when setup already did it and succeeds
			// when setup correctly left it out.
			err := workloadgang.RegisterPodGroupControllerUIDIndex(ctx, mgr.GetFieldIndexer())
			if tc.present && err == nil {
				t.Fatal("setup must register the PodGroup controller-UID index when the CRD is present")
			}
			if !tc.present && err != nil {
				t.Fatalf("setup must not touch the PodGroup index when the CRD is absent, got %v", err)
			}
		})
	}
}

// TestSetupWithManager_RegistersTheNodeUnschedulableIndex pins that setup
// installs the index the scale-down reads cordoned nodes through. The index
// can be registered once per cache, so a second registration fails.
func TestSetupWithManager_RegistersTheNodeUnschedulableIndex(t *testing.T) {
	seedCRDDiscovery(false, false)
	mgr := newSetupManager(t, true)
	if err := wiredReconciler(mgr).SetupWithManager(mgr); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := query.RegisterNodeUnschedulableIndex(context.Background(), mgr.GetFieldIndexer()); err == nil {
		t.Fatal("setup must register the Node unschedulable index")
	}
}

// Both controllers can ask the same manager for the replica reference index.
func TestSetupWithManager_RegistersTheReplicaRefIndexOnce(t *testing.T) {
	ctx := context.Background()
	seedCRDDiscovery(false, false)
	mgr := newSetupManager(t, true)
	if err := wiredReconciler(mgr).SetupWithManager(mgr); err != nil {
		t.Fatalf("setup: %v", err)
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor); err == nil {
		t.Fatal("setup must register the replica-ref index: a raw second registration of the field must be rejected")
	}
	if err := irprojector.EnsureReplicaRefIndex(ctx, mgr.GetFieldIndexer()); err != nil {
		t.Fatalf("a second shared registration on the same manager must be a no-op, got %v", err)
	}
}

// TestSetupWithManager_TPUSlicesFollowTheSliceCRD pins the gated half of
// slice provisioning: slices are read, and so provisioned and reported by
// state, and their series are exported at zero, only when provisioning is
// configured and the Slice CRD is installed; a configuration that would
// overwrite a label the controller sets fails setup.
func TestSetupWithManager_TPUSlicesFollowTheSliceCRD(t *testing.T) {
	overwriting := sliceTestConfig()
	overwriting.Slice.OwnerKindLabel = sliceprovision.LabelOwnerUID
	for i, tc := range []struct {
		name       string
		config     *controllerconfig.TPUSliceProvisioningConfig
		crd        bool
		wantReader bool
		wantErr    string
	}{
		{name: "configured, CRD installed", config: sliceTestConfig(), crd: true, wantReader: true},
		{name: "configured, CRD absent", config: sliceTestConfig()},
		{name: "unconfigured, CRD installed", crd: true},
		{name: "configured to overwrite a controller label", config: overwriting, crd: true, wantErr: "TPU slice provisioning"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedCRDDiscovery(false, false)
			list := &metav1.APIResourceList{GroupVersion: gke.GroupVersion.String()}
			if tc.crd {
				list.APIResources = []metav1.APIResource{{Kind: gke.Kind}}
			}
			utils.SetAvailableResourcesForApi(gke.GroupVersion.String(), list)
			mgr := newSetupManager(t, true)
			r := wiredReconciler(mgr)
			r.TPUSliceProvisioning = tc.config
			// Each case's slices have their own type, so the series a case
			// finds are the ones its setup exported.
			sliceType := "setup-" + strconv.Itoa(i)
			if tc.config != nil {
				a := tc.config.Accelerators["tpu-a"]
				a.SliceType = sliceType
				tc.config.Accelerators["tpu-a"] = a
			}

			err := r.SetupWithManager(mgr)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("setup error = %v, want it to contain %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("setup: %v", err)
			}
			if got := r.sliceReader != nil; got != tc.wantReader {
				t.Fatalf("slices read = %v, want %v", got, tc.wantReader)
			}
			// The index can be registered once per cache, so a second
			// registration fails exactly when setup registered it.
			err = mgr.GetFieldIndexer().IndexField(context.Background(), &v1beta1.InferenceReplica{}, irUIDIndexField, irUIDIndexExtractor)
			if got := err != nil; got != tc.wantReader {
				t.Fatalf("InferenceReplica UID index registered = %v, want %v (second registration: %v)", got, tc.wantReader, err)
			}
			var wantSeries []string
			if tc.wantReader {
				wantSeries = []string{"2x2x1", "2x2x2"}
			}
			if got := createdSliceSeries(t, sliceType); !slices.Equal(got, wantSeries) {
				t.Fatalf("created series of the configured topologies = %v, want %v", got, wantSeries)
			}
		})
	}
}

// TestSetupWithManager_SliceChecksFollowTheWorkloadCRD checks when the
// controller answers TPU slice admission checks: only when slices are
// provisioned, an admission check is configured and the Workload CRD is
// installed. Then setup registers the index that finds a pod's Workload.
func TestSetupWithManager_SliceChecksFollowTheWorkloadCRD(t *testing.T) {
	for _, tc := range []struct {
		name        string
		check       bool
		workloadCRD bool
		want        bool
	}{
		{name: "configured, Workload CRD installed", check: true, workloadCRD: true, want: true},
		{name: "configured, Workload CRD absent", check: true},
		{name: "unconfigured, Workload CRD installed", workloadCRD: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seedCRDDiscovery(false, false)
			utils.SetAvailableResourcesForApi(gke.GroupVersion.String(), &metav1.APIResourceList{
				GroupVersion: gke.GroupVersion.String(), APIResources: []metav1.APIResource{{Kind: gke.Kind}}})
			workloads := &metav1.APIResourceList{GroupVersion: kueue.SchemeGroupVersion.String()}
			if tc.workloadCRD {
				workloads.APIResources = []metav1.APIResource{{Kind: "Workload"}}
			}
			utils.SetAvailableResourcesForApi(kueue.SchemeGroupVersion.String(), workloads)
			mgr := newSetupManager(t, true)
			r := wiredReconciler(mgr)
			r.TPUSliceProvisioning = sliceTestConfig()
			if tc.check {
				r.TPUSliceProvisioning.AdmissionCheck = &controllerconfig.TPUSliceAdmissionCheck{ControllerName: "ome.io/tpu-slice"}
			}
			if err := r.SetupWithManager(mgr); err != nil {
				t.Fatalf("setup: %v", err)
			}
			if got := r.sliceChecks != nil; got != tc.want {
				t.Fatalf("answers slice admission checks = %v, want %v", got, tc.want)
			}
			if got := tc.want && r.sliceChecks.ControllerName != "ome.io/tpu-slice"; got {
				t.Fatalf("checks answered for controller %q, want ome.io/tpu-slice", r.sliceChecks.ControllerName)
			}
			err := sliceadmission.IndexWorkloadOwnerPods(context.Background(), mgr.GetFieldIndexer())
			if got := err != nil; got != tc.want {
				t.Fatalf("Workload owner pod index registered = %v, want %v (second registration: %v)", got, tc.want, err)
			}
		})
	}
}

// Service changes queue their replicas.

type serviceWatchCache struct {
	informertest.FakeInformers
	services *controllertest.FakeInformer
}

func (c *serviceWatchCache) GetInformer(_ context.Context, obj client.Object, _ ...cache.InformerGetOption) (cache.Informer, error) {
	if _, ok := obj.(*v1beta1.InferenceService); ok {
		return c.services, nil
	}
	return &controllertest.FakeInformer{Synced: true}, nil
}

type watchController interface {
	Watch(source.Source) error
	Warmup(context.Context) error
}

type serviceWatchManager struct {
	ctrl.Manager
	cache      *serviceWatchCache
	controller watchController
}

func (m *serviceWatchManager) GetCache() cache.Cache { return m.cache }

func (m *serviceWatchManager) GetControllerOptions() config.Controller {
	options := m.Manager.GetControllerOptions()
	options.EnableWarmup = ptr.To(true)
	return options
}

func (m *serviceWatchManager) Add(r manager.Runnable) error {
	if c, ok := r.(watchController); ok {
		m.controller = c
	}
	return nil
}

// Starting the watches without the workers leaves each request in the controller's queue for the test to read.
func serviceWatchQueue(t *testing.T) (*controllertest.FakeInformer, workqueue.TypedRateLimitingInterface[ctrl.Request]) {
	t.Helper()
	seedCRDDiscovery(false, false)
	c := &serviceWatchCache{services: &controllertest.FakeInformer{Synced: true}}
	m := &serviceWatchManager{Manager: newSetupManager(t, true), cache: c}
	if err := wiredReconciler(m).SetupWithManager(m); err != nil {
		t.Fatal(err)
	}
	if m.controller == nil {
		t.Fatal("setup registered no controller")
	}
	if err := m.controller.Warmup(t.Context()); err != nil {
		t.Fatal(err)
	}
	var queue workqueue.TypedRateLimitingInterface[ctrl.Request]
	err := m.controller.Watch(source.Func(func(_ context.Context, q workqueue.TypedRateLimitingInterface[ctrl.Request]) error {
		queue = q
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	return c.services, queue
}

func TestSetupWithManager_QueuesReplicasOnServiceChanges(t *testing.T) {
	services, queue := serviceWatchQueue(t)
	check := func(event string, want ...string) {
		t.Helper()
		var got []string
		for queue.Len() > 0 {
			key, _ := queue.Get()
			got = append(got, key.String())
			queue.Done(key)
		}
		slices.Sort(got)
		if !slices.Equal(got, want) {
			t.Fatalf("%s queued %v, want %v", event, got, want)
		}
	}
	svc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc", Namespace: "team-a", Generation: 1, ResourceVersion: "1"},
		Spec:       v1beta1.InferenceServiceSpec{ReplicaRefs: &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}}},
	}
	services.Add(svc)
	check("create", "team-a/pool-a")

	status := svc.DeepCopy()
	status.ResourceVersion = "2"
	status.Status.ObservedGeneration = svc.Generation
	services.Update(svc, status)
	check("status update")

	updated := status.DeepCopy()
	updated.ResourceVersion = "3"
	updated.Generation++
	updated.Spec.ReplicaRefs.Engine = []string{"pool-b"}
	services.Update(status, updated)
	check("spec update", "team-a/pool-a", "team-a/pool-b")
	services.Delete(updated)
	check("delete", "team-a/pool-b")
}
