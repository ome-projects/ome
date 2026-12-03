package inferenceservice

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlclientfake "sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
	gatewayapiv1 "sigs.k8s.io/gateway-api/apis/v1"
	lws "sigs.k8s.io/lws/api/leaderworkerset/v1"

	"sigs.k8s.io/ome/pkg/acceleratorclassselector"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	workloadops "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/ops"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// refusedObjectWrites returns the options that refuse every Create, Update,
// Patch and Delete with err, and a count of the writes refused so far.
// Status writes still land, so a pass may record its conditions while the
// test proves it wrote nothing else.
func refusedObjectWrites(err error) (opts []fakeclient.Option, count func() int) {
	var counters []*fakeclient.Calls
	for _, verb := range []fakeclient.Verb{fakeclient.Create, fakeclient.Update, fakeclient.Patch, fakeclient.Delete} {
		calls := fakeclient.CountingVerb(verb)
		counters = append(counters, calls)
		opts = append(opts, calls, fakeclient.FailingVerb(verb, fakeclient.EveryCall, err))
	}
	return opts, func() int {
		n := 0
		for _, c := range counters {
			n += c.Count()
		}
		return n
	}
}

// Status records when a rollout starts, changes or ends.

// The copy the pass read shows the phase written at zero; the live object
// holds the phase written at one minute; the pass runs at two minutes.
var (
	boundaryCopyAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC))
	boundaryLiveAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 1, 0, 0, time.UTC))
	boundaryPassAt = metav1.NewTime(time.Date(2024, 1, 1, 0, 2, 0, 0, time.UTC))
)

func (f *narrowBoundaryFlush) restoreStatusDuringFirstWrite(t *testing.T, saved *v1beta1.InferenceServiceStatus) *int {
	t.Helper()
	attempts := 0
	f.reconciler.Client = interceptor.NewClient(f.live, interceptor.Funcs{
		SubResourceUpdate: func(ctx context.Context, c client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			attempts++
			if attempts == 1 {
				current := f.persisted()
				current.Status = *saved.DeepCopy()
				f.g.Expect(c.Status().Update(ctx, current)).To(gomega.Succeed())
			}
			err := c.SubResource(sub).Update(ctx, obj, opts...)
			if attempts == 1 {
				f.g.Expect(apierrors.IsConflict(err)).To(gomega.BeTrue())
			}
			return err
		},
	})
	return &attempts
}

func (f *narrowBoundaryFlush) reconcileTraffic(t *testing.T, service *v1beta1.InferenceService, newReady, oldReady int32, now time.Time) {
	t.Helper()
	_, err := canary.Reconcile(t.Context(), canary.ReconcileInputs{
		ISVC: service, Component: v1beta1.EngineComponent, CanaryRevisionHash: "new", StableRevisionHash: "old",
		DesiredReplicas: 4, PerRevisionPods: map[string]int32{"new": newReady, "old": oldReady},
		SecondaryCapacityReady: true, RunActive: true, Now: now,
	})
	f.g.Expect(err).NotTo(gomega.HaveOccurred())
}

func serviceWithTrafficPlan(t *testing.T) *narrowBoundaryFlush {
	previous := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Traffic: 25, Capacity: intstr.FromString("50%")}, {Traffic: 100, Capacity: intstr.FromString("100%")},
		}},
	}
	current := previous.DeepCopy()
	current.Canary.Steps[0].Traffic = 75
	spec := v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}, Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{*current}}}
	status := v1beta1.InferenceServiceStatus{
		Canary: &v1beta1.CanaryStatus{CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 25},
		Components: map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{v1beta1.EngineComponent: {
			RolloutPhase: v1beta1.RolloutPhasePaused, Traffic: []v1beta1.ComponentTrafficTarget{
				{RevisionName: "narrow-boundary-isvc-engine-rev-new", Percent: 25},
				{RevisionName: "narrow-boundary-isvc-engine-rev-old", Percent: 75},
			},
		}},
		Rollout: &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
			RunID: "run-1", PinnedAt: boundaryCopyAt, OpenedAt: boundaryCopyAt,
			Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Group: previous}}},
			TargetRevisions: []v1beta1.RolloutRunTarget{{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"}},
		}},
	}
	return newNarrowBoundaryFlush(t, spec, status)
}

// narrowBoundaryFlush is the fixture of the narrow-write tests: a live
// service with newer traffic, URL, conditions and revision records, and a
// reconciler over it whose events the test reads back.
type narrowBoundaryFlush struct {
	g          *gomega.WithT
	nn         types.NamespacedName
	live       client.WithWatch
	events     chan string
	reconciler *InferenceServiceReconciler
}

func newNarrowBoundaryFlush(t *testing.T, spec v1beta1.InferenceServiceSpec, liveStatus v1beta1.InferenceServiceStatus) *narrowBoundaryFlush {
	g := gomega.NewGomegaWithT(t)
	scheme := runtime.NewScheme()
	g.Expect(v1beta1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	g.Expect(corev1.AddToScheme(scheme)).NotTo(gomega.HaveOccurred())
	f := &narrowBoundaryFlush{
		g:  g,
		nn: types.NamespacedName{Name: "narrow-boundary-isvc", Namespace: "default"},
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: f.nn.Name, Namespace: f.nn.Namespace},
		Spec:       spec,
		Status:     liveStatus,
	}
	f.live = ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(isvc).WithStatusSubresource(&v1beta1.InferenceService{}).Build()
	rec := record.NewFakeRecorder(10)
	f.events = rec.Events
	f.reconciler = &InferenceServiceReconciler{Client: f.live, APIReader: f.live, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: rec}
	return f
}

func (f *narrowBoundaryFlush) persisted() *v1beta1.InferenceService {
	got := &v1beta1.InferenceService{}
	f.g.Expect(f.live.Get(context.TODO(), f.nn, got)).NotTo(gomega.HaveOccurred())
	return got
}

// Changing deployment modes removes the resources of the old mode.

const (
	modeChangeISVC = "test-isvc"
	modeChangeNS   = "default"
	modeChangeUID  = "test-uid"
)

func modeChangeScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	require.NoError(t, v1beta1.AddToScheme(scheme))
	require.NoError(t, appsv1.AddToScheme(scheme))
	require.NoError(t, corev1.AddToScheme(scheme))
	require.NoError(t, autoscalingv2.AddToScheme(scheme))
	require.NoError(t, lws.AddToScheme(scheme))
	return scheme
}

func modeChangeISVCObject() *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: modeChangeISVC, Namespace: modeChangeNS, UID: modeChangeUID},
		Spec:       v1beta1.InferenceServiceSpec{Engine: &v1beta1.EngineSpec{}},
	}
}

// newModeChangeReconciler builds a reconciler over a fake client that holds
// isvc and objs, with a recorder whose events the test can drain.
func newModeChangeReconciler(t *testing.T, isvc *v1beta1.InferenceService, objs ...client.Object) (*InferenceServiceReconciler, client.Client, *record.FakeRecorder) {
	t.Helper()
	c := ctrlclientfake.NewClientBuilder().
		WithScheme(modeChangeScheme(t)).
		WithObjects(append([]client.Object{isvc}, objs...)...).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		Build()
	rec := record.NewFakeRecorder(32)
	r := &InferenceServiceReconciler{
		Client:    c,
		APIReader: c,
		Clientset: fake.NewSimpleClientset(),
		Recorder:  rec,
	}
	return r, c, rec
}

func modeChangeContext() context.Context {
	return log.IntoContext(context.Background(), log.Log)
}

func drainEvents(rec *record.FakeRecorder) []string {
	var events []string
	for {
		select {
		case ev := <-rec.Events:
			events = append(events, ev)
		default:
			return events
		}
	}
}

// The controller suite seeds a fake Kubernetes client with models and runtimes.

func stringPtr(s string) *string {
	return &s
}

func boolPtr(b bool) *bool {
	return &b
}

// The service and replica controllers reconcile rollouts while the API refuses writes.

// This file drives the production service pass (InferenceServiceReconciler
// .Reconcile: the component projections through irprojector, the
// coordination pass with its per-revision Services and traffic weights, the
// status flush and the route render) and the reference replica controller
// (inferencereplica.Reconciler.Reconcile, which runs the workload engine)
// against one fake apiserver whose writes a scenario refuses by kind, the
// way a manager restart leaves them when the manager serves its own
// admission webhooks: pod creates and InferenceReplica writes refused with
// the apiserver's own "failed calling webhook" words, deletes landing.
//
// The order of the service pass (controller.go, servicePass.run): the
// component reconcilers run in order and the first refused write ends the
// loop and becomes the pass's result; the pass skips the steps that build
// on this pass's projections and still runs reconcileCoordination, which
// writes the traffic weights from the pods that serve, and
// flushRequeueingPass, which writes the status and renders the routes. The
// replica controller does not wait for any of that: it drains an old pod
// once its replacement is listed, and it follows the replica's spec, which
// names the revision the operator asked for only once a projection has
// landed.
//
// A kubelet and an endpoints controller of the model's own turn pods Ready
// and list them, on two timings: the default scheduler's, one pod after
// another, and a gang scheduler's, every member of an Instance together
// after a longer wait.

// refusedKind names which writes a refusal window refuses.
type refusedKind uint8

const (
	refuseNothing refusedKind = iota
	// refusePodCreate: the pod mutating webhook cannot be called.
	refusePodCreate
	// refuseReplicaWrite: the InferenceReplica validating webhook cannot be
	// called; creates, updates and patches of the replica's main resource.
	refuseReplicaWrite
	// refuseServiceWrite: the apiserver times out on Service writes.
	refuseServiceWrite
	// refuseStatusWrite: the apiserver times out on every status write.
	refuseStatusWrite
	// refuseWebhookWrites: the manager's own webhooks are down: pod creates
	// and replica writes are refused together, deletes land.
	refuseWebhookWrites
	// refuseRouterWrite: only the router's InferenceReplica writes are
	// refused, the write the refused pass ends on after the engine's
	// and the decoder's had landed.
	refuseRouterWrite
)

func (k refusedKind) String() string {
	switch k {
	case refusePodCreate:
		return "pod-create"
	case refuseReplicaWrite:
		return "replica-write"
	case refuseServiceWrite:
		return "service-write"
	case refuseStatusWrite:
		return "status-write"
	case refuseWebhookWrites:
		return "webhooks-down"
	case refuseRouterWrite:
		return "router-write"
	}
	return "none"
}

// refusedShape is a reference shape: prefill and decode Instances, pods
// per Instance, routers beside them.
type refusedShape struct {
	prefill, decode, pods, routers int32
}

func (s refusedShape) String() string {
	out := fmt.Sprintf("%d:%d", s.prefill, s.decode)
	if s.pods > 1 {
		out += fmt.Sprintf("x%d", s.pods)
	}
	if s.routers > 0 {
		out += fmt.Sprintf("+r%d", s.routers)
	}
	return out
}

// refusedSettings is one setting of the service: the strategy per side at
// ten percent, a rolling-update group with or without a ratio rule, a
// partition on the prefill side, and the scheduler's timing.
type refusedSettings struct {
	prefill, decode v1beta1.UpdateStrategyType
	group           bool
	maintainRatio   bool
	partition       int32
	gangTiming      bool
}

func strategyWord(strategy v1beta1.UpdateStrategyType) string {
	switch strategy {
	case v1beta1.UpdateStrategySurgeThenDrain:
		return "surge"
	case v1beta1.UpdateStrategyRecreatePod:
		return "recreate"
	case v1beta1.UpdateStrategyInPlaceIfPossible:
		return "in-place"
	}
	return "unset"
}

func (s refusedSettings) String() string {
	parts := []string{strategyWord(s.prefill) + "/" + strategyWord(s.decode)}
	if s.group {
		parts = append(parts, "group")
	}
	if s.maintainRatio {
		parts = append(parts, "ratio")
	}
	if s.partition > 0 {
		parts = append(parts, fmt.Sprintf("partition=%d", s.partition))
	}
	if s.gangTiming {
		parts = append(parts, "gang-timing")
	}
	return strings.Join(parts, "+")
}

type refusedConfig struct {
	shape    refusedShape
	settings refusedSettings
	// thorough runs the full probe set on this configuration; the others
	// run the bounded one.
	thorough bool
}

func (c refusedConfig) String() string { return c.shape.String() + "/" + c.settings.String() }

const (
	refusedNamespace = "ns"
	refusedService   = "svc"
	refusedRuntime   = "rt"
	refusedImageV1   = "example.invalid/model:v1"
	refusedImageV2   = "example.invalid/model:v2"
	refusedImageV3   = "example.invalid/model:v3"
	refusedPort      = int32(8080)
	// refusedPodFinalizer stands for the kubelet: a deleted pod stays
	// Terminating for one tick before it is gone.
	refusedPodFinalizer = "model.ome.io/kubelet"
	refusedTickLength   = 5 * time.Second
)

// recordedEvents keeps the events of both controllers without blocking.
type recordedEvents struct {
	mu    sync.Mutex
	lines []string
}

// refusals is the switch the hooks read: which kind of write is refused
// right now.
type refusals struct {
	mu   sync.Mutex
	kind refusedKind
	// quiet is set while the world's own hand writes (the operator, the
	// kubelet, the endpoints controller); those writes are never refused.
	quiet bool
}

// own runs write with the world's own hand.
func (r *refusals) own(write func()) {
	r.mu.Lock()
	r.quiet = true
	r.mu.Unlock()
	defer func() {
		r.mu.Lock()
		r.quiet = false
		r.mu.Unlock()
	}()
	write()
}

func (r *refusals) set(kind refusedKind) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.kind = kind
}

func (r *refusals) current() refusedKind {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.kind
}

// webhookUnavailable is the apiserver failing closed on a write an
// admission webhook must see while the webhook cannot be called, in the
// dispatcher's own words; the engine's classifier reads the phrase.
func webhookUnavailable(webhook string) error {
	return apierrors.NewInternalError(fmt.Errorf(
		`failed calling webhook %q: failed to call webhook: Post "https://ome-webhook-server-service.ome.svc:443/validate?timeout=10s": no endpoints available for service "ome-webhook-server-service"`, webhook))
}

// apiserverTimeout is the apiserver giving up on a write with no answer.
func apiserverTimeout(what string) error {
	return apierrors.NewTimeoutError("the apiserver did not answer the "+what+" in time", 1)
}

// refuse answers whether a write of verb on obj is refused under the
// current switch, and with which error.
func (r *refusals) refuse(verb fakeclient.Verb, obj client.Object, status bool) error {
	r.mu.Lock()
	kind, quiet := r.kind, r.quiet
	r.mu.Unlock()
	if kind == refuseNothing || quiet {
		return nil
	}
	var err error
	switch obj.(type) {
	case *corev1.Pod:
		if !status && verb == fakeclient.Create && (kind == refusePodCreate || kind == refuseWebhookWrites) {
			err = webhookUnavailable("inferenceservice.ome-webhook-server.pod-mutator")
		}
	case *v1beta1.InferenceReplica:
		routerOnly := kind == refuseRouterWrite && strings.HasSuffix(obj.GetName(), "-"+string(v1beta1.RouterComponent))
		if !status && verb != fakeclient.Delete && (kind == refuseReplicaWrite || kind == refuseWebhookWrites || routerOnly) {
			err = webhookUnavailable("inferencereplica.ome-webhook-server.validator")
		}
	case *corev1.Service:
		if !status && kind == refuseServiceWrite {
			err = apiserverTimeout("Service write")
		}
	}
	if status && kind == refuseStatusWrite {
		err = apiserverTimeout("status write")
	}
	return err
}

// refusedWorld is one fake cluster with both controllers on it.
type refusedWorld struct {
	t       *testing.T
	cfg     refusedConfig
	ctx     context.Context
	scheme  *runtime.Scheme
	cli     client.WithWatch
	clock   *clocktesting.FakeClock
	events  *recordedEvents
	refuse  *refusals
	service *InferenceServiceReconciler
	replica *inferencereplica.Reconciler

	// tickNo counts the ticks since the world was made or restored.
	tickNo int
	// scheduledAt is the tick a pod was scheduled on, by pod name; the
	// kubelet turns its containers Ready a timing-dependent number of ticks
	// later.
	scheduledAt map[string]int
	// deletedAt is the tick a pod's deletion began, by pod name.
	deletedAt map[string]int
	// forceDeleted names the pods deleted with no grace period, which the
	// apiserver removes without waiting for their kubelet.
	forceDeleted map[string]bool
	// created counts pods created since the world was made, for UIDs.
	created int
	// knownPods is the pod set the informer last delivered, by name.
	knownPods map[string]expectationKey
	// images is the image each Component's spec names now.
	images map[v1beta1.ComponentType]string
	// counts is the Instance count each Component's spec names now.
	counts map[v1beta1.ComponentType]int32
	// partition is the prefill partition the spec names now.
	partition int32
	// trace is the per-tick log of the current path.
	trace []string
	// lastPass is the result of the last service pass.
	lastPassErr error

	// windowCloses is the tick the open refusal window closes on; zero
	// when none is open.
	windowCloses int
	// pushBackAt is the tick of the operator's push back, and rejected the
	// image it rejected; zero and empty when there was none.
	pushBackAt int
	rejected   string
	// resized is set once a probe or a random run changed a count, after
	// which a deleted old pod can be a scale-down and not a completion;
	// strategyEdited once a side's strategy changed mid-roll, after which
	// an attempt opened under the old strategy finishes under its budget.
	resized, strategyEdited bool
	// newPods is what the informer delivered this tick, each with the
	// pod's image.
	newPods map[string]string
	// everUp is, per Component, every Instance index that has served on
	// this path; an Instance that never served is a slot still being built.
	everUp map[v1beta1.ComponentType]map[string]bool
	// podImages remembers every pod's image by name while it exists.
	podImages map[string]string
	// previous is the reading of the previous tick.
	previous *tickReading
	// findings is the first example of every class this path found, and
	// classes counts the ticks of each class.
	findings map[string]refusedFinding
	classes  map[string]int
	// counters over the whole exploration of the configuration.
	ticks, probes int
	seen          map[string]bool
	path          string

	// ext is another model's extension of this world: its operator
	// configuration, its kubelet rules and its readings. Nil leaves every
	// rule of this file as it is.
	ext *worldExtension
}

// worldExtension is what another model adds to the world: the data of the
// operator ConfigMap, objects beside the service, a hand on each
// Component's lifecycle spec, a kubelet rule tried before the default one,
// how long a deleted pod stays, a reading at the end of every tick, and
// the bookkeeping the snapshot carries. Every field is optional.
type worldExtension struct {
	configData map[string]string
	objects    []client.Object
	lifecycle  func(c v1beta1.ComponentType, lc *v1beta1.LifecycleSpec)
	// advance answers true when it handled the pod; false hands the pod to
	// the default kubelet rule.
	advance func(w *refusedWorld, pod *corev1.Pod) bool
	// letGoAfter is the ticks a deleted pod stays Terminating; nil means one.
	letGoAfter func(pod *corev1.Pod) int
	// endpoint is the endpoints controller's rule for one pod a Service
	// selects: the endpoint it lists, or false when it lists none. Nil
	// keeps the default rule.
	endpoint func(svc *corev1.Service, pod *corev1.Pod) (discoveryv1.Endpoint, bool)
	// A replica can publish more than once before the kubelet advances.
	afterReplicaPass func(v1beta1.ComponentType)
	// afterPasses runs once the controllers of a tick have run and before
	// the kubelet moves a pod, so a reading can tell what the controllers
	// changed from what the cluster changed.
	afterPasses func(w *refusedWorld)
	observe     func(w *refusedWorld)
	snapshot    func() any
	restore     func(state any)
}

func (w *refusedWorld) components() []v1beta1.ComponentType {
	out := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	if w.cfg.shape.routers > 0 {
		out = append(out, v1beta1.RouterComponent)
	}
	return out
}

func refusedRunner(image string) *v1beta1.RunnerSpec {
	return &v1beta1.RunnerSpec{Container: corev1.Container{
		Name:  constants.MainContainerName,
		Image: image,
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: refusedPort}},
	}}
}

func refusedLifecycle(strategy v1beta1.UpdateStrategyType) *v1beta1.LifecycleSpec {
	tenPercent := intstr.FromString("10%")
	ru := &v1beta1.RollingUpdate{}
	if strategy == v1beta1.UpdateStrategySurgeThenDrain {
		ru.MaxSurge = &tenPercent
	} else {
		ru.MaxUnavailable = &tenPercent
	}
	return &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: strategy, RollingUpdate: ru}}
}

func refusedExt(count int32, strategy v1beta1.UpdateStrategyType, partition int32) v1beta1.ComponentExtensionSpec {
	n := int(count)
	ext := v1beta1.ComponentExtensionSpec{MinReplicas: &n, MaxReplicas: n, Lifecycle: refusedLifecycle(strategy)}
	if partition > 0 {
		ext.Lifecycle.UpdateStrategy.RollingUpdate.Partition = ptr.To(partition)
	}
	return ext
}

// serviceSpec renders the InferenceService spec from the world's current
// images, counts and partition.
func (w *refusedWorld) serviceSpec() v1beta1.InferenceServiceSpec {
	s := w.cfg.shape
	engine := &v1beta1.EngineSpec{
		Runner:                 refusedRunner(w.images[v1beta1.EngineComponent]),
		ComponentExtensionSpec: refusedExt(w.counts[v1beta1.EngineComponent], w.cfg.settings.prefill, w.partition),
	}
	decoder := &v1beta1.DecoderSpec{
		Runner:                 refusedRunner(w.images[v1beta1.DecoderComponent]),
		ComponentExtensionSpec: refusedExt(w.counts[v1beta1.DecoderComponent], w.cfg.settings.decode, 0),
	}
	if w.ext != nil && w.ext.lifecycle != nil {
		w.ext.lifecycle(v1beta1.EngineComponent, engine.Lifecycle)
		w.ext.lifecycle(v1beta1.DecoderComponent, decoder.Lifecycle)
	}
	if s.pods > 1 {
		workers := int(s.pods - 1)
		engine.Leader = &v1beta1.LeaderSpec{Runner: refusedRunner(w.images[v1beta1.EngineComponent])}
		engine.Worker = &v1beta1.WorkerSpec{Size: &workers, PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: w.images[v1beta1.EngineComponent]}}}}
		decoder.Leader = &v1beta1.LeaderSpec{Runner: refusedRunner(w.images[v1beta1.DecoderComponent])}
		decoder.Worker = &v1beta1.WorkerSpec{Size: &workers, PodSpec: v1beta1.PodSpec{Containers: []corev1.Container{{Name: constants.MainContainerName, Image: w.images[v1beta1.DecoderComponent]}}}}
	}
	spec := v1beta1.InferenceServiceSpec{
		DeploymentMode: ptr.To(constants.OMENative),
		Runtime:        &v1beta1.ServingRuntimeRef{Name: refusedRuntime, Kind: ptr.To("ServingRuntime")},
		Engine:         engine,
		Decoder:        decoder,
	}
	if s.routers > 0 {
		spec.Router = &v1beta1.RouterSpec{
			Runner:                 refusedRunner(w.images[v1beta1.RouterComponent]),
			ComponentExtensionSpec: refusedExt(w.counts[v1beta1.RouterComponent], v1beta1.UpdateStrategySurgeThenDrain, 0),
		}
	}
	if w.cfg.settings.group {
		tenPercent := intstr.FromString("10%")
		g := v1beta1.RolloutGroup{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{MaxSurge: &tenPercent, MaxUnavailable: &tenPercent},
		}
		if w.cfg.settings.maintainRatio {
			g.MaintainRatio = &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(20))}
		}
		spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{g}}
	}
	return spec
}

func refusedServingRuntime() *v1beta1.ServingRuntime {
	return &v1beta1.ServingRuntime{
		ObjectMeta: metav1.ObjectMeta{Name: refusedRuntime, Namespace: refusedNamespace},
		Spec: v1beta1.ServingRuntimeSpec{
			ServingRuntimePodSpec: v1beta1.ServingRuntimePodSpec{
				Containers: []corev1.Container{{
					Name:  constants.MainContainerName,
					Image: refusedImageV1,
					Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: refusedPort}},
				}},
			},
		},
	}
}

// newRefusedWorld builds the fake cluster with the service at version 1
// and nothing else: the first ticks build the fleet.
var refusedLogOnce sync.Once

func newRefusedWorld(t *testing.T, cfg refusedConfig) *refusedWorld {
	t.Helper()
	return newRefusedWorldWithExtension(t, cfg, nil)
}

// newRefusedWorldWithExtension is newRefusedWorld with another model's
// extension wired in before the cluster is built.
func newRefusedWorldWithExtension(t *testing.T, cfg refusedConfig, ext *worldExtension) *refusedWorld {
	t.Helper()
	refusedLogOnce.Do(func() { ctrl.SetLogger(logr.Discard()) })
	w := &refusedWorld{
		t: t, cfg: cfg, ctx: context.Background(), ext: ext,
		clock:        clocktesting.NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)),
		events:       &recordedEvents{},
		refuse:       &refusals{},
		scheduledAt:  map[string]int{},
		deletedAt:    map[string]int{},
		forceDeleted: map[string]bool{},
		knownPods:    map[string]expectationKey{},
		newPods:      map[string]string{},
		podImages:    map[string]string{},
		everUp:       map[v1beta1.ComponentType]map[string]bool{},
		findings:     map[string]refusedFinding{},
		classes:      map[string]int{},
		seen:         map[string]bool{},
		images: map[v1beta1.ComponentType]string{
			v1beta1.EngineComponent: refusedImageV1, v1beta1.DecoderComponent: refusedImageV1, v1beta1.RouterComponent: refusedImageV1,
		},
		counts: map[v1beta1.ComponentType]int32{
			v1beta1.EngineComponent: cfg.shape.prefill, v1beta1.DecoderComponent: cfg.shape.decode, v1beta1.RouterComponent: cfg.shape.routers,
		},
		partition: cfg.settings.partition,
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: refusedService, Namespace: refusedNamespace, UID: types.UID("svc-uid"), Generation: 1},
		Spec:       w.serviceSpec(),
	}
	objs := []client.Object{isvc, refusedServingRuntime(), refusedNode()}
	if ext != nil {
		objs = append(objs, ext.objects...)
	}
	w.build(objs)
	return w
}

// refusedNode is the one Ready node every pod is placed on.
func refusedNode() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-1", UID: types.UID("node-1-uid")},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
}

// build makes the client and both controllers over objs.
func (w *refusedWorld) build(objs []client.Object) {
	w.scheme = fakeclient.Scheme(w.t, discoveryv1.AddToScheme, gatewayapiv1.Install)
	w.cli = fakeclient.New(w.t,
		fakeclient.WithScheme(w.scheme),
		fakeclient.WithObjects(objs...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}, &corev1.Pod{}),
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithIndex(&corev1.Pod{}, query.PodNodeNameField, query.PodNodeNameIndexExtractor),
		fakeclient.WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor),
		fakeclient.WithInterceptors(w.hooks()),
	)
	clientset := fake.NewClientset()
	configData := map[string]string{}
	if w.ext != nil && w.ext.configData != nil {
		configData = w.ext.configData
	}
	if _, err := clientset.CoreV1().ConfigMaps("ome").Create(w.ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "inferenceservice-config", Namespace: "ome"},
		Data:       configData,
	}, metav1.CreateOptions{}); err != nil {
		w.t.Fatalf("config map: %v", err)
	}
	w.service = &InferenceServiceReconciler{
		Client:                   w.cli,
		APIReader:                w.cli,
		ClientConfig:             &rest.Config{},
		Clientset:                clientset,
		Log:                      ctrl.Log.WithName("model"),
		Scheme:                   w.scheme,
		Recorder:                 w.events,
		RuntimeSelector:          runtimeselector.New(w.cli),
		AcceleratorClassSelector: acceleratorclassselector.New(w.cli),
		ConfigCacheTTL:           time.Hour,
	}
	w.replica = &inferencereplica.Reconciler{
		Client:                   w.cli,
		APIReader:                w.cli,
		Log:                      ctrl.Log.WithName("model-replica"),
		Recorder:                 w.events,
		InstanceStatusTarget:     irstatus.EncodingDenseV1,
		Expectations:             workloadtypes.NewExpectationsWithClock(w.clock),
		ScaleDownRequeueInterval: 30 * time.Second,
		Clock:                    w.clock,
	}
	if w.ext != nil && w.ext.configData != nil {
		// The replica controller reads the operator ConfigMap only when an
		// extension wrote one: the retry schedule, the graces, the
		// force-delete policy and the prefill/decode rules come from it.
		w.replica.Clientset = clientset
	}
}

// hooks are the apiserver's part of the model: UIDs and timestamps on
// create, the generation that moves on a spec change, the kubelet finalizer on
// pods, and the refusals.
func (w *refusedWorld) hooks() interceptor.Funcs {
	return interceptor.Funcs{
		Create:            w.onCreate,
		Update:            w.onUpdate,
		Patch:             w.onPatch,
		Delete:            w.onDelete,
		SubResourceUpdate: w.onStatusUpdate,
		SubResourcePatch:  w.onStatusPatch,
	}
}

// onCreate admits a create: the refusal switch first, then the UID, the
// creation time and the first generation the apiserver sets, and the
// kubelet finalizer on a pod.
func (w *refusedWorld) onCreate(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	if err := w.refuse.refuse(fakeclient.Create, obj, false); err != nil {
		return err
	}
	if obj.GetUID() == "" {
		w.created++
		obj.SetUID(types.UID(fmt.Sprintf("%s-%d", obj.GetName(), w.created)))
	}
	if created := obj.GetCreationTimestamp(); created.IsZero() {
		obj.SetCreationTimestamp(metav1.NewTime(w.clock.Now()))
	}
	if obj.GetGeneration() == 0 {
		obj.SetGeneration(1)
	}
	if pod, ok := obj.(*corev1.Pod); ok {
		pod.Finalizers = append(pod.Finalizers, refusedPodFinalizer)
		pod.Status.Phase = corev1.PodPending
	}
	return cl.Create(ctx, obj, opts...)
}

// onUpdate admits an update and moves the generation on a spec change.
func (w *refusedWorld) onUpdate(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
	if err := w.refuse.refuse(fakeclient.Update, obj, false); err != nil {
		return err
	}
	before := w.stored(ctx, cl, obj)
	if before != nil && refusedSpecChanged(before, obj) {
		obj.SetGeneration(before.GetGeneration() + 1)
	}
	return cl.Update(ctx, obj, opts...)
}

// onPatch admits a patch and moves the generation on a spec change.
func (w *refusedWorld) onPatch(ctx context.Context, cl client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if err := w.refuse.refuse(fakeclient.Patch, obj, false); err != nil {
		return err
	}
	before := w.stored(ctx, cl, obj)
	if err := cl.Patch(ctx, obj, patch, opts...); err != nil {
		return err
	}
	if before != nil && refusedSpecChanged(before, obj) {
		obj.SetGeneration(before.GetGeneration() + 1)
		return cl.Update(ctx, obj)
	}
	return nil
}

// onDelete admits a delete and remembers the tick a pod's deletion began.
func (w *refusedWorld) onDelete(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
	if err := w.refuse.refuse(fakeclient.Delete, obj, false); err != nil {
		return err
	}
	if _, ok := obj.(*corev1.Pod); ok {
		if _, seen := w.deletedAt[obj.GetName()]; !seen {
			w.deletedAt[obj.GetName()] = w.tickNo
		}
		do := &client.DeleteOptions{}
		do.ApplyOptions(opts)
		if do.GracePeriodSeconds != nil && *do.GracePeriodSeconds == 0 {
			w.forceDeleted[obj.GetName()] = true
		}
	}
	return cl.Delete(ctx, obj, opts...)
}

func (w *refusedWorld) onStatusUpdate(ctx context.Context, cl client.Client, sub string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	if sub == "status" {
		if err := w.refuse.refuse(fakeclient.StatusUpdate, obj, true); err != nil {
			return err
		}
	}
	return cl.SubResource(sub).Update(ctx, obj, opts...)
}

func (w *refusedWorld) onStatusPatch(ctx context.Context, cl client.Client, sub string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
	if sub == "status" {
		if err := w.refuse.refuse(fakeclient.StatusPatch, obj, true); err != nil {
			return err
		}
	}
	return cl.SubResource(sub).Patch(ctx, obj, patch, opts...)
}

// stored reads the copy of obj the store holds, nil when there is none.
func (w *refusedWorld) stored(ctx context.Context, cl client.Reader, obj client.Object) client.Object {
	before, ok := obj.DeepCopyObject().(client.Object)
	if !ok {
		return nil
	}
	if err := cl.Get(ctx, client.ObjectKeyFromObject(obj), before); err != nil {
		return nil
	}
	return before
}

// refusedSpecChanged reports whether a write changes the spec of an
// InferenceService or an InferenceReplica, the change the apiserver counts
// as a new generation.
func refusedSpecChanged(before, after client.Object) bool {
	switch b := before.(type) {
	case *v1beta1.InferenceService:
		a, ok := after.(*v1beta1.InferenceService)
		return ok && !equalJSON(b.Spec, a.Spec)
	case *v1beta1.InferenceReplica:
		a, ok := after.(*v1beta1.InferenceReplica)
		return ok && !equalJSON(b.Spec, a.Spec)
	}
	return false
}

func equalJSON(a, b any) bool {
	return fmt.Sprintf("%+v", a) == fmt.Sprintf("%+v", b)
}

// writeSpec writes the service spec the world's images, counts and
// partition render; the operator's hand is never refused.
func (w *refusedWorld) writeSpec() {
	w.t.Helper()
	w.refuse.own(func() {
		isvc := &v1beta1.InferenceService{}
		if err := w.cli.Get(w.ctx, w.serviceKey(), isvc); err != nil {
			w.t.Fatalf("read service: %v", err)
		}
		isvc.Spec = w.serviceSpec()
		if err := w.cli.Update(w.ctx, isvc); err != nil {
			w.t.Fatalf("write service spec: %v", err)
		}
	})
}

func (w *refusedWorld) serviceKey() types.NamespacedName {
	return types.NamespacedName{Namespace: refusedNamespace, Name: refusedService}
}

func (w *refusedWorld) replicaKey(c v1beta1.ComponentType) types.NamespacedName {
	return types.NamespacedName{Namespace: refusedNamespace, Name: irprojector.InferenceReplicaName(refusedService, c)}
}

// push moves every rolling Component's image; the routers stay.
func (w *refusedWorld) push(image string) {
	w.images[v1beta1.EngineComponent] = image
	w.images[v1beta1.DecoderComponent] = image
	w.writeSpec()
	w.note("operator: push %s", image)
}

func (w *refusedWorld) note(format string, args ...any) {
	w.trace = append(w.trace, fmt.Sprintf("t=%d ", w.tickNo)+fmt.Sprintf(format, args...))
}

// servicePass runs one production pass of the service controller.
func (w *refusedWorld) servicePass() {
	_, err := w.service.Reconcile(w.ctx, ctrl.Request{NamespacedName: w.serviceKey()})
	w.lastPassErr = err
	if err != nil {
		w.note("service pass: %s", shortErr(err))
	}
}

func shortErr(err error) string {
	s := err.Error()
	if i := strings.Index(s, ": failed calling webhook"); i > 0 {
		s = s[:i] + ": failed calling webhook"
	}
	if len(s) > 160 {
		s = s[:160]
	}
	return s
}

// replicaPasses runs the reference replica controller once per Component,
// and again while a pass asks to come back at once, up to a cap, the way
// the work queue runs an immediate requeue.
func (w *refusedWorld) replicaPasses() {
	for _, c := range w.components() {
		key := w.replicaKey(c)
		for i := 0; i < 4; i++ {
			res, err := w.replica.Reconcile(w.ctx, ctrl.Request{NamespacedName: key})
			if w.ext != nil && w.ext.afterReplicaPass != nil {
				w.ext.afterReplicaPass(c)
			}
			w.informer()
			if err != nil {
				w.note("%s replica pass: %s", c, shortErr(err))
				break
			}
			if !res.Requeue || res.RequeueAfter > 0 { //nolint:staticcheck // the bare requeue is the work queue's immediate retry
				break
			}
		}
	}
}

// kubelet schedules Pending pods, turns their containers Ready on the
// configured timing, folds the serving gate into PodReady, and lets a
// deleted pod go after one tick.
func (w *refusedWorld) kubelet() {
	pods := &corev1.PodList{}
	if err := w.cli.List(w.ctx, pods, client.InNamespace(refusedNamespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	byInstance := map[string][]*corev1.Pod{}
	for i := range pods.Items {
		pod := &pods.Items[i]
		key := instanceKeyOf(pod)
		byInstance[key] = append(byInstance[key], pod)
	}
	for i := range pods.Items {
		pod := &pods.Items[i]
		switch {
		case pod.DeletionTimestamp != nil:
			w.letPodGo(pod)
		case pod.Spec.NodeName == "" && !w.gangComplete(pod, byInstance):
		default:
			w.advancePod(pod)
		}
	}
}

func instanceKeyOf(pod *corev1.Pod) string {
	return pod.Labels[constants.OMEComponentLabel] + "/" + pod.Labels[query.LabelInstanceIdx]
}

// letPodGo removes the kubelet finalizer one tick after the deletion began,
// or after the ticks the extension names.
func (w *refusedWorld) letPodGo(pod *corev1.Pod) {
	after := 1
	if w.ext != nil && w.ext.letGoAfter != nil {
		after = w.ext.letGoAfter(pod)
	}
	if w.tickNo < w.deletedAt[pod.Name]+after {
		return
	}
	pod.Finalizers = nil
	if err := w.cli.Update(w.ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		w.t.Fatalf("let pod %s go: %v", pod.Name, err)
	}
	delete(w.deletedAt, pod.Name)
	delete(w.forceDeleted, pod.Name)
	delete(w.scheduledAt, pod.Name)
}

// advancePod places an unplaced pod, turns its containers Ready on the
// configured timing, and folds the readiness gates into PodReady; one
// status write carries what changed. An extension's rule is asked first.
func (w *refusedWorld) advancePod(pod *corev1.Pod) {
	if w.ext != nil && w.ext.advance != nil && w.ext.advance(w, pod) {
		return
	}
	changed := false
	if pod.Spec.NodeName == "" {
		pod.Spec.NodeName = "node-1"
		if err := w.cli.Update(w.ctx, pod); err != nil {
			w.t.Fatalf("schedule pod %s: %v", pod.Name, err)
		}
		w.scheduledAt[pod.Name] = w.tickNo
		setPodCondition(pod, corev1.PodScheduled, corev1.ConditionTrue, w.clock.Now())
		pod.Status.Phase = corev1.PodPending
		changed = true
	}
	readyAfter := 1
	if w.cfg.settings.gangTiming {
		readyAfter = 2
	}
	if pod.Status.Phase == corev1.PodPending && w.tickNo-w.scheduledAt[pod.Name] >= readyAfter {
		pod.Status.Phase = corev1.PodRunning
		pod.Status.PodIP = "10.0.0.1"
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, w.clock.Now())
		changed = true
	}
	ready := corev1.ConditionFalse
	if podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue && gatesSatisfied(pod) {
		ready = corev1.ConditionTrue
	}
	if podCondition(pod, corev1.PodReady) != ready {
		setPodCondition(pod, corev1.PodReady, ready, w.clock.Now())
		changed = true
	}
	if changed {
		if err := w.cli.Status().Update(w.ctx, pod); err != nil && !apierrors.IsNotFound(err) {
			w.t.Fatalf("kubelet status of %s: %v", pod.Name, err)
		}
	}
}

// gangComplete reports whether every pod of the Instance exists, the
// condition under which a gang scheduler places any of them; under the
// default timing a pod is placed as it appears.
func (w *refusedWorld) gangComplete(pod *corev1.Pod, byInstance map[string][]*corev1.Pod) bool {
	if !w.cfg.settings.gangTiming || w.cfg.shape.pods <= 1 || pod.Labels[constants.OMEComponentLabel] == string(v1beta1.RouterComponent) {
		return true
	}
	members := byInstance[instanceKeyOf(pod)]
	live := 0
	for _, m := range members {
		if m.DeletionTimestamp == nil && m.Labels[query.LabelInstanceIncarnation] == pod.Labels[query.LabelInstanceIncarnation] {
			live++
		}
	}
	return int32(live) >= w.cfg.shape.pods
}

func gatesSatisfied(pod *corev1.Pod) bool {
	for _, gate := range pod.Spec.ReadinessGates {
		if podCondition(pod, gate.ConditionType) != corev1.ConditionTrue {
			return false
		}
	}
	return true
}

func podCondition(pod *corev1.Pod, t corev1.PodConditionType) corev1.ConditionStatus {
	for _, c := range pod.Status.Conditions {
		if c.Type == t {
			return c.Status
		}
	}
	return corev1.ConditionUnknown
}

func setPodCondition(pod *corev1.Pod, t corev1.PodConditionType, status corev1.ConditionStatus, now time.Time) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == t {
			if pod.Status.Conditions[i].Status != status {
				pod.Status.Conditions[i].Status = status
				pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(now)
			}
			return
		}
	}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: t, Status: status, LastTransitionTime: metav1.NewTime(now)})
}

// endpoints lists, for every Service with a selector, the Running and
// Ready pods it selects, in one EndpointSlice per Service, the way the
// endpoints controller does; a Terminating pod leaves the slice.
func (w *refusedWorld) endpoints() {
	services := &corev1.ServiceList{}
	if err := w.cli.List(w.ctx, services, client.InNamespace(refusedNamespace)); err != nil {
		w.t.Fatalf("list services: %v", err)
	}
	pods := &corev1.PodList{}
	if err := w.cli.List(w.ctx, pods, client.InNamespace(refusedNamespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	for i := range services.Items {
		svc := &services.Items[i]
		if len(svc.Spec.Selector) == 0 {
			continue
		}
		selector := labels.SelectorFromSet(svc.Spec.Selector)
		var endpoints []discoveryv1.Endpoint
		for j := range pods.Items {
			pod := &pods.Items[j]
			if !selector.Matches(labels.Set(pod.Labels)) {
				continue
			}
			if endpoint, listed := w.endpointOf(svc, pod); listed {
				endpoints = append(endpoints, endpoint)
			}
		}
		sort.Slice(endpoints, func(a, b int) bool { return endpoints[a].TargetRef.Name < endpoints[b].TargetRef.Name })
		slice := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{Name: svc.Name + "-slice", Namespace: refusedNamespace}}
		err := w.cli.Get(w.ctx, client.ObjectKeyFromObject(slice), slice)
		switch {
		case apierrors.IsNotFound(err):
			slice.Labels = map[string]string{discoveryv1.LabelServiceName: svc.Name}
			slice.AddressType = discoveryv1.AddressTypeIPv4
			slice.Endpoints = endpoints
			if err := w.cli.Create(w.ctx, slice); err != nil {
				w.t.Fatalf("create slice of %s: %v", svc.Name, err)
			}
		case err != nil:
			w.t.Fatalf("read slice of %s: %v", svc.Name, err)
		default:
			if endpointNames(slice.Endpoints) == endpointNames(endpoints) {
				continue
			}
			slice.Endpoints = endpoints
			if err := w.cli.Update(w.ctx, slice); err != nil {
				w.t.Fatalf("update slice of %s: %v", svc.Name, err)
			}
		}
	}
}

// endpointOf is how the endpoints controller lists one pod a Service
// selects: by the extension's rule when it has one, else a Running and
// Ready pod that is not being deleted, listed Ready.
func (w *refusedWorld) endpointOf(svc *corev1.Service, pod *corev1.Pod) (discoveryv1.Endpoint, bool) {
	if w.ext != nil && w.ext.endpoint != nil {
		return w.ext.endpoint(svc, pod)
	}
	if pod.DeletionTimestamp != nil || pod.Status.Phase != corev1.PodRunning || podCondition(pod, corev1.PodReady) != corev1.ConditionTrue {
		return discoveryv1.Endpoint{}, false
	}
	return discoveryv1.Endpoint{
		Addresses:  []string{"10.0.0.1"},
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true)},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
	}, true
}

// endpointNames is a listing as the pods it names, each with the
// conditions that differ from a plain Ready endpoint, so a listing that
// keeps its pods and moves a condition reads as changed.
func endpointNames(eps []discoveryv1.Endpoint) string {
	names := make([]string, 0, len(eps))
	for _, ep := range eps {
		name := ep.TargetRef.Name
		if ep.Conditions.Ready != nil && !*ep.Conditions.Ready {
			name += "/not-ready"
		}
		if ep.Conditions.Serving != nil && !*ep.Conditions.Serving {
			name += "/not-serving"
		}
		if ep.Conditions.Terminating != nil && *ep.Conditions.Terminating {
			name += "/terminating"
		}
		names = append(names, name)
	}
	return strings.Join(names, ",")
}

// tick is one step of the world: the service pass, the replica passes,
// the kubelet, the endpoints controller, and the clock moving on.
func (w *refusedWorld) tick() {
	w.tickNo++
	w.ticks++
	if w.windowCloses > 0 && w.tickNo > w.windowCloses {
		w.refuse.set(refuseNothing)
		w.windowCloses = 0
		w.note("apiserver: the refusal window closed")
	}
	w.servicePass()
	w.replicaPasses()
	if w.ext != nil && w.ext.afterPasses != nil {
		w.ext.afterPasses(w)
	}
	w.refuse.own(func() {
		w.kubelet()
		w.informer()
		w.endpoints()
	})
	w.clock.Step(refusedTickLength)
	w.observe()
	w.trace = append(w.trace, fmt.Sprintf("t=%d %s", w.tickNo, w.previous.picture))
}

// expectationKey is the key the pod watch handler observes creates and
// deletes under: the name prefix, the Component and the Instance index.
type expectationKey struct {
	owner     string
	component workloadtypes.ComponentType
	instance  int32
}

// informer plays the pod watch handler: every pod that appeared since the
// last delivery is an observed create, every pod gone an observed delete.
func (w *refusedWorld) informer() {
	list := &corev1.PodList{}
	if err := w.cli.List(w.ctx, list, client.InNamespace(refusedNamespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	seen := map[string]bool{}
	for i := range list.Items {
		pod := &list.Items[i]
		seen[pod.Name] = true
		if _, known := w.knownPods[pod.Name]; known {
			continue
		}
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.Labels[query.LabelManagedBy] != query.ManagedByOMENative {
			continue
		}
		key := expectationKey{owner: pod.Labels[constants.InferenceServicePodLabelKey], component: workloadtypes.ComponentType(pod.Labels[constants.OMEComponentLabel]), instance: idx}
		w.knownPods[pod.Name] = key
		w.replica.Expectations.ObservedCreate(refusedNamespace, key.owner, key.component, key.instance)
		image := ""
		if len(pod.Spec.Containers) > 0 {
			image = pod.Spec.Containers[0].Image
		}
		w.podImages[pod.Name] = image
		w.newPods[pod.Name] = image
	}
	for name, key := range w.knownPods {
		if seen[name] {
			continue
		}
		delete(w.knownPods, name)
		delete(w.podImages, name)
		w.replica.Expectations.ObservedDelete(refusedNamespace, key.owner, key.component, key.instance)
	}
}

// podView is one pod as the readings see it.
type podView struct {
	component v1beta1.ComponentType
	instance  string
	revision  string
	routed    bool
	serving   bool
	leaving   bool
	image     string
}

// pods reads every pod of the service.
func (w *refusedWorld) pods() []podView {
	list := &corev1.PodList{}
	if err := w.cli.List(w.ctx, list, client.InNamespace(refusedNamespace)); err != nil {
		w.t.Fatalf("list pods: %v", err)
	}
	out := make([]podView, 0, len(list.Items))
	for i := range list.Items {
		pod := &list.Items[i]
		image := ""
		if len(pod.Spec.Containers) > 0 {
			image = pod.Spec.Containers[0].Image
		}
		out = append(out, podView{
			component: v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel]),
			instance:  pod.Labels[query.LabelInstanceIdx],
			revision:  pod.Labels[query.LabelRevisionHash],
			routed:    query.RoutedRunner(pod),
			serving:   pod.DeletionTimestamp == nil && pod.Status.Phase == corev1.PodRunning && podCondition(pod, corev1.PodReady) == corev1.ConditionTrue,
			leaving:   pod.DeletionTimestamp != nil,
			image:     image,
		})
	}
	return out
}

// picture is one line per Component: pods per revision, serving and
// total, and the traffic the persisted status names.
func (w *refusedWorld) picture() string {
	isvc := &v1beta1.InferenceService{}
	if err := w.cli.Get(w.ctx, w.serviceKey(), isvc); err != nil {
		w.t.Fatalf("read service: %v", err)
	}
	pods := w.pods()
	var parts []string
	for _, c := range w.components() {
		serving := map[string]int{}
		total := map[string]int{}
		for _, p := range pods {
			if p.component != c || !p.routed {
				continue
			}
			total[p.revision]++
			if p.serving {
				serving[p.revision]++
			}
		}
		var revs []string
		for rev := range total {
			revs = append(revs, rev)
		}
		sort.Strings(revs)
		var cells []string
		for _, rev := range revs {
			cells = append(cells, fmt.Sprintf("%s=%d/%d", shortRev(rev), serving[rev], total[rev]))
		}
		var traffic []string
		for _, tt := range isvc.Status.Components[c].Traffic {
			traffic = append(traffic, fmt.Sprintf("%s:%d", shortRev(revisionHashOf(tt.RevisionName)), tt.Percent))
		}
		parts = append(parts, fmt.Sprintf("%s[%s traffic %s]", c, strings.Join(cells, " "), strings.Join(traffic, ",")))
	}
	return strings.Join(parts, " ")
}

func shortRev(rev string) string {
	if i := strings.LastIndex(rev, "-"); i >= 0 && i+1 < len(rev) {
		rev = rev[i+1:]
	}
	if len(rev) > 6 {
		rev = rev[:6]
	}
	return rev
}

// refusedSnapshot is the world at one instant: every object of the fake
// cluster and the world's own bookkeeping, enough to rebuild the client
// and both controllers and go on from there.
type refusedSnapshot struct {
	objects     []client.Object
	clockAt     time.Time
	tickNo      int
	created     int
	scheduledAt map[string]int
	deletedAt   map[string]int
	knownPods   map[string]expectationKey
	podImages   map[string]string
	images      map[v1beta1.ComponentType]string
	counts      map[v1beta1.ComponentType]int32
	partition   int32
	strategies  [2]v1beta1.UpdateStrategyType
	// ext is the extension's own bookkeeping at the instant.
	ext any
}

// refusedListKinds are the kinds the two controllers and the model write.
func refusedListKinds() []client.ObjectList {
	return []client.ObjectList{
		&v1beta1.InferenceServiceList{}, &v1beta1.InferenceReplicaList{}, &v1beta1.ServingRuntimeList{},
		&corev1.PodList{}, &corev1.ServiceList{}, &corev1.ServiceAccountList{}, &corev1.NodeList{}, &corev1.ConfigMapList{},
		&discoveryv1.EndpointSliceList{}, &appsv1.ControllerRevisionList{}, &policyv1.PodDisruptionBudgetList{},
		&autoscalingv2.HorizontalPodAutoscalerList{}, &gatewayapiv1.HTTPRouteList{},
	}
}

func (w *refusedWorld) snapshot() *refusedSnapshot {
	w.t.Helper()
	snap := &refusedSnapshot{
		clockAt: w.clock.Now(), tickNo: w.tickNo, created: w.created,
		scheduledAt: copyIntMap(w.scheduledAt), deletedAt: copyIntMap(w.deletedAt),
		knownPods: map[string]expectationKey{}, images: map[v1beta1.ComponentType]string{}, counts: map[v1beta1.ComponentType]int32{},
		partition: w.partition, strategies: [2]v1beta1.UpdateStrategyType{w.cfg.settings.prefill, w.cfg.settings.decode},
	}
	for k, v := range w.knownPods {
		snap.knownPods[k] = v
	}
	snap.podImages = map[string]string{}
	for k, v := range w.podImages {
		snap.podImages[k] = v
	}
	for k, v := range w.images {
		snap.images[k] = v
	}
	for k, v := range w.counts {
		snap.counts[k] = v
	}
	if w.ext != nil && w.ext.snapshot != nil {
		snap.ext = w.ext.snapshot()
	}
	for _, list := range refusedListKinds() {
		if err := w.cli.List(w.ctx, list); err != nil {
			w.t.Fatalf("snapshot list %T: %v", list, err)
		}
		items, err := apimeta.ExtractList(list)
		if err != nil {
			w.t.Fatalf("snapshot extract %T: %v", list, err)
		}
		for _, item := range items {
			obj, ok := item.DeepCopyObject().(client.Object)
			if !ok {
				continue
			}
			obj.SetResourceVersion("")
			snap.objects = append(snap.objects, obj)
		}
	}
	return snap
}

func copyIntMap(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// restore rebuilds the world from snap: a fresh client over the objects,
// fresh controllers, the clock and the bookkeeping as they were.
func (w *refusedWorld) restore(snap *refusedSnapshot) {
	w.t.Helper()
	w.clock = clocktesting.NewFakeClock(snap.clockAt)
	w.tickNo = snap.tickNo
	w.created = snap.created
	w.scheduledAt = copyIntMap(snap.scheduledAt)
	w.deletedAt = copyIntMap(snap.deletedAt)
	w.forceDeleted = map[string]bool{}
	w.knownPods = map[string]expectationKey{}
	for k, v := range snap.knownPods {
		w.knownPods[k] = v
	}
	w.podImages = map[string]string{}
	for k, v := range snap.podImages {
		w.podImages[k] = v
	}
	w.newPods = map[string]string{}
	w.everUp = map[v1beta1.ComponentType]map[string]bool{}
	w.windowCloses, w.pushBackAt, w.rejected, w.resized, w.strategyEdited = 0, 0, "", false, false
	w.previous = nil
	for k, v := range snap.images {
		w.images[k] = v
	}
	for k, v := range snap.counts {
		w.counts[k] = v
	}
	w.partition = snap.partition
	w.cfg.settings.prefill, w.cfg.settings.decode = snap.strategies[0], snap.strategies[1]
	w.refuse = &refusals{}
	w.events = &recordedEvents{}
	w.trace = nil
	w.lastPassErr = nil
	if w.ext != nil && w.ext.restore != nil {
		w.ext.restore(snap.ext)
	}
	objs := make([]client.Object, 0, len(snap.objects))
	for _, obj := range snap.objects {
		objs = append(objs, obj.DeepCopyObject().(client.Object))
	}
	w.build(objs)
}

// refusedMoment names where in a roll a probe starts.
type refusedMoment uint8

const (
	atIdle refusedMoment = iota
	atSettling
	atRotating
	atDraining
	atLast
	momentCount
)

func (m refusedMoment) String() string {
	return [...]string{"idle", "settling", "rotating", "draining", "last"}[m]
}

// tickReading is what the readings see at the end of a tick.
type tickReading struct {
	tick int
	kind refusedKind
	// traffic is the weight per revision the persisted status names, and
	// serving the routed pods that serve per revision, per Component.
	traffic map[v1beta1.ComponentType]map[string]int32
	serving map[v1beta1.ComponentType]map[string]int32
	// up is the Instances with a serving routed pod, down the Instances
	// that served on this path and serve nothing now, and above the routed
	// pods beyond the Instance count, per Component.
	up, down, above map[v1beta1.ComponentType]int32
	// servingByImage is the routed pods that serve per image, over the
	// rolling Components.
	servingByImage map[string]int32
	settled        bool
	picture        string
}

// refusedFinding is the first example of a class on a configuration.
type refusedFinding struct {
	message, path, state string
}

func (w *refusedWorld) record(class, format string, args ...any) {
	w.classes[class]++
	if _, seen := w.findings[class]; !seen {
		w.findings[class] = refusedFinding{message: fmt.Sprintf(format, args...), path: w.path + " " + strings.Join(w.trace, "; "), state: w.picture()}
	}
}

func (w *refusedWorld) budgetOf(count int32) int32 {
	tenth := (count + 9) / 10
	if tenth < 1 {
		tenth = 1
	}
	return tenth
}

func (w *refusedWorld) strategyOf(c v1beta1.ComponentType) v1beta1.UpdateStrategyType {
	switch c {
	case v1beta1.EngineComponent:
		return w.cfg.settings.prefill
	case v1beta1.DecoderComponent:
		return w.cfg.settings.decode
	}
	return v1beta1.UpdateStrategySurgeThenDrain
}

// observe reads the world at the end of a tick and records every class the
// readings name.
func (w *refusedWorld) observe() {
	isvc := &v1beta1.InferenceService{}
	if err := w.cli.Get(w.ctx, w.serviceKey(), isvc); err != nil {
		w.t.Fatalf("read service: %v", err)
	}
	pods := w.pods()
	r := &tickReading{tick: w.tickNo, kind: w.refuse.current(),
		traffic: map[v1beta1.ComponentType]map[string]int32{}, serving: map[v1beta1.ComponentType]map[string]int32{},
		up: map[v1beta1.ComponentType]int32{}, down: map[v1beta1.ComponentType]int32{}, above: map[v1beta1.ComponentType]int32{}, servingByImage: map[string]int32{}}
	settled := true
	for _, c := range w.components() {
		r.traffic[c] = map[string]int32{}
		for _, tt := range isvc.Status.Components[c].Traffic {
			r.traffic[c][revisionHashOf(tt.RevisionName)] = tt.Percent
		}
		counts := w.countPods(c, pods, r)
		w.readInstances(c, counts, r)
		if !w.componentSettled(c, counts, r) {
			settled = false
		}
		w.readBudgets(c, r)
	}
	r.settled = settled
	r.picture = w.picture()
	w.seen[r.picture] = true
	w.readTraffic(r)
	w.readRejected(r)
	w.newPods = map[string]string{}
	w.previous = r
	if w.ext != nil && w.ext.observe != nil {
		w.ext.observe(w)
	}
}

// podCounts is one Component's pods at the end of a tick.
type podCounts struct {
	routed, leaving, offSpecImage int32
	upByIndex                     map[string]bool
}

// countPods reads the Component's pods into r.serving and r.servingByImage
// and returns the counts the other readings use.
func (w *refusedWorld) countPods(c v1beta1.ComponentType, pods []podView, r *tickReading) podCounts {
	r.serving[c] = map[string]int32{}
	counts := podCounts{upByIndex: map[string]bool{}}
	for _, p := range pods {
		if p.component != c {
			continue
		}
		if p.leaving {
			counts.leaving++
			continue
		}
		if p.image != w.images[c] {
			counts.offSpecImage++
		}
		if !p.routed {
			continue
		}
		counts.routed++
		if !p.serving {
			continue
		}
		r.serving[c][p.revision]++
		counts.upByIndex[p.instance] = true
		if c != v1beta1.RouterComponent {
			r.servingByImage[p.image]++
		}
	}
	return counts
}

// readInstances records the Instances that serve, the Instances that
// served on this path and serve nothing now, and the routed pods beyond
// the count.
func (w *refusedWorld) readInstances(c v1beta1.ComponentType, counts podCounts, r *tickReading) {
	if w.everUp[c] == nil {
		w.everUp[c] = map[string]bool{}
	}
	for idx := range counts.upByIndex {
		w.everUp[c][idx] = true
	}
	count := w.counts[c]
	var known, served int32
	for idx := range w.everUp[c] {
		if instanceIndexBelow(idx, count) {
			known++
		}
	}
	for _, n := range r.serving[c] {
		served += n
	}
	if known > served {
		r.down[c] = known - served
	}
	r.up[c] = int32(len(counts.upByIndex))
	if counts.routed > count {
		r.above[c] = counts.routed - count
	}
}

// componentSettled reads a Component at rest: the replica promoted, every
// Instance serving, nothing leaving, and the pods and the weights on one
// revision, or on two with a partition keeping prefill Instances where
// they were. The engine holds the lowest-indexed Instances still off the
// target, up to the partition, so after a rollback the held ones can be
// fewer than the partition: the Instances that moved during the window.
func (w *refusedWorld) componentSettled(c v1beta1.ComponentType, counts podCounts, r *tickReading) bool {
	count := w.counts[c]
	held := int32(0)
	if c == v1beta1.EngineComponent && w.partition > 0 {
		held = min(w.partition, count)
	}
	offSpec := counts.offSpecImage / w.podsPerInstance(c)
	if offSpec > held || offSpec >= count {
		return false
	}
	ir := &v1beta1.InferenceReplica{}
	if err := w.cli.Get(w.ctx, w.replicaKey(c), ir); err != nil || !w.replicaSettled(ir, count, offSpec) {
		return false
	}
	oneRevision := len(r.serving[c]) == 1 && len(r.traffic[c]) == 1 && offSpec == 0
	twoRevisions := offSpec > 0 && len(r.serving[c]) == 2 && len(r.traffic[c]) == 2
	return counts.leaving == 0 && r.up[c] == count && (oneRevision || twoRevisions)
}

// revisionHashOf is the revision hash a per-revision Service name or a
// ControllerRevision name ends with; a bare hash is returned as it is.
func revisionHashOf(name string) string {
	if i := strings.LastIndex(name, "-rev-"); i >= 0 {
		return name[i+len("-rev-"):]
	}
	return name
}

// replicaSettled reads a replica at rest: every Instance Ready, and either
// all of them on the spec's revision or the held ones kept where they were.
func (w *refusedWorld) replicaSettled(ir *v1beta1.InferenceReplica, count, held int32) bool {
	st := ir.Status
	if st.UpdateRevision == "" || st.Replicas != count || st.ReadyReplicas != count {
		return false
	}
	if held == 0 {
		return st.UpdatedReadyReplicas == count && st.UpdateRevision == st.CurrentRevision
	}
	return st.UpdatedReadyReplicas == count-held
}

// podsPerInstance is how many pods an Instance of c runs.
func (w *refusedWorld) podsPerInstance(c v1beta1.ComponentType) int32 {
	if c == v1beta1.RouterComponent || w.cfg.shape.pods < 1 {
		return 1
	}
	return w.cfg.shape.pods
}

func instanceIndexBelow(idx string, count int32) bool {
	var n int32
	if _, err := fmt.Sscanf(idx, "%d", &n); err != nil {
		return true
	}
	return n < count
}

// readBudgets names a Component with more Instances down than its
// unavailability budget, or more routed pods above its count than its
// surge budget.
func (w *refusedWorld) readBudgets(c v1beta1.ComponentType, r *tickReading) {
	count := w.counts[c]
	strategy := w.strategyOf(c)
	var maxUnavailable, maxSurge int32
	if strategy == v1beta1.UpdateStrategySurgeThenDrain || (w.strategyEdited && c == v1beta1.EngineComponent) {
		maxSurge = w.budgetOf(count)
	}
	if strategy != v1beta1.UpdateStrategySurgeThenDrain || (w.strategyEdited && c == v1beta1.EngineComponent) {
		maxUnavailable = w.budgetOf(count)
	}
	if r.down[c] > maxUnavailable {
		w.record("unavailable-budget-exceeded/"+r.kind.String(), "%s has %d Instances down against a budget of %d", c, r.down[c], maxUnavailable)
	}
	if r.above[c] > maxSurge {
		w.record("surge-budget-exceeded/"+r.kind.String(), "%s has %d routed pods above its count of %d against a surge budget of %d", c, r.above[c], count, maxSurge)
	}
}

// readTraffic names a revision that carries weight with no serving pod
// while another revision serves, and a revision that serves with no
// weight, when the picture stands at the end of two ticks in a row: the
// pass of the second tick read the pods of the first and did not follow
// them.
func (w *refusedWorld) readTraffic(r *tickReading) {
	if w.previous == nil {
		return
	}
	// The class carries the refusal the picture began under: the pass of
	// the second tick may run after the window closed and still publish
	// what the first tick's failed pass left.
	kind := w.previous.kind
	if kind == refuseNothing {
		kind = r.kind
	}
	if kind == refuseStatusWrite {
		// The write that publishes the weights is the refused one; the
		// picture is the refusal itself, read as such.
		w.readPublicationRefused(r)
		return
	}
	for _, c := range w.components() {
		for rev, pct := range r.traffic[c] {
			if pct == 0 || r.serving[c][rev] > 0 || len(r.serving[c]) == 0 {
				continue
			}
			if w.previous.traffic[c][rev] > 0 && w.previous.serving[c][rev] == 0 && len(w.previous.serving[c]) > 0 {
				w.record("traffic-on-unserved-revision/"+kind.String(), "%s: %d%% of the traffic names revision %s, which has no serving pod, while %s serves", c, pct, shortRev(rev), servingList(r.serving[c]))
			}
		}
		if len(r.traffic[c]) == 0 {
			continue
		}
		for rev, n := range r.serving[c] {
			if n == 0 || r.traffic[c][rev] > 0 {
				continue
			}
			if w.previous.serving[c][rev] > 0 && w.previous.traffic[c][rev] == 0 && len(w.previous.traffic[c]) > 0 {
				w.record("serving-revision-without-weight/"+kind.String(), "%s: revision %s serves with %d pods and carries no weight; the weights name %s", c, shortRev(rev), n, trafficList(r.traffic[c]))
			}
		}
	}
}

// readPublicationRefused counts the ticks the published weights stand
// behind the pods while status writes are refused.
func (w *refusedWorld) readPublicationRefused(r *tickReading) {
	for _, c := range w.components() {
		for rev, pct := range r.traffic[c] {
			if pct > 0 && r.serving[c][rev] == 0 && len(r.serving[c]) > 0 {
				w.record("publication-refused", "%s: the weights still name %s while status writes are refused", c, shortRev(rev))
				return
			}
		}
	}
}

func servingList(m map[string]int32) string {
	var parts []string
	for rev, n := range m {
		if n > 0 {
			parts = append(parts, fmt.Sprintf("%s (%d)", shortRev(rev), n))
		}
	}
	sort.Strings(parts)
	return strings.Join(parts, ", ")
}

func trafficList(m map[string]int32) string {
	var parts []string
	for rev, pct := range m {
		parts = append(parts, fmt.Sprintf("%s:%d", shortRev(rev), pct))
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// readRejected names, after the operator's push back, a new pod built
// toward the revision the operator rejected, and an old pod taken out of
// rotation by the move toward it: the pods serving the kept revision fall
// while a pod of the rejected one serves.
func (w *refusedWorld) readRejected(r *tickReading) {
	if w.pushBackAt == 0 || w.tickNo <= w.pushBackAt {
		return
	}
	for name, image := range w.newPods {
		if image == w.rejected && !strings.Contains(name, "-router-") {
			w.record("start-toward-rejected-revision/"+r.kind.String(), "pod %s was created on %s, %d ticks after the operator rolled back to %s", name, image, w.tickNo-w.pushBackAt, w.images[v1beta1.EngineComponent])
		}
	}
	if w.resized || w.previous == nil {
		return
	}
	kept := w.images[v1beta1.EngineComponent]
	if r.servingByImage[kept] < w.previous.servingByImage[kept] && r.servingByImage[w.rejected] > 0 {
		w.record("completion-onto-rejected-revision/"+r.kind.String(), "the pods serving %s, the revision the operator rolled back to, fell from %d to %d while %d serve the rejected %s, %d ticks after the rollback", kept, w.previous.servingByImage[kept], r.servingByImage[kept], r.servingByImage[w.rejected], w.rejected, w.tickNo-w.pushBackAt)
	}
}

// holdText is what the replicas say holds them: the hold on each replica
// and the open operations.
func (w *refusedWorld) holdText() string {
	var parts []string
	for _, c := range w.components() {
		ir := &v1beta1.InferenceReplica{}
		if err := w.cli.Get(w.ctx, w.replicaKey(c), ir); err != nil {
			parts = append(parts, fmt.Sprintf("%s: %v", c, err))
			continue
		}
		part := fmt.Sprintf("%s cur=%s upd=%s updatedReady=%d/%d", c, shortRev(ir.Status.CurrentRevision), shortRev(ir.Status.UpdateRevision), ir.Status.UpdatedReadyReplicas, ir.Status.Replicas)
		if ir.Status.RolloutHold != nil {
			part += fmt.Sprintf(" hold=%s: %s", ir.Status.RolloutHold.Gate, ir.Status.RolloutHold.Reason)
		}
		parts = append(parts, part)
	}
	if w.lastPassErr != nil {
		parts = append(parts, "service pass: "+shortErr(w.lastPassErr))
	}
	return strings.Join(parts, "; ")
}

// playOut ticks until the world settles with no window open, or the tick
// bound passes. Settled means every Component at its count on the image
// the spec names, nothing leaving, the replica promoted, one revision
// weighted at 100.
func (w *refusedWorld) playOut(maxTicks int) bool {
	settledTicks := 0
	for i := 0; i < maxTicks; i++ {
		w.tick()
		if w.windowCloses == 0 && w.previous.settled {
			settledTicks++
			if settledTicks >= 2 {
				return true
			}
		} else {
			settledTicks = 0
		}
	}
	return false
}

// classifyEnd records how a probe ended.
func (w *refusedWorld) classifyEnd(settled bool) {
	if settled {
		w.classes["complete"]++
		return
	}
	w.record("holds-forever/"+w.refuse.current().String(), "the roll did not finish within the tick bound: %s", w.holdText())
}

// reachIdle builds the fleet at version 1 and waits for it to settle.
func (w *refusedWorld) reachIdle() {
	w.t.Helper()
	w.path = "build"
	if !w.playOut(40) {
		w.t.Fatalf("the fleet never settled at version 1: %s", w.holdText())
	}
}

// captureMoments rolls version 1 to version 2 with nothing refused and
// keeps a snapshot at each moment of the roll.
func (w *refusedWorld) captureMoments(maxTicks int) map[refusedMoment]*refusedSnapshot {
	w.t.Helper()
	snaps := map[refusedMoment]*refusedSnapshot{atIdle: w.snapshot()}
	w.path = "reference roll"
	w.push(refusedImageV2)
	for i := 0; i < maxTicks; i++ {
		w.tick()
		w.keepMoments(snaps, w.prefillRoll(refusedImageV1, refusedImageV2))
		if w.previous.settled && w.windowCloses == 0 {
			break
		}
	}
	if !w.previous.settled {
		w.t.Fatalf("the reference roll never settled: %s", w.holdText())
	}
	for _, class := range []string{"traffic-on-unserved-revision/none", "serving-revision-without-weight/none", "unavailable-budget-exceeded/none", "surge-budget-exceeded/none"} {
		if f, found := w.findings[class]; found {
			w.t.Errorf("the reference roll with nothing refused shows %s: %s\n  state: %s", class, f.message, f.state)
		}
	}
	return snaps
}

// prefillRollView is where the prefill side's roll stands: whether a pod
// of the target exists and serves, whether an old pod is leaving, and how
// many Instances still run the old image.
type prefillRollView struct {
	newExists, newServes, oldLeaving bool
	oldInstances                     int32
}

func (w *refusedWorld) prefillRoll(old, target string) prefillRollView {
	var v prefillRollView
	oldSeen := map[string]bool{}
	for _, p := range w.pods() {
		if p.component != v1beta1.EngineComponent || !p.routed {
			continue
		}
		switch p.image {
		case target:
			v.newExists = true
			v.newServes = v.newServes || p.serving
		case old:
			if p.leaving {
				v.oldLeaving = true
			} else if !oldSeen[p.instance] {
				oldSeen[p.instance] = true
				v.oldInstances++
			}
		}
	}
	return v
}

// keepMoments takes the snapshot of each moment the first time the roll
// reaches it.
func (w *refusedWorld) keepMoments(snaps map[refusedMoment]*refusedSnapshot, v prefillRollView) {
	moved := v.oldInstances < w.cfg.shape.prefill
	reached := map[refusedMoment]bool{
		atSettling: v.newExists || moved,
		atRotating: v.newServes && moved,
		atDraining: snaps[atRotating] != nil && v.oldInstances >= 1 && v.oldInstances <= w.budgetOf(w.cfg.shape.prefill),
		atLast:     snaps[atDraining] != nil && v.oldInstances == 0 && !v.oldLeaving,
	}
	for _, m := range []refusedMoment{atSettling, atRotating, atDraining, atLast} {
		if snaps[m] == nil && reached[m] {
			snaps[m] = w.snapshot()
		}
	}
}

// Readiness and rollout decisions follow the pods that can serve.

// This file reads what a replica counts as Available, Ready and Serving
// while a pod is listed by its Component's headless Service and is not
// Ready. The real service pass and the real replica controller
// drive a prefill/decode roll on the fake API server that refusedWorld
// gives both controllers, so every count and every gate
// is the engine's own code: the publication (status.AvailablePodSet,
// status.CountAvailablePods and status.CountersForInstance through
// workload.ComponentObservation.TakeInlineV1Publication), the roll's own
// budget (updateAdmission.admit over escalation.BudgetDenies with
// ops.InstanceNotServingOutsideRoll and ops.RolledInstanceNotServing), the
// group's budget and the prefill/decode pairing
// (coordination.EvaluateUpdateGate), and the Ready conditions of the
// replica (computeReadyCondition) and of the service
// (status.TopLevelComponentReadyFromLifecycle).
//
// The cluster of this model lists pods as the EndpointSlice controller
// does. A pod is listed from the moment it has an address, which the
// kubelet gives it when it is placed, until it is gone. A Service that
// publishes not-ready addresses, as the Component's headless Service does
// for peer discovery, lists every such pod as ready; every other Service
// lists a pod as ready only while the pod is Ready and is not being
// deleted. So a pod that starts, a pod whose readiness probe fails and a
// pod whose node stopped reporting are all listed by the headless Service
// and not Ready.
//
// The moves. Every runner that starts takes 15 s to pass its readiness
// probe; every runner that comes up fails its probe once, 5 s after it
// first passed; one pod's probe fails for a minute, or for good, at a
// moment of the roll; a node's kubelet stops for a minute, and the node
// lifecycle controller takes Ready away from its pods and changes nothing
// else on them; the manager restarts as a probe fails and again as it
// recovers. Each on single pods and on gangs, under RecreatePod,
// SurgeThenDrain and InPlaceIfPossible, with a minReadySeconds window of
// 0 and of 30 s.
//
// The readings, at every tick. A replica never publishes more Available
// Instances than it had Instances whose every pod was Ready, for the
// window, when its pass ran, and never fewer than the Instances that stood
// so for two ticks. A drain-first roll takes a serving Instance out only
// while the Instances that serve stay within the budget, whoever took the
// others down; a surge takes one out only once its replacement serves. A
// gang that serves through its leader beside a worker that is not Ready
// is read as short of a member, apart by whether the roll has moved it. A
// replica does not read every Instance Ready while one of them has served
// nothing for two ticks, and no Ready condition goes from one reading to
// another and back while no pod changed. Every roll ends once the pods
// are Ready again; a roll beside a pod that never is again ends with every
// other Instance moved, or says what it waits on.
//
// OME_AVAILABLE_MEANS_READY_HUNT=full widens the shapes, the moments and
// the random runs; OME_AVAILABLE_MEANS_READY_HUNT_ONLY=<text> keeps the
// configurations whose name carries the text.

const (
	availableHuntEnv = "OME_AVAILABLE_MEANS_READY_HUNT"
	availableOnlyEnv = "OME_AVAILABLE_MEANS_READY_HUNT_ONLY"
	// availablePodIP is the address a pod's sandbox gets when the pod is
	// placed, before any container runs.
	availablePodIP = "10.0.0.1"
	// availableMinuteTicks is a minute of five-second ticks: how long a
	// failing readiness probe or a stopped kubelet stands in the probes.
	availableMinuteTicks = 12
	// availableSlowStartTicks is how long a started runner takes to pass
	// its readiness probe under the slow start: 15 s.
	availableSlowStartTicks = 3
	// availableFlapTicks is how long a runner that just came up fails its
	// probe again under the comeback flap: 10 s.
	availableFlapTicks = 2
	// availableWindowSeconds is the minReadySeconds window the chart names
	// for an operator who opts in.
	availableWindowSeconds = 30
	// availableForGood is a probe failure that outlasts every run.
	availableForGood = 1 << 20
	// availableChartCoordination is the chart's coordination block.
	availableChartCoordination = "ome.controller.coordination"
)

// availableConfig is one configuration: the service-pass world's shape and
// settings, and the minReadySeconds window of both sides.
type availableConfig struct {
	refusedConfig
	window int32
}

// availableConfigData renders the operator ConfigMap from the chart as it
// ships: its lifecycle block (a pod grace of a minute, the retry schedule,
// no force-delete policy, the prefill/decode rules) and its coordination
// block.
func availableConfigData(t *testing.T) map[string]string {
	t.Helper()
	render := func(path string) string {
		block := map[string]any{}
		if err := testingutils.ShippedChartValue(path, &block); err != nil {
			t.Fatalf("read the chart's %s block: %v", path, err)
		}
		b, err := json.Marshal(block)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	return map[string]string{"lifecycle": render(ratioHoldChartLifecycle), "coordination": render(availableChartCoordination)}
}

// availableWorld is the service-pass world with this model's cluster rules
// and readings.
type availableWorld struct {
	*refusedWorld
	cfg availableConfig
	// podGrace is the pod grace of the operator config.
	podGrace time.Duration

	// slowStart makes every runner that starts take the slow start to pass
	// its probe; flapTicks, when positive, makes every runner that comes up
	// fail its probe once for that long; lostNode is the second node's
	// kubelet stopped.
	slowStart bool
	flapTicks int
	lostNode  bool
	// passesFrom is the tick from which a runner's readiness probe passes,
	// and failFrom and failUntil the ticks between which it fails again,
	// by pod UID.
	passesFrom, failFrom, failUntil map[types.UID]int
	// flapped names the runners that already failed once after coming up.
	flapped map[types.UID]bool
	// stoppedFrom and stoppedUntil bound the ticks the kubelet under one
	// pod is stopped, by pod UID: a node of its own that stopped reporting.
	stoppedFrom, stoppedUntil map[types.UID]int
	// nodeBackAt and restartAt are the ticks a stopped kubelet comes back
	// and the manager restarts again; zero when neither is due.
	nodeBackAt, restartAt int
	// broken names the pod a probe keeps unready, for the end reading.
	broken types.UID

	// before is each side at the end of the previous tick and beforeThat
	// at the end of the tick before it; history is, per Ready condition,
	// its two readings before the current one.
	before, beforeThat map[v1beta1.ComponentType]*availableSide
	history            map[string]availableHistory
	// listedNotReady counts the ticks that ended with a pod listed as
	// ready by a headless Service while the pod was not Ready.
	listedNotReady int
	// listedShort counts the passes that read an Instance with every pod
	// listed and one of them not Ready; insideWindow the passes that read
	// a pod Ready for less than the window; waitedBeside the passes that
	// took no serving Instance out of a side still rolling while the
	// cluster kept one of its Instances from serving.
	listedShort, insideWindow, waitedBeside int
	// A routed leader can still serve while its moved worker is on a stopped node.
	waitedBesideStoppedWorker bool
	waitedForUnmovedWorker    bool
}

// availableState is the model's bookkeeping a snapshot carries.
type availableState struct {
	slowStart                       bool
	flapTicks                       int
	lostNode                        bool
	passesFrom, failFrom, failUntil map[types.UID]int
	stoppedFrom, stoppedUntil       map[types.UID]int
	flapped                         map[types.UID]bool
}

func copyUIDTicks(in map[types.UID]int) map[types.UID]int {
	out := make(map[types.UID]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func newAvailableWorld(t *testing.T, cfg availableConfig) *availableWorld {
	t.Helper()
	a := &availableWorld{cfg: cfg, passesFrom: map[types.UID]int{}, failFrom: map[types.UID]int{}, failUntil: map[types.UID]int{},
		stoppedFrom: map[types.UID]int{}, stoppedUntil: map[types.UID]int{}, flapped: map[types.UID]bool{}}
	a.resetReadings()
	configData := availableConfigData(t)
	a.podGrace = ratioHoldPodGrace(t, configData)
	ext := &worldExtension{
		configData: configData,
		objects:    []client.Object{ratioHoldSecondNodeObject()},
		lifecycle: func(_ v1beta1.ComponentType, lc *v1beta1.LifecycleSpec) {
			lc.RestartPolicy = ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)
			if cfg.window > 0 {
				lc.MinReadySeconds = ptr.To(cfg.window)
			}
		},
		advance:     func(_ *refusedWorld, pod *corev1.Pod) bool { return a.advance(pod) },
		letGoAfter:  a.letGoAfter,
		endpoint:    publishedEndpoint,
		afterPasses: func(*refusedWorld) { a.readPasses() },
		observe:     func(*refusedWorld) { a.readTick() },
		snapshot: func() any {
			flapped := make(map[types.UID]bool, len(a.flapped))
			for k, v := range a.flapped {
				flapped[k] = v
			}
			return availableState{slowStart: a.slowStart, flapTicks: a.flapTicks, lostNode: a.lostNode,
				passesFrom: copyUIDTicks(a.passesFrom), failFrom: copyUIDTicks(a.failFrom), failUntil: copyUIDTicks(a.failUntil),
				stoppedFrom: copyUIDTicks(a.stoppedFrom), stoppedUntil: copyUIDTicks(a.stoppedUntil), flapped: flapped}
		},
		restore: func(state any) {
			s, _ := state.(availableState)
			a.slowStart, a.flapTicks, a.lostNode = s.slowStart, s.flapTicks, s.lostNode
			a.passesFrom, a.failFrom, a.failUntil = copyUIDTicks(s.passesFrom), copyUIDTicks(s.failFrom), copyUIDTicks(s.failUntil)
			a.stoppedFrom, a.stoppedUntil = copyUIDTicks(s.stoppedFrom), copyUIDTicks(s.stoppedUntil)
			a.flapped = make(map[types.UID]bool, len(s.flapped))
			for k, v := range s.flapped {
				a.flapped[k] = v
			}
			a.nodeBackAt, a.restartAt, a.broken = 0, 0, ""
			a.resetReadings()
		},
	}
	a.refusedWorld = newRefusedWorldWithExtension(t, cfg.refusedConfig, ext)
	return a
}

func (a *availableWorld) resetReadings() {
	a.before, a.beforeThat = nil, nil
	a.history = map[string]availableHistory{}
}

// publishedEndpoint is the EndpointSlice controller's rule for one pod a
// Service selects. A pod with an address that has not run to an end is
// listed, with what the pod says of itself: serving while the pod is
// Ready, terminating once its deletion began. It is listed as ready while
// it serves and is not terminating, and whatever it says when the Service
// publishes not-ready addresses.
func publishedEndpoint(svc *corev1.Service, pod *corev1.Pod) (discoveryv1.Endpoint, bool) {
	if pod.Status.PodIP == "" || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed {
		return discoveryv1.Endpoint{}, false
	}
	serving := podCondition(pod, corev1.PodReady) == corev1.ConditionTrue
	terminating := pod.DeletionTimestamp != nil
	ready := svc.Spec.PublishNotReadyAddresses || (serving && !terminating)
	return discoveryv1.Endpoint{
		Addresses:  []string{pod.Status.PodIP},
		Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(ready), Serving: ptr.To(serving), Terminating: ptr.To(terminating)},
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
	}, true
}

// The kubelet, the scheduler and the node lifecycle controller of this
// model, as one rule per pod.

// nodeFor places a pod: the odd-numbered Instances of the engine and the
// decoder on the second node, everything else on the first.
func (a *availableWorld) nodeFor(pod *corev1.Pod) string {
	if pod.Labels[constants.OMEComponentLabel] == string(v1beta1.RouterComponent) {
		return "node-1"
	}
	if idx, ok := query.InstanceIdxFromLabels(pod); ok && idx%2 == 1 {
		return ratioHoldSecondNode
	}
	return "node-1"
}

// advance is the cluster's rule for one pod: the placement, which gives
// the pod its address; a node that stopped reporting, whose pods lose
// Ready and keep everything else; the runner starting; the runner
// restarting on a patched image; the readiness probe; and the readiness
// gates folded into PodReady. One status write carries what changed.
func (a *availableWorld) advance(pod *corev1.Pod) bool {
	w := a.refusedWorld
	now := w.clock.Now()
	changed := false
	if pod.Spec.NodeName == "" {
		pod.Spec.NodeName = a.nodeFor(pod)
		if err := w.cli.Update(w.ctx, pod); err != nil {
			w.t.Fatalf("schedule pod %s: %v", pod.Name, err)
		}
		w.scheduledAt[pod.Name] = w.tickNo
		setPodCondition(pod, corev1.PodScheduled, corev1.ConditionTrue, now)
		pod.Status.Phase = corev1.PodPending
		pod.Status.PodIP = availablePodIP
		changed = true
	}
	if a.kubeletStopped(pod) {
		// The node lifecycle controller sets Ready to False on a pod whose
		// kubelet stopped reporting. It writes no reason and moves nothing
		// else: the containers' readiness and the serving gate keep their
		// last values.
		if podCondition(pod, corev1.PodReady) == corev1.ConditionTrue {
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
			changed = true
		}
		if changed {
			a.writePodStatus(pod)
		}
		return true
	}
	changed = a.startRunner(pod, now) || changed
	changed = a.restartOnPatchedImage(pod, now) || changed
	changed = a.probeRunner(pod, now) || changed
	ready := corev1.ConditionFalse
	if podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue && gatesSatisfied(pod) {
		ready = corev1.ConditionTrue
	}
	if podCondition(pod, corev1.PodReady) != ready {
		setPodCondition(pod, corev1.PodReady, ready, now)
		changed = true
	}
	if changed {
		a.writePodStatus(pod)
	}
	return true
}

// kubeletStopped reports whether the kubelet under the pod is stopped: the
// second node's while it is lost, or the pod's own for the ticks a probe
// stopped it.
func (a *availableWorld) kubeletStopped(pod *corev1.Pod) bool {
	if a.lostNode && pod.Spec.NodeName == ratioHoldSecondNode {
		return true
	}
	until, set := a.stoppedUntil[pod.UID]
	return set && a.tickNo >= a.stoppedFrom[pod.UID] && a.tickNo < until
}

// startRunner starts a placed pod's runner on the configured timing. The
// runner passes its readiness probe at once, or after the slow start.
func (a *availableWorld) startRunner(pod *corev1.Pod, now time.Time) bool {
	w := a.refusedWorld
	startAfter := 1
	if w.cfg.settings.gangTiming {
		startAfter = 2
	}
	if pod.Status.Phase != corev1.PodPending || w.tickNo-w.scheduledAt[pod.Name] < startAfter {
		return false
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Image: podImage(pod), Started: ptr.To(true),
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	a.passesFrom[pod.UID] = w.tickNo
	if a.slowStart {
		a.passesFrom[pod.UID] = w.tickNo + availableSlowStartTicks
	}
	return true
}

// restartOnPatchedImage restarts a runner whose pod names another image
// than the one it runs: the kubelet's answer to an in-place patch. The new
// runner passes its probe from the next tick, or after the slow start.
func (a *availableWorld) restartOnPatchedImage(pod *corev1.Pod, now time.Time) bool {
	w := a.refusedWorld
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	cs := &pod.Status.ContainerStatuses[0]
	if cs.Image == podImage(pod) {
		return false
	}
	started := metav1.NewTime(now)
	if cs.State.Running != nil {
		started = cs.State.Running.StartedAt
	}
	cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{Reason: "Completed", StartedAt: started, FinishedAt: metav1.NewTime(now)}}
	cs.RestartCount++
	cs.Ready = false
	cs.Image = podImage(pod)
	cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	a.passesFrom[pod.UID] = w.tickNo + 1
	if a.slowStart {
		a.passesFrom[pod.UID] = w.tickNo + availableSlowStartTicks
	}
	delete(a.flapped, pod.UID)
	return true
}

// failing reports whether the model keeps the pod's readiness probe
// failing at this tick.
func (a *availableWorld) failing(uid types.UID) bool {
	until, set := a.failUntil[uid]
	return set && a.tickNo >= a.failFrom[uid] && a.tickNo < until
}

// probeRunner is the readiness probe: it passes once the runner is up and
// while the model does not fail it. Under the comeback flap a runner that
// just passed fails again from the next tick, once.
func (a *availableWorld) probeRunner(pod *corev1.Pod, now time.Time) bool {
	if pod.Status.Phase != corev1.PodRunning || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	cs := &pod.Status.ContainerStatuses[0]
	passes := a.tickNo >= a.passesFrom[pod.UID] && !a.failing(pod.UID)
	want := corev1.ConditionFalse
	if passes {
		want = corev1.ConditionTrue
	}
	if podCondition(pod, corev1.ContainersReady) == want && cs.Ready == passes {
		return false
	}
	cs.Ready = passes
	setPodCondition(pod, corev1.ContainersReady, want, now)
	if passes && a.flapTicks > 0 && !a.flapped[pod.UID] {
		a.flapped[pod.UID] = true
		a.failFrom[pod.UID], a.failUntil[pod.UID] = a.tickNo+1, a.tickNo+1+a.flapTicks
	}
	return true
}

func (a *availableWorld) writePodStatus(pod *corev1.Pod) {
	if err := a.cli.Status().Update(a.ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		a.t.Fatalf("kubelet status of %s: %v", pod.Name, err)
	}
}

// letGoAfter is how long a deleted pod stays: a force-deleted pod goes at
// once, a pod on the stopped node stays while its kubelet is stopped, and
// the rest leave after one tick.
func (a *availableWorld) letGoAfter(pod *corev1.Pod) int {
	switch {
	case a.forceDeleted[pod.Name]:
		return 0
	case a.kubeletStopped(pod):
		return availableForGood
	}
	return 1
}

// The cluster's moves beside the operator's pushes.

func (a *availableWorld) listPods() []*corev1.Pod {
	list := &corev1.PodList{}
	if err := a.cli.List(a.ctx, list, client.InNamespace(refusedNamespace)); err != nil {
		a.t.Fatalf("list pods: %v", err)
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// availableTarget names the pod a probe breaks.
type availableTarget uint8

const (
	// availableDecodeOld is the routed pod of a decode Instance the roll
	// has not moved, availableDecodeNew of one it has; availablePrefillOld
	// is a prefill routed pod the roll has not moved; availableDecodeWorker
	// and availableDecodeWorkerNew are a worker of a decode gang the roll
	// has not moved and of one it has; availableDecodeWorkerLast is a worker
	// of the last decode gang the roll has not moved, the gang the roll
	// starts on last.
	availableDecodeOld availableTarget = iota
	availableDecodeNew
	availablePrefillOld
	availableDecodeWorker
	availableDecodeWorkerNew
	availableDecodeWorkerLast
	availableTargetCount
)

// targetPod is the live pod the target names: of its side, the routed pod
// or a worker of the lowest Instance whose pod runs the image the target
// asks for and is Ready, or of the highest one for the last gang. Before
// the push every pod is one the roll has not moved.
func (a *availableWorld) targetPod(target availableTarget) *corev1.Pod {
	comp := v1beta1.DecoderComponent
	routed := target != availableDecodeWorker && target != availableDecodeWorkerNew && target != availableDecodeWorkerLast
	last := target == availableDecodeWorkerLast
	moved := target == availableDecodeNew || target == availableDecodeWorkerNew
	if target == availablePrefillOld {
		comp = v1beta1.EngineComponent
	}
	var found *corev1.Pod
	at := int32(0)
	for _, pod := range a.listPods() {
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok || pod.DeletionTimestamp != nil || pod.Labels[constants.OMEComponentLabel] != string(comp) || query.RoutedRunner(pod) != routed {
			continue
		}
		if podCondition(pod, corev1.PodReady) != corev1.ConditionTrue || (podImage(pod) != refusedImageV1) != moved {
			continue
		}
		if found == nil || (idx < at) != last {
			found, at = pod, idx
		}
	}
	return found
}

// The readings.

// availablePod is one pod as the readings see it.
type availablePod struct {
	name            string
	uid             types.UID
	routed          bool
	ready           bool
	gate            bool
	deleting        bool
	running         bool
	listed          bool
	containersReady bool
	// moved is the pod running the image the spec names: during a roll, a
	// pod the roll has moved.
	moved bool
	// stopped is the kubelet under the pod stopped by the model.
	stopped bool
	// since is when the pod's Ready condition last moved.
	since time.Time
}

// serves reports whether the pod takes traffic: Ready, with the serving
// gate, and not on its way out.
func (p availablePod) serves() bool { return p.ready && p.gate && !p.deleting }

// availableSide is one side at an instant: its pods by Instance, the
// Instances whose routed pod serves, and its pods in one line.
type availableSide struct {
	byIdx   map[int32][]availablePod
	serving map[int32]bool
	print   string
}

var availableSides = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}

func (a *availableWorld) readSides() map[v1beta1.ComponentType]*availableSide {
	out := map[v1beta1.ComponentType]*availableSide{}
	prints := map[v1beta1.ComponentType][]string{}
	for _, c := range availableSides {
		out[c] = &availableSide{byIdx: map[int32][]availablePod{}, serving: map[int32]bool{}}
	}
	for _, pod := range a.listPods() {
		c := v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel])
		side := out[c]
		idx, ok := query.InstanceIdxFromLabels(pod)
		if side == nil || !ok {
			continue
		}
		ready := findPodCondition(pod, corev1.PodReady)
		p := availablePod{
			name: pod.Name, uid: pod.UID, routed: query.RoutedRunner(pod),
			ready: ready.Status == corev1.ConditionTrue, since: ready.LastTransitionTime.Time,
			gate: podreadiness.IsServing(pod), deleting: pod.DeletionTimestamp != nil,
			running:         pod.Status.Phase == corev1.PodRunning,
			listed:          pod.Status.PodIP != "" && pod.Status.Phase != corev1.PodSucceeded && pod.Status.Phase != corev1.PodFailed,
			containersReady: podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue,
			moved:           podImage(pod) == a.images[c],
			stopped:         a.kubeletStopped(pod),
		}
		side.byIdx[idx] = append(side.byIdx[idx], p)
		if p.routed && p.serves() {
			side.serving[idx] = true
		}
		prints[c] = append(prints[c], fmt.Sprintf("%s[%s ready=%t containers=%t gate=%t leaving=%t]", pod.Name, podImage(pod), p.ready, p.containersReady, p.gate, p.deleting))
	}
	for _, c := range availableSides {
		out[c].print = strings.Join(prints[c], " ")
	}
	return out
}

// readTick keeps the sides as the tick leaves them, and counts the tick
// when a headless Service lists as ready a pod that is not Ready.
func (a *availableWorld) readTick() {
	a.beforeThat, a.before = a.before, a.readSides()
	for _, side := range a.before {
		for _, pods := range side.byIdx {
			for _, p := range pods {
				if p.listed && !p.ready && !p.deleting {
					a.listedNotReady++
					return
				}
			}
		}
	}
}

// readPasses reads what the controllers of this tick published and did,
// against the pods as the previous tick left them: no pod changed between
// the two but by the controllers' own hand.
func (a *availableWorld) readPasses() {
	if a.before == nil {
		return
	}
	now := a.readSides()
	pods := ""
	for _, c := range availableSides {
		pods += a.before[c].print + " | "
		ir := &v1beta1.InferenceReplica{}
		if err := a.cli.Get(a.ctx, a.replicaKey(c), ir); err != nil {
			continue
		}
		a.readCounts(c, ir)
		a.readTaken(c, now[c])
		a.readReadyCondition(c, ir)
	}
	isvc := &v1beta1.InferenceService{}
	if err := a.cli.Get(a.ctx, a.serviceKey(), isvc); err != nil {
		return
	}
	var conds []string
	for _, cond := range isvc.Status.Conditions {
		conds = append(conds, fmt.Sprintf("%s=%s/%s", cond.Type, cond.Status, cond.Reason))
	}
	sort.Strings(conds)
	a.readFlap("the service's conditions", strings.Join(conds, " "), pods)
}

// readyInstances counts the Instances of a side with at least desired pods
// Ready, not leaving, and Ready for the window at the instant at.
func readyInstances(side *availableSide, desired int32, window time.Duration, at time.Time) map[int32]bool {
	out := map[int32]bool{}
	for idx, pods := range side.byIdx {
		var n int32
		for _, p := range pods {
			if p.ready && !p.deleting && !at.Before(p.since.Add(window)) {
				n++
			}
		}
		if n >= desired {
			out[idx] = true
		}
	}
	return out
}

// readCounts holds the published Available count to the pods the pass
// read: never more Instances than had every pod Ready for the window, and
// never fewer than the Instances that stood so at the end of two ticks.
func (a *availableWorld) readCounts(c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) {
	desired := a.podsPerInstance(c)
	window := time.Duration(a.cfg.window) * time.Second
	at := a.clock.Now()
	ready := readyInstances(a.before[c], desired, window, at)
	a.readPictures(c, desired, window, at)
	st := ir.Status
	if int(st.AvailableReplicas) > len(ready) {
		a.record("available-counts-an-instance-that-is-not-ready", "%s publishes %d Available Instances; %d had every pod Ready for the %s window when the pass ran (published: %d Ready, %d serving, %d Instances)",
			c, st.AvailableReplicas, len(ready), window, st.ReadyReplicas, st.ServingReplicas, st.Replicas)
	}
	if a.beforeThat == nil {
		return
	}
	stable := 0
	for idx := range readyInstances(a.beforeThat[c], desired, window, at.Add(-refusedTickLength)) {
		if ready[idx] {
			stable++
		}
	}
	if int(st.AvailableReplicas) < stable {
		a.record("available-misses-an-instance-whose-pods-are-ready", "%s publishes %d Available Instances; %d had every pod Ready for the %s window at the end of the last two ticks (published: %d Ready, %d serving, %d Instances)",
			c, st.AvailableReplicas, stable, window, st.ReadyReplicas, st.ServingReplicas, st.Replicas)
	}
}

// readPictures counts the passes that read the pictures the count rule is
// about: an Instance with every pod listed and one of them not Ready, and
// a pod Ready for less than the window.
func (a *availableWorld) readPictures(c v1beta1.ComponentType, desired int32, window time.Duration, at time.Time) {
	short, inside := false, false
	for _, pods := range a.before[c].byIdx {
		var listed, ready int32
		for _, p := range pods {
			if p.deleting {
				continue
			}
			if p.listed {
				listed++
			}
			if p.ready {
				ready++
				inside = inside || at.Before(p.since.Add(window))
			}
		}
		short = short || (listed >= desired && ready < desired)
	}
	if short {
		a.listedShort++
	}
	if inside {
		a.insideWindow++
	}
}

// brokenByTheCluster counts the Instances with no serving routed pod whose
// live routed pod the model keeps unready: a failing probe or a stopped
// kubelet.
func (a *availableWorld) brokenByTheCluster(side *availableSide) int32 {
	var n int32
	for idx, pods := range side.byIdx {
		if side.serving[idx] {
			continue
		}
		for _, p := range pods {
			if p.routed && !p.deleting && (a.failing(p.uid) || p.stopped) {
				n++
				break
			}
		}
	}
	return n
}

// failedItsProbeForTheGrace reports whether the pod runs and its containers
// have been unready for the pod grace at the instant: the pod the update
// selection reads as none of the roll's work. A pod whose Ready alone is
// False, on a kubelet that stopped, is not that pod.
func (a *availableWorld) failedItsProbeForTheGrace(p availablePod, at time.Time) bool {
	return !p.deleting && p.running && !p.ready && !p.containersReady && at.Sub(p.since) >= a.podGrace
}

// shortOfAMember reads the serving Instances with a live pod that is not
// Ready, the gangs that serve through their leader beside a worker that
// does not, in three kinds: the gangs the roll has not moved, the moved
// gangs whose unready pods have all failed their probe for the pod grace,
// and the other moved gangs.
func (a *availableWorld) shortOfAMember(side *availableSide) (unmoved, pastGrace, other int32) {
	at := a.clock.Now()
	for idx, pods := range side.byIdx {
		if !side.serving[idx] {
			continue
		}
		unready, failed, moved := 0, 0, true
		for _, p := range pods {
			if p.deleting {
				continue
			}
			moved = moved && p.moved
			if p.ready {
				continue
			}
			unready++
			if a.failedItsProbeForTheGrace(p, at) {
				failed++
			}
		}
		switch {
		case unready == 0:
		case !moved:
			unmoved++
		case failed == unready:
			pastGrace++
		default:
			other++
		}
	}
	return unmoved, pastGrace, other
}

// unreadyPastGrace counts the Instances with no serving routed pod whose
// live routed pod the roll has moved and has failed its probe for the pod
// grace: the Instances the roll reads as none of its work.
func (a *availableWorld) unreadyPastGrace(side *availableSide) int32 {
	var n int32
	at := a.clock.Now()
	for idx, pods := range side.byIdx {
		if side.serving[idx] {
			continue
		}
		for _, p := range pods {
			if p.routed && p.moved && a.failedItsProbeForTheGrace(p, at) {
				n++
				break
			}
		}
	}
	return n
}

func (side *availableSide) hasStoppedMovedWorker() bool {
	for idx := range side.serving {
		for _, pod := range side.byIdx[idx] {
			if pod.moved && !pod.routed && pod.stopped && !pod.ready && !pod.deleting {
				return true
			}
		}
	}
	return false
}

// readTaken holds the controllers to the budget when they take a serving
// Instance out. Under a drain-first strategy the Instances that serve
// stay within the budget of the count, whoever took the others down, with
// two pictures read on their own: an Instance the roll has moved whose
// pod has failed its probe for the pod grace, which the roll reads as none
// of its work, and a gang that serves through its leader beside a worker
// that is not Ready, read apart by whether the roll has moved the gang
// and whether the worker has failed its probe for the grace. Under a
// surge the Instances the cluster broke aside, the count stays served.
func (a *availableWorld) readTaken(c v1beta1.ComponentType, now *availableSide) {
	before := a.before[c]
	count := a.counts[c]
	served, serve := int32(len(before.serving)), int32(len(now.serving))
	if serve >= served {
		if !a.rolling(c) {
			return
		}
		if a.brokenByTheCluster(now) > 0 {
			a.waitedBeside++
		}
		a.waitedBesideStoppedWorker = a.waitedBesideStoppedWorker || now.hasStoppedMovedWorker()
		if c == v1beta1.DecoderComponent && !a.waitedForUnmovedWorker {
			unmoved, _, _ := a.shortOfAMember(now)
			a.waitedForUnmovedWorker = unmoved > 0
		}
		return
	}
	budget := a.budgetOf(count)
	if a.strategyOf(c) == v1beta1.UpdateStrategySurgeThenDrain {
		if broken := a.brokenByTheCluster(now); serve+broken < count {
			a.record("surge-takes-a-serving-instance-out-below-the-count", "%s: the controllers took %d serving Instances out and %d of %d serve, with %d broken by the cluster", c, served-serve, serve, count, broken)
		}
		return
	}
	if serve >= count-budget {
		unmoved, pastGrace, other := a.shortOfAMember(now)
		if serve-unmoved-pastGrace-other >= count-budget {
			return
		}
		text := fmt.Sprintf("%s: the controllers took %d serving Instances out; %d of %d serve through their routed pod against a budget of %d, and of those %d the roll has not moved, %d it has moved whose worker failed its probe for the %s pod grace and %d other it has moved have a pod that is not Ready: %s",
			c, served-serve, serve, count, budget, unmoved, pastGrace, a.podGrace, other, before.print)
		switch {
		case other > 0:
			a.record("roll-takes-a-gang-out-beside-a-moved-gang-short-of-a-worker", "%s", text)
		case unmoved > 0:
			a.record("roll-takes-a-gang-out-beside-a-gang-it-has-not-moved-short-of-a-worker", "%s", text)
		default:
			a.record("roll-goes-on-beside-a-gang-whose-worker-is-unready-past-the-grace", "%s", text)
		}
		return
	}
	if pastGrace := a.unreadyPastGrace(before); serve+pastGrace >= count-budget {
		a.record("roll-goes-on-beside-an-instance-unready-past-the-grace", "%s: the controllers took %d serving Instances out; %d of %d serve against a budget of %d, and %d have been unready for the %s pod grace", c, served-serve, serve, count, budget, pastGrace, a.podGrace)
		return
	}
	a.record("roll-takes-a-serving-instance-out-past-the-budget", "%s: the controllers took %d serving Instances out and %d of %d serve, against a budget of %d: %s", c, served-serve, serve, count, budget, before.print)
}

// rolling reports whether a live pod of the side still runs another image
// than the one the spec names.
func (a *availableWorld) rolling(c v1beta1.ComponentType) bool {
	return a.offThePushedImage(c) > 0
}

// readReadyCondition reads the replica's Ready condition against the pods
// the pass read: it does not say every Instance is Ready while an Instance
// with pods has served nothing for two ticks, and it does not flap while
// no pod changed.
func (a *availableWorld) readReadyCondition(c v1beta1.ComponentType, ir *v1beta1.InferenceReplica) {
	cond := apimeta.FindStatusCondition(ir.Status.Conditions, inferencereplica.InferenceReplicaConditionReady)
	text := "none"
	if cond != nil {
		text = fmt.Sprintf("%s/%s", cond.Status, cond.Reason)
	}
	a.readFlap(fmt.Sprintf("the %s replica's Ready condition", c), text, a.before[c].print)
	if cond == nil || cond.Status != metav1.ConditionTrue || a.beforeThat == nil {
		return
	}
	var down []int32
	for idx := range a.before[c].byIdx {
		if idx < a.counts[c] && !a.before[c].serving[idx] && !a.beforeThat[c].serving[idx] && len(a.beforeThat[c].byIdx[idx]) > 0 {
			down = append(down, idx)
		}
	}
	if len(down) == 0 {
		return
	}
	sort.Slice(down, func(i, j int) bool { return down[i] < down[j] })
	st := ir.Status
	if cond.Reason == inferencereplica.ReasonAllInstancesReady {
		a.record("replica-reads-every-instance-ready-while-one-serves-nothing", "%s reads Ready=True, %s (%s) while Instances %v have had no pod serving for two ticks (published: %d Ready, %d serving, %d Available of %d)",
			c, cond.Reason, cond.Message, down, st.ReadyReplicas, st.ServingReplicas, st.AvailableReplicas, st.Replicas)
	}
	minimum := a.counts[c]
	if a.strategyOf(c) != v1beta1.UpdateStrategySurgeThenDrain {
		minimum -= a.budgetOf(a.counts[c])
	}
	if serve := a.counts[c] - int32(len(down)); serve < minimum {
		a.record("replica-reads-ready-below-its-serving-minimum", "%s reads Ready=True, %s (%s) while %d of %d Instances serve, under its serving minimum of %d, for two ticks (published: %d Ready, %d serving, %d Available)",
			c, cond.Reason, cond.Message, serve, a.counts[c], minimum, st.ReadyReplicas, st.ServingReplicas, st.AvailableReplicas)
	}
}

// availableReading is one reading of a Ready condition with the pods of
// its side at the time. availableHistory is the two readings before the
// current one, and how many readings came before it.
type availableReading struct{ text, pods string }

type availableHistory struct {
	older, last availableReading
	readings    int
}

// readFlap names a reading that went from one text to another and back
// while the pods it reads did not change.
func (a *availableWorld) readFlap(reader, text, pods string) {
	h := a.history[reader]
	a.history[reader] = availableHistory{older: h.last, last: availableReading{text: text, pods: pods}, readings: h.readings + 1}
	if h.readings < 2 {
		return
	}
	if h.older.text == text && h.last.text != text && h.older.pods == h.last.pods && h.last.pods == pods {
		a.record("ready-condition-flaps-without-a-pod-change", "%s went from %q to %q and back while no pod changed", reader, h.older.text, h.last.text)
	}
}

// offThePushedImage counts the live pods of a side that run another image
// than the one the spec names.
func (a *availableWorld) offThePushedImage(c v1beta1.ComponentType) int {
	n := 0
	for _, pod := range a.listPods() {
		if pod.Labels[constants.OMEComponentLabel] == string(c) && pod.DeletionTimestamp == nil && podImage(pod) != a.images[c] {
			n++
		}
	}
	return n
}

func availableTickBound(full bool) int {
	if full {
		return 360
	}
	return 160
}

// Configurations: the reference prefill/decode shape under the three
// strategies with the group and the ratio rule, the window of 0 and of
// 30 s, and gangs under RecreatePod and SurgeThenDrain.

func availableConfigOf(prefill, decode, pods int32, p, d v1beta1.UpdateStrategyType, group bool, window int32) availableConfig {
	return availableConfig{refusedConfig: refusedConfig{shape: refusedShape{prefill, decode, pods, 0},
		settings: refusedSettings{prefill: p, decode: d, group: group, maintainRatio: group, gangTiming: pods > 1}}, window: window}
}

// availableLockWorld builds the configuration, rolls it to idle at version
// 1 and takes the snapshots of one plain roll.
func availableLockWorld(t *testing.T, cfg availableConfig) (*availableWorld, map[refusedMoment]*refusedSnapshot) {
	t.Helper()
	a := newAvailableWorld(t, cfg)
	a.reachIdle()
	return a, a.captureMoments(availableTickBound(false))
}

// A protocol change keeps compatible prefill and decode pods serving together.

var pairSides = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}

// Each published wait describes what holds the prefill or decode rollout.

// This file reads the rollout hold of a prefill/decode service the way an
// operator reads it: the gate, the reason text and the Instances the text
// names on each InferenceReplica's status, tick by tick, while the
// real service pass and the real replica controller drive a
// roll on the fake API server that refusedWorld gives both
// controllers. The hold is computed by the
// coordination gate (the batch step's wait text, the serving band, the
// budgets) and by the update pass, and written by the replica status
// writer, which keeps a hold until a pass reaches the update position
// again; every one of those is the engine's own code here.
//
// The rolls. A plain push; a push whose decoder revision crashes after it
// serves, or whose image no pod can pull, until the retry schedule holds
// the revision, then a corrected push; a node whose kubelet stops under
// about half of each side at a moment of the roll, coming back soon or
// after the force-delete policy has rebuilt its pods elsewhere; and a
// cluster that refuses room to every new pod for a while. Each on the
// reference shapes under RecreatePod, SurgeThenDrain and the keep-ratio
// setting that names the decoder as the side that moves first.
//
// The readings, at every tick. A hold names only Instances that exist on
// the side it names (a status row, or a pod present or on its way out). A
// hold clears, or changes its text, within one pass of its named condition
// clearing: the peer batch it waits on has served, the Instance it names
// as not serving serves again, the retry record it names is gone, the
// roll it belongs to has converged. The counts the text carries ("1 of 2
// serving") equal what the peer's own rows say when the holder's pass
// ran. A hold does not go from one text to another and back while no pod,
// row or spec of either side changed. A hold that waits on the other side
// names that side, a wait it names is the named row's own, and an Instance
// it lists as down has no pod serving, while one whose pods came back and
// have not held Ready for the proving window reads as serving, not yet
// proven. Three pictures are read and kept as known. Two are how the text
// is meant to read: the text
// counts a replacement whose old pods are still leaving as not serving,
// because a surge replacement settles only once its old pods are gone;
// and the text names an Instance of the other side by that side's index,
// which a reader that looks it up among the holder's own rows will not
// find. In the third a text stands while a repair holds
// the holder's pass, since such a pass ends before the update position,
// so after a corrected push it can name the previous target.
//
// OME_RATIO_HOLD_HUNT=full widens the configurations, the moments and the
// random runs; OME_RATIO_HOLD_HUNT_ONLY=<text> keeps the configurations
// whose name carries the text.

const (
	ratioHoldFullEnv = "OME_RATIO_HOLD_HUNT"
	ratioHoldOnlyEnv = "OME_RATIO_HOLD_HUNT_ONLY"
	// ratioHoldSecondNode carries the odd-numbered Instances of every
	// side, so losing it takes about half of each.
	ratioHoldSecondNode = "node-2"
	// ratioHoldNoRoom is the scheduler's answer while the cluster has no
	// room for a pod.
	ratioHoldNoRoom = "0/2 nodes are available: insufficient accelerators"
	// ratioHoldPullReason and ratioHoldPullMessage are the kubelet's answer
	// on an image it cannot pull.
	ratioHoldPullReason  = "ImagePullBackOff"
	ratioHoldPullMessage = "Back-off pulling image"
	// ratioHoldCrashAfterTicks is how long a crashing runner serves before
	// it exits: four ticks of five seconds.
	ratioHoldCrashAfterTicks = 4
	// ratioHoldSlowLeaveTicks is how long a deleted pod stays Terminating
	// under the slow-leave setting: six ticks of five seconds.
	ratioHoldSlowLeaveTicks = 6
	// ratioHoldNodeOutageTicks is the force-delete policy's threshold on a
	// node that stopped reporting, in ticks (20 s).
	ratioHoldNodeOutageTicks = 4
	// ratioHoldCrashWaitTicks bounds the wait for the crashing revision's
	// retry schedule to hold before the corrected push.
	ratioHoldCrashWaitTicks = 60
	// ratioHoldWindowTicks is how long a no-room or lost-node window
	// stands in the bounded probes.
	ratioHoldWindowTicks = 6
	// ratioHoldChartLifecycle is the chart's lifecycle block, the operator
	// config the model runs under.
	ratioHoldChartLifecycle = "ome.controller.lifecycle"
)

// holdConfig is one configuration: the service-pass world's shape and
// settings, the keep-ratio setting of the operator config, and whether a
// deleted pod leaves slowly.
type holdConfig struct {
	refusedConfig
	keepRatio bool
	slowLeave bool
}

// ratioHoldConfigData renders the operator ConfigMap: the chart's lifecycle
// block, with a retry schedule of two attempts (10 s, then 20 s) so a
// broken push reaches Held inside a probe's bound, the force-delete policy
// the chart leaves unset (20 s on a node that stopped reporting, the
// grace skipped), and the chart's prefill/decode rules with the decoder
// named first (the runs that leave a side Held need one side to lead), kept or removed
// per configuration; the coordination block carries the
// default tolerance and no deadband. A runner that exits twenty seconds
// after it serves is inside the chart's pod grace, so the schedule counts
// the crash.
func ratioHoldConfigData(t *testing.T, keepRatio bool) map[string]string {
	t.Helper()
	lifecycle := map[string]any{}
	if err := testingutils.ShippedChartValue(ratioHoldChartLifecycle, &lifecycle); err != nil {
		t.Fatalf("read the chart's lifecycle block: %v", err)
	}
	lifecycle["updateRetry"] = map[string]any{"maxAttempts": 2, "initialDelay": "10s", "maxDelay": "20s", "multiplier": 2}
	lifecycle["forceDelete"] = map[string]any{"overdueSlack": "5s", "nodeUnreachableThreshold": "20s", "skipGracePeriodOnUnreachableNode": true}
	if !keepRatio {
		delete(lifecycle, "prefillDecodeRoll")
	} else if rules, set := lifecycle["prefillDecodeRoll"].(map[string]any); !set {
		t.Fatalf("the chart's lifecycle block carries no prefill/decode rules")
	} else {
		rules["firstSide"] = "decoder"
	}
	coordination := map[string]any{"trafficWeightDeadbandPercent": 0, "defaultRatioTolerancePercent": 5}
	render := func(v any) string {
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	return map[string]string{"lifecycle": render(lifecycle), "coordination": render(coordination)}
}

// ratioHoldPodGrace is the pod grace the rendered config carries, read
// through the controller's own parser: the span a pod has to prove it is not
// crash-looping, and how long a pod that came back must hold Ready before
// the roll's own reader counts it as serving again.
func ratioHoldPodGrace(t *testing.T, configData map[string]string) time.Duration {
	t.Helper()
	var lc controllerconfig.LifecycleConfig
	if err := json.Unmarshal([]byte(configData["lifecycle"]), &lc); err != nil {
		t.Fatalf("parse the rendered lifecycle block: %v", err)
	}
	grace, err := lc.ToGracePeriod()
	if err != nil || grace <= 0 {
		t.Fatalf("the rendered lifecycle block carries no pod grace: %v", err)
	}
	return grace
}

// holdWorld is the service-pass world with this model's kubelet rules and
// readings.
type holdWorld struct {
	*refusedWorld
	cfg holdConfig

	// crashImage is the image whose decoder pods exit after they serve;
	// unpullable the image no pod can pull; noRoom the cluster refusing
	// every new pod; lostNode the second node's kubelet stopped.
	crashImage string
	unpullable string
	noRoom     bool
	lostNode   bool
	// readyAt is the tick a pod's containers last turned Ready, and
	// crashedAt the tick they last exited, by pod name.
	readyAt   map[string]int
	crashedAt map[string]int
	// podGrace is the pod grace of the operator config.
	podGrace time.Duration

	// lastSides is each side as the readings saw it at the end of the
	// previous tick, and history the last three hold texts of each side
	// with the pods of both sides at the time.
	lastSides map[v1beta1.ComponentType]*holdSide
	history   map[v1beta1.ComponentType][]holdStep
	// holdTicks counts the ticks on which some side carried a hold.
	holdTicks int
	// Count a serving claim only when the pods support it.
	provingTicks int
	// lastRepairTick is the last tick on which the restart pass had a
	// repair open on each side, and lastRebuildTick the last tick on which
	// each Instance was under a repair, a rebuild or a scale attempt.
	lastRepairTick  map[v1beta1.ComponentType]int
	lastRebuildTick map[v1beta1.ComponentType]map[int32]int
}

// holdState is the model's bookkeeping a snapshot carries.
type holdState struct {
	crashImage, unpullable string
	noRoom, lostNode       bool
	readyAt, crashedAt     map[string]int
}

func newHoldWorld(t *testing.T, cfg holdConfig) *holdWorld {
	t.Helper()
	h := &holdWorld{cfg: cfg, readyAt: map[string]int{}, crashedAt: map[string]int{}}
	h.resetReadings()
	configData := ratioHoldConfigData(t, cfg.keepRatio)
	h.podGrace = ratioHoldPodGrace(t, configData)
	ext := &worldExtension{
		configData: configData,
		objects:    []client.Object{ratioHoldSecondNodeObject()},
		lifecycle: func(_ v1beta1.ComponentType, lc *v1beta1.LifecycleSpec) {
			lc.RestartPolicy = ptr.To(v1beta1.InstanceRestartPolicyRecreateInstance)
		},
		advance:    func(_ *refusedWorld, pod *corev1.Pod) bool { return h.advance(pod) },
		letGoAfter: h.letGoAfter,
		observe:    func(*refusedWorld) { h.observeHolds() },
		snapshot: func() any {
			return holdState{crashImage: h.crashImage, unpullable: h.unpullable, noRoom: h.noRoom, lostNode: h.lostNode,
				readyAt: copyIntMap(h.readyAt), crashedAt: copyIntMap(h.crashedAt)}
		},
		restore: func(state any) {
			s, _ := state.(holdState)
			h.crashImage, h.unpullable, h.noRoom, h.lostNode = s.crashImage, s.unpullable, s.noRoom, s.lostNode
			h.readyAt, h.crashedAt = copyIntMap(s.readyAt), copyIntMap(s.crashedAt)
			if h.readyAt == nil {
				h.readyAt = map[string]int{}
			}
			if h.crashedAt == nil {
				h.crashedAt = map[string]int{}
			}
			h.resetReadings()
		},
	}
	h.refusedWorld = newRefusedWorldWithExtension(t, cfg.refusedConfig, ext)
	return h
}

func (h *holdWorld) resetReadings() {
	h.lastSides = map[v1beta1.ComponentType]*holdSide{}
	h.history = map[v1beta1.ComponentType][]holdStep{}
	h.lastRepairTick = map[v1beta1.ComponentType]int{}
	h.lastRebuildTick = map[v1beta1.ComponentType]map[int32]int{}
}

func ratioHoldSecondNodeObject() *corev1.Node {
	return &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: ratioHoldSecondNode, UID: "node-2-uid"},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
}

// The kubelet, the scheduler and the node lifecycle controller of this
// model, as one rule per pod.

// nodeFor places a pod: odd-numbered Instances of the engine and the
// decoder on the second node unless it is lost, everything else on the
// first.
func (h *holdWorld) nodeFor(pod *corev1.Pod) string {
	if h.lostNode || pod.Labels[constants.OMEComponentLabel] == string(v1beta1.RouterComponent) {
		return "node-1"
	}
	idx, ok := query.InstanceIdxFromLabels(pod)
	if ok && idx%2 == 1 {
		return ratioHoldSecondNode
	}
	return "node-1"
}

// crashes reports whether the pod runs the crashing decoder image.
func (h *holdWorld) crashes(pod *corev1.Pod) bool {
	return h.crashImage != "" && podImage(pod) == h.crashImage && pod.Labels[constants.OMEComponentLabel] == string(v1beta1.DecoderComponent)
}

// cannotPull reports whether the pod runs the image no kubelet can pull.
func (h *holdWorld) cannotPull(pod *corev1.Pod) bool {
	return h.unpullable != "" && podImage(pod) == h.unpullable && pod.Labels[constants.OMEComponentLabel] == string(v1beta1.DecoderComponent)
}

func podImage(pod *corev1.Pod) string {
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	return pod.Spec.Containers[0].Image
}

// advance is the kubelet rule: the scheduler's refusal while there is no
// room, the placement, a node that stopped reporting, an image that
// cannot be pulled, the containers turning Ready on the configured
// timing, a crashing runner exiting after it served and coming back, and
// the readiness gates folded into PodReady. One status write carries what
// changed.
func (h *holdWorld) advance(pod *corev1.Pod) bool {
	now := h.clock.Now()
	changed := false
	if pod.Spec.NodeName == "" {
		if !h.place(pod, now) {
			return true
		}
		changed = true
	}
	if h.lostNode && pod.Spec.NodeName == ratioHoldSecondNode {
		// The node lifecycle controller takes Ready away from a pod whose
		// kubelet stopped reporting; nothing else of the pod moves.
		if podCondition(pod, corev1.PodReady) == corev1.ConditionTrue {
			setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
			h.writePodStatus(pod)
		}
		return true
	}
	if h.cannotPull(pod) {
		h.holdPull(pod, now)
		return true
	}
	if h.start(pod, now) {
		changed = true
	}
	if h.crashStep(pod, now) {
		changed = true
	}
	ready := corev1.ConditionFalse
	if podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue && gatesSatisfied(pod) {
		ready = corev1.ConditionTrue
	}
	if podCondition(pod, corev1.PodReady) != ready {
		setPodCondition(pod, corev1.PodReady, ready, now)
		changed = true
	}
	if changed {
		h.writePodStatus(pod)
	}
	return true
}

// place is the scheduler: while there is no room it refuses the pod and
// reports false; else it binds the pod to its node.
func (h *holdWorld) place(pod *corev1.Pod, now time.Time) bool {
	w := h.refusedWorld
	if h.noRoom {
		if podCondition(pod, corev1.PodScheduled) != corev1.ConditionFalse {
			setPodCondition(pod, corev1.PodScheduled, corev1.ConditionFalse, now)
			cond := findPodCondition(pod, corev1.PodScheduled)
			cond.Reason, cond.Message = workloadtypes.WaitingReasonUnschedulable, ratioHoldNoRoom
			pod.Status.Phase = corev1.PodPending
			h.writePodStatus(pod)
		}
		return false
	}
	pod.Spec.NodeName = h.nodeFor(pod)
	if err := w.cli.Update(w.ctx, pod); err != nil {
		w.t.Fatalf("schedule pod %s: %v", pod.Name, err)
	}
	w.scheduledAt[pod.Name] = w.tickNo
	setPodCondition(pod, corev1.PodScheduled, corev1.ConditionTrue, now)
	cond := findPodCondition(pod, corev1.PodScheduled)
	cond.Reason, cond.Message = "", ""
	pod.Status.Phase = corev1.PodPending
	return true
}

// holdPull keeps a pod whose image no kubelet can pull Pending, with the
// kubelet's reason on its container.
func (h *holdWorld) holdPull(pod *corev1.Pod, now time.Time) {
	if len(pod.Status.ContainerStatuses) > 0 {
		return
	}
	pod.Status.Phase = corev1.PodPending
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name:  constants.MainContainerName,
		Image: podImage(pod),
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: ratioHoldPullReason, Message: ratioHoldPullMessage}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
	setPodCondition(pod, corev1.PodReady, corev1.ConditionFalse, now)
	h.writePodStatus(pod)
}

// start turns a placed pod's containers Ready on the configured timing
// and reports whether it did.
func (h *holdWorld) start(pod *corev1.Pod, now time.Time) bool {
	w := h.refusedWorld
	readyAfter := 1
	if w.cfg.settings.gangTiming {
		readyAfter = 2
	}
	if pod.Status.Phase != corev1.PodPending || w.tickNo-w.scheduledAt[pod.Name] < readyAfter {
		return false
	}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.PodIP = "10.0.0.1"
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: constants.MainContainerName, Image: podImage(pod), Ready: true, Started: ptr.To(true),
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}},
	}}
	setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, now)
	h.readyAt[pod.Name] = w.tickNo
	return true
}

// crashStep: a runner on the crashing image exits after it served and the
// kubelet starts it again at once; readiness fails until it is up. It
// reports whether the pod moved.
func (h *holdWorld) crashStep(pod *corev1.Pod, now time.Time) bool {
	w := h.refusedWorld
	if pod.Status.Phase != corev1.PodRunning || !h.crashes(pod) || len(pod.Status.ContainerStatuses) == 0 {
		return false
	}
	cs := &pod.Status.ContainerStatuses[0]
	switch {
	case podCondition(pod, corev1.ContainersReady) == corev1.ConditionTrue && w.tickNo-h.readyAt[pod.Name] >= ratioHoldCrashAfterTicks:
		started := metav1.NewTime(now)
		if cs.State.Running != nil {
			started = cs.State.Running.StartedAt
		}
		cs.LastTerminationState = corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", StartedAt: started, FinishedAt: metav1.NewTime(now)}}
		cs.RestartCount++
		cs.Ready = false
		cs.State = corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}}
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionFalse, now)
		h.crashedAt[pod.Name] = w.tickNo
		return true
	case podCondition(pod, corev1.ContainersReady) == corev1.ConditionFalse && w.tickNo > h.crashedAt[pod.Name]:
		cs.Ready = true
		setPodCondition(pod, corev1.ContainersReady, corev1.ConditionTrue, now)
		h.readyAt[pod.Name] = w.tickNo
		return true
	}
	return false
}

func (h *holdWorld) writePodStatus(pod *corev1.Pod) {
	if err := h.cli.Status().Update(h.ctx, pod); err != nil && !apierrors.IsNotFound(err) {
		h.t.Fatalf("kubelet status of %s: %v", pod.Name, err)
	}
}

func findPodCondition(pod *corev1.Pod, t corev1.PodConditionType) *corev1.PodCondition {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == t {
			return &pod.Status.Conditions[i]
		}
	}
	return &corev1.PodCondition{}
}

// letGoAfter is how long a deleted pod stays: a force-deleted pod goes at
// once, a pod on the lost node never goes while the node is lost, and the
// rest leave after one tick or the slow-leave grace.
func (h *holdWorld) letGoAfter(pod *corev1.Pod) int {
	switch {
	case h.forceDeleted[pod.Name]:
		return 0
	case h.lostNode && pod.Spec.NodeName == ratioHoldSecondNode:
		return 1 << 20
	case h.cfg.slowLeave:
		return ratioHoldSlowLeaveTicks
	}
	return 1
}

// The readings.

// holdSide is one side as the readings see it at the end of a tick.
type holdSide struct {
	comp     v1beta1.ComponentType
	hold     *v1beta1.RolloutHold
	rows     map[int32]bool
	target   string
	promoted int32
	// servingNew counts the Instances whose pods all serve the target.
	servingNew int32
	podIdx     map[int32]bool
	podPrint   string
	// rowPrint is the rows' phases, attempts and waits, which an attempt
	// moves before any pod does.
	rowPrint   string
	converged  bool
	heldRecord bool
	// generation is the replica's spec generation, which a push moves.
	generation int64
	// notServing lists the Instances on the target that the roll's own
	// reader counts as not serving: no serving pod, or pods that came back
	// and have not held Ready for the proving window. A budget or retry
	// hold names them, the proving ones as serving, not yet proven.
	notServing map[int32]bool
	// proving lists the Instances among them whose row is Ready and whose
	// pods all serve the target: an operator reads them as up, and the
	// hold says so.
	proving map[int32]bool
	// waiting is what each Instance's attempt waits on, by its row.
	waiting map[int32]string
	// anyServing lists the Instances with a routed pod serving on any
	// revision.
	anyServing map[int32]bool
	// repairing is true while the restart pass has a repair open on the
	// side (a Restart attempt, or a row Restarting): that pass ends before
	// the update position and leaves the previous hold text standing.
	repairing bool
	// rebuilding lists the Instances under a repair, a rebuild or a scale
	// attempt (any attempt but an update, or a row Creating or
	// Restarting): what their rows say moves after the text was written.
	rebuilding map[int32]bool
}

// holdStep is one tick's hold text beside the pods of both sides.
type holdStep struct {
	text, pods string
}

var (
	holdBatchRe  = regexp.MustCompile(`^(engine|decoder|router) batch (\d+) waits for (engine|decoder|router) batch (\d+) to serve( first)? \((\d+) of (\d+) serving`)
	holdNamedRe  = regexp.MustCompile(`Instances? (\d+(?:, \d+)*)(?: to (\d+))?`)
	holdClauseRe = regexp.MustCompile(`Instances? (\d+(?:, \d+)*) on revision (\S+) (not serving|serving, not yet proven)`)
	// holdDownRe is an Instance a budget hold lists as down beside the roll.
	holdDownRe = regexp.MustCompile(`Instance (\d+) not serving \(no routed pod in rotation\)`)
	// holdWaitRe is a wait note: "decoder Instance 0 Unschedulable" or
	// "decoder Instance 0 Error, starts again".
	holdWaitRe = regexp.MustCompile(`(engine|decoder|router) Instance (\d+) ([A-Za-z]+)`)
)

type holdInstanceClause struct {
	index    int32
	revision string
	proving  bool
}

// Each Instance in the message belongs to the revision named beside it.
func holdInstanceClauses(reason string) []holdInstanceClause {
	var out []holdInstanceClause
	for _, match := range holdClauseRe.FindAllStringSubmatch(reason, -1) {
		for _, name := range strings.Split(match[1], ", ") {
			n, err := strconv.ParseInt(name, 10, 32)
			if err == nil {
				out = append(out, holdInstanceClause{int32(n), match[2], match[3] == "serving, not yet proven"})
			}
		}
	}
	return out
}

// namedInstance is one Instance a hold's text names, on the side the text
// qualifies it with, the holder's own when none.
type namedInstance struct {
	comp v1beta1.ComponentType
	idx  int32
	// qualified is true when the text names the side.
	qualified bool
}

// holdNamedInstances parses the Instances a hold reason names.
func holdNamedInstances(holder v1beta1.ComponentType, reason string) []namedInstance {
	var out []namedInstance
	for _, m := range holdNamedRe.FindAllStringSubmatchIndex(reason, -1) {
		comp, qualified := holder, false
		before := strings.TrimRight(reason[:m[0]], " ")
		for _, side := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent} {
			if strings.HasSuffix(before, string(side)) {
				comp, qualified = side, true
			}
		}
		list := reason[m[2]:m[3]]
		if m[4] >= 0 {
			from, _ := strconv.Atoi(list)
			to, _ := strconv.Atoi(reason[m[4]:m[5]])
			for i := from; i <= to; i++ {
				out = append(out, namedInstance{comp: comp, idx: int32(i), qualified: qualified})
			}
			continue
		}
		for _, s := range strings.Split(list, ",") {
			n, err := strconv.Atoi(strings.TrimSpace(s))
			if err != nil {
				continue
			}
			out = append(out, namedInstance{comp: comp, idx: int32(n), qualified: qualified})
		}
	}
	return out
}

// batchWait is a batch-step hold text as parsed.
type batchWait struct {
	me, peer       v1beta1.ComponentType
	batch, on      int32
	promoted, mark int32
}

func parseBatchWait(reason string) (batchWait, bool) {
	m := holdBatchRe.FindStringSubmatch(reason)
	if m == nil {
		return batchWait{}, false
	}
	atoi := func(s string) int32 { n, _ := strconv.Atoi(s); return int32(n) }
	return batchWait{me: v1beta1.ComponentType(m[1]), batch: atoi(m[2]), peer: v1beta1.ComponentType(m[3]), on: atoi(m[4]), promoted: atoi(m[6]), mark: atoi(m[7])}, true
}

// revisionBorn is the birth of the named revision as the roll reads it,
// zero when the revision is not found.
func (h *holdWorld) revisionBorn(name string) time.Time {
	if name == "" {
		return time.Time{}
	}
	rev := &appsv1.ControllerRevision{}
	if err := h.cli.Get(h.ctx, client.ObjectKey{Namespace: refusedNamespace, Name: name}, rev); err != nil {
		return time.Time{}
	}
	return rev.CreationTimestamp.Time
}

// podsPerInstance is the pod count an Instance of the side serves at.
func (h *holdWorld) podsPerInstance(comp v1beta1.ComponentType) int32 {
	if comp == v1beta1.RouterComponent {
		return 1
	}
	return h.cfg.shape.pods
}

// readSide reads one side's replica and pods.
func (h *holdWorld) readSide(comp v1beta1.ComponentType, pods []*corev1.Pod) *holdSide {
	s := &holdSide{comp: comp, rows: map[int32]bool{}, podIdx: map[int32]bool{}, notServing: map[int32]bool{}, proving: map[int32]bool{}, waiting: map[int32]string{}, anyServing: map[int32]bool{}, rebuilding: map[int32]bool{}}
	ir := &v1beta1.InferenceReplica{}
	if err := h.cli.Get(h.ctx, h.replicaKey(comp), ir); err != nil {
		return s
	}
	s.generation = ir.Generation
	s.hold = ir.Status.RolloutHold
	s.target = ir.Status.UpdateRevision
	if p := ir.Spec.Pacing; p != nil && p.RollbackToRevision != nil && *p.RollbackToRevision != "" {
		s.target = *p.RollbackToRevision
	}
	sp := h.readSidePods(s, pods)
	h.readSideRows(s, ir, sp)
	for _, b := range ir.Status.RetryBlocks {
		if b.TargetRevision == s.target && b.State == v1beta1.RetryBlockHeld {
			s.heldRecord = true
		}
	}
	return s
}

// sidePods is what one side's pods say, by Instance: whether every live
// pod of the Instance serves the target, and the pods themselves.
type sidePods struct {
	serving map[int32]bool
	byIdx   map[int32][]*corev1.Pod
}

// readSidePods reads the side's pods into the side and reports them by
// Instance.
func (h *holdWorld) readSidePods(s *holdSide, pods []*corev1.Pod) sidePods {
	targetHash := query.RevisionHashFromControllerRevisionName(s.target)
	sp := sidePods{serving: map[int32]bool{}, byIdx: map[int32][]*corev1.Pod{}}
	anyPod := map[int32]bool{}
	var prints []string
	for _, pod := range pods {
		if pod.Labels[constants.OMEComponentLabel] != string(s.comp) {
			continue
		}
		idx, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			continue
		}
		s.podIdx[idx] = true
		sp.byIdx[idx] = append(sp.byIdx[idx], pod)
		prints = append(prints, fmt.Sprintf("%s:%s:%s:%v:%v:%s", pod.Name, pod.Status.Phase, podCondition(pod, corev1.PodReady), pod.DeletionTimestamp != nil, podCondition(pod, corev1.ContainersReady), pod.Spec.NodeName))
		if pod.DeletionTimestamp != nil {
			continue
		}
		if !anyPod[idx] {
			sp.serving[idx] = true
		}
		anyPod[idx] = true
		serving := pod.Status.Phase == corev1.PodRunning && podCondition(pod, corev1.PodReady) == corev1.ConditionTrue
		// A gang is in rotation through its routed pod alone.
		if serving && query.RoutedRunner(pod) {
			s.anyServing[idx] = true
		}
		if !serving || pod.Labels[query.LabelRevisionHash] != targetHash {
			sp.serving[idx] = false
		}
	}
	sort.Strings(prints)
	s.podPrint = strings.Join(prints, " ")
	return sp
}

// classifyRow reads a row as the batch step does: a gang surge target row
// counts nothing; a row running the target whose attempt, if any, does
// not move it to another revision is promoted.
func classifyRow(row *v1beta1.OMENativeInstanceStatus, target string) (surgeTarget, promoted bool) {
	op := row.Operation
	update := op != nil && op.Type == v1beta1.InstanceOperationUpdate
	if update && (op.Step == workloadtypes.UpdateStepGangSurgeTarget || op.Step == workloadtypes.UpdateStepGangSurgeTargetCleanup) {
		return true, false
	}
	movingElsewhere := update && op.TargetRevision != "" && op.TargetRevision != target
	return false, target != "" && row.RunningRevision == target && !movingElsewhere
}

// readRow records a row's presence, its wait and whether a repair, a
// rebuild or a scale attempt holds it, and prints it.
func (s *holdSide) readRow(row *v1beta1.OMENativeInstanceStatus) string {
	s.rows[row.Index] = true
	step := ""
	if op := row.Operation; op != nil {
		s.waiting[row.Index] = op.Waiting
		step = fmt.Sprintf(":%s/%s:%s", op.Type, op.Step, op.Waiting)
		if op.Type != v1beta1.InstanceOperationUpdate {
			s.rebuilding[row.Index] = true
		}
		if op.Type == v1beta1.InstanceOperationRestart {
			s.repairing = true
		}
	}
	if row.Phase == v1beta1.OMENativeInstanceRestarting {
		s.repairing = true
	}
	if row.Phase == v1beta1.OMENativeInstanceRestarting || row.Phase == v1beta1.OMENativeInstanceCreating {
		s.rebuilding[row.Index] = true
	}
	return fmt.Sprintf("%d:%s:%s%s", row.Index, row.Phase, shortRev(row.RunningRevision), step)
}

// readSideRows reads the replica's rows into the side: the promoted
// count, the Instances the roll's own reader counts as not serving, the
// ones among them that serve by every check an operator can run, and
// whether the roll converged.
func (h *holdWorld) readSideRows(s *holdSide, ir *v1beta1.InferenceReplica, sp sidePods) {
	converged := ir.Status.UpdateRevision != "" && ir.Status.CurrentRevision == ir.Status.UpdateRevision
	born := h.revisionBorn(s.target)
	window := workloadops.ProvenWindowSeconds(0, h.podGrace)
	var rowPrints []string
	for i := range ir.Status.InstanceStatuses {
		row := &ir.Status.InstanceStatuses[i]
		rowPrints = append(rowPrints, s.readRow(row))
		surgeTarget, promoted := classifyRow(row, s.target)
		if surgeTarget {
			continue
		}
		if promoted {
			s.promoted++
			// The roll's own reader of an Instance already on the target.
			wrow := v1beta1convert.InstanceStatusToWorkload(*row)
			rolledNotServing, _, _ := workloadops.RolledInstanceNotServing(&wrow, s.target, born, sp.byIdx[row.Index], h.podsPerInstance(s.comp), window, h.clock.Now())
			if !sp.serving[row.Index] || rolledNotServing {
				s.notServing[row.Index] = true
			}
			if sp.serving[row.Index] && rolledNotServing && row.Phase == v1beta1.OMENativeInstanceReady &&
				query.PodSetReadyAndServing(sp.byIdx[row.Index], h.podsPerInstance(s.comp)) {
				s.proving[row.Index] = true
			}
		}
		if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.RunningRevision != s.target {
			converged = false
		}
	}
	s.rowPrint = strings.Join(rowPrints, " ")
	for idx, serving := range sp.serving {
		if serving && s.rows[idx] {
			s.servingNew++
		}
	}
	// A roll has nothing left to do only once every set on the target
	// serves by the roll's own reader; a promoted set that crashes after
	// the roll completed keeps the roll's hold, as the status writer says.
	s.converged = converged && len(ir.Status.InstanceStatuses) > 0 && len(s.notServing) == 0
}

func (h *holdWorld) listPods() []*corev1.Pod {
	list := &corev1.PodList{}
	if err := h.cli.List(h.ctx, list, client.InNamespace(refusedNamespace)); err != nil {
		h.t.Fatalf("list pods: %v", err)
	}
	out := make([]*corev1.Pod, 0, len(list.Items))
	for i := range list.Items {
		out = append(out, &list.Items[i])
	}
	return out
}

func holdText(hold *v1beta1.RolloutHold) string {
	if hold == nil {
		return ""
	}
	return string(hold.Gate) + ": " + hold.Reason
}

func pairingPeerOf(c v1beta1.ComponentType) v1beta1.ComponentType {
	if c == v1beta1.EngineComponent {
		return v1beta1.DecoderComponent
	}
	return v1beta1.EngineComponent
}

// observeHolds runs the readings at the end of a tick.
func (h *holdWorld) observeHolds() {
	pods := h.listPods()
	sides := map[v1beta1.ComponentType]*holdSide{}
	for _, c := range h.components() {
		sides[c] = h.readSide(c, pods)
	}
	// A push moves the replicas' generations, and an attempt that opens or
	// ends moves the rows, before any pod moves; the print carries both
	// beside the pods.
	engine, decoder := sides[v1beta1.EngineComponent], sides[v1beta1.DecoderComponent]
	pairPods := fmt.Sprintf("gen %d/%d rows %s | %s pods %s | %s", engine.generation, decoder.generation, engine.rowPrint, decoder.rowPrint, engine.podPrint, decoder.podPrint)
	held := false
	for _, c := range h.components() {
		s := sides[c]
		if s.hold != nil {
			held = true
		}
		if s.repairing {
			h.lastRepairTick[c] = h.tickNo
		}
		for idx := range s.rebuilding {
			if h.lastRebuildTick[c] == nil {
				h.lastRebuildTick[c] = map[int32]int{}
			}
			h.lastRebuildTick[c][idx] = h.tickNo
		}
		h.readNamedInstances(s, sides)
		h.readWaitNotesOf(s, sides)
		h.readStaleHold(s, sides)
		h.readFlap(c, holdText(s.hold), pairPods)
	}
	if held {
		h.holdTicks++
	}
	h.lastSides = sides
}

// readNamedInstances: every Instance a hold names exists on the side it
// names; a named Instance of the other side that is not among the
// holder's rows is the known picture a reader must not misread.
func (h *holdWorld) readNamedInstances(s *holdSide, sides map[v1beta1.ComponentType]*holdSide) {
	if s.hold == nil {
		return
	}
	if (s.hold.Gate == v1beta1.RolloutHoldGateRatio || s.hold.Gate == v1beta1.RolloutHoldGatePairing || s.hold.Gate == v1beta1.RolloutHoldGateHeld) &&
		!strings.Contains(s.hold.Reason, string(pairingPeerOf(s.comp))) && !strings.Contains(s.hold.Reason, string(s.comp)) {
		h.record("hold-names-no-side", "%s hold %s names no side: %s", s.comp, s.hold.Gate, s.hold.Reason)
	}
	for _, n := range holdNamedInstances(s.comp, s.hold.Reason) {
		named := sides[n.comp]
		if named == nil || (!named.rows[n.idx] && !named.podIdx[n.idx]) {
			h.record("hold-names-a-gone-instance", "%s hold %s names %s Instance %d, which has no row and no pod: %s", s.comp, s.hold.Gate, n.comp, n.idx, s.hold.Reason)
			continue
		}
		if n.qualified && n.comp != s.comp && !s.rows[n.idx] && !s.podIdx[n.idx] {
			h.record("hold-names-a-peer-instance-absent-from-the-holders-rows", "%s hold %s names %s Instance %d, an index the %s has no row or pod for: %s", s.comp, s.hold.Gate, n.comp, n.idx, s.comp, s.hold.Reason)
		}
	}
}

// readWaitNotes: a wait a hold names ("decoder Instance 0 Unschedulable")
// is the wait that Instance's own row carried at one end of the tick,
// since the holder's pass may have run before the row moved; a note of an
// Instance that starts again is read by its row alone.
func (h *holdWorld) readWaitNotes(s *holdSide, sides map[v1beta1.ComponentType]*holdSide) {
	reason := s.hold.Reason
	matches := holdWaitRe.FindAllStringSubmatchIndex(reason, -1)
	for i, m := range matches {
		rest := reason[m[1]:]
		if i+1 < len(matches) {
			rest = reason[m[1]:matches[i+1][0]]
		}
		if end := strings.IndexAny(rest, ";)"); end >= 0 {
			rest = rest[:end]
		}
		if strings.Contains(rest, "starts again") {
			continue
		}
		comp, token := v1beta1.ComponentType(reason[m[2]:m[3]]), reason[m[6]:m[7]]
		idx, _ := strconv.Atoi(reason[m[4]:m[5]])
		got, before := "", ""
		if named := sides[comp]; named != nil {
			got = named.waiting[int32(idx)]
		}
		if named := h.lastSides[comp]; named != nil {
			before = named.waiting[int32(idx)]
		}
		if got != token && before != token {
			h.record("hold-names-a-wait-the-row-does-not-carry", "%s hold says %s Instance %d waits on %s while that row waited on %q and %q at the two ends of the tick: %s", s.comp, comp, idx, token, before, got, reason)
		}
	}
}

// readStaleHold: a hold whose named condition cleared at the end of the
// previous tick and still cleared now has changed its text or gone by the
// end of this tick; its counts equal the peer's rows; a converged roll
// carries no hold one tick on.
func (h *holdWorld) readStaleHold(s *holdSide, sides map[v1beta1.ComponentType]*holdSide) {
	prev := h.lastSides[s.comp]
	if prev == nil {
		return
	}
	text := holdText(s.hold)
	unchanged := text != "" && text == holdText(prev.hold)
	if prev.converged && s.converged && s.hold != nil {
		h.record("hold-stands-after-the-roll-converged", "%s converged on %s and still publishes %s", s.comp, shortRev(s.target), text)
	}
	if s.hold == nil {
		return
	}
	if wait, ok := parseBatchWait(s.hold.Reason); ok {
		h.readBatchWait(s, wait, unchanged, sides)
		return
	}
	if s.hold.Gate == v1beta1.RolloutHoldGateHeld && unchanged && !prev.heldRecord && !s.heldRecord && !strings.Contains(s.hold.Reason, "and the") {
		h.record("held-hold-outlives-its-record", "%s publishes a Held hold one pass after its record left: %s", s.comp, s.hold.Reason)
	}
	h.readNotServingClause(s, prev, unchanged)
}

// readWaitNotesOf runs the wait-note reading once the previous tick is known.
func (h *holdWorld) readWaitNotesOf(s *holdSide, sides map[v1beta1.ComponentType]*holdSide) {
	if s.hold == nil || h.lastSides[s.comp] == nil {
		return
	}
	h.readWaitNotes(s, sides)
}

// recordStale records a reading of a text that stood through the tick
// against a state that moved, or the known picture when the previous
// text is allowed to stand. A reading about the holder as a whole (a
// batch count, a wait on the peer) is allowed while the restart pass has
// a repair open on the holder, at either end of the tick, and for the two
// passes after the last pass that saw it: those passes end before the
// update position. A reading about one named Instance (idx at least
// zero) is allowed while that Instance is under a repair, a rebuild or a
// scale attempt, at either end of the tick, and for the two passes after
// the last pass that saw it: the pass that settles a rebuilt set, and the
// one after it, write nothing at the update position either. Nothing
// else is allowed.
func (h *holdWorld) recordStale(s, prev *holdSide, idx int32, class, format string, args ...any) {
	if h.previousTextStands(s, prev, idx) {
		h.record("hold-stands-while-a-repair-consumes-the-pass", "%s within two passes of a repair on the %s: "+format, append([]any{class, s.comp}, args...)...)
		return
	}
	h.record(class, format, args...)
}

// previousTextStands is the allowance recordStale describes.
func (h *holdWorld) previousTextStands(s, prev *holdSide, idx int32) bool {
	if idx >= 0 {
		last, seen := h.lastRebuildTick[s.comp][idx]
		return s.rebuilding[idx] || prev.rebuilding[idx] || (seen && h.tickNo-last <= 2)
	}
	last, seen := h.lastRepairTick[s.comp]
	return s.repairing || prev.repairing || (seen && h.tickNo-last <= 2)
}

// readNotServingClause reads the "Instance N on revision X not serving"
// and "Instance N on revision X serving, not yet proven" clauses of a
// budget or retry hold: they name the roll's target; a down clause names
// an Instance the roll's own reader counted as not serving at one end of
// the tick, and never one proving at both ends, whose row is Ready with
// its pods serving, up again inside the proving window; a proving clause
// names one proving at one end of the tick. The passes read the pods as
// the previous tick left them, so proving at both ends means the pass
// read proving pods. An Instance the hold lists as down beside the roll
// ("no routed pod in rotation") has no pod serving at one end of the tick.
func (h *holdWorld) readNotServingClause(s, prev *holdSide, unchanged bool) {
	for _, m := range holdDownRe.FindAllStringSubmatch(s.hold.Reason, -1) {
		n, _ := strconv.Atoi(m[1])
		idx := int32(n)
		if unchanged && prev.anyServing[idx] && s.anyServing[idx] {
			h.recordStale(s, prev, idx, "hold-names-a-down-instance-that-serves", "%s hold lists Instance %d as down with no routed pod in rotation while a pod of it served at both ends of the tick: %s", s.comp, idx, s.hold.Reason)
		}
	}
	for _, clause := range holdInstanceClauses(s.hold.Reason) {
		h.readInstanceClause(s, prev, clause, unchanged)
	}
}

func (h *holdWorld) readInstanceClause(s, prev *holdSide, c holdInstanceClause, unchanged bool) {
	idx := c.index
	if c.revision != s.target {
		if c.proving && !unchanged {
			h.readServingClaimOnOtherRevision(s, prev, c)
			return
		}
		if prev.target == s.target {
			h.recordStale(s, prev, idx, "hold-names-a-previous-target", "%s hold names revision %s for Instance %d while the target is %s: %s", s.comp, shortRev(c.revision), idx, shortRev(s.target), s.hold.Reason)
		}
		return
	}
	if !s.rows[idx] {
		return
	}
	if c.proving {
		h.readServingClaim(s, prev, idx, unchanged)
		return
	}
	if s.proving[idx] && prev.proving[idx] {
		h.recordStale(s, prev, -1, "hold-names-a-proving-instance-as-not-serving", "%s hold names Instance %d as down while its pods serve the target: %s", s.comp, idx, s.hold.Reason)
	}
	if unchanged && !prev.notServing[idx] && !s.notServing[idx] {
		h.recordStale(s, prev, idx, "hold-outlives-its-not-serving-instance", "%s hold names Instance %d as down one pass after it served again: %s", s.comp, idx, s.hold.Reason)
	}
}

func (h *holdWorld) readServingClaimOnOtherRevision(s, prev *holdSide, c holdInstanceClause) {
	if c.revision == prev.target && prev.proving[c.index] {
		h.provingTicks++
		return
	}
	h.record("hold-names-a-previous-target", "%s published a new hold for Instance %d on %s without a serving set on that version: %s", s.comp, c.index, shortRev(c.revision), s.hold.Reason)
}

func (h *holdWorld) readServingClaim(s, prev *holdSide, idx int32, unchanged bool) {
	if s.proving[idx] || (prev.proving[idx] && prev.target == s.target) {
		h.provingTicks++
		return
	}
	if unchanged && !s.notServing[idx] && !prev.notServing[idx] {
		h.recordStale(s, prev, idx, "hold-outlives-its-proving-instance", "%s hold names Instance %d after its pods have met the wait: %s", s.comp, idx, s.hold.Reason)
		return
	}
	if unchanged {
		h.recordStale(s, prev, idx, "hold-names-a-down-instance-as-proving", "%s hold still calls Instance %d serving while its pods do not serve: %s", s.comp, idx, s.hold.Reason)
		return
	}
	h.record("hold-names-a-down-instance-as-proving", "%s hold calls Instance %d serving while its pods do not serve: %s", s.comp, idx, s.hold.Reason)
}

// readBatchWait reads a batch-step hold whose text stood through the tick
// against the peer it names: the peer's batch had not served at either
// end, the count is the peer's promoted rows at one end, and the count is
// not short of the peer's Instances whose pods have served the new
// revision at both ends.
func (h *holdWorld) readBatchWait(s *holdSide, wait batchWait, unchanged bool, sides map[v1beta1.ComponentType]*holdSide) {
	peerPrev, peerNow := h.lastSides[wait.peer], sides[wait.peer]
	if !unchanged || peerPrev == nil || peerNow == nil {
		return
	}
	prev := h.lastSides[s.comp]
	if peerPrev.promoted >= wait.mark && peerNow.promoted >= wait.mark {
		h.recordStale(s, prev, -1, "hold-outlives-its-peer-batch-serving", "%s still waits on %s batch %d (%d of %d serving) one pass after %s promoted %d: %s", s.comp, wait.peer, wait.on, wait.promoted, wait.mark, wait.peer, peerNow.promoted, s.hold.Reason)
	}
	if wait.promoted != peerPrev.promoted && wait.promoted != peerNow.promoted && peerPrev.target == peerNow.target {
		h.recordStale(s, prev, -1, "hold-counts-stale-against-the-peers-rows", "%s hold counts %d of %d while %s has %d promoted rows at both ends of the tick: %s", s.comp, wait.promoted, wait.mark, wait.peer, peerNow.promoted, s.hold.Reason)
	}
	if wait.promoted < peerPrev.servingNew && wait.promoted < peerNow.servingNew && wait.promoted < wait.mark {
		h.record("hold-counts-lag-the-pods", "%s hold counts %d of %d serving while %d %s Instances have had every pod serving the new revision for two ticks: %s", s.comp, wait.promoted, wait.mark, peerNow.servingNew, wait.peer, s.hold.Reason)
	}
}

// readFlap: no hold goes from one text to another and back while no pod,
// row or spec of either side changed.
func (h *holdWorld) readFlap(c v1beta1.ComponentType, text, pods string) {
	steps := append(h.history[c], holdStep{text: text, pods: pods})
	if len(steps) > 3 {
		steps = steps[len(steps)-3:]
	}
	h.history[c] = steps
	if len(steps) < 3 {
		return
	}
	a, b, back := steps[0], steps[1], steps[2]
	if a.text == back.text && a.text != b.text && a.pods == b.pods && b.pods == back.pods {
		h.record("hold-flaps-without-a-pod-change", "%s hold went from %q to %q and back with no pod change on either side", c, a.text, b.text)
	}
}

// decoderHoldGate is the gate of the decoder's hold, "" when none.
func (h *holdWorld) decoderHoldGate() v1beta1.RolloutHoldGate {
	ir := &v1beta1.InferenceReplica{}
	if err := h.cli.Get(h.ctx, h.replicaKey(v1beta1.DecoderComponent), ir); err != nil || ir.Status.RolloutHold == nil {
		return ""
	}
	return ir.Status.RolloutHold.Gate
}

// playUntil ticks until stop answers true or the bound passes, and reports
// whether it stopped on the condition.
func (h *holdWorld) playUntil(maxTicks int, stop func() bool) bool {
	for i := 0; i < maxTicks; i++ {
		h.tick()
		if stop() {
			return true
		}
	}
	return false
}

// crashWaitTicks bounds the wait for a broken push's retry schedule to
// hold: twice the base on gangs and under the slow leave, whose attempts
// take longer to end.
func (h *holdWorld) crashWaitTicks() int {
	if h.cfg.settings.gangTiming || h.cfg.slowLeave {
		return 2 * ratioHoldCrashWaitTicks
	}
	return ratioHoldCrashWaitTicks
}

func holdTickBound(full bool) int {
	if full {
		return 360
	}
	return 140
}

func (h *holdWorld) failOnClass(t *testing.T, class, why string) {
	t.Helper()
	if n := h.classes[class]; n > 0 {
		t.Fatalf("%s on %d ticks: %s\n  %s\n  path: %s", class, n, why, h.findings[class].message, h.findings[class].path)
	}
}

func holdLockConfig(prefill, decode, pods, routers int32, p, d v1beta1.UpdateStrategyType, keepRatio, gang, slow bool) holdConfig {
	return holdConfig{refusedConfig: refusedConfig{shape: refusedShape{prefill, decode, pods, routers}, settings: refusedSettings{prefill: p, decode: d, group: true, maintainRatio: true, gangTiming: gang}}, keepRatio: keepRatio, slowLeave: slow}
}

// podNamed is the pod of that name, nil when there is none.
func (h *holdWorld) podNamed(name string) *corev1.Pod {
	pod := &corev1.Pod{}
	if err := h.cli.Get(h.ctx, client.ObjectKey{Namespace: refusedNamespace, Name: name}, pod); err != nil {
		return nil
	}
	return pod
}

// rowPrint is one row in the words of the trace.
func rowPrint(row *v1beta1.OMENativeInstanceStatus) string {
	if row == nil {
		return "no row"
	}
	s := fmt.Sprintf("%s run=%s tgt=%s", row.Phase, shortRev(row.RunningRevision), shortRev(row.TargetRevision))
	if op := row.Operation; op != nil {
		s += fmt.Sprintf(" %s/%s waiting=%q toward=%s", op.Type, op.Step, op.Waiting, shortRev(op.TargetRevision))
	}
	return s
}

// Cleanup tests build and read resources owned by a service.

// createInferenceReplica mirrors the projector's IR shape: name
// <isvc>-<component>, the sweep's selector labels, the ISVC controller
// owner-ref, and the IR controller's teardown finalizer.
func createInferenceReplica(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *v1beta1.InferenceReplica {
	controller := true
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			Finalizers: []string{inferencereplica.TeardownFinalizer},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
					Controller: &controller,
				},
			},
		},
		Spec: v1beta1.InferenceReplicaSpec{
			ParentRef: &v1beta1.ParentReference{Name: isvcName},
			Component: component,
		},
	}
}

// Helper functions to create test resources

func createDeployment(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
				},
			},
		},
	}
}

func createDeploymentWithoutOwner(name, namespace, isvcName string, component v1beta1.ComponentType) *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
		},
	}
}

func createService(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
				},
			},
		},
	}
}

func createConfigMap(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
				},
			},
		},
	}
}

func createHPA(name, namespace, isvcName, uid string, component v1beta1.ComponentType) *autoscalingv2.HorizontalPodAutoscaler {
	return &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvcName,
				constants.OMEComponentLabel:           string(component),
			},
			OwnerReferences: []metav1.OwnerReference{
				{
					Kind:       "InferenceService",
					APIVersion: v1beta1.SchemeGroupVersion.String(),
					Name:       isvcName,
					UID:        types.UID(uid),
				},
			},
		},
	}
}

// The controller tests share service fixtures.

// shutdownCutMessage is the text client-go's rate limiter returns for a read
// the manager's own shutdown stopped. It wraps no error a caller can unwrap.
const shutdownCutMessage = "client rate limiter Wait returned an error: context canceled"

// messageSink keeps the message of every log line by level, so a test can
// tell an error-level line from an informational one.
type messageSink struct {
	errors, infos []string
}

// errorLines is the number of error-level lines that carry msg.
func (s *messageSink) errorLines(msg string) int {
	n := 0
	for _, line := range s.errors {
		if line == msg {
			n++
		}
	}
	return n
}

// Placement reports when a component cannot use the requested backend.

// pendingPolicyWarnings drains the recorder and counts the warnings about a
// marked service that has no execution policy yet.
func pendingPolicyWarnings(recorder *record.FakeRecorder) int {
	count := 0
	for {
		select {
		case event := <-recorder.Events:
			if strings.Contains(event, "PlacementExecutionPending") {
				count++
			}
		default:
			return count
		}
	}
}

// These services use existing replicas for their components.

func newReferencedReconciler(t *testing.T, objs ...client.Object) (*InferenceServiceReconciler, *record.FakeRecorder) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c := ctrlclientfake.NewClientBuilder().WithScheme(scheme).WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceService{}).
		WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor).Build()
	recorder := record.NewFakeRecorder(10)
	return &InferenceServiceReconciler{Client: c, APIReader: c, Scheme: scheme, Log: ctrl.Log.WithName("test"), Recorder: recorder}, recorder
}
