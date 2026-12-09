package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	ginkgotypes "github.com/onsi/ginkgo/v2/types"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sruntime "k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	toolscache "k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	schedulerpluginsv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"
	"sigs.k8s.io/yaml"
	volcano "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/traffic/translators/envoygateway"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/managercache"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/placement"
	workloadgang "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/gang"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	ometesting "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeapiserver"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/webhook/admission/isvc"
	"sigs.k8s.io/ome/pkg/webhook/admission/splitplan"
)

// The event broadcaster limits event bursts and refills its allowance.

// deliveredEvents stands in for the API server: it counts, per involved
// object, every event the broadcaster lets through its spam filter, and
// closes the channel a test registered for an object's first delivery.
type deliveredEvents struct {
	mu       sync.Mutex
	counts   map[string]int
	arrivals map[string]chan struct{}
}

func (d *deliveredEvents) accept(event *corev1.Event) (*corev1.Event, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	name := event.InvolvedObject.Name
	d.counts[name]++
	if arrived, ok := d.arrivals[name]; ok {
		close(arrived)
		delete(d.arrivals, name)
	}
	return event, nil
}

func (d *deliveredEvents) Create(event *corev1.Event) (*corev1.Event, error) { return d.accept(event) }
func (d *deliveredEvents) Update(event *corev1.Event) (*corev1.Event, error) { return d.accept(event) }
func (d *deliveredEvents) Patch(event *corev1.Event, _ []byte) (*corev1.Event, error) {
	return d.accept(event)
}

func (d *deliveredEvents) count(name string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.counts[name]
}

// arrival returns a channel the sink closes when the first event about the
// named object is delivered. Register it before emitting that event.
func (d *deliveredEvents) arrival(name string) <-chan struct{} {
	d.mu.Lock()
	defer d.mu.Unlock()
	arrived := make(chan struct{})
	d.arrivals[name] = arrived
	return arrived
}

// eventHarness drives a broadcaster built the way the manager builds its
// own, with a counting sink in place of the API server.
type eventHarness struct {
	recorder record.EventRecorder
	sink     *deliveredEvents
	sequence int
}

func startEventHarness(t *testing.T, settings controllerconfig.EventRecorderSettings) *eventHarness {
	t.Helper()
	return attachEventHarness(t, newEventBroadcaster(settings))
}

// startEventHarnessOnClock builds the broadcaster from the same correlator
// options newEventBroadcaster uses, with the spam filter's token bucket
// reading the given clock instead of the wall clock: a test steps the
// refill instead of waiting for it.
func startEventHarnessOnClock(t *testing.T, settings controllerconfig.EventRecorderSettings, clock *clocktesting.FakeClock) *eventHarness {
	t.Helper()
	options := settings.CorrelatorOptions()
	options.Clock = clock
	return attachEventHarness(t, record.NewBroadcasterWithCorrelatorOptions(options))
}

func attachEventHarness(t *testing.T, broadcaster record.EventBroadcaster) *eventHarness {
	t.Helper()
	t.Cleanup(broadcaster.Shutdown)
	sink := &deliveredEvents{counts: map[string]int{}, arrivals: map[string]chan struct{}{}}
	broadcaster.StartRecordingToSink(sink)
	return &eventHarness{
		recorder: broadcaster.NewRecorder(k8sruntime.NewScheme(), corev1.EventSource{Component: "v1beta1Controllers"}),
		sink:     sink,
	}
}

// emitStateChanges records count distinct Normal events about one object,
// the shape of the per-Instance events a rollout stamps on its component.
func (h *eventHarness) emitStateChanges(object string, count int) {
	subject := &corev1.ObjectReference{Kind: "InferenceReplica", Namespace: "team-a", Name: object, UID: types.UID("uid-" + object)}
	for i := 0; i < count; i++ {
		h.sequence++
		h.recorder.Eventf(subject, corev1.EventTypeNormal, fmt.Sprintf("StateChange%d", h.sequence), "state change %d", h.sequence)
	}
}

// settle emits one event about a fresh object and waits for the sink to
// receive it. The broadcaster delivers in emission order, so once that
// event arrives every earlier event has been delivered or dropped.
func (h *eventHarness) settle(t *testing.T) {
	t.Helper()
	h.sequence++
	closing := fmt.Sprintf("closing-%d", h.sequence)
	arrived := h.sink.arrival(closing)
	h.emitStateChanges(closing, 1)
	select {
	case <-arrived:
	case <-time.After(10 * time.Second):
		t.Fatalf("the event about %s did not reach the sink within 10s", closing)
	}
}

// TestNewEventBroadcaster_Unconfigured_KeepsClientGoBudget is the loss the
// configuration exists to fix: with nothing configured, one object receives
// client-go's default of 25 events and every later one is dropped silently.
func TestNewEventBroadcaster_Unconfigured_KeepsClientGoBudget(t *testing.T) {
	harness := startEventHarness(t, controllerconfig.EventRecorderSettings{})
	harness.emitStateChanges("fleet-engine", 40)
	harness.settle(t)
	assert.Equal(t, 25, harness.sink.count("fleet-engine"))
}

// TestNewEventBroadcaster_ConfiguredBurst_IsTheBound: a configured burst of 64
// lets one object emit 64 events back to back without a drop, and the 65th
// is the first one dropped — the bound is the configured one.
func TestNewEventBroadcaster_ConfiguredBurst_IsTheBound(t *testing.T) {
	settings := controllerconfig.EventRecorderSettings{BurstSize: 64}

	withinBurst := startEventHarness(t, settings)
	withinBurst.emitStateChanges("fleet-engine", 64)
	withinBurst.settle(t)
	assert.Equal(t, 64, withinBurst.sink.count("fleet-engine"))

	pastBurst := startEventHarness(t, settings)
	pastBurst.emitStateChanges("fleet-engine", 65)
	pastBurst.settle(t)
	assert.Equal(t, 64, pastBurst.sink.count("fleet-engine"))
}

// TestNewEventBroadcaster_ConfiguredRefill_AdmitsEventsPastTheBurst: with a configured
// refill, an object that spent its burst keeps emitting without drops as
// long as it stays under the refill rate. The bucket reads a fake clock;
// each settle lets the filter see the events emitted so far, and each step
// of five refill intervals regains room for the next event with margin.
func TestNewEventBroadcaster_ConfiguredRefill_AdmitsEventsPastTheBurst(t *testing.T) {
	const refill = 20 * time.Millisecond
	clock := clocktesting.NewFakeClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
	harness := startEventHarnessOnClock(t, controllerconfig.EventRecorderSettings{
		BurstSize:      8,
		RefillInterval: refill,
	}, clock)
	harness.emitStateChanges("fleet-engine", 8)
	for i := 0; i < 3; i++ {
		harness.settle(t)
		clock.Step(5 * refill)
		harness.emitStateChanges("fleet-engine", 1)
	}
	harness.settle(t)
	assert.Equal(t, 11, harness.sink.count("fleet-engine"))
}

// Manager startup reports missing fields in installed resource schemas.

const (
	startupTestTimeout = 3 * time.Minute
	startupTestPoll    = 500 * time.Millisecond
)

// lockedLog collects the manager's log lines from every goroutine.
type lockedLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *lockedLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

// repoRoot walks up from the package directory to the module root.
func repoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	require.NoError(t, err)
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		require.NotEqual(t, dir, parent, "no go.mod above the package directory")
		dir = parent
	}
}

// generatedCRDs loads the CRDs generated from this release's API types.
func generatedCRDs(t *testing.T, root string) []*apiextensionsv1.CustomResourceDefinition {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "config", "crd", "full", v1beta1.SchemeGroupVersion.Group+"_*.yaml"))
	require.NoError(t, err)
	require.NotEmpty(t, paths, "no generated CRDs under config/crd/full")
	sort.Strings(paths)
	var crds []*apiextensionsv1.CustomResourceDefinition
	for _, path := range paths {
		data, err := os.ReadFile(path)
		require.NoError(t, err)
		crd := &apiextensionsv1.CustomResourceDefinition{}
		require.NoError(t, yaml.Unmarshal(data, crd), path)
		crds = append(crds, crd)
	}
	return crds
}

// dropFirstStatusField removes the first status field from the CRD's
// schema for the manager's version and returns its name: the CRD of the
// release before the one that added the field.
func dropFirstStatusField(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) string {
	t.Helper()
	for i := range crd.Spec.Versions {
		version := &crd.Spec.Versions[i]
		if version.Name != v1beta1.SchemeGroupVersion.Version {
			continue
		}
		status := version.Schema.OpenAPIV3Schema.Properties["status"]
		var names []string
		for name := range status.Properties {
			names = append(names, name)
		}
		sort.Strings(names)
		require.NotEmpty(t, names, "the status schema has no field to drop")
		delete(status.Properties, names[0])
		version.Schema.OpenAPIV3Schema.Properties["status"] = status
		return names[0]
	}
	t.Fatalf("CRD %s has no %s schema", crd.Name, v1beta1.SchemeGroupVersion.Version)
	return ""
}

// dropReadySinceColumns removes the three readySince columns, and the rule
// that keeps them together, from the InferenceReplica CRD's status schema
// for the manager's version and returns their names: the CRD of the release
// before the columns.
func dropReadySinceColumns(t *testing.T, crd *apiextensionsv1.CustomResourceDefinition) []string {
	t.Helper()
	names := []string{"readySinceBase", "readySinceIndexes", "readySinceOffsets"}
	for i := range crd.Spec.Versions {
		version := &crd.Spec.Versions[i]
		if version.Name != v1beta1.SchemeGroupVersion.Version {
			continue
		}
		status := version.Schema.OpenAPIV3Schema.Properties["status"]
		columns, ok := status.Properties["instanceStatusColumns"]
		require.True(t, ok, "the status schema has no instanceStatusColumns")
		for _, name := range names {
			_, ok := columns.Properties[name]
			require.True(t, ok, "the generated CRD lacks %s", name)
			delete(columns.Properties, name)
		}
		columns.XValidations = nil
		status.Properties["instanceStatusColumns"] = columns
		version.Schema.OpenAPIV3Schema.Properties["status"] = status
		return names
	}
	t.Fatalf("CRD %s has no %s schema", crd.Name, v1beta1.SchemeGroupVersion.Version)
	return nil
}

// gaugeValue reads one gauge without labels from the running manager.
func gaugeValue(t *testing.T, addr, name string) (float64, bool) {
	t.Helper()
	client := &http.Client{Timeout: startupTestTimeout}
	response, err := client.Get("http://" + addr + "/metrics")
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(response.Body)
	require.NoError(t, err)
	for _, metric := range families[name].GetMetric() {
		if len(metric.GetLabel()) == 0 && metric.GetGauge() != nil {
			return metric.GetGauge().GetValue(), true
		}
	}
	return 0, false
}

// startupConfigMap loads the operator configuration the kustomize install
// ships, the start-up blocks every manager needs.
func startupConfigMap(t *testing.T, root string) *corev1.ConfigMap {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "config", "configmap", "inferenceservice.yaml"))
	require.NoError(t, err)
	cm := &corev1.ConfigMap{}
	require.NoError(t, yaml.Unmarshal(data, cm))
	cm.Namespace = constants.OMENamespace
	return cm
}

// installArgs reads the arguments the installed Deployment passes to the manager.
func installArgs(t *testing.T, root string) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(root, "config", "manager", "manager.yaml"))
	require.NoError(t, err)
	manifest, _, _ := strings.Cut(string(data), "\n---\n")
	deployment := &appsv1.Deployment{}
	require.NoError(t, yaml.Unmarshal([]byte(manifest), deployment))
	containers := deployment.Spec.Template.Spec.Containers
	require.Len(t, containers, 1, "the manager Deployment runs one container")
	return containers[0].Args
}

func managerAddresses(t *testing.T) (string, string) {
	t.Helper()
	health, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer health.Close()
	metrics, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer metrics.Close()
	return health.Addr().String(), metrics.Addr().String()
}

func startSchemaTestManager(t *testing.T, root string) (*lockedLog, string, func()) {
	t.Helper()
	args := append([]string{"manager"}, installArgs(t, root)...)
	health, metrics := managerAddresses(t)
	args = append(args, "--health-probe-addr="+health, "--metrics-bind-address="+metrics,
		"--metrics-secure=false", "--leader-elect=false", "--webhook=false")
	executable, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.Command(executable, args...)
	cmd.Env = append(os.Environ(), "GOMAXPROCS="+strconv.Itoa(runtime.GOMAXPROCS(0)))
	logs := &lockedLog{}
	cmd.Stderr, cmd.Stdout = logs, logs
	parent, err := cmd.StdinPipe()
	require.NoError(t, err)
	t.Cleanup(func() { _ = parent.Close() })
	require.NoError(t, cmd.Start())
	done := make(chan struct{})
	var exitErr error
	go func() {
		exitErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-done
		if t.Failed() {
			t.Logf("manager output:\n%s", logs)
		}
	})

	err = wait.PollUntilContextTimeout(t.Context(), startupTestPoll, startupTestTimeout, true, func(ctx context.Context) (bool, error) {
		select {
		case <-done:
			return false, fmt.Errorf("manager exited during startup (%v)", exitErr)
		default:
		}
		for _, url := range []string{"http://" + health + "/healthz", "http://" + metrics + "/metrics"} {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return false, err
			}
			response, err := http.DefaultClient.Do(req)
			if err != nil {
				return false, nil
			}
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return false, nil
			}
		}
		return true, nil
	})
	require.NoError(t, err, "manager startup failed\n%s", logs)
	return logs, metrics, func() {
		require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
		select {
		case <-done:
			require.NoError(t, exitErr, "manager shutdown failed\n%s", logs)
		case <-time.After(startupTestTimeout):
			t.Fatalf("manager did not stop on SIGTERM\n%s", logs)
		}
	}
}

// eventsNaming lists the events of the install namespace whose message
// names every one of the parts.
func eventsNaming(ctx context.Context, clientset kubernetes.Interface, parts ...string) ([]corev1.Event, error) {
	events, err := clientset.CoreV1().Events(constants.OMENamespace).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, err
	}
	var named []corev1.Event
	for _, event := range events.Items {
		names := true
		for _, part := range parts {
			names = names && strings.Contains(event.Message, part)
		}
		if names {
			named = append(named, event)
		}
	}
	return named, nil
}

func requireMissingFieldReports(t *testing.T, logs *lockedLog, clientset kubernetes.Interface, crd, field string) {
	t.Helper()
	var inLog bool
	var count int
	err := wait.PollUntilContextTimeout(t.Context(), startupTestPoll, startupTestTimeout, true, func(ctx context.Context) (bool, error) {
		for line := range strings.SplitSeq(logs.String(), "\n") {
			if strings.Contains(line, crd) && strings.Contains(line, field) {
				inLog = true
				break
			}
		}
		found, err := eventsNaming(ctx, clientset, crd, field)
		if err == nil {
			count = len(found)
		}
		return inLog && count > 0, err
	})
	require.NoError(t, err, "expected a log line and an event in %s naming both %s and %s (log found %t, matching events %d)\n%s",
		constants.OMENamespace, crd, field, inLog, count, logs)
}

func requireNoEventsNaming(t *testing.T, clientset kubernetes.Interface, crds []string) {
	t.Helper()
	for _, crd := range crds {
		events, err := eventsNaming(t.Context(), clientset, crd)
		require.NoError(t, err)
		require.Empty(t, events, "a CRD at this release's schema is named in an event")
	}
}

// The running manager names missing schema fields in its log and a warning on its pod.
// It counts missing readySince columns and reports when the installed schema is current.
func TestStartupUnderACRDThatLacksAFieldOfThisRelease(t *testing.T) {
	root := repoRoot(t)
	crds := generatedCRDs(t, root)
	kind := reflect.TypeOf(v1beta1.InferenceReplica{}).Name()
	var lagging, current *apiextensionsv1.CustomResourceDefinition
	var otherCRDs []string
	for _, crd := range crds {
		if crd.Spec.Names.Kind == kind {
			current = crd.DeepCopy()
			lagging = crd
			continue
		}
		otherCRDs = append(otherCRDs, crd.Name)
	}
	require.NotNil(t, lagging, "no generated CRD serves %s", kind)
	field := "status." + dropFirstStatusField(t, lagging)
	columns := dropReadySinceColumns(t, lagging)

	local := false
	env := ometesting.ForBusyHosts(&envtest.Environment{CRDs: crds, UseExistingCluster: &local})
	t.Cleanup(func() { _ = env.Stop() })
	cfg, err := env.Start()
	require.NoError(t, err, "envtest did not start; KUBEBUILDER_ASSETS names the control plane binaries")

	user, err := env.AddUser(envtest.User{Name: "ome-manager", Groups: []string{"system:masters"}}, nil)
	require.NoError(t, err)
	kubeconfig, err := user.KubeConfig()
	require.NoError(t, err)
	kubeconfigPath := filepath.Join(t.TempDir(), "kubeconfig")
	require.NoError(t, os.WriteFile(kubeconfigPath, kubeconfig, 0o600))
	t.Setenv("KUBECONFIG", kubeconfigPath)

	clientset, err := kubernetes.NewForConfig(cfg)
	require.NoError(t, err)
	ctx := t.Context()
	_, err = clientset.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: constants.OMENamespace}}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = clientset.CoreV1().ConfigMaps(constants.OMENamespace).Create(ctx, startupConfigMap(t, root), metav1.CreateOptions{})
	require.NoError(t, err)
	hostname, err := os.Hostname()
	require.NoError(t, err)
	managerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: hostname, Namespace: constants.OMENamespace},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "manager", Image: "manager"}}},
	}
	managerPod, err = clientset.CoreV1().Pods(constants.OMENamespace).Create(ctx, managerPod, metav1.CreateOptions{})
	require.NoError(t, err)

	logs, metricsAddr, stopManager := startSchemaTestManager(t, root)

	requireMissingFieldReports(t, logs, clientset, lagging.Name, field)
	for _, column := range columns {
		require.Contains(t, logs.String(), column, "the manager runs under a CRD that lacks the readySince column %s and its log does not name it; log:\n%s", column, logs.String())
	}
	missing, present := gaugeValue(t, metricsAddr, "ome_omenative_ir_status_readysince_columns_missing")
	require.True(t, present, "the gauge of missing readySince columns is not registered")
	require.Equal(t, float64(len(columns)), missing, "the gauge of missing readySince columns")
	warnings, err := eventsNaming(ctx, clientset, lagging.Name, field)
	require.NoError(t, err)
	require.NotEmpty(t, warnings)
	for _, event := range warnings {
		t.Logf("the manager said, on %s %s: %s %s", event.InvolvedObject.Kind, event.InvolvedObject.Name, event.Reason, event.Message)
		require.Equal(t, corev1.EventTypeWarning, event.Type, "event %s/%s: %s", event.Reason, event.InvolvedObject.Name, event.Message)
		require.Equal(t, hostname, event.InvolvedObject.Name, "the event is not on the manager Pod: %+v", event.InvolvedObject)
		require.Equal(t, managerPod.UID, event.InvolvedObject.UID, "warning belongs to a different manager pod")
	}
	requireNoEventsNaming(t, clientset, otherCRDs)

	extensions, err := apiextensionsclient.NewForConfig(cfg)
	require.NoError(t, err)
	installed, err := extensions.ApiextensionsV1().CustomResourceDefinitions().Get(ctx, lagging.Name, metav1.GetOptions{})
	require.NoError(t, err)
	installed.Spec = current.Spec
	_, err = extensions.ApiextensionsV1().CustomResourceDefinitions().Update(ctx, installed, metav1.UpdateOptions{})
	require.NoError(t, err)

	err = wait.PollUntilContextTimeout(ctx, startupTestPoll, startupTestTimeout, true, func(ctx context.Context) (bool, error) {
		events, err := eventsNaming(ctx, clientset, lagging.Name)
		if err != nil {
			return false, err
		}
		for _, event := range events {
			if event.InvolvedObject.UID == managerPod.UID && event.Type == corev1.EventTypeNormal && !strings.Contains(event.Message, field) {
				t.Logf("the manager said, on %s %s: %s %s", event.InvolvedObject.Kind, event.InvolvedObject.Name, event.Reason, event.Message)
				return true, nil
			}
		}
		return false, nil
	})
	require.NoError(t, err, "the current CRD was applied and no event in %s says %s is current\n%s", constants.OMENamespace, lagging.Name, logs)

	stopManager()
	requireNoEventsNaming(t, clientset, otherCRDs)
}

// EndpointSlice cache memory is measured at several fleet sizes.

var updateSliceMemoryGoldens = flag.Bool("update-endpointslice-memory", false, "re-record testdata/endpointslice_memory_bytes.json and testdata/endpointslice_memory_allocations.json from this run")

const (
	sliceMemoryBytesGolden       = "testdata/endpointslice_memory_bytes.json"
	sliceMemoryAllocationsGolden = "testdata/endpointslice_memory_allocations.json"
	// The fixture fills each slice before starting the next one.
	sliceEndpointsPerSlice = 100
	lockEndpoints          = 1000
	lockEndpointsLarge     = 2000
	// Compare the largest test case with an empty cache.
	lockEndpointsFleet = 4000
)

// sliceCacheVariant says what the measured cache does to a slice before it
// stores it.
type sliceCacheVariant int

const (
	// cachedSliceAsTheManagerDoes is the manager's own option set.
	cachedSliceAsTheManagerDoes sliceCacheVariant = iota
	// cachedSliceWithManagedFieldsStrippedOnly removes managedFields and
	// nothing else: the transform every other kind gets.
	cachedSliceWithManagedFieldsStrippedOnly
	// cachedSliceAsServed stores the slice as the apiserver sends it.
	cachedSliceAsServed
)

func (v sliceCacheVariant) String() string {
	switch v {
	case cachedSliceWithManagedFieldsStrippedOnly:
		return "managed-fields-stripped-only"
	case cachedSliceAsServed:
		return "as-served"
	default:
		return "as-the-manager-caches-it"
	}
}

// Each comparison uses the manager's field indexes and changes only how the cache stores slices.
func sliceCacheForVariant(tb testing.TB, server *fakeapiserver.Server, variant sliceCacheVariant) cache.Cache {
	tb.Helper()
	if variant == cachedSliceAsTheManagerDoes {
		return managerCache(tb, server, cachedAsTheManagerDoes)
	}
	opts, err := managercache.Options()
	if err != nil {
		tb.Fatal(err)
	}
	opts.Scheme, opts.Mapper = scheme, server.Mapper()
	switch variant {
	case cachedSliceWithManagedFieldsStrippedOnly:
		setSliceTransform(&opts, cache.TransformStripManagedFields())
	case cachedSliceAsServed:
		setSliceTransform(&opts, func(obj any) (any, error) { return obj, nil })
	}
	c, err := cache.New(server.Config(), opts)
	if err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	for _, register := range []func(context.Context, client.FieldIndexer) error{
		query.RegisterOMENativePodIndex,
		workloadgang.RegisterPodGroupControllerUIDIndex,
		inferencereplica.RegisterReferenceIndexes,
		query.RegisterNodeUnschedulableIndex,
		inferenceservice.RegisterRuntimeIndexes,
		inferenceservice.RegisterAutoscalerPolicyIndex,
		inferenceservice.RegisterRolloutPolicyIndex,
		placement.RegisterPlacementEligibleIndex,
	} {
		if err := register(ctx, c); err != nil {
			tb.Fatal(err)
		}
	}
	return c
}

// setSliceTransform replaces the transform of the slice entry of opts,
// adding the entry when the manager's options carry none.
func setSliceTransform(opts *cache.Options, transform toolscache.TransformFunc) {
	for key, byObject := range opts.ByObject {
		if _, isSlice := key.(*discoveryv1.EndpointSlice); isSlice {
			byObject.Transform = transform
			opts.ByObject[key] = byObject
			return
		}
	}
	opts.ByObject[&discoveryv1.EndpointSlice{}] = cache.ByObject{Transform: transform}
}

// startSliceCache opens the slice informer before starting the cache so the
// manager's sync deadline covers its first list.
func startSliceCache(tb testing.TB, c cache.Cache) *runningCache {
	tb.Helper()
	if _, err := c.GetInformer(context.Background(), &discoveryv1.EndpointSlice{}, cache.BlockUntilSynced(false)); err != nil {
		tb.Fatal(err)
	}
	return startManagerCache(tb, c)
}

// measureSlices measures the cache over count endpoints listed at start, at
// the endpoint controller's slice size.
func measureSlices(tb testing.TB, count int, variant sliceCacheVariant) cacheReading {
	tb.Helper()
	return measureSliceCache(tb, variant, count, func() []client.Object { return sliceObjects(0, count) })
}

// measureSliceCache loads built slices into a fleet server, starts the
// manager's cache over them and reads what the cache holds once the server
// has dropped its own copy of the bytes, cacheSamples times.
func measureSliceCache(tb testing.TB, variant sliceCacheVariant, wantEndpoints int, build func() []client.Object) cacheReading {
	tb.Helper()
	samples := make([]cacheReading, cacheSamples)
	for i := range samples {
		samples[i] = measureSliceCacheOnce(tb, variant, wantEndpoints, build)
	}
	return combineSamples(samples)
}

func measureSliceCacheOnce(tb testing.TB, variant sliceCacheVariant, wantEndpoints int, build func() []client.Object) cacheReading {
	tb.Helper()
	server := fleetServer(tb, false)
	server.Serve(&discoveryv1.EndpointSlice{}, meta.RESTScopeNameNamespace)
	c := sliceCacheForVariant(tb, server, variant)
	waitForGoroutinesToSettle()
	before := readSettledLiveHeap()
	count := loadBuilt(server, build)
	start := time.Now()
	mallocsBefore := mallocs()
	running := startSliceCache(tb, c)
	mallocsAfter := mallocs()
	elapsed := time.Since(start)
	defer server.Close()
	defer running.stop()
	server.Forget(&discoveryv1.EndpointSlice{})
	// A completed list can leave an idle connection. Keep the watches running
	// so the heap includes everything the cache holds while serving reads.
	server.DisableKeepAlives()
	after := readSettledLiveHeap()
	checkCachedEndpointCount(tb, c, wantEndpoints)
	return cacheReading{
		objects:     count,
		heapAlloc:   int64(after.alloc) - int64(before.alloc),
		heapInuse:   int64(after.inuse) - int64(before.inuse),
		allocations: int64(mallocsAfter - mallocsBefore),
		sync:        elapsed,

		heapInuseTotal: int64(after.inuse),
	}
}

// Listing slices allocates a result slice, so check their endpoints after
// reading the heap.
func checkCachedEndpointCount(tb testing.TB, c cache.Cache, want int) {
	tb.Helper()
	var slices discoveryv1.EndpointSliceList
	if err := c.List(context.Background(), &slices); err != nil {
		tb.Fatalf("could not count the endpoints in the cache (%v)", err)
	}
	got := 0
	for i := range slices.Items {
		got += len(slices.Items[i].Endpoints)
	}
	if got != want {
		tb.Fatalf("the cache holds %d endpoints, want %d for the memory reading", got, want)
	}
}

// sliceObjects are the headless Service's slices over count endpoints from
// first, at the endpoint controller's slice size.
func sliceObjects(first, count int) []client.Object {
	service := query.HeadlessServiceName(fleetService, workloadtypes.ComponentEngine)
	slices := make([]client.Object, 0, (count+sliceEndpointsPerSlice-1)/sliceEndpointsPerSlice)
	for start := 0; start < count; start += sliceEndpointsPerSlice {
		end := min(start+sliceEndpointsPerSlice, count)
		slices = append(slices, fleetEndpointSlice(service, start/sliceEndpointsPerSlice, first+start, first+end))
	}
	return slices
}

// sliceUID is the UID of the slice at index; the middle segment tells the
// kinds apart.
func sliceUID(index int) types.UID {
	return types.UID(fmt.Sprintf("%08x-%s-4000-8000-%012x", index, "51ce", index))
}

// Each endpoint names a serving pod and carries its address, hostname, node and zone.
func fleetEndpointSlice(service string, index, first, end int) *discoveryv1.EndpointSlice {
	slice := &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Name:              fmt.Sprintf("%s-%d", service, index),
			Namespace:         fleetNamespace,
			UID:               sliceUID(index),
			CreationTimestamp: fleetTime,
			Labels:            map[string]string{discoveryv1.LabelServiceName: service},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
		Ports: []discoveryv1.EndpointPort{{
			Name:     ptr.To("http"),
			Protocol: ptr.To(corev1.ProtocolTCP),
			Port:     ptr.To(int32(30000)),
		}},
	}
	zones := []string{"zone-a", "zone-b", "zone-c"}
	for i := first; i < end; i++ {
		name := query.PodName(fleetService, workloadtypes.ComponentEngine, int32(i), workloadtypes.RunnerDefault, 0)
		node := i % fleetNodes
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{fmt.Sprintf("10.%d.%d.%d", 64+i/65536%64, i/256%256, i%256)},
			Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true), Serving: ptr.To(true), Terminating: ptr.To(false)},
			Hostname:   ptr.To(name),
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: fleetNamespace, Name: name, UID: fleetUID("pod", i), APIVersion: "v1"},
			NodeName:   ptr.To(fmt.Sprintf("node-%03d", node)),
			Zone:       ptr.To(zones[node%len(zones)]),
		})
	}
	slice.ManagedFields = sliceManagedFields(slice)
	return slice
}

// Kubernetes tracks ownership of the endpoints and ports lists as whole
// fields. It tracks ownership of each label separately.
func sliceManagedFields(slice *discoveryv1.EndpointSlice) []metav1.ManagedFieldsEntry {
	labels := map[string]any{".": struct{}{}}
	for name := range slice.Labels {
		labels["f:"+name] = struct{}{}
	}
	fields, err := json.Marshal(map[string]any{
		"f:metadata":    map[string]any{"f:labels": labels},
		"f:addressType": struct{}{},
		"f:endpoints":   struct{}{},
		"f:ports":       struct{}{},
	})
	if err != nil {
		panic(err)
	}
	return []metav1.ManagedFieldsEntry{{
		Manager:    "endpointslice-controller",
		Operation:  metav1.ManagedFieldsOperationUpdate,
		APIVersion: "discovery.k8s.io/v1",
		Time:       &slice.CreationTimestamp,
		FieldsType: "FieldsV1",
		FieldsV1:   &metav1.FieldsV1{Raw: fields},
	}}
}

// The heap budget compares medians across cache sizes. Admission allocations
// use the smallest count at each size because other goroutines also allocate.
func TestEndpointSliceMemoryStaysWithinBudget(t *testing.T) {
	bytesGolden := allocbudget.Open(t, sliceMemoryBytesGolden, *updateSliceMemoryGoldens)
	allocationsGolden := allocbudget.Open(t, sliceMemoryAllocationsGolden, *updateSliceMemoryGoldens)
	defer bytesGolden.Close()
	defer allocationsGolden.Close()

	// Warm the slice codecs before reading the empty cache.
	measureSliceCacheOnce(t, cachedSliceAsTheManagerDoes, sliceEndpointsPerSlice, func() []client.Object {
		return sliceObjects(0, sliceEndpointsPerSlice)
	})
	empty := measureSliceCache(t, cachedSliceAsTheManagerDoes, 0, func() []client.Object { return nil })
	for _, variant := range []sliceCacheVariant{cachedSliceAsTheManagerDoes, cachedSliceWithManagedFieldsStrippedOnly, cachedSliceAsServed} {
		small := measureSlices(t, lockEndpoints, variant)
		large := measureSlices(t, lockEndpointsLarge, variant)
		endpoints := int64(lockEndpointsLarge - lockEndpoints)
		t.Logf("%s: live heap samples %v B at %d endpoints, %v B at %d endpoints", variant, small.heapSamples, lockEndpoints, large.heapSamples, lockEndpointsLarge)
		bytesGolden.CheckCount("endpoint/live-heap-bytes-per-1000-endpoints/"+variant.String(), perThousand(large.heapAlloc, small.heapAlloc, endpoints))
		if variant == cachedSliceAsTheManagerDoes {
			allocationsGolden.CheckCount("endpoint/allocations-per-1000-endpoints/list", perThousand(large.allocations, small.allocations, endpoints))
			lockCachedSliceAtFleetSize(t, bytesGolden, empty)
		}
	}
}

// Subtract the empty cache's heap before dividing by the number of endpoints in the full cache.
func lockCachedSliceAtFleetSize(t *testing.T, golden *allocbudget.File, empty cacheReading) {
	t.Helper()
	fleet := measureSlices(t, lockEndpointsFleet, cachedSliceAsTheManagerDoes)
	mb := func(bytes int64) float64 { return float64(bytes) / 1e6 }
	t.Logf("%s: the empty cache holds %.2f MB (samples %v B); the cache holds %.2f MB more over %d endpoints (samples %v B)",
		cachedSliceAsTheManagerDoes, mb(empty.heapAlloc), empty.heapSamples, mb(fleet.heapAlloc-empty.heapAlloc), lockEndpointsFleet, fleet.heapSamples)
	golden.CheckCount(
		fmt.Sprintf("endpoint/live-heap-bytes-per-1000-endpoints/%s/over-%d-endpoints", cachedSliceAsTheManagerDoes, lockEndpointsFleet),
		perThousand(fleet.heapAlloc, empty.heapAlloc, int64(lockEndpointsFleet)),
	)
}

// Informer memory measurements cover pods and replicas at several fleet sizes.

var (
	updateInformerMemoryGoldens = flag.Bool("update", false, "re-record testdata/informer_memory_bytes.json and testdata/informer_memory_allocations.json from this run")
	informerMemoryFull          = flag.Bool("informer-memory-full", false, "measure the informer caches at every fleet size up to 20,000 pods and print the readings")
)

const (
	informerMemoryBytesGolden       = "testdata/informer_memory_bytes.json"
	informerMemoryAllocationsGolden = "testdata/informer_memory_allocations.json"
	// cacheSyncWait bounds a cache start; a sync that takes longer is a
	// failure, not a slow machine.
	cacheSyncWait = 2 * time.Minute
	lockPods      = 1000
	lockPodsLarge = 2000
	// Keep the row count per replica fixed so its decoded slices have
	// the same capacity at both cache sizes.
	lockReplicaRows = 4000
	lockReplicas    = 2
	// lockPodsFleet is the most pods one replica puts on a cluster in a
	// large install. Beside the slope, the lock records what the manager's
	// cache holds per pod over lockPods and over lockPodsFleet pods beyond
	// the empty cache: the whole cost at a fleet size an operator can point
	// at, not only the cost of one more pod.
	lockPodsFleet = 4000
)

// fleetServer serves the kinds the measured cache opens: pods, replicas
// and services, and the Node and PodGroup kinds the field indexes open.
func fleetServer(tb testing.TB, initialEvents bool) *fakeapiserver.Server {
	tb.Helper()
	server := fakeapiserver.New(tb, scheme)
	server.InitialEvents = initialEvents
	server.Serve(&corev1.Pod{}, meta.RESTScopeNameNamespace)
	server.Serve(&v1beta1.InferenceReplica{}, meta.RESTScopeNameNamespace)
	server.Serve(&v1beta1.InferenceService{}, meta.RESTScopeNameNamespace)
	server.Serve(&corev1.Node{}, meta.RESTScopeNameRoot)
	server.Serve(&schedulerpluginsv1alpha1.PodGroup{}, meta.RESTScopeNameNamespace)
	return server
}

// podCacheVariant says what the measured cache does to a pod before it
// stores it.
type podCacheVariant int

const (
	// cachedAsTheManagerDoes is the manager's own option set.
	cachedAsTheManagerDoes podCacheVariant = iota
	// cachedWithManagedFieldsStrippedOnly removes managedFields and nothing
	// else: the transform every other kind gets.
	cachedWithManagedFieldsStrippedOnly
	// cachedAsServed stores the pod as the apiserver sends it.
	cachedAsServed
)

func (v podCacheVariant) String() string {
	switch v {
	case cachedWithManagedFieldsStrippedOnly:
		return "managed-fields-stripped-only"
	case cachedAsServed:
		return "as-served"
	default:
		return "as-the-manager-caches-it"
	}
}

// managerCache builds the cache the way cmd/manager builds it: the
// manager's cache options (managercache.Options: the pod selector and the pod
// transform) and the field indexes the controllers register at setup. The scheme and the
// mapper are what manager.New fills in from its own options and from
// discovery. A variant other than the manager's replaces the pod transform
// to measure what it saves.
func managerCache(tb testing.TB, server *fakeapiserver.Server, variant podCacheVariant) cache.Cache {
	tb.Helper()
	opts, err := managercache.Options()
	if err != nil {
		tb.Fatal(err)
	}
	opts.Scheme, opts.Mapper = scheme, server.Mapper()
	switch variant {
	case cachedWithManagedFieldsStrippedOnly:
		setPodTransform(&opts, cache.TransformStripManagedFields())
	case cachedAsServed:
		setPodTransform(&opts, func(obj any) (any, error) { return obj, nil })
	}
	c, err := cache.New(server.Config(), opts)
	if err != nil {
		tb.Fatal(err)
	}
	ctx := context.Background()
	for _, register := range []func(context.Context, client.FieldIndexer) error{
		query.RegisterOMENativePodIndex,
		workloadgang.RegisterPodGroupControllerUIDIndex,
		inferencereplica.RegisterReferenceIndexes,
		query.RegisterNodeUnschedulableIndex,
		inferenceservice.RegisterRuntimeIndexes,
		inferenceservice.RegisterAutoscalerPolicyIndex,
		inferenceservice.RegisterRolloutPolicyIndex,
		placement.RegisterPlacementEligibleIndex,
	} {
		if err := register(ctx, c); err != nil {
			tb.Fatal(err)
		}
	}
	return c
}

// setPodTransform replaces the transform of the pod entry of opts.
func setPodTransform(opts *cache.Options, transform toolscache.TransformFunc) {
	for key, byObject := range opts.ByObject {
		if _, isPod := key.(*corev1.Pod); isPod {
			byObject.Transform = transform
			opts.ByObject[key] = byObject
		}
	}
}

// runningCache is a started and synced cache with the informers the
// controllers watch open, and the pod informer's store for the test to
// count.
type runningCache struct {
	cache cache.Cache
	pods  toolscache.Indexer
	stop  func()
}

func startManagerCache(tb testing.TB, c cache.Cache) *runningCache {
	tb.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = c.Start(ctx)
	}()
	stop := func() {
		cancel()
		<-done
	}
	var pods toolscache.Indexer
	// The timed wait below covers the first list for every informer.
	for _, obj := range []client.Object{&corev1.Pod{}, &v1beta1.InferenceReplica{}, &v1beta1.InferenceService{}} {
		informer, err := c.GetInformer(ctx, obj, cache.BlockUntilSynced(false))
		if err != nil {
			stop()
			tb.Fatal(err)
		}
		if _, isPod := obj.(*corev1.Pod); isPod {
			shared, ok := informer.(toolscache.SharedIndexInformer)
			if !ok {
				stop()
				tb.Fatalf("the pod informer is a %T, not a SharedIndexInformer", informer)
			}
			pods = shared.GetIndexer()
		}
	}
	syncCtx, syncCancel := context.WithTimeout(ctx, cacheSyncWait)
	defer syncCancel()
	if !c.WaitForCacheSync(syncCtx) {
		stop()
		tb.Fatalf("the cache did not sync within %s", cacheSyncWait)
	}
	return &runningCache{cache: c, pods: pods, stop: stop}
}

// waitForPods waits until the pod store holds count pods.
func (r *runningCache) waitForPods(tb testing.TB, count int) {
	tb.Helper()
	deadline := time.Now().Add(cacheSyncWait)
	for len(r.pods.ListKeys()) < count {
		if time.Now().After(deadline) {
			tb.Fatalf("the pod store holds %d pods after %s, want %d", len(r.pods.ListKeys()), cacheSyncWait, count)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitForPodVersion waits until the named pod is stored at resourceVersion.
func (r *runningCache) waitForPodVersion(tb testing.TB, key, resourceVersion string) {
	tb.Helper()
	deadline := time.Now().Add(cacheSyncWait)
	for {
		obj, exists, err := r.pods.GetByKey(key)
		if err == nil && exists && obj.(*corev1.Pod).ResourceVersion == resourceVersion {
			return
		}
		if time.Now().After(deadline) {
			tb.Fatalf("pod %s did not reach resourceVersion %s within %s", key, resourceVersion, cacheSyncWait)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// liveHeap is the heap after a full collection: the bytes of live objects
// (HeapAlloc) and the bytes of the spans holding them (HeapInuse). The
// smallest of liveHeapReadings readings is taken, since what another
// goroutine allocates between the collection and the reading can only add
// bytes to it.
type liveHeap struct {
	alloc, inuse uint64
}

// liveHeapReadings is how many collections one point reading takes.
const liveHeapReadings = 3

func readLiveHeap() liveHeap {
	var best liveHeap
	for i := 0; i < liveHeapReadings; i++ {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		if i == 0 || stats.HeapAlloc < best.alloc {
			best = liveHeap{alloc: stats.HeapAlloc, inuse: stats.HeapInuse}
		}
	}
	return best
}

// heapSettled is the margin within which two readings heapSettlePoll apart
// count as the same heap: the connections of the run before are then closed
// and their buffers collected. A heap still moving after heapSettlePolls
// readings is read as it stands.
const (
	heapSettled     = 1024
	heapSettlePoll  = 5 * time.Millisecond
	heapSettlePolls = 20
)

// readSettledLiveHeap reads the live heap once it stops moving, so a
// reading never includes what an earlier run is still releasing.
func readSettledLiveHeap() liveHeap {
	last := readLiveHeap()
	for i := 0; i < heapSettlePolls; i++ {
		time.Sleep(heapSettlePoll)
		next := readLiveHeap()
		if next.alloc+heapSettled > last.alloc && last.alloc+heapSettled > next.alloc {
			return next
		}
		last = next
	}
	return last
}

// A sample's first reading waits for the goroutines of what ran before (the
// cache and server of the sample before, the test before this one) to
// finish, so nothing they hold is released into the sample: the goroutine
// count must hold still for goroutineSettlePolls polls goroutineSettlePoll
// apart, and a count that keeps moving is waited on for goroutineSettleWait
// at most.
const (
	goroutineSettlePoll  = 10 * time.Millisecond
	goroutineSettlePolls = 5
	goroutineSettleWait  = 10 * time.Second
)

// waitForGoroutinesToSettle returns once the goroutine count has held still
// for goroutineSettlePolls polls, or after goroutineSettleWait.
func waitForGoroutinesToSettle() {
	deadline := time.Now().Add(goroutineSettleWait)
	last, still := runtime.NumGoroutine(), 0
	for still < goroutineSettlePolls && time.Now().Before(deadline) {
		time.Sleep(goroutineSettlePoll)
		next := runtime.NumGoroutine()
		if next == last {
			still++
		} else {
			still = 0
		}
		last = next
	}
}

func mallocs() uint64 {
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	return stats.Mallocs
}

// cacheReading is what one cache cost: the live heap it holds beyond the
// process before it started, the allocations from its start to its sync,
// and how long the sync took.
type cacheReading struct {
	objects     int
	heapAlloc   int64
	heapInuse   int64
	allocations int64
	sync        time.Duration
	// heapInuseTotal is the whole process's heap in use at the reading, the
	// nearest thing to the resident memory a manager holding the objects
	// would show.
	heapInuseTotal int64
	// heapSamples is the live heap of every sample behind heapAlloc, for the
	// log of a reading that fails.
	heapSamples []int64
}

// cacheSamples is how many times one shape is measured. The median live
// heap is the reading: a goroutine outside the measured cache can add bytes
// to a sample while it holds a buffer and take bytes from it when it lets
// one go, and the median stands while fewer than half the samples carry
// either. The smallest allocation count is the reading: an allocation
// elsewhere can only add to a sample.
const cacheSamples = 5

// warmUpOnce runs one small cache before the first measured one: the first
// cache in a process pays for the scheme's conversions and the codecs'
// tables, which no later cache pays again.
var warmUpOnce sync.Once

// measureCache loads objects into a fleet server, starts the manager's
// cache over them and reads what the cache holds once the server has
// dropped its own copy of the bytes, cacheSamples times. forget names the
// kinds the server drops before the reading.
func measureCache(tb testing.TB, variant podCacheVariant, initialEvents bool, wantReplicas int, build func() []client.Object, forget ...client.Object) cacheReading {
	tb.Helper()
	warmUpOnce.Do(func() {
		measureCacheOnce(tb, cachedAsTheManagerDoes, false, 0, func() []client.Object { return podObjects(100, fleetPod) }, &corev1.Pod{})
	})
	samples := make([]cacheReading, cacheSamples)
	for i := range samples {
		samples[i] = measureCacheOnce(tb, variant, initialEvents, wantReplicas, build, forget...)
	}
	return combineSamples(samples)
}

// combineSamples is the reading of one shape from its samples: the median
// of each heap figure and the smallest allocation count and sync time.
func combineSamples(samples []cacheReading) cacheReading {
	column := func(of func(cacheReading) int64) []int64 {
		values := make([]int64, len(samples))
		for i, sample := range samples {
			values[i] = of(sample)
		}
		return values
	}
	heaps := column(func(sample cacheReading) int64 { return sample.heapAlloc })
	syncs := make([]time.Duration, len(samples))
	for i, sample := range samples {
		syncs[i] = sample.sync
	}
	return cacheReading{
		objects:        samples[0].objects,
		heapAlloc:      median(heaps),
		heapInuse:      median(column(func(sample cacheReading) int64 { return sample.heapInuse })),
		heapInuseTotal: median(column(func(sample cacheReading) int64 { return sample.heapInuseTotal })),
		allocations:    slices.Min(column(func(sample cacheReading) int64 { return sample.allocations })),
		sync:           slices.Min(syncs),
		heapSamples:    heaps,
	}
}

// median is the middle value of values; for an even count, the mean of the
// two middle values.
func median(values []int64) int64 {
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	count := len(sorted)
	if count%2 == 1 {
		return sorted[count/2]
	}
	return (sorted[count/2-1] + sorted[count/2]) / 2
}

func measureCacheOnce(tb testing.TB, variant podCacheVariant, initialEvents bool, wantReplicas int, build func() []client.Object, forget ...client.Object) cacheReading {
	tb.Helper()
	server := fleetServer(tb, initialEvents)
	c := managerCache(tb, server, variant)
	waitForGoroutinesToSettle()
	before := readSettledLiveHeap()
	count := loadBuilt(server, build)
	start := time.Now()
	mallocsBefore := mallocs()
	running := startManagerCache(tb, c)
	mallocsAfter := mallocs()
	elapsed := time.Since(start)
	for _, kind := range forget {
		server.Forget(kind)
	}
	after := readSettledLiveHeap()
	defer server.Close()
	defer running.stop()
	if wantReplicas > 0 {
		checkCachedReplicaCount(tb, c, wantReplicas)
	}
	return cacheReading{
		objects:     count,
		heapAlloc:   int64(after.alloc) - int64(before.alloc),
		heapInuse:   int64(after.inuse) - int64(before.inuse),
		allocations: int64(mallocsAfter - mallocsBefore),
		sync:        elapsed,

		heapInuseTotal: int64(after.inuse),
	}
}

// Listing replicas allocates a result slice, so check their count after reading the heap.
func checkCachedReplicaCount(tb testing.TB, c cache.Cache, want int) {
	tb.Helper()
	var replicas v1beta1.InferenceReplicaList
	if err := c.List(context.Background(), &replicas, client.UnsafeDisableDeepCopy); err != nil {
		tb.Fatalf("could not count the replicas in the cache (%v)", err)
	}
	if got := len(replicas.Items); got != want {
		tb.Fatalf("the cache holds %d replicas, want %d for the memory reading", got, want)
	}
}

// loadBuilt builds the objects, loads them into the server and returns how
// many there were. The objects go out of scope here, so only the server's
// encoded bytes outlive the call.
func loadBuilt(server *fakeapiserver.Server, build func() []client.Object) int {
	objects := build()
	server.Load(objects...)
	return len(objects)
}

func podObjects(count int, build func(int) *corev1.Pod) []client.Object {
	objects := make([]client.Object, count)
	for i := range objects {
		objects[i] = build(i)
	}
	return objects
}

// measurePods measures the cache over count pods listed at start.
func measurePods(tb testing.TB, count int, variant podCacheVariant, initialEvents bool, build func(int) *corev1.Pod) cacheReading {
	tb.Helper()
	return measureCache(tb, variant, initialEvents, 0, func() []client.Object { return podObjects(count, build) }, &corev1.Pod{})
}

// measureReplicas measures the cache over count replicas, each with the
// given rows stored in the given form, beside their parent service.
func measureReplicas(tb testing.TB, count int, rows []v1beta1.OMENativeInstanceStatus, form irstatus.Encoding) cacheReading {
	tb.Helper()
	build := func() []client.Object {
		objects := make([]client.Object, 0, count+1)
		for index := 0; index < count; index++ {
			objects = append(objects, fleetReplicaAt(index, rows, form))
		}
		return append(objects, fleetInferenceService(len(rows)))
	}
	return measureCache(tb, cachedAsTheManagerDoes, false, count, build, &v1beta1.InferenceReplica{}, &v1beta1.InferenceService{})
}

// watchReading is the allocations one pod costs when it arrives as a watch
// event: added as a new pod, and modified in place.
type watchReading struct {
	added, modified int64
}

// measureWatchEvents starts the cache over count pods, then streams count
// more as ADDED events and the same count again as MODIFIED events,
// cacheSamples times; the smallest counts are the readings.
func measureWatchEvents(tb testing.TB, count int) watchReading {
	tb.Helper()
	var best watchReading
	for i := 0; i < cacheSamples; i++ {
		sample := measureWatchEventsOnce(tb, count)
		if i == 0 {
			best = sample
			continue
		}
		best.added = min(best.added, sample.added)
		best.modified = min(best.modified, sample.modified)
	}
	return best
}

func measureWatchEventsOnce(tb testing.TB, count int) watchReading {
	tb.Helper()
	server := fleetServer(tb, false)
	c := managerCache(tb, server, cachedAsTheManagerDoes)
	server.Load(podObjects(count, fleetPod)...)
	running := startManagerCache(tb, c)
	defer server.Close()
	defer running.stop()

	frames, _, _ := encodePodEvents(server, watch.Added, count, func(i int) *corev1.Pod { return fleetPod(count + i) })
	mallocsBefore := mallocs()
	server.Stream(&corev1.Pod{}, frames)
	running.waitForPods(tb, 2*count)
	added := int64(mallocs()-mallocsBefore) / int64(count)

	frames, lastKey, lastVersion := encodePodEvents(server, watch.Modified, count, func(i int) *corev1.Pod {
		pod := fleetPod(count + i)
		pod.Status.ContainerStatuses[0].RestartCount++
		return pod
	})
	mallocsBefore = mallocs()
	server.Stream(&corev1.Pod{}, frames)
	running.waitForPodVersion(tb, lastKey, lastVersion)
	modified := int64(mallocs()-mallocsBefore) / int64(count)
	// A server lives until the test's cleanup closes it, so the pods it was
	// loaded with are dropped here rather than carried in every later heap.
	server.Forget(&corev1.Pod{})
	return watchReading{added: added, modified: modified}
}

// encodePodEvents builds count pods and encodes them as events of the given
// type. It returns the frames and the store key and resourceVersion of the
// last pod, the one the store reaches last. The pods go out of scope here,
// so the measurement holds only the frames.
func encodePodEvents(server *fakeapiserver.Server, eventType watch.EventType, count int, build func(int) *corev1.Pod) (frames [][]byte, lastKey, lastVersion string) {
	pods := podObjects(count, build)
	frames = server.Encode(eventType, pods...)
	last := pods[count-1]
	return frames, last.GetNamespace() + "/" + last.GetName(), last.GetResourceVersion()
}

// perObject is the slope between two readings: what one more object costs.
func perObject(large, small, objects int64) int64 {
	return (large - small) / objects
}

// perThousand is the slope per 1,000 objects, for a cost of a few units
// per object that a whole number per object would round away.
func perThousand(large, small, objects int64) int64 {
	return (large - small) * 1000 / objects
}

// replicaShapes are the stored forms a replica at rest takes: the column
// form with every row equal, the column form with every row carrying its
// own readySince (the form the manager stores), and the plain list. A column
// form allocates nothing per Instance (one index set and one offset list
// serve every row), a reading too close to zero for a percent tolerance:
// the uniform form is not measured, and the form with times locks its
// bytes, which do grow per Instance, and reports its allocations.
var replicaShapes = []struct {
	name            string
	rows            func(int) []v1beta1.OMENativeInstanceStatus
	form            irstatus.Encoding
	extraReplicas   int
	lockBytes       bool
	lockAllocations bool
}{
	{name: "columns-uniform", rows: irstatustest.UniformRows, form: irstatus.EncodingColumnarV2, extraReplicas: 8},
	// A replica with compact ready times holds about 30 KB. Measure enough
	// replicas for their combined size to outweigh unrelated heap changes.
	{name: "columns-ready-since", rows: irstatustest.ReadySinceRows, form: irstatus.EncodingColumnarV2, extraReplicas: 128, lockBytes: true},
	{name: "plain-list", rows: irstatustest.UniformRows, form: irstatus.EncodingDenseV1, extraReplicas: 8, lockBytes: true, lockAllocations: true},
}

// TestInformerMemoryStaysWithinBudget holds the bytes one pod and one
// Instance cost in the manager's informer caches, and the allocations
// admitting one costs, to the recorded goldens. Both are the same on every
// machine with the same Go release: the per-object cost is the slope
// between two fleet sizes, so the cache's fixed cost cancels. For the pod
// as the manager caches it the lock also holds the cost per pod over
// lockPods and over lockPodsFleet pods, each beyond the empty cache. Each
// reading is the median of cacheSamples samples, so heap another goroutine
// holds or lets go during one sample moves no reading.
func TestInformerMemoryStaysWithinBudget(t *testing.T) {
	bytesGolden := allocbudget.Open(t, informerMemoryBytesGolden, *updateInformerMemoryGoldens)
	allocationsGolden := allocbudget.Open(t, informerMemoryAllocationsGolden, *updateInformerMemoryGoldens)
	defer bytesGolden.Close()
	defer allocationsGolden.Close()

	empty := measureCache(t, cachedAsTheManagerDoes, false, 0, func() []client.Object { return nil })
	for _, variant := range []podCacheVariant{cachedAsTheManagerDoes, cachedWithManagedFieldsStrippedOnly, cachedAsServed} {
		small := measurePods(t, lockPods, variant, false, fleetPod)
		large := measurePods(t, lockPodsLarge, variant, false, fleetPod)
		pods := int64(lockPodsLarge - lockPods)
		t.Logf("%s: live heap samples %v B at %d pods, %v B at %d pods", variant, small.heapSamples, lockPods, large.heapSamples, lockPodsLarge)
		bytesGolden.CheckCount("pod/live-heap-bytes-per-pod/"+variant.String(), perObject(large.heapAlloc, small.heapAlloc, pods))
		if variant == cachedAsTheManagerDoes {
			allocationsGolden.CheckCount("pod/allocations-per-pod/list", perObject(large.allocations, small.allocations, pods))
			lockCachedPodAtFleetSizes(t, bytesGolden, empty, small)
		}
	}
	events := measureWatchEvents(t, lockPods)
	allocationsGolden.CheckCount("pod/allocations-per-pod/watch-added", events.added)
	allocationsGolden.CheckCount("pod/allocations-per-pod/watch-modified", events.modified)

	for _, shape := range replicaShapes {
		if !shape.lockBytes && !shape.lockAllocations {
			continue
		}
		rows := shape.rows(lockReplicaRows)
		replicas := lockReplicas + shape.extraReplicas
		small := measureReplicas(t, lockReplicas, rows, shape.form)
		large := measureReplicas(t, replicas, rows, shape.form)
		instances := int64(shape.extraReplicas * lockReplicaRows)
		heapBytes := perThousand(large.heapAlloc, small.heapAlloc, instances)
		t.Logf("%s: live heap samples %v B with %d replicas, %v B with %d replicas of %d rows (%d B per 1000 instances)",
			shape.name, small.heapSamples, lockReplicas, large.heapSamples, replicas, lockReplicaRows, heapBytes)
		if shape.lockBytes {
			bytesGolden.CheckCount("instance/live-heap-bytes-per-1000-instances/"+shape.name, heapBytes)
		}
		allocations := perThousand(large.allocations, small.allocations, instances)
		if shape.lockAllocations {
			allocationsGolden.CheckCount("instance/allocations-per-1000-instances/"+shape.name, allocations)
		} else {
			t.Logf("%s: %d allocations per 1000 Instances, reported and not locked", shape.name, allocations)
		}
	}
}

// lockCachedPodAtFleetSizes holds what the manager's cache holds per pod
// over lockPods and over lockPodsFleet pods: the live heap of the cache
// over that many pods beyond the empty cache, divided by the count. The
// slope readings are the cost of one more pod; these are the whole cost at
// a reference fleet size. small is the reading over lockPods the
// slope already took.
func lockCachedPodAtFleetSizes(t *testing.T, golden *allocbudget.File, empty, small cacheReading) {
	t.Helper()
	fleet := measurePods(t, lockPodsFleet, cachedAsTheManagerDoes, false, fleetPod)
	mb := func(bytes int64) float64 { return float64(bytes) / 1e6 }
	t.Logf("%s: the empty cache holds %.2f MB (samples %v B); the cache holds %.2f MB more over %d pods and %.2f MB more over %d pods (samples %v B)",
		cachedAsTheManagerDoes, mb(empty.heapAlloc), empty.heapSamples, mb(small.heapAlloc-empty.heapAlloc), lockPods, mb(fleet.heapAlloc-empty.heapAlloc), lockPodsFleet, fleet.heapSamples)
	for _, size := range []struct {
		pods    int
		reading cacheReading
	}{{lockPods, small}, {lockPodsFleet, fleet}} {
		golden.CheckCount(fmt.Sprintf("pod/live-heap-bytes-per-pod/%s/over-%d-pods", cachedAsTheManagerDoes, size.pods), perObject(size.reading.heapAlloc, empty.heapAlloc, int64(size.pods)))
	}
}

// TestInformerMemoryReadings prints the readings behind the budget at every
// fleet size, with the parts of a pod that carry the bytes. It runs with
// -informer-memory-full.
func TestInformerMemoryReadings(t *testing.T) {
	if !*informerMemoryFull {
		t.Skip("pass -informer-memory-full to measure every fleet size")
	}
	mb := func(bytes int64) string { return fmt.Sprintf("%.2f MB", float64(bytes)/1e6) }
	perThousandPods := func(r cacheReading, field int64) string {
		return mb(field * 1000 / int64(r.objects))
	}
	empty := measureCache(t, cachedAsTheManagerDoes, false, 0, func() []client.Object { return nil })
	t.Logf("empty cache, five informers: live heap %s (in use %s), %d allocations, sync %s", mb(empty.heapAlloc), mb(empty.heapInuse), empty.allocations, empty.sync)

	t.Logf("pods | cached | protocol | live heap per 1,000 pods | heap in use, whole process | allocations per pod | sync")
	for _, run := range []struct {
		count         int
		variant       podCacheVariant
		initialEvents bool
	}{
		{1000, cachedAsTheManagerDoes, false}, {2000, cachedAsTheManagerDoes, false}, {5000, cachedAsTheManagerDoes, false}, {10000, cachedAsTheManagerDoes, false}, {20000, cachedAsTheManagerDoes, false},
		{10000, cachedWithManagedFieldsStrippedOnly, false}, {20000, cachedWithManagedFieldsStrippedOnly, false},
		{10000, cachedAsServed, false}, {20000, cachedAsServed, false},
		{10000, cachedAsTheManagerDoes, true}, {20000, cachedAsTheManagerDoes, true},
	} {
		r := measurePods(t, run.count, run.variant, run.initialEvents, fleetPod)
		protocol := "list"
		if run.initialEvents {
			protocol = "watch-list"
		}
		t.Logf("%6d | %s | %s | %s | %s | %d | %s", run.count, run.variant, protocol, perThousandPods(r, r.heapAlloc-empty.heapAlloc), mb(r.heapInuseTotal), r.allocations/int64(run.count), r.sync)
	}

	t.Logf("what carries a cached pod's bytes (10,000 pods, as the manager caches them): live heap per 1,000 pods without each part")
	whole := measurePods(t, 10000, cachedAsTheManagerDoes, false, fleetPod)
	t.Logf("whole pod: %s", perThousandPods(whole, whole.heapAlloc-empty.heapAlloc))
	for _, part := range []struct {
		name string
		trim func(*corev1.Pod)
	}{
		{"annotations", func(p *corev1.Pod) { p.Annotations = nil }},
		{"container env", func(p *corev1.Pod) { p.Spec.Containers[0].Env = nil }},
		{"container args", func(p *corev1.Pod) { p.Spec.Containers[0].Args = nil }},
		{"probes", func(p *corev1.Pod) {
			p.Spec.Containers[0].StartupProbe, p.Spec.Containers[0].ReadinessProbe, p.Spec.Containers[0].LivenessProbe = nil, nil, nil
		}},
		{"resources (spec and status)", func(p *corev1.Pod) {
			p.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
			p.Status.ContainerStatuses[0].AllocatedResources, p.Status.ContainerStatuses[0].Resources = nil, nil
		}},
		{"volumes and mounts", func(p *corev1.Pod) {
			p.Spec.Volumes, p.Spec.Containers[0].VolumeMounts, p.Status.ContainerStatuses[0].VolumeMounts = nil, nil, nil
		}},
		{"tolerations", func(p *corev1.Pod) { p.Spec.Tolerations = nil }},
		{"status conditions", func(p *corev1.Pod) { p.Status.Conditions = nil }},
		{"container statuses", func(p *corev1.Pod) { p.Status.ContainerStatuses = nil }},
	} {
		trimmed := measurePods(t, 10000, cachedAsTheManagerDoes, false, func(i int) *corev1.Pod {
			pod := fleetPod(i)
			part.trim(pod)
			return pod
		})
		t.Logf("without %s: %s (the part costs %s per 1,000 pods)", part.name, perThousandPods(trimmed, trimmed.heapAlloc-empty.heapAlloc), perThousandPods(trimmed, whole.heapAlloc-trimmed.heapAlloc))
	}

	events := measureWatchEvents(t, 10000)
	t.Logf("watch events at 10,000 pods: %d allocations per added pod, %d per modified pod", events.added, events.modified)

	t.Logf("replica form | replicas of %d rows | live heap per 1,000 Instances | allocations per 1,000 Instances | live heap of one replica", lockReplicaRows)
	for _, shape := range replicaShapes {
		rows := shape.rows(lockReplicaRows)
		replicas := lockReplicas + shape.extraReplicas
		small := measureReplicas(t, lockReplicas, rows, shape.form)
		large := measureReplicas(t, replicas, rows, shape.form)
		instances := int64(shape.extraReplicas * lockReplicaRows)
		t.Logf("%s | %d to %d | %s | %d | %s", shape.name, lockReplicas, replicas, mb(perThousand(large.heapAlloc, small.heapAlloc, instances)),
			perThousand(large.allocations, small.allocations, instances), mb((large.heapAlloc-small.heapAlloc)/int64(shape.extraReplicas)))
	}
	service := measureCache(t, cachedAsTheManagerDoes, false, 0, func() []client.Object { return []client.Object{fleetInferenceService(1000)} }, &v1beta1.InferenceService{})
	t.Logf("one InferenceService: live heap %s beyond the empty cache, %d allocations", mb(service.heapAlloc-empty.heapAlloc), service.allocations-empty.allocations)
}

// Go adds its runner flags after package initialization.
var initialManagerFlags []*flag.Flag

// Each manager needs its own process to install its logger and signal handler at startup.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "manager" {
		// The parent holds the write end until this manager exits.
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(1)
		}()
		os.Args = os.Args[1:]
		main()
		return
	}
	ctrl.SetLogger(zap.New())
	os.Exit(m.Run())
}

func init() {
	testFlags := map[string]bool{
		"update": true, "update-endpointslice-memory": true, "informer-memory-full": true,
	}
	suite := ginkgotypes.SuiteConfigFlags.CopyAppend(ginkgotypes.ParallelConfigFlags...).CopyAppend(ginkgotypes.ReporterConfigFlags...)
	for _, f := range suite.WithPrefix("ginkgo") {
		testFlags[f.Name], testFlags[f.DeprecatedName] = true, true
	}
	flag.VisitAll(func(f *flag.Flag) {
		if !testFlags[f.Name] {
			initialManagerFlags = append(initialManagerFlags, f)
		}
	})
}

func parseInstallationFlags(t *testing.T, args map[string]string) (Options, string) {
	t.Helper()
	argv := []string{"manager"}
	for _, key := range slices.Sorted(maps.Keys(args)) {
		argv = append(argv, key+"="+args[key])
	}
	withArgs(t, argv...)
	flag.CommandLine = flag.NewFlagSet(argv[0], flag.ContinueOnError)
	var output bytes.Buffer
	flag.CommandLine.SetOutput(&output)
	for _, f := range initialManagerFlags {
		original := f.Value.String()
		require.NoError(t, f.Value.Set(f.DefValue))
		t.Cleanup(func() { require.NoError(t, f.Value.Set(original)) })
		flag.CommandLine.Var(f.Value, f.Name, f.Usage)
	}
	options := GetOptions()
	message, _, _ := strings.Cut(output.String(), "\n")
	return options, message
}

func TestEveryManagerSettingDescribesAnInstallationThatNeverSetIt(t *testing.T) {
	rows := settings.Rows(t)
	keys := map[string]bool{}
	for block, config := range map[string]any{
		controllerconfig.DeployConfigName:         controllerconfig.DeployConfig{},
		controllerconfig.ServingRuntimeConfigName: controllerconfig.ServingRuntimeConfig{},
		controllerconfig.PodMonitorConfigName:     controllerconfig.PodMonitorConfig{},
	} {
		for key := range settings.Fields(block, config) {
			keys[key] = true
		}
	}
	_, message := parseInstallationFlags(t, nil)
	require.Empty(t, message)
	flag.VisitAll(func(f *flag.Flag) { keys["--"+f.Name] = true })
	for _, key := range slices.Sorted(maps.Keys(keys)) {
		if _, ok := rows[key]; !ok {
			t.Errorf("%s: add a settings.tsv row saying what an installation that never set this key gets", key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(rows)) {
		if !keys[key] {
			t.Errorf("%s: settings.tsv names a key the manager does not register or read", key)
		}
	}
}

// The value returned to the manager must match the value accepted by the flag.
func checkReturnedManagerOption(t *testing.T, o Options, name string, f *flag.Flag) {
	t.Helper()
	switch name {
	case "--kubeconfig":
		// The client library reads its own flag.
		return
	case "--zap-encoder", "--zap-log-level", "--zap-stacktrace-level", "--zap-time-encoding":
		checkReturnedLogOptions(t, o.zapOpts)
		return
	}
	values := map[string]any{
		"--metrics-bind-address": o.metricsAddr, "--metrics-secure": o.secureMetrics, "--enable-http2": o.enableHTTP2,
		"--webhook": o.enableWebhook, "--webhook-only": o.webhookOnly, "--strict-split-plans": o.strictSplitPlans, "--validate-control-plane-sources": o.checkSources, "--webhook-port": o.webhookPort,
		"--webhook-cert-dir": o.webhookCertDir, "--health-probe-addr": o.probeAddr, "--pprof-bind-address": o.pprofAddr,
		"--leader-elect": o.enableLeaderElection, "--leader-election-namespace": o.leaderElectionNamespace,
		"--leader-elect-lease-duration":    o.leaderElectionTiming.LeaseDuration,
		"--leader-elect-renew-deadline":    o.leaderElectionTiming.RenewDeadline,
		"--leader-elect-retry-period":      o.leaderElectionTiming.RetryPeriod,
		"--leader-elect-release-on-cancel": o.leaderElectionReleaseOnCancel,
		"--runtime-revision-retention":     o.runtimeRevisionRetention, "--runtime-revision-grace-period": o.runtimeRevisionGracePeriod,
		"--runtime-revision-resync": o.runtimeRevisionResync, "--enable-inferencereplica-controller": o.enableInferenceReplicaCtrl,
		"--inferenceservice-max-concurrent-reconciles": o.isvcMaxConcurrentReconciles,
		"--inferencereplica-max-concurrent-reconciles": o.irMaxConcurrentReconciles,
		"--kube-api-qps": o.kubeAPIQPS, "--kube-api-burst": o.kubeAPIBurst, "--config-cache-ttl": o.configCacheTTL,
		"--enable-multicluster": o.enableMultiCluster, "--multicluster-role": o.multiClusterRole,
		"--allow-exec-credentials": o.allowExecCredentials, "--exec-credential-allowed-commands": o.execCredentialAllowedCmds,
		"--placement-control-plane-id": o.placementControlPlaneID, "--accelerator-resources": o.quotaAcceleratorResources,
		"--zap-devel": o.zapOpts.Development,
	}
	require.Contains(t, values, name, "name the option loaded by this flag")
	getter, ok := f.Value.(flag.Getter)
	require.True(t, ok, "%s must expose its parsed value", name)
	require.Equal(t, getter.Get(), values[name], "%s reached the manager", name)
}

func checkReturnedLogOptions(t *testing.T, got zap.Options) {
	t.Helper()
	var want zap.Options
	flags := flag.NewFlagSet("logger", flag.ContinueOnError)
	want.BindFlags(flags)
	flag.Visit(func(f *flag.Flag) {
		if flags.Lookup(f.Name) != nil {
			require.NoError(t, flags.Set(f.Name, f.Value.String()))
		}
	})
	require.Equal(t, managerLogOutput(want), managerLogOutput(got), "the logger must receive the settings the manager accepted")
}

func managerLogOutput(opts zap.Options) string {
	var out bytes.Buffer
	logger := zap.NewRaw(zap.UseFlagOptions(&opts), zap.WriteTo(&out))
	for _, level := range []zapcore.Level{zapcore.DebugLevel, zapcore.InfoLevel, zapcore.WarnLevel, zapcore.ErrorLevel} {
		entry := logger.Check(level, "manager log")
		if entry == nil {
			continue
		}
		// Compare the timestamp format and presence of a stack trace at the same instant and call site.
		entry.Time = time.Unix(1, 234567890).UTC()
		entry.Caller = zapcore.EntryCaller{}
		if entry.Stack != "" {
			entry.Stack = "stack trace"
		}
		entry.Write()
	}
	return out.String()
}

func TestManagerReturnsItsLoggingOptions(t *testing.T) {
	opts, message := parseInstallationFlags(t, map[string]string{
		"--zap-encoder": "console", "--zap-log-level": "debug",
		"--zap-stacktrace-level": "info", "--zap-time-encoding": "nanos",
	})
	require.Empty(t, message)
	checkReturnedLogOptions(t, opts.zapOpts)
}

func installationFlagValue(t *testing.T, value string) string {
	t.Helper()
	if path, ok := strings.CutPrefix(value, "@"); ok {
		var data any
		require.NoError(t, ometesting.ShippedChartValue(path, &data))
		if list, ok := data.([]any); ok {
			names := make([]string, len(list))
			for i, item := range list {
				names[i] = item.(string)
			}
			return strings.Join(names, ",")
		}
		return data.(string)
	}
	if value == `""` {
		return ""
	}
	return value
}

func shippedManagerArgs(t *testing.T, rows map[string]settings.Row) map[string]string {
	t.Helper()
	args := map[string]string{}
	for key, row := range rows {
		if strings.HasPrefix(key, "--") && row.Chart != "-" {
			args[key] = installationFlagValue(t, row.Chart)
		}
	}
	return args
}

func TestManagerFlagsWhenAnInstallationKeepsItsArguments(t *testing.T) {
	useInstallationConnection(t)
	rows := settings.Rows(t)
	shipped := shippedManagerArgs(t, rows)
	for _, key := range slices.Sorted(maps.Keys(rows)) {
		row := rows[key]
		if !strings.HasPrefix(key, "--") {
			continue
		}
		t.Run(key+"/shipped", func(t *testing.T) {
			want := row.Chart
			if want == "-" {
				want = row.Absent
			}
			checkInstallationFlag(t, shipped, key, want)
		})
		t.Run(key+"/absent", func(t *testing.T) {
			args := maps.Clone(shipped)
			delete(args, key)
			checkInstallationFlag(t, args, key, row.Absent)
		})
		t.Run(key+"/empty", func(t *testing.T) {
			args := maps.Clone(shipped)
			args[key] = installationFlagValue(t, row.Zero)
			checkInstallationFlag(t, args, key, row.Empty)
		})
	}
}

func checkInstallationFlag(t *testing.T, args map[string]string, key, want string) {
	t.Helper()
	opts, message := parseInstallationFlags(t, args)
	if message != "" {
		require.Contains(t, message, key[1:])
	} else {
		message = startupFlagError(t, opts)
	}
	if reason, stop := strings.CutPrefix(want, "stop: "); stop {
		require.NotEmpty(t, strings.TrimSpace(reason), "the row must name the startup error")
		require.Contains(t, message, reason)
		t.Log(message)
		return
	}
	require.Empty(t, message)
	f := flag.Lookup(key[2:])
	require.NotNil(t, f)
	checkReturnedManagerOption(t, opts, key, f)
	want = installationFlagValue(t, want)
	if getter, ok := f.Value.(flag.Getter); ok {
		if _, ok := getter.Get().(time.Duration); ok {
			d, err := time.ParseDuration(want)
			require.NoError(t, err)
			want = d.String()
		}
	}
	require.Equal(t, want, f.Value.String())
}

// The first ConfigMap read means the manager accepted its flags and constructed its client.
type installationConfigRead struct{ request *http.Request }

func (r *installationConfigRead) RoundTrip(req *http.Request) (*http.Response, error) {
	if r.request == nil {
		r.request = req
	}
	return nil, errors.New("test reached the first ConfigMap read")
}

func useInstallationConnection(t *testing.T) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "kubeconfig")
	data := `apiVersion: v1
kind: Config
clusters:
- name: local
  cluster: {server: "http://127.0.0.1"}
contexts:
- name: local
  context: {cluster: local}
current-context: local
`
	require.NoError(t, os.WriteFile(path, []byte(data), 0600))
	t.Setenv("KUBECONFIG", path)
	// The client library gives its flag precedence over KUBECONFIG.
	if f := flag.Lookup("kubeconfig"); f != nil {
		previous := f.Value.String()
		require.NoError(t, f.Value.Set(""))
		t.Cleanup(func() { require.NoError(t, f.Value.Set(previous)) })
	}
}

func startupFlagError(t *testing.T, opts Options) string {
	t.Helper()
	original := setupLog
	defer func() { setupLog = original }()
	var message string
	setupLog = funcr.New(func(_, entry string) { message = entry }, funcr.Options{})
	read := &installationConfigRead{}
	transport := http.DefaultTransport
	http.DefaultTransport = read
	defer func() { http.DefaultTransport = transport }()
	s := startup{options: opts}
	require.False(t, s.run())
	if read.request == nil {
		require.NotEmpty(t, message, "manager stopped before reading its ConfigMap without reporting why")
		return message
	}
	require.Equal(t, http.MethodGet, read.request.Method)
	require.Equal(t, "/api/v1/namespaces/"+constants.OMENamespace+"/configmaps/"+constants.InferenceServiceConfigMapName, read.request.URL.Path)
	require.Contains(t, message, "test reached the first ConfigMap read")
	return ""
}

func TestWorkloadManagerWithTheEarlierArgumentsNamesItsMissingFlags(t *testing.T) {
	useInstallationConnection(t)
	// The installation passes two sample resource names for accelerator quota.
	args := map[string]string{
		"--zap-encoder": "console", "--config-cache-ttl": "30s",
		"--inferenceservice-max-concurrent-reconciles": "4", "--inferencereplica-max-concurrent-reconciles": "4",
		"--kube-api-qps": "100", "--kube-api-burst": "200",
		"--accelerator-resources": "example.com/accelerator-a,example.com/accelerator-b",
		"--metrics-bind-address":  ":8080", "--webhook": "true", "--leader-elect": "true",
		"--leader-elect-lease-duration": "120s", "--leader-elect-renew-deadline": "40s",
		"--leader-elect-retry-period": "8s", "--leader-elect-release-on-cancel": "true",
	}
	opts, message := parseInstallationFlags(t, args)
	require.Empty(t, message)
	require.Contains(t, startupFlagError(t, opts), "flags not set: --health-probe-addr, --webhook-port, --enable-inferencereplica-controller")
	require.Equal(t, []string{"--runtime-revision-retention", "--runtime-revision-grace-period"}, opts.runtimeRevisionGCFlagsNotSet())
	require.Zero(t, opts.runtimeRevisionResync)

	t.Run("required flags supplied", func(t *testing.T) {
		args["--health-probe-addr"], args["--webhook-port"], args["--enable-inferencereplica-controller"] = ":8081", "9443", "true"
		opts, message := parseInstallationFlags(t, args)
		require.Empty(t, message)
		cm := settings.EarlierConfigMap()
		cm.Name, cm.Namespace = constants.InferenceServiceConfigMapName, constants.OMENamespace
		s := startup{options: opts, clientSet: fake.NewSimpleClientset(cm)}
		require.True(t, runStartupSteps([]startupStep{s.requireFlags, s.loadDeployConfig, s.loadServingRuntimeConfig}))
		require.Nil(t, s.deployConfig.Replicas.WorkerSize())
		require.Zero(t, s.inheritMaxDepth)
	})
}

type installedRuntimeControllers struct {
	manager.Manager
	store       client.Client
	controllers []reconcile.Reconciler
}

func (m *installedRuntimeControllers) GetClient() client.Client { return m.store }

func (m *installedRuntimeControllers) Add(r manager.Runnable) error {
	m.controllers = append(m.controllers, r.(reconcile.Reconciler))
	return nil
}

// Only the history collector reads revisions. Its result schedules the next check.
func (m *installedRuntimeControllers) historyChecks(t *testing.T, reads *fakeclient.Calls) []time.Duration {
	t.Helper()
	var checks []time.Duration
	for _, controller := range m.controllers {
		before := reads.Count()
		result, err := controller.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKey{Name: "runtime"}})
		require.NoError(t, err)
		if reads.Count() > before {
			checks = append(checks, result.RequeueAfter)
		}
	}
	return checks
}

// Two revisions fall outside the ten kept by this installation. Only one has waited a full day.
func installationRevisions() []client.Object {
	now := time.Now().UTC()
	var objects []client.Object
	for i := range 12 {
		age := 25 * time.Hour
		if i == 1 {
			age = 23 * time.Hour
		}
		objects = append(objects, &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("revision-%02d", i), Namespace: constants.OMENamespace,
			CreationTimestamp: metav1.NewTime(now.AddDate(0, -1, 0).Add(time.Duration(i) * time.Hour)),
			Labels:            map[string]string{constants.RuntimeRevisionOfLabelKey: "runtime"},
			Annotations: map[string]string{
				constants.RuntimeRevisionCreatedByKey:       constants.RuntimeRevisionCreatedByOMEValue,
				constants.RuntimeRevisionGCEligibleSinceKey: now.Add(-age).Format(time.RFC3339),
			},
		}})
	}
	return objects
}

func checkInstallationRevisions(t *testing.T, store client.Client, cleanup bool) {
	t.Helper()
	list := &appsv1.ControllerRevisionList{}
	require.NoError(t, store.List(t.Context(), list, client.InNamespace(constants.OMENamespace)))
	found := map[string]bool{}
	for _, revision := range list.Items {
		_, marked := revision.Annotations[constants.RuntimeRevisionGCEligibleSinceKey]
		found[revision.Name] = marked
	}
	want := map[string]bool{}
	for i := range 12 {
		if i != 0 || !cleanup {
			want[fmt.Sprintf("revision-%02d", i)] = !cleanup || i == 1
		}
	}
	require.Equal(t, want, found)
}

func TestRuntimeHistoryCleanupNeedsBothInstalledLimits(t *testing.T) {
	shipped := shippedManagerArgs(t, settings.Rows(t))
	for _, tc := range []struct {
		name, key, value string
		checks           []time.Duration
	}{
		{"shipped", "", "", []time.Duration{5 * time.Minute}},
		{"retention omitted", "--runtime-revision-retention", "", nil},
		{"grace period omitted", "--runtime-revision-grace-period", "", nil},
		{"zero retention", "--runtime-revision-retention", "0", nil},
		{"zero grace period", "--runtime-revision-grace-period", "0s", nil},
		{"timer omitted", "--runtime-revision-resync", "", []time.Duration{0}},
		{"zero timer", "--runtime-revision-resync", "0s", []time.Duration{0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := maps.Clone(shipped)
			delete(args, tc.key)
			if tc.value != "" {
				args[tc.key] = tc.value
			}
			opts, message := parseInstallationFlags(t, args)
			require.Empty(t, message)
			base, err := manager.New(&rest.Config{Host: "http://localhost"}, manager.Options{
				Scheme: scheme, Metrics: metricsserver.Options{BindAddress: "0"}, HealthProbeBindAddress: "0",
				Controller: config.Controller{SkipNameValidation: ptr.To(true)},
			})
			require.NoError(t, err)
			reads := fakeclient.CountingVerb(fakeclient.List).OnKind(&appsv1.ControllerRevisionList{})
			registrations := &installedRuntimeControllers{Manager: base, store: fakeclient.New(t, reads, fakeclient.WithObjects(installationRevisions()...))}
			s := startup{options: opts, mgr: registrations, clientSet: fake.NewSimpleClientset()}
			require.True(t, s.setupServingRuntimeControllers())
			require.Len(t, registrations.controllers, 1+len(tc.checks), "inheritance runs on every workload manager")
			require.Equal(t, tc.checks, registrations.historyChecks(t, reads))
			checkInstallationRevisions(t, registrations.store, tc.checks != nil)
		})
	}
}

// withArgs gives a test its own flag set and arguments for GetOptions and
// restores the process's parsed command line afterwards: the test runner
// reads that command line again before every repeated run (-count).
func withArgs(t *testing.T, args ...string) {
	t.Helper()
	oldArgs, oldFlags := os.Args, flag.CommandLine
	flag.CommandLine = flag.NewFlagSet(args[0], flag.ExitOnError)
	os.Args = args
	t.Cleanup(func() {
		os.Args = oldArgs
		flag.CommandLine = oldFlags
	})
}

func TestSettingsIncludeFieldsInAnEmptyListOfPointers(t *testing.T) {
	type item struct {
		Label string `json:"label"`
	}
	type block struct {
		Items []*item `json:"items"`
	}
	fields := settings.Fields("example", block{})
	require.Contains(t, fields, "example.items[].label")
	fields = settings.Fields("example", block{Items: []*item{{Label: "engine"}}})
	require.Equal(t, "engine", fields["example.items[].label"])
}

func TestGetOptions(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		expected Options
	}{
		{
			name: "default options",
			args: []string{"cmd"},
			expected: Options{
				metricsAddr:             ":8080",
				enableLeaderElection:    false,
				enableWebhook:           false,
				leaderElectionNamespace: LeaderElectionNamespace,
				zapOpts:                 zap.Options{},
			},
		},
		{
			name: "custom options",
			args: []string{
				"cmd",
				"--metrics-bind-address=:9090",
				"--webhook-port=8443",
				"--leader-elect=true",
				"--webhook=true",
				"--health-probe-addr=:9091",
				"--leader-election-namespace=custom-namespace",
			},
			expected: Options{
				metricsAddr:             ":9090",
				webhookPort:             8443,
				enableLeaderElection:    true,
				enableWebhook:           true,
				probeAddr:               ":9091",
				leaderElectionNamespace: "custom-namespace",
				zapOpts:                 zap.Options{},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withArgs(t, tt.args...)

			options := GetOptions()
			assert.Equal(t, tt.expected.metricsAddr, options.metricsAddr)
			assert.Equal(t, tt.expected.webhookPort, options.webhookPort)
			assert.Equal(t, tt.expected.enableLeaderElection, options.enableLeaderElection)
			assert.Equal(t, tt.expected.enableWebhook, options.enableWebhook)
			assert.Equal(t, tt.expected.probeAddr, options.probeAddr)
			assert.Equal(t, tt.expected.leaderElectionNamespace, options.leaderElectionNamespace)
		})
	}
}

func TestDefaultOptions(t *testing.T) {
	opts := DefaultOptions()
	// The install supplies addresses for the endpoints it serves.
	assert.Equal(t, ":8080", opts.metricsAddr)
	assert.Zero(t, opts.webhookPort)
	assert.Empty(t, opts.probeAddr)
	// The install supplies the revision retention limits and controller switch.
	assert.Zero(t, opts.runtimeRevisionRetention)
	assert.Zero(t, opts.runtimeRevisionGracePeriod)
	assert.Zero(t, opts.runtimeRevisionResync)
	assert.False(t, opts.enableInferenceReplicaCtrl)
	assert.False(t, opts.inferenceReplicaCtrlFlagSet)
	assert.False(t, opts.enableLeaderElection)
	assert.False(t, opts.enableWebhook)
	assert.Empty(t, opts.pprofAddr, "profiling stays off unless the chart asks for it")
	assert.Equal(t, LeaderElectionNamespace, opts.leaderElectionNamespace)
	// Multi-cluster topology/identity/security flag defaults (the tunables moved
	// to the ConfigMap; these five stay flags).
	assert.False(t, opts.enableMultiCluster)
	assert.Equal(t, "", opts.multiClusterRole)
	assert.False(t, opts.allowExecCredentials)
	assert.Equal(t, "aws,gke-gcloud-auth-plugin,kubelogin", opts.execCredentialAllowedCmds)
	assert.Equal(t, "", opts.placementControlPlaneID)
	// No in-code default: the chart is the source of truth, and zero leaves
	// controller-runtime's own default in place.
	assert.Zero(t, opts.kubeAPIQPS)
	assert.Zero(t, opts.kubeAPIBurst)
	assert.Zero(t, opts.leaderElectionTiming.LeaseDuration)
	assert.Zero(t, opts.leaderElectionTiming.RenewDeadline)
	assert.Zero(t, opts.leaderElectionTiming.RetryPeriod)
}

func TestGetOptionsLeaderElectionTiming(t *testing.T) {
	withArgs(t, "cmd",
		"--leader-elect-lease-duration=60s",
		"--leader-elect-renew-deadline=40s",
		"--leader-elect-retry-period=8s",
	)

	o := GetOptions()
	assert.Equal(t, 60*time.Second, o.leaderElectionTiming.LeaseDuration)
	assert.Equal(t, 40*time.Second, o.leaderElectionTiming.RenewDeadline)
	assert.Equal(t, 8*time.Second, o.leaderElectionTiming.RetryPeriod)
	assert.NoError(t, o.leaderElectionTiming.Validate())
}

func TestManagerOptionsLeaderElectionReleaseOnCancel(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{name: "the manager option is off without the flag", args: []string{"cmd", "--leader-elect"}},
		{name: "the flag turns the manager option on", args: []string{"cmd", "--leader-elect", "--leader-elect-release-on-cancel"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withArgs(t, tt.args...)

			opts := (&startup{options: GetOptions()}).managerOptions(cache.Options{})
			t.Cleanup(opts.EventBroadcaster.Shutdown) //nolint:staticcheck // managerOptions starts the broadcaster the manager would own
			assert.Equal(t, tt.want, opts.LeaderElectionReleaseOnCancel)
		})
	}
}

func TestValidateLeaderElectionTimingWithReleaseOnCancel(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want bool
	}{
		{
			name: "start-up goes on when the lease outlasts a request timeout, retry and twice renew",
			args: []string{"cmd", "--leader-elect", "--leader-elect-release-on-cancel",
				"--leader-elect-lease-duration=120s", "--leader-elect-renew-deadline=40s", "--leader-elect-retry-period=8s"},
			want: true,
		},
		{
			name: "start-up stops when the lease does not outlast a request timeout, retry and twice renew",
			args: []string{"cmd", "--leader-elect", "--leader-elect-release-on-cancel",
				"--leader-elect-lease-duration=60s", "--leader-elect-renew-deadline=40s", "--leader-elect-retry-period=8s"},
		},
		{
			name: "start-up stops when the timing flags are unset",
			args: []string{"cmd", "--leader-elect", "--leader-elect-release-on-cancel"},
		},
		{
			name: "start-up goes on without the flag at a timing the flag would refuse",
			args: []string{"cmd", "--leader-elect",
				"--leader-elect-lease-duration=60s", "--leader-elect-renew-deadline=40s", "--leader-elect-retry-period=8s"},
			want: true,
		},
		{
			name: "start-up goes on with leader election off, the release flag set and no timing",
			args: []string{"cmd", "--leader-elect-release-on-cancel"},
			want: true,
		},
		{
			name: "start-up goes on with leader election off at a timing the release would refuse",
			args: []string{"cmd", "--leader-elect-release-on-cancel",
				"--leader-elect-lease-duration=60s", "--leader-elect-renew-deadline=40s", "--leader-elect-retry-period=8s"},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withArgs(t, tt.args...)

			assert.Equal(t, tt.want, (&startup{options: GetOptions()}).validateLeaderElectionTiming())
		})
	}
}

func TestGetOptionsKubeAPIRateLimits(t *testing.T) {
	withArgs(t, "cmd", "--kube-api-qps=50", "--kube-api-burst=100")

	o := GetOptions()
	assert.Equal(t, 50.0, o.kubeAPIQPS)
	assert.Equal(t, 100, o.kubeAPIBurst)
}

func TestStartupKubeAPIBurst(t *testing.T) {
	tests := []struct {
		name        string
		flags       []string
		wantStart   bool
		missingFlag string
	}{
		{name: "rate without burst", flags: []string{"--kube-api-qps=100"}},
		{name: "zero burst", flags: []string{"--kube-api-qps=100", "--kube-api-burst=0"}},
		{name: "negative burst", flags: []string{"--kube-api-qps=100", "--kube-api-burst=-1"}},
		{name: "missing address and zero burst", flags: []string{"--health-probe-addr=", "--kube-api-qps=100", "--kube-api-burst=0"}, missingFlag: "--health-probe-addr"},
		{name: "both set", flags: []string{"--kube-api-qps=100", "--kube-api-burst=200"}, wantStart: true},
		{name: "neither set", wantStart: true},
		{name: "zero rate", flags: []string{"--kube-api-qps=0"}, wantStart: true},
		{name: "rate rounds to zero in the client", flags: []string{"--kube-api-qps=1e-50"}, wantStart: true},
		{name: "burst alone", flags: []string{"--kube-api-burst=200"}, wantStart: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			args := []string{"cmd", "--health-probe-addr=0", "--enable-inferencereplica-controller=true"}
			withArgs(t, append(args, tt.flags...)...)
			var logs strings.Builder
			original := setupLog
			setupLog = zap.New(zap.WriteTo(&logs))
			t.Cleanup(func() { setupLog = original })

			s := startup{options: GetOptions()}
			allowed := s.requireFlags()
			if allowed {
				s.cfg = &rest.Config{Host: "https://localhost"}
				applyKubeAPIRateLimits(s.cfg, s.options.kubeAPIQPS, s.options.kubeAPIBurst)
				require.True(t, s.createClientset(), "%s", logs.String())
			}
			require.Equal(t, tt.wantStart, allowed, "%s", logs.String())
			if !tt.wantStart {
				assert.Contains(t, logs.String(), "set --kube-api-burst to a positive value when --kube-api-qps is positive")
			}
			if tt.missingFlag != "" {
				assert.Contains(t, logs.String(), "flags not set: "+tt.missingFlag)
			}
			for _, arg := range tt.flags {
				if strings.HasPrefix(arg, "--kube-api-burst=") {
					assert.NotRegexp(t, `flags not set: (--[a-z0-9-]+, )*--kube-api-burst\b`, logs.String())
				}
			}
		})
	}
}

func TestGetOptionsPprofBindAddress(t *testing.T) {
	withArgs(t, "cmd", "--pprof-bind-address=127.0.0.1:6060")

	o := GetOptions()
	assert.Equal(t, "127.0.0.1:6060", o.pprofAddr)
}

func TestApplyKubeAPIRateLimits(t *testing.T) {
	cfg := &rest.Config{}
	applyKubeAPIRateLimits(cfg, 50, 100)
	assert.EqualValues(t, 50, cfg.QPS)
	assert.Equal(t, 100, cfg.Burst)

	// Zero must not clobber a value already on the config — that would silently
	// drop the caller below controller-runtime's default.
	unset := &rest.Config{QPS: 20, Burst: 30}
	applyKubeAPIRateLimits(unset, 0, 0)
	assert.EqualValues(t, 20, unset.QPS)
	assert.Equal(t, 30, unset.Burst)

	// Overriding the rate preserves a burst supplied by the connection.
	qpsOnly := &rest.Config{QPS: 20, Burst: 30}
	applyKubeAPIRateLimits(qpsOnly, 50, 0)
	assert.EqualValues(t, 50, qpsOnly.QPS)
	assert.Equal(t, 30, qpsOnly.Burst)
}

// TestGetOptionsMultiCluster asserts the five retained multi-cluster flags parse
// and bind onto Options (the tunables are ConfigMap-driven and tested separately).
func TestGetOptionsMultiCluster(t *testing.T) {
	withArgs(t,
		"cmd",
		"--enable-multicluster",
		"--multicluster-role=control-plane",
		"--allow-exec-credentials",
		"--exec-credential-allowed-commands=aws,foo",
		"--placement-control-plane-id=cp-1",
	)

	o := GetOptions()
	assert.True(t, o.enableMultiCluster)
	assert.Equal(t, "control-plane", o.multiClusterRole)
	assert.True(t, o.allowExecCredentials)
	assert.Equal(t, "aws,foo", o.execCredentialAllowedCmds)
	assert.Equal(t, "cp-1", o.placementControlPlaneID)
}

// Mock for testing CRD availability
type mockCRDChecker struct {
	available bool
	err       error
}

func (m *mockCRDChecker) IsCrdAvailable(config *rest.Config, groupVersion, kind string) (bool, error) {
	return m.available, m.err
}

func TestSetupLogger(t *testing.T) {
	options := DefaultOptions()
	logger := zap.New(zap.UseFlagOptions(&options.zapOpts))
	ctrl.SetLogger(logger)
	assert.NotNil(t, ctrl.Log)
}

func TestLeaderElectionConfiguration(t *testing.T) {
	tests := []struct {
		name                  string
		enableLeaderElection  bool
		leaderElectionNS      string
		expectedLockName      string
		expectedLockNamespace string
	}{
		{
			name:                  "leader election disabled",
			enableLeaderElection:  false,
			leaderElectionNS:      LeaderElectionNamespace,
			expectedLockName:      LeaderLockName,
			expectedLockNamespace: LeaderElectionNamespace,
		},
		{
			name:                  "leader election enabled custom namespace",
			enableLeaderElection:  true,
			leaderElectionNS:      "custom-namespace",
			expectedLockName:      LeaderLockName,
			expectedLockNamespace: "custom-namespace",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := Options{
				enableLeaderElection:    tt.enableLeaderElection,
				leaderElectionNamespace: tt.leaderElectionNS,
			}
			assert.Equal(t, tt.expectedLockName, LeaderLockName)
			assert.Equal(t, tt.expectedLockNamespace, opts.leaderElectionNamespace)
		})
	}
}

func TestHealthProbeConfiguration(t *testing.T) {
	opts := DefaultOptions()
	assert.Empty(t, opts.probeAddr, "the chart supplies the health probe address; start-up stops without it")

	customOpts := Options{
		probeAddr: ":9091",
	}
	assert.Equal(t, ":9091", customOpts.probeAddr, "Custom health probe address should be set correctly")
}

func TestManagerProbeChecker(t *testing.T) {
	t.Run("webhook disabled", func(t *testing.T) {
		checker := managerProbeChecker(false, func() webhook.Server {
			t.Fatal("webhook server getter was called")
			return nil
		})
		require.NoError(t, checker(nil))
	})

	t.Run("webhook enabled", func(t *testing.T) {
		want := errors.New("webhook probe")
		calls := 0
		checker := managerProbeChecker(true, func() webhook.Server {
			calls++
			return webhookServerWithChecker{checker: func(*http.Request) error { return want }}
		})
		require.Equal(t, 1, calls)
		require.ErrorIs(t, checker(nil), want)
	})
}

type webhookServerWithChecker struct {
	webhook.Server
	checker healthz.Checker
}

func (s webhookServerWithChecker) StartedChecker() healthz.Checker {
	return s.checker
}

func TestWebhookConfiguration(t *testing.T) {
	opts := DefaultOptions()
	assert.Zero(t, opts.webhookPort, "the chart supplies the webhook port; start-up with --webhook stops without it")
	assert.False(t, opts.enableWebhook, "Webhook should be disabled by default")

	customOpts := Options{
		webhookPort:   8443,
		enableWebhook: true,
	}
	assert.Equal(t, 8443, customOpts.webhookPort, "Custom webhook port should be set correctly")
	assert.True(t, customOpts.enableWebhook, "Webhook should be enabled")
}

func TestDeclaredWebhooksAreRegistered(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "main.go", nil, parser.SkipObjectResolution)
	require.NoError(t, err)
	registered := map[string]bool{}
	ast.Inspect(file, func(node ast.Node) bool {
		call, ok := node.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			return true
		}
		selector, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		if path, isLit := call.Args[0].(*ast.BasicLit); isLit && selector.Sel.Name == "Register" && isWebhookServer(selector.X) {
			registered[strings.Trim(path.Value, `"`)] = true
		}
		if named, isNamed := call.Args[0].(*ast.SelectorExpr); isNamed && selector.Sel.Name == "Register" && isWebhookServer(selector.X) {
			if path, known := namedWebhookPaths[exprName(named)]; known {
				registered[path] = true
			}
		}
		if selector.Sel.Name == "NewWebhookManagedBy" && len(call.Args) == 2 {
			// controller-runtime derives the validator path from the registered v1beta1 type.
			if object, ok := call.Args[1].(*ast.UnaryExpr); ok {
				if literal, ok := object.X.(*ast.CompositeLit); ok {
					if kind, ok := literal.Type.(*ast.SelectorExpr); ok {
						registered["/validate-ome-io-v1beta1-"+strings.ToLower(kind.Sel.Name)] = true
					}
				}
			}
		}
		return true
	})

	manifests, err := filepath.Glob(filepath.Join("..", "..", "charts", "ome-resources", "templates", "ome-controller", "webhooks", "*.yaml"))
	require.NoError(t, err)
	manifests = append(manifests, filepath.Join("..", "..", "config", "webhook", "manifests.yaml"))
	declared := 0
	for _, manifest := range manifests {
		data, err := os.ReadFile(manifest)
		require.NoError(t, err)
		for _, line := range strings.Split(string(data), "\n") {
			if path, ok := strings.CutPrefix(strings.TrimSpace(line), "path: "); ok {
				declared++
				assert.True(t, registered[path], "%s declares %s but cmd/manager/main.go does not register it", manifest, path)
			}
		}
	}
	require.NotZero(t, declared, "no webhook paths found in the manifests")
}

// namedWebhookPaths resolves the path constants main.go registers by name
// instead of by string literal.
var namedWebhookPaths = map[string]string{
	"splitplan.ValidatorPath": splitplan.ValidatorPath,
}

// exprName renders a package-qualified selector such as splitplan.ValidatorPath.
func exprName(expr *ast.SelectorExpr) string {
	if pkg, ok := expr.X.(*ast.Ident); ok {
		return pkg.Name + "." + expr.Sel.Name
	}
	return expr.Sel.Name
}

// isWebhookServer reports whether expr is the webhook server a registration
// goes to: the hookServer variable or the manager's GetWebhookServer call.
func isWebhookServer(expr ast.Expr) bool {
	switch x := expr.(type) {
	case *ast.Ident:
		return x.Name == "hookServer"
	case *ast.CallExpr:
		selector, ok := x.Fun.(*ast.SelectorExpr)
		return ok && selector.Sel.Name == "GetWebhookServer"
	}
	return false
}

func TestMetricsConfiguration(t *testing.T) {
	opts := DefaultOptions()
	assert.Equal(t, ":8080", opts.metricsAddr)

	customOpts := Options{
		metricsAddr: ":9090",
	}
	assert.Equal(t, ":9090", customOpts.metricsAddr, "Custom metrics address should be set correctly")
}

// TestManagerSetup tests the manager configuration
func TestManagerSetup(t *testing.T) {
	tests := []struct {
		name          string
		opts          Options
		expectedError bool
		setupMockFunc func()
		cleanupFunc   func()
	}{
		{
			name: "valid configuration",
			opts: Options{
				metricsAddr:             "127.0.0.1:0",
				probeAddr:               "127.0.0.1:0",
				webhookPort:             18443,
				leaderElectionNamespace: LeaderElectionNamespace,
			},
			expectedError: false,
		},
		{
			name: "custom metrics port",
			opts: Options{
				metricsAddr:             "127.0.0.1:0",
				probeAddr:               "127.0.0.1:0",
				webhookPort:             19443,
				leaderElectionNamespace: LeaderElectionNamespace,
			},
			expectedError: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.setupMockFunc != nil {
				tt.setupMockFunc()
			}
			if tt.cleanupFunc != nil {
				defer tt.cleanupFunc()
			}

			cfg := &rest.Config{
				Host: "http://localhost:8080",
			}

			mgr, err := manager.New(cfg, manager.Options{
				Metrics: metricsserver.Options{
					BindAddress: tt.opts.metricsAddr},
				WebhookServer: webhook.NewServer(webhook.Options{
					Port: tt.opts.webhookPort}),
				LeaderElection:          tt.opts.enableLeaderElection,
				LeaderElectionID:        LeaderLockName,
				LeaderElectionNamespace: tt.opts.leaderElectionNamespace,
				HealthProbeBindAddress:  tt.opts.probeAddr,
			})

			if tt.expectedError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, mgr)
			}
		})
	}
}

// createMockConfigMap creates a mock ConfigMap for testing
func createMockConfigMap() *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "inferenceservice-config",
			Namespace: "ome",
		},
		Data: map[string]string{
			"deploy": `{
				"defaultDeploymentMode": "RawDeployment"
			}`,
			"ingress": `{
				"ingressGateway": "test-gateway",
				"ingressService": "test-service"
			}`,
		},
	}
}

func TestLoadPodBatchSizes(t *testing.T) {
	tests := []struct {
		name          string
		configMapData map[string]string
		omitConfigMap bool
		wantScaleUp   int32
		wantScaleDown intstr.IntOrString
		wantInterval  time.Duration
		wantError     string
	}{
		{
			name: "positive configured values",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleUpPodBatchSize":37,"scaleDownPodBatchSize":41,"scaleDownRequeueInterval":"7s"}`,
			},
			wantScaleUp:   37,
			wantScaleDown: intstr.FromInt32(41),
			wantInterval:  7 * time.Second,
		},
		{
			name: "percentage configured at manager startup",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownPodBatchSize":"10%"}`,
			},
			wantScaleDown: intstr.FromString("10%"),
		},
		{
			name: "scale-up field does not configure scale-down",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleUpPodBatchSize":37}`,
			},
			wantScaleUp: 37,
		},
		{
			name: "scale-down field does not configure scale-up",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownPodBatchSize":41}`,
			},
			wantScaleDown: intstr.FromInt32(41),
		},
		{
			name: "requeue interval does not configure either batch size",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownRequeueInterval":"11s"}`,
			},
			wantInterval: 11 * time.Second,
		},
		{
			name:          "absent lifecycle key preserves compatibility behavior",
			configMapData: map[string]string{},
		},
		{
			name: "absent field preserves compatibility behavior",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{}`,
			},
		},
		{
			name:          "missing ConfigMap is rejected",
			omitConfigMap: true,
			wantError:     `configmaps "inferenceservice-config" not found`,
		},
		{
			name: "malformed lifecycle JSON is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{not-json`,
			},
			wantError: "unable to parse lifecycle config json",
		},
		{
			name: "zero scale-up is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleUpPodBatchSize":0}`,
			},
			wantError: "must be > 0, got 0",
		},
		{
			name: "negative scale-up is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleUpPodBatchSize":-1}`,
			},
			wantError: "must be > 0, got -1",
		},
		{
			name: "zero scale-down is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownPodBatchSize":0}`,
			},
			wantError: "must be > 0, got 0",
		},
		{
			name: "negative scale-down is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownPodBatchSize":-1}`,
			},
			wantError: "must be > 0, got -1",
		},
		{
			name: "malformed scale-down type is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownPodBatchSize":"many"}`,
			},
			wantError: "lifecycle.scaleDownPodBatchSize",
		},
		{
			name: "malformed requeue interval is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownRequeueInterval":"many"}`,
			},
			wantError: "lifecycle.scaleDownRequeueInterval",
		},
		{
			name: "explicit empty requeue interval is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownRequeueInterval":""}`,
			},
			wantError: "lifecycle.scaleDownRequeueInterval",
		},
		{
			name: "zero requeue interval is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownRequeueInterval":"0s"}`,
			},
			wantError: "must be > 0, got 0s",
		},
		{
			name: "negative requeue interval is rejected",
			configMapData: map[string]string{
				controllerconfig.LifecycleConfigName: `{"scaleDownRequeueInterval":"-1s"}`,
			},
			wantError: "must be > 0, got -1s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientset := fake.NewSimpleClientset()
			if !tt.omitConfigMap {
				_, err := clientset.CoreV1().ConfigMaps(constants.OMENamespace).Create(
					context.Background(),
					&corev1.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{
							Name:      constants.InferenceServiceConfigMapName,
							Namespace: constants.OMENamespace,
						},
						Data: tt.configMapData,
					},
					metav1.CreateOptions{},
				)
				require.NoError(t, err)
			}

			before := len(clientset.Actions())
			got, err := loadPodBatchSizes(clientset)
			if tt.wantError != "" {
				require.ErrorContains(t, err, tt.wantError)
				assert.Equal(t, controllerconfig.PodBatchSizes{}, got)
			} else {
				require.NoError(t, err)
				if tt.wantScaleUp == 0 {
					assert.Nil(t, got.ScaleUp)
				} else {
					require.NotNil(t, got.ScaleUp)
					assert.Equal(t, tt.wantScaleUp, *got.ScaleUp)
				}
				if tt.wantScaleDown == (intstr.IntOrString{}) {
					assert.Nil(t, got.ScaleDown)
				} else {
					require.NotNil(t, got.ScaleDown)
					assert.Equal(t, tt.wantScaleDown, *got.ScaleDown)
				}
				assert.Equal(t, tt.wantInterval, got.ScaleDownRequeueInterval)
			}

			getCount := 0
			for _, action := range clientset.Actions()[before:] {
				if action.GetVerb() == "get" && action.GetResource().Resource == "configmaps" {
					getCount++
				}
			}
			assert.Equal(t, 1, getCount, "scale settings must share one ConfigMap GET")
		})
	}
}

// TestDeployConfigSetup tests the setup of deployment configuration
func TestDeployConfigSetup(t *testing.T) {
	tests := []struct {
		name        string
		setupFunc   func() (kubernetes.Interface, error)
		shouldError bool
	}{
		{
			name: "successful config setup",
			setupFunc: func() (kubernetes.Interface, error) {
				client := fake.NewSimpleClientset()
				// Create the required ConfigMap
				_, err := client.CoreV1().ConfigMaps("ome").Create(context.Background(), createMockConfigMap(), metav1.CreateOptions{})
				if err != nil {
					return nil, err
				}
				return client, nil
			},
			shouldError: false,
		},
		{
			name: "config setup failure",
			setupFunc: func() (kubernetes.Interface, error) {
				return nil, errors.New("failed to create clientset")
			},
			shouldError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientset, err := tt.setupFunc()
			if tt.shouldError {
				assert.Error(t, err)
				return
			}

			deployConfig, err := controllerconfig.NewDeployConfig(clientset)
			if tt.shouldError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, deployConfig)
			}
		})
	}
}

// TestIngressConfigSetup tests the setup of ingress configuration
func TestIngressConfigSetup(t *testing.T) {
	tests := []struct {
		name        string
		setupFunc   func() (kubernetes.Interface, error)
		shouldError bool
	}{
		{
			name: "successful ingress config setup",
			setupFunc: func() (kubernetes.Interface, error) {
				client := fake.NewSimpleClientset()
				// Create the required ConfigMap
				_, err := client.CoreV1().ConfigMaps("ome").Create(context.Background(), createMockConfigMap(), metav1.CreateOptions{})
				if err != nil {
					return nil, err
				}
				return client, nil
			},
			shouldError: false,
		},
		{
			name: "ingress config setup failure",
			setupFunc: func() (kubernetes.Interface, error) {
				return nil, errors.New("failed to create clientset")
			},
			shouldError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clientset, err := tt.setupFunc()
			if tt.shouldError {
				assert.Error(t, err)
				return
			}

			ingressConfig, err := controllerconfig.NewIngressConfig(clientset)
			if tt.shouldError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
				assert.NotNil(t, ingressConfig)
			}
		})
	}
}

// TestCRDSetup tests the setup of various CRDs
func TestCRDSetup(t *testing.T) {
	tests := []struct {
		name        string
		crdType     string
		available   bool
		setupError  error
		shouldError bool
	}{
		{
			name:        "Volcano CRD available",
			crdType:     "Volcano",
			available:   true,
			setupError:  nil,
			shouldError: false,
		},
		{
			name:        "Error checking CRD",
			crdType:     "Volcano",
			available:   false,
			setupError:  errors.New("failed to check CRD"),
			shouldError: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mockChecker := &mockCRDChecker{
				available: tt.available,
				err:       tt.setupError,
			}

			cfg := &rest.Config{}
			var err error

			switch tt.crdType {
			case "Volcano":
				_, err = mockChecker.IsCrdAvailable(cfg, volcano.SchemeGroupVersion.String(), constants.VolcanoQueueKind)
			}

			if tt.shouldError {
				assert.Error(t, err)
			} else {
				assert.NoError(t, err)
			}
		})
	}
}

func TestRunStartupSteps_StopsAtTheFirstStepThatDoesNotGoOn(t *testing.T) {
	var ran []string
	step := func(name string, next bool) startupStep {
		return func() bool {
			ran = append(ran, name)
			return next
		}
	}
	run := func(steps ...startupStep) (bool, string) {
		ran = nil
		return runStartupSteps(steps), strings.Join(ran, ",")
	}

	if next, order := run(step("first", true), step("second", true)); !next || order != "first,second" {
		t.Fatalf("every step went on: next=%v ran=%q, want next=true ran=first,second", next, order)
	}
	if next, order := run(step("first", true), step("stops", false), step("never", true)); next || order != "first,stops" {
		t.Fatalf("a step stopped start-up: next=%v ran=%q, want next=false ran=first,stops", next, order)
	}
	if next, order := run(); !next || order != "" {
		t.Fatalf("no steps: next=%v ran=%q, want next=true and nothing run", next, order)
	}

	stops := func() bool {
		ran = append(ran, "stops")
		return stop(errors.New("the apiserver refused the connection"), "Failed to create Kubernetes client set")
	}
	if next, order := run(step("first", true), stops, step("never", true)); next || order != "first,stops" {
		t.Fatalf("a step stopped start-up through stop: next=%v ran=%q, want next=false ran=first,stops", next, order)
	}
}

// The manager reads the revision retention settings and the controller switch
// from separate flags.
func TestGetOptionsRuntimeRevisionAndControllerFlags(t *testing.T) {
	oldArgs := os.Args
	defer func() {
		os.Args = oldArgs
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	}()

	flag.CommandLine = flag.NewFlagSet("cmd", flag.ExitOnError)
	os.Args = []string{
		"cmd",
		"--runtime-revision-retention=3",
		"--runtime-revision-grace-period=90m",
		"--runtime-revision-resync=90s",
		"--enable-inferencereplica-controller=true",
	}

	o := GetOptions()
	assert.Equal(t, 3, o.runtimeRevisionRetention)
	assert.Equal(t, 90*time.Minute, o.runtimeRevisionGracePeriod)
	assert.Equal(t, 90*time.Second, o.runtimeRevisionResync)
	assert.True(t, o.enableInferenceReplicaCtrl)
	assert.True(t, o.inferenceReplicaCtrlFlagSet)
}

// An explicit false disables the InferenceReplica controller.
func TestGetOptionsRecordsAControllerSwitchPassedAsFalse(t *testing.T) {
	withArgs(t, "cmd", "--enable-inferencereplica-controller=false")

	o := GetOptions()
	assert.False(t, o.enableInferenceReplicaCtrl)
	assert.True(t, o.inferenceReplicaCtrlFlagSet)
}

// The required flags depend on which endpoints and controllers this manager
// serves.
func TestFlagsNotSet(t *testing.T) {
	served := Options{metricsAddr: ":8080", probeAddr: ":8081", webhookPort: 9443, enableWebhook: true, inferenceReplicaCtrlFlagSet: true}
	tests := []struct {
		name    string
		options func(Options) Options
		notSet  []string
	}{
		{name: "the chart's flags", options: func(o Options) Options { return o }},
		{name: "endpoints turned off on purpose", options: func(o Options) Options { o.metricsAddr, o.probeAddr = "0", "0"; return o }},
		{name: "no metrics address", options: func(o Options) Options { o.metricsAddr = ""; return o }, notSet: []string{"--metrics-bind-address"}},
		{name: "no health address", options: func(o Options) Options { o.probeAddr = ""; return o }, notSet: []string{"--health-probe-addr"}},
		{name: "no webhook port with the webhook server", options: func(o Options) Options { o.webhookPort = 0; return o }, notSet: []string{"--webhook-port"}},
		{name: "no webhook port without the webhook server", options: func(o Options) Options { o.webhookPort, o.enableWebhook = 0, false; return o }},
		{name: "controller switch not passed", options: func(o Options) Options { o.inferenceReplicaCtrlFlagSet = false; return o }, notSet: []string{"--enable-inferencereplica-controller"}},
		{name: "controller switch not passed to a webhook-only manager", options: func(o Options) Options { o.inferenceReplicaCtrlFlagSet, o.webhookOnly = false, true; return o }},
		{name: "controller switch not passed to the control plane", options: func(o Options) Options {
			o.inferenceReplicaCtrlFlagSet, o.multiClusterRole = false, multiClusterRoleControlPlane
			return o
		}},
		{name: "nothing passed", options: func(Options) Options { return Options{} }, notSet: []string{"--metrics-bind-address", "--health-probe-addr", "--enable-inferencereplica-controller"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.notSet, tt.options(served).flagsNotSet())
		})
	}
}

// Startup checks the serving flags before opening any endpoint.
func TestRequireFlagsStopsTheStart(t *testing.T) {
	s := &startup{options: Options{}}
	assert.False(t, s.requireFlags(), "a manager with no flags does not start")
	s = &startup{options: Options{metricsAddr: "0", probeAddr: "0", inferenceReplicaCtrlFlagSet: true}}
	assert.True(t, s.requireFlags())
	s.options.strictSplitPlans = true
	assert.False(t, s.requireFlags(), "strict Split plans need a webhook-only manager")
	s.options.webhookOnly = true
	assert.True(t, s.requireFlags())
	s.options.checkSources = true
	assert.False(t, s.requireFlags(), "source checks need the control-plane role")
	s.options.multiClusterRole = multiClusterRoleControlPlane
	assert.True(t, s.requireFlags())
	s.options.webhookOnly, s.options.strictSplitPlans = false, false
	assert.False(t, s.requireFlags(), "source checks need a webhook-only manager")
}

// Both retention limits must be set before the manager starts deleting unused
// revisions.
func TestRuntimeRevisionGCFlagsNotSet(t *testing.T) {
	tests := []struct {
		name    string
		options Options
		notSet  []string
	}{
		{
			name:    "both set",
			options: Options{runtimeRevisionRetention: 10, runtimeRevisionGracePeriod: 24 * time.Hour},
		},
		{
			name:    "grace period not set",
			options: Options{runtimeRevisionRetention: 10},
			notSet:  []string{"--runtime-revision-grace-period"},
		},
		{
			name:    "retention not set",
			options: Options{runtimeRevisionGracePeriod: time.Hour},
			notSet:  []string{"--runtime-revision-retention"},
		},
		{
			name:   "neither set",
			notSet: []string{"--runtime-revision-retention", "--runtime-revision-grace-period"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.notSet, tt.options.runtimeRevisionGCFlagsNotSet())
		})
	}
}

// Webhook-only startup registers admission handlers.

func TestWebhookOnlyRejectsControllerLeadership(t *testing.T) {
	for _, tc := range []struct {
		name    string
		options Options
		valid   bool
	}{
		{"disabled server", Options{webhookOnly: true}, false},
		{"controller leadership", Options{webhookOnly: true, enableWebhook: true, enableLeaderElection: true}, false},
		{"admission only", Options{webhookOnly: true, enableWebhook: true}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := (&startup{options: tc.options}).validateWebhookOnlyOptions(); got != tc.valid {
				t.Fatalf("valid=%v, want %v", got, tc.valid)
			}
		})
	}
}

func TestWebhookOnlyStartupRegistersAdmissionWithoutControllers(t *testing.T) {
	s := &startup{}
	var names []string
	for _, step := range s.webhookOnlySteps() {
		names = append(names, runtime.FuncForPC(reflect.ValueOf(step).Pointer()).Name())
	}
	joined := strings.Join(names, "\n")
	for _, forbidden := range []string{"setupInferenceServiceController", "setupInferenceReplicaController", "setupMultiClusterControllers", "startEventBroadcaster", "addControllerIdentityCheck"} {
		if strings.Contains(joined, forbidden) {
			t.Fatalf("webhook-only startup registers %s", forbidden)
		}
	}
	for _, required := range []string{"loadDeployConfig", "loadIngressConfig", "buildRuntimeSelector", "registerModelWebhooks", "registerPodAndRuntimeWebhooks", "registerInferenceServiceWebhook"} {
		if !strings.Contains(joined, required) {
			t.Fatalf("webhook-only startup omits %s", required)
		}
	}
}

func TestWebhookOnlyFlagsAndCertificateDirectory(t *testing.T) {
	withArgs(t, "manager", "--webhook", "--webhook-only", "--webhook-cert-dir=/tmp/test-certificates")
	options := GetOptions()
	if !options.webhookOnly || options.webhookCertDir != "/tmp/test-certificates" {
		t.Fatal("webhook-only flags not applied")
	}
}

// sourceValidator keeps only the control plane's policy settings so
// cluster-local ingress, gateway translator and rollout defaults on the
// control plane never block services destined for workload clusters.
func TestSourceValidatorKeepsOnlyControlPlanePolicySettings(t *testing.T) {
	s := &startup{
		autoscalerPolicyFound:        true,
		rolloutPolicyFound:           true,
		rolloutMaxPlanBytes:          4096,
		forceCompleteConfigured:      true,
		defaultRatioTolerancePercent: ptr.To[int32](5),
		deployConfig:                 &controllerconfig.DeployConfig{Replicas: &controllerconfig.ReplicasDefaultsConfig{DefaultMinReplicas: ptr.To(2)}},
		ingressConfig:                &controllerconfig.IngressConfig{DisableIngressCreation: true, RouteProviderCapabilities: map[string][]string{"None": {}}},
		trafficTranslator:            envoygateway.New(),
	}
	assert.Equal(t, &isvc.InferenceServiceValidator{
		ControlPlaneOnly:        true,
		AutoscalerPolicyEnabled: true,
		RolloutPolicyEnabled:    true,
		RolloutMaxPlanBytes:     4096,
	}, s.sourceValidator())
}
