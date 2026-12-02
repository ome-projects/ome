package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/require"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apiextensionsv1 "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	apiextensionsclient "k8s.io/apiextensions-apiserver/pkg/client/clientset/clientset"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	ometesting "sigs.k8s.io/ome/pkg/utils/testing"
)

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
