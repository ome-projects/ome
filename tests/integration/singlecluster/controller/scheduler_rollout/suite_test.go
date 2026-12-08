// Package schedulerrollout runs the controllers and the gang scheduler on one envtest server.
package schedulerrollout

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	ometesting "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

type schedulerFiles struct {
	binary, podGroupCRD string
}

func moduleDir(t *testing.T, module string) string {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "list", "-m", "-mod=readonly", "-f", "{{.Dir}}", module)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	require.NoError(t, err, "locate %s", module)
	dir := strings.TrimSpace(string(out))
	require.NotEmpty(t, dir, "locate %s in the module cache", module)
	return dir
}

func prepareScheduler(t *testing.T) schedulerFiles {
	t.Helper()
	plugins := moduleDir(t, "sigs.k8s.io/scheduler-plugins")
	files := schedulerFiles{
		binary:      os.Getenv("OME_TEST_SCHEDULER_BINARY"),
		podGroupCRD: filepath.Join(plugins, "config", "crd", "bases", "scheduling.x-k8s.io_podgroups.yaml"),
	}
	if files.binary == "" {
		files.binary = filepath.Join(t.TempDir(), "ome-scheduler")
		build := exec.CommandContext(t.Context(), "go", "build", "-o", files.binary, "./cmd/ome-scheduler")
		build.Dir = filepath.Join(moduleDir(t, "sigs.k8s.io/ome"), "scheduler")
		out, err := build.CombinedOutput()
		require.NoError(t, err, "build ome-scheduler: %s", out)
	}
	return files
}

type pool struct {
	*framework.Suite
	readers       countReaders
	workers       int
	kube          kubernetes.Interface
	domains       map[string]string
	schedulerPath string
	scheduler     *exec.Cmd
	schedulerDone chan struct{}
}

func startPool(t *testing.T, files schedulerFiles) *pool {
	t.Helper()
	return startPoolWithFramework(t, files, &framework.Framework{}, 0)
}

func startPoolWithFramework(t *testing.T, files schedulerFiles, fwk *framework.Framework, workers int) *pool {
	t.Helper()
	t.Setenv("USE_EXISTING_CLUSTER", "false")
	t.Setenv("KUBECONFIG", filepath.Join(t.TempDir(), "unused"))
	suite, err := framework.NewSuite(fwk)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, suite.Fwk.Teardown()) })
	require.NoError(t, scheduling.AddToScheme(suite.Fwk.Scheme()))
	opts := ometesting.CRDInstallForBusyHosts()
	opts.Paths = []string{files.podGroupCRD}
	opts.ErrorIfPathMissing = true
	_, err = envtest.InstallCRDs(suite.Cfg, opts)
	require.NoError(t, err, "install PodGroup from %s", files.podGroupCRD)
	suite.Cfg.QPS, suite.Cfg.Burst = 200, 400
	require.NoError(t, util.SeedDefaultConfigMaps(t.Context(), suite.Client))
	cm := &corev1.ConfigMap{}
	require.NoError(t, suite.Client.Get(t.Context(), client.ObjectKey{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}, cm))
	var lifecycle map[string]json.RawMessage
	require.NoError(t, json.Unmarshal([]byte(cm.Data[controllerconfig.LifecycleConfigName]), &lifecycle))
	lifecycle["prefillDecodeRoll"] = json.RawMessage(`{"keepRatio":true}`)
	lifecycle["requeue"] = json.RawMessage(`{"operation":"200ms","gate":"200ms"}`)
	data, err := json.Marshal(lifecycle)
	require.NoError(t, err)
	cm.Data[controllerconfig.LifecycleConfigName] = string(data)
	require.NoError(t, suite.Client.Update(t.Context(), cm))
	t.Cleanup(func() { require.NoError(t, suite.Fwk.StopManager(context.Background())) })
	kube, err := kubernetes.NewForConfig(suite.Cfg)
	require.NoError(t, err)
	p := &pool{Suite: suite, kube: kube, domains: map[string]string{}, schedulerPath: files.binary, workers: workers}
	p.readers.byNamespace = make(map[string]*countObservations)
	p.startControllers(t)
	p.createRuntime(t)
	p.startScheduler(t)
	t.Cleanup(func() { p.stopScheduler(t) })
	return p
}

func (p *pool) startControllers(t *testing.T) {
	t.Helper()
	// Controller-runtime closes each timed request's context when its pass returns.
	// The test's own deadline leaves the controller its whole running time.
	timeout := time.Duration(math.MaxInt64)
	if deadline, ok := t.Deadline(); ok {
		timeout = time.Until(deadline)
	}
	require.NoError(t, p.Fwk.StartManager(t.Context(), p.Cfg, p.controllers, func(opts *manager.Options) {
		opts.Controller.ReconciliationTimeout = timeout
		if p.workers > 0 {
			opts.Controller.MaxConcurrentReconciles = p.workers
		}
	}))
}

func (p *pool) controllers(ctx context.Context, mgr ctrl.Manager) error {
	if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
		return err
	}
	if err := components.SetupInferenceService(ctx, countManager{mgr, serviceCountClient{mgr.GetClient(), &p.readers}}); err != nil {
		return err
	}
	return components.SetupInferenceReplica(ctx, countManager{mgr, &replicaCountClient{Client: mgr.GetClient(), counts: &p.readers}})
}

func (p *pool) startScheduler(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	kubeconfig := filepath.Join(dir, "kubeconfig")
	data, err := util.RestConfigToKubeConfig(p.Cfg)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(kubeconfig, data, 0600))
	config := filepath.Join(dir, "scheduler.yaml")
	require.NoError(t, os.WriteFile(config, []byte(fmt.Sprintf(schedulerConfig, kubeconfig)), 0600))
	cmd := exec.Command(p.schedulerPath, "--config="+config,
		"--secure-port=0", "--bind-address=127.0.0.1", "--authentication-kubeconfig="+kubeconfig, "--authorization-kubeconfig="+kubeconfig)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	cmd.Stderr = os.Stderr
	require.NoError(t, cmd.Start(), "start scheduler %s", p.schedulerPath)
	p.scheduler = cmd
	done := make(chan struct{})
	p.schedulerDone = done
	go func() { _ = cmd.Wait(); close(done) }()
}

func (p *pool) stopScheduler(t *testing.T) {
	t.Helper()
	if p.scheduler == nil {
		return
	}
	err := p.scheduler.Process.Kill()
	<-p.schedulerDone
	state := p.scheduler.ProcessState
	p.scheduler = nil
	require.NoError(t, err, "scheduler exited early: %v", state)
	require.Equal(t, syscall.SIGKILL, state.Sys().(syscall.WaitStatus).Signal())
}

func (r *roll) changeDuringRoll(t *testing.T, p *corev1.Pod) {
	t.Helper()
	if r.duringRoll == "" || !r.rolling() || imageOf(p) != v1Image {
		return
	}
	switch r.duringRoll {
	case "restart controllers":
		require.NoError(t, r.Fwk.StopManager(t.Context()))
		r.startControllers(t)
	case "restart scheduler":
		r.stopScheduler(t)
		r.startScheduler(t)
	case "lose node":
		if p.Labels[constants.OMEComponentLabel] != "decoder" {
			return
		}
		require.NoError(t, r.kube.CoreV1().Nodes().Delete(t.Context(), p.Spec.NodeName, metav1.DeleteOptions{}))
		delete(r.domains, p.Spec.NodeName)
	case "scale prefill":
		r.fillPool(t, *r.service.Spec.Engine.MinReplicas+1)
	default:
		return
	}
	r.record("%s after %s left %s", r.duringRoll, p.Name, p.Spec.NodeName)
	r.duringRoll = ""
}

const schedulerConfig = `apiVersion: kubescheduler.config.k8s.io/v1
kind: KubeSchedulerConfiguration
clientConnection:
  kubeconfig: %q
  qps: 200
  burst: 400
leaderElection:
  leaderElect: false
podInitialBackoffSeconds: 1
podMaxBackoffSeconds: 1
profiles:
- schedulerName: default-scheduler
- schedulerName: ome-scheduler
  plugins:
    multiPoint:
      enabled:
      - name: OMEGangPack
      disabled:
      - name: DefaultPreemption
  pluginConfig:
  - name: OMEGangPack
    args:
      topologyKey: topology.kubernetes.io/zone
      podGroupTopologyKeyAnnotation: ome.io/topology-key
      defaultPermitTimeoutSeconds: 60
      podGroupSyncTimeoutSeconds: 10
      gcIntervalSeconds: 60
`
