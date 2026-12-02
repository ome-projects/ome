package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/util/intstr"

	"github.com/go-logr/logr/funcr"
	ginkgotypes "github.com/onsi/ginkgo/v2/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap/zapcore"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	volcano "volcano.sh/apis/pkg/apis/scheduling/v1beta1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	settings "sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig/testdata"
	testingutils "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/webhook/admission/splitplan"
)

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
		"--webhook": o.enableWebhook, "--webhook-only": o.webhookOnly, "--webhook-port": o.webhookPort,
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
		require.NoError(t, testingutils.ShippedChartValue(path, &data))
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
