// Alfred is the OME GPU cluster caretaker: a leader-elected
// controller that observes the physical GPU layer and recommends corrective
// migrations. Explicit operator compatibility configuration enables guarded
// migration-request annotations handled by the workload-owning controllers.
//
// This binary wires two loops onto a controller-runtime manager:
//   - the observation loop (every replica): snapshot + gauges, read-only;
//   - the decision loop (leader only): policies → optional prediction or guarded
//     dispatch and arbitration → reporter.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/engine"
	"sigs.k8s.io/ome/pkg/alfred/guard"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/observer"
	"sigs.k8s.io/ome/pkg/alfred/podcache"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/defrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/domaindefrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/nodehealth"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/scheduling/process"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

var (
	scheme   = runtime.NewScheme()
	setupLog = ctrl.Log.WithName("alfred-setup")
)

// Leader-election parameters for leader election (mirrors
// cluster-autoscaler's pattern).
const (
	leaderElectionID = "alfred.ome.io"
	leaseDuration    = 15 * time.Second
	renewDeadline    = 10 * time.Second
	retryPeriod      = 2 * time.Second
)

func init() {
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(v1beta1.AddToScheme(scheme))
	// Kueue's queues are only ever listed through the API reader, never the
	// cache, so a cluster without Kueue does not stall cache start.
	utilruntime.Must(kueuev1beta2.AddToScheme(scheme))
}

func decisionPolicies(m *metrics.Metrics) []policy.Policy {
	return []policy.Policy{&nodehealth.Policy{}, &defrag.Policy{}, &tpudefrag.Policy{}, &domaindefrag.Policy{Metrics: m}}
}

// Options holds the command-line configuration.
type Options struct {
	metricsAddr             string
	probeAddr               string
	enableLeaderElection    bool
	namespace               string
	configMapName           string
	configMapKey            string
	simulationWorkers       string
	simulationTimeout       time.Duration
	migrationAPIVersion     string
	migrationServiceAccount string
	migrationAckTimeout     time.Duration
	migrationFailureBackoff time.Duration
	maintenanceCordon       bool
	defragmentationFence    bool
	zapOpts                 zap.Options
}

// DefaultOptions returns the flag defaults. The namespace defaults from the
// POD_NAMESPACE downward-API variable so the deployment needs no explicit
// flag.
func DefaultOptions() Options {
	return Options{
		metricsAddr:             ":8080",
		probeAddr:               ":8081",
		enableLeaderElection:    true,
		namespace:               constants.OMENamespace,
		configMapName:           "alfred-config",
		configMapKey:            "config.yaml",
		simulationTimeout:       10 * time.Second,
		migrationAckTimeout:     2 * time.Minute,
		migrationFailureBackoff: 5 * time.Minute,
	}
}

// GetOptions parses flags into Options.
func GetOptions() Options {
	opts := DefaultOptions()
	flag.StringVar(&opts.metricsAddr, "metrics-bind-address", opts.metricsAddr, "The address the metric endpoint binds to.")
	flag.StringVar(&opts.probeAddr, "health-probe-bind-address", opts.probeAddr, "The address the probe endpoint binds to.")
	flag.BoolVar(&opts.enableLeaderElection, "leader-elect", opts.enableLeaderElection,
		"Enable leader election. Only the leader runs the decision loop; all replicas observe.")
	flag.StringVar(&opts.namespace, "namespace", opts.namespace,
		"Namespace holding Alfred's ConfigMaps and leader-election Lease.")
	flag.StringVar(&opts.configMapName, "config-name", opts.configMapName, "Name of the Alfred configuration ConfigMap.")
	flag.StringVar(&opts.configMapKey, "config-key", opts.configMapKey, "Key inside the ConfigMap holding config.yaml.")
	flag.StringVar(&opts.simulationWorkers, "simulation-workers", "", "Absolute path to the trusted startup worker registry JSON; empty disables prediction and dispatch of moves that need a simulation.")
	flag.DurationVar(&opts.simulationTimeout, "simulation-timeout", opts.simulationTimeout, "Whole-process timeout per scheduler prediction (positive, at most 1m).")
	flag.StringVar(&opts.migrationAPIVersion, "migration-api-version", "", "Operator-confirmed migration API compatibility: v1, or v2 for a consumer that also accepts version 2 requests; empty disables migration dispatch.")
	flag.StringVar(&opts.migrationServiceAccount, "migration-service-account", "", "Alfred service account name enforced by the migration admission guard; required with migration-api-version.")
	flag.BoolVar(&opts.maintenanceCordon, "enable-maintenance-cordon", false, "Let execute mode cordon nodes that a maintenance rule with cordon: true puts under maintenance. Requires node patch permission; Alfred never uncordons.")
	flag.BoolVar(&opts.defragmentationFence, "enable-defragmentation-fence", false, "Let execute mode cordon the TPU partitions the TPU defragmentation policy drains, and uncordon them when the drain ends. Requires node patch permission; Alfred uncordons only nodes it fenced.")
	flag.DurationVar(&opts.migrationAckTimeout, "migration-ack-timeout", opts.migrationAckTimeout, "Timeout before marking an unacknowledged request stalled (positive, at most 1h).")
	flag.DurationVar(&opts.migrationFailureBackoff, "migration-failure-backoff", opts.migrationFailureBackoff, "Backoff after migration failure (positive, at most 1h).")
	opts.zapOpts.BindFlags(flag.CommandLine)
	flag.Parse()
	return opts
}

func main() {
	opts := GetOptions()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&opts.zapOpts)))
	if err := validateOptions(opts); err != nil {
		setupLog.Error(err, "invalid startup configuration")
		os.Exit(1)
	}
	ctx := ctrl.SetupSignalHandler()

	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), manager.Options{
		Scheme:                  scheme,
		Metrics:                 metricsserver.Options{BindAddress: opts.metricsAddr},
		HealthProbeBindAddress:  opts.probeAddr,
		LeaderElection:          opts.enableLeaderElection,
		LeaderElectionID:        leaderElectionID,
		LeaderElectionNamespace: opts.namespace,
		LeaseDuration:           ptr(leaseDuration),
		RenewDeadline:           ptr(renewDeadline),
		RetryPeriod:             ptr(retryPeriod),
		Cache: cache.Options{
			ByObject: map[client.Object]cache.ByObject{
				// Alfred reads ConfigMaps only in its own namespace
				// (alfred-config, alfred-recommendations); do not
				// cache the rest of the cluster's ConfigMaps.
				&corev1.ConfigMap{}: {
					Namespaces: map[string]cache.Config{opts.namespace: {}},
				},
				// The pod cache is cluster-wide by design (non-OME
				// GPU occupants count against capacity); the
				// transform bounds its memory cost.
				&corev1.Pod{}: {Transform: podcache.Transform},
			},
		},
	})
	if err != nil {
		setupLog.Error(err, "unable to create manager")
		os.Exit(1)
	}

	if err := mgr.GetFieldIndexer().IndexField(context.Background(), &corev1.Pod{}, "spec.nodeName",
		func(obj client.Object) []string {
			pod := obj.(*corev1.Pod)
			if pod.Spec.NodeName == "" {
				return nil
			}
			return []string{pod.Spec.NodeName}
		}); err != nil {
		setupLog.Error(err, "unable to index pods by spec.nodeName")
		os.Exit(1)
	}

	alfredMetrics := metrics.New(nil)
	store := config.NewStore()

	watcher := &config.Watcher{
		Cache:     mgr.GetCache(),
		Namespace: opts.namespace,
		Name:      opts.configMapName,
		Key:       opts.configMapKey,
		Store:     store,
		Log:       ctrl.Log.WithName("alfred-config"),
		Recorder:  mgr.GetEventRecorderFor("alfred"),
		Observer:  alfredMetrics,
	}
	if err := mgr.Add(watcher); err != nil {
		setupLog.Error(err, "unable to add config watcher")
		os.Exit(1)
	}

	predictions, err := predictionStage(ctx, mgr.GetAPIReader(), opts)
	if err != nil {
		setupLog.Error(err, "unable to configure recommendation simulation")
		os.Exit(1)
	}
	loops, err := buildLoops(opts, loopClients{client: mgr.GetClient(), reader: mgr.GetAPIReader(), cache: mgr.GetCache(),
		recorder: mgr.GetEventRecorderFor("alfred")}, store, alfredMetrics, predictions)
	if err != nil {
		setupLog.Error(err, "unable to configure migration dispatch")
		os.Exit(1)
	}
	for _, runnable := range []manager.Runnable{loops.observations, loops.earlyTicker, loops.decisions} {
		if err := mgr.Add(runnable); err != nil {
			setupLog.Error(err, "unable to add a loop")
			os.Exit(1)
		}
	}

	if err := mgr.AddHealthzCheck("healthz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up health check")
		os.Exit(1)
	}
	if err := mgr.AddReadyzCheck("readyz", healthz.Ping); err != nil {
		setupLog.Error(err, "unable to set up ready check")
		os.Exit(1)
	}

	// alfred_leader_status: 0 on every replica until this one wins the
	// Lease; only the leader runs the decision loop.
	go func() {
		pod := podIdentity()
		alfredMetrics.LeaderStatus.WithLabelValues(pod).Set(0)
		select {
		case <-mgr.Elected():
			alfredMetrics.LeaderStatus.WithLabelValues(pod).Set(1)
		case <-ctx.Done():
		}
	}()

	setupLog.Info("starting alfred",
		"namespace", opts.namespace, "config", opts.configMapName, "leaderElection", opts.enableLeaderElection)
	if err := mgr.Start(ctx); err != nil {
		setupLog.Error(err, "problem running alfred")
		os.Exit(1)
	}
}

func validateOptions(opts Options) error {
	switch opts.migrationAPIVersion {
	case "", snapshot.MigrationRequestV1, snapshot.MigrationRequestV2:
	default:
		return fmt.Errorf("migration-api-version must be empty, v1 or v2")
	}
	if opts.migrationAckTimeout <= 0 || opts.migrationAckTimeout > time.Hour {
		return fmt.Errorf("migration-ack-timeout must be positive and at most 1h")
	}
	if opts.migrationFailureBackoff <= 0 || opts.migrationFailureBackoff > time.Hour {
		return fmt.Errorf("migration-failure-backoff must be positive and at most 1h")
	}
	if opts.migrationAPIVersion == "" {
		return nil
	}
	if opts.migrationServiceAccount == "" || len(validation.IsDNS1123Subdomain(opts.migrationServiceAccount)) != 0 {
		return fmt.Errorf("migration-service-account must be a nonempty DNS1123 name")
	}
	if !opts.enableLeaderElection {
		return fmt.Errorf("migration dispatch requires leader election")
	}
	return nil
}

// loopClients are what the loops read and write through: the manager's
// cached client, its API reader, its cache and its event recorder.
type loopClients struct {
	client   client.Client
	reader   client.Reader
	cache    cache.Cache
	recorder record.EventRecorder
}

// commandLoops are the loops the command runs.
type commandLoops struct {
	observations *observer.Loop
	earlyTicker  *engine.EarlyTicker
	decisions    *engine.DecisionLoop
}

// buildLoops wires the observation loop, the early ticker and the decision
// loop, which submits guarded migration requests through OME's migration API
// when opts configure it.
func buildLoops(opts Options, c loopClients, store *config.Store, m *metrics.Metrics, predictions *engine.PredictionStage) (commandLoops, error) {
	observations := &observer.Loop{
		Reader:      c.client,
		KueueReader: c.reader,
		Store:       store,
		Metrics:     m,
		Log:         ctrl.Log.WithName("alfred-observer"),
		Scorer: func(snap *snapshot.ClusterSnapshot, cfg *config.Config, m *metrics.Metrics) {
			defrag.PublishScores(snap, cfg, m)
			tpudefrag.PublishPartitions(snap, cfg, m)
			domaindefrag.PublishHeadroom(snap, cfg, m)
		},
	}
	earlyTicker := &engine.EarlyTicker{
		Cache:     c.cache,
		Store:     store,
		Log:       ctrl.Log.WithName("alfred-earlytick"),
		Namespace: opts.namespace,
		C:         make(chan struct{}, 1),
	}
	observations.Observed = earlyTicker.ObserveSnapshot
	decisions := &engine.DecisionLoop{
		Snapshots:   observations,
		Store:       store,
		Policies:    decisionPolicies(m),
		Predictions: predictions,
		Arbiter:     &engine.Arbiter{Ledger: engine.NewLedger()},
		Reporter: &engine.Reporter{
			Client:        c.client,
			DirectReader:  c.reader,
			Recorder:      c.recorder,
			Metrics:       m,
			Log:           ctrl.Log.WithName("alfred-reporter"),
			Namespace:     opts.namespace,
			ConfigMapName: opts.configMapName,
		},
		Metrics:   m,
		Log:       ctrl.Log.WithName("alfred-decision"),
		EarlyTick: earlyTicker.C,
	}
	if opts.maintenanceCordon {
		decisions.Cordoner = &engine.MaintenanceCordoner{Client: c.client, Reader: c.reader, Recorder: c.recorder, Metrics: m,
			Log: ctrl.Log.WithName("alfred-cordon")}
	}
	if opts.defragmentationFence {
		decisions.Fencer = &engine.DefragmentationFencer{Client: c.client, Reader: c.reader, Recorder: c.recorder, Metrics: m,
			Log: ctrl.Log.WithName("alfred-defrag-fence")}
	}
	if err := configureMigration(opts, c.reader, c.client, observations, decisions); err != nil {
		return commandLoops{}, err
	}
	return commandLoops{observations: observations, earlyTicker: earlyTicker, decisions: decisions}, nil
}

func configureMigration(opts Options, reader client.Reader, cl client.Client, observations *observer.Loop, decisions *engine.DecisionLoop) error {
	if err := validateOptions(opts); err != nil {
		return err
	}
	if opts.migrationAPIVersion == "" {
		return nil
	}
	// Without simulation-workers, only moves that need no simulation (onto a
	// new TPU slice, or pinned to a required target) dispatch; the dispatcher
	// withholds the others. Configured workers must have loaded.
	var simulator scheduling.Simulator
	if opts.simulationWorkers != "" {
		if decisions.Predictions == nil || decisions.Predictions.Simulator == nil {
			return fmt.Errorf("migration dispatch requires the configured simulation worker to load")
		}
		simulator = decisions.Predictions.Simulator
	}
	admissionGuard := &guard.Guard{Reader: reader, Namespace: opts.namespace, ServiceAccount: opts.migrationServiceAccount}
	dispatcher := &engine.Dispatcher{
		// cl reads through the manager's cache, so a move Alfred does not
		// simulate replays the policy without listing every Pod from the API
		// server.
		Reader: reader, CacheReader: cl, Client: cl, Simulator: simulator,
		Guard: admissionGuard.Check, Namespace: opts.namespace,
		Options: engine.DispatchOptions{APIVersion: opts.migrationAPIVersion,
			AcknowledgementTimeout: opts.migrationAckTimeout, FailureBackoff: opts.migrationFailureBackoff},
		// The dispatcher replays the policies before each write; its own
		// instances publish no gauge, so the gauges show the decision pass.
		Policies: decisionPolicies(nil), Store: decisions.Store, Metrics: decisions.Metrics,
	}
	if decisions.Cordoner != nil {
		dispatcher.MaintenanceFence = decisions.Cordoner.Fenced
	}
	decisions.Dispatcher = dispatcher
	observations.OMENativeExecutor = func(context.Context) snapshot.OMENativeExecutorState {
		return snapshot.ConfiguredExecutor(opts.migrationAPIVersion)
	}
	return nil
}

func predictionStage(ctx context.Context, reader client.Reader, opts Options) (*engine.PredictionStage, error) {
	if opts.simulationTimeout <= 0 || opts.simulationTimeout > time.Minute {
		return nil, fmt.Errorf("simulation-timeout must be positive and at most 1m")
	}
	if opts.simulationWorkers == "" {
		return nil, nil
	}
	// Bound the complete startup probe, not just each configured worker.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	registry, err := process.Load(ctx, opts.simulationWorkers, opts.simulationTimeout)
	if err != nil {
		return nil, err
	}
	return &engine.PredictionStage{Reader: reader, Simulator: registry}, nil
}

func ptr[T any](v T) *T { return &v }

func podIdentity() string {
	if pod := os.Getenv("POD_NAME"); pod != "" {
		return pod
	}
	hostname, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return hostname
}
