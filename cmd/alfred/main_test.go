package main

import (
	"context"
	"flag"
	"os"
	"slices"
	"testing"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/engine"
	"sigs.k8s.io/ome/pkg/alfred/observer"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
)

func resetFlags(t *testing.T, args []string) {
	t.Helper()
	oldArgs := os.Args
	t.Cleanup(func() {
		os.Args = oldArgs
		flag.CommandLine = flag.NewFlagSet(os.Args[0], flag.ExitOnError)
	})
	flag.CommandLine = flag.NewFlagSet(args[0], flag.ExitOnError)
	os.Args = args
}

func TestDefaultOptions(t *testing.T) {
	opts := DefaultOptions()
	if opts.simulationWorkers != "" || opts.simulationTimeout != 10*time.Second {
		t.Fatalf("simulation must be opt-in with a bounded timeout: %+v", opts)
	}
	if opts.metricsAddr != ":8080" || opts.probeAddr != ":8081" {
		t.Fatalf("default addresses: %+v", opts)
	}
	if !opts.enableLeaderElection {
		t.Fatal("leader election must default on")
	}
	if opts.configMapName != "alfred-config" || opts.configMapKey != "config.yaml" {
		t.Fatalf("default config source: %+v", opts)
	}
	if opts.namespace == "" {
		t.Fatal("namespace must have a default")
	}
}

func TestGetOptionsDefaults(t *testing.T) {
	resetFlags(t, []string{"alfred"})
	opts := GetOptions()
	if opts.metricsAddr != ":8080" || opts.probeAddr != ":8081" {
		t.Fatalf("defaults not applied: %+v", opts)
	}
	if !opts.enableLeaderElection || opts.configMapName != "alfred-config" || opts.configMapKey != "config.yaml" {
		t.Fatalf("defaults not applied: %+v", opts)
	}
}

func TestMigrationStartupDefaultsAndFlags(t *testing.T) {
	resetFlags(t, []string{"alfred"})
	opts := GetOptions()
	if opts.migrationAPIVersion != "" || opts.migrationServiceAccount != "" {
		t.Fatalf("migration execution must require explicit compatibility and identity configuration: %+v", opts)
	}
	if opts.migrationAckTimeout != 2*time.Minute || opts.migrationFailureBackoff != 5*time.Minute {
		t.Fatalf("migration acknowledgement timeout and failure backoff must be bounded: %+v", opts)
	}
	if err := validateOptions(opts); err != nil {
		t.Fatalf("recommend-only defaults rejected: %v", err)
	}
	resetFlags(t, []string{"alfred", "--migration-api-version=v1", "--migration-service-account=caretaker", "--migration-ack-timeout=3m", "--migration-failure-backoff=7m", "--simulation-workers=/etc/alfred/workers.json"})
	opts = GetOptions()
	if opts.migrationAPIVersion != "v1" || opts.migrationServiceAccount != "caretaker" || opts.migrationAckTimeout != 3*time.Minute || opts.migrationFailureBackoff != 7*time.Minute {
		t.Fatalf("migration startup flags not parsed: %+v", opts)
	}
	if err := validateOptions(opts); err != nil {
		t.Fatalf("valid migration startup rejected: %v", err)
	}
}

func TestMigrationStartupRejectsUnsafeOptions(t *testing.T) {
	valid := DefaultOptions()
	valid.migrationAPIVersion = "v1"
	valid.migrationServiceAccount = "ome-alfred"
	valid.simulationWorkers = "/etc/alfred/workers.json"
	for _, tc := range []struct {
		name   string
		change func(*Options)
	}{
		{"unsupported API", func(o *Options) { o.migrationAPIVersion = "v3" }},
		{"missing account", func(o *Options) { o.migrationServiceAccount = "" }},
		{"invalid account", func(o *Options) { o.migrationServiceAccount = "Bad_Account" }},
		{"leader election disabled", func(o *Options) { o.enableLeaderElection = false }},
		{"zero acknowledgement timeout", func(o *Options) { o.migrationAckTimeout = 0 }},
		{"negative acknowledgement timeout", func(o *Options) { o.migrationAckTimeout = -time.Second }},
		{"long acknowledgement timeout", func(o *Options) { o.migrationAckTimeout = time.Hour + time.Second }},
		{"zero failure backoff", func(o *Options) { o.migrationFailureBackoff = 0 }},
		{"negative failure backoff", func(o *Options) { o.migrationFailureBackoff = -time.Second }},
		{"long failure backoff", func(o *Options) { o.migrationFailureBackoff = time.Hour + time.Second }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := valid
			tc.change(&opts)
			if err := validateOptions(opts); err == nil {
				t.Fatalf("unsafe startup configuration accepted: %+v", opts)
			}
		})
	}
	valid.migrationAckTimeout, valid.migrationFailureBackoff = time.Hour, time.Hour
	if err := validateOptions(valid); err != nil {
		t.Fatalf("inclusive timeout limits rejected: %v", err)
	}
	valid.simulationWorkers = ""
	if err := validateOptions(valid); err != nil {
		t.Fatalf("dispatch without a simulation worker, for moves that need none, rejected: %v", err)
	}
	valid.migrationAPIVersion = "v2"
	if err := validateOptions(valid); err != nil {
		t.Fatalf("migration API v2 rejected: %v", err)
	}
}

type startupSimulator struct{}

func (startupSimulator) Evaluate(context.Context, scheduling.Request) (scheduling.Result, error) {
	return scheduling.Result{}, nil
}

func TestConfigureMigrationRequiresOptInAndLoadedWorker(t *testing.T) {
	opts := DefaultOptions()
	observations := &observer.Loop{}
	decisions := &engine.DecisionLoop{Store: config.NewStore()}
	if _, err := decisions.Store.Update([]byte("schemaVersion: 1\nmode: execute")); err != nil {
		t.Fatal(err)
	}
	if err := configureMigration(opts, nil, nil, observations, decisions); err != nil {
		t.Fatal(err)
	}
	if observations.OMENativeExecutor != nil || decisions.Dispatcher != nil {
		t.Fatal("execute configuration cannot bypass the startup compatibility opt-in")
	}
	opts.migrationAPIVersion, opts.migrationServiceAccount = "v1", "ome-alfred"
	opts.simulationWorkers = "/etc/alfred/workers.json"
	if err := configureMigration(opts, nil, nil, observations, decisions); err == nil {
		t.Fatal("opt-in without a successfully loaded worker must fail startup")
	}
	decisions.Predictions = &engine.PredictionStage{}
	if err := configureMigration(opts, nil, nil, observations, decisions); err == nil {
		t.Fatal("a prediction stage without its simulator must fail startup")
	}

	// Without configured workers, dispatch runs with no simulator: only moves
	// onto a new TPU slice can be submitted.
	opts.simulationWorkers = ""
	decisions.Predictions = nil
	if err := configureMigration(opts, nil, nil, observations, decisions); err != nil {
		t.Fatalf("dispatch without a simulation worker rejected: %v", err)
	}
	dispatcher, ok := decisions.Dispatcher.(*engine.Dispatcher)
	if !ok || dispatcher.Simulator != nil {
		t.Fatalf("dispatcher must have no simulator without simulation-workers: %+v", decisions.Dispatcher)
	}
}

func TestConfigureMigrationReusesWorkerAndChecksGuard(t *testing.T) {
	opts := DefaultOptions()
	opts.namespace = "caretaker"
	opts.migrationAPIVersion, opts.migrationServiceAccount = "v1", "custom-alfred"
	opts.simulationWorkers = "/etc/alfred/workers.json"
	opts.migrationAckTimeout, opts.migrationFailureBackoff = 3*time.Minute, 7*time.Minute
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	direct := fake.NewClientBuilder().WithScheme(scheme).Build()
	observations := &observer.Loop{}
	decisions := &engine.DecisionLoop{Store: config.NewStore(), Predictions: &engine.PredictionStage{Reader: cl, Simulator: &startupSimulator{}}}
	if err := configureMigration(opts, direct, cl, observations, decisions); err != nil {
		t.Fatal(err)
	}
	compatibility := observations.OMENativeExecutor(context.Background())
	if !compatibility.Available || compatibility.WireVersion != "v1" || compatibility.Reason != "OperatorConfigured" || !compatibility.RenewTime.IsZero() {
		t.Fatalf("operator compatibility must not claim a liveness observation: %+v", compatibility)
	}
	dispatcher, ok := decisions.Dispatcher.(*engine.Dispatcher)
	if !ok || dispatcher.Reader != direct || dispatcher.Client != cl || dispatcher.Simulator != decisions.Predictions.Simulator || dispatcher.Store != decisions.Store {
		t.Fatalf("dispatcher did not reuse the direct reader, worker and configuration: %+v", decisions.Dispatcher)
	}
	if dispatcher.CacheReader != cl {
		t.Fatal("TPU slice moves must replay the policy through the cached client, not the direct reader")
	}
	if dispatcher.Namespace != "caretaker" || dispatcher.Options.APIVersion != "v1" || dispatcher.Options.AcknowledgementTimeout != 3*time.Minute || dispatcher.Options.FailureBackoff != 7*time.Minute {
		t.Fatalf("dispatcher startup bounds or identity namespace changed: %+v", dispatcher)
	}
	if dispatcher.Guard == nil || dispatcher.Guard(context.Background()) == nil {
		t.Fatal("missing admission objects must fail the wired dispatcher guard")
	}

	opts.migrationAPIVersion = "v2"
	if err := configureMigration(opts, direct, cl, observations, decisions); err != nil {
		t.Fatal(err)
	}
	if got := observations.OMENativeExecutor(context.Background()); !got.Available || got.WireVersion != "v2" {
		t.Fatalf("executor state with migration API v2 = %+v, want available with wire version v2", got)
	}
	if got := decisions.Dispatcher.(*engine.Dispatcher).Options.APIVersion; got != "v2" {
		t.Fatalf("dispatcher API version = %q, want v2", got)
	}
}

func TestPredictionStageDisabledAndInvalidStartup(t *testing.T) {
	opts := DefaultOptions()
	stage, err := predictionStage(context.Background(), nil, opts)
	if err != nil || stage != nil {
		t.Fatalf("default should not create a worker: %v %v", stage, err)
	}
	for _, timeout := range []time.Duration{0, -time.Second, time.Minute + time.Second} {
		opts.simulationTimeout = timeout
		if _, err := predictionStage(context.Background(), nil, opts); err == nil {
			t.Fatalf("accepted invalid timeout %v", timeout)
		}
	}
	opts = DefaultOptions()
	opts.simulationWorkers = "/does-not-exist/alfred-workers.json"
	if _, err := predictionStage(context.Background(), nil, opts); err == nil {
		t.Fatal("configured missing registry must fail startup")
	}
}

func TestGetOptionsCustom(t *testing.T) {
	resetFlags(t, []string{
		"alfred",
		"--metrics-bind-address=:9090",
		"--health-probe-bind-address=:9091",
		"--leader-elect=false",
		"--namespace=caretaker",
		"--config-name=my-config",
		"--config-key=alfred.yaml",
		"--simulation-workers=/etc/alfred/workers.json",
		"--simulation-timeout=7s",
		"--enable-defragmentation-fence=true",
	})
	opts := GetOptions()
	if !opts.defragmentationFence {
		t.Fatal("--enable-defragmentation-fence not parsed")
	}
	if opts.simulationWorkers != "/etc/alfred/workers.json" || opts.simulationTimeout != 7*time.Second {
		t.Fatalf("simulation options not parsed: %+v", opts)
	}
	if opts.metricsAddr != ":9090" || opts.probeAddr != ":9091" {
		t.Fatalf("addresses not parsed: %+v", opts)
	}
	if opts.enableLeaderElection {
		t.Fatal("--leader-elect=false not parsed")
	}
	if opts.namespace != "caretaker" || opts.configMapName != "my-config" || opts.configMapKey != "alfred.yaml" {
		t.Fatalf("config source not parsed: %+v", opts)
	}
}

func TestPodIdentity(t *testing.T) {
	t.Setenv("POD_NAME", "alfred-0")
	if got := podIdentity(); got != "alfred-0" {
		t.Fatalf("podIdentity = %q, want alfred-0", got)
	}
	t.Setenv("POD_NAME", "")
	if got := podIdentity(); got == "" {
		t.Fatal("podIdentity must fall back to hostname")
	}
}

func TestPtr(t *testing.T) {
	if v := ptr(42); *v != 42 {
		t.Fatalf("ptr: %v", *v)
	}
}

func TestDecisionPoliciesInPriorityOrder(t *testing.T) {
	var got []string
	for _, p := range decisionPolicies(nil) {
		got = append(got, p.Name())
	}
	want := []string{"nodehealth", "defragmentation", "tpudefragmentation", "domaindefragmentation"}
	if !slices.Equal(got, want) {
		t.Fatalf("decision policies = %v, want %v", got, want)
	}
}
