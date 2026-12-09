package kindutil

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// SuiteOpts configures a RunKindSuite invocation.
type SuiteOpts struct {
	// ClusterName is the KIND cluster name to create (or reuse).
	// Lower-case, hyphenated; one suite per cluster. Cluster reuse
	// across `go test` runs via KIND_KEEP_CLUSTER=1.
	ClusterName string

	// Workers is the number of worker nodes in the KIND cluster.
	// 0 (default) means single-node (control-plane only). 3 is the
	// recommended value for tests that need scheduling pressure.
	Workers int

	// ExtraMounts, if given, bind-mounts each host path into every node
	// (control-plane and workers alike) at cluster-creation time. Only
	// takes effect when the cluster doesn't already exist — see
	// EnsureCluster. A fixture relying on a static hostPath
	// PersistentVolume needs this so the same directory backs the volume
	// regardless of which node a consuming pod lands on.
	ExtraMounts []KindExtraMount

	// BuildImages declares Docker images to build + kind-load before
	// the manager starts. The build step is content-hashed so re-runs
	// skip the work when the source files haven't changed.
	BuildImages []ImageBuildSpec

	// CRDPaths lists relative-to-repo-root paths to CRD YAML
	// directories (or single files) to apply at suite startup.
	// For an in-process suite, empty uses config/crd/full. For a deployed
	// suite, empty skips CRD installation because the OME chart owns its CRDs.
	CRDPaths []string

	// Scheme is the runtime.Scheme the in-process manager registers.
	// nil == BaseScheme() (core k8s + OME v1beta1). Suites that need
	// extra schemes (LWS, KEDA, scheduler-plugins, Gateway API, etc.)
	// build their own via BaseScheme() then AddToScheme(s).
	Scheme *runtime.Scheme

	// Setup wires the OME reconcilers onto the manager. Identical
	// signature to framework.ManagerSetup so a callback can be
	// shared between envtest and KIND suites without modification.
	// nil == skip controller startup (smoke-test pattern).
	Setup ManagerSetup

	// Deployed runs the suite against a real OME install instead of an
	// in-process manager. Mutually exclusive with Setup: the two would
	// otherwise reconcile the same objects and fight.
	//
	// CRDPaths carries only optional dependency CRDs in this mode. The chart
	// owns the OME CRDs.
	Deployed *DeployedOME
	// Scheduler, when set, installs the gang scheduler into the cluster after
	// the CRDs and before the manager, and adds the PodGroup CRD to CRDPaths.
	// Fixture runtimes select it through spec.schedulerName (see kindfix).
	Scheduler *SchedulerInstall

	// Invariants, when set, runs the shared OMENative invariant sampler
	// around every spec and reports the invariants that stayed broken; see
	// InvariantSampling for the advisory and enforcing modes.
	Invariants *InvariantSampling
}

// SuiteState is the shared, cross-spec state every KIND-backed
// integration suite reads. Populated by RunKindSuite before any
// Describe/It runs; nil before then.
//
// Tests access fields directly (Client, RestConfig, Manager) to mint
// per-spec namespaces and assert on cluster state.
type SuiteState struct {
	// Ctx is the suite's root context. Test code passes it to client
	// calls and Eventually blocks. Cancelled at suite teardown.
	Ctx context.Context

	// RestConfig points at the suite's KIND cluster apiserver.
	RestConfig *rest.Config

	// Client is a controller-runtime client wired against RestConfig
	// + the suite's Scheme.
	Client client.Client

	// Clientset is a client-go clientset against RestConfig, for the
	// subresources the controller-runtime client does not serve, such as
	// pod logs.
	Clientset kubernetes.Interface

	// Manager is the in-process controller-runtime manager. nil when
	// SuiteOpts.Setup was nil (smoke-test pattern), and nil between
	// StopManager and StartManager, so specs must re-read Suite().Manager
	// after a restart rather than caching it.
	Manager ctrl.Manager

	managerMu     sync.Mutex
	managerStop   func()
	managerSetup  ManagerSetup
	managerScheme *runtime.Scheme

	// ClusterName mirrors SuiteOpts.ClusterName for cleanup helpers
	// that need to dispatch `kind` subcommands.
	ClusterName string
}

// activeSuite is the currently-running suite's state. Tests read it
// via the Suite() accessor below. Set by RunKindSuite at the start
// of each TestXxx; nil between suites.
var (
	activeSuiteMu sync.RWMutex
	activeSuite   *SuiteState
)

// Suite returns the currently-active SuiteState. Panics if called
// outside a RunKindSuite invocation — that's almost always a test
// authoring mistake (missing TestMain, BeforeSuite ordering wrong).
func Suite() *SuiteState {
	activeSuiteMu.RLock()
	defer activeSuiteMu.RUnlock()
	if activeSuite == nil {
		panic("kindutil.Suite: no active suite; call RunKindSuite from TestXxx")
	}
	return activeSuite
}

// RunKindSuite is the TestXxx entry point each KIND-backed integration
// suite calls. It runs the bring-up steps in order on one kindSuite record
// and fails the test at the first step that errors:
//
//  1. Checks the options and fills in the scheme default
//  2. Creates (or reuses) the KIND cluster; kind and docker must be on $PATH
//  3. Builds + kind-loads the requested images
//  4. Applies CRDs
//  5. Installs the gang scheduler (if Scheduler is set)
//  6. Installs OME (if Deployed is set)
//  7. Builds the clients
//  8. Starts the in-process controller manager (if Setup is set)
//  9. Registers the Ginkgo failure diagnostics: a failed spec dumps its
//     pending pods and their scheduling events, and under a Scheduler
//     install the PodGroups and the scheduler pod's log tail as well;
//     with Invariants set, the invariant sampler runs around every spec
//     and reports before the diagnostics
//
// It then stores SuiteState so test code can call Suite(), and tears down
// on TestMain exit (the cluster delete honors KIND_KEEP_CLUSTER=1).
//
// Caller wires t.Run / ginkgo.RunSpecs themselves — RunKindSuite
// only sets up shared state, so it must run before RunSpecs. It mirrors
// framework.RunSuite's contract.
func RunKindSuite(t *testing.T, opts SuiteOpts) *SuiteState {
	t.Helper()
	SetupLogger()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	s := &kindSuite{t: t, opts: opts, ctx: ctx}
	for _, step := range []func() error{
		s.checkOptions,
		s.ensureCluster,
		s.loadImages,
		s.applyCRDs,
		s.installScheduler,
		s.installOME,
		s.buildClients,
		s.startManager,
		s.registerDiagnostics,
	} {
		if err := step(); err != nil {
			t.Fatalf("RunKindSuite: %v", err)
		}
	}

	setActiveSuite(s.state)
	t.Cleanup(func() { setActiveSuite(nil) })
	return s.state
}

// kindSuite is one suite's bring-up in progress: the options as the steps
// complete them, the root context, the cluster's connection once it exists
// and the state the steps fill in for Suite().
type kindSuite struct {
	t     *testing.T
	opts  SuiteOpts
	ctx   context.Context
	cfg   *rest.Config
	state *SuiteState
}

// checkOptions refuses an unusable option set and fills in the scheme default.
func (s *kindSuite) checkOptions() error {
	if s.opts.ClusterName == "" {
		return errors.New("ClusterName is required")
	}
	if s.opts.Scheme == nil {
		s.opts.Scheme = BaseScheme()
	}
	if s.opts.Setup != nil && s.opts.Deployed != nil {
		return errors.New("Setup and Deployed are mutually exclusive — " +
			"an in-process manager and a deployed one would reconcile the same objects")
	}
	return nil
}

// ensureCluster creates or reuses the cluster, with enough workers for the
// scheduler's gangs when one is installed, and deletes it at cleanup.
func (s *kindSuite) ensureCluster() error {
	if s.opts.Scheduler != nil && s.opts.Workers < s.opts.Scheduler.WorkerCount() {
		s.opts.Workers = s.opts.Scheduler.WorkerCount()
	}
	cfg, err := EnsureCluster(s.ctx, s.opts.ClusterName, s.opts.Workers, s.opts.ExtraMounts...)
	if err != nil {
		return fmt.Errorf("EnsureCluster(%s): %w", s.opts.ClusterName, err)
	}
	s.cfg = cfg
	s.t.Cleanup(func() {
		if err := DeleteCluster(context.Background(), s.opts.ClusterName); err != nil {
			s.t.Logf("RunKindSuite: DeleteCluster(%s) on cleanup: %v", s.opts.ClusterName, err)
		}
	})
	return nil
}

func (s *kindSuite) loadImages() error {
	if err := BuildAndLoadImages(s.ctx, s.opts.ClusterName, s.opts.BuildImages); err != nil {
		return fmt.Errorf("BuildAndLoadImages: %w", err)
	}
	return nil
}

// applyCRDs applies the suite's CRDs, the scheduler's PodGroup CRD among
// them, unless a deployed chart owns them.
func (s *kindSuite) applyCRDs() error {
	if s.opts.Scheduler != nil {
		s.opts.CRDPaths = withSchedulerCRDs(s.opts.CRDPaths, s.opts.Scheduler)
	}
	if !shouldApplyCRDs(s.opts) {
		return nil
	}
	if err := ApplyCRDs(s.ctx, s.cfg, s.opts.CRDPaths); err != nil {
		return fmt.Errorf("ApplyCRDs: %w", err)
	}
	return nil
}

// installScheduler follows the CRDs because the scheduler lists PodGroups at
// startup; the manager and a deployed OME follow it so their first gang
// finds it.
func (s *kindSuite) installScheduler() error {
	return InstallScheduler(s.ctx, s.opts.ClusterName, s.opts.Scheduler)
}

// installOME follows the optional CRDs: a deployed controller discovers them
// at startup, so installing OME first would have it decide they are absent.
func (s *kindSuite) installOME() error {
	return deployOME(s.ctx, s.opts.ClusterName, s.opts.Deployed)
}

// buildClients connects the typed client and the clientset the state carries.
func (s *kindSuite) buildClients() error {
	c, err := client.New(s.cfg, client.Options{Scheme: s.opts.Scheme})
	if err != nil {
		return fmt.Errorf("client.New: %w", err)
	}
	clientset, err := kubernetes.NewForConfig(s.cfg)
	if err != nil {
		return fmt.Errorf("kubernetes.NewForConfig: %w", err)
	}
	s.state = &SuiteState{
		Ctx:         s.ctx,
		RestConfig:  s.cfg,
		Client:      c,
		Clientset:   clientset,
		ClusterName: s.opts.ClusterName,
	}
	return nil
}

// startManager starts the in-process manager when the suite has a Setup
// callback and stops it at cleanup.
func (s *kindSuite) startManager() error {
	if s.opts.Setup == nil {
		return nil
	}
	mgr, stop, err := StartManager(s.ctx, s.cfg, s.opts.Scheme, s.opts.Setup)
	if err != nil {
		return fmt.Errorf("StartManager: %w", err)
	}
	s.state.Manager = mgr
	s.state.managerStop = stop
	s.state.managerSetup = s.opts.Setup
	s.state.managerScheme = s.opts.Scheme
	s.t.Cleanup(s.state.stopManager)
	return nil
}

// registerDiagnostics adds the Ginkgo nodes that run around every spec. The
// sampler's report precedes the diagnostics, so an enforced violation is
// explained by the same dump as any other failure.
func (s *kindSuite) registerDiagnostics() error {
	registerInvariantSampler(s.state, s.opts.Invariants)
	registerFailureDiagnostics(s.state, s.opts.Scheduler)
	return nil
}

func shouldApplyCRDs(opts SuiteOpts) bool {
	return opts.Deployed == nil || len(opts.CRDPaths) > 0
}

// StopManager stops the suite's in-process manager and waits for it to exit.
// The cluster, client and suite context stay valid, so specs can observe how
// an external component behaves while the controller is away. No-op when no
// manager is running.
func (s *SuiteState) StopManager() error {
	if s == nil {
		return fmt.Errorf("SuiteState is nil")
	}
	s.managerMu.Lock()
	defer s.managerMu.Unlock()
	s.stopManagerLocked()
	return nil
}

// StartManager starts a fresh manager against the same cluster and setup
// callback. It errors when a manager is already running or the suite was
// started without a Setup.
func (s *SuiteState) StartManager() error {
	if s == nil {
		return fmt.Errorf("SuiteState is nil")
	}
	s.managerMu.Lock()
	defer s.managerMu.Unlock()
	return s.startManagerLocked()
}

// RestartManager stops the suite's in-process manager, waits for it to exit,
// and starts a fresh manager against the same cluster and setup callback,
// all under one lock so nothing can start or stop a manager in between. The
// Kubernetes client and suite context remain valid, so specs can verify that
// durable controller state resumes after process-local caches disappear.
func (s *SuiteState) RestartManager() error {
	if s == nil {
		return fmt.Errorf("SuiteState is nil")
	}
	s.managerMu.Lock()
	defer s.managerMu.Unlock()
	s.stopManagerLocked()
	return s.startManagerLocked()
}

func (s *SuiteState) stopManager() {
	s.managerMu.Lock()
	defer s.managerMu.Unlock()
	s.stopManagerLocked()
}

// startManagerLocked starts the manager and records it. Requires managerMu
// to be held.
func (s *SuiteState) startManagerLocked() error {
	if s.managerSetup == nil {
		return fmt.Errorf("SuiteState has no manager setup callback")
	}
	if s.managerStop != nil {
		return fmt.Errorf("manager is already running")
	}
	mgr, stop, err := StartManager(s.Ctx, s.RestConfig, s.managerScheme, s.managerSetup)
	if err != nil {
		return fmt.Errorf("start manager: %w", err)
	}
	s.Manager = mgr
	s.managerStop = stop
	return nil
}

// stopManagerLocked stops any running manager and clears it. Requires
// managerMu to be held.
func (s *SuiteState) stopManagerLocked() {
	if s.managerStop != nil {
		s.managerStop()
		s.managerStop = nil
	}
	s.Manager = nil
}

// setActiveSuite swaps the package-global activeSuite under a write
// lock so Suite() (read lock) sees a consistent value.
func setActiveSuite(s *SuiteState) {
	activeSuiteMu.Lock()
	activeSuite = s
	activeSuiteMu.Unlock()
}
