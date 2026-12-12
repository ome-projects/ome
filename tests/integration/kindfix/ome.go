// Package kindfix holds the OME-specific scaffolding shared across the KIND
// integration suites, such as omenative_coordination_kind and irmanaged_kind:
// the manager Setup, scheme, CRD set, fake-serving images, cluster names, and
// the KIND timeout tier. kindutil stays the generic KIND plumbing (cluster /
// image / CRD lifecycle); kindfix is the OME layer above it. Nothing in
// kindutil / components / util imports kindfix, so there is no import cycle.
package kindfix

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/constants"

	kedav1 "github.com/kedacore/keda/v2/apis/keda/v1alpha1"
	monitoringv1 "github.com/prometheus-operator/prometheus-operator/pkg/apis/monitoring/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	"k8s.io/client-go/kubernetes"
	typedcorev1 "k8s.io/client-go/kubernetes/typed/core/v1"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/kindutil"
	"sigs.k8s.io/ome/tests/integration/util"
)

// KIND cluster names — one named cluster per behavioral path. A suite that
// reuses another suite's cluster names it by its constant here, never by a
// copied literal, so the two stay bound.
const (
	CoordClusterName             = "ome-coord-kind"
	IRManagedClusterName         = "ome-irmanaged-kind"
	RawClusterName               = "ome-raw-kind"
	SchedulerFailoverClusterName = "ome-scheduler-failover-kind"
)

// KIND timeout tier — tuned for real kubelet latency (image pull, pod schedule,
// container start, readiness probe ≈ 30-60s before any rollout work), NOT
// envtest microseconds. ALL KIND suites use these; they must never reach for
// util's envtest-tuned tier (util.MediumTimeout=30s / util.PollInterval=200ms),
// whose magnitudes differ and would silently under-wait on a real kubelet.
const (
	ShortTimeout  = 30 * time.Second
	MediumTimeout = 2 * time.Minute
	LongTimeout   = 5 * time.Minute
	PollInterval  = 100 * time.Millisecond
)

// OMEScheme builds the scheme every OME KIND suite needs: core k8s + OME
// v1beta1 (kindutil.BaseScheme) plus prometheus-operator (PodMonitor) and KEDA
// (ScaledObject). The ISVC controller emits a PodMonitor on every OMENative
// reconcile and Owns ScaledObject unconditionally, so without those
// schemes cache-sync fails and the suite never reaches a spec. Gang scheduling
// (PodGroup) is NOT registered here — see GangScheme.
func OMEScheme() *runtime.Scheme {
	s := kindutil.BaseScheme()
	utilruntime.Must(monitoringv1.AddToScheme(s))
	utilruntime.Must(kedav1.AddToScheme(s))
	return s
}

// GangScheme adds the scheduler-plugins PodGroup type to OMEScheme. Suites
// that install GangCRDPaths use it for multi-pod Instance reconciliation.
// Fixture runtimes select their scheduler separately through SchedulerName.
func GangScheme() *runtime.Scheme {
	s := OMEScheme()
	utilruntime.Must(schedulingv1alpha1.AddToScheme(s))
	return s
}

// FakeServingImages is the fake-serving build spec every suite loads. The
// distinct VERSION build-arg gives v2 a different digest from v1, so an
// image bump between them is a true content change. v1-retag is a second
// tag of the v1 image: a node holding one image under two references
// reports whichever it stored first for a container running it, which is
// the shape an in-place roll between the two tags has to confirm by the
// container's restart.
func FakeServingImages() []kindutil.ImageBuildSpec {
	return []kindutil.ImageBuildSpec{
		{ContextDir: "tests/integration/kindutil/fake-serving", Tag: "fake-serving:v1", BuildArgs: map[string]string{"VERSION": "v1"}, ExtraTags: []string{"fake-serving:v1-retag"}},
		{ContextDir: "tests/integration/kindutil/fake-serving", Tag: "fake-serving:v2", BuildArgs: map[string]string{"VERSION": "v2"}},
	}
}

// OMECRDPaths is the CRD set every OME KIND suite applies: the full OME CRDs +
// prometheus-operator (PodMonitor) + KEDA (ScaledObject), both hard cluster-side
// dependencies for the ISVC controller (see OMEScheme). The PodGroup CRD is NOT
// here — see GangCRDPaths.
func OMECRDPaths() []string {
	return []string{
		"config/crd/full",
		"tests/integration/dep-crds/prometheus-operator",
		"tests/integration/dep-crds/keda",
	}
}

// GangCRDPaths adds the scheduler-plugins PodGroup CRD to OMECRDPaths so the
// controller can discover and create per-Instance groups. Suites pair it with
// GangScheme to exercise multi-pod Instances.
func GangCRDPaths() []string {
	return append(OMECRDPaths(), "tests/integration/dep-crds/scheduler-plugins")
}

// SetupOpts parameterizes StandardOMESetup across the in-process paths.
type SetupOpts struct {
	// WireInferenceReplica also starts the inferencereplica controller — the
	// second half of the IR-managed path that turns projected InferenceReplica
	// CRs into pods + status. Required for any OMENative coverage, since
	// OMENative-mode Components are driven exclusively through the IR-managed
	// path.
	WireInferenceReplica bool
}

// modelCacheOptions returns the options that give the BaseModel and
// InferenceService reconcilers a model cache provider. The file that builds
// the provider sets it; while it is nil the reconcilers run with no provider.
var modelCacheOptions func() ([]components.BaseModelOption, []components.InferenceServiceOption)

// StandardOMESetup returns the kindutil.ManagerSetup shared by the in-process
// KIND suites: it seeds inferenceservice-config and wires the BaseModel +
// InferenceService reconcilers through the components package, with the model
// cache options when a provider is built — plus the optional inferencereplica
// controller per opts.
// Same controller code as production, wired the same way as the envtest
// suites; only the cluster behind the manager differs.
//
//	omenative_coordination_kind: StandardOMESetup(SetupOpts{WireInferenceReplica: true})
//	irmanaged_kind:              StandardOMESetup(SetupOpts{WireInferenceReplica: true})
func StandardOMESetup(opts SetupOpts) kindutil.ManagerSetup {
	return func(ctx context.Context, mgr ctrl.Manager) error {
		// Direct (uncached) client — the manager cache isn't started during
		// Setup, so the seed must not go through mgr.GetClient().
		directClient, err := client.New(mgr.GetConfig(), client.Options{Scheme: mgr.GetScheme()})
		if err != nil {
			return err
		}
		if err := util.SeedDefaultConfigMaps(ctx, directClient); err != nil {
			return err
		}
		if err := dropConfiguredMaxReplicas(ctx, directClient); err != nil {
			return err
		}
		// Clientset supplies the event budget through the same path as
		// cmd/manager.
		clientset, err := kubernetes.NewForConfig(mgr.GetConfig())
		if err != nil {
			return err
		}
		recorder, err := budgetedEventRecorders(mgr, clientset)
		if err != nil {
			return err
		}

		// The IR and coordination reconcilers look pods up through the OMENative
		// pod field-index, registered on the manager cache as cmd/manager does;
		// without it every indexed lookup fails and status never converges.
		if err := query.RegisterOMENativePodIndex(ctx, mgr.GetFieldIndexer()); err != nil {
			return err
		}

		var baseModelOpts []components.BaseModelOption
		isvcOpts := []components.InferenceServiceOption{components.WithISVCRecorder(recorder("InferenceService"))}
		if modelCacheOptions != nil {
			baseModel, isvc := modelCacheOptions()
			baseModelOpts = append(baseModelOpts, baseModel...)
			isvcOpts = append(isvcOpts, isvc...)
		}
		if err := components.SetupBaseModel(ctx, mgr, baseModelOpts...); err != nil {
			return err
		}
		if err := components.SetupInferenceService(ctx, mgr, isvcOpts...); err != nil {
			return err
		}

		if opts.WireInferenceReplica {
			return components.SetupInferenceReplica(ctx, mgr, components.WithIRRecorder(recorder("InferenceReplica")))
		}
		return nil
	}
}

// budgetedEventRecorders returns the recorder factory the wired controllers
// share: one broadcaster under the eventRecorder budget the seeded ConfigMap
// carries, recording to the cluster, built as cmd/manager builds its own.
// The manager's own recorder provider keeps client-go's default budget,
// which drops every event past the burst about one object and event type
// until the bucket refills, so a suite counting the warnings a churning
// Component raises would miss the ones it waits for. The broadcaster stops
// with the manager.
func budgetedEventRecorders(mgr ctrl.Manager, clientset kubernetes.Interface) (func(component string) record.EventRecorder, error) {
	settings, err := controllerconfig.LoadEventRecorderSettings(clientset)
	if err != nil {
		return nil, fmt.Errorf("load eventRecorder configuration: %w", err)
	}
	broadcaster := record.NewBroadcasterWithCorrelatorOptions(settings.CorrelatorOptions())
	broadcaster.StartRecordingToSink(&typedcorev1.EventSinkImpl{Interface: clientset.CoreV1().Events("")})
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		<-ctx.Done()
		broadcaster.Shutdown()
		return nil
	})); err != nil {
		return nil, fmt.Errorf("register the event broadcaster's shutdown: %w", err)
	}
	return func(component string) record.EventRecorder {
		return broadcaster.NewRecorder(mgr.GetScheme(), corev1.EventSource{Component: component})
	}, nil
}

// dropConfiguredMaxReplicas removes deploy.replicas.defaultMaxReplicas from
// the seeded inferenceservice-config. The KIND suites drive replica counts
// through minReplicas: with no configured ceiling the reconciler collapses
// maxReplicas onto min, so the cluster's HPA controller, which has no
// metrics here, clamps the count to every new min. A ceiling above min would
// hand the count to that controller and it would never scale down.
func dropConfiguredMaxReplicas(ctx context.Context, c client.Client) error {
	cm := &corev1.ConfigMap{}
	key := types.NamespacedName{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}
	if err := c.Get(ctx, key, cm); err != nil {
		return err
	}
	deploy := map[string]any{}
	if err := json.Unmarshal([]byte(cm.Data["deploy"]), &deploy); err != nil {
		return fmt.Errorf("decode deploy block of %s: %w", key.Name, err)
	}
	replicas, _ := deploy["replicas"].(map[string]any)
	if _, ok := replicas["defaultMaxReplicas"]; !ok {
		return nil
	}
	delete(replicas, "defaultMaxReplicas")
	raw, err := json.Marshal(deploy)
	if err != nil {
		return err
	}
	cm.Data["deploy"] = string(raw)
	return c.Update(ctx, cm)
}
