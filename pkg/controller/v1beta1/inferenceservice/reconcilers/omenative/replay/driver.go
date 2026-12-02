package replay

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/validation"
)

// Options names the fixture identities a run is built on.
type Options struct {
	Namespace   string
	ServiceName string
	// Start is the instant the injected clock begins at and every trace
	// timestamp is rendered relative to.
	Start time.Time
	// Observer, when set, receives a read-only view of every tick a pass
	// ran in, after the pass. It writes nothing, so a trace is the same
	// with or without it. A caller can run its own checks here in order.
	Observer TickObserver
	// ObserveReplicaWrites reports the writes a replica would make from the published state.
	ObserveReplicaWrites bool
	// CheckRecreateStarts asks the replica which Instances may drain before the next tick changes any pods.
	CheckRecreateStarts bool
	// BeforeSurge reads the published objects just before a walk stages replacement pods.
	BeforeSurge func(TickView, TimelineEvent) error
	// ObserveReplicaUpdates includes the result of one replica reconcile on a copy of each observed component.
	ObserveReplicaUpdates bool
	// ObserveRevisionWrite receives the components whose requested templates changed in one service write.
	ObserveRevisionWrite func([]v1beta1.ComponentType)
	// ObserveRuntimeEdit reads the runners before and after one live runtime write, including roles with no pods.
	ObserveRuntimeEdit func(before, after map[v1beta1.ComponentType]corev1.Container)
	// UpdatePreview asks the replica controller which updates it would start after the service pass.
	UpdatePreview *UpdatePreviewOptions
	// ObservePairing receives each protocol edit and replica publication in write order.
	ObservePairing func(PairingPublication)
	// ObservePodRevision reports whether a lost or crashing pod ran the current or target revision, in event order.
	ObservePodRevision func(current, target bool)
	// ObserveReplicaPodDeletes also reports which pods the copied replica pass removes.
	ObserveReplicaPodDeletes bool
	// ObserveMoves receives each active move and the live pods immediately before each timeline event.
	ObserveMoves func([]MoveObservation, []MovePod)
}

// DefaultOptions returns the fixture identities scenarios are written
// against.
func DefaultOptions() Options {
	return Options{
		Namespace:   "ns-a",
		ServiceName: "svc-a",
		Start:       time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC),
	}
}

// serviceUID is the service's identity; every revision hash is scoped to
// it, so a hash depends only on the template a scenario declares.
const serviceUID k8stypes.UID = "svc-uid"

// Run replays one scenario and returns its normalized trace. The error
// return is the driver's own failure; what the engines do with a failure
// is recorded in the trace and the run keeps going.
func Run(ctx context.Context, s *Scenario, opts Options) (string, error) {
	d, err := newDriver(ctx, s, opts)
	if err != nil {
		return "", err
	}
	for _, tick := range s.Timeline {
		if opts.CheckRecreateStarts {
			if err := d.checkRecreateStarts(ctx, tick); err != nil {
				return d.trace.String(), err
			}
		}
		if err := d.runTick(ctx, tick); err != nil {
			return d.trace.String(), err
		}
	}
	return d.trace.String(), nil
}

type driver struct {
	opts                Options
	measurePairingHolds bool
	previewStarts       []UpdateStart
	norm                *normalizer
	trace               *Trace
	clock               *clocktesting.FakeClock
	cluster             *cluster
	// recorder receives the engines' Kubernetes events.
	recorder record.EventRecorder

	service ServiceState
	cfg     ConfigState
	// The replica uses this window when its component supplies none.
	configuredReadyTimeout time.Duration
	members                map[v1beta1.ComponentType]*member
	stablePodLosses        []StablePodLoss
	// endpointIP is the last address assigned to a fixture pod.
	endpointIP netip.Addr
	// A stale target can name a routing Service seen on an earlier pass.
	publishedRoutingProtocols map[string]routingServiceObservation
	// runtime is the ServingRuntime the service names, nil when it names
	// none.
	runtime *runtimeFixture
	// departed names the Components a scenario moved out of the OMENative
	// mode: still declared by the service, projected and published no
	// more, and handed to the pass under another mode.
	departed map[v1beta1.ComponentType]bool
	// removedPolicies keeps the body of a policy a scenario removed, for
	// the event that restores it.
	removedPolicies map[string]*v1beta1.RolloutPolicy
	// collected names the revisions a scenario garbage-collected, per
	// Component, so nothing re-mints one by accident.
	collected map[v1beta1.ComponentType]map[*memberVersion]bool
	// stage names the stage of the pass an engine write lands in.
	stage string
	// staleClaim is the stale-read variant staged for the next pass, checked
	// against the live object and the snapshot when the pass begins.
	staleClaim string
	// tickRun is what the run layer did in the current pass, kept for the
	// observer.
	tickRun RunView
	// tickPolicies are the policies the current pass resolved, kept for
	// the observer with tickRun.
	tickPolicies rollout.Policies
	// samples is the metric gate's stand-in, wired only when the scenario
	// stages analysis.sample; nil runs every analysis step with no sampler.
	samples *sampleScript
}

func newDriver(ctx context.Context, s *Scenario, opts Options) (*driver, error) {
	defaults := DefaultOptions()
	if opts.Namespace == "" {
		opts.Namespace = defaults.Namespace
	}
	if opts.ServiceName == "" {
		opts.ServiceName = defaults.ServiceName
	}
	if opts.Start.IsZero() {
		opts.Start = defaults.Start
	}
	clk := clocktesting.NewFakeClock(opts.Start)
	cl, err := newCluster(clk)
	if err != nil {
		return nil, err
	}
	norm := &normalizer{start: opts.Start}
	lifecycle := controllerconfig.LifecycleConfig{InstanceReadyTimeout: s.Initial.Config.InstanceReadyTimeout}
	// An invalid operator setting leaves each component's own window in force.
	timeout, _ := lifecycle.ToInstanceReadyTimeout()
	d := &driver{
		opts:                   opts,
		measurePairingHolds:    s.PairingHold != nil,
		norm:                   norm,
		clock:                  clk,
		cluster:                cl,
		trace:                  newTrace(norm, clk.Now),
		service:                cloneService(s.Initial.Service),
		cfg:                    s.Initial.Config,
		configuredReadyTimeout: timeout,
		members:                map[v1beta1.ComponentType]*member{},
		departed:               map[v1beta1.ComponentType]bool{},
		removedPolicies:        map[string]*v1beta1.RolloutPolicy{},
		collected:              map[v1beta1.ComponentType]map[*memberVersion]bool{},
	}
	if d.service.Runtime != nil {
		d.runtime = newRuntimeFixture(d.service.Runtime)
	}
	d.recorder = &traceRecorder{trace: d.trace}
	cl.observePairing = opts.ObservePairing
	cl.observe = func(w writeRecord) {
		if d.stage != "" {
			w.detail = joinFields(nonEmpty("stage="+d.stage, w.detail))
		}
		d.trace.write(w)
	}
	for _, tick := range s.Timeline {
		for _, ev := range tick.Events {
			if _, stale := staleReadEvents[ev.ID]; stale {
				cl.snapshots = true
			}
			if ev.ID == "analysis.sample" && d.samples == nil {
				d.samples = newSampleScript()
			}
		}
	}
	if err := d.seed(ctx, s); err != nil {
		return nil, err
	}
	return d, nil
}

// cloneService detaches the driver's mutable spec from the scenario, so a
// run never writes into the state the next run starts from.
func cloneService(in ServiceState) ServiceState {
	out := ServiceState{ContainerName: in.ContainerName, Components: map[string]ComponentState{}, Annotations: copyMap(in.Annotations)}
	if in.DeploymentMode != nil {
		mode := *in.DeploymentMode
		out.DeploymentMode = &mode
	}
	for name, cs := range in.Components {
		if cs.Partition != nil {
			partition := *cs.Partition
			cs.Partition = &partition
		}
		cs.Annotations = copyMap(cs.Annotations)
		cs.UpdateStrategy = cs.UpdateStrategy.DeepCopy()
		cs.InstanceReadyTimeout = cs.InstanceReadyTimeout.DeepCopy()
		if cs.MinReadySeconds != nil {
			window := *cs.MinReadySeconds
			cs.MinReadySeconds = &window
		}
		if cs.RestartPolicy != nil {
			policy := *cs.RestartPolicy
			cs.RestartPolicy = &policy
		}
		out.Components[name] = cs
	}
	for _, g := range in.Groups {
		out.Groups = append(out.Groups, *g.DeepCopy())
	}
	if in.GroupOrdering != nil {
		order := *in.GroupOrdering
		out.GroupOrdering = &order
	}
	if in.PairingProtocol != nil {
		protocol := *in.PairingProtocol
		out.PairingProtocol = &protocol
	}
	out.RevisionProtocols = copyMap(in.RevisionProtocols)
	if in.Runtime != nil {
		runtime := *in.Runtime
		if in.Runtime.AutoSync != nil {
			autoSync := *in.Runtime.AutoSync
			runtime.AutoSync = &autoSync
		}
		runtime.Env = slices.Clone(in.Runtime.Env)
		runtime.Args = slices.Clone(in.Runtime.Args)
		out.Runtime = &runtime
	}
	return out
}

// imageOf is the image a Component's template renders: the service's own
// when it declares one, else the piece of the runtime the service names.
func (d *driver) imageOf(c v1beta1.ComponentType) string {
	if cs := d.service.Components[string(c)]; cs.Image != "" {
		return cs.Image
	}
	if d.runtime != nil {
		return d.runtime.rendered(c)
	}
	return ""
}

func nonEmpty(parts ...string) []string {
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, p)
		}
	}
	return out
}

func copyMap(m map[string]string) map[string]string {
	if len(m) == 0 {
		return nil
	}
	out := make(map[string]string, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// components lists the Components in the OMENative mode in the order the
// controller walks them, the order of v1beta1.Roles. A Component that left
// the mode is declared still, but no replica is projected or published
// for it.
func (d *driver) components() []v1beta1.ComponentType {
	var out []v1beta1.ComponentType
	for _, c := range d.declaredComponents() {
		if !d.departed[c] {
			out = append(out, c)
		}
	}
	return out
}

// declaredComponents lists every Component the service declares, in the
// controller's order, whatever mode each runs under.
func (d *driver) declaredComponents() []v1beta1.ComponentType {
	var out []v1beta1.ComponentType
	for _, c := range v1beta1.RoleTypes() {
		if _, ok := d.members[c]; ok {
			out = append(out, c)
		}
	}
	return out
}

func (d *driver) isvcUID() k8stypes.UID { return serviceUID }

func (d *driver) isvcKey() client.ObjectKey {
	return client.ObjectKey{Namespace: d.opts.Namespace, Name: d.opts.ServiceName}
}

// liveService reads the service as the store holds it.
func (d *driver) liveService(ctx context.Context) (*v1beta1.InferenceService, error) {
	isvc := &v1beta1.InferenceService{}
	if err := d.cluster.cli.Get(ctx, d.isvcKey(), isvc); err != nil {
		return nil, fmt.Errorf("replay: read service: %w", err)
	}
	return isvc, nil
}

// componentExt is the merged Component extension the projection and the
// canary partition read for one Component: its count, the restart policy
// and the update strategy the scenario declares for it, and the user's
// partition inside that strategy's rollingUpdate block. The lifecycle also
// carries the component's readiness timeout when the scenario supplies one.
func (d *driver) componentExt(c v1beta1.ComponentType) *v1beta1.ComponentExtensionSpec {
	cs := d.service.Components[string(c)]
	replicas := int(cs.Replicas)
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: &replicas, MaxReplicas: replicas, Annotations: cs.Annotations}
	if cs.ExternalScaler {
		ext.Autoscaler = &v1beta1.ComponentAutoscaler{Class: v1beta1.AutoscalerExternal}
	}
	if cs.UpdateStrategy == nil && cs.Partition == nil && cs.RestartPolicy == nil && cs.InstanceReadyTimeout == nil && cs.MinReadySeconds == nil {
		return ext
	}
	ext.Lifecycle = &v1beta1.LifecycleSpec{InstanceReadyTimeout: cs.InstanceReadyTimeout.DeepCopy()}
	if cs.MinReadySeconds != nil {
		window := *cs.MinReadySeconds
		ext.Lifecycle.MinReadySeconds = &window
	}
	if cs.RestartPolicy != nil {
		policy := *cs.RestartPolicy
		ext.Lifecycle.RestartPolicy = &policy
	}
	if cs.UpdateStrategy == nil && cs.Partition == nil {
		return ext
	}
	strategy := &v1beta1.UpdateStrategy{}
	if cs.UpdateStrategy != nil {
		strategy = cs.UpdateStrategy.DeepCopy()
	}
	if cs.Partition != nil {
		partition := *cs.Partition
		if strategy.RollingUpdate == nil {
			strategy.RollingUpdate = &v1beta1.RollingUpdate{}
		}
		strategy.RollingUpdate.Partition = &partition
	}
	ext.Lifecycle.UpdateStrategy = strategy
	return ext
}

// isvcSpec renders the service spec from the driver's mutable copy.
func (d *driver) isvcSpec() v1beta1.InferenceServiceSpec {
	spec := v1beta1.InferenceServiceSpec{DeploymentMode: d.service.DeploymentMode}
	if cs := d.service.Components[string(v1beta1.EngineComponent)]; cs.Workers > 0 {
		spec.Engine = &v1beta1.EngineSpec{}
		spec.Engine.Leader, spec.Engine.Worker = cs.gangSpecs()
	}
	if cs := d.service.Components[string(v1beta1.DecoderComponent)]; cs.Workers > 0 {
		spec.Decoder = &v1beta1.DecoderSpec{}
		spec.Decoder.Leader, spec.Decoder.Worker = cs.gangSpecs()
	}
	for _, c := range v1beta1.RoleTypes() {
		cs, ok := d.service.Components[string(c)]
		if !ok {
			continue
		}
		v1beta1.DeclareRole(&spec, c)
		view := v1beta1.SpecOf(&spec, c)
		if !cs.singleRunner {
			d.setServiceContainers(view, cs)
		}
		*view.Extension = *d.componentExt(c)
	}
	if d.runtime != nil {
		spec.Runtime = &v1beta1.ServingRuntimeRef{Name: d.runtime.name, AutoSync: d.runtime.autoSync}
	}
	if len(d.service.Groups) > 0 || d.service.GroupOrdering != nil || d.service.PairingProtocol != nil || d.service.hasRollout {
		spec.Rollout = &v1beta1.RolloutSpec{
			Groups:          append([]v1beta1.RolloutGroup(nil), d.service.Groups...),
			GroupOrdering:   d.service.GroupOrdering,
			PairingProtocol: d.service.PairingProtocol,
		}
	}
	return spec
}

// Each gang runner declares only the image and environment the service supplies.
func (d *driver) setServiceContainers(view *v1beta1.RoleView, cs ComponentState) {
	if view.Worker == nil {
		if cs.Image != "" || len(cs.Env) != 0 {
			view.PodSpec.Containers = d.podTemplate(cs.Image, cs.Env).Containers
		}
		return
	}
	tmpl := d.memberTemplate(cs.Workers, cs.Image, cs.Env)
	leader, worker := tmpl.PodSpec.Containers[0], tmpl.WorkerPodSpec.Containers[0]
	if d.runtime != nil {
		leader.Ports, worker.Ports = nil, nil
	}
	if leader.Image != "" || len(leader.Env) != 0 {
		view.Leader.Runner = &v1beta1.RunnerSpec{Container: leader}
	}
	if m := d.members[view.Type]; m != nil {
		worker.Image, worker.Env = m.workerImage, m.workerEnv
		if m.workerFromRuntime {
			worker.Image = ""
		}
	}
	if worker.Image != "" || len(worker.Env) != 0 {
		view.Worker.Runner = &v1beta1.RunnerSpec{Container: worker}
	}
}

func (d *driver) writeSpec(ctx context.Context) (int64, error) {
	isvc, err := d.writeServiceSpec(ctx)
	if err != nil {
		return 0, err
	}
	return isvc.Generation, nil
}

// A runner edit uses the service metadata from the same API write to render its template.
func (d *driver) writeServiceSpec(ctx context.Context) (*v1beta1.InferenceService, error) {
	isvc, err := d.liveService(ctx)
	if err != nil {
		return nil, err
	}
	isvc.Spec = d.isvcSpec()
	if err := d.setPushedRunners(&isvc.Spec); err != nil {
		return nil, err
	}
	for name, cs := range d.service.Components {
		if cs.readinessProbe != nil {
			if err := d.setRunnerProbe(&isvc.Spec, v1beta1.ComponentType(name), cs.readinessProbe); err != nil {
				return nil, err
			}
		}
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, isvc) }); err != nil {
		return nil, fmt.Errorf("replay: write service spec: %w", err)
	}
	return isvc, nil
}

// setAnnotation writes, or with an empty value removes, one annotation on
// the live service.
func (d *driver) setAnnotation(ctx context.Context, key, value string) error {
	isvc, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	if value == "" {
		delete(isvc.Annotations, key)
	} else {
		if isvc.Annotations == nil {
			isvc.Annotations = map[string]string{}
		}
		isvc.Annotations[key] = value
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Update(ctx, isvc) }); err != nil {
		return fmt.Errorf("replay: write annotation %s: %w", key, err)
	}
	return nil
}

// observePolicies reads the referenced RolloutPolicy objects the way the
// run layer reads them, for the seed's projection.
func (d *driver) observePolicies(ctx context.Context, isvc *v1beta1.InferenceService) (rollout.Policies, error) {
	out := rollout.Policies{Namespace: d.opts.Namespace, Enabled: d.cfg.RolloutPolicyEnabled}
	if !d.cfg.RolloutPolicyEnabled || isvc.Spec.Rollout == nil {
		return out, nil
	}
	out.ByName = map[string]*v1beta1.RolloutPolicy{}
	out.Invalid = map[string]error{}
	for i := range isvc.Spec.Rollout.Groups {
		ref := isvc.Spec.Rollout.Groups[i].PolicyRef
		if ref == nil {
			continue
		}
		policy := &v1beta1.RolloutPolicy{}
		err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: ref.Name}, policy)
		switch {
		case err == nil:
			out.ByName[ref.Name] = policy
			if verr := validation.ValidateRolloutPolicySpec(&policy.Spec); verr != nil {
				out.Invalid[ref.Name] = verr
			}
		case apierrors.IsNotFound(err):
		default:
			return rollout.Policies{}, fmt.Errorf("replay: read policy %s: %w", ref.Name, err)
		}
	}
	return out, nil
}

// boundProviders is the set of metric provider names the cluster binds.
func (d *driver) boundProviders() map[string]struct{} {
	out := map[string]struct{}{}
	for _, name := range d.cfg.BoundProviders {
		out[name] = struct{}{}
	}
	return out
}

// seed materializes the initial state: the service, the policies, one
// replica per Component projected by the production projector, the
// revisions and pods the scenario names, and each replica's status.
func (d *driver) seed(ctx context.Context, s *Scenario) error {
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:   d.opts.Namespace,
			Name:        d.opts.ServiceName,
			UID:         serviceUID,
			Annotations: copyMap(d.service.Annotations),
		},
		Spec: d.isvcSpec(),
	}
	if err := d.cluster.staging(func() error { return d.cluster.cli.Create(ctx, isvc) }); err != nil {
		return fmt.Errorf("replay: create service: %w", err)
	}
	for _, p := range s.Initial.Policies {
		policy := &v1beta1.RolloutPolicy{ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: p.Name}, Spec: p.Spec}
		if err := d.cluster.staging(func() error { return d.cluster.cli.Create(ctx, policy) }); err != nil {
			return fmt.Errorf("replay: create policy %s: %w", p.Name, err)
		}
	}
	names := make([]string, 0, len(d.service.Components))
	for name := range d.service.Components {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		cs := d.service.Components[name]
		if err := cs.checkWorkers(v1beta1.ComponentType(name)); err != nil {
			return err
		}
		image := d.imageOf(v1beta1.ComponentType(name))
		if image == "" {
			return fmt.Errorf("replay: component %s declares no image and the service names no runtime", name)
		}
		if cs.Replicas <= 0 {
			return fmt.Errorf("replay: component %s declares no replicas", name)
		}
		m := &member{
			component:          v1beta1.ComponentType(name),
			workers:            cs.Workers,
			separateGangStarts: s.namesGangEvent(name, "member.surgePodCreated"),
			reportsProbes:      s.namesGangEvent(name, "member.readyOnTarget"),
			seedProtocols:      d.service.RevisionProtocols,
			revisions:          map[*memberVersion]*appsv1.ControllerRevision{},
		}
		if config := d.cfg.UpdateRetry; config != nil {
			policy, err := config.ToPolicy()
			if err != nil {
				return err
			}
			m.retryPolicy = policy
		}
		probes, err := d.renderRunnerProbes(ctx, isvc, m.component)
		if err != nil {
			return err
		}
		cs.probes = probes
		d.service.Components[name] = cs
		m.initialProbes = cs.probes
		if cs.Workers > 0 {
			m.workerImage, m.workerEnv = image, slices.Clone(cs.Env)
			m.workerFromRuntime = cs.Image == ""
		}
		m.desired = m.version(image, isvc.Spec.RolloutPairingProtocol(), cs)
		if d.runtime.rendersRunner(m.component, cs.Workers) {
			m.desired, err = d.requestedRunnerVersion(isvc, m, image, isvc.Spec.RolloutPairingProtocol())
			if err != nil {
				return err
			}
		}
		d.members[m.component] = m
	}
	// The replicas are projected by the production projector with the
	// partition the first pass would project, so that pass changes nothing.
	policies, err := d.observePolicies(ctx, isvc)
	if err != nil {
		return err
	}
	for _, c := range d.components() {
		if err := d.cluster.staging(func() error {
			_, err := d.project(ctx, d.cluster.cli, d.cluster.cli, isvc, c, policies)
			return err
		}); err != nil {
			return err
		}
	}
	for _, c := range d.components() {
		m := d.members[c]
		state := s.Initial.Replicas[string(c)]
		m.readPodObservations(s)
		if err := d.seedMember(ctx, m, state); err != nil {
			return err
		}
		if err := d.sync(ctx, m); err != nil {
			return err
		}
	}
	return nil
}

// A node outage uses the same headless Service that the replica reads for available pods.
func (m *member) readPodObservations(s *Scenario) {
	for _, step := range s.Timeline {
		for _, ev := range step.Events {
			if ev.Args.Component == string(m.component) {
				m.waitForImageProjection = m.waitForImageProjection || ev.ID == inPlaceImageRoll
				m.outageAvailability = m.outageAvailability || ev.Args.KubeletStopped
				m.observesUnassignedPods = m.observesUnassignedPods || ev.Args.Unassigned
			}
		}
	}
}

// noCurrentRevision is the Current a scenario names for a replica that has
// promoted no current revision yet.
const noCurrentRevision = "none"

// A scheduler observation names a node that exists in the cluster.
func (d *driver) ensurePodNode(ctx context.Context, name string) error {
	if name == "" {
		return nil
	}
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Status:     corev1.NodeStatus{Conditions: []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}},
	}
	return d.cluster.staging(func() error { return client.IgnoreAlreadyExists(d.cluster.cli.Create(ctx, node)) })
}

// Each row starts with its declared runners on the current revision.
// A replica without a current revision starts its pods unready on the target.
func (d *driver) seedMember(ctx context.Context, m *member, state ReplicaState) error {
	m.nodeName = state.NodeName
	m.headlessEndpoints = state.HeadlessEndpoints
	if len(state.PodNodes) > 0 {
		m.podNodes = make(map[string]podNodePlan, len(state.PodNodes))
	}
	nodes := []string{m.nodeName}
	for pod, names := range state.PodNodes {
		m.podNodes[pod] = podNodePlan{next: names}
		nodes = append(nodes, names...)
	}
	for _, name := range nodes {
		if err := d.ensurePodNode(ctx, name); err != nil {
			return fmt.Errorf("replay: create node %s: %w", name, err)
		}
	}
	m.terminationGrace = state.TerminationGracePeriodSeconds
	unpromoted := state.Current == noCurrentRevision
	var current *memberVersion
	if !unpromoted {
		var err error
		if current, err = m.resolveVersion(state.Current); err != nil {
			return err
		}
	}
	m.current = current
	m.target = current
	if unpromoted {
		m.target = m.desired
	}
	var err error
	if state.Target != "" {
		if m.target, err = m.resolveVersion(state.Target); err != nil {
			return err
		}
	}
	m.stale = state.Stale
	replicas := d.service.Components[string(m.component)].Replicas
	if state.WorkloadResize || m.separateGangStarts {
		m.workloadResize = true
		m.observedScale = &replicas
	}
	if len(state.Rows) == 0 {
		for i := int32(0); i < replicas; i++ {
			row := rowState{index: i, phase: v1beta1.OMENativeInstanceReady, running: m.current, readySince: d.opts.Start, served: true}
			if unpromoted {
				// A creating Instance: its attempt names the target it is
				// coming up on and its pod is not Ready yet.
				row = creatingRow(i, m.target)
			}
			m.rows = append(m.rows, row)
		}
	}
	for _, spec := range state.Rows {
		row := rowState{index: spec.Index, phase: v1beta1.OMENativeInstancePhase(spec.Phase), readySince: d.opts.Start}
		if row.phase == "" {
			row.phase = v1beta1.OMENativeInstanceReady
		}
		row.served = row.phase == v1beta1.OMENativeInstanceReady
		if row.running, err = m.resolveVersion(spec.RunningRevision); err != nil {
			return err
		}
		if spec.RunningRevision == "" {
			row.running = m.current
		}
		if spec.TargetRevision != "" {
			if row.target, err = m.resolveVersion(spec.TargetRevision); err != nil {
				return err
			}
		}
		if spec.SurgeStartedAt != "" {
			if err := d.seedSurge(ctx, m, &row, spec.SurgeStartedAt); err != nil {
				return err
			}
		}
		if spec.ReadySince != "" {
			delta, err := ParseDuration("rows.readySince", spec.ReadySince)
			if err != nil {
				return err
			}
			row.readySince = d.opts.Start.Add(delta)
		}
		m.rows = append(m.rows, row)
	}
	if len(state.Pods) == 0 {
		for _, row := range m.rows {
			ready := row.phase == v1beta1.OMENativeInstanceReady
			pod := newMemberPod(row.index, row.attemptVersion(), ready, d.clock.Now())
			m.pods = append(m.pods, m.podSet(pod)...)
		}
	}
	for _, spec := range state.Pods {
		role, err := m.seedPodRole(spec)
		if err != nil {
			return err
		}
		pod := newMemberPod(spec.Index, m.rowRunning(spec.Index), spec.Ready, d.clock.Now())
		pod.role, pod.ordinal = role, spec.Ordinal
		if spec.Serving != nil {
			pod.serving = *spec.Serving
		}
		if pod.listedAfter, err = ParseDuration("pods.listedAfter", spec.ListedAfter); err != nil {
			return err
		}
		if spec.Revision != "" {
			if pod.version, err = m.resolveVersion(spec.Revision); err != nil {
				return err
			}
		}
		m.pods = append(m.pods, pod)
	}
	return nil
}

func (d *driver) seedSurge(ctx context.Context, m *member, row *rowState, value string) error {
	if m.workers > 0 || row.phase != v1beta1.OMENativeInstanceUpdating || row.running == nil || row.target == nil || row.running == row.target {
		return fmt.Errorf("replay: rows.surgeStartedAt needs an updating Instance with a different target revision")
	}
	offset, err := ParseDuration("rows.surgeStartedAt", value)
	if err != nil {
		return err
	}
	if offset > 0 {
		return fmt.Errorf("replay: rows.surgeStartedAt falls after the walk starts")
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	if lc := ir.Spec.Lifecycle; lc != nil && lc.UpdateStrategy != nil && lc.UpdateStrategy.Type != "" && lc.UpdateStrategy.Type != v1beta1.UpdateStrategySurgeThenDrain {
		return fmt.Errorf("replay: rows.surgeStartedAt needs a single-pod surge")
	}
	row.openSurge(row.target, d.opts.Start.Add(offset), d.instanceReadyTimeout(ir))
	return nil
}

// rowRunning is the revision the row at index renders (its running
// revision, or its Create attempt's), the current revision when no row
// carries the index.
func (m *member) rowRunning(index int32) *memberVersion {
	for _, row := range m.rows {
		if row.index == index {
			return row.attemptVersion()
		}
	}
	return m.current
}

// project runs the production projector for one Component: the replica
// spec the controller's component reconciler writes on every pass, with the
// canary step's partition, the stable revision the Component's unit keeps a
// side on, and the update strategy a running canary force needs.
func (d *driver) project(ctx context.Context, cached client.Client, live client.Reader, isvc *v1beta1.InferenceService, c v1beta1.ComponentType, policies rollout.Policies) (*v1beta1.InferenceReplica, error) {
	ext := d.componentExt(c)
	ext.Annotations = v1beta1.SpecOf(&isvc.Spec, c).Extension.Annotations
	tmpl, err := d.projectionTemplate(isvc, c)
	if err != nil {
		return nil, err
	}
	probes, err := d.renderRunnerProbes(ctx, isvc, c)
	if err != nil {
		return nil, err
	}
	probes.apply(tmpl)
	ir, err := irprojector.EnsureInferenceReplica(ctx, irprojector.Params{
		ISVC:                   isvc,
		Component:              c,
		ComponentExt:           ext,
		ResolvedAutoscaler:     ext.Autoscaler,
		ObjectMeta:             metav1.ObjectMeta{Labels: d.selectorLabels(c)},
		PodSpec:                tmpl.PodSpec,
		MultiPod:               tmpl.WorkerPodSpec != nil,
		WorkerSize:             int(tmpl.WorkerSize),
		WorkerPodSpec:          tmpl.WorkerPodSpec,
		PacingPartition:        d.partitionFor(isvc, policies, c),
		RollbackToRevision:     canary.StableSideTarget(isvc, policies, c),
		UpdateStrategyOverride: canary.UpdateStrategyOverride(isvc, policies, c),
		Client:                 cached,
		Reader:                 live,
	})
	if err != nil {
		return nil, fmt.Errorf("replay: project %s: %w", c, err)
	}
	if tmpl.WorkerPodSpec != nil {
		if err := d.recordGangTemplate(ctx, isvc, c, tmpl); err != nil {
			return nil, err
		}
	}
	if m := d.members[c]; m.workloadResize && m.pendingTarget.projectedOn(ir) && m.target != m.pendingTarget {
		m.retarget(m.pendingTarget)
	}
	return ir, nil
}

// runTick applies a tick's events, lets every replica publish, and runs
// exactly one pass.
func (d *driver) runTick(ctx context.Context, tick Tick) error {
	endReads := d.cluster.reads.BeginPass()
	defer endReads()
	d.stablePodLosses = nil
	d.trace.beginTick(tick.Tick, tick.Note)
	d.cluster.beginPass()
	// A deferred replica pass cannot open a gate for a kubelet report anywhere in this tick.
	for _, ev := range tick.Events {
		if ev.ID == "ir.stale" && ev.Args.Lag == "status" {
			if m := d.members[v1beta1.ComponentType(ev.Args.Component)]; m != nil {
				m.keepStatus = true
			}
		}
	}
	if err := d.observeGangTemplates(ctx); err != nil {
		return err
	}
	for _, ev := range tick.Events {
		if d.opts.ObserveMoves != nil {
			if err := d.observeMoves(ctx); err != nil {
				return err
			}
		}
		if err := d.apply(ctx, ev); err != nil {
			return err
		}
	}
	// The replica controller publishes between the service's passes.
	for _, c := range d.components() {
		if err := d.sync(ctx, d.members[c]); err != nil {
			return err
		}
	}
	if err := d.checkStaleClaim(ctx); err != nil {
		return err
	}
	// A drifted recorded runtime ends the controller's pass before the
	// rollout stages, so no pass runs and the cache view a later stale
	// read serves stays the one the last pass found.
	if d.runtime != nil && d.runtime.drifted() {
		if err := d.skipDriftedPass(); err != nil {
			return err
		}
	} else {
		if err := d.cluster.prepareSnapshot(ctx, tick.Tick); err != nil {
			return err
		}
		if err := d.runPass(ctx); err != nil {
			return err
		}
	}
	d.cluster.finishPass()
	if unfired := d.cluster.unfiredConflicts(); len(unfired) > 0 {
		return fmt.Errorf("replay: tick %d: api.conflict armed for status write %v, but the pass made no such write", tick.Tick, unfired)
	}
	if err := d.checkPodSchedulers(ctx, tick.Tick); err != nil {
		return err
	}
	if tick.ReadReset {
		isvc, err := d.liveService(ctx)
		if err != nil {
			return err
		}
		_, present := isvc.Annotations[constants.ResetInstancesAnnotationKey]
		d.trace.line("resetInstances present=%t", present)
	}
	return d.observe(ctx, tick.Tick)
}

// A gang can start between service passes once its replica has both templates.
func (d *driver) observeGangTemplates(ctx context.Context) error {
	for _, c := range d.components() {
		m := d.members[c]
		if m.workers == 0 || m.keepStatus || m.pendingTarget == nil {
			continue
		}
		ir, err := d.replica(ctx, c)
		if apierrors.IsNotFound(err) {
			continue
		}
		if err != nil {
			return err
		}
		d.acceptProjectedTarget(m, ir)
	}
	return nil
}

// observe checks the Services that routers read after the pass. An observer also
// receives the published service, replicas, pods, revisions and rollout result.
func (d *driver) observe(ctx context.Context, tick int) error {
	isvc, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err != nil {
		return fmt.Errorf("replay: tick %d: %w", tick, err)
	}
	if d.opts.Observer == nil {
		return nil
	}
	view, err := d.readPublishedView(ctx, tick, isvc, "")
	if err != nil {
		return err
	}
	if err := d.readUpdatePreview(ctx, &view); err != nil {
		return err
	}
	d.opts.Observer(view)
	return nil
}

func (d *driver) beforeSurge(ctx context.Context, event TimelineEvent, index int32) error {
	if d.opts.BeforeSurge == nil {
		return nil
	}
	event.Args.Index = &index
	isvc, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	view, err := d.readPublishedView(ctx, d.trace.tick, isvc, v1beta1.ComponentType(event.Args.Component))
	if err != nil {
		return err
	}
	return d.opts.BeforeSurge(view, event)
}

// Between service passes, another component's replica can be absent while a pod starts.
func (d *driver) readPublishedView(ctx context.Context, tick int, isvc *v1beta1.InferenceService, starting v1beta1.ComponentType) (TickView, error) {
	view, err := d.readTickView(ctx, tick, isvc, starting)
	if err != nil {
		return TickView{}, err
	}
	if d.opts.ObserveReplicaUpdates || d.opts.ObserveReplicaPodDeletes {
		if err := d.observeReplicaUpdates(ctx, &view); err != nil {
			return TickView{}, err
		}
	}
	if err := view.ReadRouting(ctx, d.cluster.cli); err != nil {
		return TickView{}, err
	}
	return view, nil
}

// readTickView collects the objects published when the driver takes the sample.
func (d *driver) readTickView(ctx context.Context, tick int, isvc *v1beta1.InferenceService, starting v1beta1.ComponentType) (TickView, error) {
	view := TickView{
		Tick:            tick,
		Now:             d.clock.Now(),
		Service:         isvc,
		Replicas:        map[v1beta1.ComponentType]*v1beta1.InferenceReplica{},
		Pods:            map[v1beta1.ComponentType][]*corev1.Pod{},
		StablePodLosses: d.stablePodLosses,
		Run:             d.tickRun,
		Policies:        d.tickPolicies,
	}
	revisions := &appsv1.ControllerRevisionList{}
	if err := d.cluster.cli.List(ctx, revisions, client.InNamespace(d.opts.Namespace)); err != nil {
		return TickView{}, fmt.Errorf("replay: list revisions for the observer: %w", err)
	}
	sort.Slice(revisions.Items, func(i, j int) bool { return revisions.Items[i].Name < revisions.Items[j].Name })
	for i := range revisions.Items {
		view.Revisions = append(view.Revisions, &revisions.Items[i])
	}
	if d.opts.ObserveReplicaWrites {
		view.ReplicaWrites = make(map[v1beta1.ComponentType]ReplicaWrites)
	}
	for _, component := range d.components() {
		if err := d.readReplicaAndPods(ctx, component, starting, &view); err != nil {
			return TickView{}, err
		}
	}
	return view, nil
}

// readReplicaAndPods keeps each component's pods with their replica and orders them by name.
func (d *driver) readReplicaAndPods(ctx context.Context, component, starting v1beta1.ComponentType, view *TickView) error {
	replica, err := d.replica(ctx, component)
	if err == nil {
		view.Replicas[component] = replica
	} else if starting == "" || starting == component || !apierrors.IsNotFound(err) {
		return err
	}
	if d.opts.ObserveReplicaWrites && replica != nil {
		writes, err := d.observeReplicaWrites(ctx, replica, view.Tick)
		if err != nil {
			return err
		}
		view.ReplicaWrites[component] = writes
	}
	pods := &corev1.PodList{}
	if err := d.cluster.cli.List(ctx, pods, client.InNamespace(d.opts.Namespace), client.MatchingLabels(d.selectorLabels(component))); err != nil {
		return fmt.Errorf("replay: list pods of %s for the observer: %w", component, err)
	}
	sort.Slice(pods.Items, func(i, j int) bool { return pods.Items[i].Name < pods.Items[j].Name })
	for i := range pods.Items {
		view.Pods[component] = append(view.Pods[component], &pods.Items[i])
	}
	return nil
}

// readUpdatePreview saves the starts that the next tick checks before creating a replacement pod.
func (d *driver) readUpdatePreview(ctx context.Context, view *TickView) error {
	options := d.opts.UpdatePreview
	if options == nil {
		return nil
	}
	replica := view.Replicas[options.Component]
	if replica == nil {
		return fmt.Errorf("replay: tick %d has no replica for %s", view.Tick, options.Component)
	}
	preview, err := d.previewUpdates(ctx, replica, options)
	if err != nil {
		return fmt.Errorf("replay: tick %d preview %s updates: %w", view.Tick, options.Component, err)
	}
	view.UpdatePreview = preview
	d.previewStarts = preview.Starts
	return nil
}

// traceRecorder writes the engines' Kubernetes events into the trace.
type traceRecorder struct {
	trace *Trace
}

func (r *traceRecorder) Event(_ runtime.Object, eventtype, reason, message string) {
	r.trace.event(eventtype, reason, message)
}

func (r *traceRecorder) Eventf(_ runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	r.trace.event(eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

func (r *traceRecorder) AnnotatedEventf(_ runtime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...any) {
	r.trace.event(eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

var _ record.EventRecorder = (*traceRecorder)(nil)
