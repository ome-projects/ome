package replay

import (
	"cmp"
	"context"
	"fmt"
	"net/netip"
	"slices"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadstatus "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// Endpoint, probe and outage observations use the addresses of the scheduled pods.
func (m *member) publishesHeadlessEndpoints() bool {
	return m.separateGangStarts || m.headlessEndpoints || m.reportsProbes || m.outageAvailability
}

// Each creation takes one node from the walk, even if the pod is deleted before startup.
type podNodePlan struct {
	current string
	next    []string
}

// A bound pod keeps its node. A resize pod takes its own assignment on its first startup report.
func (m *member) livePodNode(live, rendered *corev1.Pod) string {
	if live.Spec.NodeName != "" || !m.workloadResize || len(rendered.Status.ContainerStatuses) == 0 {
		return live.Spec.NodeName
	}
	if plan, ok := m.podNodes[live.Name]; ok {
		return plan.current
	}
	return rendered.Spec.NodeName
}

// A pod's endpoint carries the address assigned to that pod when it starts.
// A pod with no container status yet waits for the walk's first kubelet
// observation, which binds its node and address on a later pass.
func (d *driver) createMemberPod(ctx context.Context, m *member, pod *corev1.Pod, state podState) error {
	observed := len(pod.Status.ContainerStatuses) > 0
	plan := m.podNodes[pod.Name]
	if observed && len(plan.next) > 0 {
		pod.Spec.NodeName = plan.next[0]
		applyPodStatus(pod, state)
		if m.reportPlacementRefusal(pod, state, plan.next[0]) {
			observed = false
		}
	}
	gang := pod.Labels[query.LabelRunner] != types.RunnerDefault
	if gang && observed {
		pod.Spec.NodeName = cmp.Or(pod.Spec.NodeName, pod.Name)
	}
	if (m.workloadResize || (gang && m.reportsProbes)) && observed {
		if err := d.ensurePodNode(ctx, pod.Spec.NodeName); err != nil {
			return err
		}
	}
	if (gang || m.publishesHeadlessEndpoints() || m.workloadResize) && observed {
		d.assignEndpointAddress(pod)
	}
	if err := d.cluster.cli.Create(ctx, pod); err != nil {
		return err
	}
	if len(plan.next) > 0 {
		m.podNodes[pod.Name] = podNodePlan{current: plan.next[0], next: plan.next[1:]}
	} else {
		delete(m.podNodes, pod.Name)
	}
	return nil
}

// An empty assignment and the replica's placement wait describe an unbound pod with no kubelet report.
func (m *member) reportPlacementRefusal(pod *corev1.Pod, state podState, node string) bool {
	row := m.row(state.index)
	if node != "" || state.ready || row == nil || row.waiting != corev1.PodReasonUnschedulable || state.version != row.target {
		return false
	}
	pod.Spec.NodeName = ""
	pod.Status = corev1.PodStatus{Phase: corev1.PodPending, Conditions: []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable, LastTransitionTime: metav1.NewTime(state.created),
	}}}
	return true
}

// A pod that has waited for a node gets a binding before its first kubelet report.
func (m *member) observedPodNode(live, rendered *corev1.Pod, state podState) (string, error) {
	plan, queued := m.podNodes[live.Name]
	if queued && m.reportPlacementRefusal(rendered, state, plan.current) {
		return "", nil
	}
	if _, _, waiting := types.PodUnschedulable(live); waiting && len(rendered.Status.ContainerStatuses) > 0 {
		if rendered.Spec.NodeName == "" {
			return "", fmt.Errorf("replay: pod %s needs a node for its first container report", live.Name)
		}
		return rendered.Spec.NodeName, nil
	}
	return m.livePodNode(live, rendered), nil
}

func (d *driver) assignEndpointAddress(pod *corev1.Pod) {
	if pod.Status.PodIP != "" || pod.Spec.NodeName == "" {
		return
	}
	if !d.endpointIP.IsValid() {
		d.endpointIP = netip.AddrFrom4([4]byte{10, 128})
	}
	d.endpointIP = d.endpointIP.Next()
	pod.Status.PodIP = d.endpointIP.String()
	pod.Status.PodIPs = []corev1.PodIP{{IP: pod.Status.PodIP}}
}

// A peer's loss does not change a surviving pod's address or the time
// when its readiness conditions last changed.
func keepGangPodStatus(live, rendered *corev1.Pod, now metav1.Time) {
	rendered.Status.PodIP, rendered.Status.PodIPs = live.Status.PodIP, live.Status.PodIPs
	for i := range rendered.Status.Conditions {
		condition := &rendered.Status.Conditions[i]
		for _, old := range live.Status.Conditions {
			if old.Type != condition.Type {
				continue
			}
			condition.LastTransitionTime = now
			if old.Status == condition.Status {
				condition.LastTransitionTime = old.LastTransitionTime
			}
			break
		}
	}
}

func (cs ComponentState) checkWorkers(c v1beta1.ComponentType) error {
	switch {
	case cs.Workers < 0:
		return fmt.Errorf("%s declares a negative worker count %d", c, cs.Workers)
	case cs.Workers > 0 && c != v1beta1.EngineComponent && c != v1beta1.DecoderComponent:
		return fmt.Errorf("%s has no leader or worker in the service spec", c)
	}
	return nil
}

func (cs ComponentState) gangSpecs() (*v1beta1.LeaderSpec, *v1beta1.WorkerSpec) {
	size := int(cs.Workers)
	return &v1beta1.LeaderSpec{}, &v1beta1.WorkerSpec{Size: &size}
}

func (m *member) seedPodRole(p PodSpec) (string, error) {
	if m.workers == 0 && (p.Runner == "" || p.Runner == defaultRunner) {
		return defaultRunner, nil
	}
	if err := m.checkGangPod(p.Runner, p.Ordinal); err != nil {
		return "", err
	}
	if m.row(p.Index) == nil {
		return "", fmt.Errorf("replay: %s Instance %d needs an existing row for its pods", m.component, p.Index)
	}
	if m.gangPodIndex(p.Index, p.Runner, p.Ordinal) >= 0 {
		return "", fmt.Errorf("replay: %s Instance %d lists its %s pod at ordinal %d twice", m.component, p.Index, p.Runner, p.Ordinal)
	}
	return p.Runner, nil
}

func gangEndpoint(pod *corev1.Pod, ready, serving bool) discoveryv1.Endpoint {
	return discoveryv1.Endpoint{
		Addresses:  []string{pod.Status.PodIP},
		NodeName:   &pod.Spec.NodeName,
		TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
		Conditions: discoveryv1.EndpointConditions{Ready: &ready, Serving: &serving, Terminating: ptr.To(pod.DeletionTimestamp != nil)},
	}
}

// A routed Service selects leaders and single-pod Instances. The headless
// Service also lists unready pods for peer discovery.
func (d *driver) endpointsFromPods(ctx context.Context, m *member) (map[string][]discoveryv1.Endpoint, error) {
	pods, err := d.memberPods(ctx, m)
	if err != nil {
		return nil, err
	}
	listed := make(map[string]bool, len(m.pods))
	for _, p := range m.pods {
		listed[d.podName(m.component, p)] = m.routedEndpointReady(p, d.clock.Now())
	}
	byService := map[string][]discoveryv1.Endpoint{}
	component := v1beta1convert.ComponentTypeToWorkload(m.component)
	for i := range pods.Items {
		pod := &pods.Items[i]
		if pod.Status.PodIP == "" {
			continue
		}
		if m.publishesHeadlessEndpoints() {
			headless := query.HeadlessServiceName(d.opts.ServiceName, component)
			byService[headless] = append(byService[headless], gangEndpoint(pod, true, podreadiness.IsPodReady(pod)))
		}
		hash := pod.Labels[query.LabelRevisionHash]
		headless := query.PerRevisionHeadlessServiceName(d.opts.ServiceName, component, hash)
		byService[headless] = append(byService[headless], gangEndpoint(pod, true, podreadiness.IsPodReady(pod)))
		routed := query.PerRevisionServiceName(d.opts.ServiceName, component, hash)
		endpoints := byService[routed]
		if query.RoutedRunner(pod) {
			ready := listed[pod.Name]
			serving := ready || (pod.DeletionTimestamp != nil && podreadiness.IsPodReady(pod))
			endpoints = append(endpoints, gangEndpoint(pod, ready, serving))
		}
		byService[routed] = endpoints
	}
	return byService, nil
}

func (m *member) runners() []types.RunnerPlan {
	if m.workers == 0 {
		return []types.RunnerPlan{{Name: types.RunnerDefault, Size: 1}}
	}
	return []types.RunnerPlan{{Name: types.RunnerLeader, Size: 1}, {Name: types.RunnerWorker, Size: m.workers}}
}

// podSet gives each runner its own pods. Single-pod surges take the
// ordinal of their free slot. Each runner in a gang numbers its own pods.
func (m *member) podSet(p podState) []podState {
	if m.workers == 0 {
		p.role = types.RunnerDefault
		return []podState{p}
	}
	var pods []podState
	for _, runner := range m.runners() {
		p.role = runner.Name
		for p.ordinal = 0; p.ordinal < runner.Size; p.ordinal++ {
			pods = append(pods, p)
		}
	}
	return pods
}

func (m *member) checkGangPod(role string, ordinal int32) error {
	switch {
	case m.workers == 0:
		return fmt.Errorf("%s has a single default runner per Instance", m.component)
	case role != types.RunnerLeader && role != types.RunnerWorker:
		return fmt.Errorf("gang runners share ordinals, so a gang pod needs runner leader or worker, got %q", role)
	case ordinal < 0 || (role == types.RunnerLeader && ordinal != 0) || (role == types.RunnerWorker && ordinal >= m.workers):
		return fmt.Errorf("%s has one leader and %d workers per Instance, so %s ordinal %d does not exist", m.component, m.workers, role, ordinal)
	}
	return nil
}

// A complete pod set includes every staged single-pod runner or all the members of a gang.
func (m *member) meetsCount(total, satisfying int32) bool {
	return (m.workers > 0 || satisfying == total) && workloadstatus.InstanceMeetsThreshold(total, satisfying, 1+m.workers)
}

// Each missing pod starts in the row's current set. A gang at the same
// index must finish draining its old revision before its names can be reused.
func (d *driver) stageGangPods(m *member, row *rowState, version *memberVersion, ev TimelineEvent) error {
	for _, p := range m.pods {
		if p.index == row.index && p.version != version {
			return fmt.Errorf("Instance %d of %s still has a pod on %s, so a gang surges at a separate replacement index", row.index, m.component, p.version)
		}
	}
	pod := newUnreadyPod(row.index, 0, version, row.rebuilds, ev.Args.ContainerWaiting)
	pod.created = d.clock.Now()
	if m.separateGangStarts {
		return m.observeGangStarts(row, pod, ev)
	}
	if err := d.checkGangRefill(m, row, m.instancePods(row.index).total, 0); err != nil {
		return err
	}
	for _, wanted := range m.podSet(pod) {
		if m.gangPodIndex(row.index, wanted.role, wanted.ordinal) < 0 {
			m.pods = append(m.pods, wanted)
		}
	}
	return nil
}

func (m *member) gangPodIndex(index int32, role string, ordinal int32) int {
	return slices.IndexFunc(m.pods, func(p podState) bool {
		return p.index == index && p.role == role && p.ordinal == ordinal
	})
}

func (m *member) leaderAt(index int32) *podState {
	i := m.gangPodIndex(index, types.RunnerLeader, 0)
	if i < 0 {
		return nil
	}
	return &m.pods[i]
}

func (m *member) gangPodOnRevision(ev TimelineEvent, version *memberVersion) (int, error) {
	if err := m.checkGangStep(ev); err != nil {
		return -1, err
	}
	role, ordinal := *ev.Args.Runner, ptr.Deref(ev.Args.Ordinal, 0)
	i := m.gangPodIndex(*ev.Args.Index, role, ordinal)
	if i < 0 || m.pods[i].version != version {
		return -1, fmt.Errorf("replay: %s: Instance %d of %s has no %s pod at ordinal %d on %s", ev.Key(), *ev.Args.Index, m.component, role, ordinal, version)
	}
	return i, nil
}

func (d *driver) loseGangPod(ctx context.Context, m *member, ev TimelineEvent, version *memberVersion) (string, error) {
	i, err := m.gangPodOnRevision(ev, version)
	if err != nil {
		return "", err
	}
	p := &m.pods[i]
	name := d.podName(m.component, *p)
	detail := fmt.Sprintf("component=%s instance=%d revision=%s pod=%s", m.component, p.index, version, name)
	d.noteStablePodLoss(m, ev, *p)
	if ev.Args.ContainersOnly {
		p.ready, p.probeReady = false, false
		return detail + " containersOnly=true", nil
	}
	if !ev.Args.Gone {
		p.loseReadiness(ev.Args.KubeletStopped, d.clock.Now())
		return detail, nil
	}
	// A replacement can arrive before the next pass. Drop the old object
	// now so the API assigns a new UID even when the name returns this tick.
	if err := d.dropStoredPod(ctx, name); err != nil {
		return "", err
	}
	m.drainBeforeRecreateDeletion(*p, d.clock.Now())
	m.pods = slices.Delete(m.pods, i, i+1)
	return detail + " gone", nil
}

// Under restart policy None the engine can replace a single missing pod.
func (d *driver) refillsOneMember(m *member) bool {
	policy := d.service.Components[string(m.component)].RestartPolicy
	return policy != nil && *policy == v1beta1.InstanceRestartPolicyNone
}

// A rollout can finish creating the pods of its own gang under either policy.
// A readiness event replaces deleting pods. A create event leaves those names occupied.
func (d *driver) checkGangRefill(m *member, row *rowState, present, replacing int32) error {
	settled := row.phase == v1beta1.OMENativeInstanceReady
	if row.running != nil && (row.phase == v1beta1.OMENativeInstancePending || row.phase == v1beta1.OMENativeInstanceFailed) {
		settled = true
	}
	rests := row.refill != nil || row.createAttempt() || (settled && row.target == nil && row.replacement == nil && row.replaces == nil)
	if !rests || present == 0 || present-replacing >= 1+m.workers || d.refillsOneMember(m) {
		return nil
	}
	return fmt.Errorf("Instance %d of %s keeps %d of its %d pods and its restart policy is not None, so the engine deletes them and builds the whole gang again; stage member.capacityLost with gone for them first", row.index, m.component, present, 1+m.workers)
}

// A ready row on the same version can replace missing pods only under its restart policy.
func (d *driver) checkGangSettlement(m *member, row *rowState, version *memberVersion) error {
	if m.workers == 0 || row.attemptVersion() != version {
		return nil
	}
	count := m.instancePods(row.index)
	if count.total-count.deleting >= 1+m.workers {
		return nil
	}
	if row.running == version && version != m.target {
		return fmt.Errorf("cannot restore a gang on the old revision during a rollout")
	}
	return d.checkGangRefill(m, row, count.total, count.deleting)
}

// A gang on the settled revision can recover its missing pods. Under restart
// policy None each surviving pod keeps its identity.
func (d *driver) stableGangBack(ctx context.Context, m *member, row *rowState, ev TimelineEvent) (string, error) {
	total, ready := m.podsOn(row.index, m.current)
	switch {
	case m.current != m.target:
		return "", fmt.Errorf("replay: %s cannot restore a gang on the old revision during a rollout", ev.Key())
	case m.meetsCount(total, ready):
		return "", fmt.Errorf("replay: %s: every pod of Instance %d of %s is Ready on the current revision, so no pod is back; stage the loss first", ev.Key(), row.index, m.component)
	case total > 0 && !d.refillsOneMember(m):
		return "", fmt.Errorf("replay: %s: Instance %d of %s keeps %d of its %d pods and its restart policy is not None, so the engine deletes them and builds the whole gang again; stage member.capacityLost with gone for them first", ev.Key(), row.index, m.component, total, 1+m.workers)
	}
	now := d.clock.Now()
	for _, runner := range m.runners() {
		for ordinal := range runner.Size {
			i := m.gangPodIndex(row.index, runner.Name, ordinal)
			if i >= 0 && !m.pods[i].terminating {
				continue
			}
			p := newMemberPod(row.index, m.current, false, now)
			p.role, p.ordinal, p.rebuilds = runner.Name, ordinal, row.rebuilds
			if err := d.dropStoredPod(ctx, d.podName(m.component, p)); err != nil {
				return "", err
			}
			if i >= 0 {
				m.pods[i] = p
			} else {
				m.pods = append(m.pods, p)
			}
		}
	}
	for i := range m.pods {
		p := &m.pods[i]
		if p.index != row.index || (p.ready && p.serving) {
			continue
		}
		p.readyAt = now
		p.startRunner(now)
		p.reportReadiness(true, now)
		p.pendingStart = false
	}
	row.readySince = now
	row.served = true

	row.refill = nil
	return fmt.Sprintf("component=%s index=%d revision=%s", m.component, row.index, m.current), nil
}

// dropStoredPod deletes the pod of that name from the driver's cluster, so a
// pod that returns under the name within the same tick is a new object.
func (d *driver) dropStoredPod(ctx context.Context, name string) error {
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: name}}
	return d.cluster.staging(func() error { return client.IgnoreNotFound(d.cluster.cli.Delete(ctx, pod)) })
}
