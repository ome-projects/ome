package replay

import (
	"context"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

const (
	containersReadyEvent = "pod.containersReady"
	podReadyEvent        = "pod.ready"
)

// The kubelet can report a successful probe before it observes the serving gate.
// Both reports belong to the same pod even if another pod later takes its name.
type podProbe struct {
	uid   k8stypes.UID
	ready corev1.PodCondition
	gate  corev1.PodCondition
}

func (p podState) podReady() bool {
	return p.ready && (p.probe == nil || p.probe.ready.Status == corev1.ConditionTrue)
}

func (p podState) podReadySince() time.Time {
	if p.probe != nil {
		return p.probe.ready.LastTransitionTime.Time
	}
	return p.podReadyAt()
}

func validatePodReadiness(ev TimelineEvent) error {
	if ev.Variant != "" || ev.Args.Component == "" || ev.Args.Index == nil || ev.Args.Ordinal == nil || *ev.Args.Index < 0 || *ev.Args.Ordinal < 0 {
		return fmt.Errorf("replay: %s needs a component, a nonnegative index and ordinal, and no variant", ev.ID)
	}
	return nil
}

func applyPodReadiness(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	if err := validatePodReadiness(ev); err != nil {
		return "", err
	}
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	p, err := m.podAtOrdinal(ev)
	if err != nil {
		return "", err
	}
	name := d.podName(m.component, *p)
	if p.terminating || p.draining {
		return "", fmt.Errorf("replay: %s: pod %s is leaving service", ev.Key(), name)
	}
	if ev.ID == podReadyEvent {
		err = d.reportPodReady(ctx, m, p)
	} else {
		err = d.reportContainersReady(ctx, name, p)
		if err == nil {
			m.reportsProbes = true
		}
	}
	return "pod=" + name, err
}

func (d *driver) reportContainersReady(ctx context.Context, name string, p *podState) error {
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		return err
	}
	if err := p.checkContainerProbe(name, pod); err != nil {
		return err
	}
	if p.ready {
		return nil
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == corev1.PodReady {
			d.recordContainerProbe(p, pod.UID, condition)
			return nil
		}
	}
	return fmt.Errorf("replay: pod %s has no kubelet readiness report", name)
}

// A report belongs to the live, assigned pod. A repeat must match its stored probe.
func (p *podState) checkContainerProbe(name string, pod *corev1.Pod) error {
	if !p.published || pod.Spec.NodeName == "" || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) {
		return fmt.Errorf("replay: %s needs a live pod assigned to a node", name)
	}
	if p.probe != nil {
		if p.probe.uid != pod.UID {
			return fmt.Errorf("replay: pod %s changed UID after its probe", name)
		}
		return nil
	}
	if p.ready || (p.serving && !p.kubeletStopped) {
		return fmt.Errorf("replay: pod %s has already passed its probe or opened its serving gate", name)
	}
	return nil
}

// The probe keeps its first PodReady condition. The container ready time follows the runner's transition.
func (d *driver) recordContainerProbe(p *podState, uid k8stypes.UID, condition corev1.PodCondition) {
	if p.probe == nil {
		p.probe = &podProbe{uid: uid, ready: condition}
	}
	p.readyAt = d.clock.Now()
	p.kubeletStopped = false
	p.startRunner(p.readyAt)
	setReadinessCondition(&p.runner.Ready, &p.containersReadyAt, true, p.readyAt)
	p.ready = true
}

func (d *driver) syncPodProbe(ctx context.Context, m *member, p *podState) error {
	switch {
	case m.imageRoll && p.kubeletStopped:
		return nil
	case !p.ready:
		if p.probe.ready.Status == corev1.ConditionTrue {
			p.probe.ready = podCondition(corev1.PodReady, false, p.readyAt)
		}
		return nil
	case p.draining || p.terminating:
		return nil
	}
	if err := d.openGateUnlessSourceIsDrained(ctx, m, p); err != nil {
		return err
	}
	if !p.serving && p.probe.ready.Status == corev1.ConditionTrue {
		p.probe.ready = podCondition(corev1.PodReady, false, d.clock.Now())
	}
	return nil
}

// Opening the gate again would put the drained source back into service.
func (d *driver) openGateUnlessSourceIsDrained(ctx context.Context, m *member, p *podState) error {
	row := m.row(p.index)
	if row != nil && row.draining != nil && p.version == row.running && !p.serving {
		return nil
	}
	_, err := d.openProbeGate(ctx, m, p)
	return err
}

// The replica opens the gate from the probe it read in the API. The kubelet
// can observe that write before its next Ready report.
func (d *driver) openProbeGate(ctx context.Context, m *member, p *podState) (bool, error) {
	pod := &corev1.Pod{}
	name := d.podName(m.component, *p)
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	cli := d.cluster.cli
	if err := cli.Get(ctx, key, pod); err != nil {
		return false, err
	}
	if pod.UID != p.probe.uid {
		return false, fmt.Errorf("replay: pod %s changed UID after its probe", name)
	}
	runtimeReady := query.AllPodsRuntimeReady([]*corev1.Pod{pod})
	if runtimeReady && !m.keepStatus && !podreadiness.IsServing(pod) {
		if err := d.applyReplicaProbeGate(ctx, m, pod); err != nil {
			return false, err
		}
	}
	p.serving = podreadiness.IsServing(pod)
	if p.publishedServing != p.serving {
		p.publishedServing, p.servingAt = p.serving, d.clock.Now()
	}
	for _, condition := range pod.Status.Conditions {
		if condition.Type == query.ServingConditionType {
			p.probe.gate = condition
			break
		}
	}
	return runtimeReady && p.serving, nil
}

// A new revision can reach the replica between the probe and its next pass.
// Only release the lifecycle hold if the replica releases it on this pod.
func (d *driver) applyReplicaProbeGate(ctx context.Context, m *member, pod *corev1.Pod) error {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	pass, err := d.replicaConsult(ctx, ir)
	if err != nil {
		return err
	}
	observed := &corev1.Pod{}
	key := client.ObjectKeyFromObject(pod)
	if err := pass.objects.Get(ctx, key, observed); err != nil {
		return client.IgnoreNotFound(err)
	}
	if observed.UID != pod.UID || observed.DeletionTimestamp != nil {
		return nil
	}
	hold := podreadiness.Message{UserAgent: podreadiness.WriterLifecycle, Key: podreadiness.KeyLifecycleInstanceReady}
	released := podreadiness.ContainsNotReadyKey(pod, hold) && !podreadiness.ContainsNotReadyKey(observed, hold)
	if !podreadiness.IsServing(observed) && !released {
		return nil
	}
	cli := d.cluster.cli
	if err := podreadiness.MarkPodServing(ctx, cli, cli, pod, hold.UserAgent, hold.Key); err != nil {
		return err
	}
	return cli.Get(ctx, key, pod)
}

func (d *driver) reportPodReady(ctx context.Context, m *member, p *podState) error {
	name := d.podName(m.component, *p)
	returning := p.kubeletStopped && p.runner.Ready
	if p.probe == nil || (!p.ready && !returning) || p.terminating || p.draining {
		return fmt.Errorf("replay: pod %s needs a successful probe on this pod before pod.ready", name)
	}
	canServe, err := d.openProbeGate(ctx, m, p)
	if err != nil {
		return err
	}
	if !canServe {
		return fmt.Errorf("replay: pod %s cannot report Ready before its serving gate opens", name)
	}
	p.kubeletStopped = false
	p.ready = true
	if !p.podReady() {
		p.probe.ready = corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(d.clock.Now())}
	}
	if row := m.row(p.index); row != nil && row.target == p.version {
		row.waiting = ""
	}
	return nil
}

// A target pod with a separate container probe completes its own PodReady report.
func (d *driver) readyTargetPodState(ctx context.Context, m *member, p *podState, ev TimelineEvent, listedAfter time.Duration, now time.Time) error {
	p.resumeKubelet()
	if p.probe != nil && p.ready && !ev.Args.ContainersOnly {
		p.listedAfter = listedAfter
		return d.reportPodReady(ctx, m, p)
	}
	if m.workers > 0 {
		if p.ready && p.serving {
			return nil
		}
		if !p.waitForServing || !p.ready {
			p.readyAt = now
		}
	}
	p.reportTargetReadiness(ev.Args.ContainersOnly, listedAfter, now)
	return nil
}

// A returning kubelet can finish its earlier probe if the runner is ready.
func (p *podState) resumeKubelet() {
	if !p.kubeletStopped {
		return
	}
	p.kubeletStopped = false
	if p.probe != nil {
		p.ready = p.runner.Ready
	}
}

// Only a full Ready report opens the serving gate and records the endpoint delay.
func (p *podState) reportTargetReadiness(containersOnly bool, listedAfter time.Duration, now time.Time) {
	if !containersOnly {
		p.listedAfter = listedAfter
		setReadinessCondition(&p.serving, &p.servingAt, true, now)
		p.publishedServing = p.serving
	}
	p.startRunner(now)
	p.waitForServing = p.waitForServing || containersOnly
	setReadinessCondition(&p.ready, &p.readyAt, true, now)
	setReadinessCondition(&p.runner.Ready, &p.containersReadyAt, true, now)
	p.probeReady = false
}

func (d *driver) observeGangGates(ctx context.Context, m *member) error {
	if m.keepStatus || !slices.ContainsFunc(m.pods, func(p podState) bool {
		return p.canAcceptOpenGangGate() && !p.terminating
	}) {
		return nil
	}
	pass, err := d.consultResize(ctx, m)
	if err != nil {
		return err
	}
	pods, err := query.ListOMENativePodsByName(ctx, pass.objects, d.opts.Namespace, d.opts.ServiceName, d.workloadKey(m.component).Component, false)
	if err != nil {
		return err
	}
	live, err := d.memberPods(ctx, m)
	if err != nil {
		return err
	}
	d.applyGangGates(m, pods, live)
	return nil
}

// A terminating pod can accept the observed gate when another pod prompts the read.
func (p podState) canAcceptOpenGangGate() bool {
	return p.probeReady && !p.serving
}

// The gate observed by the replica belongs to the pod with that name and UID.
func (d *driver) applyGangGates(m *member, pods []*corev1.Pod, live *corev1.PodList) {
	uids := make(map[string]k8stypes.UID, len(live.Items))
	for _, pod := range live.Items {
		uids[pod.Name] = pod.UID
	}
	observed := query.IndexPodsByName(pods)
	for i := range m.pods {
		p := &m.pods[i]
		if !p.canAcceptOpenGangGate() {
			continue
		}
		pod := observed[d.podName(m.component, *p)]
		if pod != nil && pod.UID == uids[pod.Name] && podreadiness.IsServing(pod) {
			p.serving = true
		}
	}
}

func (d *driver) reportGroupedGangProbes(ctx context.Context, m *member, pods []podState, ev TimelineEvent, version *memberVersion) error {
	if ev.Args.Runner != nil || !m.separateGangStarts || ev.Args.ContainersOnly {
		return nil
	}
	for i := range pods {
		p := &pods[i]
		if p.version == version && !p.pendingStart && !p.terminating && (ev.Args.Index == nil || p.index == *ev.Args.Index) {
			p.reportGangProbe(d.clock.Now())
		}
	}
	return d.observeGangGates(ctx, m)
}
