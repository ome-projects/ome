package schedulerrollout

import (
	"fmt"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"sigs.k8s.io/controller-runtime/pkg/client"
	scheduling "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

func (r *roll) observePod(t *testing.T, e watch.Event) {
	t.Helper()
	p, ok := e.Object.(*corev1.Pod)
	require.True(t, ok, "pod watch %v: %v", e.Type, e.Object)
	node := p.Spec.NodeName
	if e.Type == watch.Deleted {
		r.lastPlacementChange = time.Now()
		if node != "" {
			require.Equal(t, p.UID, r.nodes[node])
			delete(r.nodes, node)
		}
		delete(r.pods, p.UID)
		delete(r.startAt, p.UID)
		r.record("removed %s (%s) from %s at resource version %s", p.Name, p.UID, node, p.ResourceVersion)
		r.changeDuringRoll(t, p)
		return
	}
	old := r.pods[p.UID]
	if old == nil {
		require.Empty(t, node, "pod %s already has a node when OME creates it", p.Name)
		r.lastPlacementChange = time.Now()
		r.checkGroup(t, p)
	}
	if p.DeletionTimestamp != nil && old != nil && old.DeletionTimestamp == nil {
		r.startAt[p.UID] = time.Now().Add(time.Duration(250+r.rng.Intn(500)) * time.Millisecond)
		r.record("controller requested deletion of %s on %s", p.Name, node)
	}
	r.pods[p.UID] = p
	if old != nil && old.Spec.NodeName != "" {
		require.Equal(t, old.Spec.NodeName, node)
		return
	}
	if node == "" {
		return
	}
	r.checkNodeOccupancy(t, p)
	require.Empty(t, r.nodes[node], "node %s already holds a pod when %s binds", node, p.Name)
	domain, ok := r.domains[node]
	require.True(t, ok, "pod %s bound outside the pool on %s", p.Name, node)
	boundNode, err := r.kube.CoreV1().Nodes().Get(t.Context(), node, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, domain, boundNode.Labels[domainKey])
	matches, err := nodeaffinity.GetRequiredNodeAffinity(p).Match(boundNode)
	require.NoError(t, err)
	require.True(t, matches, "node %s is outside %s's required placement", node, p.Name)
	for _, sibling := range r.pods {
		if sibling.Labels[query.LabelPodGroup] == p.Labels[query.LabelPodGroup] && sibling.Spec.NodeName != "" {
			require.Equal(t, domain, r.domains[sibling.Spec.NodeName], "gang %s spans domains", p.Labels[query.LabelPodGroup])
		}
	}
	key := [2]string{p.Labels[query.LabelPodGroup], p.Labels[query.LabelRevisionHash]}
	if first, seen := r.gangDomain[key]; seen {
		require.Equal(t, first, domain, "gang %s left its domain on the same revision", key[0])
	}
	r.gangDomain[key] = domain
	r.lastPlacementChange = time.Now()
	r.nodes[node] = p.UID
	r.peakBound = max(r.peakBound, len(r.nodes))
	r.startAt[p.UID] = time.Now().Add(time.Duration(10+r.rng.Intn(60)) * time.Millisecond)
	r.record("bound %s (%s, %s) to %s at resource version %s", p.Name, p.UID, imageOf(p), node, p.ResourceVersion)
}

func (r *roll) checkNodeOccupancy(t *testing.T, p *corev1.Pod) {
	t.Helper()
	list, err := r.kube.CoreV1().Pods(metav1.NamespaceAll).List(t.Context(), metav1.ListOptions{
		FieldSelector:   fields.OneTermEqualSelector("spec.nodeName", p.Spec.NodeName).String(),
		ResourceVersion: p.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact,
	})
	require.NoError(t, err)
	require.Len(t, list.Items, 1, "pods bound on %s at resource version %s", p.Spec.NodeName, p.ResourceVersion)
	require.Equal(t, p.UID, list.Items[0].UID)
}

func (r *roll) width(component string) int {
	switch api.ComponentType(component) {
	case api.EngineComponent:
		return r.prefillWidth
	case api.DecoderComponent:
		return 4
	default:
		return 0
	}
}

func (r *roll) checkGroup(t *testing.T, p *corev1.Pod) {
	t.Helper()
	component := p.Labels[constants.OMEComponentLabel]
	require.NotEmpty(t, p.UID)
	require.True(t, expectedMember(p, r.width(component)), "unexpected gang member on %s", p.Name)
	require.Contains(t, []string{string(api.EngineComponent), string(api.DecoderComponent)}, component)
	require.Equal(t, name, p.Labels[constants.InferenceServicePodLabelKey])
	require.Equal(t, "ome-scheduler", p.Spec.SchedulerName)
	require.NotEmpty(t, p.Labels[query.LabelRevisionHash])
	group := p.Labels[query.LabelPodGroup]
	require.Equal(t, fmt.Sprintf("%s-%s-%s", name, component, p.Labels[query.LabelInstanceIdx]), group)
	pg := &scheduling.PodGroup{}
	require.NoError(t, r.Client.Get(t.Context(), client.ObjectKey{Namespace: p.Namespace, Name: group}, pg))
	owner := metav1.GetControllerOf(p)
	require.NotNil(t, owner)
	require.Equal(t, "InferenceReplica", owner.Kind)
	groupOwner := metav1.GetControllerOf(pg)
	require.NotNil(t, groupOwner)
	require.Equal(t, owner.UID, groupOwner.UID, "pod and group must belong to the same replica")
	require.EqualValues(t, r.width(component), pg.Spec.MinMember)
	require.Equal(t, domainKey, pg.Annotations[query.AnnotationTopologyKey])
	if uid, seen := r.groups[group]; seen && !r.surge {
		require.Equal(t, uid, pg.UID, "the rebuilt gang must use the same PodGroup")
	}
	r.groups[group] = pg.UID
	for _, sibling := range r.pods {
		if sibling.Labels[query.LabelPodGroup] == group {
			require.Equal(t, imageOf(p), imageOf(sibling), "a replacement was created before its old gang left")
			require.NotEqual(t, memberOf(p), memberOf(sibling), "two pods claim the same member of %s", group)
		}
	}
}

func (r *roll) observeService(t *testing.T, event watch.Event) {
	t.Helper()
	svc, ok := event.Object.(*api.InferenceService)
	require.True(t, ok, "service watch %v: %v", event.Type, event.Object)
	require.Equal(t, name, svc.Name)
	for comp, problem := range r.publishedCountErrors(t, svc) {
		if !r.counts.sawEnoughPods(comp, svc.Status.Components[comp].Lifecycle.ServingReplicas) {
			t.Error(problem)
		}
		if !r.reportedRuntimeLag[comp] {
			t.Log(problem)
			r.reportedRuntimeLag[comp] = true
		}
	}
	require.NoError(t, r.counts.result())
	r.service = svc
	run := svc.Status.Rollout
	if r.pushedGeneration > 0 && svc.Generation >= r.pushedGeneration && run != nil && run.ActiveRun != nil {
		if r.runID != "" {
			require.Equal(t, r.runID, run.ActiveRun.RunID, "operator requested only one rollout")
		}
		r.runID = run.ActiveRun.RunID
	}
}

func (r *roll) publishedCountErrors(t *testing.T, svc *api.InferenceService) map[api.ComponentType]string {
	t.Helper()
	pods, err := r.kube.CoreV1().Pods(r.ns).List(t.Context(), metav1.ListOptions{
		ResourceVersion: svc.ResourceVersion, ResourceVersionMatch: metav1.ResourceVersionMatchExact})
	require.NoError(t, err)
	ready, runtimeReady := r.readyGroups(pods)
	problems := map[api.ComponentType]string{}
	for comp, s := range svc.Status.Components {
		l := s.Lifecycle
		if l == nil {
			continue
		}
		require.LessOrEqual(t, l.ServingReplicas, l.ReadyReplicas, "%s reports more serving gangs than Ready", comp)
		if l.ServingReplicas > ready[comp] && !r.reportedLag[comp] {
			// The service counts Ready from ContainersReady. The kubelet also folds the traffic gate into PodReady.
			t.Logf("%s at resource version %s reports %d serving and %d ready. All pods are PodReady in %d gangs and ContainersReady in %d gangs",
				comp, svc.ResourceVersion, l.ServingReplicas, l.ReadyReplicas, ready[comp], runtimeReady[comp])
			r.reportedLag[comp] = true
		}
		if l.ServingReplicas > runtimeReady[comp] {
			problems[comp] = fmt.Sprintf("%s/%s %s at resource version %s reports %d serving and %d ready. Only %d gangs have every container ready",
				svc.Namespace, svc.Name, comp, svc.ResourceVersion, l.ServingReplicas, l.ReadyReplicas, runtimeReady[comp])
		}
	}
	return problems
}

func (r *roll) readyGroups(pods *corev1.PodList) (servingCounts, servingCounts) {
	groups := map[string][]*corev1.Pod{}
	for i := range pods.Items {
		p := &pods.Items[i]
		group := p.Labels[query.LabelPodGroup]
		groups[group] = append(groups[group], p)
	}
	ready, runtimeReady := servingCounts{}, servingCounts{}
	for _, members := range groups {
		comp := api.ComponentType(members[0].Labels[constants.OMEComponentLabel])
		if r.gangReady(members, corev1.ContainersReady) {
			runtimeReady[comp]++
		}
		if r.gangReady(members, corev1.PodReady) {
			ready[comp]++
		}
	}
	return ready, runtimeReady
}

func memberOf(p *corev1.Pod) string {
	return p.Labels[query.LabelRunner] + "/" + p.Labels[query.LabelPodOrdinal]
}

func expectedMember(p *corev1.Pod, width int) bool {
	label := p.Labels[query.LabelPodOrdinal]
	ordinal, err := strconv.Atoi(label)
	if err != nil || strconv.Itoa(ordinal) != label {
		return false
	}
	switch p.Labels[query.LabelRunner] {
	case "leader":
		return ordinal == 0
	case "worker":
		return ordinal >= 0 && ordinal < width-1
	default:
		return false
	}
}

func imageOf(p *corev1.Pod) string {
	for _, c := range p.Spec.Containers {
		if c.Name == constants.MainContainerName {
			return c.Image
		}
	}
	return ""
}

// Each expected member belongs to the same group and runs the same revision.
func completeGang(pods []*corev1.Pod, width int) bool {
	if len(pods) == 0 || len(pods) != width {
		return false
	}
	first := pods[0]
	_, hasSet := query.InstanceIncarnationFromLabels(first)
	if !hasSet || first.Labels[query.LabelRevisionHash] == "" || imageOf(first) == "" {
		return false
	}
	seen := map[string]bool{}
	uids := map[types.UID]bool{}
	for _, p := range pods {
		member := memberOf(p)
		if p.UID == "" || !expectedMember(p, width) || seen[member] || uids[p.UID] ||
			p.Labels[query.LabelInstanceIncarnation] != first.Labels[query.LabelInstanceIncarnation] ||
			p.Labels[query.LabelPodGroup] != first.Labels[query.LabelPodGroup] || p.Labels[constants.OMEComponentLabel] != first.Labels[constants.OMEComponentLabel] ||
			p.Labels[query.LabelRevisionHash] != first.Labels[query.LabelRevisionHash] || imageOf(p) != imageOf(first) {
			return false
		}
		seen[member] = true
		uids[p.UID] = true
	}
	return true
}

func (r *roll) gangReady(pods []*corev1.Pod, condition corev1.PodConditionType) bool {
	if len(pods) == 0 || !completeGang(pods, r.width(pods[0].Labels[constants.OMEComponentLabel])) {
		return false
	}
	for _, p := range pods {
		if p.Spec.NodeName == "" || p.Status.Phase != corev1.PodRunning || !util.HasCondition(p.Status.Conditions, condition, corev1.ConditionTrue) {
			return false
		}
	}
	return true
}

func (r *roll) gangs() map[string][]*corev1.Pod {
	groups := map[string][]*corev1.Pod{}
	for _, p := range r.pods {
		key := p.Labels[query.LabelPodGroup]
		groups[key] = append(groups[key], p)
	}
	return groups
}

func (r *roll) servingGang(members []*corev1.Pod) bool {
	if !r.gangReady(members, corev1.PodReady) {
		return false
	}
	for _, p := range members {
		if p.DeletionTimestamp != nil || !util.HasCondition(p.Status.Conditions, corev1.ContainersReady, corev1.ConditionTrue) ||
			!util.HasCondition(p.Status.Conditions, query.ServingConditionType, corev1.ConditionTrue) {
			return false
		}
	}
	return true
}

func (r *roll) finished(w target) bool {
	if r.service == nil || len(r.nodes) != r.prefillWidth*w.prefill+4*w.decode || len(r.pods) != len(r.nodes) {
		return false
	}
	counts := map[api.ComponentType]int{}
	for _, members := range r.gangs() {
		if !r.reachedVersion(members, w) {
			return false
		}
		side := api.ComponentType(members[0].Labels[constants.OMEComponentLabel])
		counts[side]++
	}
	for role, expected := range map[api.ComponentType]int{api.EngineComponent: w.prefill, api.DecoderComponent: w.decode} {
		l := r.service.Status.Components[role].Lifecycle
		if counts[role] != expected || l == nil || int(l.ServingReplicas) != expected || int(l.UpdatedReadyReplicas) != expected ||
			l.CurrentRevision == "" || l.CurrentRevision != l.UpdateRevision {
			return false
		}
	}
	run := r.service.Status.Rollout
	if !w.rolling {
		return run == nil || run.ActiveRun == nil
	}
	return completed(run, r.runID)
}

func (r *roll) reachedVersion(members []*corev1.Pod, w target) bool {
	p := members[0]
	side := api.ComponentType(p.Labels[constants.OMEComponentLabel])
	lifecycle := r.service.Status.Components[side].Lifecycle
	if lifecycle == nil || !query.RevisionFromName(lifecycle.UpdateRevision).Same(query.RevisionFromPod(p)) {
		return false
	}
	image := v1Image
	if w.rolling && !(w.decodeOnly && side == api.EngineComponent) {
		image = v2Image
	}
	if imageOf(p) != image || !r.servingGang(members) {
		return false
	}
	for _, m := range members {
		if old := r.original[m.Spec.NodeName]; w.rolling && w.decodeOnly && side == api.EngineComponent && (old == nil || old.UID != m.UID) {
			return false
		}
	}
	return true
}

func completed(run *api.RolloutStatus, id string) bool {
	return id != "" && run != nil && run.ActiveRun == nil && run.LastRun != nil &&
		run.LastRun.RunID == id && run.LastRun.Outcome == api.RolloutRunCompleted
}

func noRoom(p *corev1.Pod) string {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodScheduled && c.Status == corev1.ConditionFalse && c.Reason == corev1.PodReasonUnschedulable &&
			strings.Contains(c.Message, "no domain has room for gang "+p.Namespace+"/"+p.Labels[query.LabelPodGroup]+".") {
			return c.Message
		}
	}
	return ""
}

// Four unbound replacement pods and a prefill on the decoder’s old nodes
// identify a full-pool stall after all other gangs have settled.
func (r *roll) stranded(w target) string {
	if !w.rolling || !r.rolling() ||
		len(r.pods) != r.prefillWidth*w.prefill+4*w.decode || len(r.nodes) != len(r.pods)-4 || len(r.domains) != len(r.pods) {
		return ""
	}
	gang, reason := "", ""
	var prefillHasOldPods bool
	serving := map[api.ComponentType]int{api.EngineComponent: 0, api.DecoderComponent: 0}
	for group, members := range r.gangs() {
		if slices.ContainsFunc(members, func(p *corev1.Pod) bool { return p.DeletionTimestamp != nil }) {
			return ""
		}
		if r.servingGang(members) {
			role := api.ComponentType(members[0].Labels[constants.OMEComponentLabel])
			serving[role]++
			prefillHasOldPods = prefillHasOldPods || (role == api.EngineComponent && imageOf(members[0]) == v1Image)
			continue
		}
		if gang != "" {
			return ""
		}
		gang, reason = group, decoderRefusal(members)
	}
	if reason == "" || serving[api.EngineComponent] != w.prefill || serving[api.DecoderComponent] != w.decode-1 {
		return ""
	}
	for side, n := range serving {
		l := r.service.Status.Components[side].Lifecycle
		if l == nil || int(l.ServingReplicas) != n {
			return ""
		}
	}
	if prefillHasOldPods {
		hold := r.service.Status.Components[api.EngineComponent].Lifecycle.RolloutHold
		if hold == nil || hold.Gate != api.RolloutHoldGateRatio || !strings.Contains(hold.Reason, "waits for decoder batch") {
			return ""
		}
	}
	return r.splitRoom(gang, reason)
}

func decoderRefusal(members []*corev1.Pod) string {
	if !completeGang(members, 4) {
		return ""
	}
	var reason string
	for _, p := range members {
		if p.Spec.NodeName != "" || p.Status.Phase != corev1.PodPending || imageOf(p) != v2Image || p.Labels[constants.OMEComponentLabel] != string(api.DecoderComponent) {
			return ""
		}
		if msg := noRoom(p); msg != "" {
			reason = msg
		}
	}
	return reason
}

func (r *roll) splitRoom(group, reason string) string {
	holes := map[string]int{}
	taken := 0
	for node, domain := range r.domains {
		uid := r.nodes[node]
		if uid == types.UID("") {
			holes[domain]++
			continue
		}
		old := r.original[node]
		p := r.pods[uid]
		if old != nil && old.Labels[query.LabelPodGroup] == group && p.Labels[constants.OMEComponentLabel] == string(api.EngineComponent) && imageOf(p) == v2Image {
			taken++
		}
	}
	if taken != 2 || len(holes) != 2 {
		return ""
	}
	var rooms []string
	for domain, n := range holes {
		if n != 2 {
			return ""
		}
		rooms = append(rooms, domain+"="+strconv.Itoa(n))
	}
	slices.Sort(rooms)
	return fmt.Sprintf("%s. Free nodes %s. Two prefill pods occupy the decoder's old nodes", reason, strings.Join(rooms, ", "))
}
