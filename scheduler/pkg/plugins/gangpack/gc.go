package gangpack

import (
	"context"
	"time"

	v1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/tools/cache"
	"k8s.io/kube-scheduler/framework"
)

// gangPodLister reads the live gang pods: the set of gang keys
// (namespace/podgroup) that still have at least one live pod, and the live
// members of one gang. An interface so the GC and the member planning are
// unit-testable without an informer.
type gangPodLister interface {
	liveGangKeys() (map[string]bool, error)
	gangPods(namespace, name string) ([]*v1.Pod, error)
}

// runAssignmentGC checks assignments against the pod and PodGroup caches until the scheduler stops.
func (g *GangPack) runAssignmentGC(ctx context.Context) {
	if g.podLister == nil || g.gcInterval <= 0 {
		return
	}
	t := time.NewTicker(g.gcInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			g.gcAssignments()
		}
	}
}

// gcAssignments releases assignments whose gangs are gone. Scheduling callbacks
// manage live reservations. The scheduler's node snapshot is valid only during a cycle.
func (g *GangPack) gcAssignments() {
	live, err := g.podLister.liveGangKeys()
	if err != nil {
		return
	}
	g.pruneTemplatesIncomplete()
	g.releaseExpiredHolds()
	for group, owner := range g.assignments.Owners() {
		gang := gangInfo{key: group, uid: owner}
		if assignment := g.assignmentToRelease(gang, live[group]); assignment != nil {
			g.releaseGoneGangAssignment(assignment)
		}
	}
}

// A PodGroup keeps its completed gang's domain between sets of pods. An unfinished
// attempt must give up its reservation and waiting pods when its last live pod leaves.
func (g *GangPack) assignmentToRelease(gang gangInfo, hasLivePods bool) *assignmentState {
	if hasLivePods {
		if g.podGroupOwnsAssignment(gang, true) {
			return nil
		}
		return g.assignmentForOwner(gang)
	}
	assignment := g.assignmentForOwner(gang)
	if assignment != nil && g.assignments.Committed(gang.key, assignment.commitment) &&
		g.podGroupOwnsAssignment(gang, false) && !g.hasWaitingAttempt(gang.key, assignment.commitment) {
		g.assignments.EndCompletedHold(gang.key, assignment.commitment)
		return nil
	}
	return assignment
}

// When the owner cannot be identified, only live pods can keep the assignment.
func (g *GangPack) podGroupOwnsAssignment(gang gangInfo, hasLivePods bool) bool {
	if gang.uid == "" || g.pgReader == nil {
		return hasLivePods
	}
	namespace, name, ok := splitGangKey(gang.key)
	if !ok {
		return hasLivePods
	}
	facts, found := g.pgReader.get(namespace, name)
	return found && facts.uid == gang.uid
}

// assignmentForOwner returns the current attempt if the same PodGroup still owns
// the assignment. A scheduling callback can replace it during the PodGroup lookup.
func (g *GangPack) assignmentForOwner(gang gangInfo) *assignmentState {
	domain, token, found, ownerMatch := g.assignments.GetOwnedBy(gang.key, gang.uid)
	if !found || !ownerMatch {
		return nil
	}
	return &assignmentState{
		domain: domain.Name, topologyKey: domain.TopologyKey,
		gang: gang, commitment: token,
	}
}

// releaseGoneGangAssignment clears the owner's failed domains only when it releases
// this attempt. Another scheduling callback may have already replaced the assignment.
func (g *GangPack) releaseGoneGangAssignment(assignment *assignmentState) {
	if released, _ := g.releaseAttempt(assignment, nil, false); released {
		g.clearFailedDomains(assignment.gang)
	}
}

// informerPodLister is the live gangPodLister, backed by the scheduler's shared
// pod informer cache and filtered to pods that carry the pod-group label.
type informerPodLister struct {
	list      func() ([]*v1.Pod, error)
	listGroup func(namespace, name string) ([]*v1.Pod, error)
}

var _ gangPodLister = &informerPodLister{}

func (l *informerPodLister) liveGangKeys() (map[string]bool, error) {
	pods, err := l.list()
	if err != nil {
		return nil, err
	}
	keys := make(map[string]bool, len(pods))
	for _, p := range pods {
		if activeGangPod(p) {
			if ns, name, ok := podGroupNameOf(p); ok {
				keys[ns+"/"+name] = true
			}
		}
	}
	return keys, nil
}

func (l *informerPodLister) gangPods(namespace, name string) ([]*v1.Pod, error) {
	var (
		pods []*v1.Pod
		err  error
	)
	if l.listGroup != nil {
		pods, err = l.listGroup(namespace, name)
	} else {
		pods, err = l.list()
	}
	if err != nil {
		return nil, err
	}
	out := make([]*v1.Pod, 0, len(pods))
	for _, pod := range pods {
		ns, pg, ok := podGroupNameOf(pod)
		if ok && ns == namespace && pg == name && activeGangPod(pod) {
			out = append(out, pod)
		}
	}
	return out, nil
}

func activeGangPod(pod *v1.Pod) bool {
	return pod != nil && pod.DeletionTimestamp == nil && pod.Status.Phase != v1.PodSucceeded && pod.Status.Phase != v1.PodFailed
}

// newInformerPodLister builds a gang-pod lister from the scheduler's shared
// informer factory, selecting only pods that carry the pod-group label.
func newInformerPodLister(h framework.Handle) (*informerPodLister, error) {
	const gangKeyIndex = Name + "/pod-group"
	pods := h.SharedInformerFactory().Core().V1().Pods()
	informer := pods.Informer()
	if _, exists := informer.GetIndexer().GetIndexers()[gangKeyIndex]; !exists {
		if err := informer.AddIndexers(cache.Indexers{gangKeyIndex: func(obj interface{}) ([]string, error) {
			pod, ok := obj.(*v1.Pod)
			if !ok {
				return nil, nil
			}
			namespace, name, ok := podGroupNameOf(pod)
			if !ok {
				return nil, nil
			}
			return []string{namespace + "/" + name}, nil
		}}); err != nil {
			return nil, err
		}
	}
	lister := pods.Lister()
	req, _ := labels.NewRequirement(podGroupLabel, selection.Exists, nil)
	sel := labels.NewSelector().Add(*req)
	return &informerPodLister{
		list: func() ([]*v1.Pod, error) { return lister.List(sel) },
		listGroup: func(namespace, name string) ([]*v1.Pod, error) {
			objects, err := informer.GetIndexer().ByIndex(gangKeyIndex, namespace+"/"+name)
			if err != nil {
				return nil, err
			}
			out := make([]*v1.Pod, 0, len(objects))
			for _, object := range objects {
				if pod, ok := object.(*v1.Pod); ok {
					out = append(out, pod)
				}
			}
			return out, nil
		},
	}, nil
}
