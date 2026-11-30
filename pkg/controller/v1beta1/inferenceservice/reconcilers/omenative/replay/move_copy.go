package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

const moveCopyCreated = "member.moveCopyCreated"

// The replica has accepted a move on the version the source already runs.
// Its own status writer links the two rows before the copy's pods appear.
func applyMoveCopyCreated(ctx context.Context, d *driver, ev TimelineEvent) (string, error) {
	m, err := requireMember(d, ev)
	if err != nil {
		return "", err
	}
	if ev.Args.Index == nil || ev.Args.Replacement == nil || ev.Args.UID == "" {
		return "", fmt.Errorf("replay: %s needs a source index, a copy index and a request ID", ev.Key())
	}
	source := m.row(*ev.Args.Index)
	if source == nil || source.phase != v1beta1.OMENativeInstanceReady || source.running == nil || source.running != m.target {
		return "", fmt.Errorf("replay: %s needs a Ready source on the requested version", ev.Key())
	}
	copyIndex := *ev.Args.Replacement
	if m.row(copyIndex) != nil {
		return "", fmt.Errorf("replay: %s needs a free index for the copy", ev.Key())
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	if ev.Args.FromNode != "" {
		if err := d.checkRequestedCopy(ctx, ir, ev); err != nil {
			return "", err
		}
	}
	sourceIndex, version := source.index, source.running
	revision, err := d.revisionName(ctx, m, version)
	if err != nil {
		return "", err
	}
	input := types.ReconcileInput{Clock: d.clock}
	timeout := d.instanceReadyTimeout(ir)
	writeMove := func(row *rowState, peer int32, role status.MigrationRole) {
		state := types.InstanceStatus{Phase: v1beta1convert.InstancePhaseToWorkload(row.phase)}
		status.MigrationPinMutation(input, row.index, peer, role, ev.Args.UID, "", timeout).Mutate(&state)
		row.phase = v1beta1convert.InstancePhaseFromWorkload(state.Phase)
		row.move = v1beta1convert.InstanceOperationFromWorkload(state.Operation)
	}
	source.lastAtMove = d.opts.ObserveMoves != nil && m.lastIndexToRoll() == sourceIndex
	source.replacement = &copyIndex
	writeMove(source, copyIndex, status.MigrationRoleSource)
	copyRow := rowState{index: copyIndex, replaces: &sourceIndex}
	writeMove(&copyRow, sourceIndex, status.MigrationRoleSurge)
	m.rows = append(m.rows, copyRow)
	m.pods = append(m.pods, m.podSet(newUnreadyPod(copyIndex, 0, version, 0, ""))...)
	return fmt.Sprintf("component=%s source=%d copy=%d revision=%s", m.component, sourceIndex, copyIndex, revision), nil
}

// The replica waits for the copy's published availability and its route before removing the source.
func (d *driver) checkMoveCopy(ctx context.Context, m *member, source rowState) error {
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	rows, _, err := irstatus.DecodeStatus(&ir.Status, uint64(ir.Status.Replicas))
	if err != nil {
		return err
	}
	index := *source.replacement
	available := slices.ContainsFunc(rows, func(row v1beta1.OMENativeInstanceStatus) bool {
		if row.Index != index || row.AvailablePodCount != row.PodCount || !m.meetsCount(row.PodCount, row.AvailablePodCount) {
			return false
		}
		replacement := v1beta1convert.InstanceStatusToWorkload(row)
		return status.MigrationSurgeOwnsPromotion(&replacement, source.move.RequestUUID, source.index)
	})
	if !available {
		return fmt.Errorf("replay: %s Instance %d waits for the replica to report copy %d available", m.component, source.index, index)
	}
	return d.checkMoveCopyPods(ctx, m, index, source.running, ir.Spec.MinReadySeconds)
}

func (d *driver) checkMoveCopyPods(ctx context.Context, m *member, index int32, version *memberVersion, minReadySeconds int32) error {
	key := d.workloadKey(m.component)
	pods, err := query.LiveListPodsForInstance(ctx, d.cluster.cli, key.Namespace, key.OwnerName, key.Component, index)
	if err != nil {
		return err
	}
	hash, err := d.revisionHash(ctx, m, version)
	if err != nil {
		return err
	}
	service := query.PerRevisionServiceName(key.OwnerName, key.Component, hash)
	var ready int32
	for _, pod := range pods {
		available, _ := podreadiness.IsPodAvailable(pod, minReadySeconds, d.clock.Now())
		if !available || pod.DeletionTimestamp != nil || query.RevisionFromPod(pod).Hash() != hash {
			continue
		}
		if query.RoutedRunner(pod) {
			listed, err := drain.IsPodInRotation(ctx, d.cluster.cli, key.Namespace, service, pod)
			if err != nil {
				return err
			}
			if !listed {
				return fmt.Errorf("replay: %s waits for the published endpoint of %s", service, pod.Name)
			}
		}
		ready++
	}
	if ready != int32(len(pods)) || !m.meetsCount(int32(len(pods)), ready) {
		return fmt.Errorf("replay: %s waits for every pod of copy %d to be available", m.component, index)
	}
	return nil
}

// The replica must consume the request and choose the reported copy before the service can observe it.
func (d *driver) checkRequestedCopy(ctx context.Context, ir *v1beta1.InferenceReplica, event TimelineEvent) error {
	cl, err := d.consultClient(ctx)
	if err != nil {
		return err
	}
	parent := &v1beta1.InferenceService{}
	if err := cl.Get(ctx, d.isvcKey(), parent); err != nil {
		return err
	}
	args := event.Args
	request := audit.MigrationRequest{SchemaVersion: audit.SchemaV1, Component: args.Component, Instance: *args.Index, FromNode: args.FromNode}
	raw, err := json.Marshal(request)
	if err != nil {
		return err
	}
	if parent.Annotations == nil {
		parent.Annotations = map[string]string{}
	}
	key := audit.MigrationRequestAnnotationPrefix + args.UID
	parent.Annotations[key] = string(raw)
	if err := cl.Update(ctx, parent); err != nil {
		return err
	}
	pass, err := d.runReplicaPass(ctx, ir, cl, nil)
	if err != nil {
		return err
	}
	if err := cl.Get(ctx, d.isvcKey(), parent); err != nil {
		return err
	}
	if _, exists := parent.Annotations[key]; exists {
		return fmt.Errorf("replay: the replica did not consume the move for %s instance %d", args.Component, *args.Index)
	}
	for _, move := range pass.status.Migrations {
		if move.RequestUUID == args.UID && move.SourceInstance == *args.Index && move.FromNode == args.FromNode && move.SurgeInstance != nil && *move.SurgeInstance == *args.Replacement {
			return nil
		}
	}
	return fmt.Errorf("replay: the replica did not start the requested copy of %s instance %d at index %d: %+v", args.Component, *args.Index, *args.Replacement, pass.status.Migrations)
}

// MoveObservation follows the two rows owned by one request and the source pod that received it.
type MoveObservation struct {
	Component                                    v1beta1.ComponentType
	Source, Copy                                 int32
	Request                                      string
	SourceUID                                    k8stypes.UID
	SourceStopped, SourceDeleting, SourceOverdue bool
	CopyServing                                  bool
	LastAtRequest                                bool
}

// A request for the last Instance selects the highest Ready group still entirely on its starting revision.
func (m *member) lastIndexToRoll() int32 {
	if len(m.versions) == 0 {
		return -1
	}
	type group struct{ newer, unready bool }
	groups := map[int32]group{}
	for _, pod := range m.pods {
		if pod.terminating || pod.failedUID != "" {
			continue
		}
		g := groups[pod.index]
		g.newer = g.newer || pod.version != m.versions[0]
		g.unready = g.unready || !pod.podReady()
		groups[pod.index] = g
	}
	all, starting, ready := int32(-1), int32(-1), int32(-1)
	for index, g := range groups {
		all = max(all, index)
		if !g.newer {
			starting = max(starting, index)
			if !g.unready {
				ready = max(ready, index)
			}
		}
	}
	if ready >= 0 {
		return ready
	}
	if starting >= 0 {
		return starting
	}
	return all
}

// MovePod identifies a live pod that a fault can reach while a copy starts or its source leaves.
type MovePod struct {
	Component                  v1beta1.ComponentType
	Index                      int32
	UID                        k8stypes.UID
	Worker, OnStartingRevision bool
}

func (d *driver) movePods(m *member, byName map[string]*corev1.Pod) []MovePod {
	var pods []MovePod
	for _, p := range m.pods {
		pod := byName[d.podName(m.component, p)]
		revision := m.revisions[p.version]
		if p.terminating || pod == nil || pod.UID == "" || pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) ||
			revision == nil || p.replaces(pod, query.RevisionOf(revision).Hash()) {
			continue
		}
		pods = append(pods, MovePod{Component: m.component, Index: p.index, UID: pod.UID,
			Worker: p.role == types.RunnerWorker, OnStartingRevision: len(m.versions) > 0 && p.version == m.versions[0]})
	}
	return pods
}

func (d *driver) observeMoves(ctx context.Context) error {
	var moves []MoveObservation
	var pods []MovePod
	for _, c := range d.components() {
		m := d.members[c]
		key := d.workloadKey(c)
		live, err := query.LiveListPodsForComponent(ctx, d.cluster.cli, key.Namespace, key.OwnerName, key.Component)
		if err != nil {
			return err
		}
		byName := query.IndexPodsByName(live)
		pods = append(pods, d.movePods(m, byName)...)
		for _, source := range m.rows {
			if source.replacement == nil || source.move == nil {
				continue
			}
			copyRow := m.row(*source.replacement)
			if copyRow == nil || copyRow.move == nil || copyRow.move.RequestUUID != source.move.RequestUUID ||
				copyRow.replaces == nil || *copyRow.replaces != source.index {
				continue
			}
			move, err := d.observeMovePair(ctx, m, source, copyRow.index, byName)
			if err != nil {
				return err
			}
			if move.SourceUID != "" {
				moves = append(moves, move)
			}
		}
	}
	d.opts.ObserveMoves(moves, pods)
	return nil
}

func (d *driver) observeMovePair(ctx context.Context, m *member, source rowState, copyIndex int32, byName map[string]*corev1.Pod) (MoveObservation, error) {
	key := d.workloadKey(m.component)
	revision := m.revisions[source.running]
	if revision == nil {
		return MoveObservation{}, nil
	}
	hash := query.RevisionHashFromControllerRevisionName(revision.Name)
	now := d.clock.Now()
	move := MoveObservation{Component: m.component, Source: source.index, Copy: copyIndex, Request: source.move.RequestUUID,
		SourceDeleting: true, SourceOverdue: true, LastAtRequest: source.lastAtMove}
	var count, ready int32
	for _, p := range m.pods {
		if p.version != source.running {
			continue
		}
		pod := byName[d.podName(m.component, p)]
		switch p.index {
		case source.index:
			move.readSource(p, pod, hash, now)
		case copyIndex:
			count++
			serves, err := d.copyPodServes(ctx, key, p, pod, hash)
			if err != nil {
				return MoveObservation{}, err
			}
			if serves {
				ready++
			}
		}
	}
	if count == 0 {
		return MoveObservation{}, nil
	}
	move.CopyServing = count == ready && m.meetsCount(count, ready)
	return move, nil
}

// A kubelet report and the endpoint that admits traffic can arrive on different passes.
func (d *driver) copyPodServes(ctx context.Context, key types.Key, p podState, pod *corev1.Pod, hash string) (bool, error) {
	if !p.podReady() || p.terminating || pod == nil || p.replaces(pod, hash) ||
		pod.DeletionTimestamp != nil || query.IsTerminalPod(pod) || !podreadiness.IsPodReady(pod) {
		return false, nil
	}
	if !query.RoutedRunner(pod) {
		return true, nil
	}
	service := query.PerRevisionServiceName(key.OwnerName, key.Component, hash)
	return drain.IsPodInRotation(ctx, d.cluster.cli, key.Namespace, service, pod)
}

func (move *MoveObservation) readSource(p podState, pod *corev1.Pod, hash string, now time.Time) {
	if pod == nil || query.IsTerminalPod(pod) || p.replaces(pod, hash) {
		move.SourceOverdue = false
		return
	}
	if p.role != types.RunnerWorker {
		move.SourceUID, move.SourceStopped = pod.UID, p.kubeletStopped
	}
	move.SourceDeleting = move.SourceDeleting && (p.draining || p.terminating)
	move.SourceOverdue = move.SourceOverdue && p.terminating && pod.DeletionTimestamp != nil && now.After(pod.DeletionTimestamp.Time)
}
