package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	corev1 "k8s.io/api/core/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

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

// A copy starts on the source's version. A move from a named node also needs the replica's approval.
func applyMoveCopyCreated(ctx context.Context, d *driver, event TimelineEvent) (string, error) {
	m, err := requireMember(d, event)
	if err != nil {
		return "", err
	}
	source, err := m.sourceForMoveCopy(event)
	if err != nil {
		return "", err
	}
	copyIndex := *event.Args.Replacement
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return "", err
	}
	if event.Args.FromNode != "" {
		if err := d.checkRequestedCopy(ctx, ir, event); err != nil {
			return "", err
		}
	}
	return d.stageMoveCopy(ctx, m, source, copyIndex, event.Args.UID, ir)
}

// A move names a Ready source running the requested version and a free index for its copy.
func (member *member) sourceForMoveCopy(event TimelineEvent) (*rowState, error) {
	if event.Args.Index == nil || event.Args.Replacement == nil || event.Args.UID == "" {
		return nil, fmt.Errorf("replay: %s needs a source index, a copy index and a request ID", event.Key())
	}
	source := member.row(*event.Args.Index)
	if !source.readyOnVersion(member.target) {
		return nil, fmt.Errorf("replay: %s needs a Ready source on the requested version", event.Key())
	}
	if member.row(*event.Args.Replacement) != nil {
		return nil, fmt.Errorf("replay: %s needs a free index for the copy", event.Key())
	}
	return source, nil
}

// A Ready row must identify the running version before a move can copy it.
func (row *rowState) readyOnVersion(version *memberVersion) bool {
	return row != nil && row.phase == v1beta1.OMENativeInstanceReady && row.running != nil && row.running == version
}

// Both rows name the same request and point to each other before the copy's pods appear.
func (replay *driver) stageMoveCopy(callContext context.Context, member *member, source *rowState, copyIndex int32, request string, ir *v1beta1.InferenceReplica) (string, error) {
	sourceIndex, version := source.index, source.running
	revision, revisionError := replay.revisionName(callContext, member, version)
	if revisionError != nil {
		return "", revisionError
	}
	input := types.ReconcileInput{Clock: replay.clock}
	timeout := replay.instanceReadyTimeout(ir)
	writeMove := func(row *rowState, peer int32, role status.MigrationRole) {
		state := types.InstanceStatus{Phase: v1beta1convert.InstancePhaseToWorkload(row.phase)}
		status.MigrationPinMutation(input, row.index, peer, role, request, "", timeout).Mutate(&state)
		row.phase = v1beta1convert.InstancePhaseFromWorkload(state.Phase)
		row.move = v1beta1convert.InstanceOperationFromWorkload(state.Operation)
	}
	source.lastAtMove = replay.opts.ObserveMoves != nil && member.lastIndexToRoll() == sourceIndex
	source.replacement = &copyIndex
	writeMove(source, copyIndex, status.MigrationRoleSource)
	copyRow := rowState{index: copyIndex, replaces: &sourceIndex}
	writeMove(&copyRow, sourceIndex, status.MigrationRoleSurge)
	member.rows = append(member.rows, copyRow)
	member.pods = append(member.pods, member.podSet(newUnreadyPod(copyIndex, 0, version, 0, ""))...)
	return fmt.Sprintf("component=%s source=%d copy=%d revision=%s", member.component, sourceIndex, copyIndex, revision), nil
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
		if !availableOnMoveRevision(pod, hash, minReadySeconds, d.clock.Now()) {
			continue
		}
		if err := d.checkMoveEndpoint(ctx, key.Namespace, service, pod); err != nil {
			return err
		}
		ready++
	}
	if ready != int32(len(pods)) || !m.meetsCount(int32(len(pods)), ready) {
		return fmt.Errorf("replay: %s waits for every pod of copy %d to be available", m.component, index)
	}
	return nil
}

// Only a pod still on the source version and ready for the required interval can serve the copy.
func availableOnMoveRevision(pod *corev1.Pod, hash string, minReadySeconds int32, now time.Time) bool {
	available, _ := podreadiness.IsPodAvailable(pod, minReadySeconds, now)
	return available && pod.DeletionTimestamp == nil && query.RevisionFromPod(pod).Hash() == hash
}

// The service must list each runner that receives traffic before the source can leave.
func (replay *driver) checkMoveEndpoint(callContext context.Context, namespace, service string, pod *corev1.Pod) error {
	if !query.RoutedRunner(pod) {
		return nil
	}
	listed, readError := drain.IsPodInRotation(callContext, replay.cluster.cli, namespace, service, pod)
	if readError != nil {
		return readError
	}
	if !listed {
		return fmt.Errorf("replay: %s waits for the published endpoint of %s", service, pod.Name)
	}
	return nil
}

// The replica must consume the request and choose the reported copy before the service can observe it.
func (d *driver) checkRequestedCopy(ctx context.Context, ir *v1beta1.InferenceReplica, event TimelineEvent) error {
	requestClient, err := d.consultClient(ctx)
	if err != nil {
		return err
	}
	parent := &v1beta1.InferenceService{}
	if err := requestClient.Get(ctx, d.isvcKey(), parent); err != nil {
		return err
	}
	arguments := event.Args
	key := audit.MigrationRequestAnnotationPrefix + arguments.UID
	if err := writeMoveRequest(ctx, requestClient, parent, key, arguments); err != nil {
		return err
	}
	pass, err := d.runReplicaPass(ctx, ir, requestClient, nil)
	if err != nil {
		return err
	}
	if err := requestClient.Get(ctx, d.isvcKey(), parent); err != nil {
		return err
	}
	if _, exists := parent.Annotations[key]; exists {
		return fmt.Errorf("replay: the replica did not consume the move for %s instance %d", arguments.Component, *arguments.Index)
	}
	return checkReportedCopy(arguments, pass.status.Migrations)
}

// Each request has its own annotation so the replica can consume it independently.
func writeMoveRequest(callContext context.Context, requestClient client.Client, parent *v1beta1.InferenceService, key string, arguments EventArgs) error {
	request := audit.MigrationRequest{SchemaVersion: audit.SchemaV1, Component: arguments.Component, Instance: *arguments.Index, FromNode: arguments.FromNode}
	raw, encodeError := json.Marshal(request)
	if encodeError != nil {
		return encodeError
	}
	if parent.Annotations == nil {
		parent.Annotations = map[string]string{}
	}
	parent.Annotations[key] = string(raw)
	return requestClient.Update(callContext, parent)
}

// One reported move must match the request, its source node and both instance indexes.
func checkReportedCopy(arguments EventArgs, moves []v1beta1.MigrationStatus) error {
	for _, move := range moves {
		if move.RequestUUID != arguments.UID || move.SourceInstance != *arguments.Index || move.FromNode != arguments.FromNode {
			continue
		}
		if move.SurgeInstance != nil && *move.SurgeInstance == *arguments.Replacement {
			return nil
		}
	}
	return fmt.Errorf("replay: the replica did not start the requested copy of %s instance %d at index %d: %+v", arguments.Component, *arguments.Index, *arguments.Replacement, moves)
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

// Prefer a ready group on its starting version, then any starting group, then any live group.
// The highest index wins within each group of candidates.
func (m *member) lastIndexToRoll() int32 {
	if len(m.versions) == 0 {
		return -1
	}
	other, starting, ready := int32(-1), int32(-1), int32(-1)
	for index, group := range m.liveMoveGroups(m.versions[0]) {
		switch {
		case group.hasOtherVersion:
			other = max(other, index)
		case group.hasUnreadyPod:
			starting = max(starting, index)
		default:
			ready = max(ready, index)
		}
	}
	if ready >= 0 {
		return ready
	}
	if starting >= 0 {
		return starting
	}
	return other
}

type movePodGroup struct {
	hasOtherVersion bool
	hasUnreadyPod   bool
}

// Every live pod at the index contributes its version and readiness to the group.
func (member *member) liveMoveGroups(start *memberVersion) map[int32]movePodGroup {
	groups := map[int32]movePodGroup{}
	for _, pod := range member.pods {
		if pod.terminating || pod.failedUID != "" {
			continue
		}
		group := groups[pod.index]
		group.hasOtherVersion = group.hasOtherVersion || pod.version != start
		group.hasUnreadyPod = group.hasUnreadyPod || !pod.podReady()
		groups[pod.index] = group
	}
	return groups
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

// The observer receives the moves and live pods after every component has been read.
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
		moves, err = d.appendMemberMoves(ctx, moves, m, byName)
		if err != nil {
			return err
		}
	}
	d.opts.ObserveMoves(moves, pods)
	return nil
}

// Linked pairs with a live source pod are reported in source row order.
func (replay *driver) appendMemberMoves(callContext context.Context, moves []MoveObservation, member *member, byName map[string]*corev1.Pod) ([]MoveObservation, error) {
	for _, source := range member.rows {
		copyRow := member.linkedMoveCopy(source)
		if copyRow == nil {
			continue
		}
		move, readError := replay.observeMovePair(callContext, member, source, copyRow.index, byName)
		if readError != nil {
			return nil, readError
		}
		if move.SourceUID != "" {
			moves = append(moves, move)
		}
	}
	return moves, nil
}

// Both rows must name the same request and point to each other.
func (member *member) linkedMoveCopy(source rowState) *rowState {
	if source.replacement == nil || source.move == nil {
		return nil
	}
	copyRow := member.row(*source.replacement)
	if copyRow == nil || copyRow.move == nil || copyRow.move.RequestUUID != source.move.RequestUUID {
		return nil
	}
	if copyRow.replaces == nil || *copyRow.replaces != source.index {
		return nil
	}
	return copyRow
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
