package ops

import (
	"context"
	"fmt"
	"slices"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/status"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// The destination records the next version first. The source keeps the version to
// remove until all its pods are gone, so a manager restart resumes the same retry.
func (m *migrationPass) retryUnreadyDestination(ctx context.Context) (bool, error) {
	if m.record.Phase != workload.MigrationPhaseSurgePending ||
		!status.MigrationSourceOwnsRemoval(m.source, m.requestUUID, m.surgeIdx) ||
		!status.MigrationSurgeOwnsPromotion(m.surge, m.requestUUID, m.sourceIdx) {
		return false, nil
	}
	destination := m.surge.Operation.TargetRevision
	if destination == "" {
		destination = m.source.RunningRevision
	}
	if destination != m.replacementRevisionName() {
		return true, m.finishDestinationRetry(ctx, destination)
	}
	if m.target == nil || m.target.Name == destination ||
		!m.destinationFailedReadiness() || !m.rollAdmitsMoveRevision() {
		return false, nil
	}
	payload, err := revision.PayloadFromControllerRevision(m.target)
	if err != nil {
		return false, err
	}
	if payload == nil || payload.PodSpec == nil {
		return false, nil
	}
	requiresSource, err := m.templateRequiresSource(ctx, payload.PodSpec, payload.WorkerPodSpec)
	if err != nil || requiresSource {
		return false, err
	}
	next := m.target.Name
	if next == m.source.RunningRevision {
		next = ""
	}
	return true, status.SetMigrationRevision(ctx, m.input, m.surge, m.source, next)
}

// A retry can wait on the cached nodes. Before choosing a new version, it checks the live nodes.
func (m *migrationPass) templateRequiresSource(ctx context.Context, podSpec, workerPodSpec *corev1.PodSpec) (bool, error) {
	tmpl := podTemplate{podSpec: podSpec, workerPodSpec: workerPodSpec}
	if m.deps.APIReader != nil {
		if requires, err := m.placementRequiresSource(ctx, tmpl, m.deps.Client); err != nil || requires {
			return requires, err
		}
	}
	return m.placementRequiresSource(ctx, tmpl, m.deps.Reader())
}

func (m *migrationPass) ownsDestinationPods() bool {
	if !existingPodsMatchRevision(m.surgePods, query.RevisionFromName(m.replacementRevisionName())) {
		return false
	}
	for _, pod := range m.surgePods {
		if !metav1.IsControlledBy(pod, m.input.OwnerObject) {
			return false
		}
	}
	return true
}

func (m *migrationPass) finishDestinationRetry(ctx context.Context, next string) error {
	if len(m.surgePods) == 0 {
		return status.SetMigrationRevision(ctx, m.input, m.source, m.surge, m.surge.Operation.TargetRevision)
	}
	if !m.ownsDestinationPods() {
		return nil
	}
	if slices.ContainsFunc(m.surgePods, podHasServingCondition) {
		return status.SetMigrationRevision(ctx, m.input, m.surge, m.source, m.source.Operation.TargetRevision)
	}
	msg := fmt.Sprintf("destination failed readiness on revision %s, retrying on %s", m.replacementRevisionName(), next)
	if _, err := recordMigrationWait(ctx, m.input, m.record, msg); err != nil {
		return err
	}
	key, cache := m.input.Key, m.deps.ExpectationsCache()
	if !cache.Satisfied(key.Namespace, key.OwnerName, key.Component, m.surgeIdx) {
		return nil
	}
	for _, pod := range m.surgePods {
		if pod.DeletionTimestamp != nil {
			continue
		}
		opts := append(abandonedReplacementDeleteOptions(m.input, pod), client.Preconditions{UID: &pod.UID, ResourceVersion: &pod.ResourceVersion})
		cache.ExpectDeletes(key.Namespace, key.OwnerName, key.Component, m.surgeIdx, 1)
		if err := m.deps.Client.Delete(ctx, pod, opts...); err != nil {
			cache.ObservedDelete(key.Namespace, key.OwnerName, key.Component, m.surgeIdx)
			if apierrors.IsNotFound(err) || apierrors.IsConflict(err) {
				return nil
			}
			return fmt.Errorf("delete failed move destination %s/%s: %w", pod.Namespace, pod.Name, err)
		}
	}
	return nil
}
