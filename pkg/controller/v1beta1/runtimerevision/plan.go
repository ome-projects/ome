// Package runtimerevision houses the GC loop that keeps the OME-managed
// ControllerRevisions in the OME namespace bounded.
//
// Each reconcile applies the following rules.
//
//  1. Group OME-owned revisions by source runtime
//     (label ome.io/runtime-of).
//  2. Per group, the N most recent (by creation timestamp) are kept.
//  3. Revisions referenced by ANY ISVC (spec.runtime.revision or
//     status.pinnedRevisionName) are also kept, regardless of position.
//     Clear any deletion annotation on a kept revision.
//  4. For each remaining revision, read ome.io/gc-eligible-since.
//     Set a missing or unreadable timestamp to start the grace period.
//     Delete the revision when that period ends.
//
// The algorithm is a pure function over (revisions, referencedNames,
// now, retention, grace) so it's exhaustively unit-testable; the
// controller wraps it with the apiserver IO.
package runtimerevision

import (
	"sort"
	"time"

	appsv1 "k8s.io/api/apps/v1"
)

// Action describes what the controller should do with one revision
// after the plan computation.
type Action int

const (
	// Keep: revision belongs in the retain set. The controller should
	// clear any gc-eligible-since annotation that's present (the
	// revision moved back into the keep set after being marked).
	Keep Action = iota
	// Mark: unreferenced + over retention + no annotation yet. The
	// controller sets gc-eligible-since=now.
	Mark
	// Wait: unreferenced + over retention + annotated, but grace
	// period not yet elapsed. The controller does nothing.
	Wait
	// Delete: unreferenced + over retention + annotated + grace
	// elapsed. The controller removes the revision.
	Delete
)

// Decision is the per-revision result of plan computation.
type Decision struct {
	Revision *appsv1.ControllerRevision
	Action   Action
	// HadAnnotation tells the controller whether a kept revision needs
	// its deletion annotation cleared.
	HadAnnotation bool
}

// Plan computes cleanup decisions without changing the revisions. Services can name
// a revision in either their runtime specification or their recorded status.
func Plan(
	revisions []appsv1.ControllerRevision,
	referencedNames map[string]bool,
	now time.Time,
	retentionPerRuntime int,
	gracePeriod time.Duration,
	deletionTimeKey string,
) []Decision {
	decisions := make([]Decision, 0, len(revisions))
	for _, history := range groupRevisionsByRuntime(revisions) {
		sortNewestFirst(history)
		for position, revision := range history {
			keep := keepRevision(position, retentionPerRuntime, referencedNames[revision.Name])
			decisions = append(decisions, decisionForRevision(revision, keep, deletionTimeKey, now, gracePeriod))
		}
	}
	return decisions
}

// groupRevisionsByRuntime gives each source runtime name its own history limit.
func groupRevisionsByRuntime(revisions []appsv1.ControllerRevision) map[string][]*appsv1.ControllerRevision {
	byRuntime := make(map[string][]*appsv1.ControllerRevision)
	for i := range revisions {
		name := revisions[i].Labels["ome.io/runtime-of"]
		byRuntime[name] = append(byRuntime[name], &revisions[i])
	}
	return byRuntime
}

// sortNewestFirst keeps the input order when two revisions have the same creation time.
func sortNewestFirst(history []*appsv1.ControllerRevision) {
	sort.SliceStable(history, func(i, j int) bool {
		return history[i].CreationTimestamp.After(history[j].CreationTimestamp.Time)
	})
}

// keepRevision retains recent history and any older revision a service still names.
func keepRevision(position, limit int, referenced bool) bool {
	return position < limit || referenced
}

// decisionForRevision reports an existing annotation even for kept revisions so the controller can clear it.
func decisionForRevision(revision *appsv1.ControllerRevision, keep bool, annotationKey string, now time.Time, gracePeriod time.Duration) Decision {
	timestamp, annotated := revision.Annotations[annotationKey]
	decision := Decision{Revision: revision, HadAnnotation: annotated}
	switch {
	case keep:
		decision.Action = Keep
	case !annotated:
		decision.Action = Mark
	default:
		decision.Action = actionForMarkedRevision(timestamp, now, gracePeriod)
	}
	return decision
}

// actionForMarkedRevision starts the grace period again if its timestamp is unreadable.
// A valid timestamp allows deletion as soon as the grace period ends.
func actionForMarkedRevision(timestamp string, now time.Time, gracePeriod time.Duration) Action {
	since, err := time.Parse(time.RFC3339, timestamp)
	if err != nil {
		return Mark
	}
	if now.Sub(since) >= gracePeriod {
		return Delete
	}
	return Wait
}
