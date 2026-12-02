package canary

import (
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/rollout"
)

// The rolled-out revision fields of a canary-owned Component are the
// executor's to publish: coordination's pod-proportional writer leaves every
// member of a canary group alone, so the canary decides when a member's
// target has reached Ready and when a revision has come to own the member's
// traffic, and writes the fields through the boundary coordination uses for
// the Components it owns. The revision pair is the one the traffic writer
// programs, so the fields and the traffic targets name the same revisions.

// publishReadyRevisions records, for every member whose target revision has
// Ready capacity, that revision as the member's LatestReadyRevision. It runs
// ahead of the capacity gate, so the field leads LatestRolledoutRevision
// while the canary is in flight.
func publishReadyRevisions(in ReconcileInputs) {
	if readyCanaryCapacity(in) > 0 {
		setLatestReady(in.ISVC, in.Component, in.CanaryRevisionHash)
	}
	for c, m := range in.Secondaries {
		if m.ReadyCanaryCapacity > 0 {
			setLatestReady(in.ISVC, c, m.CanaryRevisionHash)
		}
	}
}

// recordPromotedRevisions publishes a completed promotion on every member:
// its target now fully owns its traffic, and the stable revision the canary
// shifted traffic from is the one it replaced. A member whose target is
// its stable revision was not bumped and records that revision without
// demoting it.
func recordPromotedRevisions(in ReconcileInputs, stableHash string) {
	recordRolledOut(in.ISVC, in.Component, in.CanaryRevisionHash, stableHash)
	for c, m := range in.Secondaries {
		recordRolledOut(in.ISVC, c, m.CanaryRevisionHash, m.StableRevisionHash)
	}
}

// RecordFinishedCutover saves each member's promoted revision in the status write that closes its run.
func RecordFinishedCutover(isvc *v1beta1.InferenceService, run *v1beta1.RolloutRun) {
	if run == nil {
		return
	}
	for i := range run.Plan.Groups {
		group := &run.Plan.Groups[i].Group
		if group.Canary == nil || rollout.CanaryStatusFor(&isvc.Status, primaryComponentOf(group)) == nil {
			continue
		}
		for _, component := range group.Components {
			target, ok := runTarget(run.TargetRevisions, component)
			if ok {
				recordRolledOut(isvc, component, target.Revision, target.StableRevision)
			}
		}
	}
}

// recordRolledBackRevisions publishes a completed revert on every member
// with a stable revision: that revision owns the member's traffic again. A
// member already recorded on it changes nothing, so the rejected revision,
// which never completed, never enters PreviousRolledoutRevision.
func recordRolledBackRevisions(in ReconcileInputs, stableHash string) {
	recordRolledOut(in.ISVC, in.Component, stableHash, "")
	for c, m := range in.Secondaries {
		recordRolledOut(in.ISVC, c, m.StableRevisionHash, "")
	}
}

// recordSettledRevisions keeps the records of a unit with no canary open
// level with its InferenceReplicas: every member that has settled on one
// revision is recorded on it, through the writer coordination uses for the
// Components it owns. Outside an open canary a record is not the memory of
// a traffic shift, and one left naming a revision no Instance runs would
// resolve as the member's stable in the next run that records it. A member
// recorded on the revision already changes nothing.
func recordSettledRevisions(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup, primary v1beta1.ComponentType, primaryObserved observedCanaryRevisions, secondaryObserved map[v1beta1.ComponentType]observedCanaryRevisions, total, ready map[v1beta1.ComponentType]map[string]int32) {
	for _, c := range configuredComponents(g) {
		observed := primaryObserved
		if c != primary {
			observed = secondaryObserved[c]
		}
		if hash := settledRevision(observed, total[c], ready[c]); hash != "" {
			recordRolledOut(isvc, c, hash, "")
		}
	}
}

// A member settles when its replica reports matching current and target revisions
// for its requested templates. Every pod must run that revision and at least one must be Ready.
func settledRevision(o observedCanaryRevisions, total, ready map[string]int32) string {
	if !o.fromIR || !o.statusFresh || o.currentHash == "" || o.currentHash != o.targetHash {
		return ""
	}
	if ready[o.currentHash] == 0 {
		return ""
	}
	for hash, n := range total {
		if hash != o.currentHash && n > 0 {
			return ""
		}
	}
	return o.currentHash
}

// setLatestReady writes one member's LatestReadyRevision, named under the
// member's replica prefix; no hash writes nothing.
func setLatestReady(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, hash string) {
	if hash == "" {
		return
	}
	cs := componentStatus(isvc, c)
	coordination.SetLatestReadyRevision(&cs, irprojector.RoleReplicaPrefix(isvc, c), c, hash)
	isvc.Status.Components[c] = cs
}

// recordRolledOut writes one member's LatestRolledoutRevision, named under
// the member's replica prefix, demoting the replaced revision, and brings
// LatestReadyRevision level with it: a revision that owns the traffic is one
// whose pods reached Ready. No hash writes nothing.
func recordRolledOut(isvc *v1beta1.InferenceService, c v1beta1.ComponentType, hash, supersededHash string) {
	if hash == "" {
		return
	}
	prefix := irprojector.RoleReplicaPrefix(isvc, c)
	cs := componentStatus(isvc, c)
	coordination.RecordRolledOutRevision(&cs, prefix, c, hash, supersededHash)
	coordination.SetLatestReadyRevision(&cs, prefix, c, hash)
	isvc.Status.Components[c] = cs
}

// componentStatus returns one Component's status entry, creating the map as
// needed. (Map values are structs, so writers round-trip through the copy.)
func componentStatus(isvc *v1beta1.InferenceService, c v1beta1.ComponentType) v1beta1.ComponentStatusSpec {
	if isvc.Status.Components == nil {
		isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{}
	}
	return isvc.Status.Components[c]
}
