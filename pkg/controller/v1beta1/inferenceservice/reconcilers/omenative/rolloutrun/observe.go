package rolloutrun

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/rolloutpolicy"
	"sigs.k8s.io/ome/pkg/validation"
)

// targetPair is one grouped Component's observed revision state, read from its
// InferenceReplica: current is where the Component is, target where its spec
// points (empty values mean no IR, or no revision minted yet), the
// replica counters that expose STRAGGLERS — instances not on the target
// revision even when current==target, which is exactly the state a mid-roll
// revert produces (target back to v1 while instances sit on v2) — and the
// partition its spec keeps on the prior revision.
type targetPair struct {
	resourceVersion string
	replica         *v1beta1.InferenceReplica
	current         string
	target          string
	replicas        int32
	updated         int32
	partition       int32
	priorStarts     *int32
	// oweRoll records whether the replica needs a rollout while its two versions agree.
	oweRoll bool
}

// recordPriorStarts keeps the previous batch count for groups whose targets stay the same.
// A group with a new target counts only the starts it makes after the change.
func recordPriorStarts(reads client.Reader, active *v1beta1.RolloutRun, targets map[v1beta1.ComponentType]targetPair) error {
	for _, old := range active.TargetRevisions {
		t, ok := targets[old.Component]
		if !ok {
			continue
		}
		t.priorStarts = old.StartsBeforeRun
		targets[old.Component] = t
	}
	for i := range active.Plan.Groups {
		group := &active.Plan.Groups[i].Group
		if !pairTargetsChanged(group, active.TargetRevisions, targets) {
			continue
		}
		for _, comp := range group.Components {
			t, ok := targets[comp]
			if !ok {
				continue
			}
			count := t.updated
			if t.replica != nil {
				if _, err := irstatus.DecoderOf(reads).Decode(t.replica); err != nil {
					return err
				}
				count = coordination.StartsBeforeTargetChange(t.replica, t.target == pinnedRevision(active.TargetRevisions, comp))
			}
			t.priorStarts = &count
			targets[comp] = t
		}
	}
	return nil
}

func pairTargetsChanged(group *v1beta1.RolloutGroup, previous []v1beta1.RolloutRunTarget, targets map[v1beta1.ComponentType]targetPair) bool {
	if !groupHasComponent(group, v1beta1.EngineComponent) || !groupHasComponent(group, v1beta1.DecoderComponent) {
		return false
	}
	for _, comp := range group.Components {
		if targets[comp].target != pinnedRevision(previous, comp) {
			return true
		}
	}
	return false
}

// straggling reports Instances still off the target revision. Paired with an
// agreeing revision pair it marks a Component that owes a roll, as opposed to
// one that has arrived.
func (t targetPair) straggling() bool {
	return t.replicas > 0 && t.updated < t.replicas
}

// stagedByPartition reports a Component whose rows rest at the shape its
// partition asks for: at least one Instance and at most the partition still
// run a revision other than the target, so every Instance the partition lets
// move already counts on the target. The reading is the rows' revisions
// alone. A pod of either revision that is not Ready is the replica's repair,
// not a roll, so it does not change the answer; only a spec change does (the
// partition, the count or the target).
func (t targetPair) stagedByPartition() bool {
	held := t.replicas - t.updated
	return t.partition > 0 && held >= 1 && held <= t.partition
}

func (t targetPair) converged(recorded string) bool {
	return t.current == recorded && t.target == recorded && !t.straggling()
}

// A scale-up can reach the replica before its status counts the new Instances.
func (t targetPair) missingInstances() bool {
	return t.replicas < coordination.EffectiveDesiredReplicas(t.replica)
}

// A move can publish an extra Instance before it promotes the copy.
// Keep the run closed only when the requested Instances are on target and
// each remaining row belongs to a same-version move or its cleanup.
func stragglersOweRoll(reads client.Reader, ir *v1beta1.InferenceReplica) (bool, error) {
	if _, err := irstatus.DecoderOf(reads).Decode(ir); err != nil {
		return false, err
	}
	if ir.Spec.Replicas == nil || ir.Status.UpdatedReplicas < *ir.Spec.Replicas {
		return true, nil
	}
	target := ir.Status.UpdateRevision
	if target == "" {
		target = ir.Status.CurrentRevision
	}
	var onTarget int32
	failedCopies := failedMoveCopies(ir.Status.Migrations)
	for _, row := range ir.Status.InstanceStatuses {
		if rowNeedsRollout(row, target, failedCopies) {
			return true, nil
		}
		if row.RunningRevision == target {
			onTarget++
		}
	}
	return onTarget < *ir.Spec.Replicas, nil
}

// The replica clears both move operations at expiry, then deletes the empty copy.
func failedMoveCopies(records []v1beta1.MigrationStatus) map[int32]bool {
	var copies map[int32]bool
	for _, record := range records {
		if record.Phase != v1beta1.MigrationPhaseFailed || record.SurgeInstance == nil {
			continue
		}
		if copies == nil {
			copies = make(map[int32]bool)
		}
		copies[*record.SurgeInstance] = true
	}
	return copies
}

func rowNeedsRollout(row v1beta1.OMENativeInstanceStatus, target string, failedCopies map[int32]bool) bool {
	op := row.Operation
	if op != nil && (op.Type == v1beta1.InstanceOperationUpdate || op.Type == v1beta1.InstanceOperationMigrate) &&
		op.TargetRevision != "" && op.TargetRevision != target {
		return true
	}
	if row.RunningRevision != "" {
		return row.RunningRevision != target
	}
	if op == nil {
		return !failedCopies[row.Index] || (row.Phase != v1beta1.OMENativeInstanceCreating && row.Phase != v1beta1.OMENativeInstanceFailed)
	}
	switch op.Type {
	case v1beta1.InstanceOperationMigrate:
		return row.TargetRevision != "" || op.RequestUUID == "" || op.SurgeIndex == nil || *op.SurgeIndex == row.Index
	case v1beta1.InstanceOperationDelete:
		return !failedCopies[row.Index] || row.Phase != v1beta1.OMENativeInstanceDeleting
	default:
		return true
	}
}

// A horizontal autoscaler applies a fixed service size on its next sync.
// Placement can limit how many of those instances the replica may create.
func (t targetPair) waitingForScale(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) bool {
	if t.missingInstances() {
		return true
	}
	ir := t.replica
	if ir == nil || ir.Spec.Autoscaler == nil || ir.Spec.Autoscaler.Class != v1beta1.AutoscalerHPA || ir.Spec.Replicas == nil || *ir.Spec.Replicas <= 0 {
		return false
	}
	member := v1beta1.SpecOf(&isvc.Spec, comp)
	if member == nil || member.Extension.MinReplicas == nil || *member.Extension.MinReplicas != member.Extension.MaxReplicas {
		return false
	}
	size := *member.Extension.MinReplicas
	if policy := ir.Spec.PlacementExecution; policy != nil && policy.PauseSurge && ir.Spec.PlacementReplicaLimit != nil {
		size = min(size, int(*ir.Spec.PlacementReplicaLimit))
	}
	return int(*ir.Spec.Replicas) < size
}

// observeGroupTargets reads the live revisions of each grouped or recorded member still in OMENative mode.
// A run waits until each replica reflects the service spec and reports revisions for its current pod templates.
func observeGroupTargets(ctx context.Context, reads client.Reader, isvc *v1beta1.InferenceService, active *v1beta1.RolloutRun, left map[v1beta1.ComponentType]bool) (map[v1beta1.ComponentType]targetPair, bool, error) {
	out := map[v1beta1.ComponentType]targetPair{}
	fresh := true
	observe := func(comp v1beta1.ComponentType) error {
		if _, seen := out[comp]; seen {
			return nil
		}
		ir := &v1beta1.InferenceReplica{}
		key := irprojector.RoleReplicaKey(isvc, comp)
		if err := reads.Get(ctx, key, ir); err != nil {
			if apierrors.IsNotFound(err) {
				out[comp] = targetPair{}
				return nil
			}
			return err
		}
		if !coordination.StatusObservedTemplates(ir) || projectionTrails(isvc, ir) {
			fresh = false
		}
		current := query.RevisionFromName(ir.Status.CurrentRevision).Hash()
		target := query.RevisionFromName(ir.Status.UpdateRevision).Hash()
		if target == "" {
			target = current
		}
		pair := targetPair{
			resourceVersion: ir.ResourceVersion,
			replica:         ir,
			current:         current,
			target:          target,
			replicas:        ir.Status.Replicas,
			updated:         ir.Status.UpdatedReplicas,
			partition:       irprojector.IRPartition(ir),
		}
		if pair.straggling() && target != "" && target == current {
			owed, err := stragglersOweRoll(reads, ir)
			if err != nil {
				return err
			}
			pair.oweRoll = owed
		}
		out[comp] = pair
		return nil
	}
	if isvc.Spec.Rollout != nil {
		for gi := range isvc.Spec.Rollout.Groups {
			for _, comp := range isvc.Spec.Rollout.Groups[gi].Components {
				if err := observe(comp); err != nil {
					return nil, false, err
				}
			}
		}
	}
	if active != nil {
		for _, target := range active.TargetRevisions {
			if left[target.Component] {
				continue
			}
			if err := observe(target.Component); err != nil {
				return nil, false, err
			}
		}
	}
	return out, fresh, nil
}

// restingRevision counts each Instance's running revision on the same replica that authorized the close.
// The target wins a tie for first place. Other ties go to the lowest hash.
func (t targetPair) restingRevision(decoder irstatus.Decoder) (string, error) {
	if _, err := decoder.Decode(t.replica); err != nil {
		return "", err
	}
	counts := make(map[string]int)
	for _, row := range t.replica.Status.InstanceStatuses {
		hash := query.RevisionFromName(row.RunningRevision).Hash()
		if hash != "" {
			counts[hash]++
		}
	}
	leading := t.target
	for hash, count := range counts {
		if count > counts[leading] || (count == counts[leading] && leading != t.target && hash < leading) {
			leading = hash
		}
	}
	if len(counts) == 0 {
		return "", nil
	}
	return leading, nil
}

// groupKind is the progression kind a spec group declares, ref included.
// projectionTrails reports whether ir was last projected from an older
// generation of the service than the one it carries now: the projector
// stamps the parent generation on every pass, and until it stamps this
// one the member's revisions still describe the spec the service had
// before. A run judged against them would close on a roll the service
// has already withdrawn. A member with no stamp is read as current.
func projectionTrails(isvc *v1beta1.InferenceService, ir *v1beta1.InferenceReplica) bool {
	stamp, ok := ir.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey]
	if !ok {
		return false
	}
	projected, err := strconv.ParseInt(stamp, 10, 64)
	if err != nil {
		return false
	}
	return projected < isvc.Generation
}

func groupKind(g *v1beta1.RolloutGroup) v1beta1.RolloutProgressionKind {
	return g.DeclaredProgression()
}

// primaryOfGroup is the Component a group's step machine and traffic weight run
// through (rollout.PrimaryOf). A group owns one canary unit, so this is that
// unit's entrypoint and the key its run state is stored under.
func primaryOfGroup(g *v1beta1.RolloutGroup) v1beta1.ComponentType {
	return rollout.PrimaryOf(g)
}

// stickyRejectHashes returns, per Component, the revision that Component's OWN
// canary group rejected — the hold a rolled-back ladder rests on.
//
// The attribution is per group, because a rollback belongs to the ladder that
// failed. Crediting one group's failure to every Component in the run would
// read an unrelated group's live target as a hold and strand it behind a
// failure it had no part in, which is the opposite of what independent groups
// promise.
func stickyRejectHashes(isvc *v1beta1.InferenceService, targets map[v1beta1.ComponentType]targetPair) map[v1beta1.ComponentType]string {
	rejected := map[v1beta1.ComponentType]string{}
	if isvc.Spec.Rollout == nil {
		return rejected
	}
	for gi := range isvc.Spec.Rollout.Groups {
		g := &isvc.Spec.Rollout.Groups[gi]
		if groupKind(g) != v1beta1.RolloutProgressionCanary {
			continue
		}
		primary := primaryOfGroup(g)
		if primary == "" {
			continue
		}
		cs := rollout.CanaryStatusFor(&isvc.Status, primary)
		if cs == nil || cs.RolledBackRevisionHash == "" {
			continue
		}
		addGroupReject(isvc, g, primary, cs, targets, rejected)
	}
	return rejected
}

// A matching run identifies the rejected version of each member. Without that
// run, the group can use the observed versions while they match its saved target.
func addGroupReject(
	isvc *v1beta1.InferenceService,
	g *v1beta1.RolloutGroup,
	primary v1beta1.ComponentType,
	cs *v1beta1.CanaryStatus,
	targets map[v1beta1.ComponentType]targetPair,
	out map[v1beta1.ComponentType]string,
) {
	if isvc.Status.Rollout != nil {
		var records [][]v1beta1.RolloutRunTarget
		if active := isvc.Status.Rollout.ActiveRun; active != nil {
			records = append(records, active.TargetRevisions)
		}
		if last := isvc.Status.Rollout.LastRun; last != nil && last.Outcome == v1beta1.RolloutRunRolledBack {
			records = append(records, last.TargetRevisions)
		}
		for _, pinned := range records {
			if !matchesRejectedGroup(g, primary, cs, func(c v1beta1.ComponentType) string {
				return pinnedRevision(pinned, c)
			}) {
				continue
			}
			// Members only: the same run pins other groups' Components, and
			// their revisions were never the ones this ladder rejected.
			for _, member := range pinned {
				if groupHasComponent(g, member.Component) {
					out[member.Component] = member.Revision
				}
			}
			return
		}
	}
	out[primary] = cs.RolledBackRevisionHash
	if !observedGroupStillRejected(g, primary, cs, targets) {
		return
	}
	for _, comp := range g.Components {
		if target := targets[comp].target; target != "" {
			out[comp] = target
		}
	}
}

// A decoder can change while its engine stays on the same version.
// Older canary records identify the rejected target only by the primary.
func matchesRejectedGroup(g *v1beta1.RolloutGroup, primary v1beta1.ComponentType, cs *v1beta1.CanaryStatus, revisionOf func(v1beta1.ComponentType) string) bool {
	if revisionOf(primary) != cs.RolledBackRevisionHash {
		return false
	}
	return cs.TargetID == "" || rollout.CanaryTargetID(g.Components, revisionOf) == cs.TargetID
}

// A missing replica leaves the group's versions uncertain. Keep the rollback
// until a different primary or the complete group shows a new target.
func observedGroupStillRejected(g *v1beta1.RolloutGroup, primary v1beta1.ComponentType, cs *v1beta1.CanaryStatus, targets map[v1beta1.ComponentType]targetPair) bool {
	revision := targets[primary].target
	if cs.TargetID == "" {
		return revision == cs.RolledBackRevisionHash
	}
	return (revision == "" || revision == cs.RolledBackRevisionHash) && recordTargetsStand(g, primary, cs, targets)
}

// pinnedRevision is the revision a run pinned for one Component, "" when the
// run does not carry it.
func pinnedRevision(pinned []v1beta1.RolloutRunTarget, comp v1beta1.ComponentType) string {
	for _, t := range pinned {
		if t.Component == comp {
			return t.Revision
		}
	}
	return ""
}

func groupHasComponent(g *v1beta1.RolloutGroup, comp v1beta1.ComponentType) bool {
	for _, c := range g.Components {
		if c == comp {
			return true
		}
	}
	return false
}

// A group needs a run when a member must change version. A finished
// partition and a rejected canary both keep their requested hold.
func divergedMember(isvc *v1beta1.InferenceService, targets map[v1beta1.ComponentType]targetPair) bool {
	rejected := stickyRejectHashes(isvc, targets)
	if isvc.Spec.Rollout == nil {
		return false
	}
	for gi := range isvc.Spec.Rollout.Groups {
		g := &isvc.Spec.Rollout.Groups[gi]
		for _, comp := range g.Components {
			t := targets[comp]
			// The rejected revision is a HOLD, not a pending roll — and it
			// keeps being the IR's spec target throughout the hold, so both
			// clauses below would otherwise re-open a run toward it forever.
			if groupKind(g) == v1beta1.RolloutProgressionCanary && t.target != "" && t.target == rejected[comp] {
				continue
			}
			if groupKind(g) != v1beta1.RolloutProgressionCanary && t.stagedByPartition() {
				continue
			}
			if t.straggling() {
				if t.target != "" && t.target == t.current && !t.oweRoll {
					continue
				}
				return true
			}
			if t.target == "" || t.target == t.current {
				continue
			}
			return true
		}
	}
	return false
}

// A missing run can still have a group waiting for traffic, promotion or rollback
// after every pod reaches its target. Each group owns its saved progress.
func canaryMidFlight(isvc *v1beta1.InferenceService, policies rollout.Policies, targets map[v1beta1.ComponentType]targetPair) bool {
	if isvc == nil || isvc.Spec.Rollout == nil {
		return false
	}
	for gi := range isvc.Spec.Rollout.Groups {
		g := &isvc.Spec.Rollout.Groups[gi]
		if groupKind(g) != v1beta1.RolloutProgressionCanary {
			continue
		}
		if effective := rollout.CanaryGroupFor(isvc, policies, primaryOfGroup(g)); effective != nil {
			g = effective
		}
		if unitMidFlight(isvc, g, targets) {
			return true
		}
	}
	return false
}

// recordTargetsStand reports whether the targets a canary record was written
// for are still the ones the group's members observe: by the record's
// target fingerprint against one over the observed targets, or, for a
// record with no fingerprint, by the primary's canary revision against its
// observed target. A member with no observed target leaves the question
// open, which reads as standing.
func recordTargetsStand(g *v1beta1.RolloutGroup, primary v1beta1.ComponentType, cs *v1beta1.CanaryStatus, targets map[v1beta1.ComponentType]targetPair) bool {
	if cs.TargetID != "" && g != nil {
		observed := rollout.CanaryTargetID(g.Components, func(c v1beta1.ComponentType) string { return targets[c].target })
		return observed == "" || observed == cs.TargetID
	}
	return cs.CanaryRevisionHash == "" || targets[primary].target == "" || targets[primary].target == cs.CanaryRevisionHash
}

// cutoverPending reports a unit past its last step whose cutover is still to
// land: the record still carries the pre-canary stable identity, which the
// completion drops, and the primary has not read Stable. Such a canary is in
// flight whatever the step counter says. A finished unit, its identity
// dropped, is not, whatever phase a later write left on it.
func cutoverPending(isvc *v1beta1.InferenceService, primary v1beta1.ComponentType, cs *v1beta1.CanaryStatus) bool {
	return cs.StableRevisionHash != "" && isvc.Status.Components[primary].RolloutPhase != v1beta1.RolloutPhaseStable
}

// A group can resume its saved step while its members still have the targets that step belongs to.
func unitMidFlight(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup, targets map[v1beta1.ComponentType]targetPair) bool {
	primary := primaryOfGroup(g)
	if primary == "" {
		return false
	}
	cs := rollout.CanaryStatusFor(&isvc.Status, primary)
	if cs == nil || !recordTargetsStand(g, primary, cs, targets) {
		return false
	}
	if cs.RolledBackRevisionHash != "" {
		return (targets[primary].target == "" || targets[primary].target == cs.RolledBackRevisionHash) && revertInFlight(isvc, g)
	}
	if !liveRecord(cs) {
		return false
	}
	if g.Canary == nil {
		return isvc.Status.Components[primary].RolloutPhase != v1beta1.RolloutPhaseStable
	}
	return stepShortOfEnd(isvc, primary, cs, g.Canary.Steps) || cutoverPending(isvc, primary, cs)
}

// stepShortOfEnd reports whether a unit's recorded step is below its plan's
// last step, reading the step as the canary executor does: a negative step
// is an external write, read back from the phase and the recorded weight.
func stepShortOfEnd(isvc *v1beta1.InferenceService, primary v1beta1.ComponentType, cs *v1beta1.CanaryStatus, steps []v1beta1.RolloutGroupStep) bool {
	return int(rollout.StepOf(cs, isvc.Status.Components[primary].RolloutPhase, steps)) < len(steps)
}

// A group can record either its full target or its primary's revision.
// The previous stable version alone identifies no rollout to resume.
func liveRecord(cs *v1beta1.CanaryStatus) bool {
	return cs.TargetID != "" || cs.CanaryRevisionHash != ""
}

// revertInFlight reports whether a canary group's unit is still rolling
// back: its ladder rejected a revision and the primary has not yet reported
// the revert complete. The state is read the way the run's close reads it,
// so a run adopted around the revert is one the revert's completion closes.
func revertInFlight(isvc *v1beta1.InferenceService, g *v1beta1.RolloutGroup) bool {
	primary := primaryOfGroup(g)
	cs := rollout.CanaryStatusFor(&isvc.Status, primary)
	if cs == nil || cs.RolledBackRevisionHash == "" {
		return false
	}
	steps := 0
	if g.Canary != nil {
		steps = len(g.Canary.Steps)
	}
	return rollout.StateOf(cs, isvc.Status.Components[primary].RolloutPhase, steps) == rollout.CanaryStateRollingBack
}

// derivedProvenance parses the derive-time plan-source annotation
// ("<idx>=<name>@<digest>;..."), which carries per-group policy identity on a
// derived ISVC whose refs the control plane inflated into inline groups.
//
// The annotation carries no progression, so every returned PolicyRef has
// Progression deliberately unset. That zero value is NOT writable to the
// status subresource (the field is a required CRD enum): a caller that puts
// one on status must fill Progression from the composed group body first.
func derivedProvenance(isvc *v1beta1.InferenceService) map[int]v1beta1.RolloutRunProvenance {
	raw := isvc.Annotations[constants.RolloutPlanSourceAnnotation]
	if raw == "" {
		return nil
	}
	out := map[int]v1beta1.RolloutRunProvenance{}
	for _, entry := range strings.Split(raw, ";") {
		eq := strings.IndexByte(entry, '=')
		at := strings.LastIndexByte(entry, '@')
		if eq <= 0 || at <= eq+1 {
			continue
		}
		idx, err := strconv.Atoi(entry[:eq])
		if err != nil || idx < 0 {
			continue
		}
		out[idx] = v1beta1.RolloutRunProvenance{
			Source:         v1beta1.RolloutPlanSourcePolicy,
			PolicyRef:      &v1beta1.RolloutPolicyRef{Name: entry[eq+1 : at]},
			PortableDigest: entry[at+1:],
		}
	}
	return out
}

// liveSourceDigest computes the portable digest of what a run opened NOW
// would pin for one spec group: the inline body's digest when an inline arm
// is set, else the referenced policy's. Returns "" with no error when the
// source is unresolvable (dangling ref) — the caller reports that separately.
//
// An inline group is digested in its composed form, the form the open
// records: a group with no progression body composes to the default
// blueGreen, and the raw group would digest to nothing and never equal its
// own recorded digest.
func liveSourceDigest(g *v1beta1.RolloutGroup, policies rollout.Policies) (string, error) {
	if rolloutpolicy.GroupSource(g) == v1beta1.RolloutPlanSourceInline {
		composed, err := rolloutpolicy.ComposeGroup(g, nil)
		if err != nil {
			return "", err
		}
		return rolloutpolicy.ProgressionDigest(&composed)
	}
	policy := policies.ByName[g.PolicyRef.Name]
	if policy == nil {
		return "", nil
	}
	return rolloutpolicy.PortableDigest(&policy.Spec)
}

// observePolicies reads through reads every RolloutPolicy the spec's groups
// reference, shadowed references included so the resolution view can report
// what they would pin: the cached client once per pass for the set the
// executors' effective view resolves through, the live reader on the pass
// that pins a plan. The cached set is enough for the view because a body
// executes only through a pin: a stale body between runs is reported by
// drift and corrected at open, which composes from the live reading, and
// while a run is open the view reads the pin. A missing policy is absent
// from the set; a policy whose body fails validation is kept with the
// reason, so the opener parks on it as it parks on a missing one. Nothing
// is read while the policy surface is not installed.
func observePolicies(ctx context.Context, in Inputs, reads client.Reader) (rollout.Policies, error) {
	isvc := in.ISVC
	out := rollout.Policies{Namespace: isvc.Namespace, Enabled: in.FeatureEnabled}
	if !in.FeatureEnabled || isvc.Spec.Rollout == nil {
		return out, nil
	}
	out.ByName = map[string]*v1beta1.RolloutPolicy{}
	out.Invalid = map[string]error{}
	seen := map[string]bool{}
	for gi := range isvc.Spec.Rollout.Groups {
		ref := isvc.Spec.Rollout.Groups[gi].PolicyRef
		if ref == nil || seen[ref.Name] {
			continue
		}
		seen[ref.Name] = true
		policy := &v1beta1.RolloutPolicy{}
		err := reads.Get(ctx, types.NamespacedName{Namespace: isvc.Namespace, Name: ref.Name}, policy)
		switch {
		case err == nil:
			out.ByName[ref.Name] = policy
			if verr := validation.ValidateRolloutPolicySpec(&policy.Spec); verr != nil {
				out.Invalid[ref.Name] = verr
			}
		case apierrors.IsNotFound(err):
		default:
			return rollout.Policies{}, err
		}
	}
	return out, nil
}

// combinedPlanDigest folds the per-group digests into the one value the
// repin annotation CAS-compares against.
func combinedPlanDigest(digests []string) string {
	return rolloutpolicy.CombinedDigest(digests)
}

// runID names one run: a short stable hash over the recorded targets, the
// plan digests, the opening second and the id of the run that closed before
// it (previous, "" when none has), prefixed by the ISVC name for
// greppability. The previous id keeps two runs apart when a close and an
// open toward the same targets land in one second; the id is made once at
// the open and read from status after that, so it holds across passes and
// restarts.
func runID(isvc *v1beta1.InferenceService, targets []v1beta1.RolloutRunTarget, digests []string, openedAt, previous string) string {
	var b strings.Builder
	for _, t := range targets {
		fmt.Fprintf(&b, "%s=%s;", t.Component, t.Revision)
	}
	b.WriteString(strings.Join(digests, ","))
	b.WriteString(openedAt)
	b.WriteString(previous)
	return isvc.Name + "-" + rolloutpolicy.ShortHash([]byte(b.String()))
}

// closedRunID is the id of the run that closed last, "" when none has.
func closedRunID(isvc *v1beta1.InferenceService) string {
	if isvc.Status.Rollout == nil || isvc.Status.Rollout.LastRun == nil {
		return ""
	}
	return isvc.Status.Rollout.LastRun.RunID
}

type cutoverState int

const (
	cutoverIncomplete cutoverState = iota
	cutoverWaitingForStatus
	cutoverComplete
)

// A Stable group recorded its cutover. A group still promoting must show all its serving capacity.
func confirmsCanaryCutover(ctx context.Context, in Inputs, run *v1beta1.RolloutRun, targets map[v1beta1.ComponentType]targetPair) (cutoverState, error) {
	if !finishedCanaryRoll(in.ISVC, run, targets) {
		return cutoverIncomplete, nil
	}
	for i := range run.Plan.Groups {
		g := &run.Plan.Groups[i].Group
		if g.Canary == nil || !v1beta1.RolloutRunRetargets(in.ISVC, g.Components) || in.ISVC.Status.Components[primaryOfGroup(g)].RolloutPhase == v1beta1.RolloutPhaseStable {
			continue
		}
		_, ready, _, _, err := coordination.ObservePerRevisionPods(ctx, in.Reader, in.ISVC, g.Components, false)
		if err != nil {
			return cutoverIncomplete, err
		}
		for _, member := range g.Components {
			hash := pinnedRevision(run.TargetRevisions, member)
			state, err := memberServesCutover(ctx, in, member, hash, targets[member].resourceVersion, ready[member])
			if err != nil || state != cutoverComplete {
				return state, err
			}
		}
	}
	return cutoverComplete, nil
}

func memberServesCutover(ctx context.Context, in Inputs, member v1beta1.ComponentType, hash, resourceVersion string, ready map[string]int32) (cutoverState, error) {
	ir, _, err := irprojector.DecodedComponentIRFor(ctx, in.Reader, in.ISVC, member)
	if err != nil || (ir == nil && resourceVersion == "") {
		return cutoverIncomplete, err
	}
	// The revision and its serving count must come from the same replica update.
	if ir == nil || ir.ResourceVersion != resourceVersion {
		key := irprojector.RoleReplicaKey(in.ISVC, member)
		return cutoverIncomplete, apierrors.NewConflict(v1beta1.Resource("inferencereplicas"), key.Name,
			errors.New("the replica changed while checking its serving capacity"))
	}
	var extension *v1beta1.ComponentExtensionSpec
	if view := v1beta1.SpecOf(&in.ISVC.Spec, member); view != nil {
		extension = view.Extension
	} else if irprojector.RoleReplicaRef(in.ISVC, member) == "" {
		return cutoverIncomplete, nil
	}
	if projectionTrails(in.ISVC, ir) || query.RevisionFromName(ir.Status.CurrentRevision).Hash() != hash {
		return cutoverIncomplete, nil
	}
	// A replica can report the requested templates before it counts serving instances under the new settings.
	if ir.Status.ObservedGeneration != ir.Generation {
		return cutoverWaitingForStatus, nil
	}
	revision, shape := query.RevisionFromHash(hash), coordination.CanaryInstanceShape(ir.Spec.Runners)
	var serving int32
	rows := ir.Status.InstanceStatuses
	for i := range rows {
		if coordination.RowServesRevision(&rows[i], revision, shape, ir.Spec.MinReadySeconds) {
			serving++
		}
	}
	count := irprojector.RolloutReplicaCount(in.ISVC, member, ir)
	desired := coordination.DesiredCanaryReplicas(count, extension)
	if coordination.AllServeRevision(serving, desired, ready, hash) {
		return cutoverComplete, nil
	}
	return cutoverIncomplete, nil
}
