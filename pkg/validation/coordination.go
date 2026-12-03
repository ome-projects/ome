// Cross-Component rollout coordination validation (v2 spec.rollout.groups[]).
//
// Webhook-level admission rules for the coordination-style progressions
// (blueGreen / rollingUpdate) on spec.rollout.groups[]: per-group structural
// checks (valid components, order subset), cross-group checks (a Component
// appears in at most one group; every group member is a declared Component;
// groups are OMENative), pacing zero-budget, and the update-time warning on a
// rollingUpdate group whose members change one at a time.
// The one-of progression shape and order⊆components are also enforced by the CRD
// CEL rules; these are the value-level mirrors plus the cross-group rules CEL
// can't express. Canary groups are validated by ValidateCanary.
package validation

import (
	"fmt"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// Admission rejection reasons. Operators and tests reference these by
// name, so they're exported constants.
const (
	ReasonDuplicateComponentInCoordinationGroups = "DuplicateComponentInCoordinationGroups"
	ReasonInvalidComponentInCoordinationGroup    = "InvalidComponentInCoordinationGroup"
	ReasonCoordinationRequiresOMENative          = "CoordinationRequiresOMENative"
	ReasonRatioToleranceTooHigh                  = "RatioToleranceTooHigh"
	ReasonRatioToleranceOutOfRange               = "RatioToleranceOutOfRange"
	ReasonOrphanCoordinationGroup                = "OrphanCoordinationGroup"
	ReasonInvalidCoordinationOrder               = "InvalidCoordinationOrder"
	ReasonPairingProtocolChangeUncoordinated     = "PairingProtocolChangeUncoordinated"
	// ReasonRollingUpdatePartialChange tags the warning on an update that
	// re-renders some members of a rollingUpdate group and not others: the
	// changed members roll and the rest keep their revision.
	ReasonRollingUpdatePartialChange = "RollingUpdatePartialChange"
	// ReasonSequentialDuplicateOrder flags a duplicate entry in a group's Order
	// (the rule applies to any group's surge Order, not only the v1 Sequential
	// policy that is gone).
	ReasonSequentialDuplicateOrder = "SequentialDuplicateOrder"
	// ReasonSoakNotHonored flags a Soak the engine would silently drop. Soak is
	// honored only by the Sequential state machine (a collapsed run of
	// single-Component blueGreen groups); it is never honored on a canary,
	// multi-Component, or rollingUpdate group, nor on a rollout that does not
	// collapse to Sequential.
	ReasonSoakNotHonored = "SoakNotHonored"
	// ReasonGroupOrderingNotHonored flags a multi-group rollout whose list
	// order the engine would silently ignore. groups[] promises group N
	// completes before group N+1 begins, but the engine enforces that only
	// for a run of single-Component blueGreen groups; any other multi-group
	// list runs concurrently on its disjoint Components.
	ReasonGroupOrderingNotHonored = "GroupOrderingNotHonored"
	// ReasonOrderNotHonored flags a non-empty groups[i].order. No current
	// progression applies Order as a surge sequence — the Components in a
	// group advance together — so accepting it would promise a sequence
	// that never happens.
	ReasonOrderNotHonored = "OrderNotHonored"
	// ReasonMaintainRatioUnpaired flags maintainRatio on a group that lists
	// one Component: there is no second side to keep a ratio with, and the
	// engine would silently ignore the field, so admission refuses it the
	// way it refuses maintainRatio on a canary group.
	ReasonMaintainRatioUnpaired = "MaintainRatioUnpaired"
	// ReasonRatioDrainInfeasible flags a drain-first member of a maintainRatio
	// group whose single drain the ratio check could never admit: it would
	// empty the member's side, or move the pairwise serving ratio more than
	// twice the tolerance from where the rollout started. Such a member never
	// takes its first step, so the rollout would park for good. A group whose
	// members all roll drain-first is paced by the batch step, which never
	// consults the ratio check, so it is not flagged.
	ReasonRatioDrainInfeasible = "RatioDrainInfeasible"
)

// ratioToleranceWarningThreshold is the upper bound the validator considers
// operator-safe for the MaintainRatio tolerance knob. Values above this trigger a
// non-blocking warning since they effectively disable ratio enforcement.
const ratioToleranceWarningThreshold int32 = 50

// isRole reports whether c names a role, the closed set of Components a
// rollout group may list.
func isRole(c v1beta1.ComponentType) bool {
	_, ok := v1beta1.RoleOf(c)
	return ok
}

// roleNames joins every role's name with sep, in primary-rank order (router
// first), the order the rollout refusals list them in.
func roleNames(sep string) string {
	names := make([]string, 0, len(v1beta1.Roles))
	for _, c := range v1beta1.RolesByPrimaryRank() {
		names = append(names, string(c))
	}
	return strings.Join(names, sep)
}

// ValidateCoordination runs the coordination-style (blueGreen / rollingUpdate)
// admission rules over spec.rollout.groups[]. Returns the first error; nil on
// success. The update-time warning lives in CoordinationUpdateWarnings.
func ValidateCoordination(spec *v1beta1.InferenceServiceSpec) error {
	groups := spec.GetRolloutGroups()
	if len(groups) == 0 {
		return nil
	}
	if err := validateGroupComponents(groups); err != nil {
		return err
	}
	if err := validateNoDuplicateMembership(groups); err != nil {
		return err
	}
	if err := validateOrphanGroups(spec, groups); err != nil {
		return err
	}
	if err := validateComponentsAreOMENative(spec, groups); err != nil {
		return err
	}
	if err := validateGroupRollingUpdateBudgets(groups); err != nil {
		return err
	}
	if err := validateRatioToleranceRange(groups); err != nil {
		return err
	}
	if err := validateMaintainRatioPaired(groups); err != nil {
		return err
	}
	if err := validatePacingNotZeroBudget(groups); err != nil {
		return err
	}
	if err := validateSoakOnlyWhenSequenced(groups); err != nil {
		return err
	}
	return nil
}

// CoordinationUpdateWarnings returns the update-time warnings over
// spec.rollout.groups[]: one per rollingUpdate group in which this update
// re-renders some members' pod templates and not others'. Such an update is
// admitted: the group promises that any revision of one member works with any
// revision of another (declared through spec.rollout.pairingProtocol where it
// matters), so a member changed alone rolls and the others keep their
// revision. The warning names who moves and who stands still. Structural
// validation runs separately on the new spec.
func CoordinationUpdateWarnings(oldSpec, newSpec *v1beta1.InferenceServiceSpec) []string {
	var warnings []string
	groups := newSpec.GetRolloutGroups()
	for i := range groups {
		g := &groups[i]
		// Kind-resolved so a group whose rollingUpdate comes from a declared
		// policyRef is read like an inline one.
		if rolloutGroupKind(g) != v1beta1.RolloutProgressionRollingUpdate {
			continue
		}
		if w := rollingUpdatePartialChangeWarning(oldSpec, newSpec, i, g.Components); w != "" {
			warnings = append(warnings, w)
		}
	}
	return warnings
}

// ValidatePairingProtocolUpdate admits a change between two non-empty pairing
// protocols only when one rollout group lists both engine and decoder
// (rollingUpdate, blueGreen or canary), the shape under which the two sides
// roll together and a pairable engine+decoder pair keeps serving. Independent
// Components or separate groups reach a step where every serving engine
// speaks a protocol no serving decoder does (or vice versa), leaving routing
// with no valid pair. Without an encoder, transitions to or from the empty
// value are always admitted: empty pairs with anything, so every intermediate
// mix stays routable. So is a change on a spec without both engine and
// decoder — there is no pair to break.
//
// While the old or the new spec declares an encoder, the value may only stay
// the same or be cleared. The rollout gate keeps only the engine and the
// decoder pairable, and it starts from what still serves, not from the edit:
// a new value set while an earlier value still serves would leave the
// encoder and the engine without a guard. For the same reason an edit that
// adds an encoder must leave the value empty: an earlier change may still be
// rolling, and the edit alone cannot show it.
func ValidatePairingProtocolUpdate(oldSpec, newSpec *v1beta1.InferenceServiceSpec) error {
	oldProtocol := oldSpec.RolloutPairingProtocol()
	newProtocol := newSpec.RolloutPairingProtocol()
	if oldSpec.Encoder == nil && newSpec.Encoder != nil && newProtocol != "" {
		return fmt.Errorf("spec.rollout.pairingProtocol: adding an encoder needs an empty pairing protocol, but it is %q; clear it in the same edit, because an earlier change of the value may still be rolling and only the engine and the decoder are kept pairable through it (%s)",
			newProtocol, ReasonEncoderAddedWithPairingProtocol)
	}
	if oldProtocol == newProtocol || newProtocol == "" {
		return nil
	}
	if newSpec.Encoder != nil || oldSpec.Encoder != nil {
		return pairingProtocolChangeWithEncoder(oldProtocol, newProtocol)
	}
	if oldProtocol == "" {
		return nil
	}
	if !declaresRole(newSpec, v1beta1.EngineComponent) || !declaresRole(newSpec, v1beta1.DecoderComponent) {
		return nil // no pair to break
	}
	if aGroupRollsEngineWithDecoder(newSpec.GetRolloutGroups()) {
		return nil
	}
	return fmt.Errorf("spec.rollout.pairingProtocol: changing the pairing protocol (%q -> %q) requires engine and decoder to roll together: declare one spec.rollout group that lists both components (rollingUpdate, blueGreen or canary); when they roll independently or in separate groups nothing holds one side back for the other, so a step can leave every serving engine on a protocol no serving decoder speaks (%s)",
		oldProtocol, newProtocol, ReasonPairingProtocolChangeUncoordinated)
}

// pairingProtocolChangeWithEncoder refuses a new protocol value while the
// service declares an encoder, or in the edit that removes it: the value may
// only stay as it was, or be cleared.
func pairingProtocolChangeWithEncoder(oldProtocol, newProtocol string) error {
	allowed := fmt.Sprintf("stay %q or be cleared", oldProtocol)
	if oldProtocol == "" {
		allowed = "stay empty"
	}
	return fmt.Errorf("spec.rollout.pairingProtocol: setting the pairing protocol to %q is refused while the service declares an encoder, or in the edit that removes it; the value may only %s, since only the engine and the decoder are kept pairable through a change (%s)",
		newProtocol, allowed, ReasonPairingProtocolChangeWithEncoder)
}

// aGroupRollsEngineWithDecoder reports whether one rollout group lists both
// the engine and the decoder. Every group kind keeps the pair: the pairing
// gates and the batch step pace a rollingUpdate or blueGreen group through
// the transition, and the canary steps pair traffic by cohort. A
// policyRef-declared group lists its components the same way.
func aGroupRollsEngineWithDecoder(groups []v1beta1.RolloutGroup) bool {
	for _, g := range groups {
		if slices.Contains(g.Components, v1beta1.EngineComponent) && slices.Contains(g.Components, v1beta1.DecoderComponent) {
			return true
		}
	}
	return false
}

// CoordinationRatioToleranceWarning returns a warning when any group sets a
// MaintainRatio tolerance above the safe threshold. Empty when none applies.
func CoordinationRatioToleranceWarning(spec *v1beta1.InferenceServiceSpec) string {
	groups := spec.GetRolloutGroups()
	for i := range groups {
		mr := groups[i].MaintainRatio
		if mr == nil || mr.Tolerance == nil {
			continue
		}
		if *mr.Tolerance > ratioToleranceWarningThreshold {
			return fmt.Sprintf(
				"spec.rollout.groups[%d].maintainRatio.tolerance=%d effectively disables ratio enforcement (>%d) (%s)",
				i, *mr.Tolerance, ratioToleranceWarningThreshold, ReasonRatioToleranceTooHigh)
		}
	}
	return ""
}

// validateGroupComponents checks that every coordination-style group references
// only valid Components and that its surge Order is a duplicate-free subset of
// its Components. Groups whose kind is canary (inline or ref-declared) are
// validated by ValidateCanary.
func validateGroupComponents(groups []v1beta1.RolloutGroup) error {
	for i := range groups {
		g := &groups[i]
		if rolloutGroupKind(g) == v1beta1.RolloutProgressionCanary {
			continue
		}
		for _, c := range g.Components {
			if !isRole(c) {
				return fmt.Errorf("spec.rollout.groups[%d]: component %q is not one of %s (%s)",
					i, c, roleNames("/"), ReasonInvalidComponentInCoordinationGroup)
			}
		}
		if err := validateOrderSubset(i, g.Components, g.Order); err != nil {
			return err
		}
	}
	return nil
}

// validateOrderSubset enforces that order is a duplicate-free subset of
// components. Applies to any group with an Order (the surge sequence).
func validateOrderSubset(idx int, components, order []v1beta1.ComponentType) error {
	if len(order) == 0 {
		return nil
	}
	in := make(map[v1beta1.ComponentType]struct{}, len(components))
	for _, c := range components {
		in[c] = struct{}{}
	}
	seen := make(map[v1beta1.ComponentType]struct{}, len(order))
	for _, c := range order {
		if _, ok := in[c]; !ok {
			return fmt.Errorf("spec.rollout.groups[%d]: order entry %q is not in components (%s)",
				idx, c, ReasonInvalidCoordinationOrder)
		}
		if _, dup := seen[c]; dup {
			return fmt.Errorf("spec.rollout.groups[%d]: order entry %q appears more than once (%s)",
				idx, c, ReasonSequentialDuplicateOrder)
		}
		seen[c] = struct{}{}
	}
	return nil
}

// validateNoDuplicateMembership rejects a Component appearing in more than one
// group (across ALL groups, canary included). Each Component rolls under exactly
// one group.
func validateNoDuplicateMembership(groups []v1beta1.RolloutGroup) error {
	seen := map[v1beta1.ComponentType]int{}
	for i := range groups {
		for _, c := range groups[i].Components {
			if prev, ok := seen[c]; ok {
				return fmt.Errorf("spec.rollout.groups: component %q appears in groups[%d] and groups[%d] (%s)",
					c, prev, i, ReasonDuplicateComponentInCoordinationGroups)
			}
			seen[c] = i
		}
	}
	return nil
}

// validateOrphanGroups requires EVERY Component named by a group to be declared
// on the InferenceService. A group member without a declared Component can never
// produce a live replica, so the group's rollout could never complete — the
// error names the group index and each missing member so the operator can fix
// the exact gap.
func validateOrphanGroups(spec *v1beta1.InferenceServiceSpec, groups []v1beta1.RolloutGroup) error {
	declared := declaredComponents(spec)
	for i := range groups {
		var missing []string
		for _, c := range groups[i].Components {
			if _, ok := declared[c]; !ok {
				missing = append(missing, fmt.Sprintf("%q", c))
			}
		}
		if len(missing) > 0 {
			return fmt.Errorf("spec.rollout.groups[%d]: component(s) %s not declared on the InferenceService (%s)",
				i, strings.Join(missing, ", "), ReasonOrphanCoordinationGroup)
		}
	}
	return nil
}

// validateComponentsAreOMENative requires every Component in a coordination-style
// group to declare OMENative. Canary-kind groups (inline or ref-declared) are
// checked in ValidateCanary. An undeclared member resolves to an empty mode and
// fails here too — the orphan check runs first, so its more specific error
// normally wins.
func validateComponentsAreOMENative(spec *v1beta1.InferenceServiceSpec, groups []v1beta1.RolloutGroup) error {
	modeFor := omenativeDeploymentModeMap(spec)
	for i := range groups {
		g := &groups[i]
		if rolloutGroupKind(g) == v1beta1.RolloutProgressionCanary {
			continue
		}
		for _, c := range g.Components {
			if declared := modeFor[c]; declared != string(constants.OMENative) {
				return fmt.Errorf("spec.rollout.groups[%d]: component %q has deploymentMode=%q; coordination requires OMENative (%s)",
					i, c, declared, ReasonCoordinationRequiresOMENative)
			}
		}
	}
	return nil
}

// validateGroupRollingUpdateBudgets runs the semantic IntOrString checks
// (integers >= 0, percent strings within 0%-100%) over every rollingUpdate
// group's maxSurge/maxUnavailable, reporting the exact field path. The runtime
// resolver turns malformed or negative values into a zero budget, which would
// silently stall the roll — admission rejects them instead.
func validateGroupRollingUpdateBudgets(groups []v1beta1.RolloutGroup) error {
	for i := range groups {
		ru := groups[i].RollingUpdate
		if ru == nil {
			continue
		}
		base := fmt.Sprintf("spec.rollout.groups[%d].rollingUpdate.", i)
		if err := validateBudgetIntOrString(base+"maxSurge", ru.MaxSurge); err != nil {
			return err
		}
		if err := validateBudgetIntOrString(base+"maxUnavailable", ru.MaxUnavailable); err != nil {
			return err
		}
	}
	return nil
}

// validateMaintainRatioPaired rejects maintainRatio on a coordination-style
// group that lists fewer than two distinct Components. The ratio rule reads
// two sides; with one the field would be ignored without a word, and an
// operator would believe a ratio is kept that nothing keeps.
func validateMaintainRatioPaired(groups []v1beta1.RolloutGroup) error {
	for i := range groups {
		g := &groups[i]
		if g.MaintainRatio == nil || rolloutGroupKind(g) == v1beta1.RolloutProgressionCanary {
			continue
		}
		distinct := map[v1beta1.ComponentType]struct{}{}
		for _, c := range g.Components {
			distinct[c] = struct{}{}
		}
		if len(distinct) < 2 {
			return fmt.Errorf("spec.rollout.groups[%d]: maintainRatio needs two Components to keep a ratio between, and this group lists one; remove maintainRatio, or list the peer Component in the same group (%s)",
				i, ReasonMaintainRatioUnpaired)
		}
	}
	return nil
}

// validateRatioToleranceRange is the value-level mirror of the CRD's
// Minimum=0/Maximum=100 bounds on maintainRatio.tolerance, for callers that
// bypass schema validation. Nil (omitted) is valid — the operator-configured
// default applies at resolution.
func validateRatioToleranceRange(groups []v1beta1.RolloutGroup) error {
	for i := range groups {
		mr := groups[i].MaintainRatio
		if mr == nil || mr.Tolerance == nil {
			continue
		}
		if *mr.Tolerance < 0 || *mr.Tolerance > 100 {
			return fmt.Errorf("spec.rollout.groups[%d]: maintainRatio.tolerance=%d must be between 0 and 100 (%s)",
				i, *mr.Tolerance, ReasonRatioToleranceOutOfRange)
		}
	}
	return nil
}

// validatePacingNotZeroBudget rejects a rollingUpdate group whose maxSurge AND
// maxUnavailable both RESOLVE to zero budget at runtime: no surge headroom and
// no drain headroom deadlocks the roll. Resolved semantics (not just literal
// zeros) keep the rule correct on its own; in the ValidateCoordination flow the
// per-field semantic checks run first, so the operator sees the more precise
// error for malformed or negative forms. nil (defaulted) values resolve to 25%
// and are not zero.
func validatePacingNotZeroBudget(groups []v1beta1.RolloutGroup) error {
	for i := range groups {
		ru := groups[i].RollingUpdate
		if ru == nil {
			continue
		}
		if budgetResolvesToZero(ru.MaxSurge) && budgetResolvesToZero(ru.MaxUnavailable) {
			return fmt.Errorf("spec.rollout.groups[%d].rollingUpdate: maxSurge and maxUnavailable both resolve to zero, which deadlocks the rollout — set at least one non-zero (%s)",
				i, ReasonZeroBudgetPacingUnstartable)
		}
	}
	return nil
}

// rollingUpdatePartialChangeWarning is the warning for a rollingUpdate group
// in which this update changes some members' revision-affecting spec and not
// others'. The compare covers the full revision-affecting view
// (componentRevisionSpecChanged), not just container images: an env, command,
// resource, volume, label or annotation change re-renders the pod template
// and rolls the Component exactly like an image bump. Empty when every member
// changes or none does.
func rollingUpdatePartialChangeWarning(oldSpec, newSpec *v1beta1.InferenceServiceSpec, index int, components []v1beta1.ComponentType) string {
	var changed, unchanged []v1beta1.ComponentType
	for _, c := range components {
		if componentRevisionSpecChanged(oldSpec, newSpec, c) {
			changed = append(changed, c)
		} else {
			unchanged = append(unchanged, c)
		}
	}
	if len(changed) == 0 || len(unchanged) == 0 {
		return ""
	}
	verb, keep, roll := "changes", "keeps its revision", "rolls"
	if len(changed) > 1 {
		verb = "change"
	}
	if len(unchanged) > 1 {
		keep, roll = "keep their revisions", "roll"
	}
	return fmt.Sprintf("spec.rollout.groups[%d]: only %s %s; %s %s and %s nothing (%s)",
		index, componentPhrase(changed), verb, componentPhrase(unchanged), keep, roll, ReasonRollingUpdatePartialChange)
}

// componentPhrase names Components the way an operator reads them: "the
// engine", "the engine and the decoder", "the engine, the decoder and the
// router".
func componentPhrase(components []v1beta1.ComponentType) string {
	names := make([]string, len(components))
	for i, c := range components {
		names[i] = "the " + string(c)
	}
	if len(names) == 1 {
		return names[0]
	}
	return strings.Join(names[:len(names)-1], ", ") + " and " + names[len(names)-1]
}

// declaredComponents returns the set of Components the spec serves: its
// own blocks and the roles it fills with referenced replicas.
func declaredComponents(spec *v1beta1.InferenceServiceSpec) map[v1beta1.ComponentType]struct{} {
	out := map[v1beta1.ComponentType]struct{}{}
	for _, c := range ComponentRoles {
		if declaresRole(spec, c) {
			out[c] = struct{}{}
		}
	}
	return out
}

// omenativeDeploymentModeMap returns Component → effective
// deploymentMode value for each Component on the spec. Effective value
// follows the resolution chain: per-Component annotation >
// spec.deploymentMode > "" (empty when neither is set). The shape-derived
// modes (MultiNode, PDDisaggregated) are intentionally NOT considered
// — coordination only cares about the dispatch backend, not the shape.
func omenativeDeploymentModeMap(spec *v1beta1.InferenceServiceSpec) map[v1beta1.ComponentType]string {
	out := map[v1beta1.ComponentType]string{}
	if spec == nil {
		return out
	}
	for _, r := range declaredRoles(spec) {
		out[r.kind] = resolveComponentDeploymentMode(r.extension.Annotations, spec.DeploymentMode)
	}
	// A referenced replica is OMENative; nothing else is admitted into
	// spec.replicaRefs.
	for _, c := range ComponentRoles {
		if ReferencedReplica(spec, c) != "" {
			out[c] = string(constants.OMENative)
		}
	}
	return out
}

// rolloutCollapsesToSequential mirrors the engine's collapseSequential: the
// coordination-style (non-canary) groups fold into the Sequential state machine
// — the only path that honors Soak — exactly when there are 2+ of them and every
// one is a single-Component blueGreen group (no rollingUpdate). Anything else (a
// multi-Component group, a rollingUpdate group, or fewer than 2) runs the groups
// concurrently, where Soak is dropped. Kinds are resolved through
// rolloutGroupKind, so a declared policyRef progression shapes the collapse
// exactly like its inline equivalent.
func rolloutCollapsesToSequential(groups []v1beta1.RolloutGroup) bool {
	n := 0
	for i := range groups {
		g := &groups[i]
		kind := rolloutGroupKind(g)
		if kind == v1beta1.RolloutProgressionCanary {
			continue // canary groups are excluded from the coordination collapse
		}
		n++
		if len(g.Components) != 1 || kind != v1beta1.RolloutProgressionBlueGreen {
			return false
		}
	}
	return n >= 2
}

// validateSoakOnlyWhenSequenced rejects a Soak the engine would silently drop.
// Soak is honored only by the Sequential state machine (the collapsed run of
// single-Component blueGreen groups). It is never honored on a canary group, and
// on a rollout that does not collapse the groups run concurrently and the soak is
// dropped. Accepting it there would make an operator believe a wait is enforced
// when it is not, so admission rejects it instead.
func validateSoakOnlyWhenSequenced(groups []v1beta1.RolloutGroup) error {
	collapses := rolloutCollapsesToSequential(groups)
	for i := range groups {
		g := &groups[i]
		if g.Soak == nil {
			continue
		}
		if rolloutGroupKind(g) == v1beta1.RolloutProgressionCanary {
			return fmt.Errorf("spec.rollout.groups[%d]: soak is not honored on a canary group (the canary engine does not gate on it) (%s)",
				i, ReasonSoakNotHonored)
		}
		if !collapses {
			return fmt.Errorf("spec.rollout.groups[%d]: soak is honored only when the rollout is a sequence of single-Component groups (which roll one-at-a-time); this rollout runs groups concurrently, so the soak would be dropped (%s)",
				i, ReasonSoakNotHonored)
		}
	}
	return nil
}

// ValidateRolloutOrderingEnforced rejects rollout shapes that promise an
// ordering the engine does not enforce, mirroring the Soak rule: an ordering
// the engine would silently drop is rejected rather than accepted. Two rules:
//
//   - A non-empty groups[i].order is rejected on every group — no current
//     progression applies Order as a surge sequence.
//   - Under groupOrdering: Sequential (the default), a multi-group list is
//     accepted only when it is a pure run of single-Component blueGreen
//     groups (the shape that collapses to the Sequential state machine, the
//     one path that enforces cross-group order). Any other multi-group list —
//     a rollingUpdate, canary, or multi-Component group in the mix — runs
//     concurrently. Under groupOrdering: Concurrent the caller has declared
//     the groups independent, so there is no ordering promise left to drop
//     and the shape rule does not apply.
//
// The order rule is unconditional: Order is not applied by any progression,
// so it is dead configuration under either ordering.
//
// Runs on create; updates apply it through the
// ValidateRolloutOrderingEnforcedUpdate ratchet.
func ValidateRolloutOrderingEnforced(spec *v1beta1.InferenceServiceSpec) error {
	groups := spec.GetRolloutGroups()
	if len(groups) == 0 {
		return nil
	}
	for i := range groups {
		if len(groups[i].Order) > 0 {
			return fmt.Errorf("spec.rollout.groups[%d]: order is not applied by any progression — the Components in a group advance together; to roll Components one at a time, declare one single-Component blueGreen group per Component, in the desired sequence (%s)",
				i, ReasonOrderNotHonored)
		}
	}
	if len(groups) < 2 {
		return nil // a single group makes no cross-group ordering promise
	}
	if spec.GetRolloutGroupOrdering() == v1beta1.RolloutGroupOrderingConcurrent {
		return nil // no promise was made, so none can be dropped
	}
	for i := range groups {
		g := &groups[i]
		kind := rolloutGroupKind(g)
		var shape string
		switch {
		case kind == v1beta1.RolloutProgressionCanary:
			shape = "a canary group"
		case kind == v1beta1.RolloutProgressionRollingUpdate:
			shape = "a rollingUpdate group"
		case len(g.Components) != 1:
			shape = "a multi-Component group"
		default:
			continue
		}
		return fmt.Errorf("spec.rollout.groups: groups[] is ordered (group N completes before group N+1 begins), but that is enforced only for a run of single-Component blueGreen groups; groups[%d] is %s, so the groups would run concurrently and the declared order would be dropped — set spec.rollout.groupOrdering: Concurrent if the groups are independent and running them at the same time is what you want (%s)",
			i, shape, ReasonGroupOrderingNotHonored)
	}
	return nil
}

// ValidateRolloutOrderingEnforcedUpdate is the update-time ratchet for
// ValidateRolloutOrderingEnforced: the rules apply only when the update
// changes spec.rollout. An update that leaves the rollout untouched is
// admitted regardless of shape, so a stored object carrying an unenforced
// shape keeps reconciling (and stays mutable) until its rollout is next
// edited.
func ValidateRolloutOrderingEnforcedUpdate(oldSpec, newSpec *v1beta1.InferenceServiceSpec) error {
	var oldRollout, newRollout *v1beta1.RolloutSpec
	if oldSpec != nil {
		oldRollout = oldSpec.Rollout
	}
	if newSpec != nil {
		newRollout = newSpec.Rollout
	}
	if apiequality.Semantic.DeepEqual(oldRollout, newRollout) {
		return nil
	}
	return ValidateRolloutOrderingEnforced(newSpec)
}
