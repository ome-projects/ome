package query

import (
	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/constants"
)

// Label keys and values OMENative stamps onto every managed Pod /
// Service / ControllerRevision / ConfigMap. Shared here so the
// dispatch code (top-level omenative), the ops/ subpackage, and the
// pod / EndpointSlice watch handlers all read the same constants.
const (
	LabelManagedBy           = "ome.io/managed-by"
	LabelInstanceIdx         = constants.OMEInstanceIndexLabel
	LabelInstanceIncarnation = "ome.io/instance-incarnation"
	LabelRunner              = "ome.io/runner"
	LabelRevisionHash        = "ome.io/revision-hash"
	// LabelPairingProtocol carries a revision's P/D pairing protocol: a label
	// on rendered pods and per-revision routing Services (metadata, not
	// selector — informational), and an annotation on ControllerRevisions
	// (the authoritative revision→protocol record, stamped at create from the
	// hashed payload). Absent or empty means the revision pairs with anything.
	LabelPairingProtocol = "ome.io/pairing-protocol"
	// LabelPodOrdinal stamps the pod-naming ordinal (0 or 1 for single-pod
	// SurgeThenDrain alternation; 0..Size-1 for multi-pod gang members).
	// SurgeThenDrain reads it to partition observed pods into "current"
	// (ordinal == ActiveOrdinal) and "surge" (ordinal == 1-ActiveOrdinal)
	// without having to parse pod names (unsafe when isvc names contain
	// hyphens). Pre-feature pods lack this label and are treated as
	// ordinal=0 by the parser — matches their actual name suffix.
	LabelPodOrdinal = "ome.io/pod-ordinal"
	// LabelPodGroup is the scheduler-plugins coscheduling pod-group label
	// (`scheduling.x-k8s.io/pod-group`). Multi-pod Instances stamp it on
	// every pod so the gang-aware scheduler co-schedules the whole gang —
	// without this, the coscheduler treats each pod independently and
	// partial placement is possible.
	//
	// Matches the upstream constant `schedulingv1alpha1.PodGroupLabel` at
	// the byte level (we don't import the type here to keep the query
	// package dep-free of the optional scheduler-plugins API).
	// Single-pod Instances do NOT carry this label — no PodGroup, no gang.
	LabelPodGroup = "scheduling.x-k8s.io/pod-group"
	// AnnotationTopologyKey carries the resolved Component topology key on
	// PodGroups so topology-aware gang schedulers can place all members in one
	// domain. Fresh gangs use ComponentPlan.TopologyKey. Existing gangs may
	// retain the exact key already present in OME-generated worker affinity so
	// immutable live pods and their PodGroup cannot drift apart during rollout.
	AnnotationTopologyKey = "ome.io/topology-key"
	// AnnotationGangPlacementKey records the key OME chose when it created a gang member.
	// An empty value means that the gang started without a key.
	AnnotationGangPlacementKey = "ome.io/gang-placement-key"
	// AnnotationRebuildDomainGrace is the maximum placement wait accepted when OME constrained this pod to its previous domain.
	AnnotationRebuildDomainGrace = "ome.io/rebuild-domain-grace"
	// AnnotationWorkerSize carries a revision's worker pods per Instance on its
	// ControllerRevision, stamped at create from the hashed payload, so the
	// width a gang was minted at is read from metadata without decoding the
	// payload. Absent on single-pod revisions.
	AnnotationWorkerSize = "ome.io/worker-size"
	ManagedByOMENative   = "OMENative"
)

// WorkloadOwnedPodAnnotation reports which pod annotations OME writes independently of the template.
func WorkloadOwnedPodAnnotation(key string) bool {
	return key == AnnotationGangPlacementKey || key == AnnotationRebuildDomainGrace || key == constants.InferenceServiceInPlaceImageTransitionAnnotationKey
}

// HasRequiredAffinityForTopologyKey includes an operator's rule even when it selects another application.
func HasRequiredAffinityForTopologyKey(terms []corev1.PodAffinityTerm, key string) bool {
	for i := range terms {
		if terms[i].TopologyKey == key {
			return true
		}
	}
	return false
}

// WorkloadOwnedLabel reports whether key is a label the workload stamps on
// every pod it renders (identity, revision hash, pairing protocol, pod-group):
// its value comes from the workload, never from the pod template.
func WorkloadOwnedLabel(key string) bool {
	switch key {
	case constants.InferenceServicePodLabelKey, constants.OMEComponentLabel,
		LabelManagedBy, LabelInstanceIdx, LabelInstanceIncarnation, LabelRunner,
		LabelRevisionHash, LabelPairingProtocol, LabelPodOrdinal, LabelPodGroup:
		return true
	}
	return false
}

// RevisionHashFromControllerRevisionName extracts the trailing
// hash segment from a ControllerRevision name of the form
// `<isvc>-<component>-<hash>`. Returns "" when the name doesn't
// match the expected shape. Used by the pod renderer to stamp
// ome.io/revision-hash from a target *appsv1.ControllerRevision and
// by the coordination layer to recover the hash for env-var
// injection.
func RevisionHashFromControllerRevisionName(name string) string {
	for i := len(name) - 1; i > 0; i-- {
		if name[i] == '-' {
			return name[i+1:]
		}
	}
	return ""
}

// ServingConditionType is the controller-owned readiness gate
// OMENative flips during drain, update, and migration. Render appends
// it to every Pod's ReadinessGates; the op layer toggles the
// corresponding PodCondition to gate EndpointSlice readiness.
const ServingConditionType corev1.PodConditionType = "ome.io/serving"
