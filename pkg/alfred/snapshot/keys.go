package snapshot

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func gangKey(workload types.NamespacedName, component v1beta1.ComponentType, index int32) string {
	return fmt.Sprintf("%s/%s/%d", workload, component, index)
}

// Beneficiary is what a domain move makes room for: one Instance of a waiting
// gang, and the domain the move frees for it. Its String form,
// "<namespace>/<name>/<component>/<index>@<domain>", is what a candidate and
// the journal carry.
type Beneficiary struct {
	Workload  types.NamespacedName
	Component v1beta1.ComponentType
	Instance  int32
	Domain    string
}

func (b Beneficiary) String() string {
	return gangKey(b.Workload, b.Component, b.Instance) + "@" + b.Domain
}

// ParseBeneficiary reads the String form of a Beneficiary.
func ParseBeneficiary(s string) (Beneficiary, bool) {
	gang, domain, ok := strings.Cut(s, "@")
	if !ok || domain == "" {
		return Beneficiary{}, false
	}
	parts := strings.Split(gang, "/")
	if len(parts) != 4 || slices.Contains(parts, "") {
		return Beneficiary{}, false
	}
	index, err := strconv.ParseInt(parts[3], 10, 32)
	if err != nil || index < 0 {
		return Beneficiary{}, false
	}
	return Beneficiary{
		Workload:  types.NamespacedName{Namespace: parts[0], Name: parts[1]},
		Component: v1beta1.ComponentType(parts[2]),
		Instance:  int32(index),
		Domain:    domain,
	}, true
}

// TargetHoldoffKey is the key of ClusterSnapshot.TargetHoldoffs for one value
// of a topology key.
func TargetHoldoffKey(topologyKey, value string) string {
	return topologyKey + "=" + value
}
