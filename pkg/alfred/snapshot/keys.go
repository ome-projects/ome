package snapshot

import (
	"fmt"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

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
	return fmt.Sprintf("%s/%s/%s/%d@%s", b.Workload.Namespace, b.Workload.Name, b.Component, b.Instance, b.Domain)
}

// ParseBeneficiary reads the String form of a Beneficiary.
func ParseBeneficiary(s string) (Beneficiary, bool) {
	gang, domain, ok := strings.Cut(s, "@")
	parts := strings.Split(gang, "/")
	if !ok || domain == "" || len(parts) != 4 || parts[0] == "" || parts[1] == "" || parts[2] == "" {
		return Beneficiary{}, false
	}
	index, err := strconv.ParseInt(parts[3], 10, 32)
	if err != nil || index < 0 {
		return Beneficiary{}, false
	}
	return Beneficiary{Workload: types.NamespacedName{Namespace: parts[0], Name: parts[1]},
		Component: v1beta1.ComponentType(parts[2]), Instance: int32(index), Domain: domain}, true
}

// TargetHoldoffKey is the key of ClusterSnapshot.TargetHoldoffs for one value
// of a topology key.
func TargetHoldoffKey(topologyKey, value string) string {
	return topologyKey + "=" + value
}
