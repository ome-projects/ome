package rolloutspec

import (
	"slices"
)

// sortedKeys lists a map's keys in order.
func sortedKeys[K ~string, V any](set map[K]V) []K {
	out := make([]K, 0, len(set))
	for key := range set {
		out = append(out, key)
	}
	slices.Sort(out)
	return out
}
