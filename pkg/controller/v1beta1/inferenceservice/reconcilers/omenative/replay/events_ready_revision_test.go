package replay

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestReadinessUsesBothTheRevisionAndOrdinal(t *testing.T) {
	walk := podDeletionWalk + `  - tick: 2
    events: [{"spec.revision[new]": {component: engine, image: registry.example.com/runtime:v2}}]
  - tick: 3
    events: [{member.surgePodCreated: {component: engine, index: 0, ordinal: 1}}]
  - tick: 4
    events: [{member.readyOnTarget: {component: engine, index: 0, ordinal: 0, image: registry.example.com/runtime:v2}}]
`
	_, err := runWalk(t, walk, nil)
	require.ErrorContains(t, err, "no matching pod on revision")
}
