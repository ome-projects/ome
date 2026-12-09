package rolloutspec

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseScenarioShard(t *testing.T) {
	for value, want := range map[string]ScenarioShard{
		"":      {Index: 1, Count: 1},
		"  ":    {Index: 1, Count: 1},
		"1/1":   {Index: 1, Count: 1},
		"1/2":   {Index: 1, Count: 2},
		"2/2":   {Index: 2, Count: 2},
		" 3/3 ": {Index: 3, Count: 3},
	} {
		got, err := ParseScenarioShard(value)
		require.NoError(t, err, value)
		require.Equal(t, want, got, value)
	}
	for _, value := range []string{"0/2", "3/2", "2", "a/b", "1/0", "-1/2", "1/2/3"} {
		_, err := ParseScenarioShard(value)
		require.Error(t, err, value)
	}
}

func TestScenarioShardFromEnv(t *testing.T) {
	t.Setenv(ScenarioShardEnv, "")
	whole, err := ScenarioShardFromEnv()
	require.NoError(t, err)
	require.Equal(t, ScenarioShard{Index: 1, Count: 1}, whole)
	t.Setenv(ScenarioShardEnv, "2/3")
	part, err := ScenarioShardFromEnv()
	require.NoError(t, err)
	require.Equal(t, ScenarioShard{Index: 2, Count: 3}, part)
	t.Setenv(ScenarioShardEnv, "4/3")
	_, err = ScenarioShardFromEnv()
	require.Error(t, err)
}

// Every position of a corpus belongs to exactly one of the parts, and the
// parts differ in size by at most one position.
func TestScenarioShardsPartitionEveryPosition(t *testing.T) {
	const positions = 1001
	for count := 1; count <= 5; count++ {
		sizes := make([]int, count)
		for position := range positions {
			owners := 0
			for index := 1; index <= count; index++ {
				if (ScenarioShard{Index: index, Count: count}).Owns(position) {
					owners++
					sizes[index-1]++
				}
			}
			require.Equal(t, 1, owners, "count %d position %d", count, position)
		}
		for _, size := range sizes {
			require.LessOrEqual(t, positions/count, size)
			require.LessOrEqual(t, size, positions/count+1)
		}
	}
	require.True(t, (ScenarioShard{Index: 1, Count: 1}).Owns(0))
	require.True(t, (ScenarioShard{Index: 1, Count: 1}).Owns(positions))
}
