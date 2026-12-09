package schedulerrollout

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// shardEnv selects one share of the suite's cases for a run: "<i>/<n>"
// is share i of n, counted from 1. Unset or empty, every case runs. A CI
// job can set it to split the cases across parallel jobs.
const shardEnv = "OME_SCHEDULER_ROLLOUT_SHARD"

// A shard runs one of count shares. Shard 1 of 1 runs every case.
type caseShard struct {
	index int
	count int
}

var selectedShard = caseShard{index: 1, count: 1}

// TestMain reads the shard before any test starts a server, so a value
// the suite does not accept fails it at once.
func TestMain(m *testing.M) {
	selected, err := parseShard(os.Getenv(shardEnv))
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	selectedShard = selected
	os.Exit(m.Run())
}

func parseShard(value string) (caseShard, error) {
	if strings.TrimSpace(value) == "" {
		return caseShard{index: 1, count: 1}, nil
	}
	index, count, ok := strings.Cut(value, "/")
	i, errIndex := strconv.Atoi(strings.TrimSpace(index))
	n, errCount := strconv.Atoi(strings.TrimSpace(count))
	if !ok || errIndex != nil || errCount != nil || n < 1 || i < 1 || i > n {
		return caseShard{}, fmt.Errorf(
			"%s=%q is not accepted: set it to <i>/<n> with whole numbers 1 <= i <= n, or leave it unset to run every case",
			shardEnv, value)
	}
	return caseShard{index: i, count: n}, nil
}

// skipOutsideShard is the call every table of cases makes first in
// each case's subtest. It skips a case that belongs to another shard.
func skipOutsideShard(t *testing.T, caseID string) {
	t.Helper()
	owner := shardOf(t.Name(), caseID, selectedShard.count)
	if owner != selectedShard.index {
		t.Skipf("case %s is in shard %d of %d, this run is shard %d",
			caseID, owner, selectedShard.count, selectedShard.index)
	}
}

// Each case runs as a direct subtest of the group, with its ID as its name.
func (shard caseShard) ownsAnyCase(groupName string, caseIDs []string) bool {
	return slices.ContainsFunc(caseIDs, func(id string) bool {
		return shardOf(groupName+"/"+id, id, shard.count) == shard.index
	})
}

// The test name and case ID select the same shard on each run.
// Two tables can use the same ID and still distribute their cases independently.
func shardOf(testName, caseID string, count int) int {
	hash := sha256.New()
	hash.Write([]byte(testName))
	hash.Write([]byte{0})
	hash.Write([]byte(caseID))
	return int(binary.BigEndian.Uint64(hash.Sum(nil)[:8])%uint64(count)) + 1
}

func TestParseShard(t *testing.T) {
	for value, want := range map[string]caseShard{
		"":      {index: 1, count: 1},
		"  ":    {index: 1, count: 1},
		"1/1":   {index: 1, count: 1},
		"1/8":   {index: 1, count: 8},
		"8/8":   {index: 8, count: 8},
		" 3/8 ": {index: 3, count: 8},
	} {
		got, err := parseShard(value)
		require.NoError(t, err, value)
		require.Equal(t, want, got, value)
	}
	for _, value := range []string{"0/8", "9/8", "8", "a/b", "1/0", "-1/8", "1/8/9", "1.5/8", "/8", "1/"} {
		_, err := parseShard(value)
		require.ErrorContains(t, err, shardEnv+"=", value)
		require.ErrorContains(t, err, "<i>/<n> with whole numbers 1 <= i <= n", value)
		require.ErrorContains(t, err, "leave it unset to run every case", value)
	}
}

func TestShardRunsOnlyItsOwnCases(t *testing.T) {
	want, err := parseShard(os.Getenv(shardEnv))
	require.NoError(t, err)
	require.Equal(t, want, selectedShard)
	for _, tc := range []struct {
		id   string
		runs bool
	}{{"here", true}, {"elsewhere", false}} {
		t.Run(tc.id, func(t *testing.T) {
			saved := selectedShard
			t.Cleanup(func() { selectedShard = saved })
			index := shardOf(t.Name(), tc.id, 2)
			if !tc.runs {
				index = 3 - index
			}
			selectedShard = caseShard{index: index, count: 2}
			ran := false
			t.Cleanup(func() { require.Equal(t, tc.runs, ran) })
			skipOutsideShard(t, tc.id)
			ran = true
		})
	}
}

func TestShardSkipsAGroupWithNoAssignedCases(t *testing.T) {
	group := t.Name()
	require.False(t, caseShard{index: 1, count: 1}.ownsAnyCase(group, nil))
	const id = "case-a"
	t.Run(id, func(t *testing.T) {
		owner := shardOf(t.Name(), id, 2)
		other := caseShard{index: 3 - owner, count: 2}
		require.False(t, other.ownsAnyCase(group, []string{id}))
	})
}

func TestShardStartsAGroupWithAnAssignedCase(t *testing.T) {
	group := t.Name()
	ids := []string{"case-a", "case-b"}
	for _, id := range ids {
		t.Run(id, func(t *testing.T) {
			shard := caseShard{index: shardOf(t.Name(), id, 8), count: 8}
			require.True(t, shard.ownsAnyCase(group, ids))
		})
	}
}

func TestShardReadsTheTestNameAndTheCaseID(t *testing.T) {
	// Each input moves some case: a hash of one alone would keep every
	// row here in one shard.
	byName, byID := map[int]bool{}, map[int]bool{}
	for _, name := range []string{"TestA/case-1", "TestB/case-1", "TestC/case-1", "TestD/case-1"} {
		byName[shardOf(name, "case-1", 16)] = true
	}
	for _, id := range []string{"case-1", "case-2", "case-3", "case-4"} {
		byID[shardOf("TestA", id, 16)] = true
	}
	require.Greater(t, len(byName), 1)
	require.Greater(t, len(byID), 1)
	for count := 1; count <= 16; count++ {
		first := shardOf("TestA/case-1", "case-1", count)
		require.Equal(t, first, shardOf("TestA/case-1", "case-1", count), "count %d", count)
		require.GreaterOrEqual(t, first, 1)
		require.LessOrEqual(t, first, count)
	}
}
