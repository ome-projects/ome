package rolloutspec

import (
	"fmt"
	"os"
	"strconv"
	"strings"
)

// ScenarioShardEnv selects one part of a scenario corpus for the tests that
// replay every scenario: "k/n" is the k-th of n parts, counted from 1, and
// an unset or empty value is the whole corpus. The lock's CI jobs set it so
// that one test's scenarios spread over several jobs.
const ScenarioShardEnv = "ROLLOUT_LOCK_SCENARIO_SHARD"

// ScenarioShard is one part of a corpus dealt out Count ways; Index counts
// from 1. The whole corpus is part 1 of 1.
type ScenarioShard struct {
	Index int
	Count int
}

// ScenarioShardFromEnv reads ScenarioShardEnv.
func ScenarioShardFromEnv() (ScenarioShard, error) {
	return ParseScenarioShard(os.Getenv(ScenarioShardEnv))
}

// ParseScenarioShard reads "k/n" with 1 <= k <= n; "" is the whole corpus.
func ParseScenarioShard(value string) (ScenarioShard, error) {
	if strings.TrimSpace(value) == "" {
		return ScenarioShard{Index: 1, Count: 1}, nil
	}
	index, count, ok := strings.Cut(value, "/")
	k, errIndex := strconv.Atoi(strings.TrimSpace(index))
	n, errCount := strconv.Atoi(strings.TrimSpace(count))
	if !ok || errIndex != nil || errCount != nil || n < 1 || k < 1 || k > n {
		return ScenarioShard{}, fmt.Errorf("%s=%q: want k/n with 1 <= k <= n", ScenarioShardEnv, value)
	}
	return ScenarioShard{Index: k, Count: n}, nil
}

// Owns reports whether the scenario at this position of the corpus, counted
// from 0, belongs to the shard. Positions are dealt round-robin, so every
// position belongs to exactly one of the Count parts and a corpus sorted by
// name spreads each scenario family over all of them.
func (s ScenarioShard) Owns(position int) bool {
	return position%s.Count == s.Index-1
}
