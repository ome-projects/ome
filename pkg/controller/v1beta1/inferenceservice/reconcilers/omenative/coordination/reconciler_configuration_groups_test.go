package coordination

import (
	"flag"
	"fmt"
	"strconv"
	"strings"
	"testing"
)

// RunConfigurations reads each configuration in input order after its group finishes.
// A group holds at most four results in a normal run and sixteen in a full run.
func RunConfigurations[C, R any](t *testing.T, configs []C, full bool, name func(C) string, run func(*testing.T, int, C) R, record func(C, R)) {
	t.Helper()
	size := 4
	if full {
		size = 16
	}
	for start := 0; start < len(configs); start += size {
		group := configs[start:min(start+size, len(configs))]
		results := make([]*R, len(group))
		t.Run(fmt.Sprintf("group-%d", start/size+1), func(t *testing.T) {
			for i, cfg := range group {
				t.Run(name(cfg), func(t *testing.T) {
					t.Parallel()
					result := run(t, start+i, cfg)
					results[i] = &result
				})
			}
		})
		for i, result := range results {
			if result != nil {
				record(group[i], *result)
			}
		}
	}
}

func TestConfigurationGroupSize(t *testing.T) {
	t.Parallel()
	for _, full := range []bool{false, true} {
		t.Run("full="+strconv.FormatBool(full), func(t *testing.T) {
			checkConfigurationGroupSize(t, full)
		})
	}
}

func checkConfigurationGroupSize(t *testing.T, full bool) {
	t.Helper()
	size := 4
	if full {
		size = 16
	}
	configs := make([]int, size+1)
	for i := range configs {
		configs[i] = i
	}

	// Go starts the parallel children after their parent has named every child in the group.
	namedThrough, recorded, previous := 0, 0, -1
	RunConfigurations(t, configs, full, func(i int) string {
		namedThrough = i + 1
		return strconv.Itoa(i)
	}, func(_ *testing.T, _, _ int) int {
		return namedThrough
	}, func(i, named int) {
		want := size
		if i == size {
			want = len(configs)
		}
		if i <= previous || named != want {
			t.Errorf("read configuration %d after %d with %d named, want %d named", i, previous, named, want)
		}
		previous = i
		recorded++
	})
	// A subtest filter can select part of a group.
	filtered := strings.Contains(flag.Lookup("test.run").Value.String(), "/") || strings.Contains(flag.Lookup("test.skip").Value.String(), "/")
	if !filtered && recorded != len(configs) {
		t.Errorf("read %d configurations, want %d", recorded, len(configs))
	}
}
