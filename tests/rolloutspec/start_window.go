package rolloutspec

import (
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

// ClusterStartSlack is the time a real cluster gets to schedule a pod and
// publish its endpoint.
const ClusterStartSlack = 30 * time.Second

// ClusterStartWindow is how long a pod may take to start on a real cluster:
// its declared sleep, 15 seconds at least, plus the slack. Two environment
// settings change the 15 seconds and scale the slack.
func ClusterStartWindow(delay time.Duration) time.Duration {
	minimum := FixtureNumber("OME_TEST_STARTUP_DELAY_S", 15)
	multiplier := max(1, FixtureNumber("OME_TEST_TIMEOUT_MULT", 1))
	return max(delay, time.Duration(minimum)*time.Second) + time.Duration(multiplier*float64(ClusterStartSlack))
}

// FixtureNumber reads a numeric override of a setting from the environment.
func FixtureNumber(key string, fallback float64) float64 {
	raw, set := os.LookupEnv(key)
	if !set {
		return fallback
	}
	n, err := strconv.ParseFloat(strings.TrimSpace(raw), 64)
	if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
		return fallback
	}
	return n
}
