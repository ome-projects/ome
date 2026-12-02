// Package testetcd configures local test servers that share a host.
package testetcd

import (
	"os"
	"strings"
)

// Both values are in milliseconds. A shared host can pause etcd between heartbeats.
var timings = [...]struct{ flag, value string }{
	{"heartbeat-interval", "500"},
	{"election-timeout", "5000"},
}

func envKey(flag string) string {
	return "ETCD_" + strings.ToUpper(strings.ReplaceAll(flag, "-", "_"))
}

// SetFlags configures one server. Etcd rejects a flag supplied on both its command line and its environment.
func SetFlags(set func(flag, value string)) {
	for _, timing := range timings {
		if os.Getenv(envKey(timing.flag)) != timing.value {
			set(timing.flag, timing.value)
		}
	}
}

// SetEnvironment covers every etcd child of a suite, including servers built inside the command under test.
func SetEnvironment() error {
	for _, timing := range timings {
		if err := os.Setenv(envKey(timing.flag), timing.value); err != nil {
			return err
		}
	}
	return nil
}
