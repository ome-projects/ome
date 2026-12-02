package routing

import "testing"

// A probe checks accepted and gated HTTP status codes in order.

var statusListsLockRows = []struct {
	name   string
	accept []int
	gate   []int
	want   string
}{
	{name: "single code in each list passes", accept: []int{200}, gate: []int{500}},
	{name: "lowest and highest accept codes pass", accept: []int{100, 599}, gate: []int{200, 500}},
	{name: "lowest and highest gate codes pass", accept: []int{200}, gate: []int{100, 599}},
	{name: "repeated code in one list passes", accept: []int{200, 200}, gate: []int{500, 500}},
	{name: "several failure codes pass", accept: []int{200, 204}, gate: []int{500, 502, 503}},
	{name: "forbidden codes in the accept list pass", accept: []int{401, 403, 429}, gate: []int{500}},

	{name: "empty accept list names the accept list", accept: []int{}, gate: []int{500},
		want: "routing.probe.acceptStatuses is required when routing.probe.path is set"},
	{name: "missing accept list names the accept list", gate: []int{500},
		want: "routing.probe.acceptStatuses is required when routing.probe.path is set"},
	{name: "missing gate list names the gate list", accept: []int{200},
		want: "routing.probe.gateStatuses is required when routing.probe.path is set"},
	{name: "both lists missing names the accept list first",
		want: "routing.probe.acceptStatuses is required when routing.probe.path is set"},

	{name: "empty gate list names the gate list", accept: []int{200}, gate: []int{},
		want: "routing.probe.gateStatuses is required when routing.probe.path is set"},
	{name: "accept code below 100 names the code", accept: []int{99}, gate: []int{500},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 99"},
	{name: "accept code above 599 names the code", accept: []int{600}, gate: []int{500},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 600"},
	{name: "negative accept code names the code", accept: []int{-1}, gate: []int{500},
		want: "routing.probe.acceptStatuses contains invalid HTTP status -1"},
	{name: "first bad accept code in list order is named", accept: []int{600, 99}, gate: []int{500},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 600"},

	{name: "bad code after a valid accept code is reported", accept: []int{200, 600}, gate: []int{503},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 600"},
	{name: "gate code below 100 names the code", accept: []int{200}, gate: []int{99},
		want: "routing.probe.gateStatuses contains invalid HTTP status 99"},
	{name: "gate code above 599 names the code", accept: []int{200}, gate: []int{600},
		want: "routing.probe.gateStatuses contains invalid HTTP status 600"},

	{name: "gate code 401 is refused", accept: []int{200}, gate: []int{401},
		want: "routing.probe.gateStatuses must not contain 401"},
	{name: "gate code 403 is refused", accept: []int{200}, gate: []int{403},
		want: "routing.probe.gateStatuses must not contain 403"},
	{name: "gate code 429 is refused", accept: []int{200}, gate: []int{429},
		want: "routing.probe.gateStatuses must not contain 429"},
	{name: "forbidden gate code beats a later out-of-range code", accept: []int{200}, gate: []int{429, 99},
		want: "routing.probe.gateStatuses must not contain 429"},
	{name: "out-of-range gate code beats a later forbidden code", accept: []int{200}, gate: []int{99, 429},
		want: "routing.probe.gateStatuses contains invalid HTTP status 99"},

	{name: "code in both lists names the code", accept: []int{200}, gate: []int{200},
		want: "routing.probe: status 200 is in both acceptStatuses and gateStatuses"},
	{name: "later accept code also appears in the gate list", accept: []int{204, 503}, gate: []int{500, 503},
		want: "routing.probe: status 503 is in both acceptStatuses and gateStatuses"},
	{name: "shared code is reported in accept list order", accept: []int{200, 500}, gate: []int{500, 200},
		want: "routing.probe: status 200 is in both acceptStatuses and gateStatuses"},
	{name: "shared code later in the gate list is named", accept: []int{500}, gate: []int{200, 500},
		want: "routing.probe: status 500 is in both acceptStatuses and gateStatuses"},

	{name: "missing gate list beats a bad accept code", accept: []int{99},
		want: "routing.probe.gateStatuses is required when routing.probe.path is set"},
	{name: "missing accept list beats a bad gate code", gate: []int{600},
		want: "routing.probe.acceptStatuses is required when routing.probe.path is set"},
	{name: "bad accept code beats a bad gate code", accept: []int{99}, gate: []int{600},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 99"},
	{name: "bad accept code beats a forbidden gate code", accept: []int{99}, gate: []int{429},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 99"},
	{name: "bad accept code beats a shared code", accept: []int{99}, gate: []int{99},
		want: "routing.probe.acceptStatuses contains invalid HTTP status 99"},
	{name: "bad gate code beats a shared code", accept: []int{200}, gate: []int{200, 600},
		want: "routing.probe.gateStatuses contains invalid HTTP status 600"},
	{name: "forbidden gate code beats a shared code", accept: []int{429}, gate: []int{429},
		want: "routing.probe.gateStatuses must not contain 429"},
}

// TestProbeConfig_ValidateStatusLists_RulesLock checks the first error reported
// for each pair of lists and accepts pairs that meet all the rules.
func TestProbeConfig_ValidateStatusLists_RulesLock(t *testing.T) {
	for _, row := range statusListsLockRows {
		t.Run(row.name, func(t *testing.T) {
			probe := ProbeConfig{AcceptStatuses: row.accept, GateStatuses: row.gate}
			err := probe.validateStatusLists()
			if row.want == "" {
				if err != nil {
					t.Fatalf("validateStatusLists() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("validateStatusLists() = nil, want %q", row.want)
			}
			if got := err.Error(); got != row.want {
				t.Fatalf("validateStatusLists() = %q, want %q", got, row.want)
			}
		})
	}
}
