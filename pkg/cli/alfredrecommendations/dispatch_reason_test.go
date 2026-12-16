package alfredrecommendations

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"k8s.io/utils/ptr"
)

// TestEveryDispatchReasonProjects checks the projector accepts every dispatch
// reason Alfred's dispatcher declares, and that the dispatcher writes none it
// does not declare. A reason missing from the whitelist would drop its whole
// row from the report.
func TestEveryDispatchReasonProjects(t *testing.T) {
	source, err := os.ReadFile("../../alfred/engine/dispatch_reasons.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^\s+reason[A-Za-z]+\s*=\s*"([A-Za-z]+)"`).FindAllSubmatch(source, -1)
	if len(declared) < 40 {
		t.Fatalf("found only %d dispatch reasons in engine/dispatch_reasons.go; the scan no longer matches it", len(declared))
	}
	for _, m := range declared {
		if !validDispatchReason(string(m[1])) {
			t.Errorf("dispatch reason %q is not projected", m[1])
		}
	}
	files, err := filepath.Glob("../../alfred/engine/dispatch*.go")
	if err != nil {
		t.Fatal(err)
	}
	// A capitalized word in quotes is a reason, wherever it is written,
	// unless it is one of these: object kinds, and the breaker's outcomes.
	literal := regexp.MustCompile(`"([A-Z][A-Za-z]+)"`)
	notReasons := map[string]bool{"InferenceService": true, "Node": true, "Pod": true, "SF": true}
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || filepath.Base(file) == "dispatch_reasons.go" {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range literal.FindAllSubmatch(source, -1) {
			if !notReasons[string(m[1])] {
				t.Errorf("%s writes the reason %q as a literal, not from engine/dispatch_reasons.go", filepath.Base(file), m[1])
			}
		}
	}
}

// TestEveryRejectReasonProjects checks the projector accepts every rejection
// reason Alfred's arbiter declares. A reason missing from the whitelist would
// drop its whole row from the report.
func TestEveryRejectReasonProjects(t *testing.T) {
	source, err := os.ReadFile("../../alfred/engine/arbiter.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^\s+Reject[A-Za-z]+\s*=\s*"([A-Za-z]+)"`)
	found := declared.FindAllSubmatch(source, -1)
	if len(found) < 15 {
		t.Fatalf("found only %d rejection reasons in engine/arbiter.go; the scan no longer matches it", len(found))
	}
	for _, m := range found {
		if !validReject(string(m[1])) {
			t.Errorf("rejection reason %q is not projected", m[1])
		}
	}
}

// TestEveryAdvisoryReasonProjects checks the projector accepts every advisory
// reason a policy can emit, and every policy name and cause. A value missing
// from the whitelist would drop its whole row from the report.
func TestEveryAdvisoryReasonProjects(t *testing.T) {
	source, err := os.ReadFile("../../alfred/policy/api.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^\s+(Advisory|Reason)[A-Za-z]+\s*=\s*"([A-Za-z]+)"`)
	found := 0
	for _, m := range declared.FindAllSubmatch(source, -1) {
		found++
		w := recommendationWire{Workload: "prod/svc", Instance: ptr.To(int32(0)), Component: "engine", Policy: "nodehealth", Reason: "NodeMaintenance", Outcome: "advisory"}
		if string(m[1]) == "Advisory" {
			w.AdvisoryReason = string(m[2])
		} else {
			w.Reason = string(m[2])
		}
		if _, ok := projectRow(w); !ok {
			t.Errorf("%s %q is not projected", m[1], m[2])
		}
	}
	if found < 15 {
		t.Fatalf("found only %d reasons in policy/api.go; the scan no longer matches it", found)
	}
	for _, policy := range []string{"defragmentation", "nodehealth", "tpudefragmentation", "domaindefragmentation", "migration-dispatch"} {
		w := recommendationWire{Workload: "prod/svc", Instance: ptr.To(int32(0)), Component: "engine", Policy: policy, Reason: "Fragmentation", Outcome: "advisory"}
		if _, ok := projectRow(w); !ok {
			t.Errorf("policy %q is not projected", policy)
		}
	}
}
