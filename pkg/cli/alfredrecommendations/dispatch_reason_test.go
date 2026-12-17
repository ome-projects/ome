package alfredrecommendations

import (
	"fmt"
	"go/scanner"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"k8s.io/utils/ptr"
)

func checkDispatchProjection(t *testing.T, code string) {
	t.Helper()
	row := fmt.Sprintf(`[{"workload":"prod/chat","component":"engine","instance":0,
		"policy":"nodehealth","reason":"NodeUnhealthy","outcome":"stalled",
		"dispatchStatus":"stalled","dispatchReason":%q}]`, code)
	got := projectFixture(cycle(row)).Content.Recommendations
	if len(got) != 1 || got[0].DispatchReason != code {
		t.Errorf("dispatch reason %q: %+v", code, got)
	}
}

// TestEveryDispatchReasonProjects checks the projector accepts every dispatch
// reason Alfred's dispatcher declares. A reason missing from the whitelist
// would drop its whole row from the report.
func TestEveryDispatchReasonProjects(t *testing.T) {
	source, err := os.ReadFile("../../alfred/engine/dispatch_reasons.go")
	if err != nil {
		t.Fatal(err)
	}
	declared := regexp.MustCompile(`(?m)^\s+reason[A-Za-z]+\s*=\s*"([A-Za-z]+)"`).FindAllSubmatch(source, -1)
	if len(declared) < 50 {
		t.Fatalf("found only %d dispatch reasons in engine/dispatch_reasons.go; the scan no longer matches it", len(declared))
	}
	for _, m := range declared {
		checkDispatchProjection(t, string(m[1]))
	}
}

// TestDispatcherUsesDeclaredReasonConstants flags capitalized string literals
// in dispatcher source files outside dispatch_reasons.go so new dispatch
// reasons are declared in one place rather than written inline.
func TestDispatcherUsesDeclaredReasonConstants(t *testing.T) {
	files, err := filepath.Glob("../../alfred/engine/dispatch*.go")
	if err != nil || len(files) == 0 {
		t.Fatalf("dispatcher files %v: %v", files, err)
	}
	capitalizedWord := regexp.MustCompile(`^[A-Z][A-Za-z]+$`)
	notReasons := map[string]bool{"InferenceService": true, "Node": true, "Pod": true, "SF": true}
	fset := token.NewFileSet()
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") || filepath.Base(file) == "dispatch_reasons.go" {
			continue
		}
		source, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		var s scanner.Scanner
		s.Init(fset.AddFile(file, fset.Base(), len(source)), source, nil, 0)
		for {
			_, tok, lit := s.Scan()
			if tok == token.EOF {
				break
			}
			if tok != token.STRING {
				continue
			}
			val, err := strconv.Unquote(lit)
			if err != nil || !capitalizedWord.MatchString(val) || notReasons[val] {
				continue
			}
			t.Errorf("%s writes capitalized literal %q outside engine/dispatch_reasons.go", filepath.Base(file), val)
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
