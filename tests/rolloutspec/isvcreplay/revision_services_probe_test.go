package isvcreplay_test

import (
	"regexp"
	"strings"
	"testing"
)

// revisionServicesScenarios are the walks in which the replica controller's
// stand-in creates a peer's per-revision Services ahead of any pod of the
// revision, and the pass must leave them: the member's replica still rolls
// toward that revision, so a pod it renders next names them.
var revisionServicesScenarios = []string{
	"prefill-decode-canary-stopped-with-no-canary-pod-keeps-the-new-revisions-services",
}

var serviceWriteLine = regexp.MustCompile(`^tick=(\d+) service (create|delete) name=(\S+)`)

// TestARollTargetsServicesStayWhileNoPodRunsIt holds the pass to the one
// rule both writers of a revision's Services follow: a revision a member's
// replica rolls toward keeps its routing and headless Service with no pod
// behind them. In each walk the stand-in creates version 2's four Services
// once; afterwards no pass deletes them and no later pass creates them
// again, so the trace carries one create per name and no delete.
func TestARollTargetsServicesStayWhileNoPodRunsIt(t *testing.T) {
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range revisionServicesScenarios {
		tc, ok := byName[name]
		if !ok {
			t.Fatalf("scenario %s is not in the corpus", name)
		}
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			trace := runScenario(t, tc.scenario)
			creates := map[string][]string{}
			var deletes []string
			for _, line := range strings.Split(trace, "\n") {
				m := serviceWriteLine.FindStringSubmatch(line)
				if m == nil {
					continue
				}
				switch m[2] {
				case "create":
					creates[m[3]] = append(creates[m[3]], "tick "+m[1])
				case "delete":
					deletes = append(deletes, "tick "+m[1]+" "+m[3])
				}
			}
			if len(creates) == 0 {
				t.Fatalf("the trace shows no Service create; the stand-in did not run")
			}
			for svc, ticks := range creates {
				if len(ticks) > 1 {
					t.Errorf("%s was created %d times (%s); a Service a replica's roll target names is created once", svc, len(ticks), strings.Join(ticks, ", "))
				}
			}
			if len(deletes) > 0 {
				t.Errorf("%d Service delete(s) while every revision is still a replica's roll target or has a pod:\n%s", len(deletes), strings.Join(deletes, "\n"))
			}
		})
	}
}
