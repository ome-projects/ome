package engine

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

// TestTheOwnerIsJudgedOnTheLosslessRead: the owner of a pinned move opts out
// of moves, or carries a malformed or another requester's migration request,
// and the cache the policy replays has not seen it. Nothing is written: the
// preflight judges the owner whose resourceVersion fences the write.
func TestTheOwnerIsJudgedOnTheLosslessRead(t *testing.T) {
	for _, tc := range []struct {
		name, key, value, want string
	}{
		{"opted out", constants.AlfredMovableAnnotationKey, "false", RejectNotMovable},
		{"malformed request", migrationRequestPrefix + "2f1c7c1e-8f5e-4d55-9a53-3c3f8b7c2d10", "{", "WorkloadBusy"},
		{"another requester's request", migrationRequestPrefix + "2f1c7c1e-8f5e-4d55-9a53-3c3f8b7c2d10", `{"schemaVersion":"v1"}`, "WorkloadBusy"},
	} {
		for _, cache := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/lagging cache=%t", tc.name, cache), func(t *testing.T) {
				d, cl, snap, c, cfg, a := pinnedFixture(t, false)
				if cache {
					d.CacheReader = frozenCache(t, cl.Client)
				}
				var owner v1beta1.InferenceService
				if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
					t.Fatal(err)
				}
				owner.Annotations = map[string]string{tc.key: tc.value}
				if err := cl.Client.Update(context.Background(), &owner); err != nil {
					t.Fatal(err)
				}
				_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
				got := decisionFor(t, decisions, "prod/a")
				if cl.patches != 0 || got.DispatchStatus == "submitted" {
					t.Fatalf("%+v patches=%d, want nothing written", got, cl.patches)
				}
				if cache && got.DispatchReason != tc.want {
					t.Fatalf("behind a lagging cache: %+v, want withheld %s", got, tc.want)
				}
			})
		}
	}
}

// TestAnOptOutDuringThePreflightIsSeen: the owner opts out while the move is
// preflighted, after its first lossless read. The final read, whose
// resourceVersion fences the write, sees it.
func TestAnOptOutDuringThePreflightIsSeen(t *testing.T) {
	d, cl, snap, c, cfg, a := pinnedFixture(t, false)
	replay := &stubPolicy{out: []policy.Candidate{c}}
	replay.onEvaluate = func() {
		if atomic.LoadInt64(&replay.calls) != 2 {
			return
		}
		var owner v1beta1.InferenceService
		if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
			t.Fatal(err)
		}
		owner.Annotations = map[string]string{constants.AlfredMovableAnnotationKey: "false"}
		if err := cl.Client.Update(context.Background(), &owner); err != nil {
			t.Fatal(err)
		}
	}
	d.Policies = []policy.Policy{replay}
	d.CacheReader = frozenCache(t, cl.Client)
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != RejectNotMovable || cl.patches != 0 {
		t.Fatalf("%+v patches=%d, want withheld %s", got, cl.patches, RejectNotMovable)
	}
}

// TestALosslessOwnerFallsBackToTheDefault: workloads are not movable by
// default and the owner removed its opt-in, which the cache has not seen.
// The move is withheld by the default.
func TestALosslessOwnerFallsBackToTheDefault(t *testing.T) {
	d, cl, _, c, cfg, a := pinnedFixture(t, false)
	notMovable := false
	cfg.DefaultMovable = &notMovable
	var owner v1beta1.InferenceService
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	owner.Annotations = map[string]string{constants.AlfredMovableAnnotationKey: "true"}
	if err := cl.Client.Update(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	d.CacheReader = frozenCache(t, cl.Client)
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	owner.Annotations = nil
	if err := cl.Client.Update(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != RejectNotMovable || cl.patches != 0 {
		t.Fatalf("%+v patches=%d, want withheld %s", got, cl.patches, RejectNotMovable)
	}
}
