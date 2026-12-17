package engine

import (
	"context"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/google/uuid"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestDispatchPayloadUsesExistingPublicWireContract(t *testing.T) {
	c := cand("prod/a", "source", "target")
	c.Reason = "node maintenance"
	e, err := newDispatchEntry(c, "isvc-uid", "a-engine", "ir-uid", "fingerprint", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := uuid.Parse(e.UUID); err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal([]byte(e.Payload), &fields); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"schemaVersion": "v1", "component": "engine", "instance": float64(0),
		"from_node": "source", "hint_target_nodes": []any{"target"},
		"reason": "node maintenance", "requested_at": "2026-01-01T12:00:00Z", "requested_by": "alfred",
	}
	if !reflect.DeepEqual(fields, want) {
		t.Fatalf("migration wire fields = %v, want %v", fields, want)
	}
	if e.Phase != "prepared" || e.LastAttempt != nil {
		t.Fatalf("new intent must not imply a write: %+v", e)
	}
}

func TestDispatchPatchIsAdditiveAndIdentityConditioned(t *testing.T) {
	_, reader, c := predictionFixture(t)
	cl := reader.Reader.(client.Client)
	var isvc v1beta1.InferenceService
	if err := cl.Get(context.Background(), c.Workload, &isvc); err != nil {
		t.Fatal(err)
	}
	isvc.Annotations = map[string]string{"user.example/note": "keep"}
	if err := cl.Update(context.Background(), &isvc); err != nil {
		t.Fatal(err)
	}
	original := isvc.DeepCopy()
	e, err := newDispatchEntry(c, isvc.UID, "a-engine", "ir-uid", "fingerprint", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if err := submitDispatch(context.Background(), cl, &isvc, e); err != nil {
		t.Fatal(err)
	}
	var got v1beta1.InferenceService
	if err := cl.Get(context.Background(), c.Workload, &got); err != nil {
		t.Fatal(err)
	}
	if got.Annotations["user.example/note"] != "keep" || got.Annotations["ome.io/migration-request-v1-"+e.UUID] != e.Payload || !reflect.DeepEqual(got.Spec, original.Spec) {
		t.Fatalf("unexpected mutation: %+v", got)
	}
	if err := submitDispatch(context.Background(), cl, &got, e); err != nil {
		t.Fatalf("identical retry: %v", err)
	}
	// A stale resource version must not silently overwrite a concurrent edit.
	other := e
	other.UUID = uuid.NewString()
	if err := submitDispatch(context.Background(), cl, original, other); err == nil {
		t.Fatal("stale patch accepted")
	}
	e.Payload = `{}`
	if err := submitDispatch(context.Background(), cl, &got, e); err == nil {
		t.Fatal("different value replaced existing UUID")
	}
}

func TestDispatchEntryRejectsInvalidWireInputs(t *testing.T) {
	for _, mutate := range []func(*policy.Candidate){
		func(c *policy.Candidate) { c.Instance = -1 },
		func(c *policy.Candidate) { c.HintTargetNodes = []string{"source"} },
		func(c *policy.Candidate) { c.Component = "unknown" },
	} {
		c := cand("prod/a", "source", "target")
		mutate(&c)
		if _, err := newDispatchEntry(c, types.UID("owner"), "a-engine", types.UID("ir"), "fingerprint", metav1.NewTime(testNow).Time); err == nil {
			t.Fatalf("accepted invalid candidate: %+v", c)
		}
	}
}

// TestDispatchPayloadKeepsVersion1Bytes pins the bytes a move without a
// required target or a placement timeout is written as. The expected payloads
// are those Alfred wrote before version 2 existed.
func TestDispatchPayloadKeepsVersion1Bytes(t *testing.T) {
	at := time.Date(2026, 1, 1, 12, 0, 0, 123456789, time.UTC)
	maintenance := cand("prod/a", "source", "target", "target-2")
	maintenance.Reason = policy.ReasonNodeMaintenance
	domain := cand("prod/b", "n1")
	domain.HintTargetNodes, domain.Reason, domain.Instance = nil, policy.ReasonDomainFragmentation, 3
	domain.Beneficiary = "prod/gang/engine/0"
	for _, tc := range []struct {
		c    policy.Candidate
		want string
	}{
		{maintenance, `{"schemaVersion":"v1","component":"engine","instance":0,"from_node":"source","hint_target_nodes":["target","target-2"],"reason":"NodeMaintenance","requested_at":"2026-01-01T12:00:00.123456789Z","requested_by":"alfred"}`},
		{domain, `{"schemaVersion":"v1","component":"engine","instance":3,"from_node":"n1","reason":"DomainFragmentation","requested_at":"2026-01-01T12:00:00.123456789Z","requested_by":"alfred"}`},
	} {
		e, err := newDispatchEntry(tc.c, "uid", "ir", "ir-uid", "fp", at)
		if err != nil {
			t.Fatal(err)
		}
		if e.Payload != tc.want {
			t.Fatalf("payload = %s\nwant      %s", e.Payload, tc.want)
		}
	}
}

func pinnedCandidate(workload, from string, hints ...string) policy.Candidate {
	c := cand(workload, from, hints...)
	c.Policy, c.Reason = "domaindefragmentation", policy.ReasonDomainFragmentation
	c.RequiredTarget = &snapshot.MigrationTarget{TopologyKey: "example.com/rack", Values: []string{"r7"}}
	c.PlacementTimeout = 5 * time.Minute
	return c
}

func TestDispatchPayloadWritesVersion2ForARequiredTargetOrATimeout(t *testing.T) {
	both := pinnedCandidate("prod/a", "n17", "n42")
	targetOnly := both
	targetOnly.PlacementTimeout = 0
	timeoutOnly := both
	timeoutOnly.RequiredTarget = nil
	for _, tc := range []struct {
		name string
		c    policy.Candidate
		want string
	}{
		{"required target and timeout", both, `{"schemaVersion":"v2","component":"engine","instance":0,"from_node":"n17","hint_target_nodes":["n42"],"required_target":{"topology_key":"example.com/rack","values":["r7"]},"placement_timeout_seconds":300,"reason":"DomainFragmentation","requested_at":"2026-01-01T12:00:00Z","requested_by":"alfred"}`},
		{"required target", targetOnly, `{"schemaVersion":"v2","component":"engine","instance":0,"from_node":"n17","hint_target_nodes":["n42"],"required_target":{"topology_key":"example.com/rack","values":["r7"]},"reason":"DomainFragmentation","requested_at":"2026-01-01T12:00:00Z","requested_by":"alfred"}`},
		{"timeout", timeoutOnly, `{"schemaVersion":"v2","component":"engine","instance":0,"from_node":"n17","hint_target_nodes":["n42"],"placement_timeout_seconds":300,"reason":"DomainFragmentation","requested_at":"2026-01-01T12:00:00Z","requested_by":"alfred"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e, err := newDispatchEntry(tc.c, "uid", "ir", "ir-uid", "fp", testNow)
			if err != nil {
				t.Fatal(err)
			}
			if e.Payload != tc.want {
				t.Fatalf("payload = %s\nwant      %s", e.Payload, tc.want)
			}
			// A retried or reported journal entry keeps the target and timeout.
			got := entryCandidate(e)
			if diff := cmp.Diff(tc.c.RequiredTarget, got.RequiredTarget); diff != "" {
				t.Errorf("required target (-want +got):\n%s", diff)
			}
			if got.PlacementTimeout != tc.c.PlacementTimeout {
				t.Errorf("placement timeout = %s, want %s", got.PlacementTimeout, tc.c.PlacementTimeout)
			}
		})
	}
}

// TestJournalPayloadVersionFollowsItsFields: a journal payload whose version
// does not match its fields is invalid, so it is never written or retried.
func TestJournalPayloadVersionFollowsItsFields(t *testing.T) {
	e, err := newDispatchEntry(pinnedCandidate("prod/a", "n17", "n42"), "uid", "ir", "ir-uid", "fp", testNow)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := requestForEntry(e); err != nil {
		t.Fatalf("valid version 2 payload rejected: %v", err)
	}
	for name, payload := range map[string]string{
		"version 1 with a required target": strings.Replace(e.Payload, `"schemaVersion":"v2"`, `"schemaVersion":"v1"`, 1),
		"version 2 without its fields": strings.NewReplacer(`"required_target":{"topology_key":"example.com/rack","values":["r7"]},`, "",
			`"placement_timeout_seconds":300,`, "").Replace(e.Payload),
	} {
		bad := e
		bad.Payload = payload
		if _, err := requestForEntry(bad); err == nil {
			t.Fatalf("%s accepted: %s", name, payload)
		}
	}
}
