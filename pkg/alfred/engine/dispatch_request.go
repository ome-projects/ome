package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const migrationRequestPrefix = "ome.io/migration-request-v1-"

// migrationRequest is the public wire API: version 1, or version 2, which
// adds a required target and a placement timeout. Keeping the wire boundary
// here avoids linking Alfred to the controller implementation.
type migrationRequest struct {
	SchemaVersion           string                   `json:"schemaVersion"`
	Component               string                   `json:"component"`
	Instance                int32                    `json:"instance"`
	FromNode                string                   `json:"from_node"`
	HintTargetNodes         []string                 `json:"hint_target_nodes,omitempty"`
	RequiredTarget          *migrationRequiredTarget `json:"required_target,omitempty"`
	PlacementTimeoutSeconds int64                    `json:"placement_timeout_seconds,omitempty"`
	Reason                  string                   `json:"reason,omitempty"`
	RequestedAt             string                   `json:"requested_at,omitempty"`
	RequestedBy             string                   `json:"requested_by,omitempty"`
}

// migrationRequiredTarget confines the replacement to the nodes whose label
// TopologyKey has one of Values.
type migrationRequiredTarget struct {
	TopologyKey string   `json:"topology_key"`
	Values      []string `json:"values"`
}

// needsMigrationV2 reports whether c can only be requested as version 2.
func needsMigrationV2(c policy.Candidate) bool {
	return c.RequiredTarget != nil || c.PlacementTimeout != 0
}

func newDispatchEntry(c policy.Candidate, owner types.UID, irName string, irUID types.UID, fingerprint string, now time.Time) (dispatchEntry, error) {
	req := migrationRequest{SchemaVersion: snapshot.MigrationRequestV1, Component: string(c.Component), Instance: c.Instance, FromNode: c.FromNode,
		HintTargetNodes: append([]string(nil), c.HintTargetNodes...), Reason: c.Reason, RequestedAt: now.UTC().Format(time.RFC3339Nano), RequestedBy: "alfred"}
	if needsMigrationV2(c) {
		req.SchemaVersion = snapshot.MigrationRequestV2
		req.PlacementTimeoutSeconds = int64(c.PlacementTimeout / time.Second)
		if t := c.RequiredTarget; t != nil {
			req.RequiredTarget = &migrationRequiredTarget{TopologyKey: t.TopologyKey, Values: append([]string(nil), t.Values...)}
		}
	}
	if err := req.validate(); err != nil {
		return dispatchEntry{}, err
	}
	raw, err := json.Marshal(req)
	if err != nil || len(raw) > 4096 {
		return dispatchEntry{}, fmt.Errorf("invalid bounded migration payload")
	}
	return dispatchEntry{UUID: uuid.NewString(), Workload: c.Workload, WorkloadUID: owner, IRName: irName, IRUID: irUID,
		Component: c.Component, Instance: c.Instance, FromNode: c.FromNode, Payload: string(raw), CreatedAt: now, Phase: dispatchPrepared, SourceFingerprint: fingerprint}, nil
}

// validate checks a request Alfred writes. Its version follows from its
// fields: version 2 exactly when it carries a version 2 field.
func (r migrationRequest) validate() error {
	version := snapshot.MigrationRequestV1
	if r.RequiredTarget != nil || r.PlacementTimeoutSeconds != 0 {
		version = snapshot.MigrationRequestV2
	}
	if r.SchemaVersion != version {
		return fmt.Errorf("migration schema version does not match its fields")
	}
	if r.Instance < 0 || len(validation.IsDNS1123Subdomain(r.FromNode)) != 0 {
		return fmt.Errorf("invalid migration source")
	}
	switch v1beta1.ComponentType(r.Component) {
	case v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent:
	default:
		return fmt.Errorf("unsupported migration component")
	}
	if len(r.HintTargetNodes) > 8 {
		return fmt.Errorf("too many migration hints")
	}
	seen := map[string]bool{}
	for _, hint := range r.HintTargetNodes {
		if hint == r.FromNode || seen[hint] || len(validation.IsDNS1123Subdomain(hint)) != 0 {
			return fmt.Errorf("invalid migration hint")
		}
		seen[hint] = true
	}
	return nil
}

func requestForEntry(e dispatchEntry) (migrationRequest, error) {
	var r migrationRequest
	decoder := json.NewDecoder(strings.NewReader(e.Payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&r); err != nil {
		return r, err
	}
	if err := r.validate(); err != nil {
		return r, err
	}
	if r.Component != string(e.Component) || r.Instance != e.Instance || r.FromNode != e.FromNode || r.RequestedBy != "alfred" || r.RequestedAt != e.CreatedAt.UTC().Format(time.RFC3339Nano) {
		return r, fmt.Errorf("journal payload identity mismatch")
	}
	return r, nil
}

// submitDispatch never updates the object wholesale. Both UID and resource
// version are tested atomically by the API server before adding one key.
func submitDispatch(ctx context.Context, writer client.Client, owner *v1beta1.InferenceService, e dispatchEntry) error {
	if owner.UID == "" || owner.UID != e.WorkloadUID || owner.ResourceVersion == "" || client.ObjectKeyFromObject(owner) != e.Workload {
		return fmt.Errorf("source owner identity mismatch")
	}
	if _, err := requestForEntry(e); err != nil {
		return err
	}
	key := migrationRequestPrefix + e.UUID
	if existing, ok := owner.Annotations[key]; ok {
		if existing == e.Payload {
			return nil
		}
		return fmt.Errorf("migration UUID already has a different payload")
	}
	ops := []map[string]any{{"op": "test", "path": "/metadata/uid", "value": string(owner.UID)}, {"op": "test", "path": "/metadata/resourceVersion", "value": owner.ResourceVersion}}
	if owner.Annotations == nil {
		ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations", "value": map[string]string{}})
	}
	path := strings.ReplaceAll(strings.ReplaceAll(key, "~", "~0"), "/", "~1")
	ops = append(ops, map[string]any{"op": "add", "path": "/metadata/annotations/" + path, "value": e.Payload})
	raw, err := json.Marshal(ops)
	if err != nil {
		return err
	}
	return writer.Patch(ctx, owner.DeepCopy(), client.RawPatch(types.JSONPatchType, raw))
}
