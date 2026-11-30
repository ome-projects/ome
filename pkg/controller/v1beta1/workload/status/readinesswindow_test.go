package status

import (
	"context"
	"errors"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestReadinessWindowCommitsTheGangTogether(t *testing.T) {
	const revision = "model-version2"
	source, target := gangSurgeRecoverySource(1, revision), gangSurgeActiveTarget(1, revision)
	store := &terminalMutationStore{ownerUID: "owner", statuses: map[int32]types.InstanceStatus{0: Clone(source), 1: Clone(target)}}
	input := gangSurgeRecoveryInput(store.ownerUID, "model", "team-a", store, source, target)
	refused := errors.New("status write refused")
	store.applyErr = refused
	if err := SetReadinessWindow(context.Background(), input, true, 0, 1); !errors.Is(err, refused) || store.writes != 0 {
		t.Fatalf("refused write: %v, committed %d changes", err, store.writes)
	}
	store.applyErr = nil
	store.ownerUID = "another-owner"
	if err := SetReadinessWindow(context.Background(), input, true, 0, 1); !errors.Is(err, types.ErrStatusMutationPrecondition) || store.writes != 0 {
		t.Fatalf("owner changed: %v, committed %d changes", err, store.writes)
	}
	store.ownerUID = input.OwnerObject.GetUID()
	store.statuses[1].Operation.ID = "another-attempt"
	if err := SetReadinessWindow(context.Background(), input, true, 0, 1); !errors.Is(err, types.ErrStatusMutationPrecondition) || store.writes != 0 {
		t.Fatalf("replacement changed: %v, committed %d changes", err, store.writes)
	}
	store.statuses[1] = Clone(target)
	if err := SetReadinessWindow(context.Background(), input, true, 0, 1); err != nil || store.writes != 1 {
		t.Fatalf("matching pair: %v, committed %d changes", err, store.writes)
	}
	for _, row := range store.statuses {
		if !types.OperationReadinessWindow(row.Operation) {
			t.Errorf("instance %d is missing the readiness wait", row.Index)
		}
	}
}
