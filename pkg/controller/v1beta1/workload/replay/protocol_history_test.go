package replay

import (
	"reflect"
	"strings"
	"testing"
)

func TestRollbackNeedsAStoredRevision(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	before := readProtocolObjects(t, d)
	for _, ref := range []string{before.revisions.Items[0].Name + "-missing", "registry.example.com/runtime:missing"} {
		err := applyProtocolEvent(t, d, "spec.rollbackTarget[set]: {image: "+ref+"}")
		if err == nil || !strings.Contains(err.Error(), "no stored revision") {
			t.Errorf("rollback to %q returned %v", ref, err)
		}
		if got := readProtocolObjects(t, d); !reflect.DeepEqual(before, got) {
			t.Fatalf("rollback to %q changed the replica or its history from %d revisions to %d", ref, len(before.revisions.Items), len(got.revisions.Items))
		}
	}
}
