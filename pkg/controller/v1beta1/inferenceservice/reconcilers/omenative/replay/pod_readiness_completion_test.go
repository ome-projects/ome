package replay

import (
	"context"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestRebuildPublishesReadyBeforeItsReplicaPromotes(t *testing.T) {
	const ready = "member.readyOnTarget: {component: engine, index: 0, ordinal: 0, listedAfter: 2s}"
	const finish = "member.oldPodsGone: {component: engine, index: 0}"
	walk, _, _ := strings.Cut(rebuildProbeWalk, "  - tick: 12")
	walk = strings.Replace(walk, ready+"}]", ready+"}, {"+finish+"}]", 1)
	_, err := runWalk(t, walk, nil)
	if err == nil || !strings.Contains(err.Error(), "replica to promote") {
		t.Fatalf("the replica still reads the rebuilt pod as unready, got %v", err)
	}
}

func TestRebuildWaitsForItsReadyWindow(t *testing.T) {
	walk, _, _ := strings.Cut(rebuildProbeWalk, "  - tick: 12")
	visitDrainTicks(t, walk, func(ctx context.Context, d *driver, tick int) {
		if tick != 11 {
			return
		}
		ir, err := d.replica(ctx, v1beta1.EngineComponent)
		if err != nil {
			t.Fatal(err)
		}
		ir.Spec.MinReadySeconds = 10
		if err := d.cluster.cli.Update(ctx, ir); err != nil {
			t.Fatal(err)
		}
		index := int32(0)
		ev := TimelineEvent{ID: "member.oldPodsGone", Args: EventArgs{Index: &index, Component: string(ir.Spec.Component)}}
		if _, err := applyOldPodsGone(ctx, d, ev); err == nil || !strings.Contains(err.Error(), "replica to promote") {
			t.Fatalf("the rebuilt pod has served for zero of its ten required seconds, got %v", err)
		}
	})
}
