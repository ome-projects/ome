package replay

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// The replica can read a pod throughout its deletion grace period.

func TestReplicaReadsAPodThroughoutItsDeletionGrace(t *testing.T) {
	visitDrainTicks(t, rebuildProbeWalk, func(ctx context.Context, d *driver, tick int) {
		if tick != 6 {
			return
		}
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}
		var before, observed corev1.Pod
		if err := d.cluster.cli.Get(ctx, key, &before); err != nil {
			t.Fatal(err)
		}
		snapshot, err := d.consultClient(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := snapshot.Get(ctx, key, &observed); err != nil {
			t.Fatal(err)
		}
		if before.DeletionTimestamp == nil || !before.DeletionTimestamp.Equal(observed.DeletionTimestamp) ||
			before.UID != observed.UID || len(observed.Finalizers) != 0 {
			t.Fatalf("replica read pod %s with deletion time %v and finalizers %v", observed.UID, observed.DeletionTimestamp, observed.Finalizers)
		}
	})
}
