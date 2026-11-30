package inferencereplica

import (
	"context"
	"errors"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestCleanupSkipsAMissingOrDeletingReplica(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(2))
	deleting := cached.DeepCopy()
	now := metav1.Now()
	deleting.DeletionTimestamp = &now
	deleting.Finalizers = []string{TeardownFinalizer}
	rows := observedFromIR(cached).InstanceStatuses
	for _, tc := range []struct {
		name    string
		objects []client.Object
	}{
		{"the replica was removed", nil},
		{"the replica is being deleted", []client.Object{deleting}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, c := newReconciler(t, tc.objects...)
			reads := &countingReader{Reader: c}
			r.APIReader = reads
			pass := replicaPass{reconciler: r, ir: cached}
			for i := range rows {
				current, err := pass.confirmCleanupInstance(t.Context(), &rows[i])
				if err != nil || current {
					t.Fatalf("instance %d: cleanup allowed = %v, error = %v", rows[i].Index, current, err)
				}
			}
			if reads.gets != 1 {
				t.Fatalf("read the replica %d times, want one", reads.gets)
			}
		})
	}
}

func TestCleanupReturnsTheReplicaReadError(t *testing.T) {
	cached := fixtureIRWithRows("model-engine", uniformFixtureRows(1))
	r, c := newReconciler(t, cached)
	cause := errors.New("replica read failed")
	r.APIReader = interceptor.NewClient(c.(client.WithWatch), interceptor.Funcs{
		Get: func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
			return cause
		},
	})
	pass := replicaPass{reconciler: r, ir: cached}
	rows := observedFromIR(cached).InstanceStatuses
	current, err := pass.confirmCleanupInstance(t.Context(), &rows[0])
	if current || !errors.Is(err, cause) {
		t.Fatalf("cleanup allowed = %v, error = %v, want the read error", current, err)
	}
}
