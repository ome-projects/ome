package replay

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func TestReplicaScaleWritesTheStoredCount(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	key := client.ObjectKeyFromObject(d.owner)
	read := func() *v1beta1.InferenceReplica {
		t.Helper()
		ir := &v1beta1.InferenceReplica{}
		if err := d.cli.Get(t.Context(), key, ir); err != nil {
			t.Fatal(err)
		}
		return ir
	}
	ir := read()
	if ir.Spec.Replicas == nil || *ir.Spec.Replicas != 1 {
		t.Fatalf("initial replica count = %v, want 1", ir.Spec.Replicas)
	}
	ir.Status = v1beta1.InferenceReplicaStatus{Replicas: 1, ReadyReplicas: 1, LabelSelector: "app=example"}
	if err := d.cli.Status().Update(t.Context(), ir); err != nil {
		t.Fatal(err)
	}
	for _, step := range []struct {
		event string
		to    int32
	}{{"spec.replicasUp", 3}, {"replica.scale", 3}, {"spec.replicasDown", 2}, {"replica.scale", 0}} {
		before := read()
		want := before.DeepCopy()
		if *want.Spec.Replicas != step.to {
			want.Generation++
		}
		want.Spec.Replicas = ptr.To(step.to)
		if err := d.apply(t.Context(), TimelineEvent{ID: step.event, Args: EventArgs{To: &step.to}}); err != nil {
			t.Fatal(err)
		}
		got := read()
		if (got.ResourceVersion != before.ResourceVersion) != (got.Generation != before.Generation) {
			t.Fatalf("%s to %d: resourceVersion %s to %s, generation %d to %d", step.event, step.to,
				before.ResourceVersion, got.ResourceVersion, before.Generation, got.Generation)
		}
		want.ResourceVersion = got.ResourceVersion
		if !equality.Semantic.DeepEqual(got, want) || d.owner.Generation != got.Generation || d.spec.Replicas != step.to {
			t.Fatalf("%s to %d: stored replica = %+v, want %+v, driver reads %d", step.event, step.to, got, want, d.spec.Replicas)
		}
	}
}

func TestReplicaScaleRefusesInvalidWrites(t *testing.T) {
	vocab := Vocabulary{Events: map[string][]string{}}
	for _, tc := range []struct{ event, want string }{
		{"replica.scale: {to: 0}", ""},
		{"replica.scale: {}", "nonnegative"},
		{"replica.scale: {to: -1}", "nonnegative"},
		{"replica.scale[up]: {to: 2}", "no variant"},
		{"replica.scale: {to: 2, component: decoder}", "argument"},
		{"replica.scale: 2s", "nonnegative"},
	} {
		_, err := Parse([]byte(minimalScenario+"    events:\n      - "+tc.event+"\n"), vocab)
		if (err == nil) != (tc.want == "") || err != nil && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: got %v, want %q", tc.event, err, tc.want)
		}
	}
	d := mustDriver(t, minimalScenario)
	for _, id := range []string{"spec.replicasUp", "spec.replicasDown", "replica.scale"} {
		err := d.apply(t.Context(), TimelineEvent{ID: id, Args: EventArgs{To: ptr.To(int32(-1))}})
		if err == nil || !strings.Contains(err.Error(), "nonnegative") {
			t.Errorf("%s to -1: %v", id, err)
		}
	}
	d.ownerGone = true
	err := d.apply(t.Context(), TimelineEvent{ID: "replica.scale", Args: EventArgs{To: ptr.To(int32(2))}})
	if err == nil || !strings.Contains(err.Error(), "deleted") {
		t.Errorf("write after the replica was deleted: %v", err)
	}
}
