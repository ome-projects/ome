package replay

import (
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestMissingServiceWhileTheReplicaStillTargetsItsRevision(t *testing.T) {
	for _, published := range []bool{true, false} {
		name := "traffic names the revision"
		if !published {
			name = "only the replica names the revision"
		}
		t.Run(name, func(t *testing.T) {
			d, svc, next := splitDecoderTraffic(t, "pair-v1")
			ctx := t.Context()
			split, err := d.liveService(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := d.cluster.cli.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(svc.Namespace), client.MatchingLabels(svc.Spec.Selector)); err != nil {
				t.Fatal(err)
			}
			if err := d.cluster.cli.Delete(ctx, svc); err != nil {
				t.Fatal(err)
			}
			if !published {
				runWithOnlyOldDecodersServing(t, d, next, svc.Name)
			}
			err = d.checkRoutingServiceProtocols(ctx, split)
			if err == nil || !strings.Contains(err.Error(), "missing routing Service "+svc.Name) {
				t.Fatalf("traffic names %s after a protected Service disappeared: got %v", svc.Name, err)
			}
		})
	}
}

func runWithOnlyOldDecodersServing(t *testing.T, d *driver, next Tick, newService string) {
	t.Helper()
	ctx := t.Context()
	next.Events = []TimelineEvent{{ID: "member.capacityLost", Args: EventArgs{Component: string(v1beta1.DecoderComponent), Gone: true}}}
	if err := d.runTick(ctx, next); err != nil {
		t.Fatal(err)
	}
	live, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targets := live.Status.Components[v1beta1.DecoderComponent].Traffic
	if len(targets) != 1 || targets[0].RevisionName == newService || targets[0].Percent != 100 {
		t.Fatalf("want all decoder traffic on the three old pods, got %+v", targets)
	}
}

func TestMissingServiceWithAReferencedDecodersPod(t *testing.T) {
	d, _, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	side := v1beta1.DecoderComponent
	replica, err := d.replica(ctx, side)
	if err != nil {
		t.Fatal(err)
	}
	replica.ObjectMeta = metav1.ObjectMeta{Name: "decoder-pool", Namespace: isvc.Namespace}
	if err := d.cluster.cli.Create(ctx, replica); err != nil {
		t.Fatal(err)
	}
	isvc.Spec.Engine = nil
	isvc.Spec.Decoder = nil
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"engine-pool"}, Decoder: []string{replica.Name}}
	podSpec := d.podTemplate("example-runtime", nil)
	svc, err := coordination.BuildPerRevisionRoutingService(isvc, side, "1234abcd", coordination.RevisionRoutingSelector{}, podSpec.Containers[0].Ports, nil)
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "previous-decoder", Namespace: svc.Namespace, Labels: svc.Spec.Selector}, Spec: *podSpec}
	if err := d.cluster.cli.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := d.cluster.cli.Create(ctx, svc); err != nil {
		t.Fatal(err)
	}
	status := isvc.Status.Components[side]
	clear(isvc.Status.Components)
	status.Traffic = []v1beta1.ComponentTrafficTarget{{RevisionName: svc.Name, Percent: 100}}
	isvc.Status.Components[side] = status
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err != nil {
		t.Fatal(err)
	}
	if err := d.cluster.cli.Delete(ctx, svc); err != nil {
		t.Fatal(err)
	}
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err == nil || !strings.Contains(err.Error(), "missing routing Service "+svc.Name) {
		t.Fatalf("the referenced decoder still has a pod for missing Service %s: got %v", svc.Name, err)
	}
}

func TestMissingServiceWhileOnlyItsOldPodsNeedIt(t *testing.T) {
	d, svc, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	split, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	side := v1beta1.DecoderComponent
	replica, err := d.replica(ctx, side)
	if err != nil {
		t.Fatal(err)
	}
	target, err := coordination.ReplicaRollTargetHash(ctx, d.cluster.cli, replica)
	if err != nil {
		t.Fatal(err)
	}
	if target == "" || target == svc.Labels[query.LabelRevisionHash] {
		t.Fatalf("the decoder must be rolling toward a different revision, got %q", target)
	}
	selector := client.MatchingLabels(svc.Spec.Selector)
	podCount := func() int {
		t.Helper()
		var pods corev1.PodList
		if err := d.cluster.cli.List(ctx, &pods, client.InNamespace(svc.Namespace), selector); err != nil {
			t.Fatal(err)
		}
		return len(pods.Items)
	}
	podsAtDeletion := podCount()
	if podsAtDeletion == 0 {
		t.Fatal("the old decoder Service must still select pods when it disappears")
	}
	if err := d.cluster.cli.Delete(ctx, svc); err != nil {
		t.Fatal(err)
	}
	onlyNew := split.DeepCopy()
	status := onlyNew.Status.Components[side]
	status.Traffic = slices.DeleteFunc(status.Traffic, func(entry v1beta1.ComponentTrafficTarget) bool {
		return entry.RevisionName == svc.Name
	})
	if len(status.Traffic) != 1 {
		t.Fatalf("want one new decoder target, got %v", status.Traffic)
	}
	status.Traffic[0].Percent = 100
	onlyNew.Status.Components[side] = status
	if err := d.checkRoutingServiceProtocols(ctx, onlyNew); err != nil {
		t.Fatal(err)
	}
	if err := d.cluster.cli.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(svc.Namespace), selector); err != nil {
		t.Fatal(err)
	}
	if remaining := podCount(); remaining != 0 {
		t.Fatalf("want zero old pods when traffic returns to the missing Service, got %d", remaining)
	}
	err = d.checkRoutingServiceProtocols(ctx, split)
	if err == nil || !strings.Contains(err.Error(), "missing routing Service "+svc.Name) {
		t.Fatalf("traffic names %s after it disappeared with %d old decoder pods: got %v", svc.Name, podsAtDeletion, err)
	}
}
