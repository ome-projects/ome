package replay

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestRoutingServiceProtocolOnEachPass(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*corev1.Service)
	}{
		{"missing label", func(s *corev1.Service) { delete(s.Labels, query.LabelPairingProtocol) }},
		{"old label", func(s *corev1.Service) { s.Labels[query.LabelPairingProtocol] = "pair-old" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, svc, next := splitDecoderTraffic(t, "pair-v1")
			tc.change(svc)
			if err := d.cluster.cli.Update(t.Context(), svc); err != nil {
				t.Fatal(err)
			}
			// The refused repair leaves the router reading the damaged Service for this pass.
			d.cluster.armRejection("update", "services", 1, errors.New("Service update refused"), "refused repair")
			err := d.runTick(t.Context(), next)
			want := fmt.Sprintf("decoder routing Service %s", svc.Name)
			if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "pair-v1") {
				t.Fatalf("tick %d accepted %s or reported the wrong target: got %v, want %s with protocol pair-v1", next.Tick, tc.name, err, want)
			}
		})
	}
}

func TestTrafficTargetNeedsItsRoutingService(t *testing.T) {
	for _, protocol := range []string{"", "pair-v1"} {
		d, svc, next := splitDecoderTraffic(t, protocol)
		if err := d.cluster.cli.Delete(t.Context(), svc); err != nil {
			t.Fatal(err)
		}
		d.cluster.armRejection("create", "services", 1, errors.New("Service create refused"), "refused create")
		err := d.runTick(t.Context(), next)
		if err == nil || !strings.Contains(err.Error(), "missing routing Service "+svc.Name) {
			t.Fatalf("tick %d returned %v for the missing routing Service %s", next.Tick, err, svc.Name)
		}
	}
}

func TestRefusedRoutingServiceWasNeverPublished(t *testing.T) {
	d, _, _ := splitDecoderTraffic(t, "pair-v1")
	ctx := t.Context()
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	side := v1beta1.DecoderComponent
	name := coordination.PerRevisionServiceName(isvc.Name, side, "unpublished")
	svc := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: isvc.Namespace, Name: name}}
	refused := errors.New("Service create refused")
	d.cluster.armRejection("create", "services", 1, refused, "refused create")
	if err := d.cluster.cli.Create(ctx, svc); !errors.Is(err, refused) {
		t.Fatalf("create %s returned %v, want the refusal", name, err)
	}
	status := isvc.Status.Components[side]
	status.Traffic = []v1beta1.ComponentTrafficTarget{{RevisionName: name, Percent: 100}}
	isvc.Status.Components[side] = status
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err == nil || !strings.Contains(err.Error(), "missing routing Service "+name) {
		t.Fatalf("published target %s returned %v after its only create was refused", name, err)
	}
}

func TestHeadlessServiceCannotSelectPodsByProtocol(t *testing.T) {
	d, svc, next := splitDecoderTraffic(t, "pair-v1")
	name := coordination.PerRevisionHeadlessServiceName(d.opts.ServiceName, v1beta1.DecoderComponent, svc.Labels[query.LabelRevisionHash])
	headless := &corev1.Service{}
	if err := d.cluster.cli.Get(t.Context(), client.ObjectKey{Namespace: svc.Namespace, Name: name}, headless); err != nil {
		t.Fatal(err)
	}
	headless.Spec.Selector[query.LabelPairingProtocol] = ""
	delete(headless.Labels, constants.InferenceServicePodLabelKey)
	if err := d.cluster.cli.Update(t.Context(), headless); err != nil {
		t.Fatal(err)
	}
	d.cluster.armRejection("update", "services", 1, errors.New("Service update refused"), "refused repair")
	err := d.runTick(t.Context(), next)
	if err == nil || !strings.Contains(err.Error(), "Service "+name+" selects pods by pairing protocol") {
		t.Fatalf("tick %d returned %v for the protocol selector on %s", next.Tick, err, name)
	}
}

// Traffic targets identify routing Services even after a protocol change.

func TestRoutingTargetAfterTheProtocolIsCleared(t *testing.T) {
	d, svc, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	svc.Labels[query.LabelPairingProtocol] = ""
	if err := d.cluster.cli.Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err == nil || !strings.Contains(err.Error(), svc.Name) {
		t.Fatalf("target with no protocol names Service %s with an empty label: got %v", svc.Name, err)
	}
}

func TestTrafficTargetCannotNameAHeadlessService(t *testing.T) {
	d, svc, _ := splitDecoderTraffic(t, "")
	isvc, err := d.liveService(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	side := v1beta1.DecoderComponent
	name := coordination.PerRevisionHeadlessServiceName(isvc.Name, side, svc.Labels[query.LabelRevisionHash])
	status := isvc.Status.Components[side]
	status.Traffic = []v1beta1.ComponentTrafficTarget{{RevisionName: name, Percent: 100}}
	isvc.Status.Components[side] = status
	if err := d.checkRoutingServiceProtocols(t.Context(), isvc); err == nil || !strings.Contains(err.Error(), "headless Service "+name) {
		t.Fatalf("decoder traffic names headless Service %s: got %v", name, err)
	}
}

func TestCollectedRoutingServiceKeepsItsSideAndProtocol(t *testing.T) {
	d, svc, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	revisionPods := client.MatchingLabels{
		constants.InferenceServicePodLabelKey: d.opts.ServiceName,
		query.LabelRevisionHash:               svc.Labels[query.LabelRevisionHash],
	}
	if err := d.cluster.cli.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(svc.Namespace), revisionPods); err != nil {
		t.Fatal(err)
	}
	if err := d.cluster.cli.Delete(ctx, svc); err != nil {
		t.Fatal(err)
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err != nil {
		t.Fatalf("the previous decoder Service can be collected once its last pod is gone: %v", err)
	}
	for _, tc := range []struct {
		side     v1beta1.ComponentType
		protocol string
	}{
		{v1beta1.DecoderComponent, "another-protocol"},
		{v1beta1.EngineComponent, ""},
	} {
		view := isvc.DeepCopy()
		status := view.Status.Components[tc.side]
		status.Traffic = []v1beta1.ComponentTrafficTarget{{RevisionName: svc.Name, PairingProtocol: tc.protocol, Percent: 100}}
		view.Status.Components[tc.side] = status
		if err := d.checkRoutingServiceProtocols(ctx, view); err == nil || !strings.Contains(err.Error(), "missing routing Service "+svc.Name) {
			t.Errorf("%s names collected decoder Service %s with protocol %q: got %v", tc.side, svc.Name, tc.protocol, err)
		}
	}
}

func TestWorkloadLabelIncludesServicesOutsideTheTrafficTable(t *testing.T) {
	d, routed, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name: "other-service", Namespace: isvc.Namespace,
			Labels: map[string]string{constants.InferenceServicePodLabelKey: isvc.Name},
		},
		Spec: corev1.ServiceSpec{Selector: map[string]string{query.LabelPairingProtocol: ""}, Ports: routed.Spec.Ports},
	}
	if err := d.cluster.cli.Create(ctx, svc); err != nil {
		t.Fatal(err)
	}
	if err := d.checkRoutingServiceProtocols(ctx, isvc); err == nil || !strings.Contains(err.Error(), svc.Name+" selects pods by pairing protocol") {
		t.Fatalf("Service %s selects pods by protocol outside the traffic table: got %v", svc.Name, err)
	}
}

// A traffic target must belong to the expected workload and component.

func TestPrefillTrafficRequiresAPrefillService(t *testing.T) {
	d, decoder, _ := splitDecoderTraffic(t, "")
	isvc, err := d.liveService(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	targets := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(targets) != 1 || targets[0].Percent != 100 || targets[0].PairingProtocol != "" {
		t.Fatalf("want one prefill target with 100 percent of traffic and no protocol, got %+v", targets)
	}
	targets[0].RevisionName = decoder.Name
	err = d.checkRoutingServiceProtocols(t.Context(), isvc)
	if err == nil || !strings.Contains(err.Error(), decoder.Name) {
		t.Fatalf("prefill sends 100 percent of traffic to decoder Service %s: got %v", decoder.Name, err)
	}
}

func TestAnotherWorkloadsServiceAtAFormerTarget(t *testing.T) {
	d, svc, _ := splitDecoderTraffic(t, "")
	ctx := t.Context()
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.cluster.cli.DeleteAllOf(ctx, &corev1.Pod{}, client.InNamespace(svc.Namespace), client.MatchingLabels(svc.Spec.Selector)); err != nil {
		t.Fatal(err)
	}
	delete(svc.Labels, constants.InferenceServicePodLabelKey)
	svc.OwnerReferences = nil
	svc.Labels[query.LabelPairingProtocol] = "different-protocol"
	if err := d.cluster.cli.Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	err = d.checkRoutingServiceProtocols(ctx, isvc)
	if err == nil || !strings.Contains(err.Error(), svc.Name) {
		t.Fatalf("a published target names the existing Service %s with another protocol: got %v", svc.Name, err)
	}
}

func TestRoutingTargetRejectsAnotherWorkloadsController(t *testing.T) {
	d, svc, next := splitDecoderTraffic(t, "pair-v1")
	ctx := t.Context()
	owner := metav1.GetControllerOfNoCopy(svc)
	if owner == nil {
		t.Fatal("the decoder Service has no controller")
	}
	owner.Name = "other-service"
	owner.UID = "other-service-uid"
	svc.Spec.Selector[constants.InferenceServicePodLabelKey] = owner.Name
	if err := d.cluster.cli.Update(ctx, svc); err != nil {
		t.Fatal(err)
	}
	d.cluster.armRejection("update", "services", 1, errors.New("Service update refused"), "refused repair")
	err := d.runTick(ctx, next)
	stored := &corev1.Service{}
	if readErr := d.cluster.cli.Get(ctx, client.ObjectKeyFromObject(svc), stored); readErr != nil {
		t.Fatal(readErr)
	}
	storedOwner := metav1.GetControllerOf(stored)
	if storedOwner == nil || storedOwner.UID != owner.UID ||
		stored.Spec.Selector[constants.InferenceServicePodLabelKey] != owner.Name ||
		stored.Labels[constants.InferenceServicePodLabelKey] != d.opts.ServiceName {
		t.Fatalf("expected the Service write to be refused for %s", svc.Name)
	}
	if err == nil || !strings.Contains(err.Error(), "Service "+svc.Name+" outside its workload") {
		t.Fatalf("tick %d accepted a decoder Service controlled by %s or reported the wrong target: %v", next.Tick, owner.Name, err)
	}
}

// A routing Service is needed while its revision still has users.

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
