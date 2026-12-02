package replay

import (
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
