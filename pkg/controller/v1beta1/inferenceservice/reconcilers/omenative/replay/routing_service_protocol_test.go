package replay

import (
	"errors"
	"fmt"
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

const routingProtocolWalk = `scenario: routing-service-protocol
cells: ["run/example-cell"]
initial:
  service:
    components:
      engine: &side
        replicas: 3
        image: registry.example.com/runtime:v1
        updateStrategy: {type: SurgeThenDrain, rollingUpdate: {maxSurge: 1, maxUnavailable: 0}}
      decoder: *side
    groups: [{components: [engine, decoder], blueGreen: {}}]
timeline:
  - tick: 1
  - tick: 2
    events: [{spec.pairingProtocol: {protocol: pair-v1}}]
  - tick: 3
  - tick: 4
    events: [{member.surgePodCreated: {component: decoder, index: 0}}]
  - tick: 5
    events: [{member.readyOnTarget: {component: decoder, index: 0}}]
  - tick: 6
`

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

func splitDecoderTraffic(t *testing.T, protocol string) (*driver, *corev1.Service, Tick) {
	t.Helper()
	s, err := Parse([]byte(routingProtocolWalk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	last := len(s.Timeline) - 1
	for _, tick := range s.Timeline[:last] {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	isvc, err := d.liveService(ctx)
	if err != nil {
		t.Fatal(err)
	}
	targets := isvc.Status.Components[v1beta1.DecoderComponent].Traffic
	if len(targets) != 2 {
		t.Fatalf("decoder publishes %v, want traffic on both revisions", targets)
	}
	for _, target := range targets {
		if target.PairingProtocol == protocol {
			svc := &corev1.Service{}
			if err := d.cluster.cli.Get(ctx, client.ObjectKey{Namespace: isvc.Namespace, Name: target.RevisionName}, svc); err != nil {
				t.Fatal(err)
			}
			return d, svc, s.Timeline[last]
		}
	}
	t.Fatalf("decoder traffic %v has no target using protocol %q", targets, protocol)
	return nil, nil, Tick{}
}
