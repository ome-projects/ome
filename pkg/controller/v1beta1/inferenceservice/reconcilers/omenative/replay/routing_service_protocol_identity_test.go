package replay

import (
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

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
