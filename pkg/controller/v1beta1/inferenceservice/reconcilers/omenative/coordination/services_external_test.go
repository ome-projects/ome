package coordination_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	testutil "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

func TestReferencedRevisionServiceOwners(t *testing.T) {
	t.Parallel()
	s := fakeclient.Scheme(t)
	include := v1beta1testing.SelectOwnershipCases()
	count := 0
	for _, row := range testutil.Combinations(
		"coord coord-roll canary",
		"off on",
		"same replaced gone drops-ref list-replaced list-empty list-refused",
		"alone two",
		"none self rival",
		"missing self rival ownerless old-uid",
		"missing self rival ownerless old-uid",
	) {
		if strings.HasPrefix(row[2], "list-") && (row[1] == "on" || row[4] == "rival") {
			continue
		}
		count++
		if !include(row) {
			continue
		}
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			b := backendCase{row[0], row[1], row[2], row[3], row[4], row[5], row[6]}
			b.check(t, s)
		})
	}
	if count != 4500 {
		t.Fatalf("generated %d cases, want 4500", count)
	}
}

const backendRevision = "aaaaaaaa"

type backendCase struct {
	writer, rollout, service, contenders, holder, routing, dns string
}
type backendObjects struct {
	client               client.WithWatch
	request              *v1beta1.InferenceService
	group                v1beta1.RolloutGroup
	ports                []corev1.ContainerPort
	routingName, dnsName string
}

func (b backendCase) objects(t *testing.T, s *runtime.Scheme) backendObjects {
	role := v1beta1.RouterComponent
	first := v1beta1testing.ReferencingService("pool-a", "router-a")
	group := v1beta1testing.RoleGroup(role, b.writer == "canary")
	if b.writer != "coord" {
		first.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}
	}
	liveSvc := first.DeepCopy()
	liveSvc.Spec.Rollout = nil
	if b.rollout == "on" {
		liveSvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}
	}
	if b.service == "replaced" {
		liveSvc.UID = "replacement-uid"
	}
	if b.service == "drops-ref" {
		liveSvc.Spec.ReplicaRefs.Router = nil
	}
	other := first.DeepCopy()
	other.Name = "other"
	other.UID = "other-uid"
	ir := v1beta1testing.RunnerReplica("router-a", role, 8000)
	if b.holder != "none" {
		ir.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: constants.InferenceReplicaComposedFieldsValue(map[string]string{"self": first.Name, "rival": other.Name}[b.holder])}
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "router-0", Namespace: ir.Namespace, Labels: map[string]string{
		constants.InferenceServicePodLabelKey: ir.Name, constants.OMEComponentLabel: string(role), query.LabelRevisionHash: backendRevision, query.LabelManagedBy: query.ManagedByOMENative}}}
	ports := ir.Spec.Runners[0].Template.Spec.Containers[0].Ports
	backend, err := coordination.BuildPerRevisionRoutingService(first, role, backendRevision, coordination.RevisionRoutingSelector{}, ports, nil)
	if err != nil {
		t.Fatal(err)
	}
	headless, err := coordination.BuildPerRevisionHeadlessService(first, role, backendRevision)
	if err != nil {
		t.Fatal(err)
	}
	objects := []client.Object{ir, pod}
	if b.service != "gone" {
		objects = append(objects, liveSvc)
	}
	if b.contenders == "two" {
		objects = append(objects, other)
	}
	for i, item := range []*corev1.Service{backend, headless} {
		switch []string{b.routing, b.dns}[i] {
		case "missing":
			continue
		case "rival":
			item.OwnerReferences[0].UID = other.UID
			item.OwnerReferences[0].Name = other.Name
		case "old-uid":
			item.OwnerReferences[0].UID = "previous-uid"
		case "ownerless":
			item.OwnerReferences = nil
		}
		objects = append(objects, item)
	}
	c := fakeclient.New(t, fakeclient.WithScheme(s), fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(first, ir),
		fakeclient.WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor))
	return backendObjects{c, first, group, ports, backend.Name, headless.Name}
}

func listedService(c client.WithWatch, first *v1beta1.InferenceService, identity string) client.Reader {
	if !strings.HasPrefix(identity, "list-") {
		return c
	}

	return interceptor.NewClient(c, interceptor.Funcs{List: func(ctx context.Context, reader client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if ls, ok := list.(*v1beta1.InferenceServiceList); ok {
			switch identity {
			case "list-replaced":
				replacement := first.DeepCopy()
				replacement.UID = "new-uid"
				ls.Items = []v1beta1.InferenceService{*replacement}
			case "list-empty":
				ls.Items = nil
			case "list-refused":
				return apierrors.NewForbidden(v1beta1.Resource("inferenceservices"), first.Name, fmt.Errorf("list refused"))
			}
			return nil
		}
		return reader.List(ctx, list, opts...)
	}})
}

func (b backendCase) reconcile(t *testing.T, objects backendObjects, reads client.Reader) error {
	var err error
	req := objects.request.DeepCopy()
	ps := map[v1beta1.ComponentType][]corev1.ContainerPort{v1beta1.RouterComponent: objects.ports}
	if b.writer == "canary" {
		_, err = canary.Dispatch(t.Context(), canary.DispatchDeps{
			Client: objects.client, Reader: reads, ISVC: req, Group: &objects.group,
			ComponentRunnerPorts: ps, Now: time.Unix(1000, 0),
		})
	} else {
		_, err = coordination.Reconcile(t.Context(), coordination.ReconcileInputs{
			Client: objects.client, Reader: reads, ISVC: req,
			ComponentDeploymentModes: map[v1beta1.ComponentType]constants.DeploymentModeType{v1beta1.RouterComponent: constants.OMENative},
			ComponentRunnerPorts:     ps, Now: time.Unix(1000, 0),
		})
	}
	return err
}

func storedBackendOwner(t *testing.T, c client.Client, service *v1beta1.InferenceService, name string) string {
	t.Helper()
	got := &corev1.Service{}
	err := c.Get(t.Context(), client.ObjectKey{Namespace: service.Namespace, Name: name}, got)
	if apierrors.IsNotFound(err) {
		return "missing"
	}
	if err != nil {
		t.Fatal(err)
	}
	selector := got.Spec.Selector
	if selector[constants.InferenceServicePodLabelKey] != "router-a" ||
		selector[query.LabelRevisionHash] != backendRevision || selector[constants.OMEComponentLabel] != string(v1beta1.RouterComponent) {
		return "wrong-selector"
	}
	if got.Spec.PublishNotReadyAddresses != strings.HasSuffix(name, "-headless") {
		return "wrong-DNS"
	}
	owner := metav1.GetControllerOf(got)
	if owner == nil {
		return "ownerless"
	}
	switch owner.UID {
	case service.UID:
		return "self"
	case "other-uid":
		return "rival"
	case "previous-uid":
		return "old-uid"
	}
	return string(owner.UID)
}

func (b backendCase) check(t *testing.T, s *runtime.Scheme) {
	objects := b.objects(t, s)
	reads := listedService(objects.client, objects.request, b.service)
	allowed := b.service == "same" && ((b.rollout == "on" && b.holder == "self") || (b.rollout == "off" && b.contenders == "alone" && b.holder != "rival"))
	routing, dns := b.routing, b.dns
	if allowed {
		routing, dns = "self", "self"
	}
	for pass := 1; pass <= 2; pass++ {
		err := b.reconcile(t, objects, reads)
		if allowed || (routing == "self" && dns == "self") {
			if err != nil {
				t.Fatalf("pass %d: %v", pass, err)
			}
		} else if !apierrors.IsConflict(err) && !apierrors.IsForbidden(err) && !apierrors.IsNotFound(err) {
			t.Fatalf("pass %d: expected a refused write, got %v", pass, err)
		}
		for name, want := range map[string]string{objects.routingName: routing, objects.dnsName: dns} {
			if got := storedBackendOwner(t, objects.client, objects.request, name); got != want {
				t.Errorf("pass %d: %s owner=%s, want %s", pass, name, got, want)
			}
		}
	}
}
