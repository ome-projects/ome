package coordination

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"math/rand"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/service"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
)

func TestPerRevisionServiceName(t *testing.T) {
	t.Parallel()
	got := PerRevisionServiceName("llama", v1beta1.EngineComponent, "abcd1234")
	if got != "llama-engine-rev-abcd1234" {
		t.Errorf("got %q want llama-engine-rev-abcd1234", got)
	}
}

func TestPerRevisionHeadlessServiceName(t *testing.T) {
	t.Parallel()
	got := PerRevisionHeadlessServiceName("llama", v1beta1.EngineComponent, "abcd1234")
	if got != "llama-engine-rev-abcd1234-headless" {
		t.Errorf("got %q want llama-engine-rev-abcd1234-headless", got)
	}
}

func TestBuildPerRevisionRoutingService_Properties(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	svc, err := BuildPerRevisionRoutingService(isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Errorf("Spec.Type: got %q want ClusterIP", svc.Spec.Type)
	}
	if svc.Spec.ClusterIP == corev1.ClusterIPNone {
		t.Errorf("routing service must not be headless")
	}
	if svc.Spec.PublishNotReadyAddresses {
		t.Errorf("routing service should publish only ready addresses")
	}
	checkSelector(t, svc.Spec.Selector, "llama-70b", "engine", "hash1")
	// Single-pod routing Service must NOT carry the rank-0 filter —
	// SurgeThenDrain alternates pod-naming ordinals.
	if _, ok := svc.Spec.Selector[query.LabelPodOrdinal]; ok {
		t.Errorf("single-pod routing Service selector must NOT include %s; got %v",
			query.LabelPodOrdinal, svc.Spec.Selector)
	}
	checkOwnerRef(t, svc, isvc)
}

// A referenced role's per-revision Services are named with the replica's
// own prefix and select its labels, while the InferenceService still owns
// them; a projected role keeps the service name.
func TestBuildPerRevisionServices_ReferencedRole(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}}

	routing, err := BuildPerRevisionRoutingService(isvc, v1beta1.DecoderComponent, "abc", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("routing: %v", err)
	}
	if routing.Name != "pool-d-decoder-rev-abc" {
		t.Errorf("routing name: got %q want pool-d-decoder-rev-abc", routing.Name)
	}
	checkSelector(t, routing.Spec.Selector, "pool-d", "decoder", "abc")
	checkOwnerRef(t, routing, isvc)

	headless, err := BuildPerRevisionHeadlessService(isvc, v1beta1.DecoderComponent, "abc")
	if err != nil {
		t.Fatalf("headless: %v", err)
	}
	if headless.Name != "pool-d-decoder-rev-abc-headless" {
		t.Errorf("headless name: got %q want pool-d-decoder-rev-abc-headless", headless.Name)
	}
	checkSelector(t, headless.Spec.Selector, "pool-d", "decoder", "abc")
	checkOwnerRef(t, headless, isvc)

	projected, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "abc", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("projected routing: %v", err)
	}
	if projected.Name != "llama-70b-engine-rev-abc" {
		t.Errorf("projected routing name: got %q want llama-70b-engine-rev-abc", projected.Name)
	}
	checkSelector(t, projected.Spec.Selector, "llama-70b", "engine", "abc")
}

func TestEnsurePerRevisionServices_ReferencedRole(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}}
	decoder := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-d", Namespace: isvc.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.DecoderComponent},
	}
	c := fakeClient(isvc, decoder)
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.DecoderComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if out.RoutingName != "pool-d-decoder-rev-hash1" || out.HeadlessName != "pool-d-decoder-rev-hash1-headless" {
		t.Errorf("names: got %+v", out)
	}
	checkPair := func() {
		t.Helper()
		for _, name := range []string{out.RoutingName, out.HeadlessName} {
			svc := &corev1.Service{}
			if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, svc); err != nil {
				t.Fatalf("service %s missing: %v", name, err)
			}
			checkSelector(t, svc.Spec.Selector, "pool-d", "decoder", "hash1")
			checkOwnerRef(t, svc, isvc)
		}
	}
	checkPair()
	if _, err := EnsurePerRevisionServicesWithReader(t.Context(), c, nil, isvc, v1beta1.DecoderComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil); err != nil {
		t.Fatalf("a matching pair should need no live ownership read: %v", err)
	}
	checkPair()
	if err := GCPerRevisionServices(context.Background(), c, isvc.Namespace, "pool-d", v1beta1.DecoderComponent, "hash1"); err != nil {
		t.Fatalf("gc: %v", err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Errorf("routing service after gc: err=%v want NotFound", err)
	}
}

func TestBuildPerRevisionRoutingService_LeaderAndOrdinalFilters(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	svc, err := BuildPerRevisionRoutingService(isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Multi-pod routing Service MUST carry the rank-0 selector so
	// customer traffic lands only on the leader pod.
	got, ok := svc.Spec.Selector[query.LabelPodOrdinal]
	if !ok || got != "0" {
		t.Errorf("multi-pod routing Service must have %s=0; got %q (ok=%v); selector=%v",
			query.LabelPodOrdinal, got, ok, svc.Spec.Selector)
	}
	// The other selector keys still hold.
	checkSelector(t, svc.Spec.Selector, "llama-70b", "engine", "hash1")
	// Service Labels (used for catalog/UI) intentionally exclude the
	// pod-ordinal filter — labels describe the Service itself, not
	// the pod membership filter.
	if _, ok := svc.Labels[query.LabelPodOrdinal]; ok {
		t.Errorf("Service Labels must NOT include %s; got %v",
			query.LabelPodOrdinal, svc.Labels)
	}
}

func TestBuildPerRevisionRoutingService_WithoutOrdinalMatchesLeader(t *testing.T) {
	t.Parallel()
	svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{LeaderOnly: true}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := svc.Spec.Selector[query.LabelPodOrdinal]; ok {
		t.Errorf("selector must not require absent %s: %v", query.LabelPodOrdinal, svc.Spec.Selector)
	}

	leader := revisionPodLabels("hash1", string(v1beta1.RunnerNameLeader), "")
	worker := revisionPodLabels("hash1", string(v1beta1.RunnerNameWorker), "")
	if !routingSelectorMatches(svc.Spec.Selector, leader) {
		t.Errorf("leader labels without ordinal must match routing selector: selector=%v labels=%v", svc.Spec.Selector, leader)
	}
	if routingSelectorMatches(svc.Spec.Selector, worker) {
		t.Errorf("worker labels without ordinal must not match routing selector: selector=%v labels=%v", svc.Spec.Selector, worker)
	}
}

func TestBuildPerRevisionRoutingService_WithOrdinalMatchesLeaderOnly(t *testing.T) {
	t.Parallel()
	svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	leader := revisionPodLabels("hash1", string(v1beta1.RunnerNameLeader), "0")
	worker := revisionPodLabels("hash1", string(v1beta1.RunnerNameWorker), "0")
	if !routingSelectorMatches(svc.Spec.Selector, leader) {
		t.Errorf("leader labels must match routing selector: selector=%v labels=%v", svc.Spec.Selector, leader)
	}
	if routingSelectorMatches(svc.Spec.Selector, worker) {
		t.Errorf("worker labels must not match routing selector: selector=%v labels=%v", svc.Spec.Selector, worker)
	}
}

func TestBuildPerRevisionRoutingService_SinglePodSelectorsStayBroad(t *testing.T) {
	t.Parallel()
	svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for name, podLabels := range map[string]map[string]string{
		"default runner": revisionPodLabels("hash1", string(v1beta1.RunnerNameDefault), "0"),
		"missing labels": revisionPodLabels("hash1", "", ""),
	} {
		t.Run(name, func(t *testing.T) {
			if !routingSelectorMatches(svc.Spec.Selector, podLabels) {
				t.Errorf("single-pod labels must match broad routing selector: selector=%v labels=%v", svc.Spec.Selector, podLabels)
			}
		})
	}
}

func TestBuildPerRevisionRoutingService_OrdinalWithoutLeaderStaysBroad(t *testing.T) {
	t.Parallel()
	svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{PodOrdinal: true}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, ok := svc.Spec.Selector[query.LabelRunner]; ok {
		t.Errorf("ordinal-only routing selector must not add %s: %v", query.LabelRunner, svc.Spec.Selector)
	}
	if _, ok := svc.Spec.Selector[query.LabelPodOrdinal]; ok {
		t.Errorf("ordinal-only routing selector must not add %s: %v", query.LabelPodOrdinal, svc.Spec.Selector)
	}
}

func TestBuildPerRevisionHeadlessService_Properties(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	svc, err := BuildPerRevisionHeadlessService(isvc, v1beta1.EngineComponent, "hash1")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if svc.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Errorf("headless ClusterIP: got %q want None", svc.Spec.ClusterIP)
	}
	if !svc.Spec.PublishNotReadyAddresses {
		t.Errorf("headless must publish not-ready addresses")
	}
	checkSelector(t, svc.Spec.Selector, "llama-70b", "engine", "hash1")
	// The headless Service never narrows its selector to the leader: workers must
	// stay discoverable for peer DNS during distributed init.
	for _, key := range []string{query.LabelRunner, query.LabelPodOrdinal} {
		if _, ok := svc.Spec.Selector[key]; ok {
			t.Errorf("headless Service selector must NEVER include %s; got %v", key, svc.Spec.Selector)
		}
	}
	for _, runner := range []v1beta1.RunnerName{v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker, v1beta1.RunnerNameDefault} {
		if !routingSelectorMatches(svc.Spec.Selector, revisionPodLabels("hash1", string(runner), "1")) {
			t.Errorf("headless Service must select %s pods: selector=%v", runner, svc.Spec.Selector)
		}
	}
	checkOwnerRef(t, svc, isvc)
}

func TestBuildPerRevisionRoutingService_RejectsNilISVC(t *testing.T) {
	t.Parallel()
	if _, err := BuildPerRevisionRoutingService(nil, v1beta1.EngineComponent, "hash", RevisionRoutingSelector{}, runnerPorts(), nil); err == nil {
		t.Errorf("nil ISVC: want error")
	}
}

func TestBuildPerRevisionRoutingService_RejectsEmptyHash(t *testing.T) {
	t.Parallel()
	if _, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "", RevisionRoutingSelector{}, runnerPorts(), nil); err == nil {
		t.Errorf("empty hash: want error")
	}
}

// The routing Service must publish the port the runner actually listens on;
// a Service on any other port black-holes traffic while its EndpointSlice
// still reports ready.
func TestBuildPerRevisionRoutingService_PublishesRunnerServingPort(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name         string
		ports        []corev1.ContainerPort
		wantName     string
		wantPort     int32
		wantTarget   intstr.IntOrString
		wantProtocol corev1.Protocol
	}{
		{
			name: "named http wins over the first declared port",
			ports: []corev1.ContainerPort{
				{Name: "dist", ContainerPort: 5000, Protocol: corev1.ProtocolTCP},
				{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP},
				{Name: "metrics", ContainerPort: 9090, Protocol: corev1.ProtocolTCP},
			},
			wantName:     "http",
			wantPort:     8000,
			wantTarget:   intstr.FromString("http"),
			wantProtocol: corev1.ProtocolTCP,
		},
		{
			name:         "no http name falls back to the first declared port",
			ports:        []corev1.ContainerPort{{Name: "serve", ContainerPort: 30000}, {Name: "dist", ContainerPort: 5000}},
			wantName:     "serve",
			wantPort:     30000,
			wantTarget:   intstr.FromString("serve"),
			wantProtocol: corev1.ProtocolTCP,
		},
		{
			name:         "unnamed port targets the number",
			ports:        []corev1.ContainerPort{{ContainerPort: 8000}},
			wantName:     "",
			wantPort:     8000,
			wantTarget:   intstr.FromInt32(8000),
			wantProtocol: corev1.ProtocolTCP,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, tc.ports, nil)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(svc.Spec.Ports) != 1 {
				t.Fatalf("Ports: got %d want 1 (%+v)", len(svc.Spec.Ports), svc.Spec.Ports)
			}
			got := svc.Spec.Ports[0]
			if got.Name != tc.wantName {
				t.Errorf("Ports[0].Name: got %q want %q", got.Name, tc.wantName)
			}
			if got.Port != tc.wantPort {
				t.Errorf("Ports[0].Port: got %d want %d", got.Port, tc.wantPort)
			}
			if got.TargetPort != tc.wantTarget {
				t.Errorf("Ports[0].TargetPort: got %v want %v", got.TargetPort, tc.wantTarget)
			}
			if got.Protocol != tc.wantProtocol {
				t.Errorf("Ports[0].Protocol: got %q want %q", got.Protocol, tc.wantProtocol)
			}
		})
	}
}

// A runner that declares no port yields no routing Service rather than one
// published on an invented number.
func TestBuildPerRevisionRoutingService_NoDeclaredPort(t *testing.T) {
	t.Parallel()
	for _, ports := range [][]corev1.ContainerPort{nil, {}} {
		svc, err := BuildPerRevisionRoutingService(testISVC(), v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, ports, nil)
		if !errors.Is(err, ErrNoServingPort) {
			t.Errorf("ports=%v: got err %v want ErrNoServingPort", ports, err)
		}
		if svc != nil {
			t.Errorf("ports=%v: got service %+v want nil", ports, svc)
		}
	}
}

func TestEnsurePerRevisionServices_Idempotent(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("first ensure: %v", err)
	}
	if out.RoutingName != "llama-70b-engine-rev-hash1" || out.HeadlessName != "llama-70b-engine-rev-hash1-headless" {
		t.Errorf("names: got %+v", out)
	}
	// Second call must not error and must not double-create.
	out2, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if out2 != out {
		t.Errorf("idempotent ensure should produce same names: %+v vs %+v", out, out2)
	}
	// Verify both services are present.
	routing := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, routing); err != nil {
		t.Errorf("routing service missing: %v", err)
	}
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.HeadlessName}, headless); err != nil {
		t.Errorf("headless service missing: %v", err)
	}
	if len(routing.Spec.Ports) != 1 || routing.Spec.Ports[0].Port != 8000 {
		t.Errorf("routing ports: got %+v want a single port 8000", routing.Spec.Ports)
	}
	// The headless variant carries no ports — peer DNS resolves pod IPs.
	if len(headless.Spec.Ports) != 0 {
		t.Errorf("headless ports: got %+v want none", headless.Spec.Ports)
	}
}

// The ensure path creates the headless Service with no cluster IP. A
// headless Service that got one would answer per-pod DNS with a single
// address and break peer discovery for every gang; the None the builder
// renders must reach the create, since an update cannot set it afterwards.
func TestEnsurePerRevisionServices_CreatesTheHeadlessServiceWithoutAClusterIP(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.HeadlessName}, headless); err != nil {
		t.Fatalf("headless service: %v", err)
	}
	if headless.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Errorf("headless ClusterIP after create: got %q want None", headless.Spec.ClusterIP)
	}
	if !headless.Spec.PublishNotReadyAddresses {
		t.Errorf("headless Service must publish not-ready addresses")
	}
}

func TestEnsurePerRevisionServices_LeaderFiltersApplyOnlyToRouting(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	// Routing Service carries the rank-0 filter on its persisted shape.
	routing := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, routing); err != nil {
		t.Fatalf("routing service missing: %v", err)
	}
	if got, ok := routing.Spec.Selector[query.LabelPodOrdinal]; !ok || got != "0" {
		t.Errorf("multi-pod routing Service selector must have %s=0; got %q (ok=%v)",
			query.LabelPodOrdinal, got, ok)
	}
	// runner=leader is required alongside pod-ordinal=0: ordinals are per
	// runner, so the rank-0 worker also carries pod-ordinal=0; without this the
	// routing Service would admit a worker.
	if got, ok := routing.Spec.Selector[query.LabelRunner]; !ok || got != string(v1beta1.RunnerNameLeader) {
		t.Errorf("multi-pod routing Service selector must have %s=leader; got %q (ok=%v)",
			query.LabelRunner, got, ok)
	}
	// Headless Service stays broad — workers must remain discoverable.
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.HeadlessName}, headless); err != nil {
		t.Fatalf("headless service missing: %v", err)
	}
	if _, ok := headless.Spec.Selector[query.LabelPodOrdinal]; ok {
		t.Errorf("headless Service selector must NEVER include %s; got %v",
			query.LabelPodOrdinal, headless.Spec.Selector)
	}
	if _, ok := headless.Spec.Selector[query.LabelRunner]; ok {
		t.Errorf("headless Service selector must NEVER include %s; got %v",
			query.LabelRunner, headless.Spec.Selector)
	}
}

func TestEnsurePerRevisionServices_UpdatesBroadSelectorWithoutClearingClusterIP(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(ctx, c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("initial ensure: %v", err)
	}

	routing := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}
	if err := c.Get(ctx, key, routing); err != nil {
		t.Fatalf("get initial routing Service: %v", err)
	}
	routing.Spec.ClusterIP = "10.0.0.10"
	routing.Spec.ClusterIPs = []string{"10.0.0.10"}
	if err := c.Update(ctx, routing); err != nil {
		t.Fatalf("set allocated ClusterIP: %v", err)
	}

	if _, err := EnsurePerRevisionServices(ctx, c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true}, runnerPorts(), nil); err != nil {
		t.Fatalf("leader-only ensure: %v", err)
	}
	if err := c.Get(ctx, key, routing); err != nil {
		t.Fatalf("get updated routing Service: %v", err)
	}
	if routing.Spec.ClusterIP != "10.0.0.10" || len(routing.Spec.ClusterIPs) != 1 || routing.Spec.ClusterIPs[0] != "10.0.0.10" {
		t.Errorf("allocated ClusterIP changed: ClusterIP=%q ClusterIPs=%v", routing.Spec.ClusterIP, routing.Spec.ClusterIPs)
	}
	if routing.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Errorf("Service type: got %q want %q", routing.Spec.Type, corev1.ServiceTypeClusterIP)
	}
	if got := routing.Spec.Selector[query.LabelRunner]; got != string(v1beta1.RunnerNameLeader) {
		t.Errorf("runner selector: got %q want %q", got, v1beta1.RunnerNameLeader)
	}
	if got := routing.Spec.Selector[query.LabelPodOrdinal]; got != "0" {
		t.Errorf("ordinal selector: got %q want 0", got)
	}
}

func TestEnsurePerRevisionServices_WithoutOrdinalSelectsTheLeaderOnly(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(
		context.Background(),
		c,
		isvc,
		v1beta1.EngineComponent,
		"hash1",
		RevisionRoutingSelector{LeaderOnly: true},
		runnerPorts(),
		nil,
	)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	routing := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, routing); err != nil {
		t.Fatalf("routing service missing: %v", err)
	}
	if _, ok := routing.Spec.Selector[query.LabelPodOrdinal]; ok {
		t.Errorf("routing selector must not require absent %s: %v", query.LabelPodOrdinal, routing.Spec.Selector)
	}
	leader := revisionPodLabels("hash1", string(v1beta1.RunnerNameLeader), "")
	worker := revisionPodLabels("hash1", string(v1beta1.RunnerNameWorker), "")
	if !routingSelectorMatches(routing.Spec.Selector, leader) {
		t.Errorf("leader labels without ordinal must match persisted routing selector: selector=%v labels=%v", routing.Spec.Selector, leader)
	}
	if routingSelectorMatches(routing.Spec.Selector, worker) {
		t.Errorf("worker labels without ordinal must not match persisted routing selector: selector=%v labels=%v", routing.Spec.Selector, worker)
	}
}

func TestEnsurePerRevisionServices_NilClientErrors(t *testing.T) {
	t.Parallel()
	_, err := EnsurePerRevisionServices(context.Background(), nil, testISVC(), v1beta1.EngineComponent, "hash", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err == nil {
		t.Errorf("nil client: want error")
	}
}

// With no declared runner port the routing Service is skipped — no invented
// port, no failed reconcile — while the headless Service (peer DNS for
// distributed init, independent of the serving port) is still ensured.
func TestEnsurePerRevisionServices_NoDeclaredPortSkipsRoutingKeepsHeadless(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, nil, nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if out.RoutingName != "" {
		t.Errorf("RoutingName: got %q want empty (routing Service skipped)", out.RoutingName)
	}
	routing := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(context.Background(), key, routing); !apierrors.IsNotFound(err) {
		t.Errorf("routing service must not be created: err=%v svc=%+v", err, routing)
	}
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.HeadlessName}, headless); err != nil {
		t.Errorf("headless service missing: %v", err)
	}
}

func TestGCPerRevisionServices_DeletesBoth(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	isvc := testISVC()
	out, err := EnsurePerRevisionServices(context.Background(), c, isvc, v1beta1.EngineComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), nil)
	if err != nil {
		t.Fatalf("ensure: %v", err)
	}
	if err := GCPerRevisionServices(context.Background(), c, isvc.Namespace, isvc.Name, v1beta1.EngineComponent, "hash1"); err != nil {
		t.Fatalf("GC: %v", err)
	}
	routing := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.RoutingName}, routing); !apierrors.IsNotFound(err) {
		t.Errorf("routing should be deleted: %v", err)
	}
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: out.HeadlessName}, headless); !apierrors.IsNotFound(err) {
		t.Errorf("headless should be deleted: %v", err)
	}
}

func TestGCPerRevisionServices_NotFoundIsNotAnError(t *testing.T) {
	t.Parallel()
	c := fakeClient()
	if err := GCPerRevisionServices(context.Background(), c, "ns", "llama", v1beta1.EngineComponent, "missing"); err != nil {
		t.Errorf("GC of missing service: %v", err)
	}
}

func TestGCPerRevisionServices_NilClientErrors(t *testing.T) {
	t.Parallel()
	if err := GCPerRevisionServices(context.Background(), nil, "ns", "llama", v1beta1.EngineComponent, "hash"); err == nil {
		t.Errorf("nil client: want error")
	}
}

func revisionPodLabels(revisionHash, runner, ordinal string) map[string]string {
	podLabels := map[string]string{
		constants.InferenceServicePodLabelKey: "llama-70b",
		constants.OMEComponentLabel:           string(v1beta1.EngineComponent),
		query.LabelRevisionHash:               revisionHash,
		query.LabelManagedBy:                  query.ManagedByOMENative,
	}
	if runner != "" {
		podLabels[query.LabelRunner] = runner
	}
	if ordinal != "" {
		podLabels[query.LabelPodOrdinal] = ordinal
	}
	return podLabels
}

// Per-revision Services use the serving runner's ports and selectors.

func TestRoutingSelectorForRunners(t *testing.T) {
	t.Parallel()
	single := []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	if got := RoutingSelectorForRunners(single); got != (RevisionRoutingSelector{}) {
		t.Errorf("single default Runner: got %+v want the broad selector", got)
	}
	multi := []v1beta1.Runner{
		{Name: v1beta1.RunnerNameLeader, Size: 1},
		{Name: v1beta1.RunnerNameWorker, Size: 3},
	}
	if got := RoutingSelectorForRunners(multi); !got.LeaderOnly || !got.PodOrdinal {
		t.Errorf("leader/worker Runners: got %+v want leader-only at ordinal 0", got)
	}
}

func TestServingPortsFromRunners(t *testing.T) {
	t.Parallel()
	leaderPorts := []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}}
	workerPorts := []corev1.ContainerPort{{Name: "dist", ContainerPort: 5000}}
	runners := []v1beta1.Runner{
		{Name: v1beta1.RunnerNameWorker, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "w", Ports: workerPorts}},
		}}},
		{Name: v1beta1.RunnerNameLeader, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "l", Ports: leaderPorts}},
		}}},
	}
	got := ServingPortsFromRunners(runners)
	if len(got) != 1 || got[0].Name != "http" {
		t.Errorf("leader template must supply the serving ports, got %+v", got)
	}
	single := []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Template: corev1.PodTemplateSpec{Spec: corev1.PodSpec{
		Containers: []corev1.Container{
			{Name: "main", Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000}}},
			{Name: "side", Ports: []corev1.ContainerPort{{Name: "metrics", ContainerPort: 9090}}},
		},
	}}}}
	if got := ServingPortsFromRunners(single); len(got) != 2 || got[0].Name != "http" {
		t.Errorf("default template ports in container order, got %+v", got)
	}
	if got := ServingPortsFromRunners(nil); got != nil {
		t.Errorf("no Runners yields no ports, got %+v", got)
	}
}

// TestCreatePerRevisionServicesIfAbsent_CreatesBothThenLeavesThem checks the
// create-before-pods path: both halves of the pair are created for a
// revision with no pods, selected by revision hash only, and a second call
// leaves an existing (drifted) Service exactly as found.
func TestCreatePerRevisionServicesIfAbsent_CreatesBothThenLeavesThem(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	c := fakeClient()
	routing := RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true}
	if err := CreatePerRevisionServicesIfAbsent(context.Background(), c, isvc, v1beta1.DecoderComponent, "dec1", routing, runnerPorts(), nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	names := PerRevisionServiceNames(isvc.Name, v1beta1.DecoderComponent, "dec1")
	routingSvc := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: names.RoutingName}, routingSvc); err != nil {
		t.Fatalf("routing Service must exist before any pod: %v", err)
	}
	if routingSvc.Spec.Selector[query.LabelRevisionHash] != "dec1" {
		t.Errorf("routing selector must select the revision hash, got %v", routingSvc.Spec.Selector)
	}
	if routingSvc.Spec.Selector[query.LabelRunner] != string(v1beta1.RunnerNameLeader) || routingSvc.Spec.Selector[query.LabelPodOrdinal] != "0" {
		t.Errorf("routing selector must honor the leader/ordinal shape, got %v", routingSvc.Spec.Selector)
	}
	if len(routingSvc.Spec.Ports) != 1 || routingSvc.Spec.Ports[0].Port != 8000 {
		t.Errorf("routing Service must publish the http port, got %+v", routingSvc.Spec.Ports)
	}
	headless := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: names.HeadlessName}, headless); err != nil {
		t.Fatalf("headless Service must exist before any pod: %v", err)
	}
	if headless.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Errorf("headless Service must be headless, got ClusterIP %q", headless.Spec.ClusterIP)
	}

	// Drift the routing Service; the create-only path must not touch it.
	routingSvc.Spec.Selector = map[string]string{query.LabelRevisionHash: "dec1"}
	if err := c.Update(context.Background(), routingSvc); err != nil {
		t.Fatalf("update: %v", err)
	}
	if err := CreatePerRevisionServicesIfAbsent(context.Background(), c, isvc, v1beta1.DecoderComponent, "dec1", routing, runnerPorts(), nil); err != nil {
		t.Fatalf("second create: %v", err)
	}
	after := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: names.RoutingName}, after); err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(after.Spec.Selector) != 1 {
		t.Errorf("create-only path must leave an existing Service untouched, got selector %v", after.Spec.Selector)
	}
}

// TestCreatePerRevisionServicesIfAbsent_NoPortSkipsRoutingOnly mirrors the
// ensure path's degrade: no serving port means no routing Service, but the
// headless Service is still created so peer DNS resolves.
func TestCreatePerRevisionServicesIfAbsent_NoPortSkipsRoutingOnly(t *testing.T) {
	t.Parallel()
	isvc := testISVC()
	c := fakeClient()
	if err := CreatePerRevisionServicesIfAbsent(context.Background(), c, isvc, v1beta1.DecoderComponent, "dec1", RevisionRoutingSelector{}, nil, nil); err != nil {
		t.Fatalf("create: %v", err)
	}
	names := PerRevisionServiceNames(isvc.Name, v1beta1.DecoderComponent, "dec1")
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: names.RoutingName}, &corev1.Service{}); err == nil {
		t.Error("routing Service must be skipped without a serving port")
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: names.HeadlessName}, &corev1.Service{}); err != nil {
		t.Errorf("headless Service must still be created: %v", err)
	}
}

// TestCreatePerRevisionServicesIfAbsent_NilInputs checks the no-op contract
// for an empty hash and the error for a nil client.
func TestCreatePerRevisionServicesIfAbsent_NilInputs(t *testing.T) {
	t.Parallel()
	if err := CreatePerRevisionServicesIfAbsent(context.Background(), fakeClient(), testISVC(), v1beta1.DecoderComponent, "", RevisionRoutingSelector{}, nil, nil); err != nil {
		t.Errorf("empty hash must be a no-op, got %v", err)
	}
	if err := CreatePerRevisionServicesIfAbsent(context.Background(), nil, testISVC(), v1beta1.DecoderComponent, "h", RevisionRoutingSelector{}, nil, nil); err == nil {
		t.Error("nil client must error")
	}
}

// A routing Service publishes the application protocol of its serving port.

// The appProtocol values the fixtures declare. The builder copies whatever a
// Component declares, so these are test data only.
const (
	declaredH2C = "kubernetes.io/h2c"
	declaredWS  = "kubernetes.io/ws"
)

// namedPort is one TCP container port.
func namedPort(name string, number int32) corev1.ContainerPort {
	return corev1.ContainerPort{Name: name, ContainerPort: number, Protocol: corev1.ProtocolTCP}
}

// multiListenerPorts is an engine template that opens one listener per
// serving process and names none of them `http`.
func multiListenerPorts() []corev1.ContainerPort {
	return []corev1.ContainerPort{namedPort("engine1", 8001), namedPort("engine2", 8002), namedPort("engine3", 8003), namedPort("engine4", 8004)}
}

// onlyRoutingPort is the one port a routing Service publishes.
func onlyRoutingPort(t *testing.T, svc *corev1.Service) corev1.ServicePort {
	t.Helper()
	if svc == nil || len(svc.Spec.Ports) != 1 {
		t.Fatalf("routing Service must publish exactly one port, got %+v", svc)
	}
	return svc.Spec.Ports[0]
}

// storedRoutingService reads a revision's routing Service from the client.
func storedRoutingService(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, hash string) *corev1.Service {
	t.Helper()
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, component, hash)}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Fatalf("%s routing Service for revision %s: %v", component, hash, err)
	}
	return svc
}

// checkAppProtocol compares a port's appProtocol with the one wanted; nil
// means none.
func checkAppProtocol(t *testing.T, what string, got, want *string) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%s AppProtocol: got %q want %q", what, ptr.Deref(got, ""), ptr.Deref(want, ""))
	}
}

// The routing Service publishes one port and gives it the appProtocol the
// Component declares for that port's own name, by the stable Service's rule:
// no declarations, an empty value or a value under another name leave it
// unset, whatever the other Components declare. Each row also builds the
// stable Service from the same ports and declarations and checks that the
// two Services agree on the port they share.
func TestBuildPerRevisionRoutingService_AppProtocolFollowsThePublishedPortName(t *testing.T) {
	t.Parallel()
	otherName := []corev1.ContainerPort{namedPort("serve", 30000), namedPort("bootstrap", 8998)}
	cases := []struct {
		name      string
		component v1beta1.ComponentType
		ports     []corev1.ContainerPort
		declared  map[string]string
		wantPort  string
		want      *string
	}{
		{name: "declared for the http port", component: v1beta1.RouterComponent, ports: runnerPorts(), declared: map[string]string{"http": declaredH2C}, wantPort: "http", want: ptr.To(declaredH2C)},
		{name: "no declarations", component: v1beta1.RouterComponent, ports: runnerPorts(), wantPort: "http"},
		{name: "an empty map", component: v1beta1.RouterComponent, ports: runnerPorts(), declared: map[string]string{}, wantPort: "http"},
		{name: "an empty value", component: v1beta1.RouterComponent, ports: runnerPorts(), declared: map[string]string{"http": ""}, wantPort: "http"},
		{name: "declared only for a port the Service does not publish", component: v1beta1.RouterComponent, ports: runnerPorts(), declared: map[string]string{"dist": declaredH2C}, wantPort: "http"},
		{name: "an engine with one listener per process declaring http", component: v1beta1.EngineComponent, ports: multiListenerPorts(), declared: map[string]string{"http": declaredH2C}, wantPort: "engine1"},
		{name: "an engine declaring its first listener beside http", component: v1beta1.EngineComponent, ports: multiListenerPorts(), declared: map[string]string{"http": declaredH2C, "engine1": declaredWS}, wantPort: "engine1", want: ptr.To(declaredWS)},
		{name: "a decoder serving on another name declaring http", component: v1beta1.DecoderComponent, ports: otherName, declared: map[string]string{"http": declaredH2C}, wantPort: "serve"},
		{name: "a decoder serving on http declaring nothing", component: v1beta1.DecoderComponent, ports: runnerPorts(), wantPort: "http"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc, err := BuildPerRevisionRoutingService(testISVC(), tc.component, "hash1", RevisionRoutingSelector{}, tc.ports, tc.declared)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			var wantNumber int32
			for _, p := range tc.ports {
				if p.Name == tc.wantPort {
					wantNumber = p.ContainerPort
				}
			}
			port := onlyRoutingPort(t, svc)
			if port.Name != tc.wantPort || port.Port != wantNumber || port.TargetPort != intstr.FromString(tc.wantPort) {
				t.Errorf("published port: got %+v want %s %d targeting %s", port, tc.wantPort, wantNumber, tc.wantPort)
			}
			checkAppProtocol(t, "per-revision port "+port.Name, port.AppProtocol, tc.want)

			ext := &v1beta1.ComponentExtensionSpec{ServicePortAppProtocols: tc.declared}
			podSpec := &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Ports: tc.ports}}}
			stable := service.NewServiceReconciler(nil, nil, metav1.ObjectMeta{Name: "llama-70b-" + string(tc.component), Namespace: "prod"}, ext, podSpec, nil, nil, nil).Service
			for _, stablePort := range stable.Spec.Ports {
				if stablePort.Name != port.Name {
					continue
				}
				if !reflect.DeepEqual(stablePort.AppProtocol, port.AppProtocol) {
					t.Errorf("port %s: the stable Service says %q, the per-revision Service %q", port.Name, ptr.Deref(stablePort.AppProtocol, ""), ptr.Deref(port.AppProtocol, ""))
				}
				return
			}
			t.Errorf("stable Service has no port named %q: %+v", port.Name, stable.Spec.Ports)
		})
	}
}

// The two writers of a revision's routing Service. The ensure path rewrites
// the port on every pass: a Service created before its Component's
// declaration reached it gains the appProtocol in place and loses it again
// when the declaration goes, while the allocated ClusterIP, the selector,
// the type and the port mapping stay as they were. The create-if-absent
// path, which a peer replica runs before the pods exist, publishes a
// declaration it is given and leaves an existing Service as found; the next
// ensure writes the declaration onto it.
func TestPerRevisionRoutingService_AppProtocolWritePaths(t *testing.T) {
	t.Parallel()
	type writer struct {
		name  string
		write func(context.Context, client.Client, *v1beta1.InferenceService, map[string]string) error
	}
	ensure := writer{"ensure", func(ctx context.Context, c client.Client, isvc *v1beta1.InferenceService, declared map[string]string) error {
		_, err := EnsurePerRevisionServices(ctx, c, isvc, v1beta1.RouterComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), declared)
		return err
	}}
	create := writer{"create-if-absent", func(ctx context.Context, c client.Client, isvc *v1beta1.InferenceService, declared map[string]string) error {
		return CreatePerRevisionServicesIfAbsent(ctx, c, isvc, v1beta1.RouterComponent, "hash1", RevisionRoutingSelector{}, runnerPorts(), declared)
	}}
	type write struct {
		by       writer
		declared map[string]string
		want     *string
	}
	declared, h2c := map[string]string{"http": declaredH2C}, ptr.To(declaredH2C)
	cases := []struct {
		name   string
		writes []write
	}{
		{name: "the ensure path adds and removes the declaration in place", writes: []write{
			{by: ensure}, {by: ensure, declared: declared, want: h2c}, {by: ensure}}},
		{name: "the create path publishes a declaration it is given", writes: []write{
			{by: create, declared: declared, want: h2c}}},
		{name: "the create path leaves an existing Service as found until an ensure rewrites it", writes: []write{
			{by: create}, {by: create, declared: declared}, {by: ensure, declared: declared, want: h2c}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, c, isvc := context.Background(), fakeClient(), testISVC()
			var first *corev1.Service
			for i, w := range tc.writes {
				if err := w.by.write(ctx, c, isvc, w.declared); err != nil {
					t.Fatalf("write %d (%s): %v", i, w.by.name, err)
				}
				svc := storedRoutingService(t, c, isvc, v1beta1.RouterComponent, "hash1")
				checkAppProtocol(t, fmt.Sprintf("after write %d (%s)", i, w.by.name), onlyRoutingPort(t, svc).AppProtocol, w.want)
				if first == nil {
					first = allocateClusterIP(t, c, svc)
					continue
				}
				checkRoutingServiceKept(t, svc, first)
			}
		})
	}
}

// allocateClusterIP writes the ClusterIP the apiserver would allocate onto a
// stored routing Service and returns it as stored.
func allocateClusterIP(t *testing.T, c client.Client, svc *corev1.Service) *corev1.Service {
	t.Helper()
	svc.Spec.ClusterIP = "10.0.0.10"
	svc.Spec.ClusterIPs = []string{"10.0.0.10"}
	if err := c.Update(context.Background(), svc); err != nil {
		t.Fatalf("set allocated ClusterIP: %v", err)
	}
	return svc
}

// checkRoutingServiceKept fails when a rewrite moved anything but the port's
// appProtocol: the allocated ClusterIP, the selector, the type and the port
// mapping of a routing Service outlive every ensure.
func checkRoutingServiceKept(t *testing.T, got, before *corev1.Service) {
	t.Helper()
	if got.Spec.ClusterIP != before.Spec.ClusterIP || !reflect.DeepEqual(got.Spec.ClusterIPs, before.Spec.ClusterIPs) {
		t.Errorf("allocated ClusterIP changed: ClusterIP=%q ClusterIPs=%v", got.Spec.ClusterIP, got.Spec.ClusterIPs)
	}
	if !reflect.DeepEqual(got.Spec.Selector, before.Spec.Selector) {
		t.Errorf("selector changed: got %v want %v", got.Spec.Selector, before.Spec.Selector)
	}
	if got.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Errorf("Service type: got %q want ClusterIP", got.Spec.Type)
	}
	after, prior := onlyRoutingPort(t, got), onlyRoutingPort(t, before)
	after.AppProtocol, prior.AppProtocol = nil, nil
	if !reflect.DeepEqual(after, prior) {
		t.Errorf("port mapping changed: got %+v want %+v", after, prior)
	}
}

// The coordination pass hands each Component its own declarations. The
// router gets h2c on `http`. The engine serves on engine1 and gets the value
// it declared for engine1, not its `http` value. The decoder serves on `http`
// and declares nothing, so it gets nothing although the router declares `http`.
func TestReconcile_RevisionServicesCarryDeclaredAppProtocol(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	c := testClient(
		buildPod(isvc, v1beta1.RouterComponent, "rhash", 0),
		buildPod(isvc, v1beta1.EngineComponent, "ehash", 1),
		buildPod(isvc, v1beta1.DecoderComponent, "dhash", 2),
	)
	ports := testComponentRunnerPorts()
	ports[v1beta1.EngineComponent] = multiListenerPorts()
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC:                     isvc,
		Client:                   c,
		Reader:                   c,
		Now:                      time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent),
		ComponentRunnerPorts:     ports,
		ComponentServicePortAppProtocols: map[v1beta1.ComponentType]map[string]string{
			v1beta1.RouterComponent: {"http": declaredH2C},
			v1beta1.EngineComponent: {"http": declaredH2C, "engine1": declaredWS},
		},
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, tc := range []struct {
		component      v1beta1.ComponentType
		hash, wantPort string
		want           *string
	}{
		{component: v1beta1.RouterComponent, hash: "rhash", wantPort: "http", want: ptr.To(declaredH2C)},
		{component: v1beta1.EngineComponent, hash: "ehash", wantPort: "engine1", want: ptr.To(declaredWS)},
		{component: v1beta1.DecoderComponent, hash: "dhash", wantPort: "http"},
	} {
		port := onlyRoutingPort(t, storedRoutingService(t, c, isvc, tc.component, tc.hash))
		if port.Name != tc.wantPort {
			t.Errorf("%s routing port: got %s want %s", tc.component, port.Name, tc.wantPort)
		}
		checkAppProtocol(t, string(tc.component)+" routing port", port.AppProtocol, tc.want)
	}
}

// A Service update compares the fields the controller owns.

// ownedLeafChange changes one leaf of the owned fields of a Service.
type ownedLeafChange struct {
	path   string
	change func(*corev1.Service)
}

// ownedLeafChanges are the changes to a stored per-revision Service: each
// map emptied, grown, changed in one value and shrunk; each list emptied
// and grown; each scalar and pointer of the owner reference and of a port
// moved, cleared or filled; the flag flipped. A routing Service carries a
// published port, so its list holds the port's leaves; a headless one
// carries none, so its list only grows the ports. selectorDeleteKey is a
// selector entry the side carries.
func ownedLeafChanges(selectorDeleteKey string, withPorts bool) []ownedLeafChange {
	changes := []ownedLeafChange{
		{"labels=nil", func(s *corev1.Service) { s.Labels = nil }},
		{"labels={}", func(s *corev1.Service) { s.Labels = map[string]string{} }},
		{"labels+1", func(s *corev1.Service) { s.Labels["added"] = "" }},
		{"labels[component]", func(s *corev1.Service) { s.Labels[constants.OMEComponentLabel] = "decoder" }},
		{"labels-managed-by", func(s *corev1.Service) { delete(s.Labels, query.LabelManagedBy) }},
		{"ownerReferences=nil", func(s *corev1.Service) { s.OwnerReferences = nil }},
		{"ownerReferences=[]", func(s *corev1.Service) { s.OwnerReferences = []metav1.OwnerReference{} }},
		{"ownerReferences+1", func(s *corev1.Service) { s.OwnerReferences = append(s.OwnerReferences, metav1.OwnerReference{}) }},
		{"ownerReferences[0].apiVersion", func(s *corev1.Service) { s.OwnerReferences[0].APIVersion += "x" }},
		{"ownerReferences[0].kind", func(s *corev1.Service) { s.OwnerReferences[0].Kind += "x" }},
		{"ownerReferences[0].name", func(s *corev1.Service) { s.OwnerReferences[0].Name += "x" }},
		{"ownerReferences[0].uid", func(s *corev1.Service) { s.OwnerReferences[0].UID += "x" }},
		{"ownerReferences[0].controller=nil", func(s *corev1.Service) { s.OwnerReferences[0].Controller = nil }},
		{"ownerReferences[0].controller=false", func(s *corev1.Service) { s.OwnerReferences[0].Controller = ptr.To(false) }},
		{"ownerReferences[0].blockOwnerDeletion=nil", func(s *corev1.Service) { s.OwnerReferences[0].BlockOwnerDeletion = nil }},
		{"ownerReferences[0].blockOwnerDeletion=false", func(s *corev1.Service) { s.OwnerReferences[0].BlockOwnerDeletion = ptr.To(false) }},
		{"selector=nil", func(s *corev1.Service) { s.Spec.Selector = nil }},
		{"selector={}", func(s *corev1.Service) { s.Spec.Selector = map[string]string{} }},
		{"selector+1", func(s *corev1.Service) { s.Spec.Selector["added"] = "" }},
		{"selector[revision]", func(s *corev1.Service) { s.Spec.Selector[query.LabelRevisionHash] = "other" }},
		{"selector-" + selectorDeleteKey, func(s *corev1.Service) { delete(s.Spec.Selector, selectorDeleteKey) }},
		{"publishNotReadyAddresses", func(s *corev1.Service) { s.Spec.PublishNotReadyAddresses = !s.Spec.PublishNotReadyAddresses }},
	}
	if !withPorts {
		changes = append(changes, ownedLeafChange{"ports+1", func(s *corev1.Service) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{})
		}})
		return changes
	}
	return append(changes,
		ownedLeafChange{"ports=nil", func(s *corev1.Service) { s.Spec.Ports = nil }},
		ownedLeafChange{"ports=[]", func(s *corev1.Service) { s.Spec.Ports = []corev1.ServicePort{} }},
		ownedLeafChange{"ports+1", func(s *corev1.Service) { s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{}) }},
		ownedLeafChange{"ports[0].name", func(s *corev1.Service) { s.Spec.Ports[0].Name += "x" }},
		ownedLeafChange{"ports[0].protocol", func(s *corev1.Service) { s.Spec.Ports[0].Protocol = corev1.ProtocolUDP }},
		ownedLeafChange{"ports[0].appProtocol=nil", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = nil }},
		ownedLeafChange{"ports[0].appProtocol", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = ptr.To("http") }},
		ownedLeafChange{"ports[0].appProtocol=empty", func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = ptr.To("") }},
		ownedLeafChange{"ports[0].port", func(s *corev1.Service) { s.Spec.Ports[0].Port++ }},
		ownedLeafChange{"ports[0].targetPort.type", func(s *corev1.Service) { s.Spec.Ports[0].TargetPort = intstr.FromInt32(8000) }},
		ownedLeafChange{"ports[0].targetPort.strVal", func(s *corev1.Service) { s.Spec.Ports[0].TargetPort = intstr.FromString("web") }},
		ownedLeafChange{"ports[0].targetPort.intVal", func(s *corev1.Service) {
			s.Spec.Ports[0].TargetPort = intstr.FromInt32(8000)
		}},
		ownedLeafChange{"ports[0].nodePort", func(s *corev1.Service) { s.Spec.Ports[0].NodePort++ }},
	)
}

// keptLeafChange leaves the owned fields as rendered: a field the writer
// does not own, or a nil map or list where the render holds none.
type keptLeafChange struct {
	path   string
	change func(*corev1.Service)
}

// keptLeafChanges are the changes a stored Service keeps without a write:
// another owner's annotation, the cluster IP, the type, the apiserver's
// defaults, the status, the identity, and a nil against an empty list of
// ports on a headless Service.
func keptLeafChanges(withEmptyPorts bool) []keptLeafChange {
	changes := []keptLeafChange{
		{"an annotation", func(s *corev1.Service) { s.Annotations = map[string]string{"example.com/note": "kept"} }},
		{"the cluster IP", func(s *corev1.Service) { s.Spec.ClusterIP, s.Spec.ClusterIPs = "10.0.0.9", []string{"10.0.0.9"} }},
		{"the type", func(s *corev1.Service) { s.Spec.Type = corev1.ServiceTypeNodePort }},
		{"the session affinity", func(s *corev1.Service) { s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP }},
		{"the status", func(s *corev1.Service) {
			s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.7"}}
		}},
		{"the resource version", func(s *corev1.Service) { s.ResourceVersion = "8" }},
	}
	if withEmptyPorts {
		changes = append(changes, keptLeafChange{"empty ports", func(s *corev1.Service) { s.Spec.Ports = []corev1.ServicePort{} }})
	}
	return changes
}

// The read answers as the semantic compare of the owned fields answers on
// every leaf of a stored Service: one that differs in an owned leaf reads
// as different, one that differs outside them reads as matching, and a
// Service matches its own copy. The leaves are listed by hand, so the field
// counts of the types they belong to are held: a field added to a port, an
// owner reference, the target port or the owned set fails this test until
// the read covers it and the list changes it.
func TestPerRevisionServiceWrite_MatchesCachedAgreesWithTheSemanticCompareOnEveryOwnedLeaf(t *testing.T) {
	t.Parallel()
	for name, want := range map[string]struct {
		typ    reflect.Type
		fields int
	}{
		"a port":             {reflect.TypeOf(corev1.ServicePort{}), 6},
		"an owner reference": {reflect.TypeOf(metav1.OwnerReference{}), 6},
		"a target port":      {reflect.TypeOf(intstr.IntOrString{}), 3},
		"the owned fields":   {reflect.TypeOf(perRevisionServiceFields{}), 5},
	} {
		if got := want.typ.NumField(); got != want.fields {
			t.Fatalf("%s has %d fields, this test knows %d; read the new field in the compare and change it here", name, got, want.fields)
		}
	}
	w := newServiceWriteWorld(t)
	for _, write := range w.sides() {
		side := sideName(write)
		desired, err := write.desired()
		if err != nil {
			t.Fatalf("%s: render: %v", side, err)
		}
		want := perRevisionServiceFieldsOf(desired)
		selectorDeleteKey := query.LabelRunner
		if write.headless {
			selectorDeleteKey = query.LabelManagedBy
		}
		for _, leaf := range ownedLeafChanges(selectorDeleteKey, !write.headless) {
			changed := desired.DeepCopy()
			leaf.change(changed)
			if equality.Semantic.DeepEqual(want, perRevisionServiceFieldsOf(changed)) {
				t.Errorf("%s/%s: the semantic compare reads the changed Service as equal; the change is not one", side, leaf.path)
			}
			if write.matchesCached(changed) {
				t.Errorf("%s/%s: matchesCached = true, the semantic compare says false", side, leaf.path)
			}
			if !write.matchesCached(desired.DeepCopy()) {
				t.Errorf("%s/%s: the rendered Service and its copy read as different", side, leaf.path)
			}
		}
		for _, kept := range keptLeafChanges(write.headless) {
			changed := desired.DeepCopy()
			kept.change(changed)
			if !equality.Semantic.DeepEqual(want, perRevisionServiceFieldsOf(changed)) {
				t.Errorf("%s/%s: the semantic compare reads the kept change as different; the fixture is wrong", side, kept.path)
			}
			if !write.matchesCached(changed) {
				t.Errorf("%s/%s: matchesCached = false over a field the writer does not own", side, kept.path)
			}
		}
	}
}

// matchDraw is one randomized shape of a revision's pair: the inputs the
// builders read.
type matchDraw struct {
	component    v1beta1.ComponentType
	hash         string
	protocol     string
	routing      RevisionRoutingSelector
	ports        []corev1.ContainerPort
	appProtocols map[string]string
}

// matchDraws is 200 revisions drawn from a fixed seed: both Components,
// hashes, a pairing protocol present or absent, every routing mode, port
// sets with the serving port named, unnamed, first or missing, and app
// protocols declared, empty or absent.
func matchDraws() []matchDraw {
	rng := rand.New(rand.NewSource(20261127))
	components := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	routings := []RevisionRoutingSelector{{}, {LeaderOnly: true}, {LeaderOnly: true, PodOrdinal: true}, {PodOrdinal: true}}
	portSets := [][]corev1.ContainerPort{
		nil,
		{},
		{{Name: "http", ContainerPort: 8000}},
		{{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}},
		{{ContainerPort: 9000, Protocol: corev1.ProtocolUDP}},
		{{Name: "metrics", ContainerPort: 9090}, {Name: "http", ContainerPort: 8000}},
		{{Name: "dist", ContainerPort: 5000}, {ContainerPort: 6000}},
	}
	protocolSets := []map[string]string{
		nil,
		{},
		{"http": "kubernetes.io/h2c"},
		{"http": "kubernetes.io/ws"},
		{"other": "kubernetes.io/h2c"},
	}
	var draws []matchDraw
	for i := 0; i < 200; i++ {
		protocol := ""
		if rng.Intn(2) == 0 {
			protocol = "transfer-v2"
		}
		draws = append(draws, matchDraw{
			component:    components[rng.Intn(len(components))],
			hash:         []string{"hash1", "a02f9c1e"}[rng.Intn(2)],
			protocol:     protocol,
			routing:      routings[rng.Intn(len(routings))],
			ports:        portSets[rng.Intn(len(portSets))],
			appProtocols: protocolSets[rng.Intn(len(protocolSets))],
		})
	}
	return draws
}

// The read agrees with the rendered compare on every randomized draw: over
// the rendered Service itself, over each owned leaf changed alone, and over
// each kept change. A draw the builders refuse is refused by the read's own
// checks first, without rendering.
func TestPerRevisionServiceWrite_MatchesCachedAgreesWithTheRenderedCompareOnRandomDraws(t *testing.T) {
	t.Parallel()
	for n, draw := range matchDraws() {
		checkMatchDraw(t, n, draw)
	}
}

// checkMatchDraw holds one draw's pair to the rendered compare: each side
// matches its render, answers as the semantic compare on every leaf, and
// refuses exactly the draws the render refuses.
func checkMatchDraw(t *testing.T, n int, draw matchDraw) {
	t.Helper()
	isvc := testISVC()
	isvc.Name, isvc.UID = "fleet-draw", "fleet-draw-uid"
	pair, err := resolveForDraw(isvc, draw)
	if err != nil {
		t.Fatalf("draw %d: resolve: %v", n, err)
	}
	for _, write := range []perRevisionServiceWrite{pair.routing, pair.headless} {
		checkMatchDrawSide(t, n, draw, write)
	}
}

// checkMatchDrawSide holds one side of one draw to the rendered compare.
func checkMatchDrawSide(t *testing.T, n int, draw matchDraw, write perRevisionServiceWrite) {
	t.Helper()
	side := sideName(write)
	desired, err := write.desired()
	if err != nil {
		if len(draw.ports) > 0 {
			t.Fatalf("draw %d/%s could not build a Service for declared ports %v (%v)", n, side, draw.ports, err)
		}
		checkMatchRefusal(t, n, side, write, err)
		return
	}
	if !write.headless {
		if _, ok := servingContainerPort(draw.ports); !ok {
			t.Fatalf("draw %d/%s: the render passes where no serving port exists", n, side)
		}
	}
	want := perRevisionServiceFieldsOf(desired)
	if !write.matchesCached(desired.DeepCopy()) {
		t.Errorf("draw %d/%s: the rendered Service reads as different from itself", n, side)
	}
	for _, leaf := range ownedLeafChanges(query.LabelRevisionHash, !write.headless) {
		changed := desired.DeepCopy()
		leaf.change(changed)
		checkMatchAnswer(t, n, side, leaf.path, want, perRevisionServiceFieldsOf(changed), write.matchesCached(changed))
	}
	for _, kept := range keptLeafChanges(write.headless) {
		changed := desired.DeepCopy()
		kept.change(changed)
		checkMatchAnswer(t, n, side, kept.path, want, perRevisionServiceFieldsOf(changed), write.matchesCached(changed))
	}
}

// A routing Service without a port fails validation before the writer reads the cache.
func checkMatchRefusal(t *testing.T, n int, side string, write perRevisionServiceWrite, renderErr error) {
	t.Helper()
	if write.headless || !errors.Is(renderErr, ErrNoServingPort) {
		t.Fatalf("draw %d/%s: unexpected render error %v", n, side, renderErr)
	}
	cache := newPassCache()
	err := ensureService(context.Background(), cache, write)
	want := "build per-revision service " + write.name + ": " + renderErr.Error()
	if !errors.Is(err, ErrNoServingPort) || err.Error() != want {
		t.Fatalf("draw %d/%s: writer returned %v, want %s", n, side, err, want)
	}
	if cache.reads != 0 || cache.writes != 0 {
		t.Errorf("draw %d/%s: missing port caused %d reads and %d writes", n, side, cache.reads, cache.writes)
	}
}

// checkMatchAnswer holds one read to the semantic compare's answer.
func checkMatchAnswer(t *testing.T, n int, side, path string, want, got perRevisionServiceFields, match bool) {
	t.Helper()
	if want, got := equality.Semantic.DeepEqual(want, got), match; want != got {
		t.Errorf("draw %d/%s/%s: matchesCached = %v, the semantic compare says %v", n, side, path, match, want)
	}
}

// resolveForDraw resolves a revision's pair from one draw, with the
// ControllerRevision a pairing protocol needs served from a stand-in.
func resolveForDraw(isvc *v1beta1.InferenceService, draw matchDraw) (perRevisionPair, error) {
	cache := newPassCache()
	cache.put(pairingCR(isvc.Namespace, isvc.Name, draw.component, draw.hash, draw.protocol))
	return resolvePerRevisionPair(context.Background(), cache, isvc, draw.component, draw.hash, draw.routing, draw.ports, draw.appProtocols)
}

func TestPerRevisionServiceWriter_RepairsEachLabelAndSelectorValue(t *testing.T) {
	t.Parallel()
	w := newServiceWriteWorld(t)
	for _, side := range w.sides() {
		for field, values := range map[string]func(*corev1.Service) map[string]string{
			"labels":   func(s *corev1.Service) map[string]string { return s.Labels },
			"selector": func(s *corev1.Service) map[string]string { return s.Spec.Selector },
		} {
			for key := range values(w.rendered(t, side)) {
				t.Run(sideName(side)+"/"+field+"/"+key, func(t *testing.T) {
					w := newServiceWriteWorld(t)
					want := w.stored(t, side.name)
					w.change(t, side.name, func(s *corev1.Service) { values(s)[key] += "-other" })
					if _, writes := w.pass(t, w.cache); writes != 1 {
						t.Fatalf("wrote %d Services after one value changed, want 1", writes)
					}
					if got := w.stored(t, side.name); !equality.Semantic.DeepEqual(want, got) {
						t.Errorf("after the write, %s has %v, want %v", field, values(got), values(want))
					}
				})
			}
		}
	}
}

// The controller writes each per-revision Service when its fields differ.

var updateServiceWrites = flag.Bool("update-service-writes", false, "re-record testdata/per_revision_service_writes.json and testdata/per_revision_service_write_allocations.json from this run")

// serviceWritePairingProtocol is the pairing protocol the revision's
// ControllerRevision carries, so the routing Service has the protocol label.
const serviceWritePairingProtocol = "transfer-v2"

// serviceWriteWorld is one revision of an engine Component as the writer
// finds it at rest: the ControllerRevision with a pairing protocol, and the
// revision's two Services stored as the apiserver holds them after the
// writer's create, with a value in every field the writer owns (a leader
// and ordinal selector, a published port with an app protocol, the protocol
// label, the owner reference, the headless publish flag). The cache
// stand-in copies on Get and counts reads and writes.
type serviceWriteWorld struct {
	isvc      *v1beta1.InferenceService
	component v1beta1.ComponentType
	hash      string
	routing   RevisionRoutingSelector
	ports     []corev1.ContainerPort
	protocols map[string]string
	cache     *passCache
	pair      perRevisionPair
}

func newServiceWriteWorld(tb testing.TB) *serviceWriteWorld {
	tb.Helper()
	w := &serviceWriteWorld{
		isvc: testISVC(), component: v1beta1.EngineComponent, hash: "hash1",
		routing: RevisionRoutingSelector{LeaderOnly: true, PodOrdinal: true},
		ports:   runnerPorts(), protocols: map[string]string{"http": declaredH2C},
		cache: newPassCache(),
	}
	w.cache.put(pairingCR(w.isvc.Namespace, w.isvc.Name, w.component, w.hash, serviceWritePairingProtocol))
	pair, err := resolvePerRevisionPair(context.Background(), w.cache, w.isvc, w.component, w.hash, w.routing, w.ports, w.protocols)
	if err != nil {
		tb.Fatalf("resolvePerRevisionPair: %v", err)
	}
	w.pair = pair
	w.cache.put(storedByTheAPIServer(w.rendered(tb, pair.routing), "10.0.0.5"))
	w.cache.put(storedByTheAPIServer(w.rendered(tb, pair.headless), corev1.ClusterIPNone))
	return w
}

// rendered is a Service as the writer renders it from its inputs.
func (w *serviceWriteWorld) rendered(tb testing.TB, write perRevisionServiceWrite) *corev1.Service {
	tb.Helper()
	svc, err := write.desired()
	if err != nil {
		tb.Fatalf("render %s: %v", write.name, err)
	}
	return svc
}

// storedByTheAPIServer is a Service as the apiserver holds it after the
// writer's create: the identity, the timestamp and the defaults it fills in
// beside what the writer sent.
func storedByTheAPIServer(svc *corev1.Service, clusterIP string) *corev1.Service {
	stored := svc.DeepCopy()
	stored.UID = types.UID(svc.Name + "-uid")
	stored.ResourceVersion = "7"
	stored.CreationTimestamp = metav1.NewTime(time.Date(2026, time.January, 2, 3, 4, 5, 0, time.UTC))
	stored.Spec.ClusterIP = clusterIP
	stored.Spec.ClusterIPs = []string{clusterIP}
	stored.Spec.IPFamilies = []corev1.IPFamily{corev1.IPv4Protocol}
	stored.Spec.IPFamilyPolicy = ptr.To(corev1.IPFamilyPolicySingleStack)
	stored.Spec.SessionAffinity = corev1.ServiceAffinityNone
	stored.Spec.InternalTrafficPolicy = ptr.To(corev1.ServiceInternalTrafficPolicyCluster)
	return stored
}

// pass runs the writer once over the revision's pair through c and returns
// the cache reads and writes of that pass alone.
func (w *serviceWriteWorld) pass(tb testing.TB, c client.Client) (reads, writes int64) {
	tb.Helper()
	w.cache.reads, w.cache.writes = 0, 0
	if _, err := EnsurePerRevisionServices(context.Background(), c, w.isvc, w.component, w.hash, w.routing, w.ports, w.protocols); err != nil {
		tb.Fatalf("EnsurePerRevisionServices: %v", err)
	}
	return w.cache.reads, w.cache.writes
}

// stored reads a Service as the cache holds it.
func (w *serviceWriteWorld) stored(tb testing.TB, name string) *corev1.Service {
	tb.Helper()
	svc := &corev1.Service{}
	if err := w.cache.Get(context.Background(), client.ObjectKey{Namespace: w.isvc.Namespace, Name: name}, svc); err != nil {
		tb.Fatalf("stored Service %s: %v", name, err)
	}
	return svc
}

// change rewrites a stored Service, as another writer or the apiserver
// would between two passes; a nil change removes it.
func (w *serviceWriteWorld) change(tb testing.TB, name string, mutate func(*corev1.Service)) {
	tb.Helper()
	if mutate == nil {
		delete(w.cache.objects, passStoreKeyOf(&corev1.Service{}, w.isvc.Namespace, name))
		return
	}
	svc := w.stored(tb, name)
	mutate(svc)
	w.cache.put(svc)
}

// withOwnedFieldsOf is the Service as a write leaves it: everything as
// found, the five fields the writer owns as rendered.
func withOwnedFieldsOf(found, rendered *corev1.Service) *corev1.Service {
	out := found.DeepCopy()
	out.Labels = rendered.DeepCopy().Labels
	out.OwnerReferences = rendered.DeepCopy().OwnerReferences
	out.Spec.Selector = rendered.DeepCopy().Spec.Selector
	out.Spec.Ports = rendered.DeepCopy().Spec.Ports
	out.Spec.PublishNotReadyAddresses = rendered.Spec.PublishNotReadyAddresses
	return out
}

// asCreated is the Service as the writer's create leaves it in the cache:
// the name, the type and the headless cluster IP set at create, the owned
// fields, and the resource version the stand-in gives a new object.
func asCreated(rendered *corev1.Service) *corev1.Service {
	shell := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: rendered.Name, Namespace: rendered.Namespace, ResourceVersion: "1"},
		Spec:       corev1.ServiceSpec{Type: rendered.Spec.Type, ClusterIP: rendered.Spec.ClusterIP},
	}
	return withOwnedFieldsOf(shell, rendered)
}

// recordedWrite is one object the writer handed to Create or Update.
type recordedWrite struct {
	Op     string          `json:"op"`
	Object *corev1.Service `json:"object"`
}

// writeRecorder keeps every object the writer hands to Create and Update,
// in order, so a golden holds the writes byte for byte.
type writeRecorder struct {
	*passCache
	written []recordedWrite
}

func (r *writeRecorder) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	r.written = append(r.written, recordedWrite{Op: "create", Object: obj.(*corev1.Service).DeepCopy()})
	return r.passCache.Create(ctx, obj, opts...)
}

func (r *writeRecorder) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	r.written = append(r.written, recordedWrite{Op: "update", Object: obj.(*corev1.Service).DeepCopy()})
	return r.passCache.Update(ctx, obj, opts...)
}

// A pass over a pair stored as the writer rendered it reads each Service
// once, beside the revision's ControllerRevision, and writes nothing.
func TestPerRevisionServiceWriter_LeavesAMatchingPairAlone(t *testing.T) {
	t.Parallel()
	w := newServiceWriteWorld(t)
	routing, headless := w.stored(t, w.pair.routing.name), w.stored(t, w.pair.headless.name)
	reads, writes := w.pass(t, w.cache)
	if writes != 0 {
		t.Errorf("a pass over a matching pair wrote %d objects, want none", writes)
	}
	if reads != 3 {
		t.Errorf("a pass over a matching pair read %d objects, want 3: the ControllerRevision and each Service once", reads)
	}
	for name, before := range map[string]*corev1.Service{w.pair.routing.name: routing, w.pair.headless.name: headless} {
		if after := w.stored(t, name); !equality.Semantic.DeepEqual(before, after) {
			t.Errorf("%s changed under a pass that had nothing to write", name)
		}
	}
}

// serviceWriteRow is one stored Service changed between two passes; a nil
// change removes it. The side names the Service, "both" the pair.
type serviceWriteRow struct {
	name   string
	side   string
	change func(*corev1.Service)
}

// Every field the writer owns, changed on the stored Service, is written
// back as rendered by the next pass: the labels (the whole map, so a label
// another owner adds is removed), the owner reference, the selector, the
// ports with every field of a port, and publishNotReadyAddresses. A missing
// Service is created with the type and, for the headless one, the cluster
// IP set at create. A write carries the object as read with those fields
// replaced, and the other Service of the pair is not written. The objects
// handed to Create and Update are held byte for byte in
// testdata/per_revision_service_writes.json.
func TestPerRevisionServiceWriter_RewritesEachOwnedFieldThatDrifted(t *testing.T) {
	t.Parallel()
	rows := []serviceWriteRow{
		{name: "a label's value changed", side: "routing", change: func(s *corev1.Service) { s.Labels[constants.OMEComponentLabel] = "decoder" }},
		{name: "the pairing protocol label removed", side: "routing", change: func(s *corev1.Service) { delete(s.Labels, query.LabelPairingProtocol) }},
		{name: "a label added by another owner", side: "routing", change: func(s *corev1.Service) { s.Labels["example.com/team"] = "a" }},
		{name: "the owner reference removed", side: "routing", change: func(s *corev1.Service) { s.OwnerReferences = nil }},
		{name: "the owner reference's controller flag cleared", side: "routing", change: func(s *corev1.Service) { s.OwnerReferences[0].Controller = nil }},
		{name: "the selector widened past the leader", side: "routing", change: func(s *corev1.Service) {
			delete(s.Spec.Selector, query.LabelRunner)
			delete(s.Spec.Selector, query.LabelPodOrdinal)
		}},
		{name: "the selector's revision changed", side: "routing", change: func(s *corev1.Service) { s.Spec.Selector[query.LabelRevisionHash] = "other" }},
		{name: "the port number changed", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports[0].Port = 9000 }},
		{name: "the target port changed to a number", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports[0].TargetPort = intstr.FromInt32(8000) }},
		{name: "the port's protocol changed", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports[0].Protocol = corev1.ProtocolUDP }},
		{name: "the port's app protocol removed", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports[0].AppProtocol = nil }},
		{name: "the port's name changed", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports[0].Name = "web" }},
		{name: "a second port added", side: "routing", change: func(s *corev1.Service) {
			s.Spec.Ports = append(s.Spec.Ports, corev1.ServicePort{Name: "dist", Port: 5000, TargetPort: intstr.FromString("dist"), Protocol: corev1.ProtocolTCP})
		}},
		{name: "the ports emptied", side: "routing", change: func(s *corev1.Service) { s.Spec.Ports = nil }},
		{name: "publishNotReadyAddresses set", side: "routing", change: func(s *corev1.Service) { s.Spec.PublishNotReadyAddresses = true }},
		{name: "missing", side: "routing"},
		{name: "publishNotReadyAddresses cleared", side: "headless", change: func(s *corev1.Service) { s.Spec.PublishNotReadyAddresses = false }},
		{name: "the selector narrowed to the leader", side: "headless", change: func(s *corev1.Service) { s.Spec.Selector[query.LabelRunner] = string(v1beta1.RunnerNameLeader) }},
		{name: "a label removed", side: "headless", change: func(s *corev1.Service) { delete(s.Labels, query.LabelManagedBy) }},
		{name: "missing", side: "headless"},
		{name: "missing", side: "both"},
	}
	writes := map[string][]recordedWrite{}
	for _, row := range rows {
		t.Run(row.side+"/"+row.name, func(t *testing.T) {
			writes[row.side+"/"+row.name] = checkServiceWriteRow(t, row)
		})
	}
	checkServiceWritesGolden(t, writes)
}

// sides are the two Services of the revision's pair, routing first.
func (w *serviceWriteWorld) sides() []perRevisionServiceWrite {
	return []perRevisionServiceWrite{w.pair.routing, w.pair.headless}
}

// sideName names a Service of the pair as the rows do.
func sideName(write perRevisionServiceWrite) string {
	if write.headless {
		return "headless"
	}
	return "routing"
}

// applies reports whether the row changes the given Service.
func (row serviceWriteRow) applies(write perRevisionServiceWrite) bool {
	return row.side == "both" || row.side == sideName(write)
}

// wantAfter is a Service as the pass leaves it under the row: as found when
// the row did not change it, created as rendered when the row removed it,
// else as found with the owned fields as rendered.
func (row serviceWriteRow) wantAfter(write perRevisionServiceWrite, found, rendered *corev1.Service) *corev1.Service {
	switch {
	case !row.applies(write):
		return found
	case row.change == nil:
		return asCreated(rendered)
	default:
		return withOwnedFieldsOf(found, rendered)
	}
}

// checkServiceWriteRow applies one row to a fresh world, runs a pass
// through a recorder, and holds that the pass wrote once per changed
// Service and left each Service as the row's rule says. It returns the
// recorded writes for the golden.
func checkServiceWriteRow(t *testing.T, row serviceWriteRow) []recordedWrite {
	t.Helper()
	w := newServiceWriteWorld(t)
	changed, found := 0, map[string]*corev1.Service{}
	for _, write := range w.sides() {
		if row.applies(write) {
			w.change(t, write.name, row.change)
			changed++
		}
		if row.change != nil || !row.applies(write) {
			found[write.name] = w.stored(t, write.name)
		}
	}
	recorder := &writeRecorder{passCache: w.cache}
	if _, got := w.pass(t, recorder); got != int64(changed) {
		t.Errorf("the pass wrote %d objects, want %d: one per changed Service", got, changed)
	}
	for _, write := range w.sides() {
		want := row.wantAfter(write, found[write.name], w.rendered(t, write))
		if after := w.stored(t, write.name); !equality.Semantic.DeepEqual(want, after) {
			t.Errorf("%s after the pass:\n got %s\nwant %s", write.name, serviceJSON(t, after), serviceJSON(t, want))
		}
	}
	return recorder.written
}

// A field the writer does not own, changed on the stored Service, causes
// no write and stays: another owner's annotation or finalizer, the cluster
// IP and the type (set at create only), the apiserver's defaults, the
// status and the resource version.
func TestPerRevisionServiceWriter_WritesNothingForWhatItDoesNotOwn(t *testing.T) {
	t.Parallel()
	rows := []serviceWriteRow{
		{name: "an annotation from another owner", side: "routing", change: func(s *corev1.Service) { s.Annotations = map[string]string{"example.com/note": "kept"} }},
		{name: "a finalizer from another owner", side: "routing", change: func(s *corev1.Service) { s.Finalizers = []string{"example.com/hold"} }},
		{name: "the cluster IP the apiserver assigned", side: "routing", change: func(s *corev1.Service) {
			s.Spec.ClusterIP, s.Spec.ClusterIPs = "10.0.0.9", []string{"10.0.0.9"}
		}},
		{name: "the type after the create", side: "routing", change: func(s *corev1.Service) { s.Spec.Type = corev1.ServiceTypeNodePort }},
		{name: "the session affinity", side: "routing", change: func(s *corev1.Service) { s.Spec.SessionAffinity = corev1.ServiceAffinityClientIP }},
		{name: "the IP families", side: "routing", change: func(s *corev1.Service) {
			s.Spec.IPFamilies = append(s.Spec.IPFamilies, corev1.IPv6Protocol)
			s.Spec.IPFamilyPolicy = ptr.To(corev1.IPFamilyPolicyPreferDualStack)
		}},
		{name: "the internal traffic policy", side: "routing", change: func(s *corev1.Service) {
			s.Spec.InternalTrafficPolicy = ptr.To(corev1.ServiceInternalTrafficPolicyLocal)
		}},
		{name: "the status", side: "routing", change: func(s *corev1.Service) {
			s.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{IP: "203.0.113.7"}}
		}},
		{name: "the resource version", side: "routing", change: func(s *corev1.Service) { s.ResourceVersion = "8" }},
		{name: "an annotation from another owner", side: "headless", change: func(s *corev1.Service) { s.Annotations = map[string]string{"example.com/note": "kept"} }},
		{name: "a finalizer from another owner", side: "headless", change: func(s *corev1.Service) { s.Finalizers = []string{"example.com/hold"} }},
		{name: "the status", side: "headless", change: func(s *corev1.Service) {
			s.Status.Conditions = []metav1.Condition{{Type: "example.com/Checked", Status: metav1.ConditionTrue, Reason: "Checked", LastTransitionTime: metav1.NewTime(time.Date(2026, time.January, 3, 0, 0, 0, 0, time.UTC))}}
		}},
	}
	for _, row := range rows {
		t.Run(row.side+"/"+row.name, func(t *testing.T) {
			w := newServiceWriteWorld(t)
			name := w.pair.routing.name
			if row.side == "headless" {
				name = w.pair.headless.name
			}
			w.change(t, name, row.change)
			before := w.stored(t, name)
			reads, writes := w.pass(t, w.cache)
			if writes != 0 {
				t.Errorf("the pass wrote %d objects over a field the writer does not own, want none", writes)
			}
			if reads != 3 {
				t.Errorf("the pass read %d objects, want 3", reads)
			}
			if after := w.stored(t, name); !equality.Semantic.DeepEqual(before, after) {
				t.Errorf("%s changed:\n got %s\nwant %s", name, serviceJSON(t, after), serviceJSON(t, before))
			}
		})
	}
}

func serviceJSON(tb testing.TB, svc *corev1.Service) string {
	tb.Helper()
	data, err := json.Marshal(svc)
	if err != nil {
		tb.Fatalf("marshal Service: %v", err)
	}
	return string(data)
}

// serviceWritesJSON renders the writes as a JSON object with one row per
// line, in row order, so a difference reads as the row it is in.
func serviceWritesJSON(t *testing.T, writes map[string][]recordedWrite) []byte {
	t.Helper()
	var out bytes.Buffer
	out.WriteString("{\n")
	for i, row := range slices.Sorted(maps.Keys(writes)) {
		line, err := json.Marshal(writes[row])
		if err != nil {
			t.Fatalf("marshal the writes of %s: %v", row, err)
		}
		if i > 0 {
			out.WriteString(",\n")
		}
		fmt.Fprintf(&out, "  %q: %s", row, line)
	}
	out.WriteString("\n}\n")
	return out.Bytes()
}

// checkServiceWritesGolden holds the objects the writer handed to Create
// and Update byte for byte, per row, or re-records them.
func checkServiceWritesGolden(t *testing.T, writes map[string][]recordedWrite) {
	t.Helper()
	path := filepath.Join("testdata", "per_revision_service_writes.json")
	got := serviceWritesJSON(t, writes)
	if *updateServiceWrites {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v (rerun with -update-service-writes to record it)", path, err)
	}
	if bytes.Equal(want, got) {
		return
	}
	wantLines, gotLines := bytes.Split(want, []byte("\n")), bytes.Split(got, []byte("\n"))
	for i := range max(len(wantLines), len(gotLines)) {
		var wantLine, gotLine []byte
		if i < len(wantLines) {
			wantLine = wantLines[i]
		}
		if i < len(gotLines) {
			gotLine = gotLines[i]
		}
		if !bytes.Equal(wantLine, gotLine) {
			t.Fatalf("the writes differ from %s at line %d:\n golden: %s\n    run: %s\nIf the writer is meant to write this, rerun with -update-service-writes and name the reason in the commit.", path, i+1, wantLine, gotLine)
		}
	}
}

// serviceWriteBudgetCases are the writes a pass at rest makes for one
// revision: each Service alone and the pair through EnsurePerRevisionServices,
// which reads the revision's ControllerRevision as well.
func serviceWriteBudgetCases(tb testing.TB, w *serviceWriteWorld) []struct {
	name string
	op   func()
} {
	tb.Helper()
	ctx := context.Background()
	single := func(write perRevisionServiceWrite) func() {
		return func() {
			if err := ensureService(ctx, w.cache, write); err != nil {
				tb.Fatalf("ensureService %s: %v", write.name, err)
			}
		}
	}
	return []struct {
		name string
		op   func()
	}{
		{name: "routing", op: single(w.pair.routing)},
		{name: "headless", op: single(w.pair.headless)},
		{name: "pair", op: func() {
			if _, err := EnsurePerRevisionServices(ctx, w.cache, w.isvc, w.component, w.hash, w.routing, w.ports, w.protocols); err != nil {
				tb.Fatalf("EnsurePerRevisionServices: %v", err)
			}
		}},
	}
}

// TestPerRevisionServiceWriteStaysWithinBudget holds the allocations and
// bytes of one write pass at rest over each Service of a revision and over
// the pair. A pass at rest that writes anything fails outright.
func TestPerRevisionServiceWriteStaysWithinBudget(t *testing.T) {
	// Allocation samples read process-wide counters and temporarily set GOMAXPROCS to one.
	golden := allocbudget.Open(t, filepath.Join("testdata", "per_revision_service_write_allocations.json"), *updateServiceWrites)
	defer golden.Close()
	w := newServiceWriteWorld(t)
	w.cache.writes = 0
	for _, c := range serviceWriteBudgetCases(t, w) {
		golden.Check(c.name+"/at-rest/allocations", c.op)
		golden.CheckBytes(c.name+"/at-rest/bytes", c.op)
	}
	if w.cache.writes != 0 {
		t.Fatalf("a pass at rest wrote %d objects", w.cache.writes)
	}
}

// BenchmarkPerRevisionServiceWrite is the wall time and the allocations of
// one write pass at rest over each Service of a revision and over the pair.
func BenchmarkPerRevisionServiceWrite(b *testing.B) {
	w := newServiceWriteWorld(b)
	for _, c := range serviceWriteBudgetCases(b, w) {
		b.Run(c.name, func(b *testing.B) {
			w.cache.writes = 0
			b.ReportAllocs()
			for b.Loop() {
				c.op()
			}
			if w.cache.writes != 0 {
				b.Fatalf("a pass at rest wrote %d objects", w.cache.writes)
			}
		})
	}
}
