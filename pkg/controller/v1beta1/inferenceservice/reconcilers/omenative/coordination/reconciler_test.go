package coordination

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	gotypes "go/types"
	"maps"
	"math/rand/v2"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReconcile_NilISVCErrors(t *testing.T) {
	t.Parallel()
	_, err := Reconcile(context.Background(), ReconcileInputs{Client: testClient()})
	if err == nil {
		t.Errorf("nil ISVC: want error")
	}
}

func TestReconcile_NilClientErrors(t *testing.T) {
	t.Parallel()
	_, err := Reconcile(context.Background(), ReconcileInputs{ISVC: testReconcilerISVC()})
	if err == nil {
		t.Errorf("nil Client: want error")
	}
}

func TestReconcile_NoOpForNonOMENativeISVC(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	// No engine/decoder OMENative annotation.
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC:   isvc,
		Client: testClient(),
		Reader: testClient(),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured != 0 {
		t.Errorf("should not emit Services for non-OMENative ISVC: got %d", r.PerRevisionServicesEnsured)
	}
}

func TestReconcile_UsesResolvedOMENativeMembership(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	isvc.Spec.Engine = &v1beta1.EngineSpec{}
	c := testClient(buildPod(isvc, v1beta1.EngineComponent, "hash1", 0))

	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC:   isvc,
		Client: c,
		Reader: c,
		ComponentDeploymentModes: map[v1beta1.ComponentType]constants.DeploymentModeType{
			v1beta1.EngineComponent: constants.OMENative,
		},
		ComponentRunnerPorts: testComponentRunnerPorts(),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured != 1 {
		t.Fatalf("resolved OMENative Engine should ensure one revision Service pair, got %d", r.PerRevisionServicesEnsured)
	}
	for _, name := range []string{
		PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1"),
		PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, "hash1"),
	} {
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, &corev1.Service{}); err != nil {
			t.Errorf("resolved OMENative Engine Service %s missing: %v", name, err)
		}
	}
}

func TestReconcile_EmitsPerRevisionServiceForOMENativeComponent(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 1),
	}
	c := testClient(pods...)
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC:                     isvc,
		Client:                   c,
		Reader:                   c,
		Now:                      time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		ComponentRunnerPorts:     testComponentRunnerPorts(),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured == 0 {
		t.Errorf("should ensure per-revision Services: got %+v", r)
	}
	// Verify the Service exists.
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Errorf("per-revision Service missing: %v", err)
	}
	// The published port comes from the Component's effective serving
	// template, not from a builder-side default.
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 8000 {
		t.Errorf("per-revision Service ports: got %+v want a single port 8000", svc.Spec.Ports)
	}
}

func TestReconcile_UsesObservedRunnerShapeForRevisionServices(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	stablePod := buildRunnerPod(isvc, v1beta1.EngineComponent, "stable", 0, v1beta1.RunnerNameDefault, "0")
	multiLeader := buildRunnerPod(isvc, v1beta1.EngineComponent, "multi", 1, v1beta1.RunnerNameLeader, "0")
	multiWorker := buildRunnerPod(isvc, v1beta1.EngineComponent, "multi", 2, v1beta1.RunnerNameWorker, "0")
	c := testClient(stablePod, multiLeader, multiWorker)

	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC:                     isvc,
		Client:                   c,
		Reader:                   c,
		Now:                      time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		ComponentRunnerPorts:     testComponentRunnerPorts(),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, tc := range []struct {
		hash     string
		multiPod bool
	}{
		{hash: "stable", multiPod: false},
		{hash: "multi", multiPod: true},
	} {
		routing := &corev1.Service{}
		routingKey := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, tc.hash),
		}
		if err := c.Get(context.Background(), routingKey, routing); err != nil {
			t.Fatalf("routing Service for %s missing: %v", tc.hash, err)
		}
		if tc.multiPod {
			if got := routing.Spec.Selector[query.LabelRunner]; got != string(v1beta1.RunnerNameLeader) {
				t.Errorf("multi-pod routing Service selector %s: got %q want %q", query.LabelRunner, got, v1beta1.RunnerNameLeader)
			}
			if got := routing.Spec.Selector[query.LabelPodOrdinal]; got != "0" {
				t.Errorf("multi-pod routing Service selector %s: got %q want 0", query.LabelPodOrdinal, got)
			}
			if !routingSelectorMatches(routing.Spec.Selector, multiLeader.Labels) {
				t.Errorf("multi-pod leader must match routing selector: selector=%v labels=%v", routing.Spec.Selector, multiLeader.Labels)
			}
			if routingSelectorMatches(routing.Spec.Selector, multiWorker.Labels) {
				t.Errorf("multi-pod worker must not match routing selector: selector=%v labels=%v", routing.Spec.Selector, multiWorker.Labels)
			}
		} else {
			if _, ok := routing.Spec.Selector[query.LabelRunner]; ok {
				t.Errorf("single-pod routing Service selector must not include %s: %v", query.LabelRunner, routing.Spec.Selector)
			}
			if _, ok := routing.Spec.Selector[query.LabelPodOrdinal]; ok {
				t.Errorf("single-pod routing Service selector must not include %s: %v", query.LabelPodOrdinal, routing.Spec.Selector)
			}
			if !routingSelectorMatches(routing.Spec.Selector, stablePod.Labels) {
				t.Errorf("single-pod revision must match broad routing selector: selector=%v labels=%v", routing.Spec.Selector, stablePod.Labels)
			}
		}

		headless := &corev1.Service{}
		headlessKey := client.ObjectKey{
			Namespace: isvc.Namespace,
			Name:      PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, tc.hash),
		}
		if err := c.Get(context.Background(), headlessKey, headless); err != nil {
			t.Fatalf("headless Service for %s missing: %v", tc.hash, err)
		}
		if _, ok := headless.Spec.Selector[query.LabelRunner]; ok {
			t.Errorf("headless Service for %s selector must not include %s: %v", tc.hash, query.LabelRunner, headless.Spec.Selector)
		}
		if _, ok := headless.Spec.Selector[query.LabelPodOrdinal]; ok {
			t.Errorf("headless Service for %s selector must not include %s: %v", tc.hash, query.LabelPodOrdinal, headless.Spec.Selector)
		}
	}
}

// A Component whose serving template declares no port gets no routing Service:
// the reconcile still succeeds and the rest of the coordination pass runs.
func TestReconcile_SkipsRoutingServiceWithoutRunnerPort(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	c := testClient(buildPod(isvc, v1beta1.EngineComponent, "hash1", 0))
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(context.Background(), key, svc); !apierrors.IsNotFound(err) {
		t.Errorf("routing Service must not be created without a declared port: err=%v svc=%+v", err, svc)
	}
	headless := &corev1.Service{}
	hkey := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(context.Background(), hkey, headless); err != nil {
		t.Errorf("headless Service should still be ensured: %v", err)
	}
}

func TestReconcile_DataPlaneRunsWithoutCoordinationGroup(t *testing.T) {
	t.Parallel()
	// Updated contract: per-revision Services + Traffic[] are the
	// data plane for HTTPRoute weighted-backendRef consumers.
	// They emit for every OMENative-mode Component, with or without a
	// rolloutCoordination group declared. Only the per-group state
	// machine (Status.RolloutCoordination, RolloutCoordinationReady
	// condition, group events) stays opt-in via the rolloutCoordination
	// block.
	isvc := testOMENativeISVC()
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
	}
	c := testClient(endpointsListed(isvc, pods...)...)
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured == 0 {
		t.Errorf("no groups: per-revision Services should still emit for the data plane, got %d", r.PerRevisionServicesEnsured)
	}
	if isvc.Status.RolloutCoordination != nil {
		t.Errorf("no groups: should not write RolloutCoordination status, got %+v", isvc.Status.RolloutCoordination)
	}
	cs, ok := isvc.Status.Components[v1beta1.EngineComponent]
	if !ok || len(cs.Traffic) == 0 {
		t.Errorf("no groups: Traffic[] should still populate from observed pods, got %+v", cs)
	}
}

// steadyEngineStatus seeds the engine Component as fully settled onto a
// single revision with a converged 100% Traffic[0] target.
func steadyEngineStatus(isvc *v1beta1.InferenceService, hash string) {
	rev := isvc.Name + "-engine-" + hash
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Lifecycle: &v1beta1.LifecycleStatus{
				CurrentRevision: rev,
				UpdateRevision:  rev,
			},
			Traffic: []v1beta1.ComponentTrafficTarget{{
				RevisionName:   PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, hash),
				Percent:        100,
				LatestRevision: true,
			}},
		},
	}
}

// TestReconcile_GCsOrphanWhenRevisionSetLooksConverged verifies that GC runs
// when live and recorded revision sets agree. Traffic uses ready pods while GC
// uses total pods, so set equality does not prove no orphan is collectible.
func TestReconcile_GCsOrphanWhenRevisionSetLooksConverged(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// Post-drain steady state: Traffic records only hash1, and only hash1 has
	// pods — the two sets agree.
	steadyEngineStatus(isvc, "hash1")

	orphanRouting := PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash0")
	orphanHeadless := PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, "hash0")
	objs := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
		// Left behind by the previous revision; no pod carries hash0.
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash0", orphanRouting),
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash0", orphanHeadless),
	}
	c := &listCountingClient{Client: testClient(objs...)}
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured != 1 {
		t.Errorf("ensure must still run for the live hash, got %d want 1", r.PerRevisionServicesEnsured)
	}
	if c.serviceLists == 0 {
		t.Error("orphan sweep must run: got 0 Service LIST calls")
	}
	for _, name := range []string{orphanRouting, orphanHeadless} {
		err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, &corev1.Service{})
		if !apierrors.IsNotFound(err) {
			t.Errorf("orphan Service %s must be deleted, Get returned %v", name, err)
		}
	}
}

// TestReconcile_RecreatesDeletedServiceWhenConverged pins Service
// self-heal: a per-revision Service deleted out-of-band must be recreated
// on the next reconcile even when the live revision-hash set is unchanged
// (converged). Gating ensure on convergence would leave the deleted
// Service gone and the HTTPRoute routing to a dead backend.
func TestReconcile_RecreatesDeletedServiceWhenConverged(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	steadyEngineStatus(isvc, "hash1")
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
	}
	c := testClient(pods...)
	ctx := context.Background()

	// First reconcile creates the per-revision Services for hash1.
	if _, err := Reconcile(ctx, ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		ComponentRunnerPorts:     testComponentRunnerPorts(),
	}); err != nil {
		t.Fatalf("first reconcile: unexpected error: %v", err)
	}
	routingKey := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(ctx, routingKey, &corev1.Service{}); err != nil {
		t.Fatalf("setup: routing Service should exist after first reconcile: %v", err)
	}

	// Delete the routing Service out-of-band (e.g. operator fat-fingered a
	// kubectl delete) while the revision set stays converged.
	if err := c.Delete(ctx, &corev1.Service{ObjectMeta: metav1.ObjectMeta{Namespace: routingKey.Namespace, Name: routingKey.Name}}); err != nil {
		t.Fatalf("delete out-of-band: %v", err)
	}
	if err := c.Get(ctx, routingKey, &corev1.Service{}); err == nil {
		t.Fatalf("setup: routing Service should be gone after delete")
	}

	// Second reconcile: revision set is unchanged (converged), but the
	// deleted Service must be recreated.
	if _, err := Reconcile(ctx, ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		ComponentRunnerPorts:     testComponentRunnerPorts(),
	}); err != nil {
		t.Fatalf("second reconcile: unexpected error: %v", err)
	}
	if err := c.Get(ctx, routingKey, &corev1.Service{}); err != nil {
		t.Errorf("converged revision set: deleted per-revision Service must be recreated, got: %v", err)
	}
}

// TestReconcile_EnsuresServicesWhenRevisionSetDiverges pins the other
// branch of the change-detector: when the live pod-hash set differs from
// the recorded Traffic set (here no Traffic is recorded yet but a live pod
// exists), the full ensure path runs and creates the per-revision Service.
func TestReconcile_EnsuresServicesWhenRevisionSetDiverges(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// No recorded Traffic: recorded set is empty, live set is {hash1}; they
	// diverge, so the ensure path must run and create the Service.
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
	}
	c := testClient(pods...)
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentRunnerPorts: testComponentRunnerPorts(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured == 0 {
		t.Errorf("diverged revision set: per-revision Services must be ensured, got %d", r.PerRevisionServicesEnsured)
	}
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1")}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Errorf("diverged revision set: per-revision Service should be created, got: %v", err)
	}
}

// TestReconcile_ObservesPodsViaCachedClient confirms the coordination
// layer reads per-revision pods through the cached Client, not the live
// Reader: a nil Reader must not be dereferenced. The full observe / ensure
// path runs entirely off Client.
func TestReconcile_ObservesPodsViaCachedClient(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
	}
	c := testClient(endpointsListed(isvc, pods...)...)
	// Reader deliberately nil: if coordination still read pods via Reader
	// this would panic. The cached Client must carry the observation.
	r, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: nil, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if r.PerRevisionServicesEnsured == 0 {
		t.Errorf("cached-read path: pods observed via Client must drive Service ensure, got %d", r.PerRevisionServicesEnsured)
	}
	cs, ok := isvc.Status.Components[v1beta1.EngineComponent]
	if !ok || len(cs.Traffic) == 0 {
		t.Errorf("cached-read path: Traffic[] must populate from pods read via Client, got %+v", cs)
	}
}

func TestReconcile_WritesTrafficStatus(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 1),
	}
	c := testClient(endpointsListed(isvc, pods...)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	cs, ok := isvc.Status.Components[v1beta1.EngineComponent]
	if !ok {
		t.Fatalf("Components[engine] not populated")
	}
	if len(cs.Traffic) != 1 {
		t.Fatalf("Traffic: got %d entries want 1", len(cs.Traffic))
	}
	if cs.Traffic[0].RevisionName != "llama-engine-rev-hash1" {
		t.Errorf("Traffic[0].RevisionName: got %q want llama-engine-rev-hash1", cs.Traffic[0].RevisionName)
	}
	if cs.Traffic[0].Percent != 100 {
		t.Errorf("Traffic[0].Percent: got %d want 100", cs.Traffic[0].Percent)
	}
}

// TestReconcile_TrafficLatestRevisionIdenticalShapeAcrossComponents pins
// the per-Component contract:
// for an ISVC running engine + decoder + router (all OMENative, each on
// a single ControllerRevision), every Component's traffic[0] must carry
// the same canonical shape — LatestRevision=true, Percent=100, and the
// per-revision Service name as RevisionName. The repro showed
// engine.traffic[0] missing the LatestRevision flag while
// decoder.traffic[0] + router.traffic[0] had it set correctly — caused
// by the no-op short-circuit in TrafficDiffersMeaningfully treating the
// flag as cosmetic, so an early reconcile that wrote LatestRevision=false
// (UpdateRevision not yet observed from the IR Status) stranded the
// stale value even after the rollout converged.
func TestReconcile_DoesNotClobberCanaryTraffic(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// Canary owns the engine; canary.Dispatch is the authoritative traffic
	// producer for it (it sets the explicit step weight, decoupled from pod
	// count). coordination.Reconcile runs unconditionally in v2 — it must NOT
	// recompute the engine's traffic from pod proportions and clobber that weight.
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
					{Capacity: intstr.FromString("50%"), Traffic: 10},
					{Capacity: intstr.FromString("100%"), Traffic: 100},
				}},
			},
		},
	}
	// Canary set an explicit 10/90 split (the step weight), independent of pods.
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: "llama-engine-rev-canaryhash", Percent: 10},
			{RevisionName: "llama-engine-rev-stablehash", Percent: 90},
		}},
	}
	// Pods are 50/50 across the two revisions, so coordination's pod-proportional
	// recompute (50/50) differs from the canary's 10/90 and would clobber it.
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "canaryhash", 0),
		buildPod(isvc, v1beta1.EngineComponent, "stablehash", 1),
	}
	c := testClient(pods...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	for _, target := range got {
		var want int32
		switch target.RevisionName {
		case "llama-engine-rev-canaryhash":
			want = 10
		case "llama-engine-rev-stablehash":
			want = 90
		default:
			t.Fatalf("coordination clobbered canary traffic with revision %q", target.RevisionName)
		}
		if target.Percent != want {
			t.Errorf("%s: got %d%% want %d%% — coordination clobbered the canary step weight", target.RevisionName, target.Percent, want)
		}
	}
}

func TestReconcile_TrafficLatestRevisionIdenticalShapeAcrossComponents(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// Add decoder + router as OMENative-mode Components.
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	isvc.Spec.Router = &v1beta1.RouterSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	// Each Component IR identifies the revision that its traffic status
	// treats as latest.
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: isvc.Name + "-engine-engineHash",
		},
	}
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-decoder", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: isvc.Name + "-decoder-decoderHash",
		},
	}
	routerIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-router", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: isvc.Name + "-router-routerHash",
		},
	}
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "engineHash", 0),
		buildPod(isvc, v1beta1.DecoderComponent, "decoderHash", 0),
		buildPod(isvc, v1beta1.RouterComponent, "routerHash", 0),
	}
	c := testClient(endpointsListed(isvc, append(pods, engineIR, decoderIR, routerIR)...)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(
			v1beta1.EngineComponent,
			v1beta1.DecoderComponent,
			v1beta1.RouterComponent,
		),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, comp := range []v1beta1.ComponentType{
		v1beta1.EngineComponent,
		v1beta1.DecoderComponent,
		v1beta1.RouterComponent,
	} {
		cs, ok := isvc.Status.Components[comp]
		if !ok {
			t.Errorf("%s: status entry missing", comp)
			continue
		}
		if len(cs.Traffic) != 1 {
			t.Errorf("%s: Traffic len=%d want 1: %+v", comp, len(cs.Traffic), cs.Traffic)
			continue
		}
		if cs.Traffic[0].Percent != 100 {
			t.Errorf("%s: Percent=%d want 100", comp, cs.Traffic[0].Percent)
		}
		if !cs.Traffic[0].LatestRevision {
			t.Errorf("%s: LatestRevision=false want true (regression)", comp)
		}
	}
}

// TestReconcile_TrafficLatestRevisionFlipPersists is the focused
// reconcile-level check of the no-op short-circuit. On the first
// observation the UpdateRevision is empty (matches the first-reconcile
// race where AggregateIRStatus has not yet mirrored IR.Status). On the
// second observation UpdateRevision is populated. The writer MUST flip
// Traffic[0].LatestRevision from false to true on the second pass —
// TrafficDiffersMeaningfully must not treat the change as cosmetic and
// skip the write.
func TestReconcile_TrafficLatestRevisionFlipPersists(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	pod := buildPod(isvc, v1beta1.EngineComponent, "engineHash", 0)
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status:     v1beta1.InferenceReplicaStatus{
			// First pass: UpdateRevision empty (IR not yet reconciled).
		},
	}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	if err := v1beta1.AddToScheme(scheme); err != nil {
		panic(err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(endpointsListed(isvc, pod, engineIR)...).WithStatusSubresource(&v1beta1.InferenceReplica{}).Build()

	// First reconcile: UpdateRevision empty → LatestRevision=false.
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("first reconcile: unexpected error: %v", err)
	}
	cs1, ok := isvc.Status.Components[v1beta1.EngineComponent]
	if !ok || len(cs1.Traffic) != 1 {
		t.Fatalf("first pass: Traffic missing or wrong len: %+v", cs1.Traffic)
	}
	if cs1.Traffic[0].LatestRevision {
		t.Fatalf("first pass: LatestRevision should be false when UpdateRevision is empty: %+v", cs1.Traffic[0])
	}

	// Mirror the IR controller committing UpdateRevision to IR status.
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), types.NamespacedName{
		Namespace: isvc.Namespace, Name: isvc.Name + "-engine",
	}, ir); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	ir.Status.UpdateRevision = isvc.Name + "-engine-engineHash"
	if err := c.Status().Update(context.Background(), ir); err != nil {
		t.Fatalf("update IR status: %v", err)
	}

	// Second reconcile: same pod set, but UpdateRevision is now
	// observed — LatestRevision must flip to true on the next write.
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("second reconcile: unexpected error: %v", err)
	}
	cs2, ok := isvc.Status.Components[v1beta1.EngineComponent]
	if !ok || len(cs2.Traffic) != 1 {
		t.Fatalf("second pass: Traffic missing or wrong len: %+v", cs2.Traffic)
	}
	if !cs2.Traffic[0].LatestRevision {
		t.Errorf("second pass: LatestRevision did not flip to true (regression: engine traffic[].latestRevision stuck stale)")
	}
}

// TestReconcile_PreviousRolledoutRecordedOnAdvance pins the rolled-out
// identifier contract across two completed rollouts: when the traffic
// converges to 100% on a NEW revision, LatestRolledoutRevision advances
// to the new per-revision Service name and the prior value is demoted
// to PreviousRolledoutRevision. A repeat observation of the SAME
// converged revision must not shift Previous.
func TestReconcile_PreviousRolledoutRecordedOnAdvance(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()

	reconcileWith := func(hash string) {
		t.Helper()
		engineIR := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
			Status: v1beta1.InferenceReplicaStatus{
				UpdateRevision: isvc.Name + "-engine-" + hash, Replicas: 1, UpdatedReplicas: 1,
				InstanceStatuses: servingInstances(isvc.Name, v1beta1.EngineComponent, hash),
			},
		}
		c := testClient(endpointsListed(isvc, buildPod(isvc, v1beta1.EngineComponent, hash, 0), engineIR)...)
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		}); err != nil {
			t.Fatalf("reconcile with hash %s: unexpected error: %v", hash, err)
		}
	}

	// First rollout completes on hashA.
	reconcileWith("hasha")
	cs := isvc.Status.Components[v1beta1.EngineComponent]
	if got, want := cs.LatestRolledoutRevision, "llama-engine-rev-hasha"; got != want {
		t.Fatalf("after first rollout: LatestRolledoutRevision=%q want %q", got, want)
	}
	if cs.PreviousRolledoutRevision != "" {
		t.Fatalf("after first rollout: PreviousRolledoutRevision=%q want empty (no prior rollout)", cs.PreviousRolledoutRevision)
	}

	// Second rollout completes on hashB: Latest advances, Previous
	// records the immediately-prior rolled-out revision.
	reconcileWith("hashb")
	cs = isvc.Status.Components[v1beta1.EngineComponent]
	if got, want := cs.LatestRolledoutRevision, "llama-engine-rev-hashb"; got != want {
		t.Fatalf("after second rollout: LatestRolledoutRevision=%q want %q", got, want)
	}
	if got, want := cs.PreviousRolledoutRevision, "llama-engine-rev-hasha"; got != want {
		t.Fatalf("after second rollout: PreviousRolledoutRevision=%q want %q", got, want)
	}

	// Re-observing the same converged revision must not shift Previous
	// onto the current Latest.
	reconcileWith("hashb")
	cs = isvc.Status.Components[v1beta1.EngineComponent]
	if got, want := cs.PreviousRolledoutRevision, "llama-engine-rev-hasha"; got != want {
		t.Fatalf("after repeat observation: PreviousRolledoutRevision=%q want %q (must not self-demote)", got, want)
	}
	if got, want := cs.LatestRolledoutRevision, "llama-engine-rev-hashb"; got != want {
		t.Fatalf("after repeat observation: LatestRolledoutRevision=%q want %q", got, want)
	}
}

func TestUpdateTrafficStatusRepairsRevisionMetadataWhenTrafficIsCurrent(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	traffic := BuildTrafficTargets(isvc.Name, v1beta1.EngineComponent, []RevisionWeight{
		{RevisionHash: "current", Percent: 100, LatestRevision: true},
	})
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {
			Traffic:                   traffic,
			LatestReadyRevision:       "llama-engine-rev-old-ready",
			LatestRolledoutRevision:   "llama-engine-rev-old",
			PreviousRolledoutRevision: "llama-engine-rev-older",
		},
	}
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: isvc.Name + "-engine-current", Replicas: 1, UpdatedReplicas: 1,
			InstanceStatuses: servingInstances(isvc.Name, v1beta1.EngineComponent, "current"),
		},
	}
	c := testClient(engineIR)

	err := updateTrafficStatus(
		context.Background(),
		c,
		isvc,
		[]v1beta1.ComponentType{v1beta1.EngineComponent},
		map[v1beta1.ComponentType]map[string]int32{
			v1beta1.EngineComponent: {"current": 1},
		},
		1,
	)
	if err != nil {
		t.Fatalf("update traffic status: %v", err)
	}

	cs := isvc.Status.Components[v1beta1.EngineComponent]
	if !reflect.DeepEqual(cs.Traffic, traffic) {
		t.Errorf("Traffic=%+v want unchanged %+v", cs.Traffic, traffic)
	}
	if got, want := cs.LatestReadyRevision, "llama-engine-rev-current"; got != want {
		t.Errorf("LatestReadyRevision=%q want %q", got, want)
	}
	if got, want := cs.LatestRolledoutRevision, "llama-engine-rev-current"; got != want {
		t.Errorf("LatestRolledoutRevision=%q want %q", got, want)
	}
	if got, want := cs.PreviousRolledoutRevision, "llama-engine-rev-old"; got != want {
		t.Errorf("PreviousRolledoutRevision=%q want %q", got, want)
	}

	if err := updateTrafficStatus(
		context.Background(),
		c,
		isvc,
		[]v1beta1.ComponentType{v1beta1.EngineComponent},
		map[v1beta1.ComponentType]map[string]int32{
			v1beta1.EngineComponent: {"current": 1},
		},
		1,
	); err != nil {
		t.Fatalf("repeat update traffic status: %v", err)
	}
	cs = isvc.Status.Components[v1beta1.EngineComponent]
	if got, want := cs.PreviousRolledoutRevision, "llama-engine-rev-old"; got != want {
		t.Errorf("repeat PreviousRolledoutRevision=%q want %q", got, want)
	}
}

func TestRoundedTrafficShareKeepsBothServingVersionsInTheRolloutCheck(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: isvc.Name + "-engine-v2", Replicas: 200, UpdatedReplicas: 200,
		},
	}
	for i := range int(engineIR.Status.Replicas) {
		engineIR.Status.InstanceStatuses = append(engineIR.Status.InstanceStatuses, settledRow(isvc.Name, v1beta1.EngineComponent, i, "v2"))
	}
	counts := map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: {"v1": 1, "v2": 200}}
	if err := updateTrafficStatus(context.Background(), testClient(engineIR), isvc, []v1beta1.ComponentType{v1beta1.EngineComponent}, counts, 0); err != nil {
		t.Fatal(err)
	}
	cs := isvc.Status.Components[v1beta1.EngineComponent]
	if len(cs.Traffic) != 1 || cs.Traffic[0].Percent != 100 || !cs.Traffic[0].LatestRevision {
		t.Fatalf("the version 2 traffic share should round to 100%%, got %+v", cs.Traffic)
	}
	if cs.LatestRolledoutRevision != "" {
		t.Fatalf("both versions still serve, but the pass recorded %q", cs.LatestRolledoutRevision)
	}
}

// singleEngineGroup returns a minimal RolloutSpec that opts the engine
// Component into a rollout group. (v1's Independent policy is gone in v2;
// a lone single-Component blueGreen group is the minimal opt-in that
// keeps the per-revision data plane + group status writing exercised.)
func singleEngineGroup() *v1beta1.RolloutSpec {
	return &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				BlueGreen:  &v1beta1.GroupBlueGreen{},
			},
		},
	}
}

func TestReconcile_WritesGroupStatus(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, BlueGreen: &v1beta1.GroupBlueGreen{}},
		},
	}
	pods := []runtime.Object{buildPod(isvc, v1beta1.EngineComponent, "hash1", 0)}
	c := testClient(pods...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if isvc.Status.RolloutCoordination == nil {
		t.Fatalf("RolloutCoordination status nil")
	}
	if len(isvc.Status.RolloutCoordination.Groups) != 1 {
		t.Fatalf("groups: got %d want 1", len(isvc.Status.RolloutCoordination.Groups))
	}
	g := isvc.Status.RolloutCoordination.Groups[0]
	if g.Name != "0" {
		t.Errorf("Name: got %q want 0", g.Name)
	}
	if g.Phase == "" {
		t.Errorf("Phase should be populated")
	}
}

// A service whose two sides are resized during a roll has its ratio
// reference rewritten to the new counts by the next pass, and the status
// shows them: 8 prefill and 4 decode recorded, the specs now asking for 7
// and 3.
//
// Cells: coordination/Idle/spec.replicas[up]/before, coordination/Idle/spec.replicas[down]/before, coordination/Surging/spec.replicas[up]/before, coordination/Surging/spec.replicas[down]/before
func TestReconcile_RatioReferenceFollowsAScaleMidRoll(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	tol := int32(20)
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: &tol},
		}},
	}
	isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{
		Groups: []v1beta1.RolloutCoordinationGroupStatus{{
			Name:       "0",
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Policy:     v1beta1.CoordinationPolicyRollingUpdate,
			Phase:      v1beta1.CoordinationPhaseSurging,
			ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: map[v1beta1.ComponentType]int32{
				v1beta1.EngineComponent: 8, v1beta1.DecoderComponent: 4,
			}},
		}},
	}
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(7)},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 7, ServingReplicas: 6,
			CurrentRevision: isvc.Name + "-engine-oldHash", UpdateRevision: isvc.Name + "-engine-engineHash",
		},
	}
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-decoder", Namespace: isvc.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(3)},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 3, ServingReplicas: 3,
			CurrentRevision: isvc.Name + "-decoder-oldHash", UpdateRevision: isvc.Name + "-decoder-decoderHash",
		},
	}
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "oldHash", 0),
		buildPod(isvc, v1beta1.DecoderComponent, "oldHash", 0),
	}
	c := testClient(append(pods, engineIR, decoderIR)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	groups := isvc.Status.RolloutCoordination.Groups
	if len(groups) != 1 || groups[0].ObservedRatio == nil {
		t.Fatalf("expected one group with a ratio reference; got %+v", groups)
	}
	got := groups[0].ObservedRatio.Original
	if got[v1beta1.EngineComponent] != 7 || got[v1beta1.DecoderComponent] != 3 {
		t.Fatalf("the status must show the counts the specs ask for now; got original=%v want engine 7, decoder 3", got)
	}
}

func TestReconcile_InvalidGroupShapeErrors(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// A rollingUpdate group with maxSurge=0 AND maxUnavailable=0 is shape-invalid:
	// no surge headroom and no drain headroom, so the roll can never make
	// progress. The webhook rejects it in production; ValidateGroupShape is the
	// runtime safety net the reconciler runs in case an object bypassed admission.
	// (Single-Component rollingUpdate is a valid progression; only the
	// deadlock-budget shape is rejected here. "Sequential without order" is not
	// expressible: Sequential is a run of single-Component blueGreen groups the
	// controller collapses with a derived Order, so it can never be order-less.)
	zero := intstr.FromInt(0)
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				RollingUpdate: &v1beta1.GroupRollingUpdate{
					MaxSurge:       &zero,
					MaxUnavailable: &zero,
				},
			},
		},
	}
	c := testClient()
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err == nil {
		t.Errorf("zero-budget pacing: want error")
	}
}

func TestReconcile_ClearsStaleCoordinationStatusWhenGroupsGone(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	// Pre-seed status as if a prior blueGreen rollout ran and is mid-flight.
	isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{
		Groups: []v1beta1.RolloutCoordinationGroupStatus{
			{Name: "0", Policy: v1beta1.CoordinationPolicyBlueGreen, Phase: v1beta1.CoordinationPhaseSurging},
		},
	}
	isvc.Status.SetCondition(apis.ConditionType(v1beta1.RolloutCoordinationReady), &apis.Condition{
		Type:   apis.ConditionType(v1beta1.RolloutCoordinationReady),
		Status: corev1.ConditionFalse,
		Reason: "InProgress",
	})
	// The ISVC now has NO coordination-style group (switched to canary-only).
	// coordination.Reconcile still runs (unconditional in v2) but ResolveGroups
	// returns empty — it must reconcile the stale status away, not leave it.
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{
			{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}},
			},
		},
	}
	c := testClient()
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if isvc.Status.RolloutCoordination != nil {
		t.Errorf("stale RolloutCoordination not cleared: %+v", isvc.Status.RolloutCoordination)
	}
	cond := isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutCoordinationReady))
	if cond == nil || cond.Status != corev1.ConditionTrue {
		t.Errorf("RolloutCoordinationReady should be resolved to True, got %+v", cond)
	}
}

func buildRunnerPod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, idx int, runner v1beta1.RunnerName, ordinal string) *corev1.Pod {
	pod := buildPod(isvc, component, revisionHash, idx).(*corev1.Pod)
	pod.Labels[query.LabelRunner] = string(runner)
	if ordinal != "" {
		pod.Labels[query.LabelPodOrdinal] = ordinal
	}
	return pod
}

// listCountingClient wraps a client.Client and counts Service LIST calls so
// a test can assert the GC orphan sweep (the heavier namespace Service LIST)
// is skipped when the revision set is converged, while ensure still runs.
type listCountingClient struct {
	client.Client
	serviceLists int
}

func (c *listCountingClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, ok := list.(*corev1.ServiceList); ok {
		c.serviceLists++
	}
	return c.Client.List(ctx, list, opts...)
}

func TestReconcile_ConsiderCoordinationGroupEventFiresForMultiOMENativeWithoutCoord(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	rec := record.NewFakeRecorder(10)
	c := testClient()
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	events := drainEvents(rec)
	var saw bool
	for _, e := range events {
		if contains(e, EventReasonConsiderCoordinationGroup) {
			saw = true
		}
	}
	if !saw {
		t.Errorf("expected %s event for multi-OMENative ISVC without coord block; got %v",
			EventReasonConsiderCoordinationGroup, events)
	}
}

func TestReconcile_ConsiderCoordinationGroupEventNotFiredForSingleComponent(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC() // engine only
	rec := record.NewFakeRecorder(10)
	c := testClient()
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	events := drainEvents(rec)
	for _, e := range events {
		if contains(e, EventReasonConsiderCoordinationGroup) {
			t.Errorf("single-Component ISVC must not get the hint event; got %v", events)
		}
	}
}

func TestReconcile_ConsiderCoordinationGroupEventNotFiredWhenGroupDeclared(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			BlueGreen:  &v1beta1.GroupBlueGreen{},
		}},
	}
	rec := record.NewFakeRecorder(10)
	c := testClient()
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	events := drainEvents(rec)
	for _, e := range events {
		if contains(e, EventReasonConsiderCoordinationGroup) {
			t.Errorf("ISVC with coord block must not get the hint event; got %v", events)
		}
	}
}

func TestReconcile_ConsiderCoordinationGroupEventFiresOnceAcrossReconciles(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{
				constants.DeploymentMode: string(constants.OMENative),
			},
		},
	}
	rec := record.NewFakeRecorder(10)
	c := testClient()
	countAdvisory := func() int {
		n := 0
		for _, e := range drainEvents(rec) {
			if contains(e, EventReasonConsiderCoordinationGroup) {
				n++
			}
		}
		return n
	}
	// First reconcile: transition into the advisory state -> event fires once.
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	}); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if got := countAdvisory(); got != 1 {
		t.Fatalf("expected exactly 1 %s event on first reconcile; got %d",
			EventReasonConsiderCoordinationGroup, got)
	}
	// Second reconcile, same ISVC (CoordinationAdvisory condition now set):
	// the one-shot event must NOT re-fire — a runaway per-reconcile event
	// count is exactly what the condition prevents.
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	}); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	if got := countAdvisory(); got != 0 {
		t.Errorf("advisory event must not re-fire once the CoordinationAdvisory condition is set; got %d", got)
	}
}

// --- buildComponentObservation per-Instance failure rollup ---

func TestBuildComponentObservation_NoStatusReturnsZero(t *testing.T) {
	t.Parallel()
	// No IR status available (nil summary) — observation must
	// report zero values, NOT Failed (otherwise a brand-new ISVC would
	// flip the group to Failed).
	obs := buildComponentObservation(nil, v1beta1.EngineComponent, nil, 0)
	if obs.Failed {
		t.Errorf("missing status must not report Failed; got %+v", obs)
	}
	if obs.FailureMessage != "" {
		t.Errorf("missing status must not carry a FailureMessage; got %q", obs.FailureMessage)
	}
}

func TestBuildComponentObservation_NoFailedInstancesIsNotFailed(t *testing.T) {
	t.Parallel()
	// All Instances Ready/Updating/etc., none Failed — observation
	// reports Failed=false. Pins that the rollup only fires on the
	// explicit Failed phase, not on transient states.
	summary := &v1beta1.InferenceReplicaStatus{
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating},
		},
	}
	obs := buildComponentObservation(summary, v1beta1.EngineComponent, nil, 0)
	if obs.Failed {
		t.Errorf("no Failed Instances should not flip Failed; got %+v", obs)
	}
}

func TestBuildComponentObservation_AnyFailedInstanceMarksComponentFailed(t *testing.T) {
	t.Parallel()
	// One Instance in Phase=Failed — the rollup must mark the
	// Component Failed so the BlueGreen / Sequential / RollingUpdate
	// state machines transition the group to Failed.
	summary := &v1beta1.InferenceReplicaStatus{
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			{Index: 1, Phase: v1beta1.OMENativeInstanceFailed},
		},
	}
	obs := buildComponentObservation(summary, v1beta1.EngineComponent, nil, 0)
	if !obs.Failed {
		t.Errorf("any Failed Instance must mark Component Failed; got %+v", obs)
	}
	if obs.FailureMessage == "" {
		t.Errorf("Failed Component must carry a FailureMessage; got empty")
	}
	if !contains(obs.FailureMessage, "1") {
		t.Errorf("FailureMessage should name the failed Instance index; got %q", obs.FailureMessage)
	}
}

func TestBuildComponentObservation_MultipleFailedInstancesListedInMessage(t *testing.T) {
	t.Parallel()
	// Two Instances in Phase=Failed — message names both.
	summary := &v1beta1.InferenceReplicaStatus{
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceFailed},
			{Index: 2, Phase: v1beta1.OMENativeInstanceFailed},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady},
		},
	}
	obs := buildComponentObservation(summary, v1beta1.EngineComponent, nil, 0)
	if !obs.Failed {
		t.Errorf("two Failed Instances must mark Component Failed; got %+v", obs)
	}
	if !contains(obs.FailureMessage, "0") || !contains(obs.FailureMessage, "2") {
		t.Errorf("FailureMessage should name both failed indices (0, 2); got %q", obs.FailureMessage)
	}
}

func TestBuildComponentObservation_IRSourceMatchesLegacyCopy(t *testing.T) {
	t.Parallel()
	// buildComponentObservation must produce identical
	// ComponentObservation values whether sourced from IR status or
	// the equivalent per-Component ISVC copy — the two representations
	// must agree.
	irStatus := &v1beta1.InferenceReplicaStatus{
		Replicas: 4, ReadyReplicas: 3, ServingReplicas: 3,
		UpdatedReplicas: 2, UpdatedReadyReplicas: 2,
		CurrentRevision: "svc-engine-aaaa", UpdateRevision: "svc-engine-bbbb",
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			{Index: 1, Phase: v1beta1.OMENativeInstanceFailed},
		},
	}
	perRev := map[string]int32{"aaaa": 2, "bbbb": 2}
	got := buildComponentObservation(irStatus, v1beta1.EngineComponent, perRev, 0)
	if got.DesiredReplicas != 4 || got.ReadyPods != 3 || got.ServingPods != 3 ||
		got.NewRevisionPods != 2 || got.NewRevisionReadyPods != 2 ||
		got.TotalPods != 4 || !got.RolloutInFlight || !got.Failed {
		t.Fatalf("IR-sourced observation diverged from legacy copy semantics: %+v", got)
	}
	if got.CurrentRevisionHash != "aaaa" || got.TargetRevisionHash != "bbbb" {
		t.Fatalf("revision hashes diverged: %+v", got)
	}
}

func TestBuildComponentObservation_AtDesiredShapeWithStaticPartition(t *testing.T) {
	t.Parallel()
	// Replicas=8, partition=2: 6 instances Ready on the target (update)
	// revision + 2 held instances Ready on the prior revision is the
	// desired staged shape. buildComponentObservation reports Partition=2
	// and AtDesiredShape=true.
	const target = "svc-engine-bbbb"
	const prior = "svc-engine-aaaa"
	instances := make([]v1beta1.OMENativeInstanceStatus, 0, 8)
	// Indices 0,1 are held on the prior revision (index < partition).
	for i := int32(0); i < 2; i++ {
		instances = append(instances, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior,
		})
	}
	// Indices 2..7 have rolled to the target revision.
	for i := int32(2); i < 8; i++ {
		instances = append(instances, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target,
		})
	}
	summary := &v1beta1.InferenceReplicaStatus{
		Replicas:         8,
		UpdateRevision:   target,
		InstanceStatuses: instances,
	}
	obs := buildComponentObservation(summary, v1beta1.EngineComponent, nil, 2)
	if obs.Partition != 2 {
		t.Fatalf("Partition: got %d want 2", obs.Partition)
	}
	if !obs.AtDesiredShape {
		t.Fatalf("expected AtDesiredShape=true for the converged staged shape; got %+v", obs)
	}

	// Flip one held instance to a non-Ready phase — the staged shape is no
	// longer at rest (held instances must be Ready too), so AtDesiredShape
	// drops to false.
	instances[0].Phase = v1beta1.OMENativeInstanceUpdating
	obs = buildComponentObservation(summary, v1beta1.EngineComponent, nil, 2)
	if obs.AtDesiredShape {
		t.Fatalf("a non-Ready held instance must make AtDesiredShape=false; got %+v", obs)
	}
	if obs.Partition != 2 {
		t.Fatalf("Partition should stay 2 regardless of convergence; got %d", obs.Partition)
	}
}

func TestBuildGroupObservation_PartitionFromProjectedIRSpec(t *testing.T) {
	t.Parallel()
	// The effective partition comes from the projected IR spec (the
	// merged ISVC↔runtime lifecycle). The raw ISVC here carries no
	// lifecycle at all — modeling a partition inherited from the
	// ServingRuntime — yet the observation must still stage the
	// Component at partition 2 and report AtDesiredShape once
	// (Replicas-2) instances are Ready on the target and 2 held
	// instances are Ready on the prior revision.
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"},
	}
	const target = "isvc-engine-bbbb"
	const prior = "isvc-engine-aaaa"
	instances := []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior},
		{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior},
		{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target},
		{Index: 3, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: target},
	}
	partition := int32(2)
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc-engine", Namespace: "default"},
		Spec: v1beta1.InferenceReplicaSpec{
			Lifecycle: &v1beta1.LifecycleSpec{
				UpdateStrategy: &v1beta1.UpdateStrategy{
					RollingUpdate: &v1beta1.RollingUpdate{Partition: &partition},
				},
			},
		},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas:         4,
			CurrentRevision:  prior,
			UpdateRevision:   target,
			InstanceStatuses: instances,
		},
	}
	c := testClient(engineIR)
	obs, err := buildGroupObservation(context.Background(), c, isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	engineObs := obs.Components[v1beta1.EngineComponent]
	if engineObs.Partition != 2 {
		t.Fatalf("Partition must come from the projected IR spec; got %d want 2", engineObs.Partition)
	}
	if !engineObs.AtDesiredShape {
		t.Fatalf("staged shape at the IR-spec partition must report AtDesiredShape=true; got %+v", engineObs)
	}
}

func TestBuildComponentObservation_FailedPropagatesThroughBlueGreen(t *testing.T) {
	t.Parallel()
	// End-to-end: a Failed Instance flows through buildComponentObservation
	// into the BlueGreen state machine, which returns Phase=Failed for
	// the group. The cluster-level suite pins the same path end to end.
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc-test", Namespace: "default"},
	}
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc-test-engine", Namespace: "default"},
		Status: v1beta1.InferenceReplicaStatus{
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Phase: v1beta1.OMENativeInstanceFailed},
			},
		},
	}
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc-test-decoder", Namespace: "default"},
		Status: v1beta1.InferenceReplicaStatus{
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
				{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			},
		},
	}
	c := testClient(engineIR, decoderIR)
	obs, err := buildGroupObservation(context.Background(), c, isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	tr := ComputeTransition(obs)
	if tr.Phase != v1beta1.CoordinationPhaseFailed {
		t.Errorf("BlueGreen with any Failed Component must report Failed; got %q", tr.Phase)
	}
}

// A parked roll attempt's phase is its pod set's, and the Component's
// failure rollup is the row's phase, so the group's phase follows the set:
// it enters Failed while the set sits in the kubelet's back-off, leaves it
// once the set serves, and holds still while the runner restarts in place
// inside the stuck-pod grace, however many times - the GroupFailed warning
// fires once for the back-off and not again until the set is unready past
// the grace. The rows are the workload layer's own readings of the set.
func TestGroupPhase_ParkedAttemptRestartingInsideTheGraceDoesNotReenterFailed(t *testing.T) {
	t.Parallel()
	const grace = 90 * time.Second
	now := time.Now()
	const attemptRevision = "llama-engine-newhash"
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: attemptRevision}}
	row := workloadtypes.InstanceStatus{
		Index: 0, Incarnation: 2, Phase: workloadtypes.InstancePhaseFailed, PodCount: 1,
		RunningRevision: "llama-engine-oldhash", TargetRevision: attemptRevision,
		Operation: &workloadtypes.InstanceOperation{
			ID: "update-0-1", Type: workloadtypes.InstanceOperationUpdate, Step: workloadtypes.UpdateStepParked,
			TargetRevision: attemptRevision, Waiting: string(workloadtypes.RolloutHoldGateRetryBlock),
		},
		LastFailure: &workloadtypes.InstanceTermination{PodName: "llama-engine-0-default-0", Reason: "CrashLoopBackOff"},
	}
	pod := func(ready bool, unreadyFor time.Duration, waiting string) *corev1.Pod {
		status := corev1.ConditionFalse
		if ready {
			status = corev1.ConditionTrue
		}
		since := metav1.NewTime(now.Add(-unreadyFor))
		p := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "llama-engine-0-default-0", CreationTimestamp: metav1.NewTime(now.Add(-time.Hour))},
			Status: corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{
				{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
				{Type: corev1.ContainersReady, Status: status, LastTransitionTime: since},
				{Type: corev1.PodReady, Status: status, LastTransitionTime: since},
			}},
		}
		cs := corev1.ContainerStatus{Name: "main", Ready: ready, RestartCount: 2, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}
		if waiting != "" {
			cs.State = corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: waiting}}
		}
		p.Status.ContainerStatuses = []corev1.ContainerStatus{cs}
		return p
	}
	serving := pod(true, 0, "")
	backoff := pod(false, 0, "CrashLoopBackOff")
	restarting := func(unreadyFor time.Duration) *corev1.Pod { return pod(false, unreadyFor, "") }

	input := workloadtypes.ReconcileInput{StuckPodGrace: grace, Clock: clocktesting.NewFakeClock(now)}
	input.MutateInstance = func(_ context.Context, _ int32, mutate func(*workloadtypes.InstanceStatus) bool) error {
		mutate(&row)
		return nil
	}
	plan := workloadtypes.ComponentPlan{Component: workloadtypes.ComponentEngine, Replicas: 1,
		Instances: []workloadtypes.InstancePlan{{Index: 0, Incarnation: 2, Runners: []workloadtypes.RunnerPlan{{Name: "default", Size: 1}}}}}
	follow := func(p *corev1.Pod) {
		t.Helper()
		input.ObservedState.InstanceStatuses = []workloadtypes.InstanceStatus{row}
		err := escalation.FollowStoppedAttempts(context.Background(), escalation.PassInput{
			Input: input, Plan: plan, Target: target,
			Pods: func(context.Context) (map[int32][]*corev1.Pod, error) { return map[int32][]*corev1.Pod{0: {p}}, nil },
		})
		if err != nil {
			t.Fatalf("FollowStoppedAttempts: %v", err)
		}
	}

	isvc := testOMENativeISVC()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyRollingUpdate}
	rec := record.NewFakeRecorder(20)
	var prevPhase v1beta1.CoordinationPhase
	var prevComposite string
	groupPass := func() v1beta1.CoordinationPhase {
		t.Helper()
		ir := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: irprojector.InferenceReplicaName(isvc.Name, v1beta1.EngineComponent), Namespace: isvc.Namespace},
			Status:     v1beta1.InferenceReplicaStatus{Replicas: 1, InstanceStatuses: v1beta1convert.InstanceStatusSliceFromWorkload([]workloadtypes.InstanceStatus{row})},
		}
		obs, err := buildGroupObservation(context.Background(), testClient(ir), isvc, g, map[v1beta1.ComponentType]map[string]int32{})
		if err != nil {
			t.Fatalf("buildGroupObservation: %v", err)
		}
		tr := ComputeTransition(obs)
		emitPhaseEvents(rec, isvc, g, tr, prevPhase, prevComposite)
		prevPhase, prevComposite = tr.Phase, tr.CompositePhase
		return tr.Phase
	}
	failedEvents := func() int {
		n := 0
		for _, e := range drainEvents(rec) {
			if contains(e, EventReasonGroupFailed) {
				n++
			}
		}
		return n
	}

	follow(backoff)
	if phase := groupPass(); phase != v1beta1.CoordinationPhaseFailed || failedEvents() != 1 {
		t.Fatalf("the set in the kubelet's back-off: group %s, want Failed announced once", phase)
	}
	follow(serving)
	if phase := groupPass(); phase == v1beta1.CoordinationPhaseFailed {
		t.Fatalf("the set serving again must take the group out of Failed")
	}
	for i, p := range []*corev1.Pod{restarting(5 * time.Second), serving, restarting(grace / 2), serving, restarting(grace - time.Second)} {
		follow(p)
		if phase := groupPass(); phase == v1beta1.CoordinationPhaseFailed || row.Phase != workloadtypes.InstancePhaseUpdating {
			t.Fatalf("pass %d: group %s with the row %s, want the restart in place inside the grace to move nothing", i, phase, row.Phase)
		}
	}
	if n := failedEvents(); n != 0 {
		t.Fatalf("%d GroupFailed warning(s) across restarts in place inside the grace, want none", n)
	}
	follow(restarting(grace + time.Second))
	if phase := groupPass(); phase != v1beta1.CoordinationPhaseFailed || failedEvents() != 1 {
		t.Fatalf("the set unready past the grace: group %s, want Failed announced once more", phase)
	}
}

func TestCollectFailedInstanceIndices_PreservesOrder(t *testing.T) {
	t.Parallel()
	out := collectFailedInstanceIndices([]v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
		{Index: 2, Phase: v1beta1.OMENativeInstanceFailed},
		{Index: 1, Phase: v1beta1.OMENativeInstanceFailed},
		{Index: 3, Phase: v1beta1.OMENativeInstanceUpdating},
	})
	if len(out) != 2 {
		t.Fatalf("got %d failed indices want 2: %v", len(out), out)
	}
	// Slice order matches the input order (the InstanceStatuses
	// iteration order). This is intentional — the formatter doesn't
	// sort either, so operators see indices as they appear in status.
	if out[0] != 2 || out[1] != 1 {
		t.Errorf("collect order: got %v want [2 1] (slice order, not sorted)", out)
	}
}

func TestCollectFailedInstanceIndices_EmptyOnNoFailures(t *testing.T) {
	t.Parallel()
	out := collectFailedInstanceIndices([]v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
	})
	if len(out) != 0 {
		t.Errorf("no failures should return nil/empty; got %v", out)
	}
}

// replicaWithCounts is a member's replica whose spec asks for `desired`
// Instances while its status reports `rows` of them.
func replicaWithCounts(c v1beta1.ComponentType, desired, rows int32) *v1beta1.InferenceReplica {
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc-" + string(c), Namespace: "default"},
		Spec:       v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(desired)},
		Status:     v1beta1.InferenceReplicaStatus{Replicas: rows},
	}
}

// recordedReferenceISVC is a service whose group "0" carries the given
// ratio reference from an earlier pass.
func recordedReferenceISVC(original map[v1beta1.ComponentType]int32) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"},
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{{
					Name:          "0",
					ObservedRatio: &v1beta1.RolloutCoordinationRatio{Original: original},
				}},
			},
		},
	}
}

// ratioReferenceOf runs the observation and the reference build the ISVC
// pass runs for one group against the given replicas.
func ratioReferenceOf(t *testing.T, isvc *v1beta1.InferenceService, g ResolvedGroup, irs ...runtime.Object) map[v1beta1.ComponentType]int32 {
	t.Helper()
	obs, err := buildGroupObservation(context.Background(), testClient(irs...), isvc, g, map[v1beta1.ComponentType]map[string]int32{})
	if err != nil {
		t.Fatalf("buildGroupObservation: %v", err)
	}
	return buildRatioState(isvc, g, obs, map[v1beta1.ComponentType]map[string]int32{}).Original
}

// TestBuildRatioState_DefersSnapshotUntilEveryReplicaExists pins where the
// reference comes from and when it is first taken. It is read off each
// member's replica spec, the count the operator asked for, so a replica
// whose status is not yet written still anchors at its real shape; a group
// with no replicas at all has nothing to anchor to and defers, never
// recording a zero-clamped {1, 1} that would wedge every later band
// decision.
func TestBuildRatioState_DefersSnapshotUntilEveryReplicaExists(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent)
	empty := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"}}
	if got := ratioReferenceOf(t, empty, g); len(got) != 0 {
		t.Fatalf("no replica exists yet, so nothing can be anchored; got Original=%v", got)
	}

	fresh := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"}}
	got := ratioReferenceOf(t, fresh, g,
		replicaWithCounts(v1beta1.EngineComponent, 4, 0),
		replicaWithCounts(v1beta1.DecoderComponent, 2, 0))
	if got[v1beta1.EngineComponent] != 4 || got[v1beta1.DecoderComponent] != 2 {
		t.Errorf("the reference is the count each spec asks for, status written or not; got Original=%v want engine 4, decoder 2", got)
	}
}

// TestBuildRatioState_OneReplicaMissingDefersSnapshot covers the pass in
// which one member's replica exists and the other's does not yet. The
// reference describes the whole group's shape, so it waits for every
// replica; otherwise the first member would be measured against a peer
// with no count.
func TestBuildRatioState_OneReplicaMissingDefersSnapshot(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent)
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"}}
	if got := ratioReferenceOf(t, isvc, g, replicaWithCounts(v1beta1.EngineComponent, 4, 4)); len(got) != 0 {
		t.Fatalf("a group with a replica still missing must defer its reference; got Original=%v", got)
	}
}

// TestBuildRatioState_ReferenceFollowsTheSpec pins the rule the band and
// the lockstep measure against: the reference is the count each member's
// spec asks for now. A service recorded at 15 prefill and 15 decode whose
// operator resizes it to 30 and 10 is re-anchored to 30:10 on the next
// pass, whatever the rows still show, so the band keeps the ratio the
// operator asked for and the decode side is finished at 10. A reference
// that matches the spec is carried as it is, even while the rows drift
// below it (a replica mid-repair), since the rows are not the operator's
// intent.
func TestBuildRatioState_ReferenceFollowsTheSpec(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	g := ratioGroup(eng, dec)

	resized := recordedReferenceISVC(map[v1beta1.ComponentType]int32{eng: 15, dec: 15})
	got := ratioReferenceOf(t, resized, g, replicaWithCounts(eng, 30, 15), replicaWithCounts(dec, 10, 15))
	if got[eng] != 30 || got[dec] != 10 {
		t.Errorf("the reference must follow the spec's new counts; got Original=%v want engine 30, decoder 10", got)
	}
	if len(got) != 2 {
		t.Errorf("the whole group is re-anchored at once; got Original=%v", got)
	}

	steady := recordedReferenceISVC(map[v1beta1.ComponentType]int32{eng: 4, dec: 2})
	got = ratioReferenceOf(t, steady, g, replicaWithCounts(eng, 4, 2), replicaWithCounts(dec, 2, 1))
	if got[eng] != 4 || got[dec] != 2 {
		t.Errorf("a reference equal to the spec is kept while the rows drift; got Original=%v want engine 4, decoder 2", got)
	}
}

// ratioMembershipISVC builds an ISVC whose group "0" carries a persisted
// {engine: 4, decoder: 2} reference plus any extra entries.
func ratioMembershipISVC(extra map[v1beta1.ComponentType]int32) *v1beta1.InferenceService {
	original := map[v1beta1.ComponentType]int32{
		v1beta1.EngineComponent:  4,
		v1beta1.DecoderComponent: 2,
	}
	for c, r := range extra {
		original[c] = r
	}
	return recordedReferenceISVC(original)
}

// TestBuildRatioState_LateMemberGainsAnchor: a Component added after the
// reference was recorded gains an entry from its spec, and the recorded
// members keep the counts their specs ask for, whatever their rows show.
func TestBuildRatioState_LateMemberGainsAnchor(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent)
	// The engine's rows drifted to 2 since the reference was taken; its
	// spec still asks for 4, and the spec is what the reference reads.
	got := ratioReferenceOf(t, ratioMembershipISVC(nil), g,
		replicaWithCounts(v1beta1.EngineComponent, 4, 2),
		replicaWithCounts(v1beta1.DecoderComponent, 2, 2),
		replicaWithCounts(v1beta1.RouterComponent, 3, 3))
	if got[v1beta1.RouterComponent] != 3 {
		t.Errorf("late member anchor: router Original got %d want 3 (the count its spec asks for)", got[v1beta1.RouterComponent])
	}
	if got[v1beta1.EngineComponent] != 4 {
		t.Errorf("engine Original got %d want 4 (its spec, not its drifted rows)", got[v1beta1.EngineComponent])
	}
	if got[v1beta1.DecoderComponent] != 2 {
		t.Errorf("decoder Original got %d want 2", got[v1beta1.DecoderComponent])
	}
}

// TestBuildRatioState_LateMemberWithoutAReplicaDeferred: a late member
// whose replica does not exist yet is not anchored on this pass, and the
// recorded entries are carried unchanged until it is.
func TestBuildRatioState_LateMemberWithoutAReplicaDeferred(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent)
	got := ratioReferenceOf(t, ratioMembershipISVC(nil), g,
		replicaWithCounts(v1beta1.EngineComponent, 4, 4),
		replicaWithCounts(v1beta1.DecoderComponent, 2, 2))
	if _, ok := got[v1beta1.RouterComponent]; ok {
		t.Errorf("a late member without a replica must be deferred, not anchored; got router Original=%d", got[v1beta1.RouterComponent])
	}
	if got[v1beta1.EngineComponent] != 4 || got[v1beta1.DecoderComponent] != 2 {
		t.Errorf("recorded entries must survive a deferred late member; got Original=%v", got)
	}
}

// TestBuildRatioState_RemovedMemberAnchorDropped: an entry for a Component
// no longer in the group is dropped; the remaining entries stay.
func TestBuildRatioState_RemovedMemberAnchorDropped(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent)
	got := ratioReferenceOf(t, ratioMembershipISVC(map[v1beta1.ComponentType]int32{v1beta1.RouterComponent: 3}), g,
		replicaWithCounts(v1beta1.EngineComponent, 4, 4),
		replicaWithCounts(v1beta1.DecoderComponent, 2, 2))
	if _, ok := got[v1beta1.RouterComponent]; ok {
		t.Errorf("removed member's entry must be dropped; got router Original=%d", got[v1beta1.RouterComponent])
	}
	if got[v1beta1.EngineComponent] != 4 || got[v1beta1.DecoderComponent] != 2 {
		t.Errorf("remaining entries must stay; got Original=%v", got)
	}
}

// TestBuildRatioState_AllAnchorsStaleFallsBackToSnapshot: when every
// recorded entry belongs to removed members, the current membership is
// anchored from its specs.
func TestBuildRatioState_AllAnchorsStaleFallsBackToSnapshot(t *testing.T) {
	t.Parallel()
	g := ratioGroup(v1beta1.EngineComponent, v1beta1.DecoderComponent)
	got := ratioReferenceOf(t, recordedReferenceISVC(map[v1beta1.ComponentType]int32{v1beta1.RouterComponent: 3}), g,
		replicaWithCounts(v1beta1.EngineComponent, 4, 4),
		replicaWithCounts(v1beta1.DecoderComponent, 2, 2))
	if got[v1beta1.EngineComponent] != 4 || got[v1beta1.DecoderComponent] != 2 {
		t.Errorf("an all-stale reference must anchor the current membership; got Original=%v", got)
	}
	if _, ok := got[v1beta1.RouterComponent]; ok {
		t.Errorf("a stale entry must not survive; got Original=%v", got)
	}
}

// TestPodReadyAndServing covers the serving-readiness predicate the canary
// capacity gate relies on: only Running, non-deleting pods reporting
// PodReady=True count as serving.
func TestPodReadyAndServing(t *testing.T) {
	t.Parallel()
	condTrue, condFalse := corev1.ConditionTrue, corev1.ConditionFalse
	mk := func(phase corev1.PodPhase, cond *corev1.ConditionStatus, deleting bool) *corev1.Pod {
		p := &corev1.Pod{}
		p.Status.Phase = phase
		if cond != nil {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: *cond}}
		}
		if deleting {
			p.DeletionTimestamp = &metav1.Time{}
		}
		return p
	}
	gated := func(p *corev1.Pod, gate corev1.ConditionStatus) *corev1.Pod {
		p.Status.Conditions = append(p.Status.Conditions, corev1.PodCondition{Type: podreadiness.ConditionType, Status: gate})
		return p
	}
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"running + ready", mk(corev1.PodRunning, &condTrue, false), true},
		{"running + ready=false", mk(corev1.PodRunning, &condFalse, false), false},
		{"running + no ready condition", mk(corev1.PodRunning, nil, false), false},
		{"pending (ContainerCreating)", mk(corev1.PodPending, nil, false), false},
		{"running + ready but terminating", mk(corev1.PodRunning, &condTrue, true), false},
		{"running + ready + serving gate true", gated(mk(corev1.PodRunning, &condTrue, false), corev1.ConditionTrue), true},
		{"running + ready but held out of rotation by the serving gate", gated(mk(corev1.PodRunning, &condTrue, false), corev1.ConditionFalse), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := podReadyAndServing(tc.pod); got != tc.want {
				t.Errorf("podReadyAndServing(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

// TestObservePerRevisionPods_TotalVsReady is the regression guard for the canary
// premature-cutover bug: total counts every pod carrying a revision hash, but the
// READY map excludes pods that merely exist (ContainerCreating/Pending). The
// canary capacity gate consumes the ready map, so it never shifts traffic / cuts
// over before the new revision is actually serving.
func TestObservePerRevisionPods_TotalVsReady(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	const stable, canary = "stablehash", "canaryhash"
	objs := []runtime.Object{
		buildReadyPod(isvc, v1beta1.EngineComponent, stable, 0, true),
		buildReadyPod(isvc, v1beta1.EngineComponent, stable, 1, true),
		buildReadyPod(isvc, v1beta1.EngineComponent, canary, 2, true),  // serving
		buildReadyPod(isvc, v1beta1.EngineComponent, canary, 3, false), // exists, not serving yet
	}
	total, ready, _, _, err := observePerRevisionPods(context.Background(), testClient(objs...), isvc, []v1beta1.ComponentType{v1beta1.EngineComponent}, true)
	if err != nil {
		t.Fatalf("observePerRevisionPods: %v", err)
	}
	eng := v1beta1.EngineComponent
	if total[eng][canary] != 2 {
		t.Errorf("total[canary] = %d, want 2 (both canary pods exist)", total[eng][canary])
	}
	if ready[eng][canary] != 1 {
		t.Errorf("ready[canary] = %d, want 1 (the not-yet-serving pod must be excluded)", ready[eng][canary])
	}
	if total[eng][stable] != 2 || ready[eng][stable] != 2 {
		t.Errorf("stable total/ready = %d/%d, want 2/2", total[eng][stable], ready[eng][stable])
	}
}

func TestObservePerRevisionPods_DetectsRoutingSelectorPerRevision(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	objs := []runtime.Object{
		buildRunnerPod(isvc, v1beta1.EngineComponent, "default", 0, v1beta1.RunnerNameDefault, "0"),
		buildPod(isvc, v1beta1.EngineComponent, "missing", 1),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "leader", 2, v1beta1.RunnerNameLeader, ""),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "worker", 3, v1beta1.RunnerNameWorker, ""),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "with-ordinal", 4, v1beta1.RunnerNameLeader, "0"),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "with-ordinal", 5, v1beta1.RunnerNameWorker, "0"),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "mixed-ordinal", 6, v1beta1.RunnerNameLeader, "0"),
		buildRunnerPod(isvc, v1beta1.EngineComponent, "mixed-ordinal", 7, v1beta1.RunnerNameWorker, ""),
	}

	_, _, routing, _, err := observePerRevisionPods(
		context.Background(),
		testClient(objs...),
		isvc,
		[]v1beta1.ComponentType{v1beta1.EngineComponent},
		true,
	)
	if err != nil {
		t.Fatalf("observePerRevisionPods: %v", err)
	}
	want := map[string]RevisionRoutingSelector{
		"default":       {},
		"missing":       {},
		"leader":        {LeaderOnly: true},
		"worker":        {LeaderOnly: true},
		"with-ordinal":  {LeaderOnly: true, PodOrdinal: true},
		"mixed-ordinal": {LeaderOnly: true},
	}
	for hash, selector := range want {
		if got := routing[v1beta1.EngineComponent][hash]; got != selector {
			t.Errorf("routing selector for %s: got %+v want %+v", hash, got, selector)
		}
	}
}

// TestObservePerRevisionPods_IndexParityWithLabelPath asserts the indexed read
// strategy (useIndex=true) buckets the EXACT same pods, by revision hash, as the
// label-selector strategy (useIndex=false) — including a pod with a missing
// revision-hash label, which must be dropped from both maps. The fake client has
// no field index, so useIndex=true exercises ListOMENativePodsByName's index
// fallback; this guards that the index path stays bucket-for-bucket identical to
// the old raw label List.
func TestObservePerRevisionPods_IndexParityWithLabelPath(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	const stable, canary = "stablehash", "canaryhash"
	objs := []runtime.Object{
		buildReadyPod(isvc, v1beta1.EngineComponent, stable, 0, true),
		buildReadyPod(isvc, v1beta1.EngineComponent, stable, 1, false),
		buildReadyPod(isvc, v1beta1.EngineComponent, canary, 2, true),
		buildReadyPod(isvc, v1beta1.EngineComponent, "", 3, true), // missing hash → dropped
	}
	comps := []v1beta1.ComponentType{v1beta1.EngineComponent}

	totalIdx, readyIdx, routingIdx, _, err := observePerRevisionPods(context.Background(), testClient(objs...), isvc, comps, true)
	if err != nil {
		t.Fatalf("observePerRevisionPods(useIndex=true): %v", err)
	}
	totalLbl, readyLbl, routingLbl, _, err := observePerRevisionPods(context.Background(), testClient(objs...), isvc, comps, false)
	if err != nil {
		t.Fatalf("observePerRevisionPods(useIndex=false): %v", err)
	}

	if !reflect.DeepEqual(totalIdx, totalLbl) {
		t.Errorf("total maps differ: index=%v label=%v", totalIdx, totalLbl)
	}
	if !reflect.DeepEqual(readyIdx, readyLbl) {
		t.Errorf("ready maps differ: index=%v label=%v", readyIdx, readyLbl)
	}
	if !reflect.DeepEqual(routingIdx, routingLbl) {
		t.Errorf("routing selector maps differ: index=%v label=%v", routingIdx, routingLbl)
	}
	eng := v1beta1.EngineComponent
	// Empty-hash pod must not appear under any bucket.
	if _, ok := totalIdx[eng][""]; ok {
		t.Errorf("empty-hash pod leaked into total bucket: %v", totalIdx[eng])
	}
	if totalIdx[eng][stable] != 2 || totalIdx[eng][canary] != 1 {
		t.Errorf("total buckets = %v, want stable=2 canary=1", totalIdx[eng])
	}
}

// buildReadyPod is buildPod with a serving status set (serving=true → Running +
// PodReady=True) or a not-yet-serving status (serving=false → Pending), for the
// total-vs-ready accounting test.
func buildReadyPod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, idx int, serving bool) runtime.Object {
	p := buildPod(isvc, component, revisionHash, idx).(*corev1.Pod)
	if serving {
		p.Status.Phase = corev1.PodRunning
		p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	} else {
		p.Status = corev1.PodStatus{Phase: corev1.PodPending}
	}
	return p
}

// TestReconcile_IRReadErrorFailsReconcile pins the fail-closed contract:
// an IR read error must fail the coordination reconcile (retry next
// pass), not degrade to a zero-valued observation that fakes an Idle
// group and rewrites traffic with a fabricated latest hash.
func TestReconcile_IRReadErrorFailsReconcile(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	pods := []runtime.Object{buildPod(isvc, v1beta1.EngineComponent, "hash1", 0)}
	c := &failingIRClient{Client: testClient(pods...)}
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err == nil {
		t.Fatal("IR read error must fail the reconcile, not silently degrade")
	}
	if !strings.Contains(err.Error(), "simulated apiserver failure") {
		t.Errorf("error should carry the underlying read failure: %v", err)
	}
}

// TestReconcile_TrafficWeighsOnlyReadyPods: a revision whose only pod is
// Pending (e.g. ImagePullBackOff) must not receive a traffic percent —
// its per-revision Service has zero endpoints. Its Service must still be
// ensured (total map) so it is routable the moment the pod flips Ready.
func TestReconcile_TrafficWeighsOnlyReadyPods(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
		buildReadyPod(isvc, v1beta1.EngineComponent, "hash2", 1, false),
	}
	c := testClient(endpointsListed(isvc, pods...)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentRunnerPorts: testComponentRunnerPorts(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	traffic := isvc.Status.Components[v1beta1.EngineComponent].Traffic
	if len(traffic) != 1 {
		t.Fatalf("only the ready revision may carry weight; got %+v", traffic)
	}
	if want := PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash1"); traffic[0].RevisionName != want || traffic[0].Percent != 100 {
		t.Errorf("ready revision must hold 100%%: got %+v want %s@100", traffic[0], want)
	}
	// The pending revision's Service is still ensured from the total map.
	svc := &corev1.Service{}
	key := client.ObjectKey{Namespace: isvc.Namespace, Name: PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash2")}
	if err := c.Get(context.Background(), key, svc); err != nil {
		t.Errorf("pending revision's per-revision Service must still exist: %v", err)
	}
}

// TestMergeAndPersistGroupStatuses_PrunesRemovedGroups: a group renamed
// or removed from spec.rollout must not leave its stale status entry
// behind; surviving groups keep their LastTransitionTime when the phase
// didn't change.
func TestMergeAndPersistGroupStatuses_PrunesRemovedGroups(t *testing.T) {
	t.Parallel()
	then := metav1.NewTime(time.Now().Add(-time.Hour))
	isvc := &v1beta1.InferenceService{
		Status: v1beta1.InferenceServiceStatus{
			RolloutCoordination: &v1beta1.RolloutCoordinationStatus{
				Groups: []v1beta1.RolloutCoordinationGroupStatus{
					{Name: "0", Phase: v1beta1.CoordinationPhaseIdle, LastTransitionTime: &then},
					{Name: "legacy", Phase: v1beta1.CoordinationPhaseSurging, LastTransitionTime: &then},
				},
			},
		},
	}
	now := metav1.Now()
	mergeAndPersistGroupStatuses(isvc, []v1beta1.RolloutCoordinationGroupStatus{
		{Name: "0", Phase: v1beta1.CoordinationPhaseIdle, LastTransitionTime: &now},
	})
	groups := isvc.Status.RolloutCoordination.Groups
	if len(groups) != 1 || groups[0].Name != "0" {
		t.Fatalf("undeclared group must be pruned; got %+v", groups)
	}
	if !groups[0].LastTransitionTime.Equal(&then) {
		t.Errorf("unchanged phase must preserve LastTransitionTime; got %v want %v", groups[0].LastTransitionTime, then)
	}
}

// TestEmitPhaseEvents_OnlyOnTransition pins the spam guard: a settled
// group must not re-emit GroupCompleted every reconcile (that burns the
// per-object EventCorrelator budget and can suppress real Warnings).
func TestEmitPhaseEvents_OnlyOnTransition(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	g := ResolvedGroup{Name: "0"}
	idle := GroupTransition{Phase: v1beta1.CoordinationPhaseIdle, Message: "settled"}

	rec := record.NewFakeRecorder(10)
	emitPhaseEvents(rec, isvc, g, idle, v1beta1.CoordinationPhaseIdle, "")
	if got := drainEvents(rec); len(got) != 0 {
		t.Errorf("unchanged Idle phase must not emit; got %v", got)
	}

	emitPhaseEvents(rec, isvc, g, idle, "", "")
	if got := drainEvents(rec); len(got) != 0 {
		t.Errorf("first observation at rest must not emit GroupCompleted; got %v", got)
	}

	emitPhaseEvents(rec, isvc, g, idle, v1beta1.CoordinationPhaseSurging, "")
	got := drainEvents(rec)
	if len(got) != 1 || !strings.Contains(got[0], EventReasonGroupCompleted) {
		t.Errorf("Surging→Idle transition must emit GroupCompleted once; got %v", got)
	}

	surging := GroupTransition{Phase: v1beta1.CoordinationPhaseSurging, Message: "rolling"}
	emitPhaseEvents(rec, isvc, g, surging, "", "")
	got = drainEvents(rec)
	if len(got) != 1 || !strings.Contains(got[0], EventReasonGroupSurging) {
		t.Errorf("first observation mid-roll must emit GroupSurging; got %v", got)
	}
}

// TestEmitPhaseEvents_AwaitingGatedOnCompositeTransition: the soak
// window holds the base Phase at Idle while only CompositePhase
// advances, so the Awaiting event is guarded on the composite
// transition, not the base one.
func TestEmitPhaseEvents_AwaitingGatedOnCompositeTransition(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	g := ResolvedGroup{Name: "0"}
	tr := GroupTransition{
		Phase:          v1beta1.CoordinationPhaseIdle,
		CompositePhase: v1beta1.CompositePhaseSequentialAwaiting,
		Message:        "soaking",
	}

	rec := record.NewFakeRecorder(10)
	emitPhaseEvents(rec, isvc, g, tr, v1beta1.CoordinationPhaseIdle, v1beta1.CompositePhaseSequentialAwaiting)
	if got := drainEvents(rec); len(got) != 0 {
		t.Errorf("unchanged composite must not re-emit Awaiting; got %v", got)
	}

	emitPhaseEvents(rec, isvc, g, tr, v1beta1.CoordinationPhaseIdle, "decoder.Surging")
	got := drainEvents(rec)
	if len(got) != 1 || !strings.Contains(got[0], EventReasonSequentialAwaitingNext) {
		t.Errorf("composite transition into Awaiting must emit once; got %v", got)
	}
}

// TestReconcile_SteadyStateEmitsNoGroupEvents drives the real entry
// point twice over a settled single-revision group: neither pass may
// emit a group phase event.
func TestReconcile_SteadyStateEmitsNoGroupEvents(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	pods := []runtime.Object{buildPod(isvc, v1beta1.EngineComponent, "hash1", 0)}
	c := testClient(pods...)
	rec := record.NewFakeRecorder(10)
	for pass := 0; pass < 2; pass++ {
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
		}); err != nil {
			t.Fatalf("pass %d: unexpected error: %v", pass, err)
		}
		for _, e := range drainEvents(rec) {
			if strings.Contains(e, EventReasonGroupCompleted) {
				t.Errorf("pass %d: settled group must not emit GroupCompleted: %v", pass, e)
			}
		}
	}
}

// TestReconcile_GCRetainsTargetRevisionServicesWithoutPods pins that the
// orphan sweep keeps a Component's roll-target revision Services alive
// before that revision has any pod: a peer Component creates them ahead of
// the pods whose per-revision peer endpoint names them. A genuinely stale
// revision (no pods, not the target) is still swept in the same pass.
func TestReconcile_GCRetainsTargetRevisionServicesWithoutPods(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	steadyEngineStatus(isvc, "hash1")
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			CurrentRevision: isvc.Name + "-engine-hash1",
			UpdateRevision:  isvc.Name + "-engine-hash2",
		},
	}
	targetRouting := PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash2")
	targetHeadless := PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, "hash2")
	staleRouting := PerRevisionServiceName(isvc.Name, v1beta1.EngineComponent, "hash0")
	staleHeadless := PerRevisionHeadlessServiceName(isvc.Name, v1beta1.EngineComponent, "hash0")
	objs := []runtime.Object{
		engineIR,
		buildPod(isvc, v1beta1.EngineComponent, "hash1", 0),
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash2", targetRouting),
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash2", targetHeadless),
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash0", staleRouting),
		perRevisionServiceFixture(isvc, v1beta1.EngineComponent, "hash0", staleHeadless),
	}
	c := testClient(objs...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, name := range []string{targetRouting, targetHeadless} {
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, &corev1.Service{}); err != nil {
			t.Errorf("target-revision Service %s must survive the sweep before its pods exist: %v", name, err)
		}
	}
	for _, name := range []string{staleRouting, staleHeadless} {
		err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, &corev1.Service{})
		if !apierrors.IsNotFound(err) {
			t.Errorf("stale Service %s must still be swept, Get returned %v", name, err)
		}
	}
}

// A canary group's Components stay the canary engine's while the run that
// pinned the group is open, even after the group is edited out of the spec:
// the run continues on the pinned plan, and two writers on one traffic field
// is the hazard this guards.
func TestReconcile_PinnedCanaryGroupKeepsOwnership(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	group := v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 10},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}},
	}
	// The spec does not carry the group; the open run still pins it.
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID: "run-1",
		Plan:  v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: v1beta1.RolloutPlanSourceInline, Group: group}}},
	}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: "llama-engine-rev-canaryhash", Percent: 10},
			{RevisionName: "llama-engine-rev-stablehash", Percent: 90},
		}},
	}
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "canaryhash", 0),
		buildPod(isvc, v1beta1.EngineComponent, "stablehash", 1),
	}
	c := testClient(pods...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, target := range isvc.Status.Components[v1beta1.EngineComponent].Traffic {
		var want int32
		switch target.RevisionName {
		case "llama-engine-rev-canaryhash":
			want = 10
		case "llama-engine-rev-stablehash":
			want = 90
		default:
			t.Fatalf("coordination wrote traffic for a pinned canary group: %q", target.RevisionName)
		}
		if target.Percent != want {
			t.Errorf("%s: got %d%% want %d%% — coordination overwrote the pinned canary's step weight", target.RevisionName, target.Percent, want)
		}
	}
}

// A canary group's secondary is the canary engine's as much as its primary:
// coordination writes neither's traffic, whatever the pod proportions say, so
// the step weight the canary engine published on the secondary stands.
func TestReconcile_LeavesCanarySecondaryTrafficToTheCanaryEngine(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary: &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 10},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}},
	}}}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.DecoderComponent: {Traffic: []v1beta1.ComponentTrafficTarget{
			{RevisionName: "llama-decoder-rev-canaryhash", Percent: 10},
			{RevisionName: "llama-decoder-rev-stablehash", Percent: 90},
		}},
	}
	pods := []runtime.Object{
		buildPod(isvc, v1beta1.DecoderComponent, "canaryhash", 0),
		buildPod(isvc, v1beta1.DecoderComponent, "stablehash", 1),
	}
	c := testClient(pods...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	got := isvc.Status.Components[v1beta1.DecoderComponent].Traffic
	if len(got) != 2 {
		t.Fatalf("coordination rewrote a canary secondary's traffic: %+v", got)
	}
	for _, target := range got {
		var want int32
		switch target.RevisionName {
		case "llama-decoder-rev-canaryhash":
			want = 10
		case "llama-decoder-rev-stablehash":
			want = 90
		default:
			t.Fatalf("coordination wrote traffic for a canary secondary: %q", target.RevisionName)
		}
		if target.Percent != want {
			t.Errorf("%s: got %d%% want %d%% — coordination overwrote the canary secondary's step weight", target.RevisionName, target.Percent, want)
		}
	}
}

// buildGangPods returns the leader and worker pods of one multi-pod Instance
// on one revision, Running and PodReady, with the controller's serving gate
// at the given status. A gate held False while PodReady still reads True is
// the drain window: the controller has taken the Instance out of rotation
// and the kubelet has not re-evaluated PodReady yet.
func buildGangPods(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, instance int, gate corev1.ConditionStatus) []runtime.Object {
	var out []runtime.Object
	for ordinal, runner := range []v1beta1.RunnerName{v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker, v1beta1.RunnerNameWorker} {
		pod := buildRunnerPod(isvc, component, revisionHash, instance*10+ordinal, runner, strconv.Itoa(ordinal))
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: podreadiness.ConditionType, Status: gate})
		out = append(out, pod)
	}
	return out
}

// TestReconcile_TrafficDropsRevisionHeldOutOfRotation pins the end state of a
// pairing-protocol adoption on a multi-pod P/D Component: once the last
// Instance of the pre-adoption revision is held out of rotation, the traffic
// surface names only the adopted revision, with its protocol, and the routing
// Service it names carries the protocol label. The held gang still reads
// PodReady=True (the kubelet re-evaluates the gate asynchronously), and the
// pass that observes the hold is the one the InferenceReplica status write
// for it enqueues, so the traffic surface must follow the controller's own
// rotation decision rather than wait for the kubelet.
func TestReconcile_TrafficDropsRevisionHeldOutOfRotation(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
	}
	const (
		oldHash, newHash = "b4732dc5", "8c1d2e3f"
		protocol         = "pd-v2"
	)
	decoder := v1beta1.DecoderComponent
	oldRevision := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: isvc.Name + "-decoder-" + oldHash, Namespace: isvc.Namespace,
	}}
	newRevision := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{
		Name: isvc.Name + "-decoder-" + newHash, Namespace: isvc.Namespace,
		Annotations: map[string]string{query.LabelPairingProtocol: protocol},
	}}
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-decoder", Namespace: isvc.Namespace},
		Status:     v1beta1.InferenceReplicaStatus{UpdateRevision: newRevision.Name},
	}
	// The adopted revision serves; the pre-adoption gang is held out of
	// rotation but not yet re-evaluated by the kubelet.
	objs := []runtime.Object{oldRevision, newRevision, decoderIR}
	objs = append(objs, buildGangPods(isvc, decoder, newHash, 0, corev1.ConditionTrue)...)
	objs = append(objs, buildGangPods(isvc, decoder, oldHash, 1, corev1.ConditionFalse)...)
	c := testClient(endpointsListed(isvc, objs...)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentRunnerPorts: testComponentRunnerPorts(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, decoder),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	traffic := isvc.Status.Components[decoder].Traffic
	if len(traffic) != 1 {
		t.Fatalf("a revision held out of rotation must not stay a live traffic target; got %+v", traffic)
	}
	want := PerRevisionServiceName(isvc.Name, decoder, newHash)
	if traffic[0].RevisionName != want || traffic[0].Percent != 100 || traffic[0].PairingProtocol != protocol {
		t.Errorf("live traffic must be the adopted revision at 100%% with its protocol: got %+v want %s@100 %q", traffic[0], want, protocol)
	}
	svc := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: want}, svc); err != nil {
		t.Fatalf("routing Service named by live traffic: %v", err)
	}
	if got := svc.Labels[query.LabelPairingProtocol]; got != protocol {
		t.Errorf("routing Service %s pairing label: got %q want %q", want, got, protocol)
	}
}

// Referenced roles' pods, per-revision Services, traffic entries and orphan
// sweep are keyed on each replica's own prefix while a projected role
// beside them stays on the service name; the service owns every role's
// Services.
func TestReconcile_ReferencedRoleKeysPerRevisionObjectsOnTheReplicaPrefix(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Router = &v1beta1.RouterSpec{}
	isvc.Spec.ReplicaRefs = &v1beta1.ReplicaRefs{Engine: []string{"pool-a"}, Decoder: []string{"pool-d"}}
	referencedPod := func(prefix string, c v1beta1.ComponentType) *corev1.Pod {
		pod := buildPod(isvc, c, "hash1", 0).(*corev1.Pod)
		pod.Name = podName(prefix, c, 0)
		pod.Labels[constants.InferenceServicePodLabelKey] = prefix
		return pod
	}
	stale := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pool-d-decoder-rev-old",
			Namespace: isvc.Namespace,
			Labels:    perRevisionServiceSelector("pool-d", v1beta1.DecoderComponent, "old"),
		},
		Spec: corev1.ServiceSpec{Selector: perRevisionServiceSelector("pool-d", v1beta1.DecoderComponent, "old")},
	}
	decoderIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-d", Namespace: isvc.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.DecoderComponent},
		Status: v1beta1.InferenceReplicaStatus{
			UpdateRevision: "pool-d-decoder-hash1", Replicas: 1, UpdatedReplicas: 1,
			InstanceStatuses: servingInstances("pool-d", v1beta1.DecoderComponent, "hash1"),
		},
	}
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: "pool-a", Namespace: isvc.Namespace},
		Spec:       v1beta1.InferenceReplicaSpec{Component: v1beta1.EngineComponent},
	}
	c := testClient(endpointsListed(isvc, referencedPod("pool-a", v1beta1.EngineComponent), referencedPod("pool-d", v1beta1.DecoderComponent), buildPod(isvc, v1beta1.RouterComponent, "hash1", 0), isvc, engineIR, decoderIR, stale)...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent),
		ComponentRunnerPorts:     testComponentRunnerPorts(),
	}); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	for _, name := range []string{"pool-a-engine-rev-hash1", "pool-d-decoder-rev-hash1", "pool-d-decoder-rev-hash1-headless", "llama-router-rev-hash1"} {
		svc := &corev1.Service{}
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, svc); err != nil {
			t.Fatalf("Service %s must exist: %v", name, err)
		}
		checkOwnerRef(t, svc, isvc)
	}
	decoderSvc := &corev1.Service{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: "pool-d-decoder-rev-hash1"}, decoderSvc); err != nil {
		t.Fatal(err)
	}
	checkSelector(t, decoderSvc.Spec.Selector, "pool-d", "decoder", "hash1")
	for _, name := range []string{"llama-engine-rev-hash1", "llama-decoder-rev-hash1"} {
		if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: name}, &corev1.Service{}); !apierrors.IsNotFound(err) {
			t.Errorf("no per-revision Service may be named after the service for a referenced role (%s): err=%v", name, err)
		}
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: isvc.Namespace, Name: stale.Name}, &corev1.Service{}); !apierrors.IsNotFound(err) {
		t.Errorf("the orphan sweep must collect the referenced role's stale Service under its prefix: err=%v", err)
	}

	decoder := isvc.Status.Components[v1beta1.DecoderComponent]
	if len(decoder.Traffic) != 1 || decoder.Traffic[0].RevisionName != "pool-d-decoder-rev-hash1" {
		t.Errorf("decoder Traffic must name the replica-prefixed Service: %+v", decoder.Traffic)
	}
	if decoder.LatestRolledoutRevision != "pool-d-decoder-rev-hash1" {
		t.Errorf("decoder LatestRolledoutRevision: got %q want pool-d-decoder-rev-hash1", decoder.LatestRolledoutRevision)
	}
	router := isvc.Status.Components[v1beta1.RouterComponent]
	if len(router.Traffic) != 1 || router.Traffic[0].RevisionName != "llama-router-rev-hash1" {
		t.Errorf("router Traffic must keep the service-named Service: %+v", router.Traffic)
	}
}

// rollingEngineIR is the engine's replica mid-roll: one Instance still on
// revision aaaa, the update revision bbbb recorded and no pod on it yet.
func rollingEngineIR(isvc *v1beta1.InferenceService) *v1beta1.InferenceReplica {
	prior := isvc.Name + "-engine-aaaa"
	return &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: irprojector.InferenceReplicaName(isvc.Name, v1beta1.EngineComponent), Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 1, ReadyReplicas: 1, ServingReplicas: 1, AvailableReplicas: 1,
			CurrentRevision: prior, UpdateRevision: isvc.Name + "-engine-bbbb",
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior}},
		},
	}
}

func groupPhaseOf(isvc *v1beta1.InferenceService) v1beta1.CoordinationPhase {
	if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) == 0 {
		return ""
	}
	return isvc.Status.RolloutCoordination.Groups[0].Phase
}

// A member whose InferenceReplica is gone reads as a zero observation, not
// rolling and not failed, on the pass that first misses it; the pass before
// wrote the phase its own read computed.
//
// Cells: coordination/Surging/ir.missing/before, coordination/Surging/ir.missing/boundary@T-surging-gone, coordination/Surging/ir.missing/after@T-surging-gone
func TestReconcile_MissingReplicaReadsIdleOnTheNextPass(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	ir := rollingEngineIR(isvc)
	c := testClient(ir, buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0))
	in := ReconcileInputs{ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent)}
	if _, err := Reconcile(ctx, in); err != nil {
		t.Fatalf("first pass: %v", err)
	}
	if got := groupPhaseOf(isvc); got != v1beta1.CoordinationPhaseSurging {
		t.Fatalf("a rolling member with no new pod reads Surging; got %q", got)
	}
	if err := c.Delete(ctx, ir); err != nil {
		t.Fatalf("delete replica: %v", err)
	}
	if _, err := Reconcile(ctx, in); err != nil {
		t.Fatalf("second pass: %v", err)
	}
	if got := groupPhaseOf(isvc); got != v1beta1.CoordinationPhaseIdle {
		t.Fatalf("a member with no replica is not rolling, so the group reads Idle; got %q", got)
	}
	cond := isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutCoordinationReady))
	if cond == nil || cond.Status != corev1.ConditionTrue {
		t.Fatalf("RolloutCoordinationReady should read True over a zero observation; got %+v", cond)
	}
}

// The counters the phase is computed from are the replica's published ones;
// the pod list only feeds the total. A replica whose counters trail the pods
// the pass lists reads the phase the counters say for that pass.
//
// Cells: coordination/Surging/ir.stale/before, coordination/Waiting/ir.stale/before, coordination/Shifting/ir.stale/before, coordination/ScalingDown/ir.stale/before, coordination/Staged/ir.stale/before, coordination/Failed/ir.stale/before, coordination/Idle/ir.stale/before, coordination/SeqAwaiting/ir.stale/before
func TestBuildComponentObservation_CountersTrailingThePodsReadTheCounters(t *testing.T) {
	t.Parallel()
	const prior, target = "svc-engine-aaaa", "svc-engine-bbbb"
	summary := &v1beta1.InferenceReplicaStatus{
		Replicas: 2, ReadyReplicas: 2, ServingReplicas: 2,
		CurrentRevision: prior, UpdateRevision: target,
		InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior},
		},
	}
	// The cache lists a target pod the replica has not counted yet.
	pods := map[string]int32{"aaaa": 2, "bbbb": 1}
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	obs := GroupObservation{Group: g, Components: map[v1beta1.ComponentType]ComponentObservation{
		v1beta1.EngineComponent: buildComponentObservation(summary, v1beta1.EngineComponent, pods, 0),
	}}
	if got := obs.Components[v1beta1.EngineComponent]; got.TotalPods != 3 || got.NewRevisionPods != 0 {
		t.Fatalf("the total comes from the pods and the new-revision count from the counters; got %+v", got)
	}
	if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhaseSurging {
		t.Fatalf("trailing counters read Surging although a target pod is listed; got %q", tr.Phase)
	}
	// Once the replica publishes the pod, the same pods read Waiting.
	summary.UpdatedReplicas = 1
	obs.Components[v1beta1.EngineComponent] = buildComponentObservation(summary, v1beta1.EngineComponent, pods, 0)
	if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhaseWaiting {
		t.Fatalf("fresh counters read Waiting; got %q", tr.Phase)
	}
}

// A copy of the service with no anchor snapshots one from the desired counts
// the pass sees, whatever anchor the live object carries.
//
// Cells: coordination/Idle/ctrl.staleRead[anchorMissing]/before, coordination/Surging/ctrl.staleRead[anchorMissing]/before, coordination/Waiting/ctrl.staleRead[anchorMissing]/before, coordination/Shifting/ctrl.staleRead[anchorMissing]/before, coordination/ScalingDown/ctrl.staleRead[anchorMissing]/before, coordination/Staged/ctrl.staleRead[anchorMissing]/before, coordination/Failed/ctrl.staleRead[anchorMissing]/before, coordination/Paused/ctrl.staleRead[anchorMissing]/before
func TestBuildRatioState_CopyWithoutAnchorSnapshotsTodaysReplicas(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{
		Name:       "0",
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Policy:     v1beta1.CoordinationPolicyBlueGreen,
		Pacing:     v1beta1.CoordinationPacing{Type: v1beta1.CoordinationPacingRatioBalanced},
	}
	// The pass copy predates the flush that wrote the anchor.
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"}}
	obs := GroupObservation{Group: g, Components: map[v1beta1.ComponentType]ComponentObservation{
		v1beta1.EngineComponent:  {Component: v1beta1.EngineComponent, DesiredReplicas: 3, SpecReplicas: 3},
		v1beta1.DecoderComponent: {Component: v1beta1.DecoderComponent, DesiredReplicas: 1, SpecReplicas: 1},
	}}
	state := buildRatioState(isvc, g, obs, map[v1beta1.ComponentType]map[string]int32{})
	if state.Original[v1beta1.EngineComponent] != 3 || state.Original[v1beta1.DecoderComponent] != 1 {
		t.Fatalf("a copy without an anchor snapshots today's desired counts; got %v", state.Original)
	}
}

// refusingServiceClient fails every Service create with err and passes
// everything else through.
func refusingServiceClient(err error, objs ...runtime.Object) client.Client {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, v1beta1.AddToScheme} {
		if addErr := add(scheme); addErr != nil {
			panic(addErr)
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, ok := obj.(*corev1.Service); ok {
				return err
			}
			return cl.Create(ctx, obj, opts...)
		},
	}).Build()
}

// seededGroupEntry is a group entry a prior pass left behind, at a phase the
// current facts do not compute, so an untouched entry is observable.
func seededGroupEntry(isvc *v1beta1.InferenceService, then time.Time) {
	at := metav1.NewTime(then)
	isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{{
		Name: "0", Policy: v1beta1.CoordinationPolicyBlueGreen, Phase: v1beta1.CoordinationPhaseShifting,
		CompositePhase: string(v1beta1.CoordinationPhaseShifting), LastTransitionTime: &at,
	}}}
}

// A per-revision Service write that fails before the group is evaluated
// fails the pass and leaves the group entry as the previous pass wrote it,
// whatever phase the members would compute.
//
// Cells: coordination/Idle/api.serviceWriteFailed[ensure]/before, coordination/SeqAwaiting/api.serviceWriteFailed[ensure]/before, coordination/Surging/api.serviceWriteFailed[ensure]/before, coordination/Waiting/api.serviceWriteFailed[ensure]/before, coordination/Shifting/api.serviceWriteFailed[ensure]/before, coordination/ScalingDown/api.serviceWriteFailed[ensure]/before, coordination/Staged/api.serviceWriteFailed[ensure]/before, coordination/Failed/api.serviceWriteFailed[ensure]/before, coordination/Paused/api.serviceWriteFailed[ensure]/before
func TestReconcile_ServiceWriteFailureLeavesTheGroupEntry(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	then := time.Now().Add(-time.Hour)
	seededGroupEntry(isvc, then)
	c := refusingServiceClient(apierrors.NewInternalError(errors.New("etcdserver: request timed out")),
		rollingEngineIR(isvc), buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0))
	_, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err == nil {
		t.Fatal("a failed Service write must fail the pass so it is retried")
	}
	g := isvc.Status.RolloutCoordination.Groups[0]
	if g.Phase != v1beta1.CoordinationPhaseShifting || !g.LastTransitionTime.Time.Equal(then) {
		t.Fatalf("the group entry must be untouched by a pass that failed before evaluating it; got %+v", g)
	}
}

// A per-revision Service create the apiserver refuses because the namespace
// is terminating ends the pass cleanly without evaluating the group: the
// entry stays as the previous pass wrote it and no error is returned.
//
// Cells: coordination/Idle/api.serviceWriteFailed[namespaceTerminating]/before, coordination/SeqAwaiting/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Surging/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Waiting/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Shifting/api.serviceWriteFailed[namespaceTerminating]/before, coordination/ScalingDown/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Staged/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Failed/api.serviceWriteFailed[namespaceTerminating]/before, coordination/Paused/api.serviceWriteFailed[namespaceTerminating]/before
func TestReconcile_NamespaceTerminatingStopsBeforeTheGroup(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	then := time.Now().Add(-time.Hour)
	seededGroupEntry(isvc, then)
	refusal := apierrors.NewForbidden(corev1.Resource("services"), "svc", errors.New("namespace is being terminated"))
	refusal.ErrStatus.Details.Causes = append(refusal.ErrStatus.Details.Causes, metav1.StatusCause{Type: corev1.NamespaceTerminatingCause})
	c := refusingServiceClient(refusal, rollingEngineIR(isvc), buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0))
	result, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
	})
	if err != nil || result == nil {
		t.Fatalf("a terminating namespace ends the pass cleanly; got result=%v err=%v", result, err)
	}
	g := isvc.Status.RolloutCoordination.Groups[0]
	if g.Phase != v1beta1.CoordinationPhaseShifting || !g.LastTransitionTime.Time.Equal(then) {
		t.Fatalf("the group entry must be untouched by a pass that stopped before evaluating it; got %+v", g)
	}
}

// Both accepted values of the pause annotation read as the global pause, so
// a change between them is invisible to the group.
//
// Cells: coordination/Paused/spec.pause/before
func TestBuildGroupObservation_EitherPauseValueReadsPaused(t *testing.T) {
	t.Parallel()
	g := ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
	for _, value := range []string{"true", constants.PausedRolloutFreezeValue} {
		isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
			Name: "isvc", Namespace: "default", Annotations: map[string]string{constants.PausedRolloutAnnotation: value},
		}}
		obs, err := buildGroupObservation(context.Background(), testClient(), isvc, g, map[v1beta1.ComponentType]map[string]int32{})
		if err != nil {
			t.Fatalf("%s: %v", value, err)
		}
		if !obs.PausedGlobal {
			t.Fatalf("%s: the pause must read as the global pause", value)
		}
		if tr := ComputeTransition(obs); tr.Phase != v1beta1.CoordinationPhasePaused {
			t.Fatalf("%s: got %q want Paused", value, tr.Phase)
		}
	}
}

// Each pass writes the phase its own read of the replica and the pods
// computed; a fact that lands after that read is observed by the next pass,
// which recomputes from it. The walk below changes the cluster between
// passes only, and every phase written is the one the facts before the pass
// compute.
//
// Cells: coordination/Idle/member.targetChanged[first]/after@T-idle-surging, coordination/Surging/member.surgePodCreated/after@T-surging-waiting, coordination/Waiting/member.readyOnTarget/after@T-waiting-shifting, coordination/Shifting/member.oldPodsGone/after@T-shifting-scalingdown, coordination/ScalingDown/member.converged/after@T-sd-idle, coordination/Idle/member.failed/after@T-idle-failed, coordination/Failed/member.recovered/after@T-failed-recover-idle, coordination/Idle/spec.pause/after@T-idle-paused, coordination/Paused/spec.unpause/after@T-paused-unpause-idle
func TestReconcile_EachPassWritesThePhaseItsOwnReadComputed(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	prior, target := isvc.Name+"-engine-aaaa", isvc.Name+"-engine-bbbb"
	ir := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: irprojector.InferenceReplicaName(isvc.Name, v1beta1.EngineComponent), Namespace: isvc.Namespace},
		Status: v1beta1.InferenceReplicaStatus{
			Replicas: 1, ReadyReplicas: 1, ServingReplicas: 1, UpdatedReplicas: 1, UpdatedReadyReplicas: 1,
			CurrentRevision: prior, UpdateRevision: prior,
			InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prior}},
		},
	}
	oldPod := buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0).(*corev1.Pod)
	newPod := buildReadyPod(isvc, v1beta1.EngineComponent, "bbbb", 1, false).(*corev1.Pod)
	c := testClient(ir, oldPod)
	in := ReconcileInputs{ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent)}
	publish := func(edit func(*v1beta1.InferenceReplicaStatus)) {
		t.Helper()
		live := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, client.ObjectKeyFromObject(ir), live); err != nil {
			t.Fatalf("read replica: %v", err)
		}
		edit(&live.Status)
		if err := c.Update(ctx, live); err != nil {
			t.Fatalf("publish replica: %v", err)
		}
	}
	pass := func(step string, want v1beta1.CoordinationPhase) {
		t.Helper()
		if _, err := Reconcile(ctx, in); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		if got := groupPhaseOf(isvc); got != want {
			t.Fatalf("%s: phase got %q want %q", step, got, want)
		}
	}
	pass("settled", v1beta1.CoordinationPhaseIdle)

	// The bump lands after the Idle write; the next pass reads Surging.
	publish(func(s *v1beta1.InferenceReplicaStatus) {
		s.UpdateRevision = target
		s.UpdatedReplicas, s.UpdatedReadyReplicas = 0, 0
	})
	pass("bumped", v1beta1.CoordinationPhaseSurging)

	// A row counted on the target, its pod not Ready, lands after the Surging
	// write; the next pass reads Waiting.
	if err := c.Create(ctx, newPod); err != nil {
		t.Fatalf("create target pod: %v", err)
	}
	publish(func(s *v1beta1.InferenceReplicaStatus) { s.UpdatedReplicas = 1 })
	pass("surged", v1beta1.CoordinationPhaseWaiting)

	// The target pod turns Ready while the old one still serves; Shifting.
	if err := c.Get(ctx, client.ObjectKeyFromObject(newPod), newPod); err != nil {
		t.Fatalf("read target pod: %v", err)
	}
	newPod.Status = corev1.PodStatus{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	if err := c.Update(ctx, newPod); err != nil {
		t.Fatalf("ready target pod: %v", err)
	}
	publish(func(s *v1beta1.InferenceReplicaStatus) { s.UpdatedReadyReplicas = 1 })
	pass("ready on target", v1beta1.CoordinationPhaseShifting)

	// The old pod leaves; ScalingDown until the replica promotes.
	if err := c.Delete(ctx, oldPod); err != nil {
		t.Fatalf("delete old pod: %v", err)
	}
	pass("old pods gone", v1beta1.CoordinationPhaseScalingDown)

	publish(func(s *v1beta1.InferenceReplicaStatus) { s.CurrentRevision = target })
	pass("converged", v1beta1.CoordinationPhaseIdle)

	// A Failed row lands after the Idle write; the next pass reads Failed,
	// and the pass after the row recovers reads Idle again.
	publish(func(s *v1beta1.InferenceReplicaStatus) { s.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceFailed })
	pass("row failed", v1beta1.CoordinationPhaseFailed)
	publish(func(s *v1beta1.InferenceReplicaStatus) { s.InstanceStatuses[0].Phase = v1beta1.OMENativeInstanceReady })
	pass("row recovered", v1beta1.CoordinationPhaseIdle)

	// The pause annotation is read on the pass after it is set, and its
	// removal on the pass after that.
	isvc.Annotations = map[string]string{constants.PausedRolloutAnnotation: "true"}
	pass("paused", v1beta1.CoordinationPhasePaused)
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
	pass("unpaused", v1beta1.CoordinationPhaseIdle)
}

// recordingServiceClient appends the name of every Service create to created,
// in the order the pass issued it, and passes every call through.
func recordingServiceClient(created *[]string, objs ...runtime.Object) client.Client {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{corev1.AddToScheme, appsv1.AddToScheme, discoveryv1.AddToScheme, v1beta1.AddToScheme} {
		if addErr := add(scheme); addErr != nil {
			panic(addErr)
		}
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(objs...).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if svc, ok := obj.(*corev1.Service); ok {
				*created = append(*created, svc.Name)
			}
			return cl.Create(ctx, obj, opts...)
		},
	}).Build()
}

// A pass that first sees a member on two revisions writes the two revisions'
// Service pairs in ascending revision order, so every pass issues the same
// create sequence and a create that fails always leaves the same revision
// waiting for the next pass. The pass is repeated because a pass that picked
// the order at random would still produce the sorted one about half the time.
func TestReconcile_PerRevisionServicesAreWrittenInSortedRevisionOrder(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const passes = 32
	want := strings.Join([]string{
		PerRevisionServiceName("llama", v1beta1.EngineComponent, "aaaa"),
		PerRevisionHeadlessServiceName("llama", v1beta1.EngineComponent, "aaaa"),
		PerRevisionServiceName("llama", v1beta1.EngineComponent, "bbbb"),
		PerRevisionHeadlessServiceName("llama", v1beta1.EngineComponent, "bbbb"),
	}, " ")
	orders := map[string]int{}
	for i := 0; i < passes; i++ {
		isvc := testOMENativeISVC()
		isvc.Spec.Rollout = singleEngineGroup()
		var created []string
		c := recordingServiceClient(&created, endpointsListed(isvc, rollingEngineIR(isvc),
			buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0),
			buildPod(isvc, v1beta1.EngineComponent, "bbbb", 1))...)
		if _, err := Reconcile(ctx, ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("pass %d: %v", i, err)
		}
		orders[strings.Join(created, " ")]++
	}
	if len(orders) != 1 || orders[want] != passes {
		t.Fatalf("every pass must create the per-revision Services in ascending revision order\nwant %d x %q\ngot  %v", passes, want, orders)
	}
}

// SortedRevisionHashes returns the revision hashes of a per-revision pod-count
// map in ascending order, and nothing for an empty map.
func TestSortedRevisionHashes(t *testing.T) {
	t.Parallel()
	if got := SortedRevisionHashes(map[string]int32{"cccc": 1, "aaaa": 3, "bbbb": 0}); !reflect.DeepEqual(got, []string{"aaaa", "bbbb", "cccc"}) {
		t.Fatalf("got %v want [aaaa bbbb cccc]", got)
	}
	if got := SortedRevisionHashes(nil); len(got) != 0 {
		t.Fatalf("empty map: got %v want nothing", got)
	}
}

// gangMemberPod builds one pod of a gang Instance: its runner, the ordinal
// 0 of that runner, the Instance index, the serving gate True and PodReady
// as serving says. The pod name carries the Instance and the runner's
// place in it so two members never collide.
func gangMemberPod(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string, instance int, runner v1beta1.RunnerName, serving bool) *corev1.Pod {
	place := 0
	if runner == v1beta1.RunnerNameWorker {
		place = 1
	}
	pod := buildRunnerPod(isvc, component, revisionHash, instance*10+place, runner, "0")
	pod.Labels[query.LabelInstanceIdx] = strconv.Itoa(instance)
	ready := corev1.ConditionTrue
	if !serving {
		ready = corev1.ConditionFalse
	}
	pod.Status.Conditions = []corev1.PodCondition{
		{Type: corev1.PodReady, Status: ready},
		{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
	}
	return pod
}

// setPodReady flips one pod's PodReady condition in the client, the way the
// node lifecycle controller or the kubelet does when a pod leaves or
// re-enters rotation.
func setPodReady(t *testing.T, c client.Client, name types.NamespacedName, ready bool) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := c.Get(context.Background(), name, pod); err != nil {
		t.Fatalf("get pod %s: %v", name.Name, err)
	}
	status := corev1.ConditionFalse
	if ready {
		status = corev1.ConditionTrue
	}
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].Status = status
		}
	}
	if err := c.Status().Update(context.Background(), pod); err != nil {
		t.Fatalf("update pod %s: %v", name.Name, err)
	}
}

// expectTrafficSplit checks one Component's targets by revision hash and
// percent: exactly the revisions in want, each at its share.
func expectTrafficSplit(t *testing.T, step string, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, want map[string]int32) {
	t.Helper()
	got := isvc.Status.Components[component].Traffic
	if len(got) != len(want) {
		t.Fatalf("%s: traffic = %+v, want shares on %v", step, got, want)
	}
	for _, target := range got {
		hash := query.RevisionFromName(target.RevisionName).Hash()
		percent, ok := want[hash]
		if !ok {
			t.Fatalf("%s: traffic names %q, want only %v: %+v", step, hash, want, got)
		}
		if target.Percent != percent {
			t.Fatalf("%s: %s carries %d%%, want %d%%", step, hash, target.Percent, percent)
		}
	}
}

// TestObservePerRevisionPods_GangServesThroughItsLeader: a routing Service
// publishes a gang's leader and never a worker, so an Instance serves
// through its leader. A gang whose leader left readiness counts no serving
// pod however its worker reads, a whole gang counts every member, and a
// gang with a worker out counts the rest: the count the Instance rows
// publish.
func TestObservePerRevisionPods_GangServesThroughItsLeader(t *testing.T) {
	t.Parallel()
	isvc := testReconcilerISVC()
	eng := v1beta1.EngineComponent
	objs := []runtime.Object{
		// Instance 0 on old: the leader is out, the worker still passes readiness.
		gangMemberPod(isvc, eng, "old", 0, v1beta1.RunnerNameLeader, false),
		gangMemberPod(isvc, eng, "old", 0, v1beta1.RunnerNameWorker, true),
		// Instance 1 on new: the whole gang serves.
		gangMemberPod(isvc, eng, "new", 1, v1beta1.RunnerNameLeader, true),
		gangMemberPod(isvc, eng, "new", 1, v1beta1.RunnerNameWorker, true),
		// Instance 2 on new: the worker is out, the leader serves.
		gangMemberPod(isvc, eng, "new", 2, v1beta1.RunnerNameLeader, true),
		gangMemberPod(isvc, eng, "new", 2, v1beta1.RunnerNameWorker, false),
	}
	total, ready, _, _, err := observePerRevisionPods(context.Background(), testClient(objs...), isvc, []v1beta1.ComponentType{eng}, true)
	if err != nil {
		t.Fatalf("observePerRevisionPods: %v", err)
	}
	if total[eng]["old"] != 2 || total[eng]["new"] != 4 {
		t.Errorf("total = %v, want old 2 and new 4 (every pod counts)", total[eng])
	}
	if n, present := ready[eng]["old"]; present || n != 0 {
		t.Errorf("ready[old] = %d (present %v), want no entry: a gang whose leader is out serves nothing", n, present)
	}
	if got := ready[eng]["new"]; got != 3 {
		t.Errorf("ready[new] = %d, want 3: a whole gang of 2 and a gang serving through its leader alone", got)
	}
}

// TestReconcile_TrafficFollowsTheServingGangs: two gang Instances on two
// revisions share the traffic by their serving pods. While the old gang's
// leader is out of rotation, its worker still Ready, the old revision has
// no serving pod and the whole share rests on the new revision; the share
// returns on the pass that sees the leader serve again. With no serving
// pod on either revision there is nothing to move the share onto and the
// split is left as it was.
func TestReconcile_TrafficFollowsTheServingGangs(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	eng := v1beta1.EngineComponent
	engineIR := &v1beta1.InferenceReplica{
		ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
		Status:     v1beta1.InferenceReplicaStatus{UpdateRevision: isvc.Name + "-engine-new"},
	}
	oldLeader := gangMemberPod(isvc, eng, "old", 0, v1beta1.RunnerNameLeader, true)
	newLeader := gangMemberPod(isvc, eng, "new", 1, v1beta1.RunnerNameLeader, true)
	c := testClient(endpointsListed(isvc, engineIR,
		oldLeader, gangMemberPod(isvc, eng, "old", 0, v1beta1.RunnerNameWorker, true),
		newLeader, gangMemberPod(isvc, eng, "new", 1, v1beta1.RunnerNameWorker, true))...)
	reconcile := func(step string) {
		t.Helper()
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentRunnerPorts: testComponentRunnerPorts(),
			ComponentDeploymentModes: testOMENativeModes(eng),
		}); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	oldLeaderKey := types.NamespacedName{Namespace: oldLeader.Namespace, Name: oldLeader.Name}
	newLeaderKey := types.NamespacedName{Namespace: newLeader.Namespace, Name: newLeader.Name}

	reconcile("both gangs serve")
	expectTrafficSplit(t, "both gangs serve", isvc, eng, map[string]int32{"old": 50, "new": 50})

	setPodReady(t, c, oldLeaderKey, false)
	reconcile("the old gang's leader is out")
	expectTrafficSplit(t, "the old gang's leader is out", isvc, eng, map[string]int32{"new": 100})

	setPodReady(t, c, oldLeaderKey, true)
	reconcile("the old gang's leader serves again")
	expectTrafficSplit(t, "the old gang's leader serves again", isvc, eng, map[string]int32{"old": 50, "new": 50})

	setPodReady(t, c, oldLeaderKey, false)
	setPodReady(t, c, newLeaderKey, false)
	reconcile("no leader serves")
	expectTrafficSplit(t, "no leader serves", isvc, eng, map[string]int32{"old": 50, "new": 50})
}

// TestReconcile_TrafficStaysOnTheOnlyRevisionWhileItsGangIsDark: a
// Component running one revision keeps its whole share on that revision
// while its gang's leader is out; no other revision could carry it.
func TestReconcile_TrafficStaysOnTheOnlyRevisionWhileItsGangIsDark(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	eng := v1beta1.EngineComponent
	leader := gangMemberPod(isvc, eng, "only", 0, v1beta1.RunnerNameLeader, true)
	c := testClient(endpointsListed(isvc, leader, gangMemberPod(isvc, eng, "only", 0, v1beta1.RunnerNameWorker, true))...)
	reconcile := func(step string) {
		t.Helper()
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentRunnerPorts: testComponentRunnerPorts(),
			ComponentDeploymentModes: testOMENativeModes(eng),
		}); err != nil {
			t.Fatalf("%s: %v", step, err)
		}
	}
	reconcile("the gang serves")
	expectTrafficSplit(t, "the gang serves", isvc, eng, map[string]int32{"only": 100})

	setPodReady(t, c, types.NamespacedName{Namespace: leader.Namespace, Name: leader.Name}, false)
	reconcile("the leader is out")
	expectTrafficSplit(t, "the leader is out", isvc, eng, map[string]int32{"only": 100})
}

// A refusal the pass meets before it evaluates the group leaves the group
// entry exactly as the previous pass wrote it, whatever phase that was. A
// replica that cannot be read and a per-revision Service write the
// apiserver refuses fail the pass for a retry; a create refused because the
// namespace is terminating ends it cleanly. Each case seeds the entry at
// one phase and reads the entry back after the pass.
//
// Cells: coordination/Idle/ir.readError/before, coordination/SeqAwaiting/ir.readError/before, coordination/Surging/ir.readError/before, coordination/Waiting/ir.readError/before, coordination/Shifting/ir.readError/before, coordination/ScalingDown/ir.readError/before, coordination/Staged/ir.readError/before, coordination/Failed/ir.readError/before, coordination/Paused/ir.readError/before
func TestReconcile_ARefusalBeforeTheGroupLeavesItsEntryInEveryPhase(t *testing.T) {
	t.Parallel()
	then := metav1.NewTime(time.Now().Add(-time.Hour))
	entry := func(phase v1beta1.CoordinationPhase) v1beta1.RolloutCoordinationGroupStatus {
		return v1beta1.RolloutCoordinationGroupStatus{
			Name: "0", Policy: v1beta1.CoordinationPolicyBlueGreen, Phase: phase,
			CompositePhase: string(phase), LastTransitionTime: &then,
		}
	}
	awaiting := v1beta1.RolloutCoordinationGroupStatus{
		Name: "0", Policy: v1beta1.CoordinationPolicySequential, Phase: v1beta1.CoordinationPhaseIdle,
		CompositePhase: v1beta1.CompositePhaseSequentialAwaiting, CurrentComponent: v1beta1.EngineComponent,
		PreviousComponent: v1beta1.DecoderComponent, LastTransitionTime: &then,
	}
	phases := []struct {
		name string
		seed v1beta1.RolloutCoordinationGroupStatus
	}{
		{"idle", entry(v1beta1.CoordinationPhaseIdle)},
		{"seq-awaiting", awaiting},
		{"surging", entry(v1beta1.CoordinationPhaseSurging)},
		{"waiting", entry(v1beta1.CoordinationPhaseWaiting)},
		{"shifting", entry(v1beta1.CoordinationPhaseShifting)},
		{"scaling-down", entry(v1beta1.CoordinationPhaseScalingDown)},
		{"staged", entry(v1beta1.CoordinationPhaseStaged)},
		{"failed", entry(v1beta1.CoordinationPhaseFailed)},
		{"paused", entry(v1beta1.CoordinationPhasePaused)},
	}
	terminating := apierrors.NewForbidden(corev1.Resource("services"), "svc", errors.New("namespace is being terminated"))
	terminating.ErrStatus.Details.Causes = append(terminating.ErrStatus.Details.Causes, metav1.StatusCause{Type: corev1.NamespaceTerminatingCause})
	refusals := []struct {
		name    string
		client  func(objs ...runtime.Object) client.Client
		wantErr bool
	}{
		{"ir-read-error", func(objs ...runtime.Object) client.Client { return &failingIRClient{Client: testClient(objs...)} }, true},
		{"service-write-refused", func(objs ...runtime.Object) client.Client {
			return refusingServiceClient(apierrors.NewInternalError(errors.New("etcdserver: request timed out")), objs...)
		}, true},
		{"namespace-terminating", func(objs ...runtime.Object) client.Client { return refusingServiceClient(terminating, objs...) }, false},
	}
	for _, phase := range phases {
		for _, refusal := range refusals {
			t.Run(phase.name+"-"+refusal.name, func(t *testing.T) {
				isvc := testOMENativeISVC()
				isvc.Spec.Rollout = singleEngineGroup()
				isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{phase.seed}}
				c := refusal.client(rollingEngineIR(isvc), buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0))
				result, err := Reconcile(context.Background(), ReconcileInputs{
					ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
				})
				if refusal.wantErr && err == nil {
					t.Fatal("the refusal must fail the pass so it is retried")
				}
				if !refusal.wantErr && (err != nil || result == nil) {
					t.Fatalf("a terminating namespace ends the pass cleanly; got result=%v err=%v", result, err)
				}
				groups := isvc.Status.RolloutCoordination.Groups
				if len(groups) != 1 {
					t.Fatalf("the one group entry must survive the pass; got %+v", groups)
				}
				got := groups[0]
				if got.Phase != phase.seed.Phase || got.CompositePhase != phase.seed.CompositePhase ||
					got.CurrentComponent != phase.seed.CurrentComponent || got.PreviousComponent != phase.seed.PreviousComponent ||
					got.LastTransitionTime == nil || !got.LastTransitionTime.Time.Equal(then.Time) {
					t.Fatalf("a pass that stopped before evaluating the group must leave its entry as written; got %+v want %+v", got, phase.seed)
				}
			})
		}
	}
}

// A group that leaves the spec is pruned from status on the next pass,
// whatever phase its entry recorded; with no coordination-style group
// left the whole block goes and RolloutCoordinationReady reads True. Each
// case seeds the entry at one phase, switches the spec to a canary-only
// group, and reads the status back.
//
// Cells: coordination/Idle/spec.groupEdited[groupRemoved]/before, coordination/SeqAwaiting/spec.groupEdited[groupRemoved]/before, coordination/Surging/spec.groupEdited[groupRemoved]/before, coordination/Waiting/spec.groupEdited[groupRemoved]/before, coordination/Shifting/spec.groupEdited[groupRemoved]/before, coordination/ScalingDown/spec.groupEdited[groupRemoved]/before, coordination/Staged/spec.groupEdited[groupRemoved]/before, coordination/Failed/spec.groupEdited[groupRemoved]/before, coordination/Paused/spec.groupEdited[groupRemoved]/before
func TestReconcile_ARemovedGroupIsPrunedFromEveryPhase(t *testing.T) {
	t.Parallel()
	then := metav1.NewTime(time.Now().Add(-time.Hour))
	entry := func(phase v1beta1.CoordinationPhase) v1beta1.RolloutCoordinationGroupStatus {
		return v1beta1.RolloutCoordinationGroupStatus{
			Name: "0", Policy: v1beta1.CoordinationPolicyBlueGreen, Phase: phase,
			CompositePhase: string(phase), LastTransitionTime: &then,
		}
	}
	awaiting := v1beta1.RolloutCoordinationGroupStatus{
		Name: "0", Policy: v1beta1.CoordinationPolicySequential, Phase: v1beta1.CoordinationPhaseIdle,
		CompositePhase: v1beta1.CompositePhaseSequentialAwaiting, CurrentComponent: v1beta1.EngineComponent,
		PreviousComponent: v1beta1.DecoderComponent, LastTransitionTime: &then,
	}
	phases := []struct {
		name string
		seed v1beta1.RolloutCoordinationGroupStatus
	}{
		{"idle", entry(v1beta1.CoordinationPhaseIdle)},
		{"seq-awaiting", awaiting},
		{"surging", entry(v1beta1.CoordinationPhaseSurging)},
		{"waiting", entry(v1beta1.CoordinationPhaseWaiting)},
		{"shifting", entry(v1beta1.CoordinationPhaseShifting)},
		{"scaling-down", entry(v1beta1.CoordinationPhaseScalingDown)},
		{"staged", entry(v1beta1.CoordinationPhaseStaged)},
		{"failed", entry(v1beta1.CoordinationPhaseFailed)},
		{"paused", entry(v1beta1.CoordinationPhasePaused)},
	}
	for _, phase := range phases {
		t.Run(phase.name, func(t *testing.T) {
			isvc := testOMENativeISVC()
			isvc.Status.RolloutCoordination = &v1beta1.RolloutCoordinationStatus{Groups: []v1beta1.RolloutCoordinationGroupStatus{phase.seed}}
			isvc.Status.SetCondition(apis.ConditionType(v1beta1.RolloutCoordinationReady), &apis.Condition{
				Type: apis.ConditionType(v1beta1.RolloutCoordinationReady), Status: corev1.ConditionFalse, Reason: "InProgress",
			})
			isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
				Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
				Canary:     &v1beta1.GroupCanary{Steps: []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100}}},
			}}}
			c := testClient(rollingEngineIR(isvc), buildPod(isvc, v1beta1.EngineComponent, "aaaa", 0))
			if _, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: c, Reader: c, Now: time.Now(), ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			}); err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if isvc.Status.RolloutCoordination != nil {
				t.Fatalf("the removed group's entry must be pruned with the block; got %+v", isvc.Status.RolloutCoordination)
			}
			cond := isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutCoordinationReady))
			if cond == nil || cond.Status != corev1.ConditionTrue {
				t.Fatalf("RolloutCoordinationReady must read True once no group is left; got %+v", cond)
			}
		})
	}
}

// A Sequential chain's wait after a finished member runs from the instant
// that member first read done, and a readiness loss of the member afterwards
// neither cuts the wait short nor starts it over. Decoder then engine, both
// of 2 Instances, a five-minute wait after the decoder: the decoder finishes
// at t+0; every decoder pod leaves rotation at t+2m45s and is Ready again at
// t+3m; the group keeps Awaiting the engine until t+5m and reads the engine's
// own phase from then on.
//
// Cells: coordination/SeqAwaiting/member.dark/before, coordination/SeqAwaiting/member.capacityLost[oldRevision]/before, coordination/SeqAwaiting/member.capacityLost[newRevision]/before, coordination/SeqAwaiting/timer.soak/before
func TestReconcile_TheWaitAfterAMemberRunsFromItsFinishThroughAReadinessLoss(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	isvc := sequentialChainISVC(5 * time.Minute)
	decoder := chainMemberIR(isvc, v1beta1.DecoderComponent, "bbbb", "bbbb", "bbbb", metav1.ConditionTrue, t0)
	engine := chainMemberIR(isvc, v1beta1.EngineComponent, "aaaa", "bbbb", "aaaa", metav1.ConditionUnknown, t0)
	c := testClient(append(chainPods(isvc, "bbbb", "aaaa"), decoder, engine)...)

	sequentialChainPass(ctx, t, isvc, c, t0, 0, v1beta1.CompositePhaseSequentialAwaiting)
	setChainMemberReadiness(ctx, t, c, decoder, "bbbb", metav1.ConditionFalse, t0.Add(2*time.Minute+45*time.Second))
	sequentialChainPass(ctx, t, isvc, c, t0, 2*time.Minute+45*time.Second, v1beta1.CompositePhaseSequentialAwaiting)
	if msg := isvc.Status.RolloutCoordination.Groups[0].Message; !strings.Contains(msg, "decoder not Ready") {
		t.Fatalf("at t+2m45s the group must say the decoder is not Ready; got %q", msg)
	}
	setChainMemberReadiness(ctx, t, c, decoder, "bbbb", metav1.ConditionTrue, t0.Add(3*time.Minute))
	sequentialChainPass(ctx, t, isvc, c, t0, 3*time.Minute, v1beta1.CompositePhaseSequentialAwaiting)
	if msg := isvc.Status.RolloutCoordination.Groups[0].Message; strings.Contains(msg, "not Ready") {
		t.Fatalf("at t+3m the decoder is Ready again and the group must say so; got %q", msg)
	}
	sequentialChainPass(ctx, t, isvc, c, t0, 4*time.Minute+59*time.Second, v1beta1.CompositePhaseSequentialAwaiting)
	sequentialChainPass(ctx, t, isvc, c, t0, 5*time.Minute+time.Second, "engine.Surging")
}

// While the finished member is not Ready the next member is held past the
// window too, and it starts on the member's recovery when the window has
// elapsed meanwhile: every decoder pod leaves rotation at t+2m45s and comes
// back at t+6m; at t+5m1s the group still awaits the engine, naming the
// decoder's readiness, and at t+6m the engine's own phase shows at once.
//
// Cells: coordination/SeqAwaiting/member.dark/before, coordination/SeqAwaiting/timer.soak/before
func TestReconcile_TheNextMemberStartsOnRecoveryWhenTheWaitElapsedDuringTheLoss(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	isvc := sequentialChainISVC(5 * time.Minute)
	decoder := chainMemberIR(isvc, v1beta1.DecoderComponent, "bbbb", "bbbb", "bbbb", metav1.ConditionTrue, t0)
	engine := chainMemberIR(isvc, v1beta1.EngineComponent, "aaaa", "bbbb", "aaaa", metav1.ConditionUnknown, t0)
	c := testClient(append(chainPods(isvc, "bbbb", "aaaa"), decoder, engine)...)

	sequentialChainPass(ctx, t, isvc, c, t0, 0, v1beta1.CompositePhaseSequentialAwaiting)
	setChainMemberReadiness(ctx, t, c, decoder, "bbbb", metav1.ConditionFalse, t0.Add(2*time.Minute+45*time.Second))
	sequentialChainPass(ctx, t, isvc, c, t0, 5*time.Minute+time.Second, v1beta1.CompositePhaseSequentialAwaiting)
	if msg := isvc.Status.RolloutCoordination.Groups[0].Message; !strings.Contains(msg, "decoder not Ready") {
		t.Fatalf("at t+5m1s the group must say the decoder is not Ready; got %q", msg)
	}
	setChainMemberReadiness(ctx, t, c, decoder, "bbbb", metav1.ConditionTrue, t0.Add(6*time.Minute))
	sequentialChainPass(ctx, t, isvc, c, t0, 6*time.Minute, "engine.Surging")
}

// The wait after a finished member also runs on while that member's replica
// object is deleted and created again: the fresh object publishes nothing
// for a pass and then a Ready condition that turned True on the new object,
// and neither releases the engine early nor delays it past t+5m.
//
// Cells: coordination/SeqAwaiting/ir.missing/before, coordination/SeqAwaiting/timer.soak/before
func TestReconcile_TheWaitAfterAMemberRunsOnWhenItsReplicaIsRecreated(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	isvc := sequentialChainISVC(5 * time.Minute)
	decoder := chainMemberIR(isvc, v1beta1.DecoderComponent, "bbbb", "bbbb", "bbbb", metav1.ConditionTrue, t0)
	engine := chainMemberIR(isvc, v1beta1.EngineComponent, "aaaa", "bbbb", "aaaa", metav1.ConditionUnknown, t0)
	c := testClient(append(chainPods(isvc, "bbbb", "aaaa"), decoder, engine)...)

	sequentialChainPass(ctx, t, isvc, c, t0, 0, v1beta1.CompositePhaseSequentialAwaiting)
	if err := c.Delete(ctx, decoder); err != nil {
		t.Fatalf("delete replica: %v", err)
	}
	recreated := chainMemberIR(isvc, v1beta1.DecoderComponent, "bbbb", "bbbb", "bbbb", metav1.ConditionTrue, t0)
	recreated.Status = v1beta1.InferenceReplicaStatus{}
	if err := c.Create(ctx, recreated); err != nil {
		t.Fatalf("create replica again: %v", err)
	}
	sequentialChainPass(ctx, t, isvc, c, t0, 2*time.Minute+15*time.Second, v1beta1.CompositePhaseSequentialAwaiting)
	// The replica controller publishes the recreated object: the same
	// revisions, a Ready condition that turned True now.
	live := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(recreated), live); err != nil {
		t.Fatalf("read replica: %v", err)
	}
	live.Status = decoder.Status
	setChainMemberRows(live, "bbbb", metav1.ConditionTrue, t0.Add(2*time.Minute+16*time.Second))
	if err := c.Update(ctx, live); err != nil {
		t.Fatalf("publish replica: %v", err)
	}
	sequentialChainPass(ctx, t, isvc, c, t0, 2*time.Minute+30*time.Second, v1beta1.CompositePhaseSequentialAwaiting)
	sequentialChainPass(ctx, t, isvc, c, t0, 5*time.Minute+time.Second, "engine.Surging")
}

// TestGroupPhase_AHeldMemberKeepsThePhaseItsRowsCompute locks what the group
// reads while a rolling member's retry record for its target is Held: the
// phase its Instance rows compute, and nothing from the record. A push whose
// new image no pod can pull ends its attempt with the old pod still serving,
// so the row reads Ready on the old revision with the failed attempt on its
// record and the group reads Surging, a roll in flight and held, not Failed,
// under BlueGreen, RollingUpdate and Sequential alike; Sequential keeps the
// held member as the current one. A Failed row beside the record reads
// Failed with the rows' own summary. The replicas' own holds carry the Held
// reading, and a release of the record changes nothing the phase reads.
func TestGroupPhase_AHeldMemberKeepsThePhaseItsRowsCompute(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	const v1, v2 = "llama-engine-v1", "llama-engine-v2"
	old := func(index int32) v1beta1.OMENativeInstanceStatus {
		return v1beta1.OMENativeInstanceStatus{Index: index, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: v1, TargetRevision: v1, PodCount: 1, ServingPodCount: 1}
	}
	// attempted is the row the replica publishes once a surge toward v2 has
	// ended without serving: Ready on v1, the pushed revision kept as its
	// target, the failure on its record and no operation open.
	attempted := func(index int32) v1beta1.OMENativeInstanceStatus {
		row := old(index)
		row.TargetRevision = v2
		row.LastFailure = &v1beta1.InstanceTermination{PodName: "pull-failed", Reason: "ImagePullBackOff"}
		return row
	}
	replica := func(c v1beta1.ComponentType, update string, rows []v1beta1.OMENativeInstanceStatus, held bool) *v1beta1.InferenceReplica {
		ir := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: irprojector.InferenceReplicaName(isvc.Name, c), Namespace: isvc.Namespace},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas: int32(len(rows)), ReadyReplicas: int32(len(rows)), ServingReplicas: int32(len(rows)),
				CurrentRevision: v1, UpdateRevision: update, InstanceStatuses: rows,
			},
		}
		if held {
			ir.Status.RetryBlocks = []v1beta1.RetryBlock{{TargetRevision: v2, State: v1beta1.RetryBlockHeld, AttemptsStarted: 3, Reason: "ImagePullBackOff"}}
		}
		return ir
	}
	failedRow := func(index int32) v1beta1.OMENativeInstanceStatus {
		row := attempted(index)
		row.Phase = v1beta1.OMENativeInstanceFailed
		row.ServingPodCount = 0
		return row
	}
	cases := []struct {
		name          string
		group         ResolvedGroup
		replicas      []runtime.Object
		wantPhase     v1beta1.CoordinationPhase
		wantComposite string
		wantMessage   string
		wantCurrent   v1beta1.ComponentType
	}{
		{
			name:  "bluegreen: one engine attempt failed and the revision is Held while the other engine and the decoder serve",
			group: ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{engine, decoder}, Policy: v1beta1.CoordinationPolicyBlueGreen},
			replicas: []runtime.Object{
				replica(engine, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1)}, true),
				replica(decoder, v1, []v1beta1.OMENativeInstanceStatus{old(0)}, false),
			},
			wantComposite: "Surging",
		},
		{
			name:  "sequential: the decoder, first in Order, is Held and the engine waits its turn",
			group: ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{decoder, engine}, Order: []v1beta1.ComponentType{decoder, engine}, Policy: v1beta1.CoordinationPolicySequential},
			replicas: []runtime.Object{
				replica(decoder, v2, []v1beta1.OMENativeInstanceStatus{attempted(0)}, true),
				replica(engine, v2, []v1beta1.OMENativeInstanceStatus{old(0)}, false),
			},
			wantComposite: "decoder.Surging",
			wantCurrent:   decoder,
		},
		{
			name:  "rollingupdate: both sides roll, each with one failed attempt, and the decoder is Held",
			group: ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{engine, decoder}, Policy: v1beta1.CoordinationPolicyRollingUpdate},
			replicas: []runtime.Object{
				replica(engine, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1), old(2)}, false),
				replica(decoder, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1), old(2)}, true),
			},
			wantComposite: "Surging",
		},
		{
			name:  "rollingupdate: the same rows with the record released read the same",
			group: ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{engine, decoder}, Policy: v1beta1.CoordinationPolicyRollingUpdate},
			replicas: []runtime.Object{
				replica(engine, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1), old(2)}, false),
				replica(decoder, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1), old(2)}, false),
			},
			wantComposite: "Surging",
		},
		{
			name:  "rollingupdate: a Failed row beside the Held decoder reads Failed from the row",
			group: ResolvedGroup{Name: "0", Components: []v1beta1.ComponentType{engine, decoder}, Policy: v1beta1.CoordinationPolicyRollingUpdate},
			replicas: []runtime.Object{
				replica(engine, v2, []v1beta1.OMENativeInstanceStatus{failedRow(0), old(1), old(2)}, false),
				replica(decoder, v2, []v1beta1.OMENativeInstanceStatus{attempted(0), old(1), old(2)}, true),
			},
			wantPhase:     v1beta1.CoordinationPhaseFailed,
			wantComposite: "Failed",
			wantMessage:   "one or more Components in the RollingUpdate group failed",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			obs, err := buildGroupObservation(context.Background(), testClient(tc.replicas...), isvc, tc.group, map[v1beta1.ComponentType]map[string]int32{})
			if err != nil {
				t.Fatalf("buildGroupObservation: %v", err)
			}
			tr := ComputeTransition(obs)
			wantPhase := tc.wantPhase
			if wantPhase == "" {
				wantPhase = v1beta1.CoordinationPhaseSurging
			}
			if tr.Phase != wantPhase {
				t.Fatalf("phase=%q (composite %q, message %q), want %q: the phase is the rows', the record never enters it", tr.Phase, tr.CompositePhase, tr.Message, wantPhase)
			}
			if tc.wantMessage != "" && tr.Message != tc.wantMessage {
				t.Errorf("message=%q, want %q", tr.Message, tc.wantMessage)
			}
			if tr.CompositePhase != tc.wantComposite {
				t.Errorf("composite=%q, want %q", tr.CompositePhase, tc.wantComposite)
			}
			if tr.CurrentComponent != tc.wantCurrent {
				t.Errorf("current=%q, want %q", tr.CurrentComponent, tc.wantCurrent)
			}
		})
	}
}

// Stored row formats give the same group observations and gate decisions.

// columnarTwin stores the same logical rows as ir in the ColumnarV2
// representation, exactly as a ColumnarV2-target writer would persist them.
func columnarTwin(t *testing.T, ir *v1beta1.InferenceReplica) *v1beta1.InferenceReplica {
	t.Helper()
	twin := ir.DeepCopy()
	columns, err := irstatus.EncodeColumns(twin.Status.InstanceStatuses, uint64(len(twin.Status.InstanceStatuses)))
	if err != nil {
		t.Fatalf("encode columns for %s: %v", ir.Name, err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	twin.Status.InstanceStatuses = nil
	twin.Status.InstanceStatusEncoding = &encoding
	twin.Status.InstanceStatusColumns = columns
	return twin
}

// columnarClientFrom rebuilds a fake client whose InferenceReplicas are the
// ColumnarV2 twins of those in dense, keeping every other object. The
// returned reader carries a decoder bound large enough for the fixtures.
func columnarClientFrom(t *testing.T, dense client.Client, extra ...client.Object) client.Reader {
	t.Helper()
	ctx := context.Background()
	irs := &v1beta1.InferenceReplicaList{}
	if err := dense.List(ctx, irs); err != nil {
		t.Fatalf("list InferenceReplicas: %v", err)
	}
	objs := append([]client.Object{}, extra...)
	for i := range irs.Items {
		twin := columnarTwin(t, &irs.Items[i])
		twin.ResourceVersion = ""
		objs = append(objs, twin)
	}
	isvcs := &v1beta1.InferenceServiceList{}
	if err := dense.List(ctx, isvcs); err == nil {
		for i := range isvcs.Items {
			isvc := isvcs.Items[i].DeepCopy()
			isvc.ResourceVersion = ""
			objs = append(objs, isvc)
		}
	}
	c := fake.NewClientBuilder().WithScheme(dense.Scheme()).WithObjects(objs...).Build()
	return irstatus.NewReader(c, irstatus.NewDecoder(64))
}

func withPhase(phase v1beta1.OMENativeInstancePhase, insts []v1beta1.OMENativeInstanceStatus) []v1beta1.OMENativeInstanceStatus {
	for i := range insts {
		insts[i].Phase = phase
	}
	return insts
}

type gateVerdict struct {
	allowed bool
	reason  string
}

// TestCoordinationGatesDecodeColumnarV2Identically runs the row-consuming
// coordination readers through their production decoded accessors against
// the same logical rows stored as DenseV1 and as ColumnarV2.
func TestCoordinationGatesDecodeColumnarV2Identically(t *testing.T) {
	t.Parallel()
	ctx := context.Background()

	t.Run("pairing gate", func(t *testing.T) {
		isvc := pairingISVC("proto-b")
		engine := pairingIR("prod", "llama", v1beta1.EngineComponent,
			withPhase(v1beta1.OMENativeInstanceReady, servingInstances("llama", v1beta1.EngineComponent, "ea", "eb")))
		decoder := pairingIR("prod", "llama", v1beta1.DecoderComponent,
			withPhase(v1beta1.OMENativeInstanceReady, servingInstances("llama", v1beta1.DecoderComponent, "da")))
		crs := []client.Object{
			pairingCR("prod", "llama", v1beta1.EngineComponent, "ea", "proto-a"),
			pairingCR("prod", "llama", v1beta1.EngineComponent, "eb", "proto-b"),
			pairingCR("prod", "llama", v1beta1.DecoderComponent, "da", "proto-a"),
		}
		dense := fake.NewClientBuilder().WithScheme(pairingScheme(t)).WithObjects(append([]client.Object{engine, decoder}, crs...)...).Build()
		columnar := columnarClientFrom(t, dense, crs...)

		verdict := func(reads client.Reader) gateVerdict {
			gate := ResolveGateContext(ctx, reads, isvc, v1beta1.EngineComponent)
			gate.TargetRevision = forwardTarget(isvc, v1beta1.EngineComponent)
			allowed, reason := gate.CheckPairing("", workloadtypes.UpdateStrategySurgeThenDrain, 0, 0)
			return gateVerdict{allowed, reason}
		}
		want, got := verdict(dense), verdict(columnar)
		if want != got {
			t.Fatalf("pairing verdict differs by stored encoding:\n dense:    %+v\n columnar: %+v", want, got)
		}
		if want.allowed {
			t.Fatalf("fixture must exercise a denial, got %+v", want)
		}
	})

	t.Run("sequential gate", func(t *testing.T) {
		const name = "seq"
		isvc := mkSequentialFixture(name, 0)
		engine := seqIR(name, v1beta1.EngineComponent, "OLD", "NEW", 2, []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: revName(name, v1beta1.EngineComponent, "OLD")},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revName(name, v1beta1.EngineComponent, "OLD")},
		})
		decoder := seqIR(name, v1beta1.DecoderComponent, "OLD", "NEW", 2, []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceUpdating, RunningRevision: revName(name, v1beta1.DecoderComponent, "OLD")},
			{Index: 1, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revName(name, v1beta1.DecoderComponent, "OLD")},
		})
		dense := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(engine, decoder).Build()
		columnar := columnarClientFrom(t, dense)

		for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			verdict := func(reads client.Reader) gateVerdict {
				allowed, reason := CheckSequentialGate(ctx, reads, isvc, component)
				return gateVerdict{allowed, reason}
			}
			if want, got := verdict(dense), verdict(columnar); want != got {
				t.Fatalf("%s sequential verdict differs by stored encoding:\n dense:    %+v\n columnar: %+v", component, want, got)
			}
		}
	})

	t.Run("surge gate", func(t *testing.T) {
		maxSurge := intstr.FromInt(1)
		isvc := mkSurgeFixture(&maxSurge)
		insts := []v1beta1.OMENativeInstanceStatus{
			{Index: 0, Phase: v1beta1.OMENativeInstanceReady},
			{Index: 1, Phase: v1beta1.OMENativeInstanceUpdating, Operation: &v1beta1.InstanceOperation{Type: v1beta1.InstanceOperationUpdate, Step: "WaitReady", SurgeIndex: new(int32)}},
		}
		dense := fakeClientForISVCWithInstances(isvc, map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus{v1beta1.EngineComponent: insts})
		columnar := columnarClientFrom(t, dense)

		verdict := func(reads client.Reader) gateVerdict {
			allowed, reason := ResolveGateContext(ctx, reads, isvc, v1beta1.EngineComponent).CheckSurge(1)
			return gateVerdict{allowed, reason}
		}
		if want, got := verdict(dense), verdict(columnar); want != got {
			t.Fatalf("surge verdict differs by stored encoding:\n dense:    %+v\n columnar: %+v", want, got)
		}
	})

	t.Run("group observation", func(t *testing.T) {
		isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "isvc", Namespace: "default"}}
		engine := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: "isvc-engine", Namespace: "default"},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas:        3,
				ReadyReplicas:   2,
				CurrentRevision: "isvc-engine-aaaaaaaa",
				UpdateRevision:  "isvc-engine-bbbbbbbb",
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
					{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "isvc-engine-bbbbbbbb", Incarnation: 1},
					{Index: 1, Phase: v1beta1.OMENativeInstanceFailed, RunningRevision: "isvc-engine-aaaaaaaa", Incarnation: 2, LastFailure: &v1beta1.InstanceTermination{PodName: "isvc-engine-1", Reason: "Error"}},
					{Index: 2, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: "isvc-engine-aaaaaaaa", Incarnation: 1},
				},
			},
		}
		decoder := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: "isvc-decoder", Namespace: "default"},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas:         1,
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 0, Phase: v1beta1.OMENativeInstanceReady}},
			},
		}
		g := ResolvedGroup{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			Policy:     v1beta1.CoordinationPolicyBlueGreen,
		}
		dense := testClient(engine, decoder)
		columnar := columnarClientFrom(t, dense)
		pods := map[v1beta1.ComponentType]map[string]int32{}

		want, err := buildGroupObservation(ctx, dense, isvc, g, pods)
		if err != nil {
			t.Fatalf("dense observation: %v", err)
		}
		got, err := buildGroupObservation(ctx, columnar, isvc, g, pods)
		if err != nil {
			t.Fatalf("columnar observation: %v", err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("group observation differs by stored encoding:\n dense:    %+v\n columnar: %+v", want, got)
		}
		if !want.Components[v1beta1.EngineComponent].Failed {
			t.Fatalf("fixture must exercise the per-Instance failure rollup: %+v", want.Components[v1beta1.EngineComponent])
		}
	})
}

// TestCoordinationGatesFailClosedOnUndecodableColumnarV2 pins that a
// malformed or unbounded ColumnarV2 payload denies every row-consuming gate
// with a read failure instead of an empty observation.
func TestCoordinationGatesFailClosedOnUndecodableColumnarV2(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	const name = "seq"
	isvc := mkSequentialFixture(name, 0)
	engine := seqIR(name, v1beta1.EngineComponent, "OLD", "NEW", 1, []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revName(name, v1beta1.EngineComponent, "OLD")},
	})
	decoder := seqIR(name, v1beta1.DecoderComponent, "OLD", "NEW", 1, []v1beta1.OMENativeInstanceStatus{
		{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revName(name, v1beta1.DecoderComponent, "OLD")},
	})
	malformedEngine := columnarTwin(t, engine)
	malformedEngine.Status.InstanceStatusColumns.Members = "0-0"
	malformed := irstatus.NewReader(
		fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(malformedEngine, columnarTwin(t, decoder)).Build(),
		irstatus.NewDecoder(64))
	unbounded := fake.NewClientBuilder().WithScheme(testScheme()).WithObjects(columnarTwin(t, engine), columnarTwin(t, decoder)).Build()

	for _, tc := range []struct {
		name  string
		reads client.Reader
		want  string
	}{
		{name: "malformed payload", reads: malformed, want: irstatus.ErrorReasonRangeOrder.Message()},
		{name: "no bound configured", reads: unbounded, want: irstatus.ErrorReasonCardinalityLimit.Message()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			allowed, reason := CheckSequentialGate(ctx, tc.reads, isvc, v1beta1.DecoderComponent)
			if allowed || !strings.Contains(reason, tc.want) {
				t.Fatalf("sequential gate must deny with the codec reason %q, got allowed=%v reason=%q", tc.want, allowed, reason)
			}
			g := ResolvedGroup{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}, Policy: v1beta1.CoordinationPolicyBlueGreen}
			if _, err := buildGroupObservation(ctx, tc.reads, isvc, g, map[v1beta1.ComponentType]map[string]int32{}); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("group observation must fail with the codec reason %q, got %v", tc.want, err)
			}
		})
	}
}

// A coordination pass reads the service's pods from the cache.

// TestObservePerRevisionPods_AsksTheCacheForItsOwnPods holds the cached
// observation to the request the manager's cache answers without a copy,
// and the live observation, the canary's, to a plain list.
func TestObservePerRevisionPods_AsksTheCacheForItsOwnPods(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	engine := v1beta1.EngineComponent
	lists := fakeclient.CountingVerb(fakeclient.List).OnKind(&corev1.PodList{})
	c := fakeclient.New(t, lists,
		fakeclient.WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor),
		fakeclient.WithObjects(instancePod(isvc, engine, "v1", 0, 0)))
	ctx := context.Background()
	total, _, _, observed, err := observePerRevisionPods(ctx, c, isvc, []v1beta1.ComponentType{engine}, true)
	if err != nil {
		t.Fatalf("observe through the cache: %v", err)
	}
	if total[engine]["v1"] != 1 || len(observed[engine]) != 1 {
		t.Fatalf("the cached observation saw %v and %d pods, want one pod on v1", total, len(observed[engine]))
	}
	if _, _, _, _, err := observePerRevisionPods(ctx, c, isvc, []v1beta1.ComponentType{engine}, false); err != nil {
		t.Fatalf("observe through the live reader: %v", err)
	}
	options := fakeclient.OptionsOf[client.ListOptions](lists)
	if len(options) != 2 {
		t.Fatalf("recorded %d pod lists, want 2", len(options))
	}
	if cached := options[0]; cached.UnsafeDisableDeepCopy == nil || !*cached.UnsafeDisableDeepCopy {
		t.Errorf("the cached observation asked for copies; want the cache's own pods (UnsafeDisableDeepCopy)")
	}
	if live := options[1]; live.UnsafeDisableDeepCopy != nil {
		t.Errorf("the live observation set the deep-copy switch to %v; want a plain list", *live.UnsafeDisableDeepCopy)
	}
}

// TestCoordinationPassCopiesNoPod runs the pass over the prefill/decode
// service at rest: the cache hands out every pod of its three Components
// and copies none of them, and the pass leaves the service and the pods as
// they were.
func TestCoordinationPassCopiesNoPod(t *testing.T) {
	t.Parallel()
	shapes := passFleetShapes()
	f := buildPassFleet(t, shapes[len(shapes)-1])
	f.pass(t)
	if f.cache.podsListed != 44 || f.cache.podsCopied != 0 {
		t.Fatalf("the pass listed %d pods and the cache copied %d; want 44 listed and none copied", f.cache.podsListed, f.cache.podsCopied)
	}
	f.checkAtRest(t)
}

// Group observations and rollout history use the stored instance rows.

// TestReconcile_GroupObservationDecodesColumnarV2 checks the observation read
// path at the reconcile level: the cached client carries no row decoder, so
// the reconcile must pair it with the decoder the live reader carries. With a
// ColumnarV2-stored InferenceReplica in a declared group, the pass succeeds
// with a decoding reader and fails closed without one.
func TestReconcile_GroupObservationDecodesColumnarV2(t *testing.T) {
	t.Parallel()
	newFixture := func() (*v1beta1.InferenceService, runtime.Object, runtime.Object) {
		isvc := testOMENativeISVC()
		isvc.Spec.Rollout = singleEngineGroup()
		revision := isvc.Name + "-engine-engineHash"
		pod := buildPod(isvc, v1beta1.EngineComponent, "engineHash", 0)
		engineIR := &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas:        1,
				ReadyReplicas:   1,
				CurrentRevision: revision,
				UpdateRevision:  revision,
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
					{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: revision},
				},
			},
		}
		return isvc, columnarTwin(t, engineIR), pod
	}

	t.Run("decodes through the live reader's decoder", func(t *testing.T) {
		isvc, stored, pod := newFixture()
		c := testClient(pod, stored)
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC:                     isvc,
			Client:                   c,
			Reader:                   irstatus.NewReader(c, irstatus.NewDecoder(64)),
			Now:                      time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("reconcile with a ColumnarV2-stored InferenceReplica: %v", err)
		}
		if isvc.Status.RolloutCoordination == nil || len(isvc.Status.RolloutCoordination.Groups) != 1 {
			t.Fatalf("group observation must be recorded: %+v", isvc.Status.RolloutCoordination)
		}
	})

	t.Run("fails closed without a decoder", func(t *testing.T) {
		isvc, stored, pod := newFixture()
		c := testClient(pod, stored)
		_, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC:                     isvc,
			Client:                   c,
			Reader:                   c,
			Now:                      time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		})
		if err == nil || !strings.Contains(err.Error(), "cardinality limit") {
			t.Fatalf("a reader without a decoder must fail the pass on a ColumnarV2 object, got %v", err)
		}
	})
}

func TestReconcile_RecordsAnEarlierVersionOnlyIfBothInstancesRunIt(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, unreadyVersion, want string
	}{
		{"both instances still run version 1", "v1", "v1"},
		{"the unready instance runs version 2", "v2", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc := testOMENativeISVC()
			prefix := isvc.Name + "-engine-"
			ir := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
				Status: v1beta1.InferenceReplicaStatus{
					Replicas: 2, ReadyReplicas: 1, ServingReplicas: 1, UpdateRevision: prefix + "v3",
					InstanceStatuses: []v1beta1.OMENativeInstanceStatus{
						{Index: 0, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: prefix + "v1"},
						{Index: 1, Phase: v1beta1.OMENativeInstanceRestarting, RunningRevision: prefix + tc.unreadyVersion},
					},
				},
			}
			pod := buildPod(isvc, v1beta1.EngineComponent, "v1", 0)
			for _, stored := range []*v1beta1.InferenceReplica{ir, columnarTwin(t, ir)} {
				svc := isvc.DeepCopy()
				c := testClient(endpointsListed(svc, pod, stored)...)
				_, err := Reconcile(context.Background(), ReconcileInputs{
					ISVC: svc, Client: c, Reader: irstatus.NewReader(c, irstatus.NewDecoder(2)),
					ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent),
				})
				if err != nil {
					t.Fatal(err)
				}
				cs := svc.Status.Components[v1beta1.EngineComponent]
				if len(cs.Traffic) != 1 || cs.Traffic[0].RevisionName != prefix+"rev-v1" || cs.Traffic[0].Percent != 100 {
					t.Fatalf("version 1 should serve all traffic, got %+v", cs.Traffic)
				}
				if got := query.RevisionFromName(cs.LatestRolledoutRevision).Hash(); got != tc.want {
					t.Errorf("recorded %q, want %q", got, tc.want)
				}
				if cs.LatestReadyRevision != "" || cs.PreviousRolledoutRevision != "" {
					t.Errorf("want empty Ready and previous versions, got %q and %q", cs.LatestReadyRevision, cs.PreviousRolledoutRevision)
				}
			}
		})
	}
}

func TestRequestedVersionWaitsForEveryRunningInstance(t *testing.T) {
	t.Parallel()
	const engine = v1beta1.EngineComponent
	first := settledRow("example", engine, 0, "v2")
	pending := v1beta1.OMENativeInstanceStatus{Index: 1, Phase: v1beta1.OMENativeInstanceCreating}
	earlier := settledRow("example", engine, 1, "v1")
	updated := settledRow("example", engine, 1, "v2")

	for _, tc := range []struct {
		name              string
		second            v1beta1.OMENativeInstanceStatus
		replicas, updated int32
		want              bool
	}{
		{"the second engine has no pods yet", pending, 1, 1, false},
		{"the counts include an engine on version 1", earlier, 2, 2, false},
		{"both run version 2 before the total catches up", updated, 1, 1, false},
		{"both run version 2 before the updated count catches up", updated, 2, 1, false},
		{"both engines and counts agree", updated, 2, 2, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ir := &v1beta1.InferenceReplica{Status: v1beta1.InferenceReplicaStatus{
				UpdateRevision: first.RunningRevision, Replicas: tc.replicas, UpdatedReplicas: tc.updated,
				InstanceStatuses: []v1beta1.OMENativeInstanceStatus{first, tc.second},
			}}
			for _, stored := range []*v1beta1.InferenceReplica{ir, columnarTwin(t, ir)} {
				got, err := allInstancesRunRevision(&stored.Status, "v2", irstatus.NewDecoder(2))
				if err != nil {
					t.Fatal(err)
				}
				if got != tc.want {
					t.Errorf("all engines reported on version 2 = %t, want %t", got, tc.want)
				}
			}
		})
	}
}

// Configuration tests run in groups of a bounded size.

func TestConfigurationGroupSize(t *testing.T) {
	t.Parallel()
	for _, full := range []bool{false, true} {
		t.Run("full="+strconv.FormatBool(full), func(t *testing.T) {
			checkConfigurationGroupSize(t, full)
		})
	}
}

func checkConfigurationGroupSize(t *testing.T, full bool) {
	t.Helper()
	size := 4
	if full {
		size = 16
	}
	configs := make([]int, size+1)
	for i := range configs {
		configs[i] = i
	}

	// Go starts the parallel children after their parent has named every child in the group.
	namedThrough, recorded, previous := 0, 0, -1
	RunConfigurations(t, configs, full, func(i int) string {
		namedThrough = i + 1
		return strconv.Itoa(i)
	}, func(_ *testing.T, _, _ int) int {
		return namedThrough
	}, func(i, named int) {
		want := size
		if i == size {
			want = len(configs)
		}
		if i <= previous || named != want {
			t.Errorf("read configuration %d after %d with %d named, want %d named", i, previous, named, want)
		}
		previous = i
		recorded++
	})
	// A subtest filter can select part of a group.
	filtered := strings.Contains(flag.Lookup("test.run").Value.String(), "/") || strings.Contains(flag.Lookup("test.skip").Value.String(), "/")
	if !filtered && recorded != len(configs) {
		t.Errorf("read %d configurations, want %d", recorded, len(configs))
	}
}

// Traffic follows the endpoints listed for each revision.

// trafficEndpointsCondition is the status condition that names the wait
// for the endpoints controller, spelled as an operator reads it.
const trafficEndpointsCondition = "TrafficEndpointsReady"

// endpointsListed mirrors the endpoints controller over a fixed set of
// objects: for every revision with a pod among objs it adds the
// EndpointSlice of the revision's routed Service, listing the routed pods
// that report PodReady as Ready endpoints. The controller reads PodReady
// alone, so a pod whose serving gate is off but whose PodReady still
// stands is listed, as it is in a cluster until the kubelet folds the gate.
func endpointsListed(isvc *v1beta1.InferenceService, objs ...runtime.Object) []runtime.Object {
	type revision struct {
		component v1beta1.ComponentType
		hash      string
	}
	var order []revision
	listed := map[revision][]*corev1.Pod{}
	for _, obj := range objs {
		pod, ok := obj.(*corev1.Pod)
		if !ok || pod.Labels[query.LabelRevisionHash] == "" {
			continue
		}
		key := revision{component: v1beta1.ComponentType(pod.Labels[constants.OMEComponentLabel]), hash: pod.Labels[query.LabelRevisionHash]}
		if _, seen := listed[key]; !seen {
			order = append(order, key)
			listed[key] = nil
		}
		if query.RoutedRunner(pod) && podReady(pod) {
			listed[key] = append(listed[key], pod)
		}
	}
	out := append([]runtime.Object(nil), objs...)
	for _, key := range order {
		out = append(out, listedEndpoints(isvc, key.component, key.hash, listed[key]...))
	}
	return out
}

func podReady(pod *corev1.Pod) bool {
	for _, cond := range pod.Status.Conditions {
		if cond.Type == corev1.PodReady {
			return cond.Status == corev1.ConditionTrue
		}
	}
	return false
}

// gateOff holds a pod out of rotation under the controller's serving gate,
// the way a surge drain leaves its source before the pod is deleted.
func gateOff(pod *corev1.Pod) *corev1.Pod {
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: query.ServingConditionType, Status: corev1.ConditionFalse})
	return pod
}

func trafficPercent(t *testing.T, isvc *v1beta1.InferenceService, component v1beta1.ComponentType, revisionHash string) int32 {
	t.Helper()
	service := PerRevisionServiceName(prefixFor(isvc, component), component, revisionHash)
	for _, target := range isvc.Status.Components[component].Traffic {
		if target.RevisionName == service {
			return target.Percent
		}
	}
	return 0
}

// TestReconcile_TrafficWaitsForTheReplacementToBeListed: 4 engines roll
// under SurgeThenDrain at maxSurge 1. The replacement of Instance 0 turns
// Ready at 26 s and the engine holds the old pod out of rotation at once;
// the endpoints controller lists the replacement only at 73 s. The split
// must stay on version 1 until the replacement is a Ready endpoint of its
// routed Service, and the status must say what it waits for; at 73 s the
// split moves to 75/25 and the wait clears.
func TestReconcile_TrafficWaitsForTheReplacementToBeListed(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	isvc.Spec.Rollout = singleEngineGroup()
	engine := v1beta1.EngineComponent
	old := make([]*corev1.Pod, 0, 4)
	for idx := 0; idx < 4; idx++ {
		old = append(old, instancePod(isvc, engine, "v1", idx, 0))
	}
	gateOff(old[0])
	replacement := instancePod(isvc, engine, "v2", 0, 1)
	objs := []runtime.Object{listedEndpoints(isvc, engine, "v1", old...), replacement}
	for _, pod := range old {
		objs = append(objs, pod)
	}
	c := testClient(objs...)
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	reconcile := func(at time.Duration) {
		t.Helper()
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Now: start.Add(at),
			ComponentDeploymentModes: testOMENativeModes(engine),
		}); err != nil {
			t.Fatalf("reconcile at %s: %v", at, err)
		}
	}

	reconcile(26 * time.Second)
	if got := trafficPercent(t, isvc, engine, "v2"); got != 0 {
		t.Fatalf("at 26 s the split sends %d%% to version 2 before the endpoints controller lists its pod; want 0 (traffic=%+v)", got, isvc.Status.Components[engine].Traffic)
	}
	if got := trafficPercent(t, isvc, engine, "v1"); got != 100 {
		t.Fatalf("at 26 s version 1 carries %d%%; want 100", got)
	}
	cond := isvc.Status.GetCondition(apis.ConditionType(trafficEndpointsCondition))
	if cond == nil || cond.Status != corev1.ConditionFalse {
		t.Fatalf("at 26 s the status does not name the wait: %s=%v", trafficEndpointsCondition, cond)
	}
	if !strings.Contains(cond.Message, "waiting for endpoints: 1 pod Ready, 0 listed") {
		t.Fatalf("condition message %q does not say what the split waits for", cond.Message)
	}

	// 73 s: the endpoints controller lists the replacement.
	if err := c.Create(context.Background(), listedEndpoints(isvc, engine, "v2", replacement)); err != nil {
		t.Fatalf("list the replacement: %v", err)
	}
	reconcile(73 * time.Second)
	if got := trafficPercent(t, isvc, engine, "v2"); got != 25 {
		t.Fatalf("at 73 s version 2 carries %d%%; want 25 (traffic=%+v)", got, isvc.Status.Components[engine].Traffic)
	}
	if got := trafficPercent(t, isvc, engine, "v1"); got != 75 {
		t.Fatalf("at 73 s version 1 carries %d%%; want 75", got)
	}
	cond = isvc.Status.GetCondition(apis.ConditionType(trafficEndpointsCondition))
	if cond == nil || cond.Status != corev1.ConditionTrue {
		t.Fatalf("at 73 s the wait has not cleared: %s=%v", trafficEndpointsCondition, cond)
	}
	// The old pod of Instance 0 is still a listed endpoint while its gate is
	// off: it is leaving, and carries no weight.
	var slices discoveryv1.EndpointSliceList
	if err := c.List(context.Background(), &slices, client.InNamespace(isvc.Namespace)); err != nil {
		t.Fatalf("list slices: %v", err)
	}
	if len(slices.Items) != 2 {
		t.Fatalf("expected the two revision slices, got %d", len(slices.Items))
	}
}

func TestCompletedTrafficReadsThePodsBehindTheListedEndpoints(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	role := v1beta1.DecoderComponent
	current := instancePod(isvc, role, "v2", 0, 0)
	next := instancePod(isvc, role, "v3", 1, 0)
	current.UID, next.UID = "current-pod", "next-pod"
	split := []v1beta1.ComponentTrafficTarget{
		{RevisionName: PerRevisionServiceName(isvc.Name, role, "v2"), Percent: 60},
		{RevisionName: PerRevisionServiceName(isvc.Name, role, "v3"), Percent: 40},
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{role: {Traffic: split}}
	for _, tc := range []struct {
		name        string
		cachedReady bool
		liveReady   bool
	}{
		{"the replacement serves before the cache sees it", false, true},
		{"the pod stops serving before the cache sees it", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cachedNext, liveNext := next.DeepCopy(), next.DeepCopy()
			if !tc.cachedReady {
				cachedNext.UID = "earlier-pod"
			}
			if !tc.liveReady {
				liveNext.Status.Phase = corev1.PodFailed
			}
			cache := testClient(current.DeepCopy(), cachedNext)
			currentSlice, nextSlice := listedEndpoints(isvc, role, "v2", current), listedEndpoints(isvc, role, "v3", next)
			currentSlice.Endpoints[0].TargetRef.UID, nextSlice.Endpoints[0].TargetRef.UID = current.UID, next.UID
			live := testClient(current, liveNext, currentSlice, nextSlice)
			shares, saved, err := TrafficForCompletedRun(t.Context(), cache, live, isvc, role, "v2", "v3")
			if err != nil {
				t.Fatal(err)
			}
			if tc.liveReady {
				if !saved || !reflect.DeepEqual(shares, split) {
					t.Fatalf("two listed serving pods: want the published 60/40 split, got %+v", shares)
				}
			} else if saved || len(shares) != 1 || shares[0].RevisionName != split[0].RevisionName || shares[0].Percent != 100 {
				t.Fatalf("only version 2 serves: want 100 percent on its pod, got %+v", shares)
			}
		})
	}
}

type firstPodList struct {
	client.Reader
	first client.Reader
}

func (r *firstPodList) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, pods := list.(*corev1.PodList); pods && r.first != nil {
		first := r.first
		r.first = nil
		return first.List(ctx, list, opts...)
	}
	return r.Reader.List(ctx, list, opts...)
}

func TestCompletedTrafficDuringPodReplacement(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	role := v1beta1.DecoderComponent
	current := instancePod(isvc, role, "v2", 0, 0)
	previous := instancePod(isvc, role, "v3", 1, 0)
	current.UID, previous.UID = "current", "previous"
	split := []v1beta1.ComponentTrafficTarget{
		{RevisionName: PerRevisionServiceName(isvc.Name, role, "v2"), Percent: 60},
		{RevisionName: PerRevisionServiceName(isvc.Name, role, "v3"), Percent: 40},
	}
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{role: {Traffic: split}}
	for _, tc := range []struct {
		name    string
		newName bool
		missing bool
	}{
		{name: "the new pod has another name", newName: true},
		{name: "the new pod has the same name"},
		{name: "the endpoint names a missing pod", missing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			next := previous.DeepCopy()
			next.UID = "replacement"
			if tc.newName {
				next.Name += "-new"
			}
			currentSlice := listedEndpoints(isvc, role, "v2", current)
			nextSlice := listedEndpoints(isvc, role, "v3", next)
			nextSlice.Endpoints[0].TargetRef.UID = next.UID
			livePod := next
			if tc.missing {
				livePod = previous
			}
			reader := &firstPodList{first: testClient(current.DeepCopy(), previous.DeepCopy()),
				Reader: testClient(current.DeepCopy(), livePod.DeepCopy(), currentSlice, nextSlice)}
			shares, _, err := TrafficForCompletedRun(t.Context(), nil, reader, isvc, role, "v2", "v3")
			if err != nil {
				t.Fatal(err)
			}
			if tc.missing {
				if len(shares) != 1 || shares[0].RevisionName != split[0].RevisionName || shares[0].Percent != 100 {
					t.Fatalf("only the version 2 endpoint has a serving pod, got %+v", shares)
				}
				return
			}
			if len(shares) > 0 && !reflect.DeepEqual(shares, split) {
				t.Fatalf("the replacement serves version 3 alongside version 2, got %+v", shares)
			}
			shares, saved, err := TrafficForCompletedRun(t.Context(), nil, reader, isvc, role, "v2", "v3")
			if err != nil || !saved || !reflect.DeepEqual(shares, split) {
				t.Fatalf("after the replacement want the saved 60/40 split, got %+v, saved %t, error %v", shares, saved, err)
			}
		})
	}
}

func TestTrafficOnRevisionChecksTheRoutedPodIdentity(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	engine := v1beta1.EngineComponent
	pod := instancePod(isvc, engine, "new", 0, 0)
	pod.UID, pod.Status.PodIP = "replacement", "192.0.2.1"
	for _, tc := range []struct {
		name, uid, address string
		routed             bool
	}{
		{"previous pod with the same name", "previous", pod.Status.PodIP, false},
		{"current pod", string(pod.UID), pod.Status.PodIP, true},
		{"previous address without a UID", "", "192.0.2.2", false},
		{"current address without a UID", "", pod.Status.PodIP, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			slice := listedEndpoints(isvc, engine, "new", pod)
			slice.Endpoints[0].TargetRef.UID = types.UID(tc.uid)
			slice.Endpoints[0].Addresses = []string{tc.address}
			c := testClient(pod, slice)
			shares, err := TrafficOnRevision(t.Context(), c, c, isvc, engine, "new")
			if err != nil {
				t.Fatal(err)
			}
			if (len(shares) > 0) != tc.routed {
				t.Fatalf("pod %s at %s, endpoint UID %q at %s: shares = %+v", pod.UID, pod.Status.PodIP, tc.uid, tc.address, shares)
			}
		})
	}
}

// TestReconcile_TrafficCountsNothingBeforeTheFirstEndpoint: a fresh
// revision whose only pod is Ready but not yet a Ready endpoint of its
// routed Service carries no weight, and the status names the wait with
// the pod count.
func TestReconcile_TrafficCountsNothingBeforeTheFirstEndpoint(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	engine := v1beta1.EngineComponent
	served := []*corev1.Pod{instancePod(isvc, engine, "v1", 0, 0), instancePod(isvc, engine, "v1", 1, 0)}
	coming := []*corev1.Pod{instancePod(isvc, engine, "v2", 0, 1), instancePod(isvc, engine, "v2", 1, 1)}
	objs := []runtime.Object{listedEndpoints(isvc, engine, "v1", served...), listedEndpoints(isvc, engine, "v2")}
	for _, pod := range append(served, coming...) {
		objs = append(objs, pod)
	}
	c := testClient(objs...)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Now: time.Now(),
		ComponentDeploymentModes: testOMENativeModes(engine),
	}); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if got := trafficPercent(t, isvc, engine, "v2"); got != 0 {
		t.Fatalf("version 2 carries %d%% with an empty slice; want 0", got)
	}
	cond := isvc.Status.GetCondition(apis.ConditionType(trafficEndpointsCondition))
	if cond == nil || cond.Status != corev1.ConditionFalse || !strings.Contains(cond.Message, "waiting for endpoints: 2 pods Ready, 0 listed") {
		t.Fatalf("the status does not name the wait for both pods: %v", cond)
	}
}

// An idle coordination pass has an allocation budget.

// The controller runs the coordination layer on every pass of every service
// with an OMENative Component, whether a roll is open or not: it lists each
// Component's pods from the manager's cache, keeps the per-revision
// Services, reads the endpoints behind the traffic split live, writes the
// split, and drives the group machine of a declared group. Its cost is what
// the manager pays for a service at rest, once per pass, for as long as the
// service exists. The shapes here are the reference ones: engine units of
// 1,000 and 4,000 single-pod Instances and of 160 gangs of eight, and
// prefill/decode units of 12:8 and 30:10 behind four routers, the two sides
// under one rollingUpdate group that keeps their ratio.

var updateCoordinationPassAllocations = flag.Bool("update-coordination-pass", false, "re-record testdata/coordination_pass_allocations.json from this run")

// passFleetShape is one reference shape: the Components of the service
// and whether the prefill and decode sides are declared under one
// rollingUpdate group, as the reference prefill/decode services declare them.
type passFleetShape struct {
	name    string
	members []passFleetMember
	grouped bool
}

func passFleetShapes() []passFleetShape {
	engine, decoder, router := v1beta1.EngineComponent, v1beta1.DecoderComponent, v1beta1.RouterComponent
	return []passFleetShape{
		{name: "engine/1000x1", members: []passFleetMember{{engine, 1000, 0}}},
		{name: "engine/4000x1", members: []passFleetMember{{engine, 4000, 0}}},
		{name: "engine/160x8", members: []passFleetMember{{engine, 160, 7}}},
		{name: "prefill-decode/12:8", members: []passFleetMember{{engine, 12, 0}, {decoder, 8, 0}, {router, 4, 0}}, grouped: true},
		{name: "prefill-decode/30:10", members: []passFleetMember{{engine, 30, 0}, {decoder, 10, 0}, {router, 4, 0}}, grouped: true},
	}
}

// passFleet is one service at rest, ready for passes: the inputs a pass
// takes and the counting stand-ins behind them.
type passFleet struct {
	ctx   context.Context
	in    ReconcileInputs
	cache *passCache
	live  *passLive
	shape passFleetShape
	// held is a copy of every pod as the cache holds it, taken before the
	// first pass: a pass reads the cache's pods and writes nothing through
	// them, so they read the same after any number of passes.
	held []*corev1.Pod
}

// buildPassFleet stands the service up at rest: each Component's replica
// with its rows stored in the form the writer selects for them, its pods,
// its ControllerRevision and the endpoints of its routed Service; then it
// runs passes until a pass writes nothing, and checks the service rests.
func buildPassFleet(tb testing.TB, shape passFleetShape) *passFleet {
	tb.Helper()
	isvc := passFleetService(shape)
	cache := newPassCache()
	live := &passLive{replicas: map[types.NamespacedName]*v1beta1.InferenceReplica{}}
	modes := map[v1beta1.ComponentType]constants.DeploymentModeType{}
	ports := map[v1beta1.ComponentType][]corev1.ContainerPort{}
	for _, member := range shape.members {
		replica := passFleetReplica(tb, isvc, member)
		live.replicas[client.ObjectKeyFromObject(replica)] = replica
		cache.put(replica)
		cache.put(passFleetRevision(isvc, replica))
		pods := passFleetPods(isvc, replica, member)
		cache.putPods(query.OMENativePodIndexValue(isvc.Name, v1beta1convert.ComponentTypeToWorkload(member.component)), pods)
		live.slices = append(live.slices, passFleetEndpointSlices(isvc, member.component, pods)...)
		modes[member.component] = constants.OMENative
		ports[member.component] = []corev1.ContainerPort{{Name: servingPortName, ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}
	}
	f := &passFleet{
		// The context carries a logger, as a pass's does: the root logger's
		// own bookkeeping before the manager sets it is not part of the cost.
		ctx:   logr.NewContext(context.Background(), logr.Discard()),
		cache: cache,
		live:  live,
		shape: shape,
		held:  cache.podCopies(),
		in: ReconcileInputs{
			ISVC:                         isvc,
			Policies:                     rollout.Policies{},
			Client:                       cache,
			Reader:                       irstatus.NewReader(live, irstatus.NewDecoder(passFleetDecodedRows)),
			Recorder:                     &record.FakeRecorder{},
			ComponentDeploymentModes:     modes,
			ComponentRunnerPorts:         ports,
			Now:                          irstatustest.TimePlus(24 * time.Hour).Time,
			DefaultRatioTolerancePercent: ptr.To(int32(20)),
		},
	}
	// The first pass creates the per-revision Services; the service is at
	// rest once a pass writes nothing, and the pass after that is read.
	for pass := 0; ; pass++ {
		f.resetCounts()
		f.pass(tb)
		if cache.writes == 0 {
			break
		}
		if pass == 4 {
			tb.Fatalf("%s: five passes and the service still writes", shape.name)
		}
	}
	f.checkAtRest(tb)
	f.resetCounts()
	return f
}

// passFleetService is the service: one OMENative Component per member at
// its Instance count, and for a prefill/decode shape an example group,
// a rollingUpdate over the two sides at maxSurge 10 percent that keeps
// their ratio within 20 percent; the routers roll on their own.
func passFleetService(shape passFleetShape) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{
		Namespace: passFleetNamespace, Name: passFleetServiceName, UID: types.UID(passFleetServiceName + "-uid"), Generation: 1,
	}}
	for _, member := range shape.members {
		ext := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(member.instances)}
		switch member.component {
		case v1beta1.EngineComponent:
			isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: ext}
		case v1beta1.DecoderComponent:
			isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: ext}
		case v1beta1.RouterComponent:
			isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: ext}
		}
	}
	if shape.grouped {
		tenPercent := intstr.FromString("10%")
		isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{MaxSurge: &tenPercent},
			MaintainRatio: &v1beta1.MaintainRatio{Tolerance: ptr.To(int32(20))},
		}}}
	}
	return isvc
}

// passFleetReplica is a member's replica as the replica controller
// publishes it at rest: every Instance Ready on the one revision with its
// readySince, the Ready condition True, the rows stored in the form the
// writer selects for them (the column form at fleet size).
func passFleetReplica(tb testing.TB, isvc *v1beta1.InferenceService, member passFleetMember) *v1beta1.InferenceReplica {
	tb.Helper()
	name := irprojector.InferenceReplicaName(isvc.Name, member.component)
	count, pods := int32(member.instances), member.podsPerInstance()
	revision := ControllerRevisionName(isvc.Name, member.component, passFleetHash)
	replica := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Namespace: isvc.Namespace, Name: name, UID: types.UID(name + "-uid"), Generation: 1, ResourceVersion: "1",
	}}
	replica.Spec.Component = member.component
	replica.Spec.Replicas = ptr.To(count)
	replica.Spec.Runners = member.runners()
	rows := make([]v1beta1.OMENativeInstanceStatus, member.instances)
	for i := range rows {
		readySince := irstatustest.TimePlus(time.Duration(i) * irstatustest.ReadySinceSpacing)
		rows[i] = v1beta1.OMENativeInstanceStatus{
			Index:             int32(i),
			Incarnation:       1,
			Phase:             v1beta1.OMENativeInstanceReady,
			RunningRevision:   revision,
			PodCount:          pods,
			ServingPodCount:   pods,
			AvailablePodCount: pods,
			Admitted:          true,
			ReadySince:        &readySince,
		}
	}
	logical := v1beta1.InferenceReplicaStatus{
		ObservedGeneration:   1,
		CurrentRevision:      revision,
		UpdateRevision:       revision,
		Replicas:             count,
		ReadyReplicas:        count,
		ServingReplicas:      count,
		AvailableReplicas:    count,
		UpdatedReplicas:      count,
		UpdatedReadyReplicas: count,
		Conditions: []metav1.Condition{{
			Type: conditionReady, Status: metav1.ConditionTrue, Reason: "InstancesReady",
			LastTransitionTime: irstatustest.TimePlus(time.Duration(member.instances) * irstatustest.ReadySinceSpacing),
		}},
		InstanceStatuses: rows,
	}
	selection, err := irstatus.SelectCandidate(&logical, passFleetDecodedRows)
	if err != nil {
		tb.Fatal(err)
	}
	replica.Status = *selection.SelectedCandidate().Status
	return replica
}

// passFleetRevision is the member's ControllerRevision for the revision,
// named and labelled as the replica controller writes it and controlled by
// the replica.
func passFleetRevision(isvc *v1beta1.InferenceService, replica *v1beta1.InferenceReplica) *appsv1.ControllerRevision {
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: isvc.Namespace,
			Name:      ControllerRevisionName(isvc.Name, replica.Spec.Component, passFleetHash),
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc.Name,
				constants.OMEComponentLabel:           string(replica.Spec.Component),
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               passFleetHash,
			},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(replica, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica"))},
		},
		Revision: 1,
	}
}

// passFleetEndpointSlices is the EndpointSlices the endpoints controller
// keeps for the routed Service of the member's one revision: every routed
// pod (a gang's leader, a single pod itself) a Ready endpoint, at the
// controller's slice size.
func passFleetEndpointSlices(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, pods []*corev1.Pod) []*discoveryv1.EndpointSlice {
	service := PerRevisionServiceName(prefixFor(isvc, component), component, passFleetHash)
	routed := make([]*corev1.Pod, 0, len(pods))
	for _, pod := range pods {
		if query.RoutedRunner(pod) {
			routed = append(routed, pod)
		}
	}
	var out []*discoveryv1.EndpointSlice
	for start := 0; start < len(routed); start += passFleetEndpointsPerSlice {
		slice := &discoveryv1.EndpointSlice{
			ObjectMeta: metav1.ObjectMeta{
				Name: fmt.Sprintf("%s-%d", service, start/passFleetEndpointsPerSlice), Namespace: isvc.Namespace,
				Labels: map[string]string{discoveryv1.LabelServiceName: service},
			},
			AddressType: discoveryv1.AddressTypeIPv4,
			Ports:       []discoveryv1.EndpointPort{{Name: ptr.To(servingPortName), Port: ptr.To(int32(8000)), Protocol: ptr.To(corev1.ProtocolTCP)}},
		}
		for _, pod := range routed[start:min(start+passFleetEndpointsPerSlice, len(routed))] {
			slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
				Addresses:  []string{pod.Status.PodIP},
				Conditions: discoveryv1.EndpointConditions{Ready: ptr.To(true), Serving: ptr.To(true), Terminating: ptr.To(false)},
				NodeName:   ptr.To(pod.Spec.NodeName),
				TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: pod.Namespace, Name: pod.Name, UID: pod.UID},
			})
		}
		out = append(out, slice)
	}
	return out
}

// pass runs one coordination pass of the service, as the controller runs
// one per pass of the service.
func (f *passFleet) pass(tb testing.TB) {
	if _, err := Reconcile(f.ctx, f.in); err != nil {
		tb.Fatal(err)
	}
}

func (f *passFleet) resetCounts() {
	f.cache.reads, f.cache.writes, f.cache.podsListed, f.cache.podsCopied = 0, 0, 0, 0
	f.live.reads = 0
}

// checkAtRest holds the service where a service at rest stands: every
// Component sends all its traffic to its one revision and records it rolled
// out, no revision waits for its endpoints, a declared group is Idle, the
// pass wrote nothing, and the cache's pods read as they did before the
// first pass.
func (f *passFleet) checkAtRest(tb testing.TB) {
	tb.Helper()
	isvc := f.in.ISVC
	if f.cache.writes != 0 {
		tb.Fatalf("%s: a pass at rest wrote %d objects", f.shape.name, f.cache.writes)
	}
	for _, member := range f.shape.members {
		want := PerRevisionServiceName(prefixFor(isvc, member.component), member.component, passFleetHash)
		status := isvc.Status.Components[member.component]
		if len(status.Traffic) != 1 || status.Traffic[0].RevisionName != want || status.Traffic[0].Percent != 100 {
			tb.Fatalf("%s: %s should send all its traffic to %s, recorded %+v", f.shape.name, member.component, want, status.Traffic)
		}
		if status.LatestRolledoutRevision != want {
			tb.Fatalf("%s: %s should rest on %s, recorded %q", f.shape.name, member.component, want, status.LatestRolledoutRevision)
		}
	}
	if cond := isvc.Status.GetCondition(apis.ConditionType(v1beta1.TrafficEndpointsReady)); cond != nil && cond.Status != corev1.ConditionTrue {
		tb.Fatalf("%s: the split waits for endpoints: %s", f.shape.name, cond.Message)
	}
	if f.shape.grouped {
		groups := isvc.Status.RolloutCoordination
		if groups == nil || len(groups.Groups) != 1 || groups.Groups[0].Phase != v1beta1.CoordinationPhaseIdle {
			tb.Fatalf("%s: the group should rest Idle, recorded %+v", f.shape.name, groups)
		}
	}
	f.cache.checkPodsUnchanged(tb, f.held)
}

// passFleetCases is every shape at rest.
func passFleetCases(tb testing.TB) []*passFleet {
	var fleets []*passFleet
	for _, shape := range passFleetShapes() {
		fleets = append(fleets, buildPassFleet(tb, shape))
	}
	return fleets
}

// TestCoordinationPassAtRestStaysWithinBudget holds one coordination pass
// of a service at rest to the recorded golden, per shape: its allocations
// and bytes, the pods the cache handed it and how many of them it copied,
// its reads of the cache and of the live reader; a pass at rest writes
// nothing and leaves the cache's pods as they were.
func TestCoordinationPassAtRestStaysWithinBudget(t *testing.T) {
	// Allocation samples read process-wide counters and temporarily set GOMAXPROCS to one.
	golden := allocbudget.Open(t, filepath.Join("testdata", "coordination_pass_allocations.json"), *updateCoordinationPassAllocations)
	defer golden.Close()
	for _, f := range passFleetCases(t) {
		golden.Check(f.shape.name+"/allocations", func() { f.pass(t) })
		golden.CheckBytes(f.shape.name+"/bytes", func() { f.pass(t) })
		f.resetCounts()
		f.pass(t)
		golden.CheckCount(f.shape.name+"/pods-listed", f.cache.podsListed)
		golden.CheckCount(f.shape.name+"/pods-copied", f.cache.podsCopied)
		golden.CheckCount(f.shape.name+"/cache-reads", f.cache.reads)
		golden.CheckCount(f.shape.name+"/live-reads", f.live.reads)
		f.checkAtRest(t)
	}
}

// BenchmarkCoordinationPassAtRest is the time of one coordination pass per
// shape, with the pods the cache copied for it and its reads beside it.
func BenchmarkCoordinationPassAtRest(b *testing.B) {
	for _, f := range passFleetCases(b) {
		b.Run(f.shape.name, func(b *testing.B) {
			f.resetCounts()
			b.ReportAllocs()
			for b.Loop() {
				f.pass(b)
			}
			passes := float64(b.N)
			b.ReportMetric(float64(f.cache.podsCopied)/passes, "pods-copied/op")
			b.ReportMetric(float64(f.cache.reads)/passes, "cache-reads/op")
			b.ReportMetric(float64(f.live.reads)/passes, "live-reads/op")
		})
	}
}

func (c *passCache) putPods(indexValue string, pods []*corev1.Pod) {
	c.pods[indexValue] = append(c.pods[indexValue], pods...)
}

// podCopies is a deep copy of every held pod, Components in index order.
func (c *passCache) podCopies() []*corev1.Pod {
	var copies []*corev1.Pod
	for _, value := range slices.Sorted(maps.Keys(c.pods)) {
		for _, pod := range c.pods[value] {
			copies = append(copies, pod.DeepCopy())
		}
	}
	return copies
}

// checkPodsUnchanged holds every held pod equal to its copy in held.
func (c *passCache) checkPodsUnchanged(tb testing.TB, held []*corev1.Pod) {
	tb.Helper()
	i := 0
	for _, value := range slices.Sorted(maps.Keys(c.pods)) {
		for _, pod := range c.pods[value] {
			if i >= len(held) || !apiequality.Semantic.DeepEqual(pod, held[i]) {
				tb.Fatalf("the cache's pod %s changed under a pass", pod.Name)
			}
			i++
		}
	}
}

// passLive stands in for the live API reader and counts what a pass asks
// of it. It hands out a Component's replica by copy, because the decoder
// rewrites the object it reads, and the EndpointSlices of a routed Service
// themselves, in a fresh list; the decode of the apiserver's bytes is the
// client's own cost and is not in the count. It serves nothing else: a pass
// that reads another kind live is a finding, not a fixture gap.
type passLive struct {
	replicas map[types.NamespacedName]*v1beta1.InferenceReplica
	slices   []*discoveryv1.EndpointSlice
	reads    int64
}

func (r *passLive) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	replica, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return fmt.Errorf("the live stand-in serves InferenceReplica reads only, not %T", obj)
	}
	r.reads++
	stored, ok := r.replicas[key]
	if !ok {
		return apierrors.NewNotFound(schema.GroupResource{Group: v1beta1.SchemeGroupVersion.Group, Resource: "inferencereplicas"}, key.Name)
	}
	stored.DeepCopyInto(replica)
	return nil
}

func (r *passLive) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	out, ok := list.(*discoveryv1.EndpointSliceList)
	if !ok {
		return fmt.Errorf("the live stand-in serves EndpointSlice lists only, not %T", list)
	}
	var options client.ListOptions
	options.ApplyOptions(opts)
	r.reads++
	out.Items = out.Items[:0]
	for _, slice := range r.slices {
		if options.Namespace != "" && slice.Namespace != options.Namespace {
			continue
		}
		if options.LabelSelector != nil && !options.LabelSelector.Matches(labels.Set(slice.Labels)) {
			continue
		}
		out.Items = append(out.Items, *slice)
	}
	return nil
}

// The controller records events and conditions as group observations change.

// mixedPairingService is an engine and a decoder under one RollingUpdate
// group, mid-roll: the engine's Instance already serves version 2 while the
// decoder's still serves version 1, each side's replica mid-update.
func mixedPairingService() (*v1beta1.InferenceService, []runtime.Object) {
	isvc := testOMENativeISVC()
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{
		ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{
			Annotations: map[string]string{constants.DeploymentMode: string(constants.OMENative)},
		},
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{
		Groups: []v1beta1.RolloutGroup{{
			Components:    []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
			RollingUpdate: &v1beta1.GroupRollingUpdate{},
		}},
	}
	replica := func(component v1beta1.ComponentType) *v1beta1.InferenceReplica {
		name := isvc.Name + "-" + string(component)
		return &v1beta1.InferenceReplica{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: isvc.Namespace},
			Spec:       v1beta1.InferenceReplicaSpec{Replicas: int32Ptr(1)},
			Status: v1beta1.InferenceReplicaStatus{
				Replicas: 1, ServingReplicas: 1,
				CurrentRevision: name + "-v1", UpdateRevision: name + "-v2",
			},
		}
	}
	objs := []runtime.Object{
		buildPod(isvc, v1beta1.EngineComponent, "v2", 0),
		buildPod(isvc, v1beta1.DecoderComponent, "v1", 0),
		replica(v1beta1.EngineComponent), replica(v1beta1.DecoderComponent),
	}
	return isvc, objs
}

// countEvents is how many of the recorder's events carry the reason.
func countEvents(events []string, reason string) int {
	n := 0
	for _, e := range events {
		if strings.Contains(e, " "+reason+" ") {
			n++
		}
	}
	return n
}

// An engine and a decoder roll under a RollingUpdate group; the engine's
// Instance serves version 2 while the decoder's still serves version 1.
// The pass that first sees the two revisions side by side records one
// MixedPairingObserved event. The passes after it see the same picture
// and record nothing more: a roll that keeps the picture for ten
// minutes writes one event, not one per pass, so the events that follow
// (the run's close among them) keep their share of the service's event
// budget.
func TestReconcile_MixedPairingRecordedOncePerRoll(t *testing.T) {
	t.Parallel()
	isvc, objs := mixedPairingService()
	c := testClient(objs...)
	rec := record.NewFakeRecorder(64)
	for pass := 1; pass <= 3; pass++ {
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
	}
	events := drainEvents(rec)
	if got := countEvents(events, EventReasonMixedPairingObserved); got != 1 {
		t.Fatalf("three passes over one mixed picture recorded %s %d time(s), want 1: %v", EventReasonMixedPairingObserved, got, events)
	}
	group := isvc.Status.RolloutCoordination.Groups[0]
	if !group.MixedPairing {
		t.Fatalf("the status must carry the picture while it holds; got %+v", group)
	}

	// The decoder reaches version 2: the picture is uniform again and the
	// status says so. A later push that splits the sides again is a new
	// observation and its event is recorded again.
	pass := func(label string) {
		t.Helper()
		if _, err := Reconcile(context.Background(), ReconcileInputs{
			ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
			ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
			ComponentRunnerPorts:     testComponentRunnerPorts(),
		}); err != nil {
			t.Fatalf("%s: %v", label, err)
		}
	}
	relabel := func(component v1beta1.ComponentType, revision string) {
		t.Helper()
		pod := &corev1.Pod{}
		key := client.ObjectKey{Namespace: isvc.Namespace, Name: podName(isvc.Name, component, 0)}
		if err := c.Get(context.Background(), key, pod); err != nil {
			t.Fatalf("get %s: %v", key.Name, err)
		}
		pod.Labels[query.LabelRevisionHash] = revision
		if err := c.Update(context.Background(), pod); err != nil {
			t.Fatalf("update %s: %v", key.Name, err)
		}
	}
	relabel(v1beta1.DecoderComponent, "v2")
	pass("uniform picture")
	if group := isvc.Status.RolloutCoordination.Groups[0]; group.MixedPairing {
		t.Fatalf("both sides on version 2 must clear the picture; got %+v", group)
	}
	relabel(v1beta1.EngineComponent, "v3")
	pass("second roll")
	pass("second roll, next pass")
	if got := countEvents(drainEvents(rec), EventReasonMixedPairingObserved); got != 1 {
		t.Fatalf("the second roll's split must be recorded once more, got %d", got)
	}
}

// recordObservations records each observation's event on the pass it begins
// and counts it on every pass it holds; a pass that finds it already on the
// previous status, or finds it gone, records no event.
func TestRecordObservations_RecordsTheEventOnTheFirstPassOnly(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	g := ResolvedGroup{Name: "0", Policy: v1beta1.CoordinationPolicyRollingUpdate}
	type status = v1beta1.RolloutCoordinationGroupStatus
	for _, tc := range []struct {
		name           string
		previous, next status
		want           []string
	}{
		{"both begin", status{}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonMixedPairingObserved, EventReasonRatioSkewRejected}},
		{"both hold", status{MixedPairing: true, SurgeHeldByRatio: true}, status{MixedPairing: true, SurgeHeldByRatio: true}, nil},
		{"both end", status{MixedPairing: true, SurgeHeldByRatio: true}, status{}, nil},
		{"the refusal begins under a held picture", status{MixedPairing: true}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonRatioSkewRejected}},
		{"the refusal returns after a pass without it", status{MixedPairing: true}, status{MixedPairing: true, SurgeHeldByRatio: true},
			[]string{EventReasonRatioSkewRejected}},
		{"nothing observed", status{}, status{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := record.NewFakeRecorder(8)
			recordObservations(rec, isvc, g, tc.previous, tc.next, nil)
			var got []string
			for _, e := range drainEvents(rec) {
				got = append(got, strings.Fields(e)[1])
			}
			if strings.Join(got, ",") != strings.Join(tc.want, ",") {
				t.Fatalf("events %v, want %v", got, tc.want)
			}
		})
	}
	// A nil recorder records nothing, as with every emitter here.
	recordObservations(nil, isvc, g, status{}, status{MixedPairing: true, SurgeHeldByRatio: true}, nil)
}

// RatioBalanced pacing holds a member's next start while the member runs
// ahead of its peer by more than the tolerance: 12 engines with 4 already on
// version 2 beside 8 decoders with none, at tolerance 20. The event names the
// move that was held by the member's strategy: a recreate or an in-place
// restart under a drain-first strategy, a surge start under SurgeThenDrain.
func TestReconcile_RatioHoldEventNamesTheHeldMove(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	for _, tc := range []struct {
		name     string
		strategy v1beta1.UpdateStrategyType
		want     string
	}{
		{"recreate", v1beta1.UpdateStrategyRecreatePod, "held the next recreate of engine in group 0"},
		{"in-place restart", v1beta1.UpdateStrategyInPlaceIfPossible, "held the next in-place restart of engine in group 0"},
		{"surge start", v1beta1.UpdateStrategySurgeThenDrain, "held the next surge start of engine in group 0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{
				eng: {desired: 12, strategy: tc.strategy, promoted: 4},
				dec: {desired: 8, strategy: tc.strategy},
			}
			isvc := batchService(batchGroupFixture{tolerance: int32Ptr(20)}, members)
			c := testClient(batchReplica(eng, members[eng]), batchReplica(dec, members[dec]))
			rec := record.NewFakeRecorder(16)
			if _, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
				ComponentDeploymentModes: testOMENativeModes(eng, dec),
				ComponentRunnerPorts:     testComponentRunnerPorts(),
			}); err != nil {
				t.Fatalf("pass: %v", err)
			}
			var got []string
			for _, e := range drainEvents(rec) {
				if strings.Contains(e, " "+EventReasonRatioSkewRejected+" ") {
					got = append(got, e)
				}
			}
			if len(got) != 1 || !strings.Contains(got[0], tc.want) {
				t.Fatalf("%s events %q, want one naming %q", EventReasonRatioSkewRejected, got, tc.want)
			}
		})
	}
}

func TestReconcile_ReportsTheEngineWaitingForRecovery(t *testing.T) {
	t.Parallel()
	eng, router := v1beta1.EngineComponent, v1beta1.RouterComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	members := map[v1beta1.ComponentType]batchMemberFixture{
		eng: {desired: 8, strategy: surge, surging: 1}, router: {desired: 8, strategy: surge, promoted: 8},
	}
	isvc := batchService(batchGroupFixture{components: []v1beta1.ComponentType{eng, router}, tolerance: int32Ptr(25)}, members)
	engine, peer := batchReplica(eng, members[eng]), batchReplica(router, members[router])
	peer.Status.CurrentRevision = peer.Status.UpdateRevision
	for range 3 {
		oldPodGone(engine)
	}
	allowed, gate, why := batchGate(t, isvc, testClient(engine, peer), eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio {
		t.Fatalf("with five engines serving, the second replacement must wait: allowed=%v, gate=%s, reason=%q", allowed, gate, why)
	}
	engine.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: engine.Status.UpdateRevision, Reason: why}
	c := testClient(engine, peer)
	rec := record.NewFakeRecorder(16)
	if _, err := Reconcile(context.Background(), ReconcileInputs{
		ISVC: isvc, Client: c, Reader: c, Recorder: rec,
		ComponentDeploymentModes: testOMENativeModes(eng, router), ComponentRunnerPorts: testComponentRunnerPorts(),
	}); err != nil {
		t.Fatal(err)
	}
	events := drainEvents(rec)
	if !isvc.Status.RolloutCoordination.Groups[0].SurgeHeldByRatio || countEvents(events, EventReasonRatioSkewRejected) != 1 ||
		!strings.Contains(strings.Join(events, "\n"), "held the next surge start of engine") {
		t.Fatalf("the service must report the engine waiting for its first replacement, got %v", events)
	}
}

// stageEngineRefusal writes the replica's hold for a refused engine start,
// with the case's target, template and return request staged on it first.
func stageEngineRefusal(t *testing.T, ctx context.Context, c client.Client, gate v1beta1.RolloutHoldGate, why, target, template string, rollback bool) {
	t.Helper()
	eng := v1beta1.EngineComponent
	ir := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-engine"}, ir); err != nil {
		t.Fatal(err)
	}
	if template != "" {
		ir.Generation++
		ir.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: template}
		ir.Status.ObservedTemplateHash = "version-two"
	}
	if rollback {
		ir.Spec.Pacing = &v1beta1.InferenceReplicaPacing{RollbackToRevision: &ir.Status.CurrentRevision}
	}
	ir.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: batchRevision(eng, target), Reason: why}
	if err := c.Update(ctx, ir); err != nil {
		t.Fatal(err)
	}
}

// decideGroupHold builds the group's observation from the staged replicas
// and returns what the group decides about held starts.
func decideGroupHold(t *testing.T, ctx context.Context, c client.Client, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) GroupTransition {
	t.Helper()
	group := ResolveGateContextWithDefaults(ctx, c, isvc, comp, GroupDefaults{}).Group
	obs, err := buildGroupObservation(ctx, c, isvc, group, nil)
	if err != nil {
		t.Fatal(err)
	}
	obs.OriginalReplicas = isvc.Status.RolloutCoordination.Groups[0].ObservedRatio.Original
	return ComputeTransition(obs)
}

func TestReconcile_TheGroupReportsTheFourthEngineWaiting(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	eng := v1beta1.EngineComponent
	for _, tc := range []struct {
		name     string
		open     int32
		promoted int32
		target   string
		template string
		rollback bool
		want     bool
	}{
		{"room for the third replacement", 2, 0, "", "", false, false},
		{"the fourth replacement waits", 3, 0, "target", "", false, true},
		{"a refusal on the old version", 3, 0, "old", "", false, false},
		{"the preceding batch still has three replacements to finish", 3, 1, "target", "", false, false},
		{"new templates await their first status", 3, 0, "target", "version-three", false, false},
		{"the same templates have a later generation", 3, 0, "target", "version-two", false, true},
		{"the replica now requests a return", 3, 0, "target", "", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: tc.open, promoted: tc.promoted})
			allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
			if allowed != (tc.open == 2) {
				t.Fatalf("%d open replacements: allowed=%v gate=%q reason=%q", tc.open, allowed, gate, why)
			}
			if !allowed {
				stageEngineRefusal(t, ctx, c, gate, why, tc.target, tc.template, tc.rollback)
			}
			decision := decideGroupHold(t, ctx, c, isvc, eng)
			if decision.RatioSkewRejected != tc.want {
				t.Errorf("%d open replacements: replica allowed=%v, group held=%v", tc.open, allowed, decision.RatioHeldStarts)
			}
			if tc.want && (len(decision.RatioHeldStarts) != 1 || decision.RatioHeldStarts[0].Component != eng) {
				t.Errorf("the group must name the engine: %v", decision.RatioHeldStarts)
			}
		})
	}
}

func TestReconcile_ChecksTheCurrentReplicaBeforeReportingARatioWait(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name         string
		cachedParent string
		liveParent   string
		liveHash     string
		wantEvents   int
	}{
		{"the service edit has not reached the replica", "1", "1", "version-two", 0},
		{"the cache has the earlier template", "2", "2", "version-three", 0},
		{"the current service keeps the template and the refusal", "1", "2", "version-two", 1},
		{"both readers have the current refusal", "2", "2", "version-two", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isvc, cached, engine := serviceWithEngineRefusal(t, tc.cachedParent)
			decoder := &v1beta1.InferenceReplica{}
			key := client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-decoder"}
			if err := cached.Get(context.Background(), key, decoder); err != nil {
				t.Fatal(err)
			}
			engine.Annotations[constants.InferenceReplicaParentGenerationAnnotationKey] = tc.liveParent
			engine.Annotations[constants.InferenceReplicaTemplateHashAnnotationKey] = tc.liveHash
			rec := record.NewFakeRecorder(16)
			_, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: cached, Reader: testClient(engine, decoder), Recorder: rec,
				ComponentDeploymentModes: testOMENativeModes(v1beta1.EngineComponent, v1beta1.DecoderComponent),
				ComponentRunnerPorts:     testComponentRunnerPorts(),
			})
			if err != nil {
				t.Fatal(err)
			}
			events := drainEvents(rec)
			held := isvc.Status.RolloutCoordination.Groups[0].SurgeHeldByRatio
			if n := countEvents(events, EventReasonRatioSkewRejected); n != tc.wantEvents || held != (tc.wantEvents == 1) {
				t.Fatalf("service ratio wait=%t, ratio events=%d, want %d", held, n, tc.wantEvents)
			}
			if tc.wantEvents == 1 && !strings.Contains(strings.Join(events, "\n"), "held the next surge start of engine") {
				t.Errorf("expected an event naming the engine in %v", events)
			}
		})
	}
}

func serviceWithEngineRefusal(t *testing.T, parent string) (*v1beta1.InferenceService, client.Client, *v1beta1.InferenceReplica) {
	t.Helper()
	eng := v1beta1.EngineComponent
	isvc, c := standingPeerFiveDecoderPicture(t, batchMemberFixture{desired: 15, strategy: v1beta1.UpdateStrategySurgeThenDrain, surging: 3})
	allowed, gate, why := batchGate(t, isvc, c, eng, workloadtypes.UpdateStrategySurgeThenDrain, 0)
	if allowed || gate != v1beta1.RolloutHoldGateRatio || !strings.Contains(why, "3 replacements open") {
		t.Fatalf("fourth engine replacement allowed=%t, gate=%s, reason=%q", allowed, gate, why)
	}
	isvc.Generation = 2
	engine := &v1beta1.InferenceReplica{}
	key := client.ObjectKey{Namespace: batchNamespace, Name: batchServiceName + "-engine"}
	if err := c.Get(context.Background(), key, engine); err != nil {
		t.Fatal(err)
	}
	engine.Annotations = map[string]string{
		constants.InferenceReplicaParentGenerationAnnotationKey: parent,
		constants.InferenceReplicaTemplateHashAnnotationKey:     "version-two",
	}
	engine.Status.ObservedTemplateHash = "version-two"
	engine.Status.RolloutHold = &v1beta1.RolloutHold{Gate: gate, Target: engine.Status.UpdateRevision, Reason: why}
	if err := c.Update(context.Background(), engine); err != nil {
		t.Fatal(err)
	}
	return isvc, c, engine.DeepCopy()
}

// A gang's serving leader identifies its rolled-out revision.

// Each gang serves through its leader. One serving version can replace a stale
// record once both gangs run that version.
func TestRolledOutRecordReadsGangsByTheirServingLeader(t *testing.T) {
	t.Parallel()
	leader, worker := v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker
	const writtenBack = "llama-engine-rev-v1"
	for _, row := range []struct {
		name string
		// pods are the gang pods the pass lists.
		pods []countedPod
		// target is the version the replica is headed for.
		target  string
		updated int32
		serving map[string]int32
		// latest is the version the record names as rolled out after the pass.
		latest string
	}{
		{
			name:    "two gangs serve version 2, so the pass records version 2",
			pods:    []countedPod{{"v2", 0, leader, podServing}, {"v2", 0, worker, podServing}, {"v2", 1, leader, podServing}, {"v2", 1, worker, podServing}},
			target:  "v2",
			updated: 2,
			serving: map[string]int32{"v2": 4},
			latest:  "llama-engine-rev-v2",
		},
		{
			name:    "a gang of version 2 and a gang of version 3 serve through their leaders, so the pass leaves the record alone",
			pods:    []countedPod{{"v2", 0, leader, podServing}, {"v2", 0, worker, podServing}, {"v3", 1, leader, podServing}, {"v3", 1, worker, podServing}},
			target:  "v3",
			updated: 1,
			serving: map[string]int32{"v2": 2, "v3": 2},
			latest:  writtenBack,
		},
		{
			name:    "one gang still runs version 2 with its leader out of rotation",
			pods:    []countedPod{{"v2", 0, leader, podHeldOut}, {"v2", 0, worker, podServing}, {"v3", 1, leader, podServing}, {"v3", 1, worker, podServing}},
			target:  "v3",
			updated: 1,
			serving: map[string]int32{"v3": 2},
			latest:  writtenBack,
		},
	} {
		t.Run(row.name, func(t *testing.T) {
			isvc := testOMENativeISVC()
			isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
				v1beta1.EngineComponent: {LatestRolledoutRevision: writtenBack},
			}
			replica := &v1beta1.InferenceReplica{
				ObjectMeta: metav1.ObjectMeta{Name: isvc.Name + "-engine", Namespace: isvc.Namespace},
				Status:     v1beta1.InferenceReplicaStatus{UpdateRevision: isvc.Name + "-engine-" + row.target, Replicas: 2, UpdatedReplicas: row.updated},
			}
			for _, pod := range row.pods {
				if pod.runner == leader {
					replica.Status.InstanceStatuses = append(replica.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
						Index: int32(pod.index), RunningRevision: replica.Name + "-" + pod.hash,
					})
				}
			}
			counts := servingPodsByRevision(servingCountPods(isvc, row.pods))
			if !maps.Equal(counts, row.serving) {
				t.Errorf("serving pods by version = %v, want %v", counts, row.serving)
			}
			err := updateTrafficStatus(context.Background(), testClient(replica), isvc,
				[]v1beta1.ComponentType{v1beta1.EngineComponent},
				map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: counts}, 1)
			if err != nil {
				t.Fatalf("the pass failed: %v", err)
			}
			if got := isvc.Status.Components[v1beta1.EngineComponent].LatestRolledoutRevision; got != row.latest {
				t.Errorf("the record names %q as rolled out, want %q (the pass counted %v)", got, row.latest, counts)
			}
		})
	}
}

// Counting serving instances has an allocation budget.

// updateServingCountAllocations re-records the serving count's golden.
var updateServingCountAllocations = flag.Bool("update-serving-count", false, "re-record testdata/serving_count_allocations.json from this run")

// servingCountOrder is the order a Component's pods are listed in: as the
// fixture renders them (a gang's leader before its workers), every worker
// before every leader, or shuffled, as the cache lists them.
type servingCountOrder string

const (
	orderRendered     servingCountOrder = "rendered"
	orderWorkersFirst servingCountOrder = "workers-first"
	orderShuffled     servingCountOrder = "shuffled"
)

// servingCountMember is one Component at rest in one list order: every pod
// serving on the one revision, the list the coordination pass and the
// canary dispatch count.
type servingCountMember struct {
	// name is <shape>/<component>/<order>.
	name string
	pods []*corev1.Pod
}

// servingCountShapes is every reference shape of the pass fixture and the
// fleet of 1,725 gangs of two.
func servingCountShapes() []passFleetShape {
	return append(passFleetShapes(), passFleetShape{name: "engine/1725x2", members: []passFleetMember{{v1beta1.EngineComponent, 1725, 1}}})
}

// servingCountOrders is the list orders a member is counted in: one for a
// Component of single pods, whose order carries no leader or worker, three
// for a Component of gangs.
func servingCountOrders(member passFleetMember) []servingCountOrder {
	if member.workers == 0 {
		return []servingCountOrder{orderRendered}
	}
	return []servingCountOrder{orderRendered, orderWorkersFirst, orderShuffled}
}

// podsInOrder is a copy of pods in the order named.
func podsInOrder(pods []*corev1.Pod, order servingCountOrder) []*corev1.Pod {
	out := slices.Clone(pods)
	switch order {
	case orderWorkersFirst:
		slices.SortStableFunc(out, func(a, b *corev1.Pod) int { return cmp.Compare(leaderRank(a), leaderRank(b)) })
	case orderShuffled:
		rand.New(rand.NewPCG(44, uint64(len(out)))).Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	case orderRendered:
	}
	return out
}

// leaderRank sorts a gang's workers ahead of every other pod.
func leaderRank(pod *corev1.Pod) int {
	if pod.Labels[query.LabelRunner] == string(v1beta1.RunnerNameWorker) {
		return 0
	}
	return 1
}

// servingCountMembers builds each shape's Components with the pods the pass
// fixture renders (the engine's labels, Running, Ready and serving, a gang's
// leader and workers under one index), in each order they are counted in.
func servingCountMembers() []servingCountMember {
	var members []servingCountMember
	for _, shape := range servingCountShapes() {
		isvc := passFleetService(shape)
		for _, member := range shape.members {
			name := irprojector.InferenceReplicaName(isvc.Name, member.component)
			replica := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: isvc.Namespace, Name: name, UID: types.UID(name + "-uid")}}
			pods := passFleetPods(isvc, replica, member)
			for _, order := range servingCountOrders(member) {
				members = append(members, servingCountMember{name: shape.name + "/" + string(member.component) + "/" + string(order), pods: podsInOrder(pods, order)})
			}
		}
	}
	return members
}

// count runs the serving count over the member and holds its answer: every
// pod serves under the one revision, a gang's workers with their leader.
func (m servingCountMember) count(tb testing.TB) {
	counts := servingPodsByRevision(m.pods)
	if want := int32(len(m.pods)); len(counts) != 1 || counts[passFleetHash] != want {
		tb.Fatalf("%s: the serving count reads %v over %d serving pods; want %d on %s alone", m.name, counts, len(m.pods), want, passFleetHash)
	}
}

// TestServingCountAtRestStaysWithinBudget holds what one serving count costs
// per Component at rest, in every order the list may come in. The count runs
// twice per Component on every coordination pass (the observation and the
// endpoint reading) and once per member on every canary dispatch, over every
// pod of the Component.
func TestServingCountAtRestStaysWithinBudget(t *testing.T) {
	// Allocation samples read process-wide counters and temporarily set GOMAXPROCS to one.
	golden := allocbudget.Open(t, filepath.Join("testdata", "serving_count_allocations.json"), *updateServingCountAllocations)
	defer golden.Close()
	for _, m := range servingCountMembers() {
		allocations, bytes := allocbudget.Smallest(func() { m.count(t) })
		golden.CheckCount(m.name+"/allocations", allocations)
		golden.CheckCount(m.name+"/bytes", bytes)
	}
}

// BenchmarkServingCountAtRest prints the time of one serving count per
// Component and order, with its pods beside it.
func BenchmarkServingCountAtRest(b *testing.B) {
	for _, m := range servingCountMembers() {
		b.Run(m.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				m.count(b)
			}
			b.ReportMetric(float64(len(m.pods)), "pods/op")
		})
	}
}

// An instance counts when its routed pod serves.

// podState is the state one pod of the serving count's table is in.
type podState int

const (
	// podServing is Running, Ready and in rotation.
	podServing podState = iota
	// podNotReady is Running with PodReady False.
	podNotReady
	// podPending has not started running.
	podPending
	// podDeleting is Running and Ready with a deletion timestamp.
	podDeleting
	// podHeldOut is Running and Ready, held out of rotation by the serving gate.
	podHeldOut
	// podWithoutRevision serves and carries no revision hash.
	podWithoutRevision
)

// countedPod is one pod of the table: its revision, Instance index, runner
// and state.
type countedPod struct {
	hash   string
	index  int
	runner v1beta1.RunnerName
	state  podState
}

// servingCountPods builds the table's pods; pods of one Instance get
// distinct names.
func servingCountPods(isvc *v1beta1.InferenceService, specs []countedPod) []*corev1.Pod {
	pods := make([]*corev1.Pod, 0, len(specs))
	for serial, spec := range specs {
		pod := gangMemberPod(isvc, v1beta1.EngineComponent, spec.hash, spec.index, spec.runner, spec.state != podNotReady)
		pod.Name += "-" + strconv.Itoa(serial)
		switch spec.state {
		case podPending:
			pod.Status.Phase = corev1.PodPending
		case podDeleting:
			now := metav1.Now()
			pod.DeletionTimestamp = &now
		case podHeldOut:
			for i := range pod.Status.Conditions {
				if pod.Status.Conditions[i].Type == podreadiness.ConditionType {
					pod.Status.Conditions[i].Status = corev1.ConditionFalse
				}
			}
		case podWithoutRevision:
			delete(pod.Labels, query.LabelRevisionHash)
		case podServing, podNotReady:
		}
		pods = append(pods, pod)
	}
	return pods
}

// servingCountByTheRule is the count's rule written out: a pod with a
// revision that serves counts for that revision when a routed pod of its
// Instance under the same revision serves.
func servingCountByTheRule(pods []*corev1.Pod) map[string]int32 {
	out := map[string]int32{}
	for _, pod := range pods {
		hash := pod.Labels[query.LabelRevisionHash]
		if hash == "" || !podReadyAndServing(pod) {
			continue
		}
		for _, routed := range pods {
			if query.RoutedRunner(routed) && podReadyAndServing(routed) &&
				routed.Labels[query.LabelRevisionHash] == hash &&
				routed.Labels[query.LabelInstanceIdx] == pod.Labels[query.LabelInstanceIdx] {
				out[hash]++
				break
			}
		}
	}
	return out
}

// servingCountRows is the table: what each picture of a Component counts
// per revision.
func servingCountRows() []struct {
	name string
	pods []countedPod
	want map[string]int32
} {
	single, leader, worker := v1beta1.RunnerNameDefault, v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker
	return []struct {
		name string
		pods []countedPod
		want map[string]int32
	}{
		{"a single pod that serves counts for its revision", []countedPod{{"a", 0, single, podServing}}, map[string]int32{"a": 1}},
		{"a single pod that is not Ready counts for nothing", []countedPod{{"a", 0, single, podNotReady}}, map[string]int32{}},
		{"a pod that has not started counts for nothing", []countedPod{{"a", 0, single, podPending}}, map[string]int32{}},
		{"a pod being deleted counts for nothing", []countedPod{{"a", 0, single, podDeleting}}, map[string]int32{}},
		{"a pod held out of rotation by the serving gate counts for nothing", []countedPod{{"a", 0, single, podHeldOut}}, map[string]int32{}},
		{"a pod without a revision counts for nothing", []countedPod{{"a", 0, single, podWithoutRevision}}, map[string]int32{}},
		{"a revision with no serving pod has no entry", []countedPod{{"a", 0, single, podServing}, {"b", 1, single, podNotReady}}, map[string]int32{"a": 1}},
		{"each revision counts its own serving pods", []countedPod{{"a", 0, single, podServing}, {"a", 1, single, podServing}, {"b", 2, single, podServing}, {"b", 3, single, podServing}, {"b", 4, single, podServing}, {"b", 5, single, podNotReady}}, map[string]int32{"a": 2, "b": 3}},
		{"a replacement serving beside its source counts for its own revision", []countedPod{{"a", 0, single, podServing}, {"b", 0, single, podServing}}, map[string]int32{"a": 1, "b": 1}},
		{"two routed pods of one Instance both count while both serve", []countedPod{{"a", 0, single, podServing}, {"a", 0, single, podServing}}, map[string]int32{"a": 2}},
		{"a gang whose leader serves counts every serving member", []countedPod{{"a", 0, leader, podServing}, {"a", 0, worker, podServing}, {"a", 0, worker, podServing}, {"a", 0, worker, podServing}}, map[string]int32{"a": 4}},
		{"a gang whose leader serves counts the workers that serve", []countedPod{{"a", 0, leader, podServing}, {"a", 0, worker, podServing}, {"a", 0, worker, podNotReady}}, map[string]int32{"a": 2}},
		{"a leader that serves counts without its workers", []countedPod{{"a", 0, leader, podServing}, {"a", 0, worker, podPending}, {"a", 0, worker, podPending}}, map[string]int32{"a": 1}},
		{"a gang whose leader is not Ready counts nothing, whatever its workers report", []countedPod{{"a", 0, leader, podNotReady}, {"a", 0, worker, podServing}, {"a", 0, worker, podServing}}, map[string]int32{}},
		{"a gang whose leader is held out of rotation counts nothing", []countedPod{{"a", 0, leader, podHeldOut}, {"a", 0, worker, podServing}}, map[string]int32{}},
		{"a gang whose leader is being deleted counts nothing", []countedPod{{"a", 0, leader, podDeleting}, {"a", 0, worker, podServing}}, map[string]int32{}},
		{"a worker whose leader pod is gone counts for nothing", []countedPod{{"a", 0, worker, podServing}}, map[string]int32{}},
		{"a worker counts with a leader of its own revision, never with another revision's", []countedPod{{"a", 0, worker, podServing}, {"b", 0, leader, podServing}}, map[string]int32{"b": 1}},
		{"a worker counts with a leader of its own Instance, never with a neighbour's", []countedPod{{"a", 0, worker, podServing}, {"a", 1, leader, podServing}}, map[string]int32{"a": 1}},
		{"two gangs under one index count with their own leaders", []countedPod{{"a", 0, leader, podServing}, {"a", 0, worker, podServing}, {"b", 0, leader, podServing}, {"b", 0, worker, podNotReady}}, map[string]int32{"a": 2, "b": 1}},
		{"a worker listed before its leader counts once the list is read", []countedPod{{"a", 0, worker, podServing}, {"a", 0, leader, podServing}}, map[string]int32{"a": 2}},
		{"a worker listed before a leader that is not Ready counts for nothing", []countedPod{{"a", 0, worker, podServing}, {"a", 0, leader, podNotReady}}, map[string]int32{}},
		{"workers of two gangs listed before their leaders count with their own", []countedPod{{"a", 0, worker, podServing}, {"b", 0, worker, podServing}, {"a", 0, leader, podServing}, {"b", 0, leader, podNotReady}}, map[string]int32{"a": 2}},
		{"gangs and single pods count side by side", []countedPod{{"a", 0, leader, podServing}, {"a", 0, worker, podServing}, {"a", 1, single, podServing}, {"a", 2, leader, podNotReady}, {"a", 2, worker, podServing}}, map[string]int32{"a": 3}},
		{"no pods count for nothing", nil, map[string]int32{}},
	}
}

// TestServingPodsByRevision_CountsAPodWhenItsInstancesRoutedPodServes holds
// the serving count's answer on every picture of the table, and the rule
// written out beside it.
func TestServingPodsByRevision_CountsAPodWhenItsInstancesRoutedPodServes(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	for _, row := range servingCountRows() {
		t.Run(row.name, func(t *testing.T) {
			pods := servingCountPods(isvc, row.pods)
			got := servingPodsByRevision(pods)
			if got == nil {
				t.Fatal("the serving count returned no map; callers read it by revision")
			}
			if !maps.Equal(got, row.want) {
				t.Errorf("the serving count reads %v, want %v", got, row.want)
			}
			if byTheRule := servingCountByTheRule(pods); !maps.Equal(byTheRule, row.want) {
				t.Errorf("the rule written out reads %v, want %v: the table and the rule disagree", byTheRule, row.want)
			}
		})
	}
}

// TestServingPodsByRevision_AgreesWithTheRuleOnRandomLists draws lists of
// pods over two revisions, three Instances, the three runners and every
// state, in any order, and holds the count to the rule written out.
func TestServingPodsByRevision_AgreesWithTheRuleOnRandomLists(t *testing.T) {
	t.Parallel()
	isvc := testOMENativeISVC()
	hashes := []string{"a", "b"}
	runners := []v1beta1.RunnerName{v1beta1.RunnerNameDefault, v1beta1.RunnerNameLeader, v1beta1.RunnerNameWorker}
	states := []podState{podServing, podNotReady, podPending, podDeleting, podHeldOut, podWithoutRevision}
	r := rand.New(rand.NewPCG(44, 4000))
	for round := 0; round < 3000; round++ {
		specs := make([]countedPod, r.IntN(16))
		for i := range specs {
			specs[i] = countedPod{hash: hashes[r.IntN(len(hashes))], index: r.IntN(3), runner: runners[r.IntN(len(runners))], state: states[r.IntN(len(states))]}
		}
		pods := servingCountPods(isvc, specs)
		got, want := servingPodsByRevision(pods), servingCountByTheRule(pods)
		if !maps.Equal(got, want) {
			t.Fatalf("round %d: the serving count reads %v over %+v, the rule written out %v", round, got, specs, want)
		}
	}
}

// A member that keeps its template can continue serving during a rollout.

// TestReconcile_AMemberThatKeepsItsTemplateIsNeverHeldByTheRatio drives the
// coordination pass over a one-member change of a maintainRatio pair: 12
// prefill beside 8 decode, both SurgeThenDrain at tolerance 20, and one
// side's image alone is pushed. The side that keeps its template rests with
// every Instance on the revision it runs, so no replica will ask the ratio
// gate about a start of it. The pass writes the group Surging with
// surgeHeldByRatio off and records no RatioSkewRejected.
//
// Cells: coordination/Surging/ratio.met/before
func TestReconcile_AMemberThatKeepsItsTemplateIsNeverHeldByTheRatio(t *testing.T) {
	t.Parallel()
	eng, dec := v1beta1.EngineComponent, v1beta1.DecoderComponent
	surge := v1beta1.UpdateStrategySurgeThenDrain
	for _, tc := range []struct {
		name     string
		changed  v1beta1.ComponentType
		standing v1beta1.ComponentType
	}{
		{"decoder changes alone", dec, eng},
		{"engine changes alone", eng, dec},
	} {
		t.Run(tc.name, func(t *testing.T) {
			members := map[v1beta1.ComponentType]batchMemberFixture{
				eng: {desired: 12, surge: "10%", strategy: surge},
				dec: {desired: 8, surge: "10%", strategy: surge},
			}
			kept := members[tc.standing]
			kept.promoted = kept.desired
			members[tc.standing] = kept
			isvc := batchService(batchGroupFixture{tolerance: int32Ptr(20)}, members)
			resting := batchReplica(tc.standing, members[tc.standing])
			resting.Status.CurrentRevision = resting.Status.UpdateRevision
			c := testClient(resting, batchReplica(tc.changed, members[tc.changed]))
			rec := record.NewFakeRecorder(16)
			if _, err := Reconcile(context.Background(), ReconcileInputs{
				ISVC: isvc, Client: c, Reader: c, Recorder: rec, Now: time.Now(),
				ComponentDeploymentModes: testOMENativeModes(eng, dec),
				ComponentRunnerPorts:     testComponentRunnerPorts(),
			}); err != nil {
				t.Fatalf("pass: %v", err)
			}
			group := isvc.Status.RolloutCoordination.Groups[0]
			if group.Phase != v1beta1.CoordinationPhaseSurging {
				t.Fatalf("the group reads %s, want Surging on the %s alone", group.Phase, tc.changed)
			}
			if group.SurgeHeldByRatio {
				t.Errorf("surgeHeldByRatio is written while the %s keeps its template and the %s rolls alone; nothing is held", tc.standing, tc.changed)
			}
			for _, e := range drainEvents(rec) {
				if strings.Contains(e, " "+EventReasonRatioSkewRejected+" ") {
					t.Errorf("%s recorded on a one-member change: %q", EventReasonRatioSkewRejected, e)
				}
			}
		})
	}
}

// Allocation measurements run separately from parallel tests.

// TestPackageTestScheduling keeps process-wide measurements separate and lets independent tests run together.
func TestPackageTestScheduling(t *testing.T) {
	t.Parallel()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range files {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			if fn, ok := decl.(*ast.FuncDecl); ok && fn.Recv == nil {
				checkTestSchedule(t, fn)
			}
		}
	}
}

func checkTestSchedule(t *testing.T, fn *ast.FuncDecl) {
	t.Helper()
	name := fn.Name.Name
	switch {
	case name == "huntExplore" || name == "seqExplore":
		grouped := callsInTest(fn, "RunConfigurations") || callsInTest(fn, "coordination.RunConfigurations") || (callsInTest(fn, "t.Run") && callsInTest(fn, "t.Parallel"))
		if !grouped {
			t.Errorf("%s runs its configurations serially", name)
		}
	case strings.HasPrefix(name, "Test") && name != "TestMain":
		parallel := startsInParallel(fn)
		if callsInTest(fn, "allocbudget.Open") {
			if parallel {
				t.Errorf("%s measures process-wide allocations in parallel", name)
			}
		} else if !parallel {
			t.Errorf("%s runs serially", name)
		}
	}
}

func callsInTest(fn *ast.FuncDecl, name string) bool {
	found := false
	ast.Inspect(fn.Body, func(node ast.Node) bool {
		if call, ok := node.(*ast.CallExpr); ok && gotypes.ExprString(call.Fun) == name {
			found = true
		}
		return !found
	})
	return found
}

func startsInParallel(fn *ast.FuncDecl) bool {
	if len(fn.Body.List) == 0 {
		return false
	}
	expr, ok := fn.Body.List[0].(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := expr.X.(*ast.CallExpr)
	if !ok || len(fn.Type.Params.List) != 1 || len(fn.Type.Params.List[0].Names) != 1 {
		return false
	}
	return gotypes.ExprString(call.Fun) == fn.Type.Params.List[0].Names[0].Name+".Parallel"
}
