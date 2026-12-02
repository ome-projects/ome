package resolution

import (
	"context"
	"errors"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	quotacapacity "sigs.k8s.io/ome/pkg/quota/capacity"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type demandFixture struct {
	runtimeFixture
	root    *v1beta1.AcceleratorQuota
	flavors []*kueuev1beta2.ResourceFlavor
}

func newDemandFixture() demandFixture {
	f, _ := newUnitFixture()
	f.service.Spec.Engine.NodeSelector = map[string]string{"hardware": "a"}
	d := demandFixture{runtimeFixture: f, root: &v1beta1.AcceleratorQuota{
		ObjectMeta: metav1.ObjectMeta{Name: "capacity-root", UID: "root-uid", ResourceVersion: "1"},
		Spec:       v1beta1.AcceleratorQuotaSpec{Role: v1beta1.AcceleratorQuotaRoleCohort},
	}, flavors: []*kueuev1beta2.ResourceFlavor{
		{ObjectMeta: metav1.ObjectMeta{Name: "gpu-a", UID: "flavor-a", ResourceVersion: "1"}, Spec: kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"hardware": "a"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "gpu-b", UID: "flavor-b", ResourceVersion: "1"}, Spec: kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"hardware": "b"}}},
	}}
	d.report()
	d.extra = append(d.extra, d.root)
	for _, flavor := range d.flavors {
		d.extra = append(d.extra, flavor)
	}
	return d
}

func (f *demandFixture) report() {
	var flavors []quotacapacity.Flavor
	for _, flavor := range f.flavors {
		flavors = append(flavors, quotacapacity.Flavor{Name: flavor.Name, UID: flavor.UID, NodeLabels: flavor.Spec.NodeLabels})
	}
	hash := quotacapacity.MappingFingerprint([]string{unitGPU}, flavors)
	f.root.Status.Capacity = nil
	for _, flavor := range flavors {
		f.root.Status.Capacity = append(f.root.Status.Capacity, v1beta1.AcceleratorCapacityStatus{
			ResourceName: unitGPU, ResourceFlavor: flavor.Name, Allocatable: resource.MustParse("16"),
			Attribution: &v1beta1.AcceleratorCapacityAttribution{FlavorUID: flavor.UID, NodeLabels: maps.Clone(flavor.NodeLabels), FlavorSetHash: hash, Complete: true},
		})
	}
}

func TestResolveDemand(t *testing.T) {
	for _, tt := range []struct {
		name         string
		mutate       func(*demandFixture)
		units        map[v1beta1.ComponentType]int64
		primaryUnits int64
		want         string
	}{
		{name: "identified root and catalog", want: "2"},
		{name: "combined engine and decoder", want: "6", mutate: func(f *demandFixture) {
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.service.Spec.Decoder.NodeSelector = map[string]string{"hardware": "a"}
			f.runtime.Spec.DecoderConfig.Runner = unitRunner("4")
		}},
		{name: "ratio unit scales each component", want: "14", primaryUnits: 3, units: map[v1beta1.ComponentType]int64{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2}, mutate: func(f *demandFixture) {
			f.service.Spec.Decoder = &v1beta1.DecoderSpec{}
			f.service.Spec.Decoder.NodeSelector = map[string]string{"hardware": "a"}
			f.runtime.Spec.DecoderConfig.Runner = unitRunner("4")
		}},
		{name: "leader and workers", want: "14", mutate: func(f *demandFixture) { unitGang(&f.runtimeFixture) }},
		{name: "model readiness stays in the pod", want: "2", mutate: func(f *demandFixture) { f.model() }},
		{name: "verified zero hardware still maps demand", want: "2", mutate: func(f *demandFixture) {
			f.root.Status.Capacity[0].Allocatable = resource.MustParse("0")
		}},
		{name: "quota and high water do not size demand", want: "2", mutate: func(f *demandFixture) {
			f.root.Spec.Budgets = []v1beta1.AcceleratorBudget{{ResourceName: unitGPU, ResourceFlavor: "gpu-b", Nominal: resource.MustParse("999")}}
			f.root.Status.Capacity[0].HighWaterMark = resource.MustParse("999")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newDemandFixture()
			if tt.mutate != nil {
				tt.mutate(&f)
			}
			before := unitJSON(t, []any{f.service, f.runtime, f.extra})
			writes := fakeclient.CountingWrites()
			cl := unitClient(t, f.runtimeFixture, writes, fakeclient.FailingWrites(fakeclient.EveryCall, errors.New("unexpected object write")))
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace, ComponentUnits: tt.units}).ResolveDemand(t.Context(), f.service, nil, f.root.Name)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(max(tt.primaryUnits, 1), got.Demand.PrimaryUnits); diff != "" {
				t.Fatalf("primary units (-want +got):\n%s", diff)
			}
			want := []capacity.Pool{{ResourceName: unitGPU, ResourceFlavor: "gpu-a", Quantity: resource.MustParse(tt.want), FlavorUID: "flavor-a",
				NodeLabels: map[string]string{"hardware": "a"}, FlavorSetHash: f.root.Status.Capacity[0].Attribution.FlavorSetHash}}
			if diff := cmp.Diff(unitJSON(t, want), unitJSON(t, got.Demand.Pools)); diff != "" {
				t.Fatalf("resolved pools (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(f.root.ObjectMeta, got.Report); diff != "" {
				t.Fatalf("report provenance (-want +got):\n%s", diff)
			}
			contract := &v1beta1.PlacementDemandContract{Fingerprint: got.Demand.Fingerprint}
			for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
				if hash, exists := got.Unit.Rendering[component]; exists {
					contract.Components = append(contract.Components, v1beta1.PlacementComponentDemand{Component: component, RenderingHash: hash})
				}
			}
			if diff := cmp.Diff(contract, got.Contract); diff != "" {
				t.Fatalf("execution contract (-want +got):\n%s", diff)
			}
			if err := got.Check(t.Context()); err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(0, writes.Count()); diff != "" {
				t.Fatalf("object writes (-want +got):\n%s", diff)
			}
			got.Demand.Pools[0].NodeLabels["hardware"] = "mutated"
			got.Report.Labels = map[string]string{"changed": "true"}
			got.Hardware[0].Attribution.NodeLabels["hardware"] = "mutated"
			got.Contract.Components[0].RenderingHash = "mutated"
			if diff := cmp.Diff(contract.Components[0].RenderingHash, got.Unit.Rendering[v1beta1.EngineComponent]); diff != "" {
				t.Fatalf("contract aliases unit rendering:\n%s", diff)
			}
			if diff := cmp.Diff(before, unitJSON(t, []any{f.service, f.runtime, f.extra})); diff != "" {
				t.Fatalf("mutated inputs (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveDemandRejectsUnknownInputs(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mutate  func(*demandFixture)
		root    string
		wantErr string
	}{
		{name: "root name required", wantErr: "root name"},
		{name: "missing root", root: "missing", wantErr: "not found"},
		{name: "missing rendering", root: "capacity-root", wantErr: "not found", mutate: func(f *demandFixture) { f.service.Spec.Runtime.Name = "missing" }},
		{name: "child cohort is not a root", root: "capacity-root", wantErr: "local quota root", mutate: func(f *demandFixture) { f.root.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: "parent"} }},
		{name: "leaf is not a root", root: "capacity-root", wantErr: "local quota root", mutate: func(f *demandFixture) { f.root.Spec.Role = v1beta1.AcceleratorQuotaRoleClusterQueue }},
		{name: "projected cohort is not a local root", root: "capacity-root", wantErr: "local quota root", mutate: func(f *demandFixture) { f.root.Labels = map[string]string{v1beta1.AcceleratorQuotaOriginLabel: ""} }},
		{name: "root identity missing", root: "capacity-root", wantErr: "live identity", mutate: func(f *demandFixture) { f.root.UID = "" }},
		{name: "flavor identity missing", root: "capacity-root", wantErr: "live identity", mutate: func(f *demandFixture) { f.flavors[0].UID = "" }},
		{name: "ambiguous hardware", root: "capacity-root", wantErr: "multiple", mutate: func(f *demandFixture) { f.service.Spec.Engine.NodeSelector = nil }},
		{name: "missing attribution", root: "capacity-root", wantErr: "incomplete or changed", mutate: func(f *demandFixture) { f.root.Status.Capacity[0].Attribution = nil }},
		{name: "fleet report cannot size member", root: "capacity-root", wantErr: "unverified local", mutate: func(f *demandFixture) {
			f.root.Status.Capacity[0].PerCluster = []v1beta1.AcceleratorClusterCapacityStatus{{Cluster: "member-a"}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newDemandFixture()
			if tt.mutate != nil {
				tt.mutate(&f)
			}
			got, err := (Resolver{Client: unitClient(t, f.runtimeFixture), OperatorNamespace: f.namespace}).ResolveDemand(t.Context(), f.service, nil, tt.root)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want %q", err, tt.wantErr)
			}
			if diff := cmp.Diff(true, got == nil); diff != "" {
				t.Fatalf("no partial demand (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveDemandReadFailures(t *testing.T) {
	for _, tt := range []struct {
		name    string
		root    bool
		read    int
		partial bool
	}{
		{name: "root read", root: true, read: 1},
		{name: "root recheck", root: true, read: 2},
		{name: "catalog read", read: 1},
		{name: "catalog recheck", read: 2},
		{name: "partial catalog", read: 1, partial: true},
		{name: "partial catalog recheck", read: 2, partial: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newDemandFixture()
			readErr := errors.New("capacity read failed")
			var fault fakeclient.Option
			switch {
			case tt.root:
				fault = fakeclient.FailingVerb(fakeclient.Get, tt.read, readErr).OnKind(&v1beta1.AcceleratorQuota{})
			case tt.partial:
				reads := 0
				fault = fakeclient.EditedRead(func(flavors *kueuev1beta2.ResourceFlavorList) {
					reads++
					if reads == tt.read {
						flavors.SetContinue("next-page")
					}
				})
			default:
				fault = fakeclient.FailingVerb(fakeclient.List, tt.read, readErr).OnKind(&kueuev1beta2.ResourceFlavorList{})
			}
			cl := unitClient(t, f.runtimeFixture, fault)
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).ResolveDemand(t.Context(), f.service, nil, f.root.Name)
			if tt.partial {
				if err == nil || !strings.Contains(err.Error(), "incomplete") {
					t.Fatalf("error = %v, want incomplete catalog", err)
				}
			} else if !errors.Is(err, readErr) {
				t.Fatalf("error = %v, want %v", err, readErr)
			}
			if diff := cmp.Diff(true, got == nil); diff != "" {
				t.Fatalf("no partial demand (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolvedDemandRequiresObservation(t *testing.T) {
	for _, tt := range []struct {
		name   string
		demand *ResolvedDemand
	}{
		{name: "nil"},
		{name: "empty", demand: &ResolvedDemand{}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := tt.demand.Check(t.Context()); err == nil {
				t.Fatal("unobserved demand was accepted")
			}
		})
	}
}

// Demand resolution checks whether its inputs have changed.

func updateDemandInput[T client.Object](t *testing.T, cl client.Client, object T, change func(T)) {
	t.Helper()
	if err := cl.Get(t.Context(), client.ObjectKeyFromObject(object), object); err != nil {
		t.Fatal(err)
	}
	change(object)
	if err := cl.Update(t.Context(), object); err != nil {
		t.Fatal(err)
	}
}

func refreshDemandReport(t *testing.T, f *demandFixture, cl client.Client) {
	t.Helper()
	var catalog kueuev1beta2.ResourceFlavorList
	if err := cl.List(t.Context(), &catalog); err != nil {
		t.Fatal(err)
	}
	f.flavors = nil
	for i := range catalog.Items {
		f.flavors = append(f.flavors, &catalog.Items[i])
	}
	updateDemandInput(t, cl, f.root, func(*v1beta1.AcceleratorQuota) { f.report() })
}

func TestResolvedDemandDependencyFences(t *testing.T) {
	for _, tt := range []struct {
		name            string
		mutate          func(*testing.T, *demandFixture, client.Client)
		wantInvalid     bool
		wantFingerprint bool
		wantFreshError  bool
	}{
		{name: "unchanged"},
		{name: "replica floor is not unit demand", mutate: func(_ *testing.T, f *demandFixture, _ client.Client) { f.service.Spec.Engine.MinReplicas = ptr.To(9) }},
		{name: "hardware observation changes", wantInvalid: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.root, func(root *v1beta1.AcceleratorQuota) { root.Status.Capacity[0].Allocatable = resource.MustParse("8") })
		}},
		{name: "quota changes", wantInvalid: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.root, func(root *v1beta1.AcceleratorQuota) {
				root.Spec.Budgets = []v1beta1.AcceleratorBudget{{ResourceName: unitGPU, ResourceFlavor: "gpu-a", Nominal: resource.MustParse("100")}}
			})
		}},
		{name: "report heartbeat changes", wantInvalid: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.root, func(root *v1beta1.AcceleratorQuota) {
				root.Status.Capacity[0].ObservedAt = ptr.To(metav1.NewTime(time.Unix(100, 0)))
			})
		}},
		{name: "root incarnation changes", wantInvalid: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			if err := cl.Delete(t.Context(), f.root); err != nil {
				t.Fatal(err)
			}
			f.root.UID, f.root.ResourceVersion = "replacement-root", ""
			if err := cl.Create(t.Context(), f.root); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "flavor metadata changes", wantInvalid: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.flavors[0], func(flavor *kueuev1beta2.ResourceFlavor) { flavor.Annotations = map[string]string{"note": "changed"} })
		}},
		{name: "flavor labels change without report refresh", wantInvalid: true, wantFreshError: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.flavors[0], func(flavor *kueuev1beta2.ResourceFlavor) { flavor.Spec.NodeLabels["zone"] = "east" })
		}},
		{name: "flavor labels and report change", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			updateDemandInput(t, cl, f.flavors[0], func(flavor *kueuev1beta2.ResourceFlavor) { flavor.Spec.NodeLabels["zone"] = "east" })
			refreshDemandReport(t, f, cl)
		}},
		{name: "unused flavor is replaced", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			flavor := f.flavors[1]
			if err := cl.Delete(t.Context(), flavor); err != nil {
				t.Fatal(err)
			}
			flavor.UID, flavor.ResourceVersion = "replacement-flavor", ""
			if err := cl.Create(t.Context(), flavor); err != nil {
				t.Fatal(err)
			}
			refreshDemandReport(t, f, cl)
		}},
		{name: "unused catalog member added", wantInvalid: true, wantFingerprint: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			flavor := &kueuev1beta2.ResourceFlavor{ObjectMeta: metav1.ObjectMeta{Name: "gpu-c", UID: "flavor-c"}, Spec: kueuev1beta2.ResourceFlavorSpec{NodeLabels: map[string]string{"hardware": "c"}}}
			if err := cl.Create(t.Context(), flavor); err != nil {
				t.Fatal(err)
			}
			refreshDemandReport(t, f, cl)
		}},
		{name: "root deleted", wantInvalid: true, wantFreshError: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			if err := cl.Delete(t.Context(), f.root); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "flavor deleted", wantInvalid: true, wantFreshError: true, mutate: func(t *testing.T, f *demandFixture, cl client.Client) {
			if err := cl.Delete(t.Context(), f.flavors[0]); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newDemandFixture()
			cl := unitClient(t, f.runtimeFixture)
			resolver := Resolver{Client: cl, OperatorNamespace: f.namespace}
			original, err := resolver.ResolveDemand(t.Context(), f.service, nil, f.root.Name)
			if err != nil {
				t.Fatal(err)
			}
			if tt.mutate != nil {
				tt.mutate(t, &f, cl)
			}
			if diff := cmp.Diff(tt.wantInvalid, original.Check(t.Context()) != nil); diff != "" {
				t.Fatalf("invalidated observation (-want +got):\n%s", diff)
			}
			fresh, err := resolver.ResolveDemand(t.Context(), f.service, nil, f.root.Name)
			if diff := cmp.Diff(tt.wantFreshError, err != nil); diff != "" {
				t.Fatalf("fresh resolution error (-want +got):\n%s\nerror: %v", diff, err)
			}
			if tt.wantFreshError {
				if diff := cmp.Diff(true, fresh == nil); diff != "" {
					t.Fatalf("partial demand (-want +got):\n%s", diff)
				}
				return
			}
			if diff := cmp.Diff(tt.wantFingerprint, original.Demand.Fingerprint != fresh.Demand.Fingerprint); diff != "" {
				t.Fatalf("changed demand fingerprint (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveDemandRejectsConcurrentChanges(t *testing.T) {
	for _, target := range []string{"root", "flavor"} {
		t.Run(target, func(t *testing.T) {
			f := newDemandFixture()
			changed := false
			cl := unitClient(t, f.runtimeFixture, fakeclient.WithInterceptors(interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if err := cl.List(ctx, list, opts...); err != nil {
					return err
				}
				if _, ok := list.(*kueuev1beta2.ResourceFlavorList); ok && !changed {
					changed = true
					if target == "root" {
						updateDemandInput(t, cl, f.root, func(root *v1beta1.AcceleratorQuota) { root.Status.Capacity[0].Allocatable = resource.MustParse("8") })
					} else {
						updateDemandInput(t, cl, f.flavors[0], func(flavor *kueuev1beta2.ResourceFlavor) { flavor.Spec.NodeLabels["zone"] = "east" })
					}
				}
				return nil
			}}))
			got, err := (Resolver{Client: cl, OperatorNamespace: f.namespace}).ResolveDemand(t.Context(), f.service, nil, f.root.Name)
			if err == nil {
				t.Fatal("changed observation was accepted")
			}
			if diff := cmp.Diff(true, got == nil); diff != "" {
				t.Fatalf("partial demand (-want +got):\n%s", diff)
			}
		})
	}
}
