package capacity

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	quotacapacity "sigs.k8s.io/ome/pkg/quota/capacity"
)

func flavorCatalog() []quotacapacity.Flavor {
	return []quotacapacity.Flavor{
		{Name: "gpu-a", UID: "a-uid", NodeLabels: map[string]string{"hardware": "a"}},
		{Name: "gpu-b", UID: "b-uid", NodeLabels: map[string]string{"hardware": "b"}},
	}
}

func flavorReports(flavors []quotacapacity.Flavor) []v1beta1.AcceleratorCapacityStatus {
	resources := []string{demandGPU, demandTPU}
	hash := quotacapacity.MappingFingerprint(resources, flavors)
	var reports []v1beta1.AcceleratorCapacityStatus
	for _, name := range resources {
		for _, flavor := range flavors {
			reports = append(reports, v1beta1.AcceleratorCapacityStatus{ResourceName: name, ResourceFlavor: flavor.Name,
				Attribution: &v1beta1.AcceleratorCapacityAttribution{FlavorUID: flavor.UID, NodeLabels: flavor.NodeLabels, FlavorSetHash: hash, Complete: true}})
		}
	}
	return reports
}

func flavorUnit(t *testing.T, spec ReplicaUnit) UnitDemand {
	t.Helper()
	unit, err := MeasureUnit(spec, []string{demandGPU, demandTPU})
	if err != nil {
		t.Fatal(err)
	}
	return unit
}

func requiredHardware(values ...string) *corev1.Affinity {
	return &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
		NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "hardware", Operator: corev1.NodeSelectorOpIn, Values: values}}}},
	}}}
}

func TestAttributeUnit(t *testing.T) {
	type pool struct{ Resource, Flavor, Quantity string }
	for _, tt := range []struct {
		name    string
		mutate  func(*ReplicaUnit, *[]quotacapacity.Flavor)
		want    []pool
		wantErr string
	}{
		{name: "explicit hardware", want: []pool{{demandGPU, "gpu-a", "2"}}},
		{name: "model readiness is a scheduling constraint", want: []pool{{demandGPU, "gpu-a", "2"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector["models.example.com/ready"] = "true"
		}},
		{name: "shared engine and decoder pool", want: []pool{{demandGPU, "gpu-a", "6"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Decoder = []PodSet{demandSet("primary", 1, gpuContainer("runner", "4"))}
			u.Decoder[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
		}},
		{name: "workers contribute once", want: []pool{{demandGPU, "gpu-a", "14"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine = append(u.Engine, demandSet("workers", 4, gpuContainer("runner", "3")))
			u.Engine[1].Spec.NodeSelector = map[string]string{"hardware": "a"}
		}},
		{name: "distinct component pools", want: []pool{{demandGPU, "gpu-a", "2"}, {demandGPU, "gpu-b", "4"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Decoder = []PodSet{demandSet("primary", 1, gpuContainer("runner", "4"))}
			u.Decoder[0].Spec.NodeSelector = map[string]string{"hardware": "b"}
		}},
		{name: "resource units remain separate", want: []pool{{demandGPU, "gpu-a", "2"}, {demandTPU, "gpu-a", "4"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.Containers = []corev1.Container{demandContainer("runner", map[string]string{demandGPU: "2", demandTPU: "4"})}
		}},
		{name: "cpu-only component needs no pool", want: []pool{{demandGPU, "gpu-a", "2"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Decoder = []PodSet{demandSet("primary", 1, demandContainer("runner", nil))}
		}},
		{name: "required affinity selects flavor", want: []pool{{demandGPU, "gpu-a", "2"}}, mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector = nil
			u.Engine[0].Spec.Affinity = requiredHardware("a")
		}},
		{name: "catch-all remains ambiguous", wantErr: "multiple", mutate: func(_ *ReplicaUnit, f *[]quotacapacity.Flavor) {
			*f = append(*f, quotacapacity.Flavor{Name: "specific", UID: "specific-uid", NodeLabels: map[string]string{"hardware": "a", "zone": "one"}})
		}},
		{name: "specific label resolves nested pool", want: []pool{{demandGPU, "specific", "2"}}, mutate: func(u *ReplicaUnit, f *[]quotacapacity.Flavor) {
			*f = append(*f, quotacapacity.Flavor{Name: "specific", UID: "specific-uid", NodeLabels: map[string]string{"hardware": "a", "zone": "one"}})
			u.Engine[0].Spec.NodeSelector["zone"] = "one"
		}},
		{name: "unselected flavors", wantErr: "multiple", mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector = nil
		}},
		{name: "affinity alternatives", wantErr: "multiple", mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector = nil
			u.Engine[0].Spec.Affinity = requiredHardware("a", "b")
		}},
		{name: "no compatible flavor", wantErr: "no compatible", mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector["hardware"] = "missing"
		}},
		{name: "preferred affinity does not select hardware", wantErr: "multiple", mutate: func(u *ReplicaUnit, _ *[]quotacapacity.Flavor) {
			u.Engine[0].Spec.NodeSelector = nil
			u.Engine[0].Spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{Weight: 1, Preference: requiredHardware("a").NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0]}}}}
		}},
		{name: "sole catch-all flavor", want: []pool{{demandGPU, "all", "2"}}, mutate: func(_ *ReplicaUnit, f *[]quotacapacity.Flavor) {
			*f = []quotacapacity.Flavor{{Name: "all", UID: "all-uid"}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec, flavors := demandUnit(), flavorCatalog()
			spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
			if tt.mutate != nil {
				tt.mutate(&spec, &flavors)
			}
			unit, reports := flavorUnit(t, spec), flavorReports(flavors)
			before := demandJSON(t, []any{unit, flavors, reports})
			got, err := AttributeUnit(unit, flavors, reports)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				if diff := cmp.Diff(Demand{}, got); diff != "" {
					t.Fatalf("partial demand (-want +got):\n%s", diff)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var actual []pool
			for _, p := range got.Pools {
				actual = append(actual, pool{p.ResourceName, p.ResourceFlavor, p.Quantity.String()})
			}
			if diff := cmp.Diff(tt.want, actual); diff != "" {
				t.Fatalf("pools (-want +got):\n%s", diff)
			}
			if got.Fingerprint == "" {
				t.Fatal("missing fingerprint")
			}
			for i := range got.Pools {
				if got.Pools[i].NodeLabels == nil {
					got.Pools[i].NodeLabels = map[string]string{}
				}
				got.Pools[i].NodeLabels["unrelated"] = "changed"
				got.Pools[i].Quantity.Set(0)
			}
			if diff := cmp.Diff(before, demandJSON(t, []any{unit, flavors, reports})); diff != "" {
				t.Fatalf("input mutation (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAttributeUnitRejectsUnverifiedInputs(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mutate  func(*UnitDemand, *[]quotacapacity.Flavor, *[]v1beta1.AcceleratorCapacityStatus)
		wantErr string
	}{
		{name: "missing unit", wantErr: "measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			*u = UnitDemand{}
		}},
		{name: "empty fingerprint with pods", wantErr: "measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Fingerprint = ""
		}},
		{name: "no pods with fingerprint", wantErr: "measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods = nil
		}},
		{name: "negative primary units", wantErr: "measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.PrimaryUnits = -1
		}},
		{name: "broken catalog reports before broken pod", wantErr: "catalog is empty", mutate: func(u *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Spec = nil
			*f = nil
		}},
		{name: "missing unit reports before broken catalog", wantErr: "measured", mutate: func(u *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			*u = UnitDemand{}
			*f = nil
		}},
		{name: "first invalid pod set reports first", wantErr: `invalid measured pod set "engine/zero-a"`, mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods = append(u.Pods, u.Pods[0])
			u.Pods[0].Name, u.Pods[0].Count = "zero-a", 0
			u.Pods[1].Name, u.Pods[1].Count = "zero-b", 0
		}},
		{name: "missing catalog", wantErr: "catalog is empty", mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			*f = nil
		}},
		{name: "unidentified flavor", wantErr: "identity", mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			(*f)[0].UID = ""
		}},
		{name: "duplicate flavor", wantErr: "duplicate hardware", mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			*f = append(*f, (*f)[0])
		}},
		{name: "empty label value", wantErr: "label presence", mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			(*f)[0].NodeLabels["hardware"] = ""
		}},
		{name: "missing reports", wantErr: "no identified", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			*r = nil
		}},
		{name: "duplicate report", wantErr: "duplicate capacity", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			*r = append(*r, (*r)[0])
		}},
		{name: "unattributed row", wantErr: "incomplete or changed", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].Attribution = nil
		}},
		{name: "changed catalog", wantErr: "unverified local", mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			(*f)[0].UID = "replacement"
		}},
		{name: "unknown report flavor", wantErr: "unverified local", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].ResourceFlavor = "unknown"
		}},
		{name: "fleet row", wantErr: "unverified local", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].PerCluster = []v1beta1.AcceleratorClusterCapacityStatus{{Cluster: "member-a"}}
		}},
		{name: "missing matrix row", wantErr: "incomplete or changed", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			*r = (*r)[1:]
		}},
		{name: "stale mapping hash", wantErr: "incomplete or changed", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].Attribution.FlavorSetHash = "old"
		}},
		{name: "incomplete resource attribution", wantErr: "complete hardware", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].Attribution.Complete = false
		}},
		{name: "nil template", wantErr: "invalid measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Spec = nil
		}},
		{name: "unnamed measured pod set", wantErr: "invalid measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Name = ""
		}},
		{name: "zero measured pod count", wantErr: "invalid measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Count = 0
		}},
		{name: "duplicate pod set", wantErr: "invalid measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods = append(u.Pods, u.Pods[0])
		}},
		{name: "pod set without accelerators shares a name with a later set", wantErr: `invalid measured pod set "engine/primary"`, mutate: func(unit *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			first := unit.Pods[0]
			first.Spec = &corev1.PodSpec{Containers: []corev1.Container{demandContainer("helper", map[string]string{"cpu": "1"})}}
			first.Requests = nil
			unit.Pods = append([]PodDemand{first}, unit.Pods...)
		}},
		{name: "invalid component", wantErr: "invalid measured", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Component = v1beta1.RouterComponent
		}},
		{name: "no accelerator demand", wantErr: "no accelerator pools", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Requests = nil
		}},
		{name: "fractional demand", wantErr: "invalid accelerator", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Requests[demandGPU] = resource.MustParse("1.5")
		}},
		{name: "missing resource in report", wantErr: "complete hardware", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Requests = corev1.ResourceList{"example.com/other": resource.MustParse("2")}
		}},
		{name: "combined overflow", wantErr: "combined demand", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			p := u.Pods[0]
			p.Name = "workers"
			p.Requests = corev1.ResourceList{demandGPU: *resource.NewQuantity(math.MaxInt64, resource.DecimalSI)}
			u.Pods = append(u.Pods, p)
		}},
		{name: "invalid affinity", wantErr: "Unsupported value", mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Pods[0].Spec.Affinity = requiredHardware("a")
			u.Pods[0].Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions[0].Operator = "Unknown"
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := demandUnit()
			spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
			unit, flavors := flavorUnit(t, spec), flavorCatalog()
			reports := flavorReports(flavors)
			tt.mutate(&unit, &flavors, &reports)
			got, err := AttributeUnit(unit, flavors, reports)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want %q", err, tt.wantErr)
			}
			if diff := cmp.Diff(Demand{}, got); diff != "" {
				t.Fatalf("partial result (-want +got):\n%s", diff)
			}
		})
	}
}

func TestAttributedDemandFingerprint(t *testing.T) {
	for _, tt := range []struct {
		name    string
		mutate  func(*UnitDemand, *[]quotacapacity.Flavor, *[]v1beta1.AcceleratorCapacityStatus)
		changed bool
	}{
		{name: "ordering", mutate: func(u *UnitDemand, f *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			slices.Reverse(u.Pods)
			slices.Reverse(*f)
			slices.Reverse(*r)
		}},
		{name: "hardware amount", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*r)[0].Allocatable = resource.MustParse("100")
		}},
		{name: "historical unmapped pool", mutate: func(_ *UnitDemand, _ *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			*r = append(*r, v1beta1.AcceleratorCapacityStatus{ResourceName: demandGPU, ResourceFlavor: "retired"})
		}},
		{name: "rendered inputs", changed: true, mutate: func(u *UnitDemand, _ *[]quotacapacity.Flavor, _ *[]v1beta1.AcceleratorCapacityStatus) {
			u.Fingerprint = "changed"
		}},
		{name: "other flavor identity", changed: true, mutate: func(_ *UnitDemand, f *[]quotacapacity.Flavor, r *[]v1beta1.AcceleratorCapacityStatus) {
			(*f)[1].UID = "new"
			*r = flavorReports(*f)
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := demandUnit()
			spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
			unit, flavors := flavorUnit(t, spec), flavorCatalog()
			reports := flavorReports(flavors)
			before, err := AttributeUnit(unit, flavors, reports)
			if err != nil {
				t.Fatal(err)
			}
			tt.mutate(&unit, &flavors, &reports)
			after, err := AttributeUnit(unit, flavors, reports)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(tt.changed, before.Fingerprint != after.Fingerprint); diff != "" {
				t.Fatalf("fingerprint changed (-want +got):\n%s", diff)
			}
		})
	}
}

// engineOnlyDemandFingerprint pins the attributed demand contract digest of
// the engine-only fixture on the verified catalog.
const engineOnlyDemandFingerprint = "24e5901a3d6c074b25d6d8942d3fb1557625b847e4467db8f1e7cca49b194f55"

func TestAttributedDemandFingerprintIsStable(t *testing.T) {
	spec := demandUnit()
	spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
	flavors := flavorCatalog()
	got, err := AttributeUnit(flavorUnit(t, spec), flavors, flavorReports(flavors))
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(engineOnlyDemandFingerprint, got.Fingerprint); diff != "" {
		t.Fatalf("engine-only demand fingerprint (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(int64(1), got.PrimaryUnits); diff != "" {
		t.Fatalf("engine-only primary units (-want +got):\n%s", diff)
	}
}

func TestAttributeUnitDefaultsPrimaryUnits(t *testing.T) {
	spec := demandUnit()
	spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
	unit := flavorUnit(t, spec)
	unit.PrimaryUnits = 0
	flavors := flavorCatalog()
	got, err := AttributeUnit(unit, flavors, flavorReports(flavors))
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(int64(1), got.PrimaryUnits); diff != "" {
		t.Fatalf("primary units (-want +got):\n%s", diff)
	}
	if len(got.Pools) != 1 || got.Pools[0].Quantity.Cmp(resource.MustParse("2")) != 0 {
		t.Fatalf("pools = %+v, want one pool of 2", got.Pools)
	}
}

func TestAttributeUnitCarriesPrimaryUnits(t *testing.T) {
	spec := demandUnit()
	spec.Engine[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
	spec.Decoder = []PodSet{demandSet("primary", 1, gpuContainer("runner", "4"))}
	spec.Decoder[0].Spec.NodeSelector = map[string]string{"hardware": "a"}
	spec.Units = map[v1beta1.ComponentType]int64{v1beta1.EngineComponent: 3, v1beta1.DecoderComponent: 2}
	flavors := flavorCatalog()
	got, err := AttributeUnit(flavorUnit(t, spec), flavors, flavorReports(flavors))
	if err != nil {
		t.Fatal(err)
	}
	if diff := cmp.Diff(int64(3), got.PrimaryUnits); diff != "" {
		t.Fatalf("primary units (-want +got):\n%s", diff)
	}
	if len(got.Pools) != 1 || got.Pools[0].Quantity.Cmp(resource.MustParse("14")) != 0 {
		t.Fatalf("ratio unit pools = %+v, want one pool of 14", got.Pools)
	}
}

// Hardware selectors choose eligible resource flavors.

func TestHardwareSelector(t *testing.T) {
	term := func(key string, operator corev1.NodeSelectorOperator, values ...string) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: key, Operator: operator, Values: values}}}
	}
	nodes := []corev1.Node{
		{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{"hardware": "a", "generation": "3", "zone": "east"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{"hardware": "b", "generation": "6"}}},
		{ObjectMeta: metav1.ObjectMeta{Name: "node-c", Labels: map[string]string{"hardware": "c", "generation": "10", "zone": "west"}}},
	}
	for _, tt := range []struct {
		name     string
		selector map[string]string
		terms    []corev1.NodeSelectorTerm
		want     []string
		wantErr  string
	}{
		{name: "no required hardware constraint", want: []string{"node-a", "node-b", "node-c"}},
		{name: "node selector", selector: map[string]string{"hardware": "a"}, want: []string{"node-a"}},
		{name: "outside catalog labels", selector: map[string]string{"model-ready": "true"}, want: []string{"node-a", "node-b", "node-c"}},
		{name: "in", terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn, "a", "b")}, want: []string{"node-a", "node-b"}},
		{name: "not in", terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpNotIn, "a")}, want: []string{"node-b", "node-c"}},
		{name: "exists", terms: []corev1.NodeSelectorTerm{term("zone", corev1.NodeSelectorOpExists)}, want: []string{"node-a", "node-c"}},
		{name: "does not exist", terms: []corev1.NodeSelectorTerm{term("zone", corev1.NodeSelectorOpDoesNotExist)}, want: []string{"node-b"}},
		{name: "greater than", terms: []corev1.NodeSelectorTerm{term("generation", corev1.NodeSelectorOpGt, "5")}, want: []string{"node-b", "node-c"}},
		{name: "less than", terms: []corev1.NodeSelectorTerm{term("generation", corev1.NodeSelectorOpLt, "6")}, want: []string{"node-a"}},
		{name: "or terms", terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn, "a"), term("zone", corev1.NodeSelectorOpIn, "west")}, want: []string{"node-a", "node-c"}},
		{name: "selector and affinity intersect", selector: map[string]string{"hardware": "a"}, terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn, "b")}},
		{name: "outside expression keeps hardware restriction", terms: []corev1.NodeSelectorTerm{{MatchExpressions: []corev1.NodeSelectorRequirement{
			{Key: "hardware", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}},
			{Key: "model-ready", Operator: corev1.NodeSelectorOpIn, Values: []string{"true"}},
		}}}, want: []string{"node-a"}},
		{name: "outside or term permits every flavor", terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn, "a"), term("model-ready", corev1.NodeSelectorOpExists)}, want: []string{"node-a", "node-b", "node-c"}},
		{name: "outside or term keeps node selector", selector: map[string]string{"hardware": "b"}, terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn, "a"), term("model-ready", corev1.NodeSelectorOpExists)}, want: []string{"node-b"}},
		{name: "field constraints require scheduler checks", terms: []corev1.NodeSelectorTerm{{MatchFields: []corev1.NodeSelectorRequirement{{Key: "metadata.name", Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"}}}}}, want: []string{"node-a", "node-b", "node-c"}},
		{name: "invalid hardware operator", terms: []corev1.NodeSelectorTerm{term("hardware", "Unknown", "a")}, wantErr: "Unsupported value"},
		{name: "invalid hardware values", terms: []corev1.NodeSelectorTerm{term("hardware", corev1.NodeSelectorOpIn)}, wantErr: "values set can't be empty"},
		{name: "invalid numeric value", terms: []corev1.NodeSelectorTerm{term("generation", corev1.NodeSelectorOpGt, "bad")}, wantErr: "integer"},
		{name: "irrelevant expressions are scheduler inputs", terms: []corev1.NodeSelectorTerm{term("model-ready", "Unknown")}, want: []string{"node-a", "node-b", "node-c"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			spec := &corev1.PodSpec{NodeSelector: tt.selector}
			if tt.terms != nil {
				spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: tt.terms}}}
			}
			before := spec.DeepCopy()
			selector, err := hardwareSelector(spec, sets.New("hardware", "generation", "zone"))
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			var matches []string
			for i := range nodes {
				match, err := selector.Match(&nodes[i])
				if err != nil {
					t.Fatal(err)
				}
				if match {
					matches = append(matches, nodes[i].Name)
				}
			}
			if diff := cmp.Diff(tt.want, matches); diff != "" {
				t.Fatalf("hardware matches (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, spec); diff != "" {
				t.Fatalf("pod mutation (-want +got):\n%s", diff)
			}
		})
	}
}
