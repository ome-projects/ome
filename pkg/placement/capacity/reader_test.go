package capacity

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

var sampleTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

func mapping() *v1beta1.AcceleratorCapacityAttribution {
	return &v1beta1.AcceleratorCapacityAttribution{FlavorUID: "flavor-a", FlavorSetHash: "mapping-a", Complete: true, NodeLabels: map[string]string{"accelerator": "gpu-a"}}
}

type fixture struct {
	root     *v1beta1.AcceleratorQuota
	clusters []v1beta1.WorkloadCluster
	demands  map[string]Demand
}

func inputs() fixture {
	return fixture{
		root: &v1beta1.AcceleratorQuota{
			ObjectMeta: metav1.ObjectMeta{Name: "root", UID: "fleet-root"},
			Spec:       v1beta1.AcceleratorQuotaSpec{Role: v1beta1.AcceleratorQuotaRoleCohort},
			Status: v1beta1.AcceleratorQuotaStatus{Capacity: []v1beta1.AcceleratorCapacityStatus{{
				ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a",
				PerCluster: []v1beta1.AcceleratorClusterCapacityStatus{{
					Cluster: "member-a", ClusterUID: "registration-a", ReportUID: "member-root", ReportResourceVersion: "10", ReportAvailable: true,
					Allocatable: resource.MustParse("96"), ObservedAt: &metav1.Time{Time: sampleTime}, Attribution: mapping(),
				}},
			}}},
		},
		clusters: []v1beta1.WorkloadCluster{{ObjectMeta: metav1.ObjectMeta{Name: "member-a", UID: "registration-a"}}},
		demands:  map[string]Demand{"member-a": {Fingerprint: "demand-a", Pools: []Pool{{ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a", Quantity: resource.MustParse("8"), FlavorUID: "flavor-a", FlavorSetHash: "mapping-a", NodeLabels: map[string]string{"accelerator": "gpu-a"}}}}},
	}
}

func read(t *testing.T, f fixture) (map[string]Sample, error) {
	t.Helper()
	cl := fakeclient.New(t, fakeclient.WithObjects(f.root.DeepCopy()))
	return (Reader{Client: cl, RootName: "root", MaxAge: time.Minute}).Read(context.Background(), f.clusters, f.demands, sampleTime.Add(time.Second))
}

func row(f *fixture) *v1beta1.AcceleratorClusterCapacityStatus {
	return &f.root.Status.Capacity[0].PerCluster[0]
}
func pool(f *fixture) *Pool { return &f.demands["member-a"].Pools[0] }

func TestReadNominalCapacity(t *testing.T) {
	for _, tt := range []struct {
		name            string
		mutate          func(*fixture)
		wantWeight      int64
		wantDemand      int64
		wantAllocatable int64
	}{
		{name: "nominal whole replicas", wantWeight: 12, wantDemand: 8, wantAllocatable: 96},
		{name: "whole replica truncation", wantWeight: 11, wantDemand: 8, wantAllocatable: 95, mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("95") }},
		{name: "explicit zero", wantDemand: 8, mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("0") }},
		{name: "smaller pool than one replica", wantDemand: 8, wantAllocatable: 4, mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("4") }},
		{name: "engine and decoder share one pool", wantWeight: 6, wantDemand: 16, wantAllocatable: 96, mutate: func(f *fixture) {
			d := f.demands["member-a"]
			d.Pools = append(d.Pools, d.Pools[0])
			f.demands["member-a"] = d
		}},
		{name: "high water and aggregate totals do not affect weight", wantWeight: 12, wantDemand: 8, wantAllocatable: 96, mutate: func(f *fixture) {
			row(f).HighWaterMark = resource.MustParse("1000")
			f.root.Status.Capacity[0].Allocatable = resource.MustParse("5000")
			f.root.Status.Capacity[0].HighWaterMark = resource.MustParse("10000")
			f.root.Status.Budgets = []v1beta1.AcceleratorBudgetStatus{{Nominal: resource.MustParse("1"), Admitted: resource.MustParse("100"), Reserved: resource.MustParse("200")}}
		}},
		{name: "decimal quantity storage", wantWeight: 12, wantDemand: 8, wantAllocatable: 96, mutate: func(f *fixture) { row(f).Allocatable.ToDec(); pool(f).Quantity.ToDec() }},
		{name: "ratio unit counts primary replicas", wantWeight: 57, wantDemand: 5, wantAllocatable: 288, mutate: func(f *fixture) {
			d := f.demands["member-a"]
			d.PrimaryUnits = 3
			d.Pools[0].Quantity = resource.MustParse("5")
			f.demands["member-a"] = d
		}},
		{name: "single primary unit keeps raw evidence", wantWeight: 12, wantDemand: 8, wantAllocatable: 96, mutate: func(f *fixture) {
			d := f.demands["member-a"]
			d.PrimaryUnits = 1
			f.demands["member-a"] = d
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := inputs()
			if tt.mutate != nil {
				tt.mutate(&f)
			}
			before := f.root.DeepCopy()
			beforeDemand, err := json.Marshal(f.demands)
			if err != nil {
				t.Fatal(err)
			}
			got, err := read(t, f)
			if err != nil {
				t.Fatal(err)
			}
			want := map[string]Sample{"member-a": {ClusterUID: "registration-a", DemandFingerprint: "demand-a", Weight: tt.wantWeight, Pools: []Evidence{{
				ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a", Demand: tt.wantDemand, Allocatable: tt.wantAllocatable,
				ObservedAt: metav1.NewTime(sampleTime), ReportUID: "member-root", ReportResourceVersion: "10", Attribution: *mapping(),
			}}}}
			if diff := cmp.Diff(want, got); diff != "" {
				t.Fatalf("samples (-want +got):\n%s", diff)
			}
			got["member-a"].Pools[0].Attribution.NodeLabels["accelerator"] = "changed"
			afterDemand, err := json.Marshal(f.demands)
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(string(beforeDemand), string(afterDemand)); diff != "" {
				t.Fatalf("demand mutation (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(before, f.root, cmp.Comparer(func(a, b resource.Quantity) bool { return a.Cmp(b) == 0 })); diff != "" {
				t.Fatalf("input mutation (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadRejectsUnknownCapacity(t *testing.T) {
	for _, tt := range []struct {
		name      string
		mutate    func(*fixture)
		wantError string
	}{
		{name: "absent report", wantError: "report is missing", mutate: func(f *fixture) { f.root.Status.Capacity = nil }},
		{name: "recreated cluster", wantError: "report is missing", mutate: func(f *fixture) { row(f).ClusterUID = "old-registration" }},
		{name: "unavailable report", wantError: "report is missing", mutate: func(f *fixture) { row(f).ReportAvailable = false }},
		{name: "source UID missing", wantError: "report is missing", mutate: func(f *fixture) { row(f).ReportUID = "" }},
		{name: "source version missing", wantError: "report is missing", mutate: func(f *fixture) { row(f).ReportResourceVersion = "" }},
		{name: "timestamp missing", wantError: "fresh observation", mutate: func(f *fixture) { row(f).ObservedAt = nil }},
		{name: "timestamp at expiry boundary", wantError: "fresh observation", mutate: func(f *fixture) { row(f).ObservedAt = &metav1.Time{Time: sampleTime.Add(time.Second - time.Minute)} }},
		{name: "future timestamp", wantError: "fresh observation", mutate: func(f *fixture) { row(f).ObservedAt = &metav1.Time{Time: sampleTime.Add(2 * time.Second)} }},
		{name: "mapping missing", wantError: "mapping is unverified", mutate: func(f *fixture) { row(f).Attribution = nil }},
		{name: "mapping incomplete", wantError: "mapping is unverified", mutate: func(f *fixture) { row(f).Attribution.Complete = false }},
		{name: "flavor recreated", wantError: "mapping is unverified", mutate: func(f *fixture) { row(f).Attribution.FlavorUID = "old-flavor" }},
		{name: "mapping changed", wantError: "mapping is unverified", mutate: func(f *fixture) { row(f).Attribution.FlavorSetHash = "old-mapping" }},
		{name: "selector changed", wantError: "mapping is unverified", mutate: func(f *fixture) { row(f).Attribution.NodeLabels["accelerator"] = "gpu-b" }},
		{name: "negative allocatable", wantError: "allocatable", mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("-1") }},
		{name: "fractional allocatable", wantError: "allocatable", mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("500m") }},
		{name: "allocatable overflow", wantError: "allocatable", mutate: func(f *fixture) { row(f).Allocatable = resource.MustParse("9223372036854775808") }},
		{name: "demand missing", wantError: "resolved accelerator demand", mutate: func(f *fixture) { f.demands = nil }},
		{name: "fingerprint missing", wantError: "resolved accelerator demand", mutate: func(f *fixture) { d := f.demands["member-a"]; d.Fingerprint = ""; f.demands["member-a"] = d }},
		{name: "pools missing", wantError: "resolved accelerator demand", mutate: func(f *fixture) { d := f.demands["member-a"]; d.Pools = nil; f.demands["member-a"] = d }},
		{name: "resource missing", wantError: "mapping fingerprint", mutate: func(f *fixture) { pool(f).ResourceName = "" }},
		{name: "flavor name missing", wantError: "mapping fingerprint", mutate: func(f *fixture) { pool(f).ResourceFlavor = "" }},
		{name: "flavor UID missing", wantError: "mapping fingerprint", mutate: func(f *fixture) { pool(f).FlavorUID = "" }},
		{name: "flavor set missing", wantError: "mapping fingerprint", mutate: func(f *fixture) { pool(f).FlavorSetHash = "" }},
		{name: "zero demand", wantError: "positive whole units", mutate: func(f *fixture) { pool(f).Quantity = resource.MustParse("0") }},
		{name: "fractional demand", wantError: "positive whole units", mutate: func(f *fixture) { pool(f).Quantity = resource.MustParse("500m") }},
		{name: "demand overflow", wantError: "positive whole units", mutate: func(f *fixture) { pool(f).Quantity = resource.MustParse("9223372036854775808") }},
		{name: "conflicting component mappings", wantError: "components disagree", mutate: func(f *fixture) {
			d := f.demands["member-a"]
			other := d.Pools[0]
			other.FlavorUID = "different-flavor"
			d.Pools = append(d.Pools, other)
			f.demands["member-a"] = d
		}},
		{name: "combined demand overflow", wantError: "combined demand", mutate: func(f *fixture) {
			d := f.demands["member-a"]
			other := d.Pools[0]
			other.Quantity = *resource.NewQuantity(math.MaxInt64, resource.DecimalSI)
			d.Pools = append(d.Pools, other)
			f.demands["member-a"] = d
		}},
		{name: "duplicate report", wantError: "duplicate report", mutate: func(f *fixture) {
			f.root.Status.Capacity = append(f.root.Status.Capacity, *f.root.Status.Capacity[0].DeepCopy())
		}},
		{name: "duplicate registration", wantError: "duplicate matched registration", mutate: func(f *fixture) { f.clusters = append(f.clusters, f.clusters[0]) }},
		{name: "missing member after usable member", wantError: "report is missing", mutate: func(f *fixture) {
			w := f.clusters[0]
			w.Name = "member-b"
			w.UID = "registration-b"
			f.clusters = append(f.clusters, w)
			f.demands["member-b"] = f.demands["member-a"]
		}},
		{name: "registry UID missing", wantError: "identified live registration", mutate: func(f *fixture) { f.clusters[0].UID = "" }},
		{name: "registry name missing", wantError: "identified live registration", mutate: func(f *fixture) { f.clusters[0].Name = "" }},
		{name: "registry terminating", wantError: "identified live registration", mutate: func(f *fixture) { f.clusters[0].DeletionTimestamp = &metav1.Time{Time: sampleTime} }},
		{name: "unidentified root", wantError: "identified live root", mutate: func(f *fixture) { f.root.UID = "" }},
		{name: "root terminating", wantError: "identified live root", mutate: func(f *fixture) {
			f.root.DeletionTimestamp = &metav1.Time{Time: sampleTime}
			f.root.Finalizers = []string{"example.com/cleanup"}
		}},
		{name: "root parented", wantError: "identified live root", mutate: func(f *fixture) { f.root.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: "parent"} }},
		{name: "root is a leaf", wantError: "identified live root", mutate: func(f *fixture) { f.root.Spec.Role = v1beta1.AcceleratorQuotaRoleClusterQueue }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := inputs()
			tt.mutate(&f)
			got, err := read(t, f)
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("Read() error = %v, want containing %q", err, tt.wantError)
			}
			if diff := cmp.Diff(map[string]Sample(nil), got); diff != "" {
				t.Fatalf("partial results escaped (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReadUsesBottleneckAndCoherentReports(t *testing.T) {
	for _, tt := range []struct {
		name           string
		secondResource string
		secondFlavor   string
		secondQuantity string
		secondCapacity string
		secondVersion  string
		secondHash     string
		wantWeight     int64
		wantError      bool
	}{
		{name: "different accelerator resources", secondResource: "google.com/tpu", secondFlavor: "tpu-a", secondQuantity: "4", secondCapacity: "10", secondVersion: "10", wantWeight: 2},
		{name: "different flavors of one resource", secondResource: "nvidia.com/gpu", secondFlavor: "gpu-b", secondQuantity: "16", secondCapacity: "20", secondVersion: "10", wantWeight: 1},
		{name: "mixed attribution mappings", secondResource: "nvidia.com/gpu", secondFlavor: "gpu-b", secondQuantity: "16", secondCapacity: "20", secondVersion: "10", secondHash: "another-mapping", wantError: true},
		{name: "mixed source versions", secondResource: "nvidia.com/gpu", secondFlavor: "gpu-b", secondQuantity: "16", secondCapacity: "20", secondVersion: "11", wantError: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := inputs()
			other := *pool(&f)
			other.ResourceName, other.ResourceFlavor, other.Quantity = tt.secondResource, tt.secondFlavor, resource.MustParse(tt.secondQuantity)
			other.FlavorUID = "flavor-b"
			if tt.secondHash != "" {
				other.FlavorSetHash = tt.secondHash
			}
			d := f.demands["member-a"]
			d.Pools = append(d.Pools, other)
			f.demands["member-a"] = d
			cell := *f.root.Status.Capacity[0].DeepCopy()
			cell.ResourceName, cell.ResourceFlavor = tt.secondResource, tt.secondFlavor
			cell.PerCluster[0].Allocatable = resource.MustParse(tt.secondCapacity)
			cell.PerCluster[0].ReportResourceVersion = tt.secondVersion
			cell.PerCluster[0].Attribution.FlavorUID = other.FlavorUID
			cell.PerCluster[0].Attribution.FlavorSetHash = other.FlavorSetHash
			f.root.Status.Capacity = append(f.root.Status.Capacity, cell)
			got, err := read(t, f)
			if diff := cmp.Diff(tt.wantError, err != nil); diff != "" {
				t.Fatalf("error presence (-want +got):\n%s; error: %v", diff, err)
			}
			if err != nil {
				return
			}
			if diff := cmp.Diff(tt.wantWeight, got["member-a"].Weight); diff != "" {
				t.Fatalf("bottleneck (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(2, len(got["member-a"].Pools)); diff != "" {
				t.Fatalf("pool evidence (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReaderConfiguration(t *testing.T) {
	for _, tt := range []struct {
		name      string
		configure func(*Reader, *time.Time)
		wantError string
	}{
		{name: "empty match needs no report"},
		{name: "missing client", wantError: "requires a client", configure: func(r *Reader, _ *time.Time) { r.Client = nil }},
		{name: "missing root name", wantError: "requires a client", configure: func(r *Reader, _ *time.Time) { r.RootName = "" }},
		{name: "missing freshness policy", wantError: "positive maximum age", configure: func(r *Reader, _ *time.Time) { r.MaxAge = 0 }},
		{name: "negative freshness policy", wantError: "positive maximum age", configure: func(r *Reader, _ *time.Time) { r.MaxAge = -time.Second }},
		{name: "missing current time", wantError: "current time", configure: func(_ *Reader, now *time.Time) { *now = time.Time{} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			r := Reader{Client: fakeclient.New(t), RootName: "root", MaxAge: time.Minute}
			now := sampleTime
			if tt.configure != nil {
				tt.configure(&r, &now)
			}
			got, err := r.Read(context.Background(), nil, nil, now)
			if tt.wantError != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantError) {
					t.Fatalf("Read() error = %v, want containing %q", err, tt.wantError)
				}
				if diff := cmp.Diff(map[string]Sample(nil), got); diff != "" {
					t.Fatalf("invalid configuration result (-want +got):\n%s", diff)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if diff := cmp.Diff(map[string]Sample{}, got); diff != "" {
				t.Fatalf("empty match (-want +got):\n%s", diff)
			}
		})
	}
}

func TestReaderMissingRoot(t *testing.T) {
	r := Reader{Client: fakeclient.New(t), RootName: "root", MaxAge: time.Minute}
	f := inputs()
	got, err := r.Read(context.Background(), f.clusters, f.demands, sampleTime)
	if err == nil || !strings.Contains(err.Error(), "read fleet capacity") {
		t.Fatalf("Read() error = %v, want failed root read", err)
	}
	if diff := cmp.Diff(map[string]Sample(nil), got); diff != "" {
		t.Fatalf("missing root result (-want +got):\n%s", diff)
	}
}

func TestReaderNormalizesEachMembersResolvedShape(t *testing.T) {
	f := inputs()
	second := f.clusters[0]
	second.Name, second.UID = "member-b", "registration-b"
	f.clusters = append(f.clusters, second)
	secondPool := *pool(&f)
	secondPool.Quantity = resource.MustParse("4")
	f.demands[second.Name] = Demand{Fingerprint: "demand-b", Pools: []Pool{secondPool}}
	secondReport := row(&f).DeepCopy()
	secondReport.Cluster, secondReport.ClusterUID, secondReport.ReportUID = second.Name, second.UID, "member-b-root"
	secondReport.Allocatable = resource.MustParse("48")
	f.root.Status.Capacity[0].PerCluster = append(f.root.Status.Capacity[0].PerCluster, *secondReport)
	got, err := read(t, f)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]Sample{
		"member-a": {ClusterUID: "registration-a", DemandFingerprint: "demand-a", Weight: 12, Pools: []Evidence{{ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a", Demand: 8, Allocatable: 96, ObservedAt: metav1.NewTime(sampleTime), ReportUID: "member-root", ReportResourceVersion: "10", Attribution: *mapping()}}},
		"member-b": {ClusterUID: "registration-b", DemandFingerprint: "demand-b", Weight: 12, Pools: []Evidence{{ResourceName: "nvidia.com/gpu", ResourceFlavor: "gpu-a", Demand: 4, Allocatable: 48, ObservedAt: metav1.NewTime(sampleTime), ReportUID: "member-b-root", ReportResourceVersion: "10", Attribution: *mapping()}}},
	}
	if diff := cmp.Diff(want, got); diff != "" {
		t.Fatalf("normalized samples (-want +got):\n%s", diff)
	}
}

// TestVerifiedRowReportsTheFirstFailure checks which error a pool returns when several checks fail.
func TestVerifiedRowReportsTheFirstFailure(t *testing.T) {
	f := inputs()
	key := pair{"device", "standard"}
	demand := pool(&f)
	demand.ResourceName, demand.ResourceFlavor = key.resource, key.flavor
	unmapped := row(&f)
	unmapped.Attribution = nil
	unobserved := unmapped.DeepCopy()
	unobserved.ObservedAt = nil
	unavailable := unobserved.DeepCopy()
	unavailable.ReportAvailable = false
	expired := unmapped.DeepCopy()
	expired.ObservedAt = &metav1.Time{Time: sampleTime.Add(-time.Minute - time.Nanosecond)}
	for _, test := range []struct {
		name  string
		count int
		row   *v1beta1.AcceleratorClusterCapacityStatus
		want  string
	}{
		{"another pool cannot supply the row", 0, nil, "identified available report is missing for device/standard"},
		{"one nil row counts as missing", 1, nil, "identified available report is missing for device/standard"},
		{"duplicates take priority over availability", 2, unavailable, "duplicate report for device/standard"},
		{"availability takes priority over observation time", 1, unavailable, "identified available report is missing for device/standard"},
		{"observation time takes priority over attribution", 1, unobserved, "report for device/standard is missing a fresh observation time"},
		{"a row past the age limit stays expired", 1, expired, "report for device/standard is missing a fresh observation time"},
		{"a fresh row still needs attribution", 1, unmapped, "report mapping is unverified or incompatible for device/standard"},
	} {
		t.Run(test.name, func(t *testing.T) {
			reading := clusterReading{clusterUID: f.clusters[0].UID, now: sampleTime, maxAge: time.Minute,
				rows: map[pair][]*v1beta1.AcceleratorClusterCapacityStatus{
					key:                 slices.Repeat([]*v1beta1.AcceleratorClusterCapacityStatus{test.row}, test.count),
					{"device", "other"}: {unmapped},
				}}
			got, err := reading.verifiedRow(key, *demand)
			if got != nil || err == nil || err.Error() != test.want {
				t.Fatalf("verifiedRow() = %v, %v, want nil and %q", got, err, test.want)
			}
		})
	}
}

// TestVerifiedRowReturnsTheFreshRow checks both ends of the accepted interval and an empty label selector.
func TestVerifiedRowReturnsTheFreshRow(t *testing.T) {
	f := inputs()
	report, demand := row(&f), pool(&f)
	report.Attribution.NodeLabels = map[string]string{}
	demand.NodeLabels = nil
	key := pair{demand.ResourceName, demand.ResourceFlavor}
	reading := clusterReading{clusterUID: f.clusters[0].UID, now: sampleTime, maxAge: time.Minute,
		rows: map[pair][]*v1beta1.AcceleratorClusterCapacityStatus{key: {report}}}
	for _, test := range []struct {
		name string
		age  time.Duration
	}{
		{"observed now", 0},
		{"one nanosecond before expiry", time.Minute - time.Nanosecond},
	} {
		t.Run(test.name, func(t *testing.T) {
			report.ObservedAt = &metav1.Time{Time: reading.now.Add(-test.age)}
			got, err := reading.verifiedRow(key, *demand)
			if err != nil || got != report {
				t.Fatalf("verifiedRow() = %p, %v, want the input row %p", got, err, report)
			}
		})
	}
}

type memberCapacityInput struct {
	cluster v1beta1.WorkloadCluster
	demand  Demand
	reports []v1beta1.AcceleratorCapacityStatus
}

// memberCapacityForPools gives each flavor its own identity and labels in one source report.
func memberCapacityForPools(keys ...pair) memberCapacityInput {
	f := inputs()
	member := memberCapacityInput{cluster: f.clusters[0], demand: Demand{Fingerprint: f.demands[f.clusters[0].Name].Fingerprint}}
	for _, key := range keys {
		required := *pool(&f)
		required.ResourceName, required.ResourceFlavor = key.resource, key.flavor
		required.FlavorUID = types.UID(key.flavor)
		required.NodeLabels = map[string]string{"class": key.flavor}
		report := f.root.Status.Capacity[0].DeepCopy()
		report.ResourceName, report.ResourceFlavor = key.resource, key.flavor
		report.PerCluster[0].Attribution.FlavorUID = required.FlavorUID
		report.PerCluster[0].Attribution.NodeLabels = maps.Clone(required.NodeLabels)
		member.demand.Pools = append(member.demand.Pools, required)
		member.reports = append(member.reports, *report)
	}
	return member
}

// requireError checks that a failure discards even the pools that passed before it.
func (m memberCapacityInput) requireError(t *testing.T, want string) {
	t.Helper()
	got, err := normalize(m.cluster, m.demand, m.reports, sampleTime, time.Minute)
	if err == nil || err.Error() != want {
		t.Fatalf("normalize() error = %v, want %q", err, want)
	}
	if diff := cmp.Diff(Sample{}, got); diff != "" {
		t.Fatalf("partial capacity sample (-want +got)\n%s", diff)
	}
}

// TestNormalizeChecksDemandBeforeReports verifies which demand error takes priority when a report is missing.
func TestNormalizeChecksDemandBeforeReports(t *testing.T) {
	for _, test := range []struct {
		name         string
		primaryUnits int64
		extraDemand  string
		want         string
	}{
		{"negative primary count precedes invalid pool demand", -1, "0", "resolved accelerator demand and fingerprint are required"},
		{"invalid pool demand precedes a missing report", 0, "0", "demand for device/standard must be positive whole units within int64"},
		{"combined demand overflow precedes a missing report", 0, "9223372036854775807", "combined demand for device/standard exceeds whole int64 units"},
	} {
		t.Run(test.name, func(t *testing.T) {
			member := memberCapacityForPools(pair{"device", "standard"})
			member.demand.PrimaryUnits = test.primaryUnits
			extra := member.demand.Pools[0]
			extra.Quantity = resource.MustParse(test.extraDemand)
			member.demand.Pools = append(member.demand.Pools, extra)
			member.reports = nil
			member.requireError(t, test.want)
		})
	}
}

// TestNormalizeChecksEachPoolBeforeCombiningReports checks a second pool from another source.
func TestNormalizeChecksEachPoolBeforeCombiningReports(t *testing.T) {
	for _, test := range []struct {
		name      string
		available bool
		quantity  string
		want      string
	}{
		{"an unavailable report precedes invalid hardware", false, "-1", "identified available report is missing for device/small"},
		{"invalid hardware precedes a different source", true, "-1", "allocatable for device/small must be nonnegative whole units within int64"},
		{"different source identities cannot supply one sample", true, "1", "required pools belong to different source reports or attribution mappings"},
	} {
		t.Run(test.name, func(t *testing.T) {
			member := memberCapacityForPools(pair{"device", "large"}, pair{"device", "small"})
			report := &member.reports[1].PerCluster[0]
			report.ReportAvailable, report.Allocatable = test.available, resource.MustParse(test.quantity)
			report.ReportUID = "other-report"
			member.requireError(t, test.want)
		})
	}
}

// TestNormalizeScalesWithinTheIntegerLimit checks both sides of the largest usable hardware count.
func TestNormalizeScalesWithinTheIntegerLimit(t *testing.T) {
	for _, test := range []struct {
		name      string
		units     int64
		required  int64
		available int64
		want      int64
		wantError bool
	}{
		{"one primary replica accepts the largest count", 1, 1, math.MaxInt64, math.MaxInt64, false},
		{"demand at the integer limit fits", 1, math.MaxInt64, math.MaxInt64, math.MaxInt64, false},
		{"the largest count that fits after doubling", 2, 1, math.MaxInt64 / 2, math.MaxInt64 - 1, false},
		{"one more device would overflow after doubling", 2, 1, math.MaxInt64/2 + 1, 0, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			member := memberCapacityForPools(pair{"device", "standard"})
			member.demand.PrimaryUnits = test.units
			member.demand.Pools[0].Quantity = *resource.NewQuantity(test.required, resource.DecimalSI)
			member.reports[0].PerCluster[0].Allocatable = *resource.NewQuantity(test.available, resource.DecimalSI)
			if test.wantError {
				member.requireError(t, "allocatable for device/standard must be nonnegative whole units within int64")
				return
			}
			got, err := normalize(member.cluster, member.demand, member.reports, sampleTime, time.Minute)
			if err != nil || got.Weight != test.want/test.required || len(got.Pools) != 1 || got.Pools[0].Allocatable != test.want {
				t.Fatalf("normalize() = %+v, %v, want weight %d from %d devices", got, err, test.want/test.required, test.want)
			}
		})
	}
}

// TestNormalizeReadsPoolsInNameOrder checks the order of the returned pools and the first failure.
func TestNormalizeReadsPoolsInNameOrder(t *testing.T) {
	member := memberCapacityForPools(pair{"device-b", "small"}, pair{"device-a", "small"}, pair{"device-a", "large"})
	for index, quantity := range []int64{80, 16, 48} {
		report := &member.reports[index].PerCluster[0]
		report.Allocatable = *resource.NewQuantity(quantity, resource.DecimalSI)
		report.ObservedAt = &metav1.Time{Time: sampleTime.Add(-time.Duration(index) * time.Second)}
	}
	t.Run("the middle pool sets the weight", func(t *testing.T) {
		sample, err := normalize(member.cluster, member.demand, member.reports, sampleTime, time.Minute)
		if err != nil || sample.Weight != 2 || len(sample.Pools) != 3 {
			t.Fatalf("normalize() = %+v, %v, want weight 2 and three pools", sample, err)
		}
		for index, want := range []struct {
			resource, flavor string
			available        int64
			age              time.Duration
		}{{"device-a", "large", 48, 2 * time.Second}, {"device-a", "small", 16, time.Second}, {"device-b", "small", 80, 0}} {
			got := sample.Pools[index]
			if got.ResourceName != want.resource || got.ResourceFlavor != want.flavor || got.Allocatable != want.available || sampleTime.Sub(got.ObservedAt.Time) != want.age {
				t.Fatalf("pool %d = %+v, want %+v", index, got, want)
			}
		}
	})
	t.Run("the first missing pool is named by resource then flavor", func(t *testing.T) {
		member.reports = nil
		member.requireError(t, "identified available report is missing for device-a/large")
	})
}

// The reader validates registrations and reads the root quota once.

// rootReads serves the fleet capacity root from memory and counts how often
// it is read.
type rootReads struct {
	root *v1beta1.AcceleratorQuota
	err  error
	gets int
}

func (m *rootReads) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	m.gets++
	if m.err != nil {
		return m.err
	}
	if m.root == nil || key.Name != m.root.Name {
		return apierrors.NewNotFound(schema.GroupResource{Group: "ome.io", Resource: "acceleratorquotas"}, key.Name)
	}
	m.root.DeepCopyInto(obj.(*v1beta1.AcceleratorQuota))
	return nil
}

func (m *rootReads) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return errors.New("the capacity reader lists nothing")
}

// withMember adds a matched registration that reads clean on its own: the
// cluster, its report row and the same demand as the first member.
func withMember(f *fixture, name string) {
	f.clusters = append(f.clusters, v1beta1.WorkloadCluster{ObjectMeta: metav1.ObjectMeta{Name: name, UID: types.UID("registration-" + name)}})
	report := row(f).DeepCopy()
	report.Cluster, report.ClusterUID = name, types.UID("registration-"+name)
	f.root.Status.Capacity[0].PerCluster = append(f.root.Status.Capacity[0].PerCluster, *report)
	f.demands[name] = f.demands["member-a"]
}

func readCounted(f fixture, reads *rootReads) (map[string]Sample, error) {
	return (Reader{Client: reads, RootName: "root", MaxAge: time.Minute}).Read(context.Background(), f.clusters, f.demands, sampleTime.Add(time.Second))
}

func TestReadReadsTheRootOnceForEveryRegistration(t *testing.T) {
	f := inputs()
	withMember(&f, "member-b")
	withMember(&f, "member-c")
	reads := &rootReads{root: f.root}
	got, err := readCounted(f, reads)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || reads.gets != 1 {
		t.Fatalf("Read() = %d samples after %d root reads, want 3 samples from one read", len(got), reads.gets)
	}
}

func TestReadRefusesBeforeItReadsTheRoot(t *testing.T) {
	f := inputs()
	reads := &rootReads{root: f.root}
	got, err := (Reader{Client: reads, RootName: "root"}).Read(context.Background(), f.clusters, f.demands, sampleTime)
	if err == nil || !strings.Contains(err.Error(), "positive maximum age") || got != nil {
		t.Fatalf("Read() without a maximum age = %v, %v; want the configuration refusal and no samples", got, err)
	}
	if reads.gets != 0 {
		t.Fatalf("a misconfigured reader read the root %d times, want none", reads.gets)
	}
}

func TestReadNamesTheRootReadFailure(t *testing.T) {
	f := inputs()
	reads := &rootReads{err: errors.New("the server did not answer")}
	got, err := readCounted(f, reads)
	if err == nil || err.Error() != "read fleet capacity: the server did not answer" || got != nil {
		t.Fatalf("Read() = %v, %v; want the root read failure wrapped and no samples", got, err)
	}
}

func TestReadRefusesTheRootBeforeAnyRegistration(t *testing.T) {
	f := inputs()
	f.root.UID = ""
	f.clusters[0].UID = ""
	got, err := readCounted(f, &rootReads{root: f.root})
	if err == nil || err.Error() != "fleet capacity root is not an identified live root" || got != nil {
		t.Fatalf("Read() = %v, %v; want the root refusal before the registration's", got, err)
	}
}

func TestReadRefusalsNameTheRegistrationTheyStopAt(t *testing.T) {
	for _, tt := range []struct {
		name       string
		mutate     func(*fixture)
		wantExact  string
		wantPrefix string
		wantInner  string
	}{
		{name: "a second registration without a UID", mutate: func(f *fixture) {
			withMember(f, "member-b")
			f.clusters[1].UID = ""
		}, wantExact: `capacity requires an identified live registration for cluster "member-b"`},
		{name: "a second registration without a report", mutate: func(f *fixture) {
			withMember(f, "member-b")
			f.root.Status.Capacity[0].PerCluster = f.root.Status.Capacity[0].PerCluster[:1]
		}, wantPrefix: `cluster "member-b" capacity unknown: `, wantInner: "identified available report is missing"},
		{name: "a repeated registration", mutate: func(f *fixture) {
			f.clusters = append(f.clusters, f.clusters[0])
		}, wantExact: `duplicate matched registration "member-a"`},
		{name: "a repeated second registration names itself", mutate: func(f *fixture) {
			withMember(f, "member-b")
			f.clusters = append(f.clusters, f.clusters[1])
		}, wantExact: `duplicate matched registration "member-b"`},
		{name: "a repeated registration without a UID is unidentified first", mutate: func(f *fixture) {
			f.clusters = append(f.clusters, f.clusters[0])
			f.clusters[1].UID = ""
		}, wantExact: `capacity requires an identified live registration for cluster "member-a"`},
		{name: "the first registration that fails names the refusal", mutate: func(f *fixture) {
			withMember(f, "member-b")
			withMember(f, "member-c")
			f.root.Status.Capacity[0].PerCluster = f.root.Status.Capacity[0].PerCluster[:1]
			f.clusters[2].UID = ""
		}, wantPrefix: `cluster "member-b" capacity unknown: `, wantInner: "identified available report is missing"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := inputs()
			tt.mutate(&f)
			got, err := readCounted(f, &rootReads{root: f.root})
			if err == nil || got != nil {
				t.Fatalf("Read() = %v, %v; want a refusal and no samples", got, err)
			}
			text := err.Error()
			if tt.wantExact != "" && text != tt.wantExact {
				t.Fatalf("Read() error = %q, want %q", text, tt.wantExact)
			}
			if tt.wantPrefix != "" && (!strings.HasPrefix(text, tt.wantPrefix) || !strings.Contains(text, tt.wantInner)) {
				t.Fatalf("Read() error = %q, want it to open with %q and name %q", text, tt.wantPrefix, tt.wantInner)
			}
		})
	}
}
