package placement

import (
	"context"
	"errors"
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	kueuev1beta2 "sigs.k8s.io/kueue/apis/kueue/v1beta2"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/placement/capacity"
	"sigs.k8s.io/ome/pkg/placement/protocol"
	"sigs.k8s.io/ome/pkg/placement/resolution"
	quotacapacity "sigs.k8s.io/ome/pkg/quota/capacity"
	"sigs.k8s.io/ome/pkg/runtimeselector"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestReadSplitCapacity(t *testing.T) {
	for _, tt := range []struct {
		name         string
		edit         func(*testing.T, *capacityProviderFixture)
		wantErr      bool
		wantErrText  string
		wantErrExact string
		want         map[string]int64
	}{
		{name: "empty members with heterogeneous demand"},
		{name: "readiness does not change the hardware ratio", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.clusters[1].Status.Conditions[0].Status = metav1.ConditionFalse
		}},
		{name: "deleting member is skipped", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.clusters[2].DeletionTimestamp = ptr.To(metav1.NewTime(f.clock.Now()))
		}, want: map[string]int64{"member-a": 8, "member-b": 4}},
		{name: "unmatched member is skipped", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.source.Spec.Placement.ClusterAffinity = testAffinity("tier=hot")
			f.clusters[0].Labels = map[string]string{"tier": "hot"}
			f.clusters[1].Labels = map[string]string{"tier": "hot"}
		}, want: map[string]int64{"member-a": 8, "member-b": 4}},
		{name: "empty cluster list returns empty reading", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.clusters = nil
		}, want: map[string]int64{}},
		{name: "all members deleting returns empty reading", edit: func(_ *testing.T, f *capacityProviderFixture) {
			for i := range f.clusters {
				f.clusters[i].DeletionTimestamp = ptr.To(metav1.NewTime(f.clock.Now()))
			}
		}, want: map[string]int64{}},
		{name: "missing configuration", edit: func(_ *testing.T, f *capacityProviderFixture) { f.r.Capacity = nil }, wantErr: true,
			wantErrExact: "capacity placement requires root name and positive freshness, stability, and refresh durations"},
		{name: "missing configuration with empty cluster list", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.r.Capacity, f.clusters = nil, nil
		}, wantErr: true,
			wantErrExact: "capacity placement requires root name and positive freshness, stability, and refresh durations"},
		{name: "refresh interval reaches maximum report age", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.r.Capacity.RefreshInterval = f.r.Capacity.MaxAge
		}, wantErr: true, wantErrExact: "capacity refresh interval must be shorter than maximum report age"},
		{name: "invalid cluster affinity", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.source.Spec.Placement.ClusterAffinity = testAffinity("===")
		}, wantErr: true, wantErrText: "capacity placement requires valid cluster affinity"},
		{name: "missing placement block", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.source.Spec.Placement = nil
		}, wantErr: true, wantErrText: "capacity placement requires valid cluster affinity"},
		{name: "rollout group without staged policy", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.source.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{PolicyRef: &v1beta1.RolloutPolicyRef{Name: "unstaged"}}}}
		}, wantErr: true, wantErrText: "with no resolved body staged"},
		{name: "unknown member registration", edit: func(_ *testing.T, f *capacityProviderFixture) { f.clusters[1].UID = "replacement" }, wantErr: true,
			wantErrText: `cluster "member-b" demand`},
		{name: "member without registration identity", edit: func(_ *testing.T, f *capacityProviderFixture) { f.clusters[1].UID = "" }, wantErr: true,
			wantErrText: "planned placement requires a direct reader and cluster UID"},
		{name: "member without capacity root", edit: func(t *testing.T, f *capacityProviderFixture) {
			root := &v1beta1.AcceleratorQuota{ObjectMeta: metav1.ObjectMeta{Name: providerConfig().RootName}}
			if err := f.workers["member-b"].Delete(t.Context(), root); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true, wantErrText: `cluster "member-b" demand`},
		{name: "duplicate registration", edit: func(_ *testing.T, f *capacityProviderFixture) { f.clusters = append(f.clusters, f.clusters[0]) }, wantErr: true,
			wantErrText: `duplicate capacity registration "member-a"`},
		{name: "unsupported member backend", edit: func(_ *testing.T, f *capacityProviderFixture) {
			f.source.Spec.DeploymentMode = ptr.To(constants.RawDeployment)
		}, wantErr: true, wantErrText: `cluster "member-a" demand`},
		{name: "stale hardware", edit: func(_ *testing.T, f *capacityProviderFixture) { f.clock.Step(providerConfig().MaxAge) }, wantErr: true,
			wantErrExact: `cluster "member-a" capacity unknown: report for example.com/gpu/gpu-a is missing a fresh observation time`},
		{name: "report version mismatch", edit: func(t *testing.T, f *capacityProviderFixture) {
			root := &v1beta1.AcceleratorQuota{}
			if err := f.workers["member-b"].Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
				t.Fatal(err)
			}
			root.Annotations = map[string]string{"example.com/revision": "updated"}
			if err := f.workers["member-b"].Update(t.Context(), root); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true, wantErrExact: `cluster "member-b": fleet hardware and member demand refer to different source reports`},
		{name: "local collision", edit: func(t *testing.T, f *capacityProviderFixture) {
			if err := f.workers["member-b"].Create(t.Context(), &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: f.source.Name, Namespace: f.source.Namespace}}); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true, wantErrText: "capacity member is not an identified live derived service"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCapacityProviderFixture(t)
			if tt.edit != nil {
				tt.edit(t, f)
			}
			before := f.source.DeepCopy()
			got, err := f.r.readSplitCapacity(t.Context(), f.source, f.clusters, f.clock.Now())
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("error: %s: %v", diff, err)
			}
			if tt.wantErr {
				if diff := cmp.Diff(map[string]capacity.Sample(nil), got); diff != "" {
					t.Fatal(diff)
				}
				if tt.wantErrText != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErrText)) {
					t.Fatalf("error %v does not contain %q", err, tt.wantErrText)
				}
				if tt.wantErrExact != "" && (err == nil || err.Error() != tt.wantErrExact) {
					t.Fatalf("error %v is not exactly %q", err, tt.wantErrExact)
				}
			} else {
				weights := map[string]int64{}
				for name, sample := range got {
					weights[name] = sample.Weight
					if err := protocol.ValidateDemandComponents(f.source, sample.DemandContract); err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(sample.DemandFingerprint, sample.DemandContract.Fingerprint); diff != "" {
						t.Fatal(diff)
					}
				}
				want := tt.want
				if want == nil {
					want = map[string]int64{"member-a": 8, "member-b": 4, "member-c": 0}
				}
				if diff := cmp.Diff(want, weights); diff != "" {
					t.Fatal(diff)
				}
			}
			if diff := cmp.Diff(before, f.source); diff != "" {
				t.Fatalf("source mutated: %s", diff)
			}
		})
	}
}

func configureContractApplication(t *testing.T, source *v1beta1.InferenceService, worker client.WithWatch) *CapacityConfig {
	t.Helper()
	if err := kueuev1beta2.AddToScheme(worker.Scheme()); err != nil {
		t.Fatal(err)
	}
	source.Spec.Runtime = &v1beta1.ServingRuntimeRef{Name: "runtime-a", Kind: ptr.To(runtimeselector.KindClusterServingRuntime)}
	source.Spec.DeploymentMode = ptr.To(constants.OMENative)
	for _, obj := range capacityMemberObjects("member-a", 2, 8, time.Now()) {
		obj.SetResourceVersion("")
		if err := worker.Create(t.Context(), obj); err != nil {
			t.Fatal(err)
		}
	}
	r := &Reconciler{Capacity: providerConfig(), MemberOperatorNamespace: "operator-system"}
	desired := DeriveISVC(source, "", "")
	demand, err := r.resolveCapacityOn(t.Context(), worker, source, desired)
	if err != nil {
		t.Fatal(err)
	}
	assignment := source.Status.Placement.Candidates[0].Allocation
	assignment.Capacity.DemandContract = demand.Contract.DeepCopy()
	assignment.Capacity.DemandFingerprint = demand.Contract.Fingerprint
	root := demand.Hardware[0]
	assignment.Capacity.Pools = []v1beta1.PlacementCapacityPool{{ResourceName: root.ResourceName, ResourceFlavor: root.ResourceFlavor, Demand: 2, Allocatable: 8, ObservedAt: *root.ObservedAt, ReportUID: demand.Report.UID, ReportResourceVersion: demand.Report.ResourceVersion, Attribution: *root.Attribution.DeepCopy()}}
	return providerConfig()
}

func TestCapacityProviderRejectsChangesDuringRead(t *testing.T) {
	for _, tt := range []struct {
		name        string
		change      string
		member      string
		wantErrText string
	}{
		{name: "runtime", change: "runtime", member: "member-a", wantErrText: "capacity inputs changed"},
		{name: "registration", change: "registration", member: "member-a", wantErrText: "capacity inputs changed"},
		{name: "runtime on the second member", change: "runtime", member: "member-b", wantErrText: "capacity inputs changed"},
		{name: "registration on the second member", change: "registration", member: "member-b", wantErrText: "capacity inputs changed"},
		{name: "source read error", change: "source read error", member: "member-a", wantErrText: "read fleet capacity"},
	} {
		change, member := tt.change, tt.member
		t.Run(tt.name, func(t *testing.T) {
			f := newCapacityProviderFixture(t)
			registrationReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.WorkloadCluster{})
			f.r.APIReader = fakeclient.Wrap(t, f.r.Client.(client.WithWatch), registrationReads, fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if err := cl.Get(ctx, key, obj, opts...); err != nil {
					return err
				}
				if _, root := obj.(*v1beta1.AcceleratorQuota); !root {
					return nil
				}
				switch change {
				case "runtime":
					runtime := &v1beta1.ClusterServingRuntime{}
					if err := f.workers[member].Get(ctx, client.ObjectKey{Name: "runtime-a"}, runtime); err != nil {
						return err
					}
					runtime.Spec.EngineConfig.Runner.Image = "example.com/serving:v2"
					return f.workers[member].Update(ctx, runtime)
				case "registration":
					registration := &v1beta1.WorkloadCluster{}
					if err := cl.Get(ctx, client.ObjectKey{Name: member}, registration); err != nil {
						return err
					}
					registration.UID = "replacement"
					return cl.Update(ctx, registration)
				default:
					return errors.New("fleet report unavailable")
				}
			}}))
			got, err := f.r.readSplitCapacity(t.Context(), f.source, f.clusters, f.clock.Now())
			if err == nil {
				t.Fatal("unverified inputs returned capacity")
			}
			if change == "runtime" && member == "member-a" && registrationReads.Count() != len(f.clusters) {
				t.Fatalf("read %d registrations for %d members after a runtime changed", registrationReads.Count(), len(f.clusters))
			}
			if !strings.Contains(err.Error(), tt.wantErrText) {
				t.Fatalf("error %v does not contain %q", err, tt.wantErrText)
			}
			if diff := cmp.Diff(map[string]capacity.Sample(nil), got); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

func TestMatchCapacityReport(t *testing.T) {
	report := func() (*resolution.ResolvedDemand, capacity.Sample) {
		demand := &resolution.ResolvedDemand{
			Report:   metav1.ObjectMeta{UID: "report-uid", ResourceVersion: "7"},
			Contract: &v1beta1.PlacementDemandContract{Fingerprint: "demand-fingerprint"},
		}
		sample := capacity.Sample{
			DemandFingerprint: "demand-fingerprint",
			Pools:             []capacity.Evidence{{ReportUID: "report-uid", ReportResourceVersion: "7"}},
		}
		return demand, sample
	}
	for _, tt := range []struct {
		name        string
		edit        func(*resolution.ResolvedDemand, *capacity.Sample)
		wantErrText string
	}{
		{name: "matching report passes", edit: func(*resolution.ResolvedDemand, *capacity.Sample) {}},
		{name: "fingerprint mismatch fails", edit: func(_ *resolution.ResolvedDemand, sample *capacity.Sample) {
			sample.DemandFingerprint = "other-fingerprint"
		}, wantErrText: "hardware sample and member demand do not share a fingerprint"},
		{name: "empty pools fail", edit: func(_ *resolution.ResolvedDemand, sample *capacity.Sample) {
			sample.Pools = nil
		}, wantErrText: "hardware sample and member demand do not share a fingerprint"},
		{name: "report identity mismatch fails", edit: func(_ *resolution.ResolvedDemand, sample *capacity.Sample) {
			sample.Pools[0].ReportUID = "other-report"
		}, wantErrText: "fleet hardware and member demand refer to different source reports"},
		{name: "report version mismatch fails", edit: func(_ *resolution.ResolvedDemand, sample *capacity.Sample) {
			sample.Pools[0].ReportResourceVersion = "8"
		}, wantErrText: "fleet hardware and member demand refer to different source reports"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			demand, sample := report()
			tt.edit(demand, &sample)
			err := matchCapacityReport(sample, demand)
			if tt.wantErrText == "" && err != nil {
				t.Fatalf("matching report refused: %v", err)
			}
			if tt.wantErrText != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErrText)) {
				t.Fatalf("error %v does not contain %q", err, tt.wantErrText)
			}
		})
	}
}

func TestCapacityApplicationRechecksAcceptedInputs(t *testing.T) {
	for _, tt := range []struct {
		name    string
		setup   func(*testing.T, *capacityProviderFixture)
		edit    func(*testing.T, *capacityProviderFixture)
		wantErr bool
	}{
		{name: "matching inputs"},
		{name: "catchall flavor has empty labels", setup: useCatchallCapacityFlavor},
		{name: "heartbeat version can advance", edit: func(t *testing.T, f *capacityProviderFixture) {
			f.clock.Step(time.Second)
			root := &v1beta1.AcceleratorQuota{}
			cl := f.workers["member-a"]
			if err := cl.Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
				t.Fatal(err)
			}
			root.Status.Capacity[0].ObservedAt = &metav1.Time{Time: f.clock.Now()}
			if err := cl.Update(t.Context(), root); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "hardware changed", edit: func(t *testing.T, f *capacityProviderFixture) {
			root := &v1beta1.AcceleratorQuota{}
			cl := f.workers["member-a"]
			if err := cl.Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
				t.Fatal(err)
			}
			root.Status.Capacity[0].Allocatable = resource.MustParse("20")
			if err := cl.Update(t.Context(), root); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true},
		{name: "root replaced", edit: func(t *testing.T, f *capacityProviderFixture) {
			root := &v1beta1.AcceleratorQuota{}
			cl := f.workers["member-a"]
			if err := cl.Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
				t.Fatal(err)
			}
			root.UID = "replacement"
			if err := cl.Update(t.Context(), root); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true},
		{name: "runtime image changed", edit: func(t *testing.T, f *capacityProviderFixture) {
			runtime := &v1beta1.ClusterServingRuntime{}
			cl := f.workers["member-a"]
			if err := cl.Get(t.Context(), client.ObjectKey{Name: "runtime-a"}, runtime); err != nil {
				t.Fatal(err)
			}
			runtime.Spec.EngineConfig.Runner.Image = "example.com/serving:v2"
			if err := cl.Update(t.Context(), runtime); err != nil {
				t.Fatal(err)
			}
		}, wantErr: true},
		{name: "configuration missing", edit: func(_ *testing.T, f *capacityProviderFixture) { f.r.Capacity = nil }, wantErr: true},
		{name: "report expired", edit: func(_ *testing.T, f *capacityProviderFixture) { f.clock.Step(providerConfig().MaxAge) }, wantErr: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newCapacityProviderFixture(t)
			if tt.setup != nil {
				tt.setup(t, f)
			}
			accepted, desired := acceptedCapacitySample(t, f)
			assignment := &v1beta1.CandidateAllocationStatus{Capacity: accepted, ClusterUID: f.clusters[0].UID}
			if tt.edit != nil {
				tt.edit(t, f)
			}
			err := f.r.checkCapacityApplication(t.Context(), f.workers["member-a"], f.source, desired, assignment)
			if diff := cmp.Diff(tt.wantErr, err != nil); diff != "" {
				t.Fatalf("application: %s: %v", diff, err)
			}
		})
	}
}

func useCatchallCapacityFlavor(t *testing.T, f *capacityProviderFixture) {
	t.Helper()
	cl := f.workers["member-a"]
	flavor := &kueuev1beta2.ResourceFlavor{}
	if err := cl.Get(t.Context(), client.ObjectKey{Name: "gpu-a"}, flavor); err != nil {
		t.Fatal(err)
	}
	flavor.Spec.NodeLabels = map[string]string{}
	if err := cl.Update(t.Context(), flavor); err != nil {
		t.Fatal(err)
	}
	root := &v1beta1.AcceleratorQuota{}
	if err := cl.Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
		t.Fatal(err)
	}
	root.Status.Capacity[0].Attribution.NodeLabels = map[string]string{}
	root.Status.Capacity[0].Attribution.FlavorSetHash = quotacapacity.MappingFingerprint([]string{"example.com/gpu"}, []quotacapacity.Flavor{{Name: flavor.Name, UID: flavor.UID, NodeLabels: flavor.Spec.NodeLabels}})
	if err := cl.Update(t.Context(), root); err != nil {
		t.Fatal(err)
	}
	f.syncFleet(t)

	// The fake client omits empty maps when it encodes a report.
	// Give the member read an explicit empty map to compare with the saved pool.
	f.workers["member-a"] = fakeclient.Wrap(t, cl, fakeclient.EditedRead(func(root *v1beta1.AcceleratorQuota) {
		root.Status.Capacity[0].Attribution.NodeLabels = map[string]string{}
	}))
}

// capacitySample is the accepted hardware record a capacity assignment carries.
type capacitySample = v1beta1.PlacementCapacitySample

// capacityRefusalCase is one check of the accepted sample against the
// member: an edit of the sample, the fixture or the clock, and the refusal
// expected, empty when the check passes.
type capacityRefusalCase struct {
	name string
	edit func(*testing.T, *capacityProviderFixture, *capacitySample) *capacitySample
	want string
}

// sampleEdit turns an edit of the accepted sample into a case edit.
func sampleEdit(edit func(*capacitySample)) func(*testing.T, *capacityProviderFixture, *capacitySample) *capacitySample {
	return func(_ *testing.T, _ *capacityProviderFixture, s *capacitySample) *capacitySample {
		edit(s)
		return s
	}
}

// memberReportEdit turns an edit of the member's capacity report into a case edit.
func memberReportEdit(edit func(*capacityProviderFixture, *v1beta1.AcceleratorQuota)) func(*testing.T, *capacityProviderFixture, *capacitySample) *capacitySample {
	return func(t *testing.T, f *capacityProviderFixture, s *capacitySample) *capacitySample {
		t.Helper()
		root := &v1beta1.AcceleratorQuota{}
		if err := f.workers["member-a"].Get(t.Context(), client.ObjectKey{Name: providerConfig().RootName}, root); err != nil {
			t.Fatal(err)
		}
		edit(f, root)
		if err := f.workers["member-a"].Update(t.Context(), root); err != nil {
			t.Fatal(err)
		}
		return s
	}
}

func capacityRefusalCases() []capacityRefusalCase {
	const (
		rendering = "member rendering differs from accepted capacity demand"
		report    = "accepted member capacity report changed before application"
		hardware  = "accepted member hardware changed before application"
		stale     = "member hardware report is stale before application"
		missing   = "accepted member hardware pool is missing before application"
	)
	return []capacityRefusalCase{
		{name: "no sample passes", edit: func(_ *testing.T, _ *capacityProviderFixture, _ *capacitySample) *capacitySample { return nil }},
		{name: "a changed demand fingerprint", want: rendering, edit: sampleEdit(func(s *capacitySample) { s.DemandContract.Fingerprint = "other" })},
		{name: "a replaced report", want: report, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].ReportUID = "other-report" })},
		{name: "a pool of another flavor", want: missing, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].ResourceFlavor = "gpu-z" })},
		{name: "a pool of another resource", want: missing, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].ResourceName = "example.com/other" })},
		{name: "more hardware than accepted", want: hardware, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].Allocatable++ })},
		{name: "another flavor mapping", want: hardware, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].Attribution.FlavorSetHash = "other-mapping" })},
		{name: "a second pool that drifted", want: missing, edit: sampleEdit(func(s *capacitySample) {
			drifted := *s.Pools[0].DeepCopy()
			drifted.ResourceFlavor = "gpu-z"
			s.Pools = append(s.Pools, drifted)
		})},
		{name: "a report as old as the age bound", want: stale, edit: memberReportEdit(func(f *capacityProviderFixture, _ *v1beta1.AcceleratorQuota) { f.clock.Step(providerConfig().MaxAge) })},
		{name: "a report one second younger than the age bound passes", edit: memberReportEdit(func(f *capacityProviderFixture, _ *v1beta1.AcceleratorQuota) {
			f.clock.Step(providerConfig().MaxAge - time.Second)
		})},
		{name: "a report without an observation time", want: stale, edit: memberReportEdit(func(_ *capacityProviderFixture, root *v1beta1.AcceleratorQuota) {
			root.Status.Capacity[0].ObservedAt = nil
		})},
		{name: "a report dated in the future", want: stale, edit: memberReportEdit(func(f *capacityProviderFixture, root *v1beta1.AcceleratorQuota) {
			root.Status.Capacity[0].ObservedAt = &metav1.Time{Time: f.clock.Now().Add(time.Minute)}
		})},
	}
}

// acceptedCapacitySample reads the member's capacity as the plan records it
// and resolves the derived service the write would carry.
func acceptedCapacitySample(t *testing.T, f *capacityProviderFixture) (*capacitySample, *v1beta1.InferenceService) {
	t.Helper()
	samples, err := f.r.readSplitCapacity(t.Context(), f.source, f.clusters, f.clock.Now())
	if err != nil {
		t.Fatal(err)
	}
	accepted, err := recordedCapacitySample(samples["member-a"])
	if err != nil {
		t.Fatal(err)
	}
	desired, err := f.r.derivedFor(f.source)
	if err != nil {
		t.Fatal(err)
	}
	return accepted, desired
}

// checkCapacityRefusals runs each case on a fresh fixture: the accepted
// sample is read from the member, edited by the case (a case without an edit
// checks the sample as recorded), and the refusal is compared with the one
// expected.
func checkCapacityRefusals(t *testing.T, fixture func(*testing.T) *capacityProviderFixture, cases []capacityRefusalCase) {
	t.Helper()
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			f := fixture(t)
			accepted, desired := acceptedCapacitySample(t, f)
			if tt.edit != nil {
				accepted = tt.edit(t, f, accepted)
			}
			assignment := &v1beta1.CandidateAllocationStatus{Capacity: accepted, ClusterUID: f.clusters[0].UID}
			got := ""
			if err := f.r.checkCapacityApplication(t.Context(), f.workers["member-a"], f.source, desired, assignment); err != nil {
				got = err.Error()
			}
			if diff := cmp.Diff(tt.want, got); diff != "" {
				t.Fatalf("refusal (-want +got):\n%s", diff)
			}
		})
	}
}

// TestCapacityApplicationRefusalTexts holds the text of each refusal the
// application check gives when the accepted sample and the member's current
// report drift apart, and that an assignment without a sample passes. Every
// pool of the sample is checked, and a report is fresh only while it is
// younger than the age bound and not dated in the future.
func TestCapacityApplicationRefusalTexts(t *testing.T) {
	checkCapacityRefusals(t, newCapacityProviderFixture, capacityRefusalCases())
}

// prefillDecodeCapacityFixture is the capacity fixture with a decoder beside
// the engine: the source asks for 8 decoders beside its 12 engines, so one
// measured unit holds 3 engines and 2 decoders, and every member's runtime
// renders a decoder that asks for the same hardware as the engine.
func prefillDecodeCapacityFixture(t *testing.T) *capacityProviderFixture {
	t.Helper()
	f := newCapacityProviderFixture(t)
	f.source.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(8)}}
	resources := corev1.ResourceList{"example.com/gpu": *resource.NewQuantity(2, resource.DecimalSI)}
	for name, worker := range f.workers {
		runtime := &v1beta1.ClusterServingRuntime{}
		if err := worker.Get(t.Context(), client.ObjectKey{Name: "runtime-a"}, runtime); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		runtime.Spec.DecoderConfig = &v1beta1.DecoderSpec{PodSpec: v1beta1.PodSpec{NodeSelector: map[string]string{"hardware": "a"}}, Runner: &v1beta1.RunnerSpec{Container: corev1.Container{Name: "runner", Image: "example.com/serving:v1", Resources: corev1.ResourceRequirements{Requests: resources.DeepCopy(), Limits: resources.DeepCopy()}}}}
		if err := worker.Update(t.Context(), runtime); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	return f
}

func prefillDecodeCapacityCases() []capacityRefusalCase {
	const (
		rendering = "member rendering differs from accepted capacity demand"
		hardware  = "accepted member hardware changed before application"
	)
	return []capacityRefusalCase{
		{name: "the sample as recorded passes"},
		{name: "the engine listed before the decoder", want: rendering, edit: sampleEdit(func(s *capacitySample) {
			s.DemandContract.Components[0], s.DemandContract.Components[1] = s.DemandContract.Components[1], s.DemandContract.Components[0]
		})},
		{name: "a changed decoder rendering", want: rendering, edit: sampleEdit(func(s *capacitySample) { s.DemandContract.Components[0].RenderingHash = "other" })},
		{name: "accelerators counted once instead of per unit", want: hardware, edit: sampleEdit(func(s *capacitySample) { s.Pools[0].Allocatable = 16 })},
	}
}

// TestCapacityApplicationPrefillDecodeSample holds the check on a
// prefill/decode service. The accepted sample lists the components in name
// order (decoder, engine) while the member resolves them engine first, and
// counts the hardware in units of 3 engines: the sample as recorded passes,
// one in the member's order is refused as a different rendering, and the raw
// accelerator count is refused as changed hardware.
func TestCapacityApplicationPrefillDecodeSample(t *testing.T) {
	accepted, _ := acceptedCapacitySample(t, prefillDecodeCapacityFixture(t))
	if components := accepted.DemandContract.Components; len(components) != 2 || components[0].Component != v1beta1.DecoderComponent || accepted.Pools[0].Allocatable != 48 {
		t.Fatalf("accepted sample: components %v, allocatable %d; want the decoder before the engine and 16 accelerators times 3 units", components, accepted.Pools[0].Allocatable)
	}
	checkCapacityRefusals(t, prefillDecodeCapacityFixture, prefillDecodeCapacityCases())
}

// The resolver rejects duplicate rows before placement receives the report.
// Supply two rows directly to check that placement also rejects the second one.
func TestCheckAcceptedPoolRefusesSecondHardwareRow(t *testing.T) {
	now := time.Unix(1000, 0).UTC()
	r := &Reconciler{Capacity: providerConfig(), CapacityClock: clocktesting.NewFakeClock(now)}
	attribution := v1beta1.AcceleratorCapacityAttribution{Complete: true, FlavorUID: "member-a-flavor", NodeLabels: map[string]string{"hardware": "a"}, FlavorSetHash: "mapping"}
	row := v1beta1.AcceleratorCapacityStatus{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a", Allocatable: *resource.NewQuantity(16, resource.DecimalSI), ObservedAt: ptr.To(metav1.NewTime(now)), Attribution: attribution.DeepCopy()}
	pool := v1beta1.PlacementCapacityPool{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a", Allocatable: 16, ReportUID: "member-a-root", Attribution: *attribution.DeepCopy()}
	demand := func(rows ...v1beta1.AcceleratorCapacityStatus) *resolution.ResolvedDemand {
		return &resolution.ResolvedDemand{Report: metav1.ObjectMeta{UID: "member-a-root"}, Hardware: rows, Demand: capacity.Demand{PrimaryUnits: 1}}
	}
	if err := r.checkAcceptedPool(pool, demand(row)); err != nil {
		t.Fatalf("one hardware row refused: %v", err)
	}
	if err := r.checkAcceptedPool(pool, demand(row, row)); err == nil || err.Error() != "accepted member hardware changed before application" {
		t.Fatalf("second hardware row: error %v, want the changed-hardware refusal", err)
	}
}

// TestHardwareMatchesPoolEquatesMissingAndEmptyLabels holds that a hardware
// row without node labels matches a pool with an empty label set, and back,
// while a row with labels never matches a pool without them.
func TestHardwareMatchesPoolEquatesMissingAndEmptyLabels(t *testing.T) {
	present := map[string]string{"hardware": "a"}
	for _, tt := range []struct {
		name           string
		hardwareLabels map[string]string
		poolLabels     map[string]string
		want           bool
	}{
		{name: "missing row labels match empty pool labels", poolLabels: map[string]string{}, want: true},
		{name: "empty row labels match missing pool labels", hardwareLabels: map[string]string{}, want: true},
		{name: "missing labels match on both sides", want: true},
		{name: "empty labels match on both sides", hardwareLabels: map[string]string{}, poolLabels: map[string]string{}, want: true},
		{name: "row labels do not match missing pool labels", hardwareLabels: present, want: false},
		{name: "missing row labels do not match pool labels", poolLabels: present, want: false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			hardware := v1beta1.AcceleratorCapacityStatus{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a",
				Allocatable: *resource.NewQuantity(16, resource.DecimalSI),
				Attribution: &v1beta1.AcceleratorCapacityAttribution{Complete: true, FlavorUID: "member-a-flavor", NodeLabels: tt.hardwareLabels, FlavorSetHash: "mapping"}}
			pool := v1beta1.PlacementCapacityPool{ResourceName: "example.com/gpu", ResourceFlavor: "gpu-a", Allocatable: 16,
				Attribution: v1beta1.AcceleratorCapacityAttribution{Complete: true, FlavorUID: "member-a-flavor", NodeLabels: tt.poolLabels, FlavorSetHash: "mapping"}}
			if got := hardwareMatchesPool(hardware, pool, 1); got != tt.want {
				t.Fatalf("hardwareMatchesPool with row labels %v and pool labels %v: %v, want %v", tt.hardwareLabels, tt.poolLabels, got, tt.want)
			}
		})
	}
}

type registrationReadError struct {
	request context.Context
}

func (failure registrationReadError) Error() string {
	if err := failure.request.Err(); err != nil {
		return err.Error()
	}
	return "registration read is active"
}

func TestReadSplitCapacityClosesRequestBeforeReportingError(t *testing.T) {
	fixture := newCapacityProviderFixture(t)
	var registrationReads int
	fixture.r.APIReader = fakeclient.Wrap(t, fixture.r.Client.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{
		Get: func(request context.Context, reader client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if _, registration := object.(*v1beta1.WorkloadCluster); registration {
				registrationReads++
				if registrationReads == 2 {
					return registrationReadError{request}
				}
			}
			return reader.Get(request, key, object, options...)
		},
	}))
	samples, err := fixture.r.readSplitCapacity(t.Context(), fixture.source, fixture.clusters[:1], fixture.clock.Now())
	want := "cluster \"member-a\" capacity inputs changed: " + context.Canceled.Error()
	if samples != nil || err == nil || err.Error() != want {
		t.Fatalf("got samples %v and error %v, want no samples and %q", samples, err, want)
	}
}

func TestReadSplitCapacityMatchesMembersInReadOrder(t *testing.T) {
	state := klog.CaptureState()
	t.Cleanup(state.Restore)
	flags := flag.NewFlagSet("capacity", flag.ContinueOnError)
	klog.InitFlags(flags)
	if err := flags.Set("v", "10"); err != nil {
		t.Fatal(err)
	}
	var labelMessages int
	klog.SetLogger(funcr.New(func(_, message string) {
		if strings.Contains(message, "nonnumeric") {
			labelMessages++
		}
	}, funcr.Options{Verbosity: 10}))

	fixture := newCapacityProviderFixture(t)
	fixture.source.Spec.Placement.ClusterAffinity = testAffinity("size>1")
	members := fixture.clusters[:2]
	members[0].Labels = map[string]string{"size": "2"}
	members[1].Labels = map[string]string{"size": "nonnumeric"}
	identity := members[0].UID
	members[0].UID = "replacement"
	samples, err := fixture.r.readSplitCapacity(t.Context(), fixture.source, members, fixture.clock.Now())
	if err == nil || samples != nil || labelMessages != 0 {
		t.Fatalf("first member refused: samples %v, error %v, later label messages %d", samples, err, labelMessages)
	}

	members[0].UID = identity
	samples, err = fixture.r.readSplitCapacity(t.Context(), fixture.source, members, fixture.clock.Now())
	if err != nil || len(samples) != 1 || labelMessages != 1 {
		t.Fatalf("first member accepted: samples %v, error %v, later label messages %d", samples, err, labelMessages)
	}
}

// A repeated registration name refuses the reading by name, whichever
// identity the repeated entry carries, and the repeated entry is not
// resolved again: only the two distinct members are read.
func TestReadSplitCapacityRefusesARepeatedNameWithoutResolvingIt(t *testing.T) {
	fixture := newCapacityProviderFixture(t)
	registrationReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.WorkloadCluster{})
	fixture.r.APIReader = fakeclient.Wrap(t, fixture.r.Client.(client.WithWatch), registrationReads)
	repeated := fixture.clusters[1]
	repeated.UID = "replacement"
	clusters := []v1beta1.WorkloadCluster{fixture.clusters[0], fixture.clusters[1], repeated}
	samples, err := fixture.r.readSplitCapacity(t.Context(), fixture.source, clusters, fixture.clock.Now())
	want := `duplicate capacity registration "member-b"`
	if samples != nil || err == nil || err.Error() != want || registrationReads.Count() != 2 {
		t.Fatalf("got samples %v, error %v and %d registration reads, want no samples, %q and 2 reads", samples, err, registrationReads.Count(), want)
	}
}
