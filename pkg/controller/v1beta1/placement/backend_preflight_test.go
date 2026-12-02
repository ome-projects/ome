package placement

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workloadcluster"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestBackendPreflight(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity} {
		t.Run(string(mode), func(t *testing.T) {
			for _, tt := range []struct {
				name      string
				edit      func(*testing.T, *backendFixture)
				status    corev1.ConditionStatus
				allFailed bool
			}{
				{name: "native without hardware configuration", status: corev1.ConditionTrue},
				{name: "missing runtime on one member", status: corev1.ConditionUnknown, edit: func(t *testing.T, f *backendFixture) {
					deleteMemberRuntime(t, f, "member-b")
				}},
				{name: "raw runtime on one member", status: corev1.ConditionFalse, edit: func(t *testing.T, f *backendFixture) {
					f.runtimeMode(t, "member-b", constants.RawDeployment)
				}},
				{name: "local collision", status: corev1.ConditionUnknown, edit: func(t *testing.T, f *backendFixture) {
					createUnownedMemberService(t, f, "member-b")
				}},
				{name: "disconnected member", status: corev1.ConditionUnknown, edit: func(_ *testing.T, f *backendFixture) { delete(f.connections.m, "member-b") }},
				{name: "unidentified transports", status: corev1.ConditionUnknown, allFailed: true, edit: func(_ *testing.T, f *backendFixture) { f.reconciler.Clusters = struct{ ClusterClients }{f.connections} }},
				{name: "registration replaced during resolution", status: corev1.ConditionUnknown, edit: func(t *testing.T, f *backendFixture) {
					replaceRegistrationOnRuntimeRead(t, f, "member-b")
				}},
			} {
				t.Run(tt.name, func(t *testing.T) {
					f := newBackendFixture(t, mode)
					if tt.edit != nil {
						tt.edit(t, f)
					}
					before := f.source.DeepCopy()
					ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, []string{"member-a", "member-b"})
					state := ctx.Value(backendContextKey{}).(*backendPreflight)
					wantErr := tt.allFailed || tt.status != corev1.ConditionTrue && mode == v1beta1.PlacementModeSplitByCapacity
					if diff := cmp.Diff(wantErr, err != nil); diff != "" {
						t.Fatalf("hold (-want +got):\n%s\n%v", diff, err)
					}
					if diff := cmp.Diff(tt.status, state.condition.cond.Status); diff != "" {
						t.Fatalf("condition (-want +got):\n%s", diff)
					}
					want := map[string]types.UID{"member-a": "member-a-uid", "member-b": "member-b-uid"}
					if tt.status != corev1.ConditionTrue {
						delete(want, "member-b")
					}
					if tt.allFailed {
						delete(want, "member-a")
					}
					if diff := cmp.Diff(want, state.clusters); diff != "" {
						t.Fatalf("verified targets (-want +got):\n%s", diff)
					}
					if diff := cmp.Diff(before, f.source); diff != "" {
						t.Fatalf("source mutated (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}

func TestBackendPreflightMatchedAndEligibleSets(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit, v1beta1.PlacementModeSplitByCapacity} {
		t.Run(string(mode), func(t *testing.T) {
			f := newBackendFixture(t, mode)
			f.clusters[1].Status.Conditions = nil
			if err := f.workers["member-b"].Delete(t.Context(), backendTestRuntime()); err != nil {
				t.Fatal(err)
			}
			ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, []string{"member-a"})
			wantErr := mode == v1beta1.PlacementModeSplitByCapacity
			if diff := cmp.Diff(wantErr, err != nil); diff != "" {
				t.Fatalf("hold: %s: %v", diff, err)
			}
			state := ctx.Value(backendContextKey{}).(*backendPreflight)
			wantStatus := corev1.ConditionTrue
			if mode == v1beta1.PlacementModeSplit || mode == v1beta1.PlacementModeSplitByCapacity {
				wantStatus = corev1.ConditionUnknown
			}
			if diff := cmp.Diff(wantStatus, state.condition.cond.Status); diff != "" {
				t.Fatal(diff)
			}
		})
	}
}

// failAfterFirstClusters passes the first identity check per member and fails
// every later one, so resolution succeeds and the recheck fails.
type failAfterFirstClusters struct {
	fakeClusters
	calls map[string]int
}

func (f failAfterFirstClusters) ClientForUID(name string, uid types.UID) (workloadcluster.SelectivelyCachingClient, bool) {
	f.calls[name]++
	if f.calls[name] > 1 {
		return nil, false
	}
	return f.fakeClusters.ClientForUID(name, uid)
}

// replaceRegistrationOnRuntimeRead swaps the named member registration for a
// new identity the first time the member runtime is read.
func replaceRegistrationOnRuntimeRead(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	changed := false
	member := fakeclient.Wrap(t, f.workers[name], fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if err := c.Get(ctx, key, obj, opts...); err != nil {
			return err
		}
		if _, runtimeRead := obj.(*v1beta1.ClusterServingRuntime); runtimeRead && !changed {
			changed = true
			return replaceMemberRegistration(ctx, f, name)
		}
		return nil
	}}))
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(member)
}

// changeRuntimeBeforeRecheckRead edits the stored member runtime before the
// recheck reads it, so resolution succeeds and the recheck fails.
func changeRuntimeBeforeRecheckRead(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	var firstRead context.Context
	changed := false
	member := fakeclient.Wrap(t, f.workers[name], fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if firstRead == nil {
			firstRead = ctx
		}
		if _, runtimeRead := obj.(*v1beta1.ClusterServingRuntime); runtimeRead && ctx != firstRead && !changed {
			changed = true
			stored := backendTestRuntime()
			if err := c.Get(ctx, client.ObjectKeyFromObject(stored), stored); err != nil {
				return err
			}
			stored.Spec.EngineConfig.ComponentExtensionSpec.MinReplicas = ptr.To(2)
			if err := c.Update(ctx, stored); err != nil {
				return err
			}
		}
		return c.Get(ctx, key, obj, opts...)
	}}))
	f.connections.m[name] = workloadcluster.NewNeverCachingClient(member)
}

type backendTargetRule struct {
	name       string
	mode       v1beta1.PlacementMode
	edit       func(*testing.T, *backendFixture)
	pick       func(*backendFixture) []v1beta1.WorkloadCluster
	candidates []string
	wantErr    string
	want       map[string]types.UID
}

func deleteMemberRuntime(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	if err := f.workers[name].Delete(t.Context(), backendTestRuntime()); err != nil {
		t.Fatal(err)
	}
}

func replaceMemberRegistration(call context.Context, fixture *backendFixture, name string) error {
	registration := &v1beta1.WorkloadCluster{}
	if err := fixture.reconciler.Get(call, client.ObjectKey{Name: name}, registration); err != nil {
		return err
	}
	if err := fixture.reconciler.Delete(call, registration); err != nil {
		return err
	}
	replacement := readyWC(name, nil)
	replacement.UID = "replacement-uid"
	return fixture.reconciler.Create(call, replacement)
}

func createUnownedMemberService(t *testing.T, f *backendFixture, name string) {
	t.Helper()
	local := f.source.DeepCopy()
	local.Spec.Placement = nil
	local.ResourceVersion = ""
	if err := f.workers[name].Create(t.Context(), local); err != nil {
		t.Fatal(err)
	}
}

func runBackendTargetRules(t *testing.T, rules []backendTargetRule) {
	t.Helper()
	for _, rule := range rules {
		t.Run(rule.name, func(t *testing.T) {
			f := newBackendFixture(t, rule.mode)
			if rule.edit != nil {
				rule.edit(t, f)
			}
			clusters := f.clusters
			if rule.pick != nil {
				clusters = rule.pick(f)
			}
			desired, err := f.reconciler.derivedFor(f.source)
			if err != nil {
				t.Fatal(err)
			}
			state := &backendPreflight{sourceUID: f.source.UID, clusters: map[string]types.UID{}}
			err = f.reconciler.resolveBackendTargets(t.Context(), f.source, desired, clusters, rule.candidates, state)
			if rule.wantErr == "" {
				if err != nil {
					t.Fatalf("error = %v, want nil", err)
				}
			} else if err == nil {
				t.Fatalf("error = nil, want %q", rule.wantErr)
			} else if diff := cmp.Diff(rule.wantErr, err.Error()); diff != "" {
				t.Fatalf("error (-want +got):\n%s", diff)
			}
			if diff := cmp.Diff(rule.want, state.clusters); diff != "" {
				t.Fatalf("verified targets (-want +got):\n%s", diff)
			}
		})
	}
}

func TestResolveBackendTargetsSelectionRules(t *testing.T) {
	runBackendTargetRules(t, []backendTargetRule{
		{name: "healthy members resolve and record their registration identity", mode: v1beta1.PlacementModeSingle,
			candidates: []string{"member-a", "member-b"},
			want:       map[string]types.UID{"member-a": "member-a-uid", "member-b": "member-b-uid"}},
		{name: "invalid placement intent returns the refusal and records nothing", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				f.source.Annotations[constants.ClusterSelector] = "region=east"
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    "annotation ome.io/cluster-selector is unsupported; declare spec.placement.mode and migrate restrictions to clusterAffinity",
			want:       map[string]types.UID{}},
		{name: "service without placement matches no member", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				f.source.Spec.Placement = nil
				delete(f.connections.m, "member-a")
				delete(f.connections.m, "member-b")
			},
			candidates: []string{"member-a", "member-b"},
			want:       map[string]types.UID{}},
		{name: "member being deleted is skipped without a failure", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				f.clusters[1].DeletionTimestamp = ptr.To(metav1.Now())
				delete(f.connections.m, "member-b")
			},
			candidates: []string{"member-a", "member-b"},
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "member outside the selector is skipped without a failure", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				f.source.Spec.Placement.ClusterAffinity = testAffinity("region=east")
				f.clusters[0].Labels = map[string]string{"region": "east"}
				delete(f.connections.m, "member-b")
			},
			candidates: []string{"member-a", "member-b"},
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "non-candidate member is skipped in single mode", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				delete(f.connections.m, "member-b")
			},
			candidates: []string{"member-a"},
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "candidates are ignored in split mode", mode: v1beta1.PlacementModeSplit,
			candidates: []string{"member-a"},
			want:       map[string]types.UID{"member-a": "member-a-uid", "member-b": "member-b-uid"}},
		{name: "candidates are ignored in split-by-capacity mode", mode: v1beta1.PlacementModeSplitByCapacity,
			candidates: []string{"member-a"},
			want:       map[string]types.UID{"member-a": "member-a-uid", "member-b": "member-b-uid"}},
		{name: "no members resolves nothing", mode: v1beta1.PlacementModeSingle,
			pick:       func(_ *backendFixture) []v1beta1.WorkloadCluster { return nil },
			candidates: []string{"member-a", "member-b"},
			want:       map[string]types.UID{}},
	})
}

func TestResolveBackendTargetsFailureRules(t *testing.T) {
	runBackendTargetRules(t, []backendTargetRule{
		{name: "the second occurrence of a failed member is a duplicate", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, fixture *backendFixture) {
				delete(fixture.connections.m, "member-b")
			},
			pick: func(fixture *backendFixture) []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{fixture.clusters[0], fixture.clusters[1], fixture.clusters[1]}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    `duplicate backend target "member-b"`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "repeated member name fails resolution but keeps the first record", mode: v1beta1.PlacementModeSingle,
			pick: func(f *backendFixture) []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{f.clusters[0], f.clusters[0]}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    `duplicate backend target "member-a"`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "repeated member name drops the earlier failure", mode: v1beta1.PlacementModeSingle,
			edit: func(t *testing.T, f *backendFixture) { deleteMemberRuntime(t, f, "member-b") },
			pick: func(f *backendFixture) []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{f.clusters[1], f.clusters[0], f.clusters[0]}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    `duplicate backend target "member-a"`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "missing connection fails only that member", mode: v1beta1.PlacementModeSingle,
			edit:       func(_ *testing.T, f *backendFixture) { delete(f.connections.m, "member-b") },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend: cluster "member-b" has no connection for its accepted UID`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "replaced registration fails only that member", mode: v1beta1.PlacementModeSingle,
			edit: func(t *testing.T, f *backendFixture) {
				if err := replaceMemberRegistration(t.Context(), f, "member-b"); err != nil {
					t.Fatal(err)
				}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend: cluster "member-b" registration identity changed`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "missing runtime fails only that member", mode: v1beta1.PlacementModeSingle,
			edit:       func(t *testing.T, f *backendFixture) { deleteMemberRuntime(t, f, "member-b") },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend: runtime placement-runtime not found in namespace team-a or at cluster scope`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "unsupported runtime fails only that member", mode: v1beta1.PlacementModeSingle,
			edit:       func(t *testing.T, f *backendFixture) { f.runtimeMode(t, "member-b", constants.RawDeployment) },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend: unsupported multicluster backend: multicluster placement requires OMENative engine; resolved backend is "RawDeployment"`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "standing object owned by another source fails only that member", mode: v1beta1.PlacementModeSingle,
			edit:       func(t *testing.T, f *backendFixture) { createUnownedMemberService(t, f, "member-b") },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend: backend target is not owned by this placement source`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "unidentified transports fail every member in cluster order", mode: v1beta1.PlacementModeSingle,
			edit:       func(_ *testing.T, f *backendFixture) { f.reconciler.Clusters = struct{ ClusterClients }{f.connections} },
			candidates: []string{"member-a", "member-b"},
			wantErr:    "cluster \"member-a\" backend: placement transport cannot verify cluster identity\ncluster \"member-b\" backend: placement transport cannot verify cluster identity",
			want:       map[string]types.UID{}},
		{name: "first-pass failures follow cluster order", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				delete(f.connections.m, "member-a")
				delete(f.connections.m, "member-b")
			},
			pick: func(f *backendFixture) []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{f.clusters[1], f.clusters[0]}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    "cluster \"member-b\" backend: cluster \"member-b\" has no connection for its accepted UID\ncluster \"member-a\" backend: cluster \"member-a\" has no connection for its accepted UID",
			want:       map[string]types.UID{}},
	})
}

func TestResolveBackendTargetsRecheckRules(t *testing.T) {
	runBackendTargetRules(t, []backendTargetRule{
		{name: "a changed runtime ends the recheck before a second connection lookup", mode: v1beta1.PlacementModeSingle,
			edit: func(t *testing.T, fixture *backendFixture) {
				changeRuntimeBeforeRecheckRead(t, fixture, "member-b")
				lookups := map[string]int{}
				fixture.reconciler.Clusters = failAfterFirstClusters{fakeClusters: fixture.connections, calls: lookups}
				t.Cleanup(func() {
					if got := lookups["member-b"]; got != 1 {
						t.Errorf("connection lookups = %d, want 1", got)
					}
				})
			},
			candidates: []string{"member-b"},
			wantErr:    `cluster "member-b" backend inputs changed: runtime input changed: *v1beta1.ClusterServingRuntime//placement-runtime`,
			want:       map[string]types.UID{}},
		{name: "registration replaced during resolution evicts the member", mode: v1beta1.PlacementModeSingle,
			edit:       func(t *testing.T, f *backendFixture) { replaceRegistrationOnRuntimeRead(t, f, "member-b") },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend inputs changed: cluster "member-b" registration identity changed`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
		{name: "recheck failures follow name order", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				f.reconciler.Clusters = failAfterFirstClusters{fakeClusters: f.connections, calls: map[string]int{}}
			},
			pick: func(f *backendFixture) []v1beta1.WorkloadCluster {
				return []v1beta1.WorkloadCluster{f.clusters[1], f.clusters[0]}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    "cluster \"member-a\" backend inputs changed: cluster \"member-a\" has no connection for its accepted UID\ncluster \"member-b\" backend inputs changed: cluster \"member-b\" has no connection for its accepted UID",
			want:       map[string]types.UID{}},
		{name: "first-pass failure is reported before recheck failure", mode: v1beta1.PlacementModeSingle,
			edit: func(_ *testing.T, f *backendFixture) {
				delete(f.connections.m, "member-a")
				f.reconciler.Clusters = failAfterFirstClusters{fakeClusters: f.connections, calls: map[string]int{}}
			},
			candidates: []string{"member-a", "member-b"},
			wantErr:    "cluster \"member-a\" backend: cluster \"member-a\" has no connection for its accepted UID\ncluster \"member-b\" backend inputs changed: cluster \"member-b\" has no connection for its accepted UID",
			want:       map[string]types.UID{}},
		{name: "runtime edited before the recheck evicts the member", mode: v1beta1.PlacementModeSingle,
			edit:       func(t *testing.T, f *backendFixture) { changeRuntimeBeforeRecheckRead(t, f, "member-b") },
			candidates: []string{"member-a", "member-b"},
			wantErr:    `cluster "member-b" backend inputs changed: runtime input changed: *v1beta1.ClusterServingRuntime//placement-runtime`,
			want:       map[string]types.UID{"member-a": "member-a-uid"}},
	})
}

func TestBackendPreflightDeletionIsNotATarget(t *testing.T) {
	f := newBackendFixture(t, v1beta1.PlacementModeSplitByCapacity)
	f.clusters[1].DeletionTimestamp = ptr.To(metav1.Now())
	delete(f.connections.m, "member-b")
	ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, []string{"member-a", "member-b"})
	if err != nil {
		t.Fatal(err)
	}
	got := ctx.Value(backendContextKey{}).(*backendPreflight).clusters
	if diff := cmp.Diff(map[string]types.UID{"member-a": "member-a-uid"}, got); diff != "" {
		t.Fatal(diff)
	}
}

type backendDeadlineReader struct {
	client.Reader
	observe func(context.Context)
}

func (reader backendDeadlineReader) Get(call context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	reader.observe(call)
	return reader.Reader.Get(call, key, object, options...)
}

func TestBackendTargetReadsUseTheConfiguredTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fixture := newBackendFixture(t, v1beta1.PlacementModeSingle)
		fixture.reconciler.PlaceTimeout = 4 * time.Second
		var previous context.Context
		calls := 0
		fixture.reconciler.APIReader = backendDeadlineReader{fixture.reconciler.APIReader, func(call context.Context) {
			calls++
			if previous != nil && previous.Err() != context.Canceled {
				t.Fatal("the previous member read is still active")
			}
			previous = call
			deadline, bounded := call.Deadline()
			want := time.Now().Add(fixture.reconciler.PlaceTimeout)
			if !bounded || !deadline.Equal(want) {
				t.Fatalf("read %d deadline = %v, want %v", calls, deadline, want)
			}
			time.Sleep(time.Second)
		}}
		_, failure := fixture.reconciler.preflightBackends(t.Context(), fixture.source, fixture.clusters, []string{"member-a"})
		if failure != nil {
			t.Fatal(failure)
		}
		if calls != 2 {
			t.Fatalf("registration reads = %d, want 2", calls)
		}
		if previous.Err() != context.Canceled {
			t.Fatal("the final member read is still active")
		}
	})
}

func TestBackendEligibilityControlsMemberWrites(t *testing.T) {
	for _, mode := range []v1beta1.PlacementMode{v1beta1.PlacementModeSingle, v1beta1.PlacementModeAll, v1beta1.PlacementModeSplit} {
		t.Run(string(mode), func(t *testing.T) {
			f := newBackendFixture(t, mode)
			f.runtimeMode(t, "member-b", constants.RawDeployment)
			got := f.reconcile(t)
			condition := got.Status.GetCondition(v1beta1.PlacementBackendReady)
			if condition == nil || condition.Status != corev1.ConditionFalse {
				t.Fatalf("unsupported backend condition = %+v", condition)
			}
			for _, name := range []string{"member-a", "member-b"} {
				member := &v1beta1.InferenceService{}
				err := f.workers[name].Get(t.Context(), client.ObjectKeyFromObject(f.source), member)
				if name == "member-b" {
					if !apierrors.IsNotFound(err) {
						t.Fatalf("unsupported member created: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				} else if mode == v1beta1.PlacementModeSplit {
					if diff := cmp.Diff(ptr.To(1), member.Spec.Engine.MinReplicas); diff != "" {
						t.Fatalf("eligible floor (-want +got):\n%s", diff)
					}
				}
			}
			if mode == v1beta1.PlacementModeSplit {
				desired, current := map[string]int32{}, map[string]int32{}
				for _, candidate := range got.Status.Placement.Candidates {
					desired[candidate.Cluster], current[candidate.Cluster] = candidate.Allocation.DesiredReplicas, candidate.Allocation.CurrentReplicas
				}
				if diff := cmp.Diff(map[string]int32{"member-a": 1, "member-b": 1}, desired); diff != "" {
					t.Fatalf("assigned shares (-want +got):\n%s", diff)
				}
				if diff := cmp.Diff(map[string]int32{"member-a": 1, "member-b": 0}, current); diff != "" {
					t.Fatalf("applied shares (-want +got):\n%s", diff)
				}
			}
			f.runtimeMode(t, "member-b", constants.OMENative)
			got = f.reconcile(t)
			condition = got.Status.GetCondition(v1beta1.PlacementBackendReady)
			if condition == nil || condition.Status != corev1.ConditionTrue {
				t.Fatalf("recovered backend condition = %+v", condition)
			}
		})
	}
}

func TestBackendWriteRevalidatesInputs(t *testing.T) {
	for _, planned := range []bool{false, true} {
		name := "unplanned"
		if planned {
			name = "planned"
		}
		t.Run(name, func(t *testing.T) {
			for _, tt := range []struct {
				name string
				edit func(*testing.T, *backendFixture)
				race bool
			}{
				{name: "runtime becomes unsupported", edit: func(t *testing.T, f *backendFixture) { f.runtimeMode(t, "member-a", constants.RawDeployment) }},
				{name: "runtime changes during resolution", race: true, edit: func(t *testing.T, f *backendFixture) { f.runtimeMode(t, "member-a", constants.RawDeployment) }},
				{name: "connection changes during resolution", race: true, edit: func(t *testing.T, f *backendFixture) {
					f.connections.m["member-a"] = workloadcluster.NewNeverCachingClient(emptyWorker(testScheme(t)))
				}},
				{name: "source changes during resolution", race: true, edit: func(t *testing.T, f *backendFixture) {
					t.Helper()
					current := &v1beta1.InferenceService{}
					if err := f.reconciler.Get(t.Context(), client.ObjectKeyFromObject(f.source), current); err != nil {
						t.Fatal(err)
					}
					current.Spec.Engine.Runner.Image = "updated-image"
					current.Generation++
					if err := f.reconciler.Update(t.Context(), current); err != nil {
						t.Fatal(err)
					}
				}},
			} {
				t.Run(tt.name, func(t *testing.T) {
					f := newBackendFixture(t, v1beta1.PlacementModeSingle)
					if planned {
						f.source.Spec.Placement.Mode = v1beta1.PlacementModeSplit
						f.source.Spec.Placement.Split = &v1beta1.SplitSpec{Replicas: ptr.To[int32](2)}
						if err := f.reconciler.Update(t.Context(), f.source); err != nil {
							t.Fatal(err)
						}
						f.source.Status.Placement = plannedTestSource().Status.Placement
						if err := f.reconciler.Status().Update(t.Context(), f.source); err != nil {
							t.Fatal(err)
						}
					}
					member := DeriveISVC(f.source, "", "")
					member.Spec.Engine.Runner.Image = "standing-image"
					worker := f.workers["member-a"]
					if err := worker.Create(t.Context(), member); err != nil {
						t.Fatal(err)
					}
					before := member.DeepCopy()
					ctx, err := f.reconciler.preflightBackends(t.Context(), f.source, f.clusters, []string{"member-a", "member-b"})
					if err != nil {
						t.Fatal(err)
					}
					if tt.race {
						changed := false
						cl := fakeclient.Wrap(t, worker, fakeclient.WithInterceptors(interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
							if err := c.Get(ctx, key, obj, opts...); err != nil {
								return err
							}
							if _, runtimeRead := obj.(*v1beta1.ClusterServingRuntime); runtimeRead && !changed {
								changed = true
								tt.edit(t, f)
							}
							return nil
						}}))
						f.connections.m["member-a"] = workloadcluster.NewNeverCachingClient(cl)
					} else {
						tt.edit(t, f)
					}
					if planned {
						err = f.reconciler.placePlannedMember(ctx, f.source, f.source.Status.Placement.Candidates[0], false, nil)
					} else {
						err = f.reconciler.placeOn(ctx, "member-a", f.source, false)
					}
					if err == nil {
						t.Fatal("changed inputs authorized a member mutation")
					}
					got := &v1beta1.InferenceService{}
					if err := worker.Get(t.Context(), client.ObjectKeyFromObject(member), got); err != nil {
						t.Fatal(err)
					}
					if diff := cmp.Diff(before, got); diff != "" {
						t.Fatalf("held member (-want +got):\n%s", diff)
					}
				})
			}
		})
	}
}
