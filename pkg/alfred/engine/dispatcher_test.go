package engine

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	"sigs.k8s.io/ome/pkg/alfred/policy/defrag"
	"sigs.k8s.io/ome/pkg/alfred/policy/tpudefrag"
	"sigs.k8s.io/ome/pkg/alfred/scheduling"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	codec "sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
)

func TestDispatchFingerprintUsesLogicalSourceAcrossEncodings(t *testing.T) {
	// Catches hash parity that ignores the row entirely or hashes only dense storage.
	owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{UID: "owner", Generation: 2}}
	ir := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{UID: "replica", Generation: 3}, Status: v1beta1.InferenceReplicaStatus{
		CurrentRevision: "rev", InstanceStatuses: []v1beta1.OMENativeInstanceStatus{{Index: 7, Phase: v1beta1.OMENativeInstanceReady,
			Incarnation: 2, RunningRevision: "rev", PodCount: 1, ServingPodCount: 1, AvailablePodCount: 1, Admitted: true}},
	}}
	dense, err := dispatchSourceFingerprint(owner, ir, nil, 7, dispatchFingerprintSemantic)
	if err != nil {
		t.Fatal(err)
	}
	columns, err := codec.EncodeColumns(ir.Status.InstanceStatuses, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	marker := v1beta1.InstanceStatusEncodingColumnarV2
	ir.Status.InstanceStatuses = nil
	ir.Status.InstanceStatusEncoding = &marker
	ir.Status.InstanceStatusColumns = columns
	compact, err := dispatchSourceFingerprint(owner, ir, nil, 7, dispatchFingerprintSemantic)
	if err != nil {
		t.Fatal(err)
	}
	if dense != compact {
		t.Fatalf("equivalent logical source changed fingerprint: dense=%s compact=%s", dense, compact)
	}
	ir.Status.InstanceStatusColumns.RunningRevisions = nil
	changed, err := dispatchSourceFingerprint(owner, ir, nil, 7, dispatchFingerprintSemantic)
	if err != nil {
		t.Fatal(err)
	}
	if changed == dense {
		t.Fatal("changed logical source retained fingerprint")
	}
	unknown := v1beta1.InstanceStatusEncoding("Future")
	ir.Status.InstanceStatusEncoding = &unknown
	if fingerprint, err := dispatchSourceFingerprint(owner, ir, nil, 7, dispatchFingerprintSemantic); err == nil || fingerprint != "" {
		t.Fatalf("undecodable source fingerprint = %q, %v; want error", fingerprint, err)
	}
}

func TestDispatcherSubmitsColumnarSourceWithDenseObservation(t *testing.T) {
	// Catches a representation-only change blocking otherwise safe dispatch.
	d, cl, observed, candidate, cfg, arbiter := dispatchFixture(t, false)
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	columns, err := codec.EncodeColumns(ir.Status.InstanceStatuses, 10_000)
	if err != nil {
		t.Fatal(err)
	}
	marker := v1beta1.InstanceStatusEncodingColumnarV2
	ir.Status.InstanceStatuses = nil
	ir.Status.InstanceStatusEncoding = &marker
	ir.Status.InstanceStatusColumns = columns
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), observed, []policy.Candidate{candidate}, cfg, arbiter)
	got := decisionFor(t, decisions, "prod/a")
	if got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("compact source not dispatched once: %+v patches=%d", got, cl.patches)
	}
}

type dispatchClient struct {
	client.Client
	patches         int
	journalWrites   int
	failJournalAt   int
	uncertain       bool
	failBeforeApply bool
	beforePatch     func()
}

func (c *dispatchClient) Update(ctx context.Context, o client.Object, opts ...client.UpdateOption) error {
	if cm, ok := o.(*corev1.ConfigMap); ok && cm.Name == "alfred-dispatch-state" {
		c.journalWrites++
		if c.journalWrites == c.failJournalAt {
			return errors.New("journal unavailable")
		}
	} else {
		return errors.New("unexpected update target")
	}
	return c.Client.Update(ctx, o, opts...)
}
func (c *dispatchClient) Patch(ctx context.Context, o client.Object, patch client.Patch, opts ...client.PatchOption) error {
	if _, ok := o.(*v1beta1.InferenceService); !ok {
		return errors.New("unexpected mutation target")
	}
	c.patches++
	var cm corev1.ConfigMap
	if err := c.Client.Get(ctx, types.NamespacedName{Namespace: "ome", Name: "alfred-dispatch-state"}, &cm); err != nil {
		return err
	}
	if !strings.Contains(cm.Data["state.json"], `"lastAttempt"`) {
		return errors.New("write happened without persisted attempt")
	}
	if c.failBeforeApply {
		return errors.New("connection failed before apply")
	}
	if c.beforePatch != nil {
		c.beforePatch()
	}
	if err := c.Client.Patch(ctx, o, patch, opts...); err != nil {
		return err
	}
	if c.uncertain {
		return errors.New("response lost after applied patch")
	}
	return nil
}

func dispatchFixture(t *testing.T, gang bool) (*Dispatcher, *dispatchClient, *snapshot.ClusterSnapshot, policy.Candidate, *config.Config, *Arbiter) {
	t.Helper()
	snap, r, c := predictionScenario(t, gang)
	cl := &dispatchClient{Client: r.Reader.(client.Client)}
	if err := cl.Client.Create(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ome", Name: "alfred-dispatch-state"}, Data: map[string]string{"state.json": `{"version":"v1","entries":[]}`}}); err != nil {
		t.Fatal(err)
	}
	c.Executable, c.AdvisoryReason, c.FootprintGPUs = true, "", 1
	// Generic dispatcher tests exercise journal/CAS/identity behavior through
	// a synthetic maintenance policy, not defragmentation authorization. Real defrag tests
	// replace this policy and obtain candidates from an actual GPU distribution.
	c.Policy, c.Reason = "nodehealth", policy.ReasonNodeMaintenance
	c.HintTargetNodes = []string{"target"}
	c.PlacementTargetNodes = []string{"target", "target-worker"}
	cfg, err := config.Load([]byte(schedulingProfilesYAML + "mode: execute\n"))
	if err != nil {
		t.Fatal(err)
	}
	if gang {
		cfg.Scheduling.Profiles["ome-scheduler"] = cfg.Scheduling.Profiles["custom-gang"]
	}
	d := &Dispatcher{Reader: cl.Client, Client: cl, Namespace: "ome", Now: func() time.Time { return testNow },
		Guard: func(context.Context) error { return nil }, Options: DispatchOptions{APIVersion: "v1", AcknowledgementTimeout: 2 * time.Minute, FailureBackoff: 5 * time.Minute},
		Policies: []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}, Simulator: simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
			return feasiblePrediction(r), nil
		})}
	return d, cl, snap, c, cfg, &Arbiter{Ledger: NewLedger()}
}

func TestDispatcherSubmitsWholeInstanceWithWriteAheadJournal(t *testing.T) {
	for _, gang := range []bool{false, true} {
		t.Run(map[bool]string{false: "single", true: "gang"}[gang], func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, gang)
			d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
				want := 1
				if gang {
					want = 2
				}
				if len(r.SourcePods) != want || len(r.ReplacementPods) != want || len(r.ExcludedNodes) != 1 || r.ExcludedNodes[0] != "source" {
					t.Fatalf("not actual whole-instance request: %+v", r)
				}
				return feasiblePrediction(r), nil
			})
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus != "submitted" || got.RequestUUID == "" || cl.patches != 1 {
				t.Fatalf("not submitted exactly once: %+v patches=%d", got, cl.patches)
			}
			_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if len(j.Entries) != 1 || j.Entries[0].Phase != "submitted" || j.Entries[0].LastAttempt == nil {
				t.Fatalf("bad durable state: %+v", j)
			}
			// Simulate leader replacement; the same observed source must not generate a new UUID.
			d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, &Arbiter{Ledger: NewLedger()})
			if cl.patches != 1 {
				t.Fatalf("duplicate request after restart: %d", cl.patches)
			}
		})
	}
}

func TestDispatcherUnchangedEmptyJournalDoesNotWrite(t *testing.T) {
	for _, mode := range []string{"idle", "recommend-only", "guard-withheld", "opt-in-disabled"} {
		t.Run(mode, func(t *testing.T) {
			d, cl, observed, c, cfg, arbiter := dispatchFixture(t, false)
			candidates := []policy.Candidate{c}
			switch mode {
			case "idle":
				candidates = nil
			case "recommend-only":
				cfg.Mode = config.ModeRecommendOnly
			case "guard-withheld":
				d.Guard = func(context.Context) error { return errors.New("guard unavailable") }
			case "opt-in-disabled":
				d.Options.APIVersion = ""
			}
			before, _, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				d.Execute(context.Background(), observed, candidates, cfg, arbiter)
			}
			after, _, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if cl.journalWrites != 0 || cl.patches != 0 || before.ResourceVersion != after.ResourceVersion || before.Data["state.json"] != after.Data["state.json"] {
				t.Fatalf("unchanged cycle rewrote empty state: updates=%d patches=%d resourceVersions=%s/%s", cl.journalWrites, cl.patches, before.ResourceVersion, after.ResourceVersion)
			}
		})
	}
}

func TestDispatcherSubmitsRealDefragmentationCandidate(t *testing.T) {
	d, cl, _, _, cfg, arbiter := dispatchFixture(t, false)
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.InstanceStatuses[0].TargetRevision = ""
	ir.Status.Replicas, ir.Status.ReadyReplicas, ir.Status.ServingReplicas = 1, 1, 1
	ir.Status.AvailableReplicas, ir.Status.UpdatedReplicas, ir.Status.UpdatedReadyReplicas = 1, 1, 1
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	// Moving the one-GPU source into this one-GPU hole frees an entire node.
	occupant := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "other-occupant", UID: "other-occupant"},
		Spec: corev1.PodSpec{NodeName: "target", SchedulerName: "default-scheduler", Containers: []corev1.Container{{Name: "other", Image: "example.invalid/other:v1",
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{"nvidia.com/gpu": resource.MustParse("7")}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning}}
	if err := cl.Client.Create(context.Background(), occupant); err != nil {
		t.Fatal(err)
	}
	*cfg.Policies.Defragmentation.FragmentationThreshold = 0.1
	d.Policies = []policy.Policy{&defrag.Policy{}}
	observed, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	candidates := d.Policies[0].Evaluate(observed, cfg)
	if len(candidates) != 1 || !candidates[0].Executable {
		t.Fatalf("fixture must produce a real executable candidate: %+v", candidates)
	}
	_, decisions := d.Execute(context.Background(), observed, candidates, cfg, arbiter)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("real policy candidate was not dispatched: %+v patches=%d", got, cl.patches)
	}
}

// TestDispatcherMovesSourceAnEarlierMoveCreated checks that a source Pod
// carrying only an earlier move's rules (a one-node hostname and node-name
// exclusion pair and the weight-50 hostname preference) is simulated and dispatched, while a source
// Pod with any other node affinity the template lacks is still withheld
// before the worker. The simulated replacement drops the old move's rules,
// as the consumer does.
func TestDispatcherMovesSourceAnEarlierMoveCreated(t *testing.T) {
	earlierMove := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"earlier-source"}}
	earlierMoveName := corev1.NodeSelectorRequirement{Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"earlier-source"}}
	pinned := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"target"}}
	for _, member := range []string{"source-pod", "source-worker"} {
		for name, required := range map[string][]corev1.NodeSelectorRequirement{
			"earlier move": {earlierMove},
			"pinned":       {earlierMove, pinned},
		} {
			t.Run(member+"/"+name, func(t *testing.T) {
				d, cl, _, c, cfg, arbiter := dispatchFixture(t, member == "source-worker")
				// An earlier move renders its rules on every Pod of the
				// Instance; the pinned rule is on the member alone.
				pods := []string{member}
				if member == "source-worker" {
					pods = append(pods, "source-pod")
				}
				for _, podName := range pods {
					var pod corev1.Pod
					if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: podName}, &pod); err != nil {
						t.Fatal(err)
					}
					if pod.Spec.Affinity == nil {
						pod.Spec.Affinity = &corev1.Affinity{}
					}
					rules := required
					if podName != member {
						rules = []corev1.NodeSelectorRequirement{earlierMove}
					}
					pod.Spec.Affinity.NodeAffinity = &corev1.NodeAffinity{
						RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{MatchExpressions: rules, MatchFields: []corev1.NodeSelectorRequirement{earlierMoveName}}}},
						PreferredDuringSchedulingIgnoredDuringExecution: []corev1.PreferredSchedulingTerm{{Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
							Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"source", "earlier-alternate"},
						}}}}},
					}
					if err := cl.Client.Update(context.Background(), &pod); err != nil {
						t.Fatal(err)
					}
				}
				observed, err := d.freshObservation(context.Background(), cfg)
				if err != nil {
					t.Fatal(err)
				}
				calls := 0
				var simulated scheduling.Request
				d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
					calls++
					simulated = r
					return feasiblePrediction(r), nil
				})
				_, decisions := d.Execute(context.Background(), observed, []policy.Candidate{c}, cfg, arbiter)
				got := decisionFor(t, decisions, "prod/a")
				if name == "pinned" {
					if got.DispatchReason != "SourceUnsupported" || calls != 0 || cl.patches != 0 {
						t.Fatalf("node affinity no move renders reached worker or dispatch: %+v calls=%d patches=%d", got, calls, cl.patches)
					}
					return
				}
				if got.DispatchStatus != "submitted" || calls != 1 || cl.patches != 1 {
					t.Fatalf("a source an earlier move created was not dispatched: %+v calls=%d patches=%d", got, calls, cl.patches)
				}
				for _, replacement := range simulated.ReplacementPods {
					for _, term := range replacement.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
						if slices.ContainsFunc(term.MatchExpressions, func(r corev1.NodeSelectorRequirement) bool { return reflect.DeepEqual(r, earlierMove) }) || len(term.MatchFields) != 0 {
							t.Fatalf("replacement kept the earlier move's exclusion: %+v", term)
						}
					}
					for _, preferred := range replacement.Spec.Affinity.NodeAffinity.PreferredDuringSchedulingIgnoredDuringExecution {
						if slices.Contains(preferred.Preference.MatchExpressions[0].Values, "earlier-alternate") {
							t.Fatalf("replacement kept the earlier move's preference: %+v", preferred)
						}
					}
				}
			})
		}
	}
}

func TestDispatcherRetainsLongCooldownAcrossUnrelatedDispatchAndRestart(t *testing.T) {
	for _, window := range []string{"node", "workload", "override", "full-journal"} {
		t.Run(window, func(t *testing.T) {
			d, cl, snap, c, cfg, arbiter := dispatchFixture(t, false)
			switch window {
			case "node", "full-journal":
				cfg.PerNodeCooldownMinutes = 120
			case "workload":
				cfg.PerWorkloadCooldownMinutes = 120
			case "override":
				owner := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "earlier", UID: "earlier-owner", Annotations: map[string]string{constants.AlfredCooldownMinutesAnnotationKey: "120"}}}
				if err := cl.Client.Create(context.Background(), owner); err != nil {
					t.Fatal(err)
				}
			}
			cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			earlier := cand("prod/earlier", "earlier-source", "earlier-target")
			entry, err := newDispatchEntry(earlier, "earlier-owner", "earlier-engine", "earlier-ir", "fingerprint", testNow.Add(-100*time.Minute))
			if err != nil {
				t.Fatal(err)
			}
			completed := testNow.Add(-90 * time.Minute)
			entry.Phase, entry.CompletedAt, entry.Targets = dispatchCompleted, &completed, []string{"earlier-target"}
			j.Entries = append(j.Entries, entry)
			if window == "full-journal" {
				for len(j.Entries) < dispatchMaxEntries {
					next, err := newDispatchEntry(earlier, "earlier-owner", "earlier-engine", "earlier-ir", "fingerprint", entry.CreatedAt)
					if err != nil {
						t.Fatal(err)
					}
					next.Phase, next.CompletedAt = dispatchCompleted, &completed
					j.Entries = append(j.Entries, next)
				}
			}
			if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
				t.Fatal(err)
			}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, arbiter)
			if window == "full-journal" {
				if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "JournalUnavailable" || cl.patches != 0 {
					t.Fatalf("needed history discarded to make room for a dispatch: %+v patches=%d", got, cl.patches)
				}
				_, restored, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
				if err != nil {
					t.Fatal(err)
				}
				if len(restored.Entries) != dispatchMaxEntries || restored.Entries[0].UUID != entry.UUID {
					t.Fatalf("full journal was mutated on failed append: %+v", restored.Entries)
				}
				return
			}
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("unrelated dispatch failed: %+v", got)
			}
			// A fresh process reconstructs cooldowns exclusively from persisted state.
			_, restored, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			if len(restored.Entries) != 2 || restored.Entries[0].UUID != entry.UUID {
				t.Fatalf("still-needed cooldown history was pruned: %+v", restored.Entries)
			}
			if !journalNodeCooling(restored, "earlier-target", 2*time.Hour, testNow, nil) {
				t.Fatal("restart lost node cooldown history")
			}
		})
	}
}

func TestDispatcherFailsClosedBeforeAnyWorkloadWrite(t *testing.T) {
	for _, name := range []string{"opt-in", "recommend-only", "guard", "journal", "stale", "advisory", "infeasible", "source-changed", "config-changed"} {
		t.Run(name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			switch name {
			case "opt-in":
				d.Options.APIVersion = ""
			case "recommend-only":
				cfg.Mode = config.ModeRecommendOnly
			case "guard":
				d.Guard = func(context.Context) error { return errors.New("guard absent") }
			case "journal":
				cl.failJournalAt = 1
			case "stale":
				snap.Timestamp = testNow.Add(-time.Minute)
			case "advisory":
				c.Executable = false
			case "infeasible":
				d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
					return scheduling.Result{}, errors.New("no placement")
				})
			case "source-changed":
				d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
					var pod corev1.Pod
					if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "source-pod"}, &pod); err != nil {
						t.Fatal(err)
					}
					pod.Spec.Containers[0].Image = "new-image"
					if err := cl.Client.Update(context.Background(), &pod); err != nil {
						t.Fatal(err)
					}
					return feasiblePrediction(r), nil
				})
			case "config-changed":
				d.Store = config.NewStore()
				if _, err := d.Store.Update([]byte(schedulingProfilesYAML + "mode: execute\n")); err != nil {
					t.Fatal(err)
				}
				cfg = d.Store.Get()
				d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
					if _, err := d.Store.Update([]byte(schedulingProfilesYAML + "mode: recommend-only\n")); err != nil {
						t.Fatal(err)
					}
					return feasiblePrediction(r), nil
				})
			}
			d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			if cl.patches != 0 {
				t.Fatalf("unsafe patch on %s", name)
			}
		})
	}
}

func TestDispatcherRejectsUnrepresentableConfiguredCooldowns(t *testing.T) {
	for _, field := range []string{"node", "workload", "health", "placement"} {
		for _, value := range []int{-1, int(math.MaxInt64/int64(time.Minute)) + 1} {
			t.Run(fmt.Sprintf("%s/%d", field, value), func(t *testing.T) {
				d, cl, snap, c, cfg, arbiter := dispatchFixture(t, false)
				switch field {
				case "node":
					cfg.PerNodeCooldownMinutes = value
				case "workload":
					cfg.PerWorkloadCooldownMinutes = value
				case "health":
					cfg.Policies.NodeHealth.HealthCooldownFloorMinutes = value
				case "placement":
					cfg.RecentPlacementCooldownMinutes = value
				}
				_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, arbiter)
				if got := decisionFor(t, decisions, "prod/a"); got.DispatchReason != "InvalidCooldown" || cl.patches != 0 {
					t.Fatalf("unsafe duration reached dispatch: %+v patches=%d", got, cl.patches)
				}
				_, journal, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
				if err != nil || len(journal.Entries) != 0 {
					t.Fatalf("invalid cooldown created a durable intent: journal=%+v err=%v", journal, err)
				}
			})
		}
	}
}

func TestDispatcherRetryKeepsExactUUIDAndPayload(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	cl.failBeforeApply = true
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, before, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if len(before.Entries) != 1 {
		t.Fatalf("missing durable intent: %+v", before)
	}
	cl.failBeforeApply = false
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, &Arbiter{Ledger: NewLedger()})
	var owner v1beta1.InferenceService
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	e := before.Entries[0]
	if owner.Annotations[migrationRequestPrefix+e.UUID] != e.Payload || cl.patches != 2 {
		t.Fatalf("retry changed intent: %+v patches=%d", owner.Annotations, cl.patches)
	}
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || got.RequestUUID != e.UUID {
		t.Fatalf("retry result: %+v", got)
	}
}

func setPlacementPause(t *testing.T, cl client.Client, ownerOnly bool) {
	t.Helper()
	if ownerOnly {
		var owner v1beta1.InferenceService
		if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a"}, &owner); err != nil {
			t.Fatal(err)
		}
		if owner.Annotations == nil {
			owner.Annotations = map[string]string{}
		}
		owner.Annotations[constants.PlacementOriginUID] = "source"
		owner.Annotations[constants.PlacementExecution] = `{"planID":"plan","revision":1,"sourceUID":"source","clusterUID":"cluster","pauseSurge":true}`
		if err := cl.Update(context.Background(), &owner); err != nil {
			t.Fatal(err)
		}
		return
	}
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Spec.PlacementExecution = &v1beta1.PlacementExecutionPolicy{PlanID: "plan", Revision: 1, SourceUID: "source", ClusterUID: "cluster", PauseSurge: true}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
}

func TestDispatcherWithholdsPlacementPausedRequests(t *testing.T) {
	for _, ownerOnly := range []bool{false, true} {
		for _, when := range []string{"before-preflight", "during-simulation", "prepared-retry"} {
			t.Run(fmt.Sprintf("ownerOnly=%t/%s", ownerOnly, when), func(t *testing.T) {
				d, cl, snap, c, cfg, a := dispatchFixture(t, false)
				wantEntries, wantPatches := 0, 0
				simulations := 0
				d.Simulator = simulationFunc(func(_ context.Context, r scheduling.Request) (scheduling.Result, error) {
					simulations++
					if when == "during-simulation" {
						setPlacementPause(t, cl.Client, ownerOnly)
					}
					return feasiblePrediction(r), nil
				})
				if when == "prepared-retry" {
					cl.failBeforeApply = true
					d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
					cl.failBeforeApply = false
					wantEntries, wantPatches = 1, 1
				}
				if when != "during-simulation" {
					setPlacementPause(t, cl.Client, ownerOnly)
				}
				_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
				got := decisionFor(t, decisions, "prod/a")
				if got.DispatchStatus == "submitted" || cl.patches != wantPatches {
					t.Fatalf("paused request submitted: %+v patches=%d", got, cl.patches)
				}
				_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
				if err != nil || len(j.Entries) != wantEntries {
					t.Fatalf("unexpected journal: %+v, %v", j, err)
				}
				if when == "during-simulation" && simulations != 1 {
					t.Fatalf("simulations = %d, want 1", simulations)
				}
			})
		}
	}
}

func TestDispatcherReconcilesSubmittedMigrationDuringPlacementPause(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil || len(j.Entries) != 1 {
		t.Fatalf("missing submitted request: %+v %v", j, err)
	}
	id := j.Entries[0].UUID
	setPlacementPause(t, cl.Client, true)
	setPlacementPause(t, cl.Client, false)
	for _, phase := range []v1beta1.MigrationPhase{v1beta1.MigrationPhaseAccepted, v1beta1.MigrationPhaseCompleted} {
		var ir v1beta1.InferenceReplica
		if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
			t.Fatal(err)
		}
		ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source", Phase: phase, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour))}}
		want := "acknowledged"
		if phase.Terminal() {
			done, success := metav1.NewTime(testNow.Add(time.Minute)), true
			d.Now = func() time.Time { return testNow.Add(time.Minute) }
			ir.Status.Migrations[0].CompletedAt, ir.Status.Migrations[0].Succeeded = &done, &success
			want = "completed"
		}
		if err := cl.Client.Update(context.Background(), &ir); err != nil {
			t.Fatal(err)
		}
		_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
		if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != want || got.RequestUUID != id {
			t.Fatalf("paused reconciliation: %+v, want %s with same UUID", got, want)
		}
	}
	if cl.patches != 1 {
		t.Fatalf("submitted a duplicate request: patches=%d", cl.patches)
	}
}

func TestDispatcherAcknowledgementHonorsAPITimestampPrecision(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	now := testNow.Add(100 * time.Millisecond)
	d.Now = func() time.Time { return now }
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if len(j.Entries) != 1 {
		t.Fatalf("no request: %+v", j)
	}
	e := j.Entries[0]
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source", Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour))}}
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Second)
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "acknowledged" {
		t.Fatalf("valid second-precision acknowledgement lost: %+v", got)
	}
	_, j, err = loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if j.Entries[0].AcknowledgedAt == nil {
		t.Fatal("acknowledgement not durable")
	}
}

func TestDispatcherUncertainWriteStaysPendingAndLateStatusResolves(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	cl.uncertain = true
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	if len(j.Entries) != 1 || cl.patches != 1 {
		t.Fatalf("missing uncertain intent: %+v patches=%d", j, cl.patches)
	}
	id := j.Entries[0].UUID
	d.Now = func() time.Time { return testNow.Add(3 * time.Minute) }
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "stalled" || got.RequestUUID != id {
		t.Fatalf("timeout treated as cancellation: %+v", got)
	}
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	done := metav1.NewTime(testNow.Add(3 * time.Minute))
	success := true
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source", Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	_, decisions = d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "completed" {
		t.Fatalf("late terminal status not reconciled: %+v", got)
	}
	if cl.patches != 1 {
		t.Fatalf("new UUID submitted after uncertain write: %d", cl.patches)
	}
}

// The pass that observes a terminal request reports the reason the journal
// records. Neither a candidate for the moved source nor the reported request
// itself is preflighted again in that pass.
func TestDispatcherReportsTerminalRequestWithJournalReason(t *testing.T) {
	for _, tc := range []struct {
		name  string
		stale bool
	}{
		{name: "no candidate"},
		{name: "candidate from an older snapshot", stale: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
			if err != nil || len(j.Entries) != 1 {
				t.Fatalf("missing submitted request: %+v %v", j, err)
			}
			id := j.Entries[0].UUID
			var ir v1beta1.InferenceReplica
			if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			now := testNow.Add(10 * time.Second)
			d.Now = func() time.Time { return now }
			done, success := metav1.NewTime(now), true
			ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: id, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source", Phase: v1beta1.MigrationPhaseCompleted, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
			if err := cl.Client.Update(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			var candidates []policy.Candidate
			if tc.stale {
				candidates = []policy.Candidate{c}
			}
			_, decisions := d.Execute(context.Background(), snap, candidates, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus != "completed" || got.RequestUUID != id || got.DispatchReason != "TerminalStatusObserved" {
				t.Fatalf("terminal request reported as %s (%s) uuid=%s, want completed (TerminalStatusObserved) uuid=%s", got.DispatchStatus, got.DispatchReason, got.RequestUUID, id)
			}
			if cl.patches != 1 {
				t.Fatalf("submitted another request: patches=%d", cl.patches)
			}
		})
	}
}

// journalMove is a terminal entry for the workload's engine instance 0, moved
// from source for reason.
func journalMove(t *testing.T, workload, source, reason string, success bool, completed time.Time) dispatchEntry {
	t.Helper()
	c := cand(workload, source, "elsewhere")
	c.Reason = reason
	if reason == policy.ReasonTPUFragmentation {
		c.HintTargetNodes = nil
	}
	uid := types.UID(workload + "-uid")
	if workload == "prod/a" {
		uid = "isvc-uid" // predictionScenario's InferenceService
	}
	e, err := newDispatchEntry(c, uid, "engine", "ir-uid", "fingerprint", completed.Add(-30*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase, e.CompletedAt, e.Reason = dispatchFailed, &completed, "TerminalStatusObserved"
	if success {
		e.Phase = dispatchCompleted
	}
	return e
}

func saveJournalEntries(t *testing.T, cl client.Client, entries ...dispatchEntry) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.Entries = append(j.Entries, entries...)
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

func TestDispatcherDoesNotRetryAFailedTPUDefragmentationMove(t *testing.T) {
	// The replacement could not pull its image and the move failed. 50
	// minutes later the per-workload cooldown has passed and the drain
	// offers the same instance from the same node again.
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	c.Policy, c.Reason = tpudefrag.PolicyName, policy.ReasonTPUFragmentation
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	failed := testNow.Add(-50 * time.Minute)
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, failed))

	// A new leader's first pass already rejects it, though admission runs
	// before the journal is read; so does every later pass.
	for pass := range 2 {
		snap, err := d.freshObservation(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
		if got := decisionFor(t, decisions, "prod/a"); cl.patches != 0 || got.Admitted || got.Reason != RejectRecentMoveFailed {
			t.Fatalf("pass %d did not reject the failed move: %+v patches=%d", pass+1, got, cl.patches)
		}
	}

	// A day after the failure the move may be tried again.
	d.Now = func() time.Time { return failed.Add(failedMoveHoldoff) }
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("move not submitted after the holdoff: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherEndsAHoldoffTheJournalNoLongerHolds(t *testing.T) {
	// The ledger still holds prod/a off, but the journal shows a later
	// successful move: the same pass admits and submits the move.
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	c.Policy, c.Reason = tpudefrag.PolicyName, policy.ReasonTPUFragmentation
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	failed := journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, testNow.Add(-3*time.Hour))
	saveJournalEntries(t, cl.Client, failed, journalMove(t, "prod/a", "other", policy.ReasonNodeMaintenance, true, testNow.Add(-2*time.Hour)))
	a.Ledger.failedMoves = map[types.NamespacedName]map[types.UID]time.Time{failed.Workload: {failed.WorkloadUID: *failed.CompletedAt}}
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("move not submitted after a later success: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherDoesNotHoldOffARecreatedWorkload(t *testing.T) {
	// prod/a was deleted and recreated after its move failed; the new object
	// has never failed a move.
	d, cl, _, c, cfg, a := dispatchFixture(t, false)
	c = tpuSliceCandidate(c)
	c.Policy, c.Reason = tpudefrag.PolicyName, policy.ReasonTPUFragmentation
	d.Policies = []policy.Policy{&stubPolicy{out: []policy.Candidate{c}}}
	failed := journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, testNow.Add(-50*time.Minute))
	failed.WorkloadUID = "deleted-isvc-uid"
	saveJournalEntries(t, cl.Client, failed)
	snap, err := d.freshObservation(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("recreated workload held off by its predecessor's failure: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherStillEvacuatesAfterAFailedMove(t *testing.T) {
	// The fixture's candidate is a maintenance evacuation of the same source.
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	saveJournalEntries(t, cl.Client, journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, testNow.Add(-50*time.Minute)))
	_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || cl.patches != 1 {
		t.Fatalf("evacuation held off by a failed defragmentation move: %+v patches=%d", got, cl.patches)
	}
}

func TestDispatcherKeepsFailedDefragmentationMovesForTheHoldoff(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	twoHours := testNow.Add(-2 * time.Hour)
	held := journalMove(t, "prod/held", "n1", policy.ReasonTPUFragmentation, false, twoHours)
	gpu := journalMove(t, "prod/gpu", "n2", policy.ReasonFragmentation, false, twoHours)
	evacuated := journalMove(t, "prod/evacuated", "n3", policy.ReasonNodeMaintenance, false, twoHours)
	superseded := journalMove(t, "prod/recovered", "n4", policy.ReasonTPUFragmentation, false, twoHours.Add(-time.Hour))
	recovered := journalMove(t, "prod/recovered", "n5", policy.ReasonNodeUnhealthy, true, twoHours)
	expired := journalMove(t, "prod/expired", "n6", policy.ReasonTPUFragmentation, false, testNow.Add(-failedMoveHoldoff))
	// A later failed evacuation does not end the holdoff.
	stillHeld := journalMove(t, "prod/stillheld", "n8", policy.ReasonTPUFragmentation, false, twoHours.Add(-time.Hour))
	alsoFailed := journalMove(t, "prod/stillheld", "n9", policy.ReasonNodeMaintenance, false, twoHours)
	saveJournalEntries(t, cl.Client, held, gpu, evacuated, superseded, recovered, expired, stillHeld, alsoFailed)
	// Ten moves inside the horizon, so the older entries above stay only for
	// the holdoff.
	for i := range 10 {
		saveJournalEntries(t, cl.Client, journalMove(t, "prod/recent", "n7", policy.ReasonTPUFragmentation, true, testNow.Add(-time.Duration(50-i)*time.Minute)))
	}

	// A new dispatch prunes history older than the one-hour horizon.
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	_, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	kept := map[string]bool{}
	for _, e := range j.Entries {
		kept[e.UUID] = true
	}
	for name, want := range map[string]struct {
		e    dispatchEntry
		kept bool
	}{
		"failed TPU defragmentation move":    {held, true},
		"failed GPU defragmentation move":    {gpu, true},
		"failed evacuation":                  {evacuated, false},
		"failure followed by a success":      {superseded, false},
		"newer success":                      {recovered, false},
		"failure older than the holdoff":     {expired, false},
		"failure before a failed evacuation": {stillHeld, true},
		"the later failed evacuation":        {alsoFailed, false},
	} {
		if kept[want.e.UUID] != want.kept {
			t.Errorf("%s kept = %t, want %t", name, kept[want.e.UUID], want.kept)
		}
	}
	// A new leader reads the holdoff back from the journal.
	next := NewLedger()
	next.failedMoves = journalFailedMoves(j)
	for _, e := range []dispatchEntry{held, stillHeld} {
		if !next.RecentMoveFailed(e.Workload, e.WorkloadUID, testNow) {
			t.Fatalf("the holdoff of %s did not survive pruning", e.Workload)
		}
	}
}

func appendJournal(t *testing.T, cl client.Client, entries ...dispatchEntry) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	j.Entries = append(j.Entries, entries...)
	if err := saveDispatchJournal(context.Background(), cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

// finishLiveMove journals a submitted request for the fixture's source and
// publishes its terminal status at `at`, so the next pass reconciles exactly
// one new outcome.
func finishLiveMove(t *testing.T, d *Dispatcher, cl client.Client, success bool, at time.Time) {
	t.Helper()
	e, err := newDispatchEntry(cand("prod/a", "source", "target"), "isvc-uid", "a-engine", "ir-uid", "fingerprint", at.Add(-10*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	e.Phase = dispatchSubmitted
	appendJournal(t, cl, e)
	var ir v1beta1.InferenceReplica
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	phase := v1beta1.MigrationPhaseFailed
	if success {
		phase = v1beta1.MigrationPhaseCompleted
	}
	done := metav1.NewTime(at)
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: e.UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source",
		Phase: phase, StartedAt: metav1.NewTime(at.Add(-9 * time.Minute)), Deadline: metav1.NewTime(at.Add(time.Hour)), CompletedAt: &done, Succeeded: &success}}
	if err := cl.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	d.Now = func() time.Time { return at }
}

// liveOutcomes has a leader reconcile one live move per outcome, 20 minutes
// apart from start, and returns when the last one finished.
func liveOutcomes(t *testing.T, d *Dispatcher, cl client.Client, snap *snapshot.ClusterSnapshot, cfg *config.Config, leader *Arbiter, start time.Time, outcomes ...bool) time.Time {
	t.Helper()
	at := start
	for _, success := range outcomes {
		at = at.Add(20 * time.Minute)
		finishLiveMove(t, d, cl, success, at)
		d.Execute(context.Background(), snap, nil, cfg, leader)
	}
	return at
}

func journalConfigMap(t *testing.T, cl client.Client) *corev1.ConfigMap {
	t.Helper()
	var cm corev1.ConfigMap
	if err := cl.Get(context.Background(), types.NamespacedName{Namespace: "ome", Name: dispatchStateName}, &cm); err != nil {
		t.Fatal(err)
	}
	return &cm
}

func TestDispatcherNewLeaderKeepsBreakerWindow(t *testing.T) {
	// Failed, failed, failed, completed trips an empty window. A new leader
	// used to start with one; the successes the previous leader saw keep the
	// breaker closed.
	for _, earlier := range []int{0, 7} {
		t.Run(fmt.Sprintf("%d-earlier-successes", earlier), func(t *testing.T) {
			d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
			start := testNow.Add(-4 * time.Hour)
			previous := make([]bool, earlier)
			for i := range previous {
				previous[i] = true
			}
			start = liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, start, previous...)
			leader := &Arbiter{Ledger: NewLedger()}
			liveOutcomes(t, d, cl.Client, snap, cfg, leader, start, false, false, false, true)
			if got, want := leader.Ledger.BreakerOpen(d.now()), earlier == 0; got != want {
				t.Fatalf("breaker open = %t, want %t after %d earlier successes", got, want, earlier)
			}
		})
	}
}

func TestDispatcherNewLeaderMatchesLiveBreakerAfterPrune(t *testing.T) {
	// Five successes, five failures, two successes: the live window never
	// holds more than five failures in ten, so it never trips. A dispatch
	// prunes the first success before the last outcome. Replaying what the
	// journal still holds would trip at the fifth failure (5 of 9) and hold
	// the new leader until 20 minutes after the restart.
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	live := &Arbiter{Ledger: NewLedger()}
	start := testNow.Add(-5 * time.Hour)
	last := liveOutcomes(t, d, cl.Client, snap, cfg, live, start, true, true, true, true, true, false, false, false, false, false, true)
	cm, j, err := loadDispatchJournal(context.Background(), cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	pruneDispatchHistory(j, time.Hour, start.Add(20*time.Minute+2*time.Hour))
	if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	last = liveOutcomes(t, d, cl.Client, snap, cfg, live, last, true)
	if live.Ledger.BreakerOpen(last) {
		t.Fatal("fixture: the live breaker must stay closed")
	}
	restart := last.Add(time.Minute)
	d.Now = func() time.Time { return restart }
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if leader.Ledger.BreakerOpen(restart) {
		t.Fatalf("new leader's breaker open until %s; the live breaker never tripped", leader.Ledger.BreakerOpenUntil())
	}
	if got, want := fmt.Sprint(leader.Ledger.outcomes), fmt.Sprint(live.Ledger.outcomes); got != want {
		t.Fatalf("new leader's window = %s, want the live window %s", got, want)
	}
}

func TestDispatcherNewLeaderRestoresTrip(t *testing.T) {
	for _, mode := range []string{config.ModeExecute, config.ModeRecommendOnly} {
		t.Run(mode, func(t *testing.T) {
			d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
			tripped := liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-2*time.Hour), true, false, false, false)
			cfg.Mode = mode
			restart := tripped.Add(15 * time.Minute)
			d.Now = func() time.Time { return restart }
			leader := &Arbiter{Ledger: NewLedger()}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus == "submitted" || cl.patches != 0 {
				t.Fatalf("new leader dispatched through a trip: %+v patches=%d", got, cl.patches)
			}
			// The first pass already reports the restored trip at admission.
			if got.Admitted || got.Reason != RejectCircuitBreakerOpen {
				t.Fatalf("first pass decision = admitted %v reason %q, want rejected %s", got.Admitted, got.Reason, RejectCircuitBreakerOpen)
			}
			// The trip ends a pause after the outcome that caused it, not a
			// full pause after the restart.
			resume := tripped.Add(breakerPause)
			if until := leader.Ledger.BreakerOpenUntil(); !until.Equal(resume) {
				t.Fatalf("breaker open until %s, want %s", until, resume)
			}
			if len(leader.Ledger.outcomes) != 0 {
				t.Fatalf("window after a trip = %v, want empty", leader.Ledger.outcomes)
			}
		})
	}
}

func TestDispatcherNewLeaderLetsStaleTripExpire(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	tripped := liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-5*time.Hour), true, false, false, false)
	restart := tripped.Add(2 * breakerPause)
	d.Now = func() time.Time { return restart }
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if leader.Ledger.BreakerOpen(restart) {
		t.Fatalf("a trip older than the pause must not hold the new leader: open until %s", leader.Ledger.BreakerOpenUntil())
	}
}

func TestDispatcherCountsEachOutcomeOnce(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	leader := &Arbiter{Ledger: NewLedger()}
	last := liveOutcomes(t, d, cl.Client, snap, cfg, leader, testNow.Add(-2*time.Hour), true, true, true)
	finishLiveMove(t, d, cl.Client, true, last.Add(20*time.Minute))
	window := func(l *Ledger, pass string, want int) {
		t.Helper()
		if got := len(l.outcomes); got != want {
			t.Fatalf("%s: window holds %d outcomes, want %d", pass, got, want)
		}
	}
	// The write that would make the live outcome terminal fails: neither the
	// leader nor the checkpoint counts it.
	cl.failJournalAt = cl.journalWrites + 1
	d.Execute(context.Background(), snap, nil, cfg, leader)
	window(leader.Ledger, "failed reconciliation write", 3)
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "retried write on a new leader", 4)
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "unchanged journal", 4)
	// The checkpoint is restored once per leader.
	window(leader.Ledger, "old leader", 3)
	d.Execute(context.Background(), snap, nil, cfg, next)
	window(next.Ledger, "second pass", 4)
}

func TestDispatcherRestoresBreakerOnFirstLoadablePass(t *testing.T) {
	d, cl, snap, _, cfg, _ := dispatchFixture(t, false)
	liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-2*time.Hour), true, true)
	cm := journalConfigMap(t, cl.Client)
	valid := cm.Data[dispatchStateKey]
	cm.Data[dispatchStateKey] = "{}"
	if err := cl.Client.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	leader := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 0 {
		t.Fatalf("outcomes restored without a loadable journal: %v", leader.Ledger.outcomes)
	}
	cm = journalConfigMap(t, cl.Client)
	cm.Data[dispatchStateKey] = valid
	if err := cl.Client.Update(context.Background(), cm); err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, leader)
	if len(leader.Ledger.outcomes) != 2 {
		t.Fatalf("breaker not restored once the journal loaded: %v", leader.Ledger.outcomes)
	}
}

func TestDispatcherCarriesBreakerThroughOtherJournalWrites(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-4*time.Hour), true, true, true)
	// A new dispatch writes the journal several times without recording an
	// outcome; the checkpoint must stay valid through each write.
	d.Now = func() time.Time { return testNow }
	if _, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a); decisionFor(t, decisions, "prod/a").DispatchStatus != "submitted" {
		t.Fatalf("fixture dispatch failed: %+v", decisions)
	}
	next := &Arbiter{Ledger: NewLedger()}
	d.Execute(context.Background(), snap, nil, cfg, next)
	if len(next.Ledger.outcomes) != 3 {
		t.Fatalf("next leader restored %v, want 3 outcomes", next.Ledger.outcomes)
	}
}

func TestDispatcherIgnoresUnusableBreakerCheckpoint(t *testing.T) {
	for name, corrupt := range map[string]func(*corev1.ConfigMap){
		// An older Alfred rewrote the journal and left the annotation as it was.
		"journal changed": func(cm *corev1.ConfigMap) {
			cm.Data[dispatchStateKey] = `{"version":"v1","entries":[]}`
		},
		"malformed": func(cm *corev1.ConfigMap) {
			cm.Annotations[dispatchBreakerAnnotation] = "{"
		},
		"unknown outcome": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			cp.Outcomes = "FFFX"
			setCheckpoint(t, cm, cp)
		},
		"window too long": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			cp.Outcomes = "SSSSSSSSSSS"
			setCheckpoint(t, cm, cp)
		},
		"pause too long": func(cm *corev1.ConfigMap) {
			cp := mustCheckpoint(t, cm)
			until := testNow.Add(breakerPause + time.Minute)
			cp.Until = &until
			setCheckpoint(t, cm, cp)
		},
	} {
		t.Run(name, func(t *testing.T) {
			d, cl, snap, c, cfg, _ := dispatchFixture(t, false)
			liveOutcomes(t, d, cl.Client, snap, cfg, &Arbiter{Ledger: NewLedger()}, testNow.Add(-3*time.Hour), false, false, false)
			cm := journalConfigMap(t, cl.Client)
			corrupt(cm)
			if err := cl.Client.Update(context.Background(), cm); err != nil {
				t.Fatal(err)
			}
			d.Now = func() time.Time { return testNow }
			leader := &Arbiter{Ledger: NewLedger()}
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, leader)
			if len(leader.Ledger.outcomes) != 0 || leader.Ledger.BreakerOpen(testNow) {
				t.Fatalf("restored an unusable checkpoint: window %v, open until %s", leader.Ledger.outcomes, leader.Ledger.BreakerOpenUntil())
			}
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" {
				t.Fatalf("an unusable checkpoint must not withhold dispatch: %+v", got)
			}
		})
	}
}

func mustCheckpoint(t *testing.T, cm *corev1.ConfigMap) breakerCheckpoint {
	t.Helper()
	cp, ok := decodeBreakerCheckpoint(cm.Annotations[dispatchBreakerAnnotation])
	if !ok {
		t.Fatalf("no checkpoint on the journal: %v", cm.Annotations)
	}
	return cp
}

func setCheckpoint(t *testing.T, cm *corev1.ConfigMap, cp breakerCheckpoint) {
	t.Helper()
	raw, err := encodeBreakerCheckpoint(cp)
	if err != nil {
		t.Fatal(err)
	}
	cm.Annotations[dispatchBreakerAnnotation] = raw
}

func loadTestJournal(t *testing.T, cl client.Client) (*corev1.ConfigMap, *dispatchJournal) {
	t.Helper()
	cm, j, err := loadDispatchJournal(context.Background(), cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	return cm, j
}

// unwrittenRequest leaves one journaled request whose submission stopped
// before its write: the write that records the attempt fails, so no request
// annotation is ever written for its UUID.
func unwrittenRequest(t *testing.T, d *Dispatcher, cl *dispatchClient, snap *snapshot.ClusterSnapshot, c policy.Candidate, cfg *config.Config, a *Arbiter) dispatchEntry {
	t.Helper()
	cl.failJournalAt = cl.journalWrites + 2
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, j := loadTestJournal(t, cl.Client)
	if len(j.Entries) != 1 || j.Entries[0].Phase != dispatchPrepared || j.Entries[0].LastAttempt != nil || cl.patches != 0 {
		t.Fatalf("want one unwritten request: %+v patches=%d", j, cl.patches)
	}
	return j.Entries[0]
}

// A request whose submission stopped before its write was never written, so
// the consumer can never acknowledge it. Past the acknowledgement timeout the
// journal forgets it rather than holding the serial limit, and it counts as
// no move: no failure backoff and no breaker outcome.
func TestDispatcherForgetsARequestItNeverWrote(t *testing.T) {
	for _, tc := range []struct {
		name    string
		stalled bool
	}{
		{name: "prepared"},
		{name: "stalled by an earlier leader", stalled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			first := unwrittenRequest(t, d, cl, snap, c, cfg, a)
			if tc.stalled {
				cm, j := loadTestJournal(t, cl.Client)
				j.Entries[0].Phase, j.Entries[0].Reason = dispatchStalled, "AcknowledgementTimeout"
				if err := saveDispatchJournal(context.Background(), cl.Client, cm, j); err != nil {
					t.Fatal(err)
				}
			}
			later := testNow.Add(3 * time.Minute)
			d.Now = func() time.Time { return later }
			snap.Timestamp = later
			_, decisions := d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			got := decisionFor(t, decisions, "prod/a")
			if got.DispatchStatus != "submitted" || got.RequestUUID == first.UUID || cl.patches != 1 {
				t.Fatalf("unwritten request still holds the serial limit: %+v patches=%d", got, cl.patches)
			}
			_, j := loadTestJournal(t, cl.Client)
			if len(j.Entries) != 1 || j.Entries[0].UUID == first.UUID || j.Entries[0].Phase != dispatchSubmitted {
				t.Fatalf("unwritten request kept: %+v", j.Entries)
			}
			if j.BackoffUntil != nil || len(a.Ledger.outcomes) != 0 {
				t.Fatalf("unwritten request counted as a move: backoff=%v outcomes=%v", j.BackoffUntil, a.Ledger.outcomes)
			}
		})
	}
}

// An unwritten request whose InferenceService is gone is forgotten at once:
// it can be neither retried nor answered.
func TestDispatcherForgetsAnUnwrittenRequestWhoseWorkloadIsGone(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	unwrittenRequest(t, d, cl, snap, c, cfg, a)
	var owner v1beta1.InferenceService
	if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
		t.Fatal(err)
	}
	if err := cl.Client.Delete(context.Background(), &owner); err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, a)
	_, j := loadTestJournal(t, cl.Client)
	if len(j.Entries) != 0 || j.BackoffUntil != nil || len(a.Ledger.outcomes) != 0 || cl.patches != 0 {
		t.Fatalf("unwritten request of a deleted workload kept or counted: %+v outcomes=%v patches=%d", j, a.Ledger.outcomes, cl.patches)
	}
}

// Before its acknowledgement timeout an unwritten request is still retried
// under its own UUID after a fresh preflight.
func TestDispatcherRetriesAnUnwrittenRequestBeforeItsTimeout(t *testing.T) {
	d, cl, snap, c, cfg, a := dispatchFixture(t, false)
	first := unwrittenRequest(t, d, cl, snap, c, cfg, a)
	_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
	if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "submitted" || got.RequestUUID != first.UUID || cl.patches != 1 {
		t.Fatalf("unwritten request not retried under its UUID: %+v patches=%d", got, cl.patches)
	}
}

// acknowledgedRequest submits the fixture's move and has the consumer accept
// it.
func acknowledgedRequest(t *testing.T, d *Dispatcher, cl *dispatchClient, snap *snapshot.ClusterSnapshot, c policy.Candidate, cfg *config.Config, a *Arbiter) dispatchEntry {
	t.Helper()
	d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
	_, j := loadTestJournal(t, cl.Client)
	if len(j.Entries) != 1 || cl.patches != 1 {
		t.Fatalf("missing submitted request: %+v patches=%d", j, cl.patches)
	}
	var ir v1beta1.InferenceReplica
	if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
		t.Fatal(err)
	}
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: j.Entries[0].UUID, Trigger: v1beta1.MigrationTriggerManual, SourceInstance: 0, FromNode: "source", Phase: v1beta1.MigrationPhaseAccepted, StartedAt: metav1.NewTime(testNow), Deadline: metav1.NewTime(testNow.Add(time.Hour))}}
	if err := cl.Client.Update(context.Background(), &ir); err != nil {
		t.Fatal(err)
	}
	d.Execute(context.Background(), snap, nil, cfg, a)
	_, j = loadTestJournal(t, cl.Client)
	if j.Entries[0].Phase != dispatchAcknowledged {
		t.Fatalf("request not acknowledged: %+v", j.Entries[0])
	}
	return j.Entries[0]
}

// The InferenceService of an accepted request was deleted, or deleted and
// recreated under its name. Its request annotation went with it, and its
// InferenceReplica belongs to the deleted object, so the request can never
// finish. It resolves as failed, but no move failed: there is no failure
// backoff, breaker outcome or holdoff.
func TestDispatcherResolvesARequestWhoseWorkloadIsGone(t *testing.T) {
	for _, recreate := range []bool{false, true} {
		t.Run(map[bool]string{false: "deleted", true: "recreated"}[recreate], func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			id := acknowledgedRequest(t, d, cl, snap, c, cfg, a).UUID
			var owner v1beta1.InferenceService
			if err := cl.Client.Get(context.Background(), c.Workload, &owner); err != nil {
				t.Fatal(err)
			}
			if err := cl.Client.Delete(context.Background(), &owner); err != nil {
				t.Fatal(err)
			}
			if recreate {
				owner.ResourceVersion, owner.UID = "", "recreated-uid"
				if err := cl.Client.Create(context.Background(), &owner); err != nil {
					t.Fatal(err)
				}
			}
			d.Now = func() time.Time { return testNow.Add(10 * time.Minute) }
			_, decisions := d.Execute(context.Background(), snap, nil, cfg, a)
			if got := decisionFor(t, decisions, "prod/a"); got.DispatchStatus != "failed" || got.RequestUUID != id || got.DispatchReason != "OwnerDeleted" {
				t.Fatalf("request for a deleted workload not resolved: %+v", got)
			}
			_, j := loadTestJournal(t, cl.Client)
			if len(j.Entries) != 1 || !j.Entries[0].terminal() || j.Entries[0].Reason != "OwnerDeleted" {
				t.Fatalf("request not terminal: %+v", j.Entries)
			}
			if j.BackoffUntil != nil || len(a.Ledger.outcomes) != 0 {
				t.Fatalf("deleted workload counted as a failed move: backoff=%v outcomes=%v", j.BackoffUntil, a.Ledger.outcomes)
			}
		})
	}
}

func TestDispatcherDoesNotHoldOffAMoveWhoseWorkloadIsGone(t *testing.T) {
	gone := journalMove(t, "prod/a", "source", policy.ReasonTPUFragmentation, false, testNow.Add(-10*time.Minute))
	gone.Reason = "OwnerDeleted"
	if held := journalFailedMoves(&dispatchJournal{Version: "v1", Entries: []dispatchEntry{gone}}); len(held) != 0 {
		t.Fatalf("move of a deleted workload held off: %v", held)
	}
}

type ownerErrorReader struct{ client.Reader }

func (r ownerErrorReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if _, ok := obj.(*v1beta1.InferenceService); ok {
		return errors.New("apiserver unavailable")
	}
	return r.Reader.Get(ctx, key, obj, opts...)
}

// A written request may still be acted on while its annotation stands, while
// its InferenceReplica is replaced under a live InferenceService, or while
// the InferenceService cannot be read. It stalls but stays unresolved, and
// no other request is submitted.
func TestDispatcherKeepsWaitingOnARequestItMayHaveWritten(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		setup        func(t *testing.T, d *Dispatcher, cl *dispatchClient)
	}{
		{name: "annotation unanswered", reason: "AcknowledgementTimeout"},
		{name: "replica replaced", reason: "ReplicaUnavailable", setup: func(t *testing.T, _ *Dispatcher, cl *dispatchClient) {
			var ir v1beta1.InferenceReplica
			if err := cl.Client.Get(context.Background(), types.NamespacedName{Namespace: "prod", Name: "a-engine"}, &ir); err != nil {
				t.Fatal(err)
			}
			if err := cl.Client.Delete(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
			ir.ResourceVersion, ir.UID = "", "replacement-ir-uid"
			if err := cl.Client.Create(context.Background(), &ir); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "owner unreadable", reason: "OwnerUnavailable", setup: func(_ *testing.T, d *Dispatcher, cl *dispatchClient) {
			d.Reader = ownerErrorReader{Reader: cl.Client}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, cl, snap, c, cfg, a := dispatchFixture(t, false)
			d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			_, j := loadTestJournal(t, cl.Client)
			if len(j.Entries) != 1 || j.Entries[0].Phase != dispatchSubmitted {
				t.Fatalf("missing submitted request: %+v", j)
			}
			id := j.Entries[0].UUID
			if tc.setup != nil {
				tc.setup(t, d, cl)
			}
			later := testNow.Add(3 * time.Minute)
			d.Now = func() time.Time { return later }
			snap.Timestamp = later
			for range 2 {
				d.Execute(context.Background(), snap, []policy.Candidate{c}, cfg, a)
			}
			_, j = loadTestJournal(t, cl.Client)
			if len(j.Entries) != 1 || j.Entries[0].UUID != id || j.Entries[0].Phase != dispatchStalled || j.Entries[0].Reason != tc.reason || cl.patches != 1 {
				t.Fatalf("written request released: %+v patches=%d", j.Entries, cl.patches)
			}
		})
	}
}
