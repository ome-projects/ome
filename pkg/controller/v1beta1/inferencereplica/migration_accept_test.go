package inferencereplica

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"maps"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/onsi/gomega"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"k8s.io/client-go/util/retry"
	clocktesting "k8s.io/utils/clock/testing"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus/irstatustest"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/utils/testing/allocbudget"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// migrationTestRecordWindow is the status-record horizon the seam tests
// age terminal records against, standing in for the operator config a
// deployed chart supplies.
const migrationTestRecordWindow = time.Hour

// validMigrationRequestJSON renders a schema-v1 request for component
// at instance idx from node "node-a", carrying placement hints.
func validMigrationRequestJSON(component string, idx int32) string {
	raw, _ := json.Marshal(audit.MigrationRequest{
		SchemaVersion:   audit.SchemaV1,
		Component:       component,
		Instance:        idx,
		FromNode:        "node-a",
		HintTargetNodes: []string{"node-x", "node-y"},
		Reason:          "maintenance",
	})
	return string(raw)
}

// newConsumeFixture builds a fake-client Reconciler (fake clock + fake
// recorder) around the given IR/parent and re-reads both through the
// client so ResourceVersions are stamped for subsequent Updates.
func newConsumeFixture(t *testing.T, ir *v1beta1.InferenceReplica, parent *v1beta1.InferenceService, extra ...client.Object) (*Reconciler, client.Client, *record.FakeRecorder, *v1beta1.InferenceReplica, *v1beta1.InferenceService) {
	t.Helper()
	objs := []client.Object{ir, parent}
	objs = append(objs, extra...)
	c := fake.NewClientBuilder().
		WithScheme(testScheme(t)).
		WithObjects(objs...).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		Build()
	rec := record.NewFakeRecorder(16)
	r := &Reconciler{
		Client:               c,
		APIReader:            c,
		Log:                  logf.Log.WithName("test"),
		Recorder:             rec,
		Expectations:         workloadtypes.NewExpectations(),
		InstanceStatusTarget: irstatus.EncodingDenseV1,
		Clock:                clocktesting.NewFakeClock(migrationTestNow),
	}
	freshIR := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ir), freshIR); err != nil {
		t.Fatalf("get IR: %v", err)
	}
	freshParent := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(parent), freshParent); err != nil {
		t.Fatalf("get parent: %v", err)
	}
	return r, c, rec, freshIR, freshParent
}

// loadTestLedger reads the parent-owned audit ledger from the fake
// client; missing ConfigMap yields an empty ledger.
func loadTestLedger(t *testing.T, c client.Client, parent *v1beta1.InferenceService) *audit.Ledger {
	t.Helper()
	ledger, err := audit.LoadLedgerForOwner(context.Background(), c, parent)
	if err != nil {
		t.Fatalf("load ledger: %v", err)
	}
	return ledger
}

// migrationAnnotationsOf returns the parent's surviving migration-request
// annotation keys.
func migrationAnnotationsOf(t *testing.T, c client.Client, parent *v1beta1.InferenceService) []string {
	t.Helper()
	fresh := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(parent), fresh); err != nil {
		t.Fatalf("get parent: %v", err)
	}
	var keys []string
	for k := range fresh.Annotations {
		if strings.HasPrefix(k, audit.MigrationRequestAnnotationPrefix) {
			keys = append(keys, k)
		}
	}
	return keys
}

func TestConsumeMigrationRequests_FreshValidAccepted(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-1"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	// Status entry: Accepted, Manual, correct Deadline, no surge index.
	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1))
	entry := fresh.Status.Migrations[0]
	g.Expect(entry.RequestUUID).To(gomega.Equal("uuid-1"))
	g.Expect(entry.Trigger).To(gomega.Equal(v1beta1.MigrationTriggerManual))
	g.Expect(entry.Phase).To(gomega.Equal(v1beta1.MigrationPhaseAccepted))
	g.Expect(entry.SourceInstance).To(gomega.Equal(int32(0)))
	g.Expect(entry.SurgeInstance).To(gomega.BeNil())
	g.Expect(entry.FromNode).To(gomega.Equal("node-a"))
	g.Expect(entry.HintTargetNodes).To(gomega.Equal([]string{"node-x", "node-y"}),
		"the born entry must carry the request's placement hints — the annotation is consumed here and the executor renders the surge from the record alone")
	g.Expect(entry.Reason).To(gomega.Equal("maintenance"))
	g.Expect(entry.StartedAt.Time).To(gomega.BeTemporally("==", migrationTestNow))
	g.Expect(entry.Deadline.Time).To(gomega.BeTemporally("==", migrationTestNow.Add(migrationTestTimeout)))
	// In-memory mirror observed the commit.
	g.Expect(ir.Status.Migrations).To(gomega.HaveLen(1))

	// Ledger Started row with the unallocated surge sentinel.
	ledger := loadTestLedger(t, c, parent)
	g.Expect(ledger.Entries).To(gomega.HaveLen(1))
	g.Expect(ledger.Entries[0].RequestUUID).To(gomega.Equal("uuid-1"))
	g.Expect(ledger.Entries[0].Phase).To(gomega.Equal(audit.PhaseStarted))
	g.Expect(ledger.Entries[0].SurgeInstance).To(gomega.Equal(unallocatedSurgeIndex))

	// Mailbox consumed.
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
	g.Expect(parent.Annotations).NotTo(gomega.HaveKey(key), "in-memory parent must mirror the delete")
}

func TestConsumeMigrationRequests_RedeliveryEntryPresent_DeletedNoDuplicate(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-1"
	ir := baselineIR("llama-engine", "default", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{{
		RequestUUID: "uuid-1",
		Trigger:     v1beta1.MigrationTriggerManual,
		Phase:       v1beta1.MigrationPhaseAccepted,
		StartedAt:   metav1.NewTime(migrationTestNow),
		Deadline:    metav1.NewTime(migrationTestNow.Add(migrationTestTimeout)),
	}}
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1), "re-delivery must not duplicate the entry")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
	// Dedup cleanup writes nothing to the ledger.
	g.Expect(loadTestLedger(t, c, parent).Entries).To(gomega.BeEmpty())
}

func TestConsumeMigrationRequests_TerminalInLedger_DeletedNoEntry(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-1"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)

	ledger := &audit.Ledger{Entries: []audit.Entry{{
		RequestUUID: "uuid-1",
		Component:   "engine",
		Phase:       audit.PhaseCompleted,
		StartedAt:   migrationTestNow.Add(-time.Hour).UTC().Format(time.RFC3339),
		CompletedAt: migrationTestNow.Add(-30 * time.Minute).UTC().Format(time.RFC3339),
		Outcome:     "migrated",
	}}}
	raw, err := json.Marshal(ledger)
	if err != nil {
		t.Fatalf("marshal ledger: %v", err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: audit.ConfigMapNameForOwner(parent), Namespace: "default"},
		Data:       map[string]string{audit.LedgerKey: string(raw)},
	}
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, cm)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.BeEmpty(), "terminal UUID must not resurrect as a status entry")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
}

func TestConsumeMigrationRequests_Invalid_FailedRowWarningDeleted(t *testing.T) {
	g := gomega.NewWithT(t)
	for name, value := range map[string]string{
		"garbage-json":      `{not-json`,
		"unknown-schema":    `{"schemaVersion":"v9","component":"engine","instance":0,"from_node":"n"}`,
		"unknown-component": `{"schemaVersion":"v1","component":"sidecar","instance":0,"from_node":"n"}`,
		"negative-instance": `{"schemaVersion":"v1","component":"engine","instance":-2,"from_node":"n"}`,
	} {
		t.Run(name, func(t *testing.T) {
			key := audit.MigrationRequestAnnotationPrefix + "uuid-bad"
			ir := baselineIR("llama-engine", "default", 1)
			parent := migrationParent(map[string]string{key: value}, false)
			r, c, rec, ir, parent := newConsumeFixture(t, ir, parent)

			requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
			g.Expect(err).NotTo(gomega.HaveOccurred())
			g.Expect(requeue).To(gomega.BeFalse())

			fresh := &v1beta1.InferenceReplica{}
			g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
			g.Expect(fresh.Status.Migrations).To(gomega.BeEmpty())

			ledger := loadTestLedger(t, c, parent)
			g.Expect(ledger.HasCompletedOrFailedRequest("uuid-bad")).To(gomega.BeTrue(),
				"invalid request must land a terminal Failed ledger row")

			// Unknown schemaVersion keeps its distinct event reason
			// (dashboards filter on it); every other rejection folds
			// into MigrationRequestRejected.
			wantReason := "MigrationRequestRejected"
			if name == "unknown-schema" {
				wantReason = "UnsupportedSchemaVersion"
			}
			select {
			case ev := <-rec.Events:
				g.Expect(ev).To(gomega.ContainSubstring(wantReason))
				g.Expect(ev).To(gomega.ContainSubstring("uuid-bad"))
			default:
				t.Fatalf("expected a Warning event on the ISVC")
			}
			g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
		})
	}
}

func TestConsumeMigrationRequests_ParentNil_NoOp(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "default", 1)
	r, _ := newReconciler(t, ir)
	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, nil, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())
	g.Expect(ir.Status.Migrations).To(gomega.BeEmpty())
}

func TestConsumeMigrationRequests_TwoValid_OnlyLowestKeyConsumed(t *testing.T) {
	g := gomega.NewWithT(t)
	keyA := audit.MigrationRequestAnnotationPrefix + "aaaa"
	keyB := audit.MigrationRequestAnnotationPrefix + "bbbb"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{
		keyB: validMigrationRequestJSON("engine", 1),
		keyA: validMigrationRequestJSON("engine", 0),
	}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1), "one Manual accept per pass")
	g.Expect(fresh.Status.Migrations[0].RequestUUID).To(gomega.Equal("aaaa"), "lowest-sorted key first")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.ConsistOf(keyB),
		"the second request stays in the mailbox for the next pass")
}

func TestConsumeMigrationRequests_SiblingComponentLeftAlone(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-dec"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("decoder", 0)}, true)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.BeEmpty(), "a declared sibling's request is not this IR's work")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.ConsistOf(key),
		"the annotation stays for the decoder IR's pass")
	g.Expect(loadTestLedger(t, c, parent).Entries).To(gomega.BeEmpty())
}

// TestReconcile_ConsumesMigrationRequestAnnotation pins the Reconcile
// wiring end-to-end: a full pass with a resolvable parent consumes the
// mailbox into a status entry stamped with the default
// InstanceReadyTimeout deadline, AND the same pass dispatches the
// entry (the post-accept ObservedState refresh) — on this fresh IR
// with no instance 0, the executor rejects it terminally onto the
// entry itself. The record, not the mailbox or the ledger, carries the
// outcome.
func TestReconcile_ConsumesMigrationRequestAnnotation(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-wire"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, _, _ := newConsumeFixture(t, ir, parent)
	// The IR carries no instanceReadyTimeout of its own, so the entry's
	// Deadline must come from the operator's lifecycle.instanceReadyTimeout.
	withLifecycleConfig(r, `{"instanceReadyTimeout":"20m"}`)

	_, err := r.Reconcile(context.Background(), ctrl.Request{
		NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
	})
	g.Expect(err).NotTo(gomega.HaveOccurred())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1))
	entry := fresh.Status.Migrations[0]
	g.Expect(entry.RequestUUID).To(gomega.Equal("uuid-wire"))
	g.Expect(entry.Deadline.Time).To(
		gomega.BeTemporally("==", migrationTestNow.Add(20*time.Minute)))
	g.Expect(entry.Phase).To(gomega.Equal(v1beta1.MigrationPhaseFailed),
		"same-pass dispatch must reject a migration of a nonexistent instance onto the entry")
	g.Expect(entry.Message).To(gomega.ContainSubstring("source InstanceStatus missing"))
	g.Expect(entry.CompletedAt).NotTo(gomega.BeNil())
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
}

// TestConsumeMigrationRequests_NeverMode_BornTerminalFailed pins the
// Mode=Never mailbox contract: a valid request is consumed as a
// BORN-TERMINAL Failed entry naming the policy — not parked Accepted
// until the Deadline expires it with a misleading surge message. Same
// visibility surfaces as an accept (status entry, ledger row, event,
// annotation consumed), answered immediately.
func TestConsumeMigrationRequests_NeverMode_BornTerminalFailed(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-never"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, rec, ir, parent := newConsumeFixture(t, ir, parent)

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeNever, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	// Status entry: born terminal, policy named in the message.
	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1))
	entry := fresh.Status.Migrations[0]
	g.Expect(entry.RequestUUID).To(gomega.Equal("uuid-never"))
	g.Expect(entry.Trigger).To(gomega.Equal(v1beta1.MigrationTriggerManual))
	g.Expect(entry.Phase).To(gomega.Equal(v1beta1.MigrationPhaseFailed))
	g.Expect(entry.Message).To(gomega.ContainSubstring("MigrationPolicy Mode=Never"),
		"the terminal answer must name the policy that rejected the request")
	g.Expect(entry.SourceInstance).To(gomega.Equal(int32(0)))
	g.Expect(entry.FromNode).To(gomega.Equal("node-a"))
	g.Expect(entry.Reason).To(gomega.Equal("maintenance"))
	g.Expect(entry.SurgeInstance).To(gomega.BeNil(), "no surge is ever allocated under Never")
	g.Expect(entry.StartedAt.Time).To(gomega.BeTemporally("==", migrationTestNow))
	g.Expect(entry.CompletedAt).NotTo(gomega.BeNil())
	g.Expect(entry.CompletedAt.Time).To(gomega.BeTemporally("==", migrationTestNow))
	g.Expect(entry.Deadline.Time).To(gomega.BeTemporally("==", migrationTestNow),
		"a born-terminal entry carries no future deadline to expire")

	// The dispatcher structurally never sees it as work.
	g.Expect(workloadtypes.NextManualMigration(migrationsFromIR(fresh))).To(gomega.BeNil(),
		"a born-terminal entry must never be selectable for dispatch")

	// Ledger: terminal Failed audit row mirroring the rejection.
	ledger := loadTestLedger(t, c, parent)
	g.Expect(ledger.HasCompletedOrFailedRequest("uuid-never")).To(gomega.BeTrue(),
		"Never rejection must land a terminal Failed ledger row")
	g.Expect(ledger.Entries).To(gomega.HaveLen(1))
	g.Expect(ledger.Entries[0].Phase).To(gomega.Equal(audit.PhaseFailed))
	g.Expect(ledger.Entries[0].Outcome).To(gomega.ContainSubstring("MigrationPolicy Mode=Never"))

	// Warning event on the ISVC (existing rejection reason).
	select {
	case ev := <-rec.Events:
		g.Expect(ev).To(gomega.ContainSubstring("MigrationRequestRejected"))
		g.Expect(ev).To(gomega.ContainSubstring("uuid-never"))
		g.Expect(ev).To(gomega.ContainSubstring("MigrationPolicy Mode=Never"))
	default:
		t.Fatalf("expected a Warning event on the ISVC")
	}

	// Mailbox consumed.
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
	g.Expect(parent.Annotations).NotTo(gomega.HaveKey(key), "in-memory parent must mirror the delete")
}

// TestReconcile_MigrationModeResolution pins the accept-gate's mode
// resolution through the full Reconcile wiring: the component-level
// MigrationPolicy override (IR.Spec.Lifecycle, projected from
// ISVC.spec.<component>.lifecycle) is the same effective mode the
// dispatcher reads from ComponentPlan — Never rejects at accept; the
// unset default resolves Auto and accepts (the entry then fails
// downstream on this fresh IR for a NON-policy reason, proving the
// gate did not fire).
func TestReconcile_MigrationModeResolution(t *testing.T) {
	cases := map[string]struct {
		lifecycle   *v1beta1.LifecycleSpec
		wantMessage string
	}{
		"component-level Never override rejects at accept": {
			lifecycle:   &v1beta1.LifecycleSpec{MigrationPolicy: &v1beta1.MigrationPolicy{Mode: v1beta1.MigrationPolicyModeNever}},
			wantMessage: "migrations disabled by MigrationPolicy Mode=Never",
		},
		"unset policy defaults to Auto and accepts": {
			lifecycle:   nil,
			wantMessage: "source InstanceStatus missing",
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			g := gomega.NewWithT(t)
			key := audit.MigrationRequestAnnotationPrefix + "uuid-mode"
			ir := baselineIR("llama-engine", "default", 1)
			ir.Spec.Lifecycle = tc.lifecycle
			parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
			r, c, _, _, _ := newConsumeFixture(t, ir, parent)

			_, err := r.Reconcile(context.Background(), ctrl.Request{
				NamespacedName: types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace},
			})
			g.Expect(err).NotTo(gomega.HaveOccurred())

			fresh := &v1beta1.InferenceReplica{}
			g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
			g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1))
			entry := fresh.Status.Migrations[0]
			g.Expect(entry.Phase).To(gomega.Equal(v1beta1.MigrationPhaseFailed))
			g.Expect(entry.Message).To(gomega.ContainSubstring(tc.wantMessage))
			g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
		})
	}
}

// TestConsumeMigrationRequests_StaleParentSnapshot_DeletionStillLands
// pins the hot-parent contract: the batched annotation delete runs
// against a FRESH parent read under conflict retry, so a pass-start
// snapshot gone stale (concurrent writer bumped the RV) neither
// short-circuits the pass nor loses the concurrent write.
func TestConsumeMigrationRequests_StaleParentSnapshot_DeletionStillLands(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-1"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	// Bump the parent behind the snapshot's back so the RV goes stale.
	fresh := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(parent), fresh)).To(gomega.Succeed())
	if fresh.Labels == nil {
		fresh.Labels = map[string]string{}
	}
	fresh.Labels["race"] = "yes"
	g.Expect(c.Update(context.Background(), fresh)).To(gomega.Succeed())

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse(), "a stale snapshot must not short-circuit the pass — the delete re-reads the parent")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty(),
		"the consumed annotation must be deleted despite the stale snapshot")
	// The concurrent writer's change survives the annotation delete.
	after := &v1beta1.InferenceService{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(parent), after)).To(gomega.Succeed())
	g.Expect(after.Labels).To(gomega.HaveKeyWithValue("race", "yes"))
	// The status entry committed.
	freshIR := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), freshIR)).To(gomega.Succeed())
	g.Expect(freshIR.Status.Migrations).To(gomega.HaveLen(1))
}

// The mailbox consumer must load the parent-owned ledger via the live
// reader: a cache-lagged snapshot misses terminal rows written by
// sibling IRs, resurrecting a completed migration as fresh work. The
// terminal row here exists ONLY behind APIReader, so dedup happens iff
// the live reader is the load source.
func TestConsumeMigrationRequests_LedgerLoadedViaLiveReader(t *testing.T) {
	g := gomega.NewWithT(t)
	key := audit.MigrationRequestAnnotationPrefix + "uuid-1"
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent)

	ledger := &audit.Ledger{Entries: []audit.Entry{{
		RequestUUID: "uuid-1",
		Component:   "engine",
		Phase:       audit.PhaseCompleted,
		StartedAt:   migrationTestNow.Add(-time.Hour).UTC().Format(time.RFC3339),
		CompletedAt: migrationTestNow.Add(-30 * time.Minute).UTC().Format(time.RFC3339),
		Outcome:     "migrated",
	}}}
	raw, err := json.Marshal(ledger)
	if err != nil {
		t.Fatalf("marshal ledger: %v", err)
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: audit.ConfigMapNameForOwner(parent), Namespace: "default"},
		Data:       map[string]string{audit.LedgerKey: string(raw)},
	}
	// The live reader is the apiserver: it sees every object, not just the
	// ledger under test. Seeding only the ConfigMap would make the parent
	// look deleted to the conflict-retry re-reads on this path.
	r.APIReader = fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(cm, parent, ir).Build()

	requeue, err := r.consumeMigrationRequests(context.Background(), r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	g.Expect(err).NotTo(gomega.HaveOccurred())
	g.Expect(requeue).To(gomega.BeFalse())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), client.ObjectKeyFromObject(ir), fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.BeEmpty(),
		"terminal UUID visible only through the live reader must dedup, not resurrect")
	g.Expect(migrationAnnotationsOf(t, c, parent)).To(gomega.BeEmpty())
}

// Tests for the status.migrations adapter seam: the MutateMigration
// RMW closure, the observed-state mirror, the ledger upgrade import and
// the terminal-entry trim.

// TestBuildMutateMigration_PersistsAndMirrors pins the seam: the
// callback's mutation lands on the apiserver (proven by re-read) and
// the committed slice mirrors back onto the caller's in-memory IR.
func TestBuildMutateMigration_PersistsAndMirrors(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-1")}
	r, c := newReconciler(t, ir)

	mutate := buildMutateMigration(r.statusWriter(), r.Client, ir)
	idx := int32(3)
	g.Expect(mutate(context.Background(), "u-1", func(m *workloadtypes.MigrationRecord) bool {
		g.Expect(m.Phase).To(gomega.Equal(workloadtypes.MigrationPhaseAccepted))
		m.SurgeInstance = &idx
		m.Phase = workloadtypes.MigrationPhaseSurgePending
		m.Message = "surge allocated"
		return true
	})).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations).To(gomega.HaveLen(1))
	e := got.Status.Migrations[0]
	g.Expect(e.Phase).To(gomega.Equal(v1beta1.MigrationPhaseSurgePending))
	g.Expect(e.SurgeInstance).NotTo(gomega.BeNil())
	g.Expect(*e.SurgeInstance).To(gomega.Equal(int32(3)))
	g.Expect(e.Message).To(gomega.Equal("surge allocated"))
	g.Expect(ir.Status.Migrations).To(gomega.Equal(got.Status.Migrations),
		"the committed Migrations must be mirrored back onto the in-memory IR")
}

// TestBuildMutateMigration_MissingEntryNoOp pins that mutating an
// absent UUID is a clean no-op — no write, callback never invoked.
func TestBuildMutateMigration_MissingEntryNoOp(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	mutate := buildMutateMigration(r.statusWriter(), r.Client, ir)
	called := false
	g.Expect(mutate(context.Background(), "u-gone", func(_ *workloadtypes.MigrationRecord) bool {
		called = true
		return true
	})).To(gomega.Succeed())
	g.Expect(called).To(gomega.BeFalse(), "callback must not run against a phantom entry")

	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(before.ResourceVersion), "zero writes")
}

// TestBuildMutateMigration_UnchangedWritesNothing pins the false-return
// short-circuit.
func TestBuildMutateMigration_UnchangedWritesNothing(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-1")}
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	mutate := buildMutateMigration(r.statusWriter(), r.Client, ir)
	g.Expect(mutate(context.Background(), "u-1", func(m *workloadtypes.MigrationRecord) bool {
		m.Message = "scratch" // even a scribbling callback writes nothing on false
		return false
	})).To(gomega.Succeed())

	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(before.ResourceVersion))
	g.Expect(after.Status.Migrations[0].Message).To(gomega.BeEmpty())
}

func TestBuildMutateMigration_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-1")}
	r, c := newReconciler(t, replacement)
	key := types.NamespacedName{Name: replacement.Name, Namespace: replacement.Namespace}
	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	called := false
	mutate := buildMutateMigration(r.statusWriter(), r.Client, original)
	err := mutate(context.Background(), "u-1", func(*workloadtypes.MigrationRecord) bool {
		called = true
		return true
	})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())
	g.Expect(called).To(gomega.BeFalse())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.ResourceVersion).To(gomega.Equal(before.ResourceVersion))
	g.Expect(got.Status.Migrations).To(gomega.Equal(before.Status.Migrations))
}

func TestBuildAppendMigration_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-1")}
	r, c := newReconciler(t, replacement)
	key := types.NamespacedName{Name: replacement.Name, Namespace: replacement.Namespace}
	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	appendRec := buildAppendMigration(r.statusWriter(), r.Client, original)
	err := appendRec(context.Background(), workloadtypes.MigrationRecord{RequestUUID: "u-2"})
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.ResourceVersion).To(gomega.Equal(before.ResourceVersion))
	g.Expect(got.Status.Migrations).To(gomega.Equal(before.Status.Migrations))
}

func TestSyncMigrationEntries_SameNameReplacementAborts(t *testing.T) {
	g := gomega.NewWithT(t)
	original := baselineIR("llama-engine", "prod", 1)
	replacement := original.DeepCopy()
	replacement.UID = "replacement-uid"
	replacement.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-1")}
	// The copy carries a record, so the sync reads the replica live and
	// finds the replacement there.
	original.Status.Migrations = []v1beta1.MigrationStatus{acceptedEntry("u-0")}
	r, c := newReconciler(t, replacement)
	key := types.NamespacedName{Name: replacement.Name, Namespace: replacement.Namespace}
	before := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, before)).To(gomega.Succeed())

	err := r.syncMigrationEntries(context.Background(), r.Log, original, nil, migrationTestTimeout, migrationTestRecordWindow)
	g.Expect(errors.Is(err, workloadtypes.ErrStatusOwnerGone)).To(gomega.BeTrue())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.ResourceVersion).To(gomega.Equal(before.ResourceVersion))
	g.Expect(got.Status.Migrations).To(gomega.Equal(before.Status.Migrations))
}

// TestBuildAppendMigration_AppendsIdempotently pins the AppendMigration
// seam the disposition's Auto mirror lands through: the record persists
// (proven by re-read), the committed slice mirrors back onto the
// in-memory IR, and a re-delivery of the same RequestUUID writes
// nothing.
func TestBuildAppendMigration_AppendsIdempotently(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	r, c := newReconciler(t, ir)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	appendRec := buildAppendMigration(r.statusWriter(), r.Client, ir)
	now := metav1.NewTime(migrationTestNow.Local())
	completed := now
	rec := workloadtypes.MigrationRecord{
		RequestUUID:    "u-auto",
		Trigger:        workloadtypes.MigrationTriggerAuto,
		SourceInstance: 0,
		FromNode:       "node-a",
		Phase:          workloadtypes.MigrationPhaseRelocated,
		Attempt:        1,
		Reason:         audit.ReasonAutoRecover,
		StartedAt:      now,
		Deadline:       now,
		CompletedAt:    &completed,
	}
	g.Expect(appendRec(context.Background(), rec)).To(gomega.Succeed())

	got := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, got)).To(gomega.Succeed())
	g.Expect(got.Status.Migrations).To(gomega.HaveLen(1))
	e := got.Status.Migrations[0]
	g.Expect(e.RequestUUID).To(gomega.Equal("u-auto"))
	g.Expect(e.Trigger).To(gomega.Equal(v1beta1.MigrationTriggerAuto))
	g.Expect(e.Phase).To(gomega.Equal(v1beta1.MigrationPhaseRelocated))
	g.Expect(e.Attempt).To(gomega.Equal(int32(1)))
	g.Expect(e.Succeeded).To(gomega.BeNil())
	g.Expect(ir.Status.Migrations).To(gomega.Equal(got.Status.Migrations),
		"the committed slice must mirror back onto the in-memory IR")

	// Re-delivery of the same uuid: clean no-op, zero writes.
	rv := got.ResourceVersion
	g.Expect(appendRec(context.Background(), rec)).To(gomega.Succeed())
	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.ResourceVersion).To(gomega.Equal(rv))
	g.Expect(after.Status.Migrations).To(gomega.HaveLen(1))
}

// TestMigrationsFromIR_RoundTrip pins the observed-state mirror:
// migrationsFromIR converts field-for-field onto the workload shape and
// the v1beta1 -> workload -> v1beta1 round-trip is the identity, so the
// RMW closure cannot lose fields (HintTargetNodes included).
func TestMigrationsFromIR_RoundTrip(t *testing.T) {
	g := gomega.NewWithT(t)
	ir := baselineIR("llama-engine", "prod", 1)
	surge := int32(2)
	succeeded := true
	completed := metav1.NewTime(migrationTestNow.Add(10 * time.Minute))
	in := []v1beta1.MigrationStatus{
		{
			RequestUUID:     "u-full",
			Trigger:         v1beta1.MigrationTriggerManual,
			SourceInstance:  1,
			SurgeInstance:   &surge,
			FromNode:        "node-a",
			HintTargetNodes: []string{"node-b", "node-c"},
			Phase:           v1beta1.MigrationPhaseDraining,
			Attempt:         2,
			Reason:          "maintenance",
			Message:         "source draining",
			StartedAt:       metav1.NewTime(migrationTestNow),
			Deadline:        metav1.NewTime(migrationTestNow.Add(migrationTestTimeout)),
			CompletedAt:     &completed,
			Succeeded:       &succeeded,
		},
		acceptedEntry("u-min"),
	}
	ir.Status.Migrations = in

	records := migrationsFromIR(ir)
	g.Expect(records).To(gomega.HaveLen(2))
	w := records[0]
	g.Expect(w.RequestUUID).To(gomega.Equal("u-full"))
	g.Expect(w.Trigger).To(gomega.Equal(workloadtypes.MigrationTriggerManual))
	g.Expect(w.SurgeInstance).To(gomega.HaveValue(gomega.Equal(int32(2))))
	g.Expect(w.HintTargetNodes).To(gomega.Equal([]string{"node-b", "node-c"}))
	g.Expect(w.Phase).To(gomega.Equal(workloadtypes.MigrationPhaseDraining))

	// Pointer safety: the mirror must not alias the IR's fields.
	g.Expect(w.SurgeInstance).NotTo(gomega.BeIdenticalTo(in[0].SurgeInstance))
	g.Expect(w.CompletedAt).NotTo(gomega.BeIdenticalTo(in[0].CompletedAt))

	// Round-trip identity.
	for i := range records {
		g.Expect(migrationFromWorkload(records[i])).To(gomega.Equal(in[i]))
	}
}

// startedRow builds a ledger Started row.
func startedRow(uuid, component string, source, surge int32, reason, startedAt string) audit.Entry {
	return audit.Entry{
		RequestUUID:    uuid,
		Component:      component,
		SourceInstance: source,
		SurgeInstance:  surge,
		Phase:          audit.PhaseStarted,
		Reason:         reason,
		FromNode:       "node-a",
		StartedAt:      startedAt,
	}
}

// TestSyncMigrationEntries_UpgradeImport pins the one-shot upgrade
// import: pre-upgrade in-flight ledger Started rows synthesize
// Accepted entries (real surge index carried over — the exact shape
// TestMigrate_ResumeAfterCrash_PreStamp resumes to completion; the
// accept-time -1 sentinel imports unset for fresh allocation), while
// terminal-countered rows, AutoRecover directives, and ForceDelete
// sweeps are ignored. Idempotent: a second pass changes nothing.
func TestSyncMigrationEntries_UpgradeImport(t *testing.T) {
	g := gomega.NewWithT(t)
	rowTime := migrationTestNow.Add(-10 * time.Minute).UTC().Format(time.RFC3339)
	inflightRow := startedRow("u-inflight", "engine", 0, 7, "fragmentation", rowTime)
	inflightRow.HintTargetNodes = []string{"node-h1", "node-h2"}
	ledger := &audit.Ledger{Entries: []audit.Entry{
		// In-flight with a real surge index -> imports with SurgeInstance=7.
		inflightRow,
		// Accept-time sentinel (surge index -1) -> imports with SurgeInstance unset.
		startedRow("u-sentinel", "engine", 1, -1, "maintenance", rowTime),
		// Terminal counterpart present -> ignored.
		startedRow("u-done", "engine", 2, 3, "done-before", rowTime),
		{RequestUUID: "u-done", Component: "engine", Phase: audit.PhaseCompleted,
			StartedAt: rowTime, CompletedAt: rowTime, Outcome: "migrated"},
		// Relocation directive -> record, never work.
		startedRow("u-auto", "engine", 4, -1, audit.ReasonAutoRecover, rowTime),
		// Sibling component -> the decoder IR's import, not ours.
		startedRow("u-decoder", "decoder", 0, 5, "fragmentation", rowTime),
	}}
	ir := baselineIR("llama-engine", "default", 1)
	parent := migrationParent(nil, false)
	cm := ledgerCMForOwner(t, parent.Name, parent.Namespace, ledger)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, cm)

	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())

	fresh := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}
	g.Expect(c.Get(context.Background(), key, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(2), "only the two importable rows synthesize entries")

	byUUID := map[string]v1beta1.MigrationStatus{}
	for _, e := range fresh.Status.Migrations {
		byUUID[e.RequestUUID] = e
	}
	inflight := byUUID["u-inflight"]
	g.Expect(inflight.Trigger).To(gomega.Equal(v1beta1.MigrationTriggerManual))
	g.Expect(inflight.Phase).To(gomega.Equal(v1beta1.MigrationPhaseAccepted))
	g.Expect(inflight.SurgeInstance).To(gomega.HaveValue(gomega.Equal(int32(7))),
		"a real recorded surge index must resume in place")
	g.Expect(inflight.SourceInstance).To(gomega.Equal(int32(0)))
	g.Expect(inflight.FromNode).To(gomega.Equal("node-a"))
	g.Expect(inflight.HintTargetNodes).To(gomega.Equal([]string{"node-h1", "node-h2"}),
		"the row's placement hints must survive the import")
	g.Expect(inflight.Reason).To(gomega.Equal("fragmentation"))
	g.Expect(inflight.StartedAt.Time.UTC().Format(time.RFC3339)).To(gomega.Equal(rowTime),
		"StartedAt carries the row's timestamp")
	g.Expect(inflight.AllocatedAt).NotTo(gomega.BeNil(),
		"an allocated legacy row is executing — it must import with AllocatedAt for the capacity gate")
	g.Expect(inflight.AllocatedAt.Time.UTC().Format(time.RFC3339)).To(gomega.Equal(rowTime),
		"AllocatedAt takes the row's StartedAt (best available execution timestamp)")
	g.Expect(inflight.Deadline.Time).To(gomega.BeTemporally("==", migrationTestNow.Add(migrationTestTimeout)),
		"Deadline re-arms from import time")

	sentinel := byUUID["u-sentinel"]
	g.Expect(sentinel.SurgeInstance).To(gomega.BeNil(),
		"the -1 accept sentinel must import unset so the executor allocates fresh")
	g.Expect(sentinel.AllocatedAt).To(gomega.BeNil(),
		"an unallocated sentinel is queued — it must never count toward capacity")

	// Idempotent: second pass adds nothing.
	rvBefore := fresh.ResourceVersion
	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())
	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.Status.Migrations).To(gomega.HaveLen(2))
	g.Expect(after.ResourceVersion).To(gomega.Equal(rvBefore), "second import pass must write nothing")
}

// TestSyncMigrationEntries_TrimsAgedTerminal pins the trim rule:
// terminal entries older than the capacity rate window are pruned —
// provided the ledger also remembers them terminally (each aged UUID
// gets a terminal ledger row here; the ledger-less direction is
// TestSyncMigrationEntries_TrimRequiresLedgerTerminal_NoResurrection).
// Fresh terminal entries, terminal entries lacking CompletedAt, and
// non-terminal entries (however old) are kept.
func TestSyncMigrationEntries_TrimsAgedTerminal(t *testing.T) {
	g := gomega.NewWithT(t)
	old := metav1.NewTime(migrationTestNow.Add(-migrationTestRecordWindow - time.Hour))
	recent := metav1.NewTime(migrationTestNow.Add(-time.Minute))

	mk := func(uuid string, phase v1beta1.MigrationPhase, completedAt *metav1.Time) v1beta1.MigrationStatus {
		e := acceptedEntry(uuid)
		e.Phase = phase
		e.CompletedAt = completedAt
		e.StartedAt = old
		return e
	}
	// An aged Auto record whose relocation never confirmed (Succeeded
	// unset): CompletedAt is stamped at birth, so it ages out on the
	// same clock as every other terminal entry.
	agedAutoUnsucceeded := mk("u-aged-auto-unsucceeded", v1beta1.MigrationPhaseRelocated, &old)
	agedAutoUnsucceeded.Trigger = v1beta1.MigrationTriggerAuto

	ir := baselineIR("llama-engine", "default", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{
		mk("u-aged-completed", v1beta1.MigrationPhaseCompleted, &old),
		mk("u-aged-failed", v1beta1.MigrationPhaseFailed, &old),
		mk("u-aged-relocated", v1beta1.MigrationPhaseRelocated, &old),
		agedAutoUnsucceeded,
		mk("u-fresh-completed", v1beta1.MigrationPhaseCompleted, &recent),
		mk("u-terminal-no-completedat", v1beta1.MigrationPhaseFailed, nil),
		mk("u-old-but-inflight", v1beta1.MigrationPhaseDraining, nil),
	}
	// The ledger remembers every aged terminal UUID — the trim
	// precondition. Relocated (Auto) entries mirror the AutoRecover
	// Completed rows the disposition persists ledger-first.
	oldRow := old.Time.UTC().Format(time.RFC3339)
	terminalRow := func(uuid, phase, reason string) audit.Entry {
		return audit.Entry{
			RequestUUID: uuid, Component: "engine", Phase: phase, Reason: reason,
			StartedAt: oldRow, CompletedAt: oldRow, Outcome: "closed",
		}
	}
	ledger := &audit.Ledger{Entries: []audit.Entry{
		terminalRow("u-aged-completed", audit.PhaseCompleted, ""),
		terminalRow("u-aged-failed", audit.PhaseFailed, ""),
		terminalRow("u-aged-relocated", audit.PhaseCompleted, audit.ReasonAutoRecover),
		terminalRow("u-aged-auto-unsucceeded", audit.PhaseCompleted, audit.ReasonAutoRecover),
	}}
	parent := migrationParent(nil, false)
	cm := ledgerCMForOwner(t, parent.Name, parent.Namespace, ledger)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, cm)

	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	var kept []string
	for _, e := range fresh.Status.Migrations {
		kept = append(kept, e.RequestUUID)
	}
	g.Expect(kept).To(gomega.ConsistOf("u-fresh-completed", "u-terminal-no-completedat", "u-old-but-inflight"),
		"aged terminal entries prune; non-terminal and CompletedAt-less terminal entries never do")
	g.Expect(ir.Status.Migrations).To(gomega.Equal(fresh.Status.Migrations),
		"the trimmed slice must mirror back onto the in-memory IR")
}

// TestSyncMigrationEntries_TrimsAgedRelocatedWithoutLedgerRow pins that a
// born-terminal Relocated (Auto) record ages out on the window alone. Its
// AutoRecover ledger row is pruned when the rebuilt instance is observed
// Ready, and the upgrade import never synthesizes Auto rows, so the
// ledger-witness backstop guarding Completed/Failed entries has nothing
// to protect here.
func TestSyncMigrationEntries_TrimsAgedRelocatedWithoutLedgerRow(t *testing.T) {
	g := gomega.NewWithT(t)
	born := metav1.NewTime(migrationTestNow.Add(-migrationTestRecordWindow - 2*time.Hour))
	succeededAt := metav1.NewTime(migrationTestNow.Add(-migrationTestRecordWindow - time.Hour))

	entry := acceptedEntry("u-relocated-succeeded")
	entry.Trigger = v1beta1.MigrationTriggerAuto
	entry.Phase = v1beta1.MigrationPhaseRelocated
	entry.Reason = audit.ReasonAutoRecover
	entry.StartedAt = born
	entry.Deadline = born
	entry.CompletedAt = &succeededAt
	succeeded := true
	entry.Succeeded = &succeeded

	ir := baselineIR("llama-engine", "default", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{entry}
	parent := migrationParent(nil, false)
	// The ledger no longer holds the UUID: the success prune removed its
	// AutoRecover row when the instance came Ready.
	cm := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{})
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, cm)

	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())

	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.BeEmpty(),
		"an aged Relocated record must trim without a ledger witness; otherwise every successful auto-relocation is retained forever")
	g.Expect(ir.Status.Migrations).To(gomega.BeEmpty(),
		"the trimmed slice must mirror back onto the in-memory IR")
}

// TestSyncMigrationEntries_TrimRequiresLedgerTerminal_NoResurrection
// pins the trim invariant ("status may forget only what the ledger
// remembers") and the phantom resurrection it prevents:
// an aged terminal entry whose UUID has only a Started ledger row (the
// expiry's terminal mirror never landed) must be RETAINED — trimming
// it would free the UUID for the upgrade import, which would
// re-synthesize the Started row as fresh Accepted work an hour after
// the operator saw Failed, and an unsolicited migration would execute.
// Once the terminal row lands (the hard expiry mirror guarantees
// it), the entry trims and the import stays blocked by
// HasCompletedOrFailedRequest.
func TestSyncMigrationEntries_TrimRequiresLedgerTerminal_NoResurrection(t *testing.T) {
	g := gomega.NewWithT(t)
	old := metav1.NewTime(migrationTestNow.Add(-migrationTestRecordWindow - time.Hour))
	rowTime := old.Time.UTC().Format(time.RFC3339)

	// Ledger: only the Started row — the terminal mirror never landed.
	ledger := &audit.Ledger{Entries: []audit.Entry{
		startedRow("u-ghost", "engine", 0, 7, "fragmentation", rowTime),
	}}
	entry := acceptedEntry("u-ghost")
	entry.Phase = v1beta1.MigrationPhaseFailed
	entry.StartedAt = old
	entry.CompletedAt = &old

	ir := baselineIR("llama-engine", "default", 1)
	ir.Status.Migrations = []v1beta1.MigrationStatus{entry}
	parent := migrationParent(nil, false)
	cm := ledgerCMForOwner(t, parent.Name, parent.Namespace, ledger)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, cm)
	key := types.NamespacedName{Name: ir.Name, Namespace: ir.Namespace}

	// Pass 1: the aged terminal entry is retained (backstop) — and in
	// particular NEVER resurrected as an Accepted import (a trim that
	// freed the UUID would let the import re-synthesize it Accepted in
	// the same pass).
	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())
	fresh := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, fresh)).To(gomega.Succeed())
	g.Expect(fresh.Status.Migrations).To(gomega.HaveLen(1))
	g.Expect(fresh.Status.Migrations[0].RequestUUID).To(gomega.Equal("u-ghost"))
	g.Expect(fresh.Status.Migrations[0].Phase).To(gomega.Equal(v1beta1.MigrationPhaseFailed),
		"the entry must stay terminal — a trim without a terminal ledger row resurrects the UUID as fresh work")

	// Heal: the terminal mirror lands (what the hard expiry mirror
	// guarantees before any record closes terminal).
	healed := loadTestLedger(t, c, parent)
	healed.UpsertEntry(audit.NewTerminalEntry(*healed.InFlightEntry("u-ghost"), audit.PhaseFailed, "expired"))
	g.Expect(audit.PersistLedgerForOwner(context.Background(), c, parent, isvcGVK, healed)).To(gomega.Succeed())

	// Pass 2: the trim proceeds and the import does NOT resurrect —
	// HasCompletedOrFailedRequest blocks the Started row.
	g.Expect(r.syncMigrationEntries(context.Background(), r.Log, ir, parent, migrationTestTimeout, migrationTestRecordWindow)).To(gomega.Succeed())
	after := &v1beta1.InferenceReplica{}
	g.Expect(c.Get(context.Background(), key, after)).To(gomega.Succeed())
	g.Expect(after.Status.Migrations).To(gomega.BeEmpty(),
		"once the ledger remembers the terminal outcome the entry trims and the import stays blocked")
}

// This characterizes the v1 mailbox contract, not a Pod identity guarantee:
// the request names an instance and source node, but carries no source Pod UID.
func TestConsumeMigrationRequests_SourcePodRecreatedBeforeConsumption(t *testing.T) {
	ctx := context.Background()
	const uuid = "source-recreated-before-consumption"
	key := audit.MigrationRequestAnnotationPrefix + uuid
	ir := baselineIR("llama-engine", "default", 1)
	source := podForIR(ir, 0, "default", 0, true, true)
	source.UID = "source-at-request"
	source.Spec.NodeName = "node-a"
	parent := migrationParent(map[string]string{key: validMigrationRequestJSON("engine", 0)}, false)
	r, c, _, ir, parent := newConsumeFixture(t, ir, parent, source)

	// The original request is already in the mailbox when the source is
	// deleted and recreated with the same name, instance labels, and node.
	if err := c.Delete(ctx, source); err != nil {
		t.Fatalf("delete original source: %v", err)
	}
	recreated := source.DeepCopy()
	recreated.ResourceVersion = ""
	recreated.UID = "source-at-consumption"
	if err := c.Create(ctx, recreated); err != nil {
		t.Fatalf("create successor source: %v", err)
	}

	requeue, err := r.consumeMigrationRequests(ctx, r.Log, ir, parent, workloadtypes.MigrationModeAuto, migrationTestTimeout)
	if err != nil || requeue {
		t.Fatalf("consume: requeue=%v err=%v", requeue, err)
	}
	fresh := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(ir), fresh); err != nil {
		t.Fatalf("get persisted IR: %v", err)
	}
	if len(fresh.Status.Migrations) != 1 {
		t.Fatalf("migrations = %+v, want one accepted request", fresh.Status.Migrations)
	}
	entry := fresh.Status.Migrations[0]
	if entry.RequestUUID != uuid || entry.Phase != v1beta1.MigrationPhaseAccepted || entry.SourceInstance != 0 || entry.FromNode != "node-a" || entry.SurgeInstance != nil {
		t.Fatalf("accepted record = %+v, want original instance/node intent without an allocated surge", entry)
	}
	ledger := loadTestLedger(t, c, parent)
	if len(ledger.Entries) != 1 || ledger.Entries[0].RequestUUID != uuid || ledger.Entries[0].Phase != audit.PhaseStarted {
		t.Fatalf("ledger = %+v, want one Started row for the consumed request", ledger.Entries)
	}
	if keys := migrationAnnotationsOf(t, c, parent); len(keys) != 0 {
		t.Fatalf("request annotation was not consumed: %v", keys)
	}
	current := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(source), current); err != nil {
		t.Fatalf("get successor source: %v", err)
	}
	if current.UID != recreated.UID || current.UID == source.UID || current.Spec.NodeName != "node-a" || current.DeletionTimestamp != nil {
		t.Fatalf("acceptance must leave the new-UID source intact: UID=%q node=%q deletion=%v", current.UID, current.Spec.NodeName, current.DeletionTimestamp)
	}
	pods := &corev1.PodList{}
	if err := c.List(ctx, pods, client.InNamespace(ir.Namespace)); err != nil {
		t.Fatalf("list pods after acceptance: %v", err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("acceptance created pods: got %d, want only the successor source", len(pods.Items))
	}
}

// TestMigrationRecordCopiesItsHintList: the engine's copy of a record shares
// no memory with the stored one, and an empty hint list reads as none, in
// both directions.
func TestMigrationRecordCopiesItsHintList(t *testing.T) {
	g := gomega.NewWithT(t)
	stored := acceptedEntry("u-hints")
	stored.HintTargetNodes = []string{"node-b", "node-c"}
	record := migrationToWorkload(stored)
	record.HintTargetNodes[0] = "changed"
	g.Expect(stored.HintTargetNodes).To(gomega.Equal([]string{"node-b", "node-c"}), "the engine's copy must not share the stored list")
	back := migrationFromWorkload(record)
	back.HintTargetNodes[1] = "changed"
	g.Expect(record.HintTargetNodes).To(gomega.Equal([]string{"changed", "node-c"}), "the stored copy must not share the engine's list")

	stored.HintTargetNodes = []string{}
	g.Expect(migrationToWorkload(stored).HintTargetNodes).To(gomega.BeNil(), "an empty hint list reads as none")
	g.Expect(migrationFromWorkload(workloadtypes.MigrationRecord{HintTargetNodes: []string{}}).HintTargetNodes).To(gomega.BeNil())
}

// Migration history needs a live read when a request or a move is in progress.

var updateMigrationSyncGoldens = flag.Bool("update-migration-sync", false, "re-record testdata/migration_sync_allocations.json from this run")

// migrationSyncRows is the largest reference replica: 4,000 Instances in
// one object.
const migrationSyncRows = 4000

// migrationSyncColumnBound is the row bound the operator configures for the
// column form of the status.
const migrationSyncColumnBound = 20000

// migrationSyncShape is one replica the migration sync runs over: its rows,
// the migration records the stored object and the pass's copy carry, and
// the migration request annotations on the parent.
type migrationSyncShape struct {
	name     string
	rows     int
	rowsOf   func(int) []v1beta1.OMENativeInstanceStatus
	records  []v1beta1.MigrationStatus
	requests map[string]string
}

// migrationSyncShapes are the budget's shapes at 4,000 Instances: at rest
// with every row equal, at rest as a reference replica stores it (every row
// with its own readySince), and the same replica with one migration in
// flight.
func migrationSyncShapes() []migrationSyncShape {
	return []migrationSyncShape{
		{name: "uniform/4000/at-rest", rows: migrationSyncRows, rowsOf: irstatustest.UniformRows},
		{name: "readySince/4000/at-rest", rows: migrationSyncRows, rowsOf: irstatustest.ReadySinceRows},
		{name: "readySince/4000/in-flight", rows: migrationSyncRows, rowsOf: irstatustest.ReadySinceRows,
			records: []v1beta1.MigrationStatus{acceptedEntry("u-in-flight")}},
	}
}

// migrationSyncFixture is one replica behind the fake apiserver with the
// reconciler's two views of it: the cache the pass's copy came from, and
// the live reader whose reads of the replica are counted.
type migrationSyncFixture struct {
	reconciler *Reconciler
	cache      client.Client
	// passCopy is the replica as the pass holds it: decoded from the cache.
	passCopy *v1beta1.InferenceReplica
	parent   *v1beta1.InferenceService
	// liveReads counts the live reads of the replica; writes counts every
	// write through either view.
	liveReads *fakeclient.Calls
	writes    *fakeclient.Calls
}

// newMigrationSyncFixture stores the replica in the column form production
// writes, with the shape's records, and decodes the pass's copy from it. No
// audit record exists, as on a replica that never migrated.
func newMigrationSyncFixture(tb testing.TB, shape migrationSyncShape) *migrationSyncFixture {
	tb.Helper()
	ir := baselineIR("llama-engine", "default", int32(shape.rows))
	ir.Status = *irstatustest.LogicalStatus(shape.rowsOf(shape.rows))
	for _, entry := range shape.records {
		ir.Status.Migrations = append(ir.Status.Migrations, *entry.DeepCopy())
	}
	selection, err := irstatus.SelectCandidate(&ir.Status, migrationSyncColumnBound)
	if err != nil || selection.Selected != irstatus.EncodingColumnarV2 {
		tb.Fatalf("%s: SelectCandidate() = %+v, %v; the column form must be selected", shape.name, selection, err)
	}
	stored := ir.DeepCopy()
	stored.Status = *selection.SelectedCandidate().Status
	parent := migrationParent(shape.requests, false)

	writes := fakeclient.CountingWrites()
	cache := fakeclient.New(tb,
		fakeclient.WithObjects(stored, parent),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceReplica{}),
		writes)
	liveReads := fakeclient.CountingVerb(fakeclient.Get).OnKind(&v1beta1.InferenceReplica{})
	live := fakeclient.Wrap(tb, cache, liveReads)

	decoder := irstatus.NewDecoder(migrationSyncColumnBound)
	passCopy := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(cache, decoder), client.ObjectKeyFromObject(stored), passCopy); err != nil {
		tb.Fatalf("%s: decode the pass's copy: %v", shape.name, err)
	}
	return &migrationSyncFixture{
		reconciler: &Reconciler{
			Client:                cache,
			APIReader:             live,
			Log:                   logf.Log.WithName("migration-sync"),
			Recorder:              record.NewFakeRecorder(16),
			Expectations:          workloadtypes.NewExpectations(),
			InstanceStatusDecoder: decoder,
			InstanceStatusTarget:  irstatus.EncodingColumnarV2,
			Clock:                 clocktesting.NewFakeClock(migrationTestNow),
		},
		cache:     cache,
		passCopy:  passCopy,
		parent:    parent,
		liveReads: liveReads,
		writes:    writes,
	}
}

// sync runs one migration sync of the pass over the fixture's copy.
func (f *migrationSyncFixture) sync(tb testing.TB) {
	tb.Helper()
	if err := f.reconciler.syncMigrationEntries(context.Background(), f.reconciler.Log, f.passCopy, f.parent, migrationTestTimeout, migrationTestRecordWindow); err != nil {
		tb.Fatalf("syncMigrationEntries: %v", err)
	}
}

// syncCountingLiveReads runs one sync and returns the live reads of the
// replica it made.
func (f *migrationSyncFixture) syncCountingLiveReads(tb testing.TB) int {
	tb.Helper()
	before := f.liveReads.Count()
	f.sync(tb)
	return f.liveReads.Count() - before
}

// storedRecords reads the migration records the stored replica carries.
func (f *migrationSyncFixture) storedRecords(tb testing.TB) []v1beta1.MigrationStatus {
	tb.Helper()
	fresh := &v1beta1.InferenceReplica{}
	if _, err := irstatus.GetDecoded(context.Background(), irstatus.NewReader(f.cache, f.reconciler.InstanceStatusDecoder), client.ObjectKeyFromObject(f.passCopy), fresh); err != nil {
		tb.Fatalf("read the stored replica: %v", err)
	}
	return fresh.Status.Migrations
}

// BenchmarkMigrationSync is the cost of the migration sync of one replica
// pass at fleet size, with the live reads of the replica it makes beside
// the time.
func BenchmarkMigrationSync(b *testing.B) {
	for _, shape := range migrationSyncShapes() {
		b.Run(shape.name, func(b *testing.B) {
			f := newMigrationSyncFixture(b, shape)
			b.ReportAllocs()
			start := f.liveReads.Count()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				f.sync(b)
			}
			b.StopTimer()
			b.ReportMetric(float64(f.liveReads.Count()-start)/float64(b.N), "live-reads/op")
		})
	}
}

// TestMigrationSyncStaysWithinBudget holds the allocations and the live
// reads of the migration sync of one pass at 4,000 Instances to the
// recorded golden. A read count of 0 or 1 has no slack under the golden's
// tolerance, so the reads are held exactly. A pass with nothing to import
// or trim writes nothing.
func TestMigrationSyncStaysWithinBudget(t *testing.T) {
	golden := allocbudget.Open(t, filepath.Join("testdata", "migration_sync_allocations.json"), *updateMigrationSyncGoldens)
	defer golden.Close()
	for _, shape := range migrationSyncShapes() {
		f := newMigrationSyncFixture(t, shape)
		golden.Check(shape.name+"/allocations", func() { f.sync(t) })
		reads := f.syncCountingLiveReads(t)
		golden.CheckCount(shape.name+"/live-reads", int64(reads))
		t.Logf("%s: %d live reads of the replica per sync", shape.name, reads)
		if n := f.writes.Count(); n != 0 {
			t.Errorf("%s: the sync wrote %d times; a pass with nothing to import or trim writes nothing", shape.name, n)
		}
	}
}

// smallMigrationSyncShape is a replica of eight Instances for the behaviour
// tests, with the given records stored and the given requests on the parent.
func smallMigrationSyncShape(records []v1beta1.MigrationStatus, requests map[string]string) migrationSyncShape {
	return migrationSyncShape{name: "uniform/8", rows: 8, rowsOf: irstatustest.UniformRows, records: records, requests: requests}
}

func TestSyncMigrationEntries_ReplicaAtRestIsNotReadLive(t *testing.T) {
	f := newMigrationSyncFixture(t, smallMigrationSyncShape(nil, nil))

	reads := f.syncCountingLiveReads(t)

	if reads != 0 {
		t.Errorf("live reads of the replica = %d, want 0: the copy carries no record, nothing is importable and the parent carries no request", reads)
	}
	if n := f.writes.Count(); n != 0 {
		t.Errorf("writes = %d, want 0", n)
	}
	if len(f.passCopy.Status.Migrations) != 0 {
		t.Errorf("the copy's records = %+v, want none", f.passCopy.Status.Migrations)
	}
}

func TestSyncMigrationEntries_RecordInFlightIsRefreshedFromLive(t *testing.T) {
	live := acceptedEntry("u-moving")
	live.Phase = v1beta1.MigrationPhaseSurgeReady
	f := newMigrationSyncFixture(t, smallMigrationSyncShape([]v1beta1.MigrationStatus{live}, nil))
	// The copy is one write behind: it still shows the record as Accepted.
	f.passCopy.Status.Migrations[0].Phase = v1beta1.MigrationPhaseAccepted

	reads := f.syncCountingLiveReads(t)

	if reads != 1 {
		t.Errorf("live reads of the replica = %d, want 1: a copy with a record is read live so the pass acts on the record's live phase", reads)
	}
	if n := f.writes.Count(); n != 0 {
		t.Errorf("writes = %d, want 0: nothing to import or trim", n)
	}
	if got := f.passCopy.Status.Migrations; len(got) != 1 || got[0].Phase != v1beta1.MigrationPhaseSurgeReady {
		t.Errorf("the copy's records = %+v, want u-moving at SurgeReady, the live phase", got)
	}
}

func TestSyncMigrationEntries_RequestOnTheParentIsRefreshedFromLive(t *testing.T) {
	requests := map[string]string{audit.MigrationRequestAnnotationPrefix + "u-asked": `{"component":"engine","instance":0}`}
	f := newMigrationSyncFixture(t, smallMigrationSyncShape([]v1beta1.MigrationStatus{acceptedEntry("u-asked")}, requests))
	// The copy is one write behind: the previous pass accepted the request
	// and the record is not in the cache yet.
	f.passCopy.Status.Migrations = nil

	reads := f.syncCountingLiveReads(t)

	if reads != 1 {
		t.Errorf("live reads of the replica = %d, want 1: a request on the parent is classified against the records the replica carries live", reads)
	}
	if n := f.writes.Count(); n != 0 {
		t.Errorf("writes = %d, want 0", n)
	}
	if got := f.passCopy.Status.Migrations; len(got) != 1 || got[0].RequestUUID != "u-asked" {
		t.Errorf("the copy's records = %+v, want the accepted record u-asked mirrored onto it", got)
	}
}

func TestSyncMigrationEntries_ReplacedReplicaAtRestIsLeftAlone(t *testing.T) {
	f := newMigrationSyncFixture(t, smallMigrationSyncShape([]v1beta1.MigrationStatus{acceptedEntry("u-1")}, nil))
	// The pass holds the copy of a replica that was deleted and re-created
	// under the same name; the copy is at rest.
	f.passCopy.UID = "deleted-uid"
	f.passCopy.Status.Migrations = nil

	reads := f.syncCountingLiveReads(t)

	if reads != 0 {
		t.Errorf("live reads of the replica = %d, want 0: a copy at rest is not read, so the replacement is found by the first write of the pass", reads)
	}
	if n := f.writes.Count(); n != 0 {
		t.Errorf("writes = %d, want 0: nothing lands on the replacement", n)
	}
	if got := f.storedRecords(t); len(got) != 1 || got[0].RequestUUID != "u-1" {
		t.Errorf("stored records = %+v, want the replacement's own record u-1 untouched", got)
	}
}

// Importing migration history preserves its times and placement.

// The import keeps unfinished manual requests in their recorded order.
func TestImportableMigrationRows(t *testing.T) {
	now := metav1.NewTime(migrationTestNow)
	start := metav1.NewTime(migrationTestNow.Add(-time.Minute))
	row := startedRow("a", "engine", 2, 0, "maintenance", start.Format(time.RFC3339))
	row.Revision = "earlier"
	row.HintTargetNodes = []string{"node-b", "node-c"}
	record := v1beta1.MigrationStatus{
		RequestUUID: "a", SourceInstance: 2, FromNode: "node-a", SurgeInstance: ptr.To(int32(0)),
		Trigger: v1beta1.MigrationTriggerManual, Phase: v1beta1.MigrationPhaseAccepted,
		Reason: "maintenance", HintTargetNodes: []string{"node-b", "node-c"},
		StartedAt: start, AllocatedAt: &start, Deadline: metav1.NewTime(now.Add(migrationTestTimeout)),
	}
	manual := []v1beta1.MigrationStatus{record}
	completed := audit.Entry{RequestUUID: "a", Component: "decoder", Phase: audit.PhaseCompleted}
	failed := audit.Entry{RequestUUID: "a", Phase: audit.PhaseFailed}
	forceDeleted := failed
	forceDeleted.Reason = audit.ReasonForceDelete
	sibling := row
	sibling.Component = "decoder"
	auto := row
	auto.Reason = audit.ReasonAutoRecover
	force := row
	force.Reason = audit.ReasonForceDelete
	unknown := row
	unknown.Phase = "other"
	other := row
	other.RequestUUID = "b"
	otherRecord := record
	otherRecord.RequestUUID = "b"
	for _, test := range []struct {
		name    string
		history *audit.Ledger
		want    []v1beta1.MigrationStatus
	}{
		{"no history", nil, nil},
		{"empty history", &audit.Ledger{}, nil},
		{"completed in another component after the start", &audit.Ledger{Entries: []audit.Entry{row, completed}}, nil},
		{"failed before the start", &audit.Ledger{Entries: []audit.Entry{failed, row}}, nil},
		{"force deletion with the same request identifier leaves the migration open", &audit.Ledger{Entries: []audit.Entry{forceDeleted, row}}, manual},
		{"only started work for this component qualifies", &audit.Ledger{Entries: []audit.Entry{sibling, unknown, auto, force}}, nil},
		{"eligible starts keep history order including repeats", &audit.Ledger{Entries: []audit.Entry{other, row, other}}, []v1beta1.MigrationStatus{otherRecord, record, otherRecord}},
		{"two distinct requests keep history order", &audit.Ledger{Entries: []audit.Entry{other, row}}, []v1beta1.MigrationStatus{otherRecord, record}},
	} {
		t.Run(test.name, func(t *testing.T) {
			before, err := json.Marshal(test.history)
			require.NoError(t, err)
			got := importableLedgerMigrations(test.history, "engine", now, migrationTestTimeout)
			require.Empty(t, cmp.Diff(test.want, got))
			after, err := json.Marshal(test.history)
			require.NoError(t, err)
			require.Equal(t, before, after, "import changed the audit history")
		})
	}
}

// An imported move keeps its own placement and uses the recorded start whenever it can.
func TestImportedMigrationTimesAndPlacement(t *testing.T) {
	now := metav1.NewTime(migrationTestNow)
	start := metav1.NewTime(migrationTestNow.Add(-time.Hour + time.Nanosecond))
	for _, test := range []struct {
		name, timestamp string
		surge           int32
		start           metav1.Time
		allocated       *metav1.Time
		index           *int32
	}{
		{"zero is an allocated Instance", start.Format(time.RFC3339Nano), 0, start, &start, ptr.To(int32(0))},
		{"malformed start takes the import time", "unreadable", 3, now, &now, ptr.To(int32(3))},
		{"missing start takes the import time", "", 1, now, &now, ptr.To(int32(1))},
		{"unallocated Instance keeps its recorded start", start.Format(time.RFC3339Nano), -1, start, nil, nil},
		{"any negative index means unallocated", "", -2, now, nil, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			row := startedRow("a", "engine", 2, test.surge, "", test.timestamp)
			row.HintTargetNodes = []string{"node-c"}
			history := &audit.Ledger{Entries: []audit.Entry{row}}
			got := importableLedgerMigrations(history, "engine", now, 0)
			want := v1beta1.MigrationStatus{
				RequestUUID: "a", Trigger: v1beta1.MigrationTriggerManual, Phase: v1beta1.MigrationPhaseAccepted,
				SourceInstance: 2, FromNode: "node-a", HintTargetNodes: []string{"node-c"}, StartedAt: test.start,
				SurgeInstance: test.index, AllocatedAt: test.allocated, Deadline: now,
			}
			require.Empty(t, cmp.Diff([]v1beta1.MigrationStatus{want}, got))
			history.Entries[0].HintTargetNodes[0] = "node-d"
			history.Entries[0].SurgeInstance++
			require.Empty(t, cmp.Diff(want, got[0]), "imported placement shares data with the audit row")
			got[0].StartedAt = metav1.NewTime(now.Add(time.Hour))
			require.Empty(t, cmp.Diff(test.allocated, got[0].AllocatedAt), "allocation time follows later edits to the start")
		})
	}
}

// The controller answers migration requests and records their outcomes.

const (
	firstRequestKey  = audit.MigrationRequestAnnotationPrefix + "a"
	secondRequestKey = audit.MigrationRequestAnnotationPrefix + "b"
	readHistory      = "get ConfigMap"
	appendStatus     = "get InferenceReplica, status InferenceReplica"
	saveNewHistory   = "create ConfigMap"
	clearRequests    = "get InferenceService, update InferenceService"
	acceptAndSave    = readHistory + ", " + appendStatus + ", " + saveNewHistory
	acceptAndClear   = acceptAndSave + ", " + clearRequests
)

// requestCalls records calls to Kubernetes, including writes it refuses.
type requestCalls struct {
	order  []string
	before func(string) error
}

// attempt records the call before applying the failure chosen by the test.
func (calls *requestCalls) attempt(verb string, object client.Object) error {
	operation := verb + " " + reflect.TypeOf(object).Elem().Name()
	calls.order = append(calls.order, operation)
	if calls.before != nil {
		return calls.before(operation)
	}
	return nil
}

// observe wraps the replica controller's client. Tests read the stored result through the original client.
func (calls *requestCalls) observe(store client.WithWatch) client.WithWatch {
	return interceptor.NewClient(store, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if err := calls.attempt("get", object); err != nil {
				return err
			}
			return c.Get(ctx, key, object, options...)
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, name string, object client.Object, options ...client.SubResourceUpdateOption) error {
			if err := calls.attempt(name, object); err != nil {
				return err
			}
			return c.SubResource(name).Update(ctx, object, options...)
		},
		Create: func(ctx context.Context, c client.WithWatch, object client.Object, options ...client.CreateOption) error {
			if err := calls.attempt("create", object); err != nil {
				return err
			}
			return c.Create(ctx, object, options...)
		},
		Update: func(ctx context.Context, c client.WithWatch, object client.Object, options ...client.UpdateOption) error {
			if err := calls.attempt("update", object); err != nil {
				return err
			}
			return c.Update(ctx, object, options...)
		},
	})
}

type migrationRequestCase struct {
	name            string
	annotations     map[string]string
	liveAnnotations map[string]string
	noParent        bool
	initialStatus   []v1beta1.MigrationStatus
	initialHistory  []audit.Entry
	mode            workloadtypes.MigrationMode
	failCall        string
	failure         error

	calls     string
	status    []v1beta1.MigrationStatus
	history   []audit.Entry
	cleared   []string
	warnings  []string
	requeue   bool
	errorText string
}

// check compares the stored objects, the caller's copies and every warning after one pass.
func (row migrationRequestCase) check(t *testing.T) {
	t.Helper()
	ctx := t.Context()
	parent := migrationParent(maps.Clone(row.annotations), true)
	ir := baselineIR("engine", parent.Namespace, 1)
	ir.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{{Index: 0, RunningRevision: "current"}}
	ir.Status.Migrations = row.initialStatus
	var objects []client.Object
	if row.initialHistory != nil {
		objects = append(objects, ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{Entries: row.initialHistory}))
	}
	r, store, _, ir, parent := newConsumeFixture(t, ir, parent, objects...)
	input := parent
	if row.noParent {
		input = nil
	}
	calls := requestCalls{before: func(operation string) error {
		if operation == row.failCall {
			return row.failure
		}
		return nil
	}}
	r.Client = calls.observe(store.(client.WithWatch))
	r.APIReader = r.Client
	if row.liveAnnotations != nil {
		cached := fake.NewClientBuilder().WithScheme(testScheme(t)).WithObjects(parent.DeepCopy(), ir.DeepCopy()).Build()
		r.Client = &staleReadingClient{Client: r.Client, reader: calls.observe(cached)}
		fresh := parent.DeepCopy()
		fresh.Annotations = maps.Clone(row.liveAnnotations)
		require.NoError(t, store.Update(ctx, fresh))
	}
	events := &capturingRecorder{}
	r.Recorder = events

	requeue, err := r.consumeMigrationRequests(ctx, r.Log, ir, input, row.mode, migrationTestTimeout)
	if row.errorText == "" {
		require.NoError(t, err)
	} else {
		require.EqualError(t, err, row.errorText)
		require.ErrorIs(t, err, row.failure)
	}
	require.Equal(t, row.requeue, requeue)
	require.Equal(t, row.calls, strings.Join(calls.order, ", "))
	var warnings []string
	for _, event := range events.events {
		require.Same(t, parent, event.object)
		warnings = append(warnings, event.kind+" "+event.reason+" "+event.message)
	}
	require.Equal(t, row.warnings, warnings)

	fresh := &v1beta1.InferenceReplica{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(ir), fresh))
	require.Empty(t, cmp.Diff(row.status, fresh.Status.Migrations), "stored status")
	require.Empty(t, cmp.Diff(row.status, ir.Status.Migrations), "caller's status")
	row.checkHistory(t, store, parent)
	require.True(t, maps.Equal(remainingAnnotations(row.annotations, row.cleared), parent.Annotations), "caller's annotations: %v", parent.Annotations)
	storedParent := &v1beta1.InferenceService{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(parent), storedParent))
	live := row.annotations
	if row.liveAnnotations != nil {
		live = row.liveAnnotations
	}
	require.True(t, maps.Equal(remainingAnnotations(live, row.cleared), storedParent.Annotations), "stored annotations: %v", storedParent.Annotations)
}

// Kubernetes follows the service's controller reference when it cleans up new history.
func (row migrationRequestCase) checkHistory(t *testing.T, store client.Client, parent *v1beta1.InferenceService) {
	t.Helper()
	require.Empty(t, cmp.Diff(row.history, loadTestLedger(t, store, parent).Entries))
	if row.initialHistory != nil || len(row.history) == 0 {
		return
	}
	history := &corev1.ConfigMap{}
	key := client.ObjectKey{Namespace: parent.Namespace, Name: audit.ConfigMapNameForOwner(parent)}
	require.NoError(t, store.Get(t.Context(), key, history))
	require.Equal(t, metav1.NewControllerRef(parent, isvcGVK), metav1.GetControllerOf(history))
}

// remainingAnnotations keeps every key and value except those the case expects OME to remove.
func remainingAnnotations(annotations map[string]string, cleared []string) map[string]string {
	remaining := maps.Clone(annotations)
	for _, key := range cleared {
		delete(remaining, key)
	}
	return remaining
}

// datedRequest fixes the request time independently of the controller clock.
func datedRequest(instance int32) string {
	return fmt.Sprintf(`{"schemaVersion":"v1","component":"engine","instance":%d,"from_node":"node-a","reason":"maintenance","requested_at":%q}`,
		instance, migrationTestNow.Add(-time.Minute).Format(time.RFC3339))
}

// Each answer covers both copies of the request and the replica history visible after the pass.
func TestMigrationRequestAnswers(t *testing.T) {
	valid := map[string]string{firstRequestKey: datedRequest(0)}
	cleared := []string{firstRequestKey}
	record := acceptedEntry("a")
	started := startedRow("a", "engine", 0, -1, "maintenance", migrationTestNow.Add(-time.Minute).Format(time.RFC3339))
	missing := record
	missing.SourceInstance = 2
	missingRow := started
	missingRow.SourceInstance = 2
	terminal := audit.Entry{RequestUUID: "a", Phase: audit.PhaseFailed, Component: "decoder"}
	second := map[string]string{firstRequestKey: datedRequest(0), secondRequestKey: datedRequest(1)}
	for _, row := range []migrationRequestCase{
		{name: "no parent", noParent: true},
		{name: "no annotations"},
		{name: "only other annotations", annotations: map[string]string{"note": "keep"}},
		{name: "one valid request", annotations: valid, calls: acceptAndClear,
			status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
		{name: "missing Instance is accepted for the executor to check", annotations: map[string]string{firstRequestKey: datedRequest(2)},
			calls: acceptAndClear, status: []v1beta1.MigrationStatus{missing}, history: []audit.Entry{missingRow}, cleared: cleared},
		{name: "request for an earlier revision", annotations: map[string]string{firstRequestKey: strings.TrimSuffix(datedRequest(0), "}") + `,"revision":"earlier"}`},
			calls: acceptAndClear, status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
		{name: "stale parent retains a later request", annotations: valid, liveAnnotations: second,
			calls: acceptAndClear, status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
		{name: "a changed value under the same key is cleared", annotations: valid, liveAnnotations: map[string]string{firstRequestKey: datedRequest(1)},
			calls: acceptAndClear, status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
		{name: "an accepted request takes precedence over its unreadable value", annotations: map[string]string{firstRequestKey: "{"},
			initialStatus: []v1beta1.MigrationStatus{record}, calls: readHistory + ", " + clearRequests, status: []v1beta1.MigrationStatus{record}, cleared: cleared},
		{name: "history records the request as failed", annotations: valid, initialHistory: []audit.Entry{terminal},
			calls: readHistory + ", " + clearRequests, history: []audit.Entry{terminal}, cleared: cleared},
		{name: "a sibling answers its own request", annotations: map[string]string{firstRequestKey: validMigrationRequestJSON("decoder", 0)}, calls: readHistory},
		{name: "the second valid request waits", annotations: second, calls: acceptAndClear,
			status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
		{name: "another writer already cleared the key", annotations: valid, liveAnnotations: map[string]string{"note": "keep"},
			calls: acceptAndSave + ", get InferenceService", status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{started}, cleared: cleared},
	} {
		t.Run(row.name, row.check)
	}
}

// The reason a request is rejected determines the warning and where OME records the refusal.
func TestMigrationRequestRejections(t *testing.T) {
	const refused = "migrations disabled by MigrationPolicy Mode=Never"
	const rejected = "Warning MigrationRequestRejected OMENative migration uuid="
	now := metav1.NewTime(migrationTestNow)
	recordedTime := migrationTestNow.Format(time.RFC3339)
	record := acceptedEntry("a")
	record.Phase, record.Message, record.CompletedAt, record.Deadline = v1beta1.MigrationPhaseFailed, refused, &now, now
	failed := audit.Entry{RequestUUID: "a", Component: "engine", FromNode: "node-a", Phase: audit.PhaseFailed, StartedAt: recordedTime, CompletedAt: recordedTime, Outcome: refused}
	secondRecord, secondRow := record, failed
	secondRecord.RequestUUID, secondRow.RequestUUID = "b", "b"
	secondRecord.SourceInstance, secondRow.SourceInstance = 1, 1
	cleared := []string{firstRequestKey}
	for _, row := range []migrationRequestCase{
		{name: "disabled migrations answer both requests", annotations: map[string]string{firstRequestKey: datedRequest(0), secondRequestKey: datedRequest(1)},
			mode: workloadtypes.MigrationModeNever, calls: readHistory + ", " + appendStatus + ", " + appendStatus + ", " + saveNewHistory + ", " + clearRequests,
			status: []v1beta1.MigrationStatus{record, secondRecord}, history: []audit.Entry{failed, secondRow}, cleared: []string{firstRequestKey, secondRequestKey},
			warnings: []string{rejected + "a rejected: " + refused, rejected + "b rejected: " + refused}},
		{name: "disabled migrations record a refusal", annotations: map[string]string{firstRequestKey: datedRequest(0)}, mode: workloadtypes.MigrationModeNever,
			calls: acceptAndClear, status: []v1beta1.MigrationStatus{record}, history: []audit.Entry{failed}, cleared: cleared,
			warnings: []string{rejected + "a rejected: " + refused}},
		{name: "a missing request identifier produces a warning without a history row", annotations: map[string]string{audit.MigrationRequestAnnotationPrefix: "{"},
			calls: readHistory + ", " + clearRequests, cleared: []string{audit.MigrationRequestAnnotationPrefix},
			warnings: []string{rejected + " rejected: annotation key carries no request UUID"}},
	} {
		t.Run(row.name, row.check)
	}
	for _, invalid := range []struct {
		name, value, reason, component string
		instance                       int32
		fromNode, event                string
	}{
		{"malformed input", "{", "parse migration request: unexpected end of JSON input", "", 0, "", "MigrationRequestRejected"},
		{"unsupported schema", `{"schemaVersion":"other"}`, `UnsupportedSchemaVersion: "other"`, "", 0, "", "UnsupportedSchemaVersion"},
		{"component is absent", validMigrationRequestJSON("prefill", 0), `component "prefill" does not exist on this InferenceService`, "prefill", 0, "node-a", "MigrationRequestRejected"},
		{"negative Instance", validMigrationRequestJSON("engine", -1), "instance must be >= 0, got -1", "engine", -1, "node-a", "MigrationRequestRejected"},
	} {
		row := migrationRequestCase{name: invalid.name, annotations: map[string]string{firstRequestKey: invalid.value},
			calls: readHistory + ", " + saveNewHistory + ", " + clearRequests, cleared: cleared,
			warnings: []string{"Warning " + invalid.event + " OMENative migration uuid=a rejected: " + invalid.reason},
			history: []audit.Entry{{RequestUUID: "a", Component: invalid.component, SourceInstance: invalid.instance, FromNode: invalid.fromNode,
				Phase: audit.PhaseFailed, StartedAt: recordedTime, CompletedAt: recordedTime, Outcome: invalid.reason}}}
		t.Run(row.name, row.check)
	}
}

// When Kubernetes refuses a call, earlier writes remain visible and later requests can be retried.
func TestMigrationRequestWriteFailures(t *testing.T) {
	requests := map[string]string{firstRequestKey: datedRequest(0)}
	record := []v1beta1.MigrationStatus{acceptedEntry("a")}
	started := []audit.Entry{startedRow("a", "engine", 0, -1, "maintenance", migrationTestNow.Add(-time.Minute).Format(time.RFC3339))}
	refusal := errors.New("write refused")
	conflict := apierrors.NewConflict(corev1.Resource("inferenceservices"), "service", refusal)
	missing := apierrors.NewNotFound(corev1.Resource("inferenceservices"), "service")
	historyDescription := "migration audit " + strings.ToLower(reflect.TypeFor[audit.Ledger]().Name())
	historyName := audit.ConfigMapNameForOwner(migrationParent(nil, false))
	for _, row := range []migrationRequestCase{
		{name: "a later status error leaves the earlier warning and both requests", failCall: "status InferenceReplica", failure: refusal,
			annotations: map[string]string{firstRequestKey: "{", secondRequestKey: datedRequest(1)},
			calls:       readHistory + ", " + appendStatus, errorText: "append migration status entry (uuid=b): update IR status: write refused",
			warnings: []string{"Warning MigrationRequestRejected OMENative migration uuid=a rejected: parse migration request: unexpected end of JSON input"}},
		{name: "unreadable history leaves the request", failCall: readHistory, failure: refusal, calls: readHistory,
			errorText: "load " + historyDescription + ": get audit configmap " + historyName + ": write refused"},
		{name: "refused status write stops the pass", failCall: "status InferenceReplica", failure: refusal,
			calls: readHistory + ", " + appendStatus, errorText: "append migration status entry (uuid=a): update IR status: write refused"},
		{name: "refused history write leaves the status and the request", failCall: saveNewHistory, failure: refusal,
			calls: acceptAndSave, status: record, errorText: "persist " + historyDescription + ": create audit configmap " + historyName + ": write refused"},
		{name: "refused parent read leaves the recorded move", failCall: "get InferenceService", failure: refusal,
			calls: acceptAndSave + ", get InferenceService", status: record, history: started, errorText: "delete consumed migration-request annotations: write refused"},
		{name: "refused parent update leaves the request", failCall: "update InferenceService", failure: refusal,
			calls: acceptAndClear, status: record, history: started, errorText: "delete consumed migration-request annotations: write refused"},
		{name: "parent conflicts exhaust the retries", failCall: "update InferenceService", failure: conflict,
			calls: acceptAndSave + strings.Repeat(", "+clearRequests, retry.DefaultRetry.Steps), status: record, history: started, requeue: true},
		{name: "missing parent ends this pass", failCall: "get InferenceService", failure: missing,
			calls: acceptAndSave + ", get InferenceService", status: record, history: started},
	} {
		if row.annotations == nil {
			row.annotations = requests
		}
		t.Run(row.name, row.check)
	}
}

// A pass saves all answered requests together and leaves requests for later passes on the parent.
func TestMigrationRequestBatch(t *testing.T) {
	const invalidKey = audit.MigrationRequestAnnotationPrefix + "c"
	const siblingKey = audit.MigrationRequestAnnotationPrefix + "d"
	const reason = "instance must be >= 0, got -2"
	recordedTime := migrationTestNow.Format(time.RFC3339)
	row := migrationRequestCase{
		annotations: map[string]string{
			siblingKey: validMigrationRequestJSON("decoder", 0), invalidKey: validMigrationRequestJSON("engine", -2),
			secondRequestKey: datedRequest(1), firstRequestKey: datedRequest(0), "description": "keep",
		},
		calls: acceptAndClear, cleared: []string{firstRequestKey, invalidKey}, status: []v1beta1.MigrationStatus{acceptedEntry("a")},
		history: []audit.Entry{
			startedRow("a", "engine", 0, -1, "maintenance", migrationTestNow.Add(-time.Minute).Format(time.RFC3339)),
			{RequestUUID: "c", Component: "engine", SourceInstance: -2, FromNode: "node-a", Phase: audit.PhaseFailed, StartedAt: recordedTime, CompletedAt: recordedTime, Outcome: reason},
		},
		warnings: []string{"Warning MigrationRequestRejected OMENative migration uuid=c rejected: " + reason},
	}
	row.check(t)
}

// A competing history write can leave a refused request recorded only on the replica.
func TestMigrationRequestHistoryConflict(t *testing.T) {
	ctx := t.Context()
	parent := migrationParent(map[string]string{firstRequestKey: datedRequest(0)}, false)
	ir := baselineIR("engine", parent.Namespace, 1)
	history := ledgerCMForOwner(t, parent.Name, parent.Namespace, &audit.Ledger{})
	r, store, events, ir, parent := newConsumeFixture(t, ir, parent, history)
	sibling := audit.Entry{RequestUUID: "other", Component: "decoder", Phase: audit.PhaseStarted}
	calls := requestCalls{before: func(operation string) error {
		if operation == "update ConfigMap" {
			current := loadTestLedger(t, store, parent)
			current.UpsertEntry(sibling)
			require.NoError(t, audit.PersistLedgerForOwner(ctx, store, parent, isvcGVK, current))
		}
		return nil
	}}
	r.Client = calls.observe(store.(client.WithWatch))
	r.APIReader = r.Client
	requeue, err := r.consumeMigrationRequests(ctx, r.Log, ir, parent, workloadtypes.MigrationModeNever, migrationTestTimeout)
	require.True(t, apierrors.IsConflict(err), "got %v", err)
	require.False(t, requeue)
	require.Equal(t, []string{firstRequestKey}, migrationAnnotationsOf(t, store, parent))
	require.Len(t, ir.Status.Migrations, 1)
	require.Equal(t, v1beta1.MigrationPhaseFailed, ir.Status.Migrations[0].Phase)
	require.Len(t, events.Events, 1)
	require.Equal(t, "Warning MigrationRequestRejected OMENative migration uuid=a rejected: migrations disabled by MigrationPolicy Mode=Never", <-events.Events)

	requeue, err = r.consumeMigrationRequests(ctx, r.Log, ir, parent, workloadtypes.MigrationModeNever, migrationTestTimeout)
	require.NoError(t, err)
	require.False(t, requeue)
	require.Empty(t, migrationAnnotationsOf(t, store, parent))
	require.Empty(t, parent.Annotations)
	require.Empty(t, events.Events)
	fresh := &v1beta1.InferenceReplica{}
	require.NoError(t, store.Get(ctx, client.ObjectKeyFromObject(ir), fresh))
	require.Empty(t, cmp.Diff(ir.Status.Migrations, fresh.Status.Migrations))
	require.Equal(t, []audit.Entry{sibling}, loadTestLedger(t, store, parent).Entries)
	require.Equal(t, readHistory+", "+appendStatus+", get ConfigMap, update ConfigMap, "+readHistory+", "+clearRequests, strings.Join(calls.order, ", "))
}
