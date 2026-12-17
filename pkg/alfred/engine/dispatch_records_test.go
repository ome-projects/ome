package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// previousReleaseJournal is the journal as the release before the records
// reads it, which rejects any other field.
type previousReleaseJournal struct {
	Version string `json:"version"`
	Entries []struct {
		UUID              string            `json:"uuid"`
		Workload          map[string]string `json:"workload"`
		WorkloadUID       string            `json:"workloadUID"`
		IRName            string            `json:"irName"`
		IRUID             string            `json:"irUID"`
		Component         string            `json:"component"`
		Instance          int32             `json:"instance"`
		FromNode          string            `json:"fromNode"`
		Targets           []string          `json:"targets,omitempty"`
		Payload           string            `json:"payload"`
		SourceFingerprint string            `json:"sourceFingerprint"`
		CreatedAt         time.Time         `json:"createdAt"`
		LastAttempt       *time.Time        `json:"lastAttempt,omitempty"`
		AcknowledgedAt    *time.Time        `json:"acknowledgedAt,omitempty"`
		CompletedAt       *time.Time        `json:"completedAt,omitempty"`
		Phase             string            `json:"phase"`
		Reason            string            `json:"reason,omitempty"`
	} `json:"entries"`
	BackoffUntil *time.Time `json:"backoffUntil,omitempty"`
}

var previousReleasePhases = map[string]bool{
	"prepared":     true,
	"submitted":    true,
	"acknowledged": true,
	"completed":    true,
	"failed":       true,
	"stalled":      true,
}

// TestTheJournalStaysInThePreviousReleaseFormat stores a domain move for a
// gang and abandons another that was never sent. The journal keeps only the
// fields and phases the previous release reads; the beneficiary and the
// abandoned request are recorded under their own key.
func TestTheJournalStaysInThePreviousReleaseFormat(t *testing.T) {
	f := newDomainCase(t, "b")
	first := decisionFor(t, f.runPlanAt(t, 0, f.moves[0]), "prod/a")
	if first.DispatchStatus != dispatchSubmitted || first.RequestUUID == "" {
		t.Fatalf("first move: %+v, want submitted with UUID", first)
	}
	f.cl.failBeforeApply = true
	second := decisionFor(t, f.runPlanAt(t, time.Second, f.moves[1]), "prod/b")
	if second.DispatchReason != "SubmissionUncertain" || second.RequestUUID == "" {
		t.Fatalf("second move: %+v, want a write attempt that did not apply", second)
	}
	f.cl.failBeforeApply = false
	f.runPlanAt(t, dispatchAbandonTimeout+time.Second)

	cm := journalConfigMap(t, f.cl.Client)
	raw, ok := cm.Data["state.json"]
	if !ok {
		t.Fatal(`missing "state.json" key in dispatch state ConfigMap`)
	}
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	var previous previousReleaseJournal
	if err := decoder.Decode(&previous); err != nil {
		t.Fatalf("the previous release cannot read %s: %v", raw, err)
	}
	if previous.Version != "v1" {
		t.Fatalf("journal version = %q, want %q", previous.Version, "v1")
	}
	if len(previous.Entries) != 1 || previous.Entries[0].UUID != first.RequestUUID || !previousReleasePhases[previous.Entries[0].Phase] {
		t.Fatalf("journal entries = %+v, want only %s in a previous-release phase", previous.Entries, first.RequestUUID)
	}
	records, err := decodeDispatchRecords(cm)
	if err != nil {
		t.Fatal(err)
	}
	submitted, ok := records.Requests[first.RequestUUID]
	if !ok || submitted.Beneficiary != f.moves[0].Beneficiary || submitted.Stored == nil {
		t.Fatalf("first record %s = %+v (present=%t), want beneficiary %q and Stored set", first.RequestUUID, submitted, ok, f.moves[0].Beneficiary)
	}
	abandoned, ok := records.Requests[second.RequestUUID]
	if !ok || !abandoned.Domain || abandoned.Left == nil || abandoned.Stored != nil {
		t.Fatalf("second record %s = %+v (present=%t), want domain departure with Stored nil", second.RequestUUID, abandoned, ok)
	}
	if len(records.Requests) != 2 {
		t.Fatalf("records = %+v, want only the two requests", records.Requests)
	}
}

// TestNewDomainWorkWaitsWhileTheRecordsAreFull: with no room for another
// record a domain move is withheld, so no charge is forgotten; an evacuation
// is still submitted.
func TestNewDomainWorkWaitsWhileTheRecordsAreFull(t *testing.T) {
	f := newDomainCase(t, "b")
	cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	left := testNow.Add(-2 * time.Hour)
	for i := range dispatchRecordsMax {
		j.records.Requests[fmt.Sprintf("00000000-0000-4000-8000-%012d", i)] = requestRecord{Domain: true, Beneficiary: "g@d", Stored: &left, Left: &left}
	}
	if err := saveDispatchJournal(context.Background(), f.cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	f.d.Simulator = feasibleSimulator(nil)
	evacuation := evacuationOf(f.moves[1], policy.ReasonNodeMaintenance)
	ds := f.runPlanAt(t, 0, f.moves[0], evacuation)
	if got := decisionFor(t, ds, "prod/a"); got.DispatchReason != "DispatchRecordsFull" {
		t.Fatalf("domain move: %+v, want withheld DispatchRecordsFull", got)
	}
	if got := decisionFor(t, ds, "prod/b"); got.DispatchStatus != "submitted" || f.cl.patches != 1 {
		t.Fatalf("evacuation: %+v patches=%d, want submitted", got, f.cl.patches)
	}
}

// TestFullRecordsAgeOutWithoutOtherWork: the records hold 1,024 domain
// requests that left the journal over a day ago, and nothing is unresolved.
// Two days later a domain move is submitted: the records that no longer
// matter expire before the records are judged full. With 1,023 the move was
// submitted too.
func TestFullRecordsAgeOutWithoutOtherWork(t *testing.T) {
	for _, n := range []int{dispatchRecordsMax - 1, dispatchRecordsMax} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := context.Background()
			f := newDomainCase(t)
			cm, j, err := loadDispatchJournal(ctx, f.cl.Client, "ome")
			if err != nil {
				t.Fatal(err)
			}
			for i := range n {
				stored := testNow.Add(-time.Duration(i+66) * time.Minute)
				left := stored.Add(64 * time.Minute)
				j.records.Requests[fmt.Sprintf("00000000-0000-4000-8000-%012d", i)] = requestRecord{Domain: true, Beneficiary: "waiting/gang/engine/0@zone", Stored: &stored, Counted: true, Left: &left}
			}
			if err := saveDispatchJournal(ctx, f.cl.Client, cm, j); err != nil {
				t.Fatal(err)
			}
			f.leader = &Arbiter{Ledger: NewLedger()}
			got := decisionFor(t, f.runPlanAt(t, 48*time.Hour, f.moves[0]), "prod/a")
			if got.DispatchStatus != "submitted" {
				t.Fatalf("domain move two days after %d requests left the journal: %+v, want submitted", n, got)
			}
		})
	}
}

// paddedBeneficiary is a valid beneficiary name of about n characters.
func paddedBeneficiary(i, n int) string {
	name := fmt.Sprintf("w%03d", i)
	for len(name) < n {
		if len(name)%50 == 49 {
			name += "."
		} else {
			name += "x"
		}
	}
	return "prod/" + strings.TrimSuffix(name, ".") + "x/engine/0@source"
}

// domainHistoryOfSize records 799 domain requests that left the journal and one
// that just ended in it, encoded to the records' size limit less free. It
// returns the oldest and second-oldest departed request UUIDs.
func domainHistoryOfSize(t *testing.T, cl client.Client, free int) (oldest, nextOldest string) {
	t.Helper()
	ctx := context.Background()
	cm, j, err := loadDispatchJournal(ctx, cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 800)
	for i := range ids {
		ids[i] = fmt.Sprintf("00000000-0000-4000-8000-%012d", i)
		stored := testNow.Add(-time.Minute - time.Duration(i+61)*90*time.Second)
		deadline, left := stored.Add(time.Hour), stored.Add(62*time.Minute)
		j.records.Requests[ids[i]] = requestRecord{Domain: true, Beneficiary: paddedBeneficiary(i, 30), Stored: &stored, Counted: true, Deadline: &deadline, Left: &left}
	}
	latest := journalMove(t, "prod/finished", "recent-node", policy.ReasonDomainFragmentation, true, testNow.Add(-30*time.Second))
	latest.UUID = ids[0]
	j.Entries = append(j.Entries, latest)
	rec := j.records.Requests[latest.UUID]
	rec.Left, rec.Stored = nil, &latest.CreatedAt
	j.records.Requests[latest.UUID] = rec
	data, err := encodeDispatchRecords(j.records)
	if err != nil {
		t.Fatal(err)
	}
	remaining := dispatchRecordsMaxBytes - free - len(data)
	for i, id := range ids {
		add := min(remaining, 210)
		rec := j.records.Requests[id]
		rec.Beneficiary = paddedBeneficiary(i, 30+add)
		j.records.Requests[id] = rec
		if remaining -= add; remaining == 0 {
			break
		}
	}
	if err := saveDispatchJournal(ctx, cl, cm, j); err != nil {
		t.Fatal(err)
	}
	if size := len(journalConfigMap(t, cl).Data[dispatchRecordsKey]); size != dispatchRecordsMaxBytes-free {
		t.Fatalf("fixture: records of %d bytes, want %d", size, dispatchRecordsMaxBytes-free)
	}
	return ids[len(ids)-1], ids[len(ids)-2]
}

// TestDomainHistoryLeavesHealthEvacuationsRoom: the records hold 799 departed
// domain requests and one current entry, up to 8 KiB or 8 bytes below their
// size limit, and nothing is in flight. A health evacuation is submitted either
// way: the oldest of that history goes to make room. A domain move beside the
// same records waits: their encoding is past the share domain work may use.
func TestDomainHistoryLeavesHealthEvacuationsRoom(t *testing.T) {
	for _, free := range []int{8192, 8} {
		t.Run(fmt.Sprint(free), func(t *testing.T) {
			f := newDomainCase(t)
			f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 50
			oldest, _ := domainHistoryOfSize(t, f.cl.Client, free)
			before := len(loadedJournal(t, f.cl.Client).records.Requests)
			f.d.Simulator = feasibleSimulator(nil)
			health := evacuationOf(f.moves[0], policy.ReasonNodeUnhealthy)
			ds := f.runPlanAt(t, 0, health)
			got := decisionFor(t, ds, "prod/a")
			if got.DispatchStatus != dispatchSubmitted || got.RequestUUID == "" {
				t.Fatalf("health evacuation beside domain history: %+v, want submitted", got)
			}
			after := loadedJournal(t, f.cl.Client).records.Requests
			if _, ok := after[got.RequestUUID]; !ok {
				t.Fatalf("new evacuation record %s missing", got.RequestUUID)
			}
			if free == 8 {
				if _, ok := after[oldest]; ok {
					t.Fatalf("oldest departed record %s still present under byte pressure", oldest)
				}
			} else if len(after) != before+1 {
				t.Fatalf("records = %d, want %d with %d bytes free", len(after), before+1, free)
			}

			f = newDomainCase(t)
			f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 50
			domainHistoryOfSize(t, f.cl.Client, free)
			if ds := f.runPlanAt(t, 0, f.moves...); decisionFor(t, ds, "prod/a").DispatchReason != "DispatchRecordsFull" || f.cl.patches != 0 {
				t.Fatalf("domain move beside domain history: %+v, want withheld DispatchRecordsFull", decisionFor(t, ds, "prod/a"))
			}
		})
	}
}

// TestALiveAnnotationKeepsItsRecordPastTheWindow: a domain request fails on
// its status row while its annotation stays on its owner. Its entry leaves
// the journal at the next domain move a day later, and another follows a day
// after that. A new leader then submits a health evacuation of an unrelated
// workload: the still-live request kept its record, and so its lane, past
// the records' day.
func TestALiveAnnotationKeepsItsRecordPastTheWindow(t *testing.T) {
	f := newDomainCase(t, "b", "c", "d")
	f.runPlanAt(t, 0, f.moves[0])
	first := onlyJournalEntry(t, f.cl.Client)
	recordStatus(t, f.cl.Client, first.UUID, v1beta1.MigrationPhaseFailed, f.now)
	f.runPlanAt(t, time.Minute)
	for i, at := range []time.Duration{25 * time.Hour, 50 * time.Hour} {
		if got := decisionFor(t, f.runPlanAt(t, at, f.moves[i+1]), f.moves[i+1].Workload.String()); got.DispatchStatus != "submitted" {
			t.Fatalf("fixture: domain move %d: %+v, want submitted", i+1, got)
		}
	}
	rec, kept := loadedJournal(t, f.cl.Client).records.Requests[first.UUID]
	if len(requestsOn(t, f.cl.Client, "a")) != 1 || !kept || !rec.Live {
		t.Fatalf("first request's annotation %v, record %+v kept=%t; want the annotation live and its record kept", requestsOn(t, f.cl.Client, "a"), rec, kept)
	}
	f.d.Simulator = feasibleSimulator(nil)
	health := evacuationOf(f.moves[3], policy.ReasonNodeUnhealthy)
	f.leader = &Arbiter{Ledger: NewLedger()}
	if got := decisionFor(t, f.runPlanAt(t, 50*time.Hour+time.Minute, health), "prod/d"); got.DispatchStatus != "submitted" {
		t.Fatalf("unrelated health evacuation: %+v, want submitted", got)
	}
}

// TestALiveRecordExpiresOnceItsRequestIsGone: a domain request that left the
// journal 30 hours ago keeps its record while a read shows it live, and loses
// it once a read shows it gone.
func TestALiveRecordExpiresOnceItsRequestIsGone(t *testing.T) {
	left := testNow.Add(-30 * time.Hour)
	j := &dispatchJournal{Version: "v1", records: newDispatchRecords()}
	j.records.Requests["request"] = requestRecord{Domain: true, Left: &left}
	j.markLive(map[string]bool{"request": true})
	j.syncRecords(testNow)
	if _, kept := j.records.Requests["request"]; !kept {
		t.Fatal("record of a live request dropped")
	}
	j.markLive(map[string]bool{})
	j.syncRecords(testNow)
	if rec, kept := j.records.Requests["request"]; kept {
		t.Fatalf("record %+v kept after its request was read gone, want it dropped", rec)
	}
}

// staleLiveRecords fills the records past the domain byte gate, below the hard
// byte and entry limits, with domain requests that left the journal long ago,
// each marked live or not.
func staleLiveRecords(t *testing.T, cl client.Client, live bool) {
	t.Helper()
	ctx := context.Background()
	cm, j, err := loadDispatchJournal(ctx, cl, "ome")
	if err != nil {
		t.Fatal(err)
	}
	const batch = 600
	for n := 1; n <= batch; n++ {
		stored := testNow.Add(-time.Duration(n+65) * time.Minute)
		left, deadline := stored.Add(64*time.Minute), stored.Add(time.Hour)
		j.records.Requests[fmt.Sprintf("00000000-0000-4000-8000-%012d", n)] = requestRecord{Domain: true, Beneficiary: fmt.Sprintf("prod/w-%d/engine/0@source", n),
			Attempted: &stored, Stored: &stored, Counted: true, Left: &left, Deadline: &deadline, Replica: "replica-uid", Live: live, Nodes: 1}
	}
	raw, err := json.Marshal(j.records)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) <= dispatchRecordsDomainBytes || len(raw) >= dispatchRecordsMaxBytes || len(j.records.Requests) >= dispatchRecordsMax {
		t.Fatalf("fixture: %d records, %d bytes; want above %d bytes, below %d bytes and %d records",
			len(j.records.Requests), len(raw), dispatchRecordsDomainBytes, dispatchRecordsMaxBytes, dispatchRecordsMax)
	}
	if err := saveDispatchJournal(ctx, cl, cm, j); err != nil {
		t.Fatal(err)
	}
}

// TestStaleLiveMarksAreReadAgainAtTheByteGate: the records are past the share
// domain work may use, held there by requests that left the journal
// long ago and that the last read saw live; none is live now. Two days later
// a domain move reads liveness again at the gate, the records expire, and the
// move is submitted, as it is when the marks were already clear. When the
// read fails the move waits DispatchRecordsFull.
func TestStaleLiveMarksAreReadAgainAtTheByteGate(t *testing.T) {
	for _, tc := range []struct {
		name            string
		live, readFails bool
	}{{"marked live", true, false}, {"not marked", false, false}, {"marked live, read fails", true, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newDomainCase(t)
			f.cfg.Policies.DomainDefragmentation.MaxMovesPerHour = 60
			staleLiveRecords(t, f.cl.Client, tc.live)
			f.now = testNow.Add(48 * time.Hour)
			observed := f.observe(t)
			if tc.readFails {
				f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
					if _, ok := list.(*v1beta1.InferenceReplicaList); ok {
						return errors.New("replica list failed")
					}
					return c.List(ctx, list, opts...)
				}})
			}
			_, decisions := f.d.Execute(context.Background(), observed, f.moves[:1], f.cfg, &Arbiter{Ledger: NewLedger()})
			got := decisionFor(t, decisions, "prod/a")
			if tc.readFails {
				if got.DispatchReason != "DispatchRecordsFull" {
					t.Fatalf("domain move with the liveness read failing: %+v, want withheld DispatchRecordsFull", got)
				}
				return
			}
			if got.DispatchStatus != "submitted" {
				t.Fatalf("domain move two days later: %+v, want submitted", got)
			}
		})
	}
}

// TestRecordsUnderPressureKeepALiveRequest: the records are 8 bytes below
// their size limit with 800 domain requests that left the journal; the
// oldest is still annotated on prod/a. A health evacuation of prod/b is
// written, and the records make room without the live request's record.
// Once that evacuation completed, the next one of prod/b is submitted: the
// domain request holds only domain work.
func TestRecordsUnderPressureKeepALiveRequest(t *testing.T) {
	f := newDomainCase(t, "b")
	oldest, nextOldest := domainHistoryOfSize(t, f.cl.Client, 8)
	var owner v1beta1.InferenceService
	getObject(t, f.cl.Client, "prod", "a", &owner)
	e, err := newDispatchEntry(f.moves[0], owner.UID, "a-engine", "ir-uid", "fingerprint", f.now.Add(-3*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	owner.Annotations = map[string]string{migrationRequestPrefix + oldest: e.Payload}
	updateObject(t, f.cl.Client, &owner)

	f.d.Simulator = feasibleSimulator(nil)
	health := evacuationOf(f.moves[1], policy.ReasonNodeUnhealthy)
	got := decisionFor(t, f.runPlanAt(t, 0, health), "prod/b")
	after := loadedJournal(t, f.cl.Client).records.Requests
	if _, kept := after[oldest]; got.DispatchStatus != dispatchSubmitted || !kept {
		t.Fatalf("health evacuation %+v, live request's record kept=%t; want it submitted and the record kept", got, kept)
	}
	if _, ok := after[nextOldest]; ok {
		t.Fatalf("eligible departed record %s still present under byte pressure", nextOldest)
	}
	var ir v1beta1.InferenceReplica
	getObject(t, f.cl.Client, "prod", "b-engine", &ir)
	done := metav1.NewTime(f.now)
	ir.Status.Migrations = []v1beta1.MigrationStatus{{RequestUUID: got.RequestUUID, SourceInstance: 0, Trigger: v1beta1.MigrationTriggerManual, FromNode: health.FromNode,
		Phase: v1beta1.MigrationPhaseCompleted, StartedAt: done, CompletedAt: &done}}
	updateObject(t, f.cl.Client, &ir)
	removeRequest(t, f.cl.Client, "b", got.RequestUUID)
	f.runPlanAt(t, time.Minute)
	f.leader = &Arbiter{Ledger: NewLedger()}
	if got = decisionFor(t, f.runPlanAt(t, 3*time.Hour, health), "prod/b"); got.DispatchStatus != "submitted" {
		t.Fatalf("next health evacuation: %+v, want submitted", got)
	}
}

// TestRecordsUnderPressureKeepASettlingPin: the records are at their size
// limit with 800 domain requests that left the journal; the oldest completed
// ten seconds ago and still holds its receiver. A health
// evacuation is written, and the records make room without that record. A
// minute after the completion was read, the record drops its receiver.
func TestRecordsUnderPressureKeepASettlingPin(t *testing.T) {
	f := newDomainCase(t, "b")
	oldest, nextOldest := domainHistoryOfSize(t, f.cl.Client, 8)
	cm, j, err := loadDispatchJournal(context.Background(), f.cl.Client, "ome")
	if err != nil {
		t.Fatal(err)
	}
	seen := f.now.Add(-10 * time.Second)
	rec := j.records.Requests[oldest]
	rec.CompletedSeen, rec.Receiver = &seen, &receiverPin{Workload: types.NamespacedName{Namespace: "prod", Name: "done"}, Component: "engine", TopologyKey: "zone", Values: []string{"z"}, Nodes: 1}
	j.records.Requests[oldest] = rec
	if err := saveDispatchJournal(context.Background(), f.cl.Client, cm, j); err != nil {
		t.Fatal(err)
	}
	f.d.Simulator = feasibleSimulator(nil)
	health := evacuationOf(f.moves[1], policy.ReasonNodeUnhealthy)
	got := decisionFor(t, f.runPlanAt(t, 0, health), "prod/b")
	after := loadedJournal(t, f.cl.Client).records.Requests
	kept, ok := after[oldest]
	if got.DispatchStatus != dispatchSubmitted || !ok || kept.Receiver == nil {
		t.Fatalf("health evacuation %+v, settling record %+v kept=%t; want it submitted and the record and its receiver kept", got, kept, ok)
	}
	if _, ok := after[nextOldest]; ok {
		t.Fatalf("eligible departed record %s still present under byte pressure", nextOldest)
	}
	j = loadedJournal(t, f.cl.Client)
	if j.syncRecords(seen.Add(completedPinSettle)); j.records.Requests[oldest].Receiver != nil {
		t.Fatalf("record %+v a minute after its completion was read, want no receiver", j.records.Requests[oldest])
	}
}

// TestAnEntrysRecordDecidesItsLane: an entry's lane is what its record says,
// without its payload being read; the payload decides only for an entry with
// no record yet.
func TestAnEntrysRecordDecidesItsLane(t *testing.T) {
	e, err := newDispatchEntry(pinnedCandidate("prod/a", "source", "target"), "a-uid", "a-engine", "a-ir-uid", "semantic-v1:x", testNow)
	if err != nil {
		t.Fatal(err)
	}
	unreadable := dispatchEntry{UUID: "u2", Payload: "not JSON"}
	j := &dispatchJournal{Entries: []dispatchEntry{e, unreadable}, records: newDispatchRecords()}
	if !j.domain(e) {
		t.Fatal("entry with no record, domain payload: not a domain entry")
	}
	if j.domain(unreadable) {
		t.Fatal("entry with no record, unreadable payload: reported as domain")
	}
	j.records.Requests[unreadable.UUID] = requestRecord{Domain: true}
	if !j.domain(unreadable) {
		t.Fatal("entry whose record says domain: not a domain entry")
	}
	j.records.Requests[e.UUID] = requestRecord{Domain: false}
	if j.domain(e) {
		t.Fatal("entry whose record says non-domain, domain payload: reported as domain")
	}
}

func TestRecordsWithAReceiverNeverReadCompletedAreMalformed(t *testing.T) {
	const receiver = `"receiver":{"workload":{"Namespace":"prod","Name":"a"},"component":"engine","instance":0,"topologyKey":"example.com/zone","values":["z"],"nodes":1}`
	malformed := `{"version":"v1","requests":{"u":{` + receiver + `}}}`
	if _, err := decodeDispatchRecords(&corev1.ConfigMap{Data: map[string]string{dispatchRecordsKey: malformed}}); err == nil {
		t.Fatal("records with a receiver and no completedSeen were accepted")
	}
	valid := `{"version":"v1","requests":{"u":{"completedSeen":"2026-01-02T03:04:05Z",` + receiver + `}}}`
	if _, err := decodeDispatchRecords(&corev1.ConfigMap{Data: map[string]string{dispatchRecordsKey: valid}}); err != nil {
		t.Fatalf("well-formed records rejected: %v", err)
	}
}
