package engine

import (
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const (
	// dispatchRecordsKey holds, beside dispatchStateKey, the dispatch state a
	// release that reads only the journal does not know.
	dispatchRecordsKey      = "records.json"
	dispatchRecordsVersion  = "v1"
	dispatchRecordsMax      = 1024
	dispatchRecordsMaxBytes = 256 * 1024
	// dispatchRecordsDomainBytes bounds the encoded records new domain work
	// may start beside, leaving the rest for other moves' records and for
	// what reconcile adds to the records of live requests.
	dispatchRecordsDomainBytes = dispatchRecordsMaxBytes / 2
)

// dispatchRecords keeps, by request UUID, what must outlive a journal entry.
type dispatchRecords struct {
	Version  string                   `json:"version"`
	Requests map[string]requestRecord `json:"requests"`
	// Targets maps each held-off required target, `<topology key>=<value>`,
	// to when its holdoff ends.
	Targets map[string]time.Time `json:"targets,omitempty"`
}

type requestRecord struct {
	Domain      bool   `json:"domain,omitempty"`
	Beneficiary string `json:"beneficiary,omitempty"`
	// Stored is when the request was first known stored on its owner.
	Stored *time.Time `json:"stored,omitempty"`
	// Attempted is when its request was last written, which may have stored
	// it; a final refusal clears it.
	Attempted *time.Time `json:"attempted,omitempty"`
	// Counted marks a request whose outcome a circuit breaker counted.
	Counted bool `json:"counted,omitempty"`
	// Left is when the request's entry left the journal.
	Left *time.Time `json:"left,omitempty"`
	// Deadline is when the consumer ends the migration it acknowledged.
	Deadline *time.Time `json:"deadline,omitempty"`
	// Replica is the replica that last showed the request's status row.
	Replica types.UID `json:"replica,omitempty"`
	// Replacement names the other replicas that showed no row for it once
	// Replica was gone, and ReplacementSeen when they were first seen with
	// their status published.
	Replacement     string     `json:"replacement,omitempty"`
	ReplacementSeen *time.Time `json:"replacementSeen,omitempty"`
	// Live marks a request the last lossless read showed live: its
	// annotation, or a status row of it that has not ended.
	Live bool `json:"live,omitempty"`
	// Nodes is how many nodes the replacement of a request with a required
	// target takes, as the policy planned it; the request's hints may name
	// fewer.
	Nodes int `json:"nodes,omitempty"`
	// CompletedSeen is when Alfred first read the request completed, and
	// Receiver the room it claims until completedPinSettle after that.
	CompletedSeen *time.Time   `json:"completedSeen,omitempty"`
	Receiver      *receiverPin `json:"receiver,omitempty"`
}

// receiverPin is the room a request with a required target claims.
type receiverPin struct {
	Workload    types.NamespacedName  `json:"workload"`
	Component   v1beta1.ComponentType `json:"component"`
	Instance    int32                 `json:"instance"`
	TopologyKey string                `json:"topologyKey"`
	Values      []string              `json:"values"`
	Nodes       int                   `json:"nodes"`
}

func (p receiverPin) pinned() snapshot.PinnedRequest {
	return snapshot.PinnedRequest{Workload: p.Workload, Component: p.Component, Instance: p.Instance,
		Target: snapshot.MigrationTarget{TopologyKey: p.TopologyKey, Values: slices.Clone(p.Values)}, Nodes: p.Nodes}
}

// entryPin is the room entry e's request claims, if it has a required target;
// nodes is the count its record keeps.
func entryPin(e dispatchEntry, nodes int) (receiverPin, bool) {
	req, err := requestForEntry(e)
	if err != nil || req.RequiredTarget == nil {
		return receiverPin{}, false
	}
	return receiverPin{Workload: e.Workload, Component: e.Component, Instance: e.Instance, TopologyKey: req.RequiredTarget.TopologyKey,
		Values: slices.Clone(req.RequiredTarget.Values), Nodes: max(nodes, len(req.HintTargetNodes), 1)}, true
}

func newDispatchRecords() *dispatchRecords {
	return &dispatchRecords{Version: dispatchRecordsVersion, Requests: map[string]requestRecord{}}
}

// decodeDispatchRecords reads the records of cm. A ConfigMap written before
// they existed has none.
func decodeDispatchRecords(cm *corev1.ConfigMap) (*dispatchRecords, error) {
	raw, ok := cm.Data[dispatchRecordsKey]
	if !ok {
		return newDispatchRecords(), nil
	}
	if len(raw) > dispatchRecordsMaxBytes {
		return nil, errors.New("dispatch records exceed size limit")
	}
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	var records dispatchRecords
	if err := decoder.Decode(&records); err != nil || records.Version != dispatchRecordsVersion {
		return nil, errors.New("dispatch records contain malformed or unsupported JSON")
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return nil, err
	}
	if records.Requests == nil {
		records.Requests = map[string]requestRecord{}
	}
	for _, rec := range records.Requests {
		// A receiver is kept from when its request was read completed.
		if rec.Receiver != nil && rec.CompletedSeen == nil {
			return nil, errors.New("dispatch records contain malformed or unsupported JSON")
		}
	}
	return &records, nil
}

// encodeDispatchRecords encodes the records within their size limit. Beyond
// it, the oldest records of requests that left the journal go first, never
// one a read showed live: their history never withholds a write.
func encodeDispatchRecords(records *dispatchRecords) (string, error) {
	for {
		raw, err := json.Marshal(records)
		if err != nil {
			return "", errors.New("dispatch records cannot be encoded")
		}
		excess := len(raw) - dispatchRecordsMaxBytes
		if excess <= 0 {
			return string(raw), nil
		}
		var left []string
		for id, rec := range records.Requests {
			if rec.Left != nil && !rec.Live && rec.Receiver == nil {
				left = append(left, id)
			}
		}
		if len(left) == 0 {
			return "", errors.New("dispatch records exceed size limit")
		}
		slices.SortFunc(left, func(a, b string) int {
			return cmp.Or(records.Requests[a].Left.Compare(*records.Requests[b].Left), strings.Compare(a, b))
		})
		for _, id := range left {
			if excess <= 0 {
				break
			}
			one, _ := json.Marshal(records.Requests[id])
			excess -= len(id) + len(one) + 4
			delete(records.Requests, id)
		}
	}
}

// stored reports whether the entry's request reached its owner.
func (entry dispatchEntry) stored() bool {
	return entry.Phase != dispatchPrepared && entry.Reason != reasonRequestRefused
}

// storedAt is when the entry's request was last written to its owner.
func (entry dispatchEntry) storedAt() time.Time {
	if entry.LastAttempt != nil {
		return *entry.LastAttempt
	}
	return entry.CreatedAt
}

// settle brings the records up to date with the journal's entries at now: a
// record for every entry, the time each request was first known stored and
// each entry left, the target holdoffs of placement timeouts, and nothing
// that no longer matters.
func (journal *dispatchJournal) settle(now time.Time) {
	if journal.records == nil {
		journal.records = newDispatchRecords()
	}
	r := journal.records
	present := map[string]bool{}
	for _, e := range journal.Entries {
		present[e.UUID] = true
		rec := journal.record(e)
		if rec.Stored == nil && e.stored() {
			at := e.storedAt()
			rec.Stored = &at
		}
		// While it is uncertain which write stored it, the latest may have.
		if e.LastAttempt != nil && (rec.Attempted == nil || e.LastAttempt.After(*rec.Attempted)) {
			at := *e.LastAttempt
			rec.Attempted = &at
		}
		if e.Reason == reasonRequestRefused {
			rec.Attempted = nil
		}
		r.Requests[e.UUID] = rec
		for target, until := range entryTargetHoldoffs(e) {
			if until.After(r.Targets[target]) {
				if r.Targets == nil {
					r.Targets = map[string]time.Time{}
				}
				r.Targets[target] = until
			}
		}
	}
	for id, rec := range r.Requests {
		if !present[id] && rec.Left == nil {
			rec.Left = &now
			r.Requests[id] = rec
		}
		if rec.Receiver != nil && !now.Before(rec.CompletedSeen.Add(completedPinSettle)) {
			rec.Receiver = nil
			r.Requests[id] = rec
		}
		if !present[id] && !rec.matters(now) {
			delete(r.Requests, id)
		}
	}
	for target, until := range r.Targets {
		if !now.Before(until) {
			delete(r.Targets, target)
		}
	}
}

// chargedAt is when the request was charged to its beneficiary and the
// hourly budget: when it was stored, or attempted. Nil releases it.
func (rec requestRecord) chargedAt() *time.Time {
	return cmp.Or(rec.Stored, rec.Attempted)
}

// markLive records which requests a lossless read shows live, so that a
// live request keeps its record, and with it its lane, however old.
func (journal *dispatchJournal) markLive(live map[string]bool) {
	for id, rec := range journal.requestRecords() {
		rec.Live = live[id]
		journal.records.Requests[id] = rec
	}
}

// retainsLive reports whether a record outlives its entry because a read
// showed its request live.
func (journal *dispatchJournal) retainsLive() bool {
	for _, rec := range journal.requestRecords() {
		if rec.Live && rec.Left != nil {
			return true
		}
	}
	return false
}

// record is entry e's record, or a new one if it has none.
func (journal *dispatchJournal) record(e dispatchEntry) requestRecord {
	if rec, ok := journal.requestRecords()[e.UUID]; ok {
		return rec
	}
	return requestRecord{Domain: payloadIsDomain(e)}
}

// matters reports whether a record whose entry left the journal is still
// needed at now: a domain request's lane and charge for a day.
func (rec requestRecord) matters(now time.Time) bool {
	return rec.Live || rec.Receiver != nil || rec.Domain && rec.Left != nil && now.Sub(*rec.Left) < beneficiaryMoveWindow
}

// requestRecords is the journal's records by request UUID; none for a journal
// built in memory and not yet settled.
func (journal *dispatchJournal) requestRecords() map[string]requestRecord {
	if journal.records == nil {
		return nil
	}
	return journal.records.Requests
}

// recordsFull reports whether the records leave no room for new domain work:
// they hold dispatchRecordsMax requests, or their encoding is past its share.
func (journal *dispatchJournal) recordsFull() bool {
	if len(journal.requestRecords()) >= dispatchRecordsMax {
		return true
	}
	raw, err := json.Marshal(journal.records)
	return err != nil || len(raw) > dispatchRecordsDomainBytes
}

// beneficiaryRequests maps each beneficiary to when its stored requests were made.
func beneficiaryRequests(j *dispatchJournal) map[string][]time.Time {
	requests := map[string][]time.Time{}
	for _, rec := range j.requestRecords() {
		if at := rec.chargedAt(); rec.Beneficiary != "" && at != nil {
			requests[rec.Beneficiary] = append(requests[rec.Beneficiary], *at)
		}
	}
	return requests
}
