package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode"

	"github.com/google/uuid"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

const (
	dispatchStateName = "alfred-dispatch-state"
	dispatchStateKey  = "state.json"
	// dispatchBreakerAnnotation checkpoints the circuit breaker on the
	// journal ConfigMap. It is an annotation, not a journal field, because
	// the journal decodes strictly and an older Alfred would reject it.
	dispatchBreakerAnnotation = "alfred.ome.io/circuit-breaker"
	// domainBreakerAnnotation checkpoints the circuit breaker of domain
	// defragmentation moves the same way.
	domainBreakerAnnotation = "alfred.ome.io/domain-circuit-breaker"

	dispatchPrepared     = "prepared"
	dispatchSubmitted    = "submitted"
	dispatchAcknowledged = "acknowledged"
	dispatchCompleted    = "completed"
	dispatchFailed       = "failed"
	dispatchStalled      = "stalled"
	// dispatchAbandoned reports a prepared request that was never submitted.
	// Its entry leaves the journal.
	dispatchAbandoned = "abandoned"
	// dispatchWithheld reports an admitted move the dispatcher did not submit.
	dispatchWithheld = "withheld"

	dispatchStateMaxBytes = 512 * 1024
	dispatchMaxEntries    = 256
	dispatchPayloadMax    = 4096
	dispatchHistoryTTL    = time.Hour
	// dispatchAbandonTimeout is how long a prepared request is retried before it is abandoned.
	dispatchAbandonTimeout = 10 * time.Minute
	// replicaImportSettle is how long replacement replicas of a request's
	// replica must have been seen before their empty status shows the request
	// ended. The consumer imports unfinished migrations into a replica at the
	// start of each of its passes, and retries an import whose audit read
	// failed in the next pass; a new replica is passed many times while its
	// pods are created and start.
	replicaImportSettle = 10 * time.Minute
	// completedPinSettle is how long a completed request keeps its pin after
	// Alfred first read it completed: the pods of its replacement may reach
	// the pod cache later than its status.
	completedPinSettle = time.Minute
	// statusClockSkew bounds how far a migration status's times, which the
	// consumer's clock sets, may run ahead of Alfred's or behind a request.
	statusClockSkew = time.Minute

	// beneficiaryMoveWindow is how long a stored request counts toward its beneficiary.
	beneficiaryMoveWindow = 24 * time.Hour
)

type dispatchEntry struct {
	UUID              string                `json:"uuid"`
	Workload          types.NamespacedName  `json:"workload"`
	WorkloadUID       types.UID             `json:"workloadUID"`
	IRName            string                `json:"irName"`
	IRUID             types.UID             `json:"irUID"`
	Component         v1beta1.ComponentType `json:"component"`
	Instance          int32                 `json:"instance"`
	FromNode          string                `json:"fromNode"`
	Targets           []string              `json:"targets,omitempty"`
	Payload           string                `json:"payload"`
	SourceFingerprint string                `json:"sourceFingerprint"`
	CreatedAt         time.Time             `json:"createdAt"`
	LastAttempt       *time.Time            `json:"lastAttempt,omitempty"`
	AcknowledgedAt    *time.Time            `json:"acknowledgedAt,omitempty"`
	CompletedAt       *time.Time            `json:"completedAt,omitempty"`
	Phase             string                `json:"phase"`
	Reason            string                `json:"reason,omitempty"`
}

type dispatchJournal struct {
	Version      string          `json:"version"`
	Entries      []dispatchEntry `json:"entries"`
	BackoffUntil *time.Time      `json:"backoffUntil,omitempty"`
	// records is kept under dispatchRecordsKey, beside the journal.
	records dispatchRecords
}

func loadDispatchJournal(
	ctx context.Context,
	reader client.Reader,
	namespace string,
) (*corev1.ConfigMap, *dispatchJournal, error) {
	cm := &corev1.ConfigMap{}
	if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: dispatchStateName}, cm); err != nil {
		return nil, nil, fmt.Errorf("load dispatch state ConfigMap: %w", err)
	}
	raw, ok := cm.Data[dispatchStateKey]
	if !ok {
		return nil, nil, errors.New("dispatch state ConfigMap is missing state data")
	}
	if len(raw) > dispatchStateMaxBytes {
		return nil, nil, errors.New("dispatch state exceeds size limit")
	}
	if err := validateRawDispatchState(raw); err != nil {
		return nil, nil, err
	}

	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	var journal *dispatchJournal
	if err := decoder.Decode(&journal); err != nil {
		return nil, nil, errors.New("dispatch state contains malformed or unsupported JSON")
	}
	if journal == nil {
		return nil, nil, errors.New("dispatch state must be a JSON object")
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return nil, nil, err
	}
	if err := validateDispatchJournal(journal); err != nil {
		return nil, nil, err
	}
	records, err := decodeDispatchRecords(cm)
	if err != nil {
		return nil, nil, err
	}
	journal.records = records
	return cm, journal, nil
}

// breakerCheckpoint is the circuit breaker's state as of one journal write.
// Journal is the digest of the journal data written with it: a writer that
// does not know the checkpoint, such as an older Alfred, changes the data
// without updating it, and the checkpoint is then ignored.
type breakerCheckpoint struct {
	// Outcomes is the window, oldest first: S for completed, F for failed.
	Outcomes string     `json:"outcomes"`
	Until    *time.Time `json:"until,omitempty"`
	Journal  string     `json:"journal"`
}

func journalDigest(raw string) string {
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

func newBreakerCheckpoint(s breakerState, raw string) breakerCheckpoint {
	cp := breakerCheckpoint{Journal: journalDigest(raw)}
	for _, ok := range s.outcomes {
		if ok {
			cp.Outcomes += "S"
		} else {
			cp.Outcomes += "F"
		}
	}
	if !s.til.IsZero() {
		until := s.til
		cp.Until = &until
	}
	return cp
}

func encodeBreakerCheckpoint(cp breakerCheckpoint) (string, error) {
	raw, err := json.Marshal(cp)
	return string(raw), err
}

// decodeBreakerCheckpoint parses an annotation value strictly.
func decodeBreakerCheckpoint(raw string) (breakerCheckpoint, bool) {
	var cp breakerCheckpoint
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.DisallowUnknownFields()
	if raw == "" || decoder.Decode(&cp) != nil || ensureJSONEOF(decoder) != nil {
		return breakerCheckpoint{}, false
	}
	if len(cp.Outcomes) > breakerWindow || strings.Trim(cp.Outcomes, "SF") != "" || len(cp.Journal) != sha256.Size*2 {
		return breakerCheckpoint{}, false
	}
	return cp, true
}

// checkpointedBreaker returns the breaker state checkpointed in annotation
// with the journal data cm holds. ok is false when there is none, it is
// malformed, or it was written with other data.
func checkpointedBreaker(cm *corev1.ConfigMap, annotation string) (s breakerState, ok bool) {
	if cm == nil {
		return breakerState{}, false
	}
	cp, ok := decodeBreakerCheckpoint(cm.Annotations[annotation])
	if !ok || cp.Journal != journalDigest(cm.Data[dispatchStateKey]) {
		return breakerState{}, false
	}
	for _, c := range cp.Outcomes {
		s.outcomes = append(s.outcomes, c == 'S')
	}
	if cp.Until != nil {
		s.til = *cp.Until
	}
	return s, true
}

// restoredBreaker is checkpointedBreaker for a new leader. It also rejects a
// pause that ends later than a trip at now could set, so that a bad
// checkpoint cannot hold execution.
func restoredBreaker(cm *corev1.ConfigMap, annotation string, now time.Time) (breakerState, bool) {
	s, ok := checkpointedBreaker(cm, annotation)
	if !ok || s.til.After(now.Add(breakerPause)) {
		return breakerState{}, false
	}
	return s, true
}

// saveDispatchJournal writes the journal. Each breaker checkpoint valid for
// the data it replaces is carried forward to the new data unchanged.
func saveDispatchJournal(
	ctx context.Context,
	writer client.Client,
	cm *corev1.ConfigMap,
	journal *dispatchJournal,
) error {
	breakers := map[string]breakerState{}
	for _, annotation := range []string{dispatchBreakerAnnotation, domainBreakerAnnotation} {
		if breaker, ok := checkpointedBreaker(cm, annotation); ok {
			breakers[annotation] = breaker
		}
	}
	return writeDispatchJournal(ctx, writer, cm, journal, breakers)
}

// saveDispatchJournalWithBreakers writes the journal and checkpoints both
// breakers in the same update, so they cannot diverge from it.
func saveDispatchJournalWithBreakers(
	ctx context.Context,
	writer client.Client,
	cm *corev1.ConfigMap,
	journal *dispatchJournal,
	breaker, domain breakerState,
) error {
	return writeDispatchJournal(ctx, writer, cm, journal, map[string]breakerState{dispatchBreakerAnnotation: breaker, domainBreakerAnnotation: domain})
}

func writeDispatchJournal(
	ctx context.Context,
	writer client.Client,
	cm *corev1.ConfigMap,
	journal *dispatchJournal,
	breakers map[string]breakerState,
) error {
	if cm == nil {
		return errors.New("dispatch state ConfigMap is required")
	}
	if cm.Name != dispatchStateName || cm.Namespace == "" {
		return errors.New("dispatch state ConfigMap has invalid identity")
	}
	if cm.ResourceVersion == "" {
		return errors.New("dispatch state ConfigMap has no observed resourceVersion")
	}
	if err := validateDispatchJournal(journal); err != nil {
		return err
	}
	raw, err := json.Marshal(journal)
	if err != nil {
		return errors.New("dispatch state cannot be encoded")
	}
	if len(raw) > dispatchStateMaxBytes {
		return errors.New("dispatch state exceeds size limit")
	}

	updated := cm.DeepCopy()
	if updated.Data == nil {
		updated.Data = make(map[string]string)
	}
	updated.Data[dispatchStateKey] = string(raw)
	records, err := journal.records.trimAndEncode(dispatchRecordsMaxBytes)
	if err != nil {
		return err
	}
	updated.Data[dispatchRecordsKey] = records
	for annotation, breaker := range breakers {
		checkpoint, err := encodeBreakerCheckpoint(newBreakerCheckpoint(breaker, string(raw)))
		if err != nil {
			return errors.New("circuit breaker checkpoint cannot be encoded")
		}
		if updated.Annotations == nil {
			updated.Annotations = make(map[string]string)
		}
		updated.Annotations[annotation] = checkpoint
	}
	if err := writer.Update(ctx, updated); err != nil {
		return fmt.Errorf("update dispatch state ConfigMap: %w", err)
	}
	return nil
}

// prune drops terminal entries that completed more than dispatchHistoryTTL
// before now, except those keep retains. Unresolved entries always stay.
func (journal *dispatchJournal) prune(now time.Time, keep func(dispatchEntry) bool) {
	if journal == nil {
		return
	}
	cutoff := now.Add(-dispatchHistoryTTL)
	retained := journal.Entries[:0]
	for _, entry := range journal.Entries {
		if !entry.terminal() || !entry.CompletedAt.Before(cutoff) || (keep != nil && keep(entry)) {
			retained = append(retained, entry)
		}
	}
	journal.Entries = retained
}

func (entry dispatchEntry) terminal() bool {
	if entry.Phase != dispatchCompleted && entry.Phase != dispatchFailed {
		return false
	}
	return entry.CompletedAt != nil && !entry.CompletedAt.Before(entry.CreatedAt)
}

// failedMove reports whether the entry ended as a failed move. A request
// whose owner went away did not fail.
func (entry dispatchEntry) failedMove() bool {
	return entry.Phase == dispatchFailed && entry.Reason != reasonRequestOwnerGone && entry.Reason != reasonMigrationOutcomeUnknown
}

// neverRan reports whether the entry's request never ran: refused, or shown
// absent before any status acknowledged it. It counts toward no cap.
func (entry dispatchEntry) neverRan() bool {
	return entry.Phase == dispatchFailed && (entry.Reason == reasonRequestNotAcknowledged || entry.Reason == reasonRequestRefused)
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

// charged reports whether entry counts toward its beneficiary and the hourly
// budget: its request may have been written, or still may be. Only a final
// refusal, or an end without any attempt, releases it.
func (entry dispatchEntry) charged() bool {
	return entry.Reason != reasonRequestRefused && (entry.LastAttempt != nil || entry.stored() || !entry.terminal())
}

// abandonable reports whether a prepared entry is old enough to abandon at now.
func (entry dispatchEntry) abandonable(now time.Time) bool {
	if entry.Phase != dispatchPrepared || now.Sub(entry.CreatedAt) < dispatchAbandonTimeout {
		return false
	}
	// A write attempted more recently may still land.
	return entry.LastAttempt == nil || now.Sub(*entry.LastAttempt) >= dispatchAbandonTimeout
}

func ensureJSONEOF(decoder *json.Decoder) error {
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("dispatch state contains trailing JSON data")
	}
	return nil
}

func validateRawDispatchState(raw string) error {
	decoder := json.NewDecoder(bytes.NewBufferString(raw))
	decoder.UseNumber()
	if err := scanUniqueJSONValue(decoder); err != nil {
		if errors.Is(err, errDuplicateJSONMember) {
			return errDuplicateJSONMember
		}
		return errors.New("dispatch state contains malformed JSON")
	}
	if err := ensureJSONEOF(decoder); err != nil {
		return err
	}

	var shape struct {
		Entries []struct {
			Instance json.RawMessage `json:"instance"`
		} `json:"entries"`
	}
	if err := json.Unmarshal([]byte(raw), &shape); err != nil {
		return errors.New("dispatch state contains malformed JSON")
	}
	for i := range shape.Entries {
		instance := bytes.TrimSpace(shape.Entries[i].Instance)
		if len(instance) == 0 || bytes.Equal(instance, []byte("null")) {
			return fmt.Errorf("dispatch state entry %d is missing instance", i)
		}
	}
	return nil
}

var errDuplicateJSONMember = errors.New("dispatch state contains duplicate object member")

func scanUniqueJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delimiter, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delimiter {
	case '{':
		members := make(map[string]struct{})
		for decoder.More() {
			memberToken, err := decoder.Token()
			if err != nil {
				return err
			}
			member, ok := memberToken.(string)
			if !ok {
				return errors.New("JSON object member is not a string")
			}
			foldedMember := foldJSONMember(member)
			if _, duplicate := members[foldedMember]; duplicate {
				return errDuplicateJSONMember
			}
			members[foldedMember] = struct{}{}
			if err := scanUniqueJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	case '[':
		for decoder.More() {
			if err := scanUniqueJSONValue(decoder); err != nil {
				return err
			}
		}
		_, err = decoder.Token()
		return err
	default:
		return errors.New("unexpected JSON delimiter")
	}
}

// foldJSONMember matches encoding/json's case-insensitive struct-field lookup.
func foldJSONMember(member string) string {
	folded := make([]rune, 0, len(member))
	for _, r := range member {
		for {
			next := unicode.SimpleFold(r)
			if next <= r {
				break
			}
			r = next
		}
		folded = append(folded, r)
	}
	return string(folded)
}

func validateDispatchJournal(journal *dispatchJournal) error {
	if journal == nil {
		return errors.New("dispatch state is required")
	}
	if journal.Version != "v1" {
		return errors.New("dispatch state has unsupported version")
	}
	if journal.Entries == nil {
		return errors.New("dispatch state entries are required")
	}
	if len(journal.Entries) > dispatchMaxEntries {
		return errors.New("dispatch state exceeds entry limit")
	}
	if journal.BackoffUntil != nil && journal.BackoffUntil.IsZero() {
		return errors.New("dispatch state has invalid backoff time")
	}

	seen := make(map[uuid.UUID]struct{}, len(journal.Entries))
	for i := range journal.Entries {
		parsedUUID, err := validateDispatchEntry(&journal.Entries[i])
		if err != nil {
			return fmt.Errorf("dispatch state entry %d is invalid: %w", i, err)
		}
		if _, ok := seen[parsedUUID]; ok {
			return fmt.Errorf("dispatch state entry %d has duplicate UUID", i)
		}
		seen[parsedUUID] = struct{}{}
	}
	return nil
}

func validateDispatchEntry(entry *dispatchEntry) (uuid.UUID, error) {
	parsedUUID, err := uuid.Parse(entry.UUID)
	if err != nil || parsedUUID.Variant() != uuid.RFC4122 {
		return uuid.Nil, errors.New("UUID is not RFC4122")
	}
	if len(validation.IsDNS1123Label(entry.Workload.Namespace)) != 0 ||
		len(validation.IsDNS1123Subdomain(entry.Workload.Name)) != 0 {
		return uuid.Nil, errors.New("workload identity is invalid")
	}
	if entry.WorkloadUID == "" {
		return uuid.Nil, errors.New("workload UID is required")
	}
	if len(validation.IsDNS1123Subdomain(entry.IRName)) != 0 {
		return uuid.Nil, errors.New("InferenceReplica name is invalid")
	}
	if entry.IRUID == "" {
		return uuid.Nil, errors.New("InferenceReplica UID is required")
	}
	if !validDispatchComponent(entry.Component) {
		return uuid.Nil, errors.New("component is invalid")
	}
	if entry.Instance < 0 {
		return uuid.Nil, errors.New("instance must be nonnegative")
	}
	if entry.FromNode == "" {
		return uuid.Nil, errors.New("source node is required")
	}
	if entry.SourceFingerprint == "" {
		return uuid.Nil, errors.New("source fingerprint is required")
	}
	if len(entry.Payload) > dispatchPayloadMax || !json.Valid([]byte(entry.Payload)) {
		return uuid.Nil, errors.New("payload is invalid")
	}
	if entry.CreatedAt.IsZero() {
		return uuid.Nil, errors.New("creation time is required")
	}
	if entry.LastAttempt != nil && entry.LastAttempt.Before(entry.CreatedAt) {
		return uuid.Nil, errors.New("last attempt predates creation")
	}
	if entry.AcknowledgedAt != nil && entry.AcknowledgedAt.Before(entry.CreatedAt) {
		return uuid.Nil, errors.New("acknowledgement predates creation")
	}

	switch entry.Phase {
	case dispatchCompleted, dispatchFailed:
		if !entry.terminal() {
			return uuid.Nil, errors.New("terminal phase has invalid completion time")
		}
	case dispatchPrepared, dispatchSubmitted, dispatchAcknowledged, dispatchStalled:
		if entry.CompletedAt != nil {
			return uuid.Nil, errors.New("unresolved phase carries completion time")
		}
	default:
		return uuid.Nil, errors.New("phase is invalid")
	}
	return parsedUUID, nil
}

func validDispatchComponent(component v1beta1.ComponentType) bool {
	switch component {
	case v1beta1.RouterComponent, v1beta1.EngineComponent, v1beta1.DecoderComponent:
		return true
	default:
		return false
	}
}
