// Package actionrecord describes external actions against a serving workload.
package actionrecord

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// Action records one request or effect. Recovery is a separate action that names the action it ends.
// Tick locates the action in a run. The trigger describes which observation permitted the write.
type Action struct {
	// Fields keeps the writer's receipt details beside the fields shared with the replay.
	Fields     map[string]json.RawMessage `json:"-"`
	apiReceipt bool
	Kind       string         `json:"kind"`
	Request    string         `json:"request"`
	Method     string         `json:"method,omitempty"`
	Payload    any            `json:"payload,omitempty"`
	Object     string         `json:"object"`
	Namespace  string         `json:"namespace,omitempty"`
	Component  string         `json:"component,omitempty"`
	Target     string         `json:"target,omitempty"`
	UID        string         `json:"uid,omitempty"`
	Rule       string         `json:"rule,omitempty"`
	Trigger    string         `json:"trigger"`
	Values     map[string]any `json:"values,omitempty"`
	Restores   string         `json:"restores,omitempty"`
	Observed   map[string]any `json:"observed,omitempty"`
	Tick       int            `json:"tick,omitempty"`
}

// WatchDigest is what a record keeps of one pace of a watch: the sha256 of
// the watch, in hex, and the count of its observations.
type WatchDigest struct {
	SHA256 string `json:"sha256"`
	Count  int    `json:"count"`
}

// DigestWatch digests one pace of a watch as sorted-key JSON text with no spaces,
// number tokens as they stand, and only the quote, backslash and control characters
// escaped. A push watch marks the two replica condition times set by the machine clock.
func DigestWatch(watch any) (WatchDigest, error) {
	raw, err := json.Marshal(watch)
	if err != nil {
		return WatchDigest{}, err
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var value any
	if err := dec.Decode(&value); err != nil {
		return WatchDigest{}, err
	}
	if dec.Decode(new(any)) != io.EOF {
		return WatchDigest{}, fmt.Errorf("the watch holds more than one value")
	}
	count, err := watchCount(value)
	if err != nil {
		return WatchDigest{}, err
	}
	if passes, ok := value.([]any); ok {
		normalizeReplicaConditionTimes(passes)
	}
	var text strings.Builder
	if err := writeWatchJSON(&text, value); err != nil {
		return WatchDigest{}, err
	}
	return WatchDigest{SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte(text.String()))), Count: count}, nil
}

func watchCount(value any) (int, error) {
	switch watch := value.(type) {
	case []any:
		return len(watch), nil
	case map[string]any:
		frames, framesOK := watch["frames"].([]any)
		managers, managersOK := watch["managers"].([]any)
		if framesOK && managersOK {
			return len(frames) + len(managers), nil
		}
	}
	return 0, fmt.Errorf("the watch is neither a list of pass observations nor a restart watch")
}

// The gang and migration controllers use the machine clock for these conditions.
// Keep whether they supplied a time, and keep every time from the replay clock.
func normalizeReplicaConditionTimes(passes []any) {
	for _, pass := range passes {
		observation, _ := pass.(map[string]any)
		replicas, _ := observation["replicas"].(map[string]any)
		for _, replica := range replicas {
			object, _ := replica.(map[string]any)
			status, _ := object["status"].(map[string]any)
			conditions, _ := status["conditions"].([]any)
			for _, condition := range conditions {
				entry, _ := condition.(map[string]any)
				switch entry["type"] {
				case "GangSchedulingUnavailable", "MigrationPolicyUnconfigured":
					if transitionTime, _ := entry["lastTransitionTime"].(string); transitionTime != "" {
						entry["lastTransitionTime"] = "wall clock"
					}
				}
			}
		}
	}
}

func writeWatchJSON(text *strings.Builder, value any) error {
	switch v := value.(type) {
	case json.Number:
		text.WriteString(v.String())
	case nil:
		text.WriteString("null")
	case bool:
		if v {
			text.WriteString("true")
		} else {
			text.WriteString("false")
		}
	case string:
		writeWatchString(text, v)
	case []any:
		text.WriteByte('[')
		for i, item := range v {
			if i > 0 {
				text.WriteByte(',')
			}
			if err := writeWatchJSON(text, item); err != nil {
				return err
			}
		}
		text.WriteByte(']')
	case map[string]any:
		keys := make([]string, 0, len(v))
		for key := range v {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		text.WriteByte('{')
		for i, key := range keys {
			if i > 0 {
				text.WriteByte(',')
			}
			writeWatchString(text, key)
			text.WriteByte(':')
			if err := writeWatchJSON(text, v[key]); err != nil {
				return err
			}
		}
		text.WriteByte('}')
	default:
		return fmt.Errorf("the watch holds a value of type %T", value)
	}
	return nil
}

func writeWatchString(text *strings.Builder, value string) {
	text.WriteByte('"')
	for _, ch := range value {
		switch ch {
		case '"':
			text.WriteString(`\"`)
		case '\\':
			text.WriteString(`\\`)
		case '\n':
			text.WriteString(`\n`)
		case '\r':
			text.WriteString(`\r`)
		case '\t':
			text.WriteString(`\t`)
		default:
			if ch < 0x20 {
				fmt.Fprintf(text, `\u%04x`, ch)
			} else {
				text.WriteRune(ch)
			}
		}
	}
	text.WriteByte('"')
}

// RestartSettings names the namespaces, selector and Lease a manager restart reads.
type RestartSettings struct {
	CaseNamespace    string `json:"caseNamespace"`
	ManagerNamespace string `json:"managerNamespace"`
	Selector         string `json:"selector"`
	Lease            string `json:"lease"`
	RestartAllowed   bool   `json:"restartAllowed"`
}

// RestartTarget names one object a driver request addressed.
type RestartTarget struct {
	Name string  `json:"name"`
	UID  *string `json:"uid,omitempty"`
}

// RestartResult is the answer the API gave one driver request.
type RestartResult struct {
	ReturnCode int    `json:"returncode"`
	Stdout     string `json:"stdout"`
	Stderr     string `json:"stderr"`
}

// RestartEvent is the pod event a driver read last.
type RestartEvent struct {
	Type      string  `json:"type"`
	Name      string  `json:"name"`
	UID       string  `json:"uid"`
	Component string  `json:"component"`
	Revision  *string `json:"revision"`
	Push      *string `json:"push"`
	Leaving   bool    `json:"leaving"`
}

// RestartPod is a pod a driver condition read.
type RestartPod struct {
	Name           string `json:"name"`
	UID            string `json:"uid"`
	Revision       string `json:"revision"`
	PushAnnotation bool   `json:"pushAnnotation"`
}

// RestartObservation is what a driver condition saw at one watch read.
// Times are nanoseconds on the watch clock.
type RestartObservation struct {
	At                 int64               `json:"at"`
	Observation        int                 `json:"observation"`
	Read               int                 `json:"read"`
	Event              *RestartEvent       `json:"event"`
	ServiceGeneration  int64               `json:"serviceGeneration"`
	ReplicaGenerations map[string][]*int64 `json:"replicaGenerations"`
	Phase              string              `json:"phase,omitempty"`
	Reason             string              `json:"reason,omitempty"`
	OldHashes          []string            `json:"oldHashes,omitempty"`
	LiveUpdated        *RestartPod         `json:"liveUpdated,omitempty"`
	OldLeaving         *RestartPod         `json:"oldLeaving,omitempty"`
	InstancesLeft      *int                `json:"instancesLeft,omitempty"`
	AfterRequest       *int                `json:"afterRequest,omitempty"`
	ListRequest        *int                `json:"listRequest,omitempty"`
	Serving            map[string]int      `json:"serving,omitempty"`
}

// RestartCondition holds the last read that refused a driver step and the first that allowed it.
type RestartCondition struct {
	Predicate     string              `json:"predicate"`
	LastFalse     *RestartObservation `json:"lastFalse"`
	FirstEligible *RestartObservation `json:"firstEligible"`
}

// RestartFiring is the read at which the driver fired the restart.
type RestartFiring struct {
	RestartObservation
	Condition *RestartCondition `json:"condition"`
}

// RestartRequest is one request the driver sent, with its answer.
// At is nanoseconds on the watch clock.
type RestartRequest struct {
	Actor            string            `json:"actor"`
	Method           string            `json:"method"`
	Object           string            `json:"object"`
	Targets          []RestartTarget   `json:"targets"`
	Namespace        string            `json:"namespace"`
	Subresource      *string           `json:"subresource"`
	Options          []string          `json:"options"`
	PatchType        *string           `json:"patchType"`
	Body             any               `json:"body"`
	At               int64             `json:"at"`
	Observation      int               `json:"observation"`
	Sequence         int               `json:"sequence"`
	Result           RestartResult     `json:"result"`
	Condition        *RestartCondition `json:"condition,omitempty"`
	InventoryAt      *int64            `json:"inventoryAt,omitempty"`
	UIDsAtDelete     []*string         `json:"uidsAtDelete,omitempty"`
	Resources        []string          `json:"resources,omitempty"`
	GenerationBefore *int64            `json:"generationBefore,omitempty"`
	GenerationAfter  *int64            `json:"generationAfter,omitempty"`
}

// RestartRecovery says when the new managers were Ready and held the Lease.
type RestartRecovery struct {
	ReadyAt          *int64 `json:"readyAt,omitempty"`
	LeaseReadEndedAt *int64 `json:"leaseReadEndedAt,omitempty"`
	Lease            *struct {
		At       int64  `json:"at"`
		Holder   string `json:"holder"`
		TimedOut bool   `json:"timedOut"`
	} `json:"lease,omitempty"`
	RowSettle *struct {
		At      int64  `json:"at"`
		Seconds int64  `json:"seconds"`
		Reason  string `json:"reason"`
	} `json:"rowSettle,omitempty"`
}

// RestartStream is one pace of a manager restart: the driver's requests and
// reads, the firing, the recovery, the outcome and any condition still pending.
type RestartStream struct {
	Requests     []RestartRequest             `json:"requests"`
	ManagerReads []RestartRequest             `json:"managerReads"`
	CaseReads    []RestartRequest             `json:"caseReads"`
	Firing       *RestartFiring               `json:"firing"`
	Recovery     RestartRecovery              `json:"recovery"`
	Outcome      string                       `json:"outcome"`
	Pending      map[string]*RestartCondition `json:"pending"`
}

// ObjectRecord keeps the manifests and the requests in the order the driver sent them.
type ObjectRecord struct {
	Applied  []map[string]any
	Requests map[string][]json.RawMessage
}

// Case holds a stream shared by both clocks, or one stream per clock when their inputs differ.
// A manager restart holds one restart stream per clock instead, with the
// service applied, the name of the group of cases it belongs to (Family), the
// settings and where its watch came from.
// Observations holds a removal's pods as they stand. A watch stands there as
// one digest and count for each pace, read into ObservationDigests.
type Case struct {
	// WriterFields keeps the original JSON where writers use different forms for the same field.
	WriterFields       map[string]json.RawMessage
	Objects            *ObjectRecord
	Version            int
	Case               string
	Reason             string
	reasonFromPace     bool
	streamStops        map[string]string
	IdleWorkload       bool
	Streams            map[string][]Action
	RestartStreams     map[string]RestartStream
	Applied            *Action
	Family             string
	Source             string
	Settings           *RestartSettings
	Observations       json.RawMessage
	ObservationDigests map[string]WatchDigest
	NeedsObservations  bool
}

// Readers keep the polymorphic fields as raw JSON. Writers supply the decoded
// value in the form the driver recorded.
type caseJSON[T any] struct {
	Version           int             `json:"version"`
	Case              string          `json:"case"`
	Reason            string          `json:"reason,omitempty"`
	IdleWorkload      bool            `json:"idleWorkload,omitempty"`
	Streams           T               `json:"streams,omitempty"`
	Applied           T               `json:"applied,omitempty"`
	Family            string          `json:"family,omitempty"`
	Source            string          `json:"source,omitempty"`
	Settings          T               `json:"settings,omitempty"`
	Observations      json.RawMessage `json:"observations,omitempty"`
	NeedsObservations bool            `json:"needsObservations,omitempty"`
}

func decodeStrict(data []byte, dst any) error {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return err
	}
	if dec.Decode(new(any)) != io.EOF {
		return fmt.Errorf("contains more than one value")
	}
	return nil
}

// A record keeps no whole watch. Under observations each pace holds either a
// removal's pods or the digest and count of its watch, and nothing else.
func (c *Case) readObservations() error {
	if len(c.Observations) == 0 {
		return nil
	}
	var paces map[string]json.RawMessage
	if err := decodeStrict(c.Observations, &paces); err != nil {
		return fmt.Errorf("observations holds a whole watch, not a digest for each pace")
	}
	if len(paces) != 2 || paces["recorded"] == nil || paces["event"] == nil {
		return fmt.Errorf("observations needs the recorded and event paces")
	}
	digests, pods := false, false
	for pace, raw := range paces {
		var fields map[string]json.RawMessage
		if err := decodeStrict(raw, &fields); err != nil {
			return fmt.Errorf("observations at the %s pace holds a whole watch, not a digest", pace)
		}
		switch {
		case len(fields) == 2 && fields["sha256"] != nil && fields["count"] != nil:
			digests = true
		case len(fields) == 2 && fields["fault"] != nil && fields["initial"] != nil:
			pods = true
			for _, list := range fields {
				trimmed := bytes.TrimSpace(list)
				if string(trimmed) != "null" && (len(trimmed) == 0 || trimmed[0] != '[') {
					return fmt.Errorf("observations at the %s pace holds pods that are not a list", pace)
				}
			}
		default:
			return fmt.Errorf("observations at the %s pace holds a field the record does not know", pace)
		}
	}
	if digests && pods {
		return fmt.Errorf("observations mixes watch digests with a removal's pods")
	}
	if digests {
		return decodeStrict(c.Observations, &c.ObservationDigests)
	}
	return nil
}

// The restart writer supplies these fields even when a clock reads zero or a list is empty.
// A missing API result cannot confirm that a request succeeded.
func decodeRestartObject(data []byte, dst any, required ...string) error {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	for _, name := range required {
		if raw := fields[name]; len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
			return fmt.Errorf("restart record needs %s", name)
		}
	}
	return decodeStrict(data, dst)
}

func (s *RestartSettings) UnmarshalJSON(data []byte) error {
	type settings RestartSettings
	return decodeRestartObject(data, (*settings)(s), "restartAllowed")
}

func (s *RestartStream) UnmarshalJSON(data []byte) error {
	type stream RestartStream
	return decodeRestartObject(data, (*stream)(s), "requests", "managerReads", "caseReads", "recovery", "outcome", "pending")
}

func (r *RestartRequest) UnmarshalJSON(data []byte) error {
	type request RestartRequest
	return decodeRestartObject(data, (*request)(r), "at", "observation", "result")
}

func (r *RestartResult) UnmarshalJSON(data []byte) error {
	type result RestartResult
	return decodeRestartObject(data, (*result)(r), "returncode", "stdout", "stderr")
}

// Writers attach their own readings and API receipts to a record. Keep their
// values as JSON because a clock, a pod list and an API reply have different shapes.
var writerRecordFields = fieldNames(
	"allowControllerRestart", "apply", "applyAttempts", "canaryObservations", "caseResults", "checks",
	"clockOrigin", "counts", "deployment", "drain", "driverOutcome", "effects", "end", "events",
	"expectedFollowers", "failures", "faultObservations", "fixtures", "followerBounds", "forceReads", "forces",
	"group", "incomplete", "initial", "initialDocuments", "inputObservations", "issues", "lastFalse", "lastRead",
	"managerObservations", "managerReads", "measurements", "missing", "model", "moveResult", "noChange",
	"nodeReads", "notes", "objects", "observationSource", "outcome", "outcomeScope", "outcomes", "pace",
	"partialStreams", "partners", "pendingCleanup", "pendingRequest", "plan", "podEventsAfterRollback",
	"podHistory", "podObjects", "podReads", "podUIDs", "podsPerInstance", "policyReads", "polls", "problems",
	"projectionWaits", "publishedMetrics", "readThrough", "readings", "reads", "reasonWait", "reasons",
	"recoveries", "recovery", "replicaReads", "replySource", "reports", "requestUUID", "requests", "responses",
	"restoreChecks", "runLoss", "runtime", "samples", "scaleReads", "selected", "settlement", "setup",
	"sharedFixtureApplies", "skipped", "staleReads", "state", "statusReads", "statuses", "teardown", "terminal",
	"terminals", "through", "unavailable", "unavailableReads", "windows", "writerStops",
)

var writerRequestFields = fieldNames(
	"accepted", "activeRun", "actor", "addressedBy", "admission", "admittedUID", "afterGeneration",
	"afterRequest", "afterRequests", "annotation", "annotationsAfter", "annotationsBefore", "apiOptions",
	"apiPod", "apiResourceVersion", "apiRevision", "apiUID", "apiVersion", "argument", "arguments", "at",
	"atResize", "before", "beforeDrain", "beforeGeneration", "body", "call", "caseState", "chosenUID",
	"clientOptions", "command", "commandOptions", "comp", "condition", "conditions", "containerID", "counts",
	"crossed", "deadline", "decision", "deleting", "departedUIDs", "dimensions", "drainAccepted", "drainChecks",
	"during", "eligible", "eligibleRead", "end", "error", "event", "execOptions", "faultObservation", "field",
	"firstControllerRead", "firstEligible", "firstTrue", "form", "generation", "generationAfter",
	"generationBefore", "generations", "hash", "holdAfterResizeSeconds", "hook", "identity", "idle", "image",
	"imagesByRevision", "inst", "instance", "instancesLeft", "instancesOffRevision", "inventoryAt", "items",
	"kubectlOptions", "lastFalse", "lastFalseRead", "listRequest", "liveAtPatch", "liveBefore", "livePod",
	"liveResourceVersion", "liveRevision", "liveUID", "loss", "main", "managers", "name", "namedRead",
	"newInstances", "newPodUIDs", "objectRevision", "objectUID", "observation", "observationSource",
	"observations", "observedAt", "observedGeneration", "observedPod", "oldHashes", "oldPodsLeaving",
	"oldRevisions", "onTime", "operation", "options", "order", "originalValues", "outcome", "output", "overwrite",
	"patchSent", "patchType", "pause", "phase", "pod", "podEvent", "podRead", "podRevision", "podVersion", "pods",
	"poll", "pollDueAt", "present", "previous", "previousRead", "priorActions", "read", "readUID", "reads",
	"ready", "reason", "receivedAt", "removedValue", "repair", "replicaGenerations", "replicas", "reply",
	"replyAt", "resetEventsBefore", "resource", "resourceVersion", "resourceVersionChanged", "resources",
	"response", "responseSource", "restartAllowed", "restarts", "result", "resultGeneration", "returncode",
	"returned", "revision", "rowRead", "rowsSettled", "runner", "running", "runtimeBefore", "runtimeRead",
	"sample", "scope", "selected", "selectedBy", "selectedNodes", "selectedPod", "selectedUID", "selection",
	"sequence", "series", "serviceGeneration", "serviceGenerationAfter", "serviceGenerationBefore", "serving",
	"settled", "settlement", "setup", "since", "slot", "sourcePods", "stableFailure", "start",
	"startingRevisions", "state", "step", "subresource", "survivorUIDs", "symptomAt", "targetReadySince",
	"targetUID", "targets", "teardownRead", "uidsAtDelete", "verb", "victim", "waitSince", "waiting",
	"waitingReason", "watch", "watchRead", "watchUID", "watchedResourceVersion", "watchedUID", "watchedVersion",
)

func fieldNames(names ...string) map[string]bool {
	fields := make(map[string]bool)
	for _, name := range names {
		fields[name] = true
	}
	return fields
}

type jsonFields map[string]json.RawMessage

// Decode the shared fields strictly and keep only named writer fields alongside them.
func decodeWithFields(data []byte, dst any, names map[string]bool) (jsonFields, error) {
	var fields jsonFields
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	extra := jsonFields{}
	for name, value := range fields {
		if names[name] {
			extra[name] = value
			delete(fields, name)
		}
	}
	if len(extra) > 0 {
		var err error
		data, err = json.Marshal(fields)
		if err != nil {
			return nil, err
		}
	}
	return extra, decodeStrict(data, dst)
}

// UnmarshalJSON reads the fields every writer shares and keeps their
// original receipts when a writer supplies more than the replay action.
func (c *Case) UnmarshalJSON(data []byte) error {
	var raw caseJSON[json.RawMessage]
	extra, err := decodeWithFields(data, &raw, writerRecordFields)
	if err != nil {
		return err
	}
	*c = Case{Version: raw.Version, Case: raw.Case, Reason: raw.Reason, IdleWorkload: raw.IdleWorkload,
		Family: raw.Family, Source: raw.Source, Observations: raw.Observations,
		NeedsObservations: raw.NeedsObservations, WriterFields: extra}
	if err := c.readApplied(raw.Applied); err != nil {
		return err
	}
	if err := c.readStreams(raw.Streams); err != nil {
		return err
	}
	if len(c.RestartStreams) > 0 {
		return c.readRestartFields(raw.Settings)
	}
	if len(raw.Settings) != 0 {
		extra["settings"] = raw.Settings
	}
	if err := c.readWriterRequests(); err != nil {
		return err
	}
	if input := extra["inputObservations"]; input != nil {
		if err := checkInputWatches(input); err != nil {
			return err
		}
	}
	if c.Reason != "" {
		if stopped, err := readStoppedPodWatches(c.Observations); stopped {
			return err
		}
	}
	if c.hasWriterObservations() {
		return nil
	}
	return c.readObservations()
}

func (c *Case) readRestartFields(settings json.RawMessage) error {
	if len(c.WriterFields) > 0 {
		return fmt.Errorf("restart record holds unexpected fields %s", strings.Join(slices.Sorted(maps.Keys(c.WriterFields)), ", "))
	}
	if len(settings) > 0 {
		if err := decodeStrict(settings, &c.Settings); err != nil {
			return err
		}
	}
	return c.readObservations()
}

func (c *Case) readStreams(data json.RawMessage) error {
	if len(data) == 0 {
		return nil
	}
	var streams map[string]json.RawMessage
	if err := decodeStrict(data, &streams); err != nil {
		return err
	}
	requests := make(map[string][]json.RawMessage, len(streams))
	for pace, stream := range streams {
		if stream[0] == '{' {
			if c.WriterFields["setup"] == nil || c.Applied != nil {
				return decodeStrict(data, &c.RestartStreams)
			}
			items, err := c.requestsWithReadings(pace, stream)
			if err != nil {
				return err
			}
			requests[pace] = items
			c.WriterFields["streams"] = data
			continue
		}
		var items []json.RawMessage
		if err := decodeStrict(stream, &items); err != nil {
			return err
		}
		if items == nil {
			return fmt.Errorf("%s pace needs a list of requests", pace)
		}
		requests[pace] = items
	}
	c.Streams = make(map[string][]Action, len(requests))
	for pace, items := range requests {
		actions := make([]Action, 0, len(items))
		for _, item := range items {
			a, err := readRequest(item)
			if err != nil {
				return fmt.Errorf("%s request %d: %w", pace, len(actions)+1, err)
			}
			if len(a.Fields) > 0 || a.apiReceipt {
				c.WriterFields["streams"] = data
			}
			actions = append(actions, a)
		}
		c.Streams[pace] = actions
	}
	if c.Objects != nil {
		c.Objects.Requests = requests
	}
	return nil
}

func (c *Case) requestsWithReadings(pace string, stream json.RawMessage) ([]json.RawMessage, error) {
	var result struct {
		Requests []json.RawMessage `json:"requests"`
		Readings json.RawMessage   `json:"readings"`
		Outcome  string            `json:"outcome"`
		LastRead json.RawMessage   `json:"lastRead"`
	}
	if err := decodeStrict(stream, &result); err != nil {
		return nil, err
	}
	if result.Requests == nil {
		return nil, fmt.Errorf("%s pace needs a list of requests", pace)
	}
	// One writer names the action that completed the case.
	// Any other outcome describes the request or watch that stopped it.
	switch result.Outcome {
	case "", "complete", "request sequence ended", "saved components requested", "corrective version requested", "the held operation ended":
	default:
		if c.streamStops == nil {
			c.streamStops = make(map[string]string)
		}
		c.streamStops[pace] = result.Outcome
	}
	return result.Requests, nil
}

// An API receipt names the actor, method and resource. Its trigger can hold the
// actual watch reading, while a replay action describes its trigger in words.
func readRequest(raw json.RawMessage) (Action, error) {
	var receipt struct {
		Actor   string          `json:"actor"`
		Trigger json.RawMessage `json:"trigger"`
	}
	if err := json.Unmarshal(raw, &receipt); err != nil {
		return Action{}, err
	}
	var a Action
	names := writerRequestFields
	if receipt.Actor != "" && bytes.HasPrefix(receipt.Trigger, []byte("{")) {
		names = maps.Clone(names)
		names["trigger"] = true
	}
	extra, err := decodeWithFields(raw, &a, names)
	if len(extra) > 0 {
		a.Fields = extra
	}
	a.apiReceipt = receipt.Actor != "" && a.Method != "" && a.Object != "" &&
		(a.Request == "" || a.Request == "list" && a.Target == "")
	return a, err
}

// Writers can put their requests directly on a fixture, or keep an unfinished
// stream and its teardown separately from the actions available for comparison.
func (c *Case) readWriterRequests() error {
	for _, name := range []string{"requests", "partialStreams", "teardown"} {
		raw := c.WriterFields[name]
		if len(raw) == 0 {
			continue
		}
		if err := checkRequestLists(name, raw); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
	}
	if raw := c.WriterFields["apply"]; raw != nil {
		var apply Action
		if err := decodeStrict(raw, &apply); err != nil {
			return err
		}
	}
	if raw := c.WriterFields["initialDocuments"]; raw != nil {
		_, err := appliedDocuments(raw)
		return err
	}
	return nil
}

func checkRequestLists(name string, raw json.RawMessage) error {
	if raw[0] != '{' {
		return checkRequestList(raw)
	}
	var paces jsonFields
	if err := decodeStrict(raw, &paces); err != nil {
		return err
	}
	if name == "teardown" && paces["result"] != nil {
		var result struct {
			Message string
			Result  string
		}
		return decodeStrict(raw, &result)
	}
	for pace, items := range paces {
		if pace != "fixture" && pace != "recorded" && pace != "event" && pace != "both" {
			return fmt.Errorf("unknown request pace %q", pace)
		}
		if err := checkRequestList(items); err != nil {
			return err
		}
	}
	return nil
}

func checkRequestList(raw json.RawMessage) error {
	var requests []json.RawMessage
	if err := decodeStrict(raw, &requests); err != nil {
		return err
	}
	if requests == nil {
		return fmt.Errorf("expected a list of requests")
	}
	for _, item := range requests {
		a, err := readRequest(item)
		if err != nil {
			return err
		}
		if !a.complete() && len(a.Fields) == 0 {
			return fmt.Errorf("expected a request or teardown receipt")
		}
	}
	return nil
}

func (c *Case) readApplied(raw json.RawMessage) error {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	if raw[0] == '[' {
		docs, err := appliedDocuments(raw)
		if err != nil {
			return err
		}
		c.Objects = &ObjectRecord{Applied: docs}
		return nil
	}
	var object jsonFields
	if err := decodeStrict(raw, &object); err != nil {
		return err
	}
	switch {
	case object["apiVersion"] != nil:
		var manifest map[string]any
		if err := decodeStrict(raw, &manifest); err != nil {
			return err
		}
		if err := checkManifest(manifest); err != nil {
			return err
		}
	case object["recorded"] != nil || object["event"] != nil:
		if err := checkAppliedPaces(object); err != nil {
			return err
		}
	default:
		return decodeStrict(raw, &c.Applied)
	}
	c.WriterFields["applied"] = raw
	return nil
}

func appliedDocuments(raw json.RawMessage) ([]map[string]any, error) {
	var docs []map[string]any
	if err := decodeStrict(raw, &docs); err != nil {
		return nil, err
	}
	for i, obj := range docs {
		if err := checkManifest(obj); err != nil {
			return nil, fmt.Errorf("applied object %d: %w", i+1, err)
		}
	}
	return docs, nil
}

func checkManifest(obj map[string]any) error {
	kind, _ := obj["kind"].(string)
	version, _ := obj["apiVersion"].(string)
	meta, _ := obj["metadata"].(map[string]any)
	name, _ := meta["name"].(string)
	if kind == "" || version == "" || name == "" {
		return fmt.Errorf("the applied object needs an apiVersion, kind and metadata.name")
	}
	for field := range obj {
		switch field {
		case "apiVersion", "kind", "metadata", "spec":
			continue
		case "data":
			if kind == "ConfigMap" {
				continue
			}
		}
		return fmt.Errorf("json: unknown field %q on applied %s", field, kind)
	}
	return nil
}

func checkAppliedPaces(paces jsonFields) error {
	if len(paces) != 2 || paces["recorded"] == nil || paces["event"] == nil {
		return fmt.Errorf("applied needs recorded and event paces")
	}
	for _, data := range paces {
		var view struct {
			Ceilings          json.RawMessage
			Counts            json.RawMessage
			DefaultWorkerSize json.RawMessage
			Runtime           map[string]any
			Service           map[string]any
		}
		if err := decodeStrict(data, &view); err != nil {
			return err
		}
		for _, doc := range []map[string]any{view.Runtime, view.Service} {
			if doc != nil {
				if err := checkManifest(doc); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// A pod watch keeps the requests it saw at each pace, including a pace that supplied no passes.
func readStoppedPodWatches(data json.RawMessage) (bool, error) {
	var paces map[string]jsonFields
	if json.Unmarshal(data, &paces) != nil {
		return false, nil
	}
	if paces["recorded"]["requestsAtStop"] == nil && paces["event"]["requestsAtStop"] == nil && paces["both"]["requestsAtStop"] == nil {
		return false, nil
	}
	if !(len(paces) == 1 && paces["both"] != nil ||
		len(paces) == 2 && paces["recorded"] != nil && paces["event"] != nil) {
		return true, fmt.Errorf("a stopped pod watch needs the requests at each pace")
	}
	for pace, watch := range paces {
		if watch["sha256"] != nil || watch["count"] != nil {
			return true, fmt.Errorf("%s watch mixes a digest with requests at the end of the watch", pace)
		}
		if err := checkRequestList(watch["requestsAtStop"]); err != nil {
			return true, fmt.Errorf("%s requests at the end of the watch: %w", pace, err)
		}
	}
	return true, nil
}

// A group writer may keep the supplied watches beside its own readings of them.
func checkInputWatches(data json.RawMessage) error {
	var paces jsonFields
	if err := decodeStrict(data, &paces); err != nil {
		return err
	}
	if len(paces) != 2 {
		return fmt.Errorf("inputObservations needs the recorded and event watches")
	}
	for _, pace := range []string{"recorded", "event"} {
		raw := paces[pace]
		if len(raw) == 0 || raw[0] != '[' && raw[0] != '{' {
			return fmt.Errorf("inputObservations needs the %s watch", pace)
		}
	}
	return nil
}

// Group fixtures keep their source observations. The index checks a digest
// for each pace or the pods a removal saw before it sent the request.
func (c Case) hasWriterObservations() bool {
	if len(c.Observations) == 0 {
		return false
	}
	if c.Observations[0] == '[' {
		return c.WriterFields["requests"] != nil
	}
	var paces map[string]json.RawMessage
	if json.Unmarshal(c.Observations, &paces) != nil {
		return false
	}
	if len(paces) == 1 {
		return c.sharedWriterObservation("fixture", paces) || c.sharedWriterObservation("both", paces)
	}
	if len(paces) != 2 || paces["recorded"] == nil || paces["event"] == nil {
		return false
	}
	for _, observation := range paces {
		if observation[0] == '[' && (c.Source != "" || c.WriterFields["streams"] != nil) {
			continue
		}
		var samples jsonFields
		if json.Unmarshal(observation, &samples) != nil || samples == nil || samples["count"] != nil || samples["sha256"] != nil ||
			(c.WriterFields["inputObservations"] == nil && samples["samples"] == nil && samples["passes"] == nil) {
			return false
		}
	}
	return true
}

// A fixture may share its readings. A digest belongs to one of the two replay paces.
func (c Case) sharedWriterObservation(pace string, paces map[string]json.RawMessage) bool {
	raw := paces[pace]
	if raw == nil || c.Streams[pace] == nil {
		return false
	}
	if raw[0] == '[' {
		return true
	}
	var fields jsonFields
	return json.Unmarshal(raw, &fields) == nil && fields != nil && fields["count"] == nil && fields["sha256"] == nil
}

// MarshalJSON restores each writer's own fields and request form.
func (c Case) MarshalJSON() ([]byte, error) {
	row := caseJSON[any]{Version: c.Version, Case: c.Case, Reason: c.Reason, IdleWorkload: c.IdleWorkload,
		Family: c.Family, Source: c.Source, Observations: c.Observations, NeedsObservations: c.NeedsObservations}
	if c.reasonFromPace {
		row.Reason = ""
	}
	var err error
	if c.Applied != nil {
		row.Applied = c.Applied
	} else if c.Objects != nil {
		row.Applied = c.Objects.Applied
	}
	if c.Settings != nil {
		row.Settings = c.Settings
	}
	if len(row.Observations) == 0 && len(c.ObservationDigests) > 0 {
		row.Observations, err = json.Marshal(c.ObservationDigests)
		if err != nil {
			return nil, err
		}
	}
	switch {
	case c.WriterFields["streams"] != nil:
	case c.Objects != nil && c.Objects.Requests != nil:
		row.Streams = c.Objects.Requests
	case len(c.RestartStreams) > 0:
		row.Streams = c.RestartStreams
	case len(c.Streams) > 0:
		row.Streams = c.Streams
	}
	data, err := json.Marshal(row)
	if err != nil || len(c.WriterFields) == 0 {
		return data, err
	}
	var fields jsonFields
	if err := json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	maps.Copy(fields, c.WriterFields)
	return json.Marshal(fields)
}

func (c Case) validate() error {
	if c.Version != 1 {
		return fmt.Errorf("unknown case action format %d", c.Version)
	}
	if len(c.Streams) > 0 && len(c.RestartStreams) > 0 {
		return fmt.Errorf("%s holds both action streams and restart streams", c.Case)
	}
	streams := len(c.Streams) > 0 || len(c.RestartStreams) > 0
	partial := c.WriterFields["partialStreams"] != nil && c.writerStop("") != ""
	if c.Case == "" || !streams && c.Reason == "" && c.WriterFields["requests"] == nil && !partial ||
		streams && c.Reason != "" && len(c.WriterFields) == 0 {
		return fmt.Errorf("each case needs a name and either action streams or a reason")
	}
	if c.NeedsObservations && (c.Reason == "" || len(c.Observations) != 0) {
		return fmt.Errorf("%s must give a reason when required observations are missing", c.Case)
	}
	if err := c.validateDigests(); err != nil {
		return err
	}
	if len(c.RestartStreams) > 0 {
		return c.validateRestart()
	}
	if c.Applied != nil && !c.Applied.complete() {
		return fmt.Errorf("%s needs the action that applied the service", c.Case)
	}
	if len(c.Streams) > 0 {
		_, fixture := c.Streams["fixture"]
		_, both := c.Streams["both"]
		_, recorded := c.Streams["recorded"]
		_, event := c.Streams["event"]
		if !((both || fixture) && len(c.Streams) == 1 || recorded && event && len(c.Streams) == 2) {
			return fmt.Errorf("%s needs both paces", c.Case)
		}
	}
	for pace, stream := range c.Streams {
		if pace == "" || len(stream) == 0 && c.Reason == "" && c.writerStop(pace) == "" {
			return fmt.Errorf("%s has an empty action stream", c.Case)
		}
		for i, a := range stream {
			if !a.complete() && !a.apiReceipt {
				return fmt.Errorf("%s action %d needs a kind, request, object, target and trigger", c.Case, i+1)
			}
		}
	}
	return nil
}

// A writer can run out of observations before its first request at one pace.
// Its report identifies the pace whose stream ended early.
func (c Case) writerStop(pace string) string {
	for _, name := range []string{"missing", "incomplete", "issues", "failures", "skipped", "reasons"} {
		var reasons jsonFields
		if raw := c.WriterFields[name]; raw == nil || json.Unmarshal(raw, &reasons) != nil {
			continue
		}
		for _, clock := range []string{"recorded", "event", "both", "fixture"} {
			if pace != "" && pace != clock {
				continue
			}
			if message := stopMessage(reasons[clock]); message != "" {
				return clock + ": " + message
			}
		}
	}
	for _, clock := range []string{"recorded", "event", "both", "fixture"} {
		if why := c.streamStops[clock]; why != "" && (pace == "" || pace == clock) {
			return clock + ": " + why
		}
	}
	return ""
}

func stopMessage(raw json.RawMessage) string {
	var message string
	if json.Unmarshal(raw, &message) == nil {
		return message
	}
	var messages []string
	if json.Unmarshal(raw, &messages) != nil {
		return ""
	}
	return strings.Join(slices.DeleteFunc(messages, func(s string) bool { return s == "" }), ". ")
}

func (a Action) complete() bool {
	return a.Kind != "" && a.Request != "" && a.Object != "" && a.Target != "" && a.Trigger != ""
}

func (c Case) validateDigests() error {
	if len(c.ObservationDigests) == 0 {
		return nil
	}
	if len(c.ObservationDigests) != 2 {
		return fmt.Errorf("%s needs a watch digest at both paces", c.Case)
	}
	for _, pace := range []string{"recorded", "event"} {
		digest, ok := c.ObservationDigests[pace]
		if !ok || digest.Count < 1 || len(digest.SHA256) != 64 ||
			strings.Trim(digest.SHA256, "0123456789abcdef") != "" {
			return fmt.Errorf("%s needs a sha256 in hex and a count of observations at the %s pace", c.Case, pace)
		}
	}
	return nil
}

func (c Case) validateRestart() error {
	_, recorded := c.RestartStreams["recorded"]
	_, event := c.RestartStreams["event"]
	if !recorded || !event || len(c.RestartStreams) != 2 {
		return fmt.Errorf("%s needs both paces", c.Case)
	}
	if c.Family == "" || (c.Source != "fixture" && c.Source != "supplied observations") {
		return fmt.Errorf("%s needs its family and where its restart watch came from", c.Case)
	}
	if c.Source == "supplied observations" && len(c.ObservationDigests) == 0 {
		return fmt.Errorf("%s needs a digest of the restart watch at both paces", c.Case)
	}
	if c.Source == "fixture" && len(c.Observations) != 0 {
		return fmt.Errorf("%s was made from a fixture and holds observations", c.Case)
	}
	if c.Settings == nil || c.Settings.CaseNamespace == "" || c.Settings.ManagerNamespace == "" ||
		c.Settings.Selector == "" || c.Settings.Lease == "" {
		return fmt.Errorf("%s needs the case namespace, manager namespace, selector and Lease", c.Case)
	}
	if c.Applied == nil || c.Applied.Kind == "" || c.Applied.Request == "" || c.Applied.Object == "" ||
		c.Applied.Target == "" || c.Applied.Trigger == "" {
		return fmt.Errorf("%s needs the service it applied", c.Case)
	}
	for pace, stream := range c.RestartStreams {
		if err := c.validateRestartStream(pace, stream); err != nil {
			return err
		}
	}
	return nil
}

func (c Case) validateRestartStream(pace string, stream RestartStream) error {
	if stream.Outcome == "" {
		return fmt.Errorf("%s has no restart outcome at the %s pace", c.Case, pace)
	}
	seen := map[int]bool{}
	for _, requests := range [][]RestartRequest{stream.Requests, stream.ManagerReads, stream.CaseReads} {
		for _, r := range requests {
			if r.Actor == "" || r.Method == "" || r.Object == "" || r.Namespace == "" || r.At < 0 || r.Sequence < 1 {
				return fmt.Errorf("%s holds a restart request without an actor, method, object, namespace, time or sequence at the %s pace", c.Case, pace)
			}
			if seen[r.Sequence] {
				return fmt.Errorf("%s repeats restart request sequence %d at the %s pace", c.Case, r.Sequence, pace)
			}
			seen[r.Sequence] = true
			for _, target := range r.Targets {
				if target.Name == "" {
					return fmt.Errorf("%s holds a restart request with no target name at the %s pace", c.Case, pace)
				}
			}
		}
	}
	if stream.Firing != nil && stream.Firing.At < 0 {
		return fmt.Errorf("%s fires its restart before the watch starts at the %s pace", c.Case, pace)
	}
	return nil
}

// Read accepts one complete JSON object on each line. It rejects partial and duplicate records.
func Read(r io.Reader) (map[string]Case, error) {
	out := map[string]Case{}
	lines := bufio.NewReader(r)
	for n := 1; ; n++ {
		line, err := lines.ReadBytes('\n')
		if err == io.EOF && len(line) == 0 {
			return out, nil
		}
		if err != nil && err != io.EOF {
			return nil, err
		}
		var c Case
		dec := json.NewDecoder(bytes.NewReader(line))
		dec.DisallowUnknownFields()
		dec.UseNumber()
		if err := dec.Decode(&c); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if dec.Decode(new(any)) != io.EOF {
			return nil, fmt.Errorf("line %d contains more than one value", n)
		}
		if err := c.validate(); err != nil {
			return nil, fmt.Errorf("line %d: %w", n, err)
		}
		if _, exists := out[c.Case]; exists {
			return nil, fmt.Errorf("line %d repeats %s", n, c.Case)
		}
		// A matching prefix cannot establish agreement when the case still waits for a request.
		if c.Reason == "" {
			c.Reason = c.writerStop("")
			c.reasonFromPace = c.Reason != ""
		}
		out[c.Case] = c
	}
}
