package actionrecord

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

func TestReadAppliedObjectsInOrder(t *testing.T) {
	const first = `{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"settings"},"data":{"key":"value"}}`
	const second = `{"apiVersion":"v1","kind":"Service","metadata":{"name":"api"}}`
	const third = `{"apiVersion":"v1","kind":"Pod","metadata":{"name":"worker"},"spec":{"revision":9007199254740993}}`
	const request = `{"kind":"edit","request":"patch","method":"PATCH","object":"Service","target":"api","trigger":"ready","patchType":"application/merge-patch+json","payload":{"spec":{"port":8080}},"actor":"operator","at":3000000000,"observation":7}`
	for _, objects := range []string{"", first, first + "," + second + "," + third} {
		line := `{"version":1,"case":"one","observationSource":"fixture","applied":[` + objects + `],"streams":{"recorded":[` + request + `],"event":[` + request + `]}}`
		cases, err := Read(strings.NewReader(line))
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(cases["one"])
		if err != nil {
			t.Fatal(err)
		}
		var want, got map[string]any
		if err := decodeStrict([]byte(line), &want); err != nil {
			t.Fatal(err)
		}
		if err := decodeStrict(data, &got); err != nil || !reflect.DeepEqual(want, got) {
			t.Fatalf("the record wrote %s after reading %s: %v", data, line, err)
		}
	}
	for _, bad := range []string{
		`{"version":1,"case":"one","applied":[null],"streams":{"both":[` + request + `]}}`,
		`{"version":1,"case":"one","applied":[` + third + `],"streams":{"both":[{}]}}`,
		`{"version":1,"case":"one","applied":[` + third + `],"streams":{"recorded":[` + request + `]}}`,
	} {
		if _, err := Read(strings.NewReader(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestReadCompleteStreams(t *testing.T) {
	line := `{"version":1,"case":"one","streams":{"both":[{"kind":"push","request":"patch","object":"service","target":"one","trigger":"settled"}]}}`
	got, err := Read(strings.NewReader(line))
	if err != nil || got["one"].Streams["both"][0].Request != "patch" {
		t.Fatal(got, err)
	}
	pending := `{"version":1,"case":"one","needsObservations":true,"reason":"waiting for a pod watch"}`
	if cases, err := Read(strings.NewReader(pending)); err != nil || !cases["one"].NeedsObservations {
		t.Fatal(cases, err)
	}
	for _, bad := range []string{strings.Replace(line, `"streams":`, `"needsObservations":true,"streams":`, 1),
		strings.Replace(pending, `"reason":`, `"observations":{},"reason":`, 1), line + "\n" + line, line + " true", line + " ?", strings.Replace(line, "both", "event", 1), `{"case":"one"}`,
		strings.Replace(line, "trigger", "clock", 1), strings.Replace(line, `"target":"one"`, `"target":""`, 1), strings.Replace(line, "settled", "", 1),
		`{"case":"one","reason":"unknown","streams":{"both":[]}}`} {
		if _, err := Read(strings.NewReader(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

// The same small watch stands in the generator's test, with the same digest.
// Its keys stand out of order at two levels, one key stands outside ASCII, and
// its text holds an arrow, a quote, a backslash and a control character.
func TestDigestWatch(t *testing.T) {
	watch := `[{"z":1.0,"a":{"y":1e3,"b":"→ \" \\ \u0001 <>"},"é":true,"replicas":{"engine":{"status":{"conditions":[{"type":"Ready","status":"True","reason":"Ready","lastTransitionTime":"2026-12-05T00:00:00Z"}]}}}}]`
	want := WatchDigest{SHA256: "f848b550c1a36a21245eaa3b61f75fa31712cad7b100565bc43b1a449198c7a1", Count: 1}
	got, err := DigestWatch(json.RawMessage(watch))
	if err != nil || got != want {
		t.Fatal(got, err)
	}
	later := strings.Replace(watch, "2026-12-05T00:00:00Z", "2027-01-01T00:00:00Z", 1)
	if got, err := DigestWatch(json.RawMessage(later)); err != nil || got == want {
		t.Fatal(got, err)
	}
	changed := strings.Replace(watch, `"reason":"Ready"`, `"reason":"Waiting"`, 1)
	if got, err := DigestWatch(json.RawMessage(changed)); err != nil || got.SHA256 == want.SHA256 {
		t.Fatal(got, err)
	}
	restart := `{"through":2,"managers":[{},{}],"frames":[{}],"namespace":"controllers","selector":"app=manager","leaseName":"manager-leader"}`
	if got, err := DigestWatch(json.RawMessage(restart)); err != nil || got.Count != 3 {
		t.Fatal(got, err)
	}
	if _, err := DigestWatch(json.RawMessage(`{"fault":[],"initial":[]}`)); err == nil {
		t.Fatal("accepted a removal's pods as a watch")
	}
	for _, kind := range []string{"GangSchedulingUnavailable", "MigrationPolicyUnconfigured"} {
		t.Run(kind, func(t *testing.T) {
			digest := func(raw string) WatchDigest {
				raw = strings.Replace(raw, `"type":"Ready"`, `"type":"`+kind+`"`, 1)
				d, err := DigestWatch(json.RawMessage(raw))
				if err != nil {
					t.Fatal(err)
				}
				return d
			}
			missing := strings.Replace(watch, `,"lastTransitionTime":"2026-12-05T00:00:00Z"`, "", 1)
			if digest(watch) != digest(later) || digest(watch) == digest(missing) || digest(watch) == digest(changed) {
				t.Fatal("the watch must keep the presence of the machine time and the condition reason")
			}
		})
	}
}

func TestReadRequiresBothPacesForAWatchDigest(t *testing.T) {
	const action = `{"kind":"edit","request":"patch","object":"Service","target":"one","trigger":"ready"}`
	for _, pace := range []string{"both", "fixture"} {
		for _, reading := range []string{`{"count":1,"sha256":"wrong"}`, `{"count":1}`, `null`} {
			line := `{"version":1,"case":"one","streams":{"` + pace + `":[` + action + `]},"observations":{"` + pace + `":` + reading + `}}`
			if _, err := Read(strings.NewReader(line)); err == nil || !strings.Contains(err.Error(), "recorded and event") {
				t.Errorf("%s reading %s must name both paces: %v", pace, reading, err)
			}
		}
	}
}

func TestReadWatchDigests(t *testing.T) {
	digest := `"observations":{"recorded":{"count":3,"sha256":"` + strings.Repeat("a", 64) +
		`"},"event":{"count":4,"sha256":"` + strings.Repeat("b", 64) + `"}}`
	action := `{"kind":"push","request":"patch","object":"service","target":"one","trigger":"settled"}`
	line := `{"version":1,"case":"one",` + digest + `,"streams":{"recorded":[` + action + `],"event":[` + action + `]}}`
	got, err := Read(strings.NewReader(line))
	if err != nil || got["one"].ObservationDigests["event"].Count != 4 {
		t.Fatal(got, err)
	}
	reason := `{"version":1,"case":"one",` + digest + `,"reason":"captured 1 of 3 requests"}`
	if got, err := Read(strings.NewReader(reason)); err != nil || got["one"].ObservationDigests["recorded"].Count != 3 {
		t.Fatal(got, err)
	}
	removed := strings.Replace(line, digest,
		`"observations":{"recorded":{"fault":[],"initial":[]},"event":{"fault":[],"initial":[]}}`, 1)
	if got, err := Read(strings.NewReader(removed)); err != nil || len(got["one"].ObservationDigests) != 0 {
		t.Fatal(got, err)
	}
	for _, bad := range []string{
		strings.Replace(line, digest, `"observations":{"recorded":[],"event":[]}`, 1),
		strings.Replace(line, `"count":3`, `"count":3,"unknown":1`, 1),
		strings.Replace(line, `"count":3`, `"count":0`, 1),
		strings.Replace(line, strings.Repeat("a", 64), "abc", 1),
		strings.Replace(line, `"event":{"count":4,"sha256":"`+strings.Repeat("b", 64)+`"}`, `"event":{"fault":[],"initial":[]}`, 1),
		strings.Replace(line, `"observations":`, `"inputObservations":{},"observations":`, 1),
	} {
		if _, err := Read(strings.NewReader(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestReadRequestsAtTheEndOfAPodWatch(t *testing.T) {
	const action = `{"kind":"edit","request":"patch","object":"Service","target":"one","trigger":"ready"}`
	const line = `{"version":1,"case":"one","reason":"the event watch ended","observations":{"recorded":{"passes":[],"requestsAtStop":[` + action + `]},"event":{"requestsAtStop":[]}}}`
	cases, err := Read(strings.NewReader(line))
	if err != nil {
		t.Fatal(err)
	}
	checkWriterRoundTrip(t, []byte(line), cases["one"])
	bad := strings.Replace(line, `"kind":"edit"`, `"unknownReceiptField":1,"kind":"edit"`, 1)
	if _, err := Read(strings.NewReader(bad)); err == nil || !strings.Contains(err.Error(), "unknownReceiptField") {
		t.Fatalf("the stopped request has an unknown field: %v", err)
	}
}

func TestReadRestartStreams(t *testing.T) {
	stream := `{"requests":[{"actor":"test driver","method":"DELETE","object":"Pod","targets":[{"name":"manager-a","uid":"uid-a"}],"namespace":"controllers","subresource":null,"options":["--wait=false"],"patchType":null,"body":{"kind":"DeleteOptions"},"at":35000000000,"observation":8,"sequence":3,"result":{"returncode":0,"stdout":"","stderr":""},"inventoryAt":30000000000,"uidsAtDelete":["uid-a"],"resources":["pod/manager-a"]}],"managerReads":[],"caseReads":[],"firing":{"at":35000000000,"observation":8,"read":9,"event":null,"serviceGeneration":2,"replicaGenerations":{"engine":[2,2]},"condition":{"predicate":"fault phase","lastFalse":null,"firstEligible":null}},"recovery":{"readyAt":40000000000},"outcome":"deleted","pending":{}}`
	digest := `"observations":{"recorded":{"count":339,"sha256":"` + strings.Repeat("a", 64) +
		`"},"event":{"count":340,"sha256":"` + strings.Repeat("b", 64) + `"}},`
	line := `{"version":1,"case":"one","family":"example","source":"supplied observations",` + digest +
		`"settings":{"caseNamespace":"case-a","managerNamespace":"controllers","selector":"app=manager","lease":"manager-leader","restartAllowed":true},"applied":{"kind":"apply","request":"create","object":"InferenceService","target":"one","trigger":"start"},"streams":{"recorded":` + stream + `,"event":` + stream + `}}`
	got, err := Read(strings.NewReader(line))
	if err != nil || got["one"].RestartStreams["recorded"].Requests[0].At != 35000000000 ||
		got["one"].Settings.Lease != "manager-leader" || got["one"].Applied.Target != "one" ||
		got["one"].ObservationDigests["recorded"].Count != 339 {
		t.Fatal(got, err)
	}
	for _, bad := range []string{
		strings.Replace(line, `"family":`, `"unknown":1,"family":`, 1),
		strings.Replace(line, `"outcome":`, `"unknown":1,"outcome":`, 1),
		strings.Replace(line, `"method":"DELETE"`, `"method":"DELETE","unknown":1`, 1),
		strings.Replace(line, `,"restartAllowed":true`, "", 1),
		strings.Replace(line, `"managerReads":[],`, "", 1),
		strings.Replace(line, `"caseReads":[],`, "", 1),
		strings.Replace(line, `,"pending":{}`, "", 1),
		strings.Replace(line, `"recovery":{"readyAt":40000000000},`, "", 1),
		strings.Replace(line, `"at":35000000000,`, "", 1),
		strings.Replace(line, `"at":35000000000`, `"at":"35s"`, 1),
		strings.Replace(line, `"result":{"returncode":0,"stdout":"","stderr":""},`, "", 1),
		strings.Replace(line, `"returncode":0,`, "", 1),
		strings.Replace(line, `"returncode":0`, `"returncode":null`, 1),
		strings.Replace(line, `"predicate":`, `"unknown":1,"predicate":`, 1),
		strings.Replace(line, `"readyAt":`, `"unknown":1,"readyAt":`, 1),
		strings.Replace(line, `"selector":`, `"unknown":1,"selector":`, 1),
		strings.Replace(line, digest, ``, 1),
		strings.Replace(line, `,"event":`+stream, ``, 1),
		strings.Replace(line, `"source":"supplied observations"`, `"source":"guessed"`, 1),
		strings.Replace(line, `"outcome":"deleted"`, `"outcome":""`, 1),
	} {
		if _, err := Read(strings.NewReader(bad)); err == nil {
			t.Errorf("accepted %s", bad)
		}
	}
}

func TestReadKeepsTheReadingsBesideAppliedObjects(t *testing.T) {
	t.Run("the writer outcome at each pace", checkTheOutcomeAtEachPace)
	const line = `{"version":1,"case":"one","setup":{},"applied":[{"apiVersion":"v1","kind":"Service","metadata":{"name":"one"}}],"streams":{"fixture":{"requests":[{"actor":"operator","method":"GET","object":"Pod"}],"readings":[2],"lastRead":3,"outcome":"complete"}}}`
	cases, err := Read(strings.NewReader(line))
	if err != nil {
		t.Fatal(err)
	}
	checkWriterRoundTrip(t, []byte(line), cases["one"])
}

func checkTheOutcomeAtEachPace(t *testing.T) {
	const patch = `{"actor":"operator","method":"PATCH","object":"InferenceService","target":"service"}`
	const prefix = `{"version":1,"case":"one","setup":{},"streams":{"recorded":{"requests":[` + patch +
		`],"outcome":"request sequence ended"},"event":{"requests":`
	for _, test := range []struct{ requests, outcome, reason string }{
		{"[" + patch + "]", "corrective version requested", ""},
		{"[" + patch + "]", "saved components requested", ""},
		{"[" + patch + "]", "the held operation ended", ""},
		{"[" + patch + "]", "observations ended before the next watch read", "event: observations ended before the next watch read"},
		{"[]", "request refused", "event: request refused"},
	} {
		line := prefix + test.requests + `,"outcome":"` + test.outcome + `"}}}`
		rows, err := Read(strings.NewReader(line))
		if err != nil {
			t.Fatal(err)
		}
		if got := rows["one"].Reason; got != test.reason {
			t.Fatalf("%s gave reason %q, expected %q", test.outcome, got, test.reason)
		}
		checkWriterRoundTrip(t, []byte(line), rows["one"])
	}
	line := prefix + `null,"outcome":"request refused"}}}`
	if _, err := Read(strings.NewReader(line)); err == nil {
		t.Fatal("the event pace needs the list of requests that the writer sent")
	}
}

func TestReadRequiresAListWhenAWriterStops(t *testing.T) {
	const line = `{"version":1,"case":"one","missing":{"recorded":"the watch ended","event":"the watch ended"},"streams":{"recorded":[],"event":null}}`
	if _, err := Read(strings.NewReader(line)); err == nil || !strings.Contains(err.Error(), "event") {
		t.Fatalf("an absent list needs to name its pace: %v", err)
	}
}

func checkWriterRoundTrip(t *testing.T, line []byte, c Case) {
	t.Helper()
	raw, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	var want, got map[string]any
	if err := decodeStrict(line, &want); err != nil {
		t.Fatal(err)
	}
	if err := decodeStrict(raw, &got); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("%s read %d fields and wrote %d", c.Case, len(want), len(got))
	}
	for key, field := range want {
		if !reflect.DeepEqual(field, got[key]) {
			t.Errorf("%s lost data in %q", c.Case, key)
		}
	}
}

func TestReadWhereTheWriterStopped(t *testing.T) {
	for _, field := range []string{"missing", "incomplete"} {
		line := `{"version":1,"case":"one","initial":{},"readings":{},"streams":{"recorded":[],"event":[]},"` +
			field + `":{"recorded":"waiting for the service","event":["waiting for the service"]}}`
		cases, err := Read(strings.NewReader(line))
		if err != nil {
			t.Fatal(err)
		}
		checkWriterRoundTrip(t, []byte(line), cases["one"])
		other := strings.Replace(line, `"event":["waiting for the service"]`, `"event":[]`, 1)
		if _, err := Read(strings.NewReader(other)); err == nil {
			t.Fatal("an empty event stream needs its own reason")
		}
	}
	line := `{"version":1,"case":"one","partialStreams":{"recorded":[],"event":[]},"reasons":{"event":"the watch ended"}}`
	cases, err := Read(strings.NewReader(line))
	if err != nil {
		t.Fatal(err)
	}
	if len(cases["one"].Streams) != 0 {
		t.Fatal("an unfinished stream was published as a complete stream")
	}
	checkWriterRoundTrip(t, []byte(line), cases["one"])
}

func TestReadReportsAnUnfinishedPace(t *testing.T) {
	const request = `{"kind":"edit","request":"patch","object":"Service","target":"one","trigger":"ready"}`
	for _, field := range []string{"missing", "incomplete", "issues", "failures", "skipped", "reasons"} {
		for _, requests := range []string{"", request} {
			line := `{"version":1,"case":"one","streams":{"recorded":[` + request + `],"event":[` + requests +
				`]},"` + field + `":{"event":["","the writer waited for another request"]}}`
			cases, err := Read(strings.NewReader(line))
			if err != nil {
				t.Fatal(err)
			}
			c := cases["one"]
			if c.Reason != "event: the writer waited for another request" {
				t.Errorf("%s with %d event requests: %q", field, len(c.Streams["event"]), c.Reason)
			}
			checkWriterRoundTrip(t, []byte(line), c)
		}
	}
}

func TestReadNamesUnknownWriterFields(t *testing.T) {
	const receipt = `{"actor":"operator","method":"PATCH","object":"InferenceService","target":"service"}`
	for _, line := range []string{
		`{"version":1,"case":"one","readings":{},"unknownReceiptField":true}`,
		`{"version":1,"case":"one","applied":[{"apiVersion":"v1","kind":"Service","metadata":{"name":"api"},"unknownReceiptField":true}],"streams":{"both":[` + receipt + `]}}`,
		`{"version":1,"case":"one","readings":{},"requests":[` + receipt[:len(receipt)-1] + `,"unknownReceiptField":true}]}`,
		`{"version":1,"case":"one","applied":[],"streams":{"both":[` + receipt[:len(receipt)-1] + `,"unknownReceiptField":true}]}}`,
	} {
		if _, err := Read(strings.NewReader(line)); err == nil || !strings.Contains(err.Error(), `unknown field "unknownReceiptField"`) {
			t.Fatalf("the reader must name the unknown field: %v", err)
		}
	}
}
