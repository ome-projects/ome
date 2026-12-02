package main

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// A probeReply supplies the object, webhook calls and error for one API request.
type probeReply struct {
	object *unstructured.Unstructured
	calls  []hookCall
	err    error
}

type probeRequest struct {
	method  string
	key     client.ObjectKey
	object  *unstructured.Unstructured
	options any
}

type probeClient struct {
	client.Client
	context  context.Context
	calls    *trace
	replies  []probeReply
	requests []probeRequest
}

// reply captures the request before the API response can change its object.
func (server *probeClient) reply(requestContext context.Context, method string, key client.ObjectKey, object client.Object, options any) error {
	target := object.(*unstructured.Unstructured)
	server.requests = append(server.requests, probeRequest{method, key, target.DeepCopy(), options})
	if requestContext != server.context || len(server.replies) == 0 {
		return fmt.Errorf("unexpected %s request", method)
	}
	reply := server.replies[0]
	server.replies = server.replies[1:]
	server.calls.calls = append(server.calls.calls, reply.calls...)
	if reply.object != nil {
		reply.object.DeepCopyInto(target)
	}
	return reply.err
}

func (server *probeClient) Get(requestContext context.Context, key client.ObjectKey, destination client.Object, options ...client.GetOption) error {
	return server.reply(requestContext, "get", key, destination, (&client.GetOptions{}).ApplyOptions(options).AsGetOptions())
}

func (server *probeClient) Create(requestContext context.Context, proposed client.Object, options ...client.CreateOption) error {
	return server.reply(requestContext, "create", client.ObjectKey{}, proposed, (&client.CreateOptions{}).ApplyOptions(options).AsCreateOptions())
}

func (server *probeClient) Update(requestContext context.Context, proposed client.Object, options ...client.UpdateOption) error {
	return server.reply(requestContext, "update", client.ObjectKey{}, proposed, (&client.UpdateOptions{}).ApplyOptions(options).AsUpdateOptions())
}

type probeExample struct {
	name             string
	submittedVersion any
	before           probeReply
	write            probeReply
	after            probeReply
	webhookExpected  bool
	wantMethod       string
	wantResult       result
	wantError        error
}

// storedRuntime includes a stored field that differs from the proposed document.
func storedRuntime() *unstructured.Unstructured {
	stored := lockServingRuntime("team-a", "runtime")
	stored.SetResourceVersion("7")
	stored.Object["spec"] = map[string]any{"value": "stored"}
	return stored
}

// missingRuntime is a lookup for a runtime that the API has not stored.
func missingRuntime() probeReply {
	resource := schema.GroupResource{Group: "ome.io", Resource: "servingruntimes"}
	return probeReply{err: apierrors.NewNotFound(resource, "runtime")}
}

// check compares the full request sequence, report row, returned error and submitted document.
func (example probeExample) check(t *testing.T) {
	t.Helper()
	proposed := lockServingRuntime("team-a", "runtime")
	proposed.Object["spec"] = map[string]any{"value": "proposed"}
	if example.submittedVersion != nil {
		require.NoError(t, unstructured.SetNestedField(proposed.Object, example.submittedVersion, "metadata", "resourceVersion"))
	}
	submitted := proposed.DeepCopy()
	server := &probeClient{context: t.Context(), calls: &trace{}, replies: []probeReply{example.before, example.write, example.after}}
	answer, err := probeResource(t.Context(), server, server.calls, proposed, example.webhookExpected)
	if err != example.wantError {
		t.Fatalf("returned error %v, want %v", err, example.wantError)
	}
	if example.wantMethod != "" {
		example.wantResult.File = "ServingRuntime/team-a/runtime"
	}
	require.Equal(t, example.wantResult, answer)
	require.Equal(t, example.wantRequests(submitted), server.requests)
	require.Equal(t, submitted, proposed)
}

// wantRequests names the two reads and the single write, or just the read that failed.
func (example probeExample) wantRequests(submitted *unstructured.Unstructured) []probeRequest {
	lookup := &unstructured.Unstructured{}
	lookup.SetGroupVersionKind(submitted.GroupVersionKind())
	read := probeRequest{method: "get", key: client.ObjectKeyFromObject(submitted), object: lookup, options: &metav1.GetOptions{}}
	if example.wantMethod == "" {
		return []probeRequest{read}
	}
	dryRun := []string{metav1.DryRunAll}
	body := submitted.DeepCopy()
	write := probeRequest{method: example.wantMethod, object: body, options: &metav1.CreateOptions{DryRun: dryRun, FieldValidation: metav1.FieldValidationStrict}}
	if example.wantMethod == "update" {
		body.SetResourceVersion(example.before.object.GetResourceVersion())
		write.options = &metav1.UpdateOptions{DryRun: dryRun, FieldValidation: metav1.FieldValidationStrict}
	}
	finalRead := read
	if example.write.object != nil {
		finalRead.object = &unstructured.Unstructured{}
		finalRead.object.SetGroupVersionKind(example.write.object.GroupVersionKind())
	}
	return []probeRequest{read, write, finalRead}
}

// TestProbeResourceWrite checks which API errors stop the probe and which enter its report.
func TestProbeResourceWrite(t *testing.T) {
	missing, stored := missingRuntime(), probeReply{object: storedRuntime()}
	wrappedMissing := probeReply{err: fmt.Errorf("lookup: %w", missing.err)}
	createCalls := []hookCall{{"/mutate", "CREATE", true}, {"/validate", "CREATE", true}}
	updateCalls := []hookCall{{"/validate", "UPDATE", true}}
	refused := apierrors.NewForbidden(schema.GroupResource{Group: "ome.io", Resource: "servingruntimes"}, "runtime", errors.New("admission webhook denied the request"))
	failed := apierrors.NewInternalError(errors.New("storage unavailable"))
	invalidVersion := apierrors.NewBadRequest("metadata.resourceVersion must be a string")
	replyObject := lockInferenceService("team-b", "response")
	examples := []probeExample{
		{name: "admitted create records both webhooks in order", before: wrappedMissing, write: probeReply{calls: createCalls}, after: wrappedMissing,
			webhookExpected: true, wantMethod: "create", wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: createCalls}},
		{name: "create sends a numeric version to the server for validation", submittedVersion: int64(7), before: missing,
			write: probeReply{err: invalidVersion}, after: missing, wantMethod: "create", wantResult: result{Error: invalidVersion.Error(), Unchanged: true}},
		{name: "refused create records the refusal and still reads storage", before: missing, write: probeReply{calls: createCalls, err: refused}, after: missing,
			webhookExpected: true, wantMethod: "create", wantResult: result{Error: refused.Error(), Unchanged: true, HookCalls: createCalls}},
		{name: "update sends the stored version and reports the submitted identity", before: stored, write: probeReply{calls: updateCalls, object: replyObject}, after: stored,
			webhookExpected: true, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: updateCalls}},
		{name: "server error during update enters the report", before: stored, write: probeReply{err: failed}, after: stored,
			submittedVersion: "3", wantMethod: "update", wantResult: result{Error: failed.Error(), Unchanged: true}},
		{name: "create timeout enters the report even when the final read times out", before: missing,
			write: probeReply{err: context.DeadlineExceeded}, after: probeReply{err: context.DeadlineExceeded},
			wantMethod: "create", wantResult: result{Error: context.DeadlineExceeded.Error()}},
		{name: "server error on the first read stops before the write", before: probeReply{err: failed}, wantError: failed},
		{name: "timeout on the first read returns the deadline error", before: probeReply{err: context.DeadlineExceeded}, wantError: context.DeadlineExceeded},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestProbeResourceStoredObject checks the difference between an accepted write and a passing dry run.
func TestProbeResourceStoredObject(t *testing.T) {
	stored, missing := probeReply{object: storedRuntime()}, missingRuntime()
	newVersion, newSpec := storedRuntime(), storedRuntime()
	newVersion.SetResourceVersion("8")
	newSpec.Object["spec"] = map[string]any{"value": "changed"}
	failedRead := probeReply{object: storedRuntime(), err: errors.New("read failed")}
	examples := []probeExample{
		{name: "created object appeared in storage", before: missing, after: stored, wantMethod: "create", wantResult: result{Allowed: true}},
		{name: "final create lookup failed", before: missing, after: failedRead, wantMethod: "create", wantResult: result{Allowed: true}},
		{name: "updated object disappeared", before: stored, after: missing, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "stored spec changed at the same version", before: stored, after: probeReply{object: newSpec}, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "only the stored version changed", before: stored, after: probeReply{object: newVersion}, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
		{name: "final update lookup failed despite matching content", before: stored, after: failedRead, submittedVersion: "3", wantMethod: "update", wantResult: result{Allowed: true}},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestProbeResourceWebhookCalls checks which calls belong to the write and whether the row passes.
func TestProbeResourceWebhookCalls(t *testing.T) {
	missing := missingRuntime()
	dry := hookCall{"/validate", "CREATE", true}
	live := hookCall{"/mutate", "CREATE", false}
	other := hookCall{"/another-resource", "UPDATE", true}
	readWithCall := probeReply{err: missing.err, calls: []hookCall{other}}
	examples := []probeExample{
		{name: "no webhook was expected or called", before: missing, after: missing, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true}},
		{name: "calls during the reads leave an empty list for the write", before: readWithCall, after: readWithCall, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: []hookCall{}}},
		{name: "expected webhook was missing", before: missing, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true}},
		{name: "unexpected webhook was called", before: missing, write: probeReply{calls: []hookCall{dry}}, after: missing, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{dry}}},
		{name: "a dry run for another operation counts when seen during the write", before: missing, write: probeReply{calls: []hookCall{other}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Passed: true, Unchanged: true, HookCalls: []hookCall{other}}},
		{name: "first webhook was not dry run", before: missing, write: probeReply{calls: []hookCall{live, dry}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{live, dry}}},
		{name: "last webhook was not dry run", before: missing, write: probeReply{calls: []hookCall{dry, live}}, after: missing, webhookExpected: true, wantMethod: "create",
			wantResult: result{Allowed: true, Unchanged: true, HookCalls: []hookCall{dry, live}}},
	}
	for _, example := range examples {
		t.Run(example.name, example.check)
	}
}

// TestResourceProbeSkipsUnsupportedDocument checks that an unsupported kind makes no request or report row.
func TestResourceProbeSkipsUnsupportedDocument(t *testing.T) {
	root := lockAuthoredRoot(t, `{"cluster":"member-a"}`, lockPod("team-a", "example"))
	server := &probeClient{context: t.Context(), calls: &trace{}}
	rows, err := validateAuthored(t.Context(), server, server.calls, root, "")
	require.NoError(t, err)
	require.Nil(t, rows)
	require.Empty(t, server.requests)
}
