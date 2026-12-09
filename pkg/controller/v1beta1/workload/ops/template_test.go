package ops

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestRebuildKeepsRequiredPlacementForTheWholeGang(t *testing.T) {
	for _, fixture := range []struct {
		name               string
		workerRequiresNode bool
		fixed              string
	}{
		{"leader node affinity", false, "hostname"},
		{"worker node affinity", true, "hostname"},
		{"worker node name field", true, "field"},
		{"worker node selector", true, "selector"},
		{"leader assigned node", false, "direct"},
	} {
		t.Run(fixture.name, func(t *testing.T) {
			checkGangPlacementDuringMove(t, fixture.workerRequiresNode, fixture.fixed)
		})
	}
}

// A rebuild applies moves in order and protects each member's last eligible node, if it has one.
func TestRebuildExclusionsForMembers(t *testing.T) {
	type exclusions = []workload.NodeExclusion
	moveA := workload.NodeExclusion{Node: "node-a", EveryRevision: true}
	moveB := workload.NodeExclusion{Node: "node-b", EveryRevision: true}
	revision := query.RevisionFromName("engine-v1")
	current := workload.NodeExclusion{Node: "host-b", Revision: revision.Name()}
	other := workload.NodeExclusion{Node: "host-b", Revision: "engine-v2"}
	nodeA := &corev1.PodSpec{NodeName: moveA.Node}
	nodeB := &corev1.PodSpec{NodeName: moveB.Node}
	worker := workload.RunnerPlan{Name: workload.RunnerWorker, Size: 1}
	leader := workload.RunnerPlan{Name: workload.RunnerLeader, Size: 1}
	hosts := podWithRequiredTerms(corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
		Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a", "host-b"},
	}}})
	large := corev1.NodeSelectorRequirement{Key: "size", Operator: corev1.NodeSelectorOpIn, Values: []string{"large"}}
	unmatched := podWithRequiredTerms(namedWorkerPlacement(moveA.Node, large), namedWorkerPlacement(moveB.Node, large))
	nodes := fixture.FakeClient(t,
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "node-a"}}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: "host-b"}}})
	for _, testCase := range []struct {
		name           string
		leader, worker *corev1.PodSpec
		runner         workload.RunnerPlan
		input, want    exclusions
		original       bool
	}{
		{"no exclusions", nil, nil, leader, nil, nil, true},
		{"empty exclusions", nil, nil, leader, exclusions{}, exclusions{}, true},
		{"revision exclusions retain the plan slice", hosts, hosts, worker, exclusions{current, other}, exclusions{current, other}, true},
		{"the leader alone requires its node", nodeA, nil, leader, exclusions{moveA, moveB}, exclusions{moveB}, false},
		{"the leader and worker require different nodes", nodeA, nodeB, worker, exclusions{moveA, moveB}, exclusions{}, false},
		{"a missing worker template adds no choices", nodeA, nil, worker, exclusions{moveA, moveB}, exclusions{moveB}, false},
		{"a missing leader still allows a worker rule", nil, nodeB, worker, exclusions{moveA, moveB}, exclusions{moveA}, false},
		{"missing templates keep the exclusions", nil, nil, worker, exclusions{current, moveA}, exclusions{current, moveA}, false},
		{"a leader runner ignores the worker template", nodeA, nodeB, leader, exclusions{moveB}, exclusions{moveB}, false},
		{"two workers require their node", nil, podWithRequiredTerms(namedWorkerPlacement(moveB.Node)),
			workload.RunnerPlan{Name: workload.RunnerWorker, Size: 2}, exclusions{moveB}, exclusions{}, false},
		{"zero workers need no node", nil, nodeB, workload.RunnerPlan{Name: workload.RunnerWorker}, exclusions{moveB}, exclusions{moveB}, false},
		{"the first move leaves the second node available", hosts, nil, leader, exclusions{moveA, moveB}, exclusions{moveA}, false},
		{"reversing the requests leaves the first node available", hosts, nil, leader, exclusions{moveB, moveA}, exclusions{moveB}, false},
		{"a worker keeps its node available to the leader too", hosts, nodeA, worker, exclusions{moveA, moveB}, exclusions{moveB}, false},
		{"the next move uses the worker's remaining choices", &corev1.PodSpec{NodeName: "node-c"}, hosts, worker, exclusions{moveA, moveB}, exclusions{moveA}, false},
		{"a relocation on this revision restricts hostnames", hosts, nil, leader, exclusions{moveA, current}, exclusions{current}, false},
		{"a worker whose nodes lack a required label allows the move", nil, unmatched, worker, exclusions{moveB}, exclusions{moveB}, false},
		{"another revision leaves both hosts available", hosts, nil, leader, exclusions{moveA, other}, exclusions{moveA, other}, false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			input := slices.Clone(testCase.input)
			template := podTemplate{podSpec: testCase.leader, workerPodSpec: testCase.worker, revision: revision}
			plan := workload.InstancePlan{Runners: []workload.RunnerPlan{testCase.runner}, ExcludedNodes: input}
			got, err := template.rebuildExclusions(t.Context(), nodes, plan)
			if err != nil || (got == nil) != (testCase.want == nil) || !slices.Equal(got, testCase.want) {
				t.Fatalf("got exclusions %#v and error %v, want %#v", got, err, testCase.want)
			}
			if !slices.Equal(input, testCase.input) {
				t.Fatalf("rebuild changed the plan from %v to %v", testCase.input, input)
			}
			if len(got) > 0 && (&got[0] == &input[0]) != testCase.original {
				t.Fatalf("expected the result to share the plan slice: %t", testCase.original)
			}
		})
	}
}

// Rebuilds read leader placement before worker placement and return the first node read error.
func TestRebuildExclusionNodeReads(t *testing.T) {
	template := podTemplate{
		podSpec:       &corev1.PodSpec{NodeSelector: map[string]string{corev1.LabelHostname: "host-a"}},
		workerPodSpec: &corev1.PodSpec{NodeSelector: map[string]string{corev1.LabelHostname: "host-b"}},
	}
	for _, testCase := range []struct {
		name, refuse string
		move         bool
		reads        []string
	}{
		{"a revision exclusion needs no node read", "host-a", false, nil},
		{"the leader read fails", "host-a", true, []string{"host-a"}},
		{"the worker read fails", "host-b", true, []string{"host-a", "host-b"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			var reads []string
			refusal := errors.New("node list unavailable")
			nodes := fixture.FakeClientWithInterceptors(t, interceptor.Funcs{
				List: func(requestContext context.Context, reader client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
					selector := (&client.ListOptions{}).ApplyOptions(options).LabelSelector
					host, _ := selector.RequiresExactMatch(corev1.LabelHostname)
					reads = append(reads, host)
					if host == testCase.refuse {
						return refusal
					}
					return reader.List(requestContext, list, options...)
				},
			})
			plan := workload.InstancePlan{
				Runners:       []workload.RunnerPlan{{Name: workload.RunnerLeader, Size: 1}, {Name: workload.RunnerWorker, Size: 1}},
				ExcludedNodes: []workload.NodeExclusion{{Node: "node-a", EveryRevision: testCase.move}},
			}
			got, err := template.rebuildExclusions(t.Context(), nodes, plan)
			if !slices.Equal(reads, testCase.reads) {
				t.Fatalf("read hostnames %v, want %v", reads, testCase.reads)
			}
			if testCase.move && (got != nil || !errors.Is(err, refusal) || err.Error() != "list nodes with the required hostnames: node list unavailable") {
				t.Fatalf("got exclusions %v and error %v, want the hostname read error", got, err)
			}
			if !testCase.move && (err != nil || !slices.Equal(got, plan.ExcludedNodes)) {
				t.Fatalf("got exclusions %v and error %v, want %v", got, err, plan.ExcludedNodes)
			}
		})
	}
}

func checkGangPlacementDuringMove(t *testing.T, workerRequiresNode bool, fixed string) {
	t.Helper()
	plan, inst, runners := multiPodPlan(1)
	input := templateTestInput()
	input.OwnerObject, input.OwnerGVK = basicISVC(), testISVCGVK
	spec := input.DesiredSpec.PodSpec
	if workerRequiresNode {
		spec = input.DesiredSpec.WorkerPodSpec
	}
	requireTemplateNode(spec, fixed)
	rev := query.RevisionFromName("example-engine-11111111")
	tmpl := desiredTemplate(input, plan, rev)
	inst.ExcludedNodes = []workload.NodeExclusion{
		{Node: "node-b", Revision: rev.Name()},
		{Node: "node-c", EveryRevision: true},
		{Node: "node-a", EveryRevision: true},
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "node-a"}}}
	deps := workload.Deps{Client: fixture.FakeClient(t, node)}
	set, err := newPodSetCreate(t.Context(), deps, input, plan, inst, inst.Index, nil, tmpl)
	if err != nil {
		t.Fatal(err)
	}
	for _, runner := range runners {
		pod, err := set.render(t.Context(), podTarget{Runner: runner}, nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		for name, want := range map[string]bool{"node-a": true, "node-b": false, "node-c": false} {
			node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{corev1.LabelHostname: name}}}
			match, err := nodeaffinity.GetRequiredNodeAffinity(pod).Match(node)
			if err != nil || match != want {
				t.Errorf("%s on %s: scheduler match=%v, want %v, error=%v", runner.Name, name, match, want, err)
			}
		}
	}
	if !WouldOverlayConflictWithNodeAffinity(spec, &workload.MigrationOverlay{FromNode: "node-a"}) {
		t.Error("the dedicated move must refuse the same placement conflict")
	}
}

func requireTemplateNode(spec *corev1.PodSpec, fixed string) {
	req := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"}}
	term := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{req}}
	switch fixed {
	case "direct":
		spec.NodeName = "node-a"
		return
	case "selector":
		spec.NodeSelector = map[string]string{corev1.LabelHostname: "node-a"}
		return
	case "field":
		req.Key = metav1.ObjectNameField
		term = corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{req}}
	}
	spec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{term}},
	}}
}

func templateTestInput() workload.ReconcileInput {
	return workload.ReconcileInput{
		Key: workload.Key{Namespace: "prod", OwnerName: "llama-70b", Component: workload.ComponentEngine},
		DesiredSpec: workload.WorkloadDesiredSpec{
			PodSpec:       &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v2"}}},
			WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime-worker:v2"}}},
			PodTemplateObjectMeta: &metav1.ObjectMeta{
				Labels:      map[string]string{"tier": "v2", "release": "v2", "kueue.x-k8s.io/queue-name": "team-a"},
				Annotations: map[string]string{"owner.example.com/team": "team-a", "note": "v2", "example.com/build": "v2"},
			},
			PairingProtocol: "proto-v2",
		},
	}
}

// templateTestTarget is the roll target minted from templateTestInput's
// template: its recorded metadata is the hashed subset of the current
// template's, without the queue label and the inherited annotation.
func templateTestTarget(t *testing.T) *appsv1.ControllerRevision {
	t.Helper()
	return storedPayloadRevision(t, "llama-70b-engine-0000v2", revision.DataPayload{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v2"}}},
		PodMeta: &metav1.ObjectMeta{
			Labels:      map[string]string{"tier": "v2", "release": "v2"},
			Annotations: map[string]string{"note": "v2", "example.com/build": "v2"},
		},
	})
}

func storedPayloadRevision(t *testing.T, name string, payload revision.DataPayload) *appsv1.ControllerRevision {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "prod"},
		Data:       runtime.RawExtension{Raw: raw},
	}
}

// The desired template is the roll target's and is paired with whatever
// revision the caller stamps for it, including no revision at all.
func TestDesiredTemplate_PairsTheCurrentTemplateWithTheGivenRevision(t *testing.T) {
	input := templateTestInput()
	plan := workload.ComponentPlan{PairingProtocol: input.DesiredSpec.PairingProtocol}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000v2"}}

	got := desiredTemplate(input, plan, query.RevisionOf(target))
	if got.revision.Name() != target.Name || got.podSpec != input.DesiredSpec.PodSpec ||
		got.workerPodSpec != input.DesiredSpec.WorkerPodSpec || got.meta != input.DesiredSpec.PodTemplateObjectMeta ||
		got.pairingProtocol != "proto-v2" {
		t.Fatalf("desiredTemplate = %+v, want the current template paired with %s", got, target.Name)
	}
	if unstamped := desiredTemplate(input, plan, query.RevisionID{}); !unstamped.revision.IsZero() || unstamped.podSpec != input.DesiredSpec.PodSpec {
		t.Fatalf("an unstamped desired template must carry no revision: %+v", unstamped)
	}
}

// A stored revision renders exactly what its ControllerRevision records:
// its leader and worker templates, its pairing protocol, and its labels
// and annotations. A key the roll target hashes is a revision's: it takes
// the stored revision's value, and a key the stored revision does not
// record is absent even though the current template carries it — a newer
// revision added it. The queue label and the inherited annotation, which
// no revision hashes, keep following the current template.
//
// Cells: instance/Restart/Drain/spec.revision/before
func TestStoredTemplate_RendersTheRevisionItNames(t *testing.T) {
	input := templateTestInput()
	stored := storedPayloadRevision(t, "llama-70b-engine-0000v1", revision.DataPayload{
		PodSpec:         &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}},
		WorkerPodSpec:   &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime-worker:v1"}}},
		PodMeta:         &metav1.ObjectMeta{Labels: map[string]string{"tier": "v1", "cohort": "stable"}, Annotations: map[string]string{"note": "v1"}},
		PairingProtocol: ptr.To("proto-v1"),
	})
	c := fixture.FakeClient(t, stored)

	got, found, err := storedTemplate(context.Background(), c, input, templateTestTarget(t), stored.Name)
	if err != nil || !found {
		t.Fatalf("storedTemplate: found=%v err=%v", found, err)
	}
	if got.revision.Name() != stored.Name || got.revision.Hash() != "0000v1" {
		t.Fatalf("revision = %+v, want %s", got.revision, stored.Name)
	}
	if got.podSpec.Containers[0].Image != "registry.example.com/runtime:v1" ||
		got.workerPodSpec.Containers[0].Image != "registry.example.com/runtime-worker:v1" {
		t.Fatalf("templates = %s / %s, want the stored revision's", got.podSpec.Containers[0].Image, got.workerPodSpec.Containers[0].Image)
	}
	if got.pairingProtocol != "proto-v1" {
		t.Fatalf("pairing protocol = %q, want the stored revision's", got.pairingProtocol)
	}
	wantLabels := map[string]string{"tier": "v1", "cohort": "stable", "kueue.x-k8s.io/queue-name": "team-a"}
	wantAnnotations := map[string]string{"note": "v1", "owner.example.com/team": "team-a"}
	if !mapsEqual(got.meta.Labels, wantLabels) || !mapsEqual(got.meta.Annotations, wantAnnotations) {
		t.Fatalf("meta = %+v, want labels %v and annotations %v", got.meta, wantLabels, wantAnnotations)
	}
	if input.DesiredSpec.PodTemplateObjectMeta.Labels["tier"] != "v2" || len(input.DesiredSpec.PodTemplateObjectMeta.Labels) != 3 {
		t.Fatalf("the current template's metadata was mutated by the overlay: %+v", input.DesiredSpec.PodTemplateObjectMeta)
	}
}

// A stored revision minted before the template carried any metadata
// renders none of the keys the roll target hashes, and still carries the
// keys no revision hashes. Rendering the target's annotation under the
// stored revision's label would route and drain one revision while
// running another's template.
//
// Cells: instance/Migrate/CreateSurge/spec.revision/before, instance/Restart/Drain/spec.revision/before
func TestStoredTemplate_RevisionWithoutMetadataRendersNoneOfTheTargets(t *testing.T) {
	input := templateTestInput()
	stored := storedPayloadRevision(t, "llama-70b-engine-0000v1", revision.DataPayload{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}},
	})
	c := fixture.FakeClient(t, stored)

	got, found, err := storedTemplate(context.Background(), c, input, templateTestTarget(t), stored.Name)
	if err != nil || !found {
		t.Fatalf("storedTemplate: found=%v err=%v", found, err)
	}
	wantLabels := map[string]string{"kueue.x-k8s.io/queue-name": "team-a"}
	wantAnnotations := map[string]string{"owner.example.com/team": "team-a"}
	if !mapsEqual(got.meta.Labels, wantLabels) || !mapsEqual(got.meta.Annotations, wantAnnotations) {
		t.Fatalf("meta = %+v, want only the unhashed keys: labels %v and annotations %v", got.meta, wantLabels, wantAnnotations)
	}
}

// Without a roll target in hand the renderer cannot tell a key a newer
// revision added from a key no revision hashes, so every key of the
// current template the stored revision does not record follows the
// current template. A target that records no metadata means the current
// template hashes none, with the same result.
func TestStoredTemplate_WithoutATargetEveryUnrecordedKeyFollowsTheTemplate(t *testing.T) {
	input := templateTestInput()
	stored := storedPayloadRevision(t, "llama-70b-engine-0000v1", revision.DataPayload{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}},
		PodMeta: &metav1.ObjectMeta{Labels: map[string]string{"tier": "v1"}, Annotations: map[string]string{"note": "v1"}},
	})
	c := fixture.FakeClient(t, stored)
	targets := map[string]*appsv1.ControllerRevision{
		"no target":               nil,
		"target without metadata": storedPayloadRevision(t, "llama-70b-engine-0000bare", revision.DataPayload{PodSpec: input.DesiredSpec.PodSpec}),
	}
	wantLabels := map[string]string{"tier": "v1", "release": "v2", "kueue.x-k8s.io/queue-name": "team-a"}
	wantAnnotations := map[string]string{"note": "v1", "example.com/build": "v2", "owner.example.com/team": "team-a"}
	for name, target := range targets {
		got, found, err := storedTemplate(context.Background(), c, input, target, stored.Name)
		if err != nil || !found {
			t.Fatalf("%s: storedTemplate: found=%v err=%v", name, found, err)
		}
		if !mapsEqual(got.meta.Labels, wantLabels) || !mapsEqual(got.meta.Annotations, wantAnnotations) {
			t.Fatalf("%s: meta = %+v, want labels %v and annotations %v", name, got.meta, wantLabels, wantAnnotations)
		}
	}
}

// A pin that is the roll target reads back the current template without a
// read; any other pin reads its stored revision.
func TestPinnedTemplate_ReadsOnlyWhenThePinIsNotTheTarget(t *testing.T) {
	input := templateTestInput()
	plan := workload.ComponentPlan{PairingProtocol: input.DesiredSpec.PairingProtocol}
	target := &appsv1.ControllerRevision{ObjectMeta: metav1.ObjectMeta{Name: "llama-70b-engine-0000v2"}}
	stored := storedPayloadRevision(t, "llama-70b-engine-0000v1", revision.DataPayload{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Image: "registry.example.com/runtime:v1"}}},
	})
	c := fixture.FakeClient(t, stored)

	onTarget, found, err := pinnedTemplate(context.Background(), c, input, plan, target, target.Name)
	if err != nil || !found || onTarget.podSpec != input.DesiredSpec.PodSpec || onTarget.revision.Name() != target.Name {
		t.Fatalf("pin on the target: found=%v err=%v template=%+v", found, err, onTarget)
	}
	pinned, found, err := pinnedTemplate(context.Background(), c, input, plan, target, stored.Name)
	if err != nil || !found || pinned.podSpec.Containers[0].Image != "registry.example.com/runtime:v1" || pinned.revision.Name() != stored.Name {
		t.Fatalf("pin off the target: found=%v err=%v template=%+v", found, err, pinned)
	}
	if pinned.pairingProtocol != "" {
		t.Fatalf("a stored revision minted without a protocol renders none, got %q", pinned.pairingProtocol)
	}
}

// A revision with no ControllerRevision left is reported as not found,
// never substituted by the current template; one whose payload records no
// pod template is an error.
func TestStoredTemplate_GoneOrEmptyRevisionIsNotTheCurrentTemplate(t *testing.T) {
	input := templateTestInput()
	empty := storedPayloadRevision(t, "llama-70b-engine-0000empty", revision.DataPayload{})
	c := fixture.FakeClient(t, empty)

	if got, found, err := storedTemplate(context.Background(), c, input, nil, "llama-70b-engine-0000gone"); err != nil || found || got.podSpec != nil {
		t.Fatalf("gone revision: found=%v err=%v template=%+v, want not found and no template", found, err, got)
	}
	if _, found, err := storedTemplate(context.Background(), c, input, nil, empty.Name); err == nil || found {
		t.Fatalf("a revision recording no pod template must be an error, got found=%v err=%v", found, err)
	}
}

func mapsEqual(a, b map[string]string) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if b[k] != v {
			return false
		}
	}
	return true
}
