package ops

import (
	"context"
	"errors"
	"reflect"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/component-helpers/scheduling/corev1/nodeaffinity"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestInvalidMovePlacementReachesPodAdmission(t *testing.T) {
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "worker-host"}}}
	for _, spec := range []*corev1.PodSpec{
		{NodeSelector: map[string]string{corev1.LabelHostname: "invalid/name"}},
		{NodeSelector: node.Labels, Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
			RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "example.com/size", Operator: corev1.NodeSelectorOpGt, Values: []string{"large"}}},
			}}},
		}}},
	} {
		choices, err := allowedMoveNodes(t.Context(), fixture.FakeClient(t, node), spec, nil)
		if err != nil || choices != nil {
			t.Fatalf("invalid placement gave choices %v and error %v", choices, err)
		}
	}
}

func TestRebuildRetriesAnUnreadableRequiredHostnameBeforeCreatingPods(t *testing.T) {
	refused := errors.New("node list is unavailable")
	c := fixture.FakeClientWithInterceptors(t, interceptor.Funcs{
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*corev1.NodeList); ok {
				return refused
			}
			return c.List(ctx, list, opts...)
		},
	})
	plan, inst, _ := multiPodPlan(1)
	input := templateTestInput()
	input.OwnerObject, input.OwnerGVK = basicISVC(), testISVCGVK
	input.DesiredSpec.WorkerPodSpec.NodeSelector = map[string]string{corev1.LabelHostname: "worker-host"}
	inst.ExcludedNodes = []workload.NodeExclusion{{Node: "node-a", EveryRevision: true}}
	tmpl := desiredTemplate(input, plan, query.RevisionFromName("example-engine-11111111"))
	targets := expectedPodNamesForInstance(input, plan, inst)
	n, err := createMissingPods(t.Context(), workload.Deps{Client: c}, input, plan, inst, inst.Index, targets, nil, tmpl)
	if n != 0 || !errors.Is(err, refused) {
		t.Fatalf("create returned %d pods and %v, want zero pods and the node read error", n, err)
	}
	var pods corev1.PodList
	if err := c.List(t.Context(), &pods); err != nil || len(pods.Items) != 0 {
		t.Fatalf("after the refused read, found %d pods and list error %v", len(pods.Items), err)
	}
}

func TestRebuildHonorsTheWorkersHostnameWhenItDiffersFromTheNodeName(t *testing.T) {
	for _, tc := range []struct {
		name, requiredHost, otherHost string
		keepSource                    bool
	}{
		{"only the source has the required hostname", "host-one", "host-two", true},
		{"the other hostname equals the source name", "node-a", "node-a", false},
		{"both nodes have the required hostname", "host-one", "host-one", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "host-one"}}}
			other := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{corev1.LabelHostname: tc.otherHost}}}
			plan, inst, runners := multiPodPlan(1)
			input := templateTestInput()
			input.OwnerObject, input.OwnerGVK = basicISVC(), testISVCGVK
			input.DesiredSpec.WorkerPodSpec.NodeSelector = map[string]string{corev1.LabelHostname: tc.requiredHost}
			inst.ExcludedNodes = []workload.NodeExclusion{{Node: source.Name, EveryRevision: true}}
			deps := workload.Deps{Client: fixture.FakeClient(t, source, other)}
			tmpl := desiredTemplate(input, plan, query.RevisionFromName("example-engine-11111111"))
			set, err := newPodSetCreate(t.Context(), deps, input, plan, inst, inst.Index, nil, tmpl)
			if err != nil {
				t.Fatal(err)
			}
			for _, runner := range runners {
				pod, err := set.render(t.Context(), podTarget{Runner: runner}, nil, nil)
				if err != nil {
					t.Fatal(err)
				}
				checkMovePlacement(t, pod, source.Name, source.Labels[corev1.LabelHostname], tc.keepSource)
				allowed := runner.Name != workload.RunnerWorker || tc.otherHost == tc.requiredHost
				checkMovePlacement(t, pod, other.Name, tc.otherHost, allowed)
			}
		})
	}
}

func TestRebuildKeepsTheOnlyWorkerNodeWhenAnotherHostnameIsAbsent(t *testing.T) {
	hostnames := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{
		Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a", "spare-host"},
	}}}
	fixedNode := hostnames.DeepCopy()
	fixedNode.MatchFields = []corev1.NodeSelectorRequirement{{
		Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{"node-a"},
	}}
	absentNode := fixedNode.DeepCopy()
	absentNode.MatchFields[0].Values = []string{"node-b"}
	absentNode.MatchExpressions[0].Values = []string{"spare-host"}
	onlySourceHost := hostnames.DeepCopy()
	onlySourceHost.MatchExpressions = append(onlySourceHost.MatchExpressions, corev1.NodeSelectorRequirement{
		Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"spare-host"},
	})
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{corev1.LabelHostname: "node-a"}}}
	for _, tc := range []struct {
		name       string
		terms      []corev1.NodeSelectorTerm
		relocated  string
		keepSource bool
	}{
		{"the worker requires the source by name", []corev1.NodeSelectorTerm{*fixedNode}, "", true},
		{"a relocation forbids the absent hostname", []corev1.NodeSelectorTerm{hostnames}, "spare-host", true},
		{"the absent named node requires a forbidden hostname", []corev1.NodeSelectorTerm{*fixedNode, *absentNode}, "spare-host", true},
		{"another hostname rule forbids the absent hostname", []corev1.NodeSelectorTerm{*onlySourceHost}, "", true},
		{"a second named node can return", []corev1.NodeSelectorTerm{*fixedNode, *absentNode}, "", false},
		{"another node can return with the absent hostname", []corev1.NodeSelectorTerm{hostnames}, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := renderWorkerWithMove(t, tc.terms, tc.relocated, node, nil)
			checkMovePlacement(t, pod, "node-a", "node-a", tc.keepSource)
			checkMovePlacement(t, pod, "node-b", "spare-host", !tc.keepSource)
		})
	}
}

func renderWorkerWithMove(t *testing.T, terms []corev1.NodeSelectorTerm, relocated string, node *corev1.Node, selector map[string]string, otherNodes ...client.Object) *corev1.Pod {
	t.Helper()
	plan, inst, runners := multiPodPlan(1)
	input := templateTestInput()
	input.OwnerObject, input.OwnerGVK = basicISVC(), testISVCGVK
	input.DesiredSpec.WorkerPodSpec.NodeSelector = selector
	input.DesiredSpec.WorkerPodSpec.Affinity = &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}
	rev := query.RevisionFromName("example-engine-11111111")
	if relocated != "" {
		inst.ExcludedNodes = append(inst.ExcludedNodes, workload.NodeExclusion{Node: relocated, Revision: rev.Name()})
	}
	inst.ExcludedNodes = append(inst.ExcludedNodes, workload.NodeExclusion{Node: node.Name, EveryRevision: true})
	deps := workload.Deps{Client: fixture.FakeClient(t, append([]client.Object{node}, otherNodes...)...)}
	set, err := newPodSetCreate(t.Context(), deps, input, plan, inst, inst.Index, nil, desiredTemplate(input, plan, rev))
	if err != nil {
		t.Fatal(err)
	}
	pod, err := set.render(t.Context(), podTarget{Runner: runners[1]}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return pod
}

func TestRebuildChecksTheWorkersRulesForAMissingNamedNode(t *testing.T) {
	source := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
		corev1.LabelHostname: "worker-host", corev1.LabelArchStable: "amd64",
	}}}
	nameRule := func(name string, operator corev1.NodeSelectorOperator) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: metav1.ObjectNameField, Operator: operator, Values: []string{name}}
	}
	here := corev1.NodeSelectorTerm{MatchFields: []corev1.NodeSelectorRequirement{nameRule("node-a", corev1.NodeSelectorOpIn)}}
	for _, tc := range []struct {
		name, arch              string
		forbidOther, keepSource bool
	}{
		{"the pod requires a different architecture", "arm64", false, true},
		{"the term forbids its named node", "amd64", true, true},
		{"the other node can meet every requirement", "amd64", false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := corev1.NodeSelectorTerm{
				MatchFields: []corev1.NodeSelectorRequirement{nameRule("node-b", corev1.NodeSelectorOpIn)},
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{tc.arch},
				}},
			}
			if tc.forbidOther {
				other.MatchFields = append(other.MatchFields, nameRule("node-b", corev1.NodeSelectorOpNotIn))
			}
			pod := renderWorkerWithMove(t, []corev1.NodeSelectorTerm{here, other}, "", source, source.Labels)
			affinity := nodeaffinity.GetRequiredNodeAffinity(pod)
			for _, placement := range []struct {
				name, arch string
				want       bool
			}{
				{"node-a", "amd64", tc.keepSource},
				{"node-b", "amd64", !tc.keepSource},
				{"node-b", "arm64", false},
			} {
				node := source.DeepCopy()
				node.Name, node.Labels[corev1.LabelArchStable] = placement.name, placement.arch
				match, err := affinity.Match(node)
				if err != nil || match != placement.want {
					t.Errorf("node %s with architecture %s: scheduler matched=%t, want %t, err=%v", node.Name, placement.arch, match, placement.want, err)
				}
			}
		})
	}
}

func namedWorkerPlacement(name string, rules ...corev1.NodeSelectorRequirement) corev1.NodeSelectorTerm {
	return corev1.NodeSelectorTerm{
		MatchFields: []corev1.NodeSelectorRequirement{{
			Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpIn, Values: []string{name},
		}},
		MatchExpressions: rules,
	}
}

// A required selector admits a node when any one of its terms matches.
func podWithRequiredTerms(terms ...corev1.NodeSelectorTerm) *corev1.PodSpec {
	return &corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: terms},
	}}}
}

// Each possible term must restrict placement before a move can rely on the combined choices.
func TestExplicitNodeChoices(t *testing.T) {
	hostRule := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"host-a", "host-b"}}
	byHost := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{hostRule}}
	anotherHost := byHost.DeepCopy()
	anotherHost.MatchExpressions[0].Values = []string{"host-c"}
	byName := namedWorkerPlacement("node-a")
	severalNames := byName.DeepCopy()
	severalNames.MatchFields[0].Values = []string{"node-a", "node-b"}
	conflictingNames := byName.DeepCopy()
	conflictingNames.MatchFields = append(conflictingNames.MatchFields, corev1.NodeSelectorRequirement{
		Key: metav1.ObjectNameField, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"node-a"},
	})
	byLabel := corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "size", Operator: corev1.NodeSelectorOpExists}}}
	fixedHost := map[string]string{corev1.LabelHostname: "host-a"}
	empty := sets.New[string]()
	for _, testCase := range []struct {
		name         string
		spec         *corev1.PodSpec
		selector     map[string]string
		avoid        sets.Set[string]
		names, hosts sets.Set[string]
	}{
		{"no placement rule", &corev1.PodSpec{}, nil, nil, nil, nil},
		{"a hostname selector alone", &corev1.PodSpec{}, fixedHost, nil, nil, sets.New("host-a")},
		{"affinity without node rules", &corev1.PodSpec{Affinity: &corev1.Affinity{}}, fixedHost, nil, nil, sets.New("host-a")},
		{"node affinity without required terms", &corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{}}}, fixedHost, nil, nil, sets.New("host-a")},
		{"the fixed hostname is excluded", &corev1.PodSpec{}, fixedHost, sets.New("host-a"), nil, nil},
		{"a selector with no terms admits no nodes", podWithRequiredTerms(), fixedHost, nil, empty, empty},
		{"an empty term admits no nodes", podWithRequiredTerms(corev1.NodeSelectorTerm{}), fixedHost, nil, empty, empty},
		{"a field names a node", podWithRequiredTerms(byName), nil, nil, sets.New("node-a"), empty},
		{"one field lists two node names", podWithRequiredTerms(*severalNames), nil, nil, sets.New("node-a", "node-b"), empty},
		{"a label names two hostnames", podWithRequiredTerms(byHost), nil, nil, empty, sets.New("host-a", "host-b")},
		{"two hostname terms combine their choices", podWithRequiredTerms(byHost, *anotherHost), nil, nil, empty, sets.New("host-a", "host-b", "host-c")},
		{"one hostname is excluded", podWithRequiredTerms(byHost), nil, sets.New("host-a"), empty, sets.New("host-b")},
		{"another label leaves placement open", podWithRequiredTerms(byLabel), nil, nil, nil, nil},
		{"an open alternative discards earlier names", podWithRequiredTerms(byName, byLabel), nil, nil, nil, nil},
		{"the selector restricts a term on another label", podWithRequiredTerms(byLabel), fixedHost, nil, empty, sets.New("host-a")},
		{"a name and hostname in one term contribute only the name", podWithRequiredTerms(namedWorkerPlacement("node-a", hostRule)), nil, nil, sets.New("node-a"), empty},
		{"an impossible hostname also rules out the node name", podWithRequiredTerms(namedWorkerPlacement("node-a", hostRule)), nil, sets.New("host-a", "host-b"), empty, empty},
		{"conflicting fields rule out only their term", podWithRequiredTerms(*conflictingNames, byHost), nil, nil, empty, sets.New("host-a", "host-b")},
		{"alternatives combine names and hostnames", podWithRequiredTerms(byName, namedWorkerPlacement("node-b"), byHost), nil, nil, sets.New("node-a", "node-b"), sets.New("host-a", "host-b")},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			testCase.spec.NodeSelector = testCase.selector
			names, hosts := explicitNodeChoices(testCase.spec, testCase.avoid)
			if !reflect.DeepEqual(names, testCase.names) || !reflect.DeepEqual(hosts, testCase.hosts) {
				t.Fatalf("got names %#v and hostnames %#v, want %#v and %#v", names, hosts, testCase.names, testCase.hosts)
			}
		})
	}
}

func TestRebuildChecksTheWorkerArchitectureInEachPlacement(t *testing.T) {
	source := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{
		corev1.LabelHostname: "worker-host", corev1.LabelArchStable: "amd64",
	}}}
	required := corev1.NodeSelectorRequirement{
		Key: corev1.LabelArchStable, Operator: corev1.NodeSelectorOpIn, Values: []string{"amd64"},
	}
	for _, tc := range []struct {
		name       string
		other      []string
		keepSource bool
	}{
		{"the other node requires arm64", []string{"arm64"}, true},
		{"the other node permits amd64", []string{"arm64", "amd64"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			otherArch := required.DeepCopy()
			otherArch.Values = tc.other
			terms := []corev1.NodeSelectorTerm{namedWorkerPlacement("node-a", required), namedWorkerPlacement("node-b", *otherArch, required)}
			pod := renderWorkerWithMove(t, terms, "", source, map[string]string{corev1.LabelHostname: "worker-host"})
			affinity := nodeaffinity.GetRequiredNodeAffinity(pod)
			for _, candidate := range []struct {
				name string
				want bool
			}{{source.Name, tc.keepSource}, {"node-b", !tc.keepSource}} {
				node := source.DeepCopy()
				node.Name = candidate.name
				if matched, err := affinity.Match(node); err != nil || matched != candidate.want {
					t.Errorf("%s: scheduler matched=%t, want %t, err=%v", node.Name, matched, candidate.want, err)
				}
			}
		})
	}
}

func TestMissingWorkerNodeMustAllowItsLabelRequirements(t *testing.T) {
	const key = "example.com/size"
	rule := func(op corev1.NodeSelectorOperator, values ...string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: key, Operator: op, Values: values}
	}
	for _, tc := range []struct {
		name  string
		rules []corev1.NodeSelectorRequirement
		other bool
	}{
		{"the label must exist and be absent", []corev1.NodeSelectorRequirement{rule(corev1.NodeSelectorOpExists), rule(corev1.NodeSelectorOpDoesNotExist)}, false},
		{"the label may be absent", []corev1.NodeSelectorRequirement{rule(corev1.NodeSelectorOpDoesNotExist), rule(corev1.NodeSelectorOpNotIn, "large")}, true},
		{"no integer lies between the bounds", []corev1.NodeSelectorRequirement{rule(corev1.NodeSelectorOpGt, "4"), rule(corev1.NodeSelectorOpLt, "5")}, false},
		{"01 meets the bounds when 1 is forbidden", []corev1.NodeSelectorRequirement{rule(corev1.NodeSelectorOpGt, "0"), rule(corev1.NodeSelectorOpLt, "2"), rule(corev1.NodeSelectorOpNotIn, "1")}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec := &corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
				RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
					namedWorkerPlacement("node-a"), namedWorkerPlacement("node-b", tc.rules...),
				}},
			}}}
			source := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}}
			choices, err := allowedMoveNodes(t.Context(), fixture.FakeClient(t, source), spec, nil)
			if err != nil || !choices.Has(source.Name) || choices.Has("node-b") != tc.other {
				t.Errorf("allowed nodes %v, error %v: want node-a and node-b allowed=%t", choices, err, tc.other)
			}
		})
	}
}

func TestRebuildKeepsAWorkerNodeWhenAnotherSizeRuleCannotMatch(t *testing.T) {
	const size = "example.com/size"
	source := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a", Labels: map[string]string{size: "8"}}}
	other := source.DeepCopy()
	other.Name = "node-b"
	term := func(name string, op corev1.NodeSelectorOperator, value string) corev1.NodeSelectorTerm {
		return namedWorkerPlacement(name, corev1.NodeSelectorRequirement{Key: size, Operator: op, Values: []string{value}})
	}
	for _, tc := range []struct {
		name         string
		alternatives []corev1.NodeSelectorTerm
		selector     map[string]string
		live         []client.Object
		canMove      bool
	}{
		{name: "the missing node has a word for its lower bound", alternatives: []corev1.NodeSelectorTerm{term(other.Name, corev1.NodeSelectorOpGt, "large")}},
		{name: "the fixed size has an out-of-range bound", selector: source.Labels, alternatives: []corev1.NodeSelectorTerm{term(other.Name, corev1.NodeSelectorOpLt, "9223372036854775808")}},
		{name: "the live node has a different size", live: []client.Object{other}, alternatives: []corev1.NodeSelectorTerm{
			term(other.Name, corev1.NodeSelectorOpIn, "16"), term("node-c", corev1.NodeSelectorOpGt, "large"),
		}},
		{name: "the missing node can meet its bound", canMove: true, alternatives: []corev1.NodeSelectorTerm{
			term(other.Name, corev1.NodeSelectorOpGt, "4"), term("node-c", corev1.NodeSelectorOpGt, "large"),
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			terms := append([]corev1.NodeSelectorTerm{namedWorkerPlacement(source.Name)}, tc.alternatives...)
			pod := renderWorkerWithMove(t, terms, "", source, tc.selector, tc.live...)
			affinity := nodeaffinity.GetRequiredNodeAffinity(pod)
			for _, node := range []*corev1.Node{source, other} {
				want := tc.canMove == (node.Name == other.Name)
				if matched, err := affinity.Match(node); matched != want {
					t.Errorf("%s: scheduler matched=%t, want %t, err=%v", node.Name, matched, want, err)
				}
			}
		})
	}
}

func TestMoveChecksTheWorkersLiveNodesBeforeChoosingItsVersion(t *testing.T) {
	cached, _, _ := sourceNodeFixture(t)
	live, _, _ := sourceNodeFixture(t)
	reader := &countingPodReader{Reader: live.Client}
	cached.APIReader = reader
	move := migrationPass{deps: cached, req: &audit.MigrationRequest{FromNode: "node-a"}, gang: true}
	worker := &corev1.PodSpec{NodeSelector: map[string]string{corev1.LabelHostname: "compute-host"}}
	addNode := func(c client.Client, name string) {
		t.Helper()
		node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: worker.NodeSelector}}
		if err := c.Create(t.Context(), node); err != nil {
			t.Fatal(err)
		}
	}
	check := func(wantBlocked bool, wantLists int) {
		t.Helper()
		blocked, err := move.templateRequiresSource(t.Context(), &corev1.PodSpec{}, worker)
		if err != nil || blocked != wantBlocked || reader.lists != wantLists {
			t.Fatalf("retry blocked=%t, live lists=%d, error=%v, want blocked=%t and %d live lists", blocked, reader.lists, err, wantBlocked, wantLists)
		}
	}
	addNode(cached.Client, "node-a")
	addNode(live.Client, "node-a")
	check(true, 0)
	addNode(cached.Client, "node-b")
	check(true, 1)
	addNode(live.Client, "node-b")
	check(false, 2)
}

func TestMoveLeavesTheSourceWhenTwoNodesShareAHostname(t *testing.T) {
	labels := map[string]string{corev1.LabelHostname: "compute-host"}
	pod := &corev1.Pod{Spec: corev1.PodSpec{NodeSelector: labels}}
	applyMigrationOverlay(pod, &workload.MigrationOverlay{FromNode: "node-a"})
	required := nodeaffinity.GetRequiredNodeAffinity(pod)
	for _, name := range []string{"node-a", "node-b"} {
		allowed, err := required.Match(&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}})
		if err != nil || allowed != (name == "node-b") {
			t.Fatalf("the move must leave node-a and allow node-b, got %s allowed=%t, error=%v", name, allowed, err)
		}
	}
}
