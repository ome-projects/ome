package input

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

func TestExecutionModelsSingleExcludedNodeForCompleteGang(t *testing.T) {
	objects, source := validGangSourceObjects()
	for _, object := range objects {
		if node, ok := object.(*corev1.Node); ok {
			node.Labels[corev1.LabelHostname] = node.Name
		}
	}
	snap := captureSourceFixture(t, objects)
	before, _ := json.Marshal(snap)
	r, err := BuildExecutionRequest(snap, source, testProfiles(true), "execution", []string{"target-a"}, captureTime, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(r.ExcludedNodes, []string{"source-a"}) || len(r.ReplacementPods) != 2 || len(r.SourcePods) != 2 || !r.RequireGang {
		t.Fatalf("execution must model one v1 from_node for the whole gang: %+v", r)
	}
	for _, pod := range r.ReplacementPods {
		na := pod.Spec.Affinity.NodeAffinity
		for _, term := range na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
			last := term.MatchExpressions[len(term.MatchExpressions)-1]
			if last.Key != corev1.LabelHostname || last.Operator != corev1.NodeSelectorOpNotIn || !reflect.DeepEqual(last.Values, []string{"source-a"}) {
				t.Fatalf("missing public migration exclusion: %+v", term)
			}
		}
		pref := na.PreferredDuringSchedulingIgnoredDuringExecution
		if len(pref) != 1 || pref[0].Weight != 50 || pref[0].Preference.MatchExpressions[0].Key != corev1.LabelHostname ||
			pref[0].Preference.MatchExpressions[0].Operator != corev1.NodeSelectorOpIn || !reflect.DeepEqual(pref[0].Preference.MatchExpressions[0].Values, []string{"target-a"}) {
			t.Fatalf("hints must be soft runtime-equivalent preference: %+v", pref)
		}
	}
	after, _ := json.Marshal(snap)
	if string(before) != string(after) {
		t.Fatal("execution input mutated capture")
	}
}

func TestExecutionRejectsHostnameMismatchAndInvalidHints(t *testing.T) {
	objects, source := validSingleSourceObjects()
	snap := captureSourceFixture(t, objects)
	if _, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute); err == nil {
		t.Fatal("hostname/name mismatch must not silently strengthen the simulated exclusion")
	}
	for _, object := range objects {
		if node, ok := object.(*corev1.Node); ok {
			node.Labels[corev1.LabelHostname] = node.Name
		}
	}
	snap = captureSourceFixture(t, objects)
	for _, hints := range [][]string{{"BAD NAME"}, {"source-a"}, {"target-a", "target-a"}} {
		if _, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", hints, captureTime, time.Minute); err == nil {
			t.Fatalf("unsafe hints accepted: %v", hints)
		}
	}
}

func TestExecutionOverlayPreservesRequiredORTerms(t *testing.T) {
	pod := corev1.Pod{Spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}}},
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"b"}}}},
		}},
	}}}}
	applyExecutionOverlay(&pod, "source", []string{"target"})
	applyExecutionOverlay(&pod, "source", []string{"target"})
	na := pod.Spec.Affinity.NodeAffinity
	if len(na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms) != 2 || len(na.PreferredDuringSchedulingIgnoredDuringExecution) != 1 {
		t.Fatal("overlay duplicated constraints or changed OR shape")
	}
	for _, term := range na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		if len(term.MatchExpressions) != 2 || term.MatchExpressions[0].Key != "zone" || term.MatchExpressions[1].Values[0] != "source" {
			t.Fatalf("OR branch can bypass exclusion or lost original selector: %+v", term)
		}
	}
}

// TestExecutionSourcePodsAcceptOnlyInlineCSIVolumes checks a move onto a new TPU
// slice accepts source Pods with a CSI inline volume, which binds no
// PersistentVolume, but not PersistentVolumeClaims or generic ephemeral
// volumes, and that a simulated move still rejects all three.
func TestExecutionSourcePodsAcceptOnlyInlineCSIVolumes(t *testing.T) {
	withVolume := func(volume corev1.Volume) (*Snapshot, Source) {
		objects, source := validSingleSourceObjects()
		for _, object := range objects {
			switch o := object.(type) {
			case *corev1.Node:
				o.Labels[corev1.LabelHostname] = o.Name
			case *corev1.Pod:
				o.Spec.Volumes = append(o.Spec.Volumes, volume)
			}
		}
		return captureSourceFixture(t, objects), source
	}
	csi := corev1.Volume{Name: "bucket", VolumeSource: corev1.VolumeSource{CSI: &corev1.CSIVolumeSource{Driver: "gcsfuse.csi.storage.gke.io"}}}
	snap, source := withVolume(csi)
	if pods, err := ExecutionSourcePods(snap, source, captureTime, time.Minute); err != nil || len(pods) == 0 {
		t.Fatalf("a TPU slice move must accept a CSI inline volume: %v", err)
	}
	if _, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute); err == nil {
		t.Fatal("a simulated move must still reject a CSI inline volume")
	}
	for name, volume := range map[string]corev1.Volume{
		"claim":     {Name: "data", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}},
		"ephemeral": {Name: "scratch", VolumeSource: corev1.VolumeSource{Ephemeral: &corev1.EphemeralVolumeSource{}}},
	} {
		snap, source := withVolume(volume)
		if _, err := ExecutionSourcePods(snap, source, captureTime, time.Minute); err == nil {
			t.Fatalf("a TPU slice move must reject a %s volume, which may pin placement", name)
		}
	}
}

// moveRules returns the node affinity OME renders on a Pod that a move created:
// the template's required terms each gain a hostname and a node-name exclusion
// of the old node, and the hinted nodes become a weight-50 preference.
func moveRules(template *corev1.NodeAffinity, oldNode string, hints []string) *corev1.NodeAffinity {
	out := template.DeepCopy()
	if out == nil {
		out = &corev1.NodeAffinity{}
	}
	hostname := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{oldNode}}
	name := corev1.NodeSelectorRequirement{Key: "metadata.name", Operator: corev1.NodeSelectorOpNotIn, Values: []string{oldNode}}
	if out.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		out.RequiredDuringSchedulingIgnoredDuringExecution = &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{}}}
	}
	for i := range out.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
		term := &out.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		term.MatchExpressions = append(term.MatchExpressions, hostname)
		term.MatchFields = append(term.MatchFields, name)
	}
	if len(hints) != 0 {
		out.PreferredDuringSchedulingIgnoredDuringExecution = append(out.PreferredDuringSchedulingIgnoredDuringExecution, corev1.PreferredSchedulingTerm{
			Weight: 50, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: hints}}},
		})
	}
	return out
}

// movedSource returns a single-Pod source whose runner template has the given
// node affinity and whose live Pod has the given one.
func movedSource(t *testing.T, template, live *corev1.NodeAffinity) (*Snapshot, Source) {
	t.Helper()
	objects, source := validSingleSourceObjects()
	for _, object := range objects {
		switch o := object.(type) {
		case *corev1.Node:
			o.Labels[corev1.LabelHostname] = o.Name
		case *corev1.Pod:
			o.Spec.Affinity = &corev1.Affinity{NodeAffinity: live.DeepCopy()}
		}
	}
	if template != nil {
		sourceIR(objects).Spec.Runners[0].Template.Spec.Affinity = &corev1.Affinity{NodeAffinity: template.DeepCopy()}
	}
	return captureSourceFixture(t, objects), source
}

// TestExecutionAcceptsSourceCreatedByEarlierMove checks that a Pod an earlier
// move created can move again: its old move's rules are not part of the stable
// template, and the replacement is modeled from the template plus this move's
// rules only.
func TestExecutionAcceptsSourceCreatedByEarlierMove(t *testing.T) {
	zone := &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
		{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a", "zone-b"}}}},
		{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "accelerator", Operator: corev1.NodeSelectorOpExists}}},
	}}}
	for name, template := range map[string]*corev1.NodeAffinity{"no template affinity": nil, "template OR terms": zone} {
		t.Run(name, func(t *testing.T) {
			snap, source := movedSource(t, template, moveRules(template, "old-node", []string{"old-hint"}))
			if pods, err := ExecutionSourcePods(snap, source, captureTime, time.Minute); err != nil || len(pods) != 1 {
				t.Fatalf("a TPU slice move must accept a Pod an earlier move created: %v", err)
			}
			r, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", []string{"target-a"}, captureTime, time.Minute)
			if err != nil {
				t.Fatalf("a simulated move must accept a Pod an earlier move created: %v", err)
			}
			// The old move's rules go: OME renders its exclusion as a
			// hostname and node-name pair, which no recorded relocation is.
			want := moveRules(template, "source-a", []string{"target-a"})
			for i := range want.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms {
				want.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i].MatchFields = nil
			}
			for _, pod := range r.ReplacementPods {
				if got := pod.Spec.Affinity.NodeAffinity; !reflect.DeepEqual(got, want) {
					t.Fatalf("replacement must carry the template and this move's rules only:\n got %+v\nwant %+v", got, want)
				}
			}
		})
	}
}

// TestExecutionReplacementKeepsRecordedRelocations checks that a source's
// one-node hostname exclusions that its template lacks and that have no
// node-name twin, such as an automatic recovery's record of a node it left,
// stay on the modeled replacement, in every term that matches nodes. OME's
// surge keeps them, so a simulation without them could place the replacement
// where the consumer cannot. An earlier move's hostname and node-name pair
// goes, as the consumer drops it.
func TestExecutionReplacementKeepsRecordedRelocations(t *testing.T) {
	zone := func(values ...string) corev1.NodeSelectorTerm {
		return corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: values}}}
	}
	exclude := func(node string) corev1.NodeSelectorRequirement {
		return corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{node}}
	}
	template := &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{zone("a"), {}, zone("b")}}}
	live := template.DeepCopy()
	for _, i := range []int{0, 2} {
		term := &live.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		term.MatchExpressions = append(term.MatchExpressions, exclude("recovered-from"), exclude("moved-from"))
		term.MatchFields = append(term.MatchFields, corev1.NodeSelectorRequirement{Key: "metadata.name", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"moved-from"}})
	}
	snap, source := movedSource(t, template, live)
	r, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute)
	if err != nil {
		t.Fatalf("a source with a recorded relocation must move: %v", err)
	}
	want := template.DeepCopy()
	for _, i := range []int{0, 2} {
		term := &want.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[i]
		term.MatchExpressions = append(term.MatchExpressions, exclude("recovered-from"), exclude("source-a"))
	}
	for _, pod := range r.ReplacementPods {
		if got := pod.Spec.Affinity.NodeAffinity; !reflect.DeepEqual(got, want) {
			t.Fatalf("replacement must keep the recorded relocation only and leave the empty term empty:\n got %+v\nwant %+v", got, want)
		}
	}
}

// TestExecutionReplacementKeepsRelocationWithTemplateNameRule checks that a
// template's own node-name exclusion is not mistaken for a move's twin: a
// recorded relocation of the same node stays on the replacement.
func TestExecutionReplacementKeepsRelocationWithTemplateNameRule(t *testing.T) {
	name := corev1.NodeSelectorRequirement{Key: "metadata.name", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"avoided"}}
	hostname := corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpNotIn, Values: []string{"avoided"}}
	template := &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{
		MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}},
		MatchFields:      []corev1.NodeSelectorRequirement{name},
	}}}}
	live := template.DeepCopy()
	live.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions = append(live.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0].MatchExpressions, hostname)
	snap, source := movedSource(t, template, live)
	r, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute)
	if err != nil {
		t.Fatalf("a source with a recorded relocation must move: %v", err)
	}
	for _, pod := range r.ReplacementPods {
		term := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0]
		if !containsRequirement(term.MatchExpressions, hostname) || !containsRequirement(term.MatchFields, name) {
			t.Fatalf("replacement must keep the relocation and the template's own rule: %+v", term)
		}
	}
}

// TestExecutionOverlayLeavesEmptyTermsEmpty checks that the overlay, like
// OME's render, adds nothing to a required term that matches no nodes: an
// exclusion there would open the term to every other node.
func TestExecutionOverlayLeavesEmptyTermsEmpty(t *testing.T) {
	pod := corev1.Pod{Spec: corev1.PodSpec{Affinity: &corev1.Affinity{NodeAffinity: &corev1.NodeAffinity{
		RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
			{},
			{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"a"}}}},
		}},
	}}}}
	applyExecutionOverlay(&pod, "source", nil)
	terms := pod.Spec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms[0].MatchExpressions) != 0 || len(terms[0].MatchFields) != 0 || len(terms[1].MatchExpressions) != 2 {
		t.Fatalf("overlay must exclude the node from matching terms only: %+v", terms)
	}
}

// TestExecutionRejectsSourceAffinityNoMoveRenders checks that only the exact
// rules a move adds are set aside: any other difference from the template
// still stops the move.
func TestExecutionRejectsSourceAffinityNoMoveRenders(t *testing.T) {
	template := &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{
		{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpIn, Values: []string{"zone-a"}}}},
	}}}
	edit := func(change func(*corev1.NodeAffinity)) *corev1.NodeAffinity {
		live := moveRules(template, "old-node", nil)
		change(live)
		return live
	}
	terms := func(na *corev1.NodeAffinity) []corev1.NodeSelectorTerm {
		return na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	}
	for name, live := range map[string]*corev1.NodeAffinity{
		"hostname pinned": edit(func(na *corev1.NodeAffinity) {
			terms(na)[0].MatchExpressions = append(terms(na)[0].MatchExpressions, corev1.NodeSelectorRequirement{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"target-a"}})
		}),
		"other key excluded": edit(func(na *corev1.NodeAffinity) {
			terms(na)[0].MatchExpressions = append(terms(na)[0].MatchExpressions, corev1.NodeSelectorRequirement{Key: "topology.kubernetes.io/zone", Operator: corev1.NodeSelectorOpNotIn, Values: []string{"zone-b"}})
		}),
		"several hosts in one exclusion": edit(func(na *corev1.NodeAffinity) {
			terms(na)[0].MatchExpressions[1].Values = []string{"old-node", "other-node"}
		}),
		"template term changed": edit(func(na *corev1.NodeAffinity) {
			terms(na)[0].MatchExpressions[0].Values = []string{"zone-b"}
		}),
		"extra term": edit(func(na *corev1.NodeAffinity) {
			na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms = append(terms(na), corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: "zone", Operator: corev1.NodeSelectorOpExists}}})
		}),
		// No move renders an empty term: it matches no nodes.
		"empty term without template": {RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{{}}}},
		// No move adds to an empty template term either.
		"exclusion in an empty template term": edit(func(na *corev1.NodeAffinity) {
			na.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms = append(terms(na), moveRules(nil, "old-node", nil).RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms[0])
		}),
		"other preference": edit(func(na *corev1.NodeAffinity) {
			na.PreferredDuringSchedulingIgnoredDuringExecution = []corev1.PreferredSchedulingTerm{{Weight: 10, Preference: corev1.NodeSelectorTerm{MatchExpressions: []corev1.NodeSelectorRequirement{{Key: corev1.LabelHostname, Operator: corev1.NodeSelectorOpIn, Values: []string{"target-a"}}}}}}
		}),
	} {
		t.Run(name, func(t *testing.T) {
			template := template
			switch name {
			case "empty term without template":
				template = nil
			case "exclusion in an empty template term":
				template = &corev1.NodeAffinity{RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{NodeSelectorTerms: []corev1.NodeSelectorTerm{terms(template)[0], {}}}}
			}
			snap, source := movedSource(t, template, live)
			if _, err := ExecutionSourcePods(snap, source, captureTime, time.Minute); err == nil {
				t.Fatal("a TPU slice move must reject node affinity that no move renders")
			}
			if _, err := BuildExecutionRequest(snap, source, testProfiles(false), "execution", nil, captureTime, time.Minute); err == nil {
				t.Fatal("a simulated move must reject node affinity that no move renders")
			}
		})
	}
}
