package replay

import (
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestProtocolArgumentsBelongToTheirEvent(t *testing.T) {
	check := func(id, key, args string) {
		t.Helper()
		_, err := Parse([]byte(minimalScenario+"    events:\n      - "+id+": {"+args+"}\n"), Vocabulary{})
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Fatalf("%s with %s: %v", id, args, err)
		}
	}
	for id := range eventAppliers {
		if id != PairingProtocolEdit {
			check(id, "argument \"protocol\"", "protocol: pair-v1")
		}
	}
	check(ClockAdvance, "argument \"protocol\"", "duration: 1s, protocol: pair-v1")
	check(PairingProtocolEdit, "explicit null", "annotations: {engine: {stage: next}}")
	check(PairingProtocolEdit, "uid", "protocol: pair-v1, uid: pod-1")
}

func TestProtocolAnnotationEditOnTheSameRevisionImage(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    replicas:", "    component: decoder\n    replicas:", 1)
	d := mustDriver(t, walk)
	before := readProtocolObjects(t, d)
	if err := applyProtocolEvent(t, d, "spec.pairingProtocol: {protocol: pair-v1, annotations: {decoder: {stage: next}, engine: {stage: peer}}}"); err != nil {
		t.Fatal(err)
	}
	after := readProtocolObjects(t, d)
	if after.replica.Generation != before.replica.Generation+1 || after.replica.Spec.Runners[0].Template.Annotations["stage"] != "next" {
		t.Fatalf("decoder generation %d, annotations %v", after.replica.Generation, after.replica.Spec.Runners[0].Template.Annotations)
	}
}

func TestProtocolObserverReadsTheStoredLabel(t *testing.T) {
	d := mustDriver(t, protocolReplica)
	p := readProtocolObjects(t, d).pods.Items[0]
	templates, err := d.revisionTemplates(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	template := templates[p.Labels[query.LabelRevisionHash]]
	if template.PairingProtocol != "pair-v1" || templateDisagreement(&p, template) != "" {
		t.Fatalf("the pod carries %q and its stored revision reports %q", p.Labels[query.LabelPairingProtocol], template.PairingProtocol)
	}
	template.PairingProtocol = ""
	p.Labels[query.LabelPairingProtocol] = ""
	if why := templateDisagreement(&p, template); why == "" {
		t.Fatal("an empty protocol label passed for an absent label")
	}
}

func TestProtocolWriteKeepsTheLatestRunnerTemplates(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    replicas:", "    workers: 1\n    replicas:", 1)
	walk = strings.Replace(walk, "index: 0, ready: true", "index: 0, runner: leader, ready: true", 1)
	d := mustDriver(t, walk)
	const image = "registry.example.com/runtime:v2"
	for _, change := range []struct {
		step, event, queue string
		workers            int32
	}{
		{"image", "spec.revision: {image: " + image + "}", "", 1},
		{"queue", "spec.annotationOnly: {labels: {kueue.x-k8s.io/queue-name: queue-a}}", "queue-a", 1},
		{"width", "spec.gangWidth: {to: 2}", "queue-a", 2},
	} {
		if err := applyProtocolEvent(t, d, change.event); err != nil {
			t.Fatal(err)
		}
		patch := fmt.Sprintf("spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {step: %s}}}", change.step)
		if err := applyProtocolEvent(t, d, patch); err != nil {
			t.Fatal(err)
		}
		runners := readProtocolObjects(t, d).replica.Spec.Runners
		if len(runners) != 2 || runners[1].Size != change.workers {
			t.Fatalf("%s: got runners %+v", change.event, runners)
		}
		for _, r := range runners {
			if r.Template.Spec.Containers[0].Image != image || r.Template.Labels[constants.KueueQueueLabelKey] != change.queue {
				t.Fatalf("%s: %s has image %s and labels %v", change.event, r.Name, r.Template.Spec.Containers[0].Image, r.Template.Labels)
			}
			if r.Template.Annotations["step"] != change.step {
				t.Fatalf("%s: %s has annotations %v", change.event, r.Name, r.Template.Annotations)
			}
		}
	}
}
