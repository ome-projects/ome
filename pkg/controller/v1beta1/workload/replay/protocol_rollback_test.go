package replay

import (
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestRollbackPodKeepsTheCurrentQueue(t *testing.T) {
	walk := strings.Replace(protocolReplica, "    podAnnotations:", "    podLabels: {kueue.x-k8s.io/queue-name: queue-a}\n    podAnnotations:", 1)
	walk += `  - tick: 2
    events:
      - spec.pairingProtocol: {protocol: pair-v2, annotations: {engine: {keep: second, extra: new}}}
  - tick: 3
    events:
      - pod.ready[target]: {pod: {index: 0, ordinal: 1}}
      - endpoint.rotationIn[target]: {pod: {index: 0, ordinal: 1}}
  - tick: 4
    events:
      - endpoint.rotationOut[source]: {pod: {index: 0}}
  - tick: 5
    events:
      - pod.deleted[source]: {pod: {index: 0}}
`
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	d := mustDriver(t, walk)
	first := readProtocolObjects(t, d).revisions.Items[0].Name
	for _, tick := range s.Timeline {
		if err := d.runTick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
	}
	if err := applyProtocolEvent(t, d, "spec.annotationOnly: {labels: {kueue.x-k8s.io/queue-name: queue-b}}"); err != nil {
		t.Fatal(err)
	}
	if err := applyProtocolEvent(t, d, fmt.Sprintf("spec.rollbackTarget[set]: {image: %s}", first)); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(t.Context(), Tick{Tick: 6}); err != nil {
		t.Fatal(err)
	}
	objects := readProtocolObjects(t, d)
	for _, p := range objects.pods.Items {
		if p.Labels[query.LabelRevisionHash] != query.RevisionHashFromControllerRevisionName(first) {
			continue
		}
		checkProtocolPod(t, p, first, "pair-v1")
		if queue := p.Labels[constants.KueueQueueLabelKey]; queue != "queue-b" {
			t.Fatalf("rollback pod %s has queue %q, want queue-b", p.Name, queue)
		}
		if _, extra := p.Annotations["extra"]; extra || p.Annotations["keep"] != "first" {
			t.Fatalf("rollback pod %s has annotations %v", p.Name, p.Annotations)
		}
		return
	}
	t.Fatalf("no replacement on stored revision %s among %d pods", first, len(objects.pods.Items))
}
