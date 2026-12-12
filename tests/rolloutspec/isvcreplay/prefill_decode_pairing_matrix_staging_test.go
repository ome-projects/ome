package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
)

// pairingMatrixStagingWalk is the recorded walk the staging control cuts
// short: 2 prefill Instances that are rebuilt beside 2 decode Instances
// that surge, in one group, while the pairing protocol changes.
const pairingMatrixStagingWalk = "pairing-two-prefill-two-decode-rebuild-beside-surge-none-out-of-pairing-protocol-changed-in-one-group"

// TestPairingMatrixProbeReportsAnAnswerTheWalkDoesNotStage holds the probe's
// second direction. The recorded walk stages every answer of the gates, so
// the probe reports nothing on it. The same walk cut short, with a tick
// that stages nothing after the gates admitted a start, must be reported,
// and so must one that keeps a pod the drain gate let go.
func TestPairingMatrixProbeReportsAnAnswerTheWalkDoesNotStage(t *testing.T) {
	var walk pairingMatrixWalk
	for _, w := range pairingMatrixWalks {
		if w.scenario == pairingMatrixStagingWalk {
			walk = w
		}
	}
	if walk.scenario == "" {
		t.Fatalf("walk %s is not in the table", pairingMatrixStagingWalk)
	}
	data, err := os.ReadFile(filepath.Join("scenarios", pairingMatrixStagingWalk+".yaml"))
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	whole := pairingMatrixTicksOf(t, text, walk)
	if findings := pairingMatrixUnstagedAnswers(walk, whole); len(findings) != 0 {
		t.Fatalf("the recorded walk stages every answer, and the probe reports %q", findings)
	}
	admits, letsGo := 0, 0
	for _, pt := range whole {
		for _, c := range pairingSides {
			if admits == 0 && len(pt.admitted[c]) > 0 {
				admits = pt.tick
			}
			if letsGo == 0 && len(pt.letGo[c]) > 0 {
				letsGo = pt.tick
			}
		}
	}
	if admits == 0 || letsGo == 0 || letsGo >= len(whole) {
		t.Fatalf("the walk must admit a start and let a pod go before its last tick; first start at tick %d, first pod let go at tick %d, %d ticks", admits, letsGo, len(whole))
	}
	for _, tc := range []struct {
		answer string
		tick   int
		want   string
	}{
		{"an admitted start", admits, "the update gate admitted a start of"},
		{"a pod the drain gate let go", letsGo, "the drain gate let pod"},
	} {
		findings := pairingMatrixUnstagedAnswers(walk, pairingMatrixTicksOf(t, quietAfter(t, text, tc.tick), walk))
		reported := false
		for _, finding := range findings {
			if strings.HasPrefix(finding, fmt.Sprintf("tick %d: %s", tc.tick+1, tc.want)) && strings.Contains(finding, fmt.Sprintf("at tick %d,", tc.tick)) {
				reported = true
			}
		}
		if !reported {
			t.Errorf("a walk that stages nothing after tick %d leaves %s unstaged, and the probe reports %q", tc.tick, tc.answer, findings)
		}
	}
}

// pairingMatrixTicksOf replays a walk given as text and returns the ticks
// the matrix probe reads.
func pairingMatrixTicksOf(t *testing.T, text string, walk pairingMatrixWalk) []pairingMatrixTick {
	t.Helper()
	vocab, err := vocabulary()
	if err != nil {
		t.Fatal(err)
	}
	scenario, err := replay.Parse([]byte(text), vocab)
	if err != nil {
		t.Fatalf("parse the walk: %v", err)
	}
	shape := walk.shape()
	var ticks []pairingMatrixTick
	observe := func(view replay.TickView) {
		pt, _ := readPairingMatrixTick(t, view, shape)
		ticks = append(ticks, pt)
	}
	if _, err := replay.Run(context.Background(), scenario, replay.Options{Observer: observe}); err != nil {
		t.Fatalf("run the walk: %v", err)
	}
	return ticks
}

// quietAfter cuts a walk's text after the given tick and adds one tick that
// only moves the clock.
func quietAfter(t *testing.T, text string, tick int) string {
	t.Helper()
	next := fmt.Sprintf("\n  - tick: %d\n", tick+1)
	at := strings.Index(text, next)
	if at < 0 {
		t.Fatalf("the walk has no tick %d", tick+1)
	}
	return text[:at] + next + "    note: nothing is staged\n    events:\n      - clock.advance: 5s\n"
}
