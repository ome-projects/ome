package isvcreplay_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"sigs.k8s.io/yaml"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// surgeAuditDirs are both replay lanes' scenario directories, relative to
// the repository root. The Instance lane stages no member events, so a hit
// there would be a scenario this lane cannot replay.
var surgeAuditDirs = []string{"tests/rolloutspec/isvcreplay/scenarios", "tests/rolloutspec/replay/scenarios"}

// secondSurge is one member.surgePodCreated staged without an ordinal on an
// Instance whose old pods a member.oldPodsGone already drained: the pod the
// Instance serves from then holds the ordinal a first surge takes, and the
// new pod must take another or the cluster keeps only one of the two.
type secondSurge struct {
	scenario  string
	tick      int
	component string
	// index is the Instance the event names, "all" when it names none.
	index string
}

func (s secondSurge) String() string {
	return fmt.Sprintf("%s tick=%d component=%s index=%s", s.scenario, s.tick, s.component, s.index)
}

// TestASecondSurgeKeepsEveryPublishedPod finds every scenario of both lanes
// that surges an Instance again, without naming the new pod's ordinal,
// after the Instance's old pods left, and replays each one of this lane:
// at every tick, every Instance's pods in the cluster are at least the pods
// its published row counts. A row that counts a pod the cluster lacks is a
// pod two stand-in pods named alike and the cluster kept only the newer of.
func TestASecondSurgeKeepsEveryPublishedPod(t *testing.T) {
	root, err := rolloutspec.FindRepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	flagged := map[string][]secondSurge{}
	for _, dir := range surgeAuditDirs {
		hits, err := secondSurgesIn(filepath.Join(root, dir))
		if err != nil {
			t.Fatal(err)
		}
		for _, hit := range hits {
			flagged[hit.scenario] = append(flagged[hit.scenario], hit)
		}
	}
	names := make([]string, 0, len(flagged))
	for name := range flagged {
		names = append(names, name)
	}
	sort.Strings(names)
	t.Logf("%d scenarios surge an Instance again after its old pods left: %s", len(names), strings.Join(names, " "))
	byName := map[string]loaded{}
	for _, tc := range loadScenarios(t) {
		byName[tc.name] = tc
	}
	for _, name := range names {
		tc, ok := byName[name]
		if !ok {
			t.Errorf("%s is not in this lane's corpus and cannot be replayed here: %v", name, flagged[name])
			continue
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, finding := range lostPods(tc) {
				t.Error(finding)
			}
		})
	}
}

// secondSurgesIn reads every scenario file of a directory, in name order,
// and lists its second surges. The files are read as plain documents, so a
// lane with another schema is scanned by the same rule.
func secondSurgesIn(dir string) ([]secondSurge, error) {
	paths, err := filepath.Glob(filepath.Join(dir, "*.yaml"))
	if err != nil {
		return nil, fmt.Errorf("glob %s: %w", dir, err)
	}
	if len(paths) == 0 {
		return nil, fmt.Errorf("no scenarios under %s", dir)
	}
	sort.Strings(paths)
	var out []secondSurge
	for _, path := range paths {
		data, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", path, err)
		}
		var doc map[string]any
		if err := yaml.Unmarshal(data, &doc); err != nil {
			return nil, fmt.Errorf("parse %s: %w", path, err)
		}
		name := strings.TrimSuffix(filepath.Base(path), ".yaml")
		out = append(out, secondSurgesOf(name, doc)...)
	}
	return out, nil
}

// stagedEvent is one timeline event as a plain document carries it: the
// tick, the event id without its variant, and its arguments, empty for a
// bare event.
type stagedEvent struct {
	tick int
	id   string
	args map[string]any
}

// stagedEvents lists a scenario document's events in timeline order.
func stagedEvents(doc map[string]any) []stagedEvent {
	var out []stagedEvent
	ticks, _ := doc["timeline"].([]any)
	for _, raw := range ticks {
		tick, _ := raw.(map[string]any)
		number, _ := tick["tick"].(float64)
		events, _ := tick["events"].([]any)
		for _, rawEvent := range events {
			event, ok := rawEvent.(map[string]any)
			if !ok || len(event) != 1 {
				continue
			}
			for key, body := range event {
				args, _ := body.(map[string]any)
				id, _, _ := strings.Cut(key, "[")
				out = append(out, stagedEvent{tick: int(number), id: id, args: args})
			}
		}
	}
	return out
}

// instanceOf is the Instance an event names, "all" when it names none.
func instanceOf(args map[string]any) string {
	if v, ok := args["index"].(float64); ok {
		return strconv.Itoa(int(v))
	}
	return "all"
}

// secondSurgesOf walks one scenario document's timeline and lists the
// surges staged without an ordinal on an Instance after its old pods left.
// An index-less member.oldPodsGone drains every Instance of the member; an
// index-less surge after any drain of the member is a second surge.
func secondSurgesOf(name string, doc map[string]any) []secondSurge {
	var out []secondSurge
	drained := map[string]map[string]bool{}
	for _, ev := range stagedEvents(doc) {
		component, _ := ev.args["component"].(string)
		index := instanceOf(ev.args)
		switch ev.id {
		case "member.oldPodsGone":
			if drained[component] == nil {
				drained[component] = map[string]bool{}
			}
			drained[component][index] = true
		case "member.surgePodCreated":
			if ev.args["ordinal"] != nil || ev.args["replacement"] != nil {
				continue
			}
			set := drained[component]
			if set["all"] || set[index] || (index == "all" && len(set) > 0) {
				out = append(out, secondSurge{scenario: name, tick: ev.tick, component: component, index: index})
			}
		}
	}
	return out
}

// lostPods replays one scenario and lists every tick at which an Instance's
// published row counts more pods than the cluster lists for the Instance.
func lostPods(tc loaded) []string {
	var findings []string
	observe := func(view replay.TickView) {
		for component, ir := range view.Replicas {
			if ir == nil {
				continue
			}
			listed := map[int32]int32{}
			for _, pod := range view.Pods[component] {
				index, err := strconv.Atoi(pod.Labels[query.LabelInstanceIdx])
				if err != nil {
					findings = append(findings, fmt.Sprintf("%s tick=%d pod %s carries no Instance index", tc.name, view.Tick, pod.Name))
					continue
				}
				listed[int32(index)]++
			}
			for _, row := range ir.Status.InstanceStatuses {
				if listed[row.Index] < row.PodCount {
					findings = append(findings, fmt.Sprintf("%s tick=%d %s Instance %d publishes podCount=%d but the cluster lists %d pods of it",
						tc.name, view.Tick, component, row.Index, row.PodCount, listed[row.Index]))
				}
			}
		}
	}
	if trace, err := replay.Run(context.Background(), tc.scenario, replay.Options{Observer: observe}); err != nil {
		return []string{fmt.Sprintf("%s: run: %v\npartial trace:\n%s", tc.name, err, trace)}
	}
	return findings
}
