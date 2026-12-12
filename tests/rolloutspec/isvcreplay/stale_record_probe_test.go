package isvcreplay_test

import (
	"fmt"
	"maps"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

// setBackWalks are the walks in which a write from outside the controller
// puts a Component's rolled-out record back on the revision recorded before
// it. Each family's file registers its rows.
var setBackWalks []string

// setBackReading reads one such walk tick by tick. From the tick of the
// write on, the member's replica is never asked for the earlier revision
// and no Instance runs it or is headed for it. Whenever every Instance is
// Ready on one revision, the record names that revision once the pass has
// run. In a walk that asks nothing else of the service, the replica is not
// written and the pods stay the same pods.
type setBackReading struct {
	member v1beta1.ComponentType
	// at is the tick whose events write the record back. atRest marks a
	// walk whose only spec change is the roll that gave the record its
	// earlier revision.
	at     int
	atRest bool
	// earlier is the hash the record is written back to; generation and
	// pods are the replica's generation and the member's pod names before
	// the write.
	earlier    string
	generation int64
	pods       string
	// leveled records that a tick after the write showed the record on
	// the revision every Instance runs; endsLevel that the last tick did.
	leveled, endsLevel bool
}

// setBackReadingOf finds the write in the scenario's timeline.
func setBackReadingOf(s *replay.Scenario) (*setBackReading, error) {
	r := &setBackReading{}
	specChanges := 0
	for _, tick := range s.Timeline {
		for _, ev := range tick.Events {
			if ev.ID == replay.RecordSetBack && r.at == 0 {
				r.at, r.member = tick.Tick, v1beta1.ComponentType(ev.Args.Component)
			}
			if strings.HasPrefix(ev.ID, "spec.") {
				specChanges++
			}
		}
	}
	if r.at == 0 {
		return nil, fmt.Errorf("scenario %s writes no record back", s.Scenario)
	}
	r.atRest = specChanges == 1
	return r, nil
}

// read holds one tick to the reading and returns what it finds broken.
func (r *setBackReading) read(view replay.TickView) []string {
	rep := view.Replicas[r.member]
	if rep == nil || view.Service == nil {
		return []string{fmt.Sprintf("tick %d: the view carries no %s replica or no service", view.Tick, r.member)}
	}
	record := view.Service.Status.Components[r.member]
	if view.Tick < r.at {
		r.earlier = serviceRevisionHash(record.PreviousRolledoutRevision)
		r.generation, r.pods = rep.Generation, podNamesOf(view.Pods[r.member])
		return nil
	}
	if r.earlier == "" {
		return []string{fmt.Sprintf("tick %d: the %s record named no earlier revision before the write", view.Tick, r.member)}
	}
	findings := r.followed(view.Tick, rep)
	r.endsLevel = false
	if whole, ok := wholeOnOneRevision(rep); ok {
		if latest := serviceRevisionHash(record.LatestRolledoutRevision); latest != whole {
			findings = append(findings, fmt.Sprintf("tick %d: every %s Instance is Ready on revision %s and the record names %s after the pass", view.Tick, r.member, whole, latest))
		} else {
			r.leveled, r.endsLevel = true, true
		}
	}
	if r.atRest {
		findings = append(findings, r.moved(view, rep)...)
	}
	return findings
}

// followed lists what on the replica names the earlier revision: its
// revision pair, or the revision an Instance runs or is headed for.
func (r *setBackReading) followed(tick int, rep *v1beta1.InferenceReplica) []string {
	var findings []string
	hashOf := query.RevisionHashFromControllerRevisionName
	if hashOf(rep.Status.UpdateRevision) == r.earlier || hashOf(rep.Status.CurrentRevision) == r.earlier {
		findings = append(findings, fmt.Sprintf("tick %d: the %s replica's revision pair names revision %s, the one the record was written back to", tick, r.member, r.earlier))
	}
	for _, row := range rep.Status.InstanceStatuses {
		if hashOf(row.RunningRevision) == r.earlier || hashOf(row.TargetRevision) == r.earlier {
			findings = append(findings, fmt.Sprintf("tick %d: %s Instance %d runs or is headed for revision %s, the one the record was written back to", tick, r.member, row.Index, r.earlier))
		}
	}
	return findings
}

// moved lists what changed on a service that was asked for nothing: a
// write of the replica, or a pod created or gone.
func (r *setBackReading) moved(view replay.TickView, rep *v1beta1.InferenceReplica) []string {
	var findings []string
	if rep.Generation != r.generation {
		findings = append(findings, fmt.Sprintf("tick %d: the %s replica was written (generation %d, was %d) while nothing was asked of the service", view.Tick, r.member, rep.Generation, r.generation))
	}
	if names := podNamesOf(view.Pods[r.member]); names != r.pods {
		findings = append(findings, fmt.Sprintf("tick %d: the %s pods are %s, and were %s before the write", view.Tick, r.member, names, r.pods))
	}
	return findings
}

// end is what the whole walk owes: the record level again, and still level
// on the last tick.
func (r *setBackReading) end() []string {
	switch {
	case !r.leveled:
		return []string{fmt.Sprintf("no tick after the write shows every %s Instance Ready on one revision with the record naming it", r.member)}
	case !r.endsLevel:
		return []string{fmt.Sprintf("the walk ends with a %s Instance not Ready or the record off the revision the Instances run", r.member)}
	}
	return nil
}

// wholeOnOneRevision is the revision every Instance of the replica is Ready
// on, when there is one.
func wholeOnOneRevision(rep *v1beta1.InferenceReplica) (string, bool) {
	rows := rep.Status.InstanceStatuses
	if len(rows) == 0 {
		return "", false
	}
	hash := query.RevisionHashFromControllerRevisionName(rows[0].RunningRevision)
	for _, row := range rows {
		if row.Phase != v1beta1.OMENativeInstanceReady || query.RevisionHashFromControllerRevisionName(row.RunningRevision) != hash {
			return "", false
		}
	}
	return hash, hash != ""
}

// podNamesOf spells a member's pods as one word, in the view's name order.
func podNamesOf(pods []*corev1.Pod) string {
	names := make([]string, 0, len(pods))
	for _, pod := range pods {
		names = append(names, pod.Name)
	}
	return strings.Join(names, ",")
}

// setBackFindings replays a walk under the reading. breakIt, when set,
// rewrites every tick's view from the write on, so that a control can hand
// the reading a picture it must refuse.
func setBackFindings(t *testing.T, walk string, breakIt func(replay.TickView, *setBackReading) replay.TickView) []string {
	t.Helper()
	reading, err := setBackReadingOf(scenarioNamed(t, walk).scenario)
	if err != nil {
		t.Fatal(err)
	}
	var findings []string
	observeWalk(t, walk, func(view replay.TickView) {
		if breakIt != nil && view.Tick >= reading.at {
			view = breakIt(view, reading)
		}
		findings = append(findings, reading.read(view)...)
	})
	return append(findings, reading.end()...)
}

// TestASetBackRecordIsLeveledAndNeverFollowed replays each walk with the
// observer on and holds every tick from the write on to the reading: the
// engine puts the record right from the pods, and nothing it writes on the
// replica names the earlier revision.
func TestASetBackRecordIsLeveledAndNeverFollowed(t *testing.T) {
	if len(setBackWalks) == 0 {
		t.Fatal("no family registers a walk of a record written back")
	}
	for _, name := range setBackWalks {
		t.Run(name, func(t *testing.T) {
			parallelRow(t)
			for _, finding := range setBackFindings(t, name, nil) {
				t.Error(finding)
			}
		})
	}
}

// withReplica returns the view with an edited copy of one member's replica.
func withReplica(view replay.TickView, member v1beta1.ComponentType, edit func(*v1beta1.InferenceReplica)) replay.TickView {
	replicas := maps.Clone(view.Replicas)
	rep := replicas[member].DeepCopy()
	edit(rep)
	replicas[member] = rep
	view.Replicas = replicas
	return view
}

// TestTheSetBackReadingRefusesABrokenPicture hands the reading three broken
// pictures of a walk at rest: the record left on the earlier revision, the
// replica asked for that revision, and the replica written while nothing
// was asked of the service. Each must be found.
func TestTheSetBackReadingRefusesABrokenPicture(t *testing.T) {
	walk := ""
	for _, name := range setBackWalks {
		if reading, err := setBackReadingOf(scenarioNamed(t, name).scenario); err == nil && reading.atRest {
			walk = name
			break
		}
	}
	if walk == "" {
		t.Fatal("no registered walk writes a record back on a service at rest")
	}
	broken := map[string]func(replay.TickView, *setBackReading) replay.TickView{
		"the record stays on the earlier revision": func(view replay.TickView, r *setBackReading) replay.TickView {
			service := view.Service.DeepCopy()
			record := service.Status.Components[r.member]
			record.LatestRolledoutRevision = record.PreviousRolledoutRevision
			service.Status.Components[r.member] = record
			view.Service = service
			return view
		},
		"the replica is asked for the earlier revision": func(view replay.TickView, r *setBackReading) replay.TickView {
			return withReplica(view, r.member, func(rep *v1beta1.InferenceReplica) {
				update := rep.Status.UpdateRevision
				rep.Status.UpdateRevision = strings.TrimSuffix(update, query.RevisionHashFromControllerRevisionName(update)) + r.earlier
			})
		},
		"the replica is written at rest": func(view replay.TickView, r *setBackReading) replay.TickView {
			return withReplica(view, r.member, func(rep *v1beta1.InferenceReplica) { rep.Generation++ })
		},
	}
	if findings := setBackFindings(t, walk, nil); len(findings) != 0 {
		t.Fatalf("the reading finds %s broken as recorded: %v", walk, findings)
	}
	for name, breakIt := range broken {
		if findings := setBackFindings(t, walk, breakIt); len(findings) == 0 {
			t.Errorf("%s: the reading accepts the picture", name)
		}
	}
}
