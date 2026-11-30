package rolloutrun

import (
	"reflect"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
)

const (
	oldRecord = "llm-a-engine-rev-aaaaaaaa"
	newRecord = "llm-a-engine-rev-bbbbbbbb"
)

// The partition keeps the lowest instance indexes on the old version.
func partitionedIR(held, total int32, previous, target string) *v1beta1.InferenceReplica {
	ir := irFixture("", target)
	ir.Status.Replicas, ir.Status.UpdatedReplicas = total, total-held
	ir.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{RollingUpdate: &v1beta1.RollingUpdate{Partition: &held}}}
	for i := int32(0); i < total; i++ {
		rev := target
		if i < held {
			rev = previous
		}
		ir.Status.InstanceStatuses = append(ir.Status.InstanceStatuses, v1beta1.OMENativeInstanceStatus{
			Index: i, Phase: v1beta1.OMENativeInstanceReady, RunningRevision: rev, TargetRevision: target,
		})
	}
	return ir
}

func engineRecord(isvc *v1beta1.InferenceService) v1beta1.ComponentStatusSpec {
	return isvc.Status.Components[v1beta1.EngineComponent]
}

func TestACloseOnAPartitionRestRecordsTheRevisionMostInstancesRun(t *testing.T) {
	cases := []struct {
		name         string
		held, total  int32
		recordBefore string
		openCurrent  string
		wantLatest   string
		wantPrevious string
	}{
		{name: "two Instances split evenly choose the target", held: 1, total: 2, recordBefore: oldRecord, openCurrent: oldRev, wantLatest: newRecord, wantPrevious: oldRecord},
		{name: "eight Instances with two held record the target", held: 2, total: 8, openCurrent: "", wantLatest: newRecord},
		{name: "eight Instances with six held record the old revision", held: 6, total: 8, openCurrent: "", wantLatest: oldRecord},
		{name: "eight Instances with six held keep the existing record", held: 6, total: 8, recordBefore: oldRecord, openCurrent: oldRev, wantLatest: oldRecord},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isvc := isvcFixture(inlineBlueGreen())
			if tc.recordBefore != "" {
				isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
					v1beta1.EngineComponent: {LatestRolledoutRevision: tc.recordBefore, LatestReadyRevision: tc.recordBefore},
				}
			}
			diverged := divergedIR(tc.openCurrent, newRev)
			diverged.Status.Replicas = tc.total
			if out := pass(t, isvc, diverged); !out.Opened {
				t.Fatalf("open = %+v", out)
			}

			resting := partitionedIR(tc.held, tc.total, oldRev, newRev)
			setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
			out := pass(t, isvc, resting)
			if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
				t.Fatalf("outcome = %+v active=%v, want the partition rest to close the run", out, v1beta1.RolloutRunActive(isvc))
			}
			if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
				t.Fatalf("lastRun = %+v, want Completed", last)
			}
			if got := engineRecord(isvc); got.LatestRolledoutRevision != tc.wantLatest || got.PreviousRolledoutRevision != tc.wantPrevious {
				t.Fatalf("record after the close = latest %q previous %q, want latest %q previous %q",
					got.LatestRolledoutRevision, got.PreviousRolledoutRevision, tc.wantLatest, tc.wantPrevious)
			}

			recorded := engineRecord(isvc)
			if recorded.LatestReadyRevision != tc.recordBefore {
				t.Fatalf("ready revision = %q, want %q", recorded.LatestReadyRevision, tc.recordBefore)
			}
			requireClosedRunStands(t, isvc, resting)
			if got := engineRecord(isvc); !reflect.DeepEqual(got, recorded) {
				t.Fatalf("the record moved after the close: %+v -> %+v", recorded, got)
			}
		})
	}
}

func TestACloseOnAConvergedMemberLeavesTheRecordToCoordination(t *testing.T) {
	isvc := isvcFixture(inlineBlueGreen())
	isvc.Status.Components = map[v1beta1.ComponentType]v1beta1.ComponentStatusSpec{
		v1beta1.EngineComponent: {LatestRolledoutRevision: oldRecord, LatestReadyRevision: oldRecord},
	}
	if out := pass(t, isvc, divergedIR(oldRev, newRev)); !out.Opened {
		t.Fatalf("open = %+v", out)
	}

	converged := partitionedIR(0, 2, oldRev, newRev)
	converged.Status.CurrentRevision = newRev
	out := pass(t, isvc, converged)
	if !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("outcome = %+v active=%v, want the converged member to close the run", out, v1beta1.RolloutRunActive(isvc))
	}
	if last := isvc.Status.Rollout.LastRun; last == nil || last.Outcome != v1beta1.RolloutRunCompleted {
		t.Fatalf("lastRun = %+v, want Completed", last)
	}
	if got := engineRecord(isvc); got.LatestRolledoutRevision != oldRecord || got.PreviousRolledoutRevision != "" {
		t.Fatalf("record after the close = %+v, want the old revision left for coordination to move", got)
	}
}

func TestPartitionedCloseSavesEachComponentsRollbackVersion(t *testing.T) {
	group := inlineBlueGreen()
	group.Components = append(group.Components, v1beta1.DecoderComponent)
	isvc := isvcFixture(group)
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	engine := divergedIR(oldRev, newRev)
	decoderOld, decoderNew := isvc.Name+"-decoder-cccccccc", isvc.Name+"-decoder-dddddddd"
	decoder := divergedIR(decoderOld, decoderNew)
	decoder.Name = isvc.Name + "-decoder"
	if out := pass(t, isvc, engine, decoder); !out.Opened {
		t.Fatalf("open = %+v", out)
	}

	engine = partitionedIR(1, 2, oldRev, newRev)
	decoder = partitionedIR(3, 4, decoderOld, decoderNew)
	decoder.Name = isvc.Name + "-decoder"
	columns, err := irstatus.EncodeColumns(decoder.Status.InstanceStatuses, 4)
	if err != nil {
		t.Fatal(err)
	}
	encoding := v1beta1.InstanceStatusEncodingColumnarV2
	decoder.Status.InstanceStatusEncoding = &encoding
	decoder.Status.InstanceStatusColumns = columns
	decoder.Status.InstanceStatuses = nil
	setCoordinationPhase(isvc, v1beta1.CoordinationPhaseStaged)
	in := testInputs(t, isvc, engine, decoder)
	if _, err := Reconcile(t.Context(), in); err == nil {
		t.Fatal("close accepted decoder rows without a configured decoding limit")
	}
	if !v1beta1.RolloutRunActive(isvc) || engineRecord(isvc).LatestRolledoutRevision != "" {
		t.Fatal("a failed close must keep the run open and preserve the engine record")
	}

	in.Reader = irstatus.NewReader(in.Reader, irstatus.NewDecoder(4))
	out, err := Reconcile(t.Context(), in)
	if err != nil || !out.StateChanged || v1beta1.RolloutRunActive(isvc) {
		t.Fatalf("retry = %+v, error = %v", out, err)
	}
	if got := engineRecord(isvc).LatestRolledoutRevision; got != newRecord {
		t.Fatalf("engine version = %q, want %q for the tie", got, newRecord)
	}
	wantDecoder := isvc.Name + "-decoder-rev-cccccccc"
	if got := isvc.Status.Components[v1beta1.DecoderComponent].LatestRolledoutRevision; got != wantDecoder {
		t.Fatalf("decoder version = %q, want %q for the three held instances", got, wantDecoder)
	}

	engine = divergedIR("", isvc.Name+"-engine-eeeeeeee")
	decoder = divergedIR("", isvc.Name+"-decoder-ffffffff")
	decoder.Name = isvc.Name + "-decoder"
	if out := pass(t, isvc, engine, decoder); !out.Opened {
		t.Fatalf("next rollout = %+v", out)
	}
	fallbacks := map[v1beta1.ComponentType]string{}
	for _, target := range isvc.Status.Rollout.ActiveRun.TargetRevisions {
		fallbacks[target.Component] = target.StableRevision
	}
	if fallbacks[v1beta1.EngineComponent] != "bbbbbbbb" || fallbacks[v1beta1.DecoderComponent] != "cccccccc" {
		t.Fatalf("next rollout's rollback versions = %v", fallbacks)
	}
}

func TestEngineCutoverKeepsTheDecodersLastCompletedVersion(t *testing.T) {
	engine, decoder := v1beta1.EngineComponent, v1beta1.DecoderComponent
	decoderNext := "llm-a-decoder-ffffffff"
	isvc := finishedCanaryRun(t, inlineCanary(), engine, newRev,
		v1beta1.RolloutRunTarget{Component: engine, Revision: hashOf(t, newRev), StableRevision: hashOf(t, oldRev)},
		v1beta1.RolloutRunTarget{Component: decoder, Revision: hashOf(t, decoderNewRev), StableRevision: hashOf(t, decoderRev)})
	group := inlineBlueGreen()
	group.Components = []v1beta1.ComponentType{decoder}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, group)
	run := requirePinned(t, isvc)
	run.Plan.Groups = append(run.Plan.Groups, v1beta1.RolloutRunGroup{Group: group})
	record := v1beta1.ComponentStatusSpec{
		LatestRolledoutRevision:   isvc.Name + "-decoder-rev-" + hashOf(t, decoderNewRev),
		PreviousRolledoutRevision: isvc.Name + "-decoder-rev-" + hashOf(t, decoderRev),
	}
	isvc.Status.Components[decoder] = record

	// The decoder has no partition. Two of its three instances already run the next version.
	moving := partitionedIR(1, 3, decoderNewRev, decoderNext)
	moving.Name = isvc.Name + "-decoder"
	moving.Spec.Lifecycle = nil
	moving.Status.CurrentRevision = decoderNewRev
	engines := updatedIR(isvc.Name+"-engine", newRev, newRev, 2)
	if out := pass(t, isvc, engines, moving); out.FinishedCanary == nil {
		t.Fatal("the completed engine canary must finish when the decoder changes version")
	}
	requireClosed(t, isvc, v1beta1.RolloutRunCompleted)
	got := isvc.Status.Components[decoder]
	if got.LatestRolledoutRevision != record.LatestRolledoutRevision || got.PreviousRolledoutRevision != record.PreviousRolledoutRevision {
		t.Fatalf("decoder history = %q, %q after the engine cutover, want %q, %q",
			got.LatestRolledoutRevision, got.PreviousRolledoutRevision, record.LatestRolledoutRevision, record.PreviousRolledoutRevision)
	}
}
