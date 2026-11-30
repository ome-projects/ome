package replay

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
)

func TestSourceDrainReadsTheReplicasChangeToTheSamePod(t *testing.T) {
	source := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "old-engine", Namespace: "team-a", UID: "first"},
		Status: corev1.PodStatus{Conditions: []corev1.PodCondition{
			{Type: podreadiness.ConditionType, Status: corev1.ConditionTrue},
		}},
	}
	before := fake.NewClientBuilder().WithObjects(source.DeepCopy()).Build()
	for _, tc := range []struct {
		name, writer string
		uid          k8stypes.UID
		wantDrain    bool
	}{
		{"source still serves", "", source.UID, false},
		{"another update stopped traffic", podreadiness.WriterRestartDrain, source.UID, false},
		{"another pod took the name", podreadiness.WriterUpdateSurgeDrain, "second", false},
		{"replica drained the source", podreadiness.WriterUpdateSurgeDrain, source.UID, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := source.DeepCopy()
			pod.UID = tc.uid
			after := fake.NewClientBuilder().WithObjects(pod).WithStatusSubresource(&corev1.Pod{}).Build()
			if tc.writer != "" {
				if err := podreadiness.MarkPodNotServing(t.Context(), after, after, pod, tc.writer, "source"); err != nil {
					t.Fatal(err)
				}
			}
			err := checkSourcePodDrain(t.Context(), client.ObjectKeyFromObject(source), before, after)
			if (err == nil) != tc.wantDrain {
				t.Errorf("source drain returned %v, expected approval %t", err, tc.wantDrain)
			}
		})
	}
}

const readySurgeReplacement = singlePodUpdateWalk + `  - tick: 3
    events:
      - member.surgePodCreated: {component: engine, index: 1}
  - tick: 4
    events:
      - member.readyOnTarget: {component: engine, index: 1}
`

// The event identifies the open update before it reads the replica or its endpoints.
func TestSourceDrainRequiresAnUpdatingInstance(t *testing.T) {
	const update = "replay: member.surgeSourceDraining needs an open single-pod surge"
	const pods = "replay: member.surgeSourceDraining needs the source and a listed replacement"
	index := ptr.To(int32(1))
	for _, test := range []struct {
		name, component string
		index           *int32
		change          func(*member)
		want            string
	}{
		{"index before component", "", nil, nil, "replay: member.surgeSourceDraining needs the source Instance index"},
		{"missing component", "", index, nil, "replay: event member.surgeSourceDraining needs a component"},
		{"unknown component", "decoder", index, nil, `replay: component "decoder" is not declared by the service`},
		{"unknown index", "engine", ptr.To(int32(-1)), nil, update},
		{"gang", "engine", index, func(m *member) { m.workers = 1 }, update},
		{"ready row", "engine", index, func(m *member) { m.row(1).phase = v1beta1.OMENativeInstanceReady }, update},
		{"same version", "engine", index, func(m *member) { m.row(1).target = m.row(1).running }, update},
		{"missing source", "engine", index, func(m *member) { m.podOn(1, m.current).index = 2 }, pods},
		{"source stopped serving", "engine", index, func(m *member) { m.podOn(1, m.current).serving = false }, pods},
		{"missing replacement", "engine", index, func(m *member) { m.podOn(1, m.target).index = 2 }, pods},
		{"replacement awaits listing", "engine", index, func(m *member) { m.podOn(1, m.target).listedAfter = time.Hour }, pods},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, readySurgeReplacement)
			m := d.members[v1beta1.EngineComponent]
			if test.change != nil {
				test.change(m)
			}
			event := TimelineEvent{ID: SurgeSourceDraining, Args: EventArgs{Component: test.component, Index: test.index}}
			checkEventResult(t, d, event, "", test.want)
		})
	}
}

// A source can leave rotation at the readiness boundary once its replica has drained that pod.
func TestSourceDrainWaitsForTheReplicaAndEndpoint(t *testing.T) {
	const waiting = "replay: member.surgeSourceDraining waits for the replica to resume and the replacement to stay ready"
	const readReplica = "replay: read replica svc-a-engine: read refused"
	for _, test := range []struct {
		name   string
		change func(*testing.T, *driver, *member)
		want   string
	}{
		{"replica read fails", func(_ *testing.T, d *driver, _ *member) { refuseEventRead(d, &v1beta1.InferenceReplica{}, 1) }, readReplica},
		{"replica paused", func(t *testing.T, d *driver, m *member) { setDrainReadiness(t, d, m, true) }, waiting},
		{"one instant before minimum readiness", func(t *testing.T, d *driver, m *member) {
			setDrainReadiness(t, d, m, false)
			d.clock.Step(-time.Nanosecond)
		}, waiting},
		{"target revision read fails", func(_ *testing.T, d *driver, m *member) {
			delete(m.revisions, m.target)
			refuseEventRead(d, &v1beta1.InferenceReplica{}, 2)
		}, readReplica},
		{"endpoint read fails", func(_ *testing.T, d *driver, _ *member) { refuseEventRead(d, &discoveryv1.EndpointSliceList{}, 1) },
			"list EndpointSlices for service ns-a/%s: read refused"},
		{"replacement endpoint missing", func(t *testing.T, d *driver, _ *member) {
			if err := d.cluster.cli.DeleteAllOf(t.Context(), &discoveryv1.EndpointSlice{}, client.InNamespace(d.opts.Namespace)); err != nil {
				t.Fatal(err)
			}
		}, "replay: member.surgeSourceDraining waits for the published endpoint of svc-a-engine-1-default-1"},
		{"replica pass fails", func(_ *testing.T, d *driver, _ *member) { refuseEventRead(d, &corev1.PodList{}, 1) }, "read refused"},
		{"source pod read fails", func(_ *testing.T, d *driver, _ *member) { refuseEventRead(d, &corev1.Pod{}, 1) }, "read refused"},
		{"replica holds the component", func(t *testing.T, d *driver, m *member) {
			replica := lastPublishedReplica(t, d, m)
			replica.Status.RolloutHold = &v1beta1.RolloutHold{Gate: v1beta1.RolloutHoldGateBudget, Reason: "ServingMinimum"}
		}, "replay: the replica did not drain engine Instance 1 (component hold Budget: ServingMinimum)"},
		{"replica keeps source serving", func(t *testing.T, d *driver, m *member) {
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: d.opts.Namespace, Name: d.podName(m.component, *m.podOn(1, m.target))}}
			if err := d.cluster.cli.Delete(t.Context(), pod); err != nil {
				t.Fatal(err)
			}
		}, "replay: the replica did not start draining engine Instance 1"},
		{"at minimum readiness", func(t *testing.T, d *driver, m *member) { setDrainReadiness(t, d, m, false) }, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			d := driverAfterWalk(t, readySurgeReplacement)
			m := d.members[v1beta1.EngineComponent]
			want := test.want
			if strings.Contains(want, "%s") {
				key := d.workloadKey(m.component)
				service := query.PerRevisionServiceName(key.OwnerName, key.Component, query.RevisionOf(m.revisions[m.target]).Hash())
				want = fmt.Sprintf(want, service)
			}
			m.podOn(1, m.current).waitForServing = false
			test.change(t, d, m)
			checkSourceDrainResult(t, d, m, want)
		})
	}
}

// Five seconds after the replacement became Ready, it meets a five-second minimum.
func setDrainReadiness(t *testing.T, d *driver, m *member, paused bool) {
	t.Helper()
	ir, err := d.replica(t.Context(), m.component)
	if err != nil {
		t.Fatal(err)
	}
	ir.Spec.Paused, ir.Spec.MinReadySeconds = paused, 5
	if err := d.cluster.cli.Update(t.Context(), ir); err != nil {
		t.Fatal(err)
	}
	d.clock.SetTime(m.podOn(1, m.target).podReadyAt().Add(5 * time.Second))
}

// Refusal preserves every row and pod. Approval changes only the named row and its old pod.
func checkSourceDrainResult(t *testing.T, d *driver, m *member, wantError string) {
	t.Helper()
	want := *m
	want.rows, want.pods = slices.Clone(m.rows), slices.Clone(m.pods)
	detail := ""
	if wantError == "" {
		want.row(1).draining = m.target
		source := want.podOn(1, m.current)
		source.serving, source.waitForServing = false, true
		detail = "component=engine index=1"
	}
	event := TimelineEvent{ID: SurgeSourceDraining, Args: EventArgs{Component: "engine", Index: ptr.To(int32(1))}}
	checkEventResult(t, d, event, detail, wantError)
	if !reflect.DeepEqual(m.rows, want.rows) || !reflect.DeepEqual(m.pods, want.pods) {
		t.Fatal("source drain changed different rows or pods than its replica approved")
	}
}
