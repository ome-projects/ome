package replay

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

const schedulerWalk = `scenario: group-edit-with-a-named-scheduler
cells: ["run/example-cell"]
initial:
  service:
    runtime: {image: registry.example.com/runtime:v1, schedulerName: example-scheduler}
    components:
      engine: {replicas: 12, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: "10%", maxSurge: 0}}}
      decoder: {replicas: 8, updateStrategy: {type: RecreatePod, rollingUpdate: {maxUnavailable: "10%", maxSurge: 0}}}
  replicas:
    engine: {nodeName: node-a}
    decoder: {nodeName: node-a}
timeline:
  - tick: 1
    events:
      - spec.planEdit: {groups: [{components: [engine, decoder], rollingUpdate: {}}]}
  - tick: 2
    events:
      - spec.revision[new]: {component: engine, image: registry.example.com/runtime:v2}
      - spec.revision[new]: {component: decoder, image: registry.example.com/runtime:v2}
  - tick: 3
  - tick: 4
    events:
      - member.recreateStarted: {component: engine, index: 0}
  - tick: 5
    events:
      - member.capacityLost[oldRevision]: {component: engine, index: 0, gone: true}
  - tick: 6
    events:
      - member.surgePodCreated: {component: engine, index: 0}
`

func TestRuntimeSchedulerReachesMemberPods(t *testing.T) {
	views := recreateViews(t, schedulerWalk)
	if len(views) != 6 {
		t.Fatalf("observed %d passes, want 6", len(views))
	}
	requireRecreatePlan(t, views[2], v1beta1.EngineComponent)
	observations := 0
	for _, view := range views {
		wantEngines := 12
		if view.Tick == 5 {
			wantEngines--
		}
		engines, decoders := len(view.Pods[v1beta1.EngineComponent]), len(view.Pods[v1beta1.DecoderComponent])
		if engines != wantEngines || decoders != 8 {
			t.Fatalf("tick %d has %d prefill and %d decode pods, want %d and 8", view.Tick, engines, decoders, wantEngines)
		}
		observations += engines + decoders
		for component, pods := range view.Pods {
			for _, runner := range view.Replicas[component].Spec.Runners {
				if name := runner.Template.Spec.SchedulerName; name != "example-scheduler" {
					t.Fatalf("tick %d %s template requests scheduler %q", view.Tick, component, name)
				}
			}
			for _, pod := range pods {
				if isReady(pod) && pod.Spec.NodeName == "" {
					t.Fatalf("tick %d: Ready pod %s has no assigned node", view.Tick, pod.Name)
				}
				if pod.Spec.SchedulerName != "example-scheduler" {
					t.Fatalf("tick %d pod %s requests scheduler %q", view.Tick, pod.Name, pod.Spec.SchedulerName)
				}
			}
		}
	}
	original := requirePodSet(t, views[0], firstEnginePod, 1)
	replacement := requirePodSet(t, views[5], firstEnginePod, 2)
	if isReady(replacement) {
		t.Fatalf("tick 6: replacement pod %s is already Ready", replacement.Name)
	}
	if replacement.UID == original.UID {
		t.Fatalf("original and replacement pods have the same UID %s", original.UID)
	}
	t.Logf("%d live pod observations across %d passes, including the replacement", observations, len(views))
}

func TestRuntimeSchedulerFollowsEachGangRunner(t *testing.T) {
	walk := strings.Replace(schedulerWalk, "engine: {replicas: 12,", "engine: {replicas: 12, workers: 1,", 1)
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(ctx, s.Timeline[0]); err != nil {
		t.Fatal(err)
	}
	m := d.members[v1beta1.EngineComponent]
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		t.Fatal(err)
	}
	for i := range ir.Spec.Runners {
		r := &ir.Spec.Runners[i]
		if r.Template.Spec.SchedulerName != "example-scheduler" {
			t.Fatalf("%s template has scheduler %q", r.Name, r.Template.Spec.SchedulerName)
		}
		if r.Name == v1beta1.RunnerNameWorker {
			r.Template.Spec.SchedulerName = "worker-scheduler"
		}
	}
	if err := d.cluster.cli.Update(ctx, ir); err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, p := range m.pods {
		if p.index == 0 {
			pod, err := d.renderPod(ctx, m, p)
			if err != nil {
				t.Fatal(err)
			}
			got[p.role] = pod.Spec.SchedulerName
		}
	}
	if len(got) != 2 || got["leader"] != "example-scheduler" || got["worker"] != "worker-scheduler" {
		t.Fatalf("gang 0 must render its two projected schedulers, got %v", got)
	}
}

// The replacement enters the store under a different scheduler before it becomes Ready.
type otherSchedulerOnCreate struct{ client.Client }

func (c otherSchedulerOnCreate) Create(ctx context.Context, obj client.Object, opts ...client.CreateOption) error {
	if pod, ok := obj.(*corev1.Pod); ok && pod.Name == firstEnginePod {
		pod.Spec.SchedulerName = "other-scheduler"
	}
	return c.Client.Create(ctx, obj, opts...)
}

func runWithWrongPodScheduler(t *testing.T, walk string) (*driver, error) {
	t.Helper()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		t.Fatal(err)
	}
	d.cluster.cli = otherSchedulerOnCreate{d.cluster.cli}
	last := len(s.Timeline) - 1
	for _, tick := range s.Timeline[:last] {
		if err := d.runTick(ctx, tick); err != nil {
			t.Fatal(err)
		}
	}
	return d, d.runTick(ctx, s.Timeline[last])
}

func TestRuntimeSchedulerRejectsOneWrongPodOnALaterPass(t *testing.T) {
	_, err := runWithWrongPodScheduler(t, schedulerWalk)
	if err == nil {
		t.Fatal("tick 6 accepted the replacement pod under the wrong scheduler")
	}
	for _, want := range []string{"tick 6", firstEnginePod, "other-scheduler", "example-scheduler"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error %q does not identify %q", err, want)
		}
	}
	t.Log(err)
}

func TestRuntimeSchedulerSkipsADeletingPod(t *testing.T) {
	walk := schedulerWalk + "      - member.capacityLost[newRevision]: {component: engine, index: 0, gracePeriodSeconds: 30}\n"
	d, err := runWithWrongPodScheduler(t, walk)
	if err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: firstEnginePod}
	if err := d.cluster.cli.Get(t.Context(), key, pod); err != nil {
		t.Fatal(err)
	}
	if pod.DeletionTimestamp == nil || pod.Spec.SchedulerName != "other-scheduler" {
		t.Fatalf("expected a deleting pod under the other scheduler, got %v and %q", pod.DeletionTimestamp, pod.Spec.SchedulerName)
	}
}

func TestRuntimeSchedulerChecksReadyPodsOfItsService(t *testing.T) {
	for _, tc := range []struct {
		name, otherNamespace, otherService string
		omitScheduler, wantError           bool
	}{
		{name: "ready decoder", wantError: true},
		{name: "another namespace", otherNamespace: "ns-b"},
		{name: "another service", otherService: "svc-b"},
		{name: "runtime leaves the scheduler open", omitScheduler: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, err := Parse([]byte(schedulerWalk), Vocabulary{})
			if err != nil {
				t.Fatal(err)
			}
			if tc.omitScheduler {
				s.Initial.Service.Runtime.SchedulerName = ""
			}
			d, err := newDriver(t.Context(), s, Options{})
			if err != nil {
				t.Fatal(err)
			}
			if err := d.runTick(t.Context(), s.Timeline[0]); err != nil {
				t.Fatal(err)
			}
			pod := storeReadyDecoderWithOtherScheduler(t, d, tc.otherNamespace, tc.otherService)
			err = d.runTick(t.Context(), s.Timeline[1])
			if tc.wantError {
				if err == nil || !strings.Contains(err.Error(), "tick 2: pod "+pod.Name+" requests scheduler") {
					t.Fatalf("checking ready pod %s on tick 2 returned %v", pod.Name, err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func storeReadyDecoderWithOtherScheduler(t *testing.T, d *driver, otherNamespace, otherService string) *corev1.Pod {
	t.Helper()
	decoder := d.members[v1beta1.DecoderComponent]
	name := d.podName(decoder.component, decoder.pods[len(decoder.pods)-1])
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	pod := &corev1.Pod{}
	if err := d.cluster.cli.Get(t.Context(), key, pod); err != nil {
		t.Fatal(err)
	}
	if !isReady(pod) {
		t.Fatalf("decoder pod %s must be Ready", name)
	}
	switch {
	case otherNamespace != "":
		pod.Namespace = otherNamespace
	case otherService != "":
		pod.Name = otherService + "-" + name
		pod.Labels[constants.InferenceServicePodLabelKey] = otherService
	default:
		if err := d.cluster.cli.Delete(t.Context(), pod); err != nil {
			t.Fatal(err)
		}
	}
	pod.UID = ""
	pod.ResourceVersion = ""
	pod.Spec.SchedulerName = "other-scheduler"
	if err := d.cluster.cli.Create(t.Context(), pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func TestRuntimeEditRendersSelectedImages(t *testing.T) {
	text := runtimeEditWithSelection("components: [engine, decoder]")
	text = strings.Replace(text, ", image: registry.example.com/decoder:v1", "", 1)
	text = strings.Replace(text, "registry.example.com/runtime:v2", "'example.com/{{.Name}}:v2'", 1)
	s, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var checked int
	_, err = Run(t.Context(), s, Options{Observer: func(v TickView) {
		if v.Tick != 2 {
			return
		}
		want := "example.com/" + v.Service.Name + ":v2"
		for role, ir := range v.Replicas {
			checked++
			if image := projectedImage(ir); image != want {
				t.Errorf("%s replica image = %q, want %q", role, image, want)
			}
		}
	}})
	if err != nil || checked != 2 {
		t.Fatalf("read %d replica templates, want 2, error %v", checked, err)
	}
}
