package replay

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/dump"
	"k8s.io/apimachinery/pkg/util/intstr"
	clocktesting "k8s.io/utils/clock/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/revision"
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

// The rows distinguish a nil environment list from an empty list in the projected pod.
type projectedTemplate struct {
	Leader, Worker *projectedPod
	WorkerSize     int32
	TopologyKey    string
	Protocol       string
	HasMeta        bool
}

type projectedPod struct {
	Scheduler      string
	NodeSelector   map[string]string
	Containers     []projectedContainer
	InitContainers []string
	Volumes        []string
}

type projectedContainer struct {
	Name, Image string
	Command     []string
	Args        []string
	Env         []corev1.EnvVar
	Ports       []corev1.ContainerPort
}

func summarizeTemplate(template revision.Template) projectedTemplate {
	return projectedTemplate{
		Leader: summarizePod(template.PodSpec), Worker: summarizePod(template.WorkerPodSpec),
		WorkerSize: template.WorkerSize, TopologyKey: template.TopologyKey,
		Protocol: template.PairingProtocol, HasMeta: template.Meta != nil,
	}
}

func summarizePod(spec *corev1.PodSpec) *projectedPod {
	if spec == nil {
		return nil
	}
	pod := &projectedPod{Scheduler: spec.SchedulerName, NodeSelector: spec.NodeSelector}
	for _, container := range spec.Containers {
		args := container.Args
		if len(args) == 0 {
			args = nil
		}
		pod.Containers = append(pod.Containers, projectedContainer{
			Name: container.Name, Image: container.Image, Command: container.Command,
			Args: args, Env: container.Env, Ports: container.Ports,
		})
	}
	for _, container := range spec.InitContainers {
		pod.InitContainers = append(pod.InitContainers, container.Name)
	}
	for _, volume := range spec.Volumes {
		pod.Volumes = append(pod.Volumes, volume.Name)
	}
	return pod
}

func runnerPod(scheduler, name, image string, env []corev1.EnvVar, args []string) *projectedPod {
	return &projectedPod{Scheduler: scheduler, Containers: []projectedContainer{{
		Name: name, Image: image, Args: args, Env: env,
		Ports: []corev1.ContainerPort{{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}},
	}}}
}

func singleTemplate(scheduler, name, image string, env []corev1.EnvVar, args []string) projectedTemplate {
	return projectedTemplate{Leader: runnerPod(scheduler, name, image, env, args)}
}

func gangTemplate(size int32, scheduler, name, image string, env []corev1.EnvVar, args []string) projectedTemplate {
	return projectedTemplate{
		Leader: runnerPod(scheduler, name, image, env, args),
		Worker: runnerPod(scheduler, name, image, env, args), WorkerSize: size,
	}
}

type projectionRow struct {
	name string
	// component defaults to the engine when a row leaves it empty.
	component     v1beta1.ComponentType
	state         ComponentState
	containerName string
	// The service declaration supplies the scheduler. The fixture supplies
	// the runner. Each row can omit either source.
	scheduler, runtimeImage, recordedImage string
	runtimeEnv                             []corev1.EnvVar
	runtimeArgs                            []string
	noFixture, noServiceRuntime            bool
	editService                            func(*v1beta1.InferenceService)
	editDriver                             func(*driver)
	wantMarshalError                       bool
	want                                   projectedTemplate
	wantError                              string
}

func (row projectionRow) build(t *testing.T) (*driver, *v1beta1.InferenceService, v1beta1.ComponentType) {
	t.Helper()
	component := row.component
	if component == "" {
		component = v1beta1.EngineComponent
	}
	replayDriver := &driver{
		service: ServiceState{
			ContainerName: row.containerName,
			Components:    map[string]ComponentState{string(component): row.state},
		},
		members: map[v1beta1.ComponentType]*member{component: {
			component: component, workers: row.state.Workers,
			workerImage: row.state.Image, workerEnv: row.state.Env,
			workerFromRuntime: row.state.Image == "" && !row.noFixture && row.runtimeImage != "",
		}},
	}
	if (row.scheduler != "" || row.runtimeImage != "") && !row.noServiceRuntime {
		replayDriver.service.Runtime = &RuntimeState{Image: row.runtimeImage, SchedulerName: row.scheduler}
	}
	if row.runtimeImage != "" && !row.noFixture {
		runner := corev1.Container{Name: string(component), Image: row.runtimeImage, Env: row.runtimeEnv, Args: row.runtimeArgs}
		recorded := runner
		if row.recordedImage != "" {
			recorded.Image = row.recordedImage
		}
		replayDriver.runtime = &runtimeFixture{
			name: "runtime-a", schedulerName: row.scheduler,
			live:     map[v1beta1.ComponentType]corev1.Container{component: runner},
			recorded: map[v1beta1.ComponentType]corev1.Container{component: recorded},
		}
		if row.recordedImage != "" {
			follows := false
			replayDriver.runtime.autoSync = &follows
		}
	}
	isvc := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc-a", Namespace: "ns-a"}, Spec: replayDriver.isvcSpec(),
	}
	if failure := replayDriver.setPushedRunners(&isvc.Spec); failure != nil {
		t.Fatal(failure)
	}
	if row.editDriver != nil {
		row.editDriver(replayDriver)
	}
	if row.editService != nil {
		row.editService(isvc)
	}
	return replayDriver, isvc, component
}

func TestProjectionTemplate(t *testing.T) {
	rows := projectionSinglePodRows()
	rows = append(rows, projectionGangRows()...)
	rows = append(rows, projectionMergedRows()...)
	rows = append(rows, projectionSourceRows()...)
	rows = append(rows, projectionMergeErrorRows()...)
	rows = append(rows, projectionRenderErrorRows()...)
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			d, isvc, component := row.build(t)
			serviceBefore := isvc.DeepCopy()
			stateBefore := dump.ForHash(d.service.Components[string(component)])
			tmpl, err := d.projectionTemplate(isvc, component)
			if got := errorText(err); got != row.wantError {
				t.Fatalf("error = %q, want %q", got, row.wantError)
			}
			var cause *json.MarshalerError
			if row.wantMarshalError && !errors.As(err, &cause) {
				t.Fatalf("merge or conversion error lost its JSON cause: %v", err)
			}
			if got := summarizeTemplate(tmpl); !reflect.DeepEqual(got, row.want) {
				t.Fatalf("template = %+v, want %+v", got, row.want)
			}
			if !equality.Semantic.DeepEqual(isvc, serviceBefore) {
				t.Fatal("the projection changed the service it read")
			}
			if got := dump.ForHash(d.service.Components[string(component)]); got != stateBefore {
				t.Fatalf("the projection changed the component state to %+v", got)
			}
		})
	}
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

var (
	serviceEnv = []corev1.EnvVar{{Name: "MODE", Value: "service"}}
	runtimeEnv = []corev1.EnvVar{{Name: "MODE", Value: "runtime"}}
)

func projectionSinglePodRows() []projectionRow {
	return []projectionRow{
		{
			name:  "a single pod with no runtime and no scheduler reads no service pod fields",
			state: ComponentState{Replicas: 1, Image: "example.com/{{.Name}}:v1", Env: serviceEnv},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.PodSpec.NodeSelector = map[string]string{"zone": "a"}
				isvc.Spec.Engine.PodSpec.SchedulerName = "own-scheduler"
				isvc.Spec.Engine.PodSpec.Containers = []corev1.Container{{Name: "side", Image: "example.com/side:v1"}}
			},
			want: singleTemplate("", "main", "example.com/{{.Name}}:v1", serviceEnv, nil),
		},
		{
			name:  "a single pod with no runtime keeps an empty environment list empty",
			state: ComponentState{Replicas: 1, Image: "example.com/service:v1", Env: []corev1.EnvVar{}},
			want:  singleTemplate("", "main", "example.com/service:v1", []corev1.EnvVar{}, nil),
		},
		{
			name:          "a single pod uses the container name the service declares",
			state:         ComponentState{Replicas: 1, Image: "example.com/service:v1"},
			containerName: "runner-a",
			want:          singleTemplate("", "runner-a", "example.com/service:v1", nil, nil),
		},
		{
			name:  "a pushed single runner renders the service name in its image",
			state: ComponentState{Replicas: 1, Image: "example.com/{{.Name}}:v1", Env: serviceEnv, singleRunner: true},
			want:  singleTemplate("", "main", "example.com/svc-a:v1", serviceEnv, nil),
		},
		{
			name:         "a single pod inherits the runtime image environment arguments and scheduler",
			state:        ComponentState{Replicas: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: runtimeEnv, runtimeArgs: []string{"--run"},
			want: singleTemplate("example-scheduler", "main", "example.com/runtime:v1", runtimeEnv, []string{"--run"}),
		},
		{
			name:         "a single pod service image and environment win over the runtime",
			state:        ComponentState{Replicas: 1, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: runtimeEnv, runtimeArgs: []string{"--run"},
			want: singleTemplate("example-scheduler", "main", "example.com/service:v1", serviceEnv, []string{"--run"}),
		},
		{
			name:         "a pushed decoder runner inherits the runtime image and arguments",
			component:    v1beta1.DecoderComponent,
			state:        ComponentState{Replicas: 1, Env: serviceEnv, singleRunner: true},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: runtimeEnv, runtimeArgs: []string{"--run"},
			want: singleTemplate("example-scheduler", "main", "example.com/runtime:v1", serviceEnv, []string{"--run"}),
		},
		{
			name:         "a router single pod inherits the runtime runner",
			component:    v1beta1.RouterComponent,
			state:        ComponentState{Replicas: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: runtimeEnv, runtimeArgs: []string{"--route"},
			want: singleTemplate("example-scheduler", "main", "example.com/runtime:v1", runtimeEnv, []string{"--route"}),
		},
		{
			name:         "the scheduler comes from the runtime the service declares",
			state:        ComponentState{Replicas: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editDriver: func(d *driver) {
				d.runtime.schedulerName = "fixture-scheduler"
			},
			want: singleTemplate("example-scheduler", "main", "example.com/runtime:v1", nil, nil),
		},
		{
			name:             "a runtime fixture alone gives a single pod no scheduler",
			state:            ComponentState{Replicas: 1},
			scheduler:        "example-scheduler",
			runtimeImage:     "example.com/runtime:v1",
			noServiceRuntime: true,
			want:             singleTemplate("", "main", "example.com/runtime:v1", nil, nil),
		},
	}
}

func projectionGangRows() []projectionRow {
	return []projectionRow{
		{
			name: "an engine gang with no runtime runs the service image on leader and workers",
			state: ComponentState{Replicas: 1, Workers: 2, Image: "example.com/service:v1", Env: serviceEnv,
				Annotations: map[string]string{"release": "two"}},
			want: gangTemplate(2, "", "ome-container", "example.com/service:v1", serviceEnv, nil),
		},
		{
			name:      "a decoder gang with no runtime runs the service image on leader and workers",
			component: v1beta1.DecoderComponent,
			state:     ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1", Env: serviceEnv},
			want:      gangTemplate(1, "", "ome-container", "example.com/service:v1", serviceEnv, nil),
		},
		{
			name:         "an engine gang inherits a runtime image and scheduler",
			state:        ComponentState{Replicas: 1, Workers: 2},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			want:         gangTemplate(2, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, nil),
		},
		{
			name:         "a decoder gang inherits a runtime image and scheduler",
			component:    v1beta1.DecoderComponent,
			state:        ComponentState{Replicas: 1, Workers: 3},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			want:         gangTemplate(3, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, nil),
		},
		{
			name:         "a gang service image and environment win over a runtime image",
			state:        ComponentState{Replicas: 1, Workers: 2, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			want:         gangTemplate(2, "example-scheduler", "ome-container", "example.com/service:v1", serviceEnv, nil),
		},
		{
			name:         "a gang inherits a runtime environment on leader and workers",
			state:        ComponentState{Replicas: 1, Workers: 2},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: runtimeEnv,
			want: gangTemplate(2, "example-scheduler", "ome-container", "example.com/runtime:v1", runtimeEnv, nil),
		},
		{
			name:         "a gang inherits runtime arguments on leader and workers",
			state:        ComponentState{Replicas: 1, Workers: 2},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeArgs: []string{"--run"},
			want: gangTemplate(2, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, []string{"--run"}),
		},
		{
			name:         "a gang with an empty runtime environment list inherits the runtime image",
			state:        ComponentState{Replicas: 1, Workers: 2},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeEnv: []corev1.EnvVar{},
			want: gangTemplate(2, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, nil),
		},
		{
			name:         "a gang that does not follow the runtime inherits its recorded image",
			state:        ComponentState{Replicas: 1, Workers: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v2", recordedImage: "example.com/runtime:v1",
			want: gangTemplate(1, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, nil),
		},
	}
}

func projectionMergedRows() []projectionRow {
	zone := map[string]string{"zone": "a"}
	gangFields := gangTemplate(1, "example-scheduler", "ome-container", "example.com/service:v1", nil, nil)
	gangFields.Leader.Scheduler = "leader-scheduler"
	gangFields.Leader.NodeSelector = zone
	gangFields.Worker.NodeSelector = zone
	singleFields := singleTemplate("own-scheduler", "main", "example.com/service:v1", serviceEnv, nil)
	singleFields.Leader.NodeSelector = zone
	singleFields.Leader.Volumes = []string{"data"}
	singleFields.Leader.InitContainers = []string{"init"}
	return []projectionRow{
		{
			name:         "a gang keeps service pod fields and a leader scheduler of its own",
			state:        ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1"},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.PodSpec.NodeSelector = zone
				isvc.Spec.Engine.Leader.PodSpec.SchedulerName = "leader-scheduler"
			},
			want: gangFields,
		},
		{
			name:          "a gang uses the container name the service declares",
			state:         ComponentState{Replicas: 1, Workers: 1},
			containerName: "runner-a",
			scheduler:     "example-scheduler",
			runtimeImage:  "example.com/runtime:v1",
			want:          gangTemplate(1, "example-scheduler", "runner-a", "example.com/runtime:v1", nil, nil),
		},
		{
			name:         "a gang renders the service name in a runtime image with no scheduler",
			state:        ComponentState{Replicas: 1, Workers: 1},
			runtimeImage: "example.com/{{.Name}}:v1",
			want:         gangTemplate(1, "", "ome-container", "example.com/svc-a:v1", nil, nil),
		},
		{
			name:      "a single pod with a scheduler keeps service pod fields and its own containers",
			state:     ComponentState{Replicas: 1, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler: "example-scheduler", noFixture: true,
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.PodSpec.NodeSelector = zone
				isvc.Spec.Engine.PodSpec.SchedulerName = "own-scheduler"
				isvc.Spec.Engine.PodSpec.Volumes = []corev1.Volume{{Name: "data"}}
				isvc.Spec.Engine.PodSpec.InitContainers = []corev1.Container{{Name: "init", Image: "example.com/init:v1"}}
				isvc.Spec.Engine.PodSpec.Containers = []corev1.Container{{Name: "side", Image: "example.com/side:v1"}}
			},
			want: singleFields,
		},
		{
			name:      "a single pod with a scheduler renders no image placeholder",
			state:     ComponentState{Replicas: 1, Image: "example.com/{{unknown}}:v1", Env: serviceEnv},
			scheduler: "example-scheduler", noFixture: true,
			want: singleTemplate("example-scheduler", "main", "example.com/{{unknown}}:v1", serviceEnv, nil),
		},
		{
			name:         "a negative worker count with a scheduler projects one pod",
			state:        ComponentState{Replicas: 1, Workers: -1, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			want:         singleTemplate("example-scheduler", "main", "example.com/service:v1", serviceEnv, nil),
		},
		{
			name:  "a negative worker count with no scheduler projects one pod",
			state: ComponentState{Replicas: 1, Workers: -2, Image: "example.com/service:v1", Env: serviceEnv},
			want:  singleTemplate("", "main", "example.com/service:v1", serviceEnv, nil),
		},
		{
			name:      "an encoder single pod with a scheduler keeps its own containers",
			component: v1beta1.EncoderComponent,
			state:     ComponentState{Replicas: 1, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler: "example-scheduler", noFixture: true,
			want: singleTemplate("example-scheduler", "main", "example.com/service:v1", serviceEnv, nil),
		},
	}
}

func projectionSourceRows() []projectionRow {
	return []projectionRow{
		{
			name:         "a gang with no service runners inherits the runtime image alone",
			state:        ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1", Env: serviceEnv},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Leader.Runner = nil
				isvc.Spec.Engine.Worker.Runner = nil
			},
			want: gangTemplate(1, "example-scheduler", "ome-container", "example.com/runtime:v1", nil, nil),
		},
		{
			name:         "a negative worker count with no service image projects the runtime image",
			state:        ComponentState{Replicas: 1, Workers: -1, Env: serviceEnv},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			want:         singleTemplate("example-scheduler", "main", "example.com/runtime:v1", serviceEnv, nil),
		},
	}
}

// A probe port of no known kind is the one input the merge cannot write as
// JSON, so it reaches the merge and conversion errors.
func unwriteableProbe() *corev1.Probe {
	return &corev1.Probe{ProbeHandler: corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Port: intstr.IntOrString{Type: intstr.Type(99)}},
	}}
}

const unwriteablePort = `json: error calling MarshalJSON for type intstr.IntOrString: impossible IntOrString.Type`

func projectionMergeErrorRows() []projectionRow {
	return []projectionRow{
		{
			name:      "a pushed single runner with an unknown placeholder returns no template",
			state:     ComponentState{Replicas: 1, Image: "example.com/{{unknown}}:v1", singleRunner: true},
			wantError: `failed to replace placeholders in container: template: container-tmpl:1: function "unknown" not defined`,
		},
		{
			name:         "a gang runtime argument with an unknown placeholder returns no template",
			state:        ComponentState{Replicas: 1, Workers: 2},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1", runtimeArgs: []string{"{{unknown}}"},
			wantError: `failed to replace placeholders in worker container: template: container-tmpl:1: function "unknown" not defined`,
		},
		{
			name:  "a pushed runner merge error carries no replay prefix",
			state: ComponentState{Replicas: 1, Image: "example.com/service:v1", singleRunner: true},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Runner.ReadinessProbe = unwriteableProbe()
			},
			wantMarshalError: true,
			wantError:        "failed to merge engine specs: " + unwriteablePort,
		},
		{
			name:         "an engine gang merge error names the engine",
			state:        ComponentState{Replicas: 1, Workers: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Leader.Runner = &v1beta1.RunnerSpec{Container: corev1.Container{
					Name: "main", ReadinessProbe: unwriteableProbe(),
				}}
			},
			wantMarshalError: true,
			wantError:        "replay: merge runtime for engine: failed to merge engine specs: " + unwriteablePort,
		},
		{
			name:         "a decoder gang merge error names the decoder",
			component:    v1beta1.DecoderComponent,
			state:        ComponentState{Replicas: 1, Workers: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder.Leader.Runner = &v1beta1.RunnerSpec{Container: corev1.Container{
					Name: "main", ReadinessProbe: unwriteableProbe(),
				}}
			},
			wantMarshalError: true,
			wantError:        "replay: merge runtime for decoder: failed to merge decoder specs: " + unwriteablePort,
		},
		{
			name:         "an engine gang merge error in the decoder still names the engine first",
			state:        ComponentState{Replicas: 1, Workers: 1},
			scheduler:    "example-scheduler",
			runtimeImage: "example.com/runtime:v1",
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Decoder = &v1beta1.DecoderSpec{Leader: &v1beta1.LeaderSpec{}}
				isvc.Spec.Decoder.PodSpec.Containers = []corev1.Container{
					{Name: "main", ReadinessProbe: unwriteableProbe()},
				}
			},
			wantMarshalError: true,
			wantError:        "replay: merge runtime for engine: failed to merge decoder specs: " + unwriteablePort,
		},
	}
}

func projectionRenderErrorRows() []projectionRow {
	workerOnly := projectedTemplate{
		Worker: runnerPod("", "ome-container", "example.com/service:v1", nil, nil), WorkerSize: 2,
	}
	workerOnlyOne := workerOnly
	workerOnlyOne.WorkerSize = 1
	return []projectionRow{
		{
			name:  "a gang worker with no container returns no template",
			state: ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1"},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Worker.Runner = nil
			},
			wantError: "no containers found in worker pod spec",
		},
		{
			name:  "a gang leader with no container keeps the worker template",
			state: ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1"},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Leader.Runner = nil
			},
			want:      workerOnlyOne,
			wantError: "no containers found in pod spec and no runner spec provided",
		},
		{
			name:  "a gang worker placeholder error comes before the leader error",
			state: ComponentState{Replicas: 1, Workers: 1, Image: "example.com/service:v1"},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Leader.Runner.Args = []string{"{{leaderUnknown}}"}
				isvc.Spec.Engine.Worker.Runner.Args = []string{"{{workerUnknown}}"}
			},
			wantError: `failed to replace placeholders in worker container: template: container-tmpl:1: function "workerUnknown" not defined`,
		},
		{
			name:  "a gang leader placeholder error keeps the worker template",
			state: ComponentState{Replicas: 1, Workers: 2, Image: "example.com/service:v1"},
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.Leader.Runner.Args = []string{"{{unknown}}"}
			},
			want:      workerOnly,
			wantError: `failed to replace placeholders in container: template: container-tmpl:1: function "unknown" not defined`,
		},
		{
			name:      "a single pod conversion error returns no leader template",
			state:     ComponentState{Replicas: 1, Image: "example.com/service:v1"},
			scheduler: "example-scheduler", noFixture: true,
			editService: func(isvc *v1beta1.InferenceService) {
				isvc.Spec.Engine.PodSpec.InitContainers = []corev1.Container{
					{Name: "init", ReadinessProbe: unwriteableProbe()},
				}
			},
			wantMarshalError: true,
			wantError:        "failed to marshal v1beta1.PodSpec: " + unwriteablePort,
		},
	}
}

// serviceReadClient counts the service reads a record makes and can refuse
// them, so a row states both the reads and the order they happen in.
type serviceReadClient struct {
	client.Client
	reads     []string
	err       error
	lastError error
}

func (c *serviceReadClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	c.reads = append(c.reads, key.Namespace+"/"+key.Name)
	c.lastError = c.err
	if c.lastError == nil {
		c.lastError = c.Client.Get(ctx, key, obj, opts...)
	}
	return c.lastError
}

type recordRow struct {
	name string
	// component defaults to the engine and protocol to proto-a. A protocol
	// of "-" declares no pairing protocol.
	component                     v1beta1.ComponentType
	protocol                      string
	stale, readFails, liveMissing bool
	// desired, target and pending name a known version, or stay empty for
	// none. versions lists the known versions the member holds, in order.
	desired, target, pending string
	versions                 []string
	editLiveSpec             func(*v1beta1.InferenceServiceSpec)
	editServiceSpec          func(*v1beta1.InferenceServiceSpec)
	editState                func(*ComponentState)
	editTemplate             func(*revision.Template)
	wantError                string
	wantReads                int
	// wantDesired, wantTarget and wantPending name a known version, the
	// version the record creates as "new", or stay empty for none.
	wantDesired, wantTarget, wantPending string
	wantVersions                         []string
	// wantDeclaredImage and wantDeclaredEnv are the service runner kept on
	// the desired version. Both empty means it keeps no service runner.
	wantDeclaredImage string
	wantDeclaredEnv   []corev1.EnvVar
}

type recordFixture struct {
	driver    *driver
	member    *member
	service   *v1beta1.InferenceService
	template  revision.Template
	component v1beta1.ComponentType
	reads     *serviceReadClient
	known     map[string]*memberVersion
	current   *memberVersion
}

func recordTemplate() revision.Template {
	return revision.Template{
		PodSpec: &corev1.PodSpec{Containers: []corev1.Container{{
			Name: "main", Image: "example.com/service:v2", Env: serviceEnv, Args: []string{"--leader"},
		}}},
		WorkerPodSpec: &corev1.PodSpec{Containers: []corev1.Container{{
			Name: "main", Image: "example.com/worker:v2",
			Env: []corev1.EnvVar{{Name: "MODE", Value: "worker"}}, Args: []string{"--worker"},
		}}},
		WorkerSize: 1,
	}
}

func recordSpec(component v1beta1.ComponentType, protocol string) v1beta1.InferenceServiceSpec {
	spec := v1beta1.InferenceServiceSpec{}
	v1beta1.DeclareRole(&spec, component)
	if protocol != "-" {
		value := protocol
		spec.Rollout = &v1beta1.RolloutSpec{PairingProtocol: &value}
	}
	return spec
}

func (row recordRow) effectiveProtocol(component v1beta1.ComponentType) string {
	protocol := row.protocol
	if protocol == "" {
		protocol = "proto-a"
	}
	if protocol == "-" {
		return ""
	}
	if role, _ := v1beta1.RoleOf(component); !role.Pairs {
		return ""
	}
	return protocol
}

func (row recordRow) build(t *testing.T) recordFixture {
	t.Helper()
	component := row.component
	if component == "" {
		component = v1beta1.EngineComponent
	}
	protocol := row.protocol
	if protocol == "" {
		protocol = "proto-a"
	}
	state := ComponentState{
		Replicas: 1, Workers: 1, Image: "example.com/service:v2", Env: serviceEnv,
		Annotations: map[string]string{"release": "two"},
	}
	if row.editState != nil {
		row.editState(&state)
	}
	template := recordTemplate()
	if row.editTemplate != nil {
		row.editTemplate(&template)
	}
	matching := &memberVersion{
		image: "example.com/service:v2", env: serviceEnv, args: []string{"--leader"},
		workerImage: "example.com/worker:v2",
		workerEnv:   []corev1.EnvVar{{Name: "MODE", Value: "worker"}}, workerArgs: []string{"--worker"},
		protocol: row.effectiveProtocol(component), annotations: map[string]string{"release": "two"},
	}
	known := map[string]*memberVersion{
		"old":        {image: "example.com/service:v1"},
		"targetOld":  {image: "example.com/target:v1"},
		"pendingOld": {image: "example.com/pending:v1"},
		"matching":   matching,
	}
	current := &memberVersion{image: "example.com/current:v1"}
	componentMember := &member{component: component, workers: 1, current: current}
	componentMember.desired, componentMember.target, componentMember.pendingTarget = known[row.desired], known[row.target], known[row.pending]
	for _, name := range row.versions {
		componentMember.versions = append(componentMember.versions, known[name])
	}
	store, reads := row.buildCluster(t, component, protocol)
	driverProtocol := "proto-driver"
	replayDriver := &driver{
		opts: DefaultOptions(), cluster: store,
		service: ServiceState{
			Components:      map[string]ComponentState{string(component): state},
			PairingProtocol: &driverProtocol,
		},
		members: map[v1beta1.ComponentType]*member{component: componentMember},
	}
	serviceSpec := recordSpec(component, protocol)
	if row.editServiceSpec != nil {
		row.editServiceSpec(&serviceSpec)
	}
	service := &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{
			Name: "svc-a", Namespace: "ns-a", Generation: 3,
			Labels: map[string]string{"copy": "cached"},
		},
		Spec: serviceSpec,
	}
	return recordFixture{
		driver: replayDriver, member: componentMember, service: service, template: template,
		component: component, reads: reads, known: known, current: current,
	}
}

// buildCluster is the store a stale pass reads the live service from, with
// its reads counted and refused when the row says so.
func (row recordRow) buildCluster(t *testing.T, component v1beta1.ComponentType, protocol string) (*cluster, *serviceReadClient) {
	t.Helper()
	store, err := newCluster(clocktesting.NewFakeClock(DefaultOptions().Start))
	if err != nil {
		t.Fatal(err)
	}
	liveSpec := recordSpec(component, protocol)
	if row.editLiveSpec != nil {
		row.editLiveSpec(&liveSpec)
	}
	if row.liveMissing {
		store.cli = store.clientWith()
	} else {
		store.cli = store.clientWith(&v1beta1.InferenceService{
			ObjectMeta: metav1.ObjectMeta{
				Name: "svc-a", Namespace: "ns-a", Generation: 7,
				Labels: map[string]string{"copy": "live"},
			},
			Spec: liveSpec,
		})
	}
	reads := &serviceReadClient{Client: store.cli}
	if row.readFails {
		reads.err = errors.New("read refused")
	}
	store.cli, store.stalePass = reads, row.stale
	return store, reads
}

func (fixture recordFixture) versionName(version *memberVersion) string {
	if version == nil {
		return ""
	}
	for name, known := range fixture.known {
		if version == known {
			return name
		}
	}
	if version == fixture.current {
		return "current"
	}
	return "new"
}

func (fixture recordFixture) versionNames(versions []*memberVersion) []string {
	if len(versions) == 0 {
		return nil
	}
	names := make([]string, 0, len(versions))
	for _, version := range versions {
		names = append(names, fixture.versionName(version))
	}
	return names
}

// A version the record creates or reuses as desired carries the template
// leader and worker, the service pairing protocol and the component
// annotations. A template with no worker gives the worker fields no value.
func (row recordRow) checkDesired(t *testing.T, fixture recordFixture) {
	t.Helper()
	desired := fixture.member.desired
	if desired == nil || (row.wantDesired != "new" && row.wantDesired != "matching") {
		return
	}
	leader := fixture.template.PodSpec.Containers[0]
	var worker corev1.Container
	if fixture.template.WorkerPodSpec != nil {
		worker = fixture.template.WorkerPodSpec.Containers[0]
	}
	want := memberVersion{
		image: leader.Image, env: leader.Env, args: leader.Args,
		workerImage: worker.Image, workerEnv: worker.Env, workerArgs: worker.Args,
		protocol: row.effectiveProtocol(fixture.component), annotations: map[string]string{"release": "two"},
	}
	if row.wantDeclaredImage != "" || row.wantDeclaredEnv != nil {
		want.declaredRunner = &corev1.Container{Image: row.wantDeclaredImage, Env: row.wantDeclaredEnv}
	}
	if !reflect.DeepEqual(*desired, want) {
		t.Fatalf("desired version = %+v, want %+v", *desired, want)
	}
}

func TestRecordGangTemplate(t *testing.T) {
	rows := recordStaleRows()
	rows = append(rows, recordTargetRows()...)
	rows = append(rows, recordVersionRows()...)
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) { row.check(t) })
	}
}

func (row recordRow) check(t *testing.T) {
	t.Helper()
	f := row.build(t)
	serviceBefore := f.service.DeepCopy()
	templateBefore := dump.ForHash(f.template)
	stateBefore := dump.ForHash(f.driver.service.Components[string(f.component)])
	err := f.driver.recordGangTemplate(t.Context(), f.service, f.component, f.template)
	if got := errorText(err); got != row.wantError {
		t.Fatalf("error = %q, want %q", got, row.wantError)
	}
	if cause := f.reads.lastError; cause != nil && !errors.Is(err, cause) {
		t.Fatalf("record error %v lost the service read error %v", err, cause)
	}
	row.checkReads(t, f)
	got := []string{
		f.versionName(f.member.desired), f.versionName(f.member.target),
		f.versionName(f.member.pendingTarget),
	}
	want := []string{row.wantDesired, row.wantTarget, row.wantPending}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("desired, target and pending = %v, want %v", got, want)
	}
	if got := f.versionNames(f.member.versions); !reflect.DeepEqual(got, row.wantVersions) {
		t.Fatalf("versions = %v, want %v", got, row.wantVersions)
	}
	if f.member.current != f.current || f.member.workers != 1 {
		t.Fatal("the record changed the current version or the worker count")
	}
	row.checkDesired(t, f)
	if !equality.Semantic.DeepEqual(f.service, serviceBefore) {
		t.Fatal("the record changed the service it read")
	}
	if got := dump.ForHash(f.template); got != templateBefore {
		t.Fatal("the record changed the template it read")
	}
	if got := dump.ForHash(f.driver.service.Components[string(f.component)]); got != stateBefore {
		t.Fatal("the record changed the component state")
	}
}

func (row recordRow) checkReads(t *testing.T, fixture recordFixture) {
	t.Helper()
	if len(fixture.reads.reads) != row.wantReads {
		t.Fatalf("service reads = %v, want %d reads", fixture.reads.reads, row.wantReads)
	}
	for _, read := range fixture.reads.reads {
		if read != "ns-a/svc-a" {
			t.Fatalf("service read = %q, want ns-a/svc-a", read)
		}
	}
}

func recordStaleRows() []recordRow {
	otherProtocol := func(spec *v1beta1.InferenceServiceSpec) {
		protocol := "proto-b"
		spec.Rollout.PairingProtocol = &protocol
	}
	cpu := func(value string) func(*v1beta1.InferenceServiceSpec) {
		return func(spec *v1beta1.InferenceServiceSpec) {
			limits := corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(value)}
			runner := corev1.Container{Name: "main", Resources: corev1.ResourceRequirements{Limits: limits}}
			spec.Engine.PodSpec.Containers = []corev1.Container{runner}
		}
	}
	return []recordRow{
		{
			name:      "a fresh pass records with no service read even when a read would fail",
			readFails: true, editLiveSpec: otherProtocol,
			desired: "old", versions: []string{"old"},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:  "a stale pass with the live spec records after one service read",
			stale: true, desired: "old", versions: []string{"old"},
			wantReads: 1, wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:  "a stale pass with another pairing protocol records nothing",
			stale: true, editLiveSpec: otherProtocol,
			desired: "old", target: "targetOld", versions: []string{"old", "targetOld"},
			wantReads: 1, wantDesired: "old", wantTarget: "targetOld",
			wantVersions: []string{"old", "targetOld"},
		},
		{
			name:  "a stale pass with another engine scheduler records nothing",
			stale: true,
			editLiveSpec: func(spec *v1beta1.InferenceServiceSpec) {
				spec.Engine.PodSpec.SchedulerName = "other-scheduler"
			},
			desired: "old", versions: []string{"old"},
			wantReads: 1, wantDesired: "old", wantVersions: []string{"old"},
		},
		{
			name:     "a stale pass reads an empty rollout block as another spec",
			protocol: "-", stale: true,
			editLiveSpec: func(spec *v1beta1.InferenceServiceSpec) {
				spec.Rollout = &v1beta1.RolloutSpec{}
			},
			desired: "old", versions: []string{"old"},
			wantReads: 1, wantDesired: "old", wantVersions: []string{"old"},
		},
		{
			name:  "a stale pass reads equal quantities in another form as the live spec",
			stale: true, editLiveSpec: cpu("1000m"), editServiceSpec: cpu("1"),
			desired: "old", versions: []string{"old"},
			wantReads: 1, wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:  "a stale pass service read error records nothing",
			stale: true, readFails: true,
			desired: "old", target: "targetOld", pending: "pendingOld",
			versions:  []string{"old", "targetOld", "pendingOld"},
			wantError: "replay: read service: read refused", wantReads: 1,
			wantDesired: "old", wantTarget: "targetOld", wantPending: "pendingOld",
			wantVersions: []string{"old", "targetOld", "pendingOld"},
		},
		{
			name:  "a stale pass with no live service records nothing",
			stale: true, liveMissing: true,
			desired: "old", versions: []string{"old"},
			wantError: `replay: read service: inferenceservices.ome.io "svc-a" not found`, wantReads: 1,
			wantDesired: "old", wantVersions: []string{"old"},
		},
		{
			name:  "a stale pass with another spec creates no version and keeps no service runner",
			stale: true, editLiveSpec: otherProtocol,
			editState: func(state *ComponentState) { state.Image = "example.com/other:v9" },
			desired:   "matching", versions: []string{"matching"},
			wantReads: 1, wantDesired: "matching", wantVersions: []string{"matching"},
		},
	}
}

func recordTargetRows() []recordRow {
	return []recordRow{
		{
			name:        "a new desired version with no target and no pending target stays desired alone",
			desired:     "old",
			versions:    []string{"old"},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:    "a new desired version beside a target also becomes the pending target",
			desired: "old", target: "targetOld",
			versions:    []string{"old", "targetOld"},
			wantDesired: "new", wantTarget: "targetOld", wantPending: "new",
			wantVersions: []string{"old", "targetOld", "new"},
		},
		{
			name:    "a new desired version replaces a pending target with no target beside it",
			desired: "old", pending: "pendingOld",
			versions:    []string{"old", "pendingOld"},
			wantDesired: "new", wantPending: "new",
			wantVersions: []string{"old", "pendingOld", "new"},
		},
		{
			name:    "a new desired version replaces a pending target and keeps the target",
			desired: "old", target: "targetOld", pending: "pendingOld",
			versions:    []string{"old", "targetOld", "pendingOld"},
			wantDesired: "new", wantTarget: "targetOld", wantPending: "new",
			wantVersions: []string{"old", "targetOld", "pendingOld", "new"},
		},
		{
			name:        "a member with no desired version records the template beside its target",
			target:      "targetOld",
			versions:    []string{"targetOld"},
			wantDesired: "new", wantTarget: "targetOld", wantPending: "new",
			wantVersions: []string{"targetOld", "new"},
		},
		{
			name:    "the template version already desired leaves target and pending alone",
			desired: "matching", target: "targetOld",
			versions:    []string{"matching", "targetOld"},
			wantDesired: "matching", wantTarget: "targetOld",
			wantVersions: []string{"matching", "targetOld"},
		},
		{
			name:    "the template version already desired beside a pending target leaves it alone",
			desired: "matching", pending: "pendingOld",
			versions:    []string{"matching", "pendingOld"},
			wantDesired: "matching", wantPending: "pendingOld",
			wantVersions: []string{"matching", "pendingOld"},
		},
		{
			name:    "projecting the active target replaces a different desired and pending version",
			desired: "old", target: "matching", pending: "old",
			versions:    []string{"old", "matching"},
			wantDesired: "matching", wantTarget: "matching", wantPending: "matching",
			wantVersions: []string{"old", "matching"},
		},
		{
			name:    "a known template version that is not desired is reused with no new version",
			desired: "old", target: "targetOld",
			versions:    []string{"matching", "old", "targetOld"},
			wantDesired: "matching", wantTarget: "targetOld", wantPending: "matching",
			wantVersions: []string{"matching", "old", "targetOld"},
		},
	}
}

func recordVersionRows() []recordRow {
	return []recordRow{
		{
			name:     "a template with no worker records no worker image environment or arguments",
			desired:  "old",
			versions: []string{"old"},
			editTemplate: func(template *revision.Template) {
				template.WorkerPodSpec = nil
				template.WorkerSize = 0
			},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:     "the pairing protocol comes from the service in hand",
			protocol: "proto-b",
			desired:  "old", versions: []string{"old"},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:     "a service with no pairing protocol records no protocol",
			protocol: "-",
			desired:  "old", versions: []string{"old"},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:      "a decoder gang records its template and pairing protocol",
			component: v1beta1.DecoderComponent,
			desired:   "old", target: "targetOld",
			versions:    []string{"old", "targetOld"},
			wantDesired: "new", wantTarget: "targetOld", wantPending: "new",
			wantVersions: []string{"old", "targetOld", "new"},
		},
		{
			name:      "a router template records no pairing protocol",
			component: v1beta1.RouterComponent,
			desired:   "old", versions: []string{"old"},
			wantDesired: "new", wantVersions: []string{"old", "new"},
		},
		{
			name:     "a worker image change records a new version beside the matching leader",
			desired:  "matching",
			versions: []string{"matching"},
			editTemplate: func(template *revision.Template) {
				template.WorkerPodSpec.Containers[0].Image = "example.com/worker:v3"
			},
			wantDesired: "new", wantVersions: []string{"matching", "new"},
		},
		{
			name:     "a leader argument change records a new version beside the matching worker",
			desired:  "matching",
			versions: []string{"matching"},
			editTemplate: func(template *revision.Template) {
				template.PodSpec.Containers[0].Args = []string{"--other"}
			},
			wantDesired: "new", wantVersions: []string{"matching", "new"},
		},
		{
			name:    "the template version already desired still keeps another service runner",
			desired: "matching", target: "targetOld",
			versions: []string{"matching", "targetOld"},
			editState: func(state *ComponentState) {
				state.Image = "example.com/other:v9"
				state.Env = []corev1.EnvVar{{Name: "MODE", Value: "other"}}
			},
			wantDesired: "matching", wantTarget: "targetOld",
			wantVersions:      []string{"matching", "targetOld"},
			wantDeclaredImage: "example.com/other:v9",
			wantDeclaredEnv:   []corev1.EnvVar{{Name: "MODE", Value: "other"}},
		},
		{
			name:     "a new version keeps a service runner with no image of its own",
			desired:  "old",
			versions: []string{"old"},
			editState: func(state *ComponentState) {
				state.Image = ""
				state.Env = []corev1.EnvVar{{Name: "MODE", Value: "other"}}
			},
			wantDesired: "new", wantVersions: []string{"old", "new"},
			wantDeclaredEnv: []corev1.EnvVar{{Name: "MODE", Value: "other"}},
		},
	}
}
