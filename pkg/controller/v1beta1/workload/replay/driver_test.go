package replay

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	types "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

// TestRemoveInstanceForgetsTheExpectation pins the adapter behavior the
// driver stands in for: a row that left the owner status takes its
// create/delete expectation with it, so a later Instance reusing the index
// does not inherit a wait nobody will satisfy.
func TestRemoveInstanceForgetsTheExpectation(t *testing.T) {
	ctx := context.Background()
	scenario, err := Parse([]byte(minimalScenario), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	d, err := newDriver(ctx, scenario, Options{})
	if err != nil {
		t.Fatalf("newDriver: %v", err)
	}
	if err := d.store.MutateInstance(ctx, 0, func(s *types.InstanceStatus) bool {
		s.Phase = types.InstancePhaseCreating
		return true
	}); err != nil {
		t.Fatalf("seed row: %v", err)
	}
	d.expectations.ExpectCreates(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0, 1)
	if d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatalf("an outstanding create must not read as satisfied")
	}

	input := types.ReconcileInput{OwnerObject: d.owner}
	d.store.Install(&input)
	d.wrapCallbacks(t.Context(), &input, nil)
	if _, err := input.RemoveInstance(ctx, 0); err != nil {
		t.Fatalf("remove: %v", err)
	}
	if !d.expectations.Satisfied(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, 0) {
		t.Fatalf("removing the row left its expectation behind")
	}
}

// resumedSurge seeds a surge already in flight: the row carries the
// operation and the replacement exists beside the serving source.
const resumedSurge = `
scenario: resumed-surge
arrows: [T-surge-target-ready]
initial:
  spec:
    replicas: 1
    strategy: SurgeThenDrain
    image: registry.example.com/runtime:v2
    instanceReadyTimeout: 30m
  currentRevision: registry.example.com/runtime:v1
  rows:
    - index: 0
      phase: Updating
      runningRevision: registry.example.com/runtime:v1
      targetRevision: current
      readySince: 0s
      operation: {type: Update, step: Surge, strategy: SurgeThenDrain, startedAt: 2m}
  pods:
    - {index: 0, ordinal: 0, previousImage: registry.example.com/runtime:v1, ready: true, serving: true, routed: true}
    - {index: 0, ordinal: 1, phase: Pending}
timeline:
  - tick: 1
`

func mustDriver(t *testing.T, text string) *driver {
	t.Helper()
	scenario, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	d, err := newDriver(context.Background(), scenario, Options{})
	if err != nil {
		t.Fatalf("newDriver: %v", err)
	}
	return d
}

func driverError(t *testing.T, text string) error {
	t.Helper()
	scenario, err := Parse([]byte(text), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	_, err = newDriver(context.Background(), scenario, Options{})
	return err
}

// TestRevisionImageNamesTwoForms pins the revision vocabulary a seed may
// use: the initial spec's template, or the image whose template minted
// the revision. Anything else is a typo, not a third symbol.
func TestRevisionImageNamesTwoForms(t *testing.T) {
	if got, err := revisionImage("current", "registry.example.com/runtime:v3"); err != nil || got != "registry.example.com/runtime:v3" {
		t.Fatalf("current: got (%q, %v)", got, err)
	}
	if got, err := revisionImage("registry.example.com/runtime:v1", "unused"); err != nil || got != "registry.example.com/runtime:v1" {
		t.Fatalf("image: got (%q, %v)", got, err)
	}
	if got, err := revisionImage("", "unused"); err != nil || got != "" {
		t.Fatalf("empty: got (%q, %v)", got, err)
	}
	if _, err := revisionImage("previous", "unused"); err == nil {
		t.Fatal("a bare word is not a revision name")
	}
}

// TestSeededOperationIsTheEngineStamp pins that a seeded operation carries
// what the engine's own stamp writes: the id shape, the pinned target, the
// deadline derived from instanceReadyTimeout, and a state of the machine.
func TestSeededOperationIsTheEngineStamp(t *testing.T) {
	d := mustDriver(t, resumedSurge)
	rows := d.store.Rows()
	if len(rows) != 1 || rows[0].Operation == nil {
		t.Fatalf("expected one row with an operation, got %+v", rows)
	}
	row, op := rows[0], rows[0].Operation
	if types.StateOf(&row) != types.StateUpdateSurge {
		t.Fatalf("state: got %q", types.StateOf(&row))
	}
	start := traceStart.Add(2 * time.Minute)
	if want := fmt.Sprintf("update-0-%d", start.Unix()); op.ID != want {
		t.Fatalf("id: got %q want %q", op.ID, want)
	}
	if op.TargetRevision == "" || op.TargetRevision != row.TargetRevision {
		t.Fatalf("an Update operation takes the row's target: op=%q row=%q", op.TargetRevision, row.TargetRevision)
	}
	if row.RunningRevision == "" || row.RunningRevision == row.TargetRevision {
		t.Fatalf("the running revision must be the previous image's: running=%q target=%q", row.RunningRevision, row.TargetRevision)
	}
	if !op.StartedAt.Time.Equal(start) || !op.LastProgressAt.Time.Equal(start) {
		t.Fatalf("timing: started=%v lastProgress=%v want %v", op.StartedAt.Time, op.LastProgressAt.Time, start)
	}
	if want := start.Add(30 * time.Minute); !op.Deadline.Time.Equal(want) {
		t.Fatalf("deadline: got %v want %v", op.Deadline.Time, want)
	}
	if d.currentRevision != row.RunningRevision {
		t.Fatalf("initial.currentRevision must resolve to the previous image's revision: got %q", d.currentRevision)
	}
}

// TestSeededFailedRowKeepsItsOperationWithoutAClock holds the seed to the
// engine's rule for a Failed row: the kept operation carries no deadline
// and no placement wait, and a seed that sets either names a shape the
// engine never writes.
func TestSeededFailedRowKeepsItsOperationWithoutAClock(t *testing.T) {
	failedSurge := strings.Replace(resumedSurge, "phase: Updating", "phase: Failed", 1)
	d := mustDriver(t, failedSurge)
	rows := d.store.Rows()
	if len(rows) != 1 || rows[0].Operation == nil {
		t.Fatalf("expected one row with an operation, got %+v", rows)
	}
	row, op := rows[0], rows[0].Operation
	if types.StateOf(&row) != types.StateFailed {
		t.Fatalf("state: got %q", types.StateOf(&row))
	}
	if !op.Deadline.IsZero() || op.PlacementWaitSince != nil {
		t.Fatalf("a Failed row's operation carries no clock: deadline=%v placementWaitSince=%v", op.Deadline, op.PlacementWaitSince)
	}
	if op.Type != types.InstanceOperationUpdate || op.StartedAt.IsZero() || op.TargetRevision != row.TargetRevision {
		t.Fatalf("every other field of the operation stays: %+v", op)
	}
	for _, clock := range []string{"deadline: 5m", "placementWaitSince: 1m"} {
		withClock := strings.Replace(failedSurge, "operation: {", "operation: {"+clock+", ", 1)
		if err := driverError(t, withClock); err == nil || !strings.Contains(err.Error(), "without a deadline or a placement wait") {
			t.Fatalf("a Failed row seeded with %q must fail the run: %v", clock, err)
		}
	}
}

// TestSeededRowOutsideTheMachineFailsTheRun keeps a seed honest: a shape
// the engine's ownership table (types.StateOf) does not name is nothing any pass drives.
func TestSeededRowOutsideTheMachineFailsTheRun(t *testing.T) {
	bogusStep := strings.Replace(resumedSurge, "step: Surge", "step: Sideways", 1)
	if err := driverError(t, bogusStep); err == nil || !strings.Contains(err.Error(), "names no state") {
		t.Fatalf("an unknown step must fail the run: %v", err)
	}
	noPhase := strings.Replace(resumedSurge, "      phase: Updating\n", "", 1)
	if err := driverError(t, noPhase); err == nil || !strings.Contains(err.Error(), "needs the phase") {
		t.Fatalf("an operation without a phase must fail the run: %v", err)
	}
	creatingWithoutOp := `
scenario: creating-without-op
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Creating}]
timeline:
  - tick: 1
`
	if err := driverError(t, creatingWithoutOp); err == nil || !strings.Contains(err.Error(), "names no state") {
		t.Fatalf("Creating with no operation is not a state: %v", err)
	}
}

// TestSeededMigratePinNeedsItsRecord pins that a Migrate pin is only ever
// seeded beside the status.migrations record it resumes from.
func TestSeededMigratePinNeedsItsRecord(t *testing.T) {
	const pinned = `
scenario: pinned
arrows: [T-ready-migrate]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1, instanceReadyTimeout: 30m}
  rows:
    - index: 0
      phase: Migrating
      runningRevision: current
      operation: {type: Migrate, step: CreateSurge, surgeIndex: 1, requestUUID: move-1}
timeline:
  - tick: 1
`
	if err := driverError(t, pinned); err == nil || !strings.Contains(err.Error(), "initial.migrations") {
		t.Fatalf("a pin without its record must fail the run: %v", err)
	}
	withRecord := strings.Replace(pinned, "  rows:\n", "  migrations:\n    - {uuid: move-1, instance: 0, surgeIndex: 1}\n  rows:\n", 1)
	d := mustDriver(t, withRecord)
	if got := d.store.Rows()[0].Operation.ID; got != fmt.Sprintf("migrate-move-1-%d", traceStart.Unix()) {
		t.Fatalf("migrate pin id: got %q", got)
	}
}

// TestSeedMigrationsDerivesTheRecord pins the record shape a seed produces:
// an allocated record reads SurgePending with its allocation instant, a
// queued one reads Accepted, and both carry the deadline the acceptance
// derives from instanceReadyTimeout.
func TestSeedMigrationsDerivesTheRecord(t *testing.T) {
	d := &driver{opts: DefaultOptions(), spec: SpecState{InstanceReadyTimeout: "30m"}}
	one := int32(1)
	if err := d.seedMigrations([]MigrationSpec{
		{Instance: 0, SurgeIndex: &one, FromNode: "node-0", StartedAt: "1m"},
		{UUID: "queued", Instance: 2},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	if len(d.migrations) != 2 {
		t.Fatalf("got %d records", len(d.migrations))
	}
	allocated, queued := d.migrations[0], d.migrations[1]
	if allocated.RequestUUID != "migration-1" || allocated.Phase != types.MigrationPhaseSurgePending || allocated.SurgeInstance == nil || *allocated.SurgeInstance != 1 {
		t.Fatalf("allocated record: %+v", allocated)
	}
	start := traceStart.Add(time.Minute)
	if allocated.AllocatedAt == nil || !allocated.AllocatedAt.Time.Equal(start) || !allocated.Deadline.Time.Equal(start.Add(30*time.Minute)) {
		t.Fatalf("allocated timing: %+v", allocated)
	}
	if queued.RequestUUID != "queued" || queued.Phase != types.MigrationPhaseAccepted || queued.AllocatedAt != nil || queued.SurgeInstance != nil {
		t.Fatalf("queued record: %+v", queued)
	}
	if err := d.seedMigrations([]MigrationSpec{{UUID: "queued", Instance: 2}}); err == nil {
		t.Fatal("a duplicate uuid must fail the run")
	}
}

// TestSeededTerminatingPodIsHeldOpen pins that a pod seeded Terminating is
// the object pod.terminating leaves: deleted, stamped on the injected
// clock, and held by the driver's finalizer.
func TestSeededTerminatingPodIsHeldOpen(t *testing.T) {
	const terminating = `
scenario: terminating
arrows: [T-empty-create]
initial:
  spec: {replicas: 1, image: registry.example.com/runtime:v1}
  rows: [{index: 0, phase: Ready, runningRevision: current, readySince: 0s}]
  pods: [{index: 0, ready: true, terminating: true}]
timeline:
  - tick: 1
`
	d := mustDriver(t, terminating)
	name := d.podName(PodRef{Index: 0})
	hold := d.terminating[name]
	if hold == nil || hold.kubeletStuck || !hold.at.Equal(traceStart) {
		t.Fatalf("teardown record: %+v", hold)
	}
	pod := &corev1.Pod{}
	if err := d.cli.Get(context.Background(), client.ObjectKey{Namespace: d.opts.Namespace, Name: name}, pod); err != nil {
		t.Fatalf("get: %v", err)
	}
	if pod.DeletionTimestamp == nil || !contains(pod.Finalizers, podLifecycleFinalizer) {
		t.Fatalf("pod must read Terminating behind the finalizer: deletion=%v finalizers=%v", pod.DeletionTimestamp, pod.Finalizers)
	}
}

func TestPodWaitingForItsKubeletShowsItsControllersFinalizers(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	ctx := t.Context()
	if err := d.seedPods(ctx, []PodSpec{{Index: 0, WaitForKubelet: true}}); err != nil {
		t.Fatal(err)
	}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(PodRef{Index: 0})}
	pod := &corev1.Pod{}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		t.Fatal(err)
	}
	const cleanup = "example.com/cleanup"
	pod.Finalizers = append(pod.Finalizers, cleanup)
	if err := d.cli.Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := d.cli.Delete(ctx, pod); err != nil {
		t.Fatal(err)
	}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		t.Fatal(err)
	}
	if pod.DeletionTimestamp == nil || len(pod.Finalizers) != 1 || pod.Finalizers[0] != cleanup {
		t.Fatalf("want a terminating pod with %s, got deletion time %v and finalizers %v", cleanup, pod.DeletionTimestamp, pod.Finalizers)
	}
}

// gangWithWindows is a one-Instance gang of a leader and two workers with
// an availability window and a stuck-pod grace, so the view has every
// value the reading needs to carry.
const gangWithWindows = `
scenario: gang-with-windows
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    workers: 2
    minReadySeconds: 5
    topologyKey: topology.example.com/fabric-domain
    gangScheduling: true
    schedulerName: gang-scheduler
    image: registry.example.com/runtime:v1
    instanceReadyTimeout: 30m
  config:
    requeueOperation: 5s
    requeueGate: 3s
    stuckPodGrace: 90s
timeline:
  - tick: 1
`

// publishedCreate is a cold create under a half-minute availability
// window whose pod turns Ready a tick after it is made, enters rotation a
// tick later and then ages past the window, so each counter the
// publication writes can be read on consecutive passes.
const publishedCreate = `
scenario: published-create
arrows: [T-empty-create]
initial:
  spec:
    replicas: 1
    image: registry.example.com/runtime:v1
    minReadySeconds: 30
    instanceReadyTimeout: 30m
timeline:
  - tick: 1
  - tick: 2
    events:
      - pod.ready: {pod: {index: 0}}
  - tick: 3
    events:
      - endpoint.rotationIn: {pod: {index: 0}}
  - tick: 4
    events:
      - clock.advance: 30s
`

// TestObserverViewRowsCarryThePublishedCounters proves the rows the
// observer sees carry the counters the status publication wrote from the
// pod set each pass started from: no pod before the create lands, one pod
// that does not serve yet in the pass that writes its gate, one serving
// pod once the gate is in place, a pass behind the pods, and one
// available pod only once it is in the headless Service's rotation and
// has been Ready for the whole minReadySeconds window.
func TestObserverViewRowsCarryThePublishedCounters(t *testing.T) {
	scenario, err := Parse([]byte(publishedCreate), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var views []TickView
	opts := DefaultOptions()
	opts.Observer = func(view TickView) { views = append(views, view) }
	if trace, err := Run(context.Background(), scenario, opts); err != nil {
		t.Fatalf("run: %v\ntrace:\n%s", err, trace)
	}
	if len(views) != 4 {
		t.Fatalf("observed %d ticks, want 4", len(views))
	}
	want := []publishedCounters{
		{},
		{podCount: 1},
		{podCount: 1, servingPodCount: 1},
		{podCount: 1, servingPodCount: 1, availablePodCount: 1},
	}
	for i, view := range views {
		if len(view.Rows) != 1 {
			t.Fatalf("tick %d: %d rows, want 1", view.Tick, len(view.Rows))
		}
		got := publishedCounters{
			podCount:          view.Rows[0].PodCount,
			servingPodCount:   view.Rows[0].ServingPodCount,
			availablePodCount: view.Rows[0].AvailablePodCount,
		}
		if got != want[i] {
			t.Fatalf("tick %d: row publishes %+v, want %+v", view.Tick, got, want[i])
		}
	}
}

// TestObserverViewCarriesTheReadingsWindows proves the driver hands the
// observer the pods per Instance, the availability window and the
// stuck-pod grace the scenario configured.
func TestObserverViewCarriesTheReadingsWindows(t *testing.T) {
	scenario, err := Parse([]byte(gangWithWindows), Vocabulary{})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	var views []TickView
	opts := DefaultOptions()
	opts.Observer = func(view TickView) { views = append(views, view) }
	if trace, err := Run(context.Background(), scenario, opts); err != nil {
		t.Fatalf("run: %v\ntrace:\n%s", err, trace)
	}
	if len(views) != 1 {
		t.Fatalf("observed %d ticks, want 1", len(views))
	}
	view := views[0]
	if view.Spec.PodsPerInstance != 3 || view.Spec.MinReadySeconds != 5 || view.StuckPodGrace != 90*time.Second {
		t.Fatalf("view carries podsPerInstance=%d minReadySeconds=%d stuckPodGrace=%s; want 3, 5, 90s",
			view.Spec.PodsPerInstance, view.Spec.MinReadySeconds, view.StuckPodGrace)
	}
}

// TestRevisionTemplateListsLiteralEnvAndRequests states what a tick's view
// lists of a stored revision beside its images: the env values a template
// sets by a literal and its resource requests, by container, init
// containers included. A value read from another source is not listed, a
// name set to the empty value is, and an absent template lists nothing.
func TestRevisionTemplateListsLiteralEnvAndRequests(t *testing.T) {
	spec := &corev1.PodSpec{
		InitContainers: []corev1.Container{{
			Name:      "fetch",
			Env:       []corev1.EnvVar{{Name: "SOURCE", Value: "a"}},
			Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}},
		}},
		Containers: []corev1.Container{
			{
				Name: "main",
				Env: []corev1.EnvVar{
					{Name: "MODE", Value: "a"},
					{Name: "EMPTY"},
					{Name: "NODE", ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{FieldPath: "spec.nodeName"}}},
				},
				Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceMemory: resource.MustParse("8Gi")}},
			},
			{Name: "sidecar"},
		},
	}
	env := literalEnvByContainer(spec)
	if len(env) != 2 || len(env["fetch"]) != 1 || env["fetch"]["SOURCE"] != "a" || len(env["main"]) != 2 || env["main"]["MODE"] != "a" {
		t.Fatalf("the literal env by container: %v", env)
	}
	if value, set := env["main"]["EMPTY"]; !set || value != "" {
		t.Fatalf("a name set to the empty value is listed: %v", env["main"])
	}
	requests := requestsByContainer(spec)
	cpu, memory := requests["fetch"][corev1.ResourceCPU], requests["main"][corev1.ResourceMemory]
	if len(requests) != 2 || cpu.String() != "1" || memory.String() != "8Gi" {
		t.Fatalf("the requests by container: %v", requests)
	}
	if len(literalEnvByContainer(nil)) != 0 || len(requestsByContainer(nil)) != 0 {
		t.Fatalf("an absent template lists nothing")
	}
}

func TestAuditObserverReadsTheServiceHistory(t *testing.T) {
	ctx := t.Context()
	s, err := Parse([]byte(minimalScenario), Vocabulary{})
	if err != nil {
		t.Fatal(err)
	}
	var last TickView
	d, err := newDriver(ctx, s, Options{Observer: func(v TickView) { last = v }, ReadAudit: true})
	if err != nil {
		t.Fatal(err)
	}
	parent := metav1.GetControllerOf(d.owner)
	history := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: d.owner.Namespace, Name: audit.ConfigMapNameForOwner(&metav1.ObjectMeta{Name: parent.Name}),
	}, Data: map[string]string{audit.LedgerKey: `{"entries":[{"component":"decoder","sourceInstance":1,"reason":"AutoRecover"}]}`}}
	if err := d.cli.Create(ctx, history); err != nil {
		t.Fatal(err)
	}
	if err := d.runTick(ctx, s.Timeline[0]); err != nil {
		t.Fatal(err)
	}
	if last.AuditReadError != nil || last.AuditConfigMap == nil || last.AuditConfigMap.Data[audit.LedgerKey] != history.Data[audit.LedgerKey] {
		t.Fatalf("expected the decoder's recovery entry in the service history, got %v, %v", last.AuditConfigMap, last.AuditReadError)
	}
}

func TestRunnerPodTemplateKeepsTheWorkerEnvironment(t *testing.T) {
	d := driver{spec: SpecState{Env: map[string]string{"MODE": "exit"}, WorkerEnv: map[string]string{}}}
	if env := d.runnerPodTemplate("example:v1", RunnerLeader).Containers[0].Env; len(env) != 1 || env[0].Value != "exit" {
		t.Fatalf("leader environment = %v, want MODE=exit", env)
	}
	if env := d.runnerPodTemplate("example:v1", RunnerWorker).Containers[0].Env; len(env) != 0 {
		t.Fatalf("worker environment = %v, want empty", env)
	}
	d.spec.WorkerEnv = nil
	if env := d.runnerPodTemplate("example:v1", RunnerWorker).Containers[0].Env; len(env) != 1 || env[0].Value != "exit" {
		t.Fatalf("shared worker environment = %v, want MODE=exit", env)
	}
}

// Annotation updates use the stored runner template.

func TestAnnotationPushUsesTheStoredRunner(t *testing.T) {
	d := mustDriver(t, minimalScenario)
	ctx := t.Context()
	before, err := d.ensureRevision(ctx, d.spec.Image)
	require.NoError(t, err)

	stored := d.cli
	d.cli = interceptor.NewClient(stored.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			if replica, ok := obj.(*v1beta1.InferenceReplica); ok {
				for i := range replica.Spec.Runners {
					delete(replica.Spec.Runners[i].Template.Annotations, "example.com/version")
				}
			}
			return c.Update(ctx, obj, opts...)
		},
	})
	edit := TimelineEvent{ID: "spec.revision", Args: EventArgs{Annotations: map[string]string{"example.com/version": "v2"}}}
	_, err = applySpecRevision(ctx, d, edit)
	require.NoError(t, err)
	after, err := d.ensureRevision(ctx, d.spec.Image)
	require.NoError(t, err)
	require.Equal(t, before.Name, after.Name, "the replica stored the original template")

	d.cli = stored
	require.NoError(t, d.writeRunners(ctx))
	projected, err := d.ensureRevision(ctx, d.spec.Image)
	require.NoError(t, err)
	require.NotEqual(t, before.Name, projected.Name, "the next write stores the requested annotation")
}

// Changing a gang preserves the worker fields in its template.

func TestGangEditPreservesDeclaredWorkerFields(t *testing.T) {
	for _, tc := range []struct {
		name, workerFields, workerImage string
		shared                          bool
	}{
		{"independent", "workerImage: example:v1, workerEnv: {}, ", "example:v1", false},
		{"shared", "", "example:v2", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const walk = `scenario: gang-template
arrows: [T-001]
initial:
  spec: {replicas: 2, workers: 1, IMAGE_FIELDSimage: example:v1, strategy: RecreatePod}
timeline:
  - tick: 1
`
			d := mustDriver(t, strings.Replace(walk, "IMAGE_FIELDS", tc.workerFields, 1))
			var edit TimelineEvent
			if err := edit.UnmarshalJSON([]byte(`{"spec.revision":{"image":"example:v2","env":{"TEST_EXIT_AFTER":"20"},"annotations":{"example.com/rev":"v2"}}}`)); err != nil {
				t.Fatal(err)
			}
			if _, err := applySpecRevision(t.Context(), d, edit); err != nil {
				t.Fatal(err)
			}
			tmpl := d.template(d.spec.Image)
			leader, worker := tmpl.PodSpec.Containers[0], tmpl.WorkerPodSpec.Containers[0]
			exit := corev1.EnvVar{Name: "TEST_EXIT_AFTER", Value: "20"}
			if leader.Image != "example:v2" || !slices.Contains(leader.Env, exit) {
				t.Fatalf("leader = %+v", leader)
			}
			if worker.Image != tc.workerImage || slices.Contains(worker.Env, exit) != tc.shared {
				t.Fatalf("worker = %+v", worker)
			}
		})
	}
}

// Replacement pods use the scheduler selected for their component.

const schedulerWalk = `
scenario: replace-a-runner-during-the-first-canary-pause
arrows: [T-ready-surge]
initial:
  runtime: {schedulerName: example-scheduler}
  spec:
    replicas: 8
    image: registry.example.com/runtime:v1
    strategy: SurgeThenDrain
    maxSurge: "1"
    maxUnavailable: "0"
    canaryPartition: 7
    restartPolicy: RecreateInstanceOnPodRestart
    instanceReadyTimeout: 30m
  config: {stuckPodGrace: 1m}
timeline:
  - tick: 1
  - tick: 2
    events:
      - clock.advance: 2m
      - spec.revision: {image: registry.example.com/runtime:v2}
  - tick: 3
    events:
      - clock.advance: 5s
      - pod.scheduled: {pod: {index: 7, ordinal: 1}, message: node-b}
      - pod.containersReady[target]: {pod: {index: 7, ordinal: 1}}
  - tick: 4
    events:
      - clock.advance: 5s
      - pod.ready[target]: {pod: {index: 7, ordinal: 1}}
      - endpoint.rotationIn[target]: {pod: {index: 7, ordinal: 1}}
  - tick: 5
    events:
      - clock.advance: 5s
      - endpoint.rotationOut[source]: {pod: {index: 7}}
  - tick: 6
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 7}}
  - tick: 7
    events:
      - clock.advance: 5s
      - pod.image: {pod: {index: 0}, image: registry.example.com/runtime:exits}
      - pod.containersNotReady[source]: {pod: {index: 0}}
      - endpoint.rotationOut[source]: {pod: {index: 0}}
      - pod.containerRestart: {pod: {index: 0}, message: Error}
      - pod.containerRestart: {pod: {index: 0}, message: Error}
      - pod.waiting[CrashLoopBackOff]: {pod: {index: 0}}
  - tick: 8
    events:
      - clock.advance: 5s
      - pod.deleted[source]: {pod: {index: 0}}
`

func schedulerScenario(t *testing.T) *Scenario {
	t.Helper()
	s, err := Parse([]byte(schedulerWalk), Vocabulary{})
	require.NoError(t, err)
	for i := range s.Initial.Spec.Replicas {
		s.Initial.Rows = append(s.Initial.Rows, RowSpec{Index: i, Phase: "Ready", RunningRevision: "current", ReadySince: "0s"})
		s.Initial.Pods = append(s.Initial.Pods, PodSpec{Index: i, Node: "node-a", Ready: true, Serving: true, Routed: true})
	}
	return s
}

func TestRuntimeSchedulerOnCanaryReplacement(t *testing.T) {
	for _, tc := range []struct {
		name    string
		replace bool
	}{
		{name: "runtime scheduler"},
		{name: "wrong scheduler on the replacement", replace: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := schedulerScenario(t)
			d, err := newDriver(t.Context(), s, Options{})
			require.NoError(t, err)
			require.Equal(t, "example-scheduler", d.owner.Spec.Runners[0].Template.Spec.SchedulerName)
			pods := &corev1.PodList{}
			require.NoError(t, d.cli.List(t.Context(), pods))
			require.Len(t, pods.Items, 8)
			for _, pod := range pods.Items {
				require.Equal(t, "example-scheduler", pod.Spec.SchedulerName, pod.Name)
			}
			name := d.podName(PodRef{Index: 0})
			seed, err := d.getPod(t.Context(), name)
			require.NoError(t, err)
			for _, tick := range s.Timeline[:7] {
				require.NoError(t, d.runTick(t.Context(), tick))
			}
			if tc.replace {
				changeSchedulerOnCreate(d, name)
			}
			err = d.runTick(t.Context(), s.Timeline[7])
			pod, readErr := d.getPod(t.Context(), name)
			require.NoError(t, readErr)
			require.NotEqual(t, seed.UID, pod.UID)
			require.Equal(t, s.Initial.Spec.Image, pod.Spec.Containers[0].Image)
			require.Empty(t, pod.Spec.NodeName)
			if tc.replace {
				want := fmt.Sprintf("replay: tick 8: pod %s requests scheduler %q, runtime names %q", name, corev1.DefaultSchedulerName, "example-scheduler")
				require.EqualError(t, err, want)
				t.Log(err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "example-scheduler", pod.Spec.SchedulerName)
		})
	}
}

func changeSchedulerOnCreate(d *driver, name string) {
	d.cli = interceptor.NewClient(d.cli.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if pod, ok := obj.(*corev1.Pod); ok && pod.Name == name {
				pod.Spec.SchedulerName = corev1.DefaultSchedulerName
			}
			return c.Create(ctx, obj, opts...)
		},
	})
}

func TestRuntimeSchedulerChecksPodsAfterOwnerDeletion(t *testing.T) {
	for _, checkTick := range []int{1, 2} {
		t.Run(fmt.Sprintf("tick-%d", checkTick), func(t *testing.T) {
			s := schedulerScenario(t)
			s.Initial.Config.TeardownDeadline = "1m"
			d, err := newDriver(t.Context(), s, Options{})
			require.NoError(t, err)
			release := Tick{Tick: 1, Events: []TimelineEvent{
				{ID: "spec.teardown", Variant: "deleted"},
				{ID: "timer.teardownDeadline", Args: EventArgs{Slack: "1s"}},
			}}
			check := release
			if checkTick == 2 {
				require.NoError(t, d.runTick(t.Context(), release))
				check = Tick{Tick: 2}
			}
			rev, err := d.ensureRevision(t.Context(), s.Initial.Spec.Image)
			require.NoError(t, err)
			other, err := d.renderPod(PodSpec{Index: 0, Ordinal: 1}, rev)
			require.NoError(t, err)
			other.Spec.SchedulerName = "other-scheduler"
			require.NoError(t, d.cli.Create(t.Context(), other))
			err = d.runTick(t.Context(), check)
			require.True(t, d.ownerGone)
			require.ErrorContains(t, err, fmt.Sprintf("tick %d: pod %s requests scheduler", checkTick, other.Name))
		})
	}
}

func TestRuntimeSchedulerChecksTheComponentOverride(t *testing.T) {
	s := schedulerScenario(t)
	s.Initial.Spec.SchedulerName = "component-scheduler"
	_, err := Run(t.Context(), s, Options{})
	require.ErrorContains(t, err, "tick 1: pod")
	require.ErrorContains(t, err, `requests scheduler "component-scheduler", runtime names "example-scheduler"`)
	s.Initial.Runtime.SchedulerName = ""
	_, err = Run(t.Context(), s, Options{})
	require.NoError(t, err)
}

func TestRuntimeSchedulerReadsBothStoredRunners(t *testing.T) {
	t.Run("render from a runtime", checkRuntimeReferenceScheduler)
	s := schedulerScenario(t)
	s.Initial.Spec.Replicas = 1
	s.Initial.Spec.Workers = 1
	s.Initial.Spec.GangScheduling = true
	s.Initial.Spec.TopologyKey = corev1.LabelHostname
	s.Initial.Spec.CanaryPartition = nil
	s.Initial.Rows = nil
	s.Initial.Pods = nil
	for _, seeded := range []bool{false, true} {
		t.Run(fmt.Sprintf("seeded=%t", seeded), func(t *testing.T) {
			ctx := t.Context()
			d, err := newDriver(ctx, s, Options{})
			require.NoError(t, err)
			require.Len(t, d.owner.Spec.Runners, 2)
			for _, r := range d.owner.Spec.Runners {
				require.Equal(t, s.Initial.Runtime.SchedulerName, r.Template.Spec.SchedulerName, r.Name)
			}
			require.NoError(t, d.writeOwnerSpec(ctx, func(spec *v1beta1.InferenceReplicaSpec) {
				for i := range spec.Runners {
					if spec.Runners[i].Name == v1beta1.RunnerNameWorker {
						spec.Runners[i].Template.Spec.SchedulerName = "worker-scheduler"
					}
				}
			}))
			if seeded {
				require.NoError(t, d.seedPods(ctx, []PodSpec{{Runner: RunnerLeader}, {Runner: RunnerWorker}}))
			} else {
				err := d.runTick(ctx, s.Timeline[0])
				require.ErrorContains(t, err, `requests scheduler "worker-scheduler"`)
			}
			for role, want := range map[string]string{RunnerLeader: s.Initial.Runtime.SchedulerName, RunnerWorker: "worker-scheduler"} {
				pod, err := d.getPod(ctx, d.podName(PodRef{Runner: role}))
				require.NoError(t, err)
				require.Equal(t, want, pod.Spec.SchedulerName, pod.Name)
			}
		})
	}
}

func checkRuntimeReferenceScheduler(t *testing.T) {
	s := schedulerScenario(t)
	ctx := t.Context()
	d, err := newDriver(ctx, s, Options{})
	require.NoError(t, err)
	require.NoError(t, d.runTick(ctx, s.Timeline[0]))
	require.NoError(t, d.writeOwnerSpec(ctx, func(spec *v1beta1.InferenceReplicaSpec) {
		spec.Runners[0].Template.Spec.SchedulerName = "stored-scheduler"
	}))
	before := d.owner.Generation
	edit := s.Timeline[1]
	edit.Events[1].Args.RenderedFrom = "runtime"
	require.NoError(t, d.runTick(ctx, edit))
	require.Equal(t, before, d.owner.Generation)
	require.Equal(t, "stored-scheduler", d.owner.Spec.Runners[0].Template.Spec.SchedulerName)
	pod, err := d.getPod(ctx, d.podName(PodRef{Index: 7, Ordinal: 1}))
	require.NoError(t, err)
	require.Equal(t, s.Initial.Runtime.SchedulerName, pod.Spec.SchedulerName)
}
