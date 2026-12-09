package isvcreplay_test

import (
	"encoding/json"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/replay"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	"sigs.k8s.io/ome/pkg/webhook/admission/servingruntime"
)

// A refused update reaches the service as a webhook answer. Submit the class
// change to OME's validator so the walk must carry the answer admission gives.
func checkGenRuntimeEditsAdmission(t *testing.T, service replay.ServiceState, event replay.TimelineEvent) {
	t.Helper()
	fixture := service.Runtime
	before := &v1beta1.ClusterServingRuntime{
		TypeMeta:   metav1.TypeMeta{APIVersion: v1beta1.SchemeGroupVersion.String(), Kind: "ClusterServingRuntime"},
		ObjectMeta: metav1.ObjectMeta{Name: fixture.Name},
	}
	runner := &v1beta1.RunnerSpec{Container: corev1.Container{Name: service.ContainerName, Image: fixture.Image}}
	before.Spec.EngineConfig = &v1beta1.EngineSpec{Runner: runner}
	before.Spec.DecoderConfig = &v1beta1.DecoderSpec{Runner: runner}
	before.Spec.RouterConfig = &v1beta1.RouterSpec{Runner: runner}
	class := &v1beta1.AcceleratorClass{ObjectMeta: metav1.ObjectMeta{Name: fixture.Name + "-no-such-class"}}
	after := before.DeepCopy()
	after.Spec.AcceleratorRequirements = &v1beta1.AcceleratorRequirements{AcceleratorClasses: []string{class.Name}}
	raw := func(obj *v1beta1.ClusterServingRuntime) runtime.RawExtension {
		data, err := json.Marshal(obj)
		if err != nil {
			t.Fatal(err)
		}
		return runtime.RawExtension{Raw: data}
	}
	req := admission.Request{AdmissionRequest: admissionv1.AdmissionRequest{
		Operation: admissionv1.Update, Name: before.Name, Object: raw(after), OldObject: raw(before),
	}}
	c := fakeclient.New(t, fakeclient.WithObjects(before))
	validator := servingruntime.ClusterServingRuntimeValidator{Client: c, Decoder: admission.NewDecoder(c.Scheme())}
	reply := validator.Handle(t.Context(), req)
	if reply.Allowed || reply.Result == nil || reply.Result.Message != event.Args.Reason || event.Args.Image != fixture.Image {
		t.Fatalf("missing class %s: webhook reply %+v, staged refusal %+v", class.Name, reply, event.Args)
	}
	if err := c.Create(t.Context(), class); err != nil {
		t.Fatal(err)
	}
	if reply = validator.Handle(t.Context(), req); !reply.Allowed {
		t.Fatalf("registered class %s: webhook refused the same update: %v", class.Name, reply.Result)
	}
}

// A rejected class change leaves the settled service on its running version.
var refusedStillWalks = []serviceBudget{
	{"gen-runtime-edits-three-three-sequential-refused-at-idle", map[v1beta1.ComponentType]memberBudget{v1beta1.EngineComponent: {3, 3}, v1beta1.DecoderComponent: {3, 3}}},
}

func TestGenRuntimeEditsRefusedClassKeepsServingPods(t *testing.T) {
	for _, budget := range refusedStillWalks {
		t.Run(budget.name, func(t *testing.T) {
			checkRefusedStill(t, scenarioNamed(t, budget.name), budget)
		})
	}
}

type refusedStillState struct {
	t           *testing.T
	scenario    *replay.Scenario
	budget      serviceBudget
	listed      *serviceListWatch
	picture     map[v1beta1.ComponentType]*refusedStillPods
	original    map[string]bool
	refusedAt   time.Time
	last        time.Time
	observed    int
	refusedTick int
}

func checkRefusedStill(t *testing.T, walk loaded, budget serviceBudget) {
	t.Helper()
	scenario := walk.scenario
	refused := refusedEditTick(t, scenario)
	picture := map[v1beta1.ComponentType]*refusedStillPods{}
	for c := range budget.members {
		picture[c] = &refusedStillPods{initial: scenario.Initial.Service.Components[string(c)].Replicas,
			uids: map[int32]types.UID{}, image: scenario.Initial.Service.Runtime.Image}
	}
	st := &refusedStillState{t: t, scenario: scenario, budget: budget, listed: newServiceListWatch(walk),
		picture: picture, original: map[string]bool{}, refusedTick: refused}
	if _, err := replay.Run(t.Context(), scenario, replay.Options{Observer: st.observe}); err != nil {
		t.Fatal(err)
	}
	if len(st.listed.Seen) > 0 {
		t.Fatalf("Service endpoints differ from the serving pods: %+v", st.listed.Seen[0])
	}
	if st.observed != len(scenario.Timeline) || st.refusedAt.IsZero() || st.last.Sub(st.refusedAt) < 45*time.Second {
		t.Fatalf("observed %d ticks and %s after admission refused the write", st.observed, st.last.Sub(st.refusedAt))
	}
}

func refusedEditTick(t *testing.T, scenario *replay.Scenario) int {
	t.Helper()
	refused := 0
	for _, tick := range scenario.Timeline {
		for _, event := range tick.Events {
			if event.ID != "runtime.editRefused" {
				continue
			}
			if refused != 0 {
				t.Fatal("the walk attempts two runtime writes")
			}
			checkGenRuntimeEditsAdmission(t, scenario.Initial.Service, event)
			refused = tick.Tick
		}
	}
	if refused == 0 {
		t.Fatal("the walk lacks a refused runtime write")
	}
	return refused
}

func (st *refusedStillState) observe(view replay.TickView) {
	st.observed++
	st.listed.observe(view)
	st.last = view.Now
	if view.Tick == st.refusedTick {
		st.refusedAt = st.last
	}
	st.checkClosed(view)
	st.checkRevisions(view)
	for c, bound := range st.budget.members {
		st.picture[c].observe(st.t, view, c, bound.ceiling)
	}
}

func (st *refusedStillState) checkClosed(view replay.TickView) {
	if view.Run.Opened {
		st.t.Fatalf("tick %d: a refused runtime update opened a rollout", view.Tick)
	}
}

func (st *refusedStillState) checkRevisions(view replay.TickView) {
	if len(view.Revisions) != len(st.budget.members) {
		st.t.Fatalf("tick %d: the service has %d revisions for %d components", view.Tick, len(view.Revisions), len(st.budget.members))
	}
	for _, rev := range view.Revisions {
		if st.observed == 1 {
			st.original[rev.Name] = true
		} else if !st.original[rev.Name] {
			st.t.Fatalf("tick %d: the service created revision %s", view.Tick, rev.Name)
		}
	}
}

type refusedStillPods struct {
	initial     int32
	uids        map[int32]types.UID
	hash, image string
}

func (p *refusedStillPods) observe(t *testing.T, view replay.TickView, c v1beta1.ComponentType, ceiling int32) {
	t.Helper()
	p.checkRows(t, view, c)
	indexes := map[int32]bool{}
	for _, pod := range view.Pods[c] {
		p.checkPod(t, view, c, pod, ceiling, indexes)
	}
	p.checkComplete(t, view, c, indexes)
}

func (p *refusedStillPods) checkRows(t *testing.T, view replay.TickView, c v1beta1.ComponentType) {
	t.Helper()
	var originalRows int32
	for _, row := range publishedStartRows(t, view.Replicas[c]) {
		if row.Index >= p.initial {
			continue
		}
		originalRows++
		if row.Phase != v1beta1.OMENativeInstanceReady || row.Operation != nil || row.TargetRevision != "" {
			t.Fatalf("tick %d: original %s Instance %d left Ready or started an operation", view.Tick, c, row.Index)
		}
	}
	if originalRows != p.initial {
		t.Fatalf("tick %d: found %d original %s rows, want %d", view.Tick, originalRows, c, p.initial)
	}
}

func (p *refusedStillPods) checkPod(t *testing.T, view replay.TickView, c v1beta1.ComponentType, pod *corev1.Pod, ceiling int32, indexes map[int32]bool) {
	t.Helper()
	index, ok := query.InstanceIdxFromLabels(pod)
	if !ok || index < 0 || index >= ceiling || indexes[index] {
		t.Fatalf("tick %d: unexpected %s pod index %d", view.Tick, c, index)
	}
	indexes[index] = true
	if uid, found := p.uids[index]; pod.UID == "" || (found && uid != pod.UID) {
		t.Fatalf("tick %d: %s changed UID from %s to %s", view.Tick, pod.Name, uid, pod.UID)
	}
	p.uids[index] = pod.UID
	hash := pod.Labels[query.LabelRevisionHash]
	if p.hash == "" {
		p.hash = hash
	}
	if hash == "" || p.hash != hash || pod.DeletionTimestamp != nil ||
		len(pod.Spec.Containers) != 1 || pod.Spec.Containers[0].Image != p.image {
		t.Fatalf("tick %d: %s left the running revision %s", view.Tick, pod.Name, p.hash)
	}
	if !podreadiness.ReadyAndServing(pod) {
		t.Fatalf("tick %d: %s stopped serving", view.Tick, pod.Name)
	}
}

func (p *refusedStillPods) checkComplete(t *testing.T, view replay.TickView, c v1beta1.ComponentType, indexes map[int32]bool) {
	t.Helper()
	if len(indexes) < int(p.initial) || len(indexes) != len(p.uids) {
		t.Fatalf("tick %d: %s lost a running pod", view.Tick, c)
	}
	for i := range p.initial {
		if !indexes[i] {
			t.Fatalf("tick %d: original %s pod %d is missing", view.Tick, c, i)
		}
	}
}
