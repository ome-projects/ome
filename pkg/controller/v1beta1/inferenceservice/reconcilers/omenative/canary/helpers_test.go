package canary

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	"knative.dev/pkg/apis"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/autoscaler"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/canary/analysis"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/rolloutrun"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/scaling"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workloadtypes "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/rollout"
	"sigs.k8s.io/ome/pkg/rolloutpolicy"
	"sigs.k8s.io/ome/pkg/utils"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

// Rollback tests use a failing metric and check warnings about an empty stable revision.

// breachingStep is an analysis-gated step whose first failing sample rolls
// the canary back.
func breachingStep() v1beta1.RolloutGroupStep {
	return v1beta1.RolloutGroupStep{
		Capacity: intstr.FromString("50%"), Traffic: 50,
		Analysis: &v1beta1.RolloutAnalysis{
			Interval:     metav1.Duration{Duration: time.Minute},
			FailureLimit: 1,
			Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
		},
	}
}

func emptyTargetEvents(rec *record.FakeRecorder) []string {
	var out []string
	for _, e := range eventsFrom(rec) {
		if strings.Contains(e, EventReasonCanaryStableRevisionEmpty) {
			out = append(out, e)
		}
	}
	return out
}

// The canary test world keeps each replica’s revision history between controller passes.

// gateExtension is what another model adds to the canary world: the state
// it starts from, the replica rollup, the objects a state holds, the
// revision a replica's rollback target resolves to, what runs after the
// pass, its moves, how they apply, and its checks. Nil for the canary model.
type gateExtension struct {
	initial        func(w *gateWorld, st *gateState)
	rollup         func(w *gateWorld, st *gateState)
	objects        func(w *gateWorld, st *gateState) []runtime.Object
	rollbackTarget func(w *gateWorld, st *gateState, i int) string
	afterPass      func(w *gateWorld, st *gateState, c client.Client, isvc *v1beta1.InferenceService, policies rollout.Policies)
	moves          func(w *gateWorld, st *gateState) []gateMove
	apply          func(w *gateWorld, next *gateState, mv gateMove) bool
	check          func(w *gateWorld, st *gateState) []gateFinding
	// fold renames a finding to the known finding it falls under at its
	// state, so the counts carry the known name; empty keeps the class.
	fold func(w *gateWorld, f gateFinding) string
}

// historyRevision is one ControllerRevision of a member's history: its
// hash, its number, the replica that minted it and whether the service owns
// it beside that replica.
type historyRevision struct {
	hash         string
	number       int64
	minter       types.UID
	serviceOwned bool
}

// historyMember is one member's history and replica identity, with the
// record copies the stale-copy move and the alternation check read.
type historyMember struct {
	revisions  []historyRevision
	replicaUID types.UID
	// retiredCurrent is the revision the replica retired its current from
	// (the current revision read as empty), as the rollup carries it between
	// passes.
	retiredCurrent string
	// last is the member's three revision fields as the last pass left
	// them; previous is the same at the end of the previous state, the
	// copy a stale pass writes back.
	last, previous [3]string
	// recent are the rolled-out revisions the passes since the last move
	// wrote, oldest first.
	recent      []string
	reprojected bool
	// createdToward is the revision the replica projected again was created
	// toward; rejectedThen the revision a standing rollback rejected at that
	// moment, empty when none stood.
	createdToward, rejectedThen string
	// builtOffTheStableSide marks a replica projected again that the
	// projection pointed at a stable revision the new replica could not
	// read as its own (a history minted before the service owned it), so
	// its Instances were built toward the spec's revision instead.
	builtOffTheStableSide bool
	// builtAtTheFinalStep marks a replica projected again while its unit
	// stood at its final step, which keeps no stable side, so
	// its Instances were built toward the spec's revision.
	builtAtTheFinalStep bool
}

func (m *historyMember) find(hash string) *historyRevision {
	for i := range m.revisions {
		if m.revisions[i].hash == hash {
			return &m.revisions[i]
		}
	}
	return nil
}

func (m *historyMember) number(hash string) int64 {
	if rev := m.find(hash); rev != nil {
		return rev.number
	}
	return 0
}

// gateHistory is the revision model's part of a state: every member's
// history, the history limit, and the budgets of the model's own moves.
type gateHistory struct {
	members                                    []historyMember
	limit                                      int
	pushbacks, sweeps, reprojects, staleCopies int8
	recentPath                                 int
}

func (h *gateHistory) clone() *gateHistory {
	if h == nil {
		return nil
	}
	out := *h
	out.members = make([]historyMember, len(h.members))
	for i, m := range h.members {
		m.revisions = append([]historyRevision(nil), m.revisions...)
		m.recent = append([]string(nil), m.recent...)
		out.members[i] = m
	}
	return &out
}

// key is the history's part of the state key: the revisions each member's
// history holds with their owners, its replica identity, the three record
// fields of every Component, and the budgets left.
func (h *gateHistory) key(st *gateState) string {
	var b strings.Builder
	for i, m := range h.members {
		fmt.Fprintf(&b, "h%d:%s:", i, m.replicaUID)
		for _, r := range m.revisions {
			fmt.Fprintf(&b, "%s/%d/%t,", r.hash, r.number, r.serviceOwned)
		}
		fmt.Fprintf(&b, ":w%s;", m.retiredCurrent)
	}
	comps := make([]string, 0, len(st.isvc.Status.Components))
	for c := range st.isvc.Status.Components {
		comps = append(comps, string(c))
	}
	sort.Strings(comps)
	for _, c := range comps {
		cs := st.isvc.Status.Components[v1beta1.ComponentType(c)]
		fmt.Fprintf(&b, "%s:%s/%s/%s;", c, cs.LatestReadyRevision, cs.LatestRolledoutRevision, cs.PreviousRolledoutRevision)
	}
	fmt.Fprintf(&b, "pb%d sw%d rp%d sc%d;", h.pushbacks, h.sweeps, h.reprojects, h.staleCopies)
	return b.String()
}

// mint adds the revision a member's spec names to its history, as the
// replica does when its template changes, numbered after the newest; a
// revision minted now is the service's as well as the replica's.
func (h *gateHistory) mint(st *gateState) {
	for i := range st.members {
		m := &h.members[i]
		if m.find(st.members[i].updateRev) != nil {
			continue
		}
		var newest int64
		for _, r := range m.revisions {
			if r.number > newest {
				newest = r.number
			}
		}
		m.revisions = append(m.revisions, historyRevision{hash: st.members[i].updateRev, number: newest + 1, minter: m.replicaUID, serviceOwned: true})
	}
}

// The rollback tests run controller passes against current and older service status.

// passSim drives the controller's pass order over a P/D canary unit on the
// fake client: read the InferenceService (the current version, or the one
// before the last write, as an informer that has not yet seen the pass's own
// write serves it), run the run layer, project each member's partition onto
// its InferenceReplica, dispatch the executor, and flush the status the way
// the controller does. A spec write bumps the replica's generation; the
// replica reports it observed only when the test says so, the way the
// replica controller runs between passes.
type passSim struct {
	t          *testing.T
	c          client.Client
	ns, name   string
	now        time.Time
	history    []*v1beta1.InferenceService
	readAt     int
	specWrites map[v1beta1.ComponentType]int
	// members are the Components whose partition the pass projects.
	members []v1beta1.ComponentType
	// sampler answers the metric gate when set; nil runs every analysis
	// step with no sampler.
	sampler stepSampler
}

const (
	simEngineStable  = "engold"
	simEngineCanary  = "engnew"
	simDecoderStable = "decold"
	simDecoderCanary = "decnew"
)

// newPassSimWith builds the simulation over seeded objects for the given
// group members.
func newPassSimWith(t *testing.T, ns, name string, members []v1beta1.ComponentType, objs []client.Object) *passSim {
	t.Helper()
	s := &passSim{t: t, ns: ns, name: name, now: time.Unix(1000, 0), specWrites: map[v1beta1.ComponentType]int{}, members: members}
	s.c = fakeclient.New(t,
		fakeclient.WithObjects(objs...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}),
		fakeclient.WithInterceptors(interceptor.Funcs{Update: s.bumpGeneration}),
	)
	s.record()
	return s
}

// bumpGeneration is the apiserver's rule for a replica spec write: a changed
// spec advances metadata.generation, and the write is counted per member.
func (s *passSim) bumpGeneration(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
	r, ok := obj.(*v1beta1.InferenceReplica)
	if !ok {
		return c.Update(ctx, obj, opts...)
	}
	stored := &v1beta1.InferenceReplica{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(r), stored); err != nil {
		return err
	}
	if !equality.Semantic.DeepEqual(stored.Spec, r.Spec) {
		r.Generation = stored.Generation + 1
		s.specWrites[r.Spec.Component]++
	}
	return c.Update(ctx, obj, opts...)
}

func (s *passSim) key() types.NamespacedName {
	return types.NamespacedName{Namespace: s.ns, Name: s.name}
}

func (s *passSim) live() *v1beta1.InferenceService {
	s.t.Helper()
	got := &v1beta1.InferenceService{}
	if err := s.c.Get(context.Background(), s.key(), got); err != nil {
		s.t.Fatal(err)
	}
	return got
}

// record appends the persisted version a write produced.
func (s *passSim) record() {
	s.history = append(s.history, s.live())
}

// persisted is the version the apiserver holds now.
func (s *passSim) persisted() *v1beta1.InferenceService {
	return s.history[len(s.history)-1]
}

// read serves the pass its copy: the current version, or the one before the
// last write when the informer lags it. An informer never goes backwards.
func (s *passSim) read(stale bool) *v1beta1.InferenceService {
	idx := len(s.history) - 1
	if stale && idx > 0 {
		idx--
	}
	if idx < s.readAt {
		idx = s.readAt
	}
	s.readAt = idx
	return s.history[idx].DeepCopy()
}

func (s *passSim) replica(comp v1beta1.ComponentType) *v1beta1.InferenceReplica {
	s.t.Helper()
	got := &v1beta1.InferenceReplica{}
	key := types.NamespacedName{Namespace: s.ns, Name: irprojector.InferenceReplicaName(s.name, comp)}
	if err := s.c.Get(context.Background(), key, got); err != nil {
		s.t.Fatal(err)
	}
	return got
}

// catchUp is the replica controller observing its generation.
func (s *passSim) catchUp(comp v1beta1.ComponentType) {
	s.t.Helper()
	r := s.replica(comp)
	if r.Status.ObservedGeneration == r.Generation {
		return
	}
	r.Status.ObservedGeneration = r.Generation
	if err := s.c.Update(context.Background(), r); err != nil {
		s.t.Fatal(err)
	}
}

func (s *passSim) annotate(key, value string) {
	s.t.Helper()
	patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, key, value))
	if err := s.c.Patch(context.Background(), s.persisted().DeepCopy(), client.RawPatch(types.MergePatchType, patch)); err != nil {
		s.t.Fatal(err)
	}
	s.record()
}

func componentExt(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType) *v1beta1.ComponentExtensionSpec {
	switch comp {
	case v1beta1.EngineComponent:
		return &isvc.Spec.Engine.ComponentExtensionSpec
	case v1beta1.DecoderComponent:
		return &isvc.Spec.Decoder.ComponentExtensionSpec
	}
	return nil
}

// project is the projector's partition write: the step partition the pass
// resolves from the record it read, written when it differs from the
// replica's.
func (s *passSim) project(working *v1beta1.InferenceService, comp v1beta1.ComponentType) {
	s.t.Helper()
	want := StepPartition(working, rollout.Policies{}, comp, DesiredReplicas(nil, componentExt(working, comp)))
	if want == nil {
		return
	}
	r := s.replica(comp)
	if irprojector.IRPartition(r) == *want {
		return
	}
	if r.Spec.Pacing == nil {
		r.Spec.Pacing = &v1beta1.InferenceReplicaPacing{}
	}
	p := *want
	r.Spec.Pacing.Partition = &p
	if err := s.c.Update(context.Background(), r); err != nil {
		s.t.Fatal(err)
	}
}

// flush persists the pass's status as the controller's flush does: the
// informer has caught up with the last write by then, so a pass that decided
// nothing new skips the write; otherwise the status lands on the live
// resource version, the executor state guarded against a stale copy, the run
// pin against an older one. A write the guard reduced to the live state is
// no write.
func (s *passSim) flush(working *v1beta1.InferenceService, base *Base) {
	s.t.Helper()
	s.readAt = len(s.history) - 1
	if equality.Semantic.DeepEqual(s.persisted().Status, working.Status) {
		return
	}
	latest := s.live()
	before := latest.Status.DeepCopy()
	liveRollout := latest.Status.Rollout.DeepCopy()
	base.PreserveFresh(&working.Status, &latest.Status)
	latest.Status = working.Status
	rolloutrun.PreserveNewerRun(&latest.Status, liveRollout, false)
	if equality.Semantic.DeepEqual(*before, latest.Status) {
		base.Advance(&latest.Status)
		return
	}
	if err := s.c.Status().Update(context.Background(), latest); err != nil {
		s.t.Fatal(err)
	}
	base.Advance(&latest.Status)
	s.record()
}

// pass is one reconcile of the InferenceService.
func (s *passSim) pass(name string, stale bool) {
	s.t.Helper()
	ctx := context.Background()
	working := s.read(stale)
	base := NewBase(working)
	out, err := rolloutrun.Reconcile(ctx, rolloutrun.Inputs{Client: s.c, Reader: s.c, ISVC: working, Now: s.now, FeatureEnabled: true})
	if err != nil {
		s.t.Fatalf("%s: run layer: %v", name, err)
	}
	if out.Opened {
		for _, g := range rollout.CanaryGroups(working, rollout.Policies{}) {
			if err := BindRun(ctx, s.c, working, g, RunOpen{Adopted: out.AdoptedGroup(g), Closed: out.Closed}); err != nil {
				s.t.Fatalf("%s: bind run: %v", name, err)
			}
		}
	}
	if out.StateChanged {
		s.flush(working, base)
		if base.Stale() {
			return
		}
	}
	for _, comp := range s.members {
		s.project(working, comp)
	}
	syncInstanceRows(s.t, s.c, working, s.members...)
	res, err := Dispatch(ctx, DispatchDeps{
		Client: s.c, Reader: s.c, ISVC: working, Now: s.now, Requeue: reconcileRequeue, StepSampler: s.sampler, Base: base,
		ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(working, rollout.Policies{}),
	})
	if err != nil {
		s.t.Fatalf("%s: dispatch: %v", name, err)
	}
	s.flush(working, base)
	if len(res.Consume) > 0 && !base.Stale() {
		if err := ConsumeAnnotations(ctx, s.c, working, res.Consume); err != nil {
			s.t.Fatal(err)
		}
		s.record()
	}
}

func (s *passSim) pinnedAtStable(comp v1beta1.ComponentType, stable string) bool {
	r := s.replica(comp)
	return r.Spec.Pacing != nil && r.Spec.Pacing.RollbackToRevision != nil &&
		*r.Spec.Pacing.RollbackToRevision == s.name+"-"+string(comp)+"-"+stable
}

// The revision tests compare the service names that identify each component version.

func revisionServiceName(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, hash string) string {
	return coordination.PerRevisionServiceName(irprojector.RoleReplicaPrefix(isvc, comp), comp, hash)
}

// Metric samples control when a step advances or rolls back.

func waitEvent(t *testing.T, events <-chan event.GenericEvent) {
	t.Helper()
	select {
	case <-events:
	case <-time.After(10 * time.Second):
		t.Fatal("no sampler completion event within 10s")
	}
}

// Analysis checks each member running the new revision.

func wantReads(t *testing.T, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("members read = %v, want %v", got, want)
	}
}

// wantMetricNames checks the names the unit's status records, in order.
func wantMetricNames(t *testing.T, cs *v1beta1.CanaryStatus, want ...string) {
	t.Helper()
	got := make([]string, 0, len(cs.MetricResults))
	for _, m := range cs.MetricResults {
		got = append(got, m.Name)
	}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("metricResults = %+v, want names %v", cs.MetricResults, want)
	}
}

// memberGate is a two-step ladder whose first step is gated on one metric
// with a failure limit of one; bake is that step's soak, zero for none.
func memberGate(bake time.Duration) []v1beta1.RolloutGroupStep {
	step := v1beta1.RolloutGroupStep{
		Capacity: intstr.FromString("50%"), Traffic: 50,
		Analysis: &v1beta1.RolloutAnalysis{
			Interval:     metav1.Duration{Duration: time.Minute},
			FailureLimit: 1,
			Metrics:      []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
		},
	}
	if bake > 0 {
		step.Pause = &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: bake}}
	}
	return []v1beta1.RolloutGroupStep{step, {Capacity: intstr.FromString("100%"), Traffic: 100}}
}

// The service's recorded state determines whether a pass can write its result.

// expectHold checks that the service remembers the rejected revision and both
// replicas still target their stable revision during rollback.
func (s *passSim) expectHold(at string) {
	s.t.Helper()
	got := s.persisted()
	cs := rollout.CanaryStatusFor(&got.Status, v1beta1.EngineComponent)
	if cs == nil || cs.RolledBackRevisionHash != simEngineCanary || got.Status.Components[v1beta1.EngineComponent].RolloutPhase != v1beta1.RolloutPhaseRollingBack {
		s.t.Fatalf("%s: the unit must hold RollingBack with its rejection recorded, got %+v phase=%q",
			at, cs, got.Status.Components[v1beta1.EngineComponent].RolloutPhase)
	}
	if !s.pinnedAtStable(v1beta1.EngineComponent, simEngineStable) || !s.pinnedAtStable(v1beta1.DecoderComponent, simDecoderStable) {
		s.t.Fatalf("%s: each replica must keep its stable revision as its rollback target", at)
	}
}

// pods lists the engine's pods as the executor observes them.
func (s *passSim) pods() []corev1.Pod {
	s.t.Helper()
	list := &corev1.PodList{}
	if err := s.c.List(context.Background(), list, client.InNamespace(s.ns)); err != nil {
		s.t.Fatal(err)
	}
	return list.Items
}

// revertObserved reports whether the replica has observed a rollback write: the
// state in which its controller drains pods off the stable revision.
func (s *passSim) revertObserved(comp v1beta1.ComponentType) bool {
	r := s.replica(comp)
	return r.Status.ObservedGeneration == r.Generation &&
		r.Spec.Pacing != nil && r.Spec.Pacing.RollbackToRevision != nil && *r.Spec.Pacing.RollbackToRevision != ""
}

// revertTick is one unit of the replica controller's revert under a real
// kubelet: a pod off the stable revision starts terminating, or a terminating
// pod is gone and its stable replacement is ready at the same index. It
// reports whether any pod remains off the stable revision.
func (s *passSim) revertTick(stable string) bool {
	s.t.Helper()
	ctx := context.Background()
	for _, pod := range s.pods() {
		if pod.DeletionTimestamp == nil {
			continue
		}
		pod.Finalizers = nil
		if err := s.c.Update(ctx, &pod); err != nil {
			s.t.Fatal(err)
		}
		idx := pod.Labels[query.LabelInstanceIdx]
		replacement := canaryPod(s.ns, s.name, "engine", stable, s.name+"-engine-"+stable+"-"+idx)
		if err := s.c.Create(ctx, replacement); err != nil {
			s.t.Fatal(err)
		}
		return s.offStable(stable)
	}
	for _, pod := range s.pods() {
		if pod.Labels[query.LabelRevisionHash] == stable {
			continue
		}
		pod.Finalizers = []string{"example.com/draining"}
		if err := s.c.Update(ctx, &pod); err != nil {
			s.t.Fatal(err)
		}
		if err := s.c.Delete(ctx, &pod); err != nil {
			s.t.Fatal(err)
		}
		return true
	}
	return s.offStable(stable)
}

// offStable reports whether any pod, terminating or not, is off the stable
// revision.
func (s *passSim) offStable(stable string) bool {
	for _, pod := range s.pods() {
		if pod.Labels[query.LabelRevisionHash] != stable {
			return true
		}
	}
	return false
}

func (s *passSim) persistedPhase() v1beta1.RolloutPhase {
	return s.persisted().Status.Components[v1beta1.EngineComponent].RolloutPhase
}

// A step can wait for more capacity while instances keep becoming ready.

const (
	deadlineNamespace  = "ns"
	deadlineService    = "svc"
	deadlineHuntEnv    = "OME_CANARY_DEADLINE_HUNT"
	deadlineOnlyEnv    = "OME_CANARY_DEADLINE_HUNT_ONLY"
	deadlineWorkersEnv = "OME_CANARY_DEADLINE_HUNT_WORKERS"
)

// deadlineRevisions are the revision hashes the model knows: the one the
// fleet stands on, the one the operator pushes, and the corrected push.
var deadlineRevisions = []string{"r1", "r2", "r3"}

func deadlineRevisionName(comp v1beta1.ComponentType, hash string) string {
	return deadlineService + "-" + string(comp) + "-" + hash
}

// deadlineRowKind is what the roll has done to one Instance.
type deadlineRowKind uint8

const (
	deadlineRowServing    deadlineRowKind = iota // every pod Ready on rev
	deadlineRowLost                              // the pods are gone; the workload rebuilds them on rev
	deadlineRowRecreating                        // the old pods are gone; new pods build toward target
	deadlineRowSurging                           // the old pods serve while a replacement builds toward target
	deadlineRowCreating                          // a new Instance builds toward target
)

var deadlineRowKindNames = [...]string{"", "lost", "recreate", "surge", "create"}

// deadlineRow is one Instance with the clock's view of it: when the attempt
// in flight opened, when the pods it or a rebuild created were created,
// when they come up (zero while the start can get no capacity), and when
// the Instance last came up (the row's readySince).
type deadlineRow struct {
	kind        deadlineRowKind
	rev         string
	target      string
	openedAt    time.Time
	createdAt   time.Time
	readyAt     time.Time
	readySince  time.Time
	firstServed time.Time
	// rebuilt marks an attempt that rebuilds a lost Instance at the roll's
	// target: the world's doing, not a start the roll's budget admitted.
	rebuilt bool
}

func (r deadlineRow) inFlight() bool {
	return r.kind == deadlineRowRecreating || r.kind == deadlineRowSurging || r.kind == deadlineRowCreating
}

// coming reports an Instance whose pods will come up at readyAt.
func (r deadlineRow) coming() bool { return r.kind != deadlineRowServing && !r.readyAt.IsZero() }

// toward is the revision the pods in flight build toward: the attempt's
// target, or a lost Instance's own revision, which its rebuild restores.
func (r deadlineRow) toward() string {
	if r.kind == deadlineRowLost {
		return r.rev
	}
	return r.target
}

// serving reports pods of the Instance in rotation: a serving row, or the
// old pods of a surging one.
func (r deadlineRow) serving() bool {
	return r.kind == deadlineRowServing || r.kind == deadlineRowSurging
}

func (r deadlineRow) String() string {
	s := r.rev
	if s == "" {
		s = "-"
	}
	if r.kind != deadlineRowServing {
		s += ":" + deadlineRowKindNames[r.kind]
		if r.readyAt.IsZero() {
			s += "(no capacity)"
		}
	}
	if r.target != "" {
		s += ">" + r.target
	}
	return s
}

// deadlineMember is one Component's replica as the world holds it.
type deadlineMember struct {
	comp       v1beta1.ComponentType
	rows       []deadlineRow
	desired    int32
	gang       int32
	budget     string
	updateRev  string
	current    string
	rollbackTo string
	partition  *int32
	generation int64
	// noCapacity marks a member whose starts toward the new revision can
	// get no capacity: its image cannot be pulled, so an attempt opened
	// under it never comes up until the fault is removed or a corrected
	// revision is pushed.
	noCapacity bool
}

func (m deadlineMember) String() string {
	parts := make([]string, 0, len(m.rows))
	for _, r := range m.rows {
		parts = append(parts, r.String())
	}
	s := fmt.Sprintf("%s(%d/%s) %s", m.comp, m.desired, m.budget, strings.Join(parts, " "))
	if m.partition != nil {
		s += fmt.Sprintf(" partition=%d", *m.partition)
	}
	if m.noCapacity {
		s += " no-capacity"
	}
	return s
}

// step is the member's own batch: its budget over its current count,
// rounded up, as the workload engine sizes it.
func (m deadlineMember) step() int32 {
	return utils.ScaledCountFromIntOrString(ptr.To(intstr.Parse(m.budget)), int32(len(m.rows)), true)
}

// buildTarget is the revision the member's workload builds toward: the
// rollback target its replica carries, else the spec.
func (m deadlineMember) buildTarget() string {
	if m.rollbackTo != "" {
		return query.RevisionFromName(m.rollbackTo).Hash()
	}
	return m.updateRev
}

// servingOn counts the member's Instances in rotation on a revision hash.
func (m deadlineMember) servingOn(hash string) int32 {
	var n int32
	for _, r := range m.rows {
		if r.serving() && r.rev == hash {
			n++
		}
	}
	return n
}

// onVersion counts the member's Instances that serve a revision or build
// toward it.
func (m deadlineMember) onVersion(hash string) int32 {
	var n int32
	for _, r := range m.rows {
		if (r.kind == deadlineRowServing && r.rev == hash) || (r.inFlight() && r.target == hash) {
			n++
		}
	}
	return n
}

// inFlightForBudget counts the Instances the member's budget is spent on:
// the replacements in flight under SurgeThenDrain, the Instances out of
// rotation under RecreatePod, a lost one among them.
func (m deadlineMember) inFlightForBudget(surges bool) int32 {
	var n int32
	for _, r := range m.rows {
		switch {
		case surges && r.kind == deadlineRowSurging:
			n++
		case !surges && (r.kind == deadlineRowRecreating || r.kind == deadlineRowLost):
			n++
		}
	}
	return n
}

// attemptsOpen counts the roll's own starts in flight, the ones its budget
// admits: a lost Instance's rebuild is the world's doing and not among them.
func (m deadlineMember) attemptsOpen(surges bool) int32 {
	var n int32
	for _, r := range m.rows {
		if r.rebuilt {
			continue
		}
		if (surges && r.kind == deadlineRowSurging) || (!surges && r.kind == deadlineRowRecreating) {
			n++
		}
	}
	return n
}

// waitsForCapacity reports a start of the member that can get no capacity.
func (m deadlineMember) waitsForCapacity() bool {
	for _, r := range m.rows {
		if r.kind != deadlineRowServing && r.readyAt.IsZero() {
			return true
		}
	}
	return false
}

// latestFirstService includes instances whose serving pods have since been lost.
func (m deadlineMember) latestFirstService(hash string) time.Time {
	var newest time.Time
	for _, row := range m.rows {
		if row.rev == hash {
			newest = laterOf(newest, row.firstServed)
		}
	}
	return newest
}

// newestAdmission is the newest moment pods of the member were created
// toward hash: an attempt opened toward it, or the rebuild of a lost
// Instance on it; zero when none is in flight.
func (m deadlineMember) newestAdmission(hash string) time.Time {
	var newest time.Time
	for _, r := range m.rows {
		if r.kind != deadlineRowServing && r.toward() == hash && r.createdAt.After(newest) {
			newest = r.createdAt
		}
	}
	return newest
}

// deadlineTiming is how long the world takes to bring a start up.
type deadlineTiming struct {
	name string
	// start is a pod's time from creation to Ready; lag the time from an
	// Instance's Ready to the pass that reads it (the status write and the
	// endpoint).
	start, lag time.Duration
	// stagger is the time between the members of a gang coming up, one
	// after another; placement the gang scheduler's wait before a gang's
	// pods start, zero under the default scheduler.
	stagger, placement time.Duration
	// slow is the start time on the slow node, under the last Instance of
	// each side, the first one a canary moves; zero for no slow node.
	slow time.Duration
}

func (t deadlineTiming) String() string { return t.name }

// deadlineTimings are the timings under exploration: the default
// scheduler, the gang scheduler's placement wait, and a slow node.
var deadlineTimings = []deadlineTiming{
	{name: "default", start: 20 * time.Second, lag: 5 * time.Second, stagger: 5 * time.Second},
	{name: "gang-scheduler", start: 20 * time.Second, lag: 5 * time.Second, stagger: 5 * time.Second, placement: 10 * time.Second},
	{name: "slow-node", start: 20 * time.Second, lag: 5 * time.Second, stagger: 5 * time.Second, slow: 60 * time.Second},
}

// deadlineBudgets is how many times the world may still do each costly
// thing in one run.
type deadlineBudgets struct {
	lostPods, noCapacity, pushes, rollbacks, pauses, resumes int8
}

// deadlineConfig is one configuration under exploration.
type deadlineConfig struct {
	name         string
	shape        [2]int32 // engine, decoder
	routers      int32
	gang         [2]int32
	strategy     v1beta1.UpdateStrategyType
	stepsName    string
	steps        []v1beta1.RolloutGroupStep
	readyTimeout time.Duration
	timing       deadlineTiming
	budgets      deadlineBudgets
}

func (c deadlineConfig) surges() bool { return c.strategy == v1beta1.UpdateStrategySurgeThenDrain }

func (c deadlineConfig) String() string {
	short := "recreate"
	if c.surges() {
		short = "surge"
	}
	s := fmt.Sprintf("%d:%d+router%d %s/10%% steps=%s timeout=%s timing=%s", c.shape[0], c.shape[1], c.routers, short, c.stepsName, c.readyTimeout, c.timing)
	if c.gang[0] > 1 || c.gang[1] > 1 {
		s += fmt.Sprintf(" gang%dx%d", c.gang[0], c.gang[1])
	}
	return s
}

// deadlineMove is one thing the world or the operator does between two
// passes.
type deadlineMove struct {
	kind   string
	member int
	idx    int
}

func (m deadlineMove) String() string {
	switch m.kind {
	case "podloss":
		return fmt.Sprintf("pod of member %d row %d lost", m.member, m.idx)
	case "nocapacity":
		return fmt.Sprintf("member %d can get no capacity", m.member)
	}
	return m.kind
}

// deadlineStop is one stop a pass recorded, with the picture at the stop:
// when the wait began, when an Instance of the unit last came up on the
// new revision, how many starts were coming up and the soonest of them,
// and whether a side could get no capacity since the later of those two
// moments (the engine cannot tell a start that waited on a fault from one
// that will never come up).
type deadlineStop struct {
	reason       v1beta1.CanaryFailureReason
	step         int32
	at           time.Time
	since        time.Time
	lastProgress time.Time
	admitted     time.Time
	coming       int
	fault        bool
	event        string
}

// A wait lasts until one timeout after it began or another instance first served.
func (s deadlineStop) anchor() time.Time {
	return laterOf(s.since, s.lastProgress)
}

// deadlineState is the model at one moment: the service as the controller
// holds it in memory, every member's replica, the clock, the budgets left,
// the stops the passes since the last move recorded, and the moves that led
// here.
type deadlineState struct {
	isvc    *v1beta1.InferenceService
	members []deadlineMember
	now     time.Time
	budgets deadlineBudgets
	stops   []deadlineStop
	// capacityBackAt is the last moment a member got its capacity back, by
	// the fault's removal or a corrected push; zero when none did.
	capacityBackAt time.Time
	unsettled      bool
	pushed         bool
	path           []deadlineMove
}

func (st *deadlineState) clone() *deadlineState {
	out := &deadlineState{
		isvc:           st.isvc.DeepCopy(),
		members:        make([]deadlineMember, len(st.members)),
		now:            st.now,
		budgets:        st.budgets,
		capacityBackAt: st.capacityBackAt,
		pushed:         st.pushed,
		path:           append([]deadlineMove(nil), st.path...),
	}
	for i, m := range st.members {
		m.rows = append([]deadlineRow(nil), m.rows...)
		if m.partition != nil {
			m.partition = ptr.To(*m.partition)
		}
		out.members[i] = m
	}
	return out
}

func (st *deadlineState) String() string {
	parts := make([]string, 0, len(st.members))
	for _, m := range st.members {
		parts = append(parts, m.String())
	}
	return strings.Join(parts, " | ")
}

// eventful reports a path with a move of the world or the operator beside
// the clock and the verbs a straight run answers holds with.
func (st *deadlineState) eventful() bool {
	for _, mv := range st.path {
		switch mv.kind {
		case "clock", "promote", "unpause":
		default:
			return true
		}
	}
	return false
}

// deadlineWorld builds the objects the production code reads from a state
// and runs the controller's pass over them.
type deadlineWorld struct {
	t      *testing.T
	cfg    deadlineConfig
	ctx    context.Context
	scheme *runtime.Scheme
	// passes counts controller passes; dispatches the canary dispatches in them.
	passes, dispatches int
}

func newDeadlineWorld(t *testing.T, cfg deadlineConfig, scheme *runtime.Scheme) *deadlineWorld {
	return &deadlineWorld{t: t, cfg: cfg, ctx: context.Background(), scheme: scheme}
}

// deadlineFailure is an error the production code returned inside a pass;
// the exploration records it as a finding of its own.
type deadlineFailure string

func (w *deadlineWorld) fail(format string, args ...any) {
	panic(deadlineFailure(fmt.Sprintf(format, args...)))
}

// deadlineISVC is the service: the engine, the decoder and the routers
// declared with their counts, and one canary group over them with the
// step list and the plan's ready timeout, the way step lists are usually written.
func deadlineISVC(cfg deadlineConfig) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: deadlineService, Namespace: deadlineNamespace, Generation: 1}}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(cfg.shape[0]))}}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(cfg.shape[1]))}}
	comps := []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	if cfg.routers > 0 {
		isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(cfg.routers))}}
		comps = append(comps, v1beta1.RouterComponent)
	}
	canary := &v1beta1.GroupCanary{Steps: append([]v1beta1.RolloutGroupStep(nil), cfg.steps...)}
	if cfg.readyTimeout > 0 {
		canary.ReadyTimeout = &metav1.Duration{Duration: cfg.readyTimeout}
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: comps, Canary: canary}}}
	return isvc
}

// initial is the moment after the operator pushed the second revision:
// every Instance serves the first one, and every replica's target is the
// second.
func (w *deadlineWorld) initial() *deadlineState {
	st := &deadlineState{isvc: deadlineISVC(w.cfg), now: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), budgets: w.cfg.budgets}
	add := func(comp v1beta1.ComponentType, desired, gang int32) {
		rows := make([]deadlineRow, desired)
		for idx := range rows {
			rows[idx] = deadlineRow{kind: deadlineRowServing, rev: deadlineRevisions[0], readySince: st.now, firstServed: st.now}
		}
		st.members = append(st.members, deadlineMember{
			comp: comp, rows: rows, desired: desired, gang: gang, budget: "10%",
			updateRev: deadlineRevisions[1], current: deadlineRevisions[0], generation: 1,
		})
	}
	add(v1beta1.EngineComponent, w.cfg.shape[0], w.cfg.gang[0])
	add(v1beta1.DecoderComponent, w.cfg.shape[1], w.cfg.gang[1])
	if w.cfg.routers > 0 {
		add(v1beta1.RouterComponent, w.cfg.routers, 1)
	}
	return st
}

// startTime is how long a start of member i's Instance idx takes to come
// up: a pod's start, or the slow node's under the last Instance of a
// pairing side; the gang scheduler's placement wait before a gang starts;
// and the members of a gang coming up one after another.
func (w *deadlineWorld) startTime(st *deadlineState, i, idx int) time.Duration {
	m := st.members[i]
	t := w.cfg.timing
	d := t.start
	if t.slow > 0 && m.comp != v1beta1.RouterComponent && idx == int(m.desired)-1 {
		d = t.slow
	}
	if m.gang > 1 {
		d += t.placement + time.Duration(m.gang-1)*t.stagger
	}
	return d
}

// rollup publishes each member's current revision the way the replica's
// status does: the revision every Instance serves, once they all serve
// one.
func (w *deadlineWorld) rollup(st *deadlineState) {
	for i := range st.members {
		m := &st.members[i]
		shared := ""
		for _, r := range m.rows {
			if r.kind != deadlineRowServing || (shared != "" && r.rev != shared) {
				shared = ""
				break
			}
			shared = r.rev
		}
		if shared != "" {
			m.current = shared
		}
	}
}

// rowStatus is one Instance row as the replica publishes it: the phase, the
// revisions, the pod counts at the gang's size, the operation, and the
// moment the Instance came up for the rows that serve.
func deadlineRowStatus(m deadlineMember, idx int, row deadlineRow) v1beta1.OMENativeInstanceStatus {
	rs := v1beta1.OMENativeInstanceStatus{Index: int32(idx)}
	running, target := deadlineRevisionName(m.comp, row.rev), deadlineRevisionName(m.comp, row.target)
	op := func(id string, kind v1beta1.InstanceOperationType, step string) *v1beta1.InstanceOperation {
		return &v1beta1.InstanceOperation{ID: id, Type: kind, Step: step}
	}
	ready := func(count int32) {
		rs.ReadyPodCount, rs.ServingPodCount, rs.AvailablePodCount = count, count, count
		rs.ReadySince = &metav1.Time{Time: row.readySince}
	}
	switch row.kind {
	case deadlineRowServing:
		rs.Phase, rs.RunningRevision, rs.PodCount = v1beta1.OMENativeInstanceReady, running, m.gang
		ready(m.gang)
	case deadlineRowLost:
		rs.Phase, rs.RunningRevision, rs.PodCount = v1beta1.OMENativeInstanceRestarting, running, m.gang
		rs.Operation = op("repair", v1beta1.InstanceOperationRestart, "")
	case deadlineRowRecreating:
		rs.Phase, rs.RunningRevision, rs.TargetRevision, rs.PodCount = v1beta1.OMENativeInstanceUpdating, running, target, m.gang
		rs.Operation = op("attempt", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepDrain)
	case deadlineRowSurging:
		rs.Phase, rs.RunningRevision, rs.TargetRevision, rs.PodCount = v1beta1.OMENativeInstanceUpdating, running, target, 2*m.gang
		ready(m.gang)
		rs.Operation = op("attempt", v1beta1.InstanceOperationUpdate, workloadtypes.UpdateStepSurge)
	case deadlineRowCreating:
		rs.Phase, rs.TargetRevision, rs.PodCount = v1beta1.OMENativeInstanceCreating, target, m.gang
		rs.Operation = op("create", v1beta1.InstanceOperationCreate, "")
	}
	return rs
}

// replica is the InferenceReplica a member publishes.
func (w *deadlineWorld) replica(st *deadlineState, i int) *v1beta1.InferenceReplica {
	m := st.members[i]
	r := ir(deadlineNamespace, deadlineService, m.comp, m.updateRev)
	r.Generation = m.generation
	r.Spec.Replicas = ptr.To(m.desired)
	r.Spec.Runners = gateRunners(m.gang)
	rolling := &v1beta1.RollingUpdate{}
	budget := intstr.Parse(m.budget)
	if w.cfg.surges() {
		rolling.MaxSurge = &budget
	} else {
		rolling.MaxUnavailable = &budget
	}
	r.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: w.cfg.strategy, RollingUpdate: rolling}}
	if m.partition != nil || m.rollbackTo != "" {
		r.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: m.partition}
		if m.rollbackTo != "" {
			r.Spec.Pacing.RollbackToRevision = ptr.To(m.rollbackTo)
		}
	}
	r.Status.ObservedGeneration = m.generation
	r.Status.CurrentRevision = deadlineRevisionName(m.comp, m.current)
	r.Status.UpdateRevision = deadlineRevisionName(m.comp, m.updateRev)
	r.Status.Replicas = int32(len(m.rows))
	var ready, updated int32
	for idx, row := range m.rows {
		if row.serving() {
			ready++
		}
		if row.kind == deadlineRowServing && row.rev == m.updateRev {
			updated++
		}
		r.Status.InstanceStatuses = append(r.Status.InstanceStatuses, deadlineRowStatus(m, idx, row))
	}
	r.Status.ReadyReplicas, r.Status.ServingReplicas, r.Status.AvailableReplicas, r.Status.UpdatedReplicas = ready, ready, ready, updated
	return r
}

// pods are one Instance's pods as the kubelet reports them, the gang's
// worth per revision in play.
func (w *deadlineWorld) pods(m deadlineMember, idx int, row deadlineRow) []runtime.Object {
	add := func(rev, suffix string, ready bool, created time.Time) []runtime.Object {
		out := gateInstancePods(deadlineNamespace, deadlineService, m.comp, idx, m.gang, m.gang, rev, suffix, ready)
		for _, o := range out {
			o.(*corev1.Pod).CreationTimestamp = metav1.NewTime(created)
		}
		return out
	}
	switch row.kind {
	case deadlineRowServing:
		return add(row.rev, "", true, time.Time{})
	case deadlineRowLost:
		return add(row.rev, "", false, row.createdAt)
	case deadlineRowRecreating, deadlineRowCreating:
		return add(row.target, "", false, row.createdAt)
	case deadlineRowSurging:
		return append(add(row.rev, "", true, time.Time{}), add(row.target, "-s", false, row.createdAt)...)
	}
	return nil
}

// objects are everything the pass reads: the service, each member's replica
// and pods, and every revision of every member.
func (w *deadlineWorld) objects(st *deadlineState) []runtime.Object {
	objs := []runtime.Object{st.isvc.DeepCopy()}
	for i, m := range st.members {
		objs = append(objs, w.replica(st, i))
		for idx, row := range m.rows {
			objs = append(objs, w.pods(m, idx, row)...)
		}
		for n, hash := range deadlineRevisions {
			objs = append(objs, canaryControllerRevision(deadlineNamespace, deadlineService, string(m.comp), hash, int64(n+1)))
		}
	}
	return objs
}

func (w *deadlineWorld) client(st *deadlineState) client.Client {
	return fake.NewClientBuilder().WithScheme(w.scheme).WithRuntimeObjects(w.objects(st)...).Build()
}

// replicaReader serves the members' replicas to the coordination gate from
// the model's state, the way the replica controller's live reader does:
// every start of the pass so far is on its row before the next start is
// asked about.
func (w *deadlineWorld) replicaReader(st *deadlineState) memberReplicaReader {
	comps := make([]v1beta1.ComponentType, len(st.members))
	for i, m := range st.members {
		comps[i] = m.comp
	}
	return memberReplicaReader{namespace: deadlineNamespace, service: deadlineService, comps: comps, replica: func(i int) *v1beta1.InferenceReplica { return w.replica(st, i) }}
}

// startAdmitted asks the coordination update gate about one more start of
// member i toward target, with admitted starts already taken in this pass,
// under the chart's prefill/decode settings.
func (w *deadlineWorld) startAdmitted(st *deadlineState, i int, from, target string, admitted int32) bool {
	m := st.members[i]
	revision := canaryControllerRevision(deadlineNamespace, deadlineService, string(m.comp), target, int64(sort.SearchStrings(deadlineRevisions, target)+1))
	return coordinationAdmits(w.ctx, w.replicaReader(st), st.isvc, m.comp, deadlineRevisionName(m.comp, from), revision, w.cfg.strategy, admitted)
}

// open starts member i's Instance idx toward target on the clock: the
// attempt opens now, its pods are created now and come up after the start
// time, or never while the member can get no capacity toward the new
// revision.
func (w *deadlineWorld) open(st *deadlineState, i, idx int, target string) {
	m := &st.members[i]
	r := &m.rows[idx]
	r.target, r.openedAt, r.createdAt, r.readyAt = target, st.now, st.now, st.now.Add(w.startTime(st, i, idx))
	if m.noCapacity && target == m.updateRev {
		r.readyAt = time.Time{}
	}
}

// heldRows are the lowest-indexed Instances off the target, the
// partition's worth of them. An attempt toward a revision that is no
// longer the target turns toward the target and is timed again, and a
// lost Instance the roll may move is rebuilt at the target, as the
// workload's repair yields to the roll.
func (w *deadlineWorld) heldRows(st *deadlineState, i int, target string) map[int]bool {
	m := &st.members[i]
	var partition int32
	if m.partition != nil {
		partition = *m.partition
	}
	held := map[int]bool{}
	var holding int32
	for idx := range m.rows {
		r := &m.rows[idx]
		if r.inFlight() && r.target != target {
			w.open(st, i, idx, target)
		}
		if r.inFlight() || r.rev == target {
			continue
		}
		if holding < partition {
			held[idx] = true
			holding++
		}
	}
	for idx := range m.rows {
		if r := &m.rows[idx]; r.kind == deadlineRowLost && r.rev != target && !held[idx] {
			r.kind, r.rebuilt = deadlineRowRecreating, true
			w.open(st, i, idx, target)
		}
	}
	return held
}

// workloadStep is the workload engine's reaction to the partition and the
// rollback target its replica carries: the held Instances stay, and the
// rest start toward the target under the member's strategy and budget,
// each start admitted by the coordination update gate first. A paused
// rollout starts nothing new.
func (w *deadlineWorld) workloadStep(st *deadlineState, i int) {
	m := &st.members[i]
	target := m.buildTarget()
	held := w.heldRows(st, i, target)
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused {
		return
	}
	budget := m.step()
	inFlight := m.inFlightForBudget(w.cfg.surges())
	var admitted int32
	for idx := range m.rows {
		r := &m.rows[idx]
		if held[idx] || r.kind != deadlineRowServing || r.rev == target {
			continue
		}
		if inFlight >= budget || !w.startAdmitted(st, i, r.rev, target, admitted) {
			break
		}
		r.kind = deadlineRowRecreating
		if w.cfg.surges() {
			r.kind = deadlineRowSurging
		}
		w.open(st, i, idx, target)
		inFlight++
		admitted++
	}
}

// serveDue brings up every Instance whose pods the pass can read Ready: the
// pods came up a lag ago, the status write and the endpoint behind them.
// An attempt lands on its target, a lost Instance comes back on its own
// revision, and the row's readySince is the moment the pods came up.
func (w *deadlineWorld) serveDue(st *deadlineState) {
	for i := range st.members {
		for idx := range st.members[i].rows {
			r := &st.members[i].rows[idx]
			if !r.coming() || r.readyAt.Add(w.cfg.timing.lag).After(st.now) {
				continue
			}
			if r.inFlight() && r.rev != r.target {
				r.rev = r.target
				r.firstServed = r.readyAt
			}
			r.kind, r.target, r.readySince, r.rebuilt = deadlineRowServing, "", r.readyAt, false
			r.openedAt, r.createdAt, r.readyAt = time.Time{}, time.Time{}, time.Time{}
		}
	}
}

// unit reads the one canary group's record; nil when the service has none.
func (w *deadlineWorld) unit(st *deadlineState) *pairUnit {
	return canaryUnitOf(st.isvc)
}

// stopReason is the reason of the unit's recorded stop, empty when it
// stands no stop.
func (w *deadlineWorld) stopReason(st *deadlineState) v1beta1.CanaryFailureReason {
	u := w.unit(st)
	if u == nil || u.record == nil || u.record.Failed == nil {
		return ""
	}
	return u.record.Failed.Reason
}

// pass is one controller pass at the clock's moment: the Instances due
// come up, then the run layer, the binding of a freshly opened run, the
// partition each member is projected with and the workload's reaction to
// it, then the canary dispatch, and the read-back of the rollback target
// the dispatch wrote on each replica. A stop the dispatch records is noted
// with the picture at that moment.
func (w *deadlineWorld) pass(st *deadlineState) {
	w.serveDue(st)
	w.rollup(st)
	isvc := st.isvc
	c := w.client(st)
	events := &gateEvents{}
	out, err := rolloutrun.Reconcile(w.ctx, rolloutrun.Inputs{Client: c, Reader: c, Recorder: events, ISVC: isvc, Now: st.now})
	if err != nil {
		w.fail("run layer: %v (state %s)", err, st)
	}
	w.passes++
	policies := out.Policies
	if out.Opened {
		for _, g := range rollout.CanaryGroups(isvc, policies) {
			if err := BindRun(w.ctx, c, isvc, g, RunOpen{Adopted: out.AdoptedGroup(g), Closed: out.Closed}); err != nil {
				w.fail("bind run: %v", err)
			}
		}
	}
	// The projector writes every member's partition in the service's pass;
	// each member's workload then reads its peers' partitions as written.
	for i := range st.members {
		var p *int32
		if resolver := PartitionResolver(isvc, policies, st.members[i].comp); resolver != nil {
			p = resolver(st.members[i].desired)
			if p != nil && *p > st.members[i].desired {
				p = ptr.To(st.members[i].desired)
			}
		} else {
			st.members[i].rollbackTo = ""
		}
		st.members[i].partition = p
	}
	for i := range st.members {
		w.workloadStep(st, i)
	}
	w.rollup(st)
	c = w.client(st)
	stoppedBefore := w.stopReason(st) != ""
	for _, g := range rollout.CanaryGroups(isvc, policies) {
		if _, err := Dispatch(w.ctx, DispatchDeps{
			Client: c, Reader: c, Recorder: events, ISVC: isvc, Policies: policies, Now: st.now,
			DefaultReadyTimeout: cellReadyTimeout, Requeue: reconcileRequeue, ParkedRequeue: failedRequeue,
			ComponentRunnerPorts: canaryRunnerPorts(), Group: g,
		}); err != nil {
			w.fail("dispatch: %v (state %s)", err, st)
		}
		w.dispatches++
	}
	if reason := w.stopReason(st); reason != "" && !stoppedBefore {
		w.noteStop(st, reason, events)
	}
	for i := range st.members {
		r := &v1beta1.InferenceReplica{}
		if err := c.Get(w.ctx, irprojector.RoleReplicaKey(isvc, st.members[i].comp), r); err != nil {
			w.fail("read replica: %v", err)
		}
		st.members[i].rollbackTo = ""
		if r.Spec.Pacing != nil && r.Spec.Pacing.RollbackToRevision != nil {
			st.members[i].rollbackTo = *r.Spec.Pacing.RollbackToRevision
		}
	}
}

// noteStop records when the wait began, when another instance first served,
// how many starts are pending and when the latest start was admitted.
// It also records whether capacity was missing and which event reported the stop.
func (w *deadlineWorld) noteStop(st *deadlineState, reason v1beta1.CanaryFailureReason, events *gateEvents) {
	u := w.unit(st)
	cs := u.record
	stop := deadlineStop{reason: reason, step: cs.CurrentStep, at: st.now}
	if cs.CapacityWaitSince != nil {
		stop.since = cs.CapacityWaitSince.Time
	}
	for _, m := range st.members {
		stop.lastProgress = laterOf(stop.lastProgress, m.latestFirstService(cs.CanaryRevisionHash))
		stop.admitted = laterOf(stop.admitted, m.newestAdmission(cs.CanaryRevisionHash))
		if m.noCapacity {
			stop.fault = true
		}
		for _, r := range m.rows {
			if !r.coming() || r.toward() != cs.CanaryRevisionHash {
				continue
			}
			stop.coming++
		}
	}
	if st.capacityBackAt.After(stop.anchor()) {
		stop.fault = true
	}
	for _, e := range events.messages {
		if strings.Contains(e, EventReasonCanaryRollHeld) {
			stop.event = e
		}
	}
	st.stops = append(st.stops, stop)
}

// settle runs passes until a pass changes nothing the key reads.
func (w *deadlineWorld) settle(st *deadlineState) {
	for round := 0; round < 8; round++ {
		before := st.key()
		w.pass(st)
		if st.key() == before {
			return
		}
	}
	st.unsettled = true
}

// The model visits both the progress deadline and pod creation times plus the
// timeout. A deadline check can catch a wait extended by creation alone.
func (w *deadlineWorld) deadlines(st *deadlineState) []time.Time {
	u := w.unit(st)
	if u == nil || u.record == nil {
		return nil
	}
	var out []time.Time
	cs := u.record
	if cs.CapacityWaitSince != nil {
		out = append(out, cs.CapacityWaitSince.Add(w.timeout()))
		for _, m := range st.members {
			for _, at := range []time.Time{m.latestFirstService(cs.CanaryRevisionHash), m.newestAdmission(cs.CanaryRevisionHash)} {
				if at.After(cs.CapacityWaitSince.Time) {
					out = append(out, at.Add(w.timeout()))
				}
			}
		}
	}
	steps := u.group.Canary.Steps
	if cs.CurrentStep < 0 || int(cs.CurrentStep) >= len(steps) || cs.StepEnteredTime == nil {
		return out
	}
	step := steps[cs.CurrentStep]
	if step.Pause != nil && step.Pause.Duration != nil {
		out = append(out, cs.StepEnteredTime.Add(step.Pause.Duration.Duration))
	}
	if delay := u.group.Canary.ScaleDownDelaySeconds; int(cs.CurrentStep) == len(steps)-1 && delay != nil && *delay > 0 {
		out = append(out, cs.StepEnteredTime.Add(time.Duration(*delay)*time.Second))
	}
	return out
}

// timeout is the ready timeout the plan sets, else the operator's default.
func (w *deadlineWorld) timeout() time.Duration {
	if w.cfg.readyTimeout > 0 {
		return w.cfg.readyTimeout
	}
	return cellReadyTimeout
}

// nextMoment is the next moment the controller acts on: the pass that
// reads the soonest Instance coming up, or the pass after the soonest
// deadline still ahead. None when nothing is coming and no deadline is
// ahead.
func (w *deadlineWorld) nextMoment(st *deadlineState) (time.Time, bool) {
	var next time.Time
	consider := func(t time.Time) {
		if t.After(st.now) && (next.IsZero() || t.Before(next)) {
			next = t
		}
	}
	for _, m := range st.members {
		for _, r := range m.rows {
			if r.coming() {
				consider(r.readyAt.Add(w.cfg.timing.lag))
			}
		}
	}
	for _, d := range w.deadlines(st) {
		consider(d.Add(time.Second))
	}
	return next, !next.IsZero()
}

// key is the state as the model distinguishes it: the rows of every member
// with what is coming and when, the spec, the service's annotations and
// status, and the budgets left.
func (st *deadlineState) key() string {
	var b strings.Builder
	for _, m := range st.members {
		for _, r := range m.rows {
			fmt.Fprintf(&b, "%d%s>%s@%d/%d/%d,", r.kind, r.rev, r.target, r.readyAt.Unix(), r.createdAt.Unix(), r.firstServed.Unix())
		}
		p := "-"
		if m.partition != nil {
			p = strconv.Itoa(int(*m.partition))
		}
		fmt.Fprintf(&b, "|d%d u%s c%s rb%s p%s g%d nc%t;", m.desired, m.updateRev, m.current, m.rollbackTo, p, m.generation, m.noCapacity)
	}
	keys := make([]string, 0, len(st.isvc.Annotations))
	for k, v := range st.isvc.Annotations {
		keys = append(keys, k+"="+v)
	}
	sort.Strings(keys)
	b.WriteString("a:" + strings.Join(keys, ",") + ";")
	if r := st.isvc.Status.Rollout; r != nil {
		if r.ActiveRun != nil {
			b.WriteString("run:" + r.ActiveRun.RunID)
		}
		if r.LastRun != nil {
			b.WriteString("last:" + string(r.LastRun.Outcome))
		}
		b.WriteString(";")
	}
	comps := make([]string, 0, len(st.isvc.Status.Components))
	for c := range st.isvc.Status.Components {
		comps = append(comps, string(c))
	}
	sort.Strings(comps)
	for _, c := range comps {
		cs := st.isvc.Status.Components[v1beta1.ComponentType(c)]
		fmt.Fprintf(&b, "%s:%s:", c, cs.RolloutPhase)
		for _, t := range cs.Traffic {
			fmt.Fprintf(&b, "%s=%d,", t.RevisionName, t.Percent)
		}
		if rec := cs.Canary; rec != nil {
			fmt.Fprintf(&b, "rec(%s,%s,%s,%d,%d,%s,%t,%s,", rec.TargetID, rec.CanaryRevisionHash, rec.StableRevisionHash, rec.CurrentStep, rec.ObservedTrafficWeight, rec.PromotedThrough, rec.PreStepHold, rec.RolledBackRevisionHash)
			if rec.Failed != nil {
				b.WriteString(string(rec.Failed.Reason))
			}
			since := int64(0)
			if rec.CapacityWaitSince != nil {
				since = rec.CapacityWaitSince.Unix()
			}
			if p := rec.CapacityProgress; p != nil {
				fmt.Fprintf(&b, ",%d,%v", p.LastReadyTime.Unix(), p.ServedInstances)
			}
			fmt.Fprintf(&b, ",%d,%t)", since, rec.StepEnteredTime != nil)
		}
		b.WriteString(";")
	}
	fmt.Fprintf(&b, "budgets:%+v;", st.budgets)
	return b.String()
}

// finished reports a run at its end: no run open, every Instance serving,
// and the unit's record at the done mark and Stable, or rolled back.
func (w *deadlineWorld) finished(st *deadlineState) bool {
	if v1beta1.RolloutRunActive(st.isvc) {
		return false
	}
	for _, m := range st.members {
		for _, r := range m.rows {
			if r.kind != deadlineRowServing {
				return false
			}
		}
	}
	u := w.unit(st)
	if u == nil {
		return true
	}
	switch u.state {
	case rollout.CanaryStateIdle, rollout.CanaryStateRolledBack:
		return true
	case rollout.CanaryStateDone:
		return u.phase == v1beta1.RolloutPhaseStable
	}
	return false
}

// progressMoves is the world's own move: the clock reaching the next
// moment the controller acts on.
func (w *deadlineWorld) progressMoves(st *deadlineState) []deadlineMove {
	if _, ok := w.nextMoment(st); ok {
		return []deadlineMove{{kind: "clock"}}
	}
	return nil
}

// releaseMoves are the verbs a hold names as its way out: the end of a
// pause, a promote at a gate, a resume or a rollback of a stopped unit, a
// corrected push at a stopped step, and the capacity a side could not get
// coming back. The exploration spends budgets on them; the classification
// of a quiet state asks for them regardless, since a budget is the model's
// bound and not a hold.
func (w *deadlineWorld) releaseMoves(st *deadlineState, ignoreBudget bool) []deadlineMove {
	var out []deadlineMove
	ann := st.isvc.Annotations
	budgets := st.budgets
	if ignoreBudget {
		budgets = deadlineBudgets{resumes: 1, rollbacks: 1, pushes: 1}
	}
	if paused, _ := constants.RolloutPauseState(ann); paused {
		out = append(out, deadlineMove{kind: "unpause"})
	}
	for i, m := range st.members {
		if m.noCapacity && m.waitsForCapacity() {
			out = append(out, deadlineMove{kind: "capacity-back", member: i})
		}
	}
	u := w.unit(st)
	if u == nil || u.record == nil {
		return out
	}
	_, promoting := ann[constants.RolloutPromoteAnnotation]
	switch u.state {
	case rollout.CanaryStateServing, rollout.CanaryStatePreHold, rollout.CanaryStateDraining:
		if !promoting {
			out = append(out, deadlineMove{kind: "promote"})
		}
	case rollout.CanaryStateFailed, rollout.CanaryStateRolledBack:
		if _, resuming := ann[constants.RolloutResumeAnnotation]; !resuming && budgets.resumes > 0 {
			out = append(out, deadlineMove{kind: "resume"})
		}
		if u.state == rollout.CanaryStateFailed && budgets.rollbacks > 0 && u.record.RolledBackRevisionHash == "" {
			out = append(out, deadlineMove{kind: "rollback"})
		}
		if u.state == rollout.CanaryStateFailed && budgets.pushes > 0 && st.members[0].updateRev != deadlineRevisions[2] {
			out = append(out, deadlineMove{kind: "push"})
		}
	}
	return out
}

// eventMoves are the operator's and the world's costly moves, each limited
// by its budget: a pause, a rollback of a live unit, a pod lost on the new
// revision of either pairing side, a side whose starts toward the new
// revision can get no capacity, and in the full mode a corrected push at
// any live moment.
func (w *deadlineWorld) eventMoves(st *deadlineState, full bool) []deadlineMove {
	var out []deadlineMove
	ann := st.isvc.Annotations
	b := st.budgets
	if paused, _ := constants.RolloutPauseState(ann); !paused && b.pauses > 0 {
		out = append(out, deadlineMove{kind: "pause"})
	}
	u := w.unit(st)
	live := u != nil && u.record != nil && u.state != rollout.CanaryStateDone && u.state != rollout.CanaryStateRolledBack && u.state != rollout.CanaryStateRollingBack && u.state != rollout.CanaryStateFailed
	if !live {
		return out
	}
	if b.rollbacks > 0 && u.record.RolledBackRevisionHash == "" {
		out = append(out, deadlineMove{kind: "rollback"})
	}
	if full && b.pushes > 0 && st.members[0].updateRev != deadlineRevisions[2] {
		out = append(out, deadlineMove{kind: "push"})
	}
	for i, m := range st.members {
		if m.comp == v1beta1.RouterComponent {
			continue
		}
		if b.noCapacity > 0 && !m.noCapacity && m.onVersion(m.updateRev) < m.desired {
			out = append(out, deadlineMove{kind: "nocapacity", member: i})
		}
		if b.lostPods == 0 {
			continue
		}
		for idx, r := range m.rows {
			if r.kind == deadlineRowServing && r.rev == u.record.CanaryRevisionHash {
				out = append(out, deadlineMove{kind: "podloss", member: i, idx: idx})
				break
			}
		}
	}
	return out
}

// apply makes one move and lets the controller settle on it. The clock's
// move lands on the next moment; every other move takes one second.
func (w *deadlineWorld) apply(st *deadlineState, mv deadlineMove) *deadlineState {
	next := st.clone()
	next.path = append(next.path, mv)
	next.now = next.now.Add(time.Second)
	switch mv.kind {
	case "clock":
		if moment, ok := w.nextMoment(st); ok {
			next.now = moment
		}
	case "promote", "resume":
		if u := w.unit(next); u != nil && u.record != nil {
			annotate(next.isvc, w.verbAnnotation(mv.kind), u.record.CanaryRevisionHash)
		}
		if mv.kind == "resume" {
			next.budgets.resumes--
		}
	case "pause":
		next.budgets.pauses--
		annotate(next.isvc, constants.PausedRolloutAnnotation, "true")
	case "unpause":
		delete(next.isvc.Annotations, constants.PausedRolloutAnnotation)
	case "rollback":
		next.budgets.rollbacks--
		annotate(next.isvc, constants.RolloutRollbackAnnotation, "true")
	case "podloss":
		next.budgets.lostPods--
		w.losePod(next, mv.member, mv.idx)
	case "nocapacity":
		next.budgets.noCapacity--
		w.takeCapacity(next, mv.member)
	case "capacity-back":
		w.giveCapacity(next, mv.member)
	case "push":
		next.budgets.pushes--
		next.pushed = true
		for i := range next.members {
			next.members[i].updateRev = deadlineRevisions[2]
			next.members[i].generation++
			w.giveCapacity(next, i)
		}
		next.isvc.Generation++
	default:
		w.fail("unknown move %q", mv.kind)
	}
	w.settle(next)
	return next
}

// verbAnnotation is the annotation a promote or a resume writes.
func (w *deadlineWorld) verbAnnotation(kind string) string {
	if kind == "resume" {
		return constants.RolloutResumeAnnotation
	}
	return constants.RolloutPromoteAnnotation
}

// losePod takes a serving Instance's pods away; the workload rebuilds them
// on the Instance's own revision, on the clock, or never while that
// revision is the new one and the member can get no capacity toward it.
func (w *deadlineWorld) losePod(st *deadlineState, i, idx int) {
	m := &st.members[i]
	r := &m.rows[idx]
	r.kind, r.target, r.openedAt, r.createdAt, r.readyAt = deadlineRowLost, "", st.now, st.now, st.now.Add(w.startTime(st, i, idx))
	if m.noCapacity && r.rev == m.updateRev {
		r.readyAt = time.Time{}
	}
}

// takeCapacity takes a member's capacity toward the new revision away: the
// starts in flight toward it stop coming up.
func (w *deadlineWorld) takeCapacity(st *deadlineState, i int) {
	m := &st.members[i]
	m.noCapacity = true
	for idx := range m.rows {
		r := &m.rows[idx]
		toward := r.target
		if r.kind == deadlineRowLost {
			toward = r.rev
		}
		if r.kind != deadlineRowServing && toward == m.updateRev {
			r.readyAt = time.Time{}
		}
	}
}

// giveCapacity gives a member its capacity back, by the fault's removal or
// a corrected push: every start that was waiting on it comes up a whole
// start time from now.
func (w *deadlineWorld) giveCapacity(st *deadlineState, i int) {
	m := &st.members[i]
	if m.noCapacity || m.waitsForCapacity() {
		st.capacityBackAt = st.now
	}
	m.noCapacity = false
	for idx := range m.rows {
		if r := &m.rows[idx]; r.kind != deadlineRowServing && r.readyAt.IsZero() {
			r.openedAt, r.readyAt = st.now, st.now.Add(w.startTime(st, i, idx))
		}
	}
}

// deadlineFinding is one reading at one state.
type deadlineFinding struct {
	class   string
	message string
	state   *deadlineState
}

// check reads every invariant at one settled state.
func (w *deadlineWorld) check(st *deadlineState, full bool) []deadlineFinding {
	var out []deadlineFinding
	add := func(class, format string, args ...any) {
		out = append(out, deadlineFinding{class: class, message: fmt.Sprintf(format, args...), state: st})
	}
	for _, stop := range st.stops {
		class, message := w.readStop(stop)
		add(class, "%s", message)
	}
	if st.unsettled {
		add("unsettled", "the controller kept changing its status for eight passes with no move in between")
	}
	w.checkCapacityWait(st, add)
	for _, m := range st.members {
		if n, budget := m.attemptsOpen(w.cfg.surges()), m.step(); n > budget {
			add("budget-exceeded", "%s has %d starts of the roll in flight against a budget of %d: %s", m.comp, n, budget, st)
		}
	}
	w.checkSidesTogether(st, add)
	if w.finished(st) {
		outcome := "no-run"
		if r := st.isvc.Status.Rollout; r != nil && r.LastRun != nil {
			outcome = strings.ToLower(string(r.LastRun.Outcome))
		}
		add("end-"+outcome, "the run reached its end: %s", w.describe(st))
	} else if len(w.progressMoves(st)) == 0 {
		class, message := w.classifyQuiet(st, full)
		add(class, "%s", message)
	}
	return out
}

// The model dates progress from the first time each instance served its target.
// Pod creation and repair can continue throughout an expired wait.
func (w *deadlineWorld) readStop(stop deadlineStop) (string, string) {
	if stop.reason != v1beta1.CanaryFailureCapacityTimeout {
		return "stop-" + strings.ToLower(string(stop.reason)), fmt.Sprintf("the unit stopped at step %d with reason %s", stop.step, stop.reason)
	}
	picture := fmt.Sprintf("step %d stopped for capacity %s after the wait began; an Instance of the unit last came up on the new revision %s; a start was last admitted toward it %s (ready timeout %s)",
		stop.step, stop.at.Sub(stop.since), deadlineAgo(stop.at, stop.lastProgress), deadlineAgo(stop.at, stop.admitted), w.timeout())
	switch {
	case stop.at.Before(stop.anchor().Add(w.timeout())):
		return "capacity-stopped-before-the-deadline", picture
	case stop.fault:
		if stop.at.After(stop.anchor().Add(w.timeout() + w.cfg.timing.lag + 2*time.Second)) {
			return "no-capacity-stopped-late", picture + "; a side could get no capacity since the wait's anchor, and the stop came late"
		}
		return "no-capacity-stopped", picture + "; a side could get no capacity since the wait's anchor"
	case stop.coming > 0:
		return "no-progress-inside-the-ready-timeout", fmt.Sprintf("%s, with %d starts still coming up", picture, stop.coming)
	}
	return "healthy-step-stopped-with-nothing-coming-up", picture + ", with nothing coming up and no fault in the world; " + stop.event
}

// deadlineAgo says how long before at the moment t came, or that it never
// came.
func deadlineAgo(at, t time.Time) string {
	if t.IsZero() {
		return "at no time"
	}
	return at.Sub(t).String() + " before the stop"
}

// A blocked member must stop one timeout after the last distinct instance first served.
func (w *deadlineWorld) checkCapacityWait(st *deadlineState, add func(class, format string, args ...any)) {
	u := w.unit(st)
	if u == nil || u.record == nil || u.record.CapacityWaitSince == nil {
		return
	}
	switch u.state {
	case rollout.CanaryStateStaging, rollout.CanaryStateServing, rollout.CanaryStatePreHold, rollout.CanaryStateDraining, rollout.CanaryStateDone:
	default:
		return
	}
	fault := false
	anchor := u.record.CapacityWaitSince.Time
	for _, m := range st.members {
		fault = fault || m.noCapacity
		anchor = laterOf(anchor, m.latestFirstService(u.record.CanaryRevisionHash))
	}
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused || !fault {
		return
	}
	if st.now.After(anchor.Add(w.timeout() + w.cfg.timing.lag + 2*time.Second)) {
		add("no-capacity-not-stopped", "step %d still waits for a blocked member after %s with no new serving instance (timeout %s): %s",
			u.record.CurrentStep, st.now.Sub(anchor), w.timeout(), w.describe(st))
	}
}

// checkSidesTogether reads the new version on one side only past one batch
// of that side: on a straight run the batch step moves the decoder first
// and the engines once it serves, so the picture is left only by an event.
func (w *deadlineWorld) checkSidesTogether(st *deadlineState, add func(class, format string, args ...any)) {
	engine, decoder := st.members[0], st.members[1]
	for _, hash := range deadlineRevisions[1:] {
		e, d := engine.servingOn(hash), decoder.servingOn(hash)
		if (e == 0) == (d == 0) {
			continue
		}
		side, other, count := engine, decoder, e
		if e == 0 {
			side, other, count = decoder, engine, d
		}
		if count <= side.step() {
			continue
		}
		class := "one-sided-version-beyond-a-batch"
		if st.eventful() {
			class += "-after-an-event"
		}
		add(class, "revision %s serves on %d %s Instances (one batch is %d) and on no %s Instance", hash, count, side.comp, side.step(), other.comp)
	}
}

// describe says where a state stands, for a person reading the report.
func (w *deadlineWorld) describe(st *deadlineState) string {
	var parts []string
	if r := st.isvc.Status.Rollout; r != nil {
		switch {
		case r.ActiveRun != nil:
			parts = append(parts, "run open")
		case r.LastRun != nil:
			parts = append(parts, "last run "+string(r.LastRun.Outcome))
		}
	}
	if u := w.unit(st); u != nil && u.record != nil {
		cs := u.record
		s := fmt.Sprintf("%s at step %d of %d, phase %s, weight %d", u.state, cs.CurrentStep, len(u.group.Canary.Steps), u.phase, cs.ObservedTrafficWeight)
		if cs.Failed != nil {
			s += ", failed " + string(cs.Failed.Reason)
		}
		if cs.CapacityWaitSince != nil {
			s += fmt.Sprintf(", capacity wait running for %s", st.now.Sub(cs.CapacityWaitSince.Time))
		}
		parts = append(parts, s)
	}
	keys := make([]string, 0, len(st.isvc.Annotations))
	for k, v := range st.isvc.Annotations {
		keys = append(keys, strings.TrimPrefix(k, constants.OMEAPIGroupName+"/")+"="+v)
	}
	sort.Strings(keys)
	if len(keys) > 0 {
		parts = append(parts, "annotations "+strings.Join(keys, ","))
	}
	return strings.Join(parts, "; ")
}

// classifyQuiet names a state that cannot move on its own. A hold whose
// named way out changes the state is reported under that hold's name; one
// with no way out is the class that fails the test.
func (w *deadlineWorld) classifyQuiet(st *deadlineState, full bool) (string, string) {
	key := st.key()
	var ways []string
	for _, mv := range w.releaseMoves(st, true) {
		child := w.apply(st, mv)
		if child.key() != key {
			ways = append(ways, mv.kind)
		}
	}
	description := w.describe(st)
	if len(ways) == 0 {
		return "no-way-out", description + " | rows: " + st.String()
	}
	sort.Strings(ways)
	class := "hold-" + strings.Join(ways, "+")
	if u := w.unit(st); u != nil && u.state == rollout.CanaryStateFailed {
		class = "hold-failed"
	}
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused {
		class = "hold-paused"
	}
	_ = full
	return class, description
}

// deadlineReport is what one configuration's exploration found.
type deadlineReport struct {
	states, depth, runs, probes int
	findings                    map[string]deadlineFinding
	counts                      map[string]int
}

func (w *deadlineWorld) record(rep *deadlineReport, st *deadlineState, full bool) {
	for _, f := range w.check(st, full) {
		rep.counts[f.class]++
		if _, ok := rep.findings[f.class]; !ok {
			rep.findings[f.class] = f
		}
	}
}

// explore walks every path breadth-first to the bounds with a hash of
// visited states.
func (w *deadlineWorld) explore(rep *deadlineReport, maxStates, maxDepth int, full bool) {
	start := w.initial()
	w.settle(start)
	visited := map[string]bool{start.key(): true}
	queue := []*deadlineState{start}
	for len(queue) > 0 && rep.states < maxStates {
		st := queue[0]
		queue = queue[1:]
		rep.states++
		if len(st.path) > rep.depth {
			rep.depth = len(st.path)
		}
		w.record(rep, st, full)
		if w.finished(st) {
			continue
		}
		if len(st.path) >= maxDepth {
			rep.noteDepth(st)
			continue
		}
		moves := append(w.progressMoves(st), w.releaseMoves(st, false)...)
		moves = append(moves, w.eventMoves(st, full)...)
		for _, mv := range moves {
			child := w.apply(st, mv)
			if k := child.key(); !visited[k] {
				visited[k] = true
				queue = append(queue, child)
			}
		}
	}
}

func (rep *deadlineReport) noteDepth(st *deadlineState) {
	rep.counts["depth"]++
	if _, ok := rep.findings["depth"]; !ok {
		rep.findings["depth"] = deadlineFinding{class: "depth", message: "the run did not end within the depth bound", state: st}
	}
}

// nextStraightMove is the world's next move when nothing goes wrong: the
// clock reaches the next moment, else the operator answers the hold with
// the verb it names.
func (w *deadlineWorld) nextStraightMove(st *deadlineState) (deadlineMove, bool) {
	if progress := w.progressMoves(st); len(progress) > 0 {
		return progress[0], true
	}
	if release := w.releaseMoves(st, false); len(release) > 0 {
		return release[0], true
	}
	return deadlineMove{}, false
}

// playOut plays a state to its end with no further event, recording every
// state it visits, and returns the end state; a play that reaches no end
// is reported under depth.
func (w *deadlineWorld) playOut(rep *deadlineReport, st *deadlineState, maxMoves int, full bool, visit func(*deadlineState)) *deadlineState {
	rep.runs++
	for depth := 0; ; depth++ {
		w.record(rep, st, full)
		if visit != nil {
			visit(st)
		}
		if w.finished(st) {
			return st
		}
		mv, ok := w.nextStraightMove(st)
		if !ok || depth >= maxMoves {
			rep.noteDepth(st)
			return st
		}
		st = w.apply(st, mv)
		if len(st.path) > rep.depth {
			rep.depth = len(st.path)
		}
	}
}

// momentOf names the moment of a run a state stands at, for the probes: a
// step staging with its wait running, a step serving at a gate, the final
// step draining, the kept Instances rolling after the release, a stop.
// Empty for the moments the probes do not stop at.
func (w *deadlineWorld) momentOf(st *deadlineState) string {
	u := w.unit(st)
	if u == nil || u.record == nil {
		return ""
	}
	step := u.record.CurrentStep
	switch u.state {
	case rollout.CanaryStateStaging:
		if u.record.CapacityWaitSince != nil {
			return fmt.Sprintf("staging-%d", step)
		}
	case rollout.CanaryStateServing:
		return fmt.Sprintf("serving-%d", step)
	case rollout.CanaryStateDraining:
		if u.record.ObservedTrafficWeight == 100 {
			return "draining"
		}
	case rollout.CanaryStateDone:
		if u.phase == v1beta1.RolloutPhasePromoting {
			return "releasing"
		}
	case rollout.CanaryStateFailed:
		return fmt.Sprintf("failed-%d", step)
	}
	return ""
}

// probe plays the straight run once to collect its moments, then tries
// every event and release verb once at every moment and plays each to the
// end, so a finding carries the shortest story that reaches it.
func (w *deadlineWorld) probe(rep *deadlineReport, maxMoves int, full bool) {
	moments := map[string]*deadlineState{}
	var order []string
	start := w.initial()
	w.settle(start)
	w.playOut(rep, start, maxMoves, full, func(st *deadlineState) {
		if name := w.momentOf(st); name != "" {
			if _, seen := moments[name]; !seen {
				moments[name] = st
				order = append(order, name)
			}
		}
	})
	for _, name := range order {
		st := moments[name]
		for _, mv := range append(w.eventMoves(st, full), w.releaseMoves(st, false)...) {
			rep.probes++
			w.playOut(rep, w.apply(st, mv), maxMoves, full, nil)
		}
	}
}

// randomRuns plays whole runs with a fixed seed, favouring the moves that
// bring a run to its end, to reach the depths the breadth-first walk does
// not.
func (w *deadlineWorld) randomRuns(rep *deadlineReport, seed int64, runs, maxDepth int, full bool) {
	rng := rand.New(rand.NewSource(seed))
	for r := 0; r < runs; r++ {
		st := w.initial()
		w.settle(st)
		rep.runs++
		for depth := 0; ; depth++ {
			w.record(rep, st, full)
			if w.finished(st) {
				break
			}
			forward := append(w.progressMoves(st), w.releaseMoves(st, false)...)
			events := w.eventMoves(st, full)
			if len(forward) == 0 && len(events) == 0 {
				break
			}
			if depth >= maxDepth {
				rep.noteDepth(st)
				break
			}
			var mv deadlineMove
			if len(forward) == 0 || (len(events) > 0 && rng.Intn(4) == 0) {
				mv = events[rng.Intn(len(events))]
			} else {
				mv = forward[rng.Intn(len(forward))]
			}
			st = w.apply(st, mv)
			if len(st.path) > rep.depth {
				rep.depth = len(st.path)
			}
		}
	}
}

// The step lists under exploration: a four-step list of 10/30/60/100 with a
// short timed pause at each step but the last, the same with manual gates,
// and 25/50/100 and 50/100, so a step adds one to four Instances per side
// on the reference shapes.
func deadlineStepList(name string) []v1beta1.RolloutGroupStep {
	build := func(percents []int32, pause *v1beta1.RolloutPause) []v1beta1.RolloutGroupStep {
		var out []v1beta1.RolloutGroupStep
		for i, p := range percents {
			step := v1beta1.RolloutGroupStep{Capacity: intstr.FromString(fmt.Sprintf("%d%%", p)), Traffic: p}
			if i < len(percents)-1 {
				step.Pause = pause
			}
			out = append(out, step)
		}
		return out
	}
	timed := &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 20 * time.Second}}
	manual := &v1beta1.RolloutPause{}
	switch name {
	case "four-timed":
		return build([]int32{10, 30, 60, 100}, timed)
	case "four-manual":
		return build([]int32{10, 30, 60, 100}, manual)
	case "three-timed":
		return build([]int32{25, 50, 100}, timed)
	case "two-manual":
		return build([]int32{50, 100}, manual)
	}
	panic("unknown step list " + name)
}

// deadlineShapes are the reference prefill/decode shapes and the
// 8:8 shape, engine then decoder, each behind two routers.
var deadlineShapes = [][2]int32{{8, 8}, {12, 8}, {15, 15}, {16, 8}, {20, 10}, {24, 8}, {30, 10}, {12, 4}}

// deadlineGangs are the pods per Instance, engine and decoder: single pods
// and gangs of two to eight. The bounded mode runs the first three.
var deadlineGangs = [][2]int32{{1, 1}, {2, 2}, {4, 4}, {8, 8}, {8, 4}, {2, 8}}

// deadlineCaseTimeout is a short ready timeout.
const deadlineCaseTimeout = 90 * time.Second

func deadlineDefaultBudgets() deadlineBudgets {
	return deadlineBudgets{lostPods: 1, noCapacity: 1, pushes: 1, rollbacks: 1, pauses: 1, resumes: 1}
}

// deadlineConfigFor is one configuration: a shape behind two routers, the
// pods per Instance, one strategy at 10 percent, one step list, one ready
// timeout and one timing.
func deadlineConfigFor(shape, gang [2]int32, strategy v1beta1.UpdateStrategyType, stepsName string, timeout time.Duration, timing deadlineTiming) deadlineConfig {
	cfg := deadlineConfig{shape: shape, routers: 2, gang: gang, strategy: strategy, stepsName: stepsName, steps: deadlineStepList(stepsName),
		readyTimeout: timeout, timing: timing, budgets: deadlineDefaultBudgets()}
	cfg.name = cfg.String()
	return cfg
}

// deadlinePlayTo plays the straight run until the unit first stands at the
// named moment and returns that state.
func (w *deadlineWorld) playTo(moment string) *deadlineState {
	st := w.initial()
	w.settle(st)
	for depth := 0; depth < 400; depth++ {
		if w.momentOf(st) == moment {
			return st
		}
		mv, ok := w.nextStraightMove(st)
		if !ok {
			break
		}
		st = w.apply(st, mv)
	}
	w.t.Fatalf("the straight run never reached the moment %q: %s", moment, w.describe(st))
	return st
}

// playUntil plays the straight run from a state until it satisfies until,
// and returns that state.
func (w *deadlineWorld) playUntil(st *deadlineState, until func(*deadlineState) bool) *deadlineState {
	for depth := 0; depth < 400; depth++ {
		if until(st) {
			return st
		}
		mv, ok := w.nextStraightMove(st)
		if !ok {
			break
		}
		st = w.apply(st, mv)
	}
	w.t.Fatalf("the straight run never reached the picture asked for: %s", w.describe(st))
	return st
}

func (w *deadlineWorld) readStopMessage(stop deadlineStop) string {
	_, message := w.readStop(stop)
	return message
}

// Canary runs reach an end under each supported rollout plan.

const (
	gateNamespace = "ns"
	gateService   = "svc"
)

// gateRevisions are the revision hashes the model knows: the one the fleet
// stands on, the one the operator pushes, and a later push.
var gateRevisions = []string{"r1", "r2", "r3"}

func gateRevisionName(comp v1beta1.ComponentType, hash string) string {
	return gateService + "-" + string(comp) + "-" + hash
}

// gateRowKind is what the roll has done to one Instance.
type gateRowKind uint8

const (
	gateRowServing    gateRowKind = iota // every pod Ready on rev
	gateRowLost                          // the pods are gone; the workload rebuilds them on rev
	gateRowRecreating                    // the old pods are gone; new pods build toward target
	gateRowSurging                       // the old pods serve while a replacement builds toward target
	gateRowCreating                      // a new Instance builds toward target
	gateRowShort                         // a gang short of one pod: the rest serve while the workload rebuilds it on rev
)

var gateRowKindNames = [...]string{"", "lost", "recreate", "surge", "create", "short"}

type gateRow struct {
	kind   gateRowKind
	rev    string // the revision the Instance stands on; empty for a new Instance
	target string // the revision an attempt builds toward
}

func (r gateRow) inFlight() bool {
	return r.kind == gateRowRecreating || r.kind == gateRowSurging || r.kind == gateRowCreating
}

// serving reports pods of the Instance in rotation: a serving row, or the
// old pods of a surging one.
func (r gateRow) serving() bool { return r.kind == gateRowServing || r.kind == gateRowSurging }

func (r gateRow) String() string {
	s := r.rev
	if s == "" {
		s = "-"
	}
	if r.kind != gateRowServing {
		s += ":" + gateRowKindNames[r.kind]
	}
	if r.target != "" {
		s += ">" + r.target
	}
	return s
}

// gateMember is one Component of the unit: its size, how it rolls, its own
// budget, its pods per Instance, and an operator partition beside the canary.
type gateMember struct {
	comp      v1beta1.ComponentType
	desired   int32
	strategy  v1beta1.UpdateStrategyType
	budget    string
	gang      int32
	partition *int32
}

func (m gateMember) surges() bool { return m.strategy == v1beta1.UpdateStrategySurgeThenDrain }

func (m gateMember) String() string {
	short := "recreate"
	if m.surges() {
		short = "surge"
	}
	s := fmt.Sprintf("%s=%d/%s/%s", m.comp, m.desired, short, m.budget)
	if m.gang > 1 {
		s += fmt.Sprintf("/gang%d", m.gang)
	}
	if m.partition != nil {
		s += fmt.Sprintf("/partition%d", *m.partition)
	}
	return s
}

// gateMemberState is one member's replica as the world holds it.
type gateMemberState struct {
	rows       []gateRow
	desired    int32
	updateRev  string // the spec's revision
	current    string // the revision the rollup publishes as current
	rollbackTo string // spec.pacing.rollbackToRevision as last written by the dispatch
	partition  *int32 // spec.pacing.partition as last projected
	generation int64
}

func (m gateMemberState) String() string {
	parts := make([]string, 0, len(m.rows))
	for _, r := range m.rows {
		parts = append(parts, r.String())
	}
	s := strings.Join(parts, " ")
	if m.partition != nil {
		s += fmt.Sprintf(" partition=%d", *m.partition)
	}
	if m.rollbackTo != "" {
		s += " rollbackTo=" + query.RevisionFromName(m.rollbackTo).Hash()
	}
	return s
}

// gateBudgets is how many times the world may still do each costly thing in
// one run.
type gateBudgets struct {
	lostPods, lostFlushes, scales, pushes, edits, removals, rollbacks, pauses, forces, resumes int8
	// nodeLosses is nodes lost, each taking one Instance of every member;
	// memberLosses is gang members lost; resizes is resizes of one side,
	// both sides or the ratio; analysisFails and analysisGaps are the
	// answers of the metrics source that breach or go unreadable.
	nodeLosses, memberLosses, resizes, analysisFails, analysisGaps int8
}

// gateConfig is one configuration under exploration.
type gateConfig struct {
	name           string
	stepsName      string
	members        []gateMember
	steps          []v1beta1.RolloutGroupStep
	scaleDownDelay int32
	budgets        gateBudgets
	// follower makes the decoder's count follow the engine's under a
	// proportional scaling policy, written beside the engine's resize as
	// the scaling coordinator writes it.
	follower bool
	// rolling puts the members under one rollingUpdate group with no
	// canary, so coordination owns their revision records.
	rolling bool
}

func (c gateConfig) String() string {
	parts := make([]string, 0, len(c.members))
	for _, m := range c.members {
		parts = append(parts, m.String())
	}
	s := fmt.Sprintf("%s steps=%s drain=%ds", strings.Join(parts, " "), c.stepsName, c.scaleDownDelay)
	if c.follower {
		s += " follower=decoder"
	}
	return s
}

// gateMove is one thing the world or the operator does between two passes.
type gateMove struct {
	kind   string
	member int
	idx    int
	delta  int32
}

func (m gateMove) String() string {
	switch m.kind {
	case "serve", "podloss", "memberloss":
		return fmt.Sprintf("%s member %d row %d", m.kind, m.member, m.idx)
	case "scale", "resize":
		return fmt.Sprintf("%s member %d by %+d", m.kind, m.member, m.delta)
	case "nodeloss":
		return gateNodeName(m.idx) + " lost"
	}
	return m.kind
}

// gateState is the model at one moment: the service as the controller holds
// it in memory, every member's replica, the clock, the budgets left, and the
// moves that led here.
type gateState struct {
	isvc             *v1beta1.InferenceService
	members          []gateMemberState
	now              time.Time
	budgets          gateBudgets
	lostFlushPending bool
	closes           map[string]int
	scaled           bool
	resumed          bool
	pushed           bool
	removed          bool
	unsettled        bool
	reopened         string
	// reusedRun is a run id opened again after a run with that id closed;
	// it is read at the state where it happened and not carried on.
	reusedRun string
	path      []gateMove
	// sample is the standing answer of the metrics source.
	sample gateSample
	// passEvents are the events the last pass recorded, the hold text an
	// operator reads beside the status.
	passEvents []string
	// history is the revision model's part of the state: each member's
	// ControllerRevisions and replica identity; nil for the canary model.
	history *gateHistory
}

func (st *gateState) clone() *gateState {
	out := &gateState{
		isvc:             st.isvc.DeepCopy(),
		members:          make([]gateMemberState, len(st.members)),
		now:              st.now,
		budgets:          st.budgets,
		lostFlushPending: st.lostFlushPending,
		closes:           make(map[string]int, len(st.closes)),
		scaled:           st.scaled,
		resumed:          st.resumed,
		pushed:           st.pushed,
		removed:          st.removed,
		reopened:         st.reopened,
		path:             append([]gateMove(nil), st.path...),
		sample:           st.sample,
		passEvents:       append([]string(nil), st.passEvents...),
		history:          st.history.clone(),
	}
	for i, m := range st.members {
		m.rows = append([]gateRow(nil), m.rows...)
		if m.partition != nil {
			m.partition = ptr.To(*m.partition)
		}
		out.members[i] = m
	}
	for k, v := range st.closes {
		out.closes[k] = v
	}
	return out
}

func (st *gateState) String() string {
	var parts []string
	for i, m := range st.members {
		parts = append(parts, fmt.Sprintf("member %d [%s]", i, m))
	}
	return strings.Join(parts, " | ")
}

// gateWorld builds the objects the production code reads from a state and
// runs the controller's pass over them.
type gateWorld struct {
	t      *testing.T
	cfg    gateConfig
	ctx    context.Context
	scheme *runtime.Scheme
	// passes counts controller passes; dispatches the canary dispatches in them.
	passes, dispatches int
	// ext is what another model adds to this world; nil for the canary model.
	ext *gateExtension
}

func newGateWorld(t *testing.T, cfg gateConfig, scheme *runtime.Scheme) *gateWorld {
	return &gateWorld{t: t, cfg: cfg, ctx: context.Background(), scheme: scheme}
}

// gateFailure is an error the production code returned inside a pass; the
// exploration records it as a finding of its own.
type gateFailure string

func (w *gateWorld) fail(format string, args ...any) {
	panic(gateFailure(fmt.Sprintf(format, args...)))
}

// gateISVC is the service: every member declared with its count, and one
// canary group over the members.
func gateISVC(cfg gateConfig) *v1beta1.InferenceService {
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: gateService, Namespace: gateNamespace, Generation: 1}}
	comps := make([]v1beta1.ComponentType, 0, len(cfg.members))
	for _, m := range cfg.members {
		comps = append(comps, m.comp)
		ext := v1beta1.ComponentExtensionSpec{MinReplicas: ptr.To(int(m.desired))}
		switch m.comp {
		case v1beta1.EngineComponent:
			isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: ext}
		case v1beta1.DecoderComponent:
			isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: ext}
		case v1beta1.RouterComponent:
			isvc.Spec.Router = &v1beta1.RouterSpec{ComponentExtensionSpec: ext}
		}
	}
	group := v1beta1.RolloutGroup{Components: comps}
	if cfg.rolling {
		group.RollingUpdate = &v1beta1.GroupRollingUpdate{}
	} else {
		canary := &v1beta1.GroupCanary{Steps: append([]v1beta1.RolloutGroupStep(nil), cfg.steps...)}
		if cfg.scaleDownDelay > 0 {
			canary.ScaleDownDelaySeconds = ptr.To(cfg.scaleDownDelay)
		}
		group.Canary = canary
	}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{group}}
	if cfg.follower {
		gateFollowerPolicy(isvc, cfg)
	}
	return isvc
}

// initial is the moment after the operator pushed the second revision: every
// Instance serves the first one, and every replica's target is the second.
func (w *gateWorld) initial() *gateState {
	st := &gateState{
		isvc:    gateISVC(w.cfg),
		members: make([]gateMemberState, len(w.cfg.members)),
		now:     time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		budgets: w.cfg.budgets,
		closes:  map[string]int{},
	}
	for i, m := range w.cfg.members {
		rows := make([]gateRow, m.desired)
		for idx := range rows {
			rows[idx] = gateRow{kind: gateRowServing, rev: gateRevisions[0]}
		}
		st.members[i] = gateMemberState{rows: rows, desired: m.desired, updateRev: gateRevisions[1], current: gateRevisions[0], generation: 1}
	}
	if w.ext != nil && w.ext.initial != nil {
		w.ext.initial(w, st)
	}
	return st
}

func gateRunners(gang int32) []v1beta1.Runner {
	if gang <= 1 {
		return []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	}
	return []v1beta1.Runner{{Name: v1beta1.RunnerNameLeader, Size: 1}, {Name: v1beta1.RunnerNameWorker, Size: gang - 1}}
}

// rollup publishes each member's current revision the way the replica's
// status does: the revision every Instance serves, once they all serve one.
func (w *gateWorld) rollup(st *gateState) {
	if w.ext != nil && w.ext.rollup != nil {
		w.ext.rollup(w, st)
		return
	}
	for i := range st.members {
		m := &st.members[i]
		shared := ""
		for _, r := range m.rows {
			if r.kind != gateRowServing || (shared != "" && r.rev != shared) {
				shared = ""
				break
			}
			shared = r.rev
		}
		if shared != "" {
			m.current = shared
		}
	}
}

// replica is the InferenceReplica a member publishes.
func (w *gateWorld) replica(st *gateState, i int) *v1beta1.InferenceReplica {
	cfg := w.cfg.members[i]
	m := st.members[i]
	r := ir(gateNamespace, gateService, cfg.comp, m.updateRev)
	r.Generation = m.generation
	r.Spec.Replicas = ptr.To(m.desired)
	r.Spec.Runners = gateRunners(cfg.gang)
	rolling := &v1beta1.RollingUpdate{Partition: cfg.partition}
	budget := intstr.Parse(cfg.budget)
	if cfg.surges() {
		rolling.MaxSurge = &budget
	} else {
		rolling.MaxUnavailable = &budget
	}
	r.Spec.Lifecycle = &v1beta1.LifecycleSpec{UpdateStrategy: &v1beta1.UpdateStrategy{Type: cfg.strategy, RollingUpdate: rolling}}
	if m.partition != nil || m.rollbackTo != "" {
		r.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: m.partition}
		if m.rollbackTo != "" {
			r.Spec.Pacing.RollbackToRevision = ptr.To(m.rollbackTo)
		}
	}
	r.Status.ObservedGeneration = m.generation
	if m.current != "" {
		r.Status.CurrentRevision = gateRevisionName(cfg.comp, m.current)
	}
	r.Status.UpdateRevision = gateRevisionName(cfg.comp, m.updateRev)
	r.Status.Replicas = int32(len(m.rows))
	attempt := func(step string) *v1beta1.InstanceOperation {
		return &v1beta1.InstanceOperation{ID: "attempt", Type: v1beta1.InstanceOperationUpdate, Step: step}
	}
	var ready, updated int32
	for idx, row := range m.rows {
		rs := v1beta1.OMENativeInstanceStatus{Index: int32(idx)}
		switch row.kind {
		case gateRowServing:
			rs.Phase, rs.RunningRevision = v1beta1.OMENativeInstanceReady, gateRevisionName(cfg.comp, row.rev)
			rs.PodCount, rs.ReadyPodCount, rs.ServingPodCount, rs.AvailablePodCount = cfg.gang, cfg.gang, cfg.gang, cfg.gang
		case gateRowLost:
			rs.Phase, rs.RunningRevision = v1beta1.OMENativeInstanceRestarting, gateRevisionName(cfg.comp, row.rev)
			rs.Operation = &v1beta1.InstanceOperation{ID: "repair", Type: v1beta1.InstanceOperationRestart}
		case gateRowRecreating:
			rs.Phase, rs.RunningRevision, rs.TargetRevision = v1beta1.OMENativeInstanceUpdating, gateRevisionName(cfg.comp, row.rev), gateRevisionName(cfg.comp, row.target)
			rs.PodCount, rs.Operation = cfg.gang, attempt(workloadtypes.UpdateStepDrain)
		case gateRowSurging:
			rs.Phase, rs.RunningRevision, rs.TargetRevision = v1beta1.OMENativeInstanceUpdating, gateRevisionName(cfg.comp, row.rev), gateRevisionName(cfg.comp, row.target)
			rs.PodCount, rs.ReadyPodCount, rs.ServingPodCount, rs.AvailablePodCount = 2*cfg.gang, cfg.gang, cfg.gang, cfg.gang
			rs.Operation = attempt(workloadtypes.UpdateStepSurge)
		case gateRowCreating:
			rs.Phase, rs.TargetRevision, rs.PodCount = v1beta1.OMENativeInstanceCreating, gateRevisionName(cfg.comp, row.target), cfg.gang
			rs.Operation = &v1beta1.InstanceOperation{ID: "create", Type: v1beta1.InstanceOperationCreate}
		case gateRowShort:
			rs.Phase, rs.RunningRevision = v1beta1.OMENativeInstanceRestarting, gateRevisionName(cfg.comp, row.rev)
			rs.PodCount, rs.ReadyPodCount, rs.ServingPodCount, rs.AvailablePodCount = cfg.gang, cfg.gang-1, cfg.gang-1, cfg.gang-1
			rs.Operation = &v1beta1.InstanceOperation{ID: "repair", Type: v1beta1.InstanceOperationRestart}
		}
		if row.serving() {
			ready++
		}
		if row.kind == gateRowServing && row.rev == m.updateRev {
			updated++
		}
		r.Status.InstanceStatuses = append(r.Status.InstanceStatuses, rs)
	}
	r.Status.ReadyReplicas, r.Status.ServingReplicas, r.Status.AvailableReplicas, r.Status.UpdatedReplicas = ready, ready, ready, updated
	return r
}

// gateInstancePods are the pods of one Instance as the kubelet reports
// them: count pods of a gang-sized Instance on one revision, named after
// the service, the Component, the Instance index and the runner, Ready or
// not; the suffix tells a replacement's pods from the old ones. Each
// runner numbers its pods from zero, as the workload's writer does.
func gateInstancePods(ns, service string, comp v1beta1.ComponentType, idx int, gang, count int32, rev, suffix string, ready bool) []runtime.Object {
	var out []runtime.Object
	for ordinal := int32(0); ordinal < count; ordinal++ {
		runner := v1beta1.RunnerNameDefault
		numbered := ordinal
		if gang > 1 {
			runner = v1beta1.RunnerNameWorker
			numbered = ordinal - 1
			if ordinal == 0 {
				runner = v1beta1.RunnerNameLeader
				numbered = 0
			}
		}
		name := fmt.Sprintf("%s-%s-%d-%s-%d%s", service, comp, idx, runner, numbered, suffix)
		pod := canaryRunnerPod(ns, service, string(comp), rev, name, runner, strconv.Itoa(int(numbered)))
		pod.Labels[query.LabelInstanceIdx] = strconv.Itoa(idx)
		if !ready {
			pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
		}
		out = append(out, pod)
	}
	return out
}

// pods are one Instance's pods as the kubelet reports them.
func (w *gateWorld) pods(i, idx int, row gateRow) []runtime.Object {
	cfg := w.cfg.members[i]
	var out []runtime.Object
	add := func(rev, suffix string, ready bool, count int32) {
		out = append(out, gateInstancePods(gateNamespace, gateService, cfg.comp, idx, cfg.gang, count, rev, suffix, ready)...)
	}
	switch row.kind {
	case gateRowServing:
		add(row.rev, "", true, cfg.gang)
	case gateRowRecreating, gateRowCreating:
		add(row.target, "", false, cfg.gang)
	case gateRowSurging:
		add(row.rev, "", true, cfg.gang)
		add(row.target, "-s", false, cfg.gang)
	case gateRowShort:
		add(row.rev, "", true, cfg.gang-1)
	}
	return out
}

// objects are everything the pass reads: the service, each member's replica
// and pods, and every revision of every member.
func (w *gateWorld) objects(st *gateState) []runtime.Object {
	if w.ext != nil && w.ext.objects != nil {
		return w.ext.objects(w, st)
	}
	objs := []runtime.Object{st.isvc.DeepCopy()}
	for i, cfg := range w.cfg.members {
		objs = append(objs, w.replica(st, i))
		for idx, row := range st.members[i].rows {
			objs = append(objs, w.pods(i, idx, row)...)
		}
		for n, hash := range gateRevisions {
			objs = append(objs, canaryControllerRevision(gateNamespace, gateService, string(cfg.comp), hash, int64(n+1)))
		}
	}
	return objs
}

func (w *gateWorld) client(st *gateState) client.Client {
	return fake.NewClientBuilder().WithScheme(w.scheme).WithRuntimeObjects(w.objects(st)...).Build()
}

// workloadStep is the workload engine's reaction to the partition and the
// rollback target its replica carries: the lowest-indexed Instances off the
// target are held, the partition's worth of them, and the rest start toward
// the target under the member's strategy and budget. A paused rollout starts
// nothing new. An attempt toward a revision that is no longer the target
// turns toward the target.
func (w *gateWorld) workloadStep(st *gateState, i int) {
	cfg := w.cfg.members[i]
	m := &st.members[i]
	target := w.buildTarget(st, i)
	var partition int32
	switch {
	case m.partition != nil:
		partition = *m.partition
	case cfg.partition != nil:
		partition = *cfg.partition
	}
	held := map[int]bool{}
	var holding int32
	for idx := range m.rows {
		r := &m.rows[idx]
		if r.inFlight() && r.target != target {
			r.target = target
		}
		if r.inFlight() || r.rev == target {
			continue
		}
		if holding < partition {
			held[idx] = true
			holding++
		}
	}
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused {
		return
	}
	budget := utils.ScaledCountFromIntOrString(ptr.To(intstr.Parse(cfg.budget)), int32(len(m.rows)), true)
	var inFlight int32
	for _, r := range m.rows {
		switch {
		case cfg.surges() && r.kind == gateRowSurging:
			inFlight++
		case !cfg.surges() && (r.kind == gateRowRecreating || r.kind == gateRowLost || r.kind == gateRowShort):
			inFlight++
		}
	}
	for idx := range m.rows {
		r := &m.rows[idx]
		if held[idx] || r.kind != gateRowServing || r.rev == target {
			continue
		}
		if inFlight >= budget {
			break
		}
		r.kind = gateRowRecreating
		if cfg.surges() {
			r.kind = gateRowSurging
		}
		r.target = target
		inFlight++
	}
}

// buildTarget is the revision a member's workload builds toward: the
// rollback target its replica carries, resolved against the replica's
// history when the extension holds one (a target outside the history
// leaves the workload on the spec), else the spec.
func (w *gateWorld) buildTarget(st *gateState, i int) string {
	m := st.members[i]
	if m.rollbackTo == "" {
		return m.updateRev
	}
	if w.ext != nil && w.ext.rollbackTarget != nil {
		if hash := w.ext.rollbackTarget(w, st, i); hash != "" {
			return hash
		}
		return m.updateRev
	}
	return query.RevisionFromName(m.rollbackTo).Hash()
}

// extraMoves are the extension's moves, none for the canary model.
func (w *gateWorld) extraMoves(st *gateState) []gateMove {
	if w.ext == nil || w.ext.moves == nil {
		return nil
	}
	return w.ext.moves(w, st)
}

// activeRunID is the open run's id, empty when none is open.
func activeRunID(isvc *v1beta1.InferenceService) string {
	if isvc.Status.Rollout == nil || isvc.Status.Rollout.ActiveRun == nil {
		return ""
	}
	return isvc.Status.Rollout.ActiveRun.RunID
}

// targetsOf is a run's targets as one string, for the reopen check.
func targetsOf(targets []v1beta1.RolloutRunTarget) string {
	parts := make([]string, 0, len(targets))
	for _, t := range targets {
		parts = append(parts, string(t.Component)+"="+t.Revision)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

// pass is one controller pass: the run layer, the binding of a freshly
// opened run, the partition each member is projected with and the workload's
// reaction to it, then the canary dispatch of every canary group, and the
// read-back of the rollback target the dispatch wrote on each replica. A
// pass whose status write is lost keeps only the run boundary, which the
// controller writes before anything else, and the replica writes.
func (w *gateWorld) pass(st *gateState) {
	w.rollup(st)
	isvc := st.isvc
	c := w.client(st)
	before := activeRunID(isvc)
	events := &gateEvents{}
	sampler := &gateSampler{st: st}
	out, err := rolloutrun.Reconcile(w.ctx, rolloutrun.Inputs{Client: c, Reader: c, Recorder: events, ISVC: isvc, Now: st.now})
	if err != nil {
		w.fail("run layer: %v (state %s)", err, st)
	}
	w.passes++
	policies := out.Policies
	if out.Opened {
		for _, g := range rollout.CanaryGroups(isvc, policies) {
			if err := BindRun(w.ctx, c, isvc, g, RunOpen{Adopted: out.AdoptedGroup(g), Closed: out.Closed}); err != nil {
				w.fail("bind run: %v", err)
			}
		}
	}
	var kept *v1beta1.InferenceService
	if st.lostFlushPending {
		kept = isvc.DeepCopy()
		st.lostFlushPending = false
	}
	for i, cfg := range w.cfg.members {
		var p *int32
		if resolver := PartitionResolver(isvc, policies, cfg.comp); resolver != nil {
			p = resolver(st.members[i].desired)
			if p != nil && *p > st.members[i].desired {
				p = ptr.To(st.members[i].desired)
			}
		} else {
			// The projector keeps the rollback target only while a canary
			// governs the member, as it keeps the partition.
			st.members[i].rollbackTo = ""
		}
		st.members[i].partition = p
		w.workloadStep(st, i)
	}
	w.rollup(st)
	c = w.client(st)
	for _, g := range rollout.CanaryGroups(isvc, policies) {
		if _, err := Dispatch(w.ctx, DispatchDeps{
			Client: c, Reader: c, Recorder: events, ISVC: isvc, Policies: policies, Now: st.now,
			DefaultReadyTimeout: cellReadyTimeout, Requeue: reconcileRequeue, ParkedRequeue: failedRequeue,
			ComponentRunnerPorts: canaryRunnerPorts(), Group: g,
			StepSampler: sampler, BundledPrometheusAddress: gatePrometheusAddress,
		}); err != nil {
			w.fail("dispatch: %v (state %s)", err, st)
		}
		w.dispatches++
	}
	st.passEvents = events.messages
	if sampler.answered && (st.sample.failing || st.sample.gap) {
		st.sample.reads++
	}
	// The controller drops the record and the phase of a unit no group names
	// any more, as it does after the dispatch.
	ReleaseUndeclaredUnits(isvc, policies)
	if w.ext != nil && w.ext.afterPass != nil {
		w.ext.afterPass(w, st, c, isvc, policies)
	}
	for i, cfg := range w.cfg.members {
		r := &v1beta1.InferenceReplica{}
		if err := c.Get(w.ctx, irprojector.RoleReplicaKey(isvc, cfg.comp), r); err != nil {
			w.fail("read replica: %v", err)
		}
		st.members[i].rollbackTo = ""
		if r.Spec.Pacing != nil && r.Spec.Pacing.RollbackToRevision != nil {
			st.members[i].rollbackTo = *r.Spec.Pacing.RollbackToRevision
		}
	}
	if kept != nil {
		isvc.Status = kept.Status
		isvc.Annotations = kept.Annotations
	}
	after := activeRunID(isvc)
	if before != "" && before != after {
		st.closes[before]++
	}
	if after != "" && after != before && st.closes[after] > 0 {
		// The id is the hash of the targets, the plan and the second the
		// run opened in, so a run opened in the same second as the close
		// of one toward the same targets carries the same id.
		st.reusedRun = after
		delete(st.closes, after)
	}
	if after != "" && after != before && isvc.Status.Rollout.LastRun != nil {
		last := isvc.Status.Rollout.LastRun
		if last.Outcome == v1beta1.RolloutRunCompleted && targetsOf(last.TargetRevisions) == targetsOf(isvc.Status.Rollout.ActiveRun.TargetRevisions) {
			st.reopened = targetsOf(last.TargetRevisions)
		}
	}
}

// settle runs passes until a pass changes nothing the key reads.
func (w *gateWorld) settle(st *gateState) {
	for round := 0; round < 8; round++ {
		before := st.key()
		w.pass(st)
		if st.key() == before {
			return
		}
	}
	st.unsettled = true
}

// unit is one canary group's record as the pass left it.
type gateUnit struct {
	group   *v1beta1.RolloutGroup
	primary v1beta1.ComponentType
	record  *v1beta1.CanaryStatus
	phase   v1beta1.RolloutPhase
	state   rollout.CanaryState
}

func (w *gateWorld) units(st *gateState) []gateUnit {
	var out []gateUnit
	for _, g := range rollout.CanaryGroups(st.isvc, rollout.Policies{}) {
		primary := rollout.PrimaryOf(g)
		cs := rollout.CanaryStatusFor(&st.isvc.Status, primary)
		phase := st.isvc.Status.Components[primary].RolloutPhase
		out = append(out, gateUnit{group: g, primary: primary, record: cs, phase: phase, state: rollout.StateOf(cs, phase, len(g.Canary.Steps))})
	}
	return out
}

// deadlines are the moments the record waits for: the end of a timed pause,
// the ready timeout of a capacity wait, and the end of the drain window.
func (w *gateWorld) deadlines(st *gateState) []time.Time {
	var out []time.Time
	for _, u := range w.units(st) {
		cs := u.record
		if cs == nil {
			continue
		}
		if cs.CapacityWaitSince != nil {
			out = append(out, cs.CapacityWaitSince.Add(cellReadyTimeout))
		}
		steps := u.group.Canary.Steps
		if cs.CurrentStep < 0 || int(cs.CurrentStep) >= len(steps) || cs.StepEnteredTime == nil {
			continue
		}
		step := steps[cs.CurrentStep]
		if step.Pause != nil && step.Pause.Duration != nil {
			out = append(out, cs.StepEnteredTime.Add(step.Pause.Duration.Duration))
		}
		out = append(out, gateAnalysisDeadlines(cs, step)...)
		if delay := u.group.Canary.ScaleDownDelaySeconds; int(cs.CurrentStep) == len(steps)-1 && delay != nil && *delay > 0 {
			out = append(out, cs.StepEnteredTime.Add(time.Duration(*delay)*time.Second))
		}
	}
	return out
}

// nextDeadline is the soonest deadline still ahead of the clock.
func (w *gateWorld) nextDeadline(st *gateState) (time.Time, bool) {
	var next time.Time
	for _, d := range w.deadlines(st) {
		if !d.After(st.now) {
			continue
		}
		if next.IsZero() || d.Before(next) {
			next = d
		}
	}
	return next, !next.IsZero()
}

// key is the state as the model distinguishes it: the rows and the spec of
// every member, the service's annotations, step list and status, which
// deadlines have passed, and the budgets left. The clock itself is not in
// it: only which deadlines it has passed matters to the code.
func (st *gateState) key() string {
	var b strings.Builder
	for _, m := range st.members {
		for _, r := range m.rows {
			fmt.Fprintf(&b, "%d%s>%s,", r.kind, r.rev, r.target)
		}
		p := "-"
		if m.partition != nil {
			p = strconv.Itoa(int(*m.partition))
		}
		fmt.Fprintf(&b, "|d%d u%s c%s rb%s p%s g%d;", m.desired, m.updateRev, m.current, m.rollbackTo, p, m.generation)
	}
	keys := make([]string, 0, len(st.isvc.Annotations))
	for k, v := range st.isvc.Annotations {
		keys = append(keys, k+"="+v)
	}
	sort.Strings(keys)
	b.WriteString("a:" + strings.Join(keys, ",") + ";")
	if st.isvc.Spec.Rollout == nil {
		b.WriteString("spec:none;")
	} else {
		for _, g := range st.isvc.Spec.Rollout.Groups {
			if g.Canary == nil {
				continue
			}
			for _, s := range g.Canary.Steps {
				fmt.Fprintf(&b, "%s/%d/%s,", s.Capacity.String(), s.Traffic, gatePauseKind(s))
			}
		}
		b.WriteString(";")
	}
	if r := st.isvc.Status.Rollout; r != nil {
		if r.ActiveRun != nil {
			b.WriteString("run:" + targetsOf(r.ActiveRun.TargetRevisions) + ":")
			for _, g := range r.ActiveRun.Plan.Groups {
				if g.Group.Canary != nil {
					for _, s := range g.Group.Canary.Steps {
						fmt.Fprintf(&b, "%s/%d/%s,", s.Capacity.String(), s.Traffic, gatePauseKind(s))
					}
				}
			}
		}
		if r.LastRun != nil {
			b.WriteString("last:" + string(r.LastRun.Outcome))
		}
		b.WriteString(";")
	}
	for _, name := range []string{v1beta1.RolloutPlanReadyCondition, v1beta1.RolloutPlanDriftCondition} {
		if c := st.isvc.Status.GetCondition(apis.ConditionType(name)); c != nil {
			fmt.Fprintf(&b, "%s=%s/%s;", name, c.Status, c.Reason)
		}
	}
	comps := make([]string, 0, len(st.isvc.Status.Components))
	for c := range st.isvc.Status.Components {
		comps = append(comps, string(c))
	}
	sort.Strings(comps)
	for _, c := range comps {
		cs := st.isvc.Status.Components[v1beta1.ComponentType(c)]
		fmt.Fprintf(&b, "%s:%s:", c, cs.RolloutPhase)
		for _, t := range cs.Traffic {
			fmt.Fprintf(&b, "%s=%d,", t.RevisionName, t.Percent)
		}
		if rec := cs.Canary; rec != nil {
			fmt.Fprintf(&b, "rec(%s,%s,%s,%d,%d,%s,%t,%s,", rec.TargetID, rec.CanaryRevisionHash, rec.StableRevisionHash, rec.CurrentStep, rec.ObservedTrafficWeight, rec.PromotedThrough, rec.PreStepHold, rec.RolledBackRevisionHash)
			if rec.Failed != nil {
				b.WriteString(string(rec.Failed.Reason))
			}
			fmt.Fprintf(&b, ",%t,%t)", rec.CapacityWaitSince != nil, rec.StepEnteredTime != nil)
		}
		b.WriteString(";")
	}
	fmt.Fprintf(&b, "budgets:%+v;flush:%t;sample:%s;", st.budgets, st.lostFlushPending, st.sample)
	if st.history != nil {
		b.WriteString(st.history.key(st))
	}
	return b.String()
}

func gatePauseKind(s v1beta1.RolloutGroupStep) string {
	switch {
	case s.Pause == nil:
		return "none"
	case s.Pause.Duration == nil:
		return "manual"
	}
	return s.Pause.Duration.Duration.String()
}

// clockKey adds which deadlines the clock has passed; it is read beside key
// so two states that differ only in a passed deadline are explored apart.
func (w *gateWorld) clockKey(st *gateState) string {
	var b strings.Builder
	for _, d := range w.deadlines(st) {
		if d.After(st.now) {
			b.WriteByte('0')
		} else {
			b.WriteByte('1')
		}
	}
	return st.key() + "clock:" + b.String()
}

// finished reports a run at its end: no run open, every Instance serving,
// and every unit's record at the done mark and Stable, rolled back, or absent.
func (w *gateWorld) finished(st *gateState) bool {
	if v1beta1.RolloutRunActive(st.isvc) {
		return false
	}
	for _, m := range st.members {
		for _, r := range m.rows {
			if r.kind != gateRowServing {
				return false
			}
		}
	}
	for _, u := range w.units(st) {
		switch u.state {
		case rollout.CanaryStateIdle, rollout.CanaryStateRolledBack:
		case rollout.CanaryStateDone:
			if u.phase != v1beta1.RolloutPhaseStable {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// progressMoves are the moves the world makes on its own: a building or
// lost Instance comes up (the lowest and the highest of each kind per
// member), and the clock reaches the next deadline or passes them all.
func (w *gateWorld) progressMoves(st *gateState) []gateMove {
	var out []gateMove
	for i, m := range st.members {
		first := map[gateRowKind]int{}
		last := map[gateRowKind]int{}
		for idx, r := range m.rows {
			if r.kind == gateRowServing {
				continue
			}
			if _, ok := first[r.kind]; !ok {
				first[r.kind] = idx
			}
			last[r.kind] = idx
		}
		for _, kind := range []gateRowKind{gateRowRecreating, gateRowSurging, gateRowCreating, gateRowLost, gateRowShort} {
			if idx, ok := first[kind]; ok {
				out = append(out, gateMove{kind: "serve", member: i, idx: idx})
				if last[kind] != idx {
					out = append(out, gateMove{kind: "serve", member: i, idx: last[kind]})
				}
			}
		}
	}
	if _, ok := w.nextDeadline(st); ok {
		out = append(out, gateMove{kind: "clock-next"}, gateMove{kind: "clock-all"})
	}
	// The world mends a breaching or unreadable metrics source once the gate
	// has read it: one unreadable sample, or breaches up to the step's limit.
	if (st.sample.gap && st.sample.reads >= 1) || (st.sample.failing && st.sample.reads >= 2) {
		out = append(out, gateMove{kind: "analysis-recover"})
	}
	return out
}

// releaseMoves are the operator verbs a hold names as its way out: a promote
// at a gate, the end of a pause, a resume of a Failed or rolled-back unit, a
// rollback of a Failed unit, and the plan reread the drift condition points at.
// The exploration spends budgets on the resume and the rollback; the
// classification of a quiet state asks for them regardless, since a budget
// is the model's bound and not a hold.
func (w *gateWorld) releaseMoves(st *gateState, full, ignoreBudget bool) []gateMove {
	var out []gateMove
	ann := st.isvc.Annotations
	budgets := st.budgets
	if ignoreBudget {
		budgets = gateBudgets{resumes: 1, rollbacks: 1}
	}
	if paused, _ := constants.RolloutPauseState(ann); paused {
		out = append(out, gateMove{kind: "unpause"})
	}
	for _, u := range w.units(st) {
		if u.record == nil {
			continue
		}
		_, promoting := ann[constants.RolloutPromoteAnnotation]
		switch u.state {
		case rollout.CanaryStateServing, rollout.CanaryStatePreHold, rollout.CanaryStateDraining, rollout.CanaryStateStaging:
			if !promoting && (u.state != rollout.CanaryStateStaging || full || ignoreBudget) {
				out = append(out, gateMove{kind: "promote"})
			}
			// The classification asks every verb a live step answers to:
			// the forced promote and the rollback beside the promote.
			if ignoreBudget {
				if _, forcing := ann[constants.RolloutPromoteForceAnnotation]; !forcing {
					out = append(out, gateMove{kind: "force"})
				}
				if u.record.RolledBackRevisionHash == "" {
					out = append(out, gateMove{kind: "rollback"})
				}
			}
		case rollout.CanaryStateFailed, rollout.CanaryStateRolledBack:
			if _, resuming := ann[constants.RolloutResumeAnnotation]; !resuming && budgets.resumes > 0 {
				out = append(out, gateMove{kind: "resume"})
			}
			if u.state == rollout.CanaryStateFailed && budgets.rollbacks > 0 && u.record.RolledBackRevisionHash == "" {
				out = append(out, gateMove{kind: "rollback"})
			}
		}
	}
	if c := st.isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition)); c != nil && c.Status == corev1.ConditionTrue {
		if _, repinning := ann[constants.RolloutRepinAnnotation]; !repinning {
			out = append(out, gateMove{kind: "repin"})
		}
	}
	return out
}

// adverseMoves are the moves that cost the run something, each limited by
// its budget: a pause, a rollback, a forced promote, a pod lost on the canary
// side or the stable side, a lost status write, a scale by one, a new
// revision pushed, the step list edited, the canary group removed.
func (w *gateWorld) adverseMoves(st *gateState) []gateMove {
	var out []gateMove
	ann := st.isvc.Annotations
	b := st.budgets
	if paused, _ := constants.RolloutPauseState(ann); !paused && b.pauses > 0 {
		out = append(out, gateMove{kind: "pause"})
	}
	for _, u := range w.units(st) {
		if u.record == nil || u.state == rollout.CanaryStateDone || u.state == rollout.CanaryStateRolledBack || u.state == rollout.CanaryStateRollingBack {
			continue
		}
		if b.rollbacks > 0 && u.record.RolledBackRevisionHash == "" && u.state != rollout.CanaryStateFailed {
			out = append(out, gateMove{kind: "rollback"})
		}
		if _, forcing := ann[constants.RolloutPromoteForceAnnotation]; b.forces > 0 && !forcing && u.state != rollout.CanaryStateFailed {
			out = append(out, gateMove{kind: "force"})
		}
		if b.lostPods > 0 {
			for i, m := range st.members {
				canaryRow, stableRow := -1, -1
				for idx, r := range m.rows {
					if r.kind != gateRowServing {
						continue
					}
					if r.rev == u.record.CanaryRevisionHash && canaryRow < 0 {
						canaryRow = idx
					}
					if r.rev == u.record.StableRevisionHash && stableRow < 0 {
						stableRow = idx
					}
				}
				for _, idx := range []int{canaryRow, stableRow} {
					if idx >= 0 {
						out = append(out, gateMove{kind: "podloss", member: i, idx: idx})
					}
				}
			}
		}
	}
	if b.lostFlushes > 0 && !st.lostFlushPending {
		out = append(out, gateMove{kind: "lostflush"})
	}
	if b.scales > 0 {
		for i, m := range st.members {
			if w.cfg.members[i].comp == v1beta1.RouterComponent && len(st.members) > 1 {
				continue
			}
			out = append(out, gateMove{kind: "scale", member: i, delta: 1})
			if m.desired > 1 {
				out = append(out, gateMove{kind: "scale", member: i, delta: -1})
			}
		}
	}
	if b.pushes > 0 && st.members[0].updateRev != gateRevisions[2] {
		out = append(out, gateMove{kind: "push"})
	}
	if st.isvc.Spec.Rollout != nil && len(st.isvc.Spec.Rollout.Groups) > 0 {
		if b.edits > 0 {
			out = append(out, gateMove{kind: "edit"})
		}
		if b.removals > 0 {
			out = append(out, gateMove{kind: "remove"})
		}
	}
	return append(out, w.faultMoves(st)...)
}

// apply makes one move and lets the controller settle on it.
func (w *gateWorld) apply(st *gateState, mv gateMove) *gateState {
	next := st.clone()
	next.path = append(next.path, mv)
	isvc := next.isvc
	switch mv.kind {
	case "serve":
		r := &next.members[mv.member].rows[mv.idx]
		switch r.kind {
		case gateRowRecreating, gateRowSurging, gateRowCreating:
			r.kind, r.rev, r.target = gateRowServing, r.target, ""
		case gateRowLost, gateRowShort:
			r.kind = gateRowServing
		}
	case "clock-next":
		if d, ok := w.nextDeadline(next); ok {
			next.now = d.Add(time.Second)
		}
	case "clock-all":
		next.now = next.now.Add(2 * time.Hour)
	case "promote":
		for _, u := range w.units(next) {
			if u.record != nil {
				annotate(isvc, constants.RolloutPromoteAnnotation, u.record.CanaryRevisionHash)
			}
		}
	case "force":
		next.budgets.forces--
		for _, u := range w.units(next) {
			if u.record != nil {
				annotate(isvc, constants.RolloutPromoteForceAnnotation, u.record.CanaryRevisionHash)
			}
		}
	case "pause":
		next.budgets.pauses--
		annotate(isvc, constants.PausedRolloutAnnotation, "true")
	case "unpause":
		delete(isvc.Annotations, constants.PausedRolloutAnnotation)
	case "rollback":
		next.budgets.rollbacks--
		annotate(isvc, constants.RolloutRollbackAnnotation, "true")
	case "resume":
		next.budgets.resumes--
		next.resumed = true
		for _, u := range w.units(next) {
			if u.record != nil {
				annotate(isvc, constants.RolloutResumeAnnotation, u.record.CanaryRevisionHash)
			}
		}
	case "repin":
		annotate(isvc, constants.RolloutRepinAnnotation, "now")
	case "podloss":
		next.budgets.lostPods--
		r := &next.members[mv.member].rows[mv.idx]
		r.kind, r.target = gateRowLost, ""
	case "lostflush":
		next.budgets.lostFlushes--
		next.lostFlushPending = true
	case "scale":
		next.budgets.scales--
		next.scaled = true
		m := &next.members[mv.member]
		m.desired += mv.delta
		m.generation++
		isvc.Generation++
		if mv.delta < 0 {
			m.rows = m.rows[:len(m.rows)+int(mv.delta)]
		} else {
			target := w.buildTarget(next, mv.member)
			for k := int32(0); k < mv.delta; k++ {
				m.rows = append(m.rows, gateRow{kind: gateRowCreating, target: target})
			}
		}
	case "push":
		next.budgets.pushes--
		next.pushed = true
		for i := range next.members {
			next.members[i].updateRev = gateRevisions[2]
			next.members[i].generation++
		}
		isvc.Generation++
	case "edit":
		next.budgets.edits--
		g := &isvc.Spec.Rollout.Groups[0]
		if len(g.Canary.Steps) > 1 {
			g.Canary.Steps = g.Canary.Steps[len(g.Canary.Steps)-1:]
		} else {
			g.Canary.Steps[0].Pause = &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 10 * time.Minute}}
		}
		isvc.Generation++
	case "remove":
		next.budgets.removals--
		next.removed = true
		isvc.Spec.Rollout = nil
		isvc.Generation++
	default:
		if w.ext == nil || w.ext.apply == nil || !w.ext.apply(w, next, mv) {
			w.applyFault(next, mv)
		}
	}
	w.settle(next)
	return next
}

// gateFinding is one invariant broken at one state.
type gateFinding struct {
	class   string
	message string
	state   *gateState
}

// servingOn counts a member's pods in rotation on a revision hash.
func (w *gateWorld) servingOn(st *gateState, i int, hash string) int32 {
	var n int32
	for _, r := range st.members[i].rows {
		if r.rev != hash {
			continue
		}
		switch {
		case r.serving():
			n += w.cfg.members[i].gang
		case r.kind == gateRowShort:
			n += w.cfg.members[i].gang - 1
		}
	}
	return n
}

// check reads every invariant at one settled state.
func (w *gateWorld) check(st *gateState, full bool) []gateFinding {
	var out []gateFinding
	add := func(class, format string, args ...any) {
		out = append(out, gateFinding{class: class, message: fmt.Sprintf(format, args...), state: st})
	}
	if w.ext != nil && w.ext.check != nil {
		out = append(out, w.ext.check(w, st)...)
	}
	if st.unsettled {
		add("unsettled", "the controller kept changing its status for eight passes with no move in between")
	}
	for id, n := range st.closes {
		if n > 1 {
			add("run-closed-twice", "run %s closed %d times", id, n)
		}
	}
	if st.reopened != "" {
		add("reopen-after-complete", "a run opened toward %s right after the run that closed Completed on the same targets", st.reopened)
	}
	if st.reusedRun != "" {
		add("run-id-reused", "run %s opened again in the second a run with that id closed, toward the same targets under the same plan", st.reusedRun)
	}
	// (a) traffic names only revisions that serve. A member with nothing in
	// rotation keeps the step's weight, and a unit under the operator's pause
	// has its pass write nothing; both are a split that names an unserving
	// revision and are reported apart. A rollback or a Failed hold moves a
	// stable share with no pod behind it onto the revision that serves, so a
	// split left on an empty stable revision under a hold fails, as does one
	// on a member that keeps no stable Instance; a stopped canary whose
	// canary pod is lost keeps the step's share on the canary revision until
	// the workload rebuilds the pod, which is reported apart.
	// After the done mark the cutover names the target alone until it lands,
	// which is reported apart.
	paused, _ := constants.RolloutPauseState(st.isvc.Annotations)
	held := false
	heldStable := map[string]bool{}
	for _, u := range w.units(st) {
		switch u.state {
		case rollout.CanaryStateFailed, rollout.CanaryStateRollingBack, rollout.CanaryStateRolledBack:
			held = true
			if u.record != nil {
				heldStable[u.record.StableRevisionHash] = true
			}
		}
	}
	for i, cfg := range w.cfg.members {
		if !Governs(st.isvc, rollout.Policies{}, cfg.comp) {
			// The split of a member no canary drives is the coordination
			// pass's, written from the pods on every pass; the model does
			// not run that pass.
			continue
		}
		cs := st.isvc.Status.Components[cfg.comp]
		var total int32
		for _, hash := range gateRevisions {
			total += w.servingOn(st, i, hash)
		}
		for _, t := range cs.Traffic {
			if t.Percent <= 0 {
				continue
			}
			for _, hash := range gateRevisions {
				if coordination.PerRevisionServiceName(gateService, cfg.comp, hash) != t.RevisionName || w.servingOn(st, i, hash) > 0 {
					continue
				}
				class := "traffic-empty-revision"
				switch {
				case total == 0:
					class = "traffic-empty-revision-nothing-serves"
				case paused:
					class = "traffic-empty-revision-under-a-pause"
				case held && heldStable[hash]:
					class = "traffic-empty-stable-revision-under-a-hold"
				case held:
					class = "traffic-empty-canary-revision-under-a-hold"
				case w.unitDone(st, cfg.comp):
					class = "traffic-empty-revision-after-cutover"
				case heldFloor(st.members[i].desired) == 0 && len(w.cfg.members) > 1:
					class = "known-single-router-traffic"
				}
				add(class, "%s traffic sends %d percent to revision %s, which has no pod in rotation (%d pods of the member serve)", cfg.comp, t.Percent, hash, total)
			}
		}
	}
	// (b) the held share of the fleet is what the step asks for. After a
	// scale the created Instances run the canary revision; after a resume
	// the unit continues at a step whose staged count covers the fleet.
	// Both pictures are named apart.
	suffix := ""
	switch {
	case st.scaled:
		suffix = "-after-scale"
	case st.resumed:
		suffix = "-after-resume"
	}
	for _, u := range w.units(st) {
		cs := u.record
		if cs == nil || cs.RolledBackRevisionHash != "" || cs.CurrentStep < 0 || int(cs.CurrentStep) >= len(u.group.Canary.Steps) {
			continue
		}
		step := u.group.Canary.Steps[cs.CurrentStep]
		for i, cfg := range w.cfg.members {
			if !gateGroupHas(u.group, cfg.comp) {
				continue
			}
			m := st.members[i]
			minimum := stepPartition(step, m.desired)
			var kept, onCanary int32
			for _, r := range m.rows {
				switch {
				case r.rev == cs.CanaryRevisionHash || (r.inFlight() && r.target == cs.CanaryRevisionHash):
					onCanary++
				case r.kind == gateRowServing || r.kind == gateRowLost || r.kind == gateRowSurging || r.kind == gateRowShort:
					kept++
				case r.kind == gateRowCreating && r.target != "":
					// A first build toward a revision other than the canary's
					// is kept off the canary revision by the attempt itself.
					kept++
				}
			}
			if kept < minimum {
				add("held-short"+suffix, "%s keeps %d Instances off the canary revision at step %d, the step holds %d of %d", cfg.comp, kept, cs.CurrentStep, minimum, m.desired)
			}
			if onCanary > m.desired-minimum {
				add("share-exceeded"+suffix, "%s runs or builds %d Instances on the canary revision at step %d, the step stages %d of %d", cfg.comp, onCanary, cs.CurrentStep, m.desired-minimum, m.desired)
			}
		}
	}
	// (c) a replica keeps a rollback target only while a canary drives it.
	if len(rollout.CanaryGroups(st.isvc, rollout.Policies{})) == 0 && !v1beta1.RolloutRunActive(st.isvc) {
		for i, m := range st.members {
			if m.rollbackTo != "" {
				add("rollback-target-left-behind", "%s still carries rollbackToRevision=%s with no canary group and no run left to clear it; its spec target is %s", w.cfg.members[i].comp, query.RevisionFromName(m.rollbackTo).Hash(), m.updateRev)
			}
		}
	}
	// (d) a capacity wait with nothing coming up never ends on its own: no
	// Instance is building, lost or short on any member, the rollout is not
	// paused, and a live unit still records the wait.
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); !paused && !w.anythingComingUp(st) {
		for _, u := range w.units(st) {
			if u.record == nil || u.record.CapacityWaitSince == nil {
				continue
			}
			switch u.state {
			case rollout.CanaryStateStaging, rollout.CanaryStateServing, rollout.CanaryStatePreHold, rollout.CanaryStateDraining:
				add("capacity-never-arrives", "%s records a capacity wait at step %d with no Instance building, lost or short on any member: %s", u.primary, u.record.CurrentStep, st)
			}
		}
	}
	// (e) the run reaches an end: not finished, nothing moves on its own, and
	// no hold names a way out that works. An end is counted by how the last
	// run closed.
	if w.finished(st) {
		outcome := "no-run"
		if r := st.isvc.Status.Rollout; r != nil && r.LastRun != nil {
			outcome = strings.ToLower(string(r.LastRun.Outcome))
		}
		add("end-"+outcome, "the run reached its end: %s", w.describe(st))
	} else if len(w.progressMoves(st)) == 0 {
		class, message := w.classifyQuiet(st, full)
		add(class, "%s", message)
	}
	return out
}

func gateGroupHas(g *v1beta1.RolloutGroup, c v1beta1.ComponentType) bool {
	for _, gc := range g.Components {
		if gc == c {
			return true
		}
	}
	return false
}

// describe says where a quiet state stands, for a person reading the report.
func (w *gateWorld) describe(st *gateState) string {
	var parts []string
	if r := st.isvc.Status.Rollout; r != nil {
		switch {
		case r.ActiveRun != nil:
			parts = append(parts, "run open toward "+targetsOf(r.ActiveRun.TargetRevisions))
		case r.LastRun != nil:
			parts = append(parts, "last run "+string(r.LastRun.Outcome))
		}
	}
	for _, u := range w.units(st) {
		if u.record == nil {
			parts = append(parts, fmt.Sprintf("%s: no record, phase %s", u.primary, u.phase))
			continue
		}
		cs := u.record
		s := fmt.Sprintf("%s: %s at step %d of %d, phase %s, weight %d", u.primary, u.state, cs.CurrentStep, len(u.group.Canary.Steps), u.phase, cs.ObservedTrafficWeight)
		if cs.PreStepHold {
			s += ", pre-step hold"
		}
		if cs.Failed != nil {
			s += ", failed " + string(cs.Failed.Reason)
		}
		if cs.RolledBackRevisionHash != "" {
			s += ", rejected " + cs.RolledBackRevisionHash
		}
		if cs.CapacityWaitSince != nil {
			s += ", capacity wait running"
		}
		parts = append(parts, s)
	}
	if c := st.isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition)); c != nil && c.Status == corev1.ConditionTrue {
		parts = append(parts, "drift: "+c.Message)
	}
	keys := make([]string, 0, len(st.isvc.Annotations))
	for k, v := range st.isvc.Annotations {
		keys = append(keys, strings.TrimPrefix(k, constants.OMEAPIGroupName+"/")+"="+v)
	}
	sort.Strings(keys)
	if len(keys) > 0 {
		parts = append(parts, "annotations "+strings.Join(keys, ","))
	}
	return strings.Join(parts, "; ")
}

// classifyQuiet names a state that cannot move on its own. A hold whose
// named way out changes the state is reported under that hold's name; one
// with no way out is the class that fails the test.
func (w *gateWorld) classifyQuiet(st *gateState, full bool) (string, string) {
	// A run whose spec has no rollout group left is judged by the members it
	// recorded and closes like any other, so a quiet state with such a run
	// classifies by the verbs that release it, like every other hold.
	key := w.clockKey(st)
	var ways []string
	for _, mv := range w.releaseMoves(st, true, true) {
		child := w.apply(st, mv)
		if w.clockKey(child) != key {
			ways = append(ways, mv.kind)
		}
	}
	description := w.describe(st)
	if len(ways) == 0 {
		return "no-way-out", description + " | rows: " + st.String()
	}
	sort.Strings(ways)
	if named, reading := w.holdNamed(st); !named {
		return "hold-unnamed", fmt.Sprintf("the wait is not named in the status (%s); ways out: %s | %s | rows: %s", reading, strings.Join(ways, "+"), description, st)
	}
	class := "hold-" + strings.Join(ways, "+")
	for _, u := range w.units(st) {
		if u.state == rollout.CanaryStateFailed {
			class = "hold-failed"
		}
	}
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused {
		class = "hold-paused"
	}
	return class, description
}

// gateReport is what one configuration's exploration found.
type gateReport struct {
	states, depth, runs int
	findings            map[string]gateFinding
	counts              map[string]int
}

func (w *gateWorld) record(rep *gateReport, st *gateState, full bool) {
	for _, f := range w.check(st, full) {
		if w.ext != nil && w.ext.fold != nil {
			if known := w.ext.fold(w, f); known != "" {
				f.class = known
			}
		}
		rep.counts[f.class]++
		if _, ok := rep.findings[f.class]; !ok {
			rep.findings[f.class] = f
		}
	}
}

// explore walks every path breadth-first to the bounds with a hash of
// visited states.
func (w *gateWorld) explore(maxStates, maxDepth int, full bool) gateReport {
	rep := gateReport{findings: map[string]gateFinding{}, counts: map[string]int{}}
	start := w.initial()
	w.settle(start)
	visited := map[string]bool{w.clockKey(start): true}
	queue := []*gateState{start}
	for len(queue) > 0 && rep.states < maxStates {
		st := queue[0]
		queue = queue[1:]
		rep.states++
		if len(st.path) > rep.depth {
			rep.depth = len(st.path)
		}
		w.record(&rep, st, full)
		if w.finished(st) {
			continue
		}
		if len(st.path) >= maxDepth {
			rep.counts["depth"]++
			if _, ok := rep.findings["depth"]; !ok {
				rep.findings["depth"] = gateFinding{class: "depth", message: "the run did not end within the depth bound", state: st}
			}
			continue
		}
		moves := append(w.progressMoves(st), w.releaseMoves(st, full, false)...)
		moves = append(moves, w.adverseMoves(st)...)
		moves = append(moves, w.extraMoves(st)...)
		for _, mv := range moves {
			child := w.apply(st, mv)
			k := w.clockKey(child)
			if visited[k] {
				continue
			}
			visited[k] = true
			queue = append(queue, child)
		}
	}
	return rep
}

// randomRuns plays whole runs with a fixed seed, favouring the moves that
// bring a run to its end, to reach the depths the breadth-first walk does not.
func (w *gateWorld) randomRuns(rep *gateReport, seed int64, runs, maxDepth int, full bool) {
	rng := rand.New(rand.NewSource(seed))
	for r := 0; r < runs; r++ {
		st := w.initial()
		w.settle(st)
		rep.runs++
		for depth := 0; ; depth++ {
			w.record(rep, st, full)
			if w.finished(st) {
				break
			}
			forward := append(w.progressMoves(st), w.releaseMoves(st, full, false)...)
			adverse := append(w.adverseMoves(st), w.extraMoves(st)...)
			if len(forward) == 0 && len(adverse) == 0 {
				break
			}
			if depth >= maxDepth {
				rep.counts["depth"]++
				if _, ok := rep.findings["depth"]; !ok {
					rep.findings["depth"] = gateFinding{class: "depth", message: "the run did not end within the depth bound", state: st}
				}
				break
			}
			var mv gateMove
			if len(forward) == 0 || (len(adverse) > 0 && rng.Intn(4) == 0) {
				mv = adverse[rng.Intn(len(adverse))]
			} else {
				mv = forward[rng.Intn(len(forward))]
			}
			st = w.apply(st, mv)
			if len(st.path) > rep.depth {
				rep.depth = len(st.path)
			}
		}
	}
}

// straightRun plays one run with no adverse move: the world brings every
// Instance up, the clock reaches each deadline, and the operator answers
// every hold with the verb it names. Every configuration must reach a
// Completed end this way; a run that does not is reported under depth. It
// returns the end state.
func (w *gateWorld) straightRun(rep *gateReport, maxMoves int, full bool) *gateState {
	st := w.initial()
	w.settle(st)
	rep.runs++
	for depth := 0; ; depth++ {
		w.record(rep, st, full)
		if w.finished(st) {
			return st
		}
		moves := append(w.progressMoves(st), w.releaseMoves(st, full, false)...)
		if len(moves) == 0 || depth >= maxMoves {
			rep.counts["depth"]++
			if _, ok := rep.findings["depth"]; !ok {
				rep.findings["depth"] = gateFinding{class: "depth", message: fmt.Sprintf("the straight run did not reach an end in %d moves: %s", depth, w.describe(st)), state: st}
			}
			return st
		}
		st = w.apply(st, moves[0])
	}
}

func gatePath(st *gateState) string {
	parts := make([]string, 0, len(st.path))
	for _, mv := range st.path {
		parts = append(parts, mv.String())
	}
	return strings.Join(parts, " -> ")
}

// The step lists under exploration. Every list ends at 100 percent capacity
// and traffic; the three-step list opens with a step that stages capacity
// and moves no traffic.
func gateStepList(name string) []v1beta1.RolloutGroupStep {
	manual := &v1beta1.RolloutPause{}
	timed := func() *v1beta1.RolloutPause {
		return &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 10 * time.Minute}}
	}
	switch name {
	case "one-manual":
		return []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: manual}}
	case "one-timed":
		return []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: timed()}}
	case "two-manual":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: manual},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}
	case "two-timed":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: timed()},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}
	case "three-manual":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("25%"), Traffic: 0, Pause: manual},
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: manual},
			{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: manual},
		}
	case "three-timed":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("25%"), Traffic: 0, Pause: timed()},
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: timed()},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}
	case "two-analysis":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: gateBake(), Analysis: gateAnalysis(nil)},
			{Capacity: intstr.FromString("100%"), Traffic: 100},
		}
	case "three-analysis":
		return []v1beta1.RolloutGroupStep{
			{Capacity: intstr.FromString("25%"), Traffic: 0, Pause: manual},
			{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: gateBake(), Analysis: gateAnalysis(ptr.To(v1beta1.OnInconclusiveRollbackOnStall))},
			{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: gateBake(), Analysis: gateAnalysis(ptr.To(v1beta1.OnInconclusiveRollback))},
		}
	}
	panic("unknown step list " + name)
}

// gateShape is one fleet shape: the members with their counts and pods per
// Instance; the strategy and the operator partition are applied per
// configuration.
type gateShape struct {
	name    string
	members []gateMember
}

var gateShapes = []gateShape{
	{name: "engine4", members: []gateMember{{comp: v1beta1.EngineComponent, desired: 4, gang: 1}}},
	{name: "engine8", members: []gateMember{{comp: v1beta1.EngineComponent, desired: 8, gang: 1}}},
	{name: "engine16", members: []gateMember{{comp: v1beta1.EngineComponent, desired: 16, gang: 1}}},
	{name: "pd12:8+router2", members: []gateMember{
		{comp: v1beta1.RouterComponent, desired: 2, gang: 1},
		{comp: v1beta1.EngineComponent, desired: 12, gang: 1},
		{comp: v1beta1.DecoderComponent, desired: 8, gang: 1},
	}},
	{name: "pd6:2+router1", members: []gateMember{
		{comp: v1beta1.RouterComponent, desired: 1, gang: 1},
		{comp: v1beta1.EngineComponent, desired: 6, gang: 1},
		{comp: v1beta1.DecoderComponent, desired: 2, gang: 1},
	}},
	{name: "gang4x2", members: []gateMember{{comp: v1beta1.EngineComponent, desired: 4, gang: 2}}},
}

func gateDefaultBudgets(full bool) gateBudgets {
	b := gateBudgets{lostPods: 1, lostFlushes: 1, scales: 1, pushes: 1, edits: 1, removals: 1, rollbacks: 1, pauses: 1, resumes: 1}
	if full {
		b.forces, b.lostPods = 1, 2
	}
	return b
}

// gateConfigs lists the configurations to explore: every shape under both
// strategies at a 10 percent budget with the reference step
// lists, then a seeded sample over the whole space.
// gateConfigFor is one configuration: a shape under one strategy at a
// 10 percent budget, one step list, one drain window, and an
// operator partition beside the canary when given.
func gateConfigFor(shape gateShape, strategy v1beta1.UpdateStrategyType, stepsName string, drain int32, partition *int32, full bool) gateConfig {
	cfg := gateConfig{stepsName: stepsName, steps: gateStepList(stepsName), scaleDownDelay: drain, budgets: gateDefaultBudgets(full)}
	for _, m := range shape.members {
		m.strategy, m.budget, m.partition = strategy, "10%", partition
		cfg.members = append(cfg.members, m)
	}
	cfg.name = shape.name + " " + cfg.String()
	return cfg
}

func gateShapeNamed(name string) gateShape {
	for _, s := range gateShapes {
		if s.name == name {
			return s
		}
	}
	panic("unknown shape " + name)
}

// gateRunBounds are the bounds of one configuration's exploration: the
// breadth-first walk's states and depth, the random runs, and whether the
// operator's moves are probed at every moment of the straight run.
type gateRunBounds struct {
	states, depth, runs int
	probe, full         bool
}

// gateRunResult is one configuration's exploration as its worker left it; a
// panic inside the world is its failure.
type gateRunResult struct {
	rep              gateReport
	passes, dispatch int
	failure          string
}

// gateRunConfigs explores every configuration side by side, workers at a
// time, each in its own world built by newWorld, and returns the reports in
// configuration order.
func gateRunConfigs(configs []gateConfig, newWorld func(n int) *gateWorld, bounds gateRunBounds, workers int) []gateRunResult {
	results := make([]gateRunResult, len(configs))
	lanes := make(chan struct{}, workers)
	var wg sync.WaitGroup
	for n := range configs {
		wg.Add(1)
		go func(n int) {
			defer wg.Done()
			lanes <- struct{}{}
			defer func() { <-lanes }()
			w := newWorld(n)
			res := gateRunResult{}
			func() {
				defer func() {
					if r := recover(); r != nil {
						res.failure = fmt.Sprint(r)
					}
				}()
				res.rep = w.explore(bounds.states, bounds.depth, bounds.full)
				w.straightRun(&res.rep, 4*bounds.depth, bounds.full)
				if bounds.probe {
					w.probeMoments(&res.rep, 4*bounds.depth, bounds.full)
				}
				w.randomRuns(&res.rep, 1, bounds.runs, 4*bounds.depth, bounds.full)
			}()
			res.passes, res.dispatch = w.passes, w.dispatches
			results[n] = res
		}(n)
	}
	wg.Wait()
	return results
}

// serveAll brings every building or lost Instance up, lowest index first,
// and lets the controller settle after each, until nothing is in flight.
func (w *gateWorld) serveAll(st *gateState) *gateState {
	for round := 0; round < 128; round++ {
		moved := false
		for i, m := range st.members {
			for idx, r := range m.rows {
				if r.kind != gateRowServing {
					st = w.apply(st, gateMove{kind: "serve", member: i, idx: idx})
					moved = true
					break
				}
			}
			if moved {
				break
			}
		}
		if !moved {
			return st
		}
	}
	w.t.Fatalf("the fleet did not come up in 128 rounds: %s", st)
	return st
}

// runPasses runs n controller passes with no move in between.
func (w *gateWorld) runPasses(st *gateState, n int) *gateState {
	next := st.clone()
	for i := 0; i < n; i++ {
		w.pass(next)
	}
	return next
}

// A canary that cannot advance must show the operator how it can continue.

// gateSample is the standing answer of the metrics source: healthy, a
// breach on every sample, or nothing readable. reads counts the samples that
// read a standing breach or gap, so the world mends the source only once the
// gate has seen it.
type gateSample struct {
	failing, gap bool
	reads        int8
}

func (s gateSample) String() string {
	switch {
	case s.failing:
		return fmt.Sprintf("failing(%d)", s.reads)
	case s.gap:
		return fmt.Sprintf("gap(%d)", s.reads)
	}
	return "pass"
}

// gatePrometheusAddress is the bundled source the analysis steps query; the
// model answers the queries itself.
const gatePrometheusAddress = "http://prometheus.example.com:9090"

// gateSampler answers the analysis gate from the state's standing answer,
// dated by the state's clock at whole seconds, as the manager's sampler
// dates a landed query.
type gateSampler struct {
	st       *gateState
	answered bool
}

func (s *gateSampler) Get(_ SampleRequest, since time.Time) (analysis.Result, time.Time, bool) {
	at := s.st.now.Truncate(time.Second)
	if !at.After(since) {
		return analysis.Result{}, time.Time{}, false
	}
	s.answered = true
	metric := analysis.MetricResult{Name: "error-rate", Threshold: "0.1", Operator: v1beta1.ComparisonLTE}
	switch {
	case s.st.sample.failing:
		metric.Value, metric.Message = "0.9", "0.9 is above 0.1"
		return analysis.Result{Outcome: analysis.Fail, Metrics: []analysis.MetricResult{metric}}, at, true
	case s.st.sample.gap:
		metric.Message = "no data"
		return analysis.Result{Outcome: analysis.Inconclusive, Metrics: []analysis.MetricResult{metric}}, at, true
	}
	metric.Value, metric.Passed = "0.0", true
	return analysis.Result{Outcome: analysis.Pass, Metrics: []analysis.MetricResult{metric}}, at, true
}

// gateEvents keeps the events a pass records: the text an operator reads
// beside the status, which the hold reading quotes.
type gateEvents struct{ messages []string }

func (e *gateEvents) Event(_ runtime.Object, eventType, reason, message string) {
	e.messages = append(e.messages, eventType+" "+reason+" "+message)
}

func (e *gateEvents) Eventf(_ runtime.Object, eventType, reason, format string, args ...interface{}) {
	e.messages = append(e.messages, eventType+" "+reason+" "+fmt.Sprintf(format, args...))
}

func (e *gateEvents) AnnotatedEventf(obj runtime.Object, _ map[string]string, eventType, reason, format string, args ...interface{}) {
	e.Eventf(obj, eventType, reason, format, args...)
}

// gateBake is the time an analysis step serves before a passing sample may
// advance it.
func gateBake() *v1beta1.RolloutPause {
	return &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: 5 * time.Minute}}
}

// gateAnalysis is one metric read every minute after a minute's warm-up;
// two breaches roll the step back.
func gateAnalysis(policy *v1beta1.OnInconclusive) *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{
		Interval:       metav1.Duration{Duration: time.Minute},
		InitialDelay:   &metav1.Duration{Duration: time.Minute},
		FailureLimit:   2,
		OnInconclusive: policy,
		Metrics:        []v1beta1.AnalysisMetric{{Name: "error-rate", Query: "rate(errors[1m])", Operator: v1beta1.ComparisonLTE, Threshold: "0.1"}},
	}
}

// gateAnalysisDeadlines are the moments an analysis step waits for: the end
// of its warm-up, the next sample once the throttle opens, and the stall
// timeout measured from the last conclusive sample or the step's entry.
func gateAnalysisDeadlines(cs *v1beta1.CanaryStatus, step v1beta1.RolloutGroupStep) []time.Time {
	a := step.Analysis
	if a == nil || cs.StepEnteredTime == nil {
		return nil
	}
	var out []time.Time
	if a.InitialDelay != nil {
		out = append(out, cs.StepEnteredTime.Add(a.InitialDelay.Duration))
	}
	if cs.LastEvaluationTime != nil && a.Interval.Duration > 0 {
		out = append(out, cs.LastEvaluationTime.Add(a.Interval.Duration))
	}
	anchor := cs.LastConclusiveEvaluationTime
	if anchor == nil {
		anchor = cs.StepEnteredTime
	}
	return append(out, anchor.Add(cellReadyTimeout))
}

// gateFollowerPolicy declares the decoder a follower of the engine at the
// ratio of their declared counts, with the decoder's own bounds left open
// so the coordinator's answer is the ratio's.
func gateFollowerPolicy(isvc *v1beta1.InferenceService, cfg gateConfig) {
	var engine, decoder int32
	for _, m := range cfg.members {
		switch m.comp {
		case v1beta1.EngineComponent:
			engine = m.desired
		case v1beta1.DecoderComponent:
			decoder = m.desired
		}
	}
	if engine == 0 || decoder == 0 || isvc.Spec.Decoder == nil {
		return
	}
	isvc.Spec.Decoder.MinReplicas = ptr.To(1)
	isvc.Spec.ScalingPolicy = &v1beta1.ScalingPolicy{Mode: v1beta1.ScalingProportional, Proportional: &v1beta1.ProportionalPolicy{
		Anchor: v1beta1.EngineComponent,
		Ratios: map[v1beta1.ComponentType]resource.Quantity{v1beta1.DecoderComponent: *resource.NewMilliQuantity(int64(decoder)*1000/int64(engine), resource.DecimalSI)},
	}}
}

// followerCount is the decoder count the scaling coordinator writes for an
// engine count, through the coordinator's own arithmetic.
func (w *gateWorld) followerCount(st *gateState, engine int32) (int32, bool) {
	policy := st.isvc.Spec.ScalingPolicy
	if policy == nil || policy.Proportional == nil || st.isvc.Spec.Decoder == nil {
		return 0, false
	}
	ratio, ok := policy.Proportional.Ratios[v1beta1.DecoderComponent]
	if !ok {
		return 0, false
	}
	count, err := scaling.Target(engine, ratio.MilliValue(), scaling.FollowerBounds(&st.isvc.Spec.Decoder.ComponentExtensionSpec, chartReplicaDefaults))
	if err != nil {
		w.fail("follower count: %v", err)
	}
	return count.Target, true
}

// chartReplicaDefaults is the replica minimum a chart install configures, the
// one the follower count is raised to when the decoder names none.
var chartReplicaDefaults = autoscaler.Defaults{MinReplicas: ptr.To(1)}

// memberIndex is the index of a Component among the members, -1 when the
// shape has none.
func (w *gateWorld) memberIndex(comp v1beta1.ComponentType) int {
	for i, m := range w.cfg.members {
		if m.comp == comp {
			return i
		}
	}
	return -1
}

// analysisLive reports a unit at a step with a metric gate whose record is
// live: the metrics source's answer still decides something.
func (w *gateWorld) analysisLive(st *gateState) bool {
	for _, u := range w.units(st) {
		cs := u.record
		if cs == nil || cs.CurrentStep < 0 || int(cs.CurrentStep) >= len(u.group.Canary.Steps) {
			continue
		}
		switch u.state {
		case rollout.CanaryStateStaging, rollout.CanaryStateServing, rollout.CanaryStatePreHold, rollout.CanaryStateDraining:
			if u.group.Canary.Steps[cs.CurrentStep].Analysis != nil {
				return true
			}
		}
	}
	return false
}

// anythingComingUp reports an Instance of any member that is building, lost
// or short: capacity the world can still bring up.
func (w *gateWorld) anythingComingUp(st *gateState) bool {
	for _, m := range st.members {
		for _, r := range m.rows {
			if r.kind != gateRowServing {
				return true
			}
		}
	}
	return false
}

// The two nodes a loss names: the one under the first Instance of every
// member, which a canary keeps on the stable revision, and the one under
// the last, which a canary moves first.
const (
	gateNodeFirst = 0
	gateNodeLast  = -1
)

func gateNodeName(node int) string {
	if node == gateNodeLast {
		return "the node under the last Instances"
	}
	return "the node under the first Instances"
}

// nodeRow is the row of a member that a node hosts.
func nodeRow(m gateMemberState, node int) int {
	if node == gateNodeLast {
		return len(m.rows) - 1
	}
	return node
}

// firstServingPerRevision lists, per revision a member serves, the first
// serving Instance, in index order.
func (w *gateWorld) firstServingPerRevision(st *gateState, i int) []int {
	var out []int
	seen := map[string]bool{}
	for idx, r := range st.members[i].rows {
		if r.kind != gateRowServing || seen[r.rev] {
			continue
		}
		seen[r.rev] = true
		out = append(out, idx)
	}
	return out
}

// faultMoves are the moves of the wider world, each under its budget: a
// node lost under one Instance of every member, a gang member lost, a resize
// of one side, of both sides or of the ratio, and the metrics source
// breaching or answering nothing while a metric gate decides.
func (w *gateWorld) faultMoves(st *gateState) []gateMove {
	var out []gateMove
	b := st.budgets
	if b.nodeLosses > 0 {
		out = append(out, gateMove{kind: "nodeloss", idx: gateNodeFirst}, gateMove{kind: "nodeloss", idx: gateNodeLast})
	}
	if b.memberLosses > 0 {
		for i := range st.members {
			if w.cfg.members[i].gang < 2 {
				continue
			}
			for _, idx := range w.firstServingPerRevision(st, i) {
				out = append(out, gateMove{kind: "memberloss", member: i, idx: idx})
			}
		}
	}
	if b.resizes > 0 {
		out = append(out, w.resizeMoves(st)...)
	}
	if w.analysisLive(st) && !st.sample.failing && !st.sample.gap {
		if b.analysisFails > 0 {
			out = append(out, gateMove{kind: "analysis-fail"})
		}
		if b.analysisGaps > 0 {
			out = append(out, gateMove{kind: "analysis-gap"})
		}
	}
	return out
}

// resizeMoves resize one side by half of its count, up and down; a
// prefill/decode pair also resizes both sides together, up and down, and
// the ratio alone (the engine up by half, the decoder down by half). The
// router is not resized beside a pair, and a follower is resized through
// its anchor.
func (w *gateWorld) resizeMoves(st *gateState) []gateMove {
	var out []gateMove
	for i, m := range st.members {
		comp := w.cfg.members[i].comp
		if (comp == v1beta1.RouterComponent && len(st.members) > 1) || (w.cfg.follower && comp == v1beta1.DecoderComponent) {
			continue
		}
		half := m.desired / 2
		if half < 1 {
			continue
		}
		out = append(out, gateMove{kind: "resize", member: i, delta: half})
		if m.desired-half >= 1 {
			out = append(out, gateMove{kind: "resize", member: i, delta: -half})
		}
	}
	engine, decoder := w.memberIndex(v1beta1.EngineComponent), w.memberIndex(v1beta1.DecoderComponent)
	if engine >= 0 && decoder >= 0 && !w.cfg.follower && st.members[engine].desired >= 2 && st.members[decoder].desired >= 2 {
		out = append(out, gateMove{kind: "resize-both", delta: 1}, gateMove{kind: "resize-both", delta: -1}, gateMove{kind: "reshape"})
	}
	return out
}

// applyFault makes one move of the wider world on next.
func (w *gateWorld) applyFault(next *gateState, mv gateMove) {
	switch mv.kind {
	case "nodeloss":
		next.budgets.nodeLosses--
		for i := range next.members {
			w.loseInstance(next, i, nodeRow(next.members[i], mv.idx))
		}
	case "memberloss":
		next.budgets.memberLosses--
		w.loseInstance(next, mv.member, mv.idx)
	case "resize":
		next.budgets.resizes--
		w.resize(next, mv.member, mv.delta)
	case "resize-both":
		next.budgets.resizes--
		for _, comp := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
			i := w.memberIndex(comp)
			w.resize(next, i, mv.delta*(next.members[i].desired/2))
		}
	case "reshape":
		next.budgets.resizes--
		engine, decoder := w.memberIndex(v1beta1.EngineComponent), w.memberIndex(v1beta1.DecoderComponent)
		w.resize(next, engine, next.members[engine].desired/2)
		w.resize(next, decoder, -(next.members[decoder].desired / 2))
	case "analysis-fail":
		next.budgets.analysisFails--
		next.sample = gateSample{failing: true}
	case "analysis-gap":
		next.budgets.analysisGaps--
		next.sample = gateSample{gap: true}
	case "analysis-recover":
		next.sample = gateSample{}
	default:
		w.fail("unknown move %q", mv.kind)
	}
}

// loseInstance takes the pods of a serving Instance off its node: a gang is
// left short of one member with the rest serving, a single pod is gone.
func (w *gateWorld) loseInstance(st *gateState, i, idx int) {
	if idx < 0 || idx >= len(st.members[i].rows) {
		return
	}
	r := &st.members[i].rows[idx]
	if r.kind != gateRowServing {
		return
	}
	r.kind = gateRowLost
	if w.cfg.members[i].gang > 1 {
		r.kind = gateRowShort
	}
}

// resize changes one member's count by delta, the highest Instances
// removed on the way down and new Instances building toward the target on
// the way up, as a scale does; a follower's count moves with its anchor in
// the same write.
func (w *gateWorld) resize(st *gateState, i int, delta int32) {
	if delta == 0 {
		return
	}
	st.scaled = true
	m := &st.members[i]
	m.desired += delta
	m.generation++
	st.isvc.Generation++
	if delta < 0 {
		m.rows = m.rows[:len(m.rows)+int(delta)]
	} else {
		target := m.updateRev
		if m.rollbackTo != "" {
			target = query.RevisionFromName(m.rollbackTo).Hash()
		}
		for k := int32(0); k < delta; k++ {
			m.rows = append(m.rows, gateRow{kind: gateRowCreating, target: target})
		}
	}
	if w.cfg.follower && w.cfg.members[i].comp == v1beta1.EngineComponent {
		if count, ok := w.followerCount(st, m.desired); ok {
			decoder := w.memberIndex(v1beta1.DecoderComponent)
			w.resize(st, decoder, count-st.members[decoder].desired)
		}
	}
}

// metricMessages is what the record says about the last sample.
func metricMessages(cs *v1beta1.CanaryStatus) string {
	parts := make([]string, 0, len(cs.MetricResults))
	for _, m := range cs.MetricResults {
		switch {
		case m.Message != "":
			parts = append(parts, m.Name+": "+m.Message)
		case m.Passed:
			parts = append(parts, m.Name+" passed")
		default:
			parts = append(parts, m.Name+" breached")
		}
	}
	return strings.Join(parts, ", ")
}

// holdNamed reads what an operator sees at a quiet state and reports whether
// it names the wait, with the reading. The pause verb, a plan condition out
// of sync, a warning event of the pass, and for each unit the record and
// the phase its state calls for: a capacity wait recorded, a Paused phase
// at a manual gate or beside a metric result, the pre-step hold, the
// Failed reason, the RolledBack phase. A phase that claims movement
// (Pending with no wait recorded, Canarying, Promoting, RollingBack) at a
// state where nothing moves names nothing.
func (w *gateWorld) holdNamed(st *gateState) (bool, string) {
	var reading []string
	named := false
	name := func(format string, args ...any) {
		named = true
		reading = append(reading, fmt.Sprintf(format, args...))
	}
	if paused, _ := constants.RolloutPauseState(st.isvc.Annotations); paused {
		name("paused by the operator")
	}
	if c := st.isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanDriftCondition)); c != nil && c.Status == corev1.ConditionTrue {
		name("drift: %s", c.Message)
	}
	if c := st.isvc.Status.GetCondition(apis.ConditionType(v1beta1.RolloutPlanReadyCondition)); c != nil && c.Status == corev1.ConditionFalse {
		name("plan: %s", c.Message)
	}
	for _, e := range st.passEvents {
		if strings.HasPrefix(e, corev1.EventTypeWarning) {
			name("event: %s", e)
		}
	}
	for _, u := range w.units(st) {
		cs := u.record
		if cs == nil {
			reading = append(reading, fmt.Sprintf("%s: no record, phase %q", u.primary, u.phase))
			continue
		}
		reading = append(reading, fmt.Sprintf("%s: %s at step %d, phase %s", u.primary, u.state, cs.CurrentStep, u.phase))
		switch u.state {
		case rollout.CanaryStateFailed:
			if cs.Failed != nil {
				name("%s stopped: %s", u.primary, cs.Failed.Reason)
			} else {
				name("%s phase Failed", u.primary)
			}
		case rollout.CanaryStateRolledBack:
			name("%s rolled back, revision %s rejected", u.primary, cs.RolledBackRevisionHash)
		case rollout.CanaryStatePreHold:
			name("%s holds before its step for a promote", u.primary)
		case rollout.CanaryStateStaging, rollout.CanaryStateServing, rollout.CanaryStateDraining:
			if cs.CapacityWaitSince != nil {
				name("%s waits for capacity since %s", u.primary, cs.CapacityWaitSince.UTC().Format(time.TimeOnly))
			}
			if u.phase != v1beta1.RolloutPhasePaused || cs.CurrentStep < 0 || int(cs.CurrentStep) >= len(u.group.Canary.Steps) {
				continue
			}
			step := u.group.Canary.Steps[cs.CurrentStep]
			switch {
			case step.Analysis != nil && len(cs.MetricResults) > 0:
				name("%s analysis: %s", u.primary, metricMessages(cs))
			case step.Analysis == nil && step.Pause != nil && step.Pause.Duration == nil:
				name("%s paused at a manual step for a promote", u.primary)
			}
		}
	}
	return named, strings.Join(reading, "; ")
}

// momentKey names a moment of a run by what the step machine shows: each
// unit's state and step, and in the full mode its phase and whether
// anything is still coming up.
func (w *gateWorld) momentKey(st *gateState, full bool) string {
	var b strings.Builder
	for _, u := range w.units(st) {
		step := int32(-1)
		if u.record != nil {
			step = u.record.CurrentStep
		}
		fmt.Fprintf(&b, "%s/%s/%d;", u.primary, u.state, step)
		if full {
			fmt.Fprintf(&b, "%s;", u.phase)
		}
	}
	if full {
		fmt.Fprintf(&b, "moving=%t", w.anythingComingUp(st))
	}
	return b.String()
}

// probeMoves are the adverse moves a moment is probed with: every one in
// the full mode; in the bounded mode one of each kind, with both nodes of a
// node loss and a resize up and one down.
func (w *gateWorld) probeMoves(st *gateState, full bool) []gateMove {
	moves := w.adverseMoves(st)
	if full {
		return moves
	}
	seen := map[string]bool{}
	var out []gateMove
	for _, mv := range moves {
		key := mv.kind
		switch mv.kind {
		case "nodeloss":
			key += fmt.Sprint(mv.idx)
		case "resize":
			key += fmt.Sprint(mv.delta > 0)
		}
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, mv)
	}
	return out
}

// probeMoments walks the straight run and, at the first state of each
// moment it passes through, makes each probe move once and plays the run
// out from there on the progress and release moves alone, recording every
// state on the way.
func (w *gateWorld) probeMoments(rep *gateReport, maxMoves int, full bool) {
	st := w.initial()
	w.settle(st)
	seen := map[string]bool{}
	for depth := 0; depth < maxMoves && !w.finished(st); depth++ {
		if moment := w.momentKey(st, full); !seen[moment] {
			seen[moment] = true
			for _, mv := range w.probeMoves(st, full) {
				w.playOut(rep, w.apply(st, mv), maxMoves, full)
			}
		}
		moves := append(w.progressMoves(st), w.releaseMoves(st, full, false)...)
		if len(moves) == 0 {
			return
		}
		st = w.apply(st, moves[0])
	}
}

// playOut plays a run from st toward an end on the progress and release
// moves alone: the world brings up what it can, the clock reaches each
// deadline and the operator answers each hold with the verb it names. A
// play-out that reaches no end inside the bound is reported under depth.
func (w *gateWorld) playOut(rep *gateReport, st *gateState, maxMoves int, full bool) {
	rep.runs++
	for depth := 0; ; depth++ {
		w.record(rep, st, full)
		if w.finished(st) {
			return
		}
		moves := append(w.progressMoves(st), w.releaseMoves(st, full, false)...)
		if len(moves) == 0 {
			return
		}
		if depth >= maxMoves {
			rep.counts["depth"]++
			if _, ok := rep.findings["depth"]; !ok {
				rep.findings["depth"] = gateFinding{class: "depth", message: fmt.Sprintf("a play-out did not reach an end in %d moves: %s", depth, w.describe(st)), state: st}
			}
			return
		}
		st = w.apply(st, moves[0])
		if len(st.path) > rep.depth {
			rep.depth = len(st.path)
		}
	}
}

// unitDone reports whether the unit that drives comp stands at its done
// mark: the cutover is written and the last held Instance rolls.
func (w *gateWorld) unitDone(st *gateState, comp v1beta1.ComponentType) bool {
	for _, u := range w.units(st) {
		if gateGroupHas(u.group, comp) && u.state == rollout.CanaryStateDone {
			return true
		}
	}
	return false
}

// A second pod failure can stop the rollout at a later step.

// expectAt asserts the ladder stands at step in phase.
func (w *timedCanaryWire) expectAt(t *testing.T, step int32, phase v1beta1.RolloutPhase, when string) {
	t.Helper()
	cs, got := w.status()
	if cs == nil || cs.CurrentStep != step || got != phase || cs.Failed != nil {
		t.Fatalf("%s: want step %d phase %q, got status %+v phase %q", when, step, phase, cs, got)
	}
}

// drainEvents returns every event the recorder holds.
func (w *timedCanaryWire) drainEvents() []string {
	var events []string
	for {
		select {
		case ev := <-w.rec.Events:
			events = append(events, ev)
		default:
			return events
		}
	}
}

// expectParked asserts the ladder parked at step for the named pod's deaths:
// Failed with its marker, the split back on the stable revision, and the
// park announced with the pod's name.
func (w *timedCanaryWire) expectParked(t *testing.T, step int32, pod, when string) {
	t.Helper()
	cs, phase := w.status()
	if phase != v1beta1.RolloutPhaseFailed || cs.Failed == nil || cs.CurrentStep != step {
		t.Fatalf("%s: the ladder must park at step %d, got phase %q step %d failed %+v", when, step, phase, cs.CurrentStep, cs.Failed)
	}
	traffic := w.isvc.Status.Components[v1beta1.EngineComponent].Traffic
	wantStable := coordination.PerRevisionServiceName(w.isvc.Name, v1beta1.EngineComponent, "stable")
	if len(traffic) != 1 || traffic[0].RevisionName != wantStable || traffic[0].Percent != 100 {
		t.Fatalf("%s: the park must return the split to the stable revision, got %+v", when, traffic)
	}
	for _, ev := range w.drainEvents() {
		if strings.Contains(ev, EventReasonCanaryPodCrashed) && strings.Contains(ev, pod) {
			return
		}
	}
	t.Fatalf("%s: the park must be announced with an event naming %s", when, pod)
}

// rollInstanceToTarget rolls the wire's Instance index onto the target
// revision: the stable pod is gone, a Ready target pod stands in its place,
// and the row serves the target since readyAt.
func (w *timedCanaryWire) rollInstanceToTarget(t *testing.T, index int32, readyAt time.Time) {
	t.Helper()
	if err := w.client.Delete(w.ctx, canaryPod(w.ns, w.isvc.Name, "engine", "stable", fmt.Sprintf("stable-%d", index))); err != nil {
		t.Fatal(err)
	}
	if err := w.client.Create(w.ctx, canaryPod(w.ns, w.isvc.Name, "engine", "target", fmt.Sprintf("target-%d", index))); err != nil {
		t.Fatal(err)
	}
	w.mutateRow(t, index, func(row *v1beta1.OMENativeInstanceStatus) {
		row.RunningRevision = "soak-wire-engine-target"
		row.Phase = v1beta1.OMENativeInstanceReady
		row.ReadySince = &metav1.Time{Time: readyAt}
	})
}

// Pod termination records distinguish a single restart from repeated failures.

// runnerInCrashLoopBackOff is the runner's status while the kubelet backs
// off before its next restart: the run that began at startedAt died at
// finishedAt.
func runnerInCrashLoopBackOff(startedAt, finishedAt time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: 1,
		State:        corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: constants.StateReasonCrashLoopBackOff}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", StartedAt: metav1.NewTime(startedAt), FinishedAt: metav1.NewTime(finishedAt),
		}},
	}
}

// readyAgain marks the pod Ready: its restarted runner is serving.
func readyAgain(pod *corev1.Pod) *corev1.Pod {
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	for i := range pod.Status.ContainerStatuses {
		pod.Status.ContainerStatuses[i].Ready = true
	}
	return pod
}

// notReady marks the pod as not serving yet.
func notReady(pod *corev1.Pod) *corev1.Pod {
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	return pod
}

// Pod state and restart times identify failures on the canary revision.

// soakedLadder is the ladder the stories walk: one Instance soaks under a
// tenth of the traffic, then the rest follows.
func soakedLadder(soak time.Duration) []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: soak}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// engineCrash is the observation the dispatcher hands the step machine when
// the canary pod of Instance 7 is in a crash loop after it served.
func engineCrash() *CanaryCrash {
	return &CanaryCrash{Component: v1beta1.EngineComponent, PodName: "svc-engine-7-default-0", Detail: "Error (exit 1)"}
}

// weightOn is the percent the Component's traffic names for a revision hash;
// a revision with no target reads zero.
func weightOn(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, hash string) int32 {
	for _, target := range isvc.Status.Components[comp].Traffic {
		if query.RevisionFromName(target.RevisionName).Hash() == hash {
			return target.Percent
		}
	}
	return 0
}

// expectParkedOnCrash asserts the unit stopped where it stood: Failed with
// the crash loop named, at step, with no traffic on the canary revision
// and the crash named in an event.
func expectParkedOnCrash(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs, rec *record.FakeRecorder, step int32) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, in.Component)
	if got := rollout.StateOf(cs, phaseOf(isvc), len(isvc.Spec.Rollout.Groups[0].Canary.Steps)); got != rollout.CanaryStateFailed {
		t.Fatalf("a canary that keeps dying after serving must read Failed, got state %q phase %q status %+v", got, phaseOf(isvc), cs)
	}
	if cs.CurrentStep != step {
		t.Fatalf("the stop must hold the step where the canary broke: step %d, want %d", cs.CurrentStep, step)
	}
	if cs.Failed == nil || cs.Failed.Reason != v1beta1.CanaryFailureCrashLoop {
		t.Fatalf("the stop must name the crash loop, got %+v", cs.Failed)
	}
	if w := weightOn(isvc, in.Component, in.CanaryRevisionHash); w != 0 {
		t.Fatalf("no traffic may name the broken revision at the park, got %d%% (%+v)", w, isvc.Status.Components[in.Component].Traffic)
	}
	if cs.ObservedTrafficWeight != 0 {
		t.Fatalf("the recorded canary weight must read zero at the park, got %d", cs.ObservedTrafficWeight)
	}
	expectTrafficServes(t, isvc, in.Component, in.PerRevisionPods)
	select {
	case ev := <-rec.Events:
		if !strings.Contains(ev, in.Crash.PodName) || !strings.Contains(ev, EventReasonCanaryPodCrashed) {
			t.Fatalf("the park must name the pod that died, got event %q", ev)
		}
	default:
		t.Fatalf("the park must be announced with an event naming the pod")
	}
}

// deletedCanaryPodReading is what the dispatcher hands the step machine while
// the canary pod of Instance 1 is being deleted by hand: the kubelet stopped
// its runner with the term signal and the pod is still on its way out.
func deletedCanaryPodReading(isvc *v1beta1.InferenceService, now time.Time) *CanaryCrash {
	ready := now.Add(-10 * time.Minute)
	observed := observedCanaryRevisions{targetHash: "new", fromIR: true, statusFresh: true,
		rows: []v1beta1.OMENativeInstanceStatus{instanceRow(1, v1beta1.OMENativeInstanceReady, "svc-engine-new", &ready, 1)}}
	pods := []*corev1.Pod{deleting(stoppedPod("new", 1, 1, 143, "Error", now.Add(-time.Second), corev1.PodRunning))}
	return crashedCanaryPod(v1beta1.EngineComponent, observed, pods, crashAnchor(isvc, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), now))
}

// crashPod is a Ready pod of hash on Instance index whose runner carries the
// given container status; incarnation labels the pod set it belongs to.
func crashPod(hash string, index int, incarnation int64, status corev1.ContainerStatus) *corev1.Pod {
	pod := canaryPod("default", "svc", "engine", hash, fmt.Sprintf("svc-engine-%d", index))
	pod.Labels[query.LabelInstanceIncarnation] = strconv.FormatInt(incarnation, 10)
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{status}
	return pod
}

// runnerDied is the runner's status after the kubelet restarted it: the run
// that died finished at finishedAt, the next one is running.
func runnerDied(finishedAt time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: 1,
		State:        corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(finishedAt.Add(2 * time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 1, Reason: "Error", FinishedAt: metav1.NewTime(finishedAt),
		}},
	}
}

// runnerDeadAgain is the runner's status when the run its first restart
// began has died too and the kubelet has not restarted it yet.
func runnerDeadAgain(first time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:         constants.MainContainerName,
		RestartCount: 1,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{
			ExitCode: 137, Reason: "OOMKilled", StartedAt: metav1.NewTime(first.Add(2 * time.Second)), FinishedAt: metav1.NewTime(first.Add(30 * time.Second)),
		}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 1, Reason: "Error", FinishedAt: metav1.NewTime(first)}},
	}
}

// runnerStillDead is the runner's status between its death and the restart.
func runnerStillDead(finishedAt time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 137, Reason: "OOMKilled", FinishedAt: metav1.NewTime(finishedAt)}},
	}
}

func runnerRunningSince(startedAt time.Time) corev1.ContainerStatus {
	return corev1.ContainerStatus{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(startedAt)}},
	}
}

func instanceRow(index int32, phase v1beta1.OMENativeInstancePhase, revision string, readySince *time.Time, incarnation int64) v1beta1.OMENativeInstanceStatus {
	row := v1beta1.OMENativeInstanceStatus{Index: index, Phase: phase, RunningRevision: revision, Incarnation: incarnation}
	if readySince != nil {
		row.ReadySince = &metav1.Time{Time: *readySince}
	}
	return row
}

// repairOperation is the Restart operation a repair in flight carries on
// its row; a Restarting row without one is the status publication's
// reading of a settled row whose pod set serves nothing.
func repairOperation(index int32) *v1beta1.InstanceOperation {
	return &v1beta1.InstanceOperation{ID: fmt.Sprintf("restart-%d", index), Type: v1beta1.InstanceOperationRestart, Step: "Drain"}
}

// stoppedPod is a pod of hash on Instance index whose runner stopped with
// exitCode at finishedAt and was not restarted; phase is what the kubelet
// reports for the pod.
func stoppedPod(hash string, index int, incarnation int64, exitCode int32, reason string, finishedAt time.Time, phase corev1.PodPhase) *corev1.Pod {
	pod := crashPod(hash, index, incarnation, corev1.ContainerStatus{
		Name:  constants.MainContainerName,
		State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: exitCode, Reason: reason, FinishedAt: metav1.NewTime(finishedAt)}},
	})
	pod.Status.Phase = phase
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}
	return pod
}

func deleting(pod *corev1.Pod) *corev1.Pod {
	now := metav1.Now()
	pod.DeletionTimestamp = &now
	return pod
}

// The final step requires ready capacity before releasing the stable instance.

// promoteToFinalStep applies the operator's promote the way the controller
// does: the pass advances and records it, and the annotation is removed
// after the flush.
func promoteToFinalStep(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs) {
	t.Helper()
	annotate(isvc, constants.RolloutPromoteAnnotation, in.CanaryRevisionHash)
	res := mustReconcile(t, isvc, in)
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if !res.Stepped || cs.CurrentStep != 1 || len(res.Consume) != 1 || res.Consume[0] != constants.RolloutPromoteAnnotation {
		t.Fatalf("the promote must advance to the final step and be handed back, got res=%+v status=%+v", res, cs)
	}
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
}

// expectUnitState asserts the unit's state on the canary grid.
func expectUnitState(t *testing.T, isvc *v1beta1.InferenceService, steps int, want rollout.CanaryState, when string) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if got := rollout.StateOf(cs, phaseOf(isvc), steps); got != want {
		t.Fatalf("%s: state %q, want %q (phase %q, status %+v)", when, got, want, phaseOf(isvc), cs)
	}
}

// A rollback can return every instance while the final step is still running.

// fourStepManual is the ladder of the story: three manual gates, then an
// ungated final step at full traffic, with no scale-down delay.
func fourStepManual() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// The final step moves traffic before releasing the last stable instance.

// expectSoleTarget asserts one Component's traffic rests entirely on one
// revision.
func expectSoleTarget(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, hash string) {
	t.Helper()
	want := coordination.PerRevisionServiceName(isvc.Name, comp, hash)
	tr := isvc.Status.Components[comp].Traffic
	if len(tr) != 1 || tr[0].RevisionName != want || tr[0].Percent != 100 {
		t.Fatalf("%s traffic must rest on %s alone, got %+v", comp, hash, tr)
	}
}

// expectReleased asserts the pass that releases the held floor, or any pass
// while the released instance is still rolling: the done sentinel is set, the
// projected partition is 0, the unit stays Promoting rather than Stable, and
// the pass asks to come back, since the roll it waits on moves no annotation
// and no step.
func expectReleased(t *testing.T, isvc *v1beta1.InferenceService, res *Result, steps int) {
	t.Helper()
	cs := isvc.Status.Canary
	if cs == nil || int(cs.CurrentStep) != steps {
		t.Fatalf("the release must set the done sentinel, got %+v", cs)
	}
	if !res.Active || res.Complete || res.Partition != 0 {
		t.Fatalf("the release must stay active at partition 0 without completing, got %+v", res)
	}
	if res.RequeueAfter == 0 && !res.Requeue {
		t.Fatalf("the release must ask to come back for the roll it started, got %+v", res)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhasePromoting {
		t.Fatalf("a unit with an instance still on the stable revision is not Stable, got %q", phaseOf(isvc))
	}
	if cs.StableRevisionHash == "" {
		t.Fatal("the pre-canary identity is kept until nothing runs it")
	}
	ext := &v1beta1.ComponentExtensionSpec{MinReplicas: intPtr(4)}
	if p := StepPartition(isvc, rollout.Policies{}, v1beta1.EngineComponent, DesiredReplicas(nil, ext)); p == nil || *p != 0 {
		t.Fatalf("the done sentinel must project partition 0, got %v", fmtPartition(p))
	}
}

// expectStableAfterRoll asserts the one pass that completes the cutover: the
// unit reads Stable, the pass is the Complete edge and the pre-canary
// identity is dropped.
func expectStableAfterRoll(t *testing.T, isvc *v1beta1.InferenceService, res *Result) {
	t.Helper()
	if !res.Active || !res.Complete || res.Partition != 0 {
		t.Fatalf("every instance on the canary revision must complete the cutover, got %+v", res)
	}
	if phaseOf(isvc) != v1beta1.RolloutPhaseStable {
		t.Fatalf("a unit entirely on the canary revision reads Stable, got %q", phaseOf(isvc))
	}
	if isvc.Status.Canary.StableRevisionHash != "" {
		t.Fatalf("completion drops the pre-canary identity, got %q", isvc.Status.Canary.StableRevisionHash)
	}
}

func intPtr(v int) *int { return &v }

// fmtPartition renders a projected partition for a failure message.
func fmtPartition(p *int32) string {
	if p == nil {
		return "<nil>"
	}
	return strconv.Itoa(int(*p))
}

// A pass checks the current service record before writing a rollback target.

// scriptedSampler answers the metric gate for one step with one outcome,
// dated when it was scripted, the way the production sampler serves the
// latest result of a query: a read for another step, or one whose last
// consumed sample is at least as new, has no fresh sample.
type scriptedSampler struct {
	step    int32
	outcome analysis.Outcome
	at      time.Time
}

func (s *scriptedSampler) Get(req SampleRequest, since time.Time) (analysis.Result, time.Time, bool) {
	if s == nil || req.Key.Step != s.step || !s.at.After(since) {
		return analysis.Result{}, time.Time{}, false
	}
	res := analysis.Result{Outcome: s.outcome}
	if req.Analysis != nil {
		for _, m := range req.Analysis.Metrics {
			res.Metrics = append(res.Metrics, analysis.MetricResult{Name: m.Name, Threshold: m.Threshold, Operator: m.Operator, Passed: s.outcome == analysis.Pass})
		}
	}
	return res, s.at, true
}

// sample scripts the gate's next answer for a step, dated at the sim's clock
// moved forward by d.
func (s *passSim) sample(step int32, outcome analysis.Outcome, d time.Duration) {
	s.now = s.now.Add(d)
	s.sampler = &scriptedSampler{step: step, outcome: outcome, at: s.now}
}

// engineRecord is the persisted canary record of the engine unit.
func (s *passSim) engineRecord(at string) *v1beta1.CanaryStatus {
	s.t.Helper()
	cs := rollout.CanaryStatusFor(&s.persisted().Status, v1beta1.EngineComponent)
	if cs == nil {
		s.t.Fatalf("%s: the engine unit carries no canary record", at)
	}
	return cs
}

// expectEngineRevert checks the persisted unit rolling back with its
// rejection recorded and the engine replica pointed at its stable revision.
func (s *passSim) expectEngineRevert(at string) {
	s.t.Helper()
	cs := s.engineRecord(at)
	phase := s.persisted().Status.Components[v1beta1.EngineComponent].RolloutPhase
	if cs.RolledBackRevisionHash != simEngineCanary || phase != v1beta1.RolloutPhaseRollingBack {
		s.t.Fatalf("%s: the unit must hold RollingBack with its rejection recorded, got rolledBack=%q phase=%q", at, cs.RolledBackRevisionHash, phase)
	}
	if !s.pinnedAtStable(v1beta1.EngineComponent, simEngineStable) {
		s.t.Fatalf("%s: the engine replica must stay pointed at its stable revision, got %v", at, s.replica(v1beta1.EngineComponent).Spec.Pacing)
	}
}

// expectNoEngineRevert checks the persisted unit free of a rejection and
// the engine replica pointed at nothing.
func (s *passSim) expectNoEngineRevert(at string, step int32) {
	s.t.Helper()
	cs := s.engineRecord(at)
	phase := s.persisted().Status.Components[v1beta1.EngineComponent].RolloutPhase
	if cs.RolledBackRevisionHash != "" || phase == v1beta1.RolloutPhaseRollingBack || cs.CurrentStep != step {
		s.t.Fatalf("%s: the unit must stand at step %d with no rejection, got step=%d rolledBack=%q phase=%q", at, step, cs.CurrentStep, cs.RolledBackRevisionHash, phase)
	}
	if p := s.replica(v1beta1.EngineComponent).Spec.Pacing; p != nil && p.RollbackToRevision != nil {
		s.t.Fatalf("%s: the engine replica must be pointed at no revert target, got %q", at, *p.RollbackToRevision)
	}
}

// A start waiting for capacity keeps the rollout at its current step.

func eventsWithReason(events []string, reason string) []string {
	var matches []string
	for _, event := range events {
		if strings.Contains(event, " "+reason+" ") {
			matches = append(matches, event)
		}
	}
	return matches
}

// A group reads its replicas and pods before publishing rollout progress.

// syncInstanceRows publishes on each Component's replica the per-Instance
// rows the replica controller would publish for the pods the fake client
// holds: one row per Instance index, on the revision of its serving target
// pod (else its first serving pod, else its first pod), its pods counted and
// the ones Ready with the serving gate and not terminating in rotation. A
// row the fixture already holds keeps its phase, anchors and record and
// takes the revision and the counts; an Instance whose pods are all gone
// keeps its row at zero pods. Fixtures that move pods between passes call it
// before the next dispatch. A Component without a replica is left alone.
func syncInstanceRows(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, components ...v1beta1.ComponentType) {
	t.Helper()
	ctx := context.Background()
	for _, comp := range components {
		ir := &v1beta1.InferenceReplica{}
		if err := c.Get(ctx, irprojector.RoleReplicaKey(isvc, comp), ir); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			t.Fatal(err)
		}
		pods := &corev1.PodList{}
		if err := c.List(ctx, pods, client.InNamespace(isvc.Namespace), client.MatchingLabels{
			constants.InferenceServicePodLabelKey: irprojector.RoleReplicaPrefix(isvc, comp),
			constants.OMEComponentLabel:           string(comp),
		}); err != nil {
			t.Fatal(err)
		}
		ir.Status.InstanceStatuses = instanceRowsFromPods(ir, pods.Items)
		// A fake that registers the status subresource takes the rows there;
		// one that does not takes them on the object.
		if err := c.Status().Update(ctx, ir); err != nil {
			if err := c.Update(ctx, ir); err != nil {
				t.Fatal(err)
			}
		}
	}
}

// instanceRowsFromPods is the replica's rows for its pods: the fixture's own
// rows refreshed from the pods at their index, then a Ready row for every
// index the fixture has no row for, in index order.
func instanceRowsFromPods(ir *v1beta1.InferenceReplica, pods []corev1.Pod) []v1beta1.OMENativeInstanceStatus {
	target := query.RevisionFromName(ir.Status.UpdateRevision).Hash()
	byIndex := map[int32][]*corev1.Pod{}
	for i := range pods {
		pod := &pods[i]
		index, ok := query.InstanceIdxFromLabels(pod)
		if !ok {
			continue
		}
		byIndex[index] = append(byIndex[index], pod)
	}
	seen := map[int32]bool{}
	rows := make([]v1beta1.OMENativeInstanceStatus, 0, len(ir.Status.InstanceStatuses)+len(byIndex))
	for _, row := range ir.Status.InstanceStatuses {
		seen[row.Index] = true
		if group := byIndex[row.Index]; len(group) > 0 {
			row.RunningRevision = ir.Name + "-" + instanceRevision(group, target)
		}
		row.PodCount, row.ServingPodCount = countInstancePods(byIndex[row.Index])
		row.AvailablePodCount = row.ServingPodCount
		rows = append(rows, row)
	}
	for index, group := range byIndex {
		if seen[index] {
			continue
		}
		total, serving := countInstancePods(group)
		rows = append(rows, v1beta1.OMENativeInstanceStatus{
			Index:             index,
			Phase:             v1beta1.OMENativeInstanceReady,
			RunningRevision:   ir.Name + "-" + instanceRevision(group, target),
			PodCount:          total,
			ServingPodCount:   serving,
			AvailablePodCount: serving,
		})
	}
	slices.SortFunc(rows, func(a, b v1beta1.OMENativeInstanceStatus) int { return int(a.Index - b.Index) })
	return rows
}

// instanceRevision is the revision hash an Instance's pods run: its serving
// pod on the target revision, else its first serving pod, else its first
// pod, by name.
func instanceRevision(group []*corev1.Pod, target string) string {
	slices.SortFunc(group, func(a, b *corev1.Pod) int { return strings.Compare(a.Name, b.Name) })
	revision, serving := "", ""
	for _, pod := range group {
		hash := pod.Labels[query.LabelRevisionHash]
		if revision == "" {
			revision = hash
		}
		if !coordination.PodReadyAndServing(pod) {
			continue
		}
		if serving == "" || hash == target {
			serving = hash
		}
	}
	if serving != "" {
		return serving
	}
	return revision
}

// countInstancePods counts an Instance's pods and the ones in rotation.
func countInstancePods(pods []*corev1.Pod) (total, serving int32) {
	for _, pod := range pods {
		total++
		if coordination.PodReadyAndServing(pod) {
			serving++
		}
	}
	return total, serving
}

// ir builds an InferenceReplica whose UpdateRevision names the per-Component
// canary target observed by Dispatch.
func ir(ns, isvc string, comp v1beta1.ComponentType, hash string) *v1beta1.InferenceReplica {
	name := isvc + "-" + string(comp)
	r := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{
		Namespace: ns, Name: name, UID: canaryIRUID(name),
	}}
	r.Spec.Component = comp
	r.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	r.Status.UpdateRevision = isvc + "-" + string(comp) + "-" + hash
	return r
}

// canaryRunnerPorts mirrors what the controller threads in: the merged
// effective serving ports of every Component a canary group may touch. The
// per-revision routing Service publishes the `http` one.
func canaryRunnerPorts() map[v1beta1.ComponentType][]corev1.ContainerPort {
	ports := []corev1.ContainerPort{{Name: "http", ContainerPort: 8000, Protocol: corev1.ProtocolTCP}}
	return map[v1beta1.ComponentType][]corev1.ContainerPort{
		v1beta1.EngineComponent:  ports,
		v1beta1.DecoderComponent: ports,
		v1beta1.RouterComponent:  ports,
	}
}

func canaryScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	s := runtime.NewScheme()
	if err := corev1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := appsv1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	if err := v1beta1.AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	return s
}

// canaryIRUID is the UID a fixture InferenceReplica carries, so a revision can
// name that replica as its controller.
func canaryIRUID(name string) types.UID {
	return types.UID(name + "-uid")
}

// canaryControllerRevision builds a ControllerRevision carrying the OMENative
// revision label set the rollback-target lookup selects on, named like a real
// per-(ISVC, Component) CR (`<isvc>-<component>-<hash>`) with a monotonic
// .Revision and controlled by the Component's replica. Seeded directly into
// the fake client so the rollback signal has revision history to resolve the
// stable target from.
func canaryControllerRevision(ns, isvc, comp, hash string, rev int64) *appsv1.ControllerRevision {
	replica := &metav1.ObjectMeta{Name: isvc + "-" + comp, UID: canaryIRUID(isvc + "-" + comp)}
	return &appsv1.ControllerRevision{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns,
			Name:      isvc + "-" + comp + "-" + hash,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc,
				constants.OMEComponentLabel:           comp,
				query.LabelManagedBy:                  query.ManagedByOMENative,
			},
			OwnerReferences: []metav1.OwnerReference{
				*metav1.NewControllerRef(replica, v1beta1.SchemeGroupVersion.WithKind("InferenceReplica")),
			},
		},
		Revision: rev,
	}
}

// canaryPod builds a Running + Ready (serving) OMENative pod. The canary capacity
// gate counts only READY pods, so fixtures that represent live capacity must be
// Ready — a pod that merely exists does not satisfy the gate.
func canaryPod(ns, isvc, comp, hash, name string) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: ns, Name: name,
			Labels: map[string]string{
				constants.InferenceServicePodLabelKey: isvc,
				constants.OMEComponentLabel:           comp,
				query.LabelManagedBy:                  query.ManagedByOMENative,
				query.LabelRevisionHash:               hash,
			},
		},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	pod.Labels[query.LabelRunner] = string(v1beta1.RunnerNameDefault)
	pod.Labels[query.LabelPodOrdinal] = "0"
	if split := strings.LastIndexByte(name, '-'); split >= 0 {
		if _, err := strconv.Atoi(name[split+1:]); err == nil {
			pod.Labels[query.LabelInstanceIdx] = name[split+1:]
		}
	}
	return pod
}

func canaryRunnerPod(ns, isvc, comp, hash, name string, runner v1beta1.RunnerName, ordinal string) *corev1.Pod {
	pod := canaryPod(ns, isvc, comp, hash, name)
	pod.Labels[query.LabelRunner] = string(runner)
	if ordinal != "" {
		pod.Labels[query.LabelPodOrdinal] = ordinal
	}
	return pod
}

// annotateStored sets an operator annotation the way an operator does: on the
// stored object, and on the copy the pass reads.
func annotateStored(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, key, value string) {
	t.Helper()
	annotate(isvc, key, value)
	patch := []byte(fmt.Sprintf(`{"metadata":{"annotations":{%q:%q}}}`, key, value))
	if err := c.Patch(context.Background(), isvc.DeepCopy(), client.RawPatch(types.MergePatchType, patch)); err != nil {
		t.Fatal(err)
	}
}

// reopenRun models the run layer superseding the active run with a fresh one
// toward new pinned targets, over the same pinned plan.
func reopenRun(isvc *v1beta1.InferenceService, targets ...v1beta1.RolloutRunTarget) {
	closed := isvc.Status.Rollout.ActiveRun
	isvc.Status.Rollout.ActiveRun = &v1beta1.RolloutRun{
		RunID:           closed.RunID + "-next",
		OpenedAt:        metav1.Now(),
		PinnedAt:        metav1.Now(),
		TargetRevisions: targets,
		Plan:            closed.Plan,
	}
}

// updateIR applies one mutation to the stored InferenceReplica.
func updateIR(t *testing.T, c client.Client, key types.NamespacedName, mutate func(*v1beta1.InferenceReplica)) {
	t.Helper()
	got := &v1beta1.InferenceReplica{}
	if err := c.Get(context.Background(), key, got); err != nil {
		t.Fatal(err)
	}
	mutate(got)
	if err := c.Update(context.Background(), got); err != nil {
		t.Fatal(err)
	}
}

// Each canary group advances its own members.

// unitGroup is one canary group over one unit with the manual two-step plan.
func unitGroup(members ...v1beta1.ComponentType) v1beta1.RolloutGroup {
	return v1beta1.RolloutGroup{Components: members, Canary: &v1beta1.GroupCanary{Steps: twoStep()}}
}

// Traffic follows the revision that still has serving pods.

// setServing marks one instance's pod of a Component as serving or not.
func (f *pdCanary) setServing(comp, index string, serving bool) {
	f.t.Helper()
	pod := &corev1.Pod{}
	if err := f.c.Get(context.Background(), types.NamespacedName{Namespace: f.ns, Name: f.name + "-" + comp + "-" + index}, pod); err != nil {
		f.t.Fatal(err)
	}
	if serving {
		readyAgain(pod)
	} else {
		notReady(pod)
	}
	if err := f.c.Status().Update(context.Background(), pod); err != nil {
		f.t.Fatal(err)
	}
}

// A force request identifies the rollout and step it applies to.

const forceLimit = 6 * time.Hour

func requestForce(isvc *v1beta1.InferenceService, runID string) {
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[constants.RolloutForceModeAnnotation] = constants.RolloutForceModeDisruptive
	isvc.Annotations[constants.RolloutForceRunAnnotation] = runID
	isvc.Annotations[constants.RolloutForceReasonAnnotation] = "version 1 fails every request"
}

func drain(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

// An inline canary and a referenced canary make the same rollout decisions.

// executorForm is one declaration of the same canary.
type executorForm struct {
	name   string
	isvc   *v1beta1.InferenceService
	policy *v1beta1.RolloutPolicy
}

func executorForms() []executorForm {
	inline := canaryISVC(twoStep(), nil)
	inline.Namespace = "ns"
	policy := &v1beta1.RolloutPolicy{
		ObjectMeta: metav1.ObjectMeta{Name: "canary-policy", Namespace: "ns"},
		Spec:       v1beta1.RolloutPolicySpec{Canary: &v1beta1.GroupCanary{Steps: twoStep()}},
	}
	referenced := inline.DeepCopy()
	referenced.Spec.Rollout.Groups[0].Canary = nil
	referenced.Spec.Rollout.Groups[0].PolicyRef = &v1beta1.RolloutPolicyRef{Name: policy.Name, Progression: v1beta1.RolloutProgressionCanary}
	return []executorForm{{name: "inline", isvc: inline}, {name: "referenced", isvc: referenced, policy: policy}}
}

// recordComposedRun records the form's resolved group as the active run, the way
// the run layer does: a referenced body is composed onto the group first.
func recordComposedRun(t *testing.T, f executorForm, targets ...v1beta1.RolloutRunTarget) *v1beta1.RolloutGroup {
	t.Helper()
	var spec *v1beta1.RolloutPolicySpec
	source := v1beta1.RolloutPlanSourceInline
	if f.policy != nil {
		spec = &f.policy.Spec
		source = v1beta1.RolloutPlanSourcePolicy
	}
	composed, err := rolloutpolicy.ComposeGroup(&f.isvc.Spec.Rollout.Groups[0], spec)
	if err != nil {
		t.Fatal(err)
	}
	f.isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:           "run-1",
		OpenedAt:        metav1.Time{Time: time.Unix(900, 0)},
		TargetRevisions: targets,
		Plan:            v1beta1.RolloutRunPlan{Groups: []v1beta1.RolloutRunGroup{{Source: source, Group: composed}}},
	}}
	return &f.isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group
}

func servingFirstSplit() *v1beta1.CanaryStatus {
	return &v1beta1.CanaryStatus{TargetID: "t1", CanaryRevisionHash: "new", StableRevisionHash: "old", ObservedTrafficWeight: 50}
}

// executorPhases shape a form into one phase of a run's life and set the
// inputs the controller would derive there.
var executorPhases = []struct {
	name  string
	apply func(t *testing.T, f executorForm, in *ReconcileInputs)
}{
	// A canary serving its first split with no run recorded: the state a lost
	// run leaves behind.
	{"no run", func(t *testing.T, f executorForm, in *ReconcileInputs) {
		rollout.SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, servingFirstSplit())
		setPhase(f.isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePaused)
		in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
		in.RunActive = false
	}},
	{"open run", func(t *testing.T, f executorForm, in *ReconcileInputs) {
		rollout.SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, servingFirstSplit())
		setPhase(f.isvc, v1beta1.EngineComponent, v1beta1.RolloutPhasePaused)
		g := recordComposedRun(t, f, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"})
		in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
		in.RunActive = true
		in.TargetID = activeCanaryTargetID(f.isvc, g)
	}},
	// The rollback completed and closed its run; the replica runs the stable
	// revision and keeps reporting the spec's revision, the rejected one, as
	// its target while the hold stands.
	{"closed after rollback", func(t *testing.T, f executorForm, in *ReconcileInputs) {
		cs := servingFirstSplit()
		cs.ObservedTrafficWeight = 0
		cs.RolledBackRevisionHash = "new"
		rollout.SetCanaryStatusFor(&f.isvc.Status, v1beta1.EngineComponent, cs)
		setPhase(f.isvc, v1beta1.EngineComponent, v1beta1.RolloutPhaseRolledBack)
		f.isvc.Status.Rollout = &v1beta1.RolloutStatus{LastRun: &v1beta1.RolloutRunRecord{
			Outcome: v1beta1.RolloutRunRolledBack,
			TargetRevisions: []v1beta1.RolloutRunTarget{
				{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
			},
		}}
		in.PerRevisionPods = map[string]int32{"old": 4}
		in.RunActive = false
		in.CanaryRevisionHash = "new"
	}},
}

// Each member publishes traffic weights for its own revisions.

const (
	pdStableProtocol = "pair-v1"
	pdCanaryProtocol = "pair-v2"
)

// trafficWant is one expected target: its share, its pairing protocol and
// whether it is flagged as the incoming revision.
type trafficWant struct {
	percent  int32
	protocol string
	latest   bool
}

// expectTargets checks one Component's targets, keyed by revision hash.
func expectTargets(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, want map[string]trafficWant) {
	t.Helper()
	got := isvc.Status.Components[comp].Traffic
	if len(got) != len(want) {
		t.Fatalf("%s traffic = %+v, want targets on %v", comp, got, want)
	}
	for _, target := range got {
		hash := query.RevisionFromName(target.RevisionName).Hash()
		w, ok := want[hash]
		if !ok {
			t.Fatalf("%s publishes a target on %q, want only %v: %+v", comp, hash, want, got)
		}
		if target.Percent != w.percent || target.PairingProtocol != w.protocol || target.LatestRevision != w.latest {
			t.Fatalf("%s target %s = %d%% protocol %q latest %v, want %d%% protocol %q latest %v",
				comp, hash, target.Percent, target.PairingProtocol, target.LatestRevision, w.percent, w.protocol, w.latest)
		}
	}
}

// pairedRevision is a ControllerRevision minted under a pairing protocol.
func pairedRevision(ns, isvc, comp, hash string, rev int64, protocol string) *appsv1.ControllerRevision {
	cr := canaryControllerRevision(ns, isvc, comp, hash, rev)
	cr.Annotations = map[string]string{query.LabelPairingProtocol: protocol}
	return cr
}

// pdCanary is an [engine, decoder] canary group, engine primary, two
// replicas per Component, on the first step of the manual two-step ladder:
// one ready pod per revision per Component, the run pinned toward engnew/decnew
// over the stable engold/decold, every revision minted under a pairing protocol.
// An unbumped decoder keeps decold as both its target and its stable revision.
type pdCanary struct {
	t    *testing.T
	ns   string
	name string
	isvc *v1beta1.InferenceService
	c    client.Client
	deps DispatchDeps
}

func newPDCanary(t *testing.T, name string, decoderBumped bool) *pdCanary {
	t.Helper()
	ns := "default"
	n2 := 2
	isvc := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name}}
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n2}}
	isvc.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
		Components: []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent},
		Canary:     &v1beta1.GroupCanary{Steps: twoStep()},
	}}}
	decoderTarget := "decnew"
	if !decoderBumped {
		decoderTarget = "decold"
	}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.TargetRevisions = []v1beta1.RolloutRunTarget{
		{Component: v1beta1.EngineComponent, Revision: "engnew", StableRevision: "engold"},
		{Component: v1beta1.DecoderComponent, Revision: decoderTarget, StableRevision: "decold"},
	}
	engineIR := ir(ns, name, v1beta1.EngineComponent, "engnew")
	engineIR.Status.CurrentRevision = name + "-engine-engold"
	decoderIR := ir(ns, name, v1beta1.DecoderComponent, decoderTarget)
	decoderIR.Status.CurrentRevision = name + "-decoder-decold"
	objs := []runtime.Object{isvc, engineIR, decoderIR,
		canaryPod(ns, name, "engine", "engold", name+"-engine-0"),
		canaryPod(ns, name, "engine", "engnew", name+"-engine-1"),
		canaryPod(ns, name, "decoder", "decold", name+"-decoder-0"),
		canaryPod(ns, name, "decoder", decoderTarget, name+"-decoder-1"),
		pairedRevision(ns, name, "engine", "engold", 1, pdStableProtocol),
		pairedRevision(ns, name, "engine", "engnew", 2, pdCanaryProtocol),
		pairedRevision(ns, name, "decoder", "decold", 1, pdStableProtocol),
	}
	if decoderBumped {
		objs = append(objs, pairedRevision(ns, name, "decoder", "decnew", 2, pdCanaryProtocol))
	}
	c := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithRuntimeObjects(objs...).Build()
	return &pdCanary{t: t, ns: ns, name: name, isvc: isvc, c: c, deps: DispatchDeps{
		Client: c, Reader: c, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{}),
	}}
}

func (f *pdCanary) dispatch(pass string) {
	f.t.Helper()
	syncInstanceRows(f.t, f.c, f.isvc, v1beta1.EngineComponent, v1beta1.DecoderComponent)
	if _, err := Dispatch(context.Background(), f.deps); err != nil {
		f.t.Fatalf("Dispatch (%s): %v", pass, err)
	}
}

// movePod re-creates one instance's pod on another revision.
func (f *pdCanary) movePod(comp, from, to string, index string) {
	f.t.Helper()
	ctx := context.Background()
	name := f.name + "-" + comp + "-" + index
	if err := f.c.Delete(ctx, canaryPod(f.ns, f.name, comp, from, name)); err != nil {
		f.t.Fatal(err)
	}
	if err := f.c.Create(ctx, canaryPod(f.ns, f.name, comp, to, name)); err != nil {
		f.t.Fatal(err)
	}
}

// retarget republishes one Component's IR target revision.
func (f *pdCanary) retarget(comp v1beta1.ComponentType, hash string) {
	f.t.Helper()
	key := types.NamespacedName{Namespace: f.ns, Name: f.name + "-" + string(comp)}
	updateIR(f.t, f.c, key, func(ir *v1beta1.InferenceReplica) {
		ir.Status.UpdateRevision = f.name + "-" + string(comp) + "-" + hash
	})
}

func (f *pdCanary) phase() v1beta1.RolloutPhase {
	return f.isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase
}

func (f *pdCanary) expectTraffic(comp v1beta1.ComponentType, want map[string]trafficWant) {
	f.t.Helper()
	expectTargets(f.t, f.isvc, comp, want)
}

// pdInputs drives the executor alone over a two-member unit: the engine
// primary's inputs and the decoder's revision pair.
func pdInputs(pods map[string]int32, decoder MemberRevisions) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	in := baseInputs(isvc, pods)
	in.CanaryPairingProtocol, in.StablePairingProtocol = pdCanaryProtocol, pdStableProtocol
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: decoder}
	return isvc, in
}

func bumpedDecoder() MemberRevisions {
	return MemberRevisions{
		CanaryRevisionHash: "decnew", StableRevisionHash: "decold",
		CanaryPairingProtocol: pdCanaryProtocol, StablePairingProtocol: pdStableProtocol,
	}
}

// The canary record determines how an externally written failure phase is handled.

// quarterThenAll is the step list of the 4:4 shape: a quarter of the
// capacity at 10 percent of the traffic under a manual gate, then everything.
func quarterThenAll() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("25%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// decoderOfServes is decoderServes for a decoder scaled to desired.
func decoderOfServes(in *ReconcileInputs, desired, canary, stable int32, met bool) {
	decoderServes(in, canary, stable, met)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = desired
	in.Secondaries[v1beta1.DecoderComponent] = m
}

// pdUnitOf is pdUnit with both members scaled to the counts given under a
// ten-minute drain window, before its first pass: the engine's pods as
// given, decoderCanary decoder Instances serving the canary revision beside
// the rest on the stable one, and the decoder's step met. The run's target
// id is the one the bind computes from the members' targets, so a record
// read after the run closed still names the targets the members observe.
func pdUnitOf(steps []v1beta1.RolloutGroupStep, engines, decoders int32, enginePods map[string]int32, decoderCanary int32) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	isvc, in := pdUnit(steps, i32(600), enginePods)
	in.TargetID = activeCanaryTargetID(isvc, &isvc.Spec.Rollout.Groups[0])
	in.DesiredReplicas = engines
	decoderOfServes(&in, decoders, decoderCanary, decoders-decoderCanary, true)
	rec := record.NewFakeRecorder(32)
	in.Recorder = rec
	return isvc, in, rec
}

// expectAllTrafficOn reads one target on the Component: all of it on hash.
func expectAllTrafficOn(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, hash string) {
	t.Helper()
	traffic := isvc.Status.Components[comp].Traffic
	if len(traffic) != 1 || query.RevisionFromName(traffic[0].RevisionName).Hash() != hash || traffic[0].Percent != 100 {
		t.Errorf("%s sends everything to %s, got %+v", comp, hash, traffic)
	}
}

// Prefill and decode instances move through canary steps together.

// pairRules are the operator's prefill/decode settings as the chart renders
// them, at the chart's default tolerance of 5: the ratio rule on and the
// decoder named as the side that moves first inside every batch.
var pairRules = coordination.GroupDefaults{
	RatioTolerancePercent: ptr.To(int32(5)),
	PrefillDecode:         coordination.PrefillDecodeRules{KeepRatio: true, FirstSide: v1beta1.DecoderComponent},
}

// memberReplicaReader serves a model's member replicas to the coordination
// gate from the model's state, the way the replica controller's live
// reader does: every start of the pass so far is written on its row before
// the next start is asked about. The gate reads nothing else for a canary
// unit. replica builds member i's replica from the state as it stands.
type memberReplicaReader struct {
	namespace, service string
	comps              []v1beta1.ComponentType
	replica            func(i int) *v1beta1.InferenceReplica
}

func (r memberReplicaReader) Get(_ context.Context, key client.ObjectKey, obj client.Object, _ ...client.GetOption) error {
	ir, ok := obj.(*v1beta1.InferenceReplica)
	if !ok || key.Namespace != r.namespace {
		return apierrors.NewNotFound(v1beta1.Resource("inferencereplicas"), key.Name)
	}
	for i, comp := range r.comps {
		if key.Name == irprojector.InferenceReplicaName(r.service, comp) {
			*ir = *r.replica(i)
			return nil
		}
	}
	return apierrors.NewNotFound(v1beta1.Resource("inferencereplicas"), key.Name)
}

func (r memberReplicaReader) List(context.Context, client.ObjectList, ...client.ListOption) error {
	return nil
}

// coordinationAdmits asks the coordination update gate about one more start
// of a member from one revision toward a target, with admitted starts of
// the pass already taken under the member's strategy, under the chart's
// prefill/decode settings.
func coordinationAdmits(ctx context.Context, reads client.Reader, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, from string, target *appsv1.ControllerRevision, strategy v1beta1.UpdateStrategyType, admitted int32) bool {
	var inFlightSurge, inFlightUnavail int32
	if strategy == v1beta1.UpdateStrategySurgeThenDrain {
		inFlightSurge = admitted
	} else {
		inFlightUnavail = admitted
	}
	allowed, _, _ := coordination.EvaluateUpdateGate(ctx, reads, isvc, comp, from, target, nil, pairRules, workloadtypes.UpdateStrategyType(strategy), inFlightSurge, inFlightUnavail)
	return allowed
}

// pairUnit is the canary group's record as the pass left it.
type pairUnit struct {
	group  *v1beta1.RolloutGroup
	record *v1beta1.CanaryStatus
	phase  v1beta1.RolloutPhase
	state  rollout.CanaryState
}

// canaryUnitOf reads a service's one canary group as the pass left it: the
// group, its primary's record and phase, and the state they make; nil when
// the service has no canary group.
func canaryUnitOf(isvc *v1beta1.InferenceService) *pairUnit {
	groups := rollout.CanaryGroups(isvc, rollout.Policies{})
	if len(groups) == 0 {
		return nil
	}
	g := groups[0]
	primary := rollout.PrimaryOf(g)
	cs := rollout.CanaryStatusFor(&isvc.Status, primary)
	phase := isvc.Status.Components[primary].RolloutPhase
	return &pairUnit{group: g, record: cs, phase: phase, state: rollout.StateOf(cs, phase, len(g.Canary.Steps))}
}

// A metric result determines whether a step advances, waits or rolls back.

func onInconclusivePtr(v v1beta1.OnInconclusive) *v1beta1.OnInconclusive { return &v }

// countingSample is a fake stepSampler that records how many times it was read
// and returns a fixed outcome as an already-available (ok=true) sample — so a test
// can assert that warm-up, throttle, and promote short-circuit BEFORE any sampling.
type countingSample struct {
	outcome analysis.Outcome
	at      time.Time
	calls   int
}

func (c *countingSample) Get(_ SampleRequest, _ time.Time) (analysis.Result, time.Time, bool) {
	c.calls++
	return analysis.Result{Outcome: c.outcome, Metrics: []analysis.MetricResult{{Name: "err"}}}, c.at, true
}

// A force request can advance a waiting step.

// revisionPercent is the share the primary's traffic targets give hash; a
// revision with no weighted target has none.
func revisionPercent(isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, hash string) int32 {
	for _, target := range isvc.Status.Components[comp].Traffic {
		if query.RevisionFromName(target.RevisionName).Hash() == hash {
			return target.Percent
		}
	}
	return 0
}

// drainEvents returns every event the recorder holds.
func drainEvents(rec *record.FakeRecorder) []string {
	var out []string
	for {
		select {
		case ev := <-rec.Events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

func expectEvent(t *testing.T, rec *record.FakeRecorder, reason string, fragments ...string) {
	t.Helper()
	events := drainEvents(rec)
	for _, ev := range events {
		if !strings.Contains(ev, reason) {
			continue
		}
		for _, f := range fragments {
			if !strings.Contains(ev, f) {
				t.Errorf("%s event %q lacks %q", reason, ev, f)
			}
		}
		return
	}
	t.Fatalf("expected a %s event, got %v", reason, events)
}

func expectNoEvent(t *testing.T, rec *record.FakeRecorder, reason string) {
	t.Helper()
	for _, ev := range drainEvents(rec) {
		if strings.Contains(ev, reason) {
			t.Fatalf("unexpected %s event %q", reason, ev)
		}
	}
}

// A rollback event identifies the member and metric that failed the check.

// wantOneWarningNaming checks that exactly one Warning was recorded and
// that its message carries every given part.
func wantOneWarningNaming(t *testing.T, events []string, parts ...string) {
	t.Helper()
	if len(events) != 1 || !strings.HasPrefix(events[0], "Warning") {
		t.Fatalf("want one Warning, got %v", events)
	}
	for _, p := range parts {
		if !strings.Contains(events[0], p) {
			t.Fatalf("the event must name %q, got %q", p, events[0])
		}
	}
}

// A rejected group restarts only when its own target changes.

// twoUnitISVC is one service with a canary group per unit: the engine's
// ladder and the router's ladder are independent.
func twoUnitISVC() *v1beta1.InferenceService {
	isvc := canaryISVC(twoStep(), nil)
	ordering := v1beta1.RolloutGroupOrderingConcurrent
	isvc.Spec.Rollout.GroupOrdering = &ordering
	isvc.Spec.Rollout.Groups = append(isvc.Spec.Rollout.Groups, v1beta1.RolloutGroup{
		Components: []v1beta1.ComponentType{v1beta1.RouterComponent},
		Canary:     &v1beta1.GroupCanary{Steps: twoStep()},
	})
	return isvc
}

// holdEngineRejected records the engine unit's hold on the revision its
// ladder rejected, bound to the target of the run that presented it.
func holdEngineRejected(isvc *v1beta1.InferenceService, phase v1beta1.RolloutPhase) {
	rollout.SetCanaryStatusFor(&isvc.Status, v1beta1.EngineComponent, &v1beta1.CanaryStatus{
		TargetID:               "engine-new",
		CanaryRevisionHash:     "new",
		StableRevisionHash:     "old",
		RolledBackRevisionHash: "new",
	})
	setPhase(isvc, v1beta1.EngineComponent, phase)
}

// A canary pass applies the current step to the group's service record.

func i32(v int32) *int32 { return &v }

// canaryISVC builds an ISVC whose rollout canaries the single engine Component
// (v2: one RolloutGroup with a canary progression over [engine]). Each step's own
// Pause/Analysis decides its gate (manual = bare pause, timed = pause+duration,
// metric-gated = analysis).
func canaryISVC(steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32) *v1beta1.InferenceService {
	return &v1beta1.InferenceService{
		ObjectMeta: metav1.ObjectMeta{Name: "svc"},
		Spec: v1beta1.InferenceServiceSpec{Rollout: &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{
			Components: []v1beta1.ComponentType{v1beta1.EngineComponent},
			Canary: &v1beta1.GroupCanary{
				Steps:                 steps,
				ScaleDownDelaySeconds: scaleDownDelay,
			},
		}}}},
	}
}

func twoStep() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// pinActiveRun pins the ISVC's current spec.rollout as its active rollout run
// (the state the run layer produces at run open), so Dispatch derives
// RunActive=true and rollout.CanaryGroups reads the pinned plan. A pinned plan
// is inert to later spec edits — re-pin after mutating spec.rollout when the
// edit should take effect.
func pinActiveRun(isvc *v1beta1.InferenceService) *v1beta1.InferenceService {
	if isvc == nil || isvc.Spec.Rollout == nil {
		return isvc
	}
	groups := make([]v1beta1.RolloutRunGroup, 0, len(isvc.Spec.Rollout.Groups))
	for i := range isvc.Spec.Rollout.Groups {
		groups = append(groups, v1beta1.RolloutRunGroup{
			Source: v1beta1.RolloutPlanSourceInline,
			Group:  *isvc.Spec.Rollout.Groups[i].DeepCopy(),
		})
	}
	isvc.Status.Rollout = &v1beta1.RolloutStatus{ActiveRun: &v1beta1.RolloutRun{
		RunID:    "test",
		OpenedAt: metav1.Now(),
		Plan:     v1beta1.RolloutRunPlan{Groups: groups},
	}}
	return isvc
}

func phaseOf(isvc *v1beta1.InferenceService) v1beta1.RolloutPhase {
	return isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase
}

// The cadences the chart configures; the assertions below are written
// against them.
const (
	reconcileRequeue = 10 * time.Second
	failedRequeue    = 5 * time.Minute
)

func baseInputs(isvc *v1beta1.InferenceService, pods map[string]int32) ReconcileInputs {
	return ReconcileInputs{
		Requeue:                reconcileRequeue,
		ParkedRequeue:          failedRequeue,
		ISVC:                   isvc,
		Component:              v1beta1.EngineComponent,
		CanaryRevisionHash:     "new",
		StableRevisionHash:     "old",
		DesiredReplicas:        4,
		PerRevisionPods:        pods,
		SecondaryCapacityReady: true, // single-component tests have no secondaries
		Now:                    time.Unix(1000, 0),
		// A pinned run licenses initialization / re-arm; these tests exercise
		// the step machine, not the run layer.
		RunActive: true,
		// The capacity-gate escalation bound is operator-configured; tests pick
		// the value the assertions are written against.
		DefaultReadyTimeout: 15 * time.Minute,
	}
}

// threeStep is a plan with two manual (bare-pause) steps before the final 100%
// step, so a second manual promotion is required mid-rollout.
func threeStep() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 25, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// flushed models the controller's contract after a pass: the status write
// landed, so the annotations the pass took are removed on the apiserver, and
// the next pass reads the object the informer would hand it.
func flushed(t *testing.T, c client.Client, isvc *v1beta1.InferenceService, res *Result) {
	t.Helper()
	if err := ConsumeAnnotations(context.Background(), c, isvc, res.Consume); err != nil {
		t.Fatal(err)
	}
	stored := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), stored); err != nil {
		t.Fatal(err)
	}
	isvc.Annotations = stored.Annotations
}

func storedAnnotations(t *testing.T, c client.Client, isvc *v1beta1.InferenceService) map[string]string {
	t.Helper()
	stored := &v1beta1.InferenceService{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(isvc), stored); err != nil {
		t.Fatal(err)
	}
	return stored.Annotations
}

// ---------------------------------------------------------------------------
// Idle units. A run is opened for the whole ISVC, so a unit that did NOT
// retarget is still handed a TargetID. It must not arm on that alone.
// ---------------------------------------------------------------------------

// runWithTargets pins the spec as an active run (so the executor resolves a
// group at all) and records exactly the TargetRevisions given.
func runWithTargets(isvc *v1beta1.InferenceService, targets ...v1beta1.RolloutRunTarget) {
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.RunID = "run-1"
	isvc.Status.Rollout.ActiveRun.TargetRevisions = targets
}

// A resume request identifies the rollout to continue.

func eventsFrom(rec *record.FakeRecorder) []string {
	out := []string{}
	for {
		select {
		case e := <-rec.Events:
			out = append(out, e)
		default:
			return out
		}
	}
}

func hasEvent(events []string, reason string) bool {
	for _, e := range events {
		if strings.Contains(e, reason) {
			return true
		}
	}
	return false
}

// A resumed group continues at a step that fits both members.

// pd24FinalStep is the reference shape's last step: 100 percent with no gate.
func pd24FinalStep() v1beta1.RolloutGroupStep {
	return v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}
}

// pd24StoppedAtStepTwo walks the unit to its third step staging short (12
// engines and 4 decoders of the 15 and 5 it stages serve the canary
// revision, the split still 30 to it and 70 to the stable revision), pauses
// the rollout past the ready timeout, ends the pause, and lets a whole ready
// timeout pass after it: the unit is stopped Failed at step 2 with
// CapacityTimeout.
func pd24StoppedAtStepTwo(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pd24Unit(pd24FinalStep(), nil)
	mustReconcile(t, isvc, in) // step 0 serves under its manual gate
	promotePD24(t, isvc, &in, 8, 16, 3, 5, true)
	promotePD24(t, isvc, &in, 12, 12, 4, 4, false)
	evUnpausePastReadyTimeout(isvc, &in)
	mustReconcile(t, isvc, in) // the first pass after the pause
	evReadyTimeout(isvc, &in)
	mustReconcile(t, isvc, in) // a whole ready timeout after the pause
	return isvc, in
}

// fixtureFailedPD24AtStepTwo is the stop at step 2 with the fleet at the
// step's staged count: 15 engines and 5 decoders serve the canary revision,
// more than the first step's 3 and 1.
func fixtureFailedPD24AtStepTwo(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pd24StoppedAtStepTwo(t)
	in.PerRevisionPods = map[string]int32{"new": 15, "old": 9}
	decoderOfEightServes(&in, 5, 3, true)
	return isvc, in
}

// fixtureFailedPD24ShortOfStepTwo is the stop at step 2 with the fleet
// short of the step's staged count: 12 engines and 4 decoders serve the
// canary revision.
func fixtureFailedPD24ShortOfStepTwo(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return pd24StoppedAtStepTwo(t)
}

// fixtureFailedPD24ScaledUp is step 1 stopped on the ready timeout before
// any of its Instances came up (3 engines and 1 decoder on the canary
// revision from step 0), after which the engine was scaled from 24 to 32 and
// its 8 new Instances came up on the canary revision: 11 of 32 engines run
// it, more than step 1 stages for 32 (10) and within step 2's 20.
func fixtureFailedPD24ScaledUp(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pd24Unit(pd24FinalStep(), nil)
	mustReconcile(t, isvc, in) // step 0 serves under its manual gate
	promotePD24(t, isvc, &in, 3, 21, 1, 7, false)
	evReadyTimeout(isvc, &in)
	mustReconcile(t, isvc, in) // nothing came up: the unit stops Failed at step 1
	in.DesiredReplicas = 32
	in.PerRevisionPods = map[string]int32{"new": 11, "old": 21}
	decoderOfEightServes(&in, 1, 7, false)
	return isvc, in
}

// splitOnBothMembers reads the same split on the engine and the decoder:
// weight to the canary revision, the remainder to the stable one.
func splitOnBothMembers(weight int32) func(t *testing.T, isvc *v1beta1.InferenceService) {
	return func(t *testing.T, isvc *v1beta1.InferenceService) {
		t.Helper()
		expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
			"new": {percent: weight, protocol: pdCanaryProtocol, latest: true},
			"old": {percent: 100 - weight, protocol: pdStableProtocol},
		})
		expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
			"decnew": {percent: weight, protocol: pdCanaryProtocol, latest: true},
			"decold": {percent: 100 - weight, protocol: pdStableProtocol},
		})
	}
}

// A new rollout target keeps traffic on serving revisions.

// expectTrafficServes asserts every weighted target of comp names a revision
// with a serving pod in readyPods. A Component with no targets written passes:
// nothing is routed to nothing.
func expectTrafficServes(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, readyPods map[string]int32) {
	t.Helper()
	traffic := isvc.Status.Components[comp].Traffic
	for _, target := range traffic {
		if target.Percent <= 0 {
			continue
		}
		hash := query.RevisionFromName(target.RevisionName).Hash()
		if readyPods[hash] <= 0 {
			t.Errorf("%s routes %d%% to %q, which has no serving pod (serving %v); traffic %+v",
				comp, target.Percent, hash, readyPods, traffic)
		}
	}
}

// A restarted canary pod must serve for a full pause before its step advances.

// expectHeldAt asserts the ladder is still soaking step at the hold: the
// step's phase and its programmed weight stand.
func expectHeldAt(t *testing.T, isvc *v1beta1.InferenceService, step int32, when string) {
	t.Helper()
	cs := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent)
	if cs.CurrentStep != step || phaseOf(isvc) != v1beta1.RolloutPhasePaused {
		t.Fatalf("%s: the step must hold, got step %d phase %q", when, cs.CurrentStep, phaseOf(isvc))
	}
}

// timedCanaryWire is a four-Instance engine, two Instances on the target
// revision, armed through the dispatcher under a timed first step: the
// readings the step machine gets come from the pods and the Instance rows.
type timedCanaryWire struct {
	ctx    context.Context
	client client.Client
	rec    *record.FakeRecorder
	deps   DispatchDeps
	isvc   *v1beta1.InferenceService
	ns     string
}

func armTimedCanaryWire(t *testing.T, soak time.Duration, t0 time.Time) *timedCanaryWire {
	t.Helper()
	return armLadderCanaryWire(t, twoStepTimed(soak), t0)
}

// armLadderCanaryWire arms the wire under the given ladder. The run opened
// before the target pods served, as a push does: the pods roll under the
// pinned run and serve from then on.
func armLadderCanaryWire(t *testing.T, steps []v1beta1.RolloutGroupStep, t0 time.Time) *timedCanaryWire {
	t.Helper()
	ns := "default"
	n4 := 4
	isvc := canaryISVC(steps, nil)
	isvc.Namespace = ns
	isvc.Name = "soak-wire"
	isvc.Spec.Engine = &v1beta1.EngineSpec{ComponentExtensionSpec: v1beta1.ComponentExtensionSpec{MinReplicas: &n4}}
	pinActiveRun(isvc)
	isvc.Status.Rollout.ActiveRun.OpenedAt = metav1.NewTime(t0.Add(-5 * time.Minute))
	readyAt := t0.Add(-2 * time.Minute)

	engineIR := &v1beta1.InferenceReplica{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "soak-wire-engine", UID: canaryIRUID("soak-wire-engine"), Generation: 2}}
	engineIR.Spec.Runners = []v1beta1.Runner{{Name: v1beta1.RunnerNameDefault, Size: 1}}
	engineIR.Status.CurrentRevision = "soak-wire-engine-stable"
	engineIR.Status.UpdateRevision = "soak-wire-engine-target"
	engineIR.Status.ObservedGeneration = engineIR.Generation
	engineIR.Status.InstanceStatuses = []v1beta1.OMENativeInstanceStatus{
		instanceRow(0, v1beta1.OMENativeInstanceReady, "soak-wire-engine-stable", &readyAt, 1),
		instanceRow(1, v1beta1.OMENativeInstanceReady, "soak-wire-engine-stable", &readyAt, 1),
		instanceRow(2, v1beta1.OMENativeInstanceReady, "soak-wire-engine-target", &readyAt, 1),
		instanceRow(3, v1beta1.OMENativeInstanceReady, "soak-wire-engine-target", &readyAt, 1),
	}
	c := fake.NewClientBuilder().
		WithScheme(canaryScheme(t)).
		WithStatusSubresource(&v1beta1.InferenceReplica{}).
		WithRuntimeObjects(
			isvc,
			engineIR,
			canaryPod(ns, isvc.Name, "engine", "stable", "stable-0"),
			canaryPod(ns, isvc.Name, "engine", "stable", "stable-1"),
			canaryPod(ns, isvc.Name, "engine", "target", "target-2"),
			canaryPod(ns, isvc.Name, "engine", "target", "target-3"),
			canaryControllerRevision(ns, isvc.Name, "engine", "stable", 1),
			canaryControllerRevision(ns, isvc.Name, "engine", "target", 2),
		).
		Build()
	ctx := context.Background()
	rec := record.NewFakeRecorder(16)
	w := &timedCanaryWire{ctx: ctx, client: c, rec: rec, isvc: isvc, ns: ns,
		deps: DispatchDeps{Client: c, Reader: c, Recorder: rec, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{}), Now: t0}}
	syncInstanceRows(t, c, isvc, v1beta1.EngineComponent)
	if _, err := Dispatch(ctx, w.deps); err != nil {
		t.Fatalf("Dispatch arming the canary: %v", err)
	}
	if got := isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase; got != v1beta1.RolloutPhasePaused {
		t.Fatalf("the split must serve before the story starts, got %q", got)
	}
	return w
}

// setRunner rewrites the named pod's runner status and readiness.
func (w *timedCanaryWire) setRunner(t *testing.T, name string, status corev1.ContainerStatus, ready bool) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{status}
	if ready {
		readyAgain(pod)
	} else {
		notReady(pod)
	}
	if err := w.client.Status().Update(w.ctx, pod); err != nil {
		t.Fatal(err)
	}
}

func (w *timedCanaryWire) dispatchAt(t *testing.T, now time.Time) {
	t.Helper()
	w.deps.Now = now
	syncInstanceRows(t, w.client, w.isvc, v1beta1.EngineComponent)
	if _, err := Dispatch(w.ctx, w.deps); err != nil {
		t.Fatalf("Dispatch at %v: %v", now, err)
	}
}

func (w *timedCanaryWire) status() (*v1beta1.CanaryStatus, v1beta1.RolloutPhase) {
	return w.isvc.Status.Canary, w.isvc.Status.Components[v1beta1.EngineComponent].RolloutPhase
}

// servedAgainAt marks the pod Ready with its readiness last moved at t: the
// moment its restarted runner passed its readiness probe.
func servedAgainAt(pod *corev1.Pod, t time.Time) *corev1.Pod {
	readyAgain(pod)
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(t)
		}
	}
	return pod
}

// setRunnerServedAgain rewrites the named pod's runner status and marks it Ready with
// its readiness last moved at readyAt.
func (w *timedCanaryWire) setRunnerServedAgain(t *testing.T, name string, status corev1.ContainerStatus, readyAt time.Time) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{status}
	servedAgainAt(pod, readyAt)
	if err := w.client.Status().Update(w.ctx, pod); err != nil {
		t.Fatal(err)
	}
}

// escalateRow stamps the engine's Instance row index Failed for the pod's
// crash loop at failedAt, as the workload's stuck-pod escalation does while
// the pod itself stays under restart policy None.
func (w *timedCanaryWire) escalateRow(t *testing.T, index int32, failedAt time.Time) {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: "soak-wire-engine"}, ir); err != nil {
		t.Fatal(err)
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index != index {
			continue
		}
		ir.Status.InstanceStatuses[i].Phase = v1beta1.OMENativeInstanceFailed
		ir.Status.InstanceStatuses[i].LastFailure = &v1beta1.InstanceTermination{PodName: "target-3", ContainerName: constants.MainContainerName,
			Reason: constants.StateReasonCrashLoopBackOff, Time: metav1.NewTime(failedAt)}
	}
	if err := w.client.Status().Update(w.ctx, ir); err != nil {
		t.Fatal(err)
	}
}

// rebuildInstance replaces the named pod with the restart policy's rebuilt
// pod for Instance index, created at createdAt with a new UID and no
// restart, still starting, and records the death that opened the rebuild
// on the row, which is rebuilding at its next incarnation.
func (w *timedCanaryWire) rebuildInstance(t *testing.T, name string, index int32, failedAt, createdAt time.Time) {
	t.Helper()
	old := &corev1.Pod{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: name}, old); err != nil {
		t.Fatal(err)
	}
	if err := w.client.Delete(w.ctx, old); err != nil {
		t.Fatal(err)
	}
	fresh := canaryPod(w.ns, w.isvc.Name, "engine", "target", name)
	fresh.UID = types.UID(name + "-rebuilt")
	fresh.CreationTimestamp = metav1.NewTime(createdAt)
	fresh.Labels[query.LabelInstanceIncarnation] = "2"
	fresh.Status.ContainerStatuses = []corev1.ContainerStatus{runnerRunningSince(createdAt.Add(time.Second))}
	notReady(fresh)
	if err := w.client.Create(w.ctx, fresh); err != nil {
		t.Fatal(err)
	}
	w.mutateRow(t, index, func(row *v1beta1.OMENativeInstanceStatus) {
		row.Phase = v1beta1.OMENativeInstanceRestarting
		row.Operation = repairOperation(index)
		row.Incarnation = 2
		exit := int32(1)
		row.LastFailure = &v1beta1.InstanceTermination{PodName: name, ContainerName: constants.MainContainerName,
			Reason: constants.StateReasonError, ExitCode: &exit, Time: metav1.NewTime(failedAt)}
	})
}

// rebuiltServes marks the rebuilt pod Ready at readyAt and its row Ready
// since then.
func (w *timedCanaryWire) rebuiltServes(t *testing.T, name string, index int32, readyAt time.Time) {
	t.Helper()
	pod := &corev1.Pod{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: name}, pod); err != nil {
		t.Fatal(err)
	}
	servedAgainAt(pod, readyAt)
	if err := w.client.Status().Update(w.ctx, pod); err != nil {
		t.Fatal(err)
	}
	w.mutateRow(t, index, func(row *v1beta1.OMENativeInstanceStatus) {
		row.Phase = v1beta1.OMENativeInstanceReady
		row.ReadySince = &metav1.Time{Time: readyAt}
	})
}

func (w *timedCanaryWire) mutateRow(t *testing.T, index int32, mutate func(*v1beta1.OMENativeInstanceStatus)) {
	t.Helper()
	ir := &v1beta1.InferenceReplica{}
	if err := w.client.Get(w.ctx, types.NamespacedName{Namespace: w.ns, Name: "soak-wire-engine"}, ir); err != nil {
		t.Fatal(err)
	}
	for i := range ir.Status.InstanceStatuses {
		if ir.Status.InstanceStatuses[i].Index == index {
			mutate(&ir.Status.InstanceStatuses[i])
		}
	}
	if err := w.client.Status().Update(w.ctx, ir); err != nil {
		t.Fatal(err)
	}
}

// Both members of a group share the traffic change when one loses its stable pods.

// pausedFixture holds a fixture under the operator's pause for one pass with
// every pod serving, so the split stands as the step wrote it.
func pausedFixture(fixture func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs)) func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return func(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
		isvc, in := fixture(t)
		evPause(isvc, &in)
		mustReconcile(t, isvc, in)
		return isvc, in
	}
}

var (
	fixtureServingManualPaused       = pausedFixture(fixtureServingManual)
	fixtureServingTimedPaused        = pausedFixture(fixtureServingTimed)
	fixtureServingAnalysisPaused     = pausedFixture(fixtureServingAnalysis)
	fixturePreHoldPaused             = pausedFixture(fixturePreHold)
	fixtureStagingFinalServingPaused = pausedFixture(fixtureStagingFinalServing)
	fixtureServingManualPDPaused     = pausedFixture(fixtureServingManualPD)
	fixtureDrainingPaused            = pausedFixture(fixtureDraining)
	fixtureDrainingHeldPaused        = pausedFixture(fixtureDrainingHeld)
)

// drainingRetiring walks the given final step to 100 percent with an old pod
// still serving beside the held Instance, as SurgeThenDrain keeps one until
// its replacement serves: three canary Instances meet the step and two pods
// still serve the stable revision.
func drainingRetiring(t *testing.T, steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(steps, scaleDownDelay))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // the first split serves under its manual hold
	annotate(isvc, "ome.io/rollout-promote", "new")
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, "ome.io/rollout-promote")
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 2}
	mustReconcile(t, isvc, in) // 100 percent on the canary revision; an old pod still retiring
	return isvc, in
}

func fixtureDrainingRetiring(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingRetiring(t, twoStep(), i32(3600))
}

func fixtureDrainingHeldRetiring(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return drainingRetiring(t, twoStepHeldFinal(), nil)
}

// fixtureFailedFleetAhead is the final step stopped on the ready timeout of
// its capacity wait after the lost canary pod came back: three of four
// Instances serve the canary revision, more than the first step stages.
func fixtureFailedFleetAhead(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureFailedAtTheRelease(t)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	return isvc, in
}

// fixtureFailedStableMissingFleetAhead is the stable-missing stop with three
// of four Instances on the rejected revision, more than the first step stages.
func fixtureFailedStableMissingFleetAhead(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureFailedStableMissing(t)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	return isvc, in
}

// A stable pod leaves rotation. The staging and serving fixtures run two
// canary pods beside two stable ones; the drain fixtures three beside the
// held one.
func evStablePodGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
}
func evStablePodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2}
}
func evStagingStablePodGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 3}
}
func evDrainStablePodGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
}
func evDrainStablePodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3}
}
func evRolledBackStablePodGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"old": 3}
}

// fixtureStagingFinalPD12 is the reference shape at its final step's
// staging: 12 prefill and 8 decode under 10/30/60/100 manual steps, the
// first three steps served and promoted in turn. The engine has 9
// Instances serving version 2, one rebuilding and two still on version 1
// (the held one and one the roll has not taken yet); the decoder has 5 on
// version 2, two rebuilding and its held one on version 1. The step before
// left 60 percent on version 2 and 40 on version 1 on both members.
func fixtureStagingFinalPD12(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(fourStepManual(), nil, map[string]int32{"new": 2, "old": 10})
	in.DesiredReplicas = 12
	decoderServesAt(&in, 1, 7, 8, true)
	mustReconcile(t, isvc, in) // step 0 serves 10 percent under its manual hold
	for _, staged := range []struct{ engineNew, engineOld, decoderNew, decoderOld int32 }{{4, 8, 3, 5}, {8, 4, 5, 3}} {
		annotate(isvc, constants.RolloutPromoteAnnotation, "new")
		mustReconcile(t, isvc, in) // the promote advances; the next step stages
		delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
		in.PerRevisionPods = map[string]int32{"new": staged.engineNew, "old": staged.engineOld}
		decoderServesAt(&in, staged.decoderNew, staged.decoderOld, 8, true)
		mustReconcile(t, isvc, in) // the step's capacity stands and its split serves
	}
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 9, "old": 2}
	decoderServesAt(&in, 5, 1, 8, false)
	mustReconcile(t, isvc, in) // the final step waits on both members; the 60/40 split stands
	return isvc, in
}

// decoderServesAt is decoderServes for a decoder scaled to desired.
func decoderServesAt(in *ReconcileInputs, canary, stable, desired int32, met bool) {
	decoderServes(in, canary, stable, met)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = desired
	in.Secondaries[v1beta1.DecoderComponent] = m
}

// The reference shape's stable pods at its final step, read off each
// member's own replica: one of the engine's two version 1 pods leaves,
// both leave, or the decoder's held version 1 pod leaves.
func evEngineStablePodGonePD12(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 9, "old": 1}
	decoderServesAt(in, 5, 1, 8, false)
}
func evEngineStablePodsGonePD12(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 9}
	decoderServesAt(in, 5, 1, 8, false)
}
func evDecoderStablePodsGonePD12(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServesAt(in, 5, 0, 8, false)
}

// The prefill/decode unit's stable pods, read off each member's own replica.
func evEngineStablePodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2}
}
func evEngineStablePodsGoneAtTheFinalStep(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 3}
}
func evDecoderStablePodsGone(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 2, 0, true)
}
func evDecoderStablePodGoneShort(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 2, 1, false)
}

// evResumeOwnThenPass: the resume re-enters the steps and the pass under
// test is the first one the step machine runs from the new record.
func evResumeOwnThenPass(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evResumeOwn(isvc, in)
	reconcileOnce(isvc, in)
}

// evNewTargetOverTheDrainPD: version 3 is pushed on both members while the
// drain holds one Instance per member on version 1 and the other three serve
// version 2; no pod of version 3 exists yet.
func evNewTargetOverTheDrainPD(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.CanaryRevisionHash, in.TargetID = "newer", "t2"
	in.Secondaries[v1beta1.DecoderComponent] = MemberRevisions{
		CanaryRevisionHash: "decnewer", StableRevisionHash: "decold",
		CanaryPairingProtocol: pdCanaryProtocol, StablePairingProtocol: pdStableProtocol,
		DesiredReplicas: 4,
	}
	in.SecondaryCapacityReady = false
}

// splitStandsAtHalf reads the manual step's 50/50 split standing.
func splitStandsAtHalf(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, latest: true},
		"old": {percent: 50},
	})
}

func splitAllOnStable(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100}})
}

// unitAllOnCanary reads both members' splits wholly on their canary
// revision: the unit has one stable side, so a member whose stable revision
// has no serving pod moves the whole unit's remainder, the other member's
// with it, and no request is split between a version 2 engine and a
// version 1 decoder.
func unitAllOnCanary(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"new": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decnew": {percent: 100, protocol: pdCanaryProtocol, latest: true}})
}

// splitStandsAtSixtyForty reads the reference shape's third step split
// standing on both members.
func splitStandsAtSixtyForty(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 60, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 40, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 60, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 40, protocol: pdStableProtocol},
	})
}

// A stopped group holds its instances until the operator resumes or rolls it back.

const (
	pd24Engines  int32 = 24
	pd24Decoders int32 = 8
)

// pd24Steps is the 10/30/60/100 list with a manual gate on every step but
// the last, which is the step given.
func pd24Steps(final v1beta1.RolloutGroupStep) []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: &v1beta1.RolloutPause{}},
		final,
	}
}

// decoderOfEightServes is decoderServes for a decoder scaled to 8.
func decoderOfEightServes(in *ReconcileInputs, canary, stable int32, met bool) {
	decoderServes(in, canary, stable, met)
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.DesiredReplicas = pd24Decoders
	in.Secondaries[v1beta1.DecoderComponent] = m
}

// pd24Unit is the reference shape at step 0, both members staged for it: 3
// of 24 engines and 1 of 8 decoders serve the canary revision.
func pd24Unit(final v1beta1.RolloutGroupStep, prep func(*ReconcileInputs)) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(pd24Steps(final), nil, map[string]int32{"new": 3, "old": 21})
	in.DesiredReplicas = pd24Engines
	decoderOfEightServes(&in, 1, 7, true)
	if prep != nil {
		prep(&in)
	}
	return isvc, in
}

// promotePD24 promotes the unit one step and stands both members at the
// counts given; met says whether the decoder's count meets the new step.
func promotePD24(t *testing.T, isvc *v1beta1.InferenceService, in *ReconcileInputs, engineNew, engineOld, decoderNew, decoderOld int32, met bool) {
	t.Helper()
	annotate(isvc, constants.RolloutPromoteAnnotation, "new")
	mustReconcile(t, isvc, *in) // the promote advances the step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": engineNew, "old": engineOld}
	decoderOfEightServes(in, decoderNew, decoderOld, met)
	mustReconcile(t, isvc, *in) // the step serves, or stages short
}

// fixtureStagingFinalPD24 is the final step staging with the roll part-way:
// the three gated steps served whole (3, 8 and 15 engines; 1, 3 and 5
// decoders), the final step asks for 23 and 7, 18 engines and 6 decoders
// serve the canary revision so far, and the wait is clocked. The split is
// the step before's, 60 to the canary revision and 40 to the stable one.
func fixtureStagingFinalPD24(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pd24Unit(v1beta1.RolloutGroupStep{Capacity: intstr.FromString("100%"), Traffic: 100}, nil)
	mustReconcile(t, isvc, in) // step 0 serves under its manual gate
	promotePD24(t, isvc, &in, 8, 16, 3, 5, true)
	promotePD24(t, isvc, &in, 15, 9, 5, 3, true)
	promotePD24(t, isvc, &in, 18, 6, 6, 2, false)
	return isvc, in
}

// expectProjectedPartition reads the partition the projector would write on
// a member scaled to desired.
func expectProjectedPartition(t *testing.T, isvc *v1beta1.InferenceService, comp v1beta1.ComponentType, desired, want int32) {
	t.Helper()
	resolver := PartitionResolver(isvc, rollout.Policies{}, comp)
	if resolver == nil {
		t.Fatalf("no canary governs %s", comp)
	}
	if p := resolver(desired); p == nil || *p != want {
		t.Errorf("%s at %d Instances projects partition %s, want %d", comp, desired, fmtPartition(p), want)
	}
}

// The first split sends traffic to the revision that can serve it.

func inheritedEngineRoute(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	t.Helper()
	isvc, in, rec := eightByEight(fourSteps(), map[string]int32{"new": 1})
	in.StablePairingProtocol = pdCanaryProtocol
	decoderOf(&in, 1, 7, true, nil)
	initialDecoder := in.Secondaries[v1beta1.DecoderComponent]
	initialDecoder.StablePairingProtocol = pdCanaryProtocol
	in.Secondaries[v1beta1.DecoderComponent] = initialDecoder
	mustReconcile(t, isvc, in)
	unitAllOnCanary(t, isvc)
	expectOneEvent(t, rec, EventReasonCanaryTrafficOffStable, "90% share")

	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decold", StableRevision: "decold"},
	)
	isvc.Status.Rollout.ActiveRun.RunID = "run-2"
	group := &isvc.Spec.Rollout.Groups[0]
	if err := BindRun(t.Context(), nil, isvc, group, RunOpen{}); err != nil {
		t.Fatal(err)
	}
	in.TargetID = activeCanaryTargetID(isvc, group)
	decoder := in.Secondaries[v1beta1.DecoderComponent]
	decoder.CanaryRevisionHash = "decold"
	decoder.CanaryPairingProtocol = decoder.StablePairingProtocol
	decoder.ReadyCanaryCapacity = 7
	in.Secondaries[v1beta1.DecoderComponent] = decoder
	return isvc, in, rec
}

// Traffic returns to the stable revision when its pods serve again.

// fourSteps is the reference step list: 10, 30, 60 and 100 percent.
func fourSteps() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("10%"), Traffic: 10, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("30%"), Traffic: 30, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("60%"), Traffic: 60, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// eightByEight is a prefill/decode unit of 8 engines beside 8 decoders,
// the engine primary, its record opened at step 0 under fourSteps before
// its first pass, with the engine's pods as given and the decoder serving
// as decoderOf says.
func eightByEight(steps []v1beta1.RolloutGroupStep, enginePods map[string]int32) (*v1beta1.InferenceService, ReconcileInputs, *record.FakeRecorder) {
	isvc, in := pdUnit(steps, nil, enginePods)
	in.DesiredReplicas = 8
	rec := record.NewFakeRecorder(32)
	in.Recorder = rec
	return isvc, in, rec
}

// decoderOf is the decoder's pods as the pass reads them: canary Instances
// serving decnew beside stable ones serving decold, out of 8, and whether
// the serving canary Instances meet the step. total is every pod of each
// revision, ready or not, the view the revert reads; nil reads the serving
// pods as the total.
func decoderOf(in *ReconcileInputs, canary, stable int32, met bool, total map[string]int32) {
	pods := map[string]int32{"decnew": canary, "decold": stable}
	if total == nil {
		total = pods
	}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: pods}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods, v1beta1.DecoderComponent: total}
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.ReadyCanaryCapacity, m.DesiredReplicas = canary, 8
	in.Secondaries[v1beta1.DecoderComponent] = m
	in.SecondaryCapacityReady = met
}

// enginePods sets the engine's serving pods and, when given, every pod of
// each revision ready or not.
func enginePods(in *ReconcileInputs, serving, total map[string]int32) {
	in.PerRevisionPods = serving
	if total == nil {
		total = serving
	}
	in.GroupTotalPerRevisionPods[v1beta1.EngineComponent] = total
}

// expectOneEvent asserts the recorder holds exactly one event of the reason
// whose message carries every one of the given words.
func expectOneEvent(t *testing.T, rec *record.FakeRecorder, reason string, words ...string) {
	t.Helper()
	events := eventsFrom(rec)
	if len(events) != 1 || !strings.Contains(events[0], reason) {
		t.Fatalf("want one %s event, got %v", reason, events)
	}
	for _, w := range words {
		if !strings.Contains(events[0], w) {
			t.Fatalf("the %s event must say %q, got %q", reason, w, events[0])
		}
	}
}

// Each row checks one event in one canary state.

// cellAlso is an extra reading of a row's pass beside the state, keyed by
// the row's id, for a row whose point is what the pass wrote on another
// member of the unit.
var cellAlso = map[string]func(t *testing.T, isvc *v1beta1.InferenceService){
	// A pause stops the capacity wait; the first pass after it with the pod
	// still down clocks the wait again.
	"canary/Serving[short]/pause":                             waitCleared,
	"canary/Serving[short]/unpause[pastTimeout]":              waitClocked,
	"canary/Serving[short]/unpause[pastTimeout,thenCapacity]": waitCleared,
	"canary/Done[rolling]/pause[clocked]":                     waitCleared,
	"canary/Done[rolling]/unpause[pastTimeout]":               waitClocked,

	"canary/Staging[pd]/capacityReached":          splitKeeps,
	"canary/Serving[pd]/capacityDropped":          splitKeeps,
	"canary/Serving[pd]/capacityDropped[allLost]": splitRestsOnStable,
	"canary/Serving[pd]/capacityReached":          splitKeeps,

	// A push the operator took back: the split moves onto the stable
	// revision where a pod of it serves, and stays on the revision that
	// serves where none does.
	"canary/Serving/newTarget[backToStable]":                   restsOn(v1beta1.EngineComponent, "old", "", true),
	"canary/Done[rolling]/newTarget[backToStable]":             restsOn(v1beta1.EngineComponent, "new", "", true),
	"canary/Serving[pd]/newTarget[backToStable]":               splitRestsOnStableAlone,
	"canary/Serving[pd]/canaryCrashed":                         splitRestsOnStable,
	"canary/Serving[short]/promote":                            waitClocked,
	"canary/Serving[short]/replicasDown[met]":                  waitCleared,
	"canary/Serving[short]/unpause":                            waitClocked,
	"canary/Serving[T,short]/pauseElapsed":                     waitClocked,
	"canary/Serving[A,short]/sample[failAtLimit]":              failedChecks(3),
	"canary/Draining[M,short]/promote":                         waitClocked,
	"canary/Draining[M,short]/promote[thenCapacity]":           waitCleared,
	"canary/Draining[M,short]/promoteForce":                    waitCleared,
	"canary/Draining[T,short]/pauseElapsed":                    waitClocked,
	"canary/Draining[A,short]/sample[passBaked]":               waitClocked,
	"canary/Draining[A,open]/sample[fail]":                     failedChecks(1),
	"canary/Draining[A,open]/sample[stalled]":                  stoppedFor(v1beta1.CanaryFailureAnalysisStalled),
	"canary/Draining[A,short,open]/unavailable[noFreshSample]": waitClocked,
	"canary/Draining[A,short,open]/sample[pass]":               waitClocked,
	"canary/Draining[A,short,open]/sample[fail]":               failedChecks(1),
	"canary/Draining[A,short,open]/sample[stalled]":            stoppedFor(v1beta1.CanaryFailureAnalysisStalled),
	"canary/Draining[A,short,open]/capacityReached":            waitCleared,
	"canary/Draining[A,shortElapsed,open]/sample[pass]":        waitClocked,
	"canary/Draining[A,shortElapsed,open]/sample[fail]":        failedChecks(1),
	"canary/Draining[A,shortElapsed,open]/sample[stalled]":     stoppedFor(v1beta1.CanaryFailureAnalysisStalled),
	"canary/Draining[A,shortElapsed,open]/capacityReached":     waitCleared,

	// A breach that lands while a canary pod is being rebuilt is counted.
	"canary/Serving[A,short]/sample[fail]":                failedChecks(1),
	"canary/Serving[A,onlyPod,short]/sample[failAtLimit]": failedChecks(3),

	// The explanation stays visible through timeout and clears when the replica admits the start.
	"canary/Staging/budgetSpent":                   stepHoldNamesTheBudget,
	"canary/Staging/budgetSpent[again]":            stepHoldSinceKept,
	"canary/Staging/budgetSpent[admitted]":         stepHoldCleared,
	"canary/Staging/budgetSpent[thenReadyTimeout]": stepHoldNamesTheBudget,
	"canary/Staging[final]/budgetSpent":            stepHoldNamesTheBudget,
}

const cellReadyTimeout = 15 * time.Minute

func mustReconcile(t *testing.T, isvc *v1beta1.InferenceService, in ReconcileInputs) *Result {
	t.Helper()
	res, err := Reconcile(context.Background(), in)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// twoStepTimed is a timed soak then full traffic; twoStep() is the manual
// ladder.
func twoStepTimed(d time.Duration) []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: d}}},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// analysisGate is a metric gate sampling every minute with a failure limit
// of three, under the given inconclusive policy.
func analysisGate(policy *v1beta1.OnInconclusive) *v1beta1.RolloutAnalysis {
	return &v1beta1.RolloutAnalysis{
		Interval:       metav1.Duration{Duration: time.Minute},
		FailureLimit:   3,
		OnInconclusive: policy,
		Metrics:        []v1beta1.AnalysisMetric{{Name: "err", Query: "q", Operator: v1beta1.ComparisonLTE, Threshold: "0.05"}},
	}
}

// twoStepAnalysis is an analysis-gated first step baking for an hour, then
// full traffic.
func twoStepAnalysis(policy *v1beta1.OnInconclusive) []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{Duration: &metav1.Duration{Duration: time.Hour}}, Analysis: analysisGate(policy)},
		{Capacity: intstr.FromString("100%"), Traffic: 100},
	}
}

// withSampler wires a sampler that answers every read with outcome, dated
// at the pass's own clock, over a bundled metrics source.
func withSampler(outcome analysis.Outcome) func(*ReconcileInputs) {
	return func(in *ReconcileInputs) {
		in.Sampler = &countingSample{outcome: outcome, at: in.Now}
		in.BundledPrometheusAddress = "http://prometheus.example.com:9090"
	}
}

// servingAnalysis is the analysis-gated split serving inside its bake window
// with one passing sample consumed.
func servingAnalysis(t *testing.T, policy *v1beta1.OnInconclusive) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingAnalysisOf(t, twoStepAnalysis(policy), map[string]int32{"new": 2, "old": 2})
}

// servingAnalysisOf serves the analysis-gated first step of steps over the
// given pods per revision, with one passing sample consumed.
func servingAnalysisOf(t *testing.T, steps []v1beta1.RolloutGroupStep, pods map[string]int32) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, pods)
	in.TargetID = "t1"
	withSampler(analysis.Pass)(&in)
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureServingAnalysis(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingAnalysis(t, nil)
}

// twoStepHeldFinal is a manual step then a final step under a bare pause.
func twoStepHeldFinal() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
}

func fixtureIdle(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := canaryISVC(twoStep(), nil)
	runWithTargets(isvc, v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "old", StableRevision: "old"})
	in := baseInputs(isvc, map[string]int32{"old": 4})
	in.CanaryRevisionHash, in.StableRevisionHash, in.TargetID = "old", "old", "t-idle"
	return isvc, in
}

func fixtureStaging(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 0, "old": 4})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // arms and parks on the capacity gate
	return isvc, in
}

func fixtureServingManual(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStaging(t)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
	mustReconcile(t, isvc, in) // gate met, split serving, manual hold
	return isvc, in
}

func fixtureServingTimed(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(twoStepTimed(time.Hour), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixturePreHold(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManual(t)
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).PreStepHold = true
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureDraining is the final step at 100% traffic inside its drain window.
// The step holds the last stable instance, so three instances are Ready on
// the canary revision and one still serves the stable one.
func fixtureDraining(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(twoStep(), i32(3600)))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in) // 100% traffic, drain window open
	return isvc, in
}

// fixtureDrainingHeld is the final step at 100% traffic with a manual gate
// still to open: the drain waits on the operator.
func fixtureDrainingHeld(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := pinActiveRun(canaryISVC(steps, nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in)
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in)
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 3, "old": 1}
	mustReconcile(t, isvc, in) // 100% traffic, the final gate holds
	return isvc, in
}

// fixtureStagingFinal is the final step of a manual ladder short of its
// capacity before it ever served: the first step's canary pods are gone by
// the time the final step stages, so no canary pod serves while it waits.
func fixtureStagingFinal(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return stagingFinal(t, nil)
}

func stagingFinal(t *testing.T, scaleDownDelay *int32) (*v1beta1.InferenceService, ReconcileInputs) {
	steps := []v1beta1.RolloutGroupStep{
		{Capacity: intstr.FromString("50%"), Traffic: 50, Pause: &v1beta1.RolloutPause{}},
		{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}},
	}
	isvc := pinActiveRun(canaryISVC(steps, scaleDownDelay))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // arms, gate met, split serving, manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	in.PerRevisionPods = map[string]int32{"new": 0, "old": 4}
	mustReconcile(t, isvc, in) // the record clears; the final step waits on its capacity
	return isvc, in
}

// fixtureDrainingShort is the final step held on capacity past its drain
// window: 100% traffic landed on three canary instances, the window elapsed,
// and a canary pod is gone when the release would be read. The stable
// instance stays held until the capacity is back.
func fixtureDrainingShort(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDraining(t)
	in.Now = in.Now.Add(2 * time.Hour)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureDrainingShortInWindow is the final step held on capacity inside its
// drain window: 100% traffic landed and a canary pod went before the window
// elapsed.
func fixtureDrainingShortInWindow(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDraining(t)
	in.Now = in.Now.Add(time.Minute)
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 1}
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureStagingFinalServing is the final step short of its capacity while
// the first step's canary pods still serve: the final step stages every
// Instance but the held stable one, two of those three serve, and the
// capacity wait is clocked.
func fixtureStagingFinalServing(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := pinActiveRun(canaryISVC(twoStep(), nil))
	in := baseInputs(isvc, map[string]int32{"new": 2, "old": 2})
	in.TargetID = "t1"
	mustReconcile(t, isvc, in) // arms, gate met, split serving, manual hold
	isvc.Annotations = map[string]string{constants.RolloutPromoteAnnotation: "new"}
	mustReconcile(t, isvc, in) // the promote advances to the final step
	delete(isvc.Annotations, constants.RolloutPromoteAnnotation)
	mustReconcile(t, isvc, in) // the record clears; the final step clocks its wait on two of three
	return isvc, in
}

// fixtureFailedAtTheRelease is the final step parked on the ready timeout of
// its capacity wait: the stable instance is still held and carries the
// traffic again.
func fixtureFailedAtTheRelease(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDrainingShort(t)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureDoneRolling is the done sentinel with the released stable instance
// still rolling: the drain elapsed, the floor is gone, one instance still
// serves the stable revision.
func fixtureDoneRolling(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDraining(t)
	in.Now = in.Now.Add(2 * time.Hour)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureDone is the completed cutover: every instance serves the canary
// revision and the unit reads Stable.
func fixtureDone(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureDoneRolling(t)
	in.PerRevisionPods = map[string]int32{"new": 4}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureRollingBack(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureServingManual(t)
	isvc.Annotations = map[string]string{constants.RolloutRollbackAnnotation: "true"}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureRolledBack(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureRollingBack(t)
	in.PerRevisionPods = map[string]int32{"old": 4}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureFailed(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureStaging(t)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	mustReconcile(t, isvc, in)
	return isvc, in
}

// fixtureFailedStableMissing is a rollback that found no stable revision to
// return to. The park is decided where the revision history is read, in
// Dispatch, so the fixture records it the way Dispatch does; the request is
// gone the way the controller's removal after the park's flush leaves it.
func fixtureFailedStableMissing(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := fixtureRollingBack(t)
	parkFailed(in, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), v1beta1.CanaryFailureStableRevisionMissing)
	delete(isvc.Annotations, constants.RolloutRollbackAnnotation)
	return isvc, in
}

// pdUnit is an [engine, decoder] canary unit, engine primary, 4 Instances a
// side, the run recorded toward new/decnew over old/decold under a pairing
// protocol change, before its first pass: the engine's pods as given, the
// decoder on its stable revision alone. The decoder's capacity is what the
// dispatch hands the pass: its serving canary Instances and whether they
// meet its step (decoderServes).
func pdUnit(steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32, enginePods map[string]int32) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc := canaryISVC(steps, scaleDownDelay)
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	runWithTargets(isvc,
		v1beta1.RolloutRunTarget{Component: v1beta1.EngineComponent, Revision: "new", StableRevision: "old"},
		v1beta1.RolloutRunTarget{Component: v1beta1.DecoderComponent, Revision: "decnew", StableRevision: "decold"},
	)
	in := baseInputs(isvc, enginePods)
	in.TargetID = "t1"
	in.CanaryPairingProtocol, in.StablePairingProtocol = pdCanaryProtocol, pdStableProtocol
	in.Secondaries = map[v1beta1.ComponentType]MemberRevisions{v1beta1.DecoderComponent: bumpedDecoder()}
	in.GroupStableRevisionHashes = map[v1beta1.ComponentType]string{v1beta1.EngineComponent: "old", v1beta1.DecoderComponent: "decold"}
	decoderServes(&in, 0, 4, false)
	return isvc, in
}

// decoderServes is the decoder's capacity as the dispatch reads it off the
// decoder's replica: canary Instances serving decnew beside stable ones
// serving decold, and whether the serving canary Instances meet the step's
// staged count. The decoder is scaled to 4.
func decoderServes(in *ReconcileInputs, canary, stable int32, met bool) {
	pods := map[string]int32{"decnew": canary, "decold": stable}
	in.GroupReadyPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.DecoderComponent: pods}
	in.GroupTotalPerRevisionPods = map[v1beta1.ComponentType]map[string]int32{v1beta1.EngineComponent: in.PerRevisionPods, v1beta1.DecoderComponent: pods}
	m := in.Secondaries[v1beta1.DecoderComponent]
	m.ReadyCanaryCapacity, m.DesiredReplicas = canary, 4
	in.Secondaries[v1beta1.DecoderComponent] = m
	in.SecondaryCapacityReady = met
}

// servingPD walks a prefill/decode unit to its first split serving on both
// members under the first step's gate.
func servingPD(t *testing.T, steps []v1beta1.RolloutGroupStep, scaleDownDelay *int32, prep func(*ReconcileInputs)) (*v1beta1.InferenceService, ReconcileInputs) {
	isvc, in := pdUnit(steps, scaleDownDelay, map[string]int32{"new": 2, "old": 2})
	decoderServes(&in, 2, 2, true)
	if prep != nil {
		prep(&in)
	}
	mustReconcile(t, isvc, in)
	return isvc, in
}

func fixtureServingManualPD(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	return servingPD(t, twoStep(), nil, nil)
}

func evDecoderCapacityLost(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	decoderServes(in, 0, 2, false)
}

// splitRestsOnStable reads both members' splits resting on the stable
// revisions: the decoder's canary revision has no serving pod, so the whole
// unit's canary path is broken and the engine's canary carries no weight.
func splitRestsOnStable(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{"old": {percent: 100, protocol: pdStableProtocol}})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{"decold": {percent: 100, protocol: pdStableProtocol}})
}

// restsOn reads one member's traffic as the revision alone, under its
// protocol and latest mark.
func restsOn(comp v1beta1.ComponentType, hash, protocol string, latest bool) func(t *testing.T, isvc *v1beta1.InferenceService) {
	return func(t *testing.T, isvc *v1beta1.InferenceService) {
		t.Helper()
		expectTargets(t, isvc, comp, map[string]trafficWant{hash: {percent: 100, protocol: protocol, latest: latest}})
	}
}

// splitRestsOnStableAlone reads both members' traffic on their stable
// revision alone, as the revision the run names, after a push the operator
// took back.
func splitRestsOnStableAlone(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	restsOn(v1beta1.EngineComponent, "old", pdStableProtocol, true)(t, isvc)
	restsOn(v1beta1.DecoderComponent, "decold", pdStableProtocol, true)(t, isvc)
}

// splitKeeps reads the step's split standing on both members.
func splitKeeps(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	expectTargets(t, isvc, v1beta1.EngineComponent, map[string]trafficWant{
		"new": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"old": {percent: 50, protocol: pdStableProtocol},
	})
	expectTargets(t, isvc, v1beta1.DecoderComponent, map[string]trafficWant{
		"decnew": {percent: 50, protocol: pdCanaryProtocol, latest: true},
		"decold": {percent: 50, protocol: pdStableProtocol},
	})
}

// waitClocked reads the capacity wait still open after the pass; waitCleared
// reads it closed.
func waitClocked(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	if rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince == nil {
		t.Error("the capacity wait must stay clocked")
	}
}

func waitCleared(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	if rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CapacityWaitSince != nil {
		t.Error("the capacity wait must be cleared")
	}
}

func stepHoldNamesTheBudget(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	hold := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold
	if hold == nil || hold.Gate != v1beta1.RolloutHoldGateBudget {
		t.Fatalf("the step hold must be the Budget gate's, got %+v", hold)
	}
	for _, want := range []string{"budget 1 exhausted (would become 2)", "engine Instance 0 is down (Failed: CreateContainerConfigError", "ready timeout of 15m0s"} {
		if !strings.Contains(hold.Reason, want) {
			t.Errorf("the step hold names %q; got %q", want, hold.Reason)
		}
	}
}

// stepHoldSinceKept reads the hold's start kept from the pass that first
// read it, a cadence before this one.
func stepHoldSinceKept(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	stepHoldNamesTheBudget(t, isvc)
	if since := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold.Since; !since.Time.Equal(time.Unix(1000, 0)) {
		t.Errorf("the hold keeps the start of its first pass, got %v", since)
	}
}

func stepHoldCleared(t *testing.T, isvc *v1beta1.InferenceService) {
	t.Helper()
	if rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).StepHold != nil {
		t.Error("the step hold must be cleared once the start is admitted")
	}
}

// failedChecks reads the step's failing checks at want: a breach that lands
// while a canary pod is being rebuilt is counted, since the metric gate is
// read for a retreat under the loss.
// stoppedFor reads the reason a stop recorded.
func stoppedFor(want v1beta1.CanaryFailureReason) func(t *testing.T, isvc *v1beta1.InferenceService) {
	return func(t *testing.T, isvc *v1beta1.InferenceService) {
		t.Helper()
		failed := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).Failed
		if failed == nil || failed.Reason != want {
			t.Errorf("stop %+v, want reason %s", failed, want)
		}
	}
}

func failedChecks(want int32) func(t *testing.T, isvc *v1beta1.InferenceService) {
	return func(t *testing.T, isvc *v1beta1.InferenceService) {
		t.Helper()
		if got := rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).AnalysisFailedChecks; got != want {
			t.Errorf("failed checks %d, want %d: a breach under the loss must be counted", got, want)
		}
	}
}

func annotate(isvc *v1beta1.InferenceService, key, value string) {
	if isvc.Annotations == nil {
		isvc.Annotations = map[string]string{}
	}
	isvc.Annotations[key] = value
}

func evPause(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.PausedRolloutAnnotation, "true")
}

func evRollback(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.RolloutRollbackAnnotation, "true")
}

// evResumeOwn names the unit's own canary revision; evResumeStale names the
// stable revision, which no canary carries.
func evResumeOwn(isvc *v1beta1.InferenceService, _ *ReconcileInputs) {
	annotate(isvc, constants.RolloutResumeAnnotation, rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).CanaryRevisionHash)
}

// Instance 0 needs its missing ConfigMap key before another engine can stop.
func evBudgetSpent(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.StartHold = &StartHold{
		Target: "svc-engine-new",
		Reason: "per-Component unavailability budget 1 exhausted (would become 2)",
		Down:   []InstanceDown{{Index: 0, Detail: "Failed: CreateContainerConfigError: couldn't find key value in ConfigMap ns/svc-config"}},
	}
}

// A replica can admit the start before any new pod becomes ready.
func evBudgetAdmitted(_ *v1beta1.InferenceService, in *ReconcileInputs) { in.StartHold = nil }

// The next pass begins with the explanation from the first budget refusal.
func fixtureStagingBudgetHeld(t *testing.T) (*v1beta1.InferenceService, ReconcileInputs) {
	t.Helper()
	isvc, in := fixtureStaging(t)
	evBudgetSpent(isvc, &in)
	mustReconcile(t, isvc, in)
	stepHoldNamesTheBudget(t, isvc)
	in.Now = in.Now.Add(reconcileRequeue)
	return isvc, in
}

func evCapacityReached(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 2, "old": 2}
}
func evReadyTimeout(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
}

// evCanaryCrashed: a canary pod is in a crash loop after its Instance was
// serving. The kubelet has it back up for the moment, so the capacity counts
// are unchanged.
func evCanaryCrashed(_ *v1beta1.InferenceService, in *ReconcileInputs) {
	in.Crash = &CanaryCrash{Component: v1beta1.EngineComponent, PodName: "svc-engine-3-default-0", Detail: "Error (exit 1)"}
}

// reconcileOnce runs one pass inside an event, for the verbs whose cell is
// the pass after the one that applied them.
func reconcileOnce(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	if _, err := Reconcile(context.Background(), *in); err != nil {
		panic(err)
	}
}

// evRollbackStableEmpty: the request lands while the stable revision runs
// no live Instance under the held floor.
func evRollbackStableEmpty(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	in.PerRevisionPods = map[string]int32{"new": 1}
	evRollback(isvc, in)
}

// evUnpausePastReadyTimeout: the pause outlasted the ready timeout of a
// capacity wait that began before it.
func evUnpausePastReadyTimeout(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	evPause(isvc, in)
	in.Now = in.Now.Add(cellReadyTimeout + time.Second)
	reconcileOnce(isvc, in)
	delete(isvc.Annotations, constants.PausedRolloutAnnotation)
}

// evSample: after d, the gate reads one sample with the given outcome.
func evSample(outcome analysis.Outcome, d time.Duration) func(*v1beta1.InferenceService, *ReconcileInputs) {
	return func(_ *v1beta1.InferenceService, in *ReconcileInputs) {
		in.Now = in.Now.Add(d)
		withSampler(outcome)(in)
	}
}

// evSampleAtLimit: the step already counted two failing checks when the
// third breach lands.
func evSampleAtLimit(isvc *v1beta1.InferenceService, in *ReconcileInputs) {
	rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent).AnalysisFailedChecks = 2
	evSample(analysis.Fail, 2*time.Minute)(isvc, in)
}

// repinLadder replaces the recorded step list with steps, as a plan verb
// renders the spec into the run's record, and clamps the record the way the
// run layer does.
func repinLadder(isvc *v1beta1.InferenceService, steps []v1beta1.RolloutGroupStep) {
	ranUnder := replaceRecordedSteps(isvc, steps)
	rollout.ClampStep(rollout.CanaryStatusFor(&isvc.Status, v1beta1.EngineComponent), phaseOf(isvc), ranUnder, steps)
}

// replaceRecordedSteps writes steps into the spec and the recorded plan of
// the engine's group and returns the list they replace.
func replaceRecordedSteps(isvc *v1beta1.InferenceService, steps []v1beta1.RolloutGroupStep) []v1beta1.RolloutGroupStep {
	ranUnder := isvc.Spec.Rollout.Groups[0].Canary.Steps
	isvc.Spec.Rollout.Groups[0].Canary.Steps = steps
	isvc.Status.Rollout.ActiveRun.Plan.Groups[0].Group.Canary.Steps = append([]v1beta1.RolloutGroupStep(nil), steps...)
	return ranUnder
}

func finalStepHeldOnly() []v1beta1.RolloutGroupStep {
	return []v1beta1.RolloutGroupStep{{Capacity: intstr.FromString("100%"), Traffic: 100, Pause: &v1beta1.RolloutPause{}}}
}
