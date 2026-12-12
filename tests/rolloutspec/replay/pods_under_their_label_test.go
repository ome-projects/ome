package replay_test

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

// A pod runs what its revision label names. This is reading
// F, label truth, made on every walk of the lane with no row per walk. The
// rule, in one sentence: every pod that stands runs the template of the
// revision its revision-hash label names, and until that revision is in
// view the first pod seen under the label stands in for it.
//
// The words, as the count reads them off one tick's view:
//
//   - A pod stands while no delete is in flight on it. The count reads no
//     other pod.
//   - The stored revision gives, for the leader's template and for the
//     worker's, the image of every container, the env values the template
//     sets by a literal and its resource requests. It also gives the labels
//     and annotations of the pod template. The pod carries each entry.
//     An annotation set by another stored revision must also be absent
//     when this revision omits it. Admission can add keys of its own.
//   - Env the renderer writes for each pod, under a name that starts with
//     OME_, is left out. So is a value a template reads from another source
//     than a literal. The labels the workload writes itself and the
//     annotation of an in-place change are no part of a template.
//   - A request is equal to the template's when it is the same amount,
//     however each is written.
//   - The first pod seen under a label and runner name stands in for a
//     revision that is not in view. The count reads it beside a stored
//     revision too: every later pod under the same label and runner name
//     has the same images, the same literal env values and the same
//     requests, container by container. When the revision is missing, its
//     first pod supplies the known template annotations too.
//
// The count waits for nothing before it fails. A tick's view is exact once
// the pass has run, so the count refuses a pod on the first tick that
// shows it apart.
//
// The count does not read two things. First, a field that is neither an
// image, a literal env value, a request nor template metadata, such as a
// limit, a probe, a volume or an affinity term. Second, the image of an
// init container: a tick's view lists the images of a template's other
// containers, and no template of this lane has an init container.
//
// The count reads a request only on a walk whose template sets one. So it
// is proof for an edit of a request on such a walk alone.

// rendererEnvPrefix starts the name of every env variable the renderer
// writes for one pod. The count leaves those names out of the reading.
const rendererEnvPrefix = "OME_"

// podApart is one pod that runs something else than its revision label
// names.
type podApart struct {
	tick  int
	index int32
	pod   string
	label string
	// how says what the pod runs and what its label names.
	how string
}

func (p podApart) String() string {
	return fmt.Sprintf("tick %d: pod %s of Instance %d carries the revision label %s and %s", p.tick, p.pod, p.index, p.label, p.how)
}

// labelRead is what the watch read off one walk.
type labelRead struct {
	// refused are the pods the rule refuses.
	refused []podApart
	// held counts the pods read, tick by tick. stored counts those of them
	// read against a stored revision, and againstFirst those read against
	// the first pod seen under their label. unlabelled counts the pods
	// that stand with no revision label, which the rule does not read. env
	// and requests count the env values and the resource requests of
	// stored revisions that were read on a pod.
	held, stored, againstFirst, unlabelled, env, requests int
	// workers counts the pods read against the worker's template of a
	// stored revision. workerEnv and workerRequests count the env values
	// and the resource requests of that template read on them.
	workers, workerEnv, workerRequests int
}

// says are the refused pods as sentences, in tick order.
func (r labelRead) says() []string {
	out := make([]string, 0, len(r.refused))
	for _, refused := range r.refused {
		out = append(out, refused.String())
	}
	return out
}

// firstUnderLabel is the first pod the watch saw under one revision label
// and runner name: its name, and what it runs.
type firstUnderLabel struct {
	pod         string
	runs        map[string]string
	annotations map[string]string
}

// labelWatch reads one walk, tick by tick, for a pod that runs something
// else than its revision label names.
type labelWatch struct {
	first     map[[2]string]firstUnderLabel
	revisions map[string]replay.RevisionTemplate
	read      labelRead
}

func newLabelWatch() *labelWatch {
	return &labelWatch{first: map[[2]string]firstUnderLabel{}, revisions: map[string]replay.RevisionTemplate{}}
}

func (w *labelWatch) observe(view replay.TickView) {
	// A stored revision is immutable. A later list can omit one whose
	// template still tells us what its pods should carry.
	maps.Copy(w.revisions, view.Revisions)
	annotationKeys := revisionAnnotationKeys(w.revisions)
	for _, index := range slices.Sorted(maps.Keys(view.Pods)) {
		for _, pod := range view.Pods[index] {
			label := pod.Labels[query.LabelRevisionHash]
			if pod.DeletionTimestamp != nil {
				continue
			}
			if label == "" {
				w.read.unlabelled++
				continue
			}
			w.read.held++
			if how := w.apart(view.PodForRevisionCheck(pod), label, annotationKeys); how != "" {
				w.read.refused = append(w.read.refused, podApart{tick: view.Tick, index: index, pod: pod.Name, label: label, how: how})
			}
		}
	}
}

// apart says how a pod differs from what its label names, and nothing when
// it does not: first against the stored revision, then against the first
// pod seen under the label and runner name.
func (w *labelWatch) apart(pod *corev1.Pod, label string, annotationKeys []string) string {
	template, stored := w.revisions[label]
	if stored {
		w.read.stored++
		if how := w.apartFromItsRevision(pod, template); how != "" {
			return how
		}
		if how := annotationsApart(annotationKeys, template.Annotations, pod.Annotations, "the stored revision"); how != "" {
			return how
		}
	}
	key := [2]string{label, pod.Labels[query.LabelRunner]}
	runs := whatAPodRuns(pod)
	first, seen := w.first[key]
	if !seen {
		w.first[key] = firstUnderLabel{pod: pod.Name, runs: runs, annotations: maps.Clone(pod.Annotations)}
		return ""
	}
	w.read.againstFirst++
	if !stored {
		if how := annotationsApart(annotationKeys, first.annotations, pod.Annotations, "pod "+first.pod); how != "" {
			return how
		}
	}
	if what, want, got, differs := firstApart(first.runs, runs, nil); differs {
		return fmt.Sprintf("has %s at %s, where pod %s, the first seen under that label, has it at %s", what, orNothing(got), first.pod, orNothing(want))
	}
	if what, got, _, differs := firstApart(runs, first.runs, nil); differs {
		return fmt.Sprintf("has %s at %s, which pod %s, the first seen under that label, does not have", what, orNothing(got), first.pod)
	}
	return ""
}

// apartFromItsRevision says how a pod differs from the stored revision its
// label names, and nothing when it does not. A worker is read against the
// worker's template where the revision stores one.
func (w *labelWatch) apartFromItsRevision(pod *corev1.Pod, template replay.RevisionTemplate) string {
	if pod.Labels[query.LabelRunner] != replay.RunnerWorker || template.WorkerImages == nil {
		return w.apartFromTemplate(pod, template, template.Images, template.Env, template.Requests)
	}
	envRead, requestsRead := w.read.env, w.read.requests
	how := w.apartFromTemplate(pod, template, template.WorkerImages, template.WorkerEnv, template.WorkerRequests)
	w.read.workers++
	w.read.workerEnv += w.read.env - envRead
	w.read.workerRequests += w.read.requests - requestsRead
	return how
}

// apartFromTemplate reads a pod against one template of a stored revision,
// the leader's or the worker's: its images, its env values and its
// requests, then the labels of the pod template.
func (w *labelWatch) apartFromTemplate(pod *corev1.Pod, template replay.RevisionTemplate, images map[string]string,
	env map[string]map[string]string, requests map[string]corev1.ResourceList) string {
	running := make(map[string]string, len(pod.Spec.Containers))
	for _, container := range pod.Spec.Containers {
		running[container.Name] = container.Image
	}
	if name, want, got, differs := firstApart(images, running, nil); differs {
		return fmt.Sprintf("runs container %s at %s, where the stored revision has %s", name, orNothing(got), want)
	}
	containers := containersByName(pod)
	for _, name := range slices.Sorted(maps.Keys(env)) {
		if how := w.envApart(name, env[name], containers[name]); how != "" {
			return how
		}
	}
	for _, name := range slices.Sorted(maps.Keys(requests)) {
		if how := w.requestsApart(name, requests[name], containers[name]); how != "" {
			return how
		}
	}
	if key, want, got, differs := firstApart(template.Labels, pod.Labels, query.WorkloadOwnedLabel); differs {
		return fmt.Sprintf("has the label %s=%s, where the stored revision has %s", key, orNothing(got), want)
	}
	return ""
}

// A key on any stored revision belongs to the template. The controller
// writes the in-place transition annotation while it updates a pod.
func revisionAnnotationKeys(revisions map[string]replay.RevisionTemplate) []string {
	keys := map[string]struct{}{}
	for _, revision := range revisions {
		for key := range revision.Annotations {
			keys[key] = struct{}{}
		}
	}
	delete(keys, constants.InferenceServiceInPlaceImageTransitionAnnotationKey)
	return slices.Sorted(maps.Keys(keys))
}

func annotationsApart(keys []string, stored, pod map[string]string, source string) string {
	for _, key := range keys {
		want, expected := stored[key]
		got, present := pod[key]
		if expected != present || want != got {
			return fmt.Sprintf("has the annotation %s=%s, where %s has %s",
				key, annotationValue(got, present), source, annotationValue(want, expected))
		}
	}
	return ""
}

func annotationValue(value string, present bool) string {
	if present {
		return orEmpty(value)
	}
	return "nothing"
}

// containersByName are a pod's containers by name, init containers
// included.
func containersByName(pod *corev1.Pod) map[string]*corev1.Container {
	out := make(map[string]*corev1.Container, len(pod.Spec.InitContainers)+len(pod.Spec.Containers))
	for i := range pod.Spec.InitContainers {
		out[pod.Spec.InitContainers[i].Name] = &pod.Spec.InitContainers[i]
	}
	for i := range pod.Spec.Containers {
		out[pod.Spec.Containers[i].Name] = &pod.Spec.Containers[i]
	}
	return out
}

// envApart reads the env values a template sets for one container against
// the pod's container of that name, and says how the first differs. A name
// the renderer owns is left out. A pod that lacks the container sets none.
func (w *labelWatch) envApart(name string, want map[string]string, container *corev1.Container) string {
	set := map[string]string{}
	if container != nil {
		for _, env := range container.Env {
			if env.ValueFrom == nil {
				set[env.Name] = env.Value
			}
		}
	}
	for _, key := range slices.Sorted(maps.Keys(want)) {
		if strings.HasPrefix(key, rendererEnvPrefix) {
			continue
		}
		w.read.env++
		if got, has := set[key]; !has || got != want[key] {
			return fmt.Sprintf("has the env %s of container %s at %s, where the stored revision has %s", key, name, orNothing(got), orEmpty(want[key]))
		}
	}
	return ""
}

// requestsApart reads the resource requests a template sets for one
// container against the pod's container of that name, and says how the
// first differs. Two requests are equal when they are the same amount.
func (w *labelWatch) requestsApart(name string, want corev1.ResourceList, container *corev1.Container) string {
	var set corev1.ResourceList
	if container != nil {
		set = container.Resources.Requests
	}
	for _, what := range slices.Sorted(maps.Keys(want)) {
		w.read.requests++
		wanted := want[what]
		got, has := set[what]
		if !has {
			return fmt.Sprintf("has the request for %s of container %s at nothing, where the stored revision has %s", what, name, wanted.String())
		}
		if got.Cmp(wanted) != 0 {
			return fmt.Sprintf("has the request for %s of container %s at %s, where the stored revision has %s", what, name, got.String(), wanted.String())
		}
	}
	return ""
}

// firstApart is the first key of want, in order, at which got has another
// value, with both values. skip names the keys that are left out.
func firstApart(want, got map[string]string, skip func(key string) bool) (key, wanted, had string, differs bool) {
	for _, at := range slices.Sorted(maps.Keys(want)) {
		if skip != nil && skip(at) {
			continue
		}
		if got[at] != want[at] {
			return at, want[at], got[at], true
		}
	}
	return "", "", "", false
}

// whatAPodRuns is what the count reads of a pod beside its stored
// revision: the image, the literal env values and the resource requests of
// every container, each under the words a finding names it by.
func whatAPodRuns(pod *corev1.Pod) map[string]string {
	runs := map[string]string{}
	for _, container := range slices.Concat(pod.Spec.InitContainers, pod.Spec.Containers) {
		runs["the image of container "+container.Name] = container.Image
		for _, env := range container.Env {
			if env.ValueFrom == nil && !strings.HasPrefix(env.Name, rendererEnvPrefix) {
				runs[fmt.Sprintf("the env %s of container %s", env.Name, container.Name)] = env.Value
			}
		}
		for resource, quantity := range container.Resources.Requests {
			runs[fmt.Sprintf("the request for %s of container %s", resource, container.Name)] = quantity.String()
		}
	}
	return runs
}

// orNothing is a value as a finding words it, an empty one included.
func orNothing(value string) string {
	if value == "" {
		return "nothing"
	}
	return value
}

// orEmpty is a value a template sets as a finding words it. A template may
// set a name to the empty value, which is not the same as setting nothing.
func orEmpty(value string) string {
	if value == "" {
		return "the empty value"
	}
	return value
}

// podsApartKinds are the kinds of step behind a listed pod, by the key the
// list file names each with.
var podsApartKinds = map[string]string{}

// podsApart lists the walks whose recording shows a pod that runs
// something else than its revision label names.
var podsApart = &findingsList{File: "pods-apart-from-their-revision-label.tsv", Kinds: podsApartKinds}

func init() {
	heldReadings.Declare(heldReading{
		Reading: "F label-template-mismatch", Probe: "TestNoWalkRunsAPodApartFromItsRevisionLabel", By: "labelRead.says",
		Counts: "reads every pod that stands, on every tick, against the revision its revision-hash label names: the image of every " +
			"container, the env values the template sets by a literal, its resource requests and its labels and annotations, for the " +
			"leader's template and the worker's. An annotation set by any stored revision must match the pod's own revision in " +
			"both presence and value. The first pod seen under the same label and runner name stands in for a revision not in view, and is read beside " +
			"a stored one. A pod apart from either fails. A walk is listed when the count read a labelled pod on it. The count reads " +
			"a request only on a walk whose template sets one, so it is proof for an edit of a request on such a walk alone.",
		Counted: rolloutspec.CountedEveryTick, Limit: rolloutspec.HeldForAnyCase,
		Walks: func() []string {
			return podsApart.HeldWithout("", walksAsked(func(r *observedReplay) bool { return r.labels.held > 0 }))
		},
		Named: podsApart.Names, Refuses: labelRefusesOneTick,
	})
}

// TestNoWalkRunsAPodApartFromItsRevisionLabel reads every walk of the lane
// on every tick. Every pod that stands runs what the revision of its
// revision-hash label names.
func TestNoWalkRunsAPodApartFromItsRevisionLabel(t *testing.T) {
	eachObservedReplay(t, func(t *testing.T, tc loaded, r *observedReplay) {
		podsApart.HoldWalk(t, tc.name, r.labels.says())
		for _, unread := range templateEntriesUnread(tc.scenario.Initial.Spec, r.labels) {
			t.Error(unread)
		}
	})
	// The list and the summary are read off the whole corpus, whichever
	// walks a -run pattern picked above.
	podsApart.HoldToWalks(t, walkNames(t))
	var sum rolloutspec.CountTally
	envWalks, requestWalks := 0, 0
	for _, r := range observedCorpus(t) {
		if r.err != nil {
			continue
		}
		sum.Add(r.labels.held, r.labels.stored, r.labels.againstFirst, r.labels.unlabelled, r.labels.env, r.labels.requests,
			r.labels.workerEnv, r.labels.workerRequests)
		if r.labels.env > 0 {
			envWalks++
		}
		if r.labels.requests > 0 {
			requestWalks++
		}
	}
	t.Logf("pods under their revision label: %d walks read, %d with a labelled pod and %d with none; "+
		"%d pods read tick by tick, %d of them against a stored revision and %d against the first pod seen under their label; "+
		"%d env values of stored revisions read on %d walks, %d of them on a worker, and %d resource requests on %d walks, "+
		"%d of them on a worker; "+
		"%d pods stand with no revision label and are not read; %d walks are listed with a pod apart from its label",
		sum.Walks, sum.Asked, sum.Walks-sum.Asked, sum.Of[0], sum.Of[1], sum.Of[2], sum.Of[4], envWalks, sum.Of[6], sum.Of[5], requestWalks, sum.Of[7],
		sum.Of[3], len(podsApart.Names()))
	if slices.Contains([]int{sum.Of[1], sum.Of[2], sum.Of[4], sum.Of[5], sum.Of[6], sum.Of[7]}, 0) {
		t.Fatalf("the count read %d pods against a stored revision and %d against the first pod under their label, %d env values "+
			"and %d resource requests of stored revisions, and %d env values and %d resource requests on a worker: one of the six "+
			"is nothing, so part of the count reads nothing", sum.Of[1], sum.Of[2], sum.Of[4], sum.Of[5], sum.Of[6], sum.Of[7])
	}
}

// templateEntriesUnread says which entries of a walk's first template the
// count read on none of the walk's pods: its env values and its resource
// requests, on any pod and on a worker. Every pod a walk starts with
// carries the first template, so a count that reads an entry on none of
// them reads half a template there.
func templateEntriesUnread(spec replay.SpecState, read labelRead) []string {
	setsEnv := false
	for name := range spec.Env {
		setsEnv = setsEnv || !strings.HasPrefix(name, rendererEnvPrefix)
	}
	var out []string
	unread := func(set bool, what string, entries, pods int, whose string) {
		if set && pods > 0 && entries == 0 {
			out = append(out, fmt.Sprintf("the first template sets %s, and the count read none on the %d %s", what, pods, whose))
		}
	}
	unread(setsEnv, "an env value", read.env, read.stored, "pod(s) it read against a stored revision")
	unread(len(spec.Requests) > 0, "a resource request", read.requests, read.stored, "pod(s) it read against a stored revision")
	unread(setsEnv, "an env value", read.workerEnv, read.workers, "worker(s) it read against a worker's template")
	unread(len(spec.Requests) > 0, "a resource request", read.workerRequests, read.workers, "worker(s) it read against a worker's template")
	return out
}
