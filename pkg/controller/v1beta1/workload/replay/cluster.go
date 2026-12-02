package replay

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stypes "k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	schedulingv1alpha1 "sigs.k8s.io/scheduler-plugins/apis/scheduling/v1alpha1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/drain"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay/runner"
)

// podLifecycleFinalizer keeps a deleted pod as a Terminating object until
// the scenario says it is gone. The engine's own delete therefore
// produces the two observations a real cluster produces — Terminating,
// then absent — instead of collapsing them into one.
const podLifecycleFinalizer = "replay.workload.ome.io/pod-lifecycle"

// podTeardown is a deletion the driver is holding open, as the engine has
// to see it. The fake client stamps a deletion timestamp off the wall
// clock, which no deadline measured on the injected clock can be compared
// against, so the driver records the instant the delete landed and the
// grace the request carried, and presents both on every read.
//
// kubeletStuck is the pod whose kubelet has stopped acknowledging the
// deletion: no finalizer holds it, nothing will ever remove it, and only a
// grace-zero delete gets the object out of the apiserver. It is the shape
// the force-delete escalation exists for, and the one shape a finalizer
// cannot stand in for — a finalizer-pinned pod classifies as
// foreign-finalizers and is report-only.
type podTeardown struct {
	at           time.Time
	grace        int64
	kubeletStuck bool
}

// sliceNameFor is the single EndpointSlice the driver keeps per Service.
// One slice per Service is enough: the drain and rotation checks read
// endpoints, not slice topology.
func sliceNameFor(serviceName string) string {
	return serviceName + "-replay"
}

// routedServiceForPod names the per-revision routed Service a pod is
// published through, resolved exactly as the engine resolves it for the
// same pod. A pod with no revision hash has none, and neither does a gang
// worker: workers serve no customer traffic and are never members of the
// routed Service.
func (d *driver) routedServiceForPod(pod *corev1.Pod) string {
	hash := pod.Labels[query.LabelRevisionHash]
	if hash == "" || pod.Labels[query.LabelRunner] == "worker" {
		return ""
	}
	return query.PerRevisionServiceName(d.opts.OwnerName, d.opts.Component, hash)
}

// routingViewsFor lists the Services a pod's endpoint is published in.
// The per-revision routed Service is what the drain gate and the
// source-rotation report read; the Component's headless Service is what
// the status aggregate counts available pods from. A pod in rotation is
// in both, so the driver writes both.
func (d *driver) routingViewsFor(pod *corev1.Pod) []string {
	views := []string{query.HeadlessServiceName(d.opts.OwnerName, d.opts.Component)}
	if routed := d.routedServiceForPod(pod); routed != "" {
		views = append(views, routed)
	}
	return views
}

// pendingRejection is an injected apiserver refusal owed to the next
// matching write.
type pendingRejection struct {
	verb      string
	resource  string
	remaining int
	err       error
	label     string
}

func (r *pendingRejection) matches(verb, resource string) bool {
	return r.remaining != 0 && r.verb == verb && r.resource == resource
}

// takeRejection consumes the first injected refusal matching a write the
// ENGINE issued. A driver-staged write is the scenario's own hand: letting
// it consume a refusal armed for the engine would silently disarm the
// scenario and the trace would show the engine succeeding against a quota
// it never met.
func (d *driver) takeRejection(verb string, obj client.Object) (error, string) {
	if d.quiet {
		return nil, ""
	}
	resource := resourceOf(obj)
	for _, rejection := range d.rejections {
		if !rejection.matches(verb, resource) {
			continue
		}
		if rejection.remaining > 0 {
			rejection.remaining--
		}
		return rejection.err, rejection.label
	}
	return nil, ""
}

// createRejectionEffect applies what a refused create says about the
// cluster: an AlreadyExists answer means the name is taken, so the pod
// the engine rendered lands as the earlier writer's object, observed by
// the watch like any create. Every other refusal leaves the cluster alone.
func (d *driver) createRejectionEffect(ctx context.Context, c client.WithWatch, obj client.Object, err error) error {
	pod, isPod := obj.(*corev1.Pod)
	if !isPod || !apierrors.IsAlreadyExists(err) {
		return err
	}
	if cerr := c.Create(ctx, pod); cerr != nil {
		return fmt.Errorf("replay: land pod %s behind an already-exists refusal: %w", pod.Name, cerr)
	}
	index, ierr := instanceIndexOf(pod)
	if ierr != nil {
		return ierr
	}
	d.expectations.ObservedCreate(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, index)
	return err
}

// rejectionEffect applies what a refusal says about the cluster before it
// is returned: a NotFound answer means the object is gone, so a pod the
// engine was writing to leaves the apiserver as if the scenario had
// deleted it. Every other refusal leaves the cluster as it was.
func (d *driver) rejectionEffect(ctx context.Context, obj client.Object, err error) error {
	pod, isPod := obj.(*corev1.Pod)
	if !isPod || !apierrors.IsNotFound(err) {
		return err
	}
	if rerr := d.removePod(ctx, pod.Name); rerr != nil && !apierrors.IsNotFound(rerr) {
		return fmt.Errorf("replay: remove pod %s behind a not-found refusal: %w", pod.Name, rerr)
	}
	return err
}

// resourceOf names the resource a scenario arms a rejection against. It is
// derived from the Go type rather than from TypeMeta, which controller-
// runtime leaves empty on typed objects, so every kind the driver can see
// gets the same predictable plural.
func resourceOf(obj client.Object) string {
	t := reflect.TypeOf(obj)
	for t != nil && t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	if t == nil {
		return "unknown"
	}
	return strings.ToLower(t.Name()) + "s"
}

// kindOf names the object in a trace line.
func kindOf(obj client.Object) string {
	switch obj.(type) {
	case *corev1.Pod:
		return "pod"
	case *schedulingv1alpha1.PodGroup:
		return "podgroup"
	case *discoveryv1.EndpointSlice:
		return "endpointslice"
	case *corev1.Service:
		return "service"
	default:
		gvk := obj.GetObjectKind().GroupVersionKind()
		if gvk.Kind != "" {
			return strings.ToLower(gvk.Kind)
		}
		return "object"
	}
}

// traced reports whether an object's writes belong in the trace. The
// owner status is recorded through the row store and the revisions are
// the driver's own bookkeeping, so neither is repeated here.
func (d *driver) traced(obj client.Object) bool {
	if d.quiet {
		return false
	}
	return tracedKind(obj)
}

func tracedKind(obj client.Object) bool {
	switch obj.(type) {
	case *corev1.Pod, *schedulingv1alpha1.PodGroup:
		return true
	default:
		return false
	}
}

// staging runs a driver-side write with recording suppressed: the
// scenario event that caused it is already the trace line for it, and
// re-recording the driver's own hand as an engine effect would make a
// golden unreadable.
func (d *driver) staging(write func() error) error {
	d.quiet = true
	defer func() { d.quiet = false }()
	return write()
}

// deleteObject performs one delete against the fake apiserver and returns
// what the trace adds to the delete's line. A grace-zero delete, the
// escalation's own, removes a pod at once, as the apiserver removes an
// object it does not wait for a kubelet to release; the driver's finalizer
// stands in for that kubelet and does not survive it. A pod that is already
// terminating keeps its object on every other delete, and a delete that
// names a shorter grace than the pod shows moves its deletion time, as the
// apiserver moves it. That holds for a pod whose kubelet is gone too, which
// the driver holds rather than a finalizer. Every other delete goes to the
// client untouched, and a pod that survives it has the instant it began
// terminating recorded.
func (d *driver) deleteObject(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) (string, error) {
	pod, isPod := obj.(*corev1.Pod)
	if !isPod {
		return "", c.Delete(ctx, obj, opts...)
	}
	if zeroGrace(opts) {
		return "", d.reapStuckPod(ctx, pod.Name)
	}
	hold := d.terminating[pod.Name]
	if hold != nil && hold.kubeletStuck {
		return d.shortenTeardown(hold, opts), nil
	}
	if err := c.Delete(ctx, obj, opts...); err != nil {
		return "", err
	}
	if hold != nil {
		return d.shortenTeardown(hold, opts), nil
	}
	return "", d.recordTeardown(ctx, c, pod.Name, opts)
}

// shortenTeardown applies one more delete to a pod that is already
// terminating, the way the apiserver does. A delete that names a shorter
// grace than the pod shows moves the deletion time to the first request's
// instant plus the new grace, and the pod shows the new grace. When that
// instant is already behind the clock, the deletion time is the clock and
// the pod shows a grace of 1 s. A delete that names no grace, or one no
// shorter, changes nothing. It returns what the trace says of the move,
// empty when there is none.
func (d *driver) shortenTeardown(hold *podTeardown, opts []client.DeleteOption) string {
	grace := requestedGrace(opts)
	if grace == nil || *grace >= hold.grace {
		return ""
	}
	before := hold.at
	at, shown := before.Add(time.Duration(*grace-hold.grace)*time.Second), *grace
	if now := d.clock.Now(); at.Before(now) {
		at, shown = now, 1
	}
	hold.at, hold.grace = at, shown
	return " deletionTime=" + d.norm.at(before) + "→" + d.norm.at(at)
}

// recordTeardown notes what a pod that outlived its delete is terminating
// against: the deletion instant on the injected clock, which the apiserver
// computes as the request time plus the grace the pod is owed, and the
// grace itself. A pod the delete really removed has nothing to record.
func (d *driver) recordTeardown(ctx context.Context, c client.WithWatch, name string, opts []client.DeleteOption) error {
	stored := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	if err := c.Get(ctx, key, stored); err != nil {
		return client.IgnoreNotFound(err)
	}
	if stored.DeletionTimestamp == nil || d.terminating[name] != nil {
		return nil
	}
	grace := graceSeconds(opts, podGracePeriod(stored))
	d.terminating[name] = &podTeardown{
		at:    d.clock.Now().Add(time.Duration(grace) * time.Second),
		grace: grace,
	}
	return nil
}

// reapStuckPod completes the removal of a pod on a grace-zero delete: the
// escalation's delete is what a real apiserver honors without waiting for
// a kubelet, so the object leaves exactly as the scenario's own
// pod.deleted would take it out.
func (d *driver) reapStuckPod(ctx context.Context, name string) error {
	delete(d.terminating, name)
	return d.staging(func() error { return d.removePodNow(ctx, name) })
}

// When deletion waits for the kubelet, OME sees the pod's Kubernetes
// finalizers. The fake client also needs its own finalizer to keep the pod visible.
func (d *driver) showTeardown(pod *corev1.Pod) {
	hold := d.terminating[pod.Name]
	if hold == nil {
		return
	}
	at := metav1.NewTime(hold.at)
	pod.DeletionTimestamp = &at
	grace := hold.grace
	pod.DeletionGracePeriodSeconds = &grace
	if hold.kubeletStuck || d.kubeletRemovals[pod.UID] {
		pod.Finalizers = withoutLifecycleFinalizer(pod.Finalizers)
	}
}

// hideTeardown puts the stored deletion metadata back on an object read
// through showTeardown, so a whole-object write carries what the fake
// apiserver holds rather than what the driver displayed — the deletion
// timestamp is immutable there, and the finalizer is what keeps the object
// alive at all.
func (d *driver) hideTeardown(ctx context.Context, c client.Reader, obj client.Object) {
	pod, ok := obj.(*corev1.Pod)
	if !ok || d.terminating[pod.Name] == nil {
		return
	}
	stored := &corev1.Pod{}
	if err := c.Get(ctx, client.ObjectKeyFromObject(pod), stored); err != nil {
		return
	}
	pod.DeletionTimestamp = stored.DeletionTimestamp
	pod.DeletionGracePeriodSeconds = stored.DeletionGracePeriodSeconds
	pod.Finalizers = stored.Finalizers
}

func withoutLifecycleFinalizer(finalizers []string) []string {
	kept := make([]string, 0, len(finalizers))
	for _, f := range finalizers {
		if f != podLifecycleFinalizer {
			kept = append(kept, f)
		}
	}
	if len(kept) == 0 {
		return nil
	}
	return kept
}

// graceSeconds reads the grace a delete request names, falling back to the
// pod's own when it names none.
func graceSeconds(opts []client.DeleteOption, fallback int64) int64 {
	if grace := requestedGrace(opts); grace != nil {
		return *grace
	}
	return fallback
}

// zeroGrace reports whether a delete asks for immediate removal, which is
// the request a wedged pod only ever leaves the apiserver on.
func zeroGrace(opts []client.DeleteOption) bool {
	grace := requestedGrace(opts)
	return grace != nil && *grace == 0
}

func requestedGrace(opts []client.DeleteOption) *int64 {
	options := &client.DeleteOptions{}
	for _, opt := range opts {
		opt.ApplyToDelete(options)
	}
	return options.GracePeriodSeconds
}

// podGracePeriod is the termination grace the pod itself asks for. A
// fixture that names none terminates at the instant of the request, which
// is what a scenario's overdue slack is then measured from.
func podGracePeriod(pod *corev1.Pod) int64 {
	if pod.Spec.TerminationGracePeriodSeconds == nil {
		return 0
	}
	return *pod.Spec.TerminationGracePeriodSeconds
}

func (d *driver) interceptors() interceptor.Funcs {
	return interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			if err := c.Get(ctx, key, obj, opts...); err != nil {
				return err
			}
			if pod, ok := obj.(*corev1.Pod); ok {
				d.showTeardown(pod)
			}
			return nil
		},
		List: func(ctx context.Context, c client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, isQuota := list.(*corev1.ResourceQuotaList); isQuota {
				if err := d.publishQuotaUsage(ctx, c); err != nil {
					return err
				}
			}
			if err := c.List(ctx, list, opts...); err != nil {
				return err
			}
			if pods, ok := list.(*corev1.PodList); ok {
				for i := range pods.Items {
					d.showTeardown(&pods.Items[i])
				}
			}
			return nil
		},
		Create: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			// The apiserver writes creationTimestamp on every object it
			// admits and the fake client writes none. The engine reads the
			// target revision's creation time to place a failure record
			// before or after the revision being rolled, so a revision
			// minted without one would hold every fresh set behind the
			// record of a set an older revision lost.
			if rev, ok := obj.(*appsv1.ControllerRevision); ok && rev.CreationTimestamp.IsZero() {
				rev.CreationTimestamp = metav1.NewTime(d.clock.Now())
			}
			if pod, ok := obj.(*corev1.Pod); ok {
				if err := runner.AdmitReadinessProbes(pod); err != nil {
					return err
				}
				// Pod names are stable and reused, so a successor starts
				// from no teardown of its own.
				delete(d.terminating, pod.Name)
				pod.Generation = 1
				pod.Finalizers = append(pod.Finalizers, podLifecycleFinalizer)
				// The apiserver stamps creationTimestamp on admission and
				// the fake client does not. Every age the engine measures
				// off a pod — the stuck-pod grace above all — reads zero
				// without one, so a pod that never got one can never be
				// stuck however far the clock moves.
				if pod.CreationTimestamp.IsZero() {
					pod.CreationTimestamp = metav1.NewTime(d.clock.Now())
				}
				// The apiserver assigns a UID on admission and the engine
				// refuses to act on a pod without one; the fake client
				// assigns none, so the driver stands in for that.
				if pod.UID == "" {
					d.podUIDs++
					pod.UID = k8stypes.UID(fmt.Sprintf("pod-uid-%d", d.podUIDs))
					d.norm.uid(string(pod.UID))
				}
			}
			if err, label := d.takeRejection("create", obj); err != nil {
				if d.traced(obj) {
					d.trace.object(kindOf(obj), "create-rejected", obj.GetName(), "rejection="+label)
				}
				return d.createRejectionEffect(ctx, c, obj, err)
			}
			if err := d.quotaRefusal(ctx, c, obj); err != nil {
				d.trace.object(kindOf(obj), "create-rejected", obj.GetName(), "rejection=quota")
				return err
			}
			marked, err := d.markUnschedulable(ctx, obj)
			if err != nil {
				return err
			}
			if err := c.Create(ctx, obj, opts...); err != nil {
				if d.traced(obj) {
					d.trace.object(kindOf(obj), "create-failed", obj.GetName(), "err="+err.Error())
				}
				return err
			}
			if d.traced(obj) {
				d.trace.object(kindOf(obj), "create", obj.GetName(), d.createDetail(obj))
				if marked != "" {
					d.trace.object(kindOf(obj), "marked-unschedulable", obj.GetName(), marked)
				}
				if pod, ok := obj.(*corev1.Pod); ok {
					d.tickPodWrites = append(d.tickPodWrites, PodWrite{Verb: "create", Pod: pod.DeepCopy()})
				}
			}
			if pod, ok := obj.(*corev1.Pod); ok {
				// The pod watch confirms a create as soon as the object
				// exists; the driver has no informer, so the create is its
				// own observation.
				index, err := instanceIndexOf(pod)
				if err != nil {
					return err
				}
				d.expectations.ObservedCreate(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, index)
			}
			return nil
		},
		Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
			if err, label := d.takeRejection("delete", obj); err != nil {
				if d.traced(obj) {
					d.trace.object(kindOf(obj), "delete-rejected", obj.GetName(), "rejection="+label)
				}
				return d.rejectionEffect(ctx, obj, err)
			}
			moved, err := d.deleteObject(ctx, c, obj, opts...)
			if err != nil {
				if d.traced(obj) {
					d.trace.object(kindOf(obj), "delete-failed", obj.GetName(), "err="+err.Error())
				}
				return err
			}
			if d.traced(obj) {
				d.trace.object(kindOf(obj), "delete", obj.GetName(), deleteDetail(opts)+moved)
			}
			return nil
		},
		Update: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
			return d.recordWrite(ctx, obj, "update", "update", func() error {
				d.hideTeardown(ctx, c, obj)
				return c.Update(ctx, obj, opts...)
			})
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			return d.recordWrite(ctx, obj, "patch", "patch", func() error { return c.Patch(ctx, obj, patch, opts...) })
		},
		SubResourceUpdate: func(ctx context.Context, c client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
			return d.recordWrite(ctx, obj, subResource+"-update", "update", func() error {
				return c.SubResource(subResource).Update(ctx, obj, opts...)
			})
		},
		SubResourcePatch: func(ctx context.Context, c client.Client, subResource string, obj client.Object, patch client.Patch, opts ...client.SubResourcePatchOption) error {
			return d.recordWrite(ctx, obj, subResource+"-patch", "patch", func() error {
				return c.SubResource(subResource).Patch(ctx, obj, patch, opts...)
			})
		},
	}
}

// recordWrite runs one mutating write and records the fields of the
// object it actually changed, so a trace shows the effect rather than the
// patch encoding.
// recordWrite runs one mutating write and records the fields of the object
// it actually changed, so a trace shows the effect rather than the patch
// encoding. verb labels the trace line; baseVerb is what a scenario arms a
// rejection against, so a status patch and a spec patch are both refused by
// `verb: patch`. The rejection check runs for every kind, traced or not.
func (d *driver) recordWrite(ctx context.Context, obj client.Object, verb, baseVerb string, write func() error) error {
	traced := d.traced(obj)
	var before *corev1.Pod
	if traced {
		before = d.snapshotPod(ctx, obj)
	}
	if err, label := d.takeRejection(baseVerb, obj); err != nil {
		if traced {
			d.trace.object(kindOf(obj), verb+"-rejected", obj.GetName(), "rejection="+label)
		}
		return d.rejectionEffect(ctx, obj, err)
	}
	if err := write(); err != nil {
		if traced {
			d.trace.object(kindOf(obj), verb+"-failed", obj.GetName(), "err="+err.Error())
		}
		return err
	}
	if !traced {
		return nil
	}
	after := d.snapshotPod(ctx, obj)
	d.trace.object(kindOf(obj), verb, obj.GetName(), d.podWriteDiff(before, after))
	if after != nil {
		record := PodWrite{Verb: verb, Pod: after}
		if before != nil && before.UID != "" && before.UID == after.UID {
			record.PreviousRevision = before.Labels[query.LabelRevisionHash]
			d.rememberImagePatch(before, after)
		}
		d.tickPodWrites = append(d.tickPodWrites, record)
	}
	return nil
}

// snapshotPod reads the stored form of a pod so a write can be described
// by what it changed. Non-pod objects have no snapshot.
func (d *driver) snapshotPod(ctx context.Context, obj client.Object) *corev1.Pod {
	if _, ok := obj.(*corev1.Pod); !ok {
		return nil
	}
	stored := &corev1.Pod{}
	if err := d.cli.Get(ctx, client.ObjectKeyFromObject(obj), stored); err != nil {
		return nil
	}
	return stored
}

func (d *driver) createDetail(obj client.Object) string {
	pod, ok := obj.(*corev1.Pod)
	if !ok {
		return ""
	}
	detail := fmt.Sprintf("revision=%s incarnation=%s ordinal=%s",
		orNil(pod.Labels[query.LabelRevisionHash]),
		orNil(pod.Labels[query.LabelInstanceIncarnation]),
		orNil(pod.Labels[query.LabelPodOrdinal]))
	// A pod rendered from a stored revision is the one case where the
	// revision label alone does not say what the pod runs, so the image
	// is printed when it is not the one the spec currently renders.
	if len(pod.Spec.Containers) > 0 && pod.Spec.Containers[0].Image != d.renderedImage() {
		detail += " image=" + pod.Spec.Containers[0].Image
	}
	return detail
}

// renderedImage is the image the spec currently renders: the pinned
// rollback revision's while a rollback is in force, else the spec's.
func (d *driver) renderedImage() string {
	if d.rollbackImage != "" {
		return d.rollbackImage
	}
	return d.podTemplate(d.spec.Image).Containers[0].Image
}

func deleteDetail(opts []client.DeleteOption) string {
	options := &client.DeleteOptions{}
	for _, opt := range opts {
		opt.ApplyToDelete(options)
	}
	grace := "default"
	if options.GracePeriodSeconds != nil {
		grace = strconv.FormatInt(*options.GracePeriodSeconds, 10)
	}
	detail := "grace=" + grace
	if options.Preconditions != nil && options.Preconditions.UID != nil {
		detail += " uidPrecondition=set"
	}
	return detail
}

// podWriteDiff names every field of a pod the engine's write changed, with
// the values it changed them to. The values matter: the in-place roll keys
// its convergence on the exact contents of the image-transition annotation,
// and an image patch that lands the wrong tag differs from one that lands
// the right one only by its value.
//
// The serving condition is reported by status and never by its transition
// time: the engine stamps that from the wall clock, so recording it would
// make every trace differ from the last.
func (d *driver) podWriteDiff(before, after *corev1.Pod) string {
	if before == nil || after == nil {
		return ""
	}
	var parts []string
	if images(before) != images(after) {
		parts = append(parts, fmt.Sprintf("images=%s→%s", images(before), images(after)))
	}
	if from, to := conditionValue(before, query.ServingConditionType), conditionValue(after, query.ServingConditionType); from != to {
		parts = append(parts, fmt.Sprintf("serving=%s→%s", from, to))
	}
	if diff := d.mapDiff(before.Labels, after.Labels); diff != "" {
		parts = append(parts, "labels="+diff)
	}
	if diff := d.mapDiff(before.Annotations, after.Annotations); diff != "" {
		parts = append(parts, "annotations="+diff)
	}
	if diff := d.mapDiff(envOf(before), envOf(after)); diff != "" {
		parts = append(parts, "env="+diff)
	}
	if from, to := schedulingGates(before), schedulingGates(after); from != to {
		parts = append(parts, fmt.Sprintf("schedulingGates=%s→%s", from, to))
	}
	if from, to := listValue(before.Finalizers), listValue(after.Finalizers); from != to {
		parts = append(parts, fmt.Sprintf("finalizers=%s→%s", from, to))
	}
	if len(parts) == 0 {
		return "unchanged-fields"
	}
	return strings.Join(parts, " ")
}

// mapDiff renders every key a write added, removed or rewrote, with both
// values, normalized so a revision name inside a value reads as its token.
func (d *driver) mapDiff(before, after map[string]string) string {
	keys := map[string]struct{}{}
	for k, v := range after {
		if old, had := before[k]; !had || old != v {
			keys[k] = struct{}{}
		}
	}
	for k := range before {
		if _, ok := after[k]; !ok {
			keys[k] = struct{}{}
		}
	}
	if len(keys) == 0 {
		return ""
	}
	ordered := make([]string, 0, len(keys))
	for k := range keys {
		ordered = append(ordered, k)
	}
	sort.Strings(ordered)
	parts := make([]string, 0, len(ordered))
	for _, k := range ordered {
		parts = append(parts, fmt.Sprintf("%s:%s→%s", k,
			d.norm.text(valueOrNil(before, k)), d.norm.text(valueOrNil(after, k))))
	}
	return "[" + strings.Join(parts, " ") + "]"
}

func valueOrNil(m map[string]string, key string) string {
	if v, ok := m[key]; ok {
		return v
	}
	return "nil"
}

// envOf flattens every container's environment into one keyed view, so an
// injected or rewritten variable shows up as a keyed change rather than as
// a whole-spec rewrite.
func envOf(pod *corev1.Pod) map[string]string {
	out := map[string]string{}
	for _, container := range pod.Spec.Containers {
		for _, env := range container.Env {
			value := env.Value
			if env.ValueFrom != nil {
				value = "(valueFrom)"
			}
			out[container.Name+"."+env.Name] = value
		}
	}
	return out
}

func schedulingGates(pod *corev1.Pod) string {
	names := make([]string, 0, len(pod.Spec.SchedulingGates))
	for _, gate := range pod.Spec.SchedulingGates {
		names = append(names, gate.Name)
	}
	return listValue(names)
}

func listValue(values []string) string {
	if len(values) == 0 {
		return "nil"
	}
	sorted := append([]string(nil), values...)
	sort.Strings(sorted)
	return "[" + strings.Join(sorted, ",") + "]"
}

// images renders the container images a pod's spec asks for.
func images(pod *corev1.Pod) string {
	parts := make([]string, 0, len(pod.Spec.Containers))
	for _, c := range pod.Spec.Containers {
		parts = append(parts, c.Name+"="+c.Image)
	}
	sort.Strings(parts)
	return strings.Join(parts, ",")
}

func conditionValue(pod *corev1.Pod, condType corev1.PodConditionType) string {
	for _, c := range pod.Status.Conditions {
		if c.Type == condType {
			return string(c.Status)
		}
	}
	return "absent"
}

// instanceIndexOf reads the Instance ordinal a pod is labelled with. A pod
// the engine rendered always carries it; a missing or unparsable label
// means the driver is about to attribute an expectation to the wrong
// Instance, which is worse than failing the run.
func instanceIndexOf(pod *corev1.Pod) (int32, error) {
	raw, ok := pod.Labels[query.LabelInstanceIdx]
	if !ok {
		return 0, fmt.Errorf("replay: pod %s carries no %s label", pod.Name, query.LabelInstanceIdx)
	}
	idx, err := strconv.ParseInt(raw, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("replay: pod %s has an unparsable %s label %q: %w", pod.Name, query.LabelInstanceIdx, raw, err)
	}
	return int32(idx), nil
}

// patchPod applies a driver-side mutation to a stored pod. Driver writes
// bypass the interceptor's recording: they are the scenario speaking, and
// the scenario is already in the trace.
func (d *driver) patchPod(ctx context.Context, name string, mutate func(*corev1.Pod)) error {
	return d.staging(func() error { return d.patchPodNow(ctx, name, mutate) })
}

func (d *driver) patchPodNow(ctx context.Context, name string, mutate func(*corev1.Pod)) error {
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		return fmt.Errorf("replay: get pod %s: %w", name, err)
	}
	mutate(pod)
	// Pods carry a status subresource, so the spec/metadata write and the
	// status write are two calls and the second has to carry the mutated
	// status onto the object the first one left behind.
	desired := *pod.Status.DeepCopy()
	if err := d.cli.Update(ctx, pod); err != nil {
		return fmt.Errorf("replay: update pod %s: %w", name, err)
	}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		return fmt.Errorf("replay: re-read pod %s: %w", name, err)
	}
	pod.Status = desired
	if err := d.cli.Status().Update(ctx, pod); err != nil {
		return fmt.Errorf("replay: update pod status %s: %w", name, err)
	}
	return nil
}

// removePod completes a deletion: the finalizer comes off and the object
// leaves the apiserver, which is the observation the engine waits for.
func (d *driver) removePod(ctx context.Context, name string) error {
	return d.staging(func() error { return d.removePodNow(ctx, name) })
}

func (d *driver) removePodNow(ctx context.Context, name string) error {
	// The object is about to leave the apiserver, so whatever the driver
	// was holding its deletion open with goes with it.
	delete(d.terminating, name)
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: name}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		return fmt.Errorf("replay: get pod %s: %w", name, err)
	}
	index, err := instanceIndexOf(pod)
	if err != nil {
		return err
	}
	// A pod that leaves the apiserver leaves every Service that published
	// it; the endpoints go first, because the object the routed Service is
	// resolved from is about to be gone.
	if err := d.setPodRotationNow(ctx, pod, false); err != nil {
		return err
	}
	pod.Finalizers = nil
	if err := d.cli.Update(ctx, pod); err != nil {
		return fmt.Errorf("replay: clear finalizer on pod %s: %w", name, err)
	}
	if pod.DeletionTimestamp == nil {
		if err := d.cli.Delete(ctx, pod); err != nil {
			return fmt.Errorf("replay: delete pod %s: %w", name, err)
		}
	}
	d.expectations.ObservedDelete(d.opts.Namespace, d.opts.OwnerName, d.opts.Component, index)
	return nil
}

// setRotation adds or removes the pod's ready endpoint in every Service
// that publishes it.
func (d *driver) setRotation(ctx context.Context, podName string, ready bool) error {
	return d.staging(func() error { return d.setRotationNow(ctx, podName, ready) })
}

func (d *driver) setRotationNow(ctx context.Context, podName string, ready bool) error {
	pod := &corev1.Pod{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: podName}
	if err := d.cli.Get(ctx, key, pod); err != nil {
		return fmt.Errorf("replay: get pod %s for rotation: %w", podName, err)
	}
	return d.setPodRotationNow(ctx, pod, ready)
}

// setPodRotationNow takes the pod object rather than its name, for the
// one caller that rotates a pod out as part of removing it and so cannot
// read it back afterwards.
func (d *driver) setPodRotationNow(ctx context.Context, pod *corev1.Pod, ready bool) error {
	views := d.routingViewsFor(pod)
	for _, service := range views {
		if err := d.setEndpointNow(ctx, service, pod.Name, ready); err != nil {
			return err
		}
	}
	return d.pruneEndpointsOutsideViews(ctx, pod.Name, views)
}

// pruneEndpointsOutsideViews drops the pod from every Service that no
// longer publishes it. An in-place roll rewrites the pod's revision
// label, which moves it to a different per-revision routed Service; the
// endpoint it had in the old one is stale from that moment on.
func (d *driver) pruneEndpointsOutsideViews(ctx context.Context, podName string, views []string) error {
	slices := &discoveryv1.EndpointSliceList{}
	if err := d.cli.List(ctx, slices, client.InNamespace(d.opts.Namespace)); err != nil {
		return fmt.Errorf("replay: list endpointslices: %w", err)
	}
	for i := range slices.Items {
		service := slices.Items[i].Labels[discoveryv1.LabelServiceName]
		if service == "" || contains(views, service) {
			continue
		}
		if err := d.setEndpointNow(ctx, service, podName, false); err != nil {
			return err
		}
	}
	return nil
}

// A revision's Service can publish its first empty list before any pod becomes Ready.
func (d *driver) publishFirstEmptySlice(ctx context.Context, podName string) error {
	pod, err := d.getPod(ctx, podName)
	if err != nil {
		return err
	}
	name := d.routedServiceForPod(pod)
	if err := d.cli.Get(ctx, client.ObjectKey{Namespace: pod.Namespace, Name: name}, &corev1.Service{}); err != nil {
		return fmt.Errorf("read routing Service for pod %s: %w", podName, err)
	}
	return d.staging(func() error { return d.cli.Create(ctx, d.emptySlice(name)) })
}

func (d *driver) emptySlice(serviceName string) *discoveryv1.EndpointSlice {
	return &discoveryv1.EndpointSlice{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: d.opts.Namespace,
			Name:      sliceNameFor(serviceName),
			Labels:    map[string]string{discoveryv1.LabelServiceName: serviceName},
		},
		AddressType: discoveryv1.AddressTypeIPv4,
	}
}

func (d *driver) setEndpointNow(ctx context.Context, serviceName, podName string, ready bool) error {
	slice := &discoveryv1.EndpointSlice{}
	key := client.ObjectKey{Namespace: d.opts.Namespace, Name: sliceNameFor(serviceName)}
	err := d.cli.Get(ctx, key, slice)
	create := false
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("replay: get endpointslice: %w", err)
		}
		create = true
		slice = d.emptySlice(serviceName)
	}
	position := -1
	for i := range slice.Endpoints {
		ref := slice.Endpoints[i].TargetRef
		if ref != nil && ref.Name == podName {
			position = i
			break
		}
	}
	switch {
	case ready && position < 0:
		readyFlag := true
		slice.Endpoints = append(slice.Endpoints, discoveryv1.Endpoint{
			Addresses:  []string{"10.0.0.1"},
			Conditions: discoveryv1.EndpointConditions{Ready: &readyFlag},
			TargetRef:  &corev1.ObjectReference{Kind: "Pod", Namespace: d.opts.Namespace, Name: podName},
		})
	case ready:
		readyFlag := true
		slice.Endpoints[position].Conditions.Ready = &readyFlag
	case position >= 0:
		slice.Endpoints = append(slice.Endpoints[:position], slice.Endpoints[position+1:]...)
	default:
		return nil
	}
	sort.Slice(slice.Endpoints, func(i, j int) bool {
		return endpointName(slice.Endpoints[i]) < endpointName(slice.Endpoints[j])
	})
	if create {
		return d.cli.Create(ctx, slice)
	}
	return d.cli.Update(ctx, slice)
}

// routedRotation maps each pod name to the per-revision routed Service
// whose EndpointSlice publishes it as an available endpoint, read the way
// the engine reads rotation. The headless Service publishes every pod and
// says nothing about traffic, so its slice is left out.
func (d *driver) routedRotation(ctx context.Context) (map[string]string, error) {
	slices := &discoveryv1.EndpointSliceList{}
	if err := d.cli.List(ctx, slices, client.InNamespace(d.opts.Namespace)); err != nil {
		return nil, fmt.Errorf("replay: list endpointslices for rotation: %w", err)
	}
	headless := query.HeadlessServiceName(d.opts.OwnerName, d.opts.Component)
	routed := map[string]string{}
	for i := range slices.Items {
		service := slices.Items[i].Labels[discoveryv1.LabelServiceName]
		if service == "" || service == headless {
			continue
		}
		for _, ep := range slices.Items[i].Endpoints {
			if ep.TargetRef == nil || !drain.EndpointAvailable(ep) {
				continue
			}
			routed[ep.TargetRef.Name] = service
		}
	}
	return routed, nil
}

func endpointName(ep discoveryv1.Endpoint) string {
	if ep.TargetRef == nil {
		return ""
	}
	return ep.TargetRef.Name
}

func setPodCondition(pod *corev1.Pod, condType corev1.PodConditionType, status corev1.ConditionStatus, at time.Time) {
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type != condType {
			continue
		}
		if pod.Status.Conditions[i].Status == status {
			return
		}
		pod.Status.Conditions[i].Status = status
		pod.Status.Conditions[i].LastTransitionTime = metav1.NewTime(at)
		return
	}
	pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
		Type:               condType,
		Status:             status,
		LastTransitionTime: metav1.NewTime(at),
	})
	sort.Slice(pod.Status.Conditions, func(i, j int) bool {
		return pod.Status.Conditions[i].Type < pod.Status.Conditions[j].Type
	})
}

// setContainerStatusesReady mirrors the kubelet's running-container
// report for the pod's declared containers.
func (d *driver) setContainerStatusesReady(pod *corev1.Pod, now time.Time) {
	// The kubelet keeps a container's restart count, its last termination
	// and the start of its current run across readiness changes, so a
	// status already reported carries them into the Ready one.
	previous := make(map[string]corev1.ContainerStatus, len(pod.Status.ContainerStatuses))
	for _, cs := range pod.Status.ContainerStatuses {
		previous[cs.Name] = cs
	}
	statuses := make([]corev1.ContainerStatus, 0, len(pod.Spec.Containers))
	_, imagePatched := d.imagePatches[pod.UID]
	for _, c := range pod.Spec.Containers {
		prev, observed := previous[c.Name]
		cs := corev1.ContainerStatus{
			Name:  c.Name,
			Image: c.Image,
			Ready: true,
			State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(now)}},
		}
		// A passing probe on the same process keeps the image name the kubelet observed.
		if imagePatched && c.Name == d.containerName() && prev.State.Running != nil {
			cs.Image = prev.Image
		}
		if observed {
			cs.RestartCount = prev.RestartCount
			cs.LastTerminationState = prev.LastTerminationState
			if prev.State.Running != nil {
				cs.State = prev.State
			} else if prev.State.Waiting != nil && prev.LastTerminationState.Terminated != nil {
				cs.RestartCount++
			}
		}
		statuses = append(statuses, cs)
	}
	pod.Status.ContainerStatuses = statuses
}

// traceRecorder writes the engine's Kubernetes events into the trace.
type traceRecorder struct {
	trace *Trace
}

func (r *traceRecorder) Event(_ runtime.Object, eventtype, reason, message string) {
	r.trace.event(eventtype, reason, message)
}

func (r *traceRecorder) Eventf(_ runtime.Object, eventtype, reason, messageFmt string, args ...any) {
	r.trace.event(eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

func (r *traceRecorder) AnnotatedEventf(_ runtime.Object, _ map[string]string, eventtype, reason, messageFmt string, args ...any) {
	r.trace.event(eventtype, reason, fmt.Sprintf(messageFmt, args...))
}

var _ record.EventRecorder = (*traceRecorder)(nil)
