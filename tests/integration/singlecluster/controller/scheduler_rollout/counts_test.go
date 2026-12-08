package schedulerrollout

import (
	"context"
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/resourceversion"
	"k8s.io/apimachinery/pkg/util/sets"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"

	api "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type servingCounts map[api.ComponentType]int32

func publishedCounts(svc *api.InferenceService) servingCounts {
	counts := servingCounts{}
	for side, s := range svc.Status.Components {
		if s.Lifecycle != nil {
			counts[side] = s.Lifecycle.ServingReplicas
		}
	}
	return counts
}

type replicaCount struct {
	ctx             context.Context
	ready, previous int32
}

func (c replicaCount) possible() int32 {
	// A service can read either observation while the replica is publishing.
	if c.ctx != nil && c.ctx.Err() == nil {
		return max(c.previous, c.ready)
	}
	return c.ready
}

type serviceCountPass struct {
	ctx              context.Context
	limit, published servingCounts
	read             map[api.ComponentType]sets.Set[int32]
	lost             sets.Set[api.ComponentType]
	version          string
}

// After a gang loses a pod, the replica counts its pods on its next pass.
// The service may carry the old count until its next pass finishes copying the replica.
type countObservations struct {
	mu           sync.Mutex
	prefillWidth int
	replicas     map[api.ComponentType]replicaCount
	peak         servingCounts
	service      *serviceCountPass
	err          error
}

func (o *countObservations) sawPods(ctx context.Context, side api.ComponentType, ready int32) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.replicas == nil {
		o.replicas = make(map[api.ComponentType]replicaCount)
		o.peak = servingCounts{}
	}
	c := o.replicas[side]
	if c.ctx == nil || c.ctx.Done() != ctx.Done() {
		c.previous = c.ready
	}
	c.ctx, c.ready = ctx, ready
	o.replicas[side] = c
	o.peak[side] = max(o.peak[side], ready)
	if s := o.service; s != nil && s.ctx.Err() == nil {
		s.limit[side] = max(s.limit[side], ready)
	}
}

func (o *countObservations) sawEnoughPods(side api.ComponentType, n int32) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	return n <= o.peak[side]
}

func (o *countObservations) serviceRead(ctx context.Context, svc *api.InferenceService) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if s := o.service; s != nil && s.ctx.Err() == nil {
		return
	}
	o.checkFinished()
	limit := servingCounts{}
	lost := sets.New[api.ComponentType]()
	for side, c := range o.replicas {
		limit[side] = c.possible()
		if limit[side] < o.peak[side] {
			lost.Insert(side)
		}
	}
	next := &serviceCountPass{ctx: ctx, limit: limit, published: publishedCounts(svc), version: svc.ResourceVersion,
		read: make(map[api.ComponentType]sets.Set[int32]), lost: lost}
	if prev := o.service; prev != nil {
		// A pass that makes no write leaves the last stored count in place, even if its cache read is older.
		if order, err := resourceversion.CompareResourceVersion(prev.version, next.version); err == nil && order > 0 {
			next.published, next.version = prev.published, prev.version
		}
	}
	o.service = next
}

func (o *countObservations) readReplica(ctx context.Context, side api.ComponentType, n int32) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.service
	if s == nil || s.ctx.Done() != ctx.Done() {
		return
	}
	if s.read[side] == nil {
		s.read[side] = sets.New[int32]()
	}
	s.read[side].Insert(n)
}

func (o *countObservations) serviceWrote(svc *api.InferenceService) {
	o.mu.Lock()
	defer o.mu.Unlock()
	s := o.service
	if s == nil {
		return
	}
	counts := publishedCounts(svc)
	for side, n := range counts {
		if n > max(s.limit[side], s.published[side]) && o.err == nil {
			o.err = fmt.Errorf("%s at service version %s reports a serving count of %d. The previous count was %d and the replica observed %d ready gangs",
				side, svc.ResourceVersion, n, s.published[side], s.limit[side])
		}
	}
	s.published, s.version = counts, svc.ResourceVersion
}

func (o *countObservations) checkFinished() {
	s := o.service
	if s == nil || s.ctx.Err() == nil {
		return
	}
	for side, n := range s.published {
		if n > s.limit[side] && o.err == nil {
			o.err = fmt.Errorf("%s at service version %s still reports a serving count of %d after the replica and service passes. The replica saw %d complete ready gangs",
				side, s.version, n, s.limit[side])
		}
	}
	for side, counts := range s.read {
		n, exists := s.published[side]
		if s.lost.Has(side) && (!exists || !counts.Has(n)) && o.err == nil {
			o.err = fmt.Errorf("%s at service version %s missed the replica's serving count after a gang lost a pod. The replica reported %v",
				side, s.version, sets.List(counts))
		}
	}
}

func (o *countObservations) result() error {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.checkFinished()
	return o.err
}

type countReaders struct {
	mu          sync.Mutex
	byNamespace map[string]*countObservations
}

func (s *countReaders) forNamespace(ns string) *countObservations {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byNamespace[ns]
}

func (s *countReaders) add(ns string, width int) *countObservations {
	s.mu.Lock()
	defer s.mu.Unlock()
	o := &countObservations{prefillWidth: width}
	s.byNamespace[ns] = o
	return o
}

type countManager struct {
	ctrl.Manager
	reader client.Client
}

func (m countManager) GetClient() client.Client { return m.reader }

type replicaCountClient struct {
	client.Client
	counts   *countReaders
	requests sync.Map
}

type replicaPodRead struct {
	counts           *countObservations
	side             api.ComponentType
	namespace, index string
}

func (p replicaPodRead) observe(ctx context.Context, pods *corev1.PodList) {
	r := roll{prefillWidth: p.counts.prefillWidth}
	_, ready := r.readyGroups(pods)
	p.counts.sawPods(ctx, p.side, ready[p.side])
}

func (c *replicaCountClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := c.Client.Get(ctx, key, obj, opts...)
	ir, ok := obj.(*api.InferenceReplica)
	id := controller.ReconcileIDFromContext(ctx)
	if err != nil || !ok || id == "" || ir.ParentName() != name {
		return err
	}
	o := c.counts.forNamespace(key.Namespace)
	if o == nil {
		return nil
	}
	read := replicaPodRead{o, ir.Spec.Component, key.Namespace, query.OMENativePodIndexValue(name, workload.ComponentType(ir.Spec.Component))}
	if _, exists := c.requests.LoadOrStore(id, read); exists {
		return nil
	}
	context.AfterFunc(ctx, func() { c.requests.Delete(id) })
	// The manager's pod cache also covers a pass that returns without listing its pods or writing status.
	pods := &corev1.PodList{}
	if err := c.Client.List(ctx, pods, client.InNamespace(key.Namespace), client.MatchingFields{query.OMENativePodIndexField: read.index}); err != nil {
		o.mu.Lock()
		if o.err == nil && ctx.Err() == nil {
			o.err = fmt.Errorf("read pods for replica %s: %w", key, err)
		}
		o.mu.Unlock()
		return nil
	}
	read.observe(ctx, pods)
	return nil
}

func (c *replicaCountClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	err := c.Client.List(ctx, list, opts...)
	pods, ok := list.(*corev1.PodList)
	if err != nil || !ok {
		return err
	}
	request, found := c.requests.Load(controller.ReconcileIDFromContext(ctx))
	if !found {
		return nil
	}
	read := request.(replicaPodRead)
	options := (&client.ListOptions{}).ApplyOptions(opts)
	if options.Namespace == read.namespace && options.FieldSelector != nil {
		if index, ok := options.FieldSelector.RequiresExactMatch(query.OMENativePodIndexField); ok && index == read.index {
			read.observe(ctx, pods)
		}
	}
	return nil
}

type serviceCountClient struct {
	client.Client
	counts *countReaders
}

func (c serviceCountClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	err := c.Client.Get(ctx, key, obj, opts...)
	o := c.counts.forNamespace(key.Namespace)
	if err != nil || o == nil || controller.ReconcileIDFromContext(ctx) == "" {
		return err
	}
	switch obj := obj.(type) {
	case *api.InferenceService:
		if key.Name == name {
			o.serviceRead(ctx, obj)
		}
	case *api.InferenceReplica:
		if obj.ParentName() == name {
			o.readReplica(ctx, obj.Spec.Component, obj.Status.ServingReplicas)
		}
	}
	return nil
}

func (c serviceCountClient) Status() client.SubResourceWriter {
	return countWriter{SubResourceWriter: c.Client.Status(), counts: c.counts}
}

type countWriter struct {
	client.SubResourceWriter
	counts *countReaders
}

func (w countWriter) remember(obj client.Object, err error) error {
	if svc, ok := obj.(*api.InferenceService); err == nil && ok && svc.Name == name {
		if o := w.counts.forNamespace(svc.Namespace); o != nil {
			o.serviceWrote(svc)
		}
	}
	return err
}

func (w countWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	return w.remember(obj, w.SubResourceWriter.Update(ctx, obj, opts...))
}

func (w countWriter) Patch(ctx context.Context, obj client.Object, p client.Patch, opts ...client.SubResourcePatchOption) error {
	return w.remember(obj, w.SubResourceWriter.Patch(ctx, obj, p, opts...))
}
