package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	k8stypes "k8s.io/apimachinery/pkg/types"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	"sigs.k8s.io/ome/pkg/runtimeselector"
)

// ReplicaWrites records the events, pod creations and pod deletions of one replica pass.
type ReplicaWrites struct {
	Events  string
	Created []*corev1.Pod
	Deleted map[k8stypes.UID]*corev1.Pod
}

func (d *driver) observeReplicaWrites(ctx context.Context, ir *v1beta1.InferenceReplica, tick int) (ReplicaWrites, error) {
	writes := ReplicaWrites{Deleted: make(map[k8stypes.UID]*corev1.Pod)}
	events := newTrace(d.norm, d.clock.Now)
	events.beginTick(tick, "")
	_, err := d.consultReplica(ctx, ir, &writes, &traceRecorder{trace: events})
	if err != nil {
		return writes, fmt.Errorf("observe %s replica at tick %d: %w", ir.Spec.Component, tick, err)
	}
	writes.Events = events.String()
	return writes, nil
}

type replicaPass struct {
	status     v1beta1.InferenceReplicaStatus
	rows       []v1beta1.OMENativeInstanceStatus
	objects    client.Reader
	controller *inferencereplica.Reconciler
	key        client.ObjectKey
}

// A private copy lets the walk observe the replica's decisions before staging any pod changes.
func (d *driver) replicaConsult(ctx context.Context, ir *v1beta1.InferenceReplica) (*replicaPass, error) {
	return d.consultReplica(ctx, ir, nil, nil)
}

func (d *driver) consultReplica(ctx context.Context, ir *v1beta1.InferenceReplica, writes *ReplicaWrites, recorder record.EventRecorder) (*replicaPass, error) {
	copy, err := d.consultClient(ctx)
	if err != nil {
		return nil, err
	}
	var cl client.Client = copy
	if writes != nil {
		cl = replicaWriteRecorder{Client: cl, writes: writes}
	}
	return d.runReplicaPass(ctx, ir, cl, recorder)
}

// Only the pod UIDs the replica deletes can disappear as part of the gang's rebuild.
func (d *driver) requireGangDeleteRequests(ctx context.Context, m *member, version *memberVersion, ev TimelineEvent) error {
	if !ev.Args.Gone || ev.Args.Index == nil || ev.Args.Runner != nil || ev.Args.Ordinal != nil || ev.Args.GracePeriodSeconds != nil {
		return fmt.Errorf("replay: checking removal requests needs a whole gang reported gone")
	}
	ir, err := d.replica(ctx, m.component)
	if err != nil {
		return err
	}
	writes := ReplicaWrites{Deleted: map[k8stypes.UID]*corev1.Pod{}}
	if _, err = d.consultReplica(ctx, ir, &writes, nil); err != nil {
		return err
	}
	for _, p := range m.pods {
		if p.index != *ev.Args.Index || p.version != version {
			continue
		}
		key := client.ObjectKey{Namespace: d.opts.Namespace, Name: d.podName(m.component, p)}
		pod := &corev1.Pod{}
		if err := d.cluster.cli.Get(ctx, key, pod); err != nil {
			return err
		}
		if writes.Deleted[pod.UID] == nil {
			return fmt.Errorf("replay: the replica did not request deletion of %s with UID %s", pod.Name, pod.UID)
		}
	}
	return nil
}

func (d *driver) runReplicaPass(ctx context.Context, ir *v1beta1.InferenceReplica, cl client.Client, recorder record.EventRecorder) (*replicaPass, error) {
	cfg, err := d.consultConfig()
	if err != nil {
		return nil, err
	}
	encoding, err := irstatus.ObservedEncoding(&ir.Status)
	if err != nil {
		return nil, err
	}
	r := &inferencereplica.Reconciler{
		Client: cl, APIReader: cl, Clientset: kubefake.NewClientset(cfg), Recorder: recorder,
		Clock: d.clock, RuntimeSelector: runtimeselector.New(cl),
		InstanceStatusTarget:  encoding,
		InstanceStatusDecoder: irstatus.NewDecoder(uint64(ir.Status.Replicas)),
		Expectations:          types.NewExpectationsWithClock(d.clock),
	}
	pass := &replicaPass{objects: cl, controller: r, key: client.ObjectKeyFromObject(ir)}
	return pass, pass.advance(ctx)
}

// A second pass observes the rows and objects written by the first.
func (p *replicaPass) advance(ctx context.Context) error {
	if _, err := p.controller.Reconcile(ctx, ctrl.Request{NamespacedName: p.key}); err != nil {
		return err
	}
	observed := &v1beta1.InferenceReplica{}
	_, err := irstatus.GetDecoded(ctx, irstatus.NewReader(p.objects, p.controller.InstanceStatusDecoder), p.key, observed)
	if err != nil {
		return err
	}
	p.status = observed.Status
	p.rows, _, err = irstatus.DecodeStatus(&observed.Status, uint64(observed.Status.Replicas))
	return err
}

func (d *driver) consultConfig() (*corev1.ConfigMap, error) {
	lifecycle := controllerconfig.LifecycleConfig{Audit: d.cfg.MigrationAudit, UpdateRetry: d.cfg.UpdateRetry, InstanceReadyTimeout: d.cfg.InstanceReadyTimeout}
	if grace := d.cfg.PodFailureGrace; grace != nil {
		lifecycle.StuckPodGracePeriod = grace.Duration.String()
	}
	coord := controllerconfig.CoordinationConfig{DefaultRatioTolerancePercent: d.cfg.RatioTolerancePercent}
	cfg := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: constants.OMENamespace, Name: constants.InferenceServiceConfigMapName}, Data: map[string]string{}}
	for key, block := range map[string]any{"coordination": coord, "lifecycle": lifecycle} {
		data, err := json.Marshal(block)
		if err != nil {
			return nil, err
		}
		cfg.Data[key] = string(data)
	}
	return cfg, nil
}

func (d *driver) consultClient(ctx context.Context) (client.WithWatch, error) {
	lists := []client.ObjectList{&corev1.PodList{}, &corev1.ServiceList{}, &corev1.NodeList{}, &discoveryv1.EndpointSliceList{},
		&appsv1.ControllerRevisionList{}, &v1beta1.InferenceReplicaList{}, &v1beta1.InferenceServiceList{},
		&v1beta1.ServingRuntimeList{}, &v1beta1.ClusterServingRuntimeList{}, &v1beta1.RolloutPolicyList{}}
	var objs []client.Object
	for _, list := range lists {
		if err := d.cluster.cli.List(ctx, list); err != nil {
			return nil, err
		}
		items, err := meta.ExtractList(list)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			obj, ok := item.(client.Object)
			if !ok {
				return nil, fmt.Errorf("replay: cannot copy %T for the replica pass", item)
			}
			if ir, ok := obj.(*v1beta1.InferenceReplica); ok {
				if m := d.members[ir.Spec.Component]; m != nil && m.target != nil {
					d.useStagedTemplates(ir, m)
					if revision := m.revisions[m.target]; m.workloadResize && revision != nil {
						ir.Status.RetryBlocks = m.heldRecords(revision.Name)
					}
				}
			}
			objs = append(objs, obj)
		}
	}
	builder, err := d.consultBuilder(objs)
	if err != nil {
		return nil, err
	}
	return builder.
		WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}, &corev1.Pod{}).
		WithIndex(&corev1.Pod{}, query.OMENativePodIndexField, query.OMENativePodIndexExtractor).
		WithIndex(&corev1.Pod{}, query.PodNodeNameField, query.PodNodeNameIndexExtractor).
		WithIndex(&corev1.Node{}, query.NodeUnschedulableField, query.NodeUnschedulableIndexExtractor).Build(), nil
}

// A pod can remain visible throughout its deletion grace without a finalizer.
func (d *driver) consultBuilder(objects []client.Object) (*fake.ClientBuilder, error) {
	builder := fake.NewClientBuilder().WithScheme(d.cluster.scheme)
	deleting := slices.ContainsFunc(objects, func(obj client.Object) bool {
		return obj.GetDeletionTimestamp() != nil && len(obj.GetFinalizers()) == 0
	})
	if !deleting {
		return builder.WithObjects(objects...), nil
	}
	tracker := clienttesting.NewObjectTracker(d.cluster.scheme, serializer.NewCodecFactory(d.cluster.scheme).UniversalDecoder())
	for _, obj := range objects {
		if err := tracker.Add(obj); err != nil {
			return nil, err
		}
	}
	return builder.WithObjectTracker(tracker), nil
}

// Each staged revision records the pod template the walk actually rendered.
// The replica uses those same runners to identify its desired revision.
func (d *driver) useStagedTemplates(ir *v1beta1.InferenceReplica, m *member) {
	tmpl := d.versionTemplate(ir, m, m.target)
	meta := m.target.metadata()
	primary := v1beta1.Runner{Name: v1beta1.RunnerNameDefault, Size: 1, Template: corev1.PodTemplateSpec{Spec: *tmpl.PodSpec}}
	if meta != nil {
		primary.Template.ObjectMeta = *meta
	}
	ir.Spec.ModelRef = nil
	ir.Spec.RuntimeRef = nil
	ir.Spec.Runners = []v1beta1.Runner{primary}
	if tmpl.WorkerPodSpec != nil {
		ir.Spec.Runners[0].Name = v1beta1.RunnerNameLeader
		worker := primary
		worker.Name = v1beta1.RunnerNameWorker
		worker.Size = m.workers
		worker.Template.Spec = *tmpl.WorkerPodSpec
		ir.Spec.Runners = append(ir.Spec.Runners, worker)
	}
}

// The observer asks each replica which rows it would write before the next pod events arrive.
func (d *driver) observeReplicaUpdates(ctx context.Context, view *TickView) error {
	view.NextReplicaRows = make(map[v1beta1.ComponentType][]v1beta1.OMENativeInstanceStatus)
	var writes *ReplicaWrites
	if d.opts.ObserveReplicaPodDeletes {
		view.NextReplicaPodDeletes = make(map[k8stypes.UID]*corev1.Pod)
		writes = &ReplicaWrites{Deleted: view.NextReplicaPodDeletes}
	}
	for component, ir := range view.Replicas {
		pass, err := d.consultReplica(ctx, ir, writes, nil)
		if err != nil {
			return fmt.Errorf("replay: tick %d: read %s replica update: %w", view.Tick, component, err)
		}
		view.NextReplicaRows[component] = pass.rows
	}
	return nil
}
