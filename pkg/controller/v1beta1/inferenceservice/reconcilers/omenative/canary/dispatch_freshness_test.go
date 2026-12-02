package canary

import (
	"context"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/podreadiness"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/pkg/rollout"
)

func TestObserveCanaryRevisions_FreshnessFollowsTheTemplatesNotTheGeneration(t *testing.T) {
	ns := "default"
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace = ns
	isvc.Name = "hashed"

	rewritten := ir(ns, isvc.Name, v1beta1.EngineComponent, "target")
	desired := int32(4)
	rewritten.Spec.Replicas = &desired
	rewritten.Status.Replicas = 2
	rewritten.Generation, rewritten.Status.ObservedGeneration = 5, 2
	rewritten.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: "templates-2"}
	rewritten.Status.ObservedTemplateHash = "templates-2"
	rewritten.Status.CurrentRevision = isvc.Name + "-engine-stable"
	reads := fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(rewritten).Build()
	observed, err := observeCanaryRevisions(context.Background(), reads, isvc, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	if !observed.statusFresh || !observed.fromIR {
		t.Fatalf("a replica whose generation moved with no template change is fresh, got %+v", observed)
	}
	if observed.currentHash != "stable" || observed.targetHash != "target" {
		t.Fatalf("the fresh replica's revision pair is read: current=%q target=%q", observed.currentHash, observed.targetHash)
	}
	if observed.replicas == nil || *observed.replicas != desired {
		t.Fatalf("expected the canary to read the new count of %d, got %v", desired, observed.replicas)
	}

	retemplated := ir(ns, isvc.Name, v1beta1.EngineComponent, "target")
	retemplated.Generation, retemplated.Status.ObservedGeneration = 3, 3
	retemplated.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: "templates-3"}
	retemplated.Status.ObservedTemplateHash = "templates-2"
	retemplated.Status.CurrentRevision = isvc.Name + "-engine-stable"
	reads = fake.NewClientBuilder().WithScheme(canaryScheme(t)).WithObjects(retemplated).Build()
	observed, err = observeCanaryRevisions(context.Background(), reads, isvc, v1beta1.EngineComponent)
	if err != nil {
		t.Fatal(err)
	}
	if observed.statusFresh {
		t.Fatalf("expected the canary to wait for the new templates, got %+v", observed)
	}
}

func readinessWindowMember(isvc *v1beta1.InferenceService, component v1beta1.ComponentType, readyAt time.Time) (*v1beta1.InferenceReplica, []client.Object) {
	counts := map[string]int32{"stable": 1, "target": 1}
	replica := withInstanceRows(ir(isvc.Namespace, isvc.Name, component, "target"), counts, counts)
	replica.Spec.ParentRef = &v1beta1.ParentReference{Name: isvc.Name}
	replica.Spec.Replicas = ptr.To[int32](2)
	replica.Spec.MinReadySeconds = 1
	replica.Generation, replica.Status.ObservedGeneration = 1, 1
	replica.Status.Replicas, replica.Status.ReadyReplicas, replica.Status.AvailableReplicas = 2, 2, 2
	replica.Status.ServingReplicas = 2
	replica.Status.UpdatedReplicas, replica.Status.UpdatedReadyReplicas = 1, 1
	hash := v1beta1convert.TemplateHash(replica, replica.Spec.Runners)
	replica.Annotations = map[string]string{constants.InferenceReplicaTemplateHashAnnotationKey: hash}
	replica.Status.ObservedTemplateHash = hash
	headless := query.HeadlessServiceName(isvc.Name, v1beta1convert.ComponentTypeToWorkload(component))
	endpoints := &discoveryv1.EndpointSlice{ObjectMeta: metav1.ObjectMeta{
		Namespace: isvc.Namespace, Name: headless, Labels: map[string]string{discoveryv1.LabelServiceName: headless},
	}}
	stable := canaryPod(isvc.Namespace, isvc.Name, string(component), "stable", replica.Name+"-0")
	target := canaryPod(isvc.Namespace, isvc.Name, string(component), "target", replica.Name+"-1")
	stable.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readyAt.Add(-time.Minute))
	target.Status.Conditions[0].LastTransitionTime = metav1.NewTime(readyAt)
	for _, pod := range []*corev1.Pod{stable, target} {
		endpoints.Endpoints = append(endpoints.Endpoints, discoveryv1.Endpoint{
			TargetRef: &corev1.ObjectReference{Kind: "Pod", Name: pod.Name},
		})
	}
	return replica, []client.Object{replica, stable, target, endpoints}
}

func serviceWithLongerWindow(member v1beta1.ComponentType, readyAt time.Time) *v1beta1.InferenceService {
	isvc := canaryISVC(twoStep(), nil)
	isvc.Namespace = "default"
	isvc.Spec.Engine = &v1beta1.EngineSpec{}
	isvc.Spec.Decoder = &v1beta1.DecoderSpec{}
	isvc.Spec.Rollout.Groups[0].Components = []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent}
	pinActiveRun(isvc)
	run := isvc.Status.Rollout.ActiveRun
	run.OpenedAt = metav1.NewTime(readyAt.Add(-time.Minute))
	for _, component := range isvc.Spec.Rollout.Groups[0].Components {
		extension := v1beta1.SpecOf(&isvc.Spec, component).Extension
		extension.MinReplicas = ptr.To(2)
		extension.Lifecycle = &v1beta1.LifecycleSpec{MinReadySeconds: ptr.To[int32](1)}
		run.TargetRevisions = append(run.TargetRevisions, v1beta1.RolloutRunTarget{
			Component: component, Revision: "target", StableRevision: "stable",
		})
		writeTraffic(isvc, component, "target", "stable", "", "", 0)
	}
	v1beta1.SpecOf(&isvc.Spec, member).Extension.Lifecycle.MinReadySeconds = ptr.To[int32](30)
	isvc.Status.Canary = &v1beta1.CanaryStatus{CanaryRevisionHash: "target", StableRevisionHash: "stable"}
	return isvc
}

func dispatchWithLongerWindow(t *testing.T, member v1beta1.ComponentType, readyAt time.Time) DispatchDeps {
	t.Helper()
	isvc := serviceWithLongerWindow(member, readyAt)
	scheme := canaryScheme(t)
	if err := discoveryv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	objects := []client.Object{isvc}
	var edited *v1beta1.InferenceReplica
	for _, component := range isvc.Spec.Rollout.Groups[0].Components {
		replica, members := readinessWindowMember(isvc, component, readyAt)
		objects = append(objects, members...)
		if component == member {
			edited = replica
		}
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1beta1.InferenceReplica{}).WithObjects(objects...).Build()
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(edited), edited); err != nil {
		t.Fatal(err)
	}
	edited.Spec.MinReadySeconds = *v1beta1.SpecOf(&isvc.Spec, member).Extension.Lifecycle.MinReadySeconds
	edited.Generation++
	if err := c.Update(context.Background(), edited); err != nil {
		t.Fatal(err)
	}
	return DispatchDeps{Client: c, Reader: c, ISVC: isvc, ComponentRunnerPorts: canaryRunnerPorts(), Group: rollout.CanaryGroup(isvc, rollout.Policies{})}
}

func TestDispatchHonorsALongerReadinessWindowBeforeShiftingTraffic(t *testing.T) {
	readyAt := time.Unix(1000, 0)
	for _, component := range []v1beta1.ComponentType{v1beta1.EngineComponent, v1beta1.DecoderComponent} {
		t.Run(string(component), func(t *testing.T) {
			d := dispatchWithLongerWindow(t, component, readyAt)
			target := coordination.PerRevisionServiceName(d.ISVC.Name, v1beta1.EngineComponent, "target")
			for _, pass := range []struct{ age, share int32 }{{2, 0}, {29, 0}, {30, 50}} {
				d.Now = readyAt.Add(time.Duration(pass.age) * time.Second)
				if _, err := Dispatch(context.Background(), d); err != nil {
					t.Fatal(err)
				}
				var got, total int32
				for _, entry := range d.ISVC.Status.Components[v1beta1.EngineComponent].Traffic {
					total += entry.Percent
					if entry.RevisionName == target {
						got = entry.Percent
					}
				}
				if total != 100 {
					t.Fatalf("at %d seconds Ready, the routes carry %d%% in total", pass.age, total)
				}
				if got != pass.share {
					t.Fatalf("at %d seconds Ready, target traffic is %d%%, want %d%%", pass.age, got, pass.share)
				}
			}
		})
	}
}

func TestCanaryReadinessWindowChecksPodsOnTheReportedRevision(t *testing.T) {
	ctx := context.Background()
	readyAt := time.Unix(1000, 0)
	const member = v1beta1.DecoderComponent
	d := dispatchWithLongerWindow(t, member, readyAt)
	var pods corev1.PodList
	selector := client.MatchingLabels{constants.OMEComponentLabel: string(member), query.LabelRevisionHash: "target"}
	if err := d.Client.List(ctx, &pods, client.InNamespace(d.ISVC.Namespace), selector); err != nil {
		t.Fatal(err)
	}
	if len(pods.Items) != 1 {
		t.Fatalf("got %d target pods, want 1", len(pods.Items))
	}
	for _, tc := range []struct {
		name, revision string
		phase          corev1.PodPhase
		listed, held   bool
		want           int32
	}{
		{"available target", "target", corev1.PodRunning, true, false, 1},
		{"target held out of traffic", "target", corev1.PodRunning, true, true, 0},
		{"cached stable pod at the same index", "stable", corev1.PodRunning, true, false, 0},
		{"target missing from endpoints", "target", corev1.PodRunning, false, false, 0},
		{"failed target still marked Ready", "target", corev1.PodFailed, true, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pod := pods.Items[0].DeepCopy()
			pod.Labels[query.LabelRevisionHash] = tc.revision
			pod.Status.Phase = tc.phase
			if tc.held {
				pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{
					Type: podreadiness.ConditionType, Status: corev1.ConditionFalse,
				})
			}
			if !tc.listed {
				pod.Name += "-replacement"
			}
			observed, err := d.observeMemberCapacity(ctx, member, []*corev1.Pod{pod}, readyAt.Add(30*time.Second))
			if err != nil {
				t.Fatal(err)
			}
			if got := observed.servingTargetInstances(); got == nil || *got != tc.want {
				t.Errorf("target capacity is %v, want %d", ptr.Deref(got, -1), tc.want)
			}
		})
	}
}
