package ops

import (
	"context"
	"errors"
	"fmt"
	"testing"

	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	fixture "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/testfixture"
	workload "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

type drainPodShape struct {
	onTarget  bool
	noService bool
	endpoint  string
	secondPod bool
}

const (
	drainEndpointReady    = "ready"
	drainEndpointNotReady = "notready"
	drainEndpointAbsent   = "absent"
)

type drainWaitCase struct {
	name          string
	instanceIndex int32
	// drainFirst false is the strategy that patches without draining.
	drainFirst *bool
	pods       []drainPodShape
	// serviceMissing leaves the routed Service uncreated.
	serviceMissing bool
	failSlices     bool
	failService    bool
	// refused names the pod write Kubernetes denied.
	waiting bool
	refused string
	// lastFailurePod names the pod on the saved failure, "" for a
	// failure that names no pod, "none" for no saved failure.
	lastFailurePod string
	// The preceding step records which pod still needs admission and whether its write succeeded.
	refusedPod    string
	writeAccepted bool
	wantNext      bool
	wantReadError error
	wantLists     int
	// An empty wantWaiting means the pass clears the saved admission wait.
	wantWaiting string
}

const admissionWaitReason = workload.RejectionReasonAdmissionUnavailable

var drainWaitSkipCases = []drainWaitCase{
	{
		name:       "strategy without drain-first goes on without reading endpoints",
		drainFirst: ptr.To(false),
		pods:       []drainPodShape{{endpoint: drainEndpointReady}},
		wantNext:   true,
		wantLists:  0,
	},
	{
		name:      "pod already on the target revision is skipped",
		pods:      []drainPodShape{{onTarget: true, endpoint: drainEndpointReady}},
		wantNext:  true,
		wantLists: 0,
	},
	{
		name:      "pod with no routed service is skipped",
		pods:      []drainPodShape{{noService: true, endpoint: drainEndpointReady}},
		wantNext:  true,
		wantLists: 0,
	},
}

var drainWaitEndpointCases = []drainWaitCase{
	{
		name:      "pod whose endpoint left is drained and the pass goes on",
		pods:      []drainPodShape{{endpoint: drainEndpointNotReady}},
		wantNext:  true,
		wantLists: 1,
	},
	{
		name:      "pod with a ready endpoint holds the pass",
		pods:      []drainPodShape{{endpoint: drainEndpointReady}},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name:      "service with no endpoints object holds the pass",
		pods:      []drainPodShape{{endpoint: drainEndpointAbsent}},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name:           "missing service with no endpoints lets the pass go on",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		serviceMissing: true,
		wantNext:       true,
		wantLists:      1,
	},
	{
		name:          "failed live read ends the pass with an error",
		pods:          []drainPodShape{{endpoint: drainEndpointReady}},
		failSlices:    true,
		instanceIndex: 3,
		wantNext:      false,
		wantReadError: drainEndpointReadError,
		wantLists:     1,
	},
	{
		name:          "failed service lookup ends the pass with an error",
		pods:          []drainPodShape{{endpoint: drainEndpointAbsent}},
		failService:   true,
		instanceIndex: 7,
		wantNext:      false,
		wantReadError: drainServiceReadError,
		wantLists:     1,
	},
}

var drainWaitRefusedCases = []drainWaitCase{
	{
		name:           "refused delete write is released while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        deletePodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused drain write is released while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        drainPodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused template write is kept while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        templatePodWrite,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
}

var drainWaitEndpointRuleCases = []drainWaitCase{
	{
		name:           "wait no pod explains is kept while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "none",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "unaccepted write with the refused pod still present is kept",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "accepted drain write releases the wait while the endpoint stays",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		writeAccepted:  true,
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "unpublished endpoint without an accepted write is kept",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		waiting:        true,
		lastFailurePod: "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "accepted drain write releases the wait while endpoints are unpublished",
		pods:           []drainPodShape{{endpoint: drainEndpointAbsent}},
		waiting:        true,
		lastFailurePod: "pod",
		writeAccepted:  true,
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "unknown refused write falls back to the endpoint rule",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        "AnotherWrite",
		lastFailurePod: "none",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    admissionWaitReason,
	},
	{
		name:           "refused drain write with the refused pod still present is released",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        drainPodWrite,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "refused delete write with the refused pod still present is released",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		refused:        deletePodWrite,
		lastFailurePod: "pod",
		refusedPod:     "pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
	{
		name:           "published endpoint after the refused pod left releases the wait",
		pods:           []drainPodShape{{endpoint: drainEndpointReady}},
		waiting:        true,
		lastFailurePod: "gone-pod",
		wantNext:       false,
		wantLists:      1,
		wantWaiting:    "",
	},
}

var drainWaitReadCountCases = []drainWaitCase{
	{
		name: "two pods on one service are each read live",
		pods: []drainPodShape{
			{endpoint: drainEndpointNotReady},
			{endpoint: drainEndpointNotReady, secondPod: true},
		},
		wantNext:  true,
		wantLists: 2,
	},
	{
		name: "first undrained pod ends the reads",
		pods: []drainPodShape{
			{endpoint: drainEndpointReady},
			{endpoint: drainEndpointNotReady, secondPod: true},
		},
		wantNext:  false,
		wantLists: 1,
	},
	{
		name: "on-target pod beside an undrained pod still waits",
		pods: []drainPodShape{
			{onTarget: true, endpoint: drainEndpointReady},
			{endpoint: drainEndpointReady, secondPod: true},
		},
		wantNext:  false,
		wantLists: 1,
	},
}

func TestInPlaceDrainReturnsWaitWriteError(test *testing.T) {
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	pod := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	serviceName := query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod)
	endpoints := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, pod, true)
	store := fixture.FakeClient(test, isvc, ir, pod, endpoints)
	template := fixture.PodSpecWithImage("test:v2")
	target := fixture.EnsureTargetRevision(test, store, isvc, template)
	scenario := drainWaitCase{waiting: true, lastFailurePod: "removed-pod"}
	seedDrainWaitRow(test, test.Context(), store, isvc, target.Name, scenario, pod.Name)
	input := fixture.ReconcileInput(isvc, store, workload.ComponentEngine)
	writeError := errors.New("replica status write refused")
	input.MutateInstance = func(context.Context, int32, func(*workload.InstanceStatus) bool) error {
		return writeError
	}
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	roll := newInPlaceRoll(fixture.Deps(store), input, plan, plan.Instances[0], target, template, []*corev1.Pod{pod})
	proceed, got := roll.waitForPodsToDrain(test.Context())
	if proceed || got != writeError {
		test.Fatalf("drain returned (%t, %v), want (false, %v)", proceed, got, writeError)
	}
}

func drainWaitCases() []drainWaitCase {
	cases := append([]drainWaitCase{}, drainWaitSkipCases...)
	cases = append(cases, drainWaitEndpointCases...)
	cases = append(cases, drainWaitRefusedCases...)
	cases = append(cases, drainWaitEndpointRuleCases...)
	return append(cases, drainWaitReadCountCases...)
}

func TestInPlaceWaitForPodsToDrain(test *testing.T) {
	for _, scenario := range drainWaitCases() {
		test.Run(scenario.name, func(test *testing.T) {
			checkDrainWait(test, scenario)
		})
	}
}

func checkDrainWait(test *testing.T, scenario drainWaitCase) {
	test.Helper()
	request := test.Context()
	fixture.ResetExpectations(test)
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	ir.Status.InstanceStatuses[0].Index = scenario.instanceIndex
	template := fixture.PodSpecWithImage("test:v2")
	target := fixture.EnsureTargetRevision(test, fixture.FakeClient(test, isvc, ir), isvc, template)
	pods, serviceName := drainWaitPods(isvc, query.RevisionHashFromControllerRevisionName(target.Name), scenario.instanceIndex, scenario.pods)
	lists := 0
	store := fixture.FakeClientWithInterceptors(test, countDrainReads(scenario, &lists),
		drainWaitObjects(scenario, isvc, ir, pods, serviceName)...)
	seedDrainWaitRow(test, request, store, isvc, target.Name, scenario, pods[0].Name)
	input := fixture.ReconcileInput(isvc, store, workload.ComponentEngine)
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, &workload.InPlaceUpdateStrategy{
		MarkNotReadyDuringLifecycle: scenario.drainFirst,
	})
	plan.Instances[0].Index = scenario.instanceIndex
	if scenario.drainFirst == nil {
		plan.UpdateStrategy.InPlaceUpdateStrategy = nil
	}
	roll := newInPlaceRoll(fixture.Deps(store), input, plan, plan.Instances[0], target, template, pods)
	roll.refusedPod = drainWaitPodName(scenario.refusedPod, pods[0].Name)
	roll.drainWriteAccepted = scenario.writeAccepted
	next, failure := roll.waitForPodsToDrain(request)
	checkDrainReadError(test, failure, scenario.wantReadError, roll.inst.Index, pods[0], serviceName)
	checkDrainWaitOutcome(test, store, isvc, scenario, next, lists)
}

// Off-target pods with a routed Service share the running revision in these cases.
func drainWaitPods(isvc *v1beta1.InferenceService, targetHash string, index int32, shapes []drainPodShape) ([]*corev1.Pod, string) {
	pods := make([]*corev1.Pod, 0, len(shapes))
	var serviceName string
	for _, shape := range shapes {
		pod := fixture.ServingPodWithImage(isvc, index, 1, "test:v1")
		if shape.secondPod {
			pod.Name += "-next"
		}
		pod.UID = types.UID("uid-" + pod.Name)
		switch {
		case shape.onTarget:
			pod.Labels[query.LabelRevisionHash] = targetHash
		case shape.noService:
			delete(pod.Labels, query.LabelRevisionHash)
		}
		if serviceName == "" && !shape.onTarget && !shape.noService {
			serviceName = query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, pod)
		}
		pods = append(pods, pod)
	}
	return pods, serviceName
}

func drainWaitObjects(scenario drainWaitCase, isvc *v1beta1.InferenceService, ir client.Object, pods []*corev1.Pod, serviceName string) []client.Object {
	objects := []client.Object{isvc, ir}
	if serviceName != "" && !scenario.serviceMissing {
		objects = append(objects, &corev1.Service{ObjectMeta: metav1.ObjectMeta{
			Name: serviceName, Namespace: isvc.Namespace,
		}})
	}
	for position, shape := range scenario.pods {
		if shape.onTarget || shape.noService {
			continue
		}
		if shape.endpoint != drainEndpointReady && shape.endpoint != drainEndpointNotReady {
			continue
		}
		slice := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, pods[position], shape.endpoint == drainEndpointReady)
		slice.Name = "endpoints-" + string(rune('a'+position))
		objects = append(objects, slice)
	}
	for _, pod := range pods {
		objects = append(objects, pod)
	}
	return objects
}

var (
	drainEndpointReadError = errors.New("endpoints store is down")
	drainServiceReadError  = errors.New("service store is down")
)

func countDrainReads(scenario drainWaitCase, lists *int) interceptor.Funcs {
	return interceptor.Funcs{
		List: func(request context.Context, store client.WithWatch, list client.ObjectList, options ...client.ListOption) error {
			if _, ok := list.(*discoveryv1.EndpointSliceList); ok {
				*lists++
				if scenario.failSlices {
					return drainEndpointReadError
				}
			}
			return store.List(request, list, options...)
		},
		Get: func(request context.Context, store client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if _, ok := object.(*corev1.Service); ok && scenario.failService {
				return drainServiceReadError
			}
			return store.Get(request, key, object, options...)
		},
	}
}

// drainWaitPodName resolves "pod" to the case's first pod.
func drainWaitPodName(want, first string) string {
	if want == "pod" {
		return first
	}
	return want
}

func seedDrainWaitRow(test *testing.T, request context.Context, store client.Client, isvc *v1beta1.InferenceService, targetName string, scenario drainWaitCase, firstPod string) {
	test.Helper()
	if !scenario.waiting {
		return
	}
	mutate := fixture.MutateInstanceOnReplica(store, isvc, workload.ComponentEngine)
	failure := mutate(request, scenario.instanceIndex, func(row *workload.InstanceStatus) bool {
		row.Operation = &workload.InstanceOperation{
			Step:           workload.UpdateStepInPlace,
			TargetRevision: targetName,
			Waiting:        workload.RejectionReasonAdmissionUnavailable,
		}
		if scenario.refused != "" {
			row.Conditions = []metav1.Condition{{
				Type:               workload.InPlacePodWriteRefused,
				Status:             metav1.ConditionTrue,
				Reason:             scenario.refused,
				LastTransitionTime: metav1.Now(),
			}}
		}
		if scenario.lastFailurePod != "none" {
			row.LastFailure = &workload.InstanceTermination{
				Reason:  workload.RejectionReasonAdmissionUnavailable,
				PodName: drainWaitPodName(scenario.lastFailurePod, firstPod),
			}
		}
		return true
	})
	if failure != nil {
		test.Fatal(failure)
	}
}

func checkDrainReadError(test *testing.T, got, cause error, index int32, pod *corev1.Pod, serviceName string) {
	test.Helper()
	if cause == nil {
		if got != nil {
			test.Fatalf("unexpected drain error: %v", got)
		}
		return
	}
	action := "list EndpointSlices for service"
	if cause == drainServiceReadError {
		action = "drainedWhenSliceListEmpty: get service"
	}
	want := fmt.Sprintf("check drain (instance=%d, pod=%s): %s %s/%s: %s",
		index, pod.Name, action, pod.Namespace, serviceName, cause)
	if !errors.Is(got, cause) || got.Error() != want {
		test.Fatalf("drain error = %v, want %q wrapping %v", got, want, cause)
	}
}

func checkDrainWaitOutcome(test *testing.T, store client.Client, isvc *v1beta1.InferenceService, scenario drainWaitCase, next bool, lists int) {
	test.Helper()
	if next != scenario.wantNext {
		test.Fatalf("next=%v, want %v", next, scenario.wantNext)
	}
	if lists != scenario.wantLists {
		test.Fatalf("live endpoint reads=%d, want %d", lists, scenario.wantLists)
	}
	if !scenario.waiting {
		return
	}
	rows := fixture.InstanceStatuses(store, isvc, workload.ComponentEngine)
	waiting := ""
	if rows[0].Operation != nil {
		waiting = rows[0].Operation.Waiting
	}
	if waiting != scenario.wantWaiting {
		test.Fatalf("saved wait=%q, want %q", waiting, scenario.wantWaiting)
	}
}

func TestInPlaceDrainUsesLiveEndpoints(test *testing.T) {
	isvc, ir := fixture.ServiceWithReadyInstance("example-model", "team-a", 1)
	first := fixture.ServingPodWithImage(isvc, 0, 1, "test:v1")
	second := first.DeepCopy()
	second.Name = query.PodName(isvc.Name, workload.ComponentEngine, 0, workload.RunnerDefault, 1)
	serviceName := query.RoutedServiceForPod(isvc.Name, workload.ComponentEngine, second)
	template := fixture.PodSpecWithImage("test:v2")
	plan := fixture.SinglePodPlan(workload.UpdateStrategyInPlaceIfPossible, nil)
	for _, liveReady := range []bool{true, false} {
		cached := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, second, !liveReady)
		current := fixture.EndpointSliceForPod(isvc.Namespace, "endpoints", serviceName, second, liveReady)
		cache := fixture.FakeClient(test, isvc, ir, cached)
		dependencies := workload.Deps{Client: cache, APIReader: fixture.FakeClient(test, current)}
		target := fixture.EnsureTargetRevision(test, cache, isvc, template)
		input := fixture.ReconcileInput(isvc, cache, workload.ComponentEngine)
		roll := newInPlaceRoll(dependencies, input, plan, plan.Instances[0], target, template, []*corev1.Pod{first, second})
		proceed, failure := roll.waitForPodsToDrain(test.Context())
		if failure != nil || proceed != !liveReady {
			test.Fatalf("second live endpoint Ready=%t, drain returned (%t, %v), want (%t, nil)", liveReady, proceed, failure, !liveReady)
		}
	}
}
