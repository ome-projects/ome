package irprojector_test

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/record"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/controllerconfig"
	replica "sigs.k8s.io/ome/pkg/controller/v1beta1/inferencereplica"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/irprojector"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	work "sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
	testutil "sigs.k8s.io/ome/pkg/utils/testing"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
	v1beta1testing "sigs.k8s.io/ome/pkg/utils/testing/v1beta1"
)

func TestReleaseUsesTheLiveReplicaAndHolder(t *testing.T) {
	s := fakeclient.Scheme(t)
	count := 0
	for _, row := range testutil.Combinations("service replica", "same replaced gone", "none self rival", "off resumed replaced-active drops-ref gone unreadable") {
		if row[1] == "gone" && row[2] != "self" {
			continue
		}
		count++
		replicaState, holder, service := row[1], row[2], row[3]
		t.Run(strings.Join(row, "/"), func(t *testing.T) {
			want := "intact"
			if replicaState == "gone" {
				want = "absent"
			} else if replicaState == "same" && holder == "self" && (service == "off" || service == "drops-ref" || service == "gone") {
				want = "cleared"
			}
			if got := staleReleaseResult(t, s, row); got != want {
				t.Fatalf("stored fields=%s, want %s", got, want)
			}
		})
	}
	if count != 84 {
		t.Fatalf("ran %d cases, want 84", count)
	}
}

func staleReleaseResult(t *testing.T, s *runtime.Scheme, a []string) string {
	caller, irstate, holder, serviceState := a[0], a[1], a[2], a[3]
	original := v1beta1testing.ReferencingService("pool-a", "")
	original.Finalizers = []string{"inferenceservice.finalizers"}
	original.ResourceVersion = "30"
	stored := original.DeepCopy()
	if serviceState == "resumed" || serviceState == "replaced-active" {
		stored.Spec.Rollout = &v1beta1.RolloutSpec{Groups: []v1beta1.RolloutGroup{{Components: []v1beta1.ComponentType{v1beta1.EngineComponent}}}}
	}
	if serviceState == "replaced-active" {
		stored.UID = "replacement-uid"
	}
	if serviceState == "drops-ref" {
		stored.Spec.ReplicaRefs.Engine = []string{"pool-b"}
	}
	stale := v1beta1testing.RunnerReplica("pool-a", v1beta1.EngineComponent, 9000)
	stale.UID = "replica-1"
	stale.Spec.Paused = true
	stale.Spec.PauseMode = v1beta1.PauseModeFreeze
	stale.Spec.PairingProtocol = ptr.To("cached-protocol")
	stale.Spec.Pacing = &v1beta1.InferenceReplicaPacing{Partition: ptr.To(int32(2)), RollbackToRevision: ptr.To("version1"), MaxUnavailable: ptr.To(intstr.FromInt(1))}
	originalPacing := stale.Spec.Pacing.DeepCopy()
	stale.Spec.Replicas = ptr.To(int32(4))
	stale.Annotations = map[string]string{constants.InferenceReplicaComposedFieldsAnnotationKey: constants.InferenceReplicaComposedFieldsValue(original.Name)}
	stale.Finalizers = []string{replica.TeardownFinalizer}
	liveIR := stale.DeepCopy()
	liveIR.Spec.PairingProtocol = ptr.To("pair-v1")
	switch holder {
	case "none":
		liveIR.Annotations = nil
	case "rival":
		liveIR.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] = constants.InferenceReplicaComposedFieldsValue("other")
	}
	if irstate == "replaced" {
		liveIR.UID = "replica-2"
	}
	var objects []client.Object
	if irstate != "gone" {
		objects = append(objects, liveIR)
	}
	if serviceState != "gone" {
		objects = append(objects, stored)
	}
	live := fakeclient.New(t, fakeclient.WithScheme(s), fakeclient.WithObjects(objects...),
		fakeclient.WithStatusSubresource(&v1beta1.InferenceService{}, &v1beta1.InferenceReplica{}),
		fakeclient.WithIndex(&v1beta1.InferenceService{}, irprojector.ReplicaRefIndexField, irprojector.ReplicaRefIndexExtractor))
	cached := fakeclient.Wrap(t, live, fakeclient.StaleRead(stale, original))
	err := reconcileRelease(t, s, caller, serviceState, cached, live, original, stale)
	got := &v1beta1.InferenceReplica{}
	e := live.Get(t.Context(), client.ObjectKeyFromObject(stale), got)
	if apierrors.IsNotFound(e) {
		return "absent"
	}
	if e != nil {
		t.Fatal(e)
	}
	if got.UID != liveIR.UID || ptr.Deref(got.Spec.PairingProtocol, "") != "pair-v1" {
		return "replica or protocol changed"
	}
	if got.Spec.Replicas == nil || *got.Spec.Replicas != 4 {
		return "scale changed"
	}
	active := got.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey]
	if got.Spec.Paused && got.Spec.PauseMode == v1beta1.PauseModeFreeze &&
		reflect.DeepEqual(got.Spec.Pacing, originalPacing) && active == liveIR.Annotations[constants.InferenceReplicaComposedFieldsAnnotationKey] {
		return "intact"
	}
	if !got.Spec.Paused && got.Spec.PauseMode == "" && reflect.DeepEqual(got.Spec.Pacing, &v1beta1.InferenceReplicaPacing{MaxUnavailable: originalPacing.MaxUnavailable}) && active == "" {
		return "cleared"
	}
	return fmt.Sprintf("pause=%v annotation=%q error=%v", got.Spec.Paused, active, err)
}

func reconcileRelease(t *testing.T, s *runtime.Scheme, caller, serviceState string, cached, live client.WithWatch, original *v1beta1.InferenceService, stale *v1beta1.InferenceReplica) error {
	var reads client.Reader = live
	if serviceState == "unreadable" {
		reads = interceptor.NewClient(live, interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, op ...client.GetOption) error {
			if _, ok := o.(*v1beta1.InferenceService); ok {
				return apierrors.NewForbidden(v1beta1.Resource("inferenceservices"), k.Name, fmt.Errorf("get refused"))
			}
			return c.Get(ctx, k, o, op...)
		}})
	}
	if caller == "service" {
		cfg := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: constants.InferenceServiceConfigMapName, Namespace: constants.OMENamespace},
			Data: map[string]string{
				controllerconfig.DeployConfigName:     `{"defaultDeploymentMode":"RawDeployment","defaultContainerPort":9200}`,
				controllerconfig.IngressConfigKeyName: `{"disableIngressCreation":true,"urlScheme":"http"}`,
			},
		}
		sr := &inferenceservice.InferenceServiceReconciler{Client: cached, APIReader: reads, Scheme: s, Recorder: record.NewFakeRecorder(32), Clientset: kubefake.NewClientset(cfg)}
		_, err := sr.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(original)})
		return err
	}
	rr := &replica.Reconciler{Client: cached, APIReader: reads, Recorder: record.NewFakeRecorder(32), Log: ctrl.Log, InstanceStatusTarget: irstatus.EncodingDenseV1, Expectations: work.NewExpectations()}
	_, err := rr.Reconcile(t.Context(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(stale)})
	return err
}
