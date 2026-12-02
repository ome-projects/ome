package sliceadmission

import (
	"context"
	"testing"

	apimeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	kueue "sigs.k8s.io/kueue/apis/kueue/v1beta2"
)

const ourController = "ome.io/tpu-slice"

func admissionCheck(name, controller string, conditions ...metav1.Condition) *kueue.AdmissionCheck {
	return &kueue.AdmissionCheck{
		ObjectMeta: metav1.ObjectMeta{Name: name, Generation: 3},
		Spec:       kueue.AdmissionCheckSpec{ControllerName: controller},
		Status:     kueue.AdmissionCheckStatus{Conditions: conditions},
	}
}

func reconcileCheck(t *testing.T, ac *kueue.AdmissionCheck) (*kueue.AdmissionCheck, *kueue.AdmissionCheck) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("add kueue to scheme: %v", err)
	}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(ac).WithStatusSubresource(ac).Build()
	before := &kueue.AdmissionCheck{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ac), before); err != nil {
		t.Fatalf("get before: %v", err)
	}
	r := &AdmissionCheckReconciler{Client: c, ControllerName: ourController}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: ac.Name}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	after := &kueue.AdmissionCheck{}
	if err := c.Get(context.Background(), client.ObjectKeyFromObject(ac), after); err != nil {
		t.Fatalf("get after: %v", err)
	}
	return before, after
}

func TestOurAdmissionCheckIsMarkedActive(t *testing.T) {
	_, after := reconcileCheck(t, admissionCheck("tpu-slices", ourController))
	cond := apimeta.FindStatusCondition(after.Status.Conditions, kueue.AdmissionCheckActive)
	if cond == nil || cond.Status != metav1.ConditionTrue || cond.Reason != ReasonActive {
		t.Fatalf("Active condition = %+v, want True/%s", cond, ReasonActive)
	}
	if cond.ObservedGeneration != 3 {
		t.Fatalf("observedGeneration = %d, want 3", cond.ObservedGeneration)
	}
}

func TestInactiveAdmissionCheckIsMarkedActive(t *testing.T) {
	_, after := reconcileCheck(t, admissionCheck("tpu-slices", ourController, metav1.Condition{
		Type: kueue.AdmissionCheckActive, Status: metav1.ConditionFalse, Reason: "Stale", LastTransitionTime: metav1.Now(),
	}))
	if !apimeta.IsStatusConditionTrue(after.Status.Conditions, kueue.AdmissionCheckActive) {
		t.Fatalf("Active condition not true: %+v", after.Status.Conditions)
	}
}

func TestOtherControllersAdmissionCheckIsLeftAlone(t *testing.T) {
	before, after := reconcileCheck(t, admissionCheck("provisioning", "example.com/other"))
	if len(after.Status.Conditions) != 0 || after.ResourceVersion != before.ResourceVersion {
		t.Fatalf("another controller's admission check was written: %+v", after.Status)
	}
}

func TestActiveAdmissionCheckIsNotRewritten(t *testing.T) {
	before, after := reconcileCheck(t, admissionCheck("tpu-slices", ourController, metav1.Condition{
		Type: kueue.AdmissionCheckActive, Status: metav1.ConditionTrue, Reason: ReasonActive,
		Message: "The controller provisions TPU slices for this admission check", ObservedGeneration: 3,
		LastTransitionTime: metav1.Now(),
	}))
	if after.ResourceVersion != before.ResourceVersion {
		t.Fatalf("an already active admission check was rewritten: %s -> %s", before.ResourceVersion, after.ResourceVersion)
	}
}

func TestDeletedAdmissionCheckIsIgnored(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := kueue.AddToScheme(scheme); err != nil {
		t.Fatalf("add kueue to scheme: %v", err)
	}
	r := &AdmissionCheckReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), ControllerName: ourController}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Name: "gone"}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
}
