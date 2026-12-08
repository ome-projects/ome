package schedulerrollout

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/constants"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/query"
	"sigs.k8s.io/ome/tests/integration/util"
)

func (r *roll) kubeletStep(t *testing.T) {
	t.Helper()
	now := time.Now()
	var leaving []*corev1.Pod
	for _, p := range sortedPods(r.pods) {
		if now.Before(r.startAt[p.UID]) {
			continue
		}
		if p.DeletionTimestamp != nil {
			leaving = append(leaving, p)
		} else if p.Spec.NodeName != "" {
			r.markRunning(t, p)
		}
	}
	if r.split {
		leaving = r.splitOrder(now, leaving)
	}
	if len(leaving) == 0 || now.Before(r.nextRemoval) || r.pods[r.removing] != nil {
		return
	}
	p := leaving[r.rng.Intn(len(leaving))]
	err := r.kube.CoreV1().Pods(p.Namespace).Delete(t.Context(), p.Name, metav1.DeleteOptions{
		GracePeriodSeconds: ptr.To(int64(0)), Preconditions: &metav1.Preconditions{UID: &p.UID}})
	require.NoError(t, err)
	r.removing = p.UID
	r.nextRemoval = now.Add(time.Duration(100+r.rng.Intn(550)) * time.Millisecond)
}

// Let two decoder pods go, then finish the prefills in the same batch before
// releasing the decoder's last two nodes. Only the controllers request deletes.
func (r *roll) splitOrder(now time.Time, leaving []*corev1.Pod) []*corev1.Pod {
	if len(leaving) == 0 {
		return leaving
	}
	// All requested deletions must finish even if the controllers change the batch order.
	if r.splitUntil.IsZero() {
		r.splitUntil = now.Add(12 * time.Second)
	}
	if !now.Before(r.splitUntil) {
		r.record("the directed deletion order reached its time limit")
		r.split = false
		return leaving
	}
	var decoderLeft, newPrefills int
	for _, p := range r.pods {
		if p.Labels[query.LabelInstanceIdx] == "0" && p.Labels[constants.OMEComponentLabel] == "decoder" && imageOf(p) == v1Image {
			decoderLeft++
		}
		if p.Labels[constants.OMEComponentLabel] == "engine" && p.Spec.NodeName != "" && imageOf(p) == v2Image {
			newPrefills++
		}
	}
	if newPrefills >= 2*r.firstBatch {
		r.split = false
		return leaving
	}
	want := "engine"
	if decoderLeft > 2 {
		want = "decoder"
	}
	return slices.DeleteFunc(leaving, func(p *corev1.Pod) bool { return p.Labels[constants.OMEComponentLabel] != want })
}

func (r *roll) markRunning(t *testing.T, p *corev1.Pod) {
	t.Helper()
	err := r.updateRunning(t.Context(), p, p.Status.PodIP)
	if !apierrors.IsConflict(err) {
		require.NoError(t, err)
	}
}

func (r *roll) updateRunning(ctx context.Context, p *corev1.Pod, ip string) error {
	ready := corev1.ConditionTrue
	for _, gate := range p.Spec.ReadinessGates {
		if !util.HasCondition(p.Status.Conditions, gate.ConditionType, corev1.ConditionTrue) {
			ready = corev1.ConditionFalse
		}
	}
	if p.Status.Phase == corev1.PodRunning && p.Status.PodIP == ip && util.HasCondition(p.Status.Conditions, corev1.PodReady, ready) {
		return nil
	}
	next := p.DeepCopy()
	next.Status.Phase = corev1.PodRunning
	if p.Status.PodIP != ip {
		next.Status.PodIP = ip
		next.Status.PodIPs = []corev1.PodIP{{IP: ip}}
	}
	setCondition(next, corev1.ContainersReady, corev1.ConditionTrue)
	setCondition(next, corev1.PodReady, ready)
	_, err := r.kube.CoreV1().Pods(p.Namespace).UpdateStatus(ctx, next, metav1.UpdateOptions{})
	return err
}

func setCondition(p *corev1.Pod, kind corev1.PodConditionType, status corev1.ConditionStatus) {
	condition := corev1.PodCondition{Type: kind, Status: status, LastTransitionTime: metav1.Now()}
	for i, c := range p.Status.Conditions {
		if c.Type == kind {
			if c.Status != status {
				p.Status.Conditions[i] = condition
			}
			return
		}
	}
	p.Status.Conditions = append(p.Status.Conditions, condition)
}
