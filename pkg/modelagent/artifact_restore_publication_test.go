package modelagent

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/constants"
)

func TestSharedRestoreAnnotationChangesAfterReadyReport(t *testing.T) {
	for _, tc := range []struct {
		name, key, value string
		wantReady        bool
	}{
		{"ordinary annotation", "description", "updated", true},
		{"evicted", artifactResidencyAnnotation, string(ModelStatusEvicted), false},
		{"new request", testRestoreAnnotation, "request-2", false},
		{"different HF model", hfModelIDAnnotationKey, "other/model", false},
		{"different HF commit", hfSHAAnnotationKey, "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", false},
		{"repair requested", "ome.io/repair-request", "new", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			label, retries := restoreWithAnnotationChangeAfterReport(t, tc.key, tc.value)
			if tc.wantReady {
				require.Equal(t, string(Ready), label, "the original attempt should finish")
				require.Zero(t, retries, "an ordinary annotation must not schedule another attempt")
			} else {
				require.NotEqual(t, string(Ready), label, "the old attempt must not publish the Ready label")
			}
		})
	}
}

func restoreWithAnnotationChangeAfterReport(t *testing.T, key, value string) (string, int) {
	t.Helper()
	s, task, input := newSharedRestoreFixture(t)
	s.metrics = NewMetrics(prometheus.NewRegistry())
	s.samePathWaitDelay, s.samePathWaitTimeout = time.Millisecond, time.Second
	task.SamePathWaitStartedAt = time.Time{}
	current := task.BaseModel.DeepCopy()
	s.baseModelLister = &mockBaseModelLister{models: []*v1beta1.BaseModel{current}}
	client := s.kubeClient.(*fake.Clientset)
	changed := false
	client.PrependReactor("update", "configmaps", func(action ktesting.Action) (bool, runtime.Object, error) {
		cm := action.(ktesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		entry, err := existingModelEntry(cm.Data, input.ChildModelKey)
		if changed || err != nil || entry.Status != ModelStatusReady || entry.ArtifactRehydrationID != "request-1" {
			return false, nil, nil
		}
		// Commit the Ready report, then change an annotation before the Ready label publishes.
		require.NoError(t, client.Tracker().Update(schema.GroupVersionResource{Version: "v1", Resource: "configmaps"}, cm, cm.Namespace))
		changed = true
		current = current.DeepCopy()
		current.Annotations[key] = value
		_, err = s.omeClient.OmeV1beta1().BaseModels(current.Namespace).Update(context.Background(), current, metav1.UpdateOptions{})
		require.NoError(t, err)
		s.baseModelLister = &mockBaseModelLister{models: []*v1beta1.BaseModel{current}}
		return true, cm, nil
	})
	require.NoError(t, s.processTask(task))
	require.True(t, changed, "metadata must change after an actual committed Ready report")
	cm, err := s.configMapReconciler.getConfigMap(context.Background())
	require.NoError(t, err)
	entry, err := existingModelEntry(cm.Data, input.ChildModelKey)
	require.NoError(t, err)
	require.Equal(t, ModelStatusReady, entry.Status)
	require.Equal(t, input.ChildModelUID, entry.ModelUID)
	require.Equal(t, "request-1", entry.ArtifactRehydrationID)
	node, err := client.CoreV1().Nodes().Get(context.Background(), s.configMapReconciler.nodeName, metav1.GetOptions{})
	require.NoError(t, err)
	label := node.Labels[constants.GetBaseModelLabel(task.BaseModel.Namespace, task.BaseModel.Name)]
	s.taskQueue.mutex.Lock()
	defer s.taskQueue.mutex.Unlock()
	return label, len(s.taskQueue.pending)
}
