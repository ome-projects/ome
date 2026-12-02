package replay

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"sort"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

type observerReadClient struct {
	client.Client
	resource   reflect.Type
	remaining  int
	cause      error
	descending bool
}

func (reader *observerReadClient) failure(object runtime.Object) error {
	if reader.resource == reflect.TypeOf(object) {
		reader.remaining--
		if reader.remaining == 0 {
			return reader.cause
		}
	}
	return nil
}

func (reader *observerReadClient) Get(ctx context.Context, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
	if err := reader.failure(object); err != nil {
		return err
	}
	return reader.Client.Get(ctx, key, object, options...)
}

func (reader *observerReadClient) List(ctx context.Context, list client.ObjectList, options ...client.ListOption) error {
	if err := reader.failure(list); err != nil {
		return err
	}
	if err := reader.Client.List(ctx, list, options...); err != nil || !reader.descending {
		return err
	}
	switch objects := list.(type) {
	case *corev1.PodList:
		sort.Slice(objects.Items, func(i, j int) bool { return objects.Items[i].Name > objects.Items[j].Name })
	case *appsv1.ControllerRevisionList:
		sort.Slice(objects.Items, func(i, j int) bool { return objects.Items[i].Name > objects.Items[j].Name })
	}
	return nil
}

type observerReadCase struct {
	name     string
	resource runtime.Object
	read     int
	nextRows bool
	preview  v1beta1.ComponentType
	want     string
}

func TestObserveReturnsTheFirstReadError(t *testing.T) {
	for _, check := range []observerReadCase{
		{"service", &v1beta1.InferenceService{}, 1, false, "", "replay: read service: read refused"},
		{"routing protocol", &corev1.ServiceList{}, 1, false, "", "replay: tick 7: list routing Services: read refused"},
		{"revisions", &appsv1.ControllerRevisionList{}, 1, false, "", "replay: list revisions for the observer: read refused"},
		{"replica", &v1beta1.InferenceReplica{}, 1, false, "", "replay: read replica svc-a-engine: read refused"},
		{"pods", &corev1.PodList{}, 1, false, "", "replay: list pods of engine for the observer: read refused"},
		{"replica pass before traffic", &corev1.ServiceList{}, 2, true, v1beta1.EngineComponent, "replay: tick 7: read engine replica update: read refused"},
		{"traffic before missing preview replica", &corev1.ServiceList{}, 2, false, v1beta1.DecoderComponent, "read traffic sample Services: read refused"},
		{"traffic endpoints", &discoveryv1.EndpointSliceList{}, 1, false, "", "read traffic sample EndpointSlices: read refused"},
		{"preview pass", &corev1.NodeList{}, 1, false, v1beta1.EngineComponent, "replay: tick 7 preview engine updates: read refused"},
	} {
		t.Run(check.name, func(t *testing.T) { check.run(t) })
	}
}

func (check observerReadCase) run(t *testing.T) {
	t.Helper()
	d, err := newDriver(t.Context(), mustParseWalk(t), Options{ObserveReplicaUpdates: check.nextRows})
	if err != nil {
		t.Fatal(err)
	}
	if check.preview != "" {
		d.opts.UpdatePreview = &UpdatePreviewOptions{Component: check.preview}
	}
	d.opts.Observer = func(TickView) { t.Error("observer received an incomplete tick") }
	previous := []UpdateStart{{Index: 1, Target: "previous-version"}}
	d.previewStarts = slices.Clone(previous)
	cause := errors.New("read refused")
	d.cluster.cli = &observerReadClient{Client: d.cluster.cli, resource: reflect.TypeOf(check.resource), remaining: check.read, cause: cause}
	err = d.observe(t.Context(), 7)
	if !errors.Is(err, cause) || err.Error() != check.want {
		t.Fatalf("got %v, want %q wrapping the refused read", err, check.want)
	}
	if !reflect.DeepEqual(d.previewStarts, previous) {
		t.Fatalf("failed read changed the saved starts to %v", d.previewStarts)
	}
}
