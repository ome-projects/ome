package placement

import (
	"context"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

type registrationReadError struct {
	request context.Context
}

func (failure registrationReadError) Error() string {
	if err := failure.request.Err(); err != nil {
		return err.Error()
	}
	return "registration read is active"
}

func TestReadSplitCapacityClosesRequestBeforeReportingError(t *testing.T) {
	fixture := newCapacityProviderFixture(t)
	var registrationReads int
	fixture.r.APIReader = fakeclient.Wrap(t, fixture.r.Client.(client.WithWatch), fakeclient.WithInterceptors(interceptor.Funcs{
		Get: func(request context.Context, reader client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if _, registration := object.(*v1beta1.WorkloadCluster); registration {
				registrationReads++
				if registrationReads == 2 {
					return registrationReadError{request}
				}
			}
			return reader.Get(request, key, object, options...)
		},
	}))
	samples, err := fixture.r.readSplitCapacity(t.Context(), fixture.source, fixture.clusters[:1], fixture.clock.Now())
	want := "cluster \"member-a\" capacity inputs changed: " + context.Canceled.Error()
	if samples != nil || err == nil || err.Error() != want {
		t.Fatalf("got samples %v and error %v, want no samples and %q", samples, err, want)
	}
}
