package util

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/utils/testing/fakeclient"
)

func TestFixtureCreateRetriesATimeout(t *testing.T) {
	calls := fakeclient.CountingVerb(fakeclient.Create)
	setup := Fixtures{Client: fakeclient.New(t, calls, fakeclient.FailingVerb(fakeclient.Create, 1, etcdTimeout))}
	source := &v1beta1.InferenceService{ObjectMeta: metav1.ObjectMeta{Name: "local-service", Namespace: "team-a"}}
	if err := setup.Create(t.Context(), source); err != nil {
		t.Fatal(err)
	}
	if calls.Count() != 2 || source.ResourceVersion == "" {
		t.Fatalf("create calls = %d, resource version = %q, want the object from the second create", calls.Count(), source.ResourceVersion)
	}
}

func TestFixtureRequestReportsLastTimeoutAndAttemptCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var last error
		calls := 0
		err := retryFixtureRequest(t.Context(), func(context.Context) error {
			calls++
			last = fmt.Errorf("request %d: %w", calls, etcdTimeout)
			return last
		})
		if calls < 2 || !errors.Is(err, last) || !strings.HasPrefix(err.Error(), fmt.Sprintf("test setup failed on client call %d: ", calls)) {
			t.Fatalf("got %v after %d calls, want the last timeout and the attempt count", err, calls)
		}
		if elapsed := time.Since(start); elapsed != MediumTimeout {
			t.Fatalf("retried for %s, want %s", elapsed, MediumTimeout)
		}
	})
}

func TestFixtureRequestKeepsServerErrorWhenRetryExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		err := retryFixtureRequest(t.Context(), func(ctx context.Context) error {
			calls++
			if calls == 1 {
				return etcdTimeout
			}
			<-ctx.Done()
			return ctx.Err()
		})
		if calls != 2 || !errors.Is(err, etcdTimeout) || !strings.HasPrefix(err.Error(), "test setup failed on client call 2: ") {
			t.Fatalf("got %v after %d calls, want the server timeout after 2 attempts", err, calls)
		}
	})
}

func TestFixtureCreateReturnsPermanentErrors(t *testing.T) {
	ns := liveNamespace("taken")
	resource := schema.GroupResource{Resource: "namespaces"}
	forbidden := apierrors.NewForbidden(resource, ns.Name, errors.New("create denied"))
	plainReply := func(code int) error {
		return apierrors.NewGenericServerResponse(code, http.MethodPost, resource, ns.Name, http.StatusText(code), 0, true)
	}
	for _, tc := range []struct {
		name      string
		opts      []fakeclient.Option
		wantError func(error) bool
		wantCalls int
	}{
		{"forbidden", []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Create, 1, forbidden)}, apierrors.IsForbidden, 1},
		{"already exists", []fakeclient.Option{fakeclient.WithObjects(ns)}, apierrors.IsAlreadyExists, 1},
		{"already exists after timeout", []fakeclient.Option{fakeclient.WithObjects(ns), fakeclient.FailingVerb(fakeclient.Create, 1, etcdTimeout)}, apierrors.IsAlreadyExists, 2},
		{"plain text forbidden", []fakeclient.Option{fakeclient.FailingVerb(fakeclient.Create, 1, plainReply(http.StatusForbidden))}, apierrors.IsForbidden, 1},
		{"plain text duplicate after timeout", []fakeclient.Option{
			fakeclient.FailingVerb(fakeclient.Create, 1, etcdTimeout),
			fakeclient.FailingVerb(fakeclient.Create, 2, plainReply(http.StatusConflict)),
		}, apierrors.IsAlreadyExists, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := fakeclient.CountingVerb(fakeclient.Create)
			setup := Fixtures{Client: fakeclient.New(t, append(tc.opts, calls)...)}
			err := setup.Create(t.Context(), liveNamespace(ns.Name))
			if !tc.wantError(err) || calls.Count() != tc.wantCalls {
				t.Fatalf("got %v after %d calls, want %s after %d", err, calls.Count(), tc.name, tc.wantCalls)
			}
		})
	}
}

func TestFixtureCreateTriesAGeneratedNameOnce(t *testing.T) {
	calls := fakeclient.CountingVerb(fakeclient.Create)
	setup := Fixtures{Client: fakeclient.New(t, calls, fakeclient.FailingVerb(fakeclient.Create, 1, etcdTimeout))}
	ns := liveNamespace("")
	ns.GenerateName = "fixture-"
	if err := setup.Create(t.Context(), ns); !errors.Is(err, etcdTimeout) || calls.Count() != 1 {
		t.Fatalf("got %v after %d client calls, want the first timeout", err, calls.Count())
	}
}

func TestFixtureGetRetriesATimeout(t *testing.T) {
	want := liveNamespace("stored")
	calls := fakeclient.CountingVerb(fakeclient.Get)
	setup := Fixtures{Client: fakeclient.New(t, fakeclient.WithObjects(want), calls, fakeclient.FailingVerb(fakeclient.Get, 1, etcdTimeout))}
	got := liveNamespace("")
	if err := setup.Get(t.Context(), client.ObjectKeyFromObject(want), got); err != nil {
		t.Fatal(err)
	}
	if got.Name != want.Name || calls.Count() != 2 {
		t.Fatalf("got %q after %d reads, want %q after 2", got.Name, calls.Count(), want.Name)
	}
}

func TestFixtureClientCallsEndAtTheEarlierDeadline(t *testing.T) {
	setup := Fixtures{Client: fakeclient.New(t, fakeclient.WithInterceptors(interceptor.Funcs{
		Create: func(ctx context.Context, _ client.WithWatch, _ client.Object, _ ...client.CreateOption) error {
			<-ctx.Done()
			return ctx.Err()
		},
		Get: func(ctx context.Context, _ client.WithWatch, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}))}
	ns := liveNamespace("example")
	for _, tc := range []struct {
		name string
		call func(context.Context) error
	}{
		{"create", func(ctx context.Context) error { return setup.Create(ctx, ns) }},
		{"get", func(ctx context.Context) error { return setup.Get(ctx, client.ObjectKeyFromObject(ns), ns) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				for _, limit := range []time.Duration{ShortTimeout, LongTimeout} {
					start := time.Now()
					ctx, cancel := context.WithTimeout(t.Context(), limit)
					err := tc.call(ctx)
					cancel()
					want := min(limit, MediumTimeout)
					if elapsed := time.Since(start); elapsed != want || !errors.Is(err, context.DeadlineExceeded) {
						t.Errorf("caller allowed %s, got %v after %s, want a timeout after %s", limit, err, elapsed, want)
					}
				}
			})
		})
	}
}

func TestFixtureRequestSkipsACanceledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	err := retryFixtureRequest(ctx, func(context.Context) error {
		t.Error("called the client after cancellation")
		return nil
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the caller's cancellation", err)
	}
}
