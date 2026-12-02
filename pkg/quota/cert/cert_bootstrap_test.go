package cert

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/open-policy-agent/cert-controller/pkg/rotator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/util/uuid"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// TestBootstrapValidatesBeforeBinding checks which missing field the caller sees first.
func TestBootstrapValidatesBeforeBinding(t *testing.T) {
	var options Options
	fields := []struct {
		name  string
		value *string
	}{
		{"namespace", &options.Namespace},
		{"secret name", &options.SecretName},
		{"service name", &options.ServiceName},
		{"webhook config name", &options.WebhookConfigName},
		{"cert directory", &options.CertDir},
		{"CA name", &options.CAName},
		{"CA organization", &options.CAOrganization},
	}
	address := availableProbeAddress(t)
	for _, field := range fields {
		t.Run(field.name, func(t *testing.T) {
			err := Bootstrap(t.Context(), nil, options, address)
			require.EqualError(t, err, "internal cert management: "+field.name+" is required")
			requireFreeProbeAddress(t, address)
		})
		*field.value = field.name
	}
}

// TestBootstrapReportsManagerErrors checks which construction error the caller can act on.
func TestBootstrapReportsManagerErrors(t *testing.T) {
	const prefix = "internal cert management: building the bootstrap manager: "
	t.Run("missing connection settings", func(t *testing.T) {
		address := availableProbeAddress(t)
		require.EqualError(t, Bootstrap(t.Context(), nil, complete(), address), prefix+"must specify Config")
		requireFreeProbeAddress(t, address)
	})
	t.Run("another listener owns the address", func(t *testing.T) {
		owner, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = owner.Close() })
		address := owner.Addr().String()
		_, bindErr := net.Listen("tcp", address)
		require.ErrorIs(t, bindErr, syscall.EADDRINUSE)
		err = Bootstrap(t.Context(), &rest.Config{Host: "http://example.invalid"}, complete(), address)
		require.EqualError(t, err, prefix+"error listening on "+address+": "+bindErr.Error())
		require.ErrorIs(t, err, syscall.EADDRINUSE)
		require.NoError(t, owner.Close())
		requireFreeProbeAddress(t, address)
	})
}

// availableProbeAddress chooses an unused loopback port for the next Bootstrap call.
func availableProbeAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// requireFreeProbeAddress tries the bind the quota manager makes immediately after startup.
func requireFreeProbeAddress(t *testing.T, address string) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	require.NoError(t, err, "binding the probe address immediately after Bootstrap returned")
	require.NoError(t, listener.Close())
}

// requireBoundProbeAddress checks the error a caller gets when reusing the same address.
func requireBoundProbeAddress(t *testing.T, address string) {
	t.Helper()
	listener, err := net.Listen("tcp", address)
	if err == nil {
		require.NoError(t, listener.Close())
	}
	require.ErrorIs(t, err, syscall.EADDRINUSE)
}

type pendingCertificateRequest struct {
	started chan struct{}
	finish  chan struct{}
	once    sync.Once
}

// RoundTrip keeps certificate discovery pending until the test lets it finish.
func (p *pendingCertificateRequest) RoundTrip(*http.Request) (*http.Response, error) {
	p.once.Do(func() { close(p.started) })
	<-p.finish
	return nil, errors.New("certificate lookup ended")
}

type bootstrapTestManager struct {
	ctrl.Manager
	controllerName string
	ready          chan struct{}
	checkError     error
	run            func(context.Context, chan struct{}) error
	work           func(context.Context, chan struct{}) error
}

// Add isolates the process-wide controller name and lets a test choose when the certificate is ready.
func (m *bootstrapTestManager) Add(runnable manager.Runnable) error {
	if certificate, ok := runnable.(*rotator.CertRotator); ok {
		if certificate.ControllerName != "cert-rotator-bootstrap" {
			return fmt.Errorf("unexpected certificate controller name %q", certificate.ControllerName)
		}
		certificate.ControllerName = m.controllerName
		m.ready = certificate.IsReady
		if m.work != nil {
			return m.Manager.Add(manager.RunnableFunc(func(ctx context.Context) error {
				return m.work(ctx, certificate.IsReady)
			}))
		}
	}
	if _, probe := runnable.(*manager.Server); m.work != nil && !probe {
		return nil
	}
	return m.Manager.Add(runnable)
}

// certificateResult lets the test probe first, then completes the retry or readiness path.
func certificateResult(started, finish chan struct{}, failure error) func(context.Context, chan struct{}) error {
	return func(ctx context.Context, ready chan struct{}) error {
		close(started)
		<-finish
		if failure != nil {
			return failure
		}
		close(ready)
		<-ctx.Done()
		return nil
	}
}

func TestBootstrapPassesTheCallerDeadlineAndValues(t *testing.T) {
	type requestKey struct{}
	request := context.WithValue(t.Context(), requestKey{}, "certificate-request")
	caller, cancel := context.WithTimeout(request, time.Hour)
	defer cancel()
	managerError := errors.New("certificate manager stopped")
	var received context.Context
	useBootstrapManager(t, func(manager *bootstrapTestManager) {
		manager.run = func(managerContext context.Context, _ chan struct{}) error {
			received = managerContext
			return managerError
		}
	})

	err := Bootstrap(caller, &rest.Config{Host: "http://example.invalid"}, complete(), "")
	require.ErrorIs(t, err, managerError)
	require.NotNil(t, received)
	require.Equal(t, caller.Value(requestKey{}), received.Value(requestKey{}))
	deadline, _ := caller.Deadline()
	receivedDeadline, ok := received.Deadline()
	require.True(t, ok)
	require.Equal(t, deadline, receivedDeadline)
}

// TestBootstrapServesUntilCertificateWorkEnds runs the manager's HTTP server with a controlled certificate result.
func TestBootstrapServesUntilCertificateWorkEnds(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
	}{
		{"certificate is ready", nil},
		{"certificate cannot be mounted", errors.New("could not mount certs")},
	} {
		t.Run(test.name, func(t *testing.T) {
			started, release := make(chan struct{}), make(chan struct{})
			finish := sync.OnceFunc(func() { close(release) })
			defer finish()
			useBootstrapManager(t, func(m *bootstrapTestManager) {
				m.work = certificateResult(started, release, test.err)
			})
			address, returned := startBootstrapWithProbe(t, t.Context(), &rest.Config{Host: "http://example.invalid"}, started)
			checkPendingProbe(t, address)
			finish()
			err := bootstrapResult(t, returned)
			if test.err == nil {
				require.NoError(t, err)
			} else {
				require.EqualError(t, err, "internal cert management: "+test.err.Error())
				require.ErrorIs(t, err, test.err)
			}
			requireFreeProbeAddress(t, address)
		})
	}
}

// startBootstrapWithProbe waits until certificate work begins so the test can probe during the wait.
func startBootstrapWithProbe(t *testing.T, ctx context.Context, config *rest.Config, started <-chan struct{}) (string, <-chan error) {
	t.Helper()
	address := availableProbeAddress(t)
	returned := make(chan error, 1)
	go func() { returned <- Bootstrap(ctx, config, complete(), address) }()
	select {
	case <-started:
	case err := <-returned:
		t.Fatalf("Bootstrap returned before starting the certificate: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("certificate work did not start")
	}
	return address, returned
}

// AddHealthzCheck can return a registration error before the manager starts.
func (m *bootstrapTestManager) AddHealthzCheck(name string, check healthz.Checker) error {
	if m.checkError != nil {
		return m.checkError
	}
	return m.Manager.AddHealthzCheck(name, check)
}

// Start runs the real manager unless the test supplies its certificate result.
func (m *bootstrapTestManager) Start(ctx context.Context) error {
	if m.run != nil {
		return m.run(ctx, m.ready)
	}
	return m.Manager.Start(ctx)
}

// useBootstrapManager wraps each new manager for one serial test. Controller names are process-wide.
func useBootstrapManager(t *testing.T, configure func(*bootstrapTestManager)) string {
	t.Helper()
	name := string(uuid.NewUUID())
	newManager := ctrl.NewManager
	t.Cleanup(func() { ctrl.NewManager = newManager })
	ctrl.NewManager = func(config *rest.Config, options ctrl.Options) (ctrl.Manager, error) {
		assert.Equal(t, "0", options.Metrics.BindAddress)
		assert.False(t, options.LeaderElection)
		mgr, err := newManager(config, options)
		if err != nil {
			return nil, err
		}
		wrapped := &bootstrapTestManager{Manager: mgr, controllerName: name}
		configure(wrapped)
		return wrapped, nil
	}
	return name
}

// TestBootstrapCanReturnWithTheProbeBound checks the errors for which the quota command must exit.
func TestBootstrapCanReturnWithTheProbeBound(t *testing.T) {
	t.Run("caller cancels while the probe answers", checkProbeAfterCancellation)
	t.Run("second call fails to register the controller", checkProbeAfterRegistrationFailure)
}

// checkProbeAfterCancellation keeps Kubernetes discovery pending through the caller's next bind.
func checkProbeAfterCancellation(t *testing.T) {
	stopped := make(chan error, 1)
	useBootstrapManager(t, func(m *bootstrapTestManager) {
		m.run = func(ctx context.Context, _ chan struct{}) error {
			err := m.Manager.Start(ctx)
			stopped <- err
			return err
		}
	})
	pending := &pendingCertificateRequest{started: make(chan struct{}), finish: make(chan struct{})}
	defer close(pending.finish)
	config := &rest.Config{Host: "http://example.invalid", Transport: pending}
	ctx, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	address, returned := startBootstrapWithProbe(t, ctx, config, pending.started)
	t.Cleanup(func() { _ = bootstrapResult(t, stopped) })
	checkPendingProbe(t, address)
	cancel(errors.New("caller stopped certificate setup"))
	if err := bootstrapResult(t, returned); err != context.Canceled {
		t.Fatalf("Bootstrap returned %v, want context.Canceled", err)
	}
	// The caller can return while the manager still waits for certificate discovery and owns the listener.
	requireBoundProbeAddress(t, address)
}

// checkProbeAfterRegistrationFailure registers one controller and retries its name on a free address.
func checkProbeAfterRegistrationFailure(t *testing.T) {
	started := make(chan struct{}, 2)
	var managerWithProbe ctrl.Manager
	name := useBootstrapManager(t, func(m *bootstrapTestManager) {
		managerWithProbe = m.Manager
		m.work = func(ctx context.Context, ready chan struct{}) error {
			started <- struct{}{}
			close(ready)
			<-ctx.Done()
			return nil
		}
	})
	config := &rest.Config{Host: "http://example.invalid"}
	require.NoError(t, Bootstrap(t.Context(), config, complete(), ""))
	address := availableProbeAddress(t)
	err := Bootstrap(t.Context(), config, complete(), address)
	t.Cleanup(func() {
		// Starting the test manager with the canceled test context closes its listener.
		_ = managerWithProbe.Start(t.Context())
		requireFreeProbeAddress(t, address)
	})
	message := "controller with name " + name + " already exists. Controller names must be unique to avoid multiple controllers reporting the same metric. This validation can be disabled via the SkipNameValidation option"
	require.EqualError(t, err, "internal cert management: "+message)
	require.EqualError(t, errors.Unwrap(err), message)
	require.Len(t, started, 1, "registration failed before the second manager could start")
	// The manager binds during construction. Registration fails before Start can close its listener.
	requireBoundProbeAddress(t, address)
}

// checkPendingProbe checks both forms of the liveness check and the absence of a readiness check.
func checkPendingProbe(t *testing.T, address string) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: 5 * time.Second}
	for _, test := range []struct {
		path   string
		status int
		body   string
	}{
		{"/healthz", http.StatusOK, "ok"},
		{"/healthz/healthz", http.StatusOK, "ok"},
		{"/healthz?verbose", http.StatusOK, "[+]healthz ok\nhealthz check passed\n"},
		{"/readyz", http.StatusNotFound, "404 page not found\n"},
	} {
		response, err := client.Get("http://" + address + test.path)
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		require.NoError(t, response.Body.Close())
		require.NoError(t, err)
		require.Equal(t, test.status, response.StatusCode, test.path)
		require.Equal(t, test.body, string(body), test.path)
	}
}

// bootstrapResult bounds tests that deliberately keep a manager or a lookup running.
func bootstrapResult(t *testing.T, returned <-chan error) error {
	t.Helper()
	select {
	case err := <-returned:
		return err
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for Bootstrap")
		return nil
	}
}

// TestBootstrapWaitsForCertificateResult distinguishes exhausted certificate retries from a clean manager stop.
func TestBootstrapWaitsForCertificateResult(t *testing.T) {
	config := &rest.Config{Host: "http://example.invalid"}
	for _, test := range []struct {
		name string
		err  error
		want string
	}{
		{"certificate mount retries end", errors.New("could not mount certs"), "could not mount certs"},
		{"certificate injection retries end", errors.New("could not inject certs to webhooks"), "could not inject certs to webhooks"},
		{"manager stops without an error", nil, "the bootstrap manager stopped before the certificate was ready"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var messages []string
			recordBootstrapMessages(t, &messages)
			useBootstrapManager(t, func(m *bootstrapTestManager) {
				m.run = func(context.Context, chan struct{}) error { return test.err }
			})
			err := Bootstrap(t.Context(), config, complete(), "")
			require.EqualError(t, err, "internal cert management: "+test.want)
			requireSingleLogMessage(t, messages, certificateStartMessage)
			if test.err != nil {
				require.ErrorIs(t, err, test.err)
			}
		})
	}
}

// TestBootstrapChecksOnlyAGivenAddress checks the health check error before certificate registration.
func TestBootstrapChecksOnlyAGivenAddress(t *testing.T) {
	config := &rest.Config{Host: "http://example.invalid"}
	checkError := errors.New("probe registration failed")
	var managerContext context.Context
	useBootstrapManager(t, func(m *bootstrapTestManager) {
		m.checkError = checkError
		m.run = func(received context.Context, _ chan struct{}) error {
			managerContext = received
			return nil
		}
	})
	for _, address := range []string{"", "0"} {
		err := Bootstrap(t.Context(), config, complete(), address)
		if address == "" {
			require.EqualError(t, err, "internal cert management: the bootstrap manager stopped before the certificate was ready")
			require.NotNil(t, managerContext)
			require.ErrorIs(t, managerContext.Err(), context.Canceled)
			require.NoError(t, t.Context().Err())
		} else {
			require.EqualError(t, err, "internal cert management: bootstrap health check: "+checkError.Error())
			require.ErrorIs(t, err, checkError)
		}
	}
}

// TestBootstrapWaitsForShutdownAfterReadiness keeps the manager busy after the rotator closes its ready channel.
func TestBootstrapWaitsForShutdownAfterReadiness(t *testing.T) {
	synctest.Test(t, checkBootstrapShutdown)
}

// checkBootstrapShutdown lets both goroutines reach their waits before the test releases the manager.
func checkBootstrapShutdown(t *testing.T) {
	var messages []string
	recordBootstrapMessages(t, &messages)
	stopping, finish := make(chan struct{}, 1), make(chan struct{})
	release := sync.OnceFunc(func() { close(finish) })
	defer release()
	useBootstrapManager(t, func(m *bootstrapTestManager) {
		m.run = func(ctx context.Context, ready chan struct{}) error {
			close(ready)
			<-ctx.Done()
			stopping <- struct{}{}
			<-finish
			return errors.New("error after readiness")
		}
	})
	returned := make(chan error, 1)
	go func() {
		returned <- Bootstrap(t.Context(), &rest.Config{Host: "http://example.invalid"}, complete(), "")
	}()
	synctest.Wait()
	require.Len(t, stopping, 1, "the ready manager did not receive cancellation")
	require.Empty(t, returned, "Bootstrap returned before the manager stopped")
	requireSingleLogMessage(t, messages, certificateStartMessage)
	release()
	require.NoError(t, bootstrapResult(t, returned))
	requireSingleLogMessage(t, messages[1:], `{"logger":"cert-bootstrap","level":0,"msg":"webhook certificate ready"}`)
}

const certificateStartMessage = `{"logger":"cert-bootstrap","level":0,"msg":"generating the webhook certificate and injecting the caBundle","secret":"quota-webhook-cert","webhookConfig":"quota.ome.io"}`

func recordBootstrapMessages(t *testing.T, messages *[]string) {
	t.Helper()
	original := ctrl.Log
	ctrl.Log = funcr.NewJSON(func(line string) { *messages = append(*messages, line) }, funcr.Options{})
	t.Cleanup(func() { ctrl.Log = original })
}

// requireSingleLogMessage checks exactly what the operator sees at one stage of startup.
func requireSingleLogMessage(t *testing.T, messages []string, expected string) {
	t.Helper()
	require.Len(t, messages, 1)
	require.JSONEq(t, expected, messages[0])
}

// TestBootstrapReturnsTheCallerDeadline checks that the manager can finish after the caller's deadline.
func TestBootstrapReturnsTheCallerDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		finish := make(chan struct{})
		defer close(finish)
		useBootstrapManager(t, func(m *bootstrapTestManager) {
			m.run = func(context.Context, chan struct{}) error { <-finish; return nil }
		})
		ctx, cancel := context.WithDeadlineCause(t.Context(), time.Now(), errors.New("certificate setup took too long"))
		defer cancel()
		err := Bootstrap(ctx, &rest.Config{Host: "http://example.invalid"}, complete(), "")
		if err != context.DeadlineExceeded {
			t.Fatalf("Bootstrap returned %v, want context.DeadlineExceeded", err)
		}
	})
}
