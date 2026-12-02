package routing

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNewObserverExecutor_NonPositiveWorkersOrNegativeQueue_ReturnsError(t *testing.T) {
	for _, tc := range []struct {
		name          string
		workers       int
		queueCapacity int
	}{
		{name: "zero workers", workers: 0, queueCapacity: 1},
		{name: "negative workers", workers: -1, queueCapacity: 1},
		{name: "negative queue capacity", workers: 1, queueCapacity: -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := NewObserverExecutor(tc.workers, tc.queueCapacity); err == nil {
				t.Fatal("NewObserverExecutor() error = nil, want invalid-bound error")
			}
		})
	}

	if _, err := NewObserverExecutor(1, 0); err != nil {
		t.Fatalf("NewObserverExecutor() with an unbuffered queue error = %v", err)
	}
}

func TestObserverExecutor_TwelveJobsTwoWorkers_RunsAtMostTwoAtOnce(t *testing.T) {
	const (
		workerCount = 2
		jobCount    = 12
	)
	executor, _, _ := startTestObserverExecutor(t, workerCount, jobCount)

	release := make(chan struct{})
	started := make(chan struct{}, jobCount)
	var inFlight atomic.Int32
	var maximum atomic.Int32
	futures := make([]*ObserverFuture, 0, jobCount)
	for range jobCount {
		future, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
			current := inFlight.Add(1)
			defer inFlight.Add(-1)
			for {
				old := maximum.Load()
				if current <= old || maximum.CompareAndSwap(old, current) {
					break
				}
			}
			started <- struct{}{}
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			t.Fatalf("Submit() error = %v", err)
		}
		futures = append(futures, future)
	}

	for range workerCount {
		select {
		case <-started:
		case <-time.After(observerTestTimeout):
			t.Fatal("configured workers did not start")
		}
	}
	select {
	case <-started:
		t.Fatal("more jobs started than the configured worker bound")
	default:
	}
	close(release)
	for _, future := range futures {
		if err := waitFuture(t, future); err != nil {
			t.Fatalf("ObserverFuture.Wait() error = %v", err)
		}
	}
	if got := maximum.Load(); got != workerCount {
		t.Fatalf("maximum concurrent jobs = %d, want %d", got, workerCount)
	}
}

func TestObserverExecutor_QueuedJobCancelled_NeverRunsItReportsCanceled(t *testing.T) {
	executor, _, _ := startTestObserverExecutor(t, 1, 1)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	first, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
		close(firstStarted)
		select {
		case <-releaseFirst:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatalf("Submit(first) error = %v", err)
	}
	<-firstStarted

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	var invoked atomic.Bool
	queued, err := executor.Submit(queuedCtx, observerTestTimeout, func(context.Context) error {
		invoked.Store(true)
		return nil
	})
	if err != nil {
		t.Fatalf("Submit(queued) error = %v", err)
	}
	cancelQueued()
	if err := waitFuture(t, queued); !errors.Is(err, context.Canceled) {
		t.Fatalf("queued ObserverFuture.Wait() error = %v, want context.Canceled", err)
	}

	close(releaseFirst)
	if err := waitFuture(t, first); err != nil {
		t.Fatalf("first ObserverFuture.Wait() error = %v", err)
	}
	select {
	case <-queued.task.done:
	case <-time.After(observerTestTimeout):
		t.Fatal("cancelled queued job was not resolved")
	}
	if invoked.Load() {
		t.Fatal("cancelled queued job was invoked")
	}
}

func TestObserverExecutor_QueueFullAndCallerCancels_SubmitReturnsCanceled(t *testing.T) {
	executor, _, _ := startTestObserverExecutor(t, 1, 0)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	first, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
		close(firstStarted)
		select {
		case <-releaseFirst:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatalf("Submit(first) error = %v", err)
	}
	<-firstStarted

	queuedCtx, cancelQueued := context.WithCancel(context.Background())
	submitDone := make(chan error, 1)
	go func() {
		_, submitErr := executor.Submit(queuedCtx, observerTestTimeout, func(context.Context) error {
			t.Error("job from cancelled Submit was invoked")
			return nil
		})
		submitDone <- submitErr
	}()
	cancelQueued()
	select {
	case err := <-submitDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Submit() error = %v, want context.Canceled", err)
		}
	case <-time.After(observerTestTimeout):
		t.Fatal("Submit() stayed blocked after its context was cancelled")
	}

	close(releaseFirst)
	if err := waitFuture(t, first); err != nil {
		t.Fatalf("first ObserverFuture.Wait() error = %v", err)
	}
}

func TestObserverExecutor_JobWaitsInQueue_TimeoutStartsWhenAWorkerTakesIt(t *testing.T) {
	const jobTimeout = 100 * time.Millisecond
	executor, _, _ := startTestObserverExecutor(t, 1, 1)

	firstStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	first, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
		close(firstStarted)
		select {
		case <-releaseFirst:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	if err != nil {
		t.Fatalf("Submit(first) error = %v", err)
	}
	<-firstStarted

	secondStarted := make(chan error, 1)
	second, err := executor.Submit(context.Background(), jobTimeout, func(ctx context.Context) error {
		secondStarted <- ctx.Err()
		<-ctx.Done()
		return ctx.Err()
	})
	if err != nil {
		t.Fatalf("Submit(second) error = %v", err)
	}
	select {
	case err := <-secondStarted:
		t.Fatalf("queued job started before a worker was available, initial context error = %v", err)
	case <-time.After(2 * jobTimeout):
	}
	select {
	case <-second.task.done:
		t.Fatalf("queued job timed out before acquiring a worker: %v", second.task.err)
	default:
	}

	close(releaseFirst)
	if err := waitFuture(t, first); err != nil {
		t.Fatalf("first ObserverFuture.Wait() error = %v", err)
	}
	select {
	case err := <-secondStarted:
		if err != nil {
			t.Fatalf("job context was already expired at worker acquisition: %v", err)
		}
	case <-time.After(observerTestTimeout):
		t.Fatal("queued job did not start after worker release")
	}
	if err := waitFuture(t, second); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("second ObserverFuture.Wait() error = %v, want context.DeadlineExceeded", err)
	}
}

func TestObserverExecutor_SubmitContextCarriesAValue_JobSeesIt(t *testing.T) {
	type contextKey struct{}
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	submitCtx := context.WithValue(context.Background(), contextKey{}, "request-value")
	observed := make(chan any, 1)
	future, err := executor.Submit(submitCtx, observerTestTimeout, func(ctx context.Context) error {
		observed <- ctx.Value(contextKey{})
		return nil
	})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}
	if err := waitFuture(t, future); err != nil {
		t.Fatalf("ObserverFuture.Wait() error = %v", err)
	}
	if got := <-observed; got != "request-value" {
		t.Fatalf("job context value = %v, want request-value", got)
	}
}

func TestObserverExecutor_Shutdown_CancelsRunningSkipsQueuedRefusesNew(t *testing.T) {
	executor, cancelExecutor, executorDone := startTestObserverExecutor(t, 1, 2)

	runningStarted := make(chan struct{})
	running, err := executor.Submit(context.Background(), observerTestTimeout, func(ctx context.Context) error {
		close(runningStarted)
		<-ctx.Done()
		return ctx.Err()
	})
	if err != nil {
		t.Fatalf("Submit(running) error = %v", err)
	}
	<-runningStarted

	var queuedInvocations atomic.Int32
	queued := make([]*ObserverFuture, 0, 2)
	for range 2 {
		future, submitErr := executor.Submit(context.Background(), observerTestTimeout, func(context.Context) error {
			queuedInvocations.Add(1)
			return nil
		})
		if submitErr != nil {
			t.Fatalf("Submit(queued) error = %v", submitErr)
		}
		queued = append(queued, future)
	}

	cancelExecutor()
	select {
	case err := <-executorDone:
		if err != nil {
			t.Fatalf("ObserverExecutor.Start() error = %v", err)
		}
	case <-time.After(observerTestTimeout):
		t.Fatal("ObserverExecutor.Start() did not complete clean shutdown")
	}
	if err := waitFuture(t, running); !errors.Is(err, context.Canceled) {
		t.Fatalf("running ObserverFuture.Wait() error = %v, want context.Canceled", err)
	}
	for _, future := range queued {
		if err := waitFuture(t, future); !errors.Is(err, context.Canceled) {
			t.Fatalf("queued ObserverFuture.Wait() error = %v, want context.Canceled", err)
		}
	}
	if got := queuedInvocations.Load(); got != 0 {
		t.Fatalf("queued jobs invoked during shutdown = %d, want 0", got)
	}
	if _, err := executor.Submit(context.Background(), observerTestTimeout, func(context.Context) error { return nil }); !errors.Is(err, ErrObserverExecutorStopped) {
		t.Fatalf("Submit() after shutdown error = %v, want ErrObserverExecutorStopped", err)
	}
}

func TestObserverExecutor_NotStartedStartedTwiceOrBadJob_ReturnsError(t *testing.T) {
	executor, err := NewObserverExecutor(1, 1)
	if err != nil {
		t.Fatalf("NewObserverExecutor() error = %v", err)
	}
	if _, err := executor.Submit(context.Background(), time.Second, func(context.Context) error { return nil }); !errors.Is(err, ErrObserverExecutorNotRunning) {
		t.Fatalf("Submit() before Start error = %v, want ErrObserverExecutorNotRunning", err)
	}

	started, cancel, done := startTestObserverExecutor(t, 1, 1)
	if err := started.Start(context.Background()); !errors.Is(err, ErrObserverExecutorAlreadyStarted) {
		t.Fatalf("second Start() error = %v, want ErrObserverExecutorAlreadyStarted", err)
	}
	if _, err := started.Submit(context.Background(), 0, func(context.Context) error { return nil }); err == nil {
		t.Fatal("Submit() with zero timeout error = nil")
	}
	if _, err := started.Submit(context.Background(), time.Second, nil); err == nil {
		t.Fatal("Submit() with nil job error = nil")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(observerTestTimeout):
		t.Fatal("ObserverExecutor.Start() did not stop")
	}
}

func TestObserverFuture_FourWaitersOnOneJob_AllReturnItsResult(t *testing.T) {
	executor, _, _ := startTestObserverExecutor(t, 1, 1)
	release := make(chan struct{})
	future, err := executor.Submit(context.Background(), observerTestTimeout, func(context.Context) error {
		<-release
		return nil
	})
	if err != nil {
		t.Fatalf("Submit() error = %v", err)
	}

	const waiterCount = 4
	results := make(chan error, waiterCount)
	var waiters sync.WaitGroup
	waiters.Add(waiterCount)
	for range waiterCount {
		go func() {
			defer waiters.Done()
			results <- future.Wait(context.Background())
		}()
	}
	close(release)
	waiters.Wait()
	close(results)
	for err := range results {
		if err != nil {
			t.Fatalf("ObserverFuture.Wait() error = %v", err)
		}
	}
}

// Observer limits bound probe and capacity requests.

func observerTestProbeConfig() ProbeConfig {
	return ProbeConfig{
		Path:             "/probe",
		Method:           "GET",
		AcceptStatuses:   []int{200},
		GateStatuses:     []int{503},
		Period:           2 * time.Second,
		Timeout:          time.Second,
		FailureThreshold: 3,
		SuccessThreshold: 2,
		AllFailedPolicy:  AllFailedPolicyPreserveTraffic,
	}
}

func observerTestCapacityConfig() CapacityConfig {
	return CapacityConfig{
		Path:    "/capacity",
		Method:  "GET",
		Format:  FormatReport,
		Period:  2 * time.Second,
		Timeout: time.Second,
		Samples: 10,
		Quorum:  2,
		MaxAge:  20 * time.Second,
	}
}

func TestObserverConfigValidate_EachLimitNonPositive_NamesTheField(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*ObserverConfig)
		want   string
	}{
		{name: "valid", mutate: func(*ObserverConfig) {}},
		{
			name:   "max concurrent reconciles must be positive",
			mutate: func(c *ObserverConfig) { c.MaxConcurrentReconciles = 0 },
			want:   "routing.observer.maxConcurrentReconciles",
		},
		{
			name:   "max concurrent requests must be positive",
			mutate: func(c *ObserverConfig) { c.MaxConcurrentRequests = -1 },
			want:   "routing.observer.maxConcurrentRequests",
		},
		{
			name:   "max response bytes must be positive",
			mutate: func(c *ObserverConfig) { c.MaxResponseBytes = 0 },
			want:   "routing.observer.maxResponseBytes",
		},
		{
			name:   "minimum period must be positive",
			mutate: func(c *ObserverConfig) { c.MinPeriod = -time.Second },
			want:   "routing.observer.minPeriod",
		},
		{
			name:   "max samples must be positive",
			mutate: func(c *ObserverConfig) { c.MaxSamples = 0 },
			want:   "routing.observer.maxSamples",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validObserverConfig()
			tt.mutate(&cfg)
			err := cfg.Validate()
			if tt.want == "" {
				if err != nil {
					t.Fatalf("Validate() = %v, want nil", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("Validate() = nil, want error containing %q", tt.want)
			}
			if got := err.Error(); !strings.Contains(got, tt.want) {
				t.Fatalf("Validate() = %q, want error containing %q", got, tt.want)
			}
		})
	}
}

func TestConfigValidate_ObserverLimitsMissing_FailsOnlyWhenEnabled(t *testing.T) {
	if err := (Config{}).Validate(); err != nil {
		t.Fatalf("disabled Config.Validate() = %v, want nil", err)
	}
	if err := (Config{Enabled: true}).Validate(); err == nil {
		t.Fatal("enabled Config.Validate() = nil, want missing observer limit error")
	}
	if err := (Config{
		Enabled:   true,
		Observer:  validObserverConfig(),
		Publisher: PublisherConfig{ResyncInterval: time.Minute},
	}).Validate(); err != nil {
		t.Fatalf("configured Config.Validate() = %v, want nil", err)
	}
}

func TestConfigValidate_PublisherResyncUnset_FailsOnlyWhenEnabledNegativeAlways(t *testing.T) {
	if err := (Config{Publisher: PublisherConfig{Name: "custom"}}).Validate(); err != nil {
		t.Fatalf("disabled Config.Validate() = %v, want nil", err)
	}

	cfg := Config{Enabled: true, Observer: validObserverConfig()}
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "routing.publisher.resyncInterval") {
		t.Fatalf("enabled Config.Validate() = %v, want missing publisher resync error", err)
	}

	cfg.Publisher.ResyncInterval = time.Minute
	if err := cfg.Validate(); err != nil {
		t.Fatalf("configured Config.Validate() = %v, want nil", err)
	}

	disabled := Config{Publisher: PublisherConfig{ResyncInterval: -time.Second}}
	if err := disabled.Validate(); err == nil || !strings.Contains(err.Error(), "must not be negative") {
		t.Fatalf("negative disabled Config.Validate() = %v, want negative publisher resync error", err)
	}
}

func TestConfigValidate_ProbeOrCapacityPeriodBelowMinimum_NamesObserverMinPeriod(t *testing.T) {
	t.Run("probe", func(t *testing.T) {
		probe := observerTestProbeConfig()
		probe.Period = 500 * time.Millisecond
		probe.Timeout = 250 * time.Millisecond
		cfg := Config{
			Enabled:   true,
			Observer:  validObserverConfig(),
			Probe:     probe,
			Publisher: PublisherConfig{ResyncInterval: time.Minute},
		}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "routing.observer.minPeriod") {
			t.Fatalf("Validate() = %v, want probe period floor error", err)
		}

		cfg.Probe.Period = cfg.Observer.MinPeriod
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() at probe period floor = %v, want nil", err)
		}
	})

	t.Run("capacity", func(t *testing.T) {
		capacity := observerTestCapacityConfig()
		capacity.Period = 500 * time.Millisecond
		capacity.Timeout = 250 * time.Millisecond
		capacity.MaxAge = 10 * time.Second
		cfg := Config{
			Enabled:   true,
			Observer:  validObserverConfig(),
			Capacity:  capacity,
			Publisher: PublisherConfig{ResyncInterval: time.Minute},
		}
		if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "routing.observer.minPeriod") {
			t.Fatalf("Validate() = %v, want capacity period floor error", err)
		}

		cfg.Capacity.Period = cfg.Observer.MinPeriod
		if err := cfg.Validate(); err != nil {
			t.Fatalf("Validate() at capacity period floor = %v, want nil", err)
		}
	})
}

func TestConfigValidate_CapacitySamplesAboveObserverMax_NamesObserverMaxSamples(t *testing.T) {
	capacity := observerTestCapacityConfig()
	cfg := Config{
		Enabled:   true,
		Observer:  validObserverConfig(),
		Capacity:  capacity,
		Publisher: PublisherConfig{ResyncInterval: time.Minute},
	}

	cfg.Observer.MaxSamples = capacity.Samples - 1
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "routing.observer.maxSamples") {
		t.Fatalf("Validate() = %v, want sample window cap error", err)
	}

	cfg.Observer.MaxSamples = capacity.Samples
	if err := cfg.Validate(); err != nil {
		t.Fatalf("Validate() at sample window cap = %v, want nil", err)
	}

	cfg.Capacity.Samples = capacity.Samples + 1
	if err := cfg.Validate(); err == nil || !strings.Contains(err.Error(), "routing.observer.maxSamples") {
		t.Fatalf("Validate() = %v, want explicit sample window cap error", err)
	}
}

// The observer checks its state and waits for room to queue a request.

// TestObserverSubmitReadsStateUnderTheShutdownLock checks which state callers see when shutdown has the lock.
func TestObserverSubmitReadsStateUnderTheShutdownLock(test *testing.T) {
	const callers = 32
	executor := &ObserverExecutor{state: observerExecutorRunning, queue: make(chan *observerTask, callers), runCtx: test.Context()}
	results := make(chan error, callers)
	var entering sync.WaitGroup
	entering.Add(callers)
	executor.mu.Lock()
	for range callers {
		go func() {
			entering.Done()
			_, submitError := executor.Submit(test.Context(), time.Second, func(context.Context) error { return nil })
			results <- submitError
		}()
	}
	entering.Wait()
	executor.state = observerExecutorStopping
	executor.mu.Unlock()
	var refused int
	for range callers {
		if <-results == ErrObserverExecutorStopped {
			refused++
		}
	}
	require.Equal(test, callers, refused, "shutdown left %d jobs in the queue", len(executor.queue))
	require.Empty(test, executor.queue)
}

// TestObserverSubmitLeavesTheStateLockAvailable lets shutdown change state while one caller waits for a worker.
func TestObserverSubmitLeavesTheStateLockAvailable(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		executor := &ObserverExecutor{state: observerExecutorRunning, queue: make(chan *observerTask), runCtx: test.Context()}
		callerContext, cancel := context.WithCancel(test.Context())
		defer cancel()
		finished := make(chan error, 1)
		go func() {
			_, submitError := executor.Submit(callerContext, time.Second, func(context.Context) error { return nil })
			finished <- submitError
		}()
		synctest.Wait()
		require.Empty(test, finished)
		require.True(test, executor.mu.TryLock(), "shutdown must be able to change state while a caller waits for space")
		executor.state = observerExecutorStopping
		executor.mu.Unlock()
		_, submitError := executor.Submit(test.Context(), time.Second, func(context.Context) error { return nil })
		require.Same(test, ErrObserverExecutorStopped, submitError)
		cancel()
		require.ErrorIs(test, <-finished, context.Canceled)
	})
}

// TestObserverSubmitRejectsInvalidJob checks which problem the caller sees first.
func TestObserverSubmitRejectsInvalidJob(test *testing.T) {
	canceled, cancel := context.WithCancelCause(test.Context())
	cancel(errors.New("caller ended the request"))
	expired, stop := context.WithDeadlineCause(test.Context(), time.Time{}, errors.New("request deadline passed"))
	defer stop()
	job := func(context.Context) error { return nil }
	for _, row := range []struct {
		name          string
		callerContext context.Context
		timeout       time.Duration
		run           ObserverJob
		message       string
	}{
		{name: "empty job", message: "observer job context is nil"},
		{"missing context", nil, time.Second, job, "observer job context is nil"},
		{"canceled before timeout check", canceled, 0, nil, "context canceled"},
		{"expired before timeout check", expired, -time.Second, nil, "context deadline exceeded"},
		{"zero timeout before missing callback", test.Context(), 0, nil, "observer job timeout must be positive, got 0s"},
		{"negative timeout", test.Context(), -time.Nanosecond, job, "observer job timeout must be positive, got -1ns"},
		{"missing callback before executor check", test.Context(), time.Second, nil, "observer job is nil"},
	} {
		test.Run(row.name, func(test *testing.T) {
			var executor ObserverExecutor
			future, submitError := executor.Submit(row.callerContext, row.timeout, row.run)
			require.Nil(test, future)
			require.EqualError(test, submitError, row.message)
			if row.callerContext != nil && row.callerContext.Err() != nil {
				require.True(test, submitError == row.callerContext.Err(), "Submit returned %T, want the caller's %T", submitError, row.callerContext.Err())
			}
		})
	}
}

// TestObserverSubmitChecksExecutorState checks the error callers can use to distinguish startup from shutdown.
func TestObserverSubmitChecksExecutorState(test *testing.T) {
	for _, row := range []struct {
		name  string
		state observerExecutorState
		want  error
	}{
		{"before start", observerExecutorCreated, ErrObserverExecutorNotRunning},
		{"during shutdown", observerExecutorStopping, ErrObserverExecutorStopped},
		{"after shutdown", observerExecutorStopped, ErrObserverExecutorStopped},
	} {
		test.Run(row.name, func(test *testing.T) {
			executor := &ObserverExecutor{state: row.state, queue: make(chan *observerTask, 1), runCtx: test.Context()}
			future, submitError := executor.Submit(test.Context(), time.Nanosecond, func(context.Context) error { return nil })
			require.Nil(test, future)
			require.True(test, submitError == row.want, "Submit returned %v, want %v", submitError, row.want)
			require.Empty(test, executor.queue)
		})
	}
}

// TestObserverSubmitQueuesTheCallersJob checks that each future receives its own job's result and execution budget.
func TestObserverSubmitQueuesTheCallersJob(test *testing.T) {
	synctest.Test(test, func(test *testing.T) {
		executor, _, _ := startTestObserverExecutor(test, 1, 2)
		type requestKey struct{}
		var futures []*ObserverFuture
		results := []error{errors.New("first result"), errors.New("second result")}
		for index, result := range results {
			callerContext := context.WithValue(test.Context(), requestKey{}, index)
			budget := time.Duration(index+1) * time.Nanosecond
			future, submitError := executor.Submit(callerContext, budget, func(workerContext context.Context) error {
				if workerContext.Value(requestKey{}) != index {
					return errors.New("worker received a different request")
				}
				deadline, hasDeadline := workerContext.Deadline()
				if !hasDeadline || time.Until(deadline) != budget {
					return errors.New("worker received a different timeout")
				}
				return result
			})
			require.NoError(test, submitError)
			require.NotNil(test, future)
			futures = append(futures, future)
		}
		for index, future := range futures {
			require.ErrorIs(test, waitFuture(test, future), results[index])
		}
	})
}

type waitingObserverCase struct {
	name   string
	finish func(chan *observerTask, context.CancelFunc, context.CancelFunc)
	want   error
}

// TestObserverSubmitWaitsForQueueSpace checks what can end a wait after a submission has started.
func TestObserverSubmitWaitsForQueueSpace(test *testing.T) {
	for _, row := range []waitingObserverCase{
		{"a worker takes the first job", func(queue chan *observerTask, _, _ context.CancelFunc) { <-queue }, nil},
		{"caller cancels", func(_ chan *observerTask, cancel, _ context.CancelFunc) { cancel() }, context.Canceled},
		{"caller deadline expires", func(_ chan *observerTask, _, _ context.CancelFunc) { time.Sleep(observerTestTimeout) }, context.DeadlineExceeded},
		{"executor stops", func(_ chan *observerTask, _, stop context.CancelFunc) { stop() }, ErrObserverExecutorStopped},
	} {
		test.Run(row.name, func(test *testing.T) {
			synctest.Test(test, func(test *testing.T) { checkWaitingObserverSubmit(test, row) })
		})
	}
}

// checkWaitingObserverSubmit fills the queue so that only the event named by the row can let Submit return.
func checkWaitingObserverSubmit(test *testing.T, row waitingObserverCase) {
	caller, cancelCaller := context.WithCancelCause(test.Context())
	defer cancelCaller(nil)
	callerContext, cancel := context.WithTimeoutCause(caller, observerTestTimeout, errors.New("queue wait expired"))
	defer cancel()
	executorContext, stop := context.WithCancel(test.Context())
	defer stop()
	executor := &ObserverExecutor{state: observerExecutorRunning, queue: make(chan *observerTask, 1), runCtx: executorContext}
	first := &observerTask{}
	executor.queue <- first
	var future *ObserverFuture
	var submitError error
	var returned bool
	go func() {
		future, submitError = executor.Submit(callerContext, time.Nanosecond, func(context.Context) error { return nil })
		returned = true
	}()
	synctest.Wait()
	require.False(test, returned)
	var finished bool
	go func() {
		executor.submitters.Wait()
		finished = true
	}()
	synctest.Wait()
	require.False(test, finished, "shutdown must wait while Submit can send")
	row.finish(executor.queue, func() { cancelCaller(errors.New("caller left the queue")) }, stop)
	synctest.Wait()
	require.True(test, returned)
	require.True(test, finished, "shutdown can close the queue after Submit returns")
	row.checkFutureAndQueue(test, executor, first, future, submitError)
}

// A refused submission leaves the first job in place. An accepted one returns the future for the job in the queue.
func (row waitingObserverCase) checkFutureAndQueue(test *testing.T, executor *ObserverExecutor, first *observerTask, future *ObserverFuture, submitError error) {
	test.Helper()
	require.True(test, submitError == row.want, "Submit returned %v, want %v", submitError, row.want)
	require.Len(test, executor.queue, 1)
	if row.want != nil {
		require.Nil(test, future)
		require.Same(test, first, <-executor.queue)
		return
	}
	require.NotNil(test, future)
	require.Same(test, <-executor.queue, future.task)
}

// TestObserverSubmitWhenShutdownAndQueueAreReady requires both results to remain possible.
func TestObserverSubmitWhenShutdownAndQueueAreReady(test *testing.T) {
	executorContext, stop := context.WithCancel(test.Context())
	stop()
	executor := &ObserverExecutor{state: observerExecutorRunning, queue: make(chan *observerTask, 1), runCtx: executorContext}
	var accepted, refused bool
	// A ready send and a ready shutdown each have an equal chance on every call.
	// The limit lets the test finish if one choice always wins.
	for range 256 {
		future, submitError := executor.Submit(test.Context(), time.Second, func(context.Context) error { return nil })
		if submitError != nil {
			require.Nil(test, future)
			require.Same(test, ErrObserverExecutorStopped, submitError)
			require.Empty(test, executor.queue)
			refused = true
		} else {
			require.Len(test, executor.queue, 1)
			require.NotNil(test, future)
			require.Same(test, <-executor.queue, future.task)
			accepted = true
		}
		if accepted && refused {
			return
		}
	}
	test.Fatalf("with space and shutdown ready, accepted = %t, refused = %t", accepted, refused)
}
