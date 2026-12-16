package config

import (
	"context"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type countingObserver struct {
	success, failure int
}

func (c *countingObserver) ObserveConfigReload(outcome string) {
	if outcome == OutcomeSuccess {
		c.success++
	} else {
		c.failure++
	}
}

func configMap(data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ome", Name: "alfred-config"},
		Data:       data,
	}
}

func newTestWatcher() (*Watcher, *countingObserver, *record.FakeRecorder) {
	observer := &countingObserver{}
	recorder := record.NewFakeRecorder(10)
	w := &Watcher{
		Namespace: "ome",
		Name:      "alfred-config",
		Key:       "config.yaml",
		Store:     NewStore(),
		Log:       logr.Discard(),
		Recorder:  recorder,
		Observer:  observer,
	}
	return w, observer, recorder
}

// wantReloadFailed receives one Event and checks that it is a
// PolicyReloadFailed Warning containing every part.
func wantReloadFailed(t *testing.T, recorder *record.FakeRecorder, parts ...string) {
	t.Helper()
	select {
	case event := <-recorder.Events:
		for _, part := range append([]string{"Warning PolicyReloadFailed "}, parts...) {
			if !strings.Contains(event, part) {
				t.Fatalf("event %q does not contain %q", event, part)
			}
		}
	default:
		t.Fatal("no PolicyReloadFailed event emitted")
	}
}

func TestWatcherAppliesValidConfig(t *testing.T) {
	w, observer, _ := newTestWatcher()

	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	if w.Store.Get().Mode != ModeExecute {
		t.Fatal("config not applied")
	}
	if observer.success != 1 || observer.failure != 0 {
		t.Fatalf("observations: %+v", observer)
	}

	// Resync with an identical document must not inflate the metric.
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	if observer.success != 1 {
		t.Fatalf("resync dedup failed: %+v", observer)
	}
}

func TestWatcherKeepsLastKnownGoodOnBadEdit(t *testing.T) {
	w, observer, recorder := newTestWatcher()

	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 42"}))

	if w.Store.Get().Mode != ModeExecute {
		t.Fatal("broken edit must keep last-known-good")
	}
	if observer.failure != 1 {
		t.Fatalf("failure not observed: %+v", observer)
	}
	wantReloadFailed(t, recorder, "config.yaml rejected", "keeping the last accepted configuration")

	// The same broken document again is deduped — one loud report, not a
	// report per resync.
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 42"}))
	if observer.failure != 1 {
		t.Fatalf("failure dedup failed: %+v", observer)
	}
}

func TestWatcherMissingKey(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	w.Apply(configMap(map[string]string{"other.yaml": ""}))
	if observer.failure != 1 {
		t.Fatalf("missing key should observe failure: %+v", observer)
	}
	if w.Store.Loaded() {
		t.Fatal("a missing key must not load a configuration")
	}

	// The same missing-key state on an informer resync is deduped: one
	// loud report, not one per resync.
	w.Apply(configMap(map[string]string{"other.yaml": ""}))
	if observer.failure != 1 {
		t.Fatalf("missing-key resync dedup failed: %+v", observer)
	}
	if got := len(recorder.Events); got != 1 {
		t.Fatalf("want exactly one PolicyReloadFailed event, recorder holds %d", got)
	}

	// The key appearing afterwards reloads normally.
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	if observer.success != 1 || w.Store.Get().Mode != ModeExecute {
		t.Fatalf("recovery after missing key failed: %+v", observer)
	}

	// And a fresh disappearance is reported again (state, not one-shot).
	w.Apply(configMap(map[string]string{"other.yaml": ""}))
	if observer.failure != 2 {
		t.Fatalf("re-disappearance should report once more: %+v", observer)
	}
}

func TestWatcherReportsRejectedFirstDocument(t *testing.T) {
	w, observer, recorder := newTestWatcher()

	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nfutureKey: true"}))
	if w.Store.Loaded() || observer.failure != 1 {
		t.Fatalf("rejected first document: loaded=%v observations=%+v", w.Store.Loaded(), observer)
	}
	wantReloadFailed(t, recorder, "config.yaml rejected", "no configuration is in force, so no policy runs")

	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	if !w.Store.Loaded() || w.Store.Get().Mode != ModeExecute || observer.success != 1 {
		t.Fatalf("good document after a rejected one: loaded=%v mode=%s observations=%+v", w.Store.Loaded(), w.Store.Get().Mode, observer)
	}
}

// emptyCache is a synced informer cache that holds no ConfigMap.
type emptyCache struct{ informertest.FakeInformers }

func (*emptyCache) Get(_ context.Context, key client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return apierrors.NewNotFound(corev1.Resource("configmaps"), key.Name)
}

// startStopped runs Start with a context that has already ended, so it does
// its startup work and returns.
func startStopped(t *testing.T, w *Watcher) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

// TestWatcherReportsMissingConfigMapAtStart: a ConfigMap that does not exist
// delivers no informer event, so Start reports it once.
func TestWatcherReportsMissingConfigMapAtStart(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	w.Cache = &emptyCache{}
	startStopped(t, w)
	if w.Store.Loaded() || observer.failure != 1 {
		t.Fatalf("missing ConfigMap: loaded=%v observations=%+v", w.Store.Loaded(), observer)
	}
	wantReloadFailed(t, recorder, "ConfigMap ome/alfred-config not found", "no configuration is in force, so no policy runs")
	if got := len(recorder.Events); got != 0 {
		t.Fatalf("%d more events after the missing ConfigMap was reported", got)
	}

	// A ConfigMap that exists reaches the handler; Start reports nothing.
	w, observer, recorder = newTestWatcher()
	w.Cache = &informertest.FakeInformers{}
	startStopped(t, w)
	if observer.failure != 0 || len(recorder.Events) != 0 {
		t.Fatalf("existing ConfigMap reported: observations=%+v events=%d", observer, len(recorder.Events))
	}
}

// TestWatcherReportsDeletion: deleting the ConfigMap keeps the accepted
// configuration and is reported; a recreated ConfigMap is applied afresh, so
// a document reported before its deletion is reported again.
func TestWatcherReportsDeletion(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	broken := configMap(map[string]string{"config.yaml": "schemaVersion: 42"})
	w.Apply(broken)
	wantReloadFailed(t, recorder, "config.yaml rejected")

	w.observeDelete(broken)
	if !w.Store.Loaded() || w.Store.Get().Mode != ModeExecute {
		t.Fatal("deleting the ConfigMap must keep the accepted configuration")
	}
	wantReloadFailed(t, recorder, "ConfigMap ome/alfred-config deleted", "keeping the last accepted configuration")

	w.Apply(broken)
	wantReloadFailed(t, recorder, "config.yaml rejected")
	if observer.failure != 3 {
		t.Fatalf("failures = %d, want 3: rejected, deleted, rejected again", observer.failure)
	}
}

func TestWatcherIgnoresOtherConfigMaps(t *testing.T) {
	w, observer, _ := newTestWatcher()
	other := configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"})
	other.Name = "not-alfred"
	w.observe(other)
	if observer.success != 0 || w.Store.Get().Mode != ModeRecommendOnly {
		t.Fatal("watcher must ignore unrelated ConfigMaps")
	}
}

// TestWatcherDeleteFilter: the cache holds every ConfigMap in the namespace,
// so only the watched ConfigMap's deletion may produce the loud
// "alfred-config deleted" log — including when the informer hands over a
// DeletedFinalStateUnknown tombstone instead of the object.
func TestWatcherDeleteFilter(t *testing.T) {
	w, _, _ := newTestWatcher()
	var logged []string
	w.Log = funcr.New(func(_, args string) { logged = append(logged, args) }, funcr.Options{})

	other := configMap(nil)
	other.Name = "alfred-recommendations"
	w.observeDelete(other)
	w.observeDelete(cache.DeletedFinalStateUnknown{Key: "ome/alfred-recommendations", Obj: other})
	w.observeDelete("not-an-object")
	if len(logged) != 0 {
		t.Fatalf("unrelated deletions must stay silent, logged %v", logged)
	}

	w.observeDelete(configMap(nil))
	w.observeDelete(cache.DeletedFinalStateUnknown{Key: "ome/alfred-config", Obj: configMap(nil)})
	if len(logged) != 2 {
		t.Fatalf("watched ConfigMap deletions must log once each, logged %v", logged)
	}
}

func TestWatcherNeedsNoLeadership(t *testing.T) {
	w, _, _ := newTestWatcher()
	if w.NeedLeaderElection() {
		t.Fatal("config watcher must run on every replica")
	}
}
