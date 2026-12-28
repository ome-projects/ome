package config

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/cache/informertest"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllertest"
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
	wantReloadFailed(t, recorder, "config.yaml rejected", `unknown field "futureKey"`, "no configuration is in force, so no policy runs")

	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}))
	if !w.Store.Loaded() || w.Store.Get().Mode != ModeExecute || observer.success != 1 {
		t.Fatalf("good document after a rejected one: loaded=%v mode=%s observations=%+v", w.Store.Loaded(), w.Store.Get().Mode, observer)
	}
}

// scriptedInformer hands each handler that registers the events script
// delivers: the informer's initial list and the changes that follow it. Like
// an informer, it delivers them after the registration, and the registration
// reports the handler synced only once they are delivered.
type scriptedInformer struct {
	*controllertest.FakeInformer
	script func(cache.ResourceEventHandler)
}

func (i *scriptedInformer) AddEventHandler(handler cache.ResourceEventHandler) (cache.ResourceEventHandlerRegistration, error) {
	return &scriptedRegistration{deliver: func() { i.script(handler) }}, nil
}

type scriptedRegistration struct {
	once    sync.Once
	deliver func()
}

func (r *scriptedRegistration) HasSynced() bool {
	r.once.Do(r.deliver)
	return true
}

// startScripted runs Start over an informer that delivers script, with a
// context that has already ended, so Start does its startup work and
// returns.
func startScripted(t *testing.T, w *Watcher, script func(cache.ResourceEventHandler)) {
	t.Helper()
	w.Cache = &informertest.FakeInformers{InformersByGVK: map[schema.GroupVersionKind]cache.SharedIndexInformer{
		corev1.SchemeGroupVersion.WithKind("ConfigMap"): &scriptedInformer{FakeInformer: &controllertest.FakeInformer{Synced: true}, script: script},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := w.Start(ctx); err != nil {
		t.Fatalf("Start() = %v", err)
	}
}

// TestWatcherStartLoadsAnExistingConfigMap: a ConfigMap that exists when the
// watcher starts reaches it through the handler and loads; it is not reported
// absent.
func TestWatcherStartLoadsAnExistingConfigMap(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	startScripted(t, w, func(h cache.ResourceEventHandler) {
		h.OnAdd(configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"}), true)
	})
	if !w.Store.Loaded() || w.Store.Get().Mode != ModeExecute || observer.success != 1 {
		t.Fatalf("existing ConfigMap: loaded=%v mode=%s observations=%+v", w.Store.Loaded(), w.Store.Get().Mode, observer)
	}
	if observer.failure != 0 || len(recorder.Events) != 0 {
		t.Fatalf("existing ConfigMap reported: observations=%+v events=%d", observer, len(recorder.Events))
	}
}

// TestWatcherStartReportsAnAbsentConfigMap: a ConfigMap that does not exist
// delivers no informer event, so Start reports it once.
func TestWatcherStartReportsAnAbsentConfigMap(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	startScripted(t, w, func(cache.ResourceEventHandler) {})
	if w.Store.Loaded() || observer.failure != 1 {
		t.Fatalf("absent ConfigMap: loaded=%v observations=%+v", w.Store.Loaded(), observer)
	}
	wantReloadFailed(t, recorder, "ConfigMap ome/alfred-config not found", "no configuration is in force, so no policy runs")
	if got := len(recorder.Events); got != 0 {
		t.Fatalf("%d more events after the absent ConfigMap was reported", got)
	}
}

// objectRecorder records the object each Event refers to.
type objectRecorder struct{ objects []runtime.Object }

func (r *objectRecorder) Event(object runtime.Object, _, _, _ string) {
	r.objects = append(r.objects, object)
}

func (r *objectRecorder) Eventf(object runtime.Object, _, _, _ string, _ ...interface{}) {
	r.objects = append(r.objects, object)
}

func (r *objectRecorder) AnnotatedEventf(object runtime.Object, _ map[string]string, _, _, _ string, _ ...interface{}) {
	r.objects = append(r.objects, object)
}

// TestWatcherReportsAnAbsentConfigMapInItsNamespace: the Event for a ConfigMap
// that does not exist still refers to it by namespace and name, so it is
// recorded in Alfred's namespace.
func TestWatcherReportsAnAbsentConfigMapInItsNamespace(t *testing.T) {
	w, _, _ := newTestWatcher()
	recorder := &objectRecorder{}
	w.Recorder = recorder
	startScripted(t, w, func(cache.ResourceEventHandler) {})
	if len(recorder.objects) != 1 {
		t.Fatalf("%d events, want 1", len(recorder.objects))
	}
	cm, ok := recorder.objects[0].(*corev1.ConfigMap)
	if !ok {
		t.Fatalf("the Event refers to a %T, want a ConfigMap", recorder.objects[0])
	}
	if cm.Namespace != "ome" || cm.Name != "alfred-config" {
		t.Fatalf("the Event refers to ConfigMap %q/%q, want ome/alfred-config", cm.Namespace, cm.Name)
	}
}

// TestWatcherStartReportsOneDisappearanceOnce: a ConfigMap present when the
// handler registers and deleted before Start checks for its absence is
// reported once, as deleted, together with the rejected edit before it.
func TestWatcherStartReportsOneDisappearanceOnce(t *testing.T) {
	w, observer, recorder := newTestWatcher()
	good := configMap(map[string]string{"config.yaml": "schemaVersion: 1\nmode: execute"})
	bad := configMap(map[string]string{"config.yaml": "schemaVersion: 42"})
	startScripted(t, w, func(h cache.ResourceEventHandler) {
		h.OnAdd(good, true)
		h.OnUpdate(good, bad)
		h.OnDelete(bad)
	})
	wantReloadFailed(t, recorder, "config.yaml rejected")
	wantReloadFailed(t, recorder, "ConfigMap ome/alfred-config deleted", "keeping the last accepted configuration")
	if got := len(recorder.Events); got != 0 || observer.failure != 2 {
		t.Fatalf("failures=%d, %d more events, want 2 failures: the rejected edit and the deletion", observer.failure, got)
	}
	if !w.Store.Loaded() || w.Store.Get().Mode != ModeExecute {
		t.Fatal("the accepted configuration must stay in force")
	}
}

// TestWatcherReportsEachObservedState: a state differs from the last one
// when the object, the presence of the key or the document differs, so each
// of these gets its own report.
func TestWatcherReportsEachObservedState(t *testing.T) {
	t.Run("a recreated ConfigMap delivered as one update", func(t *testing.T) {
		w, observer, recorder := newTestWatcher()
		old := configMap(map[string]string{"config.yaml": "schemaVersion: 42"})
		old.UID = "old"
		recreated := old.DeepCopy()
		recreated.UID = "new"
		startScripted(t, w, func(h cache.ResourceEventHandler) {
			h.OnAdd(old, true)
			h.OnUpdate(old, recreated)
		})
		wantReloadFailed(t, recorder, "config.yaml rejected")
		wantReloadFailed(t, recorder, "config.yaml rejected")
		if observer.failure != 2 {
			t.Fatalf("failures = %d, want one per ConfigMap object", observer.failure)
		}
	})
	t.Run("a missing key, then an empty document", func(t *testing.T) {
		w, observer, recorder := newTestWatcher()
		w.Apply(configMap(nil))
		wantReloadFailed(t, recorder, `has no "config.yaml" key`)
		w.Apply(configMap(map[string]string{"config.yaml": ""}))
		wantReloadFailed(t, recorder, "config.yaml rejected")
		if observer.failure != 2 || w.Store.Loaded() {
			t.Fatalf("failures=%d loaded=%v, want 2 and not loaded", observer.failure, w.Store.Loaded())
		}
	})
	t.Run("a rejected document, a missing key, the same document", func(t *testing.T) {
		w, observer, recorder := newTestWatcher()
		bad := map[string]string{"config.yaml": "schemaVersion: 42"}
		w.Apply(configMap(bad))
		w.Apply(configMap(nil))
		w.Apply(configMap(bad))
		for _, want := range []string{"config.yaml rejected", "has no", "config.yaml rejected"} {
			wantReloadFailed(t, recorder, want)
		}
		if observer.failure != 3 {
			t.Fatalf("failures = %d, want 3", observer.failure)
		}
	})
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
// DeletedFinalStateUnknown tombstone instead of the object. One
// disappearance seen twice is reported once.
func TestWatcherDeleteFilter(t *testing.T) {
	w, observer, _ := newTestWatcher()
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
	if len(logged) != 1 || observer.failure != 1 {
		t.Fatalf("one disappearance seen twice: failures=%d, logged %v", observer.failure, logged)
	}
	w.Apply(configMap(map[string]string{"config.yaml": "schemaVersion: 1"}))
	w.observeDelete(cache.DeletedFinalStateUnknown{Key: "ome/alfred-config", Obj: configMap(nil)})
	if observer.failure != 2 {
		t.Fatalf("the tombstone of a recreated ConfigMap was not reported: failures=%d", observer.failure)
	}
}

func TestWatcherNeedsNoLeadership(t *testing.T) {
	w, _, _ := newTestWatcher()
	if w.NeedLeaderElection() {
		t.Fatal("config watcher must run on every replica")
	}
}
