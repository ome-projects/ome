package config

import (
	"context"
	"fmt"
	"sync"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/record"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

// ReloadObserver is notified of every reload attempt's outcome; the metrics
// package implements it (alfred_policy_reload_total).
type ReloadObserver interface {
	ObserveConfigReload(outcome string)
}

// Watcher hot-reloads the Store from the alfred-config ConfigMap through the
// manager's informer cache. It runs on every replica (config is needed
// before and regardless of leadership) and never restarts Alfred: a change
// takes effect on the next loop pass that calls Store.Get, and a loop that
// arms timers from the config is woken through Store.Changed. A rejected
// document, a missing key and a missing or deleted ConfigMap are each
// reported once per change: a Warning Event on the ConfigMap, a log line and
// a failed reload.
type Watcher struct {
	Cache     ctrlcache.Cache
	Namespace string
	Name      string
	// Key is the ConfigMap key holding the YAML document (config.yaml).
	Key      string
	Store    *Store
	Log      logr.Logger
	Recorder record.EventRecorder
	Observer ReloadObserver

	// mu orders the handler's transitions and the startup check for an
	// absent ConfigMap. last is nil until the first observation; afterwards
	// it holds the state processed last, so an informer resync, or one
	// disappearance observed twice, is processed once.
	mu   sync.Mutex
	last *configMapState
}

// configMapState is what the watcher observed of its ConfigMap: which object,
// whether it holds the key, and the document. The zero value is an absent
// ConfigMap.
type configMapState struct {
	mapExists bool
	uid       types.UID
	hasKey    bool
	raw       string
}

var _ manager.Runnable = &Watcher{}
var _ manager.LeaderElectionRunnable = &Watcher{}

// NeedLeaderElection returns false: every replica loads config.
func (w *Watcher) NeedLeaderElection() bool { return false }

// Start registers the event handler, reports the ConfigMap if it does not
// exist, and blocks until the context ends.
func (w *Watcher) Start(ctx context.Context) error {
	informer, err := w.Cache.GetInformer(ctx, &corev1.ConfigMap{})
	if err != nil {
		return fmt.Errorf("get configmap informer: %w", err)
	}
	registration, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { w.observe(obj) },
		UpdateFunc: func(_, newObj interface{}) {
			w.observe(newObj)
		},
		DeleteFunc: func(obj interface{}) { w.observeDelete(obj) },
	})
	if err != nil {
		return fmt.Errorf("register configmap handler: %w", err)
	}
	defer func() {
		_ = informer.RemoveEventHandler(registration)
	}()
	// A ConfigMap that does not exist delivers no event at all.
	if cache.WaitForCacheSync(ctx.Done(), registration.HasSynced) {
		w.observeAbsentAtStart()
	}
	<-ctx.Done()
	return nil
}

// observeAbsentAtStart reports the ConfigMap absent unless the handler has
// already seen it, present or deleted. Start calls it once the handler has
// received the informer's initial list.
func (w *Watcher) observeAbsentAtStart() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.last != nil {
		return
	}
	w.last = &configMapState{}
	w.reloadFailed(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: w.Namespace, Name: w.Name}},
		fmt.Errorf("ConfigMap %s/%s not found", w.Namespace, w.Name))
}

func (w *Watcher) observe(obj interface{}) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm.Namespace != w.Namespace || cm.Name != w.Name {
		return
	}
	w.Apply(cm)
}

// observeDelete reacts only to the watched ConfigMap disappearing — the cache
// holds every ConfigMap in the namespace, so unrelated deletions (e.g.
// alfred-recommendations) must stay silent. Deletion keeps last-known-good
// and is reported so the operator knows edits will not land. The informer may
// deliver a DeletedFinalStateUnknown tombstone instead of the object.
func (w *Watcher) observeDelete(obj interface{}) {
	if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
		obj = tombstone.Obj
	}
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm.Namespace != w.Namespace || cm.Name != w.Name {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.transition(configMapState{}) {
		return
	}
	w.reloadFailed(cm, fmt.Errorf("ConfigMap %s/%s deleted", cm.Namespace, cm.Name))
}

// Apply processes one ConfigMap state. Exposed for tests; the informer path
// funnels here.
func (w *Watcher) Apply(cm *corev1.ConfigMap) {
	raw, hasKey := cm.Data[w.Key]
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.transition(configMapState{mapExists: true, uid: cm.UID, hasKey: hasKey, raw: raw}) {
		return
	}
	if !hasKey {
		w.reloadFailed(cm, fmt.Errorf("ConfigMap %s/%s has no %q key", cm.Namespace, cm.Name, w.Key))
		return
	}
	if _, err := w.Store.Update([]byte(raw)); err != nil {
		w.reloadFailed(cm, fmt.Errorf("%s rejected: %w", w.Key, err))
		return
	}
	if w.Observer != nil {
		w.Observer.ObserveConfigReload(OutcomeSuccess)
	}
	w.Log.Info("config reloaded", "mode", w.Store.Get().Mode)
}

// transition records next as the ConfigMap's state and reports whether it
// differs from the state processed last.
func (w *Watcher) transition(next configMapState) bool {
	if w.last != nil && *w.last == next {
		return false
	}
	w.last = &next
	return true
}

// reloadFailed reports a document the store did not take, or a ConfigMap that
// holds none, together with the configuration still in force.
func (w *Watcher) reloadFailed(cm *corev1.ConfigMap, err error) {
	consequence := "keeping the last accepted configuration"
	if !w.Store.Loaded() {
		consequence = "no configuration is in force, so no policy runs"
	}
	if w.Observer != nil {
		w.Observer.ObserveConfigReload(OutcomeFailure)
	}
	if w.Recorder != nil {
		w.Recorder.Eventf(cm, corev1.EventTypeWarning, "PolicyReloadFailed", "%v; %s", err, consequence)
	}
	w.Log.Error(err, "config reload failed; "+consequence)
}
