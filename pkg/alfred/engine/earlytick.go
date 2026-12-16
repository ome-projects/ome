package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	ctrlcache "sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/snapshot"
	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// EarlyTicker requests supplemental fresh decision passes when enabled health
// or configured maintenance observations change, a gang starts to wait, or a
// migration Alfred requested ends. The signal feeds a
// non-reentrant loop without moving its regular cadence. It runs on every replica — the
// channel is only consumed by the leader's decision loop, and a non-leader's
// signals are cheap.
type EarlyTicker struct {
	Cache ctrlcache.Cache
	Store *config.Store
	Log   logr.Logger
	// Namespace holds the dispatch journal, which lists Alfred's requests.
	Namespace string

	// C carries the tick signal; buffered with capacity 1 so a signal
	// landing mid-pass waits there instead of being lost, and a storm of
	// changes collapses into one advancement.
	C chan struct{}

	mu sync.Mutex
	// requests holds the UUIDs of the requests the cached journal lists, read
	// on each journal update, and again when it misses a migration that ended.
	requests map[string]bool
	// ended holds, from when they were seen, the migrations seen ending whose
	// request the journal did not list yet, as when the replica update arrives
	// before the journal's: the journal update that lists one signals its end.
	ended map[string]time.Time
	// endedDropped is set when ended was full and let one go: the next
	// journal update signals once for it, whoever requested it.
	endedDropped bool
}

const (
	// endedPendingMax bounds the ended migrations kept for a later match; the
	// oldest goes first.
	endedPendingMax = 64
	// endedPendingTTL is how long one is kept: past it, it is not Alfred's.
	endedPendingTTL = 10 * time.Minute
)

var _ manager.Runnable = &EarlyTicker{}
var _ manager.LeaderElectionRunnable = &EarlyTicker{}

// NeedLeaderElection returns false — see the type comment.
func (e *EarlyTicker) NeedLeaderElection() bool { return false }

// Start registers the node and replica handlers and blocks until the context
// ends.
func (e *EarlyTicker) Start(ctx context.Context) error {
	informer, err := e.Cache.GetInformer(ctx, &corev1.Node{})
	if err != nil {
		return fmt.Errorf("get node informer: %w", err)
	}
	registration, err := informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, newObj interface{}) { e.observe(oldObj, newObj) },
	})
	if err != nil {
		return fmt.Errorf("register node handler: %w", err)
	}
	defer func() {
		_ = informer.RemoveEventHandler(registration)
	}()
	replicas, err := e.Cache.GetInformer(ctx, &v1beta1.InferenceReplica{})
	if err != nil {
		return fmt.Errorf("get replica informer: %w", err)
	}
	replicaRegistration, err := replicas.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(oldObj, newObj interface{}) { e.observeReplica(oldObj, newObj) },
	})
	if err != nil {
		return fmt.Errorf("register replica handler: %w", err)
	}
	defer func() {
		_ = replicas.RemoveEventHandler(replicaRegistration)
	}()
	configMaps, err := e.Cache.GetInformer(ctx, &corev1.ConfigMap{})
	if err != nil {
		return fmt.Errorf("get ConfigMap informer: %w", err)
	}
	journalRegistration, err := configMaps.AddEventHandler(cache.ResourceEventHandlerFuncs{
		UpdateFunc: func(_, newObj interface{}) { e.observeJournal(newObj) },
	})
	if err != nil {
		return fmt.Errorf("register journal handler: %w", err)
	}
	defer func() {
		_ = configMaps.RemoveEventHandler(journalRegistration)
	}()
	<-ctx.Done()
	return nil
}

// observe signals when a node's configured observations changed and the trigger is
// enabled. Enablement is checked at signal time against the live config, so
// a reload takes effect without re-registering the handler.
func (e *EarlyTicker) observe(oldObj, newObj interface{}) {
	oldNode, okOld := oldObj.(*corev1.Node)
	newNode, okNew := newObj.(*corev1.Node)
	if !okOld || !okNew {
		return
	}
	cfg := e.Store.Get()
	changed := earlyTickEnabled(cfg, config.EarlyTickNodeConditionChange) && nodeConditionsChanged(oldNode, newNode, readConditionTypes(cfg))
	if !changed && earlyTickEnabled(cfg, config.EarlyTickNodeMaintenanceChange) {
		// Both versions are read at one instant, so only a Node edit can change
		// the result. A start time that passes without an edit is picked up by
		// the regular decision pass.
		triggers, now := cfg.Policies.NodeHealth.Maintenance.Triggers, time.Now()
		oldMaintenance := snapshot.ObserveNodeMaintenance(oldNode, triggers, now)
		newMaintenance := snapshot.ObserveNodeMaintenance(newNode, triggers, now)
		changed = !slices.Equal(oldMaintenance.Triggers, newMaintenance.Triggers)
	}
	if !changed {
		return
	}
	e.signal("node observation changed", "node", newNode.Name)
}

// ObserveSnapshot signals when an observation lists a waiting gang the one
// before it did not, or the first observation lists any.
func (e *EarlyTicker) ObserveSnapshot(previous, current *snapshot.ClusterSnapshot) {
	if current == nil || !earlyTickEnabled(e.Store.Get(), config.EarlyTickGangWaiting) {
		return
	}
	waiting := map[string]bool{}
	if previous != nil {
		for _, gang := range previous.WaitingGangs {
			waiting[gang.Key] = true
		}
	}
	for _, gang := range current.WaitingGangs {
		if !waiting[gang.Key] {
			e.signal("gang started to wait", "gang", gang.Key)
			return
		}
	}
}

// observeReplica signals when a migration of the replica that Alfred requested turns terminal.
func (e *EarlyTicker) observeReplica(oldObj, newObj interface{}) {
	oldIR, okOld := oldObj.(*v1beta1.InferenceReplica)
	newIR, okNew := newObj.(*v1beta1.InferenceReplica)
	if !okOld || !okNew || !earlyTickEnabled(e.Store.Get(), config.EarlyTickMigrationEnded) {
		return
	}
	ended := map[string]bool{}
	for _, m := range newIR.Status.Migrations {
		if m.Phase.Terminal() {
			ended[m.RequestUUID] = true
		}
	}
	for _, m := range oldIR.Status.Migrations {
		if m.Phase.Terminal() {
			delete(ended, m.RequestUUID)
		}
	}
	if len(ended) == 0 {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	// The cached journal may list a request before its update reaches
	// observeJournal: it is read again for a migration the set does not list.
	for id := range ended {
		if !e.requests[id] {
			e.readJournal()
			break
		}
	}
	now := time.Now()
	for id := range ended {
		if e.requests[id] {
			e.signal("migration ended", "request", id)
		} else {
			e.keepEnded(id, now)
		}
	}
}

// readJournal reads the requests the cached journal lists. Callers hold mu.
func (e *EarlyTicker) readJournal() {
	cm := &corev1.ConfigMap{}
	if e.Cache.Get(context.Background(), types.NamespacedName{Namespace: e.Namespace, Name: dispatchStateName}, cm) != nil {
		return
	}
	if requests, err := journalUUIDs(cm); err == nil {
		e.requests = requests
	}
}

// keepEnded keeps the end of request id, which the journal does not list yet,
// for the journal update that lists it. Callers hold mu.
func (e *EarlyTicker) keepEnded(id string, now time.Time) {
	if e.ended == nil {
		e.ended = map[string]time.Time{}
	}
	if len(e.ended) >= endedPendingMax {
		oldest := ""
		for kept, at := range e.ended {
			if oldest == "" || at.Before(e.ended[oldest]) {
				oldest = kept
			}
		}
		delete(e.ended, oldest)
		e.endedDropped = true
	}
	e.ended[id] = now
}

// observeJournal reads the requests the journal lists and signals once for
// the migrations seen ending before it listed them, and once if any such end
// was dropped since the last update. It forgets those kept longer than
// endedPendingTTL.
func (e *EarlyTicker) observeJournal(obj interface{}) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok || cm.Name != dispatchStateName || cm.Namespace != e.Namespace || !earlyTickEnabled(e.Store.Get(), config.EarlyTickMigrationEnded) {
		return
	}
	requests, err := journalUUIDs(cm)
	if err != nil {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.requests = requests
	if e.endedDropped {
		e.endedDropped = false
		e.signal("migration ended", "request", "unknown")
	}
	now := time.Now()
	for id, at := range e.ended {
		switch {
		case requests[id]:
			delete(e.ended, id)
			e.signal("migration ended", "request", id)
		case now.Sub(at) > endedPendingTTL:
			delete(e.ended, id)
		}
	}
}

// journalUUIDs reads the UUIDs of the requests the journal in cm lists.
func journalUUIDs(cm *corev1.ConfigMap) (map[string]bool, error) {
	var state struct {
		Entries []struct {
			UUID string `json:"uuid"`
		} `json:"entries"`
	}
	if err := json.Unmarshal([]byte(cm.Data[dispatchStateKey]), &state); err != nil {
		return nil, err
	}
	uuids := make(map[string]bool, len(state.Entries))
	for _, entry := range state.Entries {
		uuids[entry.UUID] = true
	}
	return uuids, nil
}

func (e *EarlyTicker) signal(event string, keysAndValues ...any) {
	select {
	case e.C <- struct{}{}:
		e.Log.V(1).Info(event+"; requesting fresh decision", keysAndValues...)
	default:
		// A signal is already pending; the next pass covers this change.
	}
}

func earlyTickEnabled(cfg *config.Config, event string) bool {
	for _, trigger := range cfg.EarlyTickOn {
		if trigger == event {
			return true
		}
	}
	return false
}

// readConditionTypes are the node condition types a decision pass reads: the
// node-health trigger conditions and the conditions of maintenance triggers.
// Other conditions, such as ones an add-on flips as workloads come and go,
// cannot change a decision.
func readConditionTypes(cfg *config.Config) map[corev1.NodeConditionType]bool {
	nodeHealth := &cfg.Policies.NodeHealth
	types := make(map[corev1.NodeConditionType]bool, len(nodeHealth.TriggerConditions))
	for _, conditionType := range nodeHealth.TriggerConditions {
		types[corev1.NodeConditionType(conditionType)] = true
	}
	for _, trigger := range nodeHealth.Maintenance.Triggers {
		if trigger.Condition != nil {
			types[trigger.Condition.Type] = true
		}
	}
	return types
}

// nodeConditionsChanged compares statuses and recovery transition times of the
// read condition types. A read condition that appears or disappears counts as
// a change. Heartbeat, reason, and message updates do not trigger fresh passes.
func nodeConditionsChanged(oldNode, newNode *corev1.Node, read map[corev1.NodeConditionType]bool) bool {
	previous := make(map[corev1.NodeConditionType]corev1.NodeCondition, len(read))
	for _, cond := range oldNode.Status.Conditions {
		if read[cond.Type] {
			previous[cond.Type] = cond
		}
	}
	current := 0
	for _, cond := range newNode.Status.Conditions {
		if !read[cond.Type] {
			continue
		}
		current++
		if old, ok := previous[cond.Type]; !ok || old.Status != cond.Status || !old.LastTransitionTime.Equal(&cond.LastTransitionTime) {
			return true
		}
	}
	return current != len(previous)
}
