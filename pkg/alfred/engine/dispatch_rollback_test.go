package engine

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"sigs.k8s.io/ome/pkg/alfred/config"
	"sigs.k8s.io/ome/pkg/alfred/metrics"
	"sigs.k8s.io/ome/pkg/alfred/policy"
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func unresolvedByVersion(t *testing.T, v *prometheus.GaugeVec) map[string]float64 {
	t.Helper()
	reg := prometheus.NewRegistry()
	reg.MustRegister(v)
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]float64{}
	for _, family := range families {
		for _, sample := range family.Metric {
			for _, label := range sample.Label {
				if label.GetName() == "version" {
					got[label.GetValue()] = sample.GetGauge().GetValue()
				}
			}
		}
	}
	return got
}

func requireUnresolved(t *testing.T, v *prometheus.GaugeVec, version string, want float64) {
	t.Helper()
	got := unresolvedByVersion(t, v)
	if n, ok := got[version]; !ok || n != want {
		t.Fatalf("unresolved = %v, want %s=%v", got, version, want)
	}
}

// TestTheUnresolvedRequestsGaugeGatesARollback: an operator rolls back to a
// release without version 2 requests only once the gauge of unresolved
// version 2 requests reads zero. A version 2 request counts while it is
// prepared, written and not acknowledged, or acknowledged and not ended; it
// stops counting once it ends. One the consumer drops without a status row
// counts until Alfred gives it up at the acknowledgement timeout. An
// unresolved evacuation counts under version 1.
func TestTheUnresolvedRequestsGaugeGatesARollback(t *testing.T) {
	t.Run("dropped without a status row", func(t *testing.T) {
		f := newDomainCase(t)
		f.d.Metrics = metrics.New(prometheus.NewRegistry())
		f.runPlanAt(t, 0, f.moves[0])
		removeRequest(t, f.cl.Client, "a", onlyJournalEntry(t, f.cl.Client).UUID)
		f.runPlanAt(t, time.Minute)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
		f.runPlanAt(t, 3*time.Minute)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 0)
		if e := onlyJournalEntry(t, f.cl.Client); e.Reason != reasonRequestNotAcknowledged {
			t.Fatalf("entry = %+v, want reason %s", e, reasonRequestNotAcknowledged)
		}
	})
	t.Run("acknowledged, then completed", func(t *testing.T) {
		f := newDomainCase(t)
		f.d.Metrics = metrics.New(prometheus.NewRegistry())
		f.runPlanAt(t, 0, f.moves[0])
		id := onlyJournalEntry(t, f.cl.Client).UUID
		recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseAccepted, f.now)
		removeRequest(t, f.cl.Client, "a", id)
		f.runPlanAt(t, time.Minute)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
		recordStatus(t, f.cl.Client, id, v1beta1.MigrationPhaseCompleted, testNow.Add(2*time.Minute))
		f.runPlanAt(t, 3*time.Minute)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 0)
	})
	t.Run("prepared", func(t *testing.T) {
		f := newDomainCase(t)
		f.d.Metrics = metrics.New(prometheus.NewRegistry())
		f.cl.failBeforeApply = true
		f.runPlanAt(t, 0, f.moves[0])
		f.cl.failBeforeApply = false
		f.runPlanAt(t, time.Minute)
		if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared {
			t.Fatalf("entry = %+v, want prepared", e)
		}
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
	})
	t.Run("evacuation", func(t *testing.T) {
		f := newDomainCase(t)
		f.d.Metrics = metrics.New(prometheus.NewRegistry())
		f.d.Simulator = feasibleSimulator(nil)
		f.runPlanAt(t, 0, evacuationOf(f.moves[0], policy.ReasonNodeMaintenance))
		f.runPlanAt(t, time.Minute)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v1", 1)
		requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 0)
	})
}

// TestTheRollbackGaugeIsNeverAStaleZero: a version 2 request is written and
// domain execution switched off. The gauge counts the request from the pass
// that journaled it. When the next journal read fails the gauge has no
// series, not a zero; a working read counts the request again, and the gauge
// reads zero once the request was given up.
func TestTheRollbackGaugeIsNeverAStaleZero(t *testing.T) {
	f := newDomainCase(t)
	f.d.Metrics = metrics.New(prometheus.NewRegistry())
	f.runPlanAt(t, 0, f.moves[0])
	if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchSubmitted {
		t.Fatalf("entry = %+v, want submitted", e)
	}
	requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
	f.cfg.Mode = config.ModeRecommendOnly
	healthy := f.d.Reader
	f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName {
			return errors.New("journal read timed out")
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	f.runPlanAt(t, time.Minute)
	if series := testutil.CollectAndCount(f.d.Metrics.DispatchUnresolvedRequests); series != 0 {
		t.Fatalf("%d series after a failed journal read, want none", series)
	}
	f.d.Reader = healthy
	f.runPlanAt(t, 2*time.Minute)
	requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
	removeRequest(t, f.cl.Client, "a", onlyJournalEntry(t, f.cl.Client).UUID)
	f.runPlanAt(t, 5*time.Minute)
	requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 0)
	if e := onlyJournalEntry(t, f.cl.Client); !e.terminal() {
		t.Fatalf("entry = %+v, want terminal", e)
	}
}

// TestAnUncertainJournalWriteLeavesTheGaugeUnknown: a version 2 request is
// journaled and the write that saves it commits and loses its reply, or the
// read that follows it fails; its write is not attempted. The gauge then has
// no series, not a zero. When everything works it counts the request.
func TestAnUncertainJournalWriteLeavesTheGaugeUnknown(t *testing.T) {
	for _, tc := range []string{"works", "reply lost", "reload fails"} {
		t.Run(tc, func(t *testing.T) {
			f := newDomainCase(t)
			f.d.Metrics = metrics.New(prometheus.NewRegistry())
			var lost *lostJournalReply
			switch tc {
			case "reply lost":
				lost = &lostJournalReply{Client: f.cl}
				f.d.Client = lost
			case "reload fails":
				f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName && f.cl.journalWrites >= 1 {
						return errors.New("journal read timed out")
					}
					return c.Get(ctx, key, obj, opts...)
				}})
			}
			f.runPlanAt(t, 0, f.moves[0])
			if lost != nil && !lost.lost {
				t.Fatal("journal reply was not lost")
			}
			if tc == "works" {
				requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
				return
			}
			series := testutil.CollectAndCount(f.d.Metrics.DispatchUnresolvedRequests)
			if e := onlyJournalEntry(t, f.cl.Client); e.Phase != dispatchPrepared || series != 0 {
				t.Fatalf("entry %+v, %d series; want the request prepared and no series", e, series)
			}
		})
	}
}

// TestAFailedReadAfterQuiescingLeavesTheGaugeUnknown: domain execution is
// off, a version 2 request is prepared, and a pass counted it. In the next
// pass the journal's first read fails, or the read after the evacuations'
// reconcile does: the gauge has no series. When both reads work it still
// counts the request.
func TestAFailedReadAfterQuiescingLeavesTheGaugeUnknown(t *testing.T) {
	for _, failing := range []int{0, 1, 2} {
		name := fmt.Sprintf("read %d fails", failing)
		if failing == 0 {
			name = "every read works"
		}
		t.Run(name, func(t *testing.T) {
			f := newDomainCase(t, "b")
			f.d.Metrics = metrics.New(prometheus.NewRegistry())
			f.d.Simulator = feasibleSimulator(nil)
			evacuation := evacuationOf(f.moves[1], policy.ReasonNodeMaintenance)
			f.runPlanAt(t, 0, evacuation)
			first := onlyJournalEntry(t, f.cl.Client)
			f.runPlanAt(t, time.Second)
			lost := &lostJournalReply{Client: f.cl}
			f.d.Client = lost
			f.runPlanAt(t, 10*time.Second, f.moves[0])
			f.d.Client = f.cl
			if !lost.lost {
				t.Fatal("journal reply was not lost")
			}
			f.cfg.Mode = config.ModeRecommendOnly
			setReplacementPhase(t, f.cl.Client, "b", first, v1beta1.MigrationPhaseCompleted, testNow.Add(20*time.Second))
			f.runPlanAt(t, 20*time.Second)
			requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
			reads := 0
			f.d.Reader = interceptor.NewClient(f.cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName {
					if reads++; reads == failing {
						return errors.New("journal read unavailable")
					}
				}
				return c.Get(ctx, key, obj, opts...)
			}})
			f.runPlanAt(t, 30*time.Second)
			if failing == 0 {
				requireUnresolved(t, f.d.Metrics.DispatchUnresolvedRequests, "v2", 1)
				return
			}
			if series := testutil.CollectAndCount(f.d.Metrics.DispatchUnresolvedRequests); series != 0 {
				t.Fatalf("%d series after read %d failed, want none", series, failing)
			}
		})
	}
}
