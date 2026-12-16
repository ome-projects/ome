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
	v1beta1 "sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

// TestTheUnresolvedRequestsGaugeGatesARollback: an operator rolls back to a
// release without version 2 requests only once the gauge of unresolved
// version 2 requests reads zero. A version 2 request counts while it is
// prepared, written and not acknowledged, or acknowledged and not ended; it
// stops counting once it ends. One the consumer drops without a status row
// counts until Alfred gives it up at the acknowledgement timeout. An
// unresolved evacuation counts under version 1.
func TestTheUnresolvedRequestsGaugeGatesARollback(t *testing.T) {
	gauge := func(m *metrics.Metrics, version string) float64 {
		return testutil.ToFloat64(m.DispatchUnresolvedRequests.WithLabelValues(version))
	}
	t.Run("dropped without a status row", func(t *testing.T) {
		d, cl, _, moves, cfg, a := domainMovesFixture(t)
		d.Metrics = metrics.New(prometheus.NewRegistry())
		now := testNow
		d.Now = func() time.Time { return now }
		clockedPass(t, d, cfg, a, &now, 0, moves[0])
		removeRequest(t, cl.Client, "a", onlyJournalEntry(t, cl.Client).UUID)
		if clockedPass(t, d, cfg, a, &now, time.Minute); gauge(d.Metrics, "v2") != 1 {
			t.Fatalf("v2 gauge %v before the acknowledgement timeout, want 1", gauge(d.Metrics, "v2"))
		}
		if clockedPass(t, d, cfg, a, &now, 3*time.Minute); gauge(d.Metrics, "v2") != 0 || onlyJournalEntry(t, cl.Client).Reason != reasonRequestNotAcknowledged {
			t.Fatalf("v2 gauge %v, entry %+v after the timeout; want the request given up and 0", gauge(d.Metrics, "v2"), onlyJournalEntry(t, cl.Client))
		}
	})
	t.Run("acknowledged, then completed", func(t *testing.T) {
		d, cl, _, moves, cfg, a := domainMovesFixture(t)
		d.Metrics = metrics.New(prometheus.NewRegistry())
		now := testNow
		d.Now = func() time.Time { return now }
		clockedPass(t, d, cfg, a, &now, 0, moves[0])
		id := onlyJournalEntry(t, cl.Client).UUID
		recordStatus(t, cl.Client, id, v1beta1.MigrationPhaseAccepted, now)
		removeRequest(t, cl.Client, "a", id)
		if clockedPass(t, d, cfg, a, &now, time.Minute); gauge(d.Metrics, "v2") != 1 {
			t.Fatalf("v2 gauge %v while acknowledged, want 1", gauge(d.Metrics, "v2"))
		}
		recordStatus(t, cl.Client, id, v1beta1.MigrationPhaseCompleted, testNow.Add(2*time.Minute))
		if clockedPass(t, d, cfg, a, &now, 3*time.Minute); gauge(d.Metrics, "v2") != 0 {
			t.Fatalf("v2 gauge %v once completed, want 0", gauge(d.Metrics, "v2"))
		}
	})
	t.Run("prepared", func(t *testing.T) {
		d, cl, _, moves, cfg, a := domainMovesFixture(t)
		d.Metrics = metrics.New(prometheus.NewRegistry())
		now := testNow
		d.Now = func() time.Time { return now }
		cl.failBeforeApply = true
		clockedPass(t, d, cfg, a, &now, 0, moves[0])
		cl.failBeforeApply = false
		if clockedPass(t, d, cfg, a, &now, time.Minute); onlyJournalEntry(t, cl.Client).Phase != dispatchPrepared || gauge(d.Metrics, "v2") != 1 {
			t.Fatalf("v2 gauge %v, entry %+v; want a prepared request counted", gauge(d.Metrics, "v2"), onlyJournalEntry(t, cl.Client))
		}
	})
	t.Run("evacuation", func(t *testing.T) {
		d, _, _, moves, cfg, a := domainMovesFixture(t)
		d.Metrics = metrics.New(prometheus.NewRegistry())
		now := testNow
		d.Now = func() time.Time { return now }
		clockedPass(t, d, cfg, a, &now, 0, evacuations(d, moves)[0])
		if clockedPass(t, d, cfg, a, &now, time.Minute); gauge(d.Metrics, "v1") != 1 || gauge(d.Metrics, "v2") != 0 {
			t.Fatalf("gauges v1 %v, v2 %v; want the evacuation under version 1", gauge(d.Metrics, "v1"), gauge(d.Metrics, "v2"))
		}
	})
}

// TestTheRollbackGaugeIsNeverAStaleZero: a version 2 request is written and
// domain execution switched off. The gauge counts the request from the pass
// that journaled it. When the next journal read fails the gauge has no
// series, not a zero; a working read counts the request again, and the gauge
// reads zero once the request was given up.
func TestTheRollbackGaugeIsNeverAStaleZero(t *testing.T) {
	d, cl, _, moves, cfg, a := domainMovesFixture(t)
	d.Metrics = metrics.New(prometheus.NewRegistry())
	now := testNow
	d.Now = func() time.Time { return now }
	v2 := func() float64 { return testutil.ToFloat64(d.Metrics.DispatchUnresolvedRequests.WithLabelValues("v2")) }
	clockedPass(t, d, cfg, a, &now, 0, moves[0])
	if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchSubmitted || v2() != 1 {
		t.Fatalf("entry %+v, v2 gauge %v after the pass that wrote it; want 1", e, v2())
	}
	cfg.Mode = config.ModeRecommendOnly
	healthy := d.Reader
	d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
		if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName {
			return errors.New("journal read timed out")
		}
		return c.Get(ctx, key, obj, opts...)
	}})
	clockedPass(t, d, cfg, a, &now, time.Minute)
	if series := testutil.CollectAndCount(d.Metrics.DispatchUnresolvedRequests); series != 0 {
		t.Fatalf("%d series after a failed journal read, want none", series)
	}
	d.Reader = healthy
	if clockedPass(t, d, cfg, a, &now, 2*time.Minute); v2() != 1 {
		t.Fatalf("v2 gauge %v after a working read, want 1", v2())
	}
	removeRequest(t, cl.Client, "a", onlyJournalEntry(t, cl.Client).UUID)
	if clockedPass(t, d, cfg, a, &now, 5*time.Minute); v2() != 0 || !onlyJournalEntry(t, cl.Client).terminal() {
		t.Fatalf("v2 gauge %v, entry %+v; want the request given up and 0", v2(), onlyJournalEntry(t, cl.Client))
	}
}

// TestAnUncertainJournalWriteLeavesTheGaugeUnknown: a version 2 request is
// journaled and the write that saves it commits and loses its reply, or the
// read that follows it fails; its write is not attempted. The gauge then has
// no series, not a zero. When everything works it counts the request.
func TestAnUncertainJournalWriteLeavesTheGaugeUnknown(t *testing.T) {
	for _, tc := range []string{"works", "reply lost", "reload fails"} {
		t.Run(tc, func(t *testing.T) {
			d, cl, _, moves, cfg, a := domainMovesFixture(t)
			d.Metrics = metrics.New(prometheus.NewRegistry())
			now := testNow
			d.Now = func() time.Time { return now }
			switch tc {
			case "reply lost":
				d.Client = &lostJournalReply{Client: cl}
			case "reload fails":
				d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName && cl.journalWrites >= 1 {
						return errors.New("journal read timed out")
					}
					return c.Get(ctx, key, obj, opts...)
				}})
			}
			clockedPass(t, d, cfg, a, &now, 0, moves[0])
			series := testutil.CollectAndCount(d.Metrics.DispatchUnresolvedRequests)
			if tc == "works" {
				if v2 := testutil.ToFloat64(d.Metrics.DispatchUnresolvedRequests.WithLabelValues("v2")); v2 != 1 {
					t.Fatalf("v2 gauge %v, want 1", v2)
				}
				return
			}
			if e := onlyJournalEntry(t, cl.Client); e.Phase != dispatchPrepared || series != 0 {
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
			d, cl, _, moves, cfg, a := domainMovesFixture(t, "b")
			d.Metrics = metrics.New(prometheus.NewRegistry())
			now := testNow
			d.Now = func() time.Time { return now }
			evacuation := evacuations(d, moves)[1]
			clockedPass(t, d, cfg, a, &now, 0, evacuation)
			first := onlyJournalEntry(t, cl.Client)
			clockedPass(t, d, cfg, a, &now, time.Second)
			d.Client = &lostJournalReply{Client: cl}
			clockedPass(t, d, cfg, a, &now, 10*time.Second, moves[0])
			d.Client = cl
			cfg.Mode = config.ModeRecommendOnly
			setReplacementPhase(t, cl.Client, "b", first, v1beta1.MigrationPhaseCompleted, testNow.Add(20*time.Second))
			if clockedPass(t, d, cfg, a, &now, 20*time.Second); testutil.ToFloat64(d.Metrics.DispatchUnresolvedRequests.WithLabelValues("v2")) != 1 {
				t.Fatalf("fixture: v2 gauge %v with the request prepared, want 1", testutil.ToFloat64(d.Metrics.DispatchUnresolvedRequests.WithLabelValues("v2")))
			}
			reads := 0
			d.Reader = interceptor.NewClient(cl.Client.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*corev1.ConfigMap); ok && key.Name == dispatchStateName {
					if reads++; reads == failing {
						return errors.New("journal read unavailable")
					}
				}
				return c.Get(ctx, key, obj, opts...)
			}})
			clockedPass(t, d, cfg, a, &now, 30*time.Second)
			if failing == 0 {
				if v2 := testutil.ToFloat64(d.Metrics.DispatchUnresolvedRequests.WithLabelValues("v2")); v2 != 1 {
					t.Fatalf("v2 gauge %v with the request prepared, want 1", v2)
				}
				return
			}
			if series := testutil.CollectAndCount(d.Metrics.DispatchUnresolvedRequests); series != 0 {
				t.Fatalf("%d series after read %d failed, want none", series, failing)
			}
		})
	}
}
