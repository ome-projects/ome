package replay

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/inferenceservice/reconcilers/omenative/coordination"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/irstatus"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/v1beta1convert"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/escalation"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/types"
)

func TestPairedRebuildStartsHavePermission(t *testing.T) {
	for _, tc := range []struct{ name, walk, want string }{
		{"three surge slots", pairedRebuildWalk, ""},
		{"one surge slot", strings.Replace(pairedRebuildWalk, "maxSurge: 3", "maxSurge: 1", 1), "budget"},
		{"operator pause", strings.Replace(pairedRebuildWalk, "  - tick: 3", "      - spec.pause\n  - tick: 3", 1), "paused"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := pairedStartPermission(t, tc.walk)
			if tc.want == "" && err != nil {
				t.Fatal(err)
			}
			if tc.want != "" && (err == nil || !strings.Contains(err.Error(), tc.want)) {
				t.Fatalf("expected the %s to stop a start, got %v", tc.want, err)
			}
		})
	}
}

func pairedStartPermission(t *testing.T, walk string) error {
	t.Helper()
	ctx := context.Background()
	s, err := Parse([]byte(walk), Vocabulary{})
	if err != nil {
		return err
	}
	d, err := newDriver(ctx, s, Options{})
	if err != nil {
		return err
	}
	for _, tick := range s.Timeline {
		starts := map[v1beta1.ComponentType]int32{}
		for _, ev := range tick.Events {
			if ev.ID != RecreateStarted && ev.ID != "member.surgePodCreated" {
				continue
			}
			c := v1beta1.ComponentType(ev.Args.Component)
			if err := pairedStartAllowed(ctx, t, d, c, *ev.Args.Index, starts[c]); err != nil {
				return fmt.Errorf("tick %d, %s Instance %d: %w", tick.Tick, c, *ev.Args.Index, err)
			}
			starts[c]++
		}
		if err := d.runTick(ctx, tick); err != nil {
			return err
		}
	}
	return nil
}

func pairedStartAllowed(ctx context.Context, t *testing.T, d *driver, c v1beta1.ComponentType, index, started int32) error {
	t.Helper()
	m := d.members[c]
	ir, err := d.replica(ctx, c)
	if err != nil {
		return err
	}
	if ir.Spec.Paused {
		return fmt.Errorf("the replica is paused")
	}
	if !m.target.projectedOn(ir) {
		return fmt.Errorf("the replica has not received the target")
	}
	strategy := v1beta1convert.UpdateStrategyToWorkload(*ir.Spec.Lifecycle.UpdateStrategy)
	rows := v1beta1convert.InstanceStatusSliceToWorkload(recreateRows(t, ir))
	size := *ir.Spec.Replicas
	prior := escalation.CurrentUnavailableInFlight(rows)
	budget := escalation.PerComponentMaxUnavailableBudget(strategy.RollingUpdate, size)
	surge, unavailable := int32(0), started
	if strategy.Type == types.UpdateStrategySurgeThenDrain {
		prior = escalation.CurrentSurgeInFlight(rows)
		budget = escalation.PerComponentMaxSurgeBudget(strategy.RollingUpdate, size)
		surge, unavailable = started, 0
	}
	if total, denied := escalation.BudgetDenies(budget, prior, started); denied {
		return fmt.Errorf("starting would use %d slots from a budget of %d", total, budget)
	}
	return pairedGroupAllows(ctx, d, m, index, strategy.Type, surge, unavailable)
}

func pairedGroupAllows(ctx context.Context, d *driver, m *member, index int32, strategy types.UpdateStrategyType, surge, unavailable int32) error {
	running, err := d.revisionName(ctx, m, m.row(index).running)
	if err != nil {
		return err
	}
	target, err := d.ensureRevision(ctx, m, m.target)
	if err != nil {
		return err
	}
	service, err := d.liveService(ctx)
	if err != nil {
		return err
	}
	defaults := coordination.GroupDefaults{RatioTolerancePercent: d.cfg.RatioTolerancePercent}
	allowed, gate, reason := coordination.EvaluateUpdateGate(ctx, irstatus.NewReader(d.cluster.cli, irstatus.Decoder{}),
		service, m.component, running, target, nil, defaults, strategy, surge, unavailable)
	if !allowed {
		return fmt.Errorf("%s refused the start: %s", gate, reason)
	}
	return nil
}
