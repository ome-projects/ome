package replay_test

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/audit"
	"sigs.k8s.io/ome/pkg/controller/v1beta1/workload/replay"
	"sigs.k8s.io/ome/tests/rolloutspec"
)

const recoveryGangWalk = "two-gangs-of-two-recreate-one-at-a-time-the-highest-gangs-leader-crashing-after-load-as-the-push-lands-under-restart-policy-none"

type recoveryReading struct {
	read             int
	missing, finding string
}

func (r recoveryReading) held() bool {
	return r.read > 0 && r.missing == "" && r.finding == ""
}

func (r *recoveryReading) observeAudit(v replay.TickView) {
	if apierrors.IsNotFound(v.AuditReadError) {
		r.read++
		return
	}
	if v.AuditReadError != nil || v.AuditConfigMap == nil {
		r.missing = fmt.Sprintf("tick %d has no readable audit ConfigMap (%v)", v.Tick, v.AuditReadError)
		return
	}
	raw, ok := v.AuditConfigMap.Data[audit.LedgerKey]
	if !ok {
		r.read++
		return
	}
	var history *struct{ Entries []*audit.Entry }
	if err := json.Unmarshal([]byte(raw), &history); err != nil || history == nil {
		r.missing = fmt.Sprintf("tick %d has unreadable audit history in %s", v.Tick, v.AuditConfigMap.Name)
		return
	}
	for _, entry := range history.Entries {
		if entry == nil {
			r.missing = fmt.Sprintf("tick %d has an unreadable audit entry in %s", v.Tick, v.AuditConfigMap.Name)
		} else if entry.Reason == audit.ReasonAutoRecover && r.finding == "" {
			r.finding = fmt.Sprintf("tick %d: the audit records automatic recovery of %s Instance %d from %s", v.Tick, entry.Component, entry.SourceInstance, entry.FromNode)
		}
	}
	r.read++
}

func init() {
	declareRecoveryReading(heldReading{
		Reading: "J auto-recover", By: "recoveryReading.observeAudit",
		Counts:  "Reads the workload controller's audit ConfigMap at every tick and reports any AutoRecover entry. A missing ConfigMap has empty history. A failed read gives the walk no credit.",
		Refuses: auditEntryControl,
	}, func(r *observedReplay) recoveryReading { return r.audit })
}

func declareRecoveryReading(line heldReading, observed func(*observedReplay) recoveryReading) {
	line.Probe, line.Counted, line.Limit = "TestInstanceRecoveryReadings", rolloutspec.CountedEveryTick, rolloutspec.HeldForAnyCase
	line.Walks = func() []string { return walksAsked(func(r *observedReplay) bool { return observed(r).held() }) }
	line.Named = func() []string { return walksAsked(func(r *observedReplay) bool { return observed(r).finding != "" }) }
	heldReadings.Declare(line)
}

func auditEntryControl(t *testing.T) []string {
	t.Helper()
	var read recoveryReading
	observeWalk(t, recoveryGangWalk, func(v replay.TickView) {
		if v.Tick == 2 {
			v.AuditReadError = nil
			v.AuditConfigMap = &corev1.ConfigMap{Data: map[string]string{
				audit.LedgerKey: `{"entries":[{"reason":"AutoRecover","component":"engine","sourceInstance":1,"fromNode":"node-a","released":true}]}`,
			}}
		}
		read.observeAudit(v)
	})
	if read.finding == "" {
		return nil
	}
	t.Log(read.finding)
	return []string{read.finding}
}

func TestAuditReadsDurableRecovery(t *testing.T) {
	if got := auditEntryControl(t); len(got) != 1 || got[0] != "tick 2: the audit records automatic recovery of engine Instance 1 from node-a" {
		t.Fatalf("injected audit entry: %v", got)
	}
	var actual recoveryReading
	owner := &metav1.ObjectMeta{Name: replay.DefaultOptions().OwnerName}
	observeWalk(t, "surge-target-relocation-released", func(v replay.TickView) {
		if v.AuditConfigMap != nil && v.AuditConfigMap.Name != audit.ConfigMapNameForOwner(owner) {
			t.Errorf("tick %d: OME wrote the recovery to %s, want the service history %s", v.Tick, v.AuditConfigMap.Name, audit.ConfigMapNameForOwner(owner))
		}
		actual.observeAudit(v)
	})
	if actual.finding == "" || actual.missing != "" {
		t.Fatalf("OME recorded a relocation: %+v", actual)
	}
	t.Log(actual.finding)
}

func TestUnreadableRecoveryHistory(t *testing.T) {
	for _, raw := range []string{"", "null", "{", `{"entries":[null]}`, `{"entries":"unknown"}`} {
		var read recoveryReading
		v := replay.TickView{Tick: 1, AuditConfigMap: &corev1.ConfigMap{Data: map[string]string{audit.LedgerKey: raw}}}
		read.observeAudit(v)
		read.observeAudit(replay.TickView{Tick: 2, AuditConfigMap: &corev1.ConfigMap{}})
		if read.held() || read.missing == "" {
			t.Errorf("unreadable history %q got credit: %+v", raw, read)
		}
	}
	var read recoveryReading
	read.observeAudit(replay.TickView{Tick: 1, AuditReadError: os.ErrPermission})
	if read.held() || read.missing == "" {
		t.Errorf("an API read failure got credit: %+v", read)
	}
}

func TestTwoGangsHoldTheRecoveryReadings(t *testing.T) {
	data, err := os.ReadFile(rolloutspec.HeldReadingsFileName)
	if err != nil {
		t.Fatal(err)
	}
	for _, reading := range []string{"J auto-recover", "K node-exclusion"} {
		if !strings.Contains(string(data), recoveryGangWalk+"\t"+reading+"\t"+rolloutspec.CountedEveryTick+"\t") {
			t.Errorf("2 gangs of 1 leader and 1 worker have no every-tick reading for %s", reading)
		}
	}
}

func TestInstanceRecoveryReadings(t *testing.T) {
	data, err := os.ReadFile(rolloutspec.HeldReadingsFileName)
	if err != nil {
		t.Fatal(err)
	}
	lines, err := rolloutspec.ParseHeldReadings(data)
	if err != nil {
		t.Fatal(err)
	}
	scenarios, results := loadScenarios(t), observedCorpus(t)
	byName := make(map[string]*observedReplay, len(results))
	for i, tc := range scenarios {
		byName[tc.name] = results[i]
	}
	for _, line := range lines {
		if line.Probe != "TestInstanceRecoveryReadings" {
			continue
		}
		r := byName[line.Walk]
		if r == nil || r.err != nil {
			t.Errorf("%s has no matching replay for %s", line.Walk, line.Reading)
			continue
		}
		read := r.audit
		if line.Reading == "K node-exclusion" {
			read = r.affinity
		}
		if line.Holds() && !read.held() || line.Counted == rolloutspec.CountedNamed && read.finding == "" {
			t.Errorf("%s %s: %s, read %d, %s %s", line.Walk, line.Reading, line.Counted, read.read, read.missing, read.finding)
		}
	}
}
