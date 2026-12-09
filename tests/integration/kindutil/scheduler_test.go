package kindutil

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestWithSchedulerCRDs_SchedulerSetOrNil_AppendsThePathOnceOrNotAtAll(t *testing.T) {
	base := []string{"config/crd/full", "tests/integration/dep-crds/keda"}
	if got := withSchedulerCRDs(base, nil); len(got) != len(base) {
		t.Fatalf("nil scheduler must not change the paths, got %v", got)
	}
	s := &SchedulerInstall{Name: "ome-scheduler", Image: "ome-scheduler:kind-local"}
	got := withSchedulerCRDs(base, s)
	if len(got) != len(base)+1 || got[len(got)-1] != schedulerCRDPath {
		t.Fatalf("expected the scheduler-plugins CRD path appended, got %v", got)
	}
	if len(base) != 2 {
		t.Fatalf("input slice was mutated: %v", base)
	}
	again := withSchedulerCRDs(got, s)
	if len(again) != len(got) {
		t.Fatalf("path must not be appended twice, got %v", again)
	}
	trailing := withSchedulerCRDs([]string{schedulerCRDPath + "/"}, s)
	if len(trailing) != 1 {
		t.Fatalf("a trailing slash still counts as present, got %v", trailing)
	}
}

func TestInstallScheduler_NilOrBadInstall_SkipsNilRejectsBadKeepsDefaults(t *testing.T) {
	if err := InstallScheduler(context.Background(), "any", nil); err != nil {
		t.Fatalf("nil install must be a no-op, got %v", err)
	}
	for _, s := range []*SchedulerInstall{
		{Name: "", Image: "ome-scheduler:kind-local"},
		{Name: "ome-scheduler", Image: ""},
		{Name: "ome-scheduler", Image: "no-tag"},
		{Name: "ome-scheduler", Image: "registry:5000/ome-scheduler"},
	} {
		if err := InstallScheduler(context.Background(), "any", s); err == nil {
			t.Fatalf("expected a validation error for %+v", s)
		}
	}
	s := &SchedulerInstall{}
	if s.chartPath() != "charts/ome-scheduler" || s.namespace() != "ome" {
		t.Fatalf("defaults: chart %q namespace %q", s.chartPath(), s.namespace())
	}
	if s.DomainLabel() != "topology.kubernetes.io/zone" || s.DefaultDomain() != "ome-kind" {
		t.Fatalf("topology defaults: key %q domain %q", s.DomainLabel(), s.DefaultDomain())
	}
	if s.WorkerCount() != 6 || (&SchedulerInstall{MinWorkers: 3}).WorkerCount() != 3 {
		t.Fatalf("worker defaults: %d", s.WorkerCount())
	}
	if s.replicas() != 1 || (&SchedulerInstall{Replicas: 2}).replicas() != 2 {
		t.Fatalf("replica defaults: %d", s.replicas())
	}
	named := &SchedulerInstall{Name: "gang", Namespace: "sched"}
	if key := named.LeaderLease(); key.Namespace != "sched" || key.Name != "gang" {
		t.Fatalf("the lease must carry the scheduler's name in the release namespace, got %v", key)
	}
	if key := named.DeploymentKey(); key.Namespace != "sched" || key.Name != "gang" {
		t.Fatalf("the deployment must carry the scheduler's name in the release namespace, got %v", key)
	}
	if key := (&SchedulerInstall{Name: "ome-scheduler"}).LeaderLease(); key.Namespace != "ome" {
		t.Fatalf("the default release namespace must be ome, got %v", key)
	}
}

func TestHelmArgs_OneReplica_SelectsAndToleratesTheControlPlane(t *testing.T) {
	s := &SchedulerInstall{Name: "ome-scheduler"}
	args := s.helmArgs("/repo", "/kubeconfig", "ome-scheduler", "kind-local")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--kubeconfig /kubeconfig",
		"--set scheduler.replicaCount=1",
		"--set-json scheduler.nodeSelector=" + controlPlaneNodeSelector,
		"--set-json scheduler.tolerations=" + controlPlaneTolerations,
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("install args must carry %q, got %v", want, args)
		}
	}
	var selector map[string]string
	if err := json.Unmarshal([]byte(controlPlaneNodeSelector), &selector); err != nil || selector[controlPlaneRoleKey] != "" || len(selector) != 1 {
		t.Fatalf("node selector must select the control-plane role alone, got %q (%v)", controlPlaneNodeSelector, err)
	}
	var tolerations []map[string]string
	if err := json.Unmarshal([]byte(controlPlaneTolerations), &tolerations); err != nil || len(tolerations) != 1 {
		t.Fatalf("tolerations must be one entry, got %q (%v)", controlPlaneTolerations, err)
	}
	if tol := tolerations[0]; tol["key"] != controlPlaneRoleKey || tol["operator"] != "Exists" || tol["effect"] != "NoSchedule" {
		t.Fatalf("the toleration must cover the control-plane NoSchedule taint, got %v", tol)
	}
}

func TestHelmArgs_TwoReplicas_SetsTheCountAndLeavesPlacementToTheChart(t *testing.T) {
	s := &SchedulerInstall{Name: "ome-scheduler", Replicas: 2}
	args := s.helmArgs("/repo", "/kubeconfig", "ome-scheduler", "kind-local")
	joined := strings.Join(args, " ")
	for _, want := range []string{
		"--set scheduler.replicaCount=2",
		"--set scheduler.podDisruptionBudget.enabled=false",
		"--wait --timeout 300s",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("install args must carry %q, got %v", want, args)
		}
	}
	for _, pin := range []string{"scheduler.nodeSelector=", "scheduler.tolerations=", "--set-json"} {
		if strings.Contains(joined, pin) {
			t.Fatalf("two replicas must keep the chart's own placement, so the control-plane pin %q must be absent, got %v", pin, args)
		}
	}
	if strings.Contains(joined, "scheduler.replicaCount=1") {
		t.Fatalf("the replica count must be set once, got %v", args)
	}
}

func TestHelmArgs_Preemption_OffUnlessAskedThenEnabledWithTheCap(t *testing.T) {
	off := strings.Join((&SchedulerInstall{Name: "ome-scheduler"}).helmArgs("/repo", "/kubeconfig", "ome-scheduler", "kind-local"), " ")
	if strings.Contains(off, "scheduler.plugin.preemption") {
		t.Fatalf("an install that does not ask for preemption must keep the chart default, got %v", off)
	}
	on := strings.Join((&SchedulerInstall{Name: "ome-scheduler", PreemptionMaxInFlight: 2}).helmArgs("/repo", "/kubeconfig", "ome-scheduler", "kind-local"), " ")
	for _, want := range []string{
		"--set scheduler.plugin.preemption.enabled=true",
		"--set scheduler.plugin.preemption.maxInFlight=2",
	} {
		if !strings.Contains(on, want) {
			t.Fatalf("install args must carry %q, got %v", want, on)
		}
	}
}
