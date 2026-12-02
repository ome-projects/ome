package controllerconfig

import (
	"strings"
	"testing"

	v1 "k8s.io/api/core/v1"
)

func deployConfigMap(block string) *v1.ConfigMap {
	return &v1.ConfigMap{Data: map[string]string{DeployConfigName: block}}
}

// The deploy block accepts an omitted or valid setting for the worker count and CPU target.
func TestParseDeployConfig_WorkerSizeAndCPUTarget(t *testing.T) {
	cfg, err := ParseDeployConfig(deployConfigMap(`{"defaultDeploymentMode": "RawDeployment",
	  "replicas": {"defaultMinReplicas": 1, "defaultWorkerSize": 3}, "defaultCPUUtilizationPercent": 60}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.Replicas.WorkerSize(); got == nil || *got != 3 {
		t.Fatalf("defaultWorkerSize: got %v, want 3", got)
	}
	if cfg.DefaultCPUUtilizationPercent == nil || *cfg.DefaultCPUUtilizationPercent != 60 {
		t.Fatalf("defaultCPUUtilizationPercent: got %v, want 60", cfg.DefaultCPUUtilizationPercent)
	}

	bare, err := ParseDeployConfig(deployConfigMap(`{"defaultDeploymentMode": "RawDeployment"}`))
	if err != nil {
		t.Fatal(err)
	}
	if bare.Replicas.WorkerSize() != nil || bare.DefaultCPUUtilizationPercent != nil {
		t.Fatalf("unconfigured values must stay nil, got %+v", bare)
	}

	for _, block := range []string{
		`{"defaultDeploymentMode": "RawDeployment", "replicas": {"defaultWorkerSize": 0}}`,
		`{"defaultDeploymentMode": "RawDeployment", "replicas": {"defaultWorkerSize": 2147483647}}`,
		`{"defaultDeploymentMode": "RawDeployment", "defaultCPUUtilizationPercent": 0}`,
		`{"defaultDeploymentMode": "RawDeployment", "defaultCPUUtilizationPercent": 101}`,
	} {
		if _, err := ParseDeployConfig(deployConfigMap(block)); err == nil || !strings.Contains(err.Error(), "invalid deploy config") {
			t.Fatalf("%s: want a config error, got %v", block, err)
		}
	}
}

// The deploy block accepts a serving port and positive readiness probe timings.
func TestParseDeployConfig_ContainerPortAndReadinessProbe(t *testing.T) {
	cfg, err := ParseDeployConfig(deployConfigMap(`{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 9000,
	  "defaultReadinessProbe": {"timeoutSeconds": 2, "periodSeconds": 20, "successThreshold": 1, "failureThreshold": 5}}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.ContainerPort(); got == nil || *got != 9000 {
		t.Fatalf("defaultContainerPort: got %v, want 9000", got)
	}
	if cfg.DefaultReadinessProbe == nil || cfg.DefaultReadinessProbe.PeriodSeconds != 20 || cfg.DefaultReadinessProbe.FailureThreshold != 5 {
		t.Fatalf("defaultReadinessProbe: got %+v", cfg.DefaultReadinessProbe)
	}

	bare, err := ParseDeployConfig(deployConfigMap(`{"defaultDeploymentMode": "RawDeployment"}`))
	if err != nil {
		t.Fatal(err)
	}
	if bare.ContainerPort() != nil || bare.DefaultReadinessProbe != nil {
		t.Fatalf("unconfigured values must stay nil, got %+v", bare)
	}
	if (*DeployConfig)(nil).ContainerPort() != nil {
		t.Fatal("a nil deploy block configures no port")
	}

	for _, block := range []string{
		`{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 0}`,
		`{"defaultDeploymentMode": "RawDeployment", "defaultContainerPort": 70000}`,
		`{"defaultDeploymentMode": "RawDeployment", "defaultReadinessProbe": {"timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1}}`,
	} {
		if _, err := ParseDeployConfig(deployConfigMap(block)); err == nil || !strings.Contains(err.Error(), "invalid deploy config") {
			t.Fatalf("%s: want a config error, got %v", block, err)
		}
	}
}
