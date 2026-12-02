package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	apiextensions "k8s.io/apiextensions-apiserver/pkg/apis/apiextensions/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// quotaLockRoot writes a proposed manifest holding one bare document per
// kind and returns its directory.
func quotaLockRoot(t *testing.T, kinds []string) string {
	t.Helper()
	root := t.TempDir()
	var objects []*unstructured.Unstructured
	for _, kind := range kinds {
		objects = append(objects, &unstructured.Unstructured{Object: map[string]any{"kind": kind}})
	}
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), objects...)
	return root
}

// quotaLockSchema is a selected schema for the kind.
func quotaLockSchema(kind string) *apiextensions.CustomResourceDefinition {
	return &apiextensions.CustomResourceDefinition{
		ObjectMeta: metav1.ObjectMeta{Name: "locks.ome.io"},
		Spec: apiextensions.CustomResourceDefinitionSpec{
			Names: apiextensions.CustomResourceDefinitionNames{Kind: kind},
		},
	}
}

// lockHookSpec describes one validating hook: a service path, a service
// without a path, or no service at all.
type lockHookSpec struct {
	path      *string
	noService bool
}

func lockPathHook(path string) lockHookSpec {
	return lockHookSpec{path: &path}
}

var lockNilPathHook = lockHookSpec{}
var lockNilServiceHook = lockHookSpec{noService: true}

// quotaLockEnvironment is an unstarted test environment with the selected
// schemas and one validating configuration per hook list.
func quotaLockEnvironment(t *testing.T, kinds []string, hookLists [][]lockHookSpec) *envtest.Environment {
	t.Helper()
	env := &envtest.Environment{}
	for _, kind := range kinds {
		env.CRDs = append(env.CRDs, quotaLockSchema(kind))
	}
	for i, hooks := range hookLists {
		name := fmt.Sprintf("lock-validator-%d", i)
		config := &admissionv1.ValidatingWebhookConfiguration{ObjectMeta: metav1.ObjectMeta{Name: name}}
		for _, hook := range hooks {
			entry := admissionv1.ValidatingWebhook{Name: name}
			if !hook.noService {
				entry.ClientConfig.Service = &admissionv1.ServiceReference{Name: "lock", Namespace: "lock", Path: hook.path}
			}
			config.Webhooks = append(config.Webhooks, entry)
		}
		env.WebhookInstallOptions.ValidatingWebhooks = append(env.WebhookInstallOptions.ValidatingWebhooks, config)
	}
	return env
}

func quotaLockPlan(depth int, present bool) clusterPlan {
	if !present {
		return clusterPlan{}
	}
	return clusterPlan{QuotaValidation: &quotaValidationOptions{MaxTreeDepth: &depth}}
}

func TestCheckAdditionalProbeCoverageDecidesQuotaSetup(t *testing.T) {
	quota := []string{"AcceleratorQuota"}
	workload := []string{"WorkloadCluster"}
	quotaHook := [][]lockHookSpec{{lockPathHook(quotaValidatorPath)}}
	cases := []struct {
		name      string
		proposed  []string
		requested string
		schemas   []string
		hooks     [][]lockHookSpec
		plan      clusterPlan
		wantErr   string
	}{
		{"an empty run needs nothing", nil, "", nil, nil, clusterPlan{}, ""},
		{"a proposed workload kind with its schema", workload, "", workload, nil, clusterPlan{}, ""},
		{"a proposed workload kind without its schema", workload, "", nil, nil, clusterPlan{}, `missing selected CRD for required kind "WorkloadCluster"`},
		{"a requested quota kind without a webhook", nil, "AcceleratorQuota", quota, nil, clusterPlan{}, "expected one selected quota-manager webhook, got 0"},
		{"a quota webhook without a plan", nil, "AcceleratorQuota", quota, quotaHook, clusterPlan{}, "quotaValidation.maxTreeDepth must match the selected quota manager"},
		{"a plan without a depth", nil, "AcceleratorQuota", quota, quotaHook, clusterPlan{QuotaValidation: &quotaValidationOptions{}}, "quotaValidation.maxTreeDepth must match the selected quota manager"},
		{"a negative depth", nil, "AcceleratorQuota", quota, quotaHook, quotaLockPlan(-1, true), "quotaValidation.maxTreeDepth must match the selected quota manager"},
		{"a zero depth disables the bound", nil, "AcceleratorQuota", quota, quotaHook, quotaLockPlan(0, true), ""},
		{"a positive depth", nil, "AcceleratorQuota", quota, quotaHook, quotaLockPlan(5, true), ""},
		{"two quota webhooks", nil, "AcceleratorQuota", quota, [][]lockHookSpec{{lockPathHook(quotaValidatorPath)}, {lockPathHook(quotaValidatorPath)}}, quotaLockPlan(5, true), "expected one selected quota-manager webhook, got 2"},
		{"a quota webhook alone needs a plan", nil, "", nil, quotaHook, clusterPlan{}, "quotaValidation.maxTreeDepth must match the selected quota manager"},
		{"two quota hooks in one configuration", nil, "AcceleratorQuota", quota, [][]lockHookSpec{{lockPathHook(quotaValidatorPath), lockPathHook(quotaValidatorPath)}}, quotaLockPlan(5, true), "expected one selected quota-manager webhook, got 2"},
		{"a plan without quota webhooks", nil, "", nil, nil, quotaLockPlan(5, true), "expected one selected quota-manager webhook, got 0"},
		{"hooks without a path do not count", nil, "AcceleratorQuota", quota, [][]lockHookSpec{{lockPathHook("/other"), lockNilServiceHook, lockNilPathHook}, {lockPathHook(quotaValidatorPath)}}, quotaLockPlan(5, true), ""},
		{"a schema match among several schemas", workload, "", []string{"Other", "WorkloadCluster"}, nil, clusterPlan{}, ""},
		{"an unknown requested kind is ignored", nil, "Pod,AcceleratorQuota", quota, quotaHook, quotaLockPlan(5, true), ""},
		{"a quota kind via the manifest needs a webhook", quota, "", quota, nil, clusterPlan{}, "expected one selected quota-manager webhook, got 0"},
		{"a schema refusal precedes a webhook refusal", nil, "AcceleratorQuota", nil, nil, clusterPlan{}, `missing selected CRD for required kind "AcceleratorQuota"`},
		{"both kinds with only the quota schema", nil, "WorkloadCluster,AcceleratorQuota", quota, nil, clusterPlan{}, `missing selected CRD for required kind "WorkloadCluster"`},
		{"both kinds with only the registration schema", nil, "WorkloadCluster,AcceleratorQuota", workload, nil, clusterPlan{}, `missing selected CRD for required kind "AcceleratorQuota"`},
		{"requested kinds split on commas", nil, "WorkloadCluster,AcceleratorQuota", []string{"WorkloadCluster", "AcceleratorQuota"}, nil, clusterPlan{}, "expected one selected quota-manager webhook, got 0"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			root := quotaLockRoot(t, c.proposed)
			env := quotaLockEnvironment(t, c.schemas, c.hooks)
			err := checkAdditionalProbeCoverage(env, c.plan, root, c.requested)
			if c.wantErr == "" {
				if err != nil {
					t.Fatalf("%s: %v, want no error", c.name, err)
				}
				return
			}
			if err == nil || err.Error() != c.wantErr {
				t.Fatalf("%s: %v, want %q", c.name, err, c.wantErr)
			}
		})
	}
}

func TestCheckAdditionalProbeCoverageNamesOneMissingSchema(t *testing.T) {
	root := quotaLockRoot(t, []string{"WorkloadCluster", "AcceleratorQuota"})
	env := quotaLockEnvironment(t, nil, nil)
	err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "")
	quotaError := `missing selected CRD for required kind "AcceleratorQuota"`
	registrationError := `missing selected CRD for required kind "WorkloadCluster"`
	if err == nil || err.Error() != quotaError && err.Error() != registrationError {
		t.Fatalf("two missing schemas returned %v, want %q or %q", err, quotaError, registrationError)
	}
}

func TestCheckAdditionalProbeCoverageReadsTheManifest(t *testing.T) {
	env := quotaLockEnvironment(t, nil, nil)
	err := checkAdditionalProbeCoverage(env, clusterPlan{}, t.TempDir(), "")
	if err == nil || !strings.Contains(err.Error(), "proposed.yaml") {
		t.Fatalf("a missing manifest: %v, want the manifest named", err)
	}
}

func TestQuotaWebhookReadsItsOptions(t *testing.T) {
	if hook, err := quotaWebhook(nil, ""); hook != nil || err != nil {
		t.Fatalf("absent options: hook=%v err=%v, want neither", hook, err)
	}
	if _, err := quotaWebhook(&quotaValidationOptions{}, ""); err == nil || !strings.Contains(err.Error(), "maxTreeDepth") {
		t.Fatalf("absent depth: %v, want the depth named", err)
	}
	negative := -1
	if _, err := quotaWebhook(&quotaValidationOptions{MaxTreeDepth: &negative}, ""); err == nil || !strings.Contains(err.Error(), "maxTreeDepth") {
		t.Fatalf("a negative depth: %v, want the depth named", err)
	}
	missing := filepath.Join(t.TempDir(), "missing.kubeconfig")
	zero := 0
	if _, err := quotaWebhook(&quotaValidationOptions{MaxTreeDepth: &zero}, missing); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a zero depth with a missing kubeconfig returned %v, want the file error", err)
	}
}
