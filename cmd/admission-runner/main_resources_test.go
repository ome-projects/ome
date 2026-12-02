package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	admissionv1 "k8s.io/api/admissionregistration/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/utils/ptr"

	"sigs.k8s.io/ome/pkg/apis/ome/v1beta1"
)

func quotaTestConfiguration(t *testing.T) *unstructured.Unstructured {
	t.Helper()
	return toUnstructured(t, &admissionv1.ValidatingWebhookConfiguration{
		TypeMeta:   metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingWebhookConfiguration"},
		ObjectMeta: metav1.ObjectMeta{Name: "quota-validator"},
		Webhooks: []admissionv1.ValidatingWebhook{{
			Name: "quota.example.com", AdmissionReviewVersions: []string{"v1"},
			SideEffects: ptr.To(admissionv1.SideEffectClassNone), FailurePolicy: ptr.To(admissionv1.Fail),
			ClientConfig: admissionv1.WebhookClientConfig{Service: &admissionv1.ServiceReference{
				Name: "quota-manager", Namespace: "default", Path: ptr.To(quotaValidatorPath),
			}},
			Rules: []admissionv1.RuleWithOperations{{
				Operations: []admissionv1.OperationType{admissionv1.Create, admissionv1.Update},
				Rule:       admissionv1.Rule{APIGroups: []string{"ome.io"}, APIVersions: []string{"v1beta1"}, Resources: []string{"acceleratorquotas"}},
			}},
		}},
	})
}

func quotaTestObject(t *testing.T, name, parent, nominal string) *unstructured.Unstructured {
	t.Helper()
	q := &v1beta1.AcceleratorQuota{
		TypeMeta:   metav1.TypeMeta{APIVersion: "ome.io/v1beta1", Kind: "AcceleratorQuota"},
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: v1beta1.AcceleratorQuotaSpec{
			Role: v1beta1.AcceleratorQuotaRoleCohort,
			Budgets: []v1beta1.AcceleratorBudget{{
				ResourceName: "example.com/accelerator", ResourceFlavor: "example-chip", Nominal: resource.MustParse(nominal),
			}},
		},
	}
	if parent != "" {
		q.Spec.ParentRef = &v1beta1.AcceleratorQuotaParentRef{Name: parent}
	}
	return toUnstructured(t, q)
}

func resourceTestInputs(t *testing.T, root string) {
	t.Helper()
	oldMember := splitRegistrations(t)[0]
	updatedMember := oldMember.DeepCopy()
	updatedMember.Object["spec"].(map[string]any)["clusterSource"].(map[string]any)["kubeConfig"].(map[string]any)["key"] = "updated-config"
	newMember := splitRegistrations(t)[1]
	unknown := newMember.DeepCopy()
	unknown.SetName("unknown-member")
	unknown.Object["spec"].(map[string]any)["unknownField"] = true
	wrongType := newMember.DeepCopy()
	wrongType.SetName("wrong-type-member")
	wrongType.Object["spec"] = "invalid-spec"
	unknownQuota := quotaTestObject(t, "unknown-quota", "root", "1")
	unknownQuota.Object["spec"].(map[string]any)["unknownField"] = true
	wrongTypeQuota := quotaTestObject(t, "wrong-type-quota", "root", "1")
	wrongTypeQuota.Object["spec"].(map[string]any)["budgets"] = "invalid-budgets"
	writeTestObjects(t, filepath.Join(root, "baseline.yaml"), oldMember,
		quotaTestObject(t, "root", "", "10"), quotaTestObject(t, "group-a", "root", "6"),
		quotaTestObject(t, "updated-group", "group-a", "2"))
	writeTestObjects(t, filepath.Join(root, "catalog.yaml"))
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"), updatedMember, newMember, unknown, wrongType,
		quotaTestObject(t, "root", "", "10"), quotaTestObject(t, "group-b", "root", "4"),
		quotaTestObject(t, "new-group", "group-a", "3"), quotaTestObject(t, "updated-group", "group-a", "3"),
		quotaTestObject(t, "missing-parent", "absent", "1"), quotaTestObject(t, "oversized-group", "group-a", "7"),
		quotaTestObject(t, "group-a", "updated-group", "6"), unknownQuota, wrongTypeQuota)
	if err := os.WriteFile(filepath.Join(root, "plan.json"), []byte(`{"cluster":"cluster-a","quotaValidation":{"maxTreeDepth":5}}`), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestResourceAdmissionReportsSchemasAndQuotaDecisions(t *testing.T) {
	root := policyTestRoot(t)
	objects, err := documents(filepath.Join(root, "config/webhook/manifests.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	writeTestObjects(t, filepath.Join(root, "config/webhook/manifests.yaml"), append(objects, quotaTestConfiguration(t))...)
	resourceTestInputs(t, root)
	plan, err := readPlan(filepath.Join(root, "plan.json"))
	if err != nil {
		t.Fatal(err)
	}
	env := admissionTestEnvironment(t, root)
	if err := checkAdditionalProbeCoverage(env, plan, root, "WorkloadCluster,AcceleratorQuota"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = env.Stop() })
	cfg, hooks, err := startControlPlane(env)
	if err != nil {
		t.Fatal(err)
	}
	api, err := apiClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Run("baseline rejects an unknown ServingRuntime field", func(t *testing.T) {
		checkBaselineRefusesUnknownField(t, api)
	})
	ctx := context.Background()
	kubeconfig, err := managerIdentity(ctx, api, cfg, t.TempDir(), "quota-checks", "readonly-checks", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	quotaHook, err := quotaWebhook(plan.QuotaValidation, kubeconfig)
	if err != nil {
		t.Fatal(err)
	}
	calls := &trace{}
	// No ordinary manager listens here: quota calls must use their own handler.
	proxy, err := startProxy(env.WebhookInstallOptions, 0, calls, time.Minute, quotaHook)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = proxy.Close() })
	hooks.mutating = nil
	hooks.validating = hooks.validating[len(hooks.validating)-1:]
	if err := installWebhooks(ctx, api, env, cfg, hooks, root); err != nil {
		t.Fatal(err)
	}
	f := runnerFlags{root: root, output: filepath.Join(root, "report.json")}
	err = probeAndReport(ctx, api, calls, f, "", report{})
	if err == nil {
		t.Fatal("invalid objects did not fail the report")
	}
	checkResourceReport(t, f.output)
}

func checkResourceReport(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var r report
	if err := json.Unmarshal(data, &r); err != nil {
		t.Fatal(err)
	}
	if len(r.Results) != 13 || !r.ControllersDisabled || !r.NoWorkloadObjects {
		t.Fatalf("incomplete resource report: %s", data)
	}
	for _, res := range r.Results {
		schemaDenied := strings.Contains(res.File, "unknown-") || strings.Contains(res.File, "wrong-type-")
		denied := schemaDenied ||
			strings.Contains(res.File, "missing-parent") || strings.Contains(res.File, "oversized-group") || res.File == "AcceleratorQuota//group-a"
		if res.Passed == denied || !res.Unchanged {
			t.Fatalf("unexpected resource result: %+v", res)
		}
		if strings.HasPrefix(res.File, "WorkloadCluster/") || schemaDenied {
			if len(res.HookCalls) != 0 {
				t.Fatalf("registration schema probe called an unrelated webhook: %+v", res)
			}
			continue
		}
		if len(res.HookCalls) != 1 || res.HookCalls[0].Path != quotaValidatorPath || !res.HookCalls[0].DryRun {
			t.Fatalf("quota validator did not handle the dry run: %+v", res)
		}
		updated := res.File == "AcceleratorQuota//root" || res.File == "AcceleratorQuota//group-a" || strings.Contains(res.File, "updated-group")
		if (res.HookCalls[0].Operation == "UPDATE") != updated {
			t.Fatalf("wrong quota request operation: %+v", res)
		}
	}
	t.Logf("private API report: %s", data)
}

func TestAdditionalResourceCoverageRequiresSchemasAndQuotaConfiguration(t *testing.T) {
	root := policyTestRoot(t)
	writeTestObjects(t, filepath.Join(root, "proposed.yaml"))
	env, err := loadEnvironment(root, "", "127.0.0.1", time.Minute, "")
	if err != nil {
		t.Fatal(err)
	}
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "WorkloadCluster"); err != nil {
		t.Fatal(err)
	}
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "AcceleratorQuota"); err == nil || !strings.Contains(err.Error(), "selected quota-manager webhook") {
		t.Fatalf("schema-only quota coverage accepted: %v", err)
	}
	hook, err := canonicalValidators(quotaTestConfiguration(t), "")
	if err != nil {
		t.Fatal(err)
	}
	env.WebhookInstallOptions.ValidatingWebhooks = append(env.WebhookInstallOptions.ValidatingWebhooks, hook)
	if err := checkAdditionalProbeCoverage(env, clusterPlan{}, root, "AcceleratorQuota"); err == nil || !strings.Contains(err.Error(), "maxTreeDepth") {
		t.Fatalf("absent quota configuration accepted: %v", err)
	}
	plan := clusterPlan{QuotaValidation: &quotaValidationOptions{MaxTreeDepth: ptr.To(5)}}
	if err := checkAdditionalProbeCoverage(env, plan, root, "AcceleratorQuota"); err != nil {
		t.Fatal(err)
	}
	withoutRegistration := *env
	withoutRegistration.CRDs = nil
	if err := checkAdditionalProbeCoverage(&withoutRegistration, clusterPlan{}, root, "WorkloadCluster"); err == nil || !strings.Contains(err.Error(), "selected CRD") {
		t.Fatalf("missing registration schema accepted: %v", err)
	}
}
