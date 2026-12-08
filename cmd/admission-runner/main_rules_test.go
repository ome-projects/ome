package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	admissionv1 "k8s.io/api/admissionregistration/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"sigs.k8s.io/ome/pkg/utils/testing/testetcd"
	"sigs.k8s.io/ome/pkg/version"
)

// The rules of the runner's inputs and of its loader, held through the two
// entry points every tree has: run and loadEnvironment.

const (
	lockImage    = "repo/ome@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	lockRevision = "0123456789abcdef0123456789abcdef01234567"
	// lockRefusal opens the one answer to any incomplete or malformed input.
	lockRefusal = "required flags include loopback"
	// lockLoaderReached is the loader's answer to an input root without CRDs:
	// a run that reports it has accepted its inputs.
	lockLoaderReached = "expected the five resource CRDs and InferenceReplica, got 0"
)

var (
	lockPresets    = []string{"/mutate-ome-io-v1beta1-servingruntime-preset", "/mutate-ome-io-v1beta1-clusterservingruntime-preset"}
	lockValidators = []string{"/validate-ome-io-v1beta1-inferenceservice", "/validate-ome-io-v1beta1-servingruntime", "/validate-ome-io-v1beta1-clusterservingruntime", "/validate-ome-io-v1beta1-basemodel", "/validate-ome-io-v1beta1-clusterbasemodel"}
)

// lockCRD is one CustomResourceDefinition document of the given group.
func lockCRD(i int, group string) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "apiextensions.k8s.io/v1", "kind": "CustomResourceDefinition",
		"metadata": map[string]any{"name": fmt.Sprintf("kind%d.%s", i, group)},
		"spec":     map[string]any{"group": group, "names": map[string]any{"kind": fmt.Sprintf("Kind%d", i)}},
	}}
}

// lockGroups is ome CRD groups of ome.io followed by the other groups given.
func lockGroups(ome int, other ...string) []string {
	out := make([]string, 0, ome+len(other))
	for i := 0; i < ome; i++ {
		out = append(out, "ome.io")
	}
	return append(out, other...)
}

func lockMutating(name string, paths ...string) *unstructured.Unstructured {
	config := admissionv1.MutatingWebhookConfiguration{TypeMeta: metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "MutatingWebhookConfiguration"}, ObjectMeta: metav1.ObjectMeta{Name: name}}
	for i := range paths {
		path, policy, none := paths[i], admissionv1.Fail, admissionv1.SideEffectClassNone
		config.Webhooks = append(config.Webhooks, admissionv1.MutatingWebhook{Name: fmt.Sprintf("%s-%d.ome.io", name, i), ClientConfig: admissionv1.WebhookClientConfig{Service: &admissionv1.ServiceReference{Name: "ome", Namespace: "ome", Path: &path}}, FailurePolicy: &policy, SideEffects: &none, AdmissionReviewVersions: []string{"v1"}})
	}
	obj, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(&config)
	return &unstructured.Unstructured{Object: obj}
}

func lockValidating(name string, paths ...string) *unstructured.Unstructured {
	config := admissionv1.ValidatingWebhookConfiguration{TypeMeta: metav1.TypeMeta{APIVersion: "admissionregistration.k8s.io/v1", Kind: "ValidatingWebhookConfiguration"}, ObjectMeta: metav1.ObjectMeta{Name: name}}
	for i := range paths {
		path := paths[i]
		config.Webhooks = append(config.Webhooks, admissionv1.ValidatingWebhook{Name: fmt.Sprintf("%s-%d.ome.io", name, i), ClientConfig: admissionv1.WebhookClientConfig{Service: &admissionv1.ServiceReference{Name: "ome", Namespace: "ome", Path: &path}}, AdmissionReviewVersions: []string{"v1"}})
	}
	obj, _ := runtime.DefaultUnstructuredConverter.ToUnstructured(&config)
	return &unstructured.Unstructured{Object: obj}
}

// lockCanonicalHooks is the webhook manifest the runner expects: one mutating
// configuration with both preset hooks, then one validating configuration per
// supported kind.
func lockCanonicalHooks() []*unstructured.Unstructured {
	hooks := []*unstructured.Unstructured{lockMutating("presets", lockPresets...)}
	for i, path := range lockValidators {
		hooks = append(hooks, lockValidating(fmt.Sprintf("v%d", i), path))
	}
	return hooks
}

// lockWith is base followed by extra, in a fresh slice.
func lockWith(base []*unstructured.Unstructured, extra ...*unstructured.Unstructured) []*unstructured.Unstructured {
	return append(append([]*unstructured.Unstructured{}, base...), extra...)
}

// lockRoot writes an input root with one CRD file per group and the webhook
// documents given, and loads it for the role.
func lockRoot(t *testing.T, role string, groups []string, hooks ...*unstructured.Unstructured) (*envtest.Environment, error) {
	t.Helper()
	root := t.TempDir()
	for i, group := range groups {
		writeTestObjects(t, filepath.Join(root, "config", "crd", "full", fmt.Sprintf("crd%d.yaml", i)), lockCRD(i, group))
	}
	writeTestObjects(t, filepath.Join(root, "config", "webhook", "manifests.yaml"), hooks...)
	return loadEnvironment(root, "", "127.0.0.1", time.Minute, role)
}

func TestLoadEnvironmentCountsTheOMEGroupOnly(t *testing.T) {
	canonical := lockCanonicalHooks()
	cases := []struct {
		name   string
		groups []string
		crds   int
		err    string
	}{
		{"five ome.io CRDs beside one of another group", lockGroups(5, "other.io"), 0, "expected the five resource CRDs and InferenceReplica, got 5"},
		{"exactly six ome.io CRDs", lockGroups(6), 6, ""},
		{"seven ome.io CRDs beside one of another group", lockGroups(7, "other.io"), 7, ""},
		{"an empty root", nil, 0, lockLoaderReached},
	}
	for _, c := range cases {
		env, err := lockRoot(t, "", c.groups, canonical...)
		if c.err != "" {
			if err == nil || err.Error() != c.err {
				t.Errorf("%s: %v, want %q", c.name, err, c.err)
			}
			continue
		}
		if err != nil || len(env.CRDs) != c.crds {
			t.Errorf("%s: %d CRDs, %v, want %d", c.name, len(env.CRDs), err, c.crds)
		}
	}
}

func TestLoadEnvironmentKeepsPresetsOnceAndCanonicalValidators(t *testing.T) {
	six, canonical := lockGroups(6), lockCanonicalHooks()
	env, err := lockRoot(t, "", six, canonical...)
	if err != nil || len(env.WebhookInstallOptions.MutatingWebhooks) != 1 || len(env.WebhookInstallOptions.MutatingWebhooks[0].Webhooks) != 2 || len(env.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("the canonical manifests: %v", err)
	}
	extra := lockWith(canonical,
		lockValidating("other", "/validate-other", "/validate-ome-io-v1beta1-inferencereplica", "/validate-ome-io-v1beta1-InferenceService"),
		lockMutating("pods", "/mutate-ome-io-v1beta1-pod"))
	env, err = lockRoot(t, "", six, extra...)
	if err != nil || len(env.WebhookInstallOptions.MutatingWebhooks) != 1 || len(env.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("configurations of other hooks are dropped, not counted: %v", err)
	}
	if env, err = lockRoot(t, "member", six, canonical...); err != nil || len(env.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("a member keeps five validators: %v", err)
	}
	cp, err := lockRoot(t, "control-plane", six, canonical...)
	if err != nil || len(cp.WebhookInstallOptions.ValidatingWebhooks) != 4 {
		t.Fatalf("a control plane keeps four validators: %v", err)
	}
	for _, config := range cp.WebhookInstallOptions.ValidatingWebhooks {
		for _, hook := range config.Webhooks {
			if *hook.ClientConfig.Service.Path == lockValidators[0] {
				t.Fatal("a control plane kept the InferenceService validator")
			}
		}
	}
	refusals := []struct {
		name  string
		hooks []*unstructured.Unstructured
		err   string
	}{
		{"a sixth canonical validator configuration", lockWith(canonical, lockValidating("again", lockValidators[0])), "expected 5 canonical webhook configurations, got 6"},
		{"a missing validator configuration", canonical[:5], "expected 5 canonical webhook configurations, got 4"},
		{"a preset mutator named twice", lockWith(canonical, lockMutating("presets-again", lockPresets[1])), "duplicate runtime preset webhook: " + lockPresets[1]},
		{"one preset mutator missing", lockWith([]*unstructured.Unstructured{lockMutating("presets", lockPresets[0])}, canonical[1:]...), "missing runtime preset webhook: " + lockPresets[1]},
	}
	for _, c := range refusals {
		if _, err := lockRoot(t, "", six, c.hooks...); err == nil || err.Error() != c.err {
			t.Errorf("%s: %v, want %q", c.name, err, c.err)
		}
	}
}

// lockInputs writes a plan and an images file under dir and returns the
// complete flag set that reaches the loader.
func lockInputs(t *testing.T, dir, revision, namespace, image string) map[string]string {
	t.Helper()
	writeTestObjects(t, filepath.Join(dir, "proposed.yaml"))
	plan := fmt.Sprintf(`{"omeRevision":%q,"managerNamespace":%q,"cluster":"a","managerRole":""}`, revision, namespace)
	if err := os.WriteFile(filepath.Join(dir, "plan.json"), []byte(plan), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "images.json"), []byte(fmt.Sprintf(`{"a":%q}`, image)), 0o600); err != nil {
		t.Fatal(err)
	}
	return map[string]string{
		"input-directory": dir, "images": filepath.Join(dir, "images.json"), "assets": "/assets", "report": filepath.Join(dir, "report.json"),
		"manager-command": "/bin/manager", "identity-name": "lock", "loopback-host": "127.0.0.1", "timeout": "1m", "identity-ttl": "2m",
		"manager-metrics-address": ":8080", "manager-health-address": ":8081", "proxy-header-timeout": "1s", "readiness-poll-interval": "1s",
	}
}

// lockRun runs the command with the flags given, on a flag set of its own.
func lockRun(t *testing.T, flags map[string]string) error {
	t.Helper()
	names := make([]string, 0, len(flags))
	for name := range flags {
		names = append(names, name)
	}
	sort.Strings(names)
	args := []string{"admission-runner"}
	for _, name := range names {
		args = append(args, "-"+name+"="+flags[name])
	}
	savedArgs, savedFlags := os.Args, flag.CommandLine
	defer func() { os.Args, flag.CommandLine = savedArgs, savedFlags }()
	os.Args, flag.CommandLine = args, flag.NewFlagSet(args[0], flag.ContinueOnError)
	return run()
}

func TestRunRefusesIncompleteInputs(t *testing.T) {
	complete := func() map[string]string { return lockInputs(t, t.TempDir(), lockRevision, "ome", lockImage) }
	if err := lockRun(t, complete()); err == nil || err.Error() != lockLoaderReached {
		t.Fatalf("a complete set of inputs did not reach the loader: %v", err)
	}
	edits := map[string]func(f map[string]string){
		"assets": func(f map[string]string) { f["assets"] = "" }, "report": func(f map[string]string) { f["report"] = "" },
		"manager command": func(f map[string]string) { f["manager-command"] = "" }, "identity name": func(f map[string]string) { f["identity-name"] = "" },
		"metrics address": func(f map[string]string) { f["manager-metrics-address"] = "" }, "health address": func(f map[string]string) { f["manager-health-address"] = "" },
		"readiness interval": func(f map[string]string) { f["readiness-poll-interval"] = "0" }, "header timeout": func(f map[string]string) { f["proxy-header-timeout"] = "0" },
		"timeout":                                func(f map[string]string) { f["timeout"] = "0" },
		"identity lifetime equal to the timeout": func(f map[string]string) { f["identity-ttl"] = f["timeout"] },
		"identity lifetime below the timeout":    func(f map[string]string) { f["identity-ttl"] = "30s" },
		"IPv6 loopback host":                     func(f map[string]string) { f["loopback-host"] = "::1" },
		"non-loopback host":                      func(f map[string]string) { f["loopback-host"] = "10.0.0.1" },
		"host name":                              func(f map[string]string) { f["loopback-host"] = "localhost" },
		"empty host":                             func(f map[string]string) { f["loopback-host"] = "" },
	}
	for name, edit := range edits {
		f := complete()
		edit(f)
		if err := lockRun(t, f); err == nil || !strings.HasPrefix(err.Error(), lockRefusal) {
			t.Errorf("%s: %v, want the refusal", name, err)
		}
	}
	for name, in := range map[string][3]string{
		"empty namespace":          {lockRevision, "", lockImage},
		"image without a digest":   {lockRevision, "ome", "repo/ome:v1"},
		"image with a short hash":  {lockRevision, "ome", "repo/ome@sha256:abc"},
		"no image for the cluster": {lockRevision, "ome", ""},
		"short revision":           {"abc", "ome", lockImage},
		"revision not hex":         {"g123456789", "ome", lockImage},
		"upper-case revision":      {strings.ToUpper(lockRevision), "ome", lockImage},
	} {
		if err := lockRun(t, lockInputs(t, t.TempDir(), in[0], in[1], in[2])); err == nil || !strings.HasPrefix(err.Error(), lockRefusal) {
			t.Errorf("%s: %v, want the refusal", name, err)
		}
	}
	f := complete()
	f["loopback-host"] = "127.0.0.2"
	if err := lockRun(t, f); err == nil || err.Error() != lockLoaderReached {
		t.Errorf("a second IPv4 loopback address: %v, want the loader reached", err)
	}
	if err := lockRun(t, lockInputs(t, t.TempDir(), lockRevision[:8], "ome", lockImage)); err == nil || err.Error() != lockLoaderReached {
		t.Errorf("an eight-character revision: %v, want the loader reached", err)
	}
	f = complete()
	f["require-embedded-revision"] = "true"
	if err := lockRun(t, f); err == nil || err.Error() != "runner has no embedded release revision" {
		t.Errorf("a test binary asked for a release revision: %v", err)
	}
	f = complete()
	f["input-directory"] = ""
	if err := lockRun(t, f); err == nil || !strings.Contains(err.Error(), "plan.json") {
		t.Errorf("an empty input directory: %v, want the plan named", err)
	}
	f = complete()
	f["images"] = filepath.Join(t.TempDir(), "absent.json")
	if err := lockRun(t, f); err == nil || !strings.Contains(err.Error(), "absent.json") {
		t.Errorf("an absent images file: %v, want the file named", err)
	}
	f = complete()
	if err := os.WriteFile(f["images"], []byte("{bad"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := lockRun(t, f); err == nil || strings.HasPrefix(err.Error(), lockRefusal) || err.Error() == lockLoaderReached {
		t.Errorf("a malformed images file: %v, want a decoding error", err)
	}
}

func TestRunReportsAManagerThatExitsBeforeItListens(t *testing.T) {
	workspace := t.TempDir()
	t.Setenv("TMPDIR", workspace)
	dir := t.TempDir()
	falseCommand, err := exec.LookPath("false")
	if err != nil {
		t.Fatal(err)
	}
	flags := lockInputs(t, dir, lockRevision, "ome", lockImage)
	if err := os.Symlink(filepath.Join(testRepository(t), "config"), filepath.Join(dir, "config")); err != nil {
		t.Fatal(err)
	}
	writeTestObjects(t, filepath.Join(dir, "configmap.yaml"), &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "v1", "kind": "ConfigMap", "metadata": map[string]any{"name": "lock"}}})
	flags["assets"], flags["manager-command"], flags["timeout"], flags["identity-ttl"] = os.Getenv("KUBEBUILDER_ASSETS"), falseCommand, "3m", "10m"
	err = lockRun(t, flags)
	if err == nil || !strings.HasPrefix(err.Error(), "prebuilt manager exited: ") || !strings.HasSuffix(err.Error(), "; see manager.log") {
		t.Fatalf("a manager that exited before it listened: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "manager.log")); err != nil {
		t.Fatalf("manager.log was not written beside the report: %v", err)
	}
	directories, err := filepath.Glob(filepath.Join(workspace, "prebuilt-admission-manager-*"))
	if err != nil || len(directories) != 0 {
		t.Fatalf("manager exit left workspace directories %v (read error %v)", directories, err)
	}
	keys, err := filepath.Glob(filepath.Join(workspace, "*", "tls.key"))
	require.NoError(t, err)
	require.Empty(t, keys, "webhook keys left after the manager exited")
}

// TestRunAcceptsOnlyRequiredKindsItProbes holds the first rule of run: every
// required kind must be one the runner probes, and supported requirements
// reach the loader.
func TestRunAcceptsOnlyRequiredKindsItProbes(t *testing.T) {
	originalCommit := version.GitCommit
	t.Cleanup(func() { version.GitCommit = originalCommit })
	version.GitCommit = ""
	failures := map[string]string{"require-kinds": "Pod,Other", "require-embedded-revision": "true"}
	if err := lockRun(t, failures); err == nil || err.Error() != `runner does not probe required kind "Pod"` {
		t.Fatalf("invalid kind and missing revision returned %v", err)
	}

	supported := lockInputs(t, t.TempDir(), lockRevision, "ome", lockImage)
	supported["require-kinds"] = "InferenceService,RolloutPolicy,AcceleratorQuota"
	if err := lockRun(t, supported); err == nil || err.Error() != lockLoaderReached {
		t.Fatalf("supported required kinds did not reach the loader: %v", err)
	}
	for name, in := range map[string][2]string{
		"an unknown kind":  {"Pod", `runner does not probe required kind "Pod"`},
		"a trailing comma": {"InferenceService,", `runner does not probe required kind ""`},
		"only a comma":     {",", `runner does not probe required kind ""`},
	} {
		f := lockInputs(t, t.TempDir(), lockRevision, "ome", lockImage)
		f["require-kinds"] = in[0]
		if err := lockRun(t, f); err == nil || err.Error() != in[1] {
			t.Errorf("%s: %v, want %q", name, err, in[1])
		}
	}
}

// TestRunReadsTheSelectedPlan holds the plan rules of run: a plan it cannot
// decode fails the run, and a plan without a cluster or with an unknown role
// is refused before anything starts.
func TestRunReadsTheSelectedPlan(t *testing.T) {
	good := func() (map[string]string, string) {
		dir := t.TempDir()
		return lockInputs(t, dir, lockRevision, "ome", lockImage), filepath.Join(dir, "plan.json")
	}
	for name, plan := range map[string]string{
		"malformed JSON": `{bad`,
		"a JSON array":   `[]`,
	} {
		f, path := good()
		if err := os.WriteFile(path, []byte(plan), 0o600); err != nil {
			t.Fatal(err)
		}
		want := json.Unmarshal([]byte(plan), &clusterPlan{})
		t.Run(name, func(t *testing.T) {
			checkRunnerReadError(t, lockRun(t, f), want)
		})
	}
	for name, plan := range map[string]string{
		"an empty cluster": `{"omeRevision":"` + lockRevision + `","managerNamespace":"ome","cluster":"","managerRole":""}`,
		"an unknown role":  `{"omeRevision":"` + lockRevision + `","managerNamespace":"ome","cluster":"a","managerRole":"worker"}`,
	} {
		f, path := good()
		if err := os.WriteFile(path, []byte(plan), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := lockRun(t, f); err == nil || err.Error() != "invalid cluster plan" {
			t.Errorf("%s: %v, want the invalid plan refused", name, err)
		}
	}
}

// TestRunAcceptsAReleaseRevisionWhenRequired holds the revision rule of run:
// with the requirement set, only a runner that carries a full revision runs.
func TestRunAcceptsAReleaseRevisionWhenRequired(t *testing.T) {
	previous := version.GitCommit
	defer func() { version.GitCommit = previous }()
	version.GitCommit = lockRevision
	required := lockInputs(t, t.TempDir(), lockRevision, "ome", lockImage)
	required["require-embedded-revision"] = "true"
	if err := lockRun(t, required); err == nil || err.Error() != lockLoaderReached {
		t.Fatalf("a runner with a full revision did not reach the loader: %v", err)
	}
	version.GitCommit = lockRevision[:8]
	short := lockInputs(t, t.TempDir(), lockRevision, "ome", lockImage)
	short["require-embedded-revision"] = "true"
	if err := lockRun(t, short); err == nil || err.Error() != "runner has no embedded release revision" {
		t.Fatalf("a short embedded revision was accepted: %v", err)
	}
}

// TestRunChecksSelectedCoverageAfterTheLoader holds the coverage rule of run:
// once the environment loads, a probed kind without its selected webhook
// fails the run, and a missing proposed file names itself.
func TestRunChecksSelectedCoverageAfterTheLoader(t *testing.T) {
	real := t.TempDir()
	flags := lockInputs(t, real, lockRevision, "ome", lockImage)
	if err := os.Symlink(filepath.Join(testRepository(t), "config"), filepath.Join(real, "config")); err != nil {
		t.Fatal(err)
	}
	quota := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "ome.io/v1beta1", "kind": "AcceleratorQuota",
		"metadata": map[string]any{"name": "group-a"}, "spec": map[string]any{}}}
	writeTestObjects(t, filepath.Join(real, "proposed.yaml"), quota)
	if err := lockRun(t, flags); err == nil || err.Error() != "expected one selected quota-manager webhook, got 0" {
		t.Fatalf("a probed quota without its webhook: %v", err)
	}
	if err := os.Remove(filepath.Join(real, "proposed.yaml")); err != nil {
		t.Fatal(err)
	}
	_, want := os.ReadFile(filepath.Join(real, "proposed.yaml"))
	checkRunnerReadError(t, lockRun(t, flags), want)
}

// TestLoadEnvironmentIgnoresDocumentsItDoesNotServe holds the drop rules of
// the webhook loader: documents of other kinds, hooks without a service path
// and validators of kinds the runner never validates are dropped, not counted.
func TestLoadEnvironmentIgnoresDocumentsItDoesNotServe(t *testing.T) {
	six, canonical := lockGroups(6), lockCanonicalHooks()
	other := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap",
		"metadata": map[string]any{"name": "other", "namespace": "ome"}}}
	validatorWithoutService := lockValidating("by-url", lockValidators[0])
	hooks, _, err := unstructured.NestedSlice(validatorWithoutService.Object, "webhooks")
	if err != nil {
		t.Fatal(err)
	}
	hook := hooks[0].(map[string]any)
	clientConfig := hook["clientConfig"].(map[string]any)
	delete(clientConfig, "service")
	clientConfig["url"] = "https://ome-webhook.ome:443" + lockValidators[0]
	if err := unstructured.SetNestedSlice(validatorWithoutService.Object, hooks, "webhooks"); err != nil {
		t.Fatal(err)
	}
	extra := lockWith(canonical, other, validatorWithoutService, lockValidating("workload", "/validate-ome-io-v1beta1-workloadcluster"))
	environment, err := lockRoot(t, "", six, extra...)
	if err != nil {
		t.Fatalf("dropped documents failed the load: %v", err)
	}
	if len(environment.WebhookInstallOptions.MutatingWebhooks) != 1 || len(environment.WebhookInstallOptions.ValidatingWebhooks) != 5 {
		t.Fatalf("dropped documents were kept or counted: %d mutating, %d validating",
			len(environment.WebhookInstallOptions.MutatingWebhooks), len(environment.WebhookInstallOptions.ValidatingWebhooks))
	}
}

func TestLoadEnvironmentKeepsMutatorsInManifestOrder(t *testing.T) {
	configurations := lockWith([]*unstructured.Unstructured{
		lockMutating("second-name", lockPresets[1]),
		lockMutating("first-name", lockPresets[0]),
	}, lockCanonicalHooks()[1:]...)
	environment, err := lockRoot(t, "", lockGroups(6), configurations...)
	if err != nil {
		t.Fatal(err)
	}
	mutators := environment.WebhookInstallOptions.MutatingWebhooks
	if len(mutators) != 2 {
		t.Fatalf("loaded %d mutators, want 2", len(mutators))
	}
	if mutators[0].Name != "second-name" || mutators[1].Name != "first-name" {
		t.Fatalf("loaded %q then %q, want the manifest order", mutators[0].Name, mutators[1].Name)
	}
}

// TestLoadEnvironmentCountsOneConfigurationOnce holds the counting rule of the
// webhook loader: five canonical hooks in four configurations are one short,
// however they are grouped.
func TestLoadEnvironmentCountsOneConfigurationOnce(t *testing.T) {
	merged := lockValidating("merged", lockValidators[0], lockValidators[1])
	hooks := lockWith([]*unstructured.Unstructured{lockMutating("presets", lockPresets...), merged}, lockCanonicalHooks()[3:]...)
	_, err := lockRoot(t, "", lockGroups(6), hooks...)
	if err == nil || err.Error() != "expected 5 canonical webhook configurations, got 4" {
		t.Fatalf("five hooks in four configurations: %v", err)
	}
}

func TestLoadEnvironmentKeepsPolicyAndQuotaValidatorsWithoutCountingThem(t *testing.T) {
	schemaGroups, canonical := lockGroups(6), lockCanonicalHooks()
	policyAndQuota := []*unstructured.Unstructured{
		lockValidating("policy", "/validate-ome-io-v1beta1-rolloutpolicy"),
		lockValidating("quota", quotaValidatorPath),
	}
	complete := lockWith(canonical, policyAndQuota...)
	environment, err := lockRoot(t, "", schemaGroups, complete...)
	if err != nil {
		t.Fatal(err)
	}
	if count := len(environment.WebhookInstallOptions.ValidatingWebhooks); count != 7 {
		t.Fatalf("loaded %d validators, want seven", count)
	}
	missingOne := lockWith(canonical[:len(canonical)-1], policyAndQuota...)
	if _, err := lockRoot(t, "", schemaGroups, missingOne...); err == nil || err.Error() != "expected 5 canonical webhook configurations, got 4" {
		t.Fatalf("four common validators plus the policy and quota validators returned %v", err)
	}
}

// TestLoadEnvironmentReportsManifestsItCannotRead holds the loader's answer to
// a missing or malformed webhook manifest: the read error, unchanged.
func TestLoadEnvironmentReportsManifestsItCannotRead(t *testing.T) {
	root := t.TempDir()
	for i := 0; i < 6; i++ {
		writeTestObjects(t, filepath.Join(root, "config", "crd", "full", fmt.Sprintf("crd%d.yaml", i)), lockCRD(i, "ome.io"))
	}
	manifest := filepath.Join(root, "config", "webhook", "manifests.yaml")
	_, want := os.ReadFile(manifest)
	_, got := loadEnvironment(root, "", "127.0.0.1", time.Minute, "")
	checkRunnerReadError(t, got, want)
	if err := os.MkdirAll(filepath.Join(root, "config", "webhook"), 0o700); err != nil {
		t.Fatal(err)
	}
	const malformed = "{bad yaml: ["
	if err := os.WriteFile(manifest, []byte(malformed), 0o600); err != nil {
		t.Fatal(err)
	}
	want = utilyaml.NewYAMLOrJSONDecoder(strings.NewReader(malformed), len(malformed)).Decode(&unstructured.Unstructured{})
	_, got = loadEnvironment(root, "", "127.0.0.1", time.Minute, "")
	checkRunnerReadError(t, got, want)
}

// The test binary can stand in for the manager's webhook listener.
// A schema-only probe reaches the report without calling a webhook handler.
func TestMain(tests *testing.M) {
	if err := testetcd.SetEnvironment(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	if slices.Contains(os.Args[1:], "--webhook-only") {
		if err := serveTestManager(os.Args[1:]); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}
	os.Exit(tests.Run())
}

func serveTestManager(arguments []string) error {
	var port, directory string
	for _, argument := range arguments {
		if value, found := strings.CutPrefix(argument, "--webhook-port="); found {
			port = value
		}
		if value, found := strings.CutPrefix(argument, "--webhook-cert-dir="); found {
			directory = value
		}
	}
	fmt.Println(os.Getenv("POD_NAMESPACE"))
	server := &http.Server{Addr: net.JoinHostPort("127.0.0.1", port), ReadHeaderTimeout: time.Second}
	return server.ListenAndServeTLS(filepath.Join(directory, "tls.crt"), filepath.Join(directory, "tls.key"))
}

func TestRunReportsTheSelectedClusterAndImage(t *testing.T) {
	originalCommit := version.GitCommit
	t.Cleanup(func() { version.GitCommit = originalCommit })
	version.GitCommit = lockRevision
	directory := t.TempDir()
	const namespace = "probe-namespace"
	flags := lockInputs(t, directory, lockRevision, namespace, lockImage)
	otherImage := "repo/ome@sha256:" + strings.Repeat("f", 64)
	images := fmt.Sprintf(`{"a":%q,"other":%q}`, lockImage, otherImage)
	if err := os.WriteFile(flags["images"], []byte(images), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(testRepository(t), "config"), filepath.Join(directory, "config")); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"baseline.yaml", "catalog.yaml", "configmap.yaml"} {
		writeTestObjects(t, filepath.Join(directory, name))
	}
	writeTestObjects(t, filepath.Join(directory, "proposed.yaml"), splitRegistrations(t)[0])
	manager, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	flags["manager-command"] = manager
	flags["assets"] = os.Getenv("KUBEBUILDER_ASSETS")
	flags["identity-ttl"] = "10m"
	if err := lockRun(t, flags); err != nil {
		t.Fatal(err)
	}
	checkSelectedReport(t, flags["report"], namespace)
}

func checkSelectedReport(t *testing.T, path, namespace string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var selected report
	if err := json.Unmarshal(data, &selected); err != nil {
		t.Fatal(err)
	}
	if selected.ManagerImage != lockImage || selected.OMERevision != lockRevision {
		t.Fatalf("report names image %q and revision %q", selected.ManagerImage, selected.OMERevision)
	}
	if len(selected.Results) != 1 || selected.Results[0].Case != "a" || !selected.Results[0].Passed {
		t.Fatalf("expected one passed probe for cluster a, got %+v", selected.Results)
	}
	log, err := os.ReadFile(filepath.Join(filepath.Dir(path), "manager.log"))
	if err != nil || !slices.Contains(strings.Split(string(log), "\n"), namespace) {
		t.Fatalf("manager namespace %q, want %q (read error %v)", log, namespace, err)
	}
}

// TestLoadEnvironmentReportsAMalformedWebhookConfiguration holds the loader's
// answer to a webhook entry it cannot decode: the decoding error.
func TestLoadEnvironmentReportsAMalformedWebhookConfiguration(t *testing.T) {
	bad := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "admissionregistration.k8s.io/v1", "kind": "ValidatingWebhookConfiguration",
		"metadata": map[string]any{"name": "bad"}, "webhooks": "not-a-list"}}
	_, err := lockRoot(t, "", lockGroups(6), lockWith(lockCanonicalHooks(), bad)...)
	want := runtime.DefaultUnstructuredConverter.FromUnstructured(bad.Object, &admissionv1.ValidatingWebhookConfiguration{})
	checkRunnerReadError(t, err, want)
}
