package main

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

// TestMain runs Alfred when the test binary is started with "alfred" as its
// first argument, so a test can start Alfred as a process of its own.
func TestMain(m *testing.M) {
	if len(os.Args) > 1 && os.Args[1] == "alfred" {
		// The test holds the write end of stdin until it stops this process.
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			os.Exit(1)
		}()
		os.Args = os.Args[1:]
		main()
		return
	}
	os.Exit(m.Run())
}

// freeAddress returns a loopback address nothing listens on.
func freeAddress(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// startAlfred starts this test binary as Alfred with args, reading the API
// server from kubeconfig, and stops it when the test ends.
func startAlfred(t *testing.T, kubeconfig string, args ...string) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(executable, append([]string{"alfred"}, args...)...)
	cmd.Env = append(os.Environ(), "KUBECONFIG="+kubeconfig)
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = stdin.Close()
		_ = cmd.Wait()
		if t.Failed() {
			t.Logf("Alfred's output:\n%s", output.String())
		}
	})
}

// TestStartupWithoutAConfigThenWithOne starts Alfred as a process of its own
// against a local API server. Without a configuration it is alive and not
// ready, counts the missing ConfigMap, leaves the vacant leader Lease alone
// and decides nothing. Once its ConfigMap holds a valid document, it becomes
// ready, takes the Lease and decides.
func TestStartupWithoutAConfigThenWithOne(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to start Alfred against a local API server")
	}
	env := &envtest.Environment{
		BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{filepath.Join("..", "..", "config", "crd", "full")},
		ErrorIfCRDPathMissing: true,
	}
	cfg, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	user, err := env.AddUser(envtest.User{Name: "alfred", Groups: []string{"system:masters"}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	kubeconfig, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	kubeconfigPath := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfigPath, kubeconfig, 0o600); err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	admin, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	for _, obj := range []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "ome"}},
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ome", Name: "alfred-recommendations"}},
	} {
		if err := admin.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}

	probes, metricsAddress := freeAddress(t), freeAddress(t)
	startAlfred(t, kubeconfigPath, "--namespace=ome",
		"--health-probe-bind-address="+probes, "--metrics-bind-address="+metricsAddress)

	httpClient := &http.Client{Timeout: 5 * time.Second}
	get := func(url string) (int, string) {
		resp, err := httpClient.Get(url)
		if err != nil {
			return 0, ""
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(body)
	}
	status := func(endpoint string) int {
		code, _ := get("http://" + probes + endpoint)
		return code
	}
	exports := func(sample string) bool {
		_, body := get("http://" + metricsAddress + "/metrics")
		return strings.Contains(body, sample+"\n")
	}
	leaseHolder := func() string {
		t.Helper()
		var lease coordinationv1.Lease
		err := admin.Get(ctx, client.ObjectKey{Namespace: "ome", Name: leaderElectionID}, &lease)
		if apierrors.IsNotFound(err) {
			return ""
		}
		if err != nil {
			t.Fatal(err)
		}
		if lease.Spec.HolderIdentity == nil {
			return ""
		}
		return *lease.Spec.HolderIdentity
	}
	decided := func() bool {
		t.Helper()
		var record corev1.ConfigMap
		if err := admin.Get(ctx, client.ObjectKey{Namespace: "ome", Name: "alfred-recommendations"}, &record); err != nil {
			t.Fatal(err)
		}
		return record.Data["last-cycle.json"] != ""
	}
	eventually := func(what string, ok func() bool) {
		t.Helper()
		for deadline := time.Now().Add(time.Minute); !ok(); time.Sleep(100 * time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("timed out waiting for %s", what)
			}
		}
	}

	eventually("the missing ConfigMap to be counted", func() bool {
		return exports(`alfred_policy_reload_total{outcome="failure"} 1`)
	})
	// A replica that contended would have taken the vacant Lease by now.
	time.Sleep(2 * retryPeriod)
	if got := status("/healthz"); got != http.StatusOK {
		t.Errorf("healthz = %d", got)
	}
	if got := status("/readyz"); got != http.StatusInternalServerError {
		t.Errorf("readyz = %d", got)
	}
	if !exports("alfred_config_loaded 0") {
		t.Error("missing zero gauge")
	}
	if got := leaseHolder(); got != "" {
		t.Errorf("Lease holder = %q", got)
	}
	if decided() {
		t.Error("unexpected decision")
	}

	if err := admin.Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ome", Name: "alfred-config"},
		Data:       map[string]string{"config.yaml": "schemaVersion: 1\n"},
	}); err != nil {
		t.Fatal(err)
	}
	eventually("readiness", func() bool { return status("/readyz") == http.StatusOK })
	eventually("the Lease to be taken", func() bool { return leaseHolder() != "" })
	eventually("the first decision pass", decided)
	if !exports("alfred_config_loaded 1") {
		t.Fatal("alfred_config_loaded is not 1 with an accepted document")
	}
}
