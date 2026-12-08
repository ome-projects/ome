package inferenceservice_admission

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	ctrl "sigs.k8s.io/controller-runtime"

	"sigs.k8s.io/ome/tests/integration/components"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// TestManualInferenceServiceAdmission keeps an isolated envtest API server and
// the real InferenceService webhook alive for interactive kubectl requests.
// It is opt-in: normal integration runs skip it without starting a cluster.
func TestManualInferenceServiceAdmission(t *testing.T) {
	if os.Getenv("OME_MANUAL_ADMISSION") != "1" {
		t.Skip("set OME_MANUAL_ADMISSION=1 to run the interactive webhook session")
	}

	gomega.RegisterTestingT(t)
	framework.SetupTestLogger()
	s, err := framework.NewSuite(&framework.Framework{
		WebhookPath: "tests/integration/singlecluster/webhook/inferenceservice_admission/testdata",
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(s.Ctx)
	defer func() {
		cancel()
		if err := s.Fwk.StopManager(context.Background()); err != nil {
			t.Errorf("stop webhook manager: %v", err)
		}
		if err := s.Fwk.Teardown(); err != nil {
			t.Errorf("stop test API server: %v", err)
		}
	}()
	if err := util.SeedDefaultConfigMaps(ctx, s.Client); err != nil {
		t.Fatal(err)
	}
	if err := s.Fwk.StartManager(ctx, s.Cfg, func(_ context.Context, mgr ctrl.Manager) error {
		return components.SetupInferenceServiceWebhook(mgr)
	}); err != nil {
		t.Fatal(err)
	}
	const namespace = "ome-manual-admission"
	if err := s.Client.Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: namespace},
	}); err != nil {
		t.Fatal(err)
	}

	config := clientcmdapi.NewConfig()
	config.Clusters["ome-manual-admission"] = &clientcmdapi.Cluster{
		Server:                   s.Cfg.Host,
		CertificateAuthorityData: s.Cfg.CAData,
	}
	config.AuthInfos["ome-manual-admission"] = &clientcmdapi.AuthInfo{
		ClientCertificateData: s.Cfg.CertData,
		ClientKeyData:         s.Cfg.KeyData,
	}
	config.Contexts["ome-manual-admission"] = &clientcmdapi.Context{
		Cluster: "ome-manual-admission", AuthInfo: "ome-manual-admission",
	}
	config.CurrentContext = "ome-manual-admission"
	raw, err := clientcmd.Write(*config)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	path := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	t.Logf("Manual API + webhook ready. In another terminal: export KUBECONFIG=%s", path)
	t.Logf("When finished, stop this session with: kubectl -n %s create configmap finish --from-literal=done=true", namespace)

	poll := time.NewTicker(time.Second)
	defer poll.Stop()
	deadline := time.NewTimer(20 * time.Minute)
	defer deadline.Stop()
	for {
		select {
		case <-poll.C:
			err := s.Client.Get(ctx, types.NamespacedName{Namespace: namespace, Name: "finish"}, &corev1.ConfigMap{})
			if err == nil {
				return
			} else if !apierrors.IsNotFound(err) {
				t.Fatalf("check finish ConfigMap: %v", err)
			}
		case <-deadline.C:
			t.Fatal("manual session timed out after 20 minutes")
		}
	}
}
