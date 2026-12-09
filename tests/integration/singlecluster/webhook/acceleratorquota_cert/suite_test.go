// Package acceleratorquota_cert hosts integration tests for ome-quota-manager's
// internal webhook certificate management.
//
// The claim under test is an installation claim — "the admission path works with
// no cert-manager in the cluster" — and it can only be checked against a real
// apiserver: the rotator generates a CA, stores it in a Secret, and injects the
// caBundle into a live ValidatingWebhookConfiguration. A fake client would let
// all three of those pass while the real thing served a cert the apiserver
// refused.
//
// Separate from the admission suites beside it, and it cannot be merged into
// one: those set Framework.WebhookPath, which has envtest generate its own
// serving cert and rewrite every installed webhook's caBundle. That is the exact
// job the rotator is here to do, so the two would overwrite each other. This
// suite therefore installs an inert webhook configuration of its own and asserts
// on the certificate, never on an admission decision.
package acceleratorquota_cert

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/onsi/ginkgo/v2"
	"github.com/onsi/gomega"
	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	quotacert "sigs.k8s.io/ome/pkg/quota/cert"
	"sigs.k8s.io/ome/tests/integration/framework"
	"sigs.k8s.io/ome/tests/integration/util"
)

// The names the chart derives from the release. Nothing in the binary defaults
// them, so the suite has to supply them exactly as a real install would.
const (
	certNamespace     = "default"
	secretName        = "ome-quota-manager-webhook-cert"
	serviceName       = "ome-quota-manager-webhook"
	webhookConfigName = "ome-quota-manager.ome.io"
	caName            = "ome-quota-manager-ca"
	caOrganization    = "ome"

	// What the chart renders before anything has been injected. The apiserver
	// requires a syntactically valid caBundle, so the field cannot simply be
	// left out.
	placeholderCABundle = "Cg=="
)

func TestQuotaCert(t *testing.T) {
	util.RunSuite(t, "Quota Webhook Certificate Integration Suite")
}

var (
	suiteCtx    context.Context
	suiteCancel context.CancelFunc
	suiteFwk    *framework.Framework
	k8sClient   client.Client

	// certDir stands in for the Deployment's read-only Secret mount. Nothing in
	// the process writes it; see startSecretProjection for what fills it.
	certDir string

	certOpts quotacert.Options

	// secretWrites is the transport Bootstrap ran through; the specs read the
	// Secret writes it recorded.
	secretWrites *heldSecretWatch
)

var _ = ginkgo.BeforeSuite(func() {
	framework.SetupTestLogger()

	// The write-conflict gate stays on, minus the three rejections the rotator
	// produces by construction; any other optimistic-lock rejection still fails
	// the suite. The rotator reads through its own informer cache and writes
	// live, and it refreshes from two paths: the webhook configuration from the
	// reconciler behind its watch, the serving Secret from its startup pass and
	// again from the reconciler behind the Secret watch. A reconcile that runs
	// before the cache holds the previous write sends an outdated
	// resourceVersion, loses the lock, logs it at error level, retries and
	// converges. Holding the caBundle injection until the certificate is on
	// disk does not stop the second Secret refresh: an informer that trails the
	// startup write longer than the certificate takes to reach disk makes the
	// reconciler write the same Secret again. No OME code writes that Secret.
	// Each exemption names one logger and one message; the Secret ones name no
	// kind because the rotator logs none there.
	s, err := framework.NewSuite(&framework.Framework{
		AllowedWriteConflicts: []framework.WriteConflictExemption{
			{
				Logger:  "cert-rotation",
				Message: "Error updating webhook with certificate",
				GVK: admissionregistrationv1.SchemeGroupVersion.
					WithKind("ValidatingWebhookConfiguration"),
			},
			{Logger: "cert-rotation", Message: "could not refresh CA and server certs"},
			{Logger: "cert-rotation", Message: "could not refresh server certs"},
		},
	})
	gomega.Expect(err).NotTo(gomega.HaveOccurred())

	suiteFwk = s.Fwk
	k8sClient = s.Client
	suiteCtx, suiteCancel = context.WithCancel(s.Ctx)

	certDir, err = os.MkdirTemp("", "quota-webhook-certs")
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	startSecretProjection()

	// The rotator only ever Updates the Secret, so the chart creating it empty
	// is load-bearing. Seeding it here is not test convenience — it is the
	// contract the chart satisfies.
	gomega.Expect(k8sClient.Create(suiteCtx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Namespace: certNamespace, Name: secretName},
	})).To(gomega.Succeed())

	// failurePolicy=Ignore and a resource nothing in this suite writes: the
	// object exists to be injected into, and a fail-closed rule pointed at a
	// Service with no endpoints would wedge every other write instead.
	gomega.Expect(k8sClient.Create(suiteCtx, &admissionregistrationv1.ValidatingWebhookConfiguration{
		ObjectMeta: metav1.ObjectMeta{Name: webhookConfigName},
		Webhooks: []admissionregistrationv1.ValidatingWebhook{{
			Name: "acceleratorquota.ome-quota-manager.validator",
			ClientConfig: admissionregistrationv1.WebhookClientConfig{
				CABundle: []byte(placeholderCABundle),
				Service: &admissionregistrationv1.ServiceReference{
					Namespace: certNamespace,
					Name:      serviceName,
					Path:      ptr.To("/validate-ome-io-v1beta1-acceleratorquota"),
				},
			},
			FailurePolicy:           ptr.To(admissionregistrationv1.Ignore),
			SideEffects:             ptr.To(admissionregistrationv1.SideEffectClassNone),
			AdmissionReviewVersions: []string{"v1"},
			Rules: []admissionregistrationv1.RuleWithOperations{{
				Operations: []admissionregistrationv1.OperationType{admissionregistrationv1.Create},
				Rule: admissionregistrationv1.Rule{
					APIGroups:   []string{"ome.io"},
					APIVersions: []string{"v1beta1"},
					Resources:   []string{"acceleratorquotas"},
				},
			}},
		}},
	})).To(gomega.Succeed())

	certOpts = quotacert.Options{
		Namespace:         certNamespace,
		SecretName:        secretName,
		ServiceName:       serviceName,
		WebhookConfigName: webhookConfigName,
		CertDir:           certDir,
		CAName:            caName,
		CAOrganization:    caOrganization,
	}

	// The binary's own order, and the reason the specs below assert without
	// Eventually: Bootstrap runs on a manager of its own and returns only once
	// the certificate is usable, so everything after this point — the real
	// manager, its controllers, its webhook server — starts against an admission
	// path that already works. No health probe address: the framework's manager
	// binds its own, and this pass is over before that one is built.
	//
	// Bootstrap talks through a transport that holds the Secret watch back
	// until the rotator's second refresh path has written, so every run walks
	// the lost lock the exemptions above name, not only a run on a slow host.
	secretWrites = newHeldSecretWatch(certNamespace, secretName)
	bootstrapCfg := rest.CopyConfig(s.Cfg)
	bootstrapCfg.Wrap(secretWrites.wrap)
	gomega.Expect(quotacert.Bootstrap(suiteCtx, bootstrapCfg, certOpts, "")).To(gomega.Succeed())

	mgrSetup := func(_ context.Context, mgr ctrl.Manager) error {
		return quotacert.Manage(mgr, certOpts)
	}
	gomega.Expect(suiteFwk.StartManager(suiteCtx, s.Cfg, mgrSetup)).To(gomega.Succeed())
})

// startSecretProjection stands in for the kubelet.
//
// The rotator never writes the cert directory — it writes the Secret, and in a
// real pod the kubelet re-projects that Secret into the mounted volume. envtest
// has no kubelet, so without this the certificate would sit in the API and never
// reach disk, and the readiness path under test would never complete. Modelling
// it explicitly is also what makes the chart's read-only Secret mount legible:
// this loop is the thing the volume replaces.
func startSecretProjection() {
	go func() {
		defer ginkgo.GinkgoRecover()
		ticker := time.NewTicker(200 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-suiteCtx.Done():
				return
			case <-ticker.C:
			}
			secret := &corev1.Secret{}
			if err := k8sClient.Get(suiteCtx,
				client.ObjectKey{Namespace: certNamespace, Name: secretName}, secret); err != nil {
				continue
			}
			for name, data := range secret.Data {
				if len(data) == 0 {
					continue
				}
				// Best effort, exactly like a sync loop: a failed write is
				// retried on the next tick rather than failing the suite from a
				// goroutine.
				_ = projectFile(name, data)
			}
		}
	}()
}

// projectFile publishes one Secret key into certDir atomically.
//
// A reader of the cert directory only ever sees a complete file. That is a
// property of the thing being modelled — the kubelet swaps a fully written
// volume into place — and the specs depend on it: they parse tls.crt while this
// loop is republishing it, and an in-place write would let a read land inside
// the truncate-then-write window and return a truncated certificate. The
// temporary file is created in certDir so the rename stays within one
// filesystem.
func projectFile(name string, data []byte) error {
	tmp, err := os.CreateTemp(certDir, name+".*")
	if err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	if err := os.Rename(tmp.Name(), filepath.Join(certDir, name)); err != nil {
		_ = os.Remove(tmp.Name())
		return err
	}
	return nil
}

var _ = ginkgo.AfterSuite(func() {
	if suiteCancel != nil {
		suiteCancel()
	}
	if suiteFwk != nil {
		_ = suiteFwk.StopManager(context.Background())
		_ = suiteFwk.Teardown()
	}
	if certDir != "" {
		_ = os.RemoveAll(certDir)
	}
})
