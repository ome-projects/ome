// Package workloadcluster implements the WorkloadCluster registry
// controller: it resolves each cluster's kubeconfig, connects, and reports a
// Ready (reachable) condition. Capacity is never read here.
package workloadcluster

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	kubeconfig "k8s.io/client-go/tools/clientcmd/api"
)

// ExecCredentialPolicy controls whether a kubeconfig may use an exec credential
// plugin to authenticate to a workload cluster, and which commands are allowed.
// The zero value denies exec (the safe default).
type ExecCredentialPolicy struct {
	// Allowed turns exec credential plugins on. Default false.
	Allowed bool
	// AllowedCommands is the set of permitted plugin commands, matched exactly
	// against the command the kubeconfig names. List a bare command (e.g. "aws",
	// "gke-gcloud-auth-plugin", "kubelogin") to permit PATH resolution, or an
	// absolute path to pin one binary; a bare entry does NOT permit a path that
	// merely ends in that name. Empty => none allowed.
	AllowedCommands []string
}

func (p ExecCredentialPolicy) commandAllowed(cmd string) bool {
	if cmd == "" {
		return false
	}
	// A command carrying a path separator is only ever authorized by an entry
	// that is that exact absolute path: a bare entry must never let an
	// attacker-controlled path through because its basename matches, and a
	// relative path resolves against an unknown working directory.
	if strings.ContainsAny(cmd, `/\`) && !filepath.IsAbs(cmd) {
		return false
	}
	for _, a := range p.AllowedCommands {
		if a == cmd {
			return true
		}
	}
	return false
}

// RESTConfigFromKubeConfig parses raw kubeconfig bytes into a *rest.Config and
// rejects credential shapes that are unsafe to run from the control plane — a
// stored kubeconfig is a cross-cluster blast radius.
// It validates twice, mirroring Kueue's validateKubeconfig: once over the raw
// kubeconfig (every cluster/user, before flattening) and once over the
// flattened rest.Config.
func RESTConfigFromKubeConfig(raw []byte, exec ExecCredentialPolicy) (*rest.Config, error) {
	if err := validateKubeConfigBytes(raw, exec); err != nil {
		return nil, err
	}
	cfg, err := clientcmd.RESTConfigFromKubeConfig(raw)
	if err != nil {
		return nil, fmt.Errorf("parse kubeconfig: %w", err)
	}
	if err := validateRESTConfig(cfg, exec); err != nil {
		return nil, err
	}
	return cfg, nil
}

// validateKubeConfigBytes checks every user before checking any cluster, including entries outside the current context.
func validateKubeConfigBytes(raw []byte, policy ExecCredentialPolicy) error {
	configuration, err := clientcmd.Load(raw)
	if err != nil {
		return fmt.Errorf("parse kubeconfig: %w", err)
	}
	for name, authInfo := range configuration.AuthInfos {
		if err := validateUserEntry(name, authInfo, policy); err != nil {
			return err
		}
	}
	for name, cluster := range configuration.Clusters {
		if err := validateClusterEntry(name, cluster); err != nil {
			return err
		}
	}
	return nil
}

// validateUserEntry rejects a kubeconfig user that authenticates with an
// exec plugin the policy denies, or with on-disk secrets: a token file or
// client certificate and key files.
func validateUserEntry(name string, user *kubeconfig.AuthInfo, policy ExecCredentialPolicy) error {
	if user.Exec != nil && !policy.Allowed {
		return fmt.Errorf("kubeconfig user %q uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)", name)
	}
	if user.TokenFile != "" {
		return fmt.Errorf("kubeconfig user %q references an on-disk token file, which is not allowed", name)
	}
	if user.ClientCertificate != "" || user.ClientKey != "" {
		return fmt.Errorf("kubeconfig user %q references on-disk client certificate/key files; use inline certificate and key data instead", name)
	}
	return nil
}

// validateClusterEntry rejects a kubeconfig cluster that skips TLS
// verification, reads its authority from a file, or names no server.
func validateClusterEntry(name string, cluster *kubeconfig.Cluster) error {
	if cluster.InsecureSkipTLSVerify {
		return fmt.Errorf("kubeconfig disables TLS verification for cluster %q, which is not allowed", name)
	}
	if cluster.CertificateAuthority != "" {
		return fmt.Errorf("kubeconfig cluster %q uses a certificate-authority file path; use certificate-authority-data instead", name)
	}
	if cluster.Server == "" {
		return fmt.Errorf("kubeconfig cluster %q has no server URL", name)
	}
	return nil
}

// validateRESTConfig checks the exec plugin before the remaining client settings.
func validateRESTConfig(configuration *rest.Config, policy ExecCredentialPolicy) error {
	if err := validateExecPlugin(configuration, policy); err != nil {
		return err
	}
	return validateClientSettings(configuration)
}

// validateExecPlugin rejects an exec credential plugin the policy denies,
// and a plugin command outside the allowed list. A configuration without a
// plugin is accepted.
func validateExecPlugin(configuration *rest.Config, policy ExecCredentialPolicy) error {
	if configuration.ExecProvider == nil {
		return nil
	}
	if !policy.Allowed {
		return errors.New("kubeconfig uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)")
	}
	if !policy.commandAllowed(configuration.ExecProvider.Command) {
		return fmt.Errorf("exec credential plugin command %q is not in the allowed list", configuration.ExecProvider.Command)
	}
	return nil
}

// validateClientSettings reports the first refusal and checks the server address last.
func validateClientSettings(configuration *rest.Config) error {
	switch {
	case configuration.AuthProvider != nil:
		return errors.New("kubeconfig uses an auth-provider plugin, which is not allowed")
	case configuration.BearerTokenFile != "":
		return errors.New("kubeconfig references an on-disk token file, which is not allowed")
	case configuration.Username != "" || configuration.Password != "":
		return errors.New("kubeconfig uses basic auth, which is not allowed")
	case configuration.TLSClientConfig.Insecure:
		return errors.New("kubeconfig disables TLS verification, which is not allowed")
	case configuration.TLSClientConfig.CAFile != "":
		return errors.New("kubeconfig uses a CA file path; use inline CA data instead")
	case configuration.TLSClientConfig.CertFile != "" || configuration.TLSClientConfig.KeyFile != "":
		return errors.New("kubeconfig uses client certificate/key file paths; use inline data instead")
	case !isValidHostname(configuration.Host):
		return errors.New("kubeconfig server endpoint is not a trusted host")
	}
	return nil
}

// isValidHostname reports whether server is an https endpoint whose host is a
// valid IP or DNS name — guards against malformed/untrusted endpoints. Mirrors
// Kueue's isValidHostname (url.Parse -> SplitHostPort -> ParseIP / DNS1123).
func isValidHostname(server string) bool {
	u, err := url.Parse(strings.ToLower(server))
	if err != nil {
		return false
	}
	// A workload-cluster API endpoint carries a cross-cluster bearer credential;
	// it MUST be reached over TLS. Reject plaintext (http) and scheme-less
	// endpoints so a credential is never sent in the clear.
	if u.Scheme != "https" {
		return false
	}
	host := u.Host
	if h, _, err := net.SplitHostPort(u.Host); err == nil {
		host = h
	}
	if host == "" {
		return false
	}
	if net.ParseIP(host) != nil {
		return true
	}
	return len(validation.IsDNS1123Subdomain(host)) == 0
}

// probeViaServerVersion is the default reachability probe: build a discovery
// client and fetch the remote /version. Cheap and needs no extra RBAC. It is
// assigned to Reconciler.Probe by SetupWithManager and overridden in tests.
//
// timeout bounds the request at the client level; a non-positive value leaves
// the request bounded only by ctx, matching the perCallTimeout convention.
func probeViaServerVersion(ctx context.Context, raw []byte, exec ExecCredentialPolicy, timeout time.Duration) error {
	cfg, err := RESTConfigFromKubeConfig(raw, exec)
	if err != nil {
		return err
	}
	if timeout > 0 {
		cfg.Timeout = timeout
	}
	dc, err := discovery.NewDiscoveryClientForConfig(cfg)
	if err != nil {
		return fmt.Errorf("build discovery client: %w", err)
	}
	// Go through the REST client rather than ServerVersion() so the probe
	// observes ctx cancellation instead of running to its own timeout.
	if err := dc.RESTClient().Get().AbsPath("/version").Do(ctx).Error(); err != nil {
		return fmt.Errorf("connect to cluster: %w", err)
	}
	return nil
}
