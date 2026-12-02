package workloadcluster

import (
	"errors"
	"fmt"
	"reflect"
	"testing"

	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

func TestValidateRESTConfig(t *testing.T) {
	cases := []struct {
		name    string
		cfg     *rest.Config
		exec    ExecCredentialPolicy
		wantErr bool
	}{
		{"clean", &rest.Config{Host: "https://h", BearerToken: "t", TLSClientConfig: rest.TLSClientConfig{CAData: []byte("ca")}}, ExecCredentialPolicy{}, false},
		{"clean ip host", &rest.Config{Host: "https://10.0.0.1:6443", BearerToken: "t"}, ExecCredentialPolicy{}, false},
		{"exec provider denied", &rest.Config{ExecProvider: &clientcmdapi.ExecConfig{Command: "aws"}}, ExecCredentialPolicy{}, true},
		{"bearer token file", &rest.Config{BearerTokenFile: "/var/run/token"}, ExecCredentialPolicy{}, true},
		{"insecure TLS", &rest.Config{TLSClientConfig: rest.TLSClientConfig{Insecure: true}}, ExecCredentialPolicy{}, true},
		{"basic auth", &rest.Config{Host: "https://h", Username: "u", Password: "p"}, ExecCredentialPolicy{}, true},
		{"ca file path", &rest.Config{Host: "https://h", TLSClientConfig: rest.TLSClientConfig{CAFile: "/etc/ca.crt"}}, ExecCredentialPolicy{}, true},
		{"client certificate file path", &rest.Config{Host: "https://h", TLSClientConfig: rest.TLSClientConfig{CertFile: "/etc/client.crt", KeyFile: "/etc/client.key"}}, ExecCredentialPolicy{}, true},
		{"client key file path", &rest.Config{Host: "https://h", TLSClientConfig: rest.TLSClientConfig{KeyFile: "/etc/client.key"}}, ExecCredentialPolicy{}, true},
		{"untrusted host", &rest.Config{Host: "https://bad_host"}, ExecCredentialPolicy{}, true},
		// An accepted exec provider must not short-circuit the endpoint and
		// basic-auth checks; the credential would otherwise go out in the clear.
		{"allowed exec still validates host", &rest.Config{Host: "http://h", ExecProvider: &clientcmdapi.ExecConfig{Command: "aws"}}, ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"aws"}}, true},
		{"allowed exec still rejects basic auth", &rest.Config{Host: "https://h", Username: "u", Password: "p", ExecProvider: &clientcmdapi.ExecConfig{Command: "aws"}}, ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"aws"}}, true},
		{"allowed exec over https", &rest.Config{Host: "https://h", ExecProvider: &clientcmdapi.ExecConfig{Command: "aws"}}, ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"aws"}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateRESTConfig(tc.cfg, tc.exec)
			if (err != nil) != tc.wantErr {
				t.Errorf("validateRESTConfig() err=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

// TestValidateKubeConfigBytes pins the raw-kubeconfig-level checks (run across
// ALL clusters/users, before flattening): per-user token and client
// certificate/key files, per-cluster insecure TLS, and CA file paths are
// rejected; a server URL is required.
func TestValidateKubeConfigBytes(t *testing.T) {
	const clean = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    certificate-authority-data: ZHVtbXk=
contexts:
- name: ctx
  context: {cluster: c, user: u}
current-context: ctx
users:
- name: u
  user:
    token: abc
`
	const tokenFile = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, certificate-authority-data: ZHVtbXk=}
users:
- name: u
  user:
    tokenFile: /var/run/secrets/token
`
	const insecure = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    insecure-skip-tls-verify: true
`
	const caPath = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    certificate-authority: /etc/ca.crt
`
	const clientCertificatePath = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, certificate-authority-data: ZHVtbXk=}
users:
- name: u
  user:
    client-certificate: /etc/client.crt
    client-key: /etc/client.key
`
	const clientKeyPath = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, certificate-authority-data: ZHVtbXk=}
users:
- name: u
  user:
    client-key: /etc/client.key
`
	const noServer = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    certificate-authority-data: ZHVtbXk=
`
	cases := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{"clean", clean, false},
		{"per-user token file", tokenFile, true},
		{"per-cluster insecure", insecure, true},
		{"ca file path", caPath, true},
		{"client certificate file path", clientCertificatePath, true},
		{"client key file path", clientKeyPath, true},
		{"missing server", noServer, true},
		{"malformed", "this is not a kubeconfig", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := validateKubeConfigBytes([]byte(tc.raw), ExecCredentialPolicy{})
			if (err != nil) != tc.wantErr {
				t.Errorf("validateKubeConfigBytes() err=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

// TestExecCredentialPolicy_CommandAllowed pins exact matching: a bare entry
// permits only that bare command, and a path-qualified command needs an entry
// that is that exact absolute path.
func TestExecCredentialPolicy_CommandAllowed(t *testing.T) {
	p := ExecCredentialPolicy{
		Allowed:         true,
		AllowedCommands: []string{"aws", "/usr/local/bin/kubelogin", "./bin/aws", `bin\aws`},
	}
	cases := []struct {
		name string
		cmd  string
		want bool
	}{
		{"bare allowlisted command", "aws", true},
		{"exact allowlisted absolute path", "/usr/local/bin/kubelogin", true},
		{"path-qualified command with bare entry", "/tmp/attacker/aws", false},
		{"absolute path not allowlisted", "/usr/local/bin/aws", false},
		{"relative path even when allowlisted", "./bin/aws", false},
		{"backslash path even when allowlisted", `bin\aws`, false},
		{"bare command not allowlisted", "kubelogin", false},
		{"empty command", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.commandAllowed(tc.cmd); got != tc.want {
				t.Errorf("commandAllowed(%q) = %v, want %v", tc.cmd, got, tc.want)
			}
		})
	}
}

// TestIsValidHostname_RequiresHTTPS pins that a workload-cluster endpoint must
// be reached over TLS: a plaintext (http) or scheme-less server is rejected so
// the cross-cluster bearer credential is never sent in the clear.
func TestIsValidHostname_RequiresHTTPS(t *testing.T) {
	cases := []struct {
		name   string
		server string
		want   bool
	}{
		{"https dns", "https://api.example.com:6443", true},
		{"https ip", "https://10.0.0.1:6443", true},
		{"http rejected", "http://api.example.com:6443", false},
		{"http ip rejected", "http://10.0.0.1:6443", false},
		{"scheme-less rejected", "api.example.com:6443", false},
		{"empty rejected", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isValidHostname(tc.server); got != tc.want {
				t.Errorf("isValidHostname(%q) = %v, want %v", tc.server, got, tc.want)
			}
		})
	}
}

func checkConnectionError(t *testing.T, result error, want string) {
	t.Helper()
	if result == nil {
		if want != "" {
			t.Errorf("got nil, want %q", want)
		}
		return
	}
	if want == "" || result.Error() != want {
		t.Errorf("got %q, want %q", result.Error(), want)
	}
}

func TestValidateRESTConfig_RefusalTexts(t *testing.T) {
	pluginPolicy := ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"example-helper"}}
	cases := []struct {
		name          string
		configuration *rest.Config
		policy        ExecCredentialPolicy
		wantError     string
	}{
		{"token plus inline certificate data is accepted", &rest.Config{Host: "https://api.example.com:6443", BearerToken: "token", TLSClientConfig: rest.TLSClientConfig{CAData: []byte("ca")}}, ExecCredentialPolicy{}, ""},
		{"accepted exec plugin over trusted host is accepted", &rest.Config{Host: "https://api.example.com:6443", ExecProvider: &clientcmdapi.ExecConfig{Command: "example-helper"}}, pluginPolicy, ""},
		{"exec plugin refused when policy denies exec", &rest.Config{Host: "https://api.example.com:6443", ExecProvider: &clientcmdapi.ExecConfig{Command: "example-helper"}}, ExecCredentialPolicy{}, "kubeconfig uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)"},
		{"exec command refused when absent from allowed list", &rest.Config{Host: "https://api.example.com:6443", ExecProvider: &clientcmdapi.ExecConfig{Command: "other-helper"}}, pluginPolicy, `exec credential plugin command "other-helper" is not in the allowed list`},
		{"auth provider plugin is refused", &rest.Config{Host: "https://api.example.com:6443", AuthProvider: &clientcmdapi.AuthProviderConfig{Name: "example-provider"}}, ExecCredentialPolicy{}, "kubeconfig uses an auth-provider plugin, which is not allowed"},
		{"on-disk token file is refused", &rest.Config{Host: "https://api.example.com:6443", BearerTokenFile: "/var/run/secrets/token"}, ExecCredentialPolicy{}, "kubeconfig references an on-disk token file, which is not allowed"},
		{"username alone is basic auth and refused", &rest.Config{Host: "https://api.example.com:6443", Username: "admin"}, ExecCredentialPolicy{}, "kubeconfig uses basic auth, which is not allowed"},
		{"password alone is basic auth and refused", &rest.Config{Host: "https://api.example.com:6443", Password: "secret"}, ExecCredentialPolicy{}, "kubeconfig uses basic auth, which is not allowed"},
		{"disabled TLS verification is refused", &rest.Config{Host: "https://api.example.com:6443", TLSClientConfig: rest.TLSClientConfig{Insecure: true}}, ExecCredentialPolicy{}, "kubeconfig disables TLS verification, which is not allowed"},
		{"certificate authority file path is refused", &rest.Config{Host: "https://api.example.com:6443", TLSClientConfig: rest.TLSClientConfig{CAFile: "/etc/ca.crt"}}, ExecCredentialPolicy{}, "kubeconfig uses a CA file path; use inline CA data instead"},
		{"client certificate file alone is refused", &rest.Config{Host: "https://api.example.com:6443", TLSClientConfig: rest.TLSClientConfig{CertFile: "/etc/client.crt"}}, ExecCredentialPolicy{}, "kubeconfig uses client certificate/key file paths; use inline data instead"},
		{"plaintext endpoint is refused", &rest.Config{Host: "http://api.example.com:6443"}, ExecCredentialPolicy{}, "kubeconfig server endpoint is not a trusted host"},
		{"endpoint without scheme is refused", &rest.Config{Host: "api.example.com:6443"}, ExecCredentialPolicy{}, "kubeconfig server endpoint is not a trusted host"},
		{"missing endpoint is refused", &rest.Config{}, ExecCredentialPolicy{}, "kubeconfig server endpoint is not a trusted host"},
		{"refused exec wins over basic auth", &rest.Config{Host: "https://api.example.com:6443", Username: "admin", ExecProvider: &clientcmdapi.ExecConfig{Command: "example-helper"}}, ExecCredentialPolicy{}, "kubeconfig uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)"},
		{"token file wins over disabled TLS", &rest.Config{Host: "https://api.example.com:6443", BearerTokenFile: "/var/run/secrets/token", TLSClientConfig: rest.TLSClientConfig{Insecure: true}}, ExecCredentialPolicy{}, "kubeconfig references an on-disk token file, which is not allowed"},
		{"basic auth wins over disabled TLS", &rest.Config{Host: "https://api.example.com:6443", Username: "admin", TLSClientConfig: rest.TLSClientConfig{Insecure: true}}, ExecCredentialPolicy{}, "kubeconfig uses basic auth, which is not allowed"},
		{"disabled TLS wins over certificate authority file", &rest.Config{Host: "https://api.example.com:6443", TLSClientConfig: rest.TLSClientConfig{Insecure: true, CAFile: "/etc/ca.crt"}}, ExecCredentialPolicy{}, "kubeconfig disables TLS verification, which is not allowed"},
		{"client key file wins over untrusted endpoint", &rest.Config{Host: "http://api.example.com:6443", TLSClientConfig: rest.TLSClientConfig{KeyFile: "/etc/client.key"}}, ExecCredentialPolicy{}, "kubeconfig uses client certificate/key file paths; use inline data instead"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			checkConnectionError(t, validateRESTConfig(testCase.configuration, testCase.policy), testCase.wantError)
		})
	}
}

func TestValidateKubeConfigBytes_RefusalTexts(t *testing.T) {
	const userTemplate = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, certificate-authority-data: ZHVtbXk=}
users:
- name: u
  user:
%s`
	const clusterTemplate = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
%s`
	pluginUser := `    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: example-helper`
	cases := []struct {
		name      string
		raw       string
		wantError string
	}{
		{"token with inline certificate data is accepted", `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, certificate-authority-data: ZHVtbXk=}
users:
- name: u
  user: {token: abc}
`, ""},
		{"exec user refused when policy denies exec", fmt.Sprintf(userTemplate, pluginUser), `kubeconfig user "u" uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)`},
		{"on-disk token file is refused", fmt.Sprintf(userTemplate, `    tokenFile: /var/run/secrets/token`), `kubeconfig user "u" references an on-disk token file, which is not allowed`},
		{"client certificate file alone is refused", fmt.Sprintf(userTemplate, `    client-certificate: /etc/client.crt`), `kubeconfig user "u" references on-disk client certificate/key files; use inline certificate and key data instead`},
		{"disabled TLS verification is refused", fmt.Sprintf(clusterTemplate, "    server: https://example.com\n    insecure-skip-tls-verify: true"), `kubeconfig disables TLS verification for cluster "c", which is not allowed`},
		{"certificate authority file path is refused", fmt.Sprintf(clusterTemplate, "    server: https://example.com\n    certificate-authority: /etc/ca.crt"), `kubeconfig cluster "c" uses a certificate-authority file path; use certificate-authority-data instead`},
		{"missing server is refused", fmt.Sprintf(clusterTemplate, "    certificate-authority-data: ZHVtbXk="), `kubeconfig cluster "c" has no server URL`},
		{"token file wins over disabled TLS on the cluster", `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster: {server: https://example.com, insecure-skip-tls-verify: true}
users:
- name: u
  user: {tokenFile: /var/run/secrets/token}
`, `kubeconfig user "u" references an on-disk token file, which is not allowed`},
		{"token file wins over client key file of the same user", fmt.Sprintf(userTemplate, "    tokenFile: /var/run/secrets/token\n    client-key: /etc/client.key"), `kubeconfig user "u" references an on-disk token file, which is not allowed`},
		{"disabled TLS wins over missing server", fmt.Sprintf(clusterTemplate, "    insecure-skip-tls-verify: true"), `kubeconfig disables TLS verification for cluster "c", which is not allowed`},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			checkConnectionError(t, validateKubeConfigBytes([]byte(testCase.raw), ExecCredentialPolicy{}), testCase.wantError)
		})
	}
}

func TestValidateKubeConfigBytes_MalformedText(t *testing.T) {
	raw := []byte("this is not a kubeconfig")
	_, parseError := clientcmd.Load(raw)
	if parseError == nil {
		t.Fatal("expected the parser to reject the input")
	}
	result := validateKubeConfigBytes(raw, ExecCredentialPolicy{})
	if result == nil || result.Error() != "parse kubeconfig: "+parseError.Error() {
		t.Fatalf("got %v, want the parser's full message with kubeconfig context", result)
	}
	if !reflect.DeepEqual(errors.Unwrap(result), parseError) {
		t.Errorf("got cause %v, want parser error %v", errors.Unwrap(result), parseError)
	}
}

func TestRESTConfigFromKubeConfig_BadBytes(t *testing.T) {
	if _, err := RESTConfigFromKubeConfig([]byte("not-a-kubeconfig"), ExecCredentialPolicy{}); err == nil {
		t.Errorf("expected error for malformed kubeconfig, got nil")
	}
}

func TestRESTConfig_ExecPolicy(t *testing.T) {
	const execKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    certificate-authority-data: ZHVtbXk=
contexts:
- name: ctx
  context: {cluster: c, user: u}
current-context: ctx
users:
- name: u
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: aws
      args: ["eks","get-token","--cluster-name","c"]
`
	// Same shape, but the plugin is named by an attacker-controlled path whose
	// basename matches an allowlisted bare command.
	const pathQualifiedExecKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: https://example.com
    certificate-authority-data: ZHVtbXk=
contexts:
- name: ctx
  context: {cluster: c, user: u}
current-context: ctx
users:
- name: u
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: /tmp/attacker/aws
`
	// Allowed exec plugin, plaintext endpoint: the credential must not leave
	// the control plane in the clear.
	const httpExecKubeconfig = `apiVersion: v1
kind: Config
clusters:
- name: c
  cluster:
    server: http://example.com
    certificate-authority-data: ZHVtbXk=
contexts:
- name: ctx
  context: {cluster: c, user: u}
current-context: ctx
users:
- name: u
  user:
    exec:
      apiVersion: client.authentication.k8s.io/v1beta1
      command: aws
`
	allowAWS := ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"aws"}}
	cases := []struct {
		name    string
		raw     string
		exec    ExecCredentialPolicy
		wantErr bool
	}{
		{"deny exec (zero policy)", execKubeconfig, ExecCredentialPolicy{}, true},
		{"allow aws command", execKubeconfig, allowAWS, false},
		{"command not in allowlist", execKubeconfig, ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"kubelogin"}}, true},
		{"path-qualified command with bare entry", pathQualifiedExecKubeconfig, allowAWS, true},
		{"allowed exec over http", httpExecKubeconfig, allowAWS, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := RESTConfigFromKubeConfig([]byte(tc.raw), tc.exec)
			if (err != nil) != tc.wantErr {
				t.Errorf("RESTConfigFromKubeConfig() err=%v wantErr=%v", err, tc.wantErr)
			}
		})
	}
}

func TestKubeconfigChecksSelectedPluginCommand(t *testing.T) {
	const document = `apiVersion: v1
kind: Config
current-context: %s
contexts:
- name: first
  context: {cluster: member-a, user: first-user}
- name: second
  context: {cluster: member-a, user: second-user}
clusters:
- name: member-a
  cluster: {server: https://example.com}
users:
- name: first-user
  user: {}
- name: second-user
  user: {exec: {command: other-helper, apiVersion: client.authentication.k8s.io/v1beta1}}
`
	policy := ExecCredentialPolicy{Allowed: true, AllowedCommands: []string{"example-helper"}}
	t.Run("unselected command", func(t *testing.T) {
		settings, result := RESTConfigFromKubeConfig([]byte(fmt.Sprintf(document, "first")), policy)
		if result != nil || settings == nil {
			t.Fatalf("expected a client for the first user, got error %v", result)
		}
	})
	t.Run("selected command", func(t *testing.T) {
		_, result := RESTConfigFromKubeConfig([]byte(fmt.Sprintf(document, "second")), policy)
		const want = `exec credential plugin command "other-helper" is not in the allowed list`
		if result == nil || result.Error() != want {
			t.Errorf("got %v, want %q", result, want)
		}
	})
}

func TestClientSettingErrorOrder(t *testing.T) {
	tests := []struct {
		name     string
		settings rest.Config
		want     string
	}{
		{
			name:     "provider before token file",
			settings: rest.Config{AuthProvider: &clientcmdapi.AuthProviderConfig{}, BearerTokenFile: "example-token-file"},
			want:     "kubeconfig uses an auth-provider plugin, which is not allowed",
		},
		{
			name:     "token file before basic authentication",
			settings: rest.Config{BearerTokenFile: "example-token-file", Username: "example-user"},
			want:     "kubeconfig references an on-disk token file, which is not allowed",
		},
		{
			name:     "authority file before client key file",
			settings: rest.Config{TLSClientConfig: rest.TLSClientConfig{CAFile: "example-authority", KeyFile: "example-key"}},
			want:     "kubeconfig uses a CA file path; use inline CA data instead",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			result := validateRESTConfig(&test.settings, ExecCredentialPolicy{})
			if result == nil || result.Error() != test.want {
				t.Errorf("got %v, want %q", result, test.want)
			}
		})
	}
}

func TestInactiveKubeconfigEntryErrors(t *testing.T) {
	const document = `apiVersion: v1
kind: Config
current-context: chosen
contexts:
- name: chosen
  context: {cluster: member-a, user: active-user}
clusters:
- name: member-a
  cluster: {server: https://example.com}
- name: member-b
  cluster: {%s}
users:
- name: active-user
  user: {}
- name: another-user
  user: {%s}
`
	const server = "server: https://example.com"
	tests := []struct{ name, cluster, user, want string }{
		{
			"disabled plugin before token file", server,
			"exec: {command: example-helper, apiVersion: client.authentication.k8s.io/v1beta1}, tokenFile: example-file",
			`kubeconfig user "another-user" uses an exec credential plugin, which is not allowed (enable --allow-exec-credentials)`,
		},
		{
			"unused user before unused cluster", "", "tokenFile: example-file",
			`kubeconfig user "another-user" references an on-disk token file, which is not allowed`,
		},
		{
			"disabled verification before authority file", "insecure-skip-tls-verify: true, certificate-authority: example-file", "",
			`kubeconfig disables TLS verification for cluster "member-b", which is not allowed`,
		},
		{
			"authority file before missing server", "certificate-authority: example-file", "",
			`kubeconfig cluster "member-b" uses a certificate-authority file path; use certificate-authority-data instead`,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			raw := []byte(fmt.Sprintf(document, test.cluster, test.user))
			_, result := RESTConfigFromKubeConfig(raw, ExecCredentialPolicy{})
			if result == nil || result.Error() != test.want {
				t.Errorf("got %v, want %q", result, test.want)
			}
		})
	}
}
