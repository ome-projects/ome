// Package kubectltest records requests from kubectl against a test API server.
package kubectltest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/google/go-cmp/cmp/cmpopts"
	"github.com/stretchr/testify/require"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
)

type Request struct {
	Method, Path, Media string
	Params              url.Values
	Status              int
	Body                json.RawMessage
	AuditID             string `json:"-"`
}

type Recorder struct {
	upstream http.RoundTripper
	mu       sync.Mutex
	requests []Request
}

func NewProxy(t *testing.T, cfg *rest.Config) (*Recorder, string) {
	t.Helper()
	target, err := url.Parse(cfg.Host)
	require.NoError(t, err)
	require.True(t, net.ParseIP(target.Hostname()).IsLoopback(), "kubectl needs the local test API server")
	transport, err := rest.TransportFor(cfg)
	require.NoError(t, err)
	recorder := &Recorder{upstream: transport}
	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.Transport = recorder
	server := httptest.NewServer(proxy)
	t.Cleanup(server.Close)
	require.True(t, server.Listener.Addr().(*net.TCPAddr).IP.IsLoopback())
	return recorder, server.URL
}

func (p *Recorder) RoundTrip(r *http.Request) (*http.Response, error) {
	row := Request{Method: r.Method, Path: r.URL.EscapedPath(), Params: r.URL.Query(), Media: r.Header.Get("Content-Type")}
	if r.Body != nil {
		body, err := io.ReadAll(r.Body)
		_ = r.Body.Close()
		if err != nil {
			return nil, err
		}
		row.Body = body
		r.Body = io.NopCloser(bytes.NewReader(body))
	}
	resp, err := p.upstream.RoundTrip(r)
	if resp != nil {
		row.Status = resp.StatusCode
		row.AuditID = resp.Header.Get("Audit-Id")
	}
	p.mu.Lock()
	p.requests = append(p.requests, row)
	p.mu.Unlock()
	return resp, err
}

func (p *Recorder) Take() []Request {
	p.mu.Lock()
	defer p.mu.Unlock()
	requests := p.requests
	p.requests = nil
	return requests
}

type Client struct {
	binary             string
	Dir, Config, Cache string
}

func NewClient(t *testing.T, server string) Client {
	t.Helper()
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		apiServer := os.Getenv("TEST_ASSET_KUBE_APISERVER")
		require.NotEmpty(t, apiServer, "set KUBEBUILDER_ASSETS to the test API server's binaries")
		assets = filepath.Dir(apiServer)
	}
	binary, err := filepath.Abs(filepath.Join(assets, "kubectl"))
	require.NoError(t, err)
	dir := t.TempDir()
	k := Client{binary, dir, filepath.Join(dir, "config"), filepath.Join(dir, "cache")}
	cfg := clientcmdapi.NewConfig()
	cfg.Clusters["test"] = &clientcmdapi.Cluster{Server: server}
	cfg.Contexts["test"] = &clientcmdapi.Context{Cluster: "test"}
	cfg.CurrentContext = "test"
	require.NoError(t, clientcmd.WriteToFile(*cfg, k.Config))
	return k
}

func (k Client) Command(ctx context.Context, args ...string) *exec.Cmd {
	flags := []string{"--kubeconfig", k.Config, "--cache-dir", k.Cache}
	cmd := exec.CommandContext(ctx, k.binary, append(flags, args...)...)
	cmd.Dir = k.Dir
	cmd.Env = []string{"HOME=" + k.Dir, "TMPDIR=" + k.Dir}
	return cmd
}

func (k Client) Identity(t *testing.T) (version, digest string) {
	t.Helper()
	out, err := k.Command(t.Context(), "version", "--client", "-o", "json").Output()
	require.NoError(t, err)
	var report struct{ ClientVersion struct{ GitVersion string } }
	require.NoError(t, json.Unmarshal(out, &report))
	require.NotEmpty(t, report.ClientVersion.GitVersion)
	file, err := os.Open(k.binary)
	require.NoError(t, err)
	defer file.Close()
	hash := sha256.New()
	_, err = io.Copy(hash, file)
	require.NoError(t, err)
	return report.ClientVersion.GitVersion, fmt.Sprintf("%x", hash.Sum(nil))
}

// Kubectl discovers resources and checks that the requested namespace exists.
func (r Request) SupportingRead(namespace string) bool {
	if r.Method != http.MethodGet || r.Status != http.StatusOK || len(r.Body) != 0 {
		return false
	}
	return r.Path == "/api" || r.Path == "/apis" ||
		(r.Path == "/api/v1/namespaces/"+namespace && len(r.Params) == 0)
}

func decodeKubectlBody(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	var value any
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	if err := decoder.Decode(&value); err != nil || len(bytes.TrimSpace(raw[decoder.InputOffset():])) != 0 {
		return string(raw)
	}
	return value
}

// Compare 2 and 2.0 as equal while preserving integers too large for a float64.
func equalJSONNumbers(a, b json.Number) bool {
	if a == b {
		return true
	}
	left, okLeft := new(big.Rat).SetString(a.String())
	right, okRight := new(big.Rat).SetString(b.String())
	return okLeft && okRight && left.Cmp(right) == 0
}

func DiffRequests(expected, actual []Request) string {
	return cmp.Diff(expected, actual, cmp.Transformer("JSONBody", decodeKubectlBody), cmp.Comparer(equalJSONNumbers),
		cmpopts.IgnoreFields(Request{}, "AuditID"))
}
