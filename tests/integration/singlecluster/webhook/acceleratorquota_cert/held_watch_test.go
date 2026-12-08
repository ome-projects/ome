package acceleratorquota_cert

import (
	"io"
	"net/http"
	"strings"
	"sync"
	"time"
)

// secretWatchHoldLimit bounds the hold below. When no second write comes,
// the watch flows after it and the suite runs as it would without the hold.
const secretWatchHoldLimit = 30 * time.Second

// heldSecretWatch is the transport the bootstrap manager talks through. It
// records the HTTP status of every write to the serving Secret and, from the
// moment the first write is sent, holds the Secrets watch stream back until
// the second write is sent. The rotator's Secret reconciler therefore reads a
// cache that does not yet hold the startup pass's write, writes the same
// Secret again and loses the optimistic lock, which is what a trailing
// informer does on a slow host and what the exemptions in BeforeSuite name.
// Events read before the first write flow at once, so the cache syncs and the
// startup pass runs. The hold starts when the write is sent, not answered,
// because the watch event of a write can reach the client before its response.
type heldSecretWatch struct {
	secretPath string

	release     chan struct{}
	releaseOnce sync.Once

	mu       sync.Mutex
	sent     int
	answered []int
}

func newHeldSecretWatch(namespace, name string) *heldSecretWatch {
	h := &heldSecretWatch{
		secretPath: "/api/v1/namespaces/" + namespace + "/secrets/" + name,
		release:    make(chan struct{}),
	}
	time.AfterFunc(secretWatchHoldLimit, h.releaseWatch)
	return h
}

func (h *heldSecretWatch) releaseWatch() {
	h.releaseOnce.Do(func() { close(h.release) })
}

// wrap is the rest.Config WrapTransport the bootstrap manager is built with.
func (h *heldSecretWatch) wrap(next http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method == http.MethodPut && req.URL.Path == h.secretPath {
			h.writeSent()
			resp, err := next.RoundTrip(req)
			if err != nil {
				return nil, err
			}
			h.writeAnswered(resp.StatusCode)
			return resp, nil
		}
		resp, err := next.RoundTrip(req)
		if err != nil {
			return nil, err
		}
		if req.Method == http.MethodGet && req.URL.Query().Get("watch") == "true" &&
			strings.HasSuffix(req.URL.Path, "/secrets") {
			resp.Body = &heldStream{ReadCloser: resp.Body, hold: h, closed: make(chan struct{})}
		}
		return resp, nil
	})
}

func (h *heldSecretWatch) writeSent() {
	h.mu.Lock()
	h.sent++
	sent := h.sent
	h.mu.Unlock()
	if sent >= 2 {
		h.releaseWatch()
	}
}

func (h *heldSecretWatch) writeAnswered(status int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.answered = append(h.answered, status)
}

// holding reports whether a chunk read from the watch stream must wait for
// the release: the first write has been sent and the second has not.
func (h *heldSecretWatch) holding() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.sent >= 1
}

// writeOutcomes returns the HTTP status of every answered write to the
// serving Secret, oldest first.
func (h *heldSecretWatch) writeOutcomes() []int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int(nil), h.answered...)
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// heldStream is a watch response body. A chunk read while the hold is on is
// handed to the informer only once the hold releases. Closing the body first
// ends the stream, so a manager that stops during the hold is not kept waiting.
type heldStream struct {
	io.ReadCloser
	hold      *heldSecretWatch
	closed    chan struct{}
	closeOnce sync.Once
}

func (s *heldStream) Read(p []byte) (int, error) {
	n, err := s.ReadCloser.Read(p)
	if n > 0 && s.hold.holding() {
		select {
		case <-s.hold.release:
		case <-s.closed:
			return 0, io.EOF
		}
	}
	return n, err
}

func (s *heldStream) Close() error {
	s.closeOnce.Do(func() { close(s.closed) })
	return s.ReadCloser.Close()
}
