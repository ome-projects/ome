package workloadcluster

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

func TestManager_ConnectThenClientFor(t *testing.T) {
	m, _ := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("kubeconfA")))
	got, ok := m.ClientFor("c1")
	require.True(t, ok)
	assert.Equal(t, "kubeconfA", got.(*stubClient).id)
}

func TestManager_ReconnectOnlyOnConfigChange(t *testing.T) {
	m, canceled := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("A")))
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("A")))
	assert.Empty(t, *canceled, "unchanged kubeconfig must not rebuild")
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("B")))
	assert.Equal(t, []string{"A"}, *canceled, "changed kubeconfig must dispose the old client")
	got, _ := m.ClientFor("c1")
	assert.Equal(t, "B", got.(*stubClient).id)
}

func TestManager_ReplacesStoppedCacheWithUnchangedCredentials(t *testing.T) {
	m := NewManager(runtime.NewScheme())
	var builds int
	var stop context.CancelFunc
	m.newClient = func(ctx context.Context, _ []byte, _ *runtime.Scheme) (SelectivelyCachingClient, context.CancelFunc, error) {
		builds++
		cacheCtx, cancel := context.WithCancel(ctx)
		stop = cancel
		return &selectivelyCachingClient{cacheCtx: cacheCtx}, cancel, nil
	}
	require.NoError(t, m.Connect(t.Context(), "member-a", []byte("credentials")))
	old, ok := m.ClientFor("member-a")
	require.True(t, ok)
	stop()
	require.NoError(t, m.Connect(t.Context(), "member-a", []byte("credentials")))
	t.Cleanup(stop)
	current, ok := m.ClientFor("member-a")
	require.True(t, ok)
	require.NotSame(t, old, current)
	require.Equal(t, 2, builds)
}

func TestManager_Disconnect(t *testing.T) {
	m, canceled := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("A")))
	m.Disconnect("c1")
	_, ok := m.ClientFor("c1")
	assert.False(t, ok, "Disconnect must remove the client")
	assert.Equal(t, []string{"A"}, *canceled, "Disconnect must cancel the watch context")
}

// TestManager_ConnectFailureEvictsStaleClient: when the kubeconfig CHANGES and
// the rebuild fails, the previously-cached client (for the now-stale config)
// must be evicted, not left serving against rotated-away credentials.
func TestManager_ConnectFailureEvictsStaleClient(t *testing.T) {
	var canceled []string
	m := NewManager(runtime.NewScheme())
	buildErr := false
	m.newClient = func(_ context.Context, raw []byte, _ *runtime.Scheme) (SelectivelyCachingClient, context.CancelFunc, error) {
		if buildErr {
			return nil, nil, errors.New("build failed")
		}
		id := string(raw)
		return &stubClient{id: id}, func() { canceled = append(canceled, id) }, nil
	}
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("good")))
	_, ok := m.ClientFor("c1")
	require.True(t, ok)

	buildErr = true
	err := m.Connect(context.Background(), "c1", []byte("rotated"))
	require.Error(t, err)
	_, ok = m.ClientFor("c1")
	assert.False(t, ok, "a failed rebuild for a changed kubeconfig must evict the stale client")
	assert.Equal(t, []string{"good"}, canceled, "the stale client's watch context must be cancelled")
}

// TestManager_StartSetsBaseContext: Start records the long-lived context —
// remote clients must derive from a manager-scoped ctx, not a request ctx — and
// disconnects everything when that context is cancelled.
func TestManager_StartSetsBaseContext(t *testing.T) {
	m, canceled := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "c1", []byte("A")))

	assert.Nil(t, m.BaseContext(), "no base context before Start")

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { _ = m.Start(ctx); close(done) }()

	require.Eventually(t, func() bool { return m.BaseContext() != nil }, time.Second, time.Millisecond,
		"Start must record the base context")

	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Start did not return after context cancellation")
	}
	_, ok := m.ClientFor("c1")
	assert.False(t, ok, "Start must disconnect all clients on shutdown")
	assert.Equal(t, []string{"A"}, *canceled, "shutdown must cancel each client's watch context")
}

func TestManager_ClientForUnknown(t *testing.T) {
	m, _ := newTestManager()
	_, ok := m.ClientFor("nope")
	assert.False(t, ok)
}

func TestManager_Connected(t *testing.T) {
	m, _ := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "a", []byte("kubeconfigA")))
	require.NoError(t, m.Connect(context.Background(), "b", []byte("kubeconfigB")))

	names := m.Connected()
	require.Len(t, names, 2)
	assert.ElementsMatch(t, []string{"a", "b"}, names)

	m.Disconnect("a")
	names = m.Connected()
	assert.Equal(t, []string{"b"}, names)
}

func TestManager_ConnectionPending(t *testing.T) {
	m, _ := newTestManager()
	assert.True(t, m.ConnectionPending("c1", ""), "nothing is decided before the controller reaches the cluster")
	assert.True(t, m.ConnectionPending("c1", "uid-1"))

	m.MarkConnectionDecided("c1", "uid-1")
	assert.False(t, m.ConnectionPending("c1", ""))
	assert.False(t, m.ConnectionPending("c1", "uid-1"))
	assert.True(t, m.ConnectionPending("c1", "uid-2"), "a recreated registration waits for its own decision")
	assert.True(t, m.ConnectionPending("c2", ""), "each cluster is decided on its own")

	m.MarkConnectionDecided("c1", "")
	assert.False(t, m.ConnectionPending("c1", ""), "a removed registration is decided")
	assert.True(t, m.ConnectionPending("c1", "uid-1"))
}

// Each connection belongs to a specific cluster registration.

func TestConnectionFollowsRegistryIdentity(t *testing.T) {
	ctx := context.Background()
	m, canceled := newTestManager()
	raw := []byte("credential")
	require.NoError(t, m.ConnectFor(ctx, "cluster-a", "old-uid", raw))
	old, oldGeneration, ok := m.clientForGeneration("cluster-a")
	require.True(t, ok)
	for _, tt := range []struct {
		name string
		uid  types.UID
	}{
		{name: "unknown UID"},
		{name: "replacement UID", uid: "new-uid"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cl, matches := m.ClientForUID("cluster-a", tt.uid)
			require.False(t, matches)
			require.Nil(t, cl)
		})
	}
	require.NoError(t, m.ConnectFor(ctx, "cluster-a", "old-uid", raw))
	require.Empty(t, *canceled, "equal identity and credential must preserve the cache")
	require.NoError(t, m.ConnectFor(ctx, "cluster-a", "new-uid", raw))
	current, currentGeneration, ok := m.clientForGeneration("cluster-a")
	require.True(t, ok)
	require.NotSame(t, old, current)
	require.Greater(t, currentGeneration, oldGeneration, "watch handlers must attach to a new connection")
	if diff := cmp.Diff([]string{"credential"}, *canceled); diff != "" {
		t.Fatalf("canceled connections (-want +got):\n%s", diff)
	}
	cl, ok := m.ClientForUID("cluster-a", "new-uid")
	require.True(t, ok)
	require.Same(t, current, cl)
	cl, ok = m.ClientForUID("cluster-a", "old-uid")
	require.False(t, ok)
	require.Nil(t, cl)
	require.ErrorContains(t, m.ConnectFor(ctx, "cluster-a", "", raw), "requires a registry UID")
	cl, ok = m.ClientForUID("cluster-a", "new-uid")
	require.True(t, ok)
	require.Same(t, current, cl, "an invalid caller cannot replace an identified connection")
	m.Disconnect("cluster-a")
	_, ok = m.ClientForUID("cluster-a", "new-uid")
	require.False(t, ok)
}

func TestUnidentifiedConnectionCannotProveRegistryIdentity(t *testing.T) {
	m, _ := newTestManager()
	require.NoError(t, m.Connect(context.Background(), "cluster-a", []byte("credential")))
	_, ok := m.ClientForUID("cluster-a", "uid")
	require.False(t, ok)
}

func TestIdentityRebuildFailureEvictsOldConnection(t *testing.T) {
	m, canceled := newTestManager()
	ctx := context.Background()
	require.NoError(t, m.ConnectFor(ctx, "cluster-a", "old-uid", []byte("credential")))
	m.newClient = func(context.Context, []byte, *runtime.Scheme) (SelectivelyCachingClient, context.CancelFunc, error) {
		return nil, nil, errors.New("cannot connect")
	}
	require.Error(t, m.ConnectFor(ctx, "cluster-a", "new-uid", []byte("credential")))
	_, ok := m.ClientFor("cluster-a")
	require.False(t, ok)
	if diff := cmp.Diff([]string{"credential"}, *canceled); diff != "" {
		t.Fatalf("canceled connections (-want +got):\n%s", diff)
	}
}
