//go:build unix

package postgres

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const runtimeUpdatesPath = "/api/v1/quotes/updates"
const runtimeLatestPath = "/api/v1/quotes/latest?pair=EUR%2FMXN"

func TestIntegrationQuoteLifecycleAcrossServerProcesses(t *testing.T) {
	pool := setupTestDatabase(t)
	buildCtx, cancelBuild := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancelBuild()
	binary := filepath.Join(t.TempDir(), "exchange-rate-service")
	build := exec.CommandContext(buildCtx, "go", "build", "-o", binary, "./cmd/server")
	build.Dir = "../../.."
	output, err := build.CombinedOutput()
	require.NoError(t, err, "%s", output)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	var calls atomic.Int32
	firstStarted := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/json/last/EUR-MXN" {
			t.Errorf("unexpected provider request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if calls.Add(1) != 1 {
			// The next explicitly requested refresh fails permanently.
			w.WriteHeader(http.StatusNotFound)
			return
		}
		close(firstStarted)
		select {
		case <-release:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"EURMXN":{"code":"EUR","codein":"MXN","bid":"21.4708","ask":"21.4772"}}`))
		case <-r.Context().Done():
		}
	}))
	t.Cleanup(upstream.Close)

	// Both instances start against the same initially empty schema and run their
	// real startup/migrations. The loopback ports are chosen by the OS.
	dsn := pool.Config().ConnString()
	a := startRuntimeQuoteServer(t, ctx, binary, dsn, upstream.URL)
	b := startRuntimeQuoteServer(t, ctx, binary, dsn, upstream.URL)
	client := &http.Client{Timeout: 4 * time.Second}
	defer client.CloseIdleConnections()
	baseA, baseB := a.waitAddress(t, ctx), b.waitAddress(t, ctx)
	request := func(base, method, path, key, pair string, status int) runtimeQuoteResponse {
		t.Helper()
		return exerciseRuntimeQuoteEndpoint(t, ctx, client, base, method, path, key, pair, status)
	}
	post := func(base, key string) runtimeQuoteResponse {
		t.Helper()
		res := request(base, http.MethodPost, runtimeUpdatesPath, key, "EUR/MXN", http.StatusAccepted)
		_, err := uuid.Parse(res.ID)
		require.NoError(t, err)
		require.Equal(t, runtimeUpdatesPath+"/"+res.ID, res.location)
		return res
	}
	read := func(base, path string, status int) runtimeQuoteResponse {
		t.Helper()
		return request(base, http.MethodGet, path, "", "", status)
	}

	const firstKey = "shared-refresh"
	first := post(baseA, firstKey)
	receive(t, firstStarted, 10*time.Second)
	// The upstream request is deliberately blocked. Other instances can reply
	// without waiting, whether reusing the key, using a new key, or using none.
	for _, key := range []string{firstKey, "coalesced-refresh", ""} {
		require.Equal(t, first.ID, post(baseB, key).ID)
	}
	require.Equal(t, "processing", read(baseB, first.location, http.StatusOK).Status)
	read(baseB, runtimeLatestPath, http.StatusNotFound)
	request(baseB, http.MethodPost, runtimeUpdatesPath, firstKey, "USD/MXN", http.StatusConflict)
	require.EqualValues(t, 1, calls.Load())
	close(release)

	waitStatus := func(base, path, status string) runtimeQuoteResponse {
		t.Helper()
		wait, done := context.WithTimeout(ctx, 10*time.Second)
		defer done()
		for {
			res := exerciseRuntimeQuoteEndpoint(t, wait, client, base, http.MethodGet, path, "", "", http.StatusOK)
			if res.Status == status {
				return res
			}
			require.Contains(t, []string{"pending", "processing"}, res.Status, "expected %s for %s", status, path)
			select {
			case <-wait.Done():
				t.Fatalf("timed out waiting for %s on %s; last status %s", status, path, res.Status)
			case <-time.After(20 * time.Millisecond):
			}
		}
	}
	completed := waitStatus(baseB, first.location, "completed")
	require.Equal(t, "21.4740", completed.Price)
	require.NotEmpty(t, completed.UpdatedAt)
	latest := read(baseA, runtimeLatestPath, http.StatusOK)
	require.Equal(t, first.ID, latest.ID)
	require.Equal(t, completed.Price, latest.Price)
	require.Equal(t, completed.UpdatedAt, latest.UpdatedAt)

	failed := post(baseB, "failed-refresh")
	require.NotEqual(t, first.ID, failed.ID)
	failure := waitStatus(baseA, failed.location, "failed")
	require.Empty(t, failure.Price)
	require.Equal(t, latest, read(baseB, runtimeLatestPath, http.StatusOK))
	require.EqualValues(t, 2, calls.Load())

	a.stop(t)
	b.stop(t)
	restarted := startRuntimeQuoteServer(t, ctx, binary, dsn, upstream.URL)
	baseC := restarted.waitAddress(t, ctx)
	require.Equal(t, first.ID, post(baseC, firstKey).ID)
	require.Equal(t, first.ID, post(baseC, "coalesced-refresh").ID)
	require.Equal(t, failed.ID, post(baseC, "failed-refresh").ID)
	require.Equal(t, latest, read(baseC, runtimeLatestPath, http.StatusOK))
	require.Equal(t, failure, read(baseC, failed.location, http.StatusOK))
	restarted.stop(t)
	require.EqualValues(t, 2, calls.Load(), "restart and replays must not create refreshes")
	require.Equal(t, 2, scalar[int](t, ctx, pool, "SELECT count(*) FROM quote_updates"))
}

type runtimeQuoteResponse struct {
	ID        string `json:"id"`
	Status    string `json:"status"`
	Price     string `json:"price"`
	UpdatedAt string `json:"updated_at"`
	location  string
}

func exerciseRuntimeQuoteEndpoint(t *testing.T, ctx context.Context, client *http.Client, base, method, path, key, pair string, wantStatus int) runtimeQuoteResponse {
	t.Helper()
	payload := ""
	if pair != "" {
		payload = `{"currency_pair":"` + pair + `"}`
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, strings.NewReader(payload))
	require.NoError(t, err)
	if pair != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	res, err := client.Do(req)
	require.NoError(t, err, "%s %s", method, path)
	defer func() { _ = res.Body.Close() }()
	var got runtimeQuoteResponse
	require.Equal(t, wantStatus, res.StatusCode, "%s %s", method, path)
	require.NoError(t, json.NewDecoder(res.Body).Decode(&got))
	got.location = res.Header.Get("Location")
	return got
}

type runtimeQuoteServer struct {
	cmd     *exec.Cmd
	done    chan struct{}
	exitErr error
	logPath string
}

func startRuntimeQuoteServer(t *testing.T, ctx context.Context, binary, databaseURL, upstreamURL string) *runtimeQuoteServer {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), "server.log")
	log, err := os.Create(logPath)
	require.NoError(t, err)
	defer func() { _ = log.Close() }()
	cmd := exec.CommandContext(ctx, binary)
	cmd.Env = append(os.Environ(),
		"DATABASE_URL="+databaseURL, "HTTP_ADDR=127.0.0.1:0",
		"HTTP_READ_TIMEOUT=5s", "HTTP_REQUEST_TIMEOUT=5s", "HTTP_WRITE_TIMEOUT=10s",
		"HTTP_IDLE_TIMEOUT=1m", "SHUTDOWN_TIMEOUT=5s", "LOG_LEVEL=info",
		"DB_MIN_CONNS=0", "DB_MAX_CONNS=4",
		"SUPPORTED_CURRENCIES=EUR,MXN,USD", "WORKER_COUNT=1",
		"WORKER_POLL_INTERVAL=50ms", "WORKER_LEASE_DURATION=30s",
		"WORKER_MAX_ATTEMPTS=3", "WORKER_RETRY_BASE_DELAY=100ms",
		"AWESOMEAPI_BASE_URL="+upstreamURL, "AWESOMEAPI_TIMEOUT=20s", "AWESOMEAPI_KEY=")
	cmd.Stdout, cmd.Stderr = log, log
	require.NoError(t, cmd.Start())
	server := &runtimeQuoteServer{cmd: cmd, done: make(chan struct{}), logPath: logPath}
	go func() {
		server.exitErr = cmd.Wait()
		close(server.done)
	}()
	t.Cleanup(func() {
		select {
		case <-server.done:
		default:
			_ = cmd.Process.Kill()
			<-server.done
		}
	})
	return server
}

func (s *runtimeQuoteServer) waitAddress(t *testing.T, ctx context.Context) string {
	t.Helper()
	wait, cancel := context.WithTimeout(ctx, 12*time.Second)
	defer cancel()
	for {
		logs := s.logs()
		for _, line := range bytes.Split(logs, []byte{'\n'}) {
			var entry struct {
				Message string `json:"msg"`
				Addr    string `json:"addr"`
			}
			if json.Unmarshal(line, &entry) == nil && entry.Message == "HTTP server listening" {
				require.NotEmpty(t, entry.Addr)
				return "http://" + entry.Addr
			}
		}
		select {
		case <-s.done:
			t.Fatalf("server stopped before becoming ready: %v\n%s", s.exitErr, s.logs())
		case <-wait.Done():
			t.Fatalf("waiting for server: %v\n%s", wait.Err(), s.logs())
		case <-time.After(20 * time.Millisecond):
		}
	}
}

func (s *runtimeQuoteServer) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, s.cmd.Process.Signal(syscall.SIGTERM), "%s", s.logs())
	select {
	case <-s.done:
		require.NoError(t, s.exitErr, "%s", s.logs())
	case <-time.After(7 * time.Second):
		t.Fatalf("server did not stop after SIGTERM:\n%s", s.logs())
	}
}

func (s *runtimeQuoteServer) logs() []byte {
	logs, _ := os.ReadFile(s.logPath)
	return logs
}
