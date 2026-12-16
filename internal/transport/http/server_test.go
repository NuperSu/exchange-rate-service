package httptransport

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"time"

	"exchange-rate-service/internal/config"
)

func TestSlowUpdateBodyReturnsServiceUnavailable(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	cfg := config.Config{
		HTTPRequestTimeout: 100 * time.Millisecond,
		HTTPReadTimeout:    5 * time.Second,
		HTTPWriteTimeout:   time.Second,
		ShutdownTimeout:    time.Second,
	}
	ctx, stop := context.WithCancel(t.Context())
	router := NewRouter(nil, nil, testLogger())
	done := make(chan error, 1)
	go func() { done <- Serve(ctx, listener, router, cfg) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()

	conn, err := net.DialTimeout("tcp", listener.Addr().String(), time.Second)
	require.NoError(t, err)
	defer func() { _ = conn.Close() }()
	require.NoError(t, conn.SetDeadline(time.Now().Add(2*time.Second)))
	const partial = "POST /api/v1/quotes/updates HTTP/1.1\r\nHost: localhost\r\n" +
		"Content-Type: application/json\r\nContent-Length: 27\r\n\r\n{"
	_, err = io.WriteString(conn, partial)
	require.NoError(t, err)
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	var got errorEnvelope
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&got))
	if resp.StatusCode != http.StatusServiceUnavailable || got.Error.Code != "SERVICE_UNAVAILABLE" {
		t.Fatalf("status=%d error=%+v", resp.StatusCode, got.Error)
	}
}
