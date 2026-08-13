package main

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"reverse-proxy/internal/backend"
	"reverse-proxy/internal/circuit"
	"reverse-proxy/internal/config"
	"reverse-proxy/internal/loadbalancer"
	"reverse-proxy/internal/proxy"
	"reverse-proxy/internal/resilience"
)

func TestLoadBalancers(t *testing.T) {
	cbCfg := config.CircuitBreakerConfig{Enabled: false}
	b1, _ := backend.NewBackend(config.BackendConfig{URL: "http://127.0.0.1:8001"}, cbCfg)
	b2, _ := backend.NewBackend(config.BackendConfig{URL: "http://127.0.0.1:8002"}, cbCfg)

	pool := &backend.Pool{
		Name:     "test_pool",
		Backends: []*backend.Backend{b1, b2},
	}

	ctx := context.Background()

	// Test Round-Robin
	rr := loadbalancer.NewRoundRobin()
	sel1, err1 := rr.Select(ctx, pool)
	sel2, err2 := rr.Select(ctx, pool)
	if err1 != nil || err2 != nil {
		t.Fatalf("RoundRobin select error: %v, %v", err1, err2)
	}
	if sel1 == sel2 {
		t.Errorf("RoundRobin expected alternating backends, got same: %s", sel1.URL)
	}

	// Test P2C
	p2c := loadbalancer.NewP2C()
	b1.IncConn() // b1 has 1 active conn, b2 has 0
	selP2C, errP := p2c.Select(ctx, pool)
	if errP != nil {
		t.Fatalf("P2C select error: %v", errP)
	}
	if selP2C == nil {
		t.Errorf("P2C returned nil backend")
	}

	// Test EWMA
	b1.DecConn()
	b1.RecordResponse(200, 100*time.Millisecond, nil) // b1 has 100ms EWMA
	b2.RecordResponse(200, 10*time.Millisecond, nil)  // b2 has 10ms EWMA
	ewma := loadbalancer.NewEWMA()
	selEWMA, errE := ewma.Select(ctx, pool)
	if errE != nil {
		t.Fatalf("EWMA select error: %v", errE)
	}
	if selEWMA.URL.String() != b2.URL.String() {
		t.Errorf("EWMA expected lower latency backend b2, got: %s", selEWMA.URL.String())
	}
}

func TestAdaptiveCircuitBreaker(t *testing.T) {
	cbCfg := config.CircuitBreakerConfig{
		Enabled:                 true,
		Cooldown:                100 * time.Millisecond,
		MinRequests:             5,
		FailureRateThreshold:    0.50,
		LatencyStdDevMultiplier: 2.0,
	}
	cb := circuit.NewAdaptiveBreaker(cbCfg)

	if !cb.Allow() {
		t.Fatalf("Initial circuit breaker state should allow requests")
	}

	// Record 5 failures
	for i := 0; i < 5; i++ {
		cb.RecordResult(fmt.Errorf("error"), 10*time.Millisecond)
	}

	if cb.State() != circuit.StateOpen {
		t.Errorf("Expected circuit breaker to trip to Open, got %s", cb.State())
	}

	if cb.Allow() {
		t.Errorf("Circuit breaker in Open state should reject requests")
	}

	// Wait for cooldown
	time.Sleep(150 * time.Millisecond)

	if !cb.Allow() {
		t.Errorf("Circuit breaker after cooldown should allow probe request in Half-Open")
	}

	if cb.State() != circuit.StateHalfOpen {
		t.Errorf("Expected state Half-Open, got %s", cb.State())
	}

	// Successful probe recovers to Closed
	cb.RecordResult(nil, 5*time.Millisecond)
	if cb.State() != circuit.StateClosed {
		t.Errorf("Expected recovery to Closed, got %s", cb.State())
	}
}

func TestRetryBudget(t *testing.T) {
	rb := resilience.NewRetryBudget(0.20) // 20% retry budget

	// Record initial requests
	for i := 0; i < 10; i++ {
		rb.RecordRequest()
	}

	if !rb.CanRetry() {
		t.Fatalf("Expected retry to be allowed under budget")
	}

	// Consume tokens with retries
	for i := 0; i < 15; i++ {
		if rb.CanRetry() {
			rb.RecordRetry()
		}
	}

	reqs, retries, tokens := rb.Stats()
	if retries == 0 {
		t.Errorf("Expected some retries recorded, got 0")
	}
	_ = reqs
	_ = tokens
}

func TestFullProxyIntegration(t *testing.T) {
	// 1. Setup mock HTTP backends
	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "b1")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Hello from Backend 1"))
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Backend", "b2")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("Hello from Backend 2"))
	}))
	defer backend2.Close()

	// 2. Setup Proxy Config
	cfg := &config.Config{
		Server: config.ServerConfig{
			ListenAddr: ":0",
			AdminAddr:  ":0",
		},
		RetryBudget: config.RetryConfig{MaxRetryRatio: 0.20},
		Pools: []config.PoolConfig{
			{
				Name:     "test_pool",
				Strategy: "round-robin",
				Backends: []config.BackendConfig{
					{URL: backend1.URL, Weight: 1},
					{URL: backend2.URL, Weight: 1},
				},
			},
		},
		Routes: []config.RouteConfig{
			{
				PathPrefix: "/",
				Pool:       "test_pool",
			},
		},
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	proxyHandler, err := proxy.NewProxyHandler(cfg, logger)
	if err != nil {
		t.Fatalf("Failed to create proxy handler: %v", err)
	}

	proxyServer := httptest.NewServer(proxyHandler)
	defer proxyServer.Close()

	client := proxyServer.Client()

	// Send requests and check load balancing
	resp1, err := client.Get(proxyServer.URL + "/test")
	if err != nil {
		t.Fatalf("GET /test error: %v", err)
	}
	body1, _ := io.ReadAll(resp1.Body)
	resp1.Body.Close()

	resp2, err := client.Get(proxyServer.URL + "/test")
	if err != nil {
		t.Fatalf("GET /test error: %v", err)
	}
	body2, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()

	if resp1.StatusCode != 200 || resp2.StatusCode != 200 {
		t.Errorf("Expected HTTP 200, got %d and %d", resp1.StatusCode, resp2.StatusCode)
	}

	if string(body1) == string(body2) {
		t.Errorf("Expected Round-Robin to distribute requests between backends, got same body: %s", string(body1))
	}
}

func TestWebSocketProxy(t *testing.T) {
	// Create mock WebSocket backend server using TCP listener
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("Failed to start TCP listener for mock WS: %v", err)
	}
	defer ln.Close()

	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()

		r := bufio.NewReader(conn)
		req, err := http.ReadRequest(r)
		if err != nil {
			return
		}

		if req.Header.Get("Upgrade") == "websocket" {
			// Write WebSocket upgrade response
			resp := "HTTP/1.1 101 Switching Protocols\r\n" +
				"Upgrade: websocket\r\n" +
				"Connection: Upgrade\r\n\r\n" +
				"WS_PONG"
			_, _ = conn.Write([]byte(resp))
		}
	}()

	backendURL := "http://" + ln.Addr().String()

	cfg := &config.Config{
		Pools: []config.PoolConfig{
			{
				Name:     "ws_pool",
				Strategy: "round-robin",
				Backends: []config.BackendConfig{{URL: backendURL}},
			},
		},
		Routes: []config.RouteConfig{
			{PathPrefix: "/ws", Pool: "ws_pool"},
		},
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelError}))
	proxyHandler, err := proxy.NewProxyHandler(cfg, logger)
	if err != nil {
		t.Fatalf("Failed to create proxy handler: %v", err)
	}

	proxyServer := httptest.NewServer(proxyHandler)
	defer proxyServer.Close()

	// Dial proxy server with WebSocket headers
	proxyHost := strings.TrimPrefix(proxyServer.URL, "http://")
	conn, err := net.Dial("tcp", proxyHost)
	if err != nil {
		t.Fatalf("Failed to dial proxy server: %v", err)
	}
	defer conn.Close()

	reqStr := "GET /ws HTTP/1.1\r\n" +
		"Host: " + proxyHost + "\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n\r\n"
	_, _ = conn.Write([]byte(reqStr))

	r := bufio.NewReader(conn)
	resp, err := http.ReadResponse(r, nil)
	if err != nil {
		t.Fatalf("Failed to read WebSocket upgrade response: %v", err)
	}

	if resp.StatusCode != http.StatusSwitchingProtocols {
		t.Errorf("Expected status 101 Switching Protocols, got %d", resp.StatusCode)
	}

	bodyBuf := make([]byte, 7)
	_, _ = io.ReadFull(r, bodyBuf)
	if string(bodyBuf) != "WS_PONG" {
		t.Errorf("Expected WebSocket payload 'WS_PONG', got %q", string(bodyBuf))
	}
}
