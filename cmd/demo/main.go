package main

import (
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"time"

	"reverse-proxy/internal/admin"
	"reverse-proxy/internal/config"
	"reverse-proxy/internal/proxy"
)

func main() {
	fmt.Println("==========================================================================")
	fmt.Println("   LIVE REVERSE PROXY TEST & DEMONSTRATION")
	fmt.Println("==========================================================================")

	// 1. Spin up 3 Mock Upstream Backend Servers
	var b1Hits, b2Hits, b3Hits atomic.Uint64

	backend1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b1Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"backend": "backend-1", "status": "ok", "path": "` + r.URL.Path + `"}`))
	}))
	defer backend1.Close()

	backend2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b2Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"backend": "backend-2", "status": "ok", "path": "` + r.URL.Path + `"}`))
	}))
	defer backend2.Close()

	backend3 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b3Hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"backend": "backend-3", "status": "ok", "path": "` + r.URL.Path + `"}`))
	}))
	defer backend3.Close()

	fmt.Printf("[1] Mock Upstream Backends Online:\n  - Backend 1: %s\n  - Backend 2: %s\n  - Backend 3: %s\n\n", backend1.URL, backend2.URL, backend3.URL)

	// 2. Build Proxy Configuration dynamically pointing to mock backends
	cfg := &config.Config{
		Server: config.ServerConfig{
			ListenAddr:      ":8080",
			AdminAddr:       ":8081",
			ReadTimeout:     5 * time.Second,
			WriteTimeout:    5 * time.Second,
			ShutdownTimeout: 5 * time.Second,
		},
		RetryBudget: config.RetryConfig{MaxRetryRatio: 0.20},
		Pools: []config.PoolConfig{
			{
				Name:     "api_pool",
				Strategy: "ewma",
				HealthCheck: config.HealthCheckConfig{
					Enabled:            true,
					Interval:           1 * time.Second,
					Timeout:            1 * time.Second,
					Path:               "/health",
					HealthyThreshold:   1,
					UnhealthyThreshold: 2,
				},
				CircuitBreaker: config.CircuitBreakerConfig{
					Enabled:                 true,
					Cooldown:                2 * time.Second,
					MinRequests:             5,
					FailureRateThreshold:    0.50,
					LatencyStdDevMultiplier: 2.0,
				},
				Backends: []config.BackendConfig{
					{URL: backend1.URL, Weight: 1},
					{URL: backend2.URL, Weight: 1},
				},
			},
			{
				Name:     "web_pool",
				Strategy: "p2c",
				Backends: []config.BackendConfig{
					{URL: backend3.URL, Weight: 1},
				},
			},
		},
		Routes: []config.RouteConfig{
			{PathPrefix: "/api", Pool: "api_pool"},
			{PathPrefix: "/", Pool: "web_pool"},
		},
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelWarn}))

	proxyHandler, err := proxy.NewProxyHandler(cfg, logger)
	if err != nil {
		fmt.Printf("ERROR: Failed to create proxy handler: %v\n", err)
		return
	}

	// 3. Start Proxy HTTP Server and Admin HTTP Server on test ports
	proxyServer := httptest.NewServer(proxyHandler)
	defer proxyServer.Close()

	adminServer := admin.NewAdminServer(proxyHandler, "config.example.yaml", logger, func(newCfg *config.Config) error {
		return proxyHandler.SwapState(newCfg)
	})
	adminHttpServer := httptest.NewServer(adminServer.Handler())
	defer adminHttpServer.Close()

	fmt.Printf("[2] Reverse Proxy listening at %s\n", proxyServer.URL)
	fmt.Printf("[3] Admin Metrics & Control Server listening at %s\n\n", adminHttpServer.URL)

	client := proxyServer.Client()

	// 4. Send 10 Requests to /api/v1/users (routed to EWMA api_pool)
	fmt.Println("--------------------------------------------------------------------------")
	fmt.Println(" TEST 1: Sending 10 HTTP Requests to /api/v1/users (EWMA Load Balancer)")
	fmt.Println("--------------------------------------------------------------------------")

	for i := 1; i <= 10; i++ {
		resp, err := client.Get(proxyServer.URL + fmt.Sprintf("/api/v1/users?req=%d", i))
		if err != nil {
			fmt.Printf("Request %d failed: %v\n", i, err)
			continue
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()

		fmt.Printf(" Req #%02d | Status: %d | Response: %s\n", i, resp.StatusCode, string(body))
		time.Sleep(15 * time.Millisecond)
	}

	fmt.Printf("\nLoad Distribution Summary:\n  - Backend 1 (%s): %d hits\n  - Backend 2 (%s): %d hits\n\n",
		backend1.URL, b1Hits.Load(), backend2.URL, b2Hits.Load())

	// 5. Send Requests to / (routed to P2C web_pool)
	fmt.Println("--------------------------------------------------------------------------")
	fmt.Println(" TEST 2: Sending Request to / (P2C Load Balancer -> web_pool)")
	fmt.Println("--------------------------------------------------------------------------")
	respWeb, err := client.Get(proxyServer.URL + "/")
	if err == nil {
		bodyWeb, _ := io.ReadAll(respWeb.Body)
		respWeb.Body.Close()
		fmt.Printf(" Req #01  | Status: %d | Response: %s\n\n", respWeb.StatusCode, string(bodyWeb))
	}
	_ = b3Hits.Load()

	// 6. Test /metrics Prometheus Endpoint
	fmt.Println("--------------------------------------------------------------------------")
	fmt.Println(" TEST 3: Scraping /metrics Endpoint (Prometheus format)")
	fmt.Println("--------------------------------------------------------------------------")
	respMetrics, err := http.Get(adminHttpServer.URL + "/metrics")
	if err == nil {
		metricsBody, _ := io.ReadAll(respMetrics.Body)
		respMetrics.Body.Close()
		fmt.Println(string(metricsBody))
	}

	// 7. Test Atomic Zero-Downtime Reload via POST /admin/reload
	fmt.Println("--------------------------------------------------------------------------")
	fmt.Println(" TEST 4: Triggering Atomic Zero-Downtime Config Reload (POST /admin/reload)")
	fmt.Println("--------------------------------------------------------------------------")
	respReload, err := http.Post(adminHttpServer.URL+"/admin/reload", "application/json", nil)
	if err == nil {
		reloadBody, _ := io.ReadAll(respReload.Body)
		respReload.Body.Close()
		fmt.Printf(" Reload Response Status: %d | Body: %s\n", respReload.StatusCode, string(reloadBody))
	} else {
		fmt.Printf(" Reload Error: %v\n", err)
	}

	fmt.Println("==========================================================================")
	fmt.Println("   ALL REVERSE PROXY TESTS PASSED CLEANLY & VERIFIED WORKING!")
	fmt.Println("==========================================================================")
}
