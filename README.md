# High-Performance Reverse Proxy in Go with Adaptive Load Balancing

[![Go Version](https://img.shields.io/badge/Go-1.22%2B-00ADD8?style=flat&logo=go)](https://golang.org)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![Platform](https://img.shields.io/badge/Platform-Windows%20%7C%20macOS%20%7C%20Linux-blue)](#)

A production-grade, modular, high-performance HTTP/1.1, HTTP/2, and WebSocket reverse proxy written in Go 1.22+.

Designed with clean architecture, zero-downtime atomic reloads (copy-on-write), adaptive circuit breaking based on latency distribution anomalies, traffic-budgeted retries, and Prometheus metrics exposition.

---

## Architecture Overview

```
                          ┌─────────────────────────────┐
                          │     Client HTTP / WS        │
                          └──────────────┬──────────────┘
                                         │
                                         ▼
                          ┌─────────────────────────────┐
                          │      Reverse Proxy          │
                          │   atomic.Pointer[State]     │
                          └──────────────┬──────────────┘
                                         │
                ┌────────────────────────┼────────────────────────┐
                │                        │                        │
                ▼                        ▼                        ▼
     ┌───────────────────┐    ┌───────────────────┐    ┌───────────────────┐
     │   Router Match    │    │   Retry Budget    │    │  Circuit Breakers │
     └──────────┬────────┘    └──────────┬────────┘    └──────────┬────────┘
                │                        │                        │
                └────────────────────────┼────────────────────────┘
                                         │
                                         ▼
                          ┌─────────────────────────────┐
                          │   Load Balancer Strategy    │
                          │    (RR / P2C / EWMA)        │
                          └──────────────┬──────────────┘
                                         │
                ┌────────────────────────┼────────────────────────┐
                │                        │                        │
                ▼                        ▼                        ▼
     ┌───────────────────┐    ┌───────────────────┐    ┌───────────────────┐
     │ Backend Pool A    │    │ Backend Pool B    │    │ Admin & Metrics   │
     │ (Health Checked)  │    │ (Health Checked)  │    │   (:8081/metrics) │
     └───────────────────┘    └───────────────────┘    └───────────────────┘
```

---

## Project Structure

```
.
├── cmd/
│   └── proxy/
│       └── main.go              # Entry point: flags, slog init, signal handling, server lifecycle
├── internal/
│   ├── config/
│   │   └── config.go            # YAML config structures & validation logic
│   ├── backend/
│   │   ├── backend.go           # Backend struct, active/passive health, latency/conn tracking, quantiles
│   │   └── pool.go              # Pool of backends for a route/service
│   ├── loadbalancer/
│   │   ├── loadbalancer.go      # Balancer interface
│   │   ├── roundrobin.go        # Atomic Round-Robin balancer
│   │   ├── p2c.go               # Power-of-Two-Choices balancer
│   │   └── ewma.go              # EWMA least-latency balancer
│   ├── circuit/
│   │   └── breaker.go           # Adaptive circuit breaker (latency distribution + failure anomaly)
│   ├── resilience/
│   │   └── retry_budget.go      # Traffic-ratio retry budget token bucket
│   ├── proxy/
│   │   ├── router.go            # Host-based and path-based routing engine
│   │   ├── proxy.go             # ReverseProxy integration, HTTP/1.1, HTTP/2, request retry loop
│   │   └── websocket.go         # Bidirectional WebSocket stream hijacking passthrough
│   ├── admin/
│   │   └── admin.go             # Admin HTTP handler (/metrics Prometheus endpoint, POST /admin/reload)
│   └── watcher/
│       └── watcher.go           # Cross-platform config file watcher/poller for zero-downtime updates
├── config.example.yaml          # Sample YAML configuration file
├── go.mod                       # Go module definition
├── go.sum                       # Go checksums
├── LICENSE                      # MIT License
├── README.md                    # Project documentation
└── main_test.go                 # End-to-end integration test suite
```

---

## Key Features

- **Config-Driven Routing**: Host-based and path-prefix matching with strip-prefix capabilities.
- **Adaptive Load Balancing**:
  1. **Round-Robin**: Thread-safe atomic counter distribution.
  2. **Power-of-Two-Choices (P2C)**: Randomly selects two healthy backends and picks the one with lower load/latency score.
  3. **EWMA Least-Latency**: Exponentially Weighted Moving Average latency routing with active connection inflation.
- **Resilience**:
  - **Adaptive Circuit Breaker**: Evaluates mean ($\mu$) and standard deviation ($\sigma$) of response latencies alongside error rates to trip on latency distribution anomalies.
  - **Capped Retry Budget**: Token bucket limiting total retries to a max percentage of overall proxy traffic (e.g. 20%) to prevent cascading retry storms.
- **Zero-Downtime Atomic Config Reload**:
  - Copy-on-write state swaps (`sync/atomic.Pointer`) ensuring zero lock contention and zero dropped requests during reload.
  - Triggers via **Cross-Platform File Watcher** or `POST /admin/reload` HTTP endpoint (no reliance on OS Unix signals like SIGHUP).
- **Protocol Support**: HTTP/1.1, HTTP/2 multiplexing, and WebSocket stream hijacking passthrough.
- **Observability**: Exposes `/metrics` in standard Prometheus exposition format with p50/p95/p99 latency quantiles, error rates, circuit breaker states, and structured JSON/text request logs with `log/slog`.

---

## Quickstart Guide

### 1. Build the Binary

**Windows PowerShell:**
```powershell
go build -o proxy.exe ./cmd/proxy
```

**macOS / Linux:**
```bash
go build -o proxy ./cmd/proxy
```

### 2. Run the Proxy

**Windows PowerShell:**
```powershell
.\proxy.exe -config config.example.yaml -log-format text
```

**macOS / Linux:**
```bash
./proxy -config config.example.yaml -log-format text
```

---

## Configuration File Format

Configuration is specified in YAML (`config.example.yaml`):

```yaml
server:
  listen_addr: ":8080"
  admin_addr: ":8081"
  read_timeout: 10s
  write_timeout: 10s
  shutdown_timeout: 15s
  reload:
    enabled: true
    interval: 2s
    file_path: "config.example.yaml"

retry_budget:
  max_retry_ratio: 0.20

pools:
  - name: "api_service"
    strategy: "ewma" # Options: round-robin, p2c, ewma
    circuit_breaker:
      enabled: true
      cooldown: 5s
      min_requests: 10
      failure_rate_threshold: 0.50
      latency_stddev_multiplier: 2.5
    health_check:
      enabled: true
      interval: 5s
      timeout: 2s
      path: "/health"
      healthy_threshold: 2
      unhealthy_threshold: 3
    backends:
      - url: "http://127.0.0.1:9001"
        weight: 1
      - url: "http://127.0.0.1:9002"
        weight: 1

routes:
  - host: ""
    path_prefix: "/api"
    pool: "api_service"
  - host: ""
    path_prefix: "/"
    pool: "web_service"
```

---

## Zero-Downtime Config Reload

Reloads update routing and backend pool state atomically using a copy-on-write pointer swap (`atomic.Pointer[ProxyState]`). In-flight requests are never dropped or blocked.

### Option A: Automatic File Watcher
Set `server.reload.enabled: true` in the YAML config. The proxy automatically polls file modification timestamps every `interval` (e.g. `2s`) and reloads on edits cross-platform.

### Option B: Protected Admin HTTP Endpoint
Send a `POST` request to `/admin/reload`:

**Windows PowerShell:**
```powershell
Invoke-RestMethod -Method Post -Uri "http://localhost:8081/admin/reload"
```

**cURL:**
```bash
curl -X POST http://localhost:8081/admin/reload
```

---

## Metrics & Observability

Scrape metrics on the admin endpoint `http://localhost:8081/metrics`:

**Windows PowerShell:**
```powershell
Invoke-RestMethod -Uri "http://localhost:8081/metrics"
```

**cURL:**
```bash
curl http://localhost:8081/metrics
```

### Sample Metrics Output
```text
# HELP proxy_backend_latency_seconds Response latency percentiles per backend
# TYPE proxy_backend_latency_seconds gauge
proxy_backend_latency_seconds{pool="api_service",backend="http://127.0.0.1:9001",quantile="0.5"} 0.002150
proxy_backend_latency_seconds{pool="api_service",backend="http://127.0.0.1:9001",quantile="0.95"} 0.004810
proxy_backend_latency_seconds{pool="api_service",backend="http://127.0.0.1:9001",quantile="0.99"} 0.009230

# HELP proxy_backend_active_connections Current active connections per backend
# TYPE proxy_backend_active_connections gauge
proxy_backend_active_connections{pool="api_service",backend="http://127.0.0.1:9001"} 3

# HELP proxy_backend_health_status Health status per backend (1 = healthy, 0 = unhealthy)
# TYPE proxy_backend_health_status gauge
proxy_backend_health_status{pool="api_service",backend="http://127.0.0.1:9001"} 1

# HELP proxy_circuit_breaker_state Circuit breaker state (0 = closed, 1 = half-open, 2 = open)
# TYPE proxy_circuit_breaker_state gauge
proxy_circuit_breaker_state{pool="api_service",backend="http://127.0.0.1:9001"} 0

# HELP proxy_retry_budget_available_tokens Available retry tokens
# TYPE proxy_retry_budget_available_tokens gauge
proxy_retry_budget_available_tokens 9.80
```

---

## Running Tests

Run full unit & integration tests with Go's race detector:

```bash
go test -v -race ./...
```

---

## Pushing to GitHub

To push this repository to your GitHub account:

```bash
git init
git add .
git commit -m "Initial commit: High-Performance Reverse Proxy in Go"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo-name>.git
git push -u origin main
```

---

## License

This project is licensed under the [MIT License](LICENSE).
