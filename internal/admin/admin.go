package admin

import (
	"fmt"
	"log/slog"
	"net/http"

	"reverse-proxy/internal/config"
	"reverse-proxy/internal/proxy"
)

type AdminServer struct {
	proxyHandler *proxy.ProxyHandler
	configPath   string
	logger       *slog.Logger
	reloadFunc   func(newCfg *config.Config) error
}

func NewAdminServer(
	proxyHandler *proxy.ProxyHandler,
	configPath string,
	logger *slog.Logger,
	reloadFunc func(newCfg *config.Config) error,
) *AdminServer {
	return &AdminServer{
		proxyHandler: proxyHandler,
		configPath:   configPath,
		logger:       logger,
		reloadFunc:   reloadFunc,
	}
}

func (a *AdminServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /metrics", a.handleMetrics)
	mux.HandleFunc("POST /admin/reload", a.handleReload)
	// Fallback for non-Go 1.22 mux method matching
	mux.HandleFunc("/metrics", a.handleMetrics)
	mux.HandleFunc("/admin/reload", a.handleReload)
	return mux
}

func (a *AdminServer) handleReload(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method Not Allowed (use POST)", http.StatusMethodNotAllowed)
		return
	}

	a.logger.Info("received admin config reload request")

	newCfg, err := config.LoadConfig(a.configPath)
	if err != nil {
		a.logger.Error("failed to load config during admin reload", "error", err)
		http.Error(w, fmt.Sprintf("Config reload error: %v", err), http.StatusBadRequest)
		return
	}

	if err := a.reloadFunc(newCfg); err != nil {
		a.logger.Error("failed to swap config during admin reload", "error", err)
		http.Error(w, fmt.Sprintf("State swap error: %v", err), http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("OK: Configuration reloaded successfully\n"))
}

func (a *AdminServer) handleMetrics(w http.ResponseWriter, r *http.Request) {
	state := a.proxyHandler.GetState()
	if state == nil {
		http.Error(w, "Proxy state unavailable", http.StatusServiceUnavailable)
		return
	}

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

	out := ""
	out += "# HELP proxy_backend_latency_seconds Response latency percentiles per backend\n"
	out += "# TYPE proxy_backend_latency_seconds gauge\n"

	out += "# HELP proxy_backend_active_connections Current active connections per backend\n"
	out += "# TYPE proxy_backend_active_connections gauge\n"

	out += "# HELP proxy_backend_requests_total Total request count per backend\n"
	out += "# TYPE proxy_backend_requests_total counter\n"

	out += "# HELP proxy_backend_errors_total Total error count per backend\n"
	out += "# TYPE proxy_backend_errors_total counter\n"

	out += "# HELP proxy_backend_health_status Health status per backend (1 = healthy, 0 = unhealthy)\n"
	out += "# TYPE proxy_backend_health_status gauge\n"

	out += "# HELP proxy_circuit_breaker_state Circuit breaker state (0 = closed, 1 = half-open, 2 = open)\n"
	out += "# TYPE proxy_circuit_breaker_state gauge\n"

	for poolName, pool := range state.Pools {
		for _, b := range pool.Backends {
			stats := b.Stats()

			out += fmt.Sprintf("proxy_backend_latency_seconds{pool=\"%s\",backend=\"%s\",quantile=\"0.5\"} %.6f\n", poolName, stats.URL, stats.P50Sec)
			out += fmt.Sprintf("proxy_backend_latency_seconds{pool=\"%s\",backend=\"%s\",quantile=\"0.95\"} %.6f\n", poolName, stats.URL, stats.P95Sec)
			out += fmt.Sprintf("proxy_backend_latency_seconds{pool=\"%s\",backend=\"%s\",quantile=\"0.99\"} %.6f\n", poolName, stats.URL, stats.P99Sec)

			out += fmt.Sprintf("proxy_backend_active_connections{pool=\"%s\",backend=\"%s\"} %d\n", poolName, stats.URL, stats.ActiveConns)
			out += fmt.Sprintf("proxy_backend_requests_total{pool=\"%s\",backend=\"%s\"} %d\n", poolName, stats.URL, stats.TotalReqs)
			out += fmt.Sprintf("proxy_backend_errors_total{pool=\"%s\",backend=\"%s\"} %d\n", poolName, stats.URL, stats.TotalErrors)

			healthVal := 0
			if stats.Healthy {
				healthVal = 1
			}
			out += fmt.Sprintf("proxy_backend_health_status{pool=\"%s\",backend=\"%s\"} %d\n", poolName, stats.URL, healthVal)

			cbVal := 0
			switch stats.BreakerState {
			case "half-open":
				cbVal = 1
			case "open":
				cbVal = 2
			}
			out += fmt.Sprintf("proxy_circuit_breaker_state{pool=\"%s\",backend=\"%s\"} %d\n", poolName, stats.URL, cbVal)
		}
	}

	reqs, retries, tokens := state.RetryBudget.Stats()
	out += "\n# HELP proxy_retry_budget_total_requests Total incoming proxy requests\n"
	out += "# TYPE proxy_retry_budget_total_requests counter\n"
	out += fmt.Sprintf("proxy_retry_budget_total_requests %d\n", reqs)

	out += "# HELP proxy_retry_budget_total_retries Total retries performed\n"
	out += "# TYPE proxy_retry_budget_total_retries counter\n"
	out += fmt.Sprintf("proxy_retry_budget_total_retries %d\n", retries)

	out += "# HELP proxy_retry_budget_available_tokens Available retry tokens\n"
	out += "# TYPE proxy_retry_budget_available_tokens gauge\n"
	out += fmt.Sprintf("proxy_retry_budget_available_tokens %.2f\n", tokens)

	_, _ = w.Write([]byte(out))
}
