package backend

import (
	"context"
	"net/http"
	"sync"
	"time"

	"reverse-proxy/internal/config"
)

type Pool struct {
	Name        string
	Strategy    string
	Backends    []*Backend
	HealthCheck config.HealthCheckConfig

	cancelFunc context.CancelFunc
	wg         sync.WaitGroup
	httpClient *http.Client
}

func NewPool(cfg config.PoolConfig) (*Pool, error) {
	backends := make([]*Backend, 0, len(cfg.Backends))
	for _, bCfg := range cfg.Backends {
		b, err := NewBackend(bCfg, cfg.CircuitBreaker)
		if err != nil {
			return nil, err
		}
		backends = append(backends, b)
	}

	p := &Pool{
		Name:        cfg.Name,
		Strategy:    cfg.Strategy,
		Backends:    backends,
		HealthCheck: cfg.HealthCheck,
		httpClient: &http.Client{
			Timeout: cfg.HealthCheck.Timeout,
		},
	}

	return p, nil
}

// StartHealthChecks starts active health checking for all backends in the pool.
func (p *Pool) StartHealthChecks(ctx context.Context) {
	if !p.HealthCheck.Enabled {
		return
	}

	ctx, cancel := context.WithCancel(ctx)
	p.cancelFunc = cancel

	for _, b := range p.Backends {
		p.wg.Add(1)
		go p.runHealthCheckWorker(ctx, b)
	}
}

// StopHealthChecks stops all active health check workers cleanly.
func (p *Pool) StopHealthChecks() {
	if p.cancelFunc != nil {
		p.cancelFunc()
		p.wg.Wait()
	}
}

func (p *Pool) runHealthCheckWorker(ctx context.Context, b *Backend) {
	defer p.wg.Done()

	ticker := time.NewTicker(p.HealthCheck.Interval)
	defer ticker.Stop()

	consecutiveSuccess := 0
	consecutiveFailures := 0

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			checkURL := b.URL.String() + p.HealthCheck.Path
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, checkURL, nil)
			if err != nil {
				continue
			}

			resp, err := p.httpClient.Do(req)
			healthy := err == nil && resp.StatusCode >= 200 && resp.StatusCode < 400
			if resp != nil {
				resp.Body.Close()
			}

			if healthy {
				consecutiveSuccess++
				consecutiveFailures = 0
				if consecutiveSuccess >= p.HealthCheck.HealthyThreshold {
					b.SetHealthy(true)
				}
			} else {
				consecutiveFailures++
				consecutiveSuccess = 0
				if consecutiveFailures >= p.HealthCheck.UnhealthyThreshold {
					b.SetHealthy(false)
				}
			}
		}
	}
}

// HealthyBackends returns all currently healthy backends.
func (p *Pool) HealthyBackends() []*Backend {
	healthy := make([]*Backend, 0, len(p.Backends))
	for _, b := range p.Backends {
		if b.IsHealthy() {
			healthy = append(healthy, b)
		}
	}
	return healthy
}
