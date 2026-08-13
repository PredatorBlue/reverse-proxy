package backend

import (
	"net/url"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"reverse-proxy/internal/circuit"
	"reverse-proxy/internal/config"
)

const maxLatencyReservoir = 200

type Backend struct {
	URL    *url.URL
	Weight int

	healthy           atomic.Bool
	activeConnections atomic.Int64
	totalRequests     atomic.Uint64
	totalErrors       atomic.Uint64
	status2xx         atomic.Uint64
	status3xx         atomic.Uint64
	status4xx         atomic.Uint64
	status5xx         atomic.Uint64

	// EWMA Latency in milliseconds
	ewmaMs    atomic.Uint64 // stored as float64 bits or scaled int (micros)
	ewmaAlpha float64

	// Reservoir for percentile calculations
	mu               sync.RWMutex
	latencyReservoir []float64 // ms
	reservoirIdx     int
	reservoirSize    int

	Breaker *circuit.AdaptiveBreaker
}

func NewBackend(cfg config.BackendConfig, cbCfg config.CircuitBreakerConfig) (*Backend, error) {
	u, err := url.Parse(cfg.URL)
	if err != nil {
		return nil, err
	}
	weight := cfg.Weight
	if weight <= 0 {
		weight = 1
	}

	b := &Backend{
		URL:              u,
		Weight:           weight,
		ewmaAlpha:        0.15,
		latencyReservoir: make([]float64, maxLatencyReservoir),
		Breaker:          circuit.NewAdaptiveBreaker(cbCfg),
	}
	b.healthy.Store(true) // assume healthy initially
	b.setEWMA(1.0)        // initial 1ms baseline
	return b, nil
}

func (b *Backend) IsHealthy() bool {
	if !b.healthy.Load() {
		return false
	}
	return b.Breaker.Allow()
}

func (b *Backend) SetHealthy(h bool) {
	b.healthy.Store(h)
}

func (b *Backend) IncConn() {
	b.activeConnections.Add(1)
}

func (b *Backend) DecConn() {
	b.activeConnections.Add(-1)
}

func (b *Backend) ActiveConns() int64 {
	return b.activeConnections.Load()
}

func (b *Backend) RecordResponse(statusCode int, duration time.Duration, err error) {
	b.totalRequests.Add(1)
	latencyMs := float64(duration.Microseconds()) / 1000.0

	if err != nil || statusCode >= 500 {
		b.totalErrors.Add(1)
	}

	switch {
	case statusCode >= 200 && statusCode < 300:
		b.status2xx.Add(1)
	case statusCode >= 300 && statusCode < 400:
		b.status3xx.Add(1)
	case statusCode >= 400 && statusCode < 500:
		b.status4xx.Add(1)
	case statusCode >= 500:
		b.status5xx.Add(1)
	}

	// Update EWMA
	b.updateEWMA(latencyMs)

	// Record in percentile reservoir
	b.mu.Lock()
	b.latencyReservoir[b.reservoirIdx] = latencyMs
	b.reservoirIdx = (b.reservoirIdx + 1) % maxLatencyReservoir
	if b.reservoirSize < maxLatencyReservoir {
		b.reservoirSize++
	}
	b.mu.Unlock()

	// Update Circuit Breaker
	b.Breaker.RecordResult(err, duration)
}

func (b *Backend) updateEWMA(sampleMs float64) {
	for {
		oldBits := b.ewmaMs.Load()
		oldVal := float64(oldBits) / 1000.0
		newVal := b.ewmaAlpha*sampleMs + (1.0-b.ewmaAlpha)*oldVal
		newBits := uint64(newVal * 1000.0)
		if b.ewmaMs.CompareAndSwap(oldBits, newBits) {
			break
		}
	}
}

func (b *Backend) setEWMA(ms float64) {
	b.ewmaMs.Store(uint64(ms * 1000.0))
}

func (b *Backend) EWMA() float64 {
	return float64(b.ewmaMs.Load()) / 1000.0
}

// Percentiles calculates p50, p95, p99 latency in seconds.
func (b *Backend) Percentiles() (p50 float64, p95 float64, p99 float64) {
	b.mu.RLock()
	if b.reservoirSize == 0 {
		b.mu.RUnlock()
		return 0, 0, 0
	}
	samples := make([]float64, b.reservoirSize)
	copy(samples, b.latencyReservoir[:b.reservoirSize])
	b.mu.RUnlock()

	sort.Float64s(samples)

	calc := func(p float64) float64 {
		idx := int(p * float64(len(samples)))
		if idx >= len(samples) {
			idx = len(samples) - 1
		}
		// Return in seconds for Prometheus standards
		return samples[idx] / 1000.0
	}

	return calc(0.50), calc(0.95), calc(0.99)
}

func (b *Backend) Stats() BackendStats {
	p50, p95, p99 := b.Percentiles()
	return BackendStats{
		URL:          b.URL.String(),
		Healthy:      b.healthy.Load(),
		ActiveConns:  b.activeConnections.Load(),
		TotalReqs:    b.totalRequests.Load(),
		TotalErrors:  b.totalErrors.Load(),
		Status2xx:    b.status2xx.Load(),
		Status3xx:    b.status3xx.Load(),
		Status4xx:    b.status4xx.Load(),
		Status5xx:    b.status5xx.Load(),
		EWMAMs:       b.EWMA(),
		P50Sec:       p50,
		P95Sec:       p95,
		P99Sec:       p99,
		BreakerState: b.Breaker.State().String(),
	}
}

type BackendStats struct {
	URL          string  `json:"url"`
	Healthy      bool    `json:"healthy"`
	ActiveConns  int64   `json:"active_conns"`
	TotalReqs    uint64  `json:"total_reqs"`
	TotalErrors  uint64  `json:"total_errors"`
	Status2xx    uint64  `json:"status_2xx"`
	Status3xx    uint64  `json:"status_3xx"`
	Status4xx    uint64  `json:"status_4xx"`
	Status5xx    uint64  `json:"status_5xx"`
	EWMAMs       float64 `json:"ewma_ms"`
	P50Sec       float64 `json:"p50_sec"`
	P95Sec       float64 `json:"p95_sec"`
	P99Sec       float64 `json:"p99_sec"`
	BreakerState string  `json:"breaker_state"`
}
