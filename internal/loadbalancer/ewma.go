package loadbalancer

import (
	"context"

	"reverse-proxy/internal/backend"
)

type EWMA struct{}

func NewEWMA() *EWMA {
	return &EWMA{}
}

func (e *EWMA) Select(ctx context.Context, pool *backend.Pool) (*backend.Backend, error) {
	healthy := pool.HealthyBackends()
	if len(healthy) == 0 {
		if len(pool.Backends) == 0 {
			return nil, ErrNoHealthyBackends
		}
		healthy = pool.Backends
	}

	if len(healthy) == 1 {
		return healthy[0], nil
	}

	var best *backend.Backend
	bestScore := -1.0

	for _, b := range healthy {
		ewmaMs := b.EWMA()
		activeConns := float64(b.ActiveConns())

		// Score inflates latency by current active connections
		score := (ewmaMs + 0.1) * (1.0 + activeConns)

		if best == nil || score < bestScore {
			best = b
			bestScore = score
		}
	}

	if best == nil {
		return nil, ErrNoHealthyBackends
	}
	return best, nil
}
