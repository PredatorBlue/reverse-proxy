package loadbalancer

import (
	"context"
	"sync/atomic"

	"reverse-proxy/internal/backend"
)

type RoundRobin struct {
	counter atomic.Uint64
}

func NewRoundRobin() *RoundRobin {
	return &RoundRobin{}
}

func (rr *RoundRobin) Select(ctx context.Context, pool *backend.Pool) (*backend.Backend, error) {
	healthy := pool.HealthyBackends()
	if len(healthy) == 0 {
		// Fallback: check if any backend exists even if circuit open
		if len(pool.Backends) == 0 {
			return nil, ErrNoHealthyBackends
		}
		healthy = pool.Backends
	}

	idx := rr.counter.Add(1) - 1
	selected := healthy[idx%uint64(len(healthy))]
	return selected, nil
}
