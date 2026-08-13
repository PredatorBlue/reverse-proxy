package loadbalancer

import (
	"context"
	"math/rand"
	"sync"
	"time"

	"reverse-proxy/internal/backend"
)

type P2C struct {
	mu  sync.Mutex
	rng *rand.Rand
}

func NewP2C() *P2C {
	return &P2C{
		rng: rand.New(rand.NewSource(time.Now().UnixNano())),
	}
}

func (p *P2C) Select(ctx context.Context, pool *backend.Pool) (*backend.Backend, error) {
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

	p.mu.Lock()
	i := p.rng.Intn(len(healthy))
	j := p.rng.Intn(len(healthy) - 1)
	if j >= i {
		j++
	}
	p.mu.Unlock()

	b1 := healthy[i]
	b2 := healthy[j]

	// Score combines active connections and EWMA latency
	score1 := float64(b1.ActiveConns()+1) * (b1.EWMA() + 0.1)
	score2 := float64(b2.ActiveConns()+1) * (b2.EWMA() + 0.1)

	if score1 <= score2 {
		return b1, nil
	}
	return b2, nil
}
