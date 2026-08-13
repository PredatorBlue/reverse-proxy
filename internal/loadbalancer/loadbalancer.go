package loadbalancer

import (
	"context"
	"errors"

	"reverse-proxy/internal/backend"
)

var ErrNoHealthyBackends = errors.New("no healthy backends available in pool")

// Balancer is the common interface for load balancing strategies.
type Balancer interface {
	Select(ctx context.Context, pool *backend.Pool) (*backend.Backend, error)
}

// NewBalancer instantiates the appropriate balancer strategy based on strategy name.
func NewBalancer(strategy string) Balancer {
	switch strategy {
	case "p2c":
		return NewP2C()
	case "ewma":
		return NewEWMA()
	case "round-robin":
		fallthrough
	default:
		return NewRoundRobin()
	}
}
