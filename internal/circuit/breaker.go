package circuit

import (
	"math"
	"sync"
	"sync/atomic"
	"time"

	"reverse-proxy/internal/config"
)

type State int32

const (
	StateClosed State = iota
	StateHalfOpen
	StateOpen
)

func (s State) String() string {
	switch s {
	case StateClosed:
		return "closed"
	case StateHalfOpen:
		return "half-open"
	case StateOpen:
		return "open"
	default:
		return "unknown"
	}
}

// AdaptiveBreaker implements a circuit breaker with latency distribution anomaly detection.
type AdaptiveBreaker struct {
	mu sync.Mutex

	enabled                 bool
	cooldown                time.Duration
	minRequests             int
	failureRateThreshold    float64
	latencyStdDevMultiplier float64

	state           int32 // atomic State
	openedAt        time.Time
	halfOpenProbing bool

	// Rolling metrics
	totalRequests  int
	failedRequests int

	// Sliding window reservoir of latencies in milliseconds
	latencies    []float64
	latencyIdx   int
	latencyCount int
}

const maxReservoirSize = 100

func NewAdaptiveBreaker(cfg config.CircuitBreakerConfig) *AdaptiveBreaker {
	return &AdaptiveBreaker{
		enabled:                 cfg.Enabled,
		cooldown:                cfg.Cooldown,
		minRequests:             cfg.MinRequests,
		failureRateThreshold:    cfg.FailureRateThreshold,
		latencyStdDevMultiplier: cfg.LatencyStdDevMultiplier,
		state:                   int32(StateClosed),
		latencies:               make([]float64, maxReservoirSize),
	}
}

// Allow checks if the circuit breaker permits a request to proceed.
func (cb *AdaptiveBreaker) Allow() bool {
	if !cb.enabled {
		return true
	}

	st := State(atomic.LoadInt32(&cb.state))
	if st == StateClosed {
		return true
	}

	cb.mu.Lock()
	defer cb.mu.Unlock()

	st = State(atomic.LoadInt32(&cb.state))
	if st == StateOpen {
		if time.Since(cb.openedAt) >= cb.cooldown {
			// Transition to Half-Open for probe
			atomic.StoreInt32(&cb.state, int32(StateHalfOpen))
			cb.halfOpenProbing = true
			return true
		}
		return false
	}

	if st == StateHalfOpen {
		if !cb.halfOpenProbing {
			cb.halfOpenProbing = true
			return true
		}
		// Only allow one probe at a time in Half-Open
		return false
	}

	return true
}

// RecordResult records the outcome and duration of a request.
func (cb *AdaptiveBreaker) RecordResult(err error, duration time.Duration) {
	if !cb.enabled {
		return
	}

	latencyMs := float64(duration.Microseconds()) / 1000.0
	isErr := err != nil

	cb.mu.Lock()
	defer cb.mu.Unlock()

	st := State(atomic.LoadInt32(&cb.state))

	// Store latency sample in circular buffer
	cb.latencies[cb.latencyIdx] = latencyMs
	cb.latencyIdx = (cb.latencyIdx + 1) % maxReservoirSize
	if cb.latencyCount < maxReservoirSize {
		cb.latencyCount++
	}

	cb.totalRequests++
	if isErr {
		cb.failedRequests++
	}

	// Calculate latency distribution metrics (mean & stddev)
	mean, stddev := cb.calcDistribution()

	// Check if this single latency is an extreme anomaly (> mean + k*stddev)
	isLatencyAnomaly := false
	if cb.latencyCount >= 10 && stddev > 0 {
		threshold := mean + (cb.latencyStdDevMultiplier * stddev)
		if latencyMs > threshold {
			isLatencyAnomaly = true
		}
	}

	if isLatencyAnomaly {
		cb.failedRequests++
	}

	if st == StateHalfOpen {
		cb.halfOpenProbing = false
		if isErr || isLatencyAnomaly {
			// Probe failed: trip back to Open
			cb.tripToOpen()
		} else {
			// Probe succeeded: recover to Closed
			cb.resetToClosed()
		}
		return
	}

	if st == StateClosed {
		if cb.totalRequests >= cb.minRequests {
			effectiveFailureRate := float64(cb.failedRequests) / float64(cb.totalRequests)
			if effectiveFailureRate >= cb.failureRateThreshold {
				cb.tripToOpen()
			}
		}
	}
}

func (cb *AdaptiveBreaker) calcDistribution() (mean float64, stddev float64) {
	if cb.latencyCount == 0 {
		return 0, 0
	}
	var sum float64
	for i := 0; i < cb.latencyCount; i++ {
		sum += cb.latencies[i]
	}
	mean = sum / float64(cb.latencyCount)

	var varianceSum float64
	for i := 0; i < cb.latencyCount; i++ {
		diff := cb.latencies[i] - mean
		varianceSum += diff * diff
	}
	stddev = math.Sqrt(varianceSum / float64(cb.latencyCount))
	return mean, stddev
}

func (cb *AdaptiveBreaker) tripToOpen() {
	atomic.StoreInt32(&cb.state, int32(StateOpen))
	cb.openedAt = time.Now()
	cb.totalRequests = 0
	cb.failedRequests = 0
}

func (cb *AdaptiveBreaker) resetToClosed() {
	atomic.StoreInt32(&cb.state, int32(StateClosed))
	cb.totalRequests = 0
	cb.failedRequests = 0
}

func (cb *AdaptiveBreaker) State() State {
	return State(atomic.LoadInt32(&cb.state))
}
