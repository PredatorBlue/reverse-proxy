package resilience

import (
	"sync"
	"sync/atomic"
)

// RetryBudget manages retry caps as a percentage of total incoming traffic.
type RetryBudget struct {
	mu sync.Mutex

	maxRatio float64 // e.g., 0.20 for max 20% retries

	totalRequests atomic.Uint64
	totalRetries  atomic.Uint64

	tokens     float64
	maxTokens  float64
	tokenCost  float64
	tokenYield float64
}

func NewRetryBudget(maxRatio float64) *RetryBudget {
	if maxRatio <= 0 || maxRatio > 1.0 {
		maxRatio = 0.20
	}
	// Initial token capacity allows burst retries up to 10
	maxTokens := 10.0
	return &RetryBudget{
		maxRatio:   maxRatio,
		tokens:     maxTokens,
		maxTokens:  maxTokens,
		tokenCost:  1.0,
		tokenYield: maxRatio, // e.g. 0.2 tokens per successful non-retry request
	}
}

// RecordRequest records a fresh incoming request and adds to the retry token budget.
func (rb *RetryBudget) RecordRequest() {
	rb.totalRequests.Add(1)

	rb.mu.Lock()
	defer rb.mu.Unlock()

	rb.tokens += rb.tokenYield
	if rb.tokens > rb.maxTokens {
		rb.tokens = rb.maxTokens
	}
}

// CanRetry checks whether a retry is allowed under the current budget.
func (rb *RetryBudget) CanRetry() bool {
	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.tokens >= rb.tokenCost {
		return true
	}
	return false
}

// RecordRetry consumes tokens if a retry was executed.
func (rb *RetryBudget) RecordRetry() {
	rb.totalRetries.Add(1)

	rb.mu.Lock()
	defer rb.mu.Unlock()

	if rb.tokens >= rb.tokenCost {
		rb.tokens -= rb.tokenCost
	} else {
		rb.tokens = 0
	}
}

func (rb *RetryBudget) Stats() (totalReq uint64, totalRetries uint64, availableTokens float64) {
	rb.mu.Lock()
	tok := rb.tokens
	rb.mu.Unlock()
	return rb.totalRequests.Load(), rb.totalRetries.Load(), tok
}
