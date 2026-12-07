package infer

import (
	"cmp"
	"errors"
	"sync"
	"time"
)

// ErrCircuitOpen is returned immediately when a capability circuit breaker is open.
var ErrCircuitOpen = errors.New("infer: circuit breaker is open")

// BreakerState represents the state of a per-capability circuit breaker.
type BreakerState string

const (
	StateClosed   BreakerState = "closed"
	StateOpen     BreakerState = "open"
	StateHalfOpen BreakerState = "half_open"
)

// BreakerSnapshot is exported to the admin console dashboard.
type BreakerSnapshot struct {
	Name        string       `json:"name"`
	State       BreakerState `json:"state"`
	Failures    int          `json:"failures"`
	LastError   string       `json:"last_error,omitempty"`
	OpenUntil   time.Time    `json:"open_until,omitempty"`
	TotalCalls  int64        `json:"total_calls"`
	TotalErrors int64        `json:"total_errors"`
}

// CircuitBreaker implements 3 consecutive failures -> Open (30s) -> Half-Open single probe.
type CircuitBreaker struct {
	mu               sync.Mutex
	failureThreshold int
	openDuration     time.Duration
	probeInFlight    bool
	snap             BreakerSnapshot
}

func NewCircuitBreaker(name string, failureThreshold int, openDuration time.Duration) *CircuitBreaker {
	return &CircuitBreaker{
		failureThreshold: cmp.Or(max(failureThreshold, 0), 3),
		openDuration:     cmp.Or(max(openDuration, 0), 30*time.Second),
		snap:             BreakerSnapshot{Name: name, State: StateClosed},
	}
}

// Allow checks if a call may proceed.
func (cb *CircuitBreaker) Allow() error {
	cb.mu.Lock()
	defer cb.mu.Unlock()

	if cb.snap.State == StateOpen {
		if time.Now().Before(cb.snap.OpenUntil) {
			return ErrCircuitOpen
		}
		cb.snap.State = StateHalfOpen
	}
	if cb.snap.State == StateHalfOpen {
		if cb.probeInFlight {
			return ErrCircuitOpen
		}
		cb.probeInFlight = true
	}
	cb.snap.TotalCalls++
	return nil
}

// AbortProbe releases a half-open probe slot without altering breaker state or failure counts.
func (cb *CircuitBreaker) AbortProbe() {
	cb.mu.Lock()
	cb.probeInFlight = false
	cb.mu.Unlock()
}

// Record records the outcome of a call that passed Allow().
func (cb *CircuitBreaker) Record(err error) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if err == nil {
		cb.snap.State, cb.snap.Failures, cb.snap.LastError, cb.probeInFlight = StateClosed, 0, "", false
		return
	}
	cb.recordFailureLocked(err, false, cb.openDuration)
}

// Trip immediately opens the breaker for at least cooldown (e.g. on HTTP 503 unified-memory exhaustion).
func (cb *CircuitBreaker) Trip(err error, cooldown time.Duration) {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	cb.recordFailureLocked(err, true, cooldown)
}

func (cb *CircuitBreaker) recordFailureLocked(err error, forceOpen bool, cooldown time.Duration) {
	cb.snap.TotalErrors++
	if err != nil {
		cb.snap.LastError = err.Error()
	}
	cb.snap.Failures++
	cb.probeInFlight = false
	if forceOpen || cb.snap.State == StateHalfOpen || cb.snap.Failures >= cb.failureThreshold {
		cb.snap.State = StateOpen
		until := time.Now().Add(max(cooldown, cb.openDuration))
		if !forceOpen || until.After(cb.snap.OpenUntil) {
			cb.snap.OpenUntil = until
		}
	}
}

// RemainingCooldown returns how long the breaker remains open before half-open probing.
func (cb *CircuitBreaker) RemainingCooldown() time.Duration {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	if cb.snap.State != StateOpen {
		return 0
	}
	return max(0, time.Until(cb.snap.OpenUntil))
}

// Snapshot returns the current diagnostic snapshot.
func (cb *CircuitBreaker) Snapshot() BreakerSnapshot {
	cb.mu.Lock()
	defer cb.mu.Unlock()
	s := cb.snap
	if s.State == StateOpen && time.Now().After(s.OpenUntil) {
		s.State = StateHalfOpen
	}
	return s
}
