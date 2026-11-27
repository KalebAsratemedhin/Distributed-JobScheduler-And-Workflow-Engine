package retry

import (
	"math"
	"math/rand/v2"
	"time"
)

// Policy is how one task is retried. It is plain data so it can be stored
// with the task row.
type Policy struct {
	// MaxAttempts counts the first attempt too, so 1 means "never retry".
	// Values below 1 are treated as 1.
	MaxAttempts int

	// BaseDelay is the backoff ceiling after the first failure. It doubles
	// with each further failure.
	BaseDelay time.Duration

	// MaxDelay caps the ceiling. With full jitter, no delay ever exceeds it.
	MaxDelay time.Duration
}

// NoRetry is the policy for a task that specifies none: one attempt, no retries.
var NoRetry = Policy{MaxAttempts: 1}

// CanRetry reports whether another attempt is allowed after attempt
// (1-based) failed. It ignores the error kind; check IsPermanent separately.
func (p Policy) CanRetry(attempt int) bool {
	return attempt < max(p.MaxAttempts, 1)
}

// Ceiling is the largest delay that may follow failed attempt N:
//
//	min(MaxDelay, BaseDelay * 2^(N-1))
//
// so with BaseDelay=1s: attempt 1 -> 1s, 2 -> 2s, 3 -> 4s, ... capped at
// MaxDelay. Attempts below 1 are treated as 1. It never overflows and never
// returns a negative duration.
func (p Policy) Ceiling(attempt int) time.Duration {
	base, maxD := p.BaseDelay, p.MaxDelay
	if base <= 0 || maxD <= 0 {
		return 0
	}

	k := max(attempt, 1) - 1 // exponent: number of doublings

	// base * 2^k overflows int64 for large k, wrapping to garbage or a
	// negative number. So compare before multiplying:
	//
	//	base * 2^k > maxD   <=>   base > maxD / 2^k   (= maxD >> k)
	//
	// The right-hand form can't overflow. k >= 63 would shift every bit
	// out, so any positive base is "too big" there and we cap directly.
	if k >= 63 || base > maxD>>k {
		return maxD
	}
	return base << k
}

// Delay returns a full-jitter delay to wait after failed attempt N: a
// uniformly random duration in [0, Ceiling(N)]. It is safe for concurrent
// use.
func (p Policy) Delay(attempt int) time.Duration {
	return p.DelayWith(attempt, rand.Int64N)
}

// DelayWith is Delay with an injected random source. int64n(n) must return a
// value in [0, n) for n > 0, like math/rand/v2.Int64N. Tests pass a
// deterministic function here.
//
// Don't pass a shared *rand.Rand's method from many goroutines: *rand.Rand is
// not safe for concurrent use. The package-level rand.Int64N (what Delay
// uses) is.
func (p Policy) DelayWith(attempt int, int64n func(n int64) int64) time.Duration {
	c := p.Ceiling(attempt)
	if c <= 0 {
		return 0 // rand.Int64N panics on n <= 0
	}

	// We want [0, c] inclusive, i.e. int64n(c+1). c+1 overflows only when
	// c is MaxInt64; giving up one nanosecond of range there is fine.
	n := int64(c)
	if n < math.MaxInt64 {
		n++
	}
	return time.Duration(int64n(n))
}
