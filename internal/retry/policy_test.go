package retry

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"testing"
	"time"
)

// Deterministic random sources: always the top or bottom of [0, n).
func randMax(n int64) int64 { return n - 1 }
func randMin(int64) int64   { return 0 }

func TestCanRetry(t *testing.T) {
	tests := []struct {
		name    string
		max     int
		attempt int
		want    bool
	}{
		{"single attempt policy", 1, 1, false},
		{"zero max treated as 1", 0, 1, false},
		{"negative max treated as 1", -5, 1, false},
		{"first of three", 3, 1, true},
		{"second of three", 3, 2, true},
		{"last of three", 3, 3, false},
		{"beyond max", 3, 4, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Policy{MaxAttempts: tt.max}
			if got := p.CanRetry(tt.attempt); got != tt.want {
				t.Errorf("CanRetry(%d) with MaxAttempts=%d = %v, want %v", tt.attempt, tt.max, got, tt.want)
			}
		})
	}
	if NoRetry.CanRetry(1) {
		t.Error("NoRetry must not allow a retry")
	}
}

func TestCeilingExactValues(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: 10 * time.Second}
	want := map[int]time.Duration{
		-3: 1 * time.Second, // attempts below 1 clamp to 1
		0:  1 * time.Second,
		1:  1 * time.Second,
		2:  2 * time.Second,
		3:  4 * time.Second,
		4:  8 * time.Second,
		5:  10 * time.Second, // 16s capped
		6:  10 * time.Second,
	}
	for attempt, w := range want {
		if got := p.Ceiling(attempt); got != w {
			t.Errorf("Ceiling(%d) = %v, want %v", attempt, got, w)
		}
	}
}

func TestCeilingEdgePolicies(t *testing.T) {
	tests := []struct {
		name string
		p    Policy
		want time.Duration // for every attempt
	}{
		{"zero base", Policy{BaseDelay: 0, MaxDelay: time.Minute}, 0},
		{"zero max", Policy{BaseDelay: time.Second, MaxDelay: 0}, 0},
		{"negative base", Policy{BaseDelay: -time.Second, MaxDelay: time.Minute}, 0},
		{"base equals max", Policy{BaseDelay: time.Second, MaxDelay: time.Second}, time.Second},
		{"max below base (invalid) caps at max", Policy{BaseDelay: time.Minute, MaxDelay: time.Second}, time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, attempt := range []int{1, 2, 10, 100} {
				if got := tt.p.Ceiling(attempt); got != tt.want {
					t.Errorf("Ceiling(%d) = %v, want %v", attempt, got, tt.want)
				}
			}
		})
	}
}

// The overflow guard: huge attempt numbers must still be capped, never
// negative or wrapped.
func TestCeilingNoOverflow(t *testing.T) {
	policies := []Policy{
		{BaseDelay: time.Nanosecond, MaxDelay: time.Hour},
		{BaseDelay: time.Second, MaxDelay: time.Hour},
		{BaseDelay: time.Hour, MaxDelay: math.MaxInt64},
		{BaseDelay: 1, MaxDelay: math.MaxInt64},
	}
	attempts := []int{30, 31, 32, 33, 62, 63, 64, 65, 100, 1000, math.MaxInt}
	for _, p := range policies {
		for _, a := range attempts {
			got := p.Ceiling(a)
			if got <= 0 || got > p.MaxDelay {
				t.Errorf("%+v Ceiling(%d) = %v, want in (0, %v]", p, a, got, p.MaxDelay)
			}
		}
	}
	// With MaxDelay at the int64 limit, the exact power of two must survive
	// right up to the last shift that fits.
	p := Policy{BaseDelay: 1, MaxDelay: math.MaxInt64}
	if got, want := p.Ceiling(63), time.Duration(1<<62); got != want {
		t.Errorf("Ceiling(63) = %v, want %v", got, want)
	}
	if got := p.Ceiling(64); got != math.MaxInt64 {
		t.Errorf("Ceiling(64) = %v, want MaxInt64", got)
	}
}

// The upper bound of the jitter range grows with attempts until the cap,
// then stays flat. It never shrinks.
func TestCeilingMonotonic(t *testing.T) {
	p := Policy{BaseDelay: 100 * time.Millisecond, MaxDelay: 30 * time.Second}
	prev := time.Duration(0)
	for a := 1; a <= 200; a++ {
		c := p.Ceiling(a)
		if c < prev {
			t.Fatalf("Ceiling(%d) = %v < Ceiling(%d) = %v", a, c, a-1, prev)
		}
		prev = c
	}
	if prev != p.MaxDelay {
		t.Errorf("Ceiling(200) = %v, want cap %v", prev, p.MaxDelay)
	}
}

func TestDelayWithBounds(t *testing.T) {
	p := Policy{BaseDelay: time.Second, MaxDelay: 10 * time.Second}
	for a := 1; a <= 10; a++ {
		if got, want := p.DelayWith(a, randMax), p.Ceiling(a); got != want {
			t.Errorf("attempt %d: max random gives %v, want ceiling %v (range must be inclusive)", a, got, want)
		}
		if got := p.DelayWith(a, randMin); got != 0 {
			t.Errorf("attempt %d: min random gives %v, want 0", a, got)
		}
	}
}

func TestDelayWithZeroCeilingDoesNotCallRand(t *testing.T) {
	p := Policy{BaseDelay: 0, MaxDelay: time.Second}
	called := false
	got := p.DelayWith(3, func(int64) int64 { called = true; return 0 })
	if got != 0 || called {
		t.Errorf("got %v, rand called = %v; want 0 without calling rand", got, called)
	}
	// And with the real source: must not panic.
	if got := p.Delay(3); got != 0 {
		t.Errorf("Delay = %v, want 0", got)
	}
}

func TestDelayWithMaxInt64Ceiling(t *testing.T) {
	p := Policy{BaseDelay: 1, MaxDelay: math.MaxInt64}
	var gotN int64
	p.DelayWith(1000, func(n int64) int64 { gotN = n; return n - 1 })
	if gotN != math.MaxInt64 {
		t.Errorf("rand called with n = %d, want MaxInt64 (no c+1 overflow)", gotN)
	}
}

// Property check with real randomness: every delay is within [0, ceiling],
// and the spread actually covers the range (it isn't stuck at one value).
func TestDelayRandomProperty(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2)) // seeded: failures are reproducible
	p := Policy{BaseDelay: 50 * time.Millisecond, MaxDelay: 5 * time.Second}
	for a := 1; a <= 20; a++ {
		c := p.Ceiling(a)
		lo, hi := c, time.Duration(0)
		for range 2000 {
			d := p.DelayWith(a, r.Int64N)
			if d < 0 || d > c {
				t.Fatalf("attempt %d: delay %v outside [0, %v]", a, d, c)
			}
			lo, hi = min(lo, d), max(hi, d)
		}
		if lo > c/10 || hi < c-c/10 {
			t.Errorf("attempt %d: delays span [%v, %v], expected to cover most of [0, %v]", a, lo, hi, c)
		}
	}
}

func TestPermanent(t *testing.T) {
	base := errors.New("bad input")

	tests := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"plain error", base, false},
		{"plain wrapped", fmt.Errorf("step: %w", base), false},
		{"permanent", Permanent(base), true},
		{"wrapped once", fmt.Errorf("handler: %w", Permanent(base)), true},
		{"wrapped twice", fmt.Errorf("task x: %w", fmt.Errorf("handler: %w", Permanent(base))), true},
		{"joined", errors.Join(errors.New("other"), Permanent(base)), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsPermanent(tt.err); got != tt.want {
				t.Errorf("IsPermanent(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}

	if Permanent(nil) != nil {
		t.Error("Permanent(nil) must be nil, not a non-nil error holding nil")
	}

	// The original error stays reachable through the marker.
	wrapped := fmt.Errorf("handler: %w", Permanent(base))
	if !errors.Is(wrapped, base) {
		t.Error("errors.Is must see through PermanentError to the original")
	}
	if got, want := Permanent(base).Error(), "permanent: bad input"; got != want {
		t.Errorf("Error() = %q, want %q", got, want)
	}
}
