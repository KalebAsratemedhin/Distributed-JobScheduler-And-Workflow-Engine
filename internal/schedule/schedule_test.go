package schedule

import (
	"slices"
	"testing"
	"time"
)

// at is a UTC time on 2026-03-02 (a Monday).
func at(h, m, s int) time.Time {
	return time.Date(2026, 3, 2, h, m, s, 0, time.UTC)
}

func mustParse(t *testing.T, expr string) Cron {
	t.Helper()
	c, err := Parse(expr)
	if err != nil {
		t.Fatalf("Parse(%q): %v", expr, err)
	}
	return c
}

func TestParse(t *testing.T) {
	valid := []string{
		"0 9 * * *",     // 5 fields
		"*/5 * * * * *", // optional seconds
		"0 9 * * 1-5",   // weekdays
		"@hourly",       // descriptor
		"@every 10s",    // fixed interval
		"CRON_TZ=Europe/Berlin 0 9 * * *",
	}
	for _, e := range valid {
		if _, err := Parse(e); err != nil {
			t.Errorf("Parse(%q): %v", e, err)
		}
	}
	invalid := []string{
		"",
		"not cron",
		"61 * * * *", // minute out of range
		"* * * *",    // too few fields
		"0 0 30 2 *", // February 30th: never fires
		"CRON_TZ=Nowhere/Atlantis 0 9 * * *",
	}
	for _, e := range invalid {
		if _, err := Parse(e); err == nil {
			t.Errorf("Parse(%q) succeeded, want error", e)
		}
	}
}

func TestNextIsStrictlyAfterAndUTC(t *testing.T) {
	c := mustParse(t, "0 9 * * *")
	// Exactly on a fire time: the next one is a day later, not the same.
	if got, want := c.Next(at(9, 0, 0)), at(9, 0, 0).AddDate(0, 0, 1); !got.Equal(want) {
		t.Errorf("Next(09:00) = %v, want %v", got, want)
	}
	// An input in another zone is the same instant; the result is UTC.
	tokyo := time.FixedZone("JST", 9*3600)
	got := c.Next(at(8, 0, 0).In(tokyo))
	if !got.Equal(at(9, 0, 0)) || got.Location() != time.UTC {
		t.Errorf("Next(08:00Z as JST) = %v, want 09:00 UTC", got)
	}
}

func TestParseCatchUp(t *testing.T) {
	for in, want := range map[string]CatchUp{"": CatchUpAll, "all": CatchUpAll, "latest": CatchUpLatest, "skip": CatchUpSkip} {
		if got, err := ParseCatchUp(in); err != nil || got != want {
			t.Errorf("ParseCatchUp(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
	if _, err := ParseCatchUp("ALL"); err == nil {
		t.Error("ParseCatchUp(ALL) succeeded; policies are case-sensitive")
	}
}

func TestDue(t *testing.T) {
	everyMin := mustParse(t, "* * * * *")
	lim := Limits{Grace: 90 * time.Second, MaxFires: 100, MaxScan: 10_000}

	tests := []struct {
		name        string
		c           Cron
		last, now   time.Time
		policy      CatchUp
		lim         Limits
		wantFire    []time.Time
		wantSkipped int
		wantLast    time.Time
		wantNext    time.Time
	}{
		{
			name: "nothing due yet", c: everyMin, policy: CatchUpAll, lim: lim,
			last: at(9, 0, 0), now: at(9, 0, 59),
			wantLast: at(9, 0, 0), wantNext: at(9, 1, 0),
		},
		{
			name: "one due, fired on time", c: everyMin, policy: CatchUpAll, lim: lim,
			last: at(9, 0, 0), now: at(9, 1, 0),
			wantFire: []time.Time{at(9, 1, 0)},
			wantLast: at(9, 1, 0), wantNext: at(9, 2, 0),
		},
		{
			name: "fired late: the logical time, not now", c: everyMin, policy: CatchUpAll, lim: lim,
			last: at(9, 0, 0), now: at(9, 1, 41),
			wantFire: []time.Time{at(9, 1, 0)},
			wantLast: at(9, 1, 0), wantNext: at(9, 2, 0),
		},
		{
			name: "last_fired_for itself is not fired again", c: everyMin, policy: CatchUpAll, lim: lim,
			last: at(9, 1, 0), now: at(9, 1, 0),
			wantLast: at(9, 1, 0), wantNext: at(9, 2, 0),
		},
		{
			name: "all: every missed time, oldest first", c: everyMin, policy: CatchUpAll, lim: lim,
			last: at(9, 0, 0), now: at(9, 4, 30),
			wantFire: []time.Time{at(9, 1, 0), at(9, 2, 0), at(9, 3, 0), at(9, 4, 0)},
			wantLast: at(9, 4, 0), wantNext: at(9, 5, 0),
		},
		{
			name: "latest: only the newest", c: everyMin, policy: CatchUpLatest, lim: lim,
			last: at(9, 0, 0), now: at(9, 4, 30),
			wantFire: []time.Time{at(9, 4, 0)}, wantSkipped: 3,
			wantLast: at(9, 4, 0), wantNext: at(9, 5, 0),
		},
		{
			name: "latest: nothing due", c: everyMin, policy: CatchUpLatest, lim: lim,
			last: at(9, 0, 0), now: at(9, 0, 30),
			wantLast: at(9, 0, 0), wantNext: at(9, 1, 0),
		},
		{
			name: "skip: only times within grace", c: everyMin, policy: CatchUpSkip, lim: lim,
			last: at(9, 0, 0), now: at(9, 4, 30), // grace 90s: 09:03 and 09:04 are on time
			wantFire: []time.Time{at(9, 3, 0), at(9, 4, 0)}, wantSkipped: 2,
			wantLast: at(9, 4, 0), wantNext: at(9, 5, 0),
		},
		{
			name: "skip: exactly grace late still fires", c: everyMin, policy: CatchUpSkip, lim: lim,
			last: at(9, 0, 0), now: at(9, 2, 30),
			wantFire: []time.Time{at(9, 1, 0), at(9, 2, 0)},
			wantLast: at(9, 2, 0), wantNext: at(9, 3, 0),
		},
		{
			name: "skip: everything too late", c: mustParse(t, "0 9 * * *"), policy: CatchUpSkip, lim: lim,
			last: at(8, 0, 0), now: at(15, 0, 0),
			wantSkipped: 1,
			wantLast:    at(9, 0, 0), wantNext: at(9, 0, 0).AddDate(0, 0, 1),
		},
		{
			name: "all: MaxFires caps a batch, the rest stays due", c: everyMin, policy: CatchUpAll,
			lim:  Limits{MaxFires: 2, MaxScan: 10_000},
			last: at(9, 0, 0), now: at(9, 4, 30),
			wantFire: []time.Time{at(9, 1, 0), at(9, 2, 0)},
			wantLast: at(9, 2, 0), wantNext: at(9, 3, 0),
		},
		{
			name: "latest: MaxScan stops mid-backlog, skips the chunk", c: everyMin, policy: CatchUpLatest,
			lim:  Limits{MaxFires: 100, MaxScan: 3},
			last: at(9, 0, 0), now: at(9, 10, 0),
			wantSkipped: 3,
			wantLast:    at(9, 3, 0), wantNext: at(9, 4, 0),
		},
		{
			name: "all: MaxScan with no fires-cap", c: everyMin, policy: CatchUpAll,
			lim:  Limits{MaxFires: 100, MaxScan: 3},
			last: at(9, 0, 0), now: at(9, 10, 0),
			wantFire: []time.Time{at(9, 1, 0), at(9, 2, 0), at(9, 3, 0)},
			wantLast: at(9, 3, 0), wantNext: at(9, 4, 0),
		},
		{
			name: "@every is a grid anchored at last_fired_for", c: mustParse(t, "@every 10s"), policy: CatchUpAll, lim: lim,
			last: at(9, 0, 3), now: at(9, 0, 30),
			wantFire: []time.Time{at(9, 0, 13), at(9, 0, 23)},
			wantLast: at(9, 0, 23), wantNext: at(9, 0, 33),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := Due(tt.c, tt.last, tt.now, tt.policy, tt.lim)
			if !slices.EqualFunc(p.Fire, tt.wantFire, time.Time.Equal) {
				t.Errorf("Fire = %v, want %v", p.Fire, tt.wantFire)
			}
			if p.Skipped != tt.wantSkipped {
				t.Errorf("Skipped = %d, want %d", p.Skipped, tt.wantSkipped)
			}
			if !p.LastFiredFor.Equal(tt.wantLast) {
				t.Errorf("LastFiredFor = %v, want %v", p.LastFiredFor, tt.wantLast)
			}
			if !p.Next.Equal(tt.wantNext) {
				t.Errorf("Next = %v, want %v", p.Next, tt.wantNext)
			}
		})
	}
}

// Draining a long outage call by call, the way the leader loop does,
// fires every missed time exactly once, never moves backwards, and ends
// caught up.
func TestDueDrainsLongOutage(t *testing.T) {
	c := mustParse(t, "*/10 * * * * *") // every 10 s
	last := at(0, 0, 0)
	now := at(6, 0, 0) // six hours down: 2160 missed fires
	lim := Limits{MaxFires: 100, MaxScan: 10_000}

	var all []time.Time
	for calls := 0; ; calls++ {
		if calls > 100 {
			t.Fatal("did not converge")
		}
		p := Due(c, last, now, CatchUpAll, lim)
		if len(p.Fire) > lim.MaxFires {
			t.Fatalf("call %d returned %d fires, cap is %d", calls, len(p.Fire), lim.MaxFires)
		}
		if p.LastFiredFor.Before(last) {
			t.Fatalf("LastFiredFor moved backwards: %v -> %v", last, p.LastFiredFor)
		}
		all = append(all, p.Fire...)
		last = p.LastFiredFor
		if p.Next.After(now) {
			break
		}
	}
	if len(all) != 2160 {
		t.Fatalf("fired %d times, want 2160", len(all))
	}
	for i, f := range all {
		if want := at(0, 0, 10).Add(time.Duration(i) * 10 * time.Second); !f.Equal(want) {
			t.Fatalf("fire %d = %v, want %v (duplicate or gap)", i, f, want)
		}
	}
}

// Same outage with "latest" and a small scan cap: chunks are skipped until
// the last one, which fires the single newest time.
func TestDueLatestDrainsWithScanCap(t *testing.T) {
	c := mustParse(t, "*/10 * * * * *")
	last, now := at(0, 0, 0), at(6, 0, 5)
	lim := Limits{MaxFires: 100, MaxScan: 500}

	var fired []time.Time
	skipped := 0
	for calls := 0; ; calls++ {
		if calls > 20 {
			t.Fatal("did not converge")
		}
		p := Due(c, last, now, CatchUpLatest, lim)
		fired = append(fired, p.Fire...)
		skipped += p.Skipped
		last = p.LastFiredFor
		if p.Next.After(now) {
			break
		}
	}
	if len(fired) != 1 || !fired[0].Equal(at(6, 0, 0)) {
		t.Errorf("fired %v, want only 06:00:00", fired)
	}
	if skipped != 2159 {
		t.Errorf("skipped %d, want 2159", skipped)
	}
}

// With CRON_TZ, "9am" follows the zone's wall clock across a DST change:
// the UTC instant moves by an hour. Europe/Berlin springs forward on
// 2026-03-29.
func TestDueAcrossDST(t *testing.T) {
	c := mustParse(t, "CRON_TZ=Europe/Berlin 0 9 * * *")
	last := time.Date(2026, 3, 27, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 3, 31, 12, 0, 0, 0, time.UTC)
	p := Due(c, last, now, CatchUpAll, DefaultLimits)
	want := []time.Time{
		time.Date(2026, 3, 28, 8, 0, 0, 0, time.UTC), // CET  (UTC+1)
		time.Date(2026, 3, 29, 7, 0, 0, 0, time.UTC), // CEST (UTC+2) from today
		time.Date(2026, 3, 30, 7, 0, 0, 0, time.UTC),
		time.Date(2026, 3, 31, 7, 0, 0, 0, time.UTC),
	}
	if !slices.EqualFunc(p.Fire, want, time.Time.Equal) {
		t.Errorf("Fire = %v, want %v", p.Fire, want)
	}
	for _, f := range p.Fire {
		if f.Location() != time.UTC {
			t.Errorf("%v is not UTC", f)
		}
	}
}

// A time that doesn't exist on the DST day (02:30 when clocks jump from
// 02:00 to 03:00) is skipped by robfig for that day, not fired twice or at
// a made-up time. Pinned here so a library upgrade can't change it quietly.
func TestDueNonexistentLocalTime(t *testing.T) {
	c := mustParse(t, "CRON_TZ=Europe/Berlin 30 2 * * *")
	last := time.Date(2026, 3, 28, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 3, 30, 12, 0, 0, 0, time.UTC)
	p := Due(c, last, now, CatchUpAll, DefaultLimits)
	want := []time.Time{time.Date(2026, 3, 30, 0, 30, 0, 0, time.UTC)} // 02:30 CEST on the 30th
	if !slices.EqualFunc(p.Fire, want, time.Time.Equal) {
		t.Errorf("Fire = %v, want %v", p.Fire, want)
	}
}
