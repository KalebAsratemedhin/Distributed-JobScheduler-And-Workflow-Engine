package chaos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
)

// Kind is a fault type: an action and how its target is chosen.
type Kind string

// The faults (design-plan §4.18). "-leader" faults target whichever
// scheduler holds the lease right now; the others pick a random container
// of the service.
const (
	KillWorker       Kind = "kill-worker"      // SIGKILL: crash, power loss
	StopWorker       Kind = "stop-worker"      // SIGTERM: deploy, scale-down
	PauseWorker      Kind = "pause-worker"     // freeze past the lease: GC pause, zombie
	PartitionWorker  Kind = "partition-worker" // network disconnect past the lease
	KillLeader       Kind = "kill-leader"      // failover
	StopLeader       Kind = "stop-leader"      // graceful resign
	PauseLeader      Kind = "pause-leader"     // stale leader wakes up: fencing
	PartitionLeader  Kind = "partition-leader" // leader cut off from the DB
	KillScheduler    Kind = "kill-scheduler"   // a standby (or the leader, by chance)
	defaultStopGrace      = 40 * time.Second   // matches stop_grace_period in compose
)

// AllKinds is every fault, in a fixed order (the seeded choice indexes it).
var AllKinds = []Kind{
	KillWorker, StopWorker, PauseWorker, PartitionWorker,
	KillLeader, StopLeader, PauseLeader, PartitionLeader, KillScheduler,
}

// ParseKinds parses a comma-separated list of fault kinds. "" or "all"
// means AllKinds.
func ParseKinds(s string) ([]Kind, error) {
	if s == "" || s == "all" {
		return AllKinds, nil
	}
	var out []Kind
	for _, part := range strings.Split(s, ",") {
		k := Kind(strings.TrimSpace(part))
		if !slices.Contains(AllKinds, k) {
			return nil, fmt.Errorf("unknown fault %q (known: %v)", k, AllKinds)
		}
		out = append(out, k)
	}
	return out, nil
}

func (k Kind) service() string {
	if strings.HasSuffix(string(k), "-worker") {
		return "worker"
	}
	return "scheduler"
}

func (k Kind) targetsLeader() bool { return strings.HasSuffix(string(k), "-leader") }

func (k Kind) action() string {
	verb, _, _ := strings.Cut(string(k), "-")
	return verb
}

// Docker is the part of dockerctl.Client the injector uses.
type Docker interface {
	List(ctx context.Context, project string) ([]dockerctl.Container, error)
	Kill(ctx context.Context, id string) error
	Stop(ctx context.Context, id string, grace time.Duration) error
	Start(ctx context.Context, id string) error
	Pause(ctx context.Context, id string) error
	Unpause(ctx context.Context, id string) error
	Disconnect(ctx context.Context, network, id string) error
	Connect(ctx context.Context, network, id string, aliases ...string) error
}

// Event is one line of the fault log.
type Event struct {
	At     time.Time `json:"at"`
	Kind   Kind      `json:"kind"`
	Phase  string    `json:"phase"` // inject, heal, skip
	Target string    `json:"target,omitempty"`
	After  string    `json:"heal_after,omitempty"`
	Error  string    `json:"error,omitempty"`
}

// Injector injects random faults into a compose project's workers and
// schedulers.
//
// Every random choice (when, which fault, which target, how long) comes
// from Rand, drawn in one goroutine in a fixed order, so a seed replays the
// same sequence of decisions. What those decisions hit still depends on
// timing (which scheduler leads at that moment), so a replay is "the same
// fault schedule", not a bit-identical run.
type Injector struct {
	Docker  Docker
	Project string // compose project, e.g. workflow-engine
	Network string // the project's network, e.g. workflow-engine_default
	// Lease is the engine's LEASE_DURATION. Pauses and partitions last
	// between 1x and 2x of it, so the victim always outlives its lease and
	// wakes up as a zombie.
	Lease time.Duration
	// Interval is the mean time between faults (jittered ±50%).
	Interval time.Duration
	Kinds    []Kind
	Rand     *rand.Rand
	// Leader returns the current leader's holder ID (its node ID, which
	// starts with its container's short ID), or "" if nobody leads.
	Leader func(ctx context.Context) (string, error)
	Log    *slog.Logger

	mu     sync.Mutex
	busy   map[string]bool // container IDs with a fault in progress
	events []Event
	counts map[Kind]int
	errs   int
	wg     sync.WaitGroup
	healCh chan struct{} // closed: heal everything now
}

// Run injects faults until ctx ends or until stop, then heals every
// outstanding fault and returns once the cluster is whole again. Healing
// uses its own context, so it also happens after Ctrl-C.
func (in *Injector) Run(ctx context.Context, stop time.Time) {
	in.mu.Lock()
	in.busy = map[string]bool{}
	in.counts = map[Kind]int{}
	in.healCh = make(chan struct{})
	in.mu.Unlock()

	timer := time.NewTimer(jitter(in.Rand, in.Interval, 0.5))
	defer timer.Stop()
loop:
	for {
		select {
		case <-ctx.Done():
			break loop
		case <-timer.C:
		}
		if !time.Now().Before(stop) {
			break
		}
		in.injectOne(ctx)
		timer.Reset(jitter(in.Rand, in.Interval, 0.5))
	}

	close(in.healCh)
	in.wg.Wait()
}

// injectOne makes every random draw for one fault, then starts it.
func (in *Injector) injectOne(ctx context.Context) {
	kind := in.Kinds[in.Rand.IntN(len(in.Kinds))]
	pick := in.Rand.Uint64() // which target, drawn even if unused
	var hold time.Duration
	switch kind.action() {
	case "kill", "stop":
		// Back after a while: long enough for the reaper or a standby to
		// take over, short enough to keep capacity.
		hold = 2*time.Second + time.Duration(in.Rand.Int64N(int64(2*in.Lease)))
	default: // pause, partition: always past the lease
		hold = in.Lease + time.Duration(in.Rand.Int64N(int64(in.Lease)+1))
	}

	target, err := in.choose(ctx, kind, pick)
	if err != nil || target.ID == "" {
		reason := "no eligible target"
		if err != nil {
			reason = err.Error()
		}
		in.record(Event{At: time.Now(), Kind: kind, Phase: "skip", Error: reason})
		return
	}

	in.mu.Lock()
	in.busy[target.ID] = true
	in.counts[kind]++
	in.mu.Unlock()

	in.wg.Add(1)
	go in.runFault(ctx, kind, target, hold)
}

// choose picks the fault's target among the service's running containers
// that have no fault in progress. It always leaves at least one of them
// untouched, so the service keeps running (a fault test, not an outage).
func (in *Injector) choose(ctx context.Context, kind Kind, pick uint64) (dockerctl.Container, error) {
	all, err := in.Docker.List(ctx, in.Project)
	if err != nil {
		return dockerctl.Container{}, err
	}
	in.mu.Lock()
	var healthy []dockerctl.Container
	for _, c := range all {
		if c.Service == kind.service() && c.State == "running" && !in.busy[c.ID] {
			healthy = append(healthy, c)
		}
	}
	in.mu.Unlock()
	if len(healthy) < 2 {
		return dockerctl.Container{}, nil
	}

	if !kind.targetsLeader() {
		return healthy[pick%uint64(len(healthy))], nil
	}
	holder, err := in.Leader(ctx)
	if err != nil {
		return dockerctl.Container{}, err
	}
	for _, c := range healthy {
		// The node ID is "<hostname>-<random>" and a container's hostname
		// is its short ID.
		if holder != "" && strings.HasPrefix(holder, c.ShortID()+"-") {
			return c, nil
		}
	}
	return dockerctl.Container{}, nil // no leader right now, or it is already faulted
}

func (in *Injector) runFault(ctx context.Context, kind Kind, c dockerctl.Container, hold time.Duration) {
	defer in.wg.Done()
	defer func() {
		in.mu.Lock()
		delete(in.busy, c.ID)
		in.mu.Unlock()
	}()

	var err error
	switch kind.action() {
	case "kill":
		err = in.Docker.Kill(ctx, c.ID)
	case "stop":
		err = in.Docker.Stop(ctx, c.ID, defaultStopGrace)
	case "pause":
		err = in.Docker.Pause(ctx, c.ID)
	case "partition":
		err = in.Docker.Disconnect(ctx, in.Network, c.ID)
	}
	in.record(Event{At: time.Now(), Kind: kind, Phase: "inject", Target: c.Name, After: hold.String(), Error: errString(err)})

	select {
	case <-time.After(hold):
	case <-in.healCh:
	}

	// Heal even if ctx was cancelled: never leave the cluster broken.
	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	switch kind.action() {
	case "kill", "stop":
		err = in.Docker.Start(hctx, c.ID)
	case "pause":
		err = in.Docker.Unpause(hctx, c.ID)
	case "partition":
		err = in.Docker.Connect(hctx, in.Network, c.ID, c.Service)
	}
	in.record(Event{At: time.Now(), Kind: kind, Phase: "heal", Target: c.Name, Error: errString(err)})
}

func (in *Injector) record(e Event) {
	in.mu.Lock()
	in.events = append(in.events, e)
	if e.Error != "" && e.Phase != "skip" {
		in.errs++
	}
	in.mu.Unlock()
	if in.Log != nil {
		lvl := slog.LevelInfo
		if e.Error != "" && e.Phase != "skip" {
			lvl = slog.LevelWarn
		}
		in.Log.Log(context.Background(), lvl, "fault", "phase", e.Phase, "kind", e.Kind,
			"target", e.Target, "heal_after", e.After, "error", e.Error, "at", e.At.Format(time.RFC3339Nano))
	}
}

// Summary is the fault log and per-kind counts of injected faults.
func (in *Injector) Summary() (counts map[Kind]int, skipped, errs int, events []Event) {
	in.mu.Lock()
	defer in.mu.Unlock()
	counts = map[Kind]int{}
	for k, v := range in.counts {
		counts[k] = v
	}
	for _, e := range in.events {
		if e.Phase == "skip" {
			skipped++
		}
	}
	return counts, skipped, in.errs, slices.Clone(in.events)
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.Canceled) {
		return "cancelled"
	}
	return err.Error()
}
