package chaos

import (
	"context"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
)

// fakeDocker records calls and tracks container state.
type fakeDocker struct {
	mu    sync.Mutex
	cs    []dockerctl.Container
	calls []string
}

func (f *fakeDocker) List(context.Context, string) ([]dockerctl.Container, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.cs), nil
}

func (f *fakeDocker) set(verb, id, state string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, verb+" "+id)
	for i := range f.cs {
		if f.cs[i].ID == id && state != "" {
			f.cs[i].State = state
		}
	}
	return nil
}

func (f *fakeDocker) Kill(_ context.Context, id string) error { return f.set("kill", id, "exited") }
func (f *fakeDocker) Stop(_ context.Context, id string, _ time.Duration) error {
	return f.set("stop", id, "exited")
}
func (f *fakeDocker) Start(_ context.Context, id string) error { return f.set("start", id, "running") }
func (f *fakeDocker) Pause(_ context.Context, id string) error { return f.set("pause", id, "paused") }
func (f *fakeDocker) Unpause(_ context.Context, id string) error {
	return f.set("unpause", id, "running")
}
func (f *fakeDocker) Disconnect(_ context.Context, _, id string) error {
	return f.set("disconnect", id, "")
}
func (f *fakeDocker) Connect(_ context.Context, _, id string, _ ...string) error {
	return f.set("connect", id, "")
}

func cluster() *fakeDocker {
	c := func(id, svc string, n int) dockerctl.Container {
		return dockerctl.Container{ID: id + "000000000000", Name: svc + "-" + id, Service: svc, Number: n, State: "running"}
	}
	return &fakeDocker{cs: []dockerctl.Container{
		c("w1", "worker", 1), c("w2", "worker", 2), c("w3", "worker", 3),
		c("s1", "scheduler", 1), c("s2", "scheduler", 2), c("s3", "scheduler", 3),
	}}
}

func newInjector(d Docker, seed uint64, kinds ...Kind) *Injector {
	return &Injector{
		Docker: d, Project: "p", Network: "p_default",
		Lease: 20 * time.Millisecond, Interval: 5 * time.Millisecond, Kinds: kinds,
		Rand: rand.New(rand.NewPCG(seed, seed)),
		// s2 leads. Its node ID starts with its short ID.
		Leader: func(context.Context) (string, error) { return "s20000000000-abc123", nil },
	}
}

func TestParseKinds(t *testing.T) {
	if k, err := ParseKinds("all"); err != nil || len(k) != len(AllKinds) {
		t.Errorf("all: %v %v", k, err)
	}
	if k, err := ParseKinds("kill-worker, pause-leader"); err != nil || !slices.Equal(k, []Kind{KillWorker, PauseLeader}) {
		t.Errorf("list: %v %v", k, err)
	}
	if _, err := ParseKinds("kill-postgres"); err == nil {
		t.Error("unknown kind accepted")
	}
}

func TestKindParts(t *testing.T) {
	if KillLeader.service() != "scheduler" || !KillLeader.targetsLeader() || KillLeader.action() != "kill" {
		t.Error("kill-leader")
	}
	if PartitionWorker.service() != "worker" || PartitionWorker.targetsLeader() || PartitionWorker.action() != "partition" {
		t.Error("partition-worker")
	}
	if KillScheduler.service() != "scheduler" || KillScheduler.targetsLeader() {
		t.Error("kill-scheduler")
	}
}

// Every fault is healed, the leader faults hit the leader, and the cluster
// ends as it started.
func TestInjectorHealsEverything(t *testing.T) {
	d := cluster()
	in := newInjector(d, 1, AllKinds...)
	in.Run(context.Background(), time.Now().Add(200*time.Millisecond))

	cs, _ := d.List(context.Background(), "p")
	for _, c := range cs {
		if c.State != "running" {
			t.Errorf("%s left %s", c.Name, c.State)
		}
	}
	counts, _, errs, events := in.Summary()
	total := 0
	for _, n := range counts {
		total += n
	}
	if total == 0 || errs != 0 {
		t.Fatalf("injected %d faults, %d errors", total, errs)
	}
	heals := map[string]int{}
	for _, e := range events {
		switch e.Phase {
		case "inject":
			heals[e.Target]++
			if e.Kind.targetsLeader() && e.Target != "scheduler-s2" {
				t.Errorf("%s hit %s, not the leader", e.Kind, e.Target)
			}
		case "heal":
			heals[e.Target]--
		}
	}
	for target, n := range heals {
		if n != 0 {
			t.Errorf("%s: %d faults not healed", target, n)
		}
	}
}

// A fault never takes down the last healthy container of a service.
func TestInjectorKeepsOneHealthy(t *testing.T) {
	d := cluster()
	in := newInjector(d, 7, PauseWorker)
	in.Lease = time.Hour // nothing heals until Run ends
	in.Run(context.Background(), time.Now().Add(100*time.Millisecond))

	counts, skipped, _, _ := in.Summary()
	if counts[PauseWorker] != 2 {
		t.Errorf("paused %d workers, want 2 of 3", counts[PauseWorker])
	}
	if skipped == 0 {
		t.Error("expected later faults to be skipped (no eligible target)")
	}
}

// The same seed makes the same decisions.
func TestInjectorSeedReplays(t *testing.T) {
	decisions := func(seed uint64) []string {
		d := cluster()
		in := newInjector(d, seed, KillWorker, PauseWorker, KillScheduler)
		in.Lease = time.Millisecond
		in.busy = map[string]bool{}
		in.counts = map[Kind]int{}
		in.healCh = make(chan struct{})
		close(in.healCh) // heal at once
		for range 20 {
			in.injectOne(context.Background())
			in.wg.Wait() // finish each fault before the next: no timing involved
		}
		var out []string
		for _, e := range in.events {
			out = append(out, string(e.Kind)+"/"+e.Phase+"/"+e.Target+"/"+e.After)
		}
		return out
	}
	a, b, c := decisions(42), decisions(42), decisions(43)
	if !slices.Equal(a, b) {
		t.Errorf("same seed, different decisions:\n%v\n%v", a, b)
	}
	if slices.Equal(a, c) {
		t.Error("different seeds made identical decisions")
	}
}
