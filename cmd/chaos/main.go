// Command chaos is the Phase 6 chaos harness (design-plan §4.18). Against a
// running cluster (make up) it:
//
//  1. submits N runs of a mixed workflow with known expected effects, and
//     starts a fast cron schedule;
//  2. meanwhile injects seeded random faults into workers and schedulers
//     (kill, stop, pause, network partition; the current leader included),
//     healing each one after a random delay;
//  3. stops the faults, waits for the cluster to quiesce;
//  4. checks every invariant with SQL against Postgres;
//  5. prints a report and exits 1 if any invariant was violated.
//
// It runs on the host: it needs DATABASE_URL (from .env), the API, the
// webhook sink, and the Docker socket. Usually started with make chaos.
//
// Replay a run with the seed it printed: -seed <n>.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/chaos"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/config"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/dockerctl"
	"github.com/KalebAsratemedhin/Distributed-JobScheduler-And-Workflow-Engine/internal/store"
)

func main() {
	code, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "chaos:", err)
		if code == 0 {
			code = 2
		}
	}
	os.Exit(code)
}

type options struct {
	n           int
	seed        uint64
	duration    time.Duration
	interval    time.Duration
	rate        float64
	concurrency int
	faults      string
	noFaults    bool
	unsafe      bool
	quiesce     time.Duration
	cron        string
	apiURL      string
	sinkURL     string
	project     string
	network     string
	socket      string
	lease       time.Duration
	reportJSON  string
}

func parseFlags(cfg config.Config) options {
	var o options
	flag.IntVar(&o.n, "n", 100, "workflow runs to submit")
	flag.Uint64Var(&o.seed, "seed", 0, "random seed for the fault schedule (0: pick one and print it)")
	flag.DurationVar(&o.duration, "duration", 2*time.Minute, "how long to inject faults")
	flag.DurationVar(&o.interval, "interval", 5*time.Second, "mean time between faults (jittered ±50%)")
	flag.Float64Var(&o.rate, "rate", 20, "runs submitted per second")
	flag.IntVar(&o.concurrency, "concurrency", 8, "concurrent submit requests")
	flag.StringVar(&o.faults, "faults", "all", "comma-separated fault kinds, or all: "+kindList())
	flag.BoolVar(&o.noFaults, "no-faults", false, "inject nothing (baseline run)")
	flag.BoolVar(&o.unsafe, "unsafe", false, "negative control: use ledger_write_unsafe for one task; the ledger check should FAIL")
	flag.DurationVar(&o.quiesce, "quiesce-timeout", 5*time.Minute, "how long to wait for runs and outbox to drain after faults stop")
	flag.StringVar(&o.cron, "cron", "*/2 * * * * *", `cron of the chaos schedule ("" for none)`)
	flag.StringVar(&o.apiURL, "api", "http://localhost:"+envOr("API_PORT", "8080"), "engine API base URL")
	flag.StringVar(&o.sinkURL, "sink", "http://localhost:"+envOr("SINK_PORT", "8090")+"/events", "webhook sink events URL")
	flag.StringVar(&o.project, "project", "workflow-engine", "compose project name")
	flag.StringVar(&o.network, "network", "", "compose network to partition from (default <project>_default)")
	flag.StringVar(&o.socket, "docker-socket", "", "Docker daemon socket (default: DOCKER_HOST, /var/run/docker.sock, ~/.docker/run/docker.sock)")
	flag.DurationVar(&o.lease, "lease", cfg.LeaseDuration, "the cluster's LEASE_DURATION (pauses and partitions outlast it)")
	flag.StringVar(&o.reportJSON, "report", "", "also write the report as JSON to this file")
	flag.Parse()
	if o.network == "" {
		o.network = o.project + "_default"
	}
	return o
}

func run() (int, error) {
	cfg, err := config.Load()
	if err != nil {
		return 2, err
	}
	o := parseFlags(cfg)
	if o.seed == 0 {
		o.seed = rand.Uint64()
	}
	kinds, err := chaos.ParseKinds(o.faults)
	if err != nil {
		return 2, err
	}

	// Fault log and progress go to stderr as JSON lines; the report goes
	// to stdout.
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil)).With("component", "chaos")
	started := time.Now()
	session := fmt.Sprintf("chaos-%d-%s", o.seed, started.UTC().Format("20060102t150405"))
	fmt.Fprintf(os.Stderr, "chaos: seed=%d session=%s n=%d duration=%s faults=%s\n",
		o.seed, session, o.n, o.duration, o.faults)
	log.Info("starting", "seed", o.seed, "session", session, "n", o.n, "duration", o.duration.String(),
		"interval", o.interval.String(), "lease", o.lease.String(), "faults", kinds, "no_faults", o.noFaults)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := store.Open(ctx, cfg.DatabaseURL, "chaos")
	if err != nil {
		return 2, err
	}
	defer pool.Close()

	api := &chaos.Client{BaseURL: strings.TrimRight(o.apiURL, "/"), HTTP: &http.Client{Timeout: 10 * time.Second}}
	hctx, cancel := context.WithTimeout(ctx, time.Minute)
	err = api.WaitHealthy(hctx)
	cancel()
	if err != nil {
		return 2, err
	}

	// --- 1. Workload setup ---
	if err := api.RegisterWorkflow(ctx, chaos.MixedDefinition(o.unsafe)); err != nil {
		return 2, err
	}
	if err := api.RegisterWorkflow(ctx, chaos.TickDefinition()); err != nil {
		return 2, err
	}
	scheduleName := ""
	if o.cron != "" {
		scheduleName = session
		if err := api.CreateSchedule(ctx, scheduleName, chaos.TickWorkflow, o.cron); err != nil {
			return 2, err
		}
	}

	monCtx, stopMonitor := context.WithCancel(ctx)
	defer stopMonitor()
	mon := &chaos.Monitor{DB: pool, Interval: 250 * time.Millisecond}
	var monWG sync.WaitGroup
	monWG.Go(func() { mon.Run(monCtx) })

	// --- 2. Faults, concurrently with the submissions ---
	faultEnd := started.Add(o.duration)
	var inj *chaos.Injector
	var injWG sync.WaitGroup
	if !o.noFaults {
		socket, err := dockerSocket(o.socket)
		if err != nil {
			stopMonitor()
			return 2, err
		}
		inj = &chaos.Injector{
			Docker:   dockerctl.New(socket),
			Project:  o.project,
			Network:  o.network,
			Lease:    o.lease,
			Interval: o.interval,
			Kinds:    kinds,
			Rand:     rand.New(rand.NewPCG(o.seed, o.seed^0x9e3779b97f4a7c15)),
			Leader:   func(ctx context.Context) (string, error) { return chaos.CurrentLeader(ctx, pool) },
			Log:      log,
		}
		injWG.Go(func() { inj.Run(ctx, faultEnd) })
	}

	runs, submit := api.Submit(ctx, session, o.n, o.rate, o.concurrency)
	log.Info("submitted", "confirmed", submit.Submitted, "replays", submit.Replays,
		"retries", submit.Retries, "unconfirmed", submit.Errors)

	// The fault window always runs to its end, even if submitting was
	// quicker, so the cron schedule and the in-flight runs see faults too.
	select {
	case <-ctx.Done():
	case <-time.After(time.Until(faultEnd)):
	}
	injWG.Wait() // every fault healed
	log.Info("faults stopped; cluster healed")

	// --- 3. Quiescence ---
	// Off-the-clock work: a fresh context so Ctrl-C during the faults still
	// leaves us able to disable the schedule.
	wctx := context.WithoutCancel(ctx)
	if scheduleName != "" {
		if err := api.DisableSchedule(wctx, scheduleName); err != nil {
			log.Warn("disable schedule", "error", err)
		}
	}
	if ctx.Err() != nil {
		stopMonitor()
		monWG.Wait()
		return 2, errors.New("interrupted (faults were healed)")
	}

	var schedRuns []uuid.UUID
	if scheduleName != "" {
		schedRuns, err = chaos.ScheduleRuns(ctx, pool, scheduleName)
		if err != nil {
			return 2, fmt.Errorf("schedule runs: %w", err)
		}
	}
	scope := append(append([]uuid.UUID{}, runs...), schedRuns...)

	checker := &chaos.Checker{DB: pool, Runs: scope, Schedule: scheduleName}
	log.Info("waiting for quiescence", "runs", len(scope), "timeout", o.quiesce.String())
	running, unsent, err := checker.Quiesce(ctx, o.quiesce)
	if err != nil {
		return 2, fmt.Errorf("quiesce: %w", err)
	}
	stopMonitor()
	monWG.Wait()

	// --- 4. Invariants ---
	checker.SinkIDs, _, _, checker.SinkErr = chaos.SinkEvents(ctx, &http.Client{Timeout: 30 * time.Second}, o.sinkURL)
	epochs, conflicts := mon.Observed()
	checker.LeaderConflicts = conflicts
	results := checker.Check(ctx)

	states, err := chaos.RunStates(ctx, pool, scope)
	if err != nil {
		return 2, fmt.Errorf("run states: %w", err)
	}

	// --- 5. Report ---
	rep := &chaos.Report{
		Seed: o.seed, Session: session, Started: started, Duration: time.Since(started),
		Submit: submit, ScheduleRuns: len(schedRuns), RunStates: states,
		LeaderEpochs: epochs, QuiesceTimedOut: running > 0 || unsent > 0, Results: results,
	}
	if inj != nil {
		rep.Faults, rep.FaultsSkipped, rep.FaultErrors, rep.FaultLog = inj.Summary()
	}
	rep.Print(os.Stdout)
	if o.reportJSON != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		if err := os.WriteFile(o.reportJSON, b, 0o644); err != nil {
			return 2, fmt.Errorf("write report: %w", err)
		}
	}
	if rep.Failed() {
		return 1, nil
	}
	return 0, nil
}

// dockerSocket finds the Docker daemon's unix socket.
func dockerSocket(flagValue string) (string, error) {
	if flagValue != "" {
		return flagValue, nil
	}
	if h := os.Getenv("DOCKER_HOST"); strings.HasPrefix(h, "unix://") {
		return strings.TrimPrefix(h, "unix://"), nil
	}
	candidates := []string{"/var/run/docker.sock"}
	if home, err := os.UserHomeDir(); err == nil {
		candidates = append(candidates, filepath.Join(home, ".docker", "run", "docker.sock"))
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c, nil
		}
	}
	return "", fmt.Errorf("no Docker socket found (tried %v); pass -docker-socket", candidates)
}

func kindList() string {
	s := make([]string, len(chaos.AllKinds))
	for i, k := range chaos.AllKinds {
		s[i] = string(k)
	}
	return strings.Join(s, ",")
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
