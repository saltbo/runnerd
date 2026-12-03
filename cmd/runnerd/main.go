// Command runnerd keeps a fleet of single-use GitHub Actions runners on Nomad.
//
//	runnerd serve   the controller: webhook, poll and reconcile
//	runnerd slot    inside a slot: wait for the runner configuration and write it
package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/hashicorp/nomad/api"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/saltbo/runnerd/internal/fleet"
	"github.com/saltbo/runnerd/internal/github"
	"github.com/saltbo/runnerd/internal/metrics"
	"github.com/saltbo/runnerd/internal/nomad"
)

const (
	// reconcileEvery is the longest the controller waits between passes; an
	// event or a poll starts one sooner.
	reconcileEvery = 5 * time.Second
	grace          = 30 * time.Second
	stuck          = 5 * time.Minute
	hot            = 15 * time.Minute
)

var version = "dev"

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	switch cmd := arg(1); cmd {
	case "serve":
		err = serve(ctx, log)
	case "slot":
		err = slot(ctx, arg(2))
	case "version":
		fmt.Println(version)
	default:
		err = fmt.Errorf("usage: runnerd serve | runnerd slot <file> | runnerd version")
	}
	if err != nil && !errors.Is(err, context.Canceled) {
		log.Error("runnerd", "error", err)
		os.Exit(1)
	}
}

func arg(i int) string {
	if len(os.Args) > i {
		return os.Args[i]
	}
	return ""
}

type config struct {
	appID         int64
	privateKey    []byte
	webhookSecret []byte
	labels        []string
	warm, max     int
	servePublic   bool
	listen        string
}

// loadConfig reads the configuration from the environment and stops on
// anything missing or malformed.
func loadConfig() (config, error) {
	var c config
	var errs []error
	need := func(name string) string {
		v := os.Getenv(name)
		if v == "" {
			errs = append(errs, fmt.Errorf("%s is not set", name))
		}
		return v
	}
	num := func(name string, def int) int {
		v := os.Getenv(name)
		if v == "" {
			return def
		}
		n, err := strconv.Atoi(v)
		if err != nil || n < 0 {
			errs = append(errs, fmt.Errorf("%s is not a whole number: %q", name, v))
		}
		return n
	}
	id, err := strconv.ParseInt(need("GITHUB_APP_ID"), 10, 64)
	if err != nil {
		errs = append(errs, fmt.Errorf("GITHUB_APP_ID: %w", err))
	}
	c.appID = id
	c.privateKey = []byte(need("GITHUB_APP_PRIVATE_KEY"))
	c.webhookSecret = []byte(need("GITHUB_WEBHOOK_SECRET"))
	for _, l := range strings.Split(need("RUNNER_LABELS"), ",") {
		if l = strings.TrimSpace(l); l != "" {
			c.labels = append(c.labels, l)
		}
	}
	c.warm = num("WARM_RUNNERS", 1)
	c.max = num("MAX_RUNNERS", 4)
	if c.max < 1 || c.warm > c.max {
		errs = append(errs, fmt.Errorf("WARM_RUNNERS (%d) must not exceed MAX_RUNNERS (%d), which must be at least 1", c.warm, c.max))
	}
	switch v := os.Getenv("SERVE_PUBLIC_REPOS"); v {
	case "", "false":
	case "true":
		c.servePublic = true
	default:
		errs = append(errs, fmt.Errorf("SERVE_PUBLIC_REPOS is not true or false: %q", v))
	}
	c.listen = os.Getenv("LISTEN")
	if c.listen == "" {
		c.listen = ":8080"
	}
	return c, errors.Join(errs...)
}

type clock struct{}

func (clock) Now() time.Time { return time.Now() }

func randomName() string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func serve(ctx context.Context, log *slog.Logger) error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	app, err := github.NewApp(cfg.appID, cfg.privateKey)
	if err != nil {
		return err
	}
	// Reach slots' files through the servers, never by dialing a node: a CI
	// node outside the cluster's trust accepts nothing from runnerd.
	api.ClientConnTimeout = time.Millisecond
	nc, err := api.NewClient(api.DefaultConfig())
	if err != nil {
		return fmt.Errorf("nomad client: %w", err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	m := metrics.New(reg)

	c := clock{}
	demand := fleet.NewDemand(cfg.labels, c)
	ctrl := fleet.NewController(fleet.Policy{
		Labels: cfg.labels, Warm: cfg.warm, Max: cfg.max, Grace: grace, Stuck: stuck, Hot: hot,
	}, demand, &nomad.Platform{Client: nc, OnFailed: func(slot, task, reason string) {
		m.SlotFailed(task)
		log.Error("slot failed", "slot", slot, "task", task, "reason", reason)
	}}, app, c, randomName, m)

	kick := make(chan struct{}, 1)
	wake := func() {
		select {
		case kick <- struct{}{}:
		default:
		}
	}
	poller := &github.Poller{App: app, Demand: demand, Clock: c, Log: log, Polled: wake, ServePublic: cfg.servePublic}

	mux := http.NewServeMux()
	mux.Handle("POST /webhook", &github.Webhook{Secret: cfg.webhookSecret, ServePublic: cfg.servePublic, Log: log, OnJob: func(j fleet.Job) {
		served := demand.Serves(j.Labels)
		m.Event(j, served)
		if !served {
			return
		}
		log.Info("job event", "repo", j.Repo.String(), "job", j.ID, "status", j.Status, "runner", j.RunnerName)
		demand.Observe(j)
		poller.Touch(j.Repo)
		wake()
	}})
	mux.Handle("GET /metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	srv := &http.Server{Addr: cfg.listen, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	go poller.Run(ctx)
	go func() {
		t := time.NewTicker(reconcileEvery)
		defer t.Stop()
		for {
			start := time.Now()
			err := ctrl.Reconcile(ctx)
			m.Reconciled(err)
			if err != nil && ctx.Err() == nil {
				log.Error("reconcile", "error", err, "took", time.Since(start).String())
			}
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			case <-kick:
			}
		}
	}()

	log.Info("runnerd serving", "version", version, "listen", cfg.listen, "labels", cfg.labels, "warm", cfg.warm, "max", cfg.max)
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return ctx.Err()
}

// slot waits for this slot's assignment and writes the runner configuration to
// file, readable by the runner task that starts after it.
func slot(ctx context.Context, file string) error {
	if file == "" {
		return errors.New("usage: runnerd slot <file>")
	}
	id := os.Getenv("NOMAD_JOB_ID")
	if id == "" {
		return errors.New("NOMAD_JOB_ID is not set: runnerd slot runs inside a dispatched slot")
	}
	nc, err := api.NewClient(api.DefaultConfig())
	if err != nil {
		return fmt.Errorf("nomad client: %w", err)
	}
	dir := os.Getenv("NOMAD_TASK_DIR")
	if dir == "" {
		return errors.New("NOMAD_TASK_DIR is not set: runnerd slot runs inside a dispatched slot")
	}
	jit, err := nomad.WaitForAssignment(ctx, nc, id, dir)
	if err != nil {
		return err
	}
	return os.WriteFile(file, []byte(jit), 0o644)
}
