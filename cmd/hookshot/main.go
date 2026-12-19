// Command hookshot runs the webhook delivery service: the HTTP API and the
// worker pool in one process. Configuration comes from environment variables;
// see envConfig below for the full list and defaults.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/c-tonneslan/hookshot/internal/api"
	"github.com/c-tonneslan/hookshot/internal/metrics"
	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/worker"
)

type envConfig struct {
	DatabaseURL   string
	Addr          string
	APIKey        string
	LogLevel      slog.Level
	ShutdownGrace time.Duration
	Worker        worker.Config
}

func loadConfig() (envConfig, error) {
	e := &envReader{}
	cfg := envConfig{
		DatabaseURL:   e.str("DATABASE_URL", "postgres://hookshot:hookshot@localhost:5432/hookshot?sslmode=disable"),
		Addr:          e.str("ADDR", ":8080"),
		APIKey:        e.str("API_KEY", ""),
		ShutdownGrace: e.dur("SHUTDOWN_GRACE", 30*time.Second),
		Worker: worker.Config{
			Concurrency:          e.int("WORKERS", 32),
			AttemptTimeout:       e.dur("ATTEMPT_TIMEOUT", 10*time.Second),
			Lease:                e.dur("LEASE", 60*time.Second),
			PollInterval:         e.dur("POLL_INTERVAL", 100*time.Millisecond),
			FallbackPollInterval: e.dur("FALLBACK_POLL_INTERVAL", time.Second),
			DisableListen:        !e.bool("LISTEN_NOTIFY", true),
			ReapInterval:         e.dur("REAP_INTERVAL", 5*time.Second),
			MaxAttempts:          e.int("MAX_ATTEMPTS", 12),
			Backoff: worker.Backoff{
				Base: e.dur("BACKOFF_BASE", time.Second),
				Max:  e.dur("BACKOFF_MAX", time.Hour),
			},
			Breaker: store.BreakerPolicy{
				Threshold: e.int("BREAKER_THRESHOLD", 10),
				Cooldown:  e.dur("BREAKER_COOLDOWN", 30*time.Second),
			},
		},
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(e.str("LOG_LEVEL", "info"))); err != nil {
		e.errs = append(e.errs, fmt.Errorf("LOG_LEVEL: %w", err))
	}
	if cfg.Worker.Lease <= cfg.Worker.AttemptTimeout {
		e.errs = append(e.errs, errors.New("LEASE must be longer than ATTEMPT_TIMEOUT"))
	}
	if cfg.Worker.PollInterval <= 0 || cfg.Worker.FallbackPollInterval <= 0 || cfg.Worker.ReapInterval <= 0 {
		e.errs = append(e.errs, errors.New("POLL_INTERVAL, FALLBACK_POLL_INTERVAL and REAP_INTERVAL must be positive"))
	}
	if cfg.Worker.Concurrency < 0 || cfg.Worker.MaxAttempts < 1 {
		e.errs = append(e.errs, errors.New("WORKERS must be >= 0 and MAX_ATTEMPTS >= 1"))
	}
	return cfg, errors.Join(e.errs...)
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "hookshot:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig()
	if err != nil {
		return err
	}
	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: cfg.LogLevel}))

	// SIGINT/SIGTERM cancel ctx, which starts graceful shutdown.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	poolCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	// One connection per worker plus headroom for the API and the reaper.
	poolCfg.MaxConns = int32(cfg.Worker.Concurrency + 10) //nolint:gosec // bounded by config validation
	db, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return err
	}
	defer db.Close()

	if err := store.Migrate(ctx, db); err != nil {
		return fmt.Errorf("migrate: %w", err)
	}

	reg := prometheus.NewRegistry()
	m := metrics.New(reg)
	st := store.New(db)
	srv := api.New(st, m, log, cfg.APIKey)
	httpSrv := &http.Server{
		Addr:              cfg.Addr,
		Handler:           srv.Handler(promhttp.HandlerFor(reg, promhttp.HandlerOpts{})),
		ReadHeaderTimeout: 5 * time.Second,
	}
	pool := worker.NewPool(st, cfg.Worker, m, log)

	var wg sync.WaitGroup
	serveErr := make(chan error, 1)
	wg.Go(func() {
		log.Info("http listening", "addr", cfg.Addr)
		if err := httpSrv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			serveErr <- err
		}
	})
	wg.Go(func() { st.RunNotifier(ctx) })
	wg.Go(func() { pool.Run(ctx) })
	wg.Go(func() { reportQueueDepth(ctx, st, m, log) })
	log.Info("hookshot started", "workers", cfg.Worker.Concurrency)

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		stop()
		return err
	}

	// Graceful shutdown: fail readiness, stop accepting HTTP requests, and let
	// the worker pool finish its in-flight attempts. Run returns once every
	// started attempt has been recorded.
	log.Info("shutting down: draining in-flight deliveries")
	srv.SetDraining()
	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownGrace)
	defer cancel()
	if err := httpSrv.Shutdown(shutdownCtx); err != nil {
		log.Error("http shutdown", "err", err)
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
		log.Info("shutdown complete")
	case <-shutdownCtx.Done():
		// Anything still in flight keeps its lease and will be reclaimed by
		// another instance once the lease expires, so exiting is safe.
		log.Warn("shutdown grace period exceeded; exiting with deliveries in flight")
	}
	return nil
}

func reportQueueDepth(ctx context.Context, st *store.Store, m *metrics.Metrics, log *slog.Logger) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		depth, err := st.QueueDepth(ctx)
		if err == nil {
			for status, n := range depth {
				m.QueueDepth.WithLabelValues(status).Set(float64(n))
			}
		} else if ctx.Err() == nil {
			log.Error("queue depth", "err", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// envReader reads typed environment variables and collects parse errors so
// they can all be reported at once.
type envReader struct{ errs []error }

func (e *envReader) str(key, def string) string {
	if v, ok := os.LookupEnv(key); ok {
		return v
	}
	return def
}

func (e *envReader) int(key string, def int) int {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
	}
	return n
}

func (e *envReader) bool(key string, def bool) bool {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
	}
	return b
}

func (e *envReader) dur(key string, def time.Duration) time.Duration {
	v, ok := os.LookupEnv(key)
	if !ok {
		return def
	}
	d, err := time.ParseDuration(v)
	if err != nil {
		e.errs = append(e.errs, fmt.Errorf("%s: %w", key, err))
	}
	return d
}
