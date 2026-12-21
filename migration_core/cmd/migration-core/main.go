// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package main implements the migration-core server entrypoint.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

const defaultPort = "8080"

func main() {
	// Emit structured JSON logs to stdout so Cloud Run / Cloud Logging parses fields natively.
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	slog.SetDefault(logger)

	migrateSchema, err := parseFlags(os.Args[1:], os.Stderr)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		logger.Error("invalid flags", "error", err)
		os.Exit(1)
	}

	// Unregister the signal handler as soon as shutdown starts so a second signal force-exits.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)

	if migrateSchema {
		if err := runMigrateSchema(ctx, os.Getenv, logger, store.MigrateSchema); err != nil {
			stop()
			logger.Error("schema migration failed", "error", err)
			os.Exit(1)
		}
		stop()
		return
	}

	// Cloud Run injects PORT; fail fast before binding if it is outside 1..65535.
	port, err := listenPort(os.Getenv("PORT"))
	if err != nil {
		stop()
		logger.Error("invalid configuration", "error", err)
		os.Exit(1)
	}

	ln, err := net.Listen("tcp", ":"+port)
	if err != nil {
		stop()
		logger.Error("failed to listen", "port", port, "error", err)
		os.Exit(1)
	}

	if err := serve(ctx, ln, logger); err != nil {
		stop()
		logger.Error("server exited with error", "error", err)
		os.Exit(1)
	}
	stop()
}

func parseFlags(args []string, usageOut io.Writer) (bool, error) {
	fs := flag.NewFlagSet("migration-core", flag.ContinueOnError)
	fs.SetOutput(usageOut)
	migrateSchema := fs.Bool("migrate-schema", false, "create Core's 3 internal Spanner state tables and exit")
	if err := fs.Parse(args); err != nil {
		return false, err
	}
	if fs.NArg() > 0 {
		return false, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}
	return *migrateSchema, nil
}

func runMigrateSchema(ctx context.Context, getenv func(string) string, logger *slog.Logger, migrate func(context.Context, string, string, string) error) error {
	projectID := strings.TrimSpace(getenv("CORE_PROJECT_ID"))
	if projectID == "" {
		projectID = strings.TrimSpace(getenv("GOOGLE_CLOUD_PROJECT"))
	}
	instanceID := strings.TrimSpace(getenv("CORE_SPANNER_INSTANCE"))
	databaseID := strings.TrimSpace(getenv("CORE_SPANNER_DATABASE"))
	if projectID == "" || instanceID == "" || databaseID == "" {
		return fmt.Errorf("missing required configuration: CORE_PROJECT_ID=%q CORE_SPANNER_INSTANCE=%q CORE_SPANNER_DATABASE=%q",
			projectID, instanceID, databaseID)
	}
	if err := migrate(ctx, projectID, instanceID, databaseID); err != nil {
		return fmt.Errorf("migrate schema: %w", err)
	}
	logger.Info("schema migration complete",
		"project_id", projectID,
		"spanner_instance", instanceID,
		"spanner_database", databaseID,
	)
	return nil
}

func listenPort(raw string) (string, error) {
	port := strings.TrimSpace(raw)
	if port == "" {
		return defaultPort, nil
	}
	n, err := strconv.Atoi(port)
	if err != nil || n < 1 || n > 65535 {
		return "", fmt.Errorf("PORT must be an integer between 1 and 65535 (got %q)", port)
	}
	return port, nil
}

func serve(ctx context.Context, ln net.Listener, logger *slog.Logger) error {
	// Bound header reads and idle keep-alive connections without capping active request duration.
	srv := &http.Server{
		Handler:           newMux(logger),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting migration-core server", "addr", ln.Addr().String())
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http serve: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down migration-core server")
		// Match Cloud Run's 10-second SIGTERM grace window for draining in-flight requests.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

func newMux(logger *slog.Logger) *http.ServeMux {
	mux := http.NewServeMux()
	// Readiness probe endpoint used by Cloud Run and local development checks.
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		if err := json.NewEncoder(w).Encode(map[string]string{"status": "ok"}); err != nil {
			logger.Error("encode health response", "error", err)
		}
	})
	return mux
}
