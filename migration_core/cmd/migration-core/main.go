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
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

const defaultPort = "8080"

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	if err := run(ctx, os.Args[1:], os.Stderr, os.Getenv, net.Listen, logger, store.MigrateSchema); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			os.Exit(0)
		}
		logger.Error("migration-core exited with error", "error", err)
		os.Exit(1)
	}
}

func run(
	ctx context.Context,
	args []string,
	usageOut io.Writer,
	getenv func(string) string,
	listen func(string, string) (net.Listener, error),
	logger *slog.Logger,
	migrate func(context.Context, string, string, string) error,
) error {
	migrateSchema, err := parseFlags(args, usageOut)
	if err != nil {
		return err
	}
	if migrateSchema {
		return runMigrateSchema(ctx, getenv, logger, migrate)
	}
	port := getenv("PORT")
	if port == "" {
		port = defaultPort
	}
	ln, err := listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("listen on port %s: %w", port, err)
	}
	return serve(ctx, ln, logger)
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

func serve(ctx context.Context, ln net.Listener, logger *slog.Logger) error {
	// Bound header reads and idle keep-alive connections without capping active request duration.
	srv := &http.Server{
		Handler:           newMux(),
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

func newMux() *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte("{\"status\":\"ok\"}\n"))
	})
	return mux
}
