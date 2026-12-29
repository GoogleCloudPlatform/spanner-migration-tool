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

package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"time"
)

const defaultPort = "8080"

// listenFunc matches net.Listen; tests replace it to avoid binding a fixed port.
type listenFunc func(network, address string) (net.Listener, error)

// deps holds what main supplies to run; tests replace individual fields.
type deps struct {
	getenv             func(string) string
	listen             listenFunc
	logger             *slog.Logger
	setUpStateDatabase func(ctx context.Context, projectID, instanceID, databaseID string) error
}

func run(ctx context.Context, d deps) error {
	if err := setUpStateDatabaseFromEnv(ctx, d); err != nil {
		return err
	}
	port := d.getenv("PORT")
	if port == "" {
		port = defaultPort
	}
	ln, err := d.listen("tcp", ":"+port)
	if err != nil {
		return fmt.Errorf("listen on port %s: %w", port, err)
	}
	return serve(ctx, ln, d.logger)
}

func setUpStateDatabaseFromEnv(ctx context.Context, d deps) error {
	projectID := cmp.Or(d.getenv("CORE_PROJECT_ID"), d.getenv("GOOGLE_CLOUD_PROJECT"))
	instanceID := d.getenv("CORE_SPANNER_INSTANCE")
	databaseID := d.getenv("CORE_SPANNER_DATABASE")
	if projectID == "" || instanceID == "" || databaseID == "" {
		return fmt.Errorf("missing required configuration: CORE_PROJECT_ID (or GOOGLE_CLOUD_PROJECT)=%q CORE_SPANNER_INSTANCE=%q CORE_SPANNER_DATABASE=%q",
			projectID, instanceID, databaseID)
	}
	if err := d.setUpStateDatabase(ctx, projectID, instanceID, databaseID); err != nil {
		return err
	}
	d.logger.Info("state database is ready",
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
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	return mux
}
