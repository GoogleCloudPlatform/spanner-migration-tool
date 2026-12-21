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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"time"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

// listenFunc matches net.Listen; tests replace it to avoid binding a fixed port.
type listenFunc func(network, address string) (net.Listener, error)

func run(
	ctx context.Context,
	args []string,
	usageOut io.Writer,
	getenv func(string) string,
	listen listenFunc,
	logger *slog.Logger,
	migrate func(context.Context, string, string, string) error,
	openStore func(context.Context, string, string, string, string) (func(), error),
) error {
	cfg, err := parseConfig(args, usageOut, getenv)
	if err != nil {
		return fmt.Errorf("invalid configuration: %w", err)
	}
	if cfg.MigrateSchema {
		if err := migrate(ctx, cfg.ProjectID, cfg.SpannerInstance, cfg.SpannerDatabase); err != nil {
			return fmt.Errorf("migrate schema: %w", err)
		}
		logger.Info("schema migration complete",
			"project_id", cfg.ProjectID,
			"spanner_instance", cfg.SpannerInstance,
			"spanner_database", cfg.SpannerDatabase,
		)
		return nil
	}

	closeStore, err := openStore(ctx, cfg.ProjectID, cfg.SpannerInstance, cfg.SpannerDatabase, cfg.SpannerRole)
	if err != nil {
		return fmt.Errorf("connect metadata store: %w", err)
	}
	defer closeStore()

	ln, err := listen("tcp", ":"+cfg.Port)
	if err != nil {
		return fmt.Errorf("listen on port %s: %w", cfg.Port, err)
	}
	return serve(ctx, ln, cfg, logger)
}

func serve(ctx context.Context, ln net.Listener, cfg serverConfig, logger *slog.Logger) error {
	// Bound header reads and idle keep-alive connections without capping active request duration.
	srv := &http.Server{
		Handler:           newMux(cfg.Mode),
		ReadHeaderTimeout: 30 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("starting migration-core server",
			"addr", ln.Addr().String(),
			"mode", string(cfg.Mode),
			"spanner_instance", cfg.SpannerInstance,
			"spanner_database", cfg.SpannerDatabase,
			"spanner_database_role", cfg.SpannerRole,
			"approval_mode", string(cfg.ApprovalMode),
		)
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- fmt.Errorf("http serve: %w", err)
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down migration-core server", "mode", string(cfg.Mode))
		// Match Cloud Run's 10-second SIGTERM grace window for draining in-flight requests.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return srv.Shutdown(shutdownCtx)
	case err := <-errCh:
		return err
	}
}

func newMux(mode serverMode) *http.ServeMux {
	body, _ := json.Marshal(map[string]string{"status": "ok", "mode": string(mode)})
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/v1/health", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	})
	return mux
}

func openSpannerStore(ctx context.Context, projectID, instanceID, databaseID, role string) (func(), error) {
	st, err := store.NewSpannerStore(ctx, projectID, instanceID, databaseID, role)
	if err != nil {
		return nil, err
	}
	return st.Close, nil
}
