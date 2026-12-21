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
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

func testEnv(overrides map[string]string) func(string) string {
	m := map[string]string{
		"CORE_PROJECT_ID":       "proj-1",
		"CORE_SPANNER_INSTANCE": "inst-1",
		"CORE_SPANNER_DATABASE": "db-1",
	}
	for k, v := range overrides {
		m[k] = v
	}
	return func(k string) string { return m[k] }
}

func ephemeralListen(network, _ string) (net.Listener, error) {
	return net.Listen(network, "127.0.0.1:0")
}

func TestHealthEndpoint(t *testing.T) {
	t.Parallel()

	mux := newMux(modeApprover)

	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/health status = %d, want 200", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", ct)
	}
	var body map[string]string
	if err := json.NewDecoder(rec.Body).Decode(&body); err != nil {
		t.Fatalf("decode health body: %v", err)
	}
	if body["status"] != "ok" || body["mode"] != "approver" {
		t.Errorf("health body = %+v, want status=ok mode=approver", body)
	}

	postRec := httptest.NewRecorder()
	mux.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/api/v1/health", nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /api/v1/health status = %d, want 405", postRec.Code)
	}
}

func TestServeGracefulShutdownAndClosedListener(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	cfg := serverConfig{Mode: modeCore, SpannerInstance: "inst-1", SpannerDatabase: "db-1", ApprovalMode: approvalModeOOB}
	errCh := make(chan error, 1)
	go func() {
		errCh <- serve(ctx, ln, cfg, logger)
	}()

	client := &http.Client{Timeout: 5 * time.Second}
	resp, err := client.Get("http://" + ln.Addr().String() + "/api/v1/health")
	if err != nil {
		t.Fatalf("GET /api/v1/health: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatalf("serve() shutdown error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("serve() did not shut down within 5s")
	}

	closedLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	_ = closedLn.Close()
	if err := serve(t.Context(), closedLn, cfg, logger); err == nil || !strings.Contains(err.Error(), "http serve") {
		t.Fatalf("serve on closed listener err = %v, want http serve error", err)
	}
}

func TestRunMigrateSchema(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	noopOpen := func(context.Context, string, string, string, string) (func(), error) { return func() {}, nil }

	var migrated bool
	if err := run(t.Context(), []string{"--migrate-schema"}, io.Discard, testEnv(nil), ephemeralListen, logger,
		func(context.Context, string, string, string) error { migrated = true; return nil }, noopOpen); err != nil || !migrated {
		t.Fatalf("run(--migrate-schema) = (%v, migrated=%v)", err, migrated)
	}
	if err := run(t.Context(), []string{"--migrate-schema"}, io.Discard, testEnv(nil), ephemeralListen, logger,
		func(context.Context, string, string, string) error { return errors.New("boom") }, noopOpen); err == nil || !strings.Contains(err.Error(), "migrate schema: boom") {
		t.Errorf("migrate error = %v, want migrate schema: boom", err)
	}
}

func TestRunStartupErrors(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	noopMigrate := func(context.Context, string, string, string) error { return nil }
	noopOpen := func(context.Context, string, string, string, string) (func(), error) { return func() {}, nil }

	if err := run(t.Context(), []string{"--unknown"}, io.Discard, testEnv(nil), ephemeralListen, logger, noopMigrate, noopOpen); err == nil || !strings.Contains(err.Error(), "invalid configuration") {
		t.Errorf("unknown flag err = %v, want invalid configuration", err)
	}
	if err := run(t.Context(), nil, io.Discard, testEnv(nil), ephemeralListen, logger, noopMigrate,
		func(context.Context, string, string, string, string) (func(), error) {
			return nil, errors.New("spanner unreachable")
		}); err == nil || !strings.Contains(err.Error(), "connect metadata store: spanner unreachable") {
		t.Errorf("store open err = %v, want connect metadata store error", err)
	}

	var closed bool
	if err := run(t.Context(), nil, io.Discard, testEnv(map[string]string{"PORT": "not-a-port"}), net.Listen, logger, noopMigrate,
		func(context.Context, string, string, string, string) (func(), error) {
			return func() { closed = true }, nil
		}); err == nil || !strings.Contains(err.Error(), "listen on port not-a-port") || !closed {
		t.Errorf("listen error = %v (closed=%v), want listen error and store closed", err, closed)
	}
}

func TestRunRoleSelectionByMode(t *testing.T) {
	t.Parallel()
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	noopMigrate := func(context.Context, string, string, string) error { return nil }

	for _, tc := range []struct {
		name     string
		args     []string
		env      map[string]string
		wantRole string
	}{
		{"CoreIgnoresRoleEnv", []string{"--mode=core"}, map[string]string{"CORE_SPANNER_DATABASE_ROLE": store.ApproverDatabaseRole}, ""},
		{"ApproverUsesDefaultRole", []string{"--mode=approver"}, nil, store.ApproverDatabaseRole},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var gotRole string
			var closed bool
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if err := run(ctx, tc.args, io.Discard, testEnv(tc.env), ephemeralListen, logger, noopMigrate,
				func(_ context.Context, _, _, _, role string) (func(), error) {
					gotRole = role
					return func() { closed = true }, nil
				}); err != nil {
				t.Fatalf("run(%v): %v", tc.args, err)
			}
			if gotRole != tc.wantRole || !closed {
				t.Errorf("openStore role=%q closed=%v, want %q and true", gotRole, closed, tc.wantRole)
			}
		})
	}
}

func TestStartupBothModesSpannerOmni(t *testing.T) {
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		if os.Getenv("CORE_REQUIRE_SPANNER_TESTS") == "1" {
			t.Fatal("CORE_REQUIRE_SPANNER_TESTS=1 but SPANNER_EMULATOR_HOST is not set")
		}
		if os.Getenv("CORE_SPANNER_TEST_INSTANCE") == "" {
			t.Skip("set SPANNER_EMULATOR_HOST or CORE_SPANNER_TEST_INSTANCE to run Spanner Omni startup test")
		}
	}
	projectID := strings.TrimSpace(os.Getenv("CORE_SPANNER_TEST_PROJECT"))
	if projectID == "" {
		projectID = "default"
	}
	instanceID := strings.TrimSpace(os.Getenv("CORE_SPANNER_TEST_INSTANCE"))
	if instanceID == "" {
		instanceID = "default"
	}

	b := make([]byte, 4)
	_, _ = rand.Read(b)
	dbID := fmt.Sprintf("mc_cmd_%x", b)
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbID)
	t.Cleanup(func() {
		admin, err := database.NewDatabaseAdminClient(context.Background())
		if err != nil {
			return
		}
		defer func() { _ = admin.Close() }()
		if err := admin.DropDatabase(context.Background(), &databasepb.DropDatabaseRequest{Database: dbPath}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup DropDatabase(%s): %v", dbPath, err)
		}
	})

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	env := testEnv(map[string]string{
		"CORE_PROJECT_ID":       projectID,
		"CORE_SPANNER_INSTANCE": instanceID,
		"CORE_SPANNER_DATABASE": dbID,
	})
	unexpectedListen := func(string, string) (net.Listener, error) { return nil, errors.New("unexpected listen") }

	if err := run(t.Context(), []string{"--mode=core"}, io.Discard, env, unexpectedListen, logger, store.MigrateSchema, openSpannerStore); err == nil || !strings.Contains(err.Error(), "connect metadata store") {
		t.Fatalf("--mode=core before --migrate-schema err = %v, want connect metadata store error", err)
	}
	if err := run(t.Context(), []string{"--migrate-schema"}, io.Discard, env, ephemeralListen, logger, store.MigrateSchema, openSpannerStore); err != nil {
		t.Fatalf("--migrate-schema: %v", err)
	}

	// Boot both --mode=core and --mode=approver against live Spanner Omni using atomic ephemeral listeners.
	for _, tc := range []struct {
		args     []string
		wantMode string
	}{
		{[]string{"--mode=core"}, "core"},
		{[]string{"--mode=approver"}, "approver"},
	} {
		addrCh := make(chan string, 1)
		listen := func(network, _ string) (net.Listener, error) {
			ln, err := net.Listen(network, "127.0.0.1:0")
			if err == nil {
				addrCh <- ln.Addr().String()
			}
			return ln, err
		}

		ctx, cancel := context.WithCancel(t.Context())
		errCh := make(chan error, 1)
		go func() {
			errCh <- run(ctx, tc.args, io.Discard, env, listen, logger, store.MigrateSchema, openSpannerStore)
		}()

		var addr string
		select {
		case addr = <-addrCh:
		case err := <-errCh:
			t.Fatalf("run(%v) exited before listening: %v", tc.args, err)
		case <-time.After(10 * time.Second):
			cancel()
			t.Fatalf("run(%v) did not bind listener within 10s", tc.args)
		}

		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + addr + "/api/v1/health")
		if err != nil {
			cancel()
			t.Fatalf("GET /api/v1/health (%v): %v", tc.args, err)
		}
		var body map[string]string
		_ = json.NewDecoder(resp.Body).Decode(&body)
		_ = resp.Body.Close()

		cancel()
		if err := <-errCh; err != nil {
			t.Fatalf("run(%v) against Omni: %v", tc.args, err)
		}
		if resp.StatusCode != http.StatusOK || body["status"] != "ok" || body["mode"] != tc.wantMode {
			t.Errorf("health for %v = (%d, %+v), want 200 status=ok mode=%s", tc.args, resp.StatusCode, body, tc.wantMode)
		}
	}
}
