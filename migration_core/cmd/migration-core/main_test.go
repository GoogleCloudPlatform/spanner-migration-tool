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
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// testDeps returns working defaults for run; tests override single fields.
func testDeps() deps {
	return deps{
		getenv: testEnv(map[string]string{
			"CORE_PROJECT_ID":       "proj-1",
			"CORE_SPANNER_INSTANCE": "inst-1",
			"CORE_SPANNER_DATABASE": "db-1",
		}),
		listen:             func(network, _ string) (net.Listener, error) { return net.Listen(network, "127.0.0.1:0") },
		logger:             slog.New(slog.NewJSONHandler(io.Discard, nil)),
		setUpStateDatabase: func(context.Context, string, string, string) error { return nil },
	}
}

func testEnv(env map[string]string) func(string) string {
	return func(key string) string { return env[key] }
}

func TestHealthEndpoint(t *testing.T) {
	t.Parallel()

	mux := newMux()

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
	if body["status"] != "ok" {
		t.Errorf("health body = %+v, want status=ok", body)
	}

	postRec := httptest.NewRecorder()
	mux.ServeHTTP(postRec, httptest.NewRequest(http.MethodPost, "/api/v1/health", nil))
	if postRec.Code != http.StatusMethodNotAllowed {
		t.Errorf("POST /api/v1/health status = %d, want 405", postRec.Code)
	}
}

func TestServeGracefulShutdown(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	errCh := make(chan error, 1)
	go func() {
		errCh <- serve(ctx, ln, slog.New(slog.NewJSONHandler(io.Discard, nil)))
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
}

func TestServeClosedListener(t *testing.T) {
	t.Parallel()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	_ = ln.Close()
	if err := serve(t.Context(), ln, slog.New(slog.NewJSONHandler(io.Discard, nil))); err == nil {
		t.Fatal("serve on closed listener expected error, got nil")
	}
}

func TestRunInvalidPort(t *testing.T) {
	t.Parallel()
	d := testDeps()
	d.getenv = func(string) string { return "not-a-port" }
	d.listen = net.Listen
	if err := run(t.Context(), d); err == nil {
		t.Fatal("run with invalid PORT expected error, got nil")
	}
}

func TestRunDefaultPortAndCanceledContext(t *testing.T) {
	t.Parallel()
	var gotAddr string
	d := testDeps()
	d.listen = func(network, addr string) (net.Listener, error) {
		gotAddr = addr
		return net.Listen(network, "127.0.0.1:0")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, d); err != nil {
		t.Fatalf("run with default port: %v", err)
	}
	if gotAddr != ":"+defaultPort {
		t.Errorf("listen addr = %q, want :%s", gotAddr, defaultPort)
	}
}

func TestRunSetsUpStateDatabaseBeforeListening(t *testing.T) {
	t.Parallel()
	d := testDeps()
	d.getenv = testEnv(map[string]string{
		"GOOGLE_CLOUD_PROJECT":  "fallback-proj",
		"CORE_SPANNER_INSTANCE": "inst-1",
		"CORE_SPANNER_DATABASE": "db-1",
	})
	var calls []string
	d.setUpStateDatabase = func(_ context.Context, projectID, instanceID, databaseID string) error {
		calls = append(calls, "set up "+projectID+"/"+instanceID+"/"+databaseID)
		return nil
	}
	d.listen = func(network, _ string) (net.Listener, error) {
		calls = append(calls, "listen")
		return net.Listen(network, "127.0.0.1:0")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := run(ctx, d); err != nil {
		t.Fatalf("run: %v", err)
	}
	if want := []string{"set up fallback-proj/inst-1/db-1", "listen"}; !slices.Equal(calls, want) {
		t.Errorf("calls = %q, want %q", calls, want)
	}
}

func TestRunNeverListensWhenSetupFails(t *testing.T) {
	t.Parallel()
	errSetup := errors.New("setup failed")

	for _, tc := range []struct {
		name    string
		env     map[string]string
		wantErr string
	}{
		{
			name:    "MissingProject",
			env:     map[string]string{"CORE_SPANNER_INSTANCE": "i", "CORE_SPANNER_DATABASE": "d"},
			wantErr: "missing required configuration",
		},
		{
			name:    "MissingInstance",
			env:     map[string]string{"CORE_PROJECT_ID": "p", "CORE_SPANNER_DATABASE": "d"},
			wantErr: "missing required configuration",
		},
		{
			name:    "MissingDatabase",
			env:     map[string]string{"CORE_PROJECT_ID": "p", "CORE_SPANNER_INSTANCE": "i"},
			wantErr: "missing required configuration",
		},
		{
			name:    "StateDatabaseError",
			env:     map[string]string{"CORE_PROJECT_ID": "p", "CORE_SPANNER_INSTANCE": "i", "CORE_SPANNER_DATABASE": "d"},
			wantErr: errSetup.Error(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			d := testDeps()
			d.getenv = testEnv(tc.env)
			d.setUpStateDatabase = func(context.Context, string, string, string) error { return errSetup }
			d.listen = func(string, string) (net.Listener, error) {
				t.Error("listen was called")
				return nil, errors.New("unexpected listen")
			}
			if err := run(t.Context(), d); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("run error = %v, want it to contain %q", err, tc.wantErr)
			}
		})
	}
}
