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
	"testing"
	"time"
)

func TestListenPort(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		want    string
		wantErr bool
	}{
		{"Default", "", "8080", false},
		{"Custom", "9090", "9090", false},
		{"Zero", "0", "", true},
		{"TooHigh", "70000", "", true},
		{"NonNumeric", "abc", "", true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, err := listenPort(tc.raw)
			if (err != nil) != tc.wantErr {
				t.Fatalf("listenPort(%q) err = %v, wantErr %v", tc.raw, err, tc.wantErr)
			}
			if got != tc.want {
				t.Errorf("listenPort(%q) = %q, want %q", tc.raw, got, tc.want)
			}
		})
	}
}

func TestRunMigrateSchema(t *testing.T) {
	t.Parallel()

	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	mapEnv := func(m map[string]string) func(string) string {
		return func(k string) string { return m[k] }
	}

	t.Run("ForwardsConfigWithCoreProjectPrecedence", func(t *testing.T) {
		t.Parallel()
		var gotProj, gotInst, gotDB string
		err := runMigrateSchema(t.Context(), mapEnv(map[string]string{
			"CORE_PROJECT_ID":       "my-proj",
			"GOOGLE_CLOUD_PROJECT":  "other-proj",
			"CORE_SPANNER_INSTANCE": "my-inst",
			"CORE_SPANNER_DATABASE": "my-db",
		}), logger, func(_ context.Context, proj, inst, db string) error {
			gotProj, gotInst, gotDB = proj, inst, db
			return nil
		})
		if err != nil {
			t.Fatalf("runMigrateSchema() unexpected error: %v", err)
		}
		if gotProj != "my-proj" || gotInst != "my-inst" || gotDB != "my-db" {
			t.Errorf("called with (%q, %q, %q), want (my-proj, my-inst, my-db)", gotProj, gotInst, gotDB)
		}
	})

	t.Run("FallsBackToGoogleCloudProject", func(t *testing.T) {
		t.Parallel()
		var gotProj string
		err := runMigrateSchema(t.Context(), mapEnv(map[string]string{
			"GOOGLE_CLOUD_PROJECT":  "fallback-proj",
			"CORE_SPANNER_INSTANCE": "my-inst",
			"CORE_SPANNER_DATABASE": "my-db",
		}), logger, func(_ context.Context, proj, _, _ string) error {
			gotProj = proj
			return nil
		})
		if err != nil || gotProj != "fallback-proj" {
			t.Fatalf("runMigrateSchema() = (proj=%q, err=%v), want (fallback-proj, nil)", gotProj, err)
		}
	})

	t.Run("MissingConfigAndErrorPropagation", func(t *testing.T) {
		t.Parallel()
		if err := runMigrateSchema(t.Context(), mapEnv(map[string]string{}), logger, nil); err == nil {
			t.Error("expected error on missing env vars, got nil")
		}
		wantErr := errors.New("ddl failed")
		err := runMigrateSchema(t.Context(), mapEnv(map[string]string{
			"CORE_PROJECT_ID":       "p",
			"CORE_SPANNER_INSTANCE": "i",
			"CORE_SPANNER_DATABASE": "d",
		}), logger, func(context.Context, string, string, string) error {
			return wantErr
		})
		if !errors.Is(err, wantErr) {
			t.Fatalf("runMigrateSchema() err = %v, want wrapped %v", err, wantErr)
		}
	})
}

func TestParseFlags(t *testing.T) {
	t.Parallel()

	if got, err := parseFlags([]string{"--migrate-schema"}, io.Discard); err != nil || !got {
		t.Errorf("parseFlags(--migrate-schema) = (%v, %v), want (true, nil)", got, err)
	}
	if got, err := parseFlags(nil, io.Discard); err != nil || got {
		t.Errorf("parseFlags(nil) = (%v, %v), want (false, nil)", got, err)
	}
	if _, err := parseFlags([]string{"extra"}, io.Discard); err == nil {
		t.Error("parseFlags(extra) expected error, got nil")
	}
}

func TestHealthEndpoint(t *testing.T) {
	t.Parallel()

	mux := newMux(slog.New(slog.NewJSONHandler(io.Discard, nil)))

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
