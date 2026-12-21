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

package model

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func TestAppErrorConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		err    *AppError
		status int
		code   string
	}{
		{"BadRequest", BadRequest("BAD", "msg", nil), http.StatusBadRequest, "BAD"},
		{"Forbidden", Forbidden("FORBIDDEN", "msg", nil), http.StatusForbidden, "FORBIDDEN"},
		{"NotFound", NotFound("missing"), http.StatusNotFound, "NOT_FOUND"},
		{"Conflict", Conflict("DUP", "msg", nil), http.StatusConflict, "DUP"},
		{"Gone", Gone("EXPIRED", "msg", nil), http.StatusGone, "EXPIRED"},
		{"PreconditionFailed", PreconditionFailed("PRE", "msg", nil), http.StatusPreconditionFailed, "PRE"},
		{"ServiceUnavailable", ServiceUnavailable("DOWN", "msg", nil), http.StatusServiceUnavailable, "DOWN"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.err.HTTPStatus != tc.status {
				t.Errorf("HTTPStatus = %d, want %d", tc.err.HTTPStatus, tc.status)
			}
			if tc.err.Code != tc.code {
				t.Errorf("Code = %q, want %q", tc.err.Code, tc.code)
			}
			if !strings.HasPrefix(tc.err.Error(), tc.code+": ") {
				t.Errorf("Error() = %q, want prefix %q", tc.err.Error(), tc.code+": ")
			}
		})
	}
}

func TestJourneyAndModeDefaults(t *testing.T) {
	t.Parallel()

	if got := EffectiveJourney(""); got != JourneyOnlineWithFallback {
		t.Errorf("EffectiveJourney(\"\") = %q, want %q", got, JourneyOnlineWithFallback)
	}
	for _, j := range []JourneyType{JourneyOnlineWithFallback, JourneyOffline, JourneyOnlineWithoutFallback, JourneyLiveOnly} {
		if !j.Valid() {
			t.Errorf("JourneyType(%q).Valid() = false, want true", j)
		}
	}
	if JourneyType("unknown").Valid() {
		t.Error("JourneyType(\"unknown\").Valid() = true, want false")
	}

	if got := EffectiveMode(""); got != ModeProduction {
		t.Errorf("EffectiveMode(\"\") = %q, want %q", got, ModeProduction)
	}
	for _, m := range []MigrationMode{ModeProduction, ModeTest} {
		if !m.Valid() {
			t.Errorf("MigrationMode(%q).Valid() = false, want true", m)
		}
	}
	if MigrationMode("staging").Valid() {
		t.Error("MigrationMode(\"staging\").Valid() = true, want false")
	}
}

func TestMigrationStatusIsTerminal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		status MigrationStatus
		want   bool
	}{
		{StatusPlanning, false},
		{StatusInProgress, false},
		{StatusCutOver, false},
		{StatusCompleted, true},
		{StatusAborted, true},
	}
	for _, tc := range tests {
		if got := tc.status.IsTerminal(); got != tc.want {
			t.Errorf("MigrationStatus(%q).IsTerminal() = %v, want %v", tc.status, got, tc.want)
		}
	}
}

func TestOperationRecordHelpers(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)

	var history []OperationRecord
	initialResult := json.RawMessage(`{"step":1}`)
	UpsertOperationRecord(&history, OperationRecord{
		OperationID: "op-1",
		RequestID:   "req-1",
		Type:        "plan_migration",
		RequestHash: "abc",
		Status:      "IN_PROGRESS",
		Summary:     "started",
		ResultJSON:  initialResult,
		CreatedAt:   t0,
	})
	initialResult[0] = 'X'
	if string(history[0].ResultJSON) != `{"step":1}` {
		t.Fatalf("insert did not clone ResultJSON: got %s", history[0].ResultJSON)
	}

	updatedResult := json.RawMessage(`{"ok":true}`)
	UpsertOperationRecord(&history, OperationRecord{
		OperationID: "op-1",
		Status:      "SUCCEEDED",
		Summary:     "done",
		ResultJSON:  updatedResult,
		UpdatedAt:   t1,
	})
	updatedResult[0] = 'Y'

	// Updating with empty/conflicting immutable fields and zero UpdatedAt preserves existing values.
	UpsertOperationRecord(&history, OperationRecord{
		OperationID: "op-1",
		RequestID:   "req-conflict",
		Type:        "abort_migration",
		RequestHash: "xyz",
		Status:      "SUCCEEDED",
		Summary:     "done",
	})

	if len(history) != 1 {
		t.Fatalf("len(history) = %d, want 1", len(history))
	}
	want := OperationRecord{
		OperationID: "op-1",
		RequestID:   "req-1",
		Type:        "plan_migration",
		RequestHash: "abc",
		Status:      "SUCCEEDED",
		Summary:     "done",
		ResultJSON:  json.RawMessage(`{"ok":true}`),
		CreatedAt:   t0,
		UpdatedAt:   t1,
	}
	if diff := cmp.Diff(want, history[0]); diff != "" {
		t.Errorf("OperationRecord mismatch (-want +got):\n%s", diff)
	}

	got, ok := FindOperationRecord(history, "op-1")
	if !ok || got.Status != "SUCCEEDED" {
		t.Fatalf("FindOperationRecord(op-1) = (%+v, %v)", got, ok)
	}
	got.ResultJSON[0] = 'Z'
	if string(history[0].ResultJSON) != `{"ok":true}` {
		t.Errorf("FindOperationRecord did not clone ResultJSON: history mutated to %s", history[0].ResultJSON)
	}

	gotByReq, ok := FindOperationByRequestID(history, "req-1")
	if !ok || gotByReq.OperationID != "op-1" {
		t.Fatalf("FindOperationByRequestID(req-1) = (%+v, %v)", gotByReq, ok)
	}
	gotByReq.ResultJSON[0] = 'W'
	if string(history[0].ResultJSON) != `{"ok":true}` {
		t.Errorf("FindOperationByRequestID did not clone ResultJSON: history mutated to %s", history[0].ResultJSON)
	}

	if got, ok := FindOperationRecord(history, ""); ok || got != nil {
		t.Errorf("FindOperationRecord(\"\") = (%+v, %v), want (nil, false)", got, ok)
	}
	if got, ok := FindOperationByRequestID(history, ""); ok || got != nil {
		t.Errorf("FindOperationByRequestID(\"\") = (%+v, %v), want (nil, false)", got, ok)
	}
}
