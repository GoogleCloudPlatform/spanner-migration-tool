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
	"net/http"
	"testing"
)

func TestAppErrorConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		err        *AppError
		wantStatus int
		wantCode   string
	}{
		{"BadRequest", BadRequest("BAD", "bad input", map[string]string{"f": "x"}), http.StatusBadRequest, "BAD"},
		{"Forbidden", Forbidden("FORBID", "no", nil), http.StatusForbidden, "FORBID"},
		{"NotFound", NotFound("missing"), http.StatusNotFound, "NOT_FOUND"},
		{"Conflict", Conflict("CONF", "conflict", nil), http.StatusConflict, "CONF"},
		{"Gone", Gone("EXPIRED", "gone", nil), http.StatusGone, "EXPIRED"},
		{"PreconditionFailed", PreconditionFailed("PRE", "not ready", nil), http.StatusPreconditionFailed, "PRE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if tc.err.HTTPStatus != tc.wantStatus {
				t.Errorf("HTTPStatus = %d, want %d", tc.err.HTTPStatus, tc.wantStatus)
			}
			if tc.err.Code != tc.wantCode {
				t.Errorf("Code = %q, want %q", tc.err.Code, tc.wantCode)
			}
			if want := tc.wantCode + ": " + tc.err.Message; tc.err.Error() != want {
				t.Errorf("Error() = %q, want %q", tc.err.Error(), want)
			}
		})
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
			t.Errorf("(%q).IsTerminal() = %v, want %v", tc.status, got, tc.want)
		}
	}
}
