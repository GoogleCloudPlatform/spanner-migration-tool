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
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestAppErrorConstructors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		err       *AppError
		want      AppError
		wantError string
	}{
		{
			name:      "BadRequest",
			err:       BadRequest("BAD", "bad input", map[string]string{"field": "port"}),
			want:      AppError{HTTPStatus: 400, Code: "BAD", Message: "bad input", Details: map[string]string{"field": "port"}},
			wantError: "BAD: bad input",
		},
		{
			name:      "NotFound",
			err:       NotFound("missing"),
			want:      AppError{HTTPStatus: 404, Code: "NOT_FOUND", Message: "missing"},
			wantError: "NOT_FOUND: missing",
		},
		{
			name:      "Conflict",
			err:       Conflict("DUPLICATE", "already running", map[string]string{"migration_id": "m1"}),
			want:      AppError{HTTPStatus: 409, Code: "DUPLICATE", Message: "already running", Details: map[string]string{"migration_id": "m1"}},
			wantError: "DUPLICATE: already running",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if diff := cmp.Diff(tc.want, *tc.err); diff != "" {
				t.Errorf("AppError mismatch (-want +got):\n%s", diff)
			}
			if got := tc.err.Error(); got != tc.wantError {
				t.Errorf("Error() = %q, want %q", got, tc.wantError)
			}
		})
	}
}
