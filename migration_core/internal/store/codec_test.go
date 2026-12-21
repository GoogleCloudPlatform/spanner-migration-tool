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

package store

import (
	"encoding/json"
	"errors"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func appErrCode(err error) string {
	if err == nil {
		return ""
	}
	var appErr *model.AppError
	if errors.As(err, &appErr) {
		return appErr.Code
	}
	return "<non-app-error>"
}

func TestMergeOperationHistory(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	existing := []model.OperationRecord{{
		OperationID: "op-1",
		RequestID:   "req-1",
		Type:        "plan_migration",
		RequestHash: "h1",
		Status:      "IN_PROGRESS",
		Summary:     "started",
		ResultJSON:  json.RawMessage(`{"n":9007199254740993}`),
		CreatedAt:   t0,
		UpdatedAt:   t0,
	}}

	t.Run("PreservesExistingOnOmissionAndClonesJSON", func(t *testing.T) {
		t.Parallel()
		got, err := mergeOperationHistory(existing, nil)
		if err != nil {
			t.Fatalf("mergeOperationHistory(omitted): %v", err)
		}
		if len(got) != 1 || got[0].OperationID != "op-1" {
			t.Fatalf("got = %+v, want [op-1]", got)
		}
		got[0].ResultJSON[0] = 'X'
		if string(existing[0].ResultJSON) != `{"n":9007199254740993}` {
			t.Errorf("existing ResultJSON mutated: %s", existing[0].ResultJSON)
		}
	})

	t.Run("UpdatesInPlaceAndSortsDeterministically", func(t *testing.T) {
		t.Parallel()
		incoming := []model.OperationRecord{
			{OperationID: "op-late", RequestID: "req-late", Type: "start_bulk", Status: "IN_PROGRESS", CreatedAt: t1},
			{OperationID: "op-1", RequestID: "req-1", Status: "SUCCEEDED", Summary: "done", UpdatedAt: t1},
			{OperationID: "op-early", RequestID: "req-early", Type: "plan_migration", Status: "SUCCEEDED", CreatedAt: t0.Add(-time.Minute)},
		}
		got, err := mergeOperationHistory(existing, incoming)
		if err != nil {
			t.Fatalf("mergeOperationHistory: %v", err)
		}
		gotIDs := []string{got[0].OperationID, got[1].OperationID, got[2].OperationID}
		if diff := cmp.Diff([]string{"op-early", "op-1", "op-late"}, gotIDs); diff != "" {
			t.Errorf("order mismatch (-want +got):\n%s", diff)
		}
		if got[1].Type != "plan_migration" || got[1].RequestHash != "h1" || string(got[1].ResultJSON) != `{"n":9007199254740993}` {
			t.Errorf("update did not preserve immutable fields: %+v", got[1])
		}
	})

	t.Run("RejectsDuplicatesConflictsAndInvalidJSON", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name     string
			incoming []model.OperationRecord
			wantCode string
		}{
			{
				name:     "EmptyOpID",
				incoming: []model.OperationRecord{{RequestID: "req-x"}},
				wantCode: "INVALID_OPERATION",
			},
			{
				name: "DuplicateOpIDInSlice",
				incoming: []model.OperationRecord{
					{OperationID: "op-a", RequestID: "r1"},
					{OperationID: "op-a", RequestID: "r2"},
				},
				wantCode: "OPERATION_CONFLICT",
			},
			{
				name: "DuplicateRequestIDInSlice",
				incoming: []model.OperationRecord{
					{OperationID: "op-a", RequestID: "r1"},
					{OperationID: "op-b", RequestID: "r1"},
				},
				wantCode: "OPERATION_CONFLICT",
			},
			{
				name:     "ReboundExistingRequestID",
				incoming: []model.OperationRecord{{OperationID: "op-other", RequestID: "req-1"}},
				wantCode: "OPERATION_CONFLICT",
			},
			{
				name:     "ReboundExistingOperationID",
				incoming: []model.OperationRecord{{OperationID: "op-1", RequestID: "req-other"}},
				wantCode: "OPERATION_CONFLICT",
			},
			{
				name:     "InvalidResultJSON",
				incoming: []model.OperationRecord{{OperationID: "op-2", RequestID: "req-2", ResultJSON: json.RawMessage(`{bad`)}},
				wantCode: "INVALID_JSON",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := mergeOperationHistory(existing, tc.incoming)
				if got := appErrCode(err); got != tc.wantCode {
					t.Errorf("code = %q (err=%v), want %q", got, err, tc.wantCode)
				}
			})
		}
	})
}

func TestActiveSourceTargetKeyCodec(t *testing.T) {
	t.Parallel()

	m := &model.Migration{
		MigrationID: "orders",
		Status:      model.StatusPlanning,
		Source: model.SourceConfig{
			Shards: []model.Shard{{LogicalShardID: "s1", Host: "10.0.0.1", DBName: "orders"}},
		},
		Target:      model.TargetConfig{InstanceID: "prod", DatabaseID: "orders"},
		Environment: model.Environment{ProjectID: "proj"},
	}

	k := activeSourceTargetKey(m)
	if !k.Valid || len(k.StringVal) != 64 {
		t.Fatalf("activeSourceTargetKey(active) = %+v, want valid 64-char hex", k)
	}

	for _, status := range []model.MigrationStatus{model.StatusCompleted, model.StatusAborted} {
		m.Status = status
		if got := activeSourceTargetKey(m); got.Valid {
			t.Errorf("activeSourceTargetKey(%s) = %+v, want NULL", status, got)
		}
	}
}

func TestRowCodecsAndUnwrapTxnError(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	m := &model.Migration{
		MigrationID: "orders",
		Status:      model.StatusInProgress,
		Journey:     model.JourneyOffline,
		Mode:        model.ModeTest,
		CreatedAt:   t0,
		UpdatedAt:   t0,
		ActiveOperation: &model.ActiveOperation{
			OperationID:  "op-1",
			Type:         "start_bulk",
			Step:         "launch",
			StartedAt:    t0,
			StepDeadline: t0.Add(time.Minute),
		},
	}
	ops := []model.OperationRecord{{
		OperationID: "op-1",
		RequestID:   "req-1",
		Type:        "start_bulk",
		Status:      "IN_PROGRESS",
		CreatedAt:   t0,
		UpdatedAt:   t0,
	}}
	if muts := buildMigrationMutations(m, ops, 2); len(muts) != 2 {
		t.Fatalf("len(buildMigrationMutations) = %d, want 2", len(muts))
	}

	migRow, err := spanner.NewRow(
		[]string{"MigrationId", "Status", "ConfigJson", "StagesJson", "PreconditionsJson", "IssuesJson",
			"ActiveOpId", "ActiveOpType", "ActiveOpStep", "ActiveOpStartedAt", "ActiveOpDeadline",
			"Version", "CreatedAt", "UpdatedAt"},
		[]any{"orders", "in_progress",
			spanner.NullJSON{Value: migrationConfigBlob{Journey: model.JourneyOffline, Mode: model.ModeTest}, Valid: true},
			spanner.NullJSON{Value: model.StageRecords{}, Valid: true},
			spanner.NullJSON{Value: map[string][]model.PreconditionCheck{}, Valid: true},
			spanner.NullJSON{Value: []model.Issue{}, Valid: true},
			spanner.NullString{StringVal: "op-1", Valid: true},
			spanner.NullString{StringVal: "start_bulk", Valid: true},
			spanner.NullString{StringVal: "launch", Valid: true},
			spanner.NullTime{Time: t0, Valid: true},
			spanner.NullTime{Time: t0.Add(time.Minute), Valid: true},
			int64(2), t0, t0},
	)
	if err != nil {
		t.Fatalf("spanner.NewRow(migration): %v", err)
	}
	gotMig, ver, err := scanMigrationRow(migRow)
	if err != nil || ver != 2 || gotMig.Journey != model.JourneyOffline || gotMig.ActiveOperation == nil {
		t.Fatalf("scanMigrationRow = (%+v, ver=%d, err=%v)", gotMig, ver, err)
	}

	opRow, err := spanner.NewRow(
		[]string{"MigrationId", "OperationId", "RequestId", "Type", "RequestHash", "Status", "Summary", "ResultJson", "CreatedAt", "UpdatedAt"},
		[]any{"orders", "op-1", "req-1", "start_bulk", "h1", "SUCCEEDED", "ok", spanner.NullString{StringVal: `{"n":9007199254740993}`, Valid: true}, t0, t0},
	)
	if err != nil {
		t.Fatalf("spanner.NewRow(op): %v", err)
	}
	gotOp, migID, err := scanOperationRow(opRow)
	if err != nil || migID != "orders" || string(gotOp.ResultJSON) != `{"n":9007199254740993}` {
		t.Fatalf("scanOperationRow = (%+v, %q, %v)", gotOp, migID, err)
	}

	if err := unwrapTxnError(nil); err != nil {
		t.Errorf("unwrapTxnError(nil) = %v, want nil", err)
	}
	if got := appErrCode(unwrapTxnError(model.NotFound("x"))); got != "NOT_FOUND" {
		t.Errorf("unwrapTxnError(AppError) code = %q, want NOT_FOUND", got)
	}
	if got := appErrCode(unwrapTxnError(status.Error(codes.AlreadyExists, "dup"))); got != "ALREADY_EXISTS" {
		t.Errorf("unwrapTxnError(AlreadyExists) code = %q, want ALREADY_EXISTS", got)
	}
	plainErr := errors.New("boom")
	if !errors.Is(unwrapTxnError(plainErr), plainErr) {
		t.Errorf("unwrapTxnError(plain) did not return original error")
	}
}
