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
	"reflect"
	"testing"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func seedOperationMut(migrationID string, rec model.OperationRecord) *spanner.Mutation {
	return spanner.Insert(OperationsTable, []string{
		"MigrationId", "OperationId", "RequestId", "Type", "RequestHash",
		"Status", "Summary", "ResultJson", "CreatedAt", "UpdatedAt",
	}, []any{
		migrationID, rec.OperationID, rec.RequestID, rec.Type, rec.RequestHash,
		rec.Status, rec.Summary, operationNullJSON(rec.ResultJSON), rec.CreatedAt, rec.UpdatedAt,
	})
}

func TestSpannerStoreOperationsContractOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)
	ctx := t.Context()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	st := newTestSpannerStore(t, projectID, instanceID, "mc_ops")

	m := sampleMigration("mig-ops", "10.0.0.1", t0)
	m.ActiveOperation = &model.ActiveOperation{
		OperationID:  "op-1",
		Type:         "start_bulk",
		Step:         "launch",
		StartedAt:    t0,
		StepDeadline: t0.Add(5 * time.Minute),
	}
	ver, err := st.Create(ctx, m)
	if err != nil {
		t.Fatalf("Create(mig-ops): %v", err)
	}
	if _, err := st.Create(ctx, sampleMigration("mig-other", "10.0.0.2", t0)); err != nil {
		t.Fatalf("Create(mig-other): %v", err)
	}

	op0 := model.OperationRecord{
		OperationID: "op-0", RequestID: "req-0", Type: "plan_migration", RequestHash: "h0",
		Status: "SUCCEEDED", Summary: "done", ResultJSON: json.RawMessage(`null`),
		CreatedAt: t0.Add(-time.Minute), UpdatedAt: t0.Add(-time.Minute),
	}
	op1 := model.OperationRecord{
		OperationID: "op-1", RequestID: "req-1", Type: "start_bulk", RequestHash: "h1",
		Status: "IN_PROGRESS", Summary: "running",
		CreatedAt: t0, UpdatedAt: t0,
	}
	if _, err := st.client.Apply(ctx, []*spanner.Mutation{
		seedOperationMut("mig-ops", op0),
		seedOperationMut("mig-ops", op1),
	}); err != nil {
		t.Fatalf("seed Operations: %v", err)
	}

	// Unique indexes reject duplicate (MigrationId, RequestId) and cross-migration duplicate OperationId.
	if _, err := st.client.Apply(ctx, []*spanner.Mutation{
		seedOperationMut("mig-ops", model.OperationRecord{
			OperationID: "op-dup-req", RequestID: "req-1", Type: "start_bulk", RequestHash: "h2",
			Status: "IN_PROGRESS", Summary: "dup", CreatedAt: t0, UpdatedAt: t0,
		}),
	}); appErrCode(unwrapTxnError(err)) != "ALREADY_EXISTS" {
		t.Errorf("duplicate (MigrationId, RequestId) code = %q (err=%v), want ALREADY_EXISTS", appErrCode(unwrapTxnError(err)), err)
	}
	if _, err := st.client.Apply(ctx, []*spanner.Mutation{
		seedOperationMut("mig-other", model.OperationRecord{
			OperationID: "op-1", RequestID: "req-other", Type: "start_bulk", RequestHash: "h2",
			Status: "IN_PROGRESS", Summary: "dup op", CreatedAt: t0, UpdatedAt: t0,
		}),
	}); appErrCode(unwrapTxnError(err)) != "ALREADY_EXISTS" {
		t.Errorf("duplicate OperationId code = %q (err=%v), want ALREADY_EXISTS", appErrCode(unwrapTxnError(err)), err)
	}

	// Get loads ordered OperationHistory and distinguishes SQL NULL vs JSON null.
	loaded, curVer, err := st.Get(ctx, "mig-ops")
	if err != nil || curVer != ver || len(loaded.OperationHistory) != 2 {
		t.Fatalf("Get = (%+v, %d, %v)", loaded, curVer, err)
	}
	if string(loaded.OperationHistory[0].ResultJSON) != "null" || loaded.OperationHistory[1].ResultJSON != nil {
		t.Errorf("ResultJSON NULL vs null mismatch: [0]=%q [1]=%v", loaded.OperationHistory[0].ResultJSON, loaded.OperationHistory[1].ResultJSON)
	}

	// Error paths and all three immutable-binding checks on FinishOperation.
	if _, err := st.FinishOperation(ctx, nil, curVer, model.OperationRecord{OperationID: "op-1"}); appErrCode(err) != "MISSING_MIGRATION_ID" {
		t.Errorf("FinishOperation(nil) code = %q, want MISSING_MIGRATION_ID", appErrCode(err))
	}
	if _, err := st.FinishOperation(ctx, sampleMigration("missing", "10.0.0.9", t0), 1, model.OperationRecord{OperationID: "op-1"}); appErrCode(err) != "NOT_FOUND" {
		t.Errorf("FinishOperation(missing mig) code = %q, want NOT_FOUND", appErrCode(err))
	}
	if _, err := st.FinishOperation(ctx, loaded, 999, model.OperationRecord{OperationID: "op-1"}); appErrCode(err) != "CONCURRENT_MODIFICATION" {
		t.Errorf("FinishOperation(stale ver) code = %q, want CONCURRENT_MODIFICATION", appErrCode(err))
	}
	if _, err := st.FinishOperation(ctx, loaded, curVer, model.OperationRecord{OperationID: "op-missing"}); appErrCode(err) != "NOT_FOUND" {
		t.Errorf("FinishOperation(missing op) code = %q, want NOT_FOUND", appErrCode(err))
	}
	for _, tc := range []struct {
		name string
		rec  model.OperationRecord
	}{
		{"RequestID", model.OperationRecord{OperationID: "op-1", RequestID: "req-tampered", Status: "SUCCEEDED"}},
		{"Type", model.OperationRecord{OperationID: "op-1", Type: "tampered_type", Status: "SUCCEEDED"}},
		{"RequestHash", model.OperationRecord{OperationID: "op-1", RequestHash: "h-tampered", Status: "SUCCEEDED"}},
	} {
		if _, err := st.FinishOperation(ctx, loaded, curVer, tc.rec); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Errorf("FinishOperation(%s mismatch) code = %q, want OPERATION_CONFLICT", tc.name, appErrCode(err))
		}
	}

	// Finish op-1 with lossless 64-bit JSON and clear ActiveOperation.
	finishTime := t0.Add(time.Minute)
	bigJSON := json.RawMessage(`{"rows":9007199254740993}`)
	loaded.ActiveOperation = nil
	loaded.UpdatedAt = finishTime
	nextVer, err := st.FinishOperation(ctx, loaded, curVer, model.OperationRecord{
		OperationID: "op-1",
		Status:      "SUCCEEDED",
		Summary:     "bulk done",
		ResultJSON:  bigJSON,
		UpdatedAt:   finishTime,
	})
	if err != nil || nextVer != curVer+1 {
		t.Fatalf("FinishOperation = (%d, %v)", nextVer, err)
	}

	// Plain Update on Migrations preserves both Operations rows untouched.
	loaded.Status = model.StatusCutOver
	loaded.OperationHistory = nil
	if _, err := st.Update(ctx, loaded, nextVer); err != nil {
		t.Fatalf("Update after FinishOperation: %v", err)
	}
	after, _, err := st.Get(ctx, "mig-ops")
	if err != nil || len(after.OperationHistory) != 2 {
		t.Fatalf("Get after Update = (%+v, %v), want 2 ops", after, err)
	}
	if !reflect.DeepEqual(after.OperationHistory[0], op0) {
		t.Errorf("op-0 changed:\ngot:  %+v\nwant: %+v", after.OperationHistory[0], op0)
	}
	wantOp1 := model.OperationRecord{
		OperationID: "op-1",
		RequestID:   "req-1",
		Type:        "start_bulk",
		RequestHash: "h1",
		Status:      "SUCCEEDED",
		Summary:     "bulk done",
		ResultJSON:  bigJSON,
		CreatedAt:   t0,
		UpdatedAt:   finishTime,
	}
	if !reflect.DeepEqual(after.OperationHistory[1], wantOp1) {
		t.Errorf("op-1 mismatch:\ngot:  %+v\nwant: %+v", after.OperationHistory[1], wantOp1)
	}
}
