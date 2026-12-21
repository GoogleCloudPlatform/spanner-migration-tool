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
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func sampleMigration(id, host string, ts time.Time) *model.Migration {
	return &model.Migration{
		MigrationID:           id,
		EnvironmentName:       "staging",
		CreatedAt:             ts,
		UpdatedAt:             ts,
		Status:                model.StatusPlanning,
		Journey:               model.JourneyOnlineWithFallback,
		Mode:                  model.ModeProduction,
		PinnedTemplateVersion: "2026-01-01-00_RC00",
		Source: model.SourceConfig{
			Dialect: "mysql",
			Shards: []model.Shard{{
				LogicalShardID:   "shard1",
				Host:             host,
				Port:             3306,
				DBName:           "orders",
				User:             "mig",
				SecretManagerURI: "projects/p/secrets/s/versions/1",
			}},
		},
		Target: model.TargetConfig{
			ProjectID:          "p",
			InstanceID:         "prod",
			DatabaseID:         "orders",
			MetadataDatabaseID: "orders-meta",
		},
		Environment: model.Environment{
			ProjectID:                 "p",
			Region:                    "us-central1",
			Network:                   "default",
			Subnetwork:                "default",
			WorkerServiceAccount:      "worker@p.iam.gserviceaccount.com",
			ArtifactBucket:            "my-bucket",
			BigQueryValidationDataset: "val_ds",
		},
		ExecutionConfig: model.ExecutionConfig{
			WorkerMachineType: "n2-standard-4",
			NumWorkers:        2,
			MaxWorkers:        8,
		},
		Stages: model.StageRecords{
			ChangeCapture: model.ChangeCaptureStage{StreamID: id + "-stream"},
		},
		Preconditions: map[string][]model.PreconditionCheck{
			"plan_migration": {{
				Name:      "template_exists",
				Stage:     "plan_migration",
				Status:    "PASSED",
				Message:   "ok",
				CheckedAt: ts,
			}},
		},
		Issues: []model.Issue{{
			ID:       "warn-1",
			Severity: "WARNING",
			Problem:  "check lag",
			Status:   "OPEN",
			RaisedAt: ts,
		}},
		OperationHistory: []model.OperationRecord{{
			OperationID: "op-" + id,
			RequestID:   "req-" + id,
			Type:        "plan_migration",
			RequestHash: "hash-" + id,
			Status:      "SUCCEEDED",
			Summary:     "Saved draft plan.",
			ResultJSON:  json.RawMessage(`{"n":9007199254740993}`),
			CreatedAt:   ts,
			UpdatedAt:   ts,
		}},
	}
}

func runStateStoreContractTests(t *testing.T, newStore func(t *testing.T) StateStore) {
	t.Helper()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)

	t.Run("CreateGetListAndLosslessInt64JSON", func(t *testing.T) {
		ctx := t.Context()
		st := newStore(t)

		emptyList, err := st.List(ctx)
		if err != nil {
			t.Fatalf("List(empty) unexpected error: %v", err)
		}
		if emptyList == nil || len(emptyList) != 0 {
			t.Fatalf("List(empty) = %#v, want non-nil empty slice", emptyList)
		}

		m1 := sampleMigration("mig-a", "10.0.0.1", t0)
		m2 := sampleMigration("mig-b", "10.0.0.2", t1)
		m2.Journey = model.JourneyOffline
		m2.Mode = model.ModeTest

		v1, err := st.Create(ctx, m1)
		if err != nil || v1 != 1 {
			t.Fatalf("Create(mig-a) = (%d, %v), want (1, nil)", v1, err)
		}
		if _, err := st.Create(ctx, m2); err != nil {
			t.Fatalf("Create(mig-b) unexpected error: %v", err)
		}

		m1.Status = model.StatusAborted

		got, ver, err := st.Get(ctx, "mig-a")
		if err != nil || ver != 1 {
			t.Fatalf("Get(mig-a) = (ver=%d, err=%v), want (1, nil)", ver, err)
		}
		want := sampleMigration("mig-a", "10.0.0.1", t0)
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("Get(mig-a) mismatch (-want +got):\n%s", diff)
		}
		if len(got.OperationHistory) != 1 || string(got.OperationHistory[0].ResultJSON) != `{"n":9007199254740993}` {
			t.Errorf("Get OperationHistory = %+v, want lossless int64 JSON", got.OperationHistory)
		}

		list, err := st.List(ctx)
		if err != nil {
			t.Fatalf("List() unexpected error: %v", err)
		}
		if len(list) != 2 || list[0].MigrationID != "mig-a" || list[1].MigrationID != "mig-b" {
			t.Fatalf("List() = %+v, want [mig-a, mig-b]", list)
		}
		if list[1].Journey != model.JourneyOffline || list[1].Mode != model.ModeTest {
			t.Errorf("List()[1] journey/mode = (%q, %q), want (offline, test)", list[1].Journey, list[1].Mode)
		}
	})

	t.Run("DuplicateIDAndNotFound", func(t *testing.T) {
		ctx := t.Context()
		st := newStore(t)

		m := sampleMigration("mig-dup", "10.0.0.1", t0)
		if _, err := st.Create(ctx, m); err != nil {
			t.Fatalf("Create: %v", err)
		}
		if _, err := st.Create(ctx, m); appErrCode(err) != "ALREADY_EXISTS" {
			t.Errorf("duplicate Create code = %q (err=%v), want ALREADY_EXISTS", appErrCode(err), err)
		}
		if _, _, err := st.Get(ctx, "missing"); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("Get(missing) code = %q (err=%v), want NOT_FOUND", appErrCode(err), err)
		}
		if _, err := st.Update(ctx, sampleMigration("missing", "10.0.0.9", t0), 1); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("Update(missing) code = %q (err=%v), want NOT_FOUND", appErrCode(err), err)
		}
	})

	t.Run("OptimisticVersionCAS", func(t *testing.T) {
		ctx := t.Context()
		st := newStore(t)

		m := sampleMigration("mig-cas", "10.0.0.1", t0)
		ver, err := st.Create(ctx, m)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		m.Status = model.StatusInProgress
		m.UpdatedAt = t1
		ver2, err := st.Update(ctx, m, ver)
		if err != nil || ver2 != 2 {
			t.Fatalf("Update(v1) = (%d, %v), want (2, nil)", ver2, err)
		}

		if _, err := st.Update(ctx, m, ver); appErrCode(err) != "CONCURRENT_MODIFICATION" {
			t.Errorf("stale Update code = %q (err=%v), want CONCURRENT_MODIFICATION", appErrCode(err), err)
		}
	})

	t.Run("OperationHistoryPreservationAndConflicts", func(t *testing.T) {
		ctx := t.Context()
		st := newStore(t)

		m := sampleMigration("mig-audit", "10.0.0.1", t0)
		ver, err := st.Create(ctx, m)
		if err != nil {
			t.Fatalf("Create: %v", err)
		}

		// Update omitting OperationHistory must retain existing audit rows.
		m.Status = model.StatusInProgress
		m.OperationHistory = nil
		ver, err = st.Update(ctx, m, ver)
		if err != nil {
			t.Fatalf("Update(omitted history): %v", err)
		}
		got, _, err := st.Get(ctx, "mig-audit")
		if err != nil {
			t.Fatalf("Get(mig-audit): %v", err)
		}
		if len(got.OperationHistory) != 1 || got.OperationHistory[0].OperationID != "op-mig-audit" {
			t.Fatalf("audit row lost after omitted Update: %+v", got.OperationHistory)
		}

		// Conflicting binding (same request_id -> different operation_id) must fail and roll back status.
		m.Status = model.StatusCutOver
		m.OperationHistory = []model.OperationRecord{{
			OperationID: "op-other", RequestID: "req-mig-audit", Type: "start_bulk", Status: "IN_PROGRESS", CreatedAt: t1,
		}}
		if _, err := st.Update(ctx, m, ver); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Fatalf("rebound request_id code = %q (err=%v), want OPERATION_CONFLICT", appErrCode(err), err)
		}
		afterRollback, curVer, err := st.Get(ctx, "mig-audit")
		if err != nil {
			t.Fatalf("Get after rollback: %v", err)
		}
		if curVer != ver || afterRollback.Status != model.StatusInProgress {
			t.Errorf("failed Update did not roll back: ver=%d status=%q", curVer, afterRollback.Status)
		}

		// Duplicate operation_id or duplicate request_id in one input slice must fail.
		m.Status = model.StatusInProgress
		m.OperationHistory = []model.OperationRecord{
			{OperationID: "op-dup", RequestID: "req-1", Type: "start_bulk", Status: "IN_PROGRESS", CreatedAt: t1},
			{OperationID: "op-dup", RequestID: "req-2", Type: "start_bulk", Status: "SUCCEEDED", CreatedAt: t1},
		}
		if _, err := st.Update(ctx, m, ver); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Errorf("duplicate operation_id code = %q (err=%v), want OPERATION_CONFLICT", appErrCode(err), err)
		}
		m.OperationHistory = []model.OperationRecord{
			{OperationID: "op-a", RequestID: "req-dup", Type: "start_bulk", Status: "IN_PROGRESS", CreatedAt: t1},
			{OperationID: "op-b", RequestID: "req-dup", Type: "start_bulk", Status: "SUCCEEDED", CreatedAt: t1},
		}
		if _, err := st.Update(ctx, m, ver); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Errorf("duplicate request_id code = %q (err=%v), want OPERATION_CONFLICT", appErrCode(err), err)
		}

		// Cross-migration duplicate OperationID must fail.
		other := sampleMigration("mig-other", "10.0.0.2", t1)
		other.OperationHistory[0].OperationID = "op-mig-audit"
		if _, err := st.Create(ctx, other); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Errorf("cross-migration duplicate OperationID code = %q (err=%v), want OPERATION_CONFLICT", appErrCode(err), err)
		}

		// Out-of-order CreatedAt inserts (including nil ResultJSON) return sorted by (CreatedAt, OperationID).
		m.OperationHistory = []model.OperationRecord{
			{OperationID: "op-late", RequestID: "req-late", Type: "start_bulk", Status: "IN_PROGRESS", CreatedAt: t1.Add(time.Minute)},
			{OperationID: "op-early", RequestID: "req-early", Type: "plan_migration", Status: "SUCCEEDED", CreatedAt: t0.Add(-time.Minute)},
		}
		if _, err := st.Update(ctx, m, ver); err != nil {
			t.Fatalf("Update(sorted): %v", err)
		}
		sorted, _, err := st.Get(ctx, "mig-audit")
		if err != nil {
			t.Fatalf("Get(sorted): %v", err)
		}
		if len(sorted.OperationHistory) != 3 {
			t.Fatalf("len(OperationHistory) = %d, want 3", len(sorted.OperationHistory))
		}
		gotIDs := []string{sorted.OperationHistory[0].OperationID, sorted.OperationHistory[1].OperationID, sorted.OperationHistory[2].OperationID}
		if diff := cmp.Diff([]string{"op-early", "op-mig-audit", "op-late"}, gotIDs); diff != "" {
			t.Errorf("OperationHistory order mismatch (-want +got):\n%s", diff)
		}
		if sorted.OperationHistory[2].ResultJSON != nil {
			t.Errorf("in-progress op ResultJSON = %q, want nil", sorted.OperationHistory[2].ResultJSON)
		}
		lateOp, _, err := st.GetOperationByID(ctx, "op-late")
		if err != nil {
			t.Fatalf("GetOperationByID(op-late): %v", err)
		}
		if lateOp.ResultJSON != nil {
			t.Errorf("GetOperationByID(op-late) ResultJSON = %q, want nil", lateOp.ResultJSON)
		}
	})

	t.Run("ActiveSourceTargetDedupAndReuseAfterTerminal", func(t *testing.T) {
		for _, terminalStatus := range []model.MigrationStatus{model.StatusCompleted, model.StatusAborted} {
			t.Run(string(terminalStatus), func(t *testing.T) {
				ctx := t.Context()
				st := newStore(t)

				first := sampleMigration("mig-1", "10.0.0.5", t0)
				ver, err := st.Create(ctx, first)
				if err != nil {
					t.Fatalf("Create(mig-1): %v", err)
				}

				dup := sampleMigration("mig-2", "10.0.0.5", t1)
				if _, err := st.Create(ctx, dup); appErrCode(err) != "DUPLICATE_ACTIVE_MIGRATION" {
					t.Fatalf("duplicate source-target Create code = %q (err=%v), want DUPLICATE_ACTIVE_MIGRATION", appErrCode(err), err)
				}

				first.Status = terminalStatus
				first.UpdatedAt = t1
				if _, err := st.Update(ctx, first, ver); err != nil {
					t.Fatalf("Update(mig-1 -> %s): %v", terminalStatus, err)
				}

				if _, err := st.Create(ctx, dup); err != nil {
					t.Fatalf("Create(mig-2) after %s failed: %v", terminalStatus, err)
				}
			})
		}
	})

	t.Run("GetOperationByID", func(t *testing.T) {
		ctx := t.Context()
		st := newStore(t)

		m := sampleMigration("mig-op", "10.0.0.1", t0)
		if _, err := st.Create(ctx, m); err != nil {
			t.Fatalf("Create: %v", err)
		}

		rec, migID, err := st.GetOperationByID(ctx, "op-mig-op")
		if err != nil {
			t.Fatalf("GetOperationByID(found): %v", err)
		}
		if migID != "mig-op" {
			t.Errorf("migID = %q, want mig-op", migID)
		}
		if diff := cmp.Diff(m.OperationHistory[0], *rec); diff != "" {
			t.Errorf("OperationRecord mismatch (-want +got):\n%s", diff)
		}
		if string(rec.ResultJSON) != `{"n":9007199254740993}` {
			t.Errorf("GetOperationByID ResultJSON = %s, want lossless int64 JSON", rec.ResultJSON)
		}

		if _, _, err := st.GetOperationByID(ctx, "op-missing"); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("GetOperationByID(missing) code = %q (err=%v), want NOT_FOUND", appErrCode(err), err)
		}
		if _, _, err := st.GetOperationByID(ctx, ""); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("GetOperationByID(empty) code = %q (err=%v), want NOT_FOUND", appErrCode(err), err)
		}
	})
}

func TestMemoryStoreContract(t *testing.T) {
	t.Parallel()
	runStateStoreContractTests(t, func(*testing.T) StateStore {
		return NewMemoryStore()
	})
}

func TestSpannerStoreContractOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)

	runStateStoreContractTests(t, func(t *testing.T) StateStore {
		t.Helper()
		ctx := t.Context()
		dbID := uniqueTestDBID(t, "mc_crud")
		registerDropDatabase(t, projectID, instanceID, dbID)
		if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
			t.Fatalf("MigrateSchema(%s): %v", dbID, err)
		}
		st, err := NewSpannerStore(ctx, projectID, instanceID, dbID)
		if err != nil {
			t.Fatalf("NewSpannerStore(%s): %v", dbID, err)
		}
		t.Cleanup(st.Close)
		return st
	})
}
