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
	"errors"
	"net/http"
	"path"
	"reflect"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func appErrCode(err error) string {
	var ae *model.AppError
	if errors.As(err, &ae) {
		return ae.Code
	}
	return ""
}

func sampleMigration(id, host string, now time.Time) *model.Migration {
	return &model.Migration{
		MigrationID: id,
		Status:      model.StatusInProgress,
		Journey:     model.JourneyOnlineWithFallback,
		Mode:        model.ModeProduction,
		CreatedAt:   now,
		UpdatedAt:   now,
		Source:      model.SourceConfig{Shards: []model.Shard{{Host: host, Port: 3306, DBName: "app"}}},
		Target:      model.TargetConfig{InstanceID: "inst-1", DatabaseID: "db-1"},
		Environment: model.Environment{ProjectID: "proj-1"},
		Issues: []model.Issue{
			{ID: "iss-1", Severity: "WARN", Problem: "slow", Status: "OPEN", RaisedAt: now},
		},
	}
}

func newTestSpannerStore(t *testing.T, projectID, instanceID, prefix string) *SpannerStore {
	t.Helper()
	ctx := t.Context()
	dbID := uniqueTestDBID(t, prefix)
	registerDropDatabase(t, projectID, instanceID, dbID)
	if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
		t.Fatalf("MigrateSchema(%s): %v", dbID, err)
	}
	st, err := NewSpannerStore(ctx, projectID, instanceID, dbID, "")
	if err != nil {
		t.Fatalf("NewSpannerStore(%s): %v", dbID, err)
	}
	t.Cleanup(st.Close)
	return st
}

func TestNewSpannerStoreValidation(t *testing.T) {
	t.Parallel()
	if _, err := NewSpannerStore(t.Context(), "", "inst", "db", ""); err == nil {
		t.Error("NewSpannerStore with empty projectID expected error")
	}
}

func TestUnwrapTxnError(t *testing.T) {
	t.Parallel()

	// A unique-index violation at commit means another writer won the race.
	lostRace := spanner.ToSpannerError(status.Error(codes.AlreadyExists, "unique index violation"))
	var ae *model.AppError
	if err := unwrapTxnError(lostRace); !errors.As(err, &ae) || ae.HTTPStatus != http.StatusConflict || ae.Code != "ALREADY_EXISTS" {
		t.Errorf("unwrapTxnError(AlreadyExists) = %v, want 409 ALREADY_EXISTS", err)
	}

	unavailable := spanner.ToSpannerError(status.Error(codes.Unavailable, "backend down"))
	if err := unwrapTxnError(unavailable); spanner.ErrCode(err) != codes.Unavailable {
		t.Errorf("unwrapTxnError(Unavailable) = %v, want the Spanner error unchanged", err)
	}
}

func TestSpannerStoreMigrationsOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	t.Run("CreateGetUpdateAndVersionCAS", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_mig")

		if _, err := st.Create(ctx, nil); appErrCode(err) != "MISSING_MIGRATION_ID" {
			t.Fatalf("Create(nil) code = %q, want MISSING_MIGRATION_ID", appErrCode(err))
		}
		if _, _, err := st.Get(ctx, ""); appErrCode(err) != "NOT_FOUND" {
			t.Fatalf("Get('') code = %q, want NOT_FOUND", appErrCode(err))
		}
		if _, _, err := st.Get(ctx, "missing"); appErrCode(err) != "NOT_FOUND" {
			t.Fatalf("Get(missing) code = %q, want NOT_FOUND", appErrCode(err))
		}

		m := sampleMigration("mig-1", "10.0.0.1", t0)
		m.ActiveOperation = &model.ActiveOperation{
			OperationID:  "op-1",
			Type:         "plan_migration",
			Step:         "lock",
			StartedAt:    t0,
			StepDeadline: t0.Add(5 * time.Minute),
		}

		v1, err := st.Create(ctx, m)
		if err != nil || v1 != 1 {
			t.Fatalf("Create = (%d, %v), want (1, nil)", v1, err)
		}
		if _, err := st.Create(ctx, m); appErrCode(err) != "ALREADY_EXISTS" {
			t.Fatalf("duplicate Create code = %q (err=%v), want ALREADY_EXISTS", appErrCode(err), err)
		}

		got, ver, err := st.Get(ctx, "mig-1")
		if err != nil || ver != 1 {
			t.Fatalf("Get = (%+v, %d, %v)", got, ver, err)
		}
		if !reflect.DeepEqual(got, m) {
			t.Errorf("Get round-trip mismatch:\ngot:  %+v\nwant: %+v", got, m)
		}

		// Stale expectedVersion triggers 409 CONCURRENT_MODIFICATION.
		got.Status = model.StatusCutOver
		if _, err := st.Update(ctx, got, 99); appErrCode(err) != "CONCURRENT_MODIFICATION" {
			t.Fatalf("Update(stale) code = %q (err=%v), want CONCURRENT_MODIFICATION", appErrCode(err), err)
		}
		if _, err := st.Update(ctx, nil, 1); appErrCode(err) != "MISSING_MIGRATION_ID" {
			t.Fatalf("Update(nil) code = %q, want MISSING_MIGRATION_ID", appErrCode(err))
		}
		if _, err := st.Update(ctx, sampleMigration("missing", "10.0.0.9", t0), 1); appErrCode(err) != "NOT_FOUND" {
			t.Fatalf("Update(missing) code = %q, want NOT_FOUND", appErrCode(err))
		}

		// Columns outside model.Migration must survive an Update.
		stored := spanner.NullJSON{Value: map[string]any{"schema": "done"}, Valid: true}
		if _, err := st.client.Apply(ctx, []*spanner.Mutation{spanner.Update(MigrationsTable,
			[]string{"MigrationId", "StagesJson", "PreconditionsJson"}, []any{"mig-1", stored, stored},
		)}); err != nil {
			t.Fatalf("seed StagesJson and PreconditionsJson: %v", err)
		}

		// Valid CAS update bumps Version and clears ActiveOperation + empty Issues cleanly.
		got.ActiveOperation = nil
		got.Issues = nil
		got.UpdatedAt = t0.Add(time.Minute)
		v2, err := st.Update(ctx, got, 1)
		if err != nil || v2 != 2 {
			t.Fatalf("Update(v1) = (%d, %v), want (2, nil)", v2, err)
		}
		reloaded, ver, err := st.Get(ctx, "mig-1")
		if err != nil || ver != 2 || reloaded.Status != model.StatusCutOver || reloaded.ActiveOperation != nil {
			t.Fatalf("reloaded = (%+v, %d, %v)", reloaded, ver, err)
		}
		if reloaded.Issues != nil {
			t.Errorf("expected nil empty Issues, got %+v", reloaded.Issues)
		}
		row, err := st.client.Single().ReadRow(ctx, MigrationsTable, spanner.Key{"mig-1"}, []string{"StagesJson", "PreconditionsJson"})
		if err != nil {
			t.Fatalf("read StagesJson and PreconditionsJson: %v", err)
		}
		var stages, preconditions spanner.NullJSON
		if err := row.Columns(&stages, &preconditions); err != nil {
			t.Fatalf("scan StagesJson and PreconditionsJson: %v", err)
		}
		if !reflect.DeepEqual(stages, stored) || !reflect.DeepEqual(preconditions, stored) {
			t.Errorf("after Update: StagesJson=%v PreconditionsJson=%v, want both %v", stages, preconditions, stored)
		}
	})

	t.Run("ActiveSourceTargetDedupAndTerminalRelease", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_mig")

		m1 := sampleMigration("mig-a", "10.0.0.10", t0)
		v1, err := st.Create(ctx, m1)
		if err != nil {
			t.Fatalf("Create(mig-a): %v", err)
		}

		// Equivalent source+target collides with HTTP 409 DUPLICATE_ACTIVE_MIGRATION naming the holder.
		m2 := sampleMigration("mig-b", "10.0.0.10", t0.Add(time.Second))
		m2.Source.Shards[0].Port = 0 // defaults to 3306
		_, err = st.Create(ctx, m2)
		var ae *model.AppError
		if !errors.As(err, &ae) || ae.HTTPStatus != http.StatusConflict || ae.Code != "DUPLICATE_ACTIVE_MIGRATION" {
			t.Fatalf("duplicate source-target Create err = %v, want 409 DUPLICATE_ACTIVE_MIGRATION", err)
		}
		if details, ok := ae.Details.(map[string]string); !ok || details["migration_id"] != "mig-a" {
			t.Errorf("duplicate details = %#v, want migration_id=mig-a", ae.Details)
		}

		// Moving mig-a to terminal status clears ActiveSourceTargetKey and frees the pair for mig-b.
		m1.Status = model.StatusCompleted
		if _, err := st.Update(ctx, m1, v1); err != nil {
			t.Fatalf("Update(mig-a completed): %v", err)
		}
		if _, err := st.Create(ctx, m2); err != nil {
			t.Fatalf("Create(mig-b) after mig-a completed: %v", err)
		}

		// Reactivating mig-a while mig-b holds the pair is a duplicate too.
		m1.Status = model.StatusInProgress
		if _, err := st.Update(ctx, m1, v1+1); appErrCode(err) != "DUPLICATE_ACTIVE_MIGRATION" {
			t.Fatalf("Update(mig-a reactivated) err = %v, want DUPLICATE_ACTIVE_MIGRATION", err)
		}
	})

	t.Run("MissingSchemaRejected", func(t *testing.T) {
		ctx := t.Context()
		dbID := createTestDatabase(t, projectID, instanceID)
		if _, err := NewSpannerStore(ctx, projectID, instanceID, dbID, ""); err == nil {
			t.Fatal("NewSpannerStore on unmigrated database expected error")
		}
	})

	t.Run("MissingDatabaseRejected", func(t *testing.T) {
		if _, err := NewSpannerStore(t.Context(), projectID, instanceID, uniqueTestDBID(t, "mc_none"), ""); spanner.ErrCode(err) != codes.NotFound {
			t.Fatalf("NewSpannerStore on missing database err = %v, want NotFound", err)
		}
	})

	t.Run("ApproverRoleCannotAccessMigrations", func(t *testing.T) {
		ctx := t.Context()
		core := newTestSpannerStore(t, projectID, instanceID, "mc_role")
		approver, err := NewSpannerStore(ctx, projectID, instanceID, path.Base(core.client.DatabaseName()), ApproverDatabaseRole)
		if err != nil {
			t.Fatalf("NewSpannerStore(%s): %v", ApproverDatabaseRole, err)
		}
		t.Cleanup(approver.Close)

		m := sampleMigration("mig-1", "10.0.0.1", time.Now().UTC())
		if _, _, err := approver.Get(ctx, m.MigrationID); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Get err = %v, want PermissionDenied", err)
		}
		if _, err := approver.Create(ctx, m); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Create err = %v, want PermissionDenied", err)
		}
		if _, err := approver.Update(ctx, m, 1); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Update err = %v, want PermissionDenied", err)
		}
	})

	t.Run("MalformedJSONRejected", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_json")
		for _, column := range []string{"ConfigJson", "IssuesJson"} {
			m := sampleMigration("mig-"+column, column+".example.com", time.Now().UTC())
			if _, err := st.Create(ctx, m); err != nil {
				t.Fatalf("Create(%s): %v", m.MigrationID, err)
			}
			if _, err := st.client.Apply(ctx, []*spanner.Mutation{spanner.Update(MigrationsTable,
				[]string{"MigrationId", column},
				[]any{m.MigrationID, spanner.NullJSON{Value: "not the stored shape", Valid: true}},
			)}); err != nil {
				t.Fatalf("overwrite %s: %v", column, err)
			}
			if _, _, err := st.Get(ctx, m.MigrationID); err == nil || !strings.Contains(err.Error(), "unmarshal "+column) {
				t.Errorf("Get with malformed %s err = %v, want unmarshal error", column, err)
			}
		}
	})
}
