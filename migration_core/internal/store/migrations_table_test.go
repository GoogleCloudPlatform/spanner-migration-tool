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
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/google/go-cmp/cmp"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

// TestMigrations runs every case in one state database, because creating one is slow. Each case
// uses its own migration IDs and source hosts.
func TestMigrations(t *testing.T) {
	t.Parallel()
	s := openTestStore(t)

	t.Run("SaveAndLoad", func(t *testing.T) {
		t.Parallel()
		want := testMigration("save-and-load")
		want.ActiveOperation = testOperation()
		want.Issues = []model.Issue{
			{ID: "issue-1", Severity: "warning", Problem: "replication is slow", Status: "open", RaisedAt: testTime},
		}
		if version := mustCreate(t, s, want); version != 1 {
			t.Errorf("CreateMigration version = %d, want 1", version)
		}
		got, version := mustGet(t, s, want.MigrationID)
		if version != 1 {
			t.Errorf("GetMigration version = %d, want 1", version)
		}
		if diff := cmp.Diff(want, got); diff != "" {
			t.Errorf("GetMigration differs from what was saved (-want +got):\n%s", diff)
		}
	})

	// Stored migrations must stay readable, so the JSON names must not change by accident.
	t.Run("StoredConfigJSON", func(t *testing.T) {
		t.Parallel()
		m := testMigration("stored-config")
		mustCreate(t, s, m)
		want := map[string]any{
			"strategy": "online_with_fallback",
			"mode":     "production",
			"source": map[string]any{
				"database_type": "mysql",
				"shards":        []any{map[string]any{"host": "stored-config.example.com", "port": 3306.0, "db_name": "orders"}},
			},
			"target":      map[string]any{"instance_id": "inst-1", "database_id": "orders"},
			"environment": map[string]any{"project_id": "proj-1"},
		}
		if diff := cmp.Diff(want, readJSONColumn(t, s, m.MigrationID, "ConfigJson")); diff != "" {
			t.Errorf("ConfigJson (-want +got):\n%s", diff)
		}
	})

	t.Run("Update", func(t *testing.T) {
		t.Parallel()
		m := testMigration("update")
		m.ActiveOperation = testOperation()
		m.Issues = []model.Issue{{ID: "issue-1", RaisedAt: testTime}}
		mustCreate(t, s, m)
		// UpdateMigration must keep the columns that are not part of model.Migration.
		writeJSONColumn(t, s, m.MigrationID, "StagesJson", map[string]any{"bulk": "running"})
		writeJSONColumn(t, s, m.MigrationID, "PreconditionsJson", map[string]any{"network": "passed"})

		m.Status = model.StatusCutOver
		m.Strategy = model.StrategyOffline
		m.Target.DatabaseID = "orders-v2"
		m.UpdatedAt = testTime.Add(time.Hour)
		m.ActiveOperation = nil
		m.Issues = nil
		version, err := s.UpdateMigration(t.Context(), m, 1)
		if err != nil {
			t.Fatalf("UpdateMigration: %v", err)
		}
		if version != 2 {
			t.Errorf("UpdateMigration version = %d, want 2", version)
		}

		got, version := mustGet(t, s, m.MigrationID)
		if version != 2 {
			t.Errorf("GetMigration version = %d, want 2", version)
		}
		if diff := cmp.Diff(m, got); diff != "" {
			t.Errorf("GetMigration after update (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]any{"bulk": "running"}, readJSONColumn(t, s, m.MigrationID, "StagesJson")); diff != "" {
			t.Errorf("StagesJson after update (-want +got):\n%s", diff)
		}
		if diff := cmp.Diff(map[string]any{"network": "passed"}, readJSONColumn(t, s, m.MigrationID, "PreconditionsJson")); diff != "" {
			t.Errorf("PreconditionsJson after update (-want +got):\n%s", diff)
		}
	})

	t.Run("UpdateWithOldVersion", func(t *testing.T) {
		t.Parallel()
		m := testMigration("old-version")
		mustCreate(t, s, m)
		if _, err := s.UpdateMigration(t.Context(), m, 1); err != nil {
			t.Fatalf("UpdateMigration: %v", err)
		}

		late := testMigration("old-version")
		late.Status = model.StatusAborted
		_, err := s.UpdateMigration(t.Context(), late, 1)
		if got, want := appErrorCode(err), "409 CONCURRENT_MODIFICATION"; got != want {
			t.Errorf("UpdateMigration with an old version = %v, want %s", err, want)
		}
		got, version := mustGet(t, s, m.MigrationID)
		if version != 2 || got.Status != model.StatusInProgress {
			t.Errorf("after a rejected update: version %d and status %q, want 2 and %q", version, got.Status, model.StatusInProgress)
		}
	})

	t.Run("ConcurrentUpdates", func(t *testing.T) {
		t.Parallel()
		m := testMigration("concurrent-updates")
		mustCreate(t, s, m)
		got := callTwiceAtOnce(func(int) error {
			_, err := s.UpdateMigration(t.Context(), m, 1)
			return err
		})
		if diff := cmp.Diff([]string{"", "409 CONCURRENT_MODIFICATION"}, got); diff != "" {
			t.Errorf("two UpdateMigration calls at once: error codes (-want +got):\n%s", diff)
		}
	})

	t.Run("NotFound", func(t *testing.T) {
		t.Parallel()
		_, _, err := s.GetMigration(t.Context(), "not-found")
		if got, want := appErrorCode(err), "404 NOT_FOUND"; got != want {
			t.Errorf("GetMigration for a missing migration = %v, want %s", err, want)
		}
		_, err = s.UpdateMigration(t.Context(), testMigration("not-found"), 1)
		if got, want := appErrorCode(err), "404 NOT_FOUND"; got != want {
			t.Errorf("UpdateMigration for a missing migration = %v, want %s", err, want)
		}
	})

	t.Run("MigrationIDTaken", func(t *testing.T) {
		t.Parallel()
		m := testMigration("id-taken")
		mustCreate(t, s, m)
		_, err := s.CreateMigration(t.Context(), m)
		if got, want := appErrorCode(err), "409 ALREADY_EXISTS"; got != want {
			t.Errorf("CreateMigration with the same ID and source = %v, want %s", err, want)
		}

		m.Source.Shards[0].Host = "id-taken-2.example.com"
		_, err = s.CreateMigration(t.Context(), m)
		if got, want := appErrorCode(err), "409 ALREADY_EXISTS"; got != want {
			t.Errorf("CreateMigration with the same ID and another source = %v, want %s", err, want)
		}
	})

	t.Run("SourceAndTargetInUse", func(t *testing.T) {
		t.Parallel()
		first := testMigration("in-use-1")
		mustCreate(t, s, first)

		second := testMigration("in-use-2")
		second.Source = first.Source
		_, err := s.CreateMigration(t.Context(), second)
		var appErr *model.AppError
		if !errors.As(err, &appErr) {
			t.Fatalf("CreateMigration with a source and target in use = %v, want an AppError", err)
		}
		want := model.Conflict("DUPLICATE_ACTIVE_MIGRATION", `migration "in-use-1" is already active for this source and target`,
			map[string]string{"migration_id": "in-use-1"})
		if diff := cmp.Diff(want, appErr); diff != "" {
			t.Errorf("CreateMigration with a source and target in use: error (-want +got):\n%s", diff)
		}

		// Finishing the first migration lets the second use the same source and target.
		first.Status = model.StatusCompleted
		if _, err := s.UpdateMigration(t.Context(), first, 1); err != nil {
			t.Fatalf("UpdateMigration to completed: %v", err)
		}
		mustCreate(t, s, second)

		// An update can clash too.
		third := testMigration("in-use-3")
		mustCreate(t, s, third)
		third.Source = second.Source
		_, err = s.UpdateMigration(t.Context(), third, 1)
		if got, want := appErrorCode(err), "409 DUPLICATE_ACTIVE_MIGRATION"; got != want {
			t.Errorf("UpdateMigration to a source and target in use = %v, want %s", err, want)
		}
	})

	t.Run("ConcurrentCreatesForSameSourceAndTarget", func(t *testing.T) {
		t.Parallel()
		source := testMigration("concurrent-creates").Source
		got := callTwiceAtOnce(func(i int) error {
			m := testMigration(fmt.Sprintf("concurrent-create-%d", i))
			m.Source = source
			_, err := s.CreateMigration(t.Context(), m)
			return err
		})
		if diff := cmp.Diff([]string{"", "409 DUPLICATE_ACTIVE_MIGRATION"}, got); diff != "" {
			t.Errorf("two CreateMigration calls at once: error codes (-want +got):\n%s", diff)
		}
	})

	t.Run("UnsupportedSourceDatabase", func(t *testing.T) {
		t.Parallel()
		m := testMigration("unsupported-source")
		mustCreate(t, s, m)
		m.Source.DatabaseType = "oracle"
		_, err := s.UpdateMigration(t.Context(), m, 1)
		if got, want := appErrorCode(err), "400 UNSUPPORTED_SOURCE_DATABASE"; got != want {
			t.Errorf("UpdateMigration to an unsupported source database = %v, want %s", err, want)
		}

		noSource := testMigration("no-source")
		noSource.Source = model.SourceConfig{}
		_, err = s.CreateMigration(t.Context(), noSource)
		if got, want := appErrorCode(err), "400 UNSUPPORTED_SOURCE_DATABASE"; got != want {
			t.Errorf("CreateMigration without a source = %v, want %s", err, want)
		}
	})

	t.Run("UnreadableJSON", func(t *testing.T) {
		t.Parallel()
		for _, column := range []string{"ConfigJson", "IssuesJson"} {
			m := testMigration("unreadable-" + column)
			mustCreate(t, s, m)
			writeJSONColumn(t, s, m.MigrationID, column, "not the expected shape")
			_, _, err := s.GetMigration(t.Context(), m.MigrationID)
			if err == nil || !strings.Contains(err.Error(), "read "+column) {
				t.Errorf("GetMigration with unreadable %s = %v, want an error naming the column", column, err)
			}
		}
	})
}

var testTime = time.Date(2026, 12, 1, 10, 30, 0, 123456789, time.UTC)

func openTestStore(t *testing.T) *Store {
	t.Helper()
	spannerInstance := newTestSpanner(t)
	databaseID := spannerInstance.newDatabaseID(t)
	if err := SetUpStateDatabase(t.Context(), spannerInstance.projectID, spannerInstance.instanceID, databaseID); err != nil {
		t.Fatalf("SetUpStateDatabase: %v", err)
	}
	s, err := Open(t.Context(), spannerInstance.projectID, spannerInstance.instanceID, databaseID)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(s.Close)
	return s
}

// testMigration returns an active migration with its own source host.
func testMigration(id string) *model.Migration {
	return &model.Migration{
		MigrationID: id,
		CreatedAt:   testTime,
		UpdatedAt:   testTime.Add(time.Minute),
		Status:      model.StatusInProgress,
		Strategy:    model.StrategyOnlineWithFallback,
		Mode:        model.ModeProduction,
		Source: model.SourceConfig{
			DatabaseType: model.SourceDatabaseMySQL,
			Shards:       []model.Shard{{Host: id + ".example.com", Port: 3306, DBName: "orders"}},
		},
		Target:      model.TargetConfig{InstanceID: "inst-1", DatabaseID: "orders"},
		Environment: model.Environment{ProjectID: "proj-1"},
	}
}

func testOperation() *model.ActiveOperation {
	return &model.ActiveOperation{
		OperationID: "op-1",
		Type:        "start_bulk",
		Step:        "launch_job",
		StartedAt:   testTime,
		Deadline:    testTime.Add(5 * time.Minute),
	}
}

func mustCreate(t *testing.T, s *Store, m *model.Migration) int64 {
	t.Helper()
	version, err := s.CreateMigration(t.Context(), m)
	if err != nil {
		t.Fatalf("CreateMigration: %v", err)
	}
	return version
}

func mustGet(t *testing.T, s *Store, migrationID string) (*model.Migration, int64) {
	t.Helper()
	m, version, err := s.GetMigration(t.Context(), migrationID)
	if err != nil {
		t.Fatalf("GetMigration: %v", err)
	}
	return m, version
}

// appErrorCode returns the HTTP status and code of an AppError, such as "404 NOT_FOUND". It returns
// "" for nil and the error text for any other error.
func appErrorCode(err error) string {
	if err == nil {
		return ""
	}
	var appErr *model.AppError
	if !errors.As(err, &appErr) {
		return err.Error()
	}
	return fmt.Sprintf("%d %s", appErr.HTTPStatus, appErr.Code)
}

// callTwiceAtOnce runs write(0) and write(1) at the same time and returns their error codes, sorted.
func callTwiceAtOnce(write func(i int) error) []string {
	codes := make(chan string, 2)
	for i := range 2 {
		go func() { codes <- appErrorCode(write(i)) }()
	}
	return slices.Sorted(slices.Values([]string{<-codes, <-codes}))
}

func readJSONColumn(t *testing.T, s *Store, migrationID, column string) any {
	t.Helper()
	row, err := s.client.Single().ReadRow(t.Context(), "Migrations", spanner.Key{migrationID}, []string{column})
	if err != nil {
		t.Fatalf("read %s: %v", column, err)
	}
	var value spanner.NullJSON
	if err := row.Column(0, &value); err != nil {
		t.Fatalf("read %s: %v", column, err)
	}
	return value.Value
}

func writeJSONColumn(t *testing.T, s *Store, migrationID, column string, value any) {
	t.Helper()
	_, err := s.client.Apply(t.Context(), []*spanner.Mutation{spanner.Update("Migrations",
		[]string{"MigrationId", column}, []any{migrationID, spanner.NullJSON{Value: value, Valid: true}})})
	if err != nil {
		t.Fatalf("write %s: %v", column, err)
	}
}
