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
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"strings"
	"testing"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestAllDDLStatementsOrdering(t *testing.T) {
	t.Parallel()

	stmts := AllDDLStatements()
	if len(stmts) != 10 {
		t.Fatalf("len(AllDDLStatements()) = %d, want 10", len(stmts))
	}

	indexOf := func(substr string) int {
		for i, s := range stmts {
			if strings.Contains(s, substr) {
				return i
			}
		}
		return -1
	}

	migIdx := indexOf("CREATE TABLE Migrations ")
	opIdx := indexOf("CREATE TABLE Operations ")
	paIdx := indexOf("CREATE TABLE PendingApprovals ")
	roleIdx := indexOf("CREATE ROLE approver_role")
	grantIdx := indexOf("GRANT SELECT, UPDATE(Status, ApprovedBy, DecisionReason, DecidedAt) ON TABLE PendingApprovals TO ROLE approver_role")

	if migIdx < 0 || opIdx < 0 || paIdx < 0 || roleIdx < 0 || grantIdx < 0 {
		t.Fatalf("missing required DDL statement in AllDDLStatements(): mig=%d op=%d pa=%d role=%d grant=%d",
			migIdx, opIdx, paIdx, roleIdx, grantIdx)
	}
	if migIdx >= opIdx || migIdx >= paIdx {
		t.Errorf("Migrations (%d) must precede interleaved child tables Operations (%d) and PendingApprovals (%d)",
			migIdx, opIdx, paIdx)
	}
	if paIdx >= grantIdx || roleIdx >= grantIdx {
		t.Errorf("PendingApprovals (%d) and approver_role (%d) must precede GRANT (%d)",
			paIdx, roleIdx, grantIdx)
	}
	for _, idx := range schemaIndexes {
		idxPos := indexOf(idx.name)
		if idxPos < 0 {
			t.Errorf("index %s missing from AllDDLStatements()", idx.name)
		} else if idxPos <= paIdx {
			t.Errorf("index %s (%d) must follow all tables (last table at %d)", idx.name, idxPos, paIdx)
		}
	}
}

func TestMigrateSchemaValidation(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	if err := MigrateSchema(ctx, "", "inst", "db"); err == nil {
		t.Error("MigrateSchema with empty projectID expected error, got nil")
	}
	if err := MigrateSchema(ctx, "proj", "inst", "bad`db"); err == nil {
		t.Error("MigrateSchema with backtick databaseID expected error, got nil")
	}
}

func spannerTestConfig(t *testing.T) (projectID, instanceID string) {
	t.Helper()
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		if os.Getenv("CORE_REQUIRE_SPANNER_TESTS") == "1" {
			t.Fatal("CORE_REQUIRE_SPANNER_TESTS=1 but SPANNER_EMULATOR_HOST is not set")
		}
		if os.Getenv("CORE_SPANNER_TEST_INSTANCE") == "" {
			t.Skip("set SPANNER_EMULATOR_HOST or CORE_SPANNER_TEST_INSTANCE to run Spanner integration tests")
		}
	}
	projectID = strings.TrimSpace(os.Getenv("CORE_SPANNER_TEST_PROJECT"))
	if projectID == "" {
		projectID = "default"
	}
	instanceID = strings.TrimSpace(os.Getenv("CORE_SPANNER_TEST_INSTANCE"))
	if instanceID == "" {
		instanceID = "default"
	}
	return projectID, instanceID
}

func uniqueTestDBID(t *testing.T, prefix string) string {
	t.Helper()
	b := make([]byte, 4)
	_, _ = rand.Read(b)
	return fmt.Sprintf("%s_%x", prefix, b)
}

func registerDropDatabase(t *testing.T, projectID, instanceID, databaseID string) {
	t.Helper()
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID)
	t.Cleanup(func() {
		ctx := context.Background()
		adminClient, err := database.NewDatabaseAdminClient(ctx)
		if err != nil {
			t.Logf("cleanup NewDatabaseAdminClient: %v", err)
			return
		}
		defer func() { _ = adminClient.Close() }()
		if err := adminClient.DropDatabase(ctx, &databasepb.DropDatabaseRequest{Database: dbPath}); err != nil && status.Code(err) != codes.NotFound {
			t.Logf("cleanup DropDatabase(%s): %v", dbPath, err)
		}
	})
}

func assertSchemaObjectsPresent(t *testing.T, client *spanner.Client) {
	t.Helper()
	ctx := t.Context()

	tables, err := queryStringSet(ctx, client, spanner.NewStatement(
		`SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ''`,
	))
	if err != nil {
		t.Fatalf("query INFORMATION_SCHEMA.TABLES: %v", err)
	}
	for _, tbl := range schemaTables {
		if !tables[tbl.name] {
			t.Errorf("table %s missing after MigrateSchema", tbl.name)
		}
	}

	indexes, err := queryStringSet(ctx, client, spanner.NewStatement(
		`SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_SCHEMA = '' AND TABLE_NAME IN ('Migrations', 'Operations', 'PendingApprovals')`,
	))
	if err != nil {
		t.Fatalf("query INFORMATION_SCHEMA.INDEXES: %v", err)
	}
	for _, idx := range schemaIndexes {
		if !indexes[idx.name] {
			t.Errorf("index %s missing after MigrateSchema", idx.name)
		}
	}

	hasRole, err := hasDatabaseRole(ctx, client, ApproverDatabaseRole)
	if err != nil || !hasRole {
		t.Errorf("hasDatabaseRole(%s) = (%v, %v), want (true, nil)", ApproverDatabaseRole, hasRole, err)
	}
	hasGrants, err := hasApproverRoleGrants(ctx, client)
	if err != nil || !hasGrants {
		t.Errorf("hasApproverRoleGrants() = (%v, %v), want (true, nil)", hasGrants, err)
	}
}

func TestMigrateSchemaSpannerOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)

	t.Run("NewDatabaseAndIdempotency", func(t *testing.T) {
		ctx := t.Context()
		dbID := uniqueTestDBID(t, "mc_new")
		registerDropDatabase(t, projectID, instanceID, dbID)
		dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbID)

		if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
			t.Fatalf("first MigrateSchema(%s): %v", dbID, err)
		}
		if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
			t.Fatalf("second MigrateSchema(%s): %v", dbID, err)
		}

		client, err := spanner.NewClient(ctx, dbPath)
		if err != nil {
			t.Fatalf("NewClient: %v", err)
		}
		defer client.Close()

		assertSchemaObjectsPresent(t, client)
	})

	for _, tc := range []struct {
		name string
		seed []string
	}{
		{name: "ExistingEmptyDatabase"},
		{
			// Everything except the last index and the UPDATE column grants.
			name: "MissingIndexAndColumnGrants",
			seed: append(AllDDLStatements()[:7], approverRoleDDL, `GRANT SELECT ON TABLE PendingApprovals TO ROLE approver_role`),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			dbID := createTestDatabase(t, projectID, instanceID, tc.seed...)

			if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
				t.Fatalf("MigrateSchema(%s): %v", dbID, err)
			}

			client, err := spanner.NewClient(ctx, fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, dbID))
			if err != nil {
				t.Fatalf("NewClient: %v", err)
			}
			defer client.Close()

			assertSchemaObjectsPresent(t, client)
		})
	}

	t.Run("ConflictingObjectFails", func(t *testing.T) {
		t.Parallel()
		dbID := createTestDatabase(t, projectID, instanceID, `CREATE VIEW Operations SQL SECURITY INVOKER AS SELECT 1 AS One`)
		if err := MigrateSchema(t.Context(), projectID, instanceID, dbID); !strings.Contains(fmt.Sprint(err), "metadata DDL") {
			t.Errorf("MigrateSchema with a view named Operations = %v, want metadata DDL error", err)
		}
	})

	t.Run("InvalidDatabaseIDFails", func(t *testing.T) {
		t.Parallel()
		if err := MigrateSchema(t.Context(), projectID, instanceID, "1-invalid"); !strings.Contains(fmt.Sprint(err), "get metadata database") {
			t.Errorf("MigrateSchema with database ID 1-invalid = %v, want get metadata database error", err)
		}
	})

	t.Run("LostCreateRace", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		dbID := createTestDatabase(t, projectID, instanceID)
		adminClient, err := database.NewDatabaseAdminClient(ctx)
		if err != nil {
			t.Fatalf("NewDatabaseAdminClient: %v", err)
		}
		defer func() { _ = adminClient.Close() }()

		parent := fmt.Sprintf("projects/%s/instances/%s", projectID, instanceID)
		created, err := createSchemaDatabase(ctx, adminClient, parent, dbID, parent+"/databases/"+dbID)
		if created || err != nil {
			t.Errorf("createSchemaDatabase on existing database = (%v, %v), want (false, nil)", created, err)
		}
	})

	t.Run("PostgreSQLDatabaseFails", func(t *testing.T) {
		t.Parallel()
		ctx := t.Context()
		dbID := uniqueTestDBID(t, "mc_pg")
		registerDropDatabase(t, projectID, instanceID, dbID)
		adminClient, err := database.NewDatabaseAdminClient(ctx)
		if err != nil {
			t.Fatalf("NewDatabaseAdminClient: %v", err)
		}
		defer func() { _ = adminClient.Close() }()

		op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
			Parent:          fmt.Sprintf("projects/%s/instances/%s", projectID, instanceID),
			CreateStatement: fmt.Sprintf("CREATE DATABASE %q", dbID),
			DatabaseDialect: databasepb.DatabaseDialect_POSTGRESQL,
		})
		if err != nil {
			t.Fatalf("CreateDatabase(%s): %v", dbID, err)
		}
		if _, err := op.Wait(ctx); err != nil {
			t.Fatalf("wait CreateDatabase(%s): %v", dbID, err)
		}
		// The migrator must fail while inspecting the database, before it applies any DDL.
		if err := MigrateSchema(ctx, projectID, instanceID, dbID); !strings.Contains(fmt.Sprint(err), "query roles") {
			t.Errorf("MigrateSchema on a PostgreSQL-dialect database = %v, want query roles error", err)
		}
	})
}

// createTestDatabase creates a database holding only the seed DDL and drops it when the test ends.
func createTestDatabase(t *testing.T, projectID, instanceID string, seed ...string) string {
	t.Helper()
	ctx := t.Context()
	dbID := uniqueTestDBID(t, "mc_seed")
	registerDropDatabase(t, projectID, instanceID, dbID)

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		t.Fatalf("NewDatabaseAdminClient: %v", err)
	}
	defer func() { _ = adminClient.Close() }()

	op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          fmt.Sprintf("projects/%s/instances/%s", projectID, instanceID),
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", dbID),
		ExtraStatements: seed,
	})
	if err != nil {
		t.Fatalf("CreateDatabase(%s): %v", dbID, err)
	}
	if _, err := op.Wait(ctx); err != nil {
		t.Fatalf("wait CreateDatabase(%s): %v", dbID, err)
	}
	return dbID
}
