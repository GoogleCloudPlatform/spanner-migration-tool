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
	"cmp"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSetUpStateDatabase(t *testing.T) {
	t.Parallel()
	s := newTestSpanner(t)

	for _, tc := range []struct {
		name  string
		setUp func(t *testing.T, databaseID string)
	}{
		{name: "NewDatabase", setUp: func(*testing.T, string) {}},
		{name: "EmptyDatabase", setUp: func(t *testing.T, databaseID string) { s.createDatabase(t, databaseID) }},
		{name: "PartlySetUpDatabase", setUp: func(t *testing.T, databaseID string) {
			// Has Migrations, Operations and the index on Migrations.
			s.createDatabase(t, databaseID, stateSchema[0].ddl, stateSchema[1].ddl, stateSchema[3].ddl)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			databaseID := s.newDatabaseID(t)
			tc.setUp(t, databaseID)

			// Start two Core instances at the same time.
			errs := make(chan error, 2)
			for range 2 {
				go func() { errs <- SetUpStateDatabase(t.Context(), s.projectID, s.instanceID, databaseID) }()
			}
			for range 2 {
				if err := <-errs; err != nil {
					t.Errorf("SetUpStateDatabase: %v", err)
				}
			}
			existing, err := listTablesAndIndexes(t.Context(), s.databasePath(databaseID))
			if err != nil {
				t.Fatalf("listTablesAndIndexes: %v", err)
			}
			for _, object := range stateSchema {
				if !existing[object.name] {
					t.Errorf("%s was not created", object.name)
				}
			}

			before := s.countSchemaChanges(t, databaseID)
			if before == 0 {
				t.Fatal("no schema changes are listed after setup")
			}
			if err := SetUpStateDatabase(t.Context(), s.projectID, s.instanceID, databaseID); err != nil {
				t.Fatalf("SetUpStateDatabase on a complete database: %v", err)
			}
			if after := s.countSchemaChanges(t, databaseID); after != before {
				t.Errorf("schema changes went from %d to %d on a complete database, want no new ones", before, after)
			}
		})
	}
}

func TestSetUpStateDatabaseErrors(t *testing.T) {
	t.Parallel()
	s := newTestSpanner(t)

	t.Run("InvalidDatabaseID", func(t *testing.T) {
		t.Parallel()
		err := SetUpStateDatabase(t.Context(), s.projectID, s.instanceID, "1-invalid")
		if status.Code(err) != codes.InvalidArgument {
			t.Errorf("SetUpStateDatabase = %v, want InvalidArgument", err)
		}
	})

	t.Run("NameTakenByView", func(t *testing.T) {
		t.Parallel()
		databaseID := s.newDatabaseID(t)
		s.createDatabase(t, databaseID, `CREATE VIEW Operations SQL SECURITY INVOKER AS SELECT 1 AS One`)
		err := SetUpStateDatabase(t.Context(), s.projectID, s.instanceID, databaseID)
		if err == nil || !strings.Contains(err.Error(), "create missing tables and indexes") {
			t.Errorf("SetUpStateDatabase = %v, want an error creating tables and indexes", err)
		}
	})
}

// testSpanner creates and inspects databases on the Spanner instance used by tests.
type testSpanner struct {
	projectID, instanceID string
	admin                 *database.DatabaseAdminClient
}

func newTestSpanner(t *testing.T) testSpanner {
	t.Helper()
	if os.Getenv("SPANNER_EMULATOR_HOST") == "" {
		if os.Getenv("CORE_REQUIRE_SPANNER_TESTS") == "1" {
			t.Fatal("CORE_REQUIRE_SPANNER_TESTS=1 but SPANNER_EMULATOR_HOST is not set")
		}
		t.Skip("set SPANNER_EMULATOR_HOST to run Spanner Omni tests")
	}
	admin, err := database.NewDatabaseAdminClient(context.Background())
	if err != nil {
		t.Fatalf("NewDatabaseAdminClient: %v", err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	return testSpanner{
		projectID:  cmp.Or(os.Getenv("CORE_SPANNER_TEST_PROJECT"), "default"),
		instanceID: cmp.Or(os.Getenv("CORE_SPANNER_TEST_INSTANCE"), "default"),
		admin:      admin,
	}
}

func (s testSpanner) databasePath(databaseID string) string {
	return fmt.Sprintf("projects/%s/instances/%s/databases/%s", s.projectID, s.instanceID, databaseID)
}

// newDatabaseID returns an unused database ID and drops that database when the test ends.
func (s testSpanner) newDatabaseID(t *testing.T) string {
	t.Helper()
	databaseID := "mc_" + strings.ToLower(rand.Text()[:12])
	t.Cleanup(func() {
		if err := s.admin.DropDatabase(context.Background(), &databasepb.DropDatabaseRequest{Database: s.databasePath(databaseID)}); err != nil {
			t.Logf("drop database %s: %v", databaseID, err)
		}
	})
	return databaseID
}

func (s testSpanner) createDatabase(t *testing.T, databaseID string, ddl ...string) {
	t.Helper()
	op, err := s.admin.CreateDatabase(t.Context(), &databasepb.CreateDatabaseRequest{
		Parent:          fmt.Sprintf("projects/%s/instances/%s", s.projectID, s.instanceID),
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", databaseID),
		ExtraStatements: ddl,
	})
	if err == nil {
		_, err = op.Wait(t.Context())
	}
	if err != nil {
		t.Fatalf("create database %s: %v", databaseID, err)
	}
}

func (s testSpanner) countSchemaChanges(t *testing.T, databaseID string) int {
	t.Helper()
	ops := s.admin.ListDatabaseOperations(t.Context(), &databasepb.ListDatabaseOperationsRequest{
		Parent: fmt.Sprintf("projects/%s/instances/%s", s.projectID, s.instanceID),
	})
	count := 0
	for {
		op, err := ops.Next()
		if errors.Is(err, iterator.Done) {
			return count
		}
		if err != nil {
			t.Fatalf("list database operations: %v", err)
		}
		if strings.HasPrefix(op.GetName(), s.databasePath(databaseID)+"/operations/") {
			count++
		}
	}
}
