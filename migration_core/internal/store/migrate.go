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
	"errors"
	"fmt"
	"strings"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// MigrateSchema idempotently ensures the Spanner metadata database and all Migration Core
// tables, indexes, and fine-grained access control roles/grants exist.
// Concurrent runs against an already-existing database fail closed on duplicate DDL; rerunning converges.
func MigrateSchema(ctx context.Context, projectID, instanceID, databaseID string) error {
	projectID = strings.TrimSpace(projectID)
	instanceID = strings.TrimSpace(instanceID)
	databaseID = strings.TrimSpace(databaseID)
	if projectID == "" || instanceID == "" || databaseID == "" {
		return errors.New("projectID, instanceID, and databaseID are required")
	}
	if strings.ContainsAny(databaseID, "`\n\r") {
		return fmt.Errorf("invalid databaseID %q", databaseID)
	}

	parent := fmt.Sprintf("projects/%s/instances/%s", projectID, instanceID)
	dbPath := fmt.Sprintf("%s/databases/%s", parent, databaseID)

	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("create spanner database admin client: %w", err)
	}
	defer func() { _ = adminClient.Close() }()

	_, err = adminClient.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: dbPath})
	switch status.Code(err) {
	case codes.NotFound:
		created, err := createSchemaDatabase(ctx, adminClient, parent, databaseID, dbPath)
		if err != nil {
			return err
		}
		if created {
			return nil
		}
	case codes.OK:
	default:
		return fmt.Errorf("get metadata database %s: %w", dbPath, err)
	}

	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("create spanner client for %s: %w", dbPath, err)
	}
	defer client.Close()

	return ensureMissingSchema(ctx, client, adminClient, dbPath)
}

func createSchemaDatabase(ctx context.Context, adminClient *database.DatabaseAdminClient, parent, databaseID, dbPath string) (bool, error) {
	op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          parent,
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", databaseID),
		ExtraStatements: AllDDLStatements(),
	})
	if err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return false, nil
		}
		return false, fmt.Errorf("create metadata database %s: %w", dbPath, err)
	}
	if _, err := op.Wait(ctx); err != nil {
		if status.Code(err) == codes.AlreadyExists {
			return false, nil
		}
		return false, fmt.Errorf("wait create metadata database %s: %w", dbPath, err)
	}
	return true, nil
}

func ensureMissingSchema(ctx context.Context, client *spanner.Client, adminClient *database.DatabaseAdminClient, dbPath string) error {
	existingTables, err := queryStringSet(ctx, client, spanner.NewStatement(
		`SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ''`,
	))
	if err != nil {
		return fmt.Errorf("query existing tables in %s: %w", dbPath, err)
	}

	existingIndexes, err := queryStringSet(ctx, client, spanner.NewStatement(
		`SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_SCHEMA = '' AND TABLE_NAME IN ('Migrations', 'Operations', 'PendingApprovals')`,
	))
	if err != nil {
		return fmt.Errorf("query existing indexes in %s: %w", dbPath, err)
	}

	hasRole, err := hasDatabaseRole(ctx, client, ApproverDatabaseRole)
	if err != nil {
		return fmt.Errorf("query roles in %s: %w", dbPath, err)
	}

	hasGrant := false
	if hasRole {
		hasGrant, err = hasApproverRoleGrants(ctx, client)
		if err != nil {
			return fmt.Errorf("query role privileges in %s: %w", dbPath, err)
		}
	}

	var missing []string
	for _, t := range schemaTables {
		if !existingTables[t.name] {
			missing = append(missing, t.ddl)
		}
	}
	for _, idx := range schemaIndexes {
		if !existingIndexes[idx.name] {
			missing = append(missing, idx.ddl)
		}
	}
	if !hasRole {
		missing = append(missing, approverRoleDDL)
	}
	if !hasGrant {
		missing = append(missing, approverRoleGrantDDL)
	}
	if len(missing) == 0 {
		return nil
	}

	op, err := adminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database:   dbPath,
		Statements: missing,
	})
	if err != nil {
		return fmt.Errorf("update metadata DDL on %s: %w", dbPath, err)
	}
	if err := op.Wait(ctx); err != nil {
		return fmt.Errorf("wait metadata DDL on %s: %w", dbPath, err)
	}
	return nil
}

func hasDatabaseRole(ctx context.Context, client *spanner.Client, role string) (bool, error) {
	roles, err := queryStringSet(ctx, client, spanner.Statement{
		SQL:    `SELECT ROLE_NAME FROM INFORMATION_SCHEMA.ROLES WHERE ROLE_NAME = @r`,
		Params: map[string]any{"r": role},
	})
	if err != nil {
		return false, err
	}
	return roles[role], nil
}

func hasApproverRoleGrants(ctx context.Context, client *spanner.Client) (bool, error) {
	tablePrivs, err := queryStringSet(ctx, client, spanner.Statement{
		SQL:    `SELECT PRIVILEGE_TYPE FROM INFORMATION_SCHEMA.TABLE_PRIVILEGES WHERE TABLE_SCHEMA = '' AND GRANTEE = @r AND TABLE_NAME = 'PendingApprovals'`,
		Params: map[string]any{"r": ApproverDatabaseRole},
	})
	if err != nil || !tablePrivs["SELECT"] {
		return false, err
	}
	colPrivs, err := queryStringSet(ctx, client, spanner.Statement{
		SQL:    `SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMN_PRIVILEGES WHERE TABLE_SCHEMA = '' AND GRANTEE = @r AND TABLE_NAME = 'PendingApprovals' AND PRIVILEGE_TYPE = 'UPDATE'`,
		Params: map[string]any{"r": ApproverDatabaseRole},
	})
	if err != nil {
		return false, err
	}
	for _, col := range approverUpdateCols {
		if !colPrivs[col] {
			return false, nil
		}
	}
	return true, nil
}

func queryStringSet(ctx context.Context, client *spanner.Client, stmt spanner.Statement) (map[string]bool, error) {
	out := make(map[string]bool)
	iter := client.Single().Query(ctx, stmt)
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var val string
		if err := row.Column(0, &val); err != nil {
			return nil, err
		}
		out[val] = true
	}
}
