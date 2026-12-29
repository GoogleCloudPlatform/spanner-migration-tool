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

// Package store keeps Migration Core's own state in its internal Spanner database.
package store

import (
	"context"
	"fmt"

	"cloud.google.com/go/spanner"
	database "cloud.google.com/go/spanner/admin/database/apiv1"
	"cloud.google.com/go/spanner/admin/database/apiv1/databasepb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// SetUpStateDatabase creates Migration Core's internal state database if it does not exist,
// and adds any missing tables and indexes. It never changes tables or indexes that already exist.
func SetUpStateDatabase(ctx context.Context, projectID, instanceID, databaseID string) error {
	adminClient, err := database.NewDatabaseAdminClient(ctx)
	if err != nil {
		return fmt.Errorf("create Spanner admin client: %w", err)
	}
	defer func() { _ = adminClient.Close() }()

	instancePath := fmt.Sprintf("projects/%s/instances/%s", projectID, instanceID)
	dbPath := fmt.Sprintf("%s/databases/%s", instancePath, databaseID)

	_, err = adminClient.GetDatabase(ctx, &databasepb.GetDatabaseRequest{Name: dbPath})
	if status.Code(err) == codes.NotFound {
		err = createStateDatabase(ctx, adminClient, instancePath, databaseID)
	}
	if err != nil {
		return fmt.Errorf("get or create state database %s: %w", dbPath, err)
	}
	if err := createMissingTablesAndIndexes(ctx, adminClient, dbPath); err != nil {
		return fmt.Errorf("set up state database %s: %w", dbPath, err)
	}
	return nil
}

func createStateDatabase(ctx context.Context, adminClient *database.DatabaseAdminClient, instancePath, databaseID string) error {
	var statements []string
	for _, object := range stateSchema {
		statements = append(statements, object.ddl)
	}
	op, err := adminClient.CreateDatabase(ctx, &databasepb.CreateDatabaseRequest{
		Parent:          instancePath,
		CreateStatement: fmt.Sprintf("CREATE DATABASE `%s`", databaseID),
		ExtraStatements: statements,
	})
	if err == nil {
		_, err = op.Wait(ctx)
	}
	if status.Code(err) == codes.AlreadyExists {
		return nil // Another Core instance created it first.
	}
	return err
}

func createMissingTablesAndIndexes(ctx context.Context, adminClient *database.DatabaseAdminClient, dbPath string) error {
	existing, err := listTablesAndIndexes(ctx, dbPath)
	if err != nil {
		return fmt.Errorf("list tables and indexes: %w", err)
	}
	var missing []string
	for _, object := range stateSchema {
		if !existing[object.name] {
			missing = append(missing, object.ddl)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	op, err := adminClient.UpdateDatabaseDdl(ctx, &databasepb.UpdateDatabaseDdlRequest{
		Database:   dbPath,
		Statements: missing,
	})
	if err == nil {
		err = op.Wait(ctx)
	}
	if err != nil {
		return fmt.Errorf("create missing tables and indexes: %w", err)
	}
	return nil
}

func listTablesAndIndexes(ctx context.Context, dbPath string) (map[string]bool, error) {
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return nil, err
	}
	defer client.Close()

	names := make(map[string]bool)
	stmt := spanner.NewStatement(`SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = ''
		UNION ALL
		SELECT INDEX_NAME FROM INFORMATION_SCHEMA.INDEXES WHERE TABLE_SCHEMA = ''`)
	err = client.Single().Query(ctx, stmt).Do(func(row *spanner.Row) error {
		var name string
		if err := row.Column(0, &name); err != nil {
			return err
		}
		names[name] = true
		return nil
	})
	return names, err
}
