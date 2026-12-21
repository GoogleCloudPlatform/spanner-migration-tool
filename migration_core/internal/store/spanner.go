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
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

const migrationSelectCols = `MigrationId, Status, ConfigJson, IssuesJson,
	ActiveOpId, ActiveOpType, ActiveOpStep, ActiveOpStartedAt, ActiveOpDeadline, Version, CreatedAt, UpdatedAt`

// SpannerStore persists Migration Core state inside the 3-table Spanner metadata database.
type SpannerStore struct {
	client *spanner.Client
}

// NewSpannerStore connects to the pre-migrated Spanner metadata database and verifies access
// to the required Core tables. When databaseRole is non-empty (e.g. approver_role), only
// PendingApprovals access is verified.
func NewSpannerStore(ctx context.Context, projectID, instanceID, databaseID, databaseRole string) (*SpannerStore, error) {
	projectID = strings.TrimSpace(projectID)
	instanceID = strings.TrimSpace(instanceID)
	databaseID = strings.TrimSpace(databaseID)
	role := strings.TrimSpace(databaseRole)
	if projectID == "" || instanceID == "" || databaseID == "" {
		return nil, errors.New("projectID, instanceID, and databaseID are required")
	}
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID)

	client, err := spanner.NewClientWithConfig(ctx, dbPath, spanner.ClientConfig{DatabaseRole: role})
	if err != nil {
		return nil, fmt.Errorf("create spanner client for %s (role=%q): %w", dbPath, role, err)
	}

	required := []string{MigrationsTable, OperationsTable, PendingApprovalsTable}
	if role != "" {
		required = []string{PendingApprovalsTable}
	}
	tables, err := queryStringSet(ctx, client, spanner.Statement{
		SQL:    `SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '' AND TABLE_NAME IN UNNEST(@names)`,
		Params: map[string]any{"names": required},
	})
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("verify Core tables in %s (role=%q): %w", dbPath, role, err)
	}
	for _, tbl := range required {
		if !tables[tbl] {
			client.Close()
			return nil, fmt.Errorf("metadata database %s is missing %s (role=%q); run migration-core --migrate-schema", dbPath, tbl, role)
		}
	}
	return &SpannerStore{client: client}, nil
}

// Close releases the underlying Spanner client session pool.
func (s *SpannerStore) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

// Get loads one migration, its OperationHistory, and its current optimistic-locking version.
func (s *SpannerStore) Get(ctx context.Context, migrationID string) (*model.Migration, int64, error) {
	if strings.TrimSpace(migrationID) == "" {
		return nil, 0, model.NotFound("migration not found")
	}
	ro := s.client.ReadOnlyTransaction()
	defer ro.Close()
	m, ver, err := readMigrationTx(ctx, ro, migrationID)
	if err != nil {
		return nil, 0, err
	}
	ops, err := readOperationsTx(ctx, ro, migrationID)
	if err != nil {
		return nil, 0, err
	}
	m.OperationHistory = ops
	return m, ver, nil
}

// Create inserts a new migration at version 1, enforcing unique MigrationID and ActiveSourceTargetKey.
func (s *SpannerStore) Create(ctx context.Context, m *model.Migration) (int64, error) {
	if m == nil || strings.TrimSpace(m.MigrationID) == "" {
		return 0, model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	const initialVersion int64 = 1
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.ReadRow(ctx, MigrationsTable, spanner.Key{m.MigrationID}, []string{"Version"})
		if err == nil {
			return model.Conflict("ALREADY_EXISTS", fmt.Sprintf("migration %q already exists", m.MigrationID), nil)
		}
		if spanner.ErrCode(err) != codes.NotFound {
			return err
		}
		return writeMigrationTx(ctx, txn, m, initialVersion)
	})
	if err != nil {
		return 0, unwrapTxnError(err)
	}
	return initialVersion, nil
}

// Update persists m using optimistic concurrency control on expectedVersion.
func (s *SpannerStore) Update(ctx context.Context, m *model.Migration, expectedVersion int64) (int64, error) {
	if m == nil || strings.TrimSpace(m.MigrationID) == "" {
		return 0, model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	var nextVer int64
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		row, err := txn.ReadRow(ctx, MigrationsTable, spanner.Key{m.MigrationID}, []string{"Version"})
		if spanner.ErrCode(err) == codes.NotFound {
			return model.NotFound(fmt.Sprintf("migration %q not found", m.MigrationID))
		}
		if err != nil {
			return err
		}
		var curVer int64
		if err := row.Column(0, &curVer); err != nil {
			return err
		}
		if curVer != expectedVersion {
			return model.Conflict(
				"CONCURRENT_MODIFICATION",
				fmt.Sprintf("concurrent modification on migration %q: expected version %d, found %d", m.MigrationID, expectedVersion, curVer),
				nil,
			)
		}
		nextVer = curVer + 1
		return writeMigrationTx(ctx, txn, m, nextVer)
	})
	if err != nil {
		return 0, unwrapTxnError(err)
	}
	return nextVer, nil
}

type spannerQueryTx interface {
	Query(ctx context.Context, statement spanner.Statement) *spanner.RowIterator
}

func readMigrationTx(ctx context.Context, tx spannerQueryTx, migrationID string) (*model.Migration, int64, error) {
	iter := tx.Query(ctx, spanner.Statement{
		SQL:    `SELECT ` + migrationSelectCols + ` FROM Migrations WHERE MigrationId = @id`,
		Params: map[string]any{"id": migrationID},
	})
	defer iter.Stop()
	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return nil, 0, model.NotFound(fmt.Sprintf("migration %q not found", migrationID))
	}
	if err != nil {
		return nil, 0, err
	}
	return scanMigrationRow(row)
}

func writeMigrationTx(ctx context.Context, txn *spanner.ReadWriteTransaction, m *model.Migration, version int64) error {
	if err := checkActiveSourceTargetUniqueTx(ctx, txn, m); err != nil {
		return err
	}
	return txn.BufferWrite([]*spanner.Mutation{buildMigrationMutation(m, version)})
}

func checkActiveSourceTargetUniqueTx(ctx context.Context, txn *spanner.ReadWriteTransaction, m *model.Migration) error {
	key := activeSourceTargetKey(m)
	if !key.Valid {
		return nil
	}
	iter := txn.Query(ctx, spanner.Statement{
		SQL:    `SELECT MigrationId FROM Migrations WHERE ActiveSourceTargetKey = @key LIMIT 1`,
		Params: map[string]any{"key": key.StringVal},
	})
	defer iter.Stop()
	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return nil
	}
	if err != nil {
		return err
	}
	var existingID string
	if err := row.Column(0, &existingID); err != nil {
		return err
	}
	if existingID != "" && existingID != m.MigrationID {
		return model.Conflict("DUPLICATE_ACTIVE_MIGRATION", fmt.Sprintf("another migration holds this source and target (%s)", existingID), map[string]string{"migration_id": existingID})
	}
	return nil
}
