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

// StateStore persists Migration Core state and operation records with optimistic concurrency control.
type StateStore interface {
	Get(ctx context.Context, migrationID string) (*model.Migration, int64, error)
	List(ctx context.Context) ([]*model.Migration, error)
	Create(ctx context.Context, m *model.Migration) (int64, error)
	Update(ctx context.Context, m *model.Migration, expectedVersion int64) (int64, error)
	GetOperationByID(ctx context.Context, operationID string) (*model.OperationRecord, string, error)
}

const (
	migrationSelectCols = `MigrationId, Status, ConfigJson, StagesJson, PreconditionsJson, IssuesJson,
		ActiveOpId, ActiveOpType, ActiveOpStep, ActiveOpStartedAt, ActiveOpDeadline, Version, CreatedAt, UpdatedAt`
	operationSelectCols = `MigrationId, OperationId, RequestId, Type, RequestHash, Status, Summary,
		IF(ResultJson IS NULL, NULL, TO_JSON_STRING(ResultJson)), CreatedAt, UpdatedAt`
)

// SpannerStore persists Migration Core state inside the 3-table Spanner metadata database.
type SpannerStore struct {
	dbPath string
	client *spanner.Client
}

// NewSpannerStore connects to the pre-migrated Spanner metadata database and verifies Core tables exist.
func NewSpannerStore(ctx context.Context, projectID, instanceID, databaseID string) (*SpannerStore, error) {
	projectID = strings.TrimSpace(projectID)
	instanceID = strings.TrimSpace(instanceID)
	databaseID = strings.TrimSpace(databaseID)
	if projectID == "" || instanceID == "" || databaseID == "" {
		return nil, errors.New("projectID, instanceID, and databaseID are required")
	}
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return nil, fmt.Errorf("create spanner client for %s: %w", dbPath, err)
	}
	tables, err := queryStringSet(ctx, client, spanner.NewStatement(
		`SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = '' AND TABLE_NAME IN ('Migrations', 'Operations')`,
	))
	if err != nil {
		client.Close()
		return nil, fmt.Errorf("verify Core tables in %s: %w", dbPath, err)
	}
	if !tables[MigrationsTable] || !tables[OperationsTable] {
		client.Close()
		return nil, fmt.Errorf("metadata database %s is missing Core tables; run migration-core --migrate-schema", dbPath)
	}
	return &SpannerStore{dbPath: dbPath, client: client}, nil
}

// Close releases the underlying Spanner client session pool.
func (s *SpannerStore) Close() {
	if s.client != nil {
		s.client.Close()
	}
}

// Get loads one migration and its current optimistic-locking version.
func (s *SpannerStore) Get(ctx context.Context, migrationID string) (*model.Migration, int64, error) {
	if strings.TrimSpace(migrationID) == "" {
		return nil, 0, model.NotFound("migration not found")
	}
	ro := s.client.ReadOnlyTransaction()
	defer ro.Close()
	return readMigrationTx(ctx, ro, migrationID)
}

// List returns all migrations ordered by CreatedAt ascending using two snapshot queries.
func (s *SpannerStore) List(ctx context.Context) ([]*model.Migration, error) {
	ro := s.client.ReadOnlyTransaction()
	defer ro.Close()

	out := make([]*model.Migration, 0)
	byID := make(map[string]*model.Migration)
	migIter := ro.Query(ctx, spanner.NewStatement(
		`SELECT `+migrationSelectCols+` FROM Migrations ORDER BY CreatedAt ASC, MigrationId ASC`,
	))
	defer migIter.Stop()
	for {
		row, err := migIter.Next()
		if errors.Is(err, iterator.Done) {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("list migrations: %w", err)
		}
		m, _, err := scanMigrationRow(row)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
		byID[m.MigrationID] = m
	}

	err := forEachOperationTx(ctx, ro, spanner.NewStatement(
		`SELECT `+operationSelectCols+` FROM Operations ORDER BY CreatedAt ASC, OperationId ASC`,
	), func(migID string, rec model.OperationRecord) {
		if m, ok := byID[migID]; ok {
			m.OperationHistory = append(m.OperationHistory, rec)
			if m.ActiveOperation != nil && m.ActiveOperation.OperationID == rec.OperationID {
				m.ActiveOperation.RequestID = rec.RequestID
			}
		}
	})
	if err != nil {
		return nil, fmt.Errorf("list operations: %w", err)
	}
	return out, nil
}

// Create inserts a new migration at version 1, enforcing unique MigrationID, ActiveSourceTargetKey, and Operations.
func (s *SpannerStore) Create(ctx context.Context, m *model.Migration) (int64, error) {
	if m == nil || strings.TrimSpace(m.MigrationID) == "" {
		return 0, model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	mergedOps, err := mergeOperationHistory(nil, m.OperationHistory)
	if err != nil {
		return 0, err
	}
	const initialVersion int64 = 1
	_, err = s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		_, err := txn.ReadRow(ctx, MigrationsTable, spanner.Key{m.MigrationID}, []string{"Version"})
		if err == nil {
			return model.Conflict("ALREADY_EXISTS", fmt.Sprintf("migration %q already exists", m.MigrationID), nil)
		}
		if spanner.ErrCode(err) != codes.NotFound {
			return err
		}
		return writeMigrationTx(ctx, txn, m, mergedOps, initialVersion)
	})
	if err != nil {
		return 0, unwrapTxnError(err)
	}
	return initialVersion, nil
}

// Update persists m using optimistic concurrency control on expectedVersion and preserves audit history.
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
		existingOps, err := readOperationsTx(ctx, txn, m.MigrationID)
		if err != nil {
			return err
		}
		mergedOps, err := mergeOperationHistory(existingOps, m.OperationHistory)
		if err != nil {
			return err
		}
		nextVer = curVer + 1
		return writeMigrationTx(ctx, txn, m, mergedOps, nextVer)
	})
	if err != nil {
		return 0, unwrapTxnError(err)
	}
	return nextVer, nil
}

// GetOperationByID looks up a single Operations row by its globally unique OperationId.
func (s *SpannerStore) GetOperationByID(ctx context.Context, operationID string) (*model.OperationRecord, string, error) {
	opID := strings.TrimSpace(operationID)
	if opID == "" {
		return nil, "", model.NotFound("operation not found")
	}
	var (
		found  bool
		gotRec model.OperationRecord
		gotMig string
	)
	err := forEachOperationTx(ctx, s.client.Single(), spanner.Statement{
		SQL:    `SELECT ` + operationSelectCols + ` FROM Operations WHERE OperationId = @opId LIMIT 1`,
		Params: map[string]any{"opId": opID},
	}, func(migID string, rec model.OperationRecord) {
		found, gotMig, gotRec = true, migID, rec
	})
	if err != nil {
		return nil, "", err
	}
	if !found {
		return nil, "", model.NotFound(fmt.Sprintf("operation %q not found", opID))
	}
	return &gotRec, gotMig, nil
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
	m, ver, err := scanMigrationRow(row)
	if err != nil {
		return nil, 0, err
	}
	ops, err := readOperationsTx(ctx, tx, migrationID)
	if err != nil {
		return nil, 0, err
	}
	m.OperationHistory = ops
	if m.ActiveOperation != nil {
		if rec, ok := model.FindOperationRecord(ops, m.ActiveOperation.OperationID); ok {
			m.ActiveOperation.RequestID = rec.RequestID
		}
	}
	return m, ver, nil
}

func readOperationsTx(ctx context.Context, tx spannerQueryTx, migrationID string) ([]model.OperationRecord, error) {
	var ops []model.OperationRecord
	err := forEachOperationTx(ctx, tx, spanner.Statement{
		SQL:    `SELECT ` + operationSelectCols + ` FROM Operations WHERE MigrationId = @id ORDER BY CreatedAt ASC, OperationId ASC`,
		Params: map[string]any{"id": migrationID},
	}, func(_ string, rec model.OperationRecord) {
		ops = append(ops, rec)
	})
	if err != nil {
		return nil, fmt.Errorf("query Operations for %q: %w", migrationID, err)
	}
	return ops, nil
}

func forEachOperationTx(ctx context.Context, tx spannerQueryTx, stmt spanner.Statement, fn func(migID string, rec model.OperationRecord)) error {
	iter := tx.Query(ctx, stmt)
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return err
		}
		rec, migID, err := scanOperationRow(row)
		if err != nil {
			return err
		}
		fn(migID, rec)
	}
}

func writeMigrationTx(ctx context.Context, txn *spanner.ReadWriteTransaction, m *model.Migration, ops []model.OperationRecord, version int64) error {
	if err := checkActiveSourceTargetUniqueTx(ctx, txn, m); err != nil {
		return err
	}
	if err := checkOperationIDsUniqueTx(ctx, txn, m.MigrationID, ops); err != nil {
		return err
	}
	return txn.BufferWrite(buildMigrationMutations(m, ops, version))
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

func checkOperationIDsUniqueTx(ctx context.Context, txn *spanner.ReadWriteTransaction, migrationID string, ops []model.OperationRecord) error {
	if len(ops) == 0 {
		return nil
	}
	opIDs := make([]string, len(ops))
	for i, op := range ops {
		opIDs[i] = op.OperationID
	}
	iter := txn.Query(ctx, spanner.Statement{
		SQL:    `SELECT MigrationId, OperationId FROM Operations WHERE OperationId IN UNNEST(@ids)`,
		Params: map[string]any{"ids": opIDs},
	})
	defer iter.Stop()
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return nil
		}
		if err != nil {
			return err
		}
		var ownerMigID, opID string
		if err := row.Columns(&ownerMigID, &opID); err != nil {
			return err
		}
		if ownerMigID != migrationID {
			return model.Conflict("OPERATION_CONFLICT", fmt.Sprintf("operation %q already belongs to migration %q", opID, ownerMigID), nil)
		}
	}
}
