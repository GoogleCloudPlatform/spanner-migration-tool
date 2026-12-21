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
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

const operationSelectCols = `OperationId, RequestId, Type, RequestHash, Status, Summary,
	IF(ResultJson IS NULL, NULL, TO_JSON_STRING(ResultJson)), CreatedAt, UpdatedAt`

func scanOperationRow(row *spanner.Row) (model.OperationRecord, error) {
	var (
		rec    model.OperationRecord
		resStr spanner.NullString
	)
	if err := row.Columns(
		&rec.OperationID, &rec.RequestID, &rec.Type, &rec.RequestHash,
		&rec.Status, &rec.Summary, &resStr, &rec.CreatedAt, &rec.UpdatedAt,
	); err != nil {
		return model.OperationRecord{}, err
	}
	if resStr.Valid {
		rec.ResultJSON = json.RawMessage(resStr.StringVal)
	}
	return rec, nil
}

func operationNullJSON(raw json.RawMessage) spanner.NullJSON {
	if len(raw) == 0 {
		return spanner.NullJSON{}
	}
	return spanner.NullJSON{Value: raw, Valid: true}
}

func operationInsertMutation(migrationID string, rec model.OperationRecord) *spanner.Mutation {
	return spanner.Insert(OperationsTable, []string{
		"MigrationId", "OperationId", "RequestId", "Type", "RequestHash",
		"Status", "Summary", "ResultJson", "CreatedAt", "UpdatedAt",
	}, []any{
		migrationID, rec.OperationID, rec.RequestID, rec.Type, rec.RequestHash,
		rec.Status, rec.Summary, operationNullJSON(rec.ResultJSON), rec.CreatedAt, rec.UpdatedAt,
	})
}

func operationUpdateMutation(migrationID string, rec model.OperationRecord) *spanner.Mutation {
	return spanner.Update(OperationsTable,
		[]string{"MigrationId", "OperationId", "Status", "Summary", "ResultJson", "UpdatedAt"},
		[]any{migrationID, rec.OperationID, rec.Status, rec.Summary, operationNullJSON(rec.ResultJSON), rec.UpdatedAt},
	)
}

func readOperationsTx(ctx context.Context, tx spannerQueryTx, migrationID string) ([]model.OperationRecord, error) {
	iter := tx.Query(ctx, spanner.Statement{
		SQL:    `SELECT ` + operationSelectCols + ` FROM Operations WHERE MigrationId = @id ORDER BY CreatedAt ASC, OperationId ASC`,
		Params: map[string]any{"id": migrationID},
	})
	defer iter.Stop()
	var ops []model.OperationRecord
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return ops, nil
		}
		if err != nil {
			return nil, fmt.Errorf("query Operations for %q: %w", migrationID, err)
		}
		rec, err := scanOperationRow(row)
		if err != nil {
			return nil, err
		}
		ops = append(ops, rec)
	}
}

func findOperationByRequestIDTx(ctx context.Context, tx spannerQueryTx, migrationID, requestID string) (*model.OperationRecord, error) {
	iter := tx.Query(ctx, spanner.Statement{
		SQL: `SELECT ` + operationSelectCols + `
			FROM Operations@{FORCE_INDEX=OperationsByRequestId}
			WHERE MigrationId = @m AND RequestId = @r`,
		Params: map[string]any{"m": migrationID, "r": requestID},
	})
	defer iter.Stop()
	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("query Operation %q/request=%q: %w", migrationID, requestID, err)
	}
	rec, err := scanOperationRow(row)
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

func readOperationByIDTx(ctx context.Context, tx spannerQueryTx, migrationID, operationID string) (*model.OperationRecord, error) {
	iter := tx.Query(ctx, spanner.Statement{
		SQL:    `SELECT ` + operationSelectCols + ` FROM Operations WHERE MigrationId = @m AND OperationId = @op`,
		Params: map[string]any{"m": migrationID, "op": operationID},
	})
	defer iter.Stop()
	row, err := iter.Next()
	if errors.Is(err, iterator.Done) {
		return nil, model.NotFound(fmt.Sprintf("operation %q not found", operationID))
	}
	if err != nil {
		return nil, fmt.Errorf("query Operation %q/%q: %w", migrationID, operationID, err)
	}
	rec, err := scanOperationRow(row)
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// FinishOperation atomically updates the Migration row (with optimistic Version CAS) and
// updates the single Operations row identified by op.OperationID, enforcing immutable
// (RequestId, Type, RequestHash) bindings without reading or rewriting other Operations rows.
// Callers must verify they hold the operation lease on their snapshot before calling;
// optimistic Version CAS guards against concurrent lease reclamation.
func (s *SpannerStore) FinishOperation(ctx context.Context, m *model.Migration, expectedVersion int64, op model.OperationRecord) (int64, error) {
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

		existing, err := readOperationByIDTx(ctx, txn, m.MigrationID, op.OperationID)
		if err != nil {
			return err
		}
		if (op.RequestID != "" && op.RequestID != existing.RequestID) ||
			(op.Type != "" && op.Type != existing.Type) ||
			(op.RequestHash != "" && op.RequestHash != existing.RequestHash) {
			return model.Conflict(
				"OPERATION_CONFLICT",
				fmt.Sprintf("operation %q has immutable request binding", op.OperationID),
				nil,
			)
		}

		nextVer = curVer + 1
		if err := writeMigrationTx(ctx, txn, m, nextVer); err != nil {
			return err
		}
		return txn.BufferWrite([]*spanner.Mutation{operationUpdateMutation(m.MigrationID, op)})
	})
	if err != nil {
		return 0, unwrapTxnError(err)
	}
	return nextVer, nil
}
