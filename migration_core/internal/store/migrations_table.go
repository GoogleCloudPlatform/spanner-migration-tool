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

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

// CreateMigration saves a new migration. The caller sets m.CreatedAt and m.UpdatedAt.
//
// It returns the version of the stored migration, which goes up by one with every update.
// UpdateMigration uses it to notice changes made by someone else.
//
// It returns a conflict error if the migration ID is taken, or if another active migration has the
// same source and target. It returns a bad request error if the migration is active and its source
// database type is not supported.
func (s *Store) CreateMigration(ctx context.Context, m *model.Migration) (version int64, err error) {
	const firstVersion = 1
	row, err := newMigrationRow(m, firstVersion)
	if err != nil {
		return 0, fmt.Errorf("create migration %q: %w", m.MigrationID, err)
	}
	emptyObject := spanner.NullJSON{Value: struct{}{}, Valid: true}
	insert, err := spanner.InsertStruct("Migrations", insertedMigrationRow{
		migrationRow:      row,
		StagesJSON:        emptyObject,
		PreconditionsJSON: emptyObject,
	})
	if err != nil {
		return 0, fmt.Errorf("create migration %q: %w", m.MigrationID, err)
	}

	_, err = s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		if err := checkNoOtherActiveMigration(ctx, txn, row); err != nil {
			return err
		}
		return txn.BufferWrite([]*spanner.Mutation{insert})
	})
	// Only the migration ID can clash here: the transaction has already checked the source and target.
	if spanner.ErrCode(err) == codes.AlreadyExists {
		err = model.Conflict("ALREADY_EXISTS", fmt.Sprintf("migration %q already exists", m.MigrationID), nil)
	}
	if err != nil {
		return 0, fmt.Errorf("create migration %q: %w", m.MigrationID, err)
	}
	return firstVersion, nil
}

// GetMigration loads a migration and its version. It returns a not found error if there is no
// migration with that ID.
func (s *Store) GetMigration(ctx context.Context, migrationID string) (m *model.Migration, version int64, err error) {
	spannerRow, err := s.client.Single().ReadRow(ctx, "Migrations", spanner.Key{migrationID}, migrationRowColumns)
	if errors.Is(err, spanner.ErrRowNotFound) {
		err = migrationNotFound(migrationID)
	}
	if err != nil {
		return nil, 0, fmt.Errorf("get migration %q: %w", migrationID, err)
	}
	var row migrationRow
	if err := spannerRow.ToStruct(&row); err != nil {
		return nil, 0, fmt.Errorf("get migration %q: %w", migrationID, err)
	}
	m, err = row.migration()
	if err != nil {
		return nil, 0, fmt.Errorf("get migration %q: %w", migrationID, err)
	}
	return m, row.Version, nil
}

// UpdateMigration replaces everything stored for m and returns the new version. The caller sets
// m.UpdatedAt.
//
// loadedVersion is the version the caller got when it loaded or last saved m. If the stored version
// is different, someone else has changed the migration since then, and UpdateMigration returns a
// conflict error instead of overwriting that change. It returns a not found error if the migration
// does not exist, and checks the source and target in the same way as CreateMigration.
func (s *Store) UpdateMigration(ctx context.Context, m *model.Migration, loadedVersion int64) (version int64, err error) {
	newVersion := loadedVersion + 1
	row, err := newMigrationRow(m, newVersion)
	if err != nil {
		return 0, fmt.Errorf("update migration %q: %w", m.MigrationID, err)
	}
	update, err := spanner.UpdateStruct("Migrations", row)
	if err != nil {
		return 0, fmt.Errorf("update migration %q: %w", m.MigrationID, err)
	}

	_, err = s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		if err := checkVersion(ctx, txn, m.MigrationID, loadedVersion); err != nil {
			return err
		}
		if err := checkNoOtherActiveMigration(ctx, txn, row); err != nil {
			return err
		}
		return txn.BufferWrite([]*spanner.Mutation{update})
	})
	if err != nil {
		return 0, fmt.Errorf("update migration %q: %w", m.MigrationID, err)
	}
	return newVersion, nil
}

// checkVersion returns a not found error if the migration does not exist, and a conflict error if
// its stored version is not want.
func checkVersion(ctx context.Context, txn *spanner.ReadWriteTransaction, migrationID string, want int64) error {
	row, err := txn.ReadRow(ctx, "Migrations", spanner.Key{migrationID}, []string{"Version"})
	if errors.Is(err, spanner.ErrRowNotFound) {
		return migrationNotFound(migrationID)
	}
	if err != nil {
		return err
	}
	var stored int64
	if err := row.Column(0, &stored); err != nil {
		return err
	}
	if stored != want {
		return model.Conflict("CONCURRENT_MODIFICATION",
			fmt.Sprintf("migration %q has changed since it was loaded: expected version %d, found %d", migrationID, want, stored), nil)
	}
	return nil
}

// checkNoOtherActiveMigration returns a conflict error naming the other migration if one is already
// active for the same source and target. The index would reject the write anyway, but without
// saying which migration it clashes with.
func checkNoOtherActiveMigration(ctx context.Context, txn *spanner.ReadWriteTransaction, row migrationRow) error {
	if !row.SourceTargetHash.Valid {
		return nil // This migration is over, so it can't clash with another.
	}
	other, err := txn.ReadRowUsingIndex(ctx, "Migrations", "OneActiveMigrationPerSourceTarget",
		spanner.Key{row.SourceTargetHash}, []string{"MigrationId"})
	if errors.Is(err, spanner.ErrRowNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	var otherID string
	if err := other.Column(0, &otherID); err != nil {
		return err
	}
	if otherID == row.MigrationID {
		return nil
	}
	return model.Conflict("DUPLICATE_ACTIVE_MIGRATION",
		fmt.Sprintf("migration %q is already active for this source and target", otherID),
		map[string]string{"migration_id": otherID})
}

func migrationNotFound(migrationID string) error {
	return model.NotFound(fmt.Sprintf("migration %q not found", migrationID))
}
