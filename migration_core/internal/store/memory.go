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
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

// MemoryStore is a thread-safe in-memory StateStore with semantics matching SpannerStore.
type MemoryStore struct {
	mu      sync.Mutex
	entries map[string]memEntry
}

type memEntry struct {
	raw       []byte
	ver       int64
	activeKey string
}

// NewMemoryStore constructs an empty in-memory StateStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		entries: make(map[string]memEntry),
	}
}

// Get returns a deep copy of the migration and its optimistic-locking version.
func (s *MemoryStore) Get(ctx context.Context, migrationID string) (*model.Migration, int64, error) {
	if err := ctx.Err(); err != nil {
		return nil, 0, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	e, ok := s.entries[migrationID]
	if !ok {
		return nil, 0, model.NotFound(fmt.Sprintf("migration %q not found", migrationID))
	}
	m, err := decodeMigration(e.raw)
	if err != nil {
		return nil, 0, err
	}
	return m, e.ver, nil
}

// List returns deep copies of all migrations ordered by CreatedAt ascending.
func (s *MemoryStore) List(ctx context.Context) ([]*model.Migration, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	out := make([]*model.Migration, 0, len(s.entries))
	for _, e := range s.entries {
		m, err := decodeMigration(e.raw)
		if err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	slices.SortFunc(out, func(a, b *model.Migration) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.MigrationID, b.MigrationID)
	})
	return out, nil
}

// Create inserts a new migration at version 1, enforcing unique MigrationID, ActiveSourceTargetKey, and Operations.
func (s *MemoryStore) Create(ctx context.Context, m *model.Migration) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if m == nil || strings.TrimSpace(m.MigrationID) == "" {
		return 0, model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	mergedOps, err := mergeOperationHistory(nil, m.OperationHistory)
	if err != nil {
		return 0, err
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.entries[m.MigrationID]; exists {
		return 0, model.Conflict("ALREADY_EXISTS", fmt.Sprintf("migration %q already exists", m.MigrationID), nil)
	}
	const initialVersion int64 = 1
	if err := s.storeMigrationLocked(m, mergedOps, initialVersion); err != nil {
		return 0, err
	}
	return initialVersion, nil
}

// Update persists m using optimistic concurrency control on expectedVersion and preserves audit history.
func (s *MemoryStore) Update(ctx context.Context, m *model.Migration, expectedVersion int64) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if m == nil || strings.TrimSpace(m.MigrationID) == "" {
		return 0, model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	cur, ok := s.entries[m.MigrationID]
	if !ok {
		return 0, model.NotFound(fmt.Sprintf("migration %q not found", m.MigrationID))
	}
	if cur.ver != expectedVersion {
		return 0, model.Conflict(
			"CONCURRENT_MODIFICATION",
			fmt.Sprintf("concurrent modification on migration %q: expected version %d, found %d", m.MigrationID, expectedVersion, cur.ver),
			nil,
		)
	}
	existing, err := decodeMigration(cur.raw)
	if err != nil {
		return 0, err
	}
	mergedOps, err := mergeOperationHistory(existing.OperationHistory, m.OperationHistory)
	if err != nil {
		return 0, err
	}
	nextVer := cur.ver + 1
	if err := s.storeMigrationLocked(m, mergedOps, nextVer); err != nil {
		return 0, err
	}
	return nextVer, nil
}

// GetOperationByID looks up a single OperationRecord across all migrations by OperationID.
func (s *MemoryStore) GetOperationByID(ctx context.Context, operationID string) (*model.OperationRecord, string, error) {
	if err := ctx.Err(); err != nil {
		return nil, "", err
	}
	opID := strings.TrimSpace(operationID)
	if opID == "" {
		return nil, "", model.NotFound("operation not found")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	for migID, e := range s.entries {
		m, err := decodeMigration(e.raw)
		if err != nil {
			return nil, "", err
		}
		if rec, ok := model.FindOperationRecord(m.OperationHistory, opID); ok {
			return rec, migID, nil
		}
	}
	return nil, "", model.NotFound(fmt.Sprintf("operation %q not found", opID))
}

func (s *MemoryStore) storeMigrationLocked(m *model.Migration, ops []model.OperationRecord, version int64) error {
	activeKey := activeSourceTargetKey(m).StringVal
	if activeKey != "" {
		for id, e := range s.entries {
			if id != m.MigrationID && e.activeKey == activeKey {
				return model.Conflict(
					"DUPLICATE_ACTIVE_MIGRATION",
					fmt.Sprintf("another migration holds this source and target (%s)", id),
					map[string]string{"migration_id": id},
				)
			}
		}
	}
	if len(ops) > 0 {
		seenOp := make(map[string]bool, len(ops))
		for _, rec := range ops {
			seenOp[rec.OperationID] = true
		}
		for id, e := range s.entries {
			if id == m.MigrationID {
				continue
			}
			other, err := decodeMigration(e.raw)
			if err != nil {
				return err
			}
			for _, rec := range other.OperationHistory {
				if seenOp[rec.OperationID] {
					return model.Conflict("OPERATION_CONFLICT", fmt.Sprintf("operation %q already belongs to migration %q", rec.OperationID, id), nil)
				}
			}
		}
	}

	cp := *m
	cp.OperationHistory = ops
	if cp.ActiveOperation == nil {
		cp.Stages.ActiveOpState = model.ActiveOpState{}
	} else if rec, ok := model.FindOperationRecord(ops, cp.ActiveOperation.OperationID); ok {
		act := *cp.ActiveOperation
		act.RequestID = rec.RequestID
		cp.ActiveOperation = &act
	}
	if len(cp.Preconditions) == 0 {
		cp.Preconditions = nil
	}
	if len(cp.Issues) == 0 {
		cp.Issues = nil
	}
	raw, err := json.Marshal(&cp)
	if err != nil {
		return err
	}
	s.entries[m.MigrationID] = memEntry{raw: raw, ver: version, activeKey: activeKey}
	return nil
}

func decodeMigration(raw []byte) (*model.Migration, error) {
	var m model.Migration
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, err
	}
	return &m, nil
}
