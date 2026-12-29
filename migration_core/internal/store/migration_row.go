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
	"encoding/json"
	"fmt"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

// migrationRow holds the columns of the Migrations table that come from model.Migration, plus
// Version. It leaves out StagesJson and PreconditionsJson, so updating a row with it keeps them.
type migrationRow struct {
	MigrationID              string                `spanner:"MigrationId"`
	SourceTargetHash         spanner.NullString    `spanner:"SourceTargetHash"`
	Status                   model.MigrationStatus `spanner:"Status"`
	ConfigJSON               spanner.NullJSON      `spanner:"ConfigJson"`
	IssuesJSON               spanner.NullJSON      `spanner:"IssuesJson"`
	ActiveOperationID        spanner.NullString    `spanner:"ActiveOperationId"`
	ActiveOperationType      spanner.NullString    `spanner:"ActiveOperationType"`
	ActiveOperationStep      spanner.NullString    `spanner:"ActiveOperationStep"`
	ActiveOperationStartedAt spanner.NullTime      `spanner:"ActiveOperationStartedAt"`
	ActiveOperationDeadline  spanner.NullTime      `spanner:"ActiveOperationDeadline"`
	Version                  int64                 `spanner:"Version"`
	CreatedAt                time.Time             `spanner:"CreatedAt"`
	UpdatedAt                time.Time             `spanner:"UpdatedAt"`
}

// migrationRowColumns lists the columns in migrationRow.
var migrationRowColumns = []string{
	"MigrationId", "SourceTargetHash", "Status", "ConfigJson", "IssuesJson",
	"ActiveOperationId", "ActiveOperationType", "ActiveOperationStep",
	"ActiveOperationStartedAt", "ActiveOperationDeadline",
	"Version", "CreatedAt", "UpdatedAt",
}

// insertedMigrationRow is a complete new row. It adds the columns that must have a value but are
// not part of model.Migration.
type insertedMigrationRow struct {
	migrationRow
	StagesJSON        spanner.NullJSON `spanner:"StagesJson"`
	PreconditionsJSON spanner.NullJSON `spanner:"PreconditionsJson"`
}

// migrationConfig is the content of the ConfigJson column.
type migrationConfig struct {
	Strategy    model.MigrationStrategy `json:"strategy"`
	Mode        model.MigrationMode     `json:"mode"`
	Source      model.SourceConfig      `json:"source"`
	Target      model.TargetConfig      `json:"target"`
	Environment model.Environment       `json:"environment"`
}

// newMigrationRow converts m to the row to store. It returns a bad request error if m is active and
// its source database type is not supported.
func newMigrationRow(m *model.Migration, version int64) (migrationRow, error) {
	row := migrationRow{
		MigrationID: m.MigrationID,
		Status:      m.Status,
		ConfigJSON: spanner.NullJSON{Valid: true, Value: migrationConfig{
			Strategy:    m.Strategy,
			Mode:        m.Mode,
			Source:      m.Source,
			Target:      m.Target,
			Environment: m.Environment,
		}},
		IssuesJSON: spanner.NullJSON{Valid: true, Value: m.Issues},
		Version:    version,
		CreatedAt:  m.CreatedAt,
		UpdatedAt:  m.UpdatedAt,
	}
	if !m.Status.IsTerminal() {
		hash, err := model.SourceTargetHash(m.Source, m.Target, m.Environment.ProjectID)
		if err != nil {
			return migrationRow{}, err
		}
		row.SourceTargetHash = spanner.NullString{StringVal: hash, Valid: true}
	}
	if op := m.ActiveOperation; op != nil {
		row.ActiveOperationID = spanner.NullString{StringVal: op.OperationID, Valid: true}
		row.ActiveOperationType = spanner.NullString{StringVal: op.Type, Valid: true}
		row.ActiveOperationStep = spanner.NullString{StringVal: op.Step, Valid: true}
		row.ActiveOperationStartedAt = spanner.NullTime{Time: op.StartedAt, Valid: true}
		row.ActiveOperationDeadline = spanner.NullTime{Time: op.Deadline, Valid: true}
	}
	return row, nil
}

// migration converts a stored row back to a model.Migration.
func (r migrationRow) migration() (*model.Migration, error) {
	var config migrationConfig
	if err := decodeJSON(r.ConfigJSON, &config); err != nil {
		return nil, fmt.Errorf("read ConfigJson: %w", err)
	}
	var issues []model.Issue
	if err := decodeJSON(r.IssuesJSON, &issues); err != nil {
		return nil, fmt.Errorf("read IssuesJson: %w", err)
	}
	m := &model.Migration{
		MigrationID: r.MigrationID,
		CreatedAt:   r.CreatedAt,
		UpdatedAt:   r.UpdatedAt,
		Status:      r.Status,
		Strategy:    config.Strategy,
		Mode:        config.Mode,
		Source:      config.Source,
		Target:      config.Target,
		Environment: config.Environment,
		Issues:      issues,
	}
	if r.ActiveOperationID.Valid {
		m.ActiveOperation = &model.ActiveOperation{
			OperationID: r.ActiveOperationID.StringVal,
			Type:        r.ActiveOperationType.StringVal,
			Step:        r.ActiveOperationStep.StringVal,
			StartedAt:   r.ActiveOperationStartedAt.Time,
			Deadline:    r.ActiveOperationDeadline.Time,
		}
	}
	return m, nil
}

// decodeJSON decodes a JSON column into dst. The Spanner client only returns the column as generic
// maps and slices, so decodeJSON turns those back into JSON text first.
func decodeJSON(column spanner.NullJSON, dst any) error {
	text, err := json.Marshal(column.Value)
	if err != nil {
		return err
	}
	return json.Unmarshal(text, dst)
}
