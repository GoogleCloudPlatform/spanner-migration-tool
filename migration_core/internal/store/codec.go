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
	"errors"
	"fmt"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

type migrationConfigBlob struct {
	Journey     model.JourneyType   `json:"journey,omitempty"`
	Mode        model.MigrationMode `json:"mode,omitempty"`
	Source      model.SourceConfig  `json:"source"`
	Target      model.TargetConfig  `json:"target"`
	Environment model.Environment   `json:"environment"`
}

func scanMigrationRow(row *spanner.Row) (*model.Migration, int64, error) {
	var (
		id, statusStr        string
		cfgJSON, issJSON     spanner.NullJSON
		actID, actType       spanner.NullString
		actStep              spanner.NullString
		actStart             spanner.NullTime
		actDeadline          spanner.NullTime
		version              int64
		createdAt, updatedAt time.Time
	)
	if err := row.Columns(
		&id, &statusStr, &cfgJSON, &issJSON,
		&actID, &actType, &actStep, &actStart, &actDeadline, &version, &createdAt, &updatedAt,
	); err != nil {
		return nil, 0, err
	}

	var cfg migrationConfigBlob
	m := &model.Migration{
		MigrationID: id,
		Status:      model.MigrationStatus(statusStr),
		CreatedAt:   createdAt,
		UpdatedAt:   updatedAt,
	}
	if err := unmarshalNullJSON(cfgJSON, &cfg); err != nil {
		return nil, 0, fmt.Errorf("unmarshal ConfigJson for %q: %w", id, err)
	}
	if err := unmarshalNullJSON(issJSON, &m.Issues); err != nil {
		return nil, 0, fmt.Errorf("unmarshal IssuesJson for %q: %w", id, err)
	}

	m.Journey, m.Mode = cfg.Journey, cfg.Mode
	m.Source, m.Target, m.Environment = cfg.Source, cfg.Target, cfg.Environment
	if len(m.Issues) == 0 {
		m.Issues = nil
	}
	if actID.Valid && actID.StringVal != "" {
		m.ActiveOperation = &model.ActiveOperation{
			OperationID:  actID.StringVal,
			Type:         actType.StringVal,
			Step:         actStep.StringVal,
			StartedAt:    actStart.Time,
			StepDeadline: actDeadline.Time,
		}
	}
	return m, version, nil
}

func buildMigrationMutation(m *model.Migration, version int64) *spanner.Mutation {
	cfg := migrationConfigBlob{
		Journey:     m.Journey,
		Mode:        m.Mode,
		Source:      m.Source,
		Target:      m.Target,
		Environment: m.Environment,
	}
	issuesVal := m.Issues
	if issuesVal == nil {
		issuesVal = []model.Issue{}
	}

	var actID, actType, actStep spanner.NullString
	var actStart, actDeadline spanner.NullTime
	if m.ActiveOperation != nil {
		actID = spanner.NullString{StringVal: m.ActiveOperation.OperationID, Valid: true}
		actType = spanner.NullString{StringVal: m.ActiveOperation.Type, Valid: true}
		actStep = spanner.NullString{StringVal: m.ActiveOperation.Step, Valid: m.ActiveOperation.Step != ""}
		actStart = spanner.NullTime{Time: m.ActiveOperation.StartedAt, Valid: true}
		actDeadline = spanner.NullTime{Time: m.ActiveOperation.StepDeadline, Valid: !m.ActiveOperation.StepDeadline.IsZero()}
	}

	emptyObj := spanner.NullJSON{Value: struct{}{}, Valid: true}
	return spanner.InsertOrUpdate(MigrationsTable, []string{
		"MigrationId", "ActiveSourceTargetKey", "Status",
		"ConfigJson", "StagesJson", "PreconditionsJson", "IssuesJson",
		"ActiveOpId", "ActiveOpType", "ActiveOpStep", "ActiveOpStartedAt", "ActiveOpDeadline",
		"Version", "CreatedAt", "UpdatedAt",
	}, []any{
		m.MigrationID, activeSourceTargetKey(m), string(m.Status),
		spanner.NullJSON{Value: cfg, Valid: true}, emptyObj, emptyObj, spanner.NullJSON{Value: issuesVal, Valid: true},
		actID, actType, actStep, actStart, actDeadline, version, m.CreatedAt, m.UpdatedAt,
	})
}

func activeSourceTargetKey(m *model.Migration) spanner.NullString {
	if m.Status.IsTerminal() || len(m.Source.Shards) == 0 {
		return spanner.NullString{}
	}
	return spanner.NullString{StringVal: model.ActiveSourceTargetKey(m.Source, m.Target, m.Environment.ProjectID), Valid: true}
}

func unmarshalNullJSON(nj spanner.NullJSON, dst any) error {
	if !nj.Valid {
		return nil
	}
	b, err := nj.MarshalJSON()
	if err != nil {
		return err
	}
	return json.Unmarshal(b, dst)
}

func unwrapTxnError(err error) error {
	var appErr *model.AppError
	if errors.As(err, &appErr) {
		return appErr
	}
	if spanner.ErrCode(err) == codes.AlreadyExists {
		return model.Conflict("ALREADY_EXISTS", "conflicting concurrent write", nil)
	}
	return err
}
