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
	"bytes"
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

type migrationConfigBlob struct {
	EnvironmentName       string                 `json:"environment_name,omitempty"`
	Journey               model.JourneyType      `json:"journey,omitempty"`
	Mode                  model.MigrationMode    `json:"mode,omitempty"`
	CutoverCompleted      bool                   `json:"cutover_completed"`
	PinnedTemplateVersion string                 `json:"pinned_template_version"`
	Source                model.SourceConfig     `json:"source"`
	Target                model.TargetConfig     `json:"target"`
	Environment           model.Environment      `json:"environment"`
	ExecutionConfig       model.ExecutionConfig  `json:"execution_config"`
	Approvals             model.Approvals        `json:"approvals"`
	CreatedResources      model.CreatedResources `json:"created_resources"`
}

func scanMigrationRow(row *spanner.Row) (*model.Migration, int64, error) {
	var (
		id, statusStr                         string
		cfgJSON, stagesJSON, preJSON, issJSON spanner.NullJSON
		actID, actType, actStep               spanner.NullString
		actStart, actDeadline                 spanner.NullTime
		version                               int64
		createdAt, updatedAt                  time.Time
	)
	if err := row.Columns(
		&id, &statusStr, &cfgJSON, &stagesJSON, &preJSON, &issJSON,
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
	for _, dec := range []struct {
		name string
		src  spanner.NullJSON
		dst  any
	}{
		{"ConfigJson", cfgJSON, &cfg},
		{"StagesJson", stagesJSON, &m.Stages},
		{"PreconditionsJson", preJSON, &m.Preconditions},
		{"IssuesJson", issJSON, &m.Issues},
	} {
		if err := unmarshalNullJSON(dec.src, dec.dst); err != nil {
			return nil, 0, fmt.Errorf("unmarshal %s for %q: %w", dec.name, id, err)
		}
	}
	m.EnvironmentName, m.Journey, m.Mode = cfg.EnvironmentName, cfg.Journey, cfg.Mode
	m.CutoverCompleted, m.PinnedTemplateVersion = cfg.CutoverCompleted, cfg.PinnedTemplateVersion
	m.Source, m.Target, m.Environment = cfg.Source, cfg.Target, cfg.Environment
	m.ExecutionConfig, m.Approvals, m.CreatedResources = cfg.ExecutionConfig, cfg.Approvals, cfg.CreatedResources
	if len(m.Preconditions) == 0 {
		m.Preconditions = nil
	}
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

func scanOperationRow(row *spanner.Row) (model.OperationRecord, string, error) {
	var (
		migID  string
		rec    model.OperationRecord
		resStr spanner.NullString
	)
	if err := row.Columns(
		&migID, &rec.OperationID, &rec.RequestID, &rec.Type, &rec.RequestHash,
		&rec.Status, &rec.Summary, &resStr, &rec.CreatedAt, &rec.UpdatedAt,
	); err != nil {
		return model.OperationRecord{}, "", err
	}
	if resStr.Valid {
		rec.ResultJSON = json.RawMessage(resStr.StringVal)
	}
	return rec, migID, nil
}

func buildMigrationMutations(m *model.Migration, ops []model.OperationRecord, version int64) []*spanner.Mutation {
	cfg := migrationConfigBlob{
		EnvironmentName:       m.EnvironmentName,
		Journey:               m.Journey,
		Mode:                  m.Mode,
		CutoverCompleted:      m.CutoverCompleted,
		PinnedTemplateVersion: m.PinnedTemplateVersion,
		Source:                m.Source,
		Target:                m.Target,
		Environment:           m.Environment,
		ExecutionConfig:       m.ExecutionConfig,
		Approvals:             m.Approvals,
		CreatedResources:      m.CreatedResources,
	}
	stages := m.Stages
	preVal := m.Preconditions
	if preVal == nil {
		preVal = map[string][]model.PreconditionCheck{}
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
	} else {
		stages.ActiveOpState = model.ActiveOpState{}
	}

	muts := make([]*spanner.Mutation, 0, 1+len(ops))
	muts = append(muts, spanner.InsertOrUpdate(MigrationsTable, []string{
		"MigrationId", "ActiveSourceTargetKey", "Status",
		"ConfigJson", "StagesJson", "PreconditionsJson", "IssuesJson",
		"ActiveOpId", "ActiveOpType", "ActiveOpStep", "ActiveOpStartedAt", "ActiveOpDeadline",
		"Version", "CreatedAt", "UpdatedAt",
	}, []any{
		m.MigrationID, activeSourceTargetKey(m), string(m.Status),
		spanner.NullJSON{Value: cfg, Valid: true}, spanner.NullJSON{Value: stages, Valid: true},
		spanner.NullJSON{Value: preVal, Valid: true}, spanner.NullJSON{Value: issuesVal, Valid: true},
		actID, actType, actStep, actStart, actDeadline, version, m.CreatedAt, m.UpdatedAt,
	}))
	for _, rec := range ops {
		var resJSN spanner.NullJSON
		if len(rec.ResultJSON) > 0 {
			resJSN = spanner.NullJSON{Value: rec.ResultJSON, Valid: true}
		}
		muts = append(muts, spanner.InsertOrUpdate(OperationsTable,
			[]string{"MigrationId", "OperationId", "RequestId", "Type", "RequestHash", "Status", "Summary", "ResultJson", "CreatedAt", "UpdatedAt"},
			[]any{m.MigrationID, rec.OperationID, rec.RequestID, rec.Type, rec.RequestHash, rec.Status, rec.Summary, resJSN, rec.CreatedAt, rec.UpdatedAt},
		))
	}
	return muts
}

// mergeOperationHistory validates incoming operations, preserves existing audit rows omitted from incoming,
// rejects duplicate or conflicting OperationID/RequestID bindings, and sorts by (CreatedAt, OperationID).
func mergeOperationHistory(existing, incoming []model.OperationRecord) ([]model.OperationRecord, error) {
	byOpID := make(map[string]model.OperationRecord, len(existing)+len(incoming))
	reqToOpID := make(map[string]string, len(existing)+len(incoming))
	for _, rec := range existing {
		rec.ResultJSON = bytes.Clone(rec.ResultJSON)
		byOpID[rec.OperationID] = rec
		reqToOpID[rec.RequestID] = rec.OperationID
	}

	seenInOp := make(map[string]bool, len(incoming))
	seenInReq := make(map[string]bool, len(incoming))
	for _, rec := range incoming {
		opID := strings.TrimSpace(rec.OperationID)
		if opID == "" {
			return nil, model.BadRequest("INVALID_OPERATION", "operation_id is required", nil)
		}
		reqID := strings.TrimSpace(rec.RequestID)
		if reqID == "" {
			reqID = opID
		}
		if seenInOp[opID] || seenInReq[reqID] {
			return nil, model.Conflict("OPERATION_CONFLICT", fmt.Sprintf("duplicate operation_id %q or request_id %q", opID, reqID), nil)
		}
		seenInOp[opID], seenInReq[reqID] = true, true
		if len(rec.ResultJSON) > 0 && !json.Valid(rec.ResultJSON) {
			return nil, model.BadRequest("INVALID_JSON", fmt.Sprintf("invalid ResultJSON for operation %q", opID), nil)
		}
		if prevOpID, ok := reqToOpID[reqID]; ok && prevOpID != opID {
			return nil, model.Conflict("OPERATION_CONFLICT", fmt.Sprintf("request_id %q is already bound to operation %q", reqID, prevOpID), nil)
		}
		rec.OperationID, rec.RequestID, rec.ResultJSON = opID, reqID, bytes.Clone(rec.ResultJSON)
		if prev, ok := byOpID[opID]; ok {
			if prev.RequestID != "" && prev.RequestID != reqID {
				return nil, model.Conflict("OPERATION_CONFLICT", fmt.Sprintf("operation %q is already bound to request_id %q", opID, prev.RequestID), nil)
			}
			if !prev.CreatedAt.IsZero() {
				rec.CreatedAt = prev.CreatedAt
			}
			if prev.Type != "" {
				rec.Type = prev.Type
			}
			if prev.RequestHash != "" {
				rec.RequestHash = prev.RequestHash
			}
			if len(rec.ResultJSON) == 0 {
				rec.ResultJSON = prev.ResultJSON
			}
			if rec.UpdatedAt.IsZero() {
				rec.UpdatedAt = prev.UpdatedAt
			}
		} else if rec.UpdatedAt.IsZero() {
			rec.UpdatedAt = rec.CreatedAt
		}
		byOpID[opID] = rec
		reqToOpID[reqID] = opID
	}

	if len(byOpID) == 0 {
		return nil, nil
	}
	out := make([]model.OperationRecord, 0, len(byOpID))
	for _, rec := range byOpID {
		out = append(out, rec)
	}
	slices.SortFunc(out, func(a, b model.OperationRecord) int {
		if c := a.CreatedAt.Compare(b.CreatedAt); c != 0 {
			return c
		}
		return cmp.Compare(a.OperationID, b.OperationID)
	})
	return out, nil
}

func activeSourceTargetKey(m *model.Migration) spanner.NullString {
	if m == nil || m.Status.IsTerminal() || len(m.Source.Shards) == 0 {
		return spanner.NullString{}
	}
	tgt := m.Target
	if strings.TrimSpace(tgt.ProjectID) == "" {
		tgt.ProjectID = m.Environment.ProjectID
	}
	return spanner.NullString{StringVal: model.ActiveSourceTargetKey(m.Source, tgt), Valid: true}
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
	if err == nil {
		return nil
	}
	var appErr *model.AppError
	if errors.As(err, &appErr) {
		return appErr
	}
	if spanner.ErrCode(err) == codes.AlreadyExists {
		return model.Conflict("ALREADY_EXISTS", "conflicting concurrent write", nil)
	}
	return err
}
