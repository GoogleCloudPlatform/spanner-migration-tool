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

package model

import (
	"bytes"
	"encoding/json"
	"time"
)

// MigrationStatus is the overall lifecycle status of a migration.
type MigrationStatus string

// Supported migration lifecycle statuses.
const (
	StatusPlanning   MigrationStatus = "planning"
	StatusInProgress MigrationStatus = "in_progress"
	StatusCutOver    MigrationStatus = "cut_over"
	StatusCompleted  MigrationStatus = "completed"
	StatusAborted    MigrationStatus = "aborted"
)

// IsTerminal reports whether the migration has finished or been aborted.
func (s MigrationStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusAborted
}

// JourneyType selects which stages are included in a migration lifecycle.
type JourneyType string

// Supported migration journeys.
const (
	JourneyOnlineWithFallback    JourneyType = "online_with_fallback"
	JourneyOffline               JourneyType = "offline"
	JourneyOnlineWithoutFallback JourneyType = "online_without_fallback"
	JourneyLiveOnly              JourneyType = "live_only"
)

// Valid reports whether j is one of the supported journey types.
func (j JourneyType) Valid() bool {
	switch j {
	case JourneyOnlineWithFallback, JourneyOffline, JourneyOnlineWithoutFallback, JourneyLiveOnly:
		return true
	default:
		return false
	}
}

// EffectiveJourney returns j, defaulting empty values to online_with_fallback.
func EffectiveJourney(j JourneyType) JourneyType {
	if j == "" {
		return JourneyOnlineWithFallback
	}
	return j
}

// MigrationMode controls whether inter-stage ordering rules are enforced.
type MigrationMode string

// Supported migration modes.
const (
	ModeProduction MigrationMode = "production"
	ModeTest       MigrationMode = "test"
)

// Valid reports whether m is one of the supported migration modes.
func (m MigrationMode) Valid() bool {
	switch m {
	case ModeProduction, ModeTest:
		return true
	default:
		return false
	}
}

// EffectiveMode returns m, defaulting empty values to production.
func EffectiveMode(m MigrationMode) MigrationMode {
	if m == "" {
		return ModeProduction
	}
	return m
}

// Migration is the top-level domain entity persisted across Migrations and Operations.
type Migration struct {
	MigrationID           string                         `json:"migration_id"`
	EnvironmentName       string                         `json:"environment_name,omitempty"`
	CreatedAt             time.Time                      `json:"created_at"`
	UpdatedAt             time.Time                      `json:"updated_at"`
	Status                MigrationStatus                `json:"migration_status"`
	Journey               JourneyType                    `json:"journey,omitempty"`
	Mode                  MigrationMode                  `json:"mode,omitempty"`
	CutoverCompleted      bool                           `json:"cutover_completed"`
	PinnedTemplateVersion string                         `json:"pinned_template_version"`
	ActiveOperation       *ActiveOperation               `json:"active_operation,omitempty"`
	Source                SourceConfig                   `json:"source"`
	Target                TargetConfig                   `json:"target"`
	Environment           Environment                    `json:"environment"`
	ExecutionConfig       ExecutionConfig                `json:"execution_config"`
	Approvals             Approvals                      `json:"approvals"`
	Stages                StageRecords                   `json:"stages"`
	CreatedResources      CreatedResources               `json:"created_resources"`
	Preconditions         map[string][]PreconditionCheck `json:"preconditions,omitempty"`
	Issues                []Issue                        `json:"issues,omitempty"`
	OperationHistory      []OperationRecord              `json:"operation_history,omitempty"`
}

// ActiveOperation represents the in-flight operation lease stored on Migrations.
type ActiveOperation struct {
	OperationID  string    `json:"operation_id"`
	RequestID    string    `json:"request_id,omitempty"`
	Type         string    `json:"type"`
	Step         string    `json:"step,omitempty"`
	StartedAt    time.Time `json:"started_at"`
	StepDeadline time.Time `json:"step_deadline"`
}

// ActiveOpState stores deterministic handles for the currently leased operation inside StagesJson.
type ActiveOpState struct {
	StepStartedAt        time.Time `json:"step_started_at,omitzero"`
	ParamsJSON           string    `json:"params_json,omitempty"`
	ApprovalNote         string    `json:"approval_note,omitempty"`
	PlannedJobName       string    `json:"planned_job_name,omitempty"`
	DeploymentName       string    `json:"deployment_name,omitempty"`
	ApplyIssued          bool      `json:"apply_issued,omitempty"`
	PlumbingDeleteIssued bool      `json:"plumbing_delete_issued,omitempty"`
	DDLOpNames           []string  `json:"ddl_op_names,omitempty"`
	DDLSubmitted         bool      `json:"ddl_submitted,omitempty"`
}

// CreatedResources tracks declarative deployments and change streams owned by the migration.
type CreatedResources struct {
	InfraManagerDeployments []string `json:"infra_manager_deployments,omitempty"`
	SpannerChangeStreams    []string `json:"spanner_change_streams,omitempty"`
}

// Approval captures a single human sign-off event recorded on a migration.
type Approval struct {
	Approved   bool      `json:"approved"`
	At         time.Time `json:"at,omitzero"`
	ApprovedBy string    `json:"approved_by,omitempty"`
	ApprovalID string    `json:"approval_id,omitempty"`
}

// Approvals groups the four approval gates recorded on a migration.
type Approvals struct {
	PlanApproved         Approval `json:"plan_approved"`
	ValidationSignedOff  Approval `json:"validation_signed_off"`
	CutoverConfirmed     Approval `json:"cutover_confirmed"`
	FallbackWindowClosed Approval `json:"fallback_window_closed"`
}

// PreconditionCheck stores the outcome and remediation guidance of one readiness check.
type PreconditionCheck struct {
	Name        string    `json:"name"`
	Stage       string    `json:"stage"`
	Status      string    `json:"status"`
	Message     string    `json:"message"`
	Remediation string    `json:"remediation,omitempty"`
	CheckedAt   time.Time `json:"checked_at"`
}

// Issue represents an operational warning or error surfaced on a migration.
type Issue struct {
	ID       string    `json:"id"`
	Severity string    `json:"severity"`
	Problem  string    `json:"problem"`
	Status   string    `json:"status"`
	RaisedAt time.Time `json:"raised_at"`
}

// OperationRecord is one row in Operations backing idempotency and MCP Tasks.
type OperationRecord struct {
	OperationID string          `json:"operation_id"`
	RequestID   string          `json:"request_id"`
	Type        string          `json:"type"`
	RequestHash string          `json:"request_hash,omitempty"`
	Status      string          `json:"status"`
	Summary     string          `json:"summary"`
	ResultJSON  json.RawMessage `json:"result_json,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
}

// UpsertOperationRecord inserts or updates an OperationRecord keyed by OperationID.
func UpsertOperationRecord(history *[]OperationRecord, rec OperationRecord) {
	for i := range *history {
		if (*history)[i].OperationID == rec.OperationID {
			if (*history)[i].CreatedAt.IsZero() {
				(*history)[i].CreatedAt = rec.CreatedAt
			}
			if (*history)[i].RequestID == "" && rec.RequestID != "" {
				(*history)[i].RequestID = rec.RequestID
			}
			if (*history)[i].Type == "" && rec.Type != "" {
				(*history)[i].Type = rec.Type
			}
			if (*history)[i].RequestHash == "" && rec.RequestHash != "" {
				(*history)[i].RequestHash = rec.RequestHash
			}
			if len(rec.ResultJSON) > 0 {
				(*history)[i].ResultJSON = bytes.Clone(rec.ResultJSON)
			}
			(*history)[i].Status = rec.Status
			(*history)[i].Summary = rec.Summary
			if !rec.UpdatedAt.IsZero() {
				(*history)[i].UpdatedAt = rec.UpdatedAt
			}
			return
		}
	}
	if rec.UpdatedAt.IsZero() {
		rec.UpdatedAt = rec.CreatedAt
	}
	rec.ResultJSON = bytes.Clone(rec.ResultJSON)
	*history = append(*history, rec)
}

// FindOperationRecord returns a copy of the OperationRecord matching opID.
func FindOperationRecord(history []OperationRecord, opID string) (*OperationRecord, bool) {
	if opID == "" {
		return nil, false
	}
	for i := range history {
		if history[i].OperationID == opID {
			cp := history[i]
			cp.ResultJSON = bytes.Clone(cp.ResultJSON)
			return &cp, true
		}
	}
	return nil, false
}

// FindOperationByRequestID returns a copy of the OperationRecord matching reqID.
func FindOperationByRequestID(history []OperationRecord, reqID string) (*OperationRecord, bool) {
	if reqID == "" {
		return nil, false
	}
	for i := range history {
		if history[i].RequestID == reqID {
			cp := history[i]
			cp.ResultJSON = bytes.Clone(cp.ResultJSON)
			return &cp, true
		}
	}
	return nil, false
}
