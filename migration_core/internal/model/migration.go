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
	"encoding/json"
	"time"
)

// MigrationStatus is the overall lifecycle status stored in Migrations.Status.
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

// JourneyType selects which migration stages participate in the lifecycle.
type JourneyType string

// Supported migration journeys.
const (
	JourneyOnlineWithFallback    JourneyType = "online_with_fallback"
	JourneyOffline               JourneyType = "offline"
	JourneyOnlineWithoutFallback JourneyType = "online_without_fallback"
	JourneyLiveOnly              JourneyType = "live_only"
)

// MigrationMode controls whether inter-stage ordering rules are enforced.
type MigrationMode string

// Supported migration modes.
const (
	ModeProduction MigrationMode = "production"
	ModeTest       MigrationMode = "test"
)

// Migration is the top-level domain entity persisted across Migrations and Operations.
type Migration struct {
	MigrationID      string
	CreatedAt        time.Time
	UpdatedAt        time.Time
	Status           MigrationStatus
	Journey          JourneyType
	Mode             MigrationMode
	ActiveOperation  *ActiveOperation
	Source           SourceConfig
	Target           TargetConfig
	Environment      Environment
	Issues           []Issue
	OperationHistory []OperationRecord
}

// ActiveOperation represents the in-flight operation lease stored on Migrations.
type ActiveOperation struct {
	OperationID  string
	Type         string
	Step         string
	StartedAt    time.Time
	StepDeadline time.Time
}

// Issue tracks an operational problem persisted in Migrations.IssuesJson.
type Issue struct {
	ID       string    `json:"id"`
	Severity string    `json:"severity"`
	Problem  string    `json:"problem"`
	Status   string    `json:"status"`
	RaisedAt time.Time `json:"raised_at"`
}

// OperationRecord is the durable audit and idempotency record stored in Operations.
type OperationRecord struct {
	OperationID string
	RequestID   string
	Type        string
	RequestHash string
	Status      string
	Summary     string
	ResultJSON  json.RawMessage
	CreatedAt   time.Time
	UpdatedAt   time.Time
}
