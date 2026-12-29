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

import "time"

// MigrationStatus is how far a migration has got overall.
type MigrationStatus string

// Migration statuses.
const (
	StatusPlanning   MigrationStatus = "planning"    // The plan is not final yet.
	StatusInProgress MigrationStatus = "in_progress" // The plan is final and the migration is under way.
	StatusCutOver    MigrationStatus = "cut_over"    // Core has recorded cutover; cleanup is still pending.
	StatusCompleted  MigrationStatus = "completed"   // Finished and cleaned up.
	StatusAborted    MigrationStatus = "aborted"     // Stopped and cleaned up before it finished.
)

// IsTerminal reports whether the migration is over: completed or aborted.
func (s MigrationStatus) IsTerminal() bool {
	return s == StatusCompleted || s == StatusAborted
}

// MigrationStrategy is the kind of migration the user chose. It decides which stages run.
type MigrationStrategy string

// Migration strategies.
const (
	// StrategyOnlineWithFallback copies existing data, replicates ongoing changes, and replicates
	// Spanner changes back to the source so the user can return to it.
	StrategyOnlineWithFallback MigrationStrategy = "online_with_fallback"
	// StrategyOffline only copies existing data, without replicating changes.
	StrategyOffline MigrationStrategy = "offline"
	// StrategyOnlineWithoutFallback copies existing data and replicates ongoing changes, but
	// replicates nothing back to the source.
	StrategyOnlineWithoutFallback MigrationStrategy = "online_without_fallback"
	// StrategyOnlineWithoutBulkCopy loads existing rows through change capture instead of a bulk
	// copy, and has no fallback.
	StrategyOnlineWithoutBulkCopy MigrationStrategy = "online_without_bulk_copy"
)

// MigrationMode says whether the stages must run in order.
type MigrationMode string

// Migration modes.
const (
	ModeProduction MigrationMode = "production" // Stages must run in order.
	ModeTest       MigrationMode = "test"       // Stages can run out of order, to try one on its own.
)

// Migration holds the configuration and current state of one migration. It is stored in the
// Migrations table.
type Migration struct {
	MigrationID     string
	CreatedAt       time.Time
	UpdatedAt       time.Time
	Status          MigrationStatus
	Strategy        MigrationStrategy
	Mode            MigrationMode
	ActiveOperation *ActiveOperation // Nil when no operation is running.
	Source          SourceConfig
	Target          TargetConfig
	Environment     Environment
	Issues          []Issue
}

// Environment is the Google Cloud project the migration runs in, which also holds the target database.
type Environment struct {
	ProjectID string `json:"project_id"`
}

// ActiveOperation is the operation currently running on a migration, such as start_bulk. A
// migration runs one operation at a time.
type ActiveOperation struct {
	OperationID string
	Type        string
	Step        string
	StartedAt   time.Time
	Deadline    time.Time // After this time, the operation counts as failed.
}

// Issue is a problem found while running a migration.
type Issue struct {
	ID       string    `json:"id"`
	Severity string    `json:"severity"`
	Problem  string    `json:"problem"`
	Status   string    `json:"status"`
	RaisedAt time.Time `json:"raised_at"`
}
