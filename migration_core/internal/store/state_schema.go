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

// stateSchema lists the tables and indexes of Migration Core's state database in the order
// they must be created. IF NOT EXISTS lets two Core instances start at the same time.
var stateSchema = []struct{ name, ddl string }{
	// SourceTargetHash is NULL once a migration finishes, so the same source and target can be used again.
	// Version counts updates to the row; it is not a product version.
	{"Migrations", `CREATE TABLE IF NOT EXISTS Migrations (
  MigrationId              STRING(128) NOT NULL,
  SourceTargetHash         STRING(128),
  Status                   STRING(64) NOT NULL,
  ConfigJson               JSON NOT NULL,
  StagesJson               JSON NOT NULL,
  PreconditionsJson        JSON NOT NULL,
  IssuesJson               JSON NOT NULL,
  ActiveOperationId        STRING(128),
  ActiveOperationType      STRING(64),
  ActiveOperationStep      STRING(64),
  ActiveOperationStartedAt TIMESTAMP,
  ActiveOperationDeadline  TIMESTAMP,
  Version                  INT64 NOT NULL,
  CreatedAt                TIMESTAMP NOT NULL,
  UpdatedAt                TIMESTAMP NOT NULL
) PRIMARY KEY (MigrationId)`},
	{"Operations", `CREATE TABLE IF NOT EXISTS Operations (
  MigrationId STRING(128) NOT NULL,
  OperationId STRING(128) NOT NULL,
  RequestId   STRING(128) NOT NULL,
  Type        STRING(64) NOT NULL,
  RequestHash STRING(64) NOT NULL,
  Status      STRING(32) NOT NULL,
  Summary     STRING(MAX) NOT NULL,
  ResultJson  JSON,
  CreatedAt   TIMESTAMP NOT NULL,
  UpdatedAt   TIMESTAMP NOT NULL
) PRIMARY KEY (MigrationId, OperationId),
  INTERLEAVE IN PARENT Migrations ON DELETE CASCADE`},
	{"Approvals", `CREATE TABLE IF NOT EXISTS Approvals (
  MigrationId    STRING(128) NOT NULL,
  ApprovalId     STRING(64) NOT NULL,
  LinkToken      STRING(64) NOT NULL,
  RequestId      STRING(128) NOT NULL,
  Action         STRING(64) NOT NULL,
  RequestHash    STRING(64) NOT NULL,
  Summary        STRING(MAX) NOT NULL,
  Status         STRING(16) NOT NULL,
  InitiatedBy    STRING(320),
  DecidedBy      STRING(320),
  DecisionReason STRING(MAX),
  CreatedAt      TIMESTAMP NOT NULL,
  ExpiresAt      TIMESTAMP NOT NULL,
  DecidedAt      TIMESTAMP,
  ConsumedAt     TIMESTAMP
) PRIMARY KEY (MigrationId, ApprovalId),
  INTERLEAVE IN PARENT Migrations ON DELETE CASCADE`},
	{"OneActiveMigrationPerSourceTarget", `CREATE UNIQUE NULL_FILTERED INDEX IF NOT EXISTS OneActiveMigrationPerSourceTarget
  ON Migrations(SourceTargetHash)`},
	{"OperationsByRequestId", `CREATE UNIQUE INDEX IF NOT EXISTS OperationsByRequestId
  ON Operations(MigrationId, RequestId)`},
	{"OperationsByOperationId", `CREATE UNIQUE INDEX IF NOT EXISTS OperationsByOperationId
  ON Operations(OperationId)`},
	{"ApprovalsByLinkToken", `CREATE UNIQUE INDEX IF NOT EXISTS ApprovalsByLinkToken
  ON Approvals(LinkToken)`},
	{"ApprovalsByRequest", `CREATE INDEX IF NOT EXISTS ApprovalsByRequest
  ON Approvals(MigrationId, RequestId, RequestHash)`},
}
