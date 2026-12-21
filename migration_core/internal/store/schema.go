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

// Package store implements Migration Core's 3-table Spanner schema and idempotent migrator.
package store

// Core Spanner table and fine-grained access control role identifiers.
const (
	MigrationsTable       = "Migrations"
	OperationsTable       = "Operations"
	PendingApprovalsTable = "PendingApprovals"
	ApproverDatabaseRole  = "approver_role"
)

const (
	migrationsByActiveSourceTargetIndex = "MigrationsByActiveSourceTarget"
	operationsByRequestIDIndex          = "OperationsByRequestId"
	operationsByOperationIDIndex        = "OperationsByOperationId"
	pendingApprovalsByTokenIndex        = "PendingApprovalsByToken"
	pendingApprovalsByRequestIndex      = "PendingApprovalsByRequest"

	migrationsDDL = `CREATE TABLE Migrations (
  MigrationId           STRING(128) NOT NULL,
  ActiveSourceTargetKey STRING(128),
  Status                STRING(64) NOT NULL,
  ConfigJson            JSON NOT NULL,
  StagesJson            JSON NOT NULL,
  PreconditionsJson     JSON NOT NULL,
  IssuesJson            JSON NOT NULL,
  ActiveOpId            STRING(128),
  ActiveOpType          STRING(64),
  ActiveOpStep          STRING(64),
  ActiveOpStartedAt     TIMESTAMP,
  ActiveOpDeadline      TIMESTAMP,
  Version               INT64 NOT NULL,
  CreatedAt             TIMESTAMP NOT NULL,
  UpdatedAt             TIMESTAMP NOT NULL
) PRIMARY KEY (MigrationId)`

	migrationsByActiveSourceTargetDDL = `CREATE UNIQUE NULL_FILTERED INDEX MigrationsByActiveSourceTarget
  ON Migrations(ActiveSourceTargetKey)`

	operationsDDL = `CREATE TABLE Operations (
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
  INTERLEAVE IN PARENT Migrations ON DELETE CASCADE`

	operationsByRequestIDDDL = `CREATE UNIQUE INDEX OperationsByRequestId
  ON Operations(MigrationId, RequestId)`

	operationsByOperationIDDDL = `CREATE UNIQUE INDEX OperationsByOperationId
  ON Operations(OperationId)`

	pendingApprovalsDDL = `CREATE TABLE PendingApprovals (
  MigrationId    STRING(128) NOT NULL,
  ApprovalId     STRING(64) NOT NULL,
  Token          STRING(64) NOT NULL,
  RequestId      STRING(128) NOT NULL,
  Action         STRING(64) NOT NULL,
  RequestHash    STRING(64) NOT NULL,
  Summary        STRING(MAX) NOT NULL,
  Status         STRING(16) NOT NULL,
  InitiatedBy    STRING(320),
  ApprovedBy     STRING(320),
  DecisionReason STRING(MAX),
  CreatedAt      TIMESTAMP NOT NULL,
  ExpiresAt      TIMESTAMP NOT NULL,
  DecidedAt      TIMESTAMP,
  ConsumedAt     TIMESTAMP
) PRIMARY KEY (MigrationId, ApprovalId),
  INTERLEAVE IN PARENT Migrations ON DELETE CASCADE`

	pendingApprovalsByTokenDDL = `CREATE UNIQUE INDEX PendingApprovalsByToken
  ON PendingApprovals(Token)`

	pendingApprovalsByRequestDDL = `CREATE INDEX PendingApprovalsByRequest
  ON PendingApprovals(MigrationId, RequestId, RequestHash)`

	approverRoleDDL      = `CREATE ROLE approver_role`
	approverRoleGrantDDL = `GRANT SELECT, UPDATE ON TABLE PendingApprovals TO ROLE approver_role`
)

type namedDDL struct {
	name  string
	table string
	ddl   string
}

var (
	schemaTables = []namedDDL{
		{name: MigrationsTable, ddl: migrationsDDL},
		{name: OperationsTable, ddl: operationsDDL},
		{name: PendingApprovalsTable, ddl: pendingApprovalsDDL},
	}

	schemaIndexes = []namedDDL{
		{name: migrationsByActiveSourceTargetIndex, table: MigrationsTable, ddl: migrationsByActiveSourceTargetDDL},
		{name: operationsByRequestIDIndex, table: OperationsTable, ddl: operationsByRequestIDDDL},
		{name: operationsByOperationIDIndex, table: OperationsTable, ddl: operationsByOperationIDDDL},
		{name: pendingApprovalsByTokenIndex, table: PendingApprovalsTable, ddl: pendingApprovalsByTokenDDL},
		{name: pendingApprovalsByRequestIndex, table: PendingApprovalsTable, ddl: pendingApprovalsByRequestDDL},
	}
)

// AllDDLStatements returns all Migration Core DDL statements in valid dependency order.
func AllDDLStatements() []string {
	stmts := make([]string, 0, len(schemaTables)+len(schemaIndexes)+2)
	for _, t := range schemaTables {
		stmts = append(stmts, t.ddl)
	}
	for _, idx := range schemaIndexes {
		stmts = append(stmts, idx.ddl)
	}
	return append(stmts, approverRoleDDL, approverRoleGrantDDL)
}
