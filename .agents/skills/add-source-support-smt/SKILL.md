---
name: add-source-support-smt
description: This skill provides comprehensive architectural instructions for agents to safely implement entirely new database source engines into the Spanner Migration Tool (SMT). It depends on user-provided data-type and feature mapping matrices for adding source support on SMT.
---
# Skill: Add New Database Source to Spanner Migration Tool (SMT)

**Description:** This skill provides comprehensive, step-by-step instructions for an agent or LLM to implement end-to-end support for a new database engine in the Spanner Migration Tool.

## Overview
Adding a new database requires two main phases (SMT focuses strictly on **schema migration**; data migration is out of scope in SMT and handled by separate data migration pipelines):
1. **Backend Engine**: Implementing schema extraction, expression normalization, data-type translation, and schema warnings to Cloud Spanner.
2. **End-to-End Integration**: Wiring the new engine into SMT's connection profiles, API routes, telemetry, protobuf state, Angular UI, sharded schema migration (when marked `Supported` in the user's Feature Mapping Matrix), and documentation.

> [!TIP]
> **Incremental Validation (Fail Fast)**: Always run `go build ./...` and `go test -count=1 ./...` incrementally after implementing new components, rather than waiting for Phase 3. Always pass `-count=1` to avoid stale cached test results, and catch test panics (like forgetting `flag.Parse()` before `testing.Short()`) early.

---

## 1. Prerequisites

### 1.1 Required Input Files & Scope
**CRITICAL HALT RULE**: Before writing any code, check if the user provided ALL of the following: a data-type mapping matrix file, a feature support matrix file, and a testing environment setup path (e.g., `testing_execution.env`). If the user did *not* provide these files and test credentials, you **must STOP execution immediately** and politely ask the user to provide them before proceeding. If the user does not have the mapping files, advise them to formally execute the [source-baseline-matrix-research-skill](.agents/skills/source_research_helper/SKILL.md) to generate baseline mapping files, upon which the user can perform their own research to update and achieve the final mapping files. Do not proceed blind; physical End-to-End validation is strictly required. Do not create your own files as the user's provided files are your Absolute Ground Truth.

**Analyze input files & confirm scope**:
1. Read the Data-Type Mapping Matrix (including all **precision/scale-tiered rows** and factual semantic/range-loss notes across GoogleSQL and PostgreSQL dialects) and the Feature Mapping Matrix.
2. Confirm scope directly from the user-provided Feature Mapping Matrix (ask the user if either row is omitted):
   - **Sharding Support:** Read the `Sharded Migration Support` row (`Supported` vs `Unsupported` for sharded **schema** migration; default to `Unsupported` unless explicitly marked supported).
   - **Supported Source Versions:** Read the `Supported Source Versions` row (oldest through newest) so system-catalog queries work across every target version.
   - *(Data migration is out of scope in SMT and is handled by separate data migration pipelines.)*

**Sample Structures and Header Validation**: You **MUST** strictly validate that the column headers in the user's provided matrices identically match the structural header layouts found in the official SMT samples. If the user's matrices are missing required columns (e.g., missing specific PostgreSQL edge-case columns), halt and require the user to fix their inputs using these templates:
* **Data-Type Mapping Matrix Sample**: `.agents/skills/source_research_helper/sampleOutput/mysql_datatype_mapping_matrix.csv`
* **Feature Mapping Matrix Sample**: `.agents/skills/source_research_helper/sampleOutput/mysql_feature_mapping_matrix.csv`

### 1.2 Execution Configuration
Look for a `testing_execution.env` file in the workspace root with the following schema:
```env
REMOTE_WORKSPACE_PATH=
REMOTE_EXEC_TEMPLATE=
REMOTE_SYNC_TEMPLATE=
```
Load these variables and route physical server commands (compilation, backend boot-up, UI server) through `REMOTE_EXEC_TEMPLATE` by replacing `<COMMAND>` with your desired command.

---

## Phase 1: Backend Extraction Engine

> [!IMPORTANT]
> **Study Existing SMT Interfaces & Implementations**: Inspect `sources/common/infoschema.go` and existing engines under `sources/` (using `sources/mysql/` as the primary baseline and studying both `StandardInfoSchema` + `DisabledObjectsProvider` and `BatchedInfoSchema` implementations in `sources/`) to satisfy SMT's current Go structs, optional interfaces, and API contracts.

### Step 1: Implement the Core Schema Reader (`sources/<database>/infoschema.go`)
Create `sources/<database>/` and implement either `common.StandardInfoSchema` (per-table queries running in parallel workers, `DefaultWorkers = 20`; never mutate shared maps unsafely—use `conv.Unexpected` which is lock-safe, and implement `common.DisabledObjectsProvider` to return disabled objects) or `common.BatchedInfoSchema` (bulk queries returning `DisabledForeignKeys` / `DisabledCheckConstraints` / `DisabledIndexes` directly). Implement optional `PartitionInfoSchema`, `TableInheritanceProvider`, or `NonPublicTableProvider` if applicable.

1. **Target Matrix Categories**: Extract features from `Storage` (Tables, Columns, Defaults, Generated/Computed Columns, Collations), `Constraints` (Primary Keys, Foreign Keys, Check Constraints, Unique Constraints), `Indexes` (Secondary & Unique Indexes), and `Identity` (Sequences, Identity Options). **CRITICAL RULE**: Exclude any feature explicitly marked `Unsupported` in the Feature Mapping Matrix (or skip and report via the appropriate disabled/unexpected hook).
2. **System-Catalog Hygiene & Server-Version Compatibility**:
   - Explicitly exclude all engine-internal, backing, staging, metadata, or temporary tables that are not user base tables, and document each SQL filter.
   - Exclude hidden, system-generated, or unused columns while preserving intentional user columns.
   - If system-catalog columns vary across supported server versions, probe catalog availability at runtime and fall back cleanly rather than assuming the newest version.
   - Exclude a primary key's backing index **only** when its column count and ordinal column order match the primary key exactly; preserve wider indexes that happen to enforce the primary key.
   - Exclude hypothetical indexes, and skip an **entire** index if any of its key columns is absent from the migrated table's column map (never emit a key with an empty `ColId`).
   - Keep `GetTableName` safe against multi-schema collisions and table names containing special characters such as `.` (do not blindly concatenate `schema + "." + table` in a way that breaks FK lookup or leaks schema prefixes).
3. **Constraints & Indexes Completeness**:
   - **Composite ordering (mandatory):** Always join referencing and referenced composite FK columns on **ordinal position** and `ORDER BY` constraint/index name + ordinal position (omitting the position join creates cross-paired columns rejected by Spanner).
   - Extract both single-column and composite `UNIQUE` constraints as `schema.Index{Unique: true}`, preserving `Desc` key direction and `StoredColumnIds` (included columns).
   - Extract FK `OnDelete`, `OnUpdate`, and `IsDeferrable`.
   - **Never** migrate disabled, untrusted, or unusable FKs, CHECK constraints, or indexes as active/enforced objects; skip them and record their names in `DisabledForeignKeys`, `DisabledCheckConstraints`, and `DisabledIndexes`.
   - Inspect index types explicitly: skip unsupported non-B-tree/specialized index types and expression/function-based indexes cleanly via `conv.Unexpected` (carefully distinguishing plain `DESC` columns or indexed virtual columns from true expression indexes; never emit an index with empty `Keys`).
   - Report lost predicates of filtered/partial indexes via `conv.Unexpected`, **except** in PostgreSQL dialect do not report a lost filter when a `UNIQUE` index is filtered solely by `IS NOT NULL` on all of its key columns (Spanner PostgreSQL enforces that natively).
   - If the engine stores `NOT NULL` constraints in the same catalog as `CHECK` constraints, filter them out **only** by matching the exact single-column `IS NOT NULL` form combined with column non-nullability—never via a naive substring match. Preserve source `CHECK` constraint names so renames are reported.
4. **Expressions, Sequences, Identity Options & Collations**:
   - Populate `schema.Column.DefaultValue`, `GeneratedColumn`, `IdentitySeed`/`IdentityIncrement` (or `IdentityNextValue`), non-default non-binary `Collation`, and `conv.SrcSequences` (including sequence-backed column defaults).
   - Normalize `DEFAULT`, `GENERATED`, and `CHECK` expressions per target Spanner dialect before `DDLVerifier`/`ExpressionVerificationAccessor`:
     - **Critical GoogleSQL quoting rule:** GoogleSQL parses double-quoted `"col"` as a **string literal**, not an identifier (which can fool `DDLVerifier` as a constant truthy expression and then fail Spanner `CreateDatabase`). Translate/strip source identifier delimiters appropriately for GoogleSQL while preserving quoted identifiers in PostgreSQL, without corrupting text inside string literals.
     - Normalize string-literal escaping (GoogleSQL backslash escaping vs PostgreSQL doubled single-quote escaping), avoid redundant outer parentheses, treat `DEFAULT NULL` as no default, translate current-time functions (with parens in GoogleSQL, without parens in PostgreSQL) and boolean defaults (`FALSE`/`TRUE` for PostgreSQL `BOOL`), handle date-to-timestamp default casts, and quote case-sensitive sequence names inside PostgreSQL `NEXTVAL` calls (e.g., `NEXTVAL('"MixedCase"')`).
   - Do not wrap valid SQL arithmetic/function default expressions in quotes; let `DDLVerifier` drop unsupported expressions with the standard warning.
5. **Interface Compliance Stubs (`GetRowCount`, `GetRowsFromTable`, `ProcessData`)**: Data migration is out of scope in SMT (handled by separate data migration pipelines), so implement only the minimal stubs required to satisfy the `common.InfoSchema` interface without building full data-conversion pipelines.

### Step 2: Implement the Assessment Engine Reader (`assessment/sources/<database>/infoschema.go`)
Implement `assessment/sources/common.go` (`InfoSchema`) to extract `Views`, `Stored Procedures`, `Functions`, and `Triggers` into SMT's assessment structs. Verify `assessment/collectors/infoschema_collector.go` passes the right target schema/owner identifier (not a connection service/database alias when the two differ).

### Step 3: Implement the Translator (`sources/<database>/toddl.go`)
Implement `common.ToDdl` (`ToSpannerType` and `GetColumnAutoGen`), adhering strictly to your Data-Type Mapping Matrix:
1. **Dual-Dialect Generation**: Explicitly handle both GoogleSQL and PostgreSQL dialect rules (and call `common.ToPGDialectType` where applicable).
2. **Preserve Modifiers (`srcType.Mods`) & Length Semantics**: Strip inline precision suffixes cleanly without losing modifiers, and **always pass `srcType.Mods`** into `toSpannerTypeInternal`. Use character lengths for string types, byte lengths for binary types, map unbounded/max sentinel values cleanly to `ddl.MaxLength` (never emit spurious overflow warnings or hard caps for unbounded strings), preserve fixed-byte lengths, and avoid double-appending modifiers to type names that already embed them.
3. **Precision & Scale-Tiered Mapping (Especially Numeric Types)**: When the Data-Type Mapping Matrix defines distinct rows for different precision/scale ranges (e.g., scaled decimals fitting `INT64` vs fitting GoogleSQL `NUMERIC(29,9)` vs exceeding GoogleSQL `NUMERIC`, or parameterized floats exceeding 53-bit precision), implement a dedicated precision/scale classifier matching every tier in the matrix verbatim. Keep fixed-scale currency types and zero-scale integer catalog aliases cleanly separated rather than collapsing all variants into a single default.
4. **Symmetric, Dialect-Aware `internal.SchemaIssue` Warnings**: Translate the matrix's factual loss/range notes into exact `internal.SchemaIssue` constants and apply overflow/loss warnings **symmetrically to both default and alternative `spType` targets**:
   - Exceeds GoogleSQL `NUMERIC(29,9)` or unconstrained numeric → `internal.Numeric` (**GoogleSQL only**; PostgreSQL `NUMERIC` is arbitrary precision). Parameterized float exceeding 53-bit precision → `internal.Numeric` (both dialects).
   - Max size can exceed Spanner's 10MB cell limit (large LOB/text/document types) or narrowing coercion (`spType == ddl.Int64` on wider numerics, unsigned 64-bit ints) → `internal.PossibleOverflow` (both dialects, including alternative `spType` branches).
   - Narrower integers → `INT64`, intervals/durations, or widening coercions → `internal.Widened`.
   - Timezone-naive date/time mapped to `TIMESTAMP`/`TIMESTAMPTZ` → `internal.Datetime`.
   - Timezone-aware timestamp whose stored UTC offset/region is dropped → `internal.TimestampOffsetDropped`.
   - Proprietary/unmigratable type falling back to `ddl.String` (`ddl.MaxLength`) → `internal.NoGoodType` (never crash).
5. **Alternative Types (`spType`)**: Implement nested `switch spType` statements for every type so UI type overrides work accurately; never ignore `spType`.
6. **Auto-Generation (`GetColumnAutoGen`)**: Match `autoGenCol.GenerationType` against **`constants.*`** (`constants.IDENTITY`, `constants.AUTO_INCREMENT`, `constants.SEQUENCE`)—never raw string literals. Return `&ddl.AutoGenCol{}, fmt.Errorf(...)` for unsupported auto-generation (never silent `nil, nil`), and register sequence-backed columns in `conv.SpSequences[id].ColumnsUsingSeq`.
7. **Rely on Shared Conversion Pipeline**: Do **not** duplicate behavior already handled centrally in `sources/common/toddl.go` (3-pass cross-table FK type reconciliation, PostgreSQL `NUMERIC` PK/`UNIQUE` → `VARCHAR`, skipped PG `NUMERIC` secondary indexes, non-`INT64` identity PK replacement, reserved `PRIMARY_KEY` index renaming, `NameCollision` vs `IllegalName`, `PGBytesLengthNotSupported`, `CollationNotMigrated`, and `IdentityOptionsNotMigrated`).

### Step 4: Document Unsupported Features
Open `internal/mapping.go`. If your source cannot extract FK `ON DELETE` or `ON UPDATE` actions, document it in the comments and unsupported-source handling; otherwise extract them in Step 1.

---

## Phase 2: End-to-End Integration (The "Glue Code")

### Step 5: Protobufs and Constants
1. **Constants**: Add the driver constant in `common/constants/constants.go`.
2. **Protobufs**: Add a new enum ID to `MigrationData_Source` in `proto/migration_data.proto`. **CRITICAL RULE**: Do NOT manually edit the generated `proto/migration/migration_data.pb.go` file; if you cannot run `protoc`, route telemetry to `MigrationData_SOURCE_UNSPECIFIED`.

### Step 6: Connection Profiles & Safe DSNs (`profiles/` module)
1. **Profile Struct & Parser (`profiles/source_profile.go`)**: Add the connection struct (including optional `Schema` if login user can differ from target schema owner) and `NewSourceProfileConnection...` parser. Check `value != ""` in addition to key existence. Only fall back to environment-variable credentials when the explicit password parameter is empty (`if pwd == ""`). **Security rule:** Redact raw values and credentials from all parse and connection error messages.
2. **One Shared `net/url` DSN Builder (`profiles/common.go`)**: Export `profiles.Get<DB>ConnectionStr(...)` using Go's `net/url` (`&url.URL{User: url.UserPassword(user, pwd), Host: net.JoinHostPort(host, port), ...}`)—**never** raw `fmt.Sprintf` on credentials and **never** `url.QueryEscape` on userinfo (which corrupts spaces into `+`). Wire it into `GetConnectionStr` and reuse the **same** helper from `webv2/web.go`.
3. **Profile & DSN Tests**: Add unit tests in `profiles/source_profile_test.go` and `profiles/common_test.go` covering special characters (`space`, `+`, `#`, `$`, `@`, `:`, `/`, `?`, `%`, `&`, `=`), env-var fallback precedence, and credential redaction.

### Step 7: Core Web APIs, Conversion & Telemetry
1. **Telemetry (`common/metrics/metrics.go`)**: Add your database to `getMigrationDataSourceDetails`.
2. **Driver Registration (`conversion/get_info.go`)**: Import the Go driver and add a `case` to `GetInfoSchema`.
3. **Conversion Engine (`conversion/conversion.go`, `conversion/conversion_helper.go`)**: Wire `SchemaConv`, `ConnectionConfig` (explicit empty-string bypass for non-SQL HTTP sources), and `getDbNameFromSQLConnectionStr` (decoding credentials/names via `url.Parse`). Update `conversion/conversion_test.go` and `conversion/conversion_helper_test.go`.
4. **Web Routing (`webv2/web.go`, `webv2/web_test.go`)**: Route `createDatabaseConnectionString` through `profiles.Get<DB>ConnectionStr(...)` and add unit tests.
5. **Schema API & Strict `TypeMap` Parity (`webv2/api/schema.go`, `webv2/utilities/get_type.go`)**: Populate `<database>TypeMap` and `<database>DefaultTypeMap` in `initializeTypeMap()`. **CRITICAL**: Every distinct `srcType.Name` emitted by `infoschema.go` (including synthetic normalized aliases) MUST exist in `<database>TypeMap` and `<database>DefaultTypeMap`, and every listed alternative must have a matching `spType` branch in `toddl.go`.
6. **Web Helpers (`webv2/helpers/helpers.go`, `helpers_test.go`)**: Add your database to `GetSourceDatabaseFromDriver`.

### Step 8: Frontend UI (Angular)
1. **`ui/src/app/app.constants.ts`**: Add your database to `SourceDbNames` and to **every applicable capability list**: `defaultAndSequenceSupportedDbs`, `generatedColSupportedDbs`, `identitySupportedDbs`, and `autoGenSupportedDbs`.
2. **`ui/src/app/utils/utils.ts`**: Update `extractSourceDbName`.
3. **`ui/src/app/components/load-session/load-session.component.ts`** & **`direct-connection/direct-connection.component.ts`**: Add to dropdowns and direct-connection form arrays. **Security rule:** Never persist database passwords in `localStorage`.
4. **`ui/src/app/components/prepare-migration/prepare-migration.component.ts`**: Update `ngOnInit` conditions for `res.DatabaseType`, restricting the new source to `Schema` migration mode (data migration is out of scope in SMT).
5. **`ui/src/app/components/home/home.component.html`**, **`object-detail/object-detail.component.ts`**, and **`add-new-column/add-new-column.component.ts`**: Update landing copy, conditional rendering, and auto-gen lists.
6. **Frontend Unit & E2E Tests**: Update `.spec.ts` files (Angular Vitest runner `@angular/build:unit-test`) and Cypress E2E tests (`ui/cypress/e2e/spec.cy.ts`).

### Step 9: Sharded Schema Migration Support (Conditional — Defined by Feature Matrix)
Only implement this step if the user's Feature Mapping Matrix explicitly marks **`Sharded Migration Support`** as **`Supported`** (otherwise leave sharding disabled for the new driver):
1. **Profile & Shard Discovery**: Add the driver to `NewSourceProfileConfig` and `ToLegacyDriver` (`profiles/source_profile.go`), include any source-specific connection fields (e.g., optional `Schema`) in `DirectConnectionConfig`, and add the driver's dispatch `case` in `getInfoSchemaForShard` (`conversion/get_info.go`).
2. **Sharded Data Guards**: Because data migration is out of scope in SMT, ensure sharded data migration remains explicitly rejected with a clear error pointing users to Schema mode across `cmd/data.go`, `cmd/schema_and_data.go`, `conversion/data_from_database.go` (`dataFromDatabaseForBulkMigration`), `webv2/web.go` (`POST /Migrate` and `POST /SetShardsSourceDBDetailsForBulk`), and `ui/src/app/components/prepare-migration/prepare-migration.component.ts`.
3. **Web Session, UI & Docs**: Allow `IsSharded` in `/connect` (`webv2/web.go`), preserve the connection database/service name (`SourceDBConnDetails.Database`) vs schema owner when building direct-connect and sharded source profiles (`getSourceProfileStringForShardedMigrations`), propagate `IsSharded` on session load/resume (`webv2/session/`), show the Sharded Migration selector in `direct-connection.component.{html,ts}` (resetting `isSharded` on engine switch/refresh), update `docs/ui/connect-source.md` & `docs/ui/schema-conv/sharded-migration.md`, and add Go + Angular sharding unit tests.

### Step 10: Dynamic Future-Proof Search (Hybrid Approach)
Run workspace-wide searches for existing driver constants (e.g., `constants.MYSQL` in Go, `SourceDbNames.MySQL` in Angular) and implement any newly introduced switches, registries, or UI hooks not explicitly listed above.

---

## Phase 3: Unit Testing

### Step 11: Write Permanent Backend Unit Tests (UTs)
Stop writing tautological tests that mirror broken code. Verify all behavior dynamically against the matrices and run `go test -count=1 ./...`:
1. **Credentials & Profiles (`profiles/*_test.go`, `conversion/conversion_helper_test.go`)**: Special-character credential round-trips through `Get<DB>ConnectionStr` → `url.Parse` → `getDbNameFromSQLConnectionStr`, env-var fallback precedence, and credential redaction in errors.
2. **Dual-Dialect Precision/Scale & Warnings (`sources/<database>/toddl_test.go`)**: Every row and precision/scale tier in both GoogleSQL and PostgreSQL dialects, asserting exact `ddl.Type` (with `Len`) and exact `[]internal.SchemaIssue` slices across default, PK, and every alternative `spType` (including no spurious warnings on unbounded types and GoogleSQL-only gating for `internal.Numeric`).
3. **Catalog, Constraints, Indexes, Expressions & Metadata (`sources/<database>/infoschema_test.go`)**: Composite FK/index ordinal ordering, `DESC`, `UNIQUE` constraints, PK-backing index dedup vs wider PK-enforcing index, internal/temp table & hidden/unused column exclusion (plus version-fallback queries), disabled/untrusted/unusable objects, specialized/expression/filtered indexes (including PG `IS NOT NULL` unique exception), dialect-aware `DEFAULT`/`GENERATED`/`CHECK` expression normalization, `IdentitySeed`/`IdentityIncrement`, and non-binary `Collation`.
4. **AutoGen & Web `TypeMap` Parity (`sources/<database>/toddl_test.go`, `webv2/utilities/get_type_test.go`, `webv2/api/schema_test.go`)**: `GetColumnAutoGen` (valid identity, sequence `ColumnsUsingSeq`, unknown/error) and assertion that every `srcType.Name` emitted by `infoschema.go` resolves in `<db>TypeMap` / `GetType`.
5. **Sharding UTs (when sharding is enabled)**: `profiles/source_profile_test.go`, `conversion/get_info_test.go`, `webv2/web_test.go`, and Angular specs (`direct-connection.component.spec.ts`, `prepare-migration.component.spec.ts`).
6. **Integration Tests & E2E**: You must **NOT** implement Integration Tests (ITs) or execute live E2E validation yourself. Hand off ITs and E2E QA to an independent agent executing `add-source-e2e-integ-test-smt`.

---

## Phase 4: Finalization, Documentation, and Handoff

### Step 12: Compile, Document, and Handoff
1. **Compile & Vet**: Run `go build ./...`, `go vet ./...`, and `go test -count=1 ./...`.
2. **Data-Types Documentation**: Create `docs/data-types/<database>.md` (following existing files in `docs/data-types/` as template) documenting dual-dialect type mappings (including precision/scale tiers), warnings, keys/constraints/indexes/defaults/identity/computed-column behavior, and known limitations, and list the source in `docs/data-types/schema.md`.
3. **Report**: Create `[database]_implementation_report.md` with clickable file links, the implemented Type Mapping Matrix (Source Type & Precision/Scale Tier -> GoogleSQL / PostgreSQL Spanner Type -> Warnings), Supported Source Versions, and Sharding scope (`Supported` / `Unsupported`).
4. **Independent Testing Handoff**: Explicitly instruct the user to run a new agent with `add-source-e2e-integ-test-smt` to build Integration Tests and perform live QA E2E validation.
