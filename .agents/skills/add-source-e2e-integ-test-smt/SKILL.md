---
name: add-source-e2e-integ-test-smt
description: Skill for independently generating Integration Tests and performing End-to-End QA validation for newly added Spanner Migration Tool database sources.
---
# Skill: SMT New Source Integration and E2E Testing

**Description:** This skill provides detailed instructions for an independent agent to construct integration tests and execute end-to-end full-stack QA validation for newly integrated database sources in the Spanner Migration Tool (SMT). Operating independently blocks confirmation bias from the original implementation agent.

## 1. Prerequisites

### 1.1 Required Input Files & Scope
**CRITICAL HALT RULE**: Before writing any tests, check if the user provided ALL of the following: a data-type mapping matrix file, a feature support matrix file, and a testing environment setup path (e.g., `testing_execution.env`). If the user did *not* provide these files and test credentials, you **must STOP execution immediately** and politely ask the user to provide them before proceeding. These files act as your Absolute Ground Truth for assertions.

From the Feature Mapping Matrix (or user input), confirm before designing tests:
- **Data-Migration Scope:** `Schema-Only` vs `Schema & Data` (skip data-row write assertions for schema-only sources, while still testing full Spanner DDL creation and reports in both dialects).
- **Sharding Support:** `Unsupported`, `Schema-Only`, or `Schema & Data`.
- **Supported Server Versions in CI:** Identify the oldest and newest engine versions targeted in CI so catalog-view compatibility is verified across versions.

### 1.2 Execution Configuration
If the user provided a `testing_execution.env` file in the workspace, it typically contains the following schema:
```env
REMOTE_WORKSPACE_PATH=
REMOTE_EXEC_TEMPLATE=
REMOTE_SYNC_TEMPLATE=
```
You MUST load these variables and route any physical server commands (compilation, backend boot-up, UI server) through the `REMOTE_EXEC_TEMPLATE`.

> [!TIP]
> **Non-Interactive CLI Execution:** When running `smt` CLI commands non-interactively (over SSH or task runners), redirect `</dev/null` (or wrap with `script -q /dev/null`) so SMT does not mistake a non-TTY stdin for a piped dump file.

---

## Phase 1: Database Integration Testing

### Step 1: Implement Permanent Backend Integration Tests (`testing/<database>/integration_test.go`)
Write a comprehensive suite of integration tests inside `testing/<database>/integration_test.go` (and seed SQL fixture under `test_data/`) achieving parity with existing database ITs in `testing/`:
1. **Dual-Dialect Real Spanner Execution (Mandatory):** Execute CLI `schema` (and `schema-and-data` when `Schema & Data` is in scope) against **real Cloud Spanner or Spanner Omni** in **both `google_standard_sql` AND `postgresql`** dialects. Never stop at `-dry-run` or `/convert/infoschema`—DDL issues (composite FK ordering, dialect identifier/string quoting in expressions, case-sensitive sequence defaults, case collisions, invalid identity column types) often surface only when Spanner executes `CreateDatabase`.
2. **Safe Cleanup Hygiene:** Always register `defer DropDatabase(...)` (ignoring `codes.NotFound`) **before** calling `common.RunCommand` so a failure after `CreateDatabase` does not leak test databases.
3. **Live Spanner Schema & Precision/Scale Assertions:** Query `GetDatabaseDdl` and `INFORMATION_SCHEMA.{TABLES,COLUMNS,INDEXES,INDEX_COLUMNS,TABLE_CONSTRAINTS}` on the created Spanner database to assert:
   - Every precision/scale tier and length rule from the Data-Type Matrix resolves to the exact expected Spanner type and bound (scaled numerics across `INT64` vs `NUMERIC` vs overflow tiers, bounded vs unbounded character/binary types, fixed-byte types, temporal types, and unsupported-type fallbacks).
   - Composite PKs, composite FKs (preserving column order), referential actions (`ON DELETE CASCADE`), `UNIQUE` constraints, `DESC` index keys, defaults, generated/computed columns, `CHECK` constraints, sequences, and identity columns are created accurately.
   - Internal/temp tables, hidden/system columns, hypothetical indexes, exact PK-backing duplicate indexes, and disabled/untrusted/unusable objects were **not** created.
4. **Report & Warning Assertions (Mandatory):** Inspect both `.report.txt` and `.structured_report.json`:
   - Zero unintended `Unexpected Conditions` (only intentionally skipped unsupported index/feature entries).
   - Every lossy/overflow/widening/timezone/collation/identity-option/disabled-object warning expected by the matrices fires.
   - **No spurious warnings** degrade clean tables (e.g., unbounded string types must not emit overflow warnings).
5. **Data Round-Trip Assertions (when `Schema & Data` is in scope):** Verify row counts and boundary/edge-case values from the Data-Type Matrix—including literal string `'NULL'`, numeric/float `0`, high-precision decimals/floats, large >4KB document/LOB payloads, fixed raw byte arrays, and tables containing generated columns.

### Step 2: Global Regression & Multi-Version Testing
1. **Backend Integration Regressions:** Run `go test -count=1 ./testing/...` (always `-count=1` to disable Go test caching) to guarantee pre-existing sources did not regress.
2. **Server-Version Compatibility Check:** If CI runs an older engine version than your dev database, verify schema extraction succeeds on that version too so version-dependent catalog views do not break CI.
3. **UI Unit & E2E Regressions:** Run Angular Vitest unit tests (`npm test`) and Cypress regression suites (`npm run cypress:run`) inside `ui/`.

---

## Phase 2: Exhaustive Adversarial E2E Validation

Automated ITs exercise only the CLI path, so you must also run adversarial full-stack scenarios across **both CLI and Web UI** in **both GoogleSQL and PostgreSQL dialects**.

### Step 3: Server and Environment Boot-up
1. **Backend**: Compile and boot the SMT web backend server (`go run main.go web` or built binary via `REMOTE_EXEC_TEMPLATE`).
2. **Frontend**: Build the Angular frontend (`npm run build` inside `ui/`).
3. **Execution Routing**: Route all compilation, DB seeding, and server commands through `REMOTE_EXEC_TEMPLATE` from `testing_execution.env`.

### Step 4: Adversarial Schema & Edge-Case Population Matrix
Connect directly to the target database and populate an adversarial test schema covering **every applicable category below** for the target engine:
1. **Credentials & Multi-Schema Edge Cases:**
   - Logins whose username and password contain special characters (`space`, `#`, `$`, `+`, `@`) tested on **both CLI and Web UI `/connect`**.
   - Explicit schema owner (when supported), multi-schema tables, table names containing `.`, and case-colliding column names (both source-quoted case clashes and post-sanitization case clashes).
2. **All Data Types & Precision/Scale Tiers:**
   - Every row, alias, boundary value, and precision/scale tier from the Data-Type Mapping Matrix: integer-fitting scaled numerics, within-GoogleSQL-`NUMERIC` scaled numerics, beyond-GoogleSQL-`NUMERIC` & unconstrained numerics, parameterized floats across 53-bit precision boundaries, bounded & unbounded character types (including multibyte UTF-8 at max length), bounded/fixed/unbounded binary & LOB types, timezone-naive & timezone-aware temporal types, intervals/durations, JSON/XML, and proprietary/unsupported types.
3. **Constraints & Indexes:**
   - Composite PKs and composite FKs whose child columns appear in a different order than the parent table, mixed-precision numeric FKs, `ON DELETE CASCADE` & unsupported referential actions, deferrable FKs, and disabled/untrusted FKs.
   - Single & composite `UNIQUE` constraints (both `NOT NULL` and nullable, plus numeric `UNIQUE` in PostgreSQL dialect), `DESC` composite indexes, wider PK-enforcing indexes, disabled/unusable/hypothetical indexes, non-B-tree/specialized indexes, expression/function-based indexes, and filtered/partial indexes (`IS NOT NULL`-only unique filter vs general predicate).
4. **Expressions, Identity, Sequences & Catalog Hygiene:**
   - Column `DEFAULT`s: literals, `DEFAULT NULL`, current-time functions, arithmetic/function expressions, boolean defaults, and sequence-backed defaults (including a **mixed-case sequence name** tested in PostgreSQL dialect).
   - Generated/virtual/computed columns, `CHECK` constraints with quoted identifiers, escaped quotes, compound `IS NOT NULL` predicates, and disabled `CHECK` constraints.
   - Identity columns with non-default start/increment options and non-integer identity columns (if the engine allows them), non-default non-binary column collations, hidden/system/unused columns, and engine-internal/temporary tables.
5. **Sharding Scenarios (if supported by the Feature Matrix):**
   - Run sharded CLI schema migration with a `config=` JSON file and verify `migration_shard_id` is added to migrated tables.
   - Verify sharded data migration either succeeds end-to-end (for `Schema & Data` sharding) **or** is cleanly rejected with an actionable error across CLI (`data`, `schema-and-data`) and Web API (`POST /Migrate`, `POST /SetShardsSourceDBDetailsForBulk`) for `Schema-Only` sharding.

### Step 5: End-to-End CLI + Web UI Execution
Execute and verify across **both GoogleSQL and PostgreSQL dialects**:
1. **CLI Execution:** Run `schema` (and `schema-and-data` if in scope) against Spanner/Omni and verify `GetDatabaseDdl`, `INFORMATION_SCHEMA`, `.report.txt`, and `.structured_report.json`.
2. **Web UI / API Verification:**
   - **If you possess UI rendering capabilities (browser tools):** Navigate to the Angular UI, complete Direct Connection (including special-character credentials and Sharded toggle if supported), inspect the Schema Conversion workspace, verify type override dropdowns populate for **every** source type (catching missing `TypeMap` entries), verify capability controls (identity/default/generated-column) render, verify session save/load preserves `IsSharded`, and trigger schema migration to Spanner.
   - **If you DO NOT possess UI rendering capabilities:** Programmatically simulate the exact Angular flow via `curl` against `/connect`, `/convert/infoschema`, `/typemaps` (verifying every source type in the test DB has an entry), `/GetConversionRate`, `/session/save` & `/session/load`, and `/Migrate`—asserting strict `200 OK` on valid requests and expected `400` on invalid sharded-data requests.

### Step 6: Real-World Industry Sample Schema Gate
Synthetic smoke tables often miss multi-table interactions, naming quirks, partitioning, masking, temporal tables, and comments. You **MUST** migrate at least **one realistic, multi-table industry/vendor sample schema** for the target database engine end-to-end into **both GoogleSQL and PostgreSQL** Spanner databases:
- Assert zero hard failures/panics and verify all expected tables, keys, constraints, and indexes are created in Spanner.
- Audit the conversion report to confirm every dropped or unsupported construct is either explicitly reported or documented in `docs/data-types/<database>.md`.

---

## Phase 3: Final Reporting

### Step 7: Compile and Report
1. **Compile & Verify**: Run `go build ./...`, `go vet ./...`, and `go test -count=1 ./testing/...`.
2. **Clean Up**: Drop all temporary Spanner databases and clean up temporary test schemas/users created during manual QA.
3. **Report**: Create a final markdown artifact (`[database]_testing_report.md`) detailing:
   - Status of new `testing/<database>/integration_test.go`, global `go test -count=1 ./testing/...`, Angular Vitest, and Cypress suites.
   - Dual-dialect (`GoogleSQL` + `PostgreSQL`) pass/fail matrix for the Adversarial Edge-Case Matrix, Sharding tests (if applicable), and Real-World Sample Schema Gate (including exact report ratings and warnings verified).
   - Server version(s) tested and whether Web UI validation used native browser rendering tools or programmatic `curl` API simulation.
