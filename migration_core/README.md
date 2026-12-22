# Migration Core

Migration Core is the control plane for live data migrations to Cloud Spanner. It lives in an isolated Go 1.27 module (`github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core`) under `migration_core/` so its toolchain, dependencies, and CI stay independent from the root `spanner-migration-tool` CLI.

`migration-core` is a standalone Go binary that will be packaged as a Docker image (in a later PR) to run on Cloud Run; `make build` compiles the local binary for development and testing.

## Modes & Configuration

- `--migrate-schema`: idempotently creates the 3 Spanner state tables (`Migrations`, `Operations`, `PendingApprovals`), indexes, and `approver_role` grants, then exits.
- `--mode=core` (default): connects to the Spanner metadata database with the service account's own permissions and serves `GET /api/v1/health` on `PORT` (default `8080`). Validates and logs `CORE_APPROVAL_MODE` (`oob` default, or `boolean`).
- `--mode=approver`: connects to the Spanner metadata database using `CORE_SPANNER_DATABASE_ROLE` (default `approver_role`) and serves the same health endpoint.

Both modes check that their required tables are visible before listening, and exit with an error if not.

Required environment variables: `CORE_PROJECT_ID` (falls back to `GOOGLE_CLOUD_PROJECT`), `CORE_SPANNER_INSTANCE`, and `CORE_SPANNER_DATABASE`.

## Development

```bash
cd migration_core
make lint
make test
make cover
SPANNER_EMULATOR_HOST=localhost:9010 make test-omni  # requires Spanner Omni
make build
```
