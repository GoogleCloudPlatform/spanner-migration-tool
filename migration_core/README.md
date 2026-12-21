# Migration Core

Migration Core is the control plane for live data migrations to Cloud Spanner. It lives in an isolated Go 1.27 module (`github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core`) under `migration_core/` so its toolchain, dependencies, and CI stay independent from the root `spanner-migration-tool` CLI.

`migration-core` is a standalone Go binary that will be packaged as a Docker image (in a later PR) to run on Cloud Run; `make build` compiles the local binary for development and testing. Currently it serves `GET /api/v1/health` on `PORT` (default `8080`) and supports `--migrate-schema` to idempotently create Core's 3 internal Spanner state tables (`Migrations`, `Operations`, `PendingApprovals`) and `approver_role` grants. Follow-up PRs add the state store, MCP endpoints, and approval service.

## Development

```bash
cd migration_core
make lint
make test
SPANNER_EMULATOR_HOST=localhost:9010 make test-omni  # optional; requires Spanner Omni
make build
```
