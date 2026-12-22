# Migration Core

Migration Core is the control plane for live data migrations to Cloud Spanner. It lives in an isolated Go 1.27 module (`github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core`) under `migration_core/` so its toolchain, dependencies, and CI stay independent from the root `spanner-migration-tool` CLI.

`migration-core` is a standalone Go binary that will be packaged as a Docker image (in a later PR) to run on Cloud Run; `make build` compiles the local binary for development and testing. Follow-up PRs add the domain model, state store, MCP endpoints, and approval service.

## Startup

Migration Core keeps its own state in an internal Spanner database, separate from the databases customers migrate to. On startup it creates that database if it does not exist, adds any missing tables and indexes (`Migrations`, `Operations`, `Approvals`), and then serves `GET /api/v1/health`. If setup fails, it exits with an error and does not listen.

| Variable | Description |
|---|---|
| `CORE_PROJECT_ID` | Project of the Spanner instance. Defaults to `GOOGLE_CLOUD_PROJECT`. |
| `CORE_SPANNER_INSTANCE` | Spanner instance ID. Required; the instance must already exist. |
| `CORE_SPANNER_DATABASE` | ID of the internal state database. Required. |
| `PORT` | Port to listen on. Defaults to `8080`. |

The service account needs `roles/spanner.databaseAdmin` on the instance so it can create the database. Alternatively, create an empty GoogleSQL database first and grant the role on that database only.

## Development

```bash
cd migration_core
make lint
make test
SPANNER_EMULATOR_HOST=localhost:9010 make test-omni  # optional; requires Spanner Omni
make build
```
