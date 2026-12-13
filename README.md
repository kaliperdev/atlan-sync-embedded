# Atlan Lakehouse → Databricks Sync (embedded-code app) — Bundle

Declarative Automation Bundle for the Atlan Lakehouse Sync app. The sync
logic ships **inside the app package** (`src/app/sync_source.py`); on every
sync submit the app materializes it into its service principal's private
home directory, so workspace users can never edit it, and redeploying the
app refreshes the code everywhere.

## Structure

```
atlan-sync-embedded-bundle/
├── databricks.yml            # Bundle config; targets: dev (namespaced) / prod (stable name)
├── resources/
│   └── atlan_sync.app.yml    # App resource definition
├── src/app/                  # The app source (exactly what the live app runs)
│   ├── app.py                # Streamlit UI + orchestration
│   ├── sync_source.py        # Embedded sync notebook source (SYNC_NOTEBOOK_SOURCE)
│   ├── app.yaml              # App runtime config (command + health check)
│   └── requirements.txt      # Pinned dependencies
└── README.md
```

## Deploy in another workspace

Prerequisites: Databricks CLI v2 with authentication configured for the
target workspace (e.g. `databricks configure` or a `~/.databrickscfg`
profile), and permission to create apps in that workspace.

```bash
cd atlan-sync-embedded-bundle

databricks bundle validate -t dev        # sanity check
databricks bundle deploy -t dev          # creates the app (name: atlan-sync-<your-name>)
databricks bundle run atlan_sync -t dev  # prints the app URL (also visible in the UI)
```

- **dev target** names the app `atlan-sync-<deployer>` so several people can
  each deploy a copy to the same workspace without collisions.
- **prod target** deploys under the stable name `atlan-sync-embedded`
  (`databricks bundle deploy -t prod`).

## First-run setup in a new workspace (one-time)

1. Open the deployed app. On the first **Sync** submit the app's service
   principal creates its own secret scope and materializes its sync notebook
   — no manual steps.
2. If the target catalog does not exist yet, the app needs
   `CREATE CATALOG` on the metastore. A metastore admin runs once:

   ```sql
   GRANT CREATE CATALOG ON METASTORE TO `<app-name-of-this-deployment>`;
   ```

   (The app's pre-flight screen shows this exact command if it's missing.)
3. Enter the Atlan tenant, OAuth client ID and client secret, pick the
   target catalog/schema, choose one-time or recurring, and click **Sync**.

## Updating the base

Edit `src/app/` (or point this folder at a Git repo and pull), then redeploy:
`databricks bundle deploy -t <target>`. The next sync submit in the app
refreshes the materialized notebook from the package automatically.
