# fabric-write-mcp

A small local MCP server that adds **write/edit/delete** tools for Microsoft Fabric
items — capability the official `@microsoft/fabric-mcp` server does not expose
(it only offers `core_create-item` and `core_search-catalog`).

All tools are prefixed `fabric_write_` so they never collide with the official
server's `core_*` / `onelake_*` / `datafactory_*` tools. Run both servers side by
side.

## Auth

Uses **delegated Azure CLI auth only** — the same approach as
`fabric/deploy/deploy_rm_fraud.ps1`:

```
az account get-access-token --resource https://api.fabric.microsoft.com
```

Requires the Azure CLI installed and `az login` already run under an identity with
access to the target Fabric workspace(s). There is **no service-principal fallback**
and no Az PowerShell module fallback — if `az` is missing or not logged in, tools
fail with a clear `FabricAuthError` telling you what to do, rather than silently
falling back or crashing with a raw traceback.

## Running

```bash
uv run --project . fabric-write-mcp
```

`uv run --project` bootstraps an isolated `.venv` and installs dependencies on
first launch — no manual `pip install` step required.

## Tools

| Tool | Purpose |
|---|---|
| `fabric_write_list_items` | List items in a workspace (optionally filtered by type); resolves displayName -> itemId |
| `fabric_write_get_item` | Fetch a single item's metadata |
| `fabric_write_update_item_metadata` | PATCH an item's displayName/description |
| `fabric_write_update_item_definition_from_folder` | Update an item's definition from a `fabric_workspace/<name>.<ItemType>/`-style folder |
| `fabric_write_update_item_definition_from_files` | Update an item's definition from an explicit list of local files |
| `fabric_write_delete_item` | Delete an item (requires `confirm=True`; no bulk delete exists) |
| `fabric_write_get_operation_status` | Recheck a long-running operation that timed out client-side |
| `fabric_write_whoami` | Report cached-token expiry (never the token value) for auth debugging |

## Safety notes

- Every mutating tool requires an explicit `workspace_id` **and** `item_id` — no
  fuzzy name matching happens inside mutation calls.
- `fabric_write_delete_item` refuses to run unless `confirm=True`. There is no
  "delete all" or multi-id delete tool anywhere in this server, by design.
- `dry_run=True` on both `update_item_definition_*` tools builds and returns the
  request shape without making any network call, so you can sanity-check what
  would change first.
- Logs go to stderr only; bearer tokens are never logged.

## Manual smoke test

```bash
uv run --project . python scripts/smoke_test.py
```

Confirms `az` token acquisition works and lists items in a workspace, without
needing the MCP stdio wiring.
