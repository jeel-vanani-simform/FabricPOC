"""MCP server exposing fabric_write_* tools for Fabric item mutation.

Uses mcp.server.mcpserver.MCPServer (mcp SDK >= 2.0), the renamed successor to
the mcp.server.fastmcp.FastMCP class from the 1.x SDK series.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Optional

from mcp.server.mcpserver import MCPServer

from . import auth, definitions
from .client import FabricClient

mcp = MCPServer("fabric-write-mcp")
_client = FabricClient()


def _workspace_root() -> Path:
    root = os.environ.get("FABRIC_WORKSPACE_ROOT")
    return Path(root) if root else Path.cwd()


def _resolve_folder(folder_path: str) -> Path:
    path = Path(folder_path)
    if path.is_absolute():
        return path
    return _workspace_root() / path


@mcp.tool()
def fabric_write_list_items(workspace_id: str, item_type: Optional[str] = None) -> dict:
    """List items in a Fabric workspace (optionally filtered by item_type), following
    pagination. Use this first to resolve a displayName to the item_id required by
    every mutating tool below."""
    items = []
    params = {"type": item_type} if item_type else {}
    continuation_token = None
    while True:
        query = dict(params)
        if continuation_token:
            query["continuationToken"] = continuation_token
        resp = _client.get(f"/workspaces/{workspace_id}/items", params=query)
        body = resp.json()
        items.extend(body.get("value", []))
        continuation_token = body.get("continuationToken")
        if not continuation_token:
            break
    return {"items": items}


@mcp.tool()
def fabric_write_get_item(workspace_id: str, item_id: str) -> dict:
    """Fetch a single Fabric item's metadata by id."""
    resp = _client.get(f"/workspaces/{workspace_id}/items/{item_id}")
    return resp.json()


@mcp.tool()
def fabric_write_update_item_metadata(
    workspace_id: str,
    item_id: str,
    display_name: Optional[str] = None,
    description: Optional[str] = None,
) -> dict:
    """Update an existing Fabric item's displayName and/or description.
    At least one of display_name/description must be provided."""
    body = {}
    if display_name is not None:
        body["displayName"] = display_name
    if description is not None:
        body["description"] = description
    if not body:
        raise ValueError("Provide at least one of display_name or description to update.")

    resp = _client.patch(f"/workspaces/{workspace_id}/items/{item_id}", json_body=body)
    return resp.json()


@mcp.tool()
def fabric_write_update_item_definition_from_folder(
    workspace_id: str,
    item_id: str,
    folder_path: str,
    format: Optional[str] = None,
    update_metadata: bool = False,
    dry_run: bool = False,
    timeout_seconds: float = 300.0,
) -> dict:
    """Update an existing Fabric item's definition (content) from a
    'fabric_workspace/<name>.<ItemType>/'-style folder on disk (e.g.
    'fabric_workspace/rm_fraud_00_generator.Notebook'). Relative paths resolve
    against the FABRIC_WORKSPACE_ROOT env var. Set dry_run=True to preview the
    parts that would be sent without making any network call."""
    folder = _resolve_folder(folder_path)
    definition = definitions.build_definition_from_folder(folder, format=format)

    if dry_run:
        return {"dry_run": True, "definition_preview": definitions.summarize_definition(definition)}

    params = {"updateMetadata": "true"} if update_metadata else None
    resp = _client.post(
        f"/workspaces/{workspace_id}/items/{item_id}/updateDefinition",
        json_body={"definition": definition},
        params=params,
    )
    return _client.poll_lro(resp, timeout_seconds=timeout_seconds)


@mcp.tool()
def fabric_write_update_item_definition_from_files(
    workspace_id: str,
    item_id: str,
    files: list[dict],
    format: Optional[str] = None,
    update_metadata: bool = False,
    dry_run: bool = False,
    timeout_seconds: float = 300.0,
) -> dict:
    """Update an existing Fabric item's definition from an explicit list of local
    files. Each entry in `files` is {"path": "<definition-relative path>",
    "local_file": "<absolute or FABRIC_WORKSPACE_ROOT-relative local path>"}.
    Set dry_run=True to preview without making any network call."""
    file_map = [
        (entry["path"], _resolve_folder(entry["local_file"])) for entry in files
    ]
    definition = definitions.build_definition_from_files(file_map, format=format)

    if dry_run:
        return {"dry_run": True, "definition_preview": definitions.summarize_definition(definition)}

    params = {"updateMetadata": "true"} if update_metadata else None
    resp = _client.post(
        f"/workspaces/{workspace_id}/items/{item_id}/updateDefinition",
        json_body={"definition": definition},
        params=params,
    )
    return _client.poll_lro(resp, timeout_seconds=timeout_seconds)


@mcp.tool()
def fabric_write_delete_item(workspace_id: str, item_id: str, confirm: bool = False) -> dict:
    """Permanently delete a single Fabric item. Requires confirm=True - refuses
    otherwise. There is intentionally no bulk/multi-id delete tool."""
    if not confirm:
        raise ValueError(
            "Refusing to delete without confirm=True. Re-call with confirm=True "
            "if you are certain."
        )
    _client.delete(f"/workspaces/{workspace_id}/items/{item_id}")
    return {"deleted": True, "workspace_id": workspace_id, "item_id": item_id}


@mcp.tool()
def fabric_write_get_operation_status(operation_url_or_id: str) -> dict:
    """Manually recheck a Fabric long-running operation (by full Location URL or
    bare operation id) that a previous call timed out waiting on."""
    return _client.get_operation_status(operation_url_or_id)


@mcp.tool()
def fabric_write_whoami() -> dict:
    """Report the currently cached Fabric access token's expiry (never the token
    value itself) - useful for diagnosing auth issues."""
    return auth.token_status()


def main() -> None:
    mcp.run()


if __name__ == "__main__":
    main()
