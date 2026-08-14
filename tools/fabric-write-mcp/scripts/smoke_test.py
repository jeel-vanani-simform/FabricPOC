"""Manual smoke test: az-CLI auth + list-items, no MCP stdio wiring required.

Usage:
    uv run --project . python scripts/smoke_test.py <workspace_id> [item_type]
"""

from __future__ import annotations

import sys

from fabric_write_mcp import auth
from fabric_write_mcp.client import FabricClient, FabricApiError


def main() -> int:
    print("== fabric-write-mcp smoke test ==")

    print("\n[1/2] Fetching Fabric access token via 'az account get-access-token'...")
    try:
        auth.get_fabric_token()
    except auth.FabricAuthError as exc:
        print(f"FAILED: {exc}")
        return 1
    status = auth.token_status()
    print(f"OK - token cached, expires_at_iso={status['expires_at_iso']}, "
          f"seconds_remaining={status['seconds_remaining']:.0f}")

    if len(sys.argv) < 2:
        print("\n[2/2] Skipped (no workspace_id argument provided).")
        print("Re-run with a workspace id to also verify list-items, e.g.:")
        print("  uv run --project . python scripts/smoke_test.py <workspace_id>")
        return 0

    workspace_id = sys.argv[1]
    item_type = sys.argv[2] if len(sys.argv) > 2 else None

    print(f"\n[2/2] Listing items in workspace {workspace_id}"
          f"{f' (type={item_type})' if item_type else ''}...")
    client = FabricClient()
    try:
        params = {"type": item_type} if item_type else {}
        resp = client.get(f"/workspaces/{workspace_id}/items", params=params)
        items = resp.json().get("value", [])
    except FabricApiError as exc:
        print(f"FAILED: {exc}")
        return 1
    finally:
        client.close()

    print(f"OK - found {len(items)} item(s):")
    for item in items:
        print(f"  - {item.get('displayName')} ({item.get('type')}) id={item.get('id')}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
