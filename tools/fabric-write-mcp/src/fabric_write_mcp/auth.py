"""Delegated Azure CLI auth for the Fabric REST API.

Mirrors the ``Get-FabricToken`` helper in ``fabric/deploy/deploy_rm_fraud.ps1``:
runs under the caller's own ``az login`` session. No service-principal or
Az-PowerShell-module fallback is implemented here.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import time
from datetime import datetime

DEFAULT_RESOURCE = "https://api.fabric.microsoft.com"
_EXPIRY_SAFETY_BUFFER_SECONDS = 60

# resource -> (access_token, expires_at_epoch)
_token_cache: dict[str, tuple[str, float]] = {}


class FabricAuthError(RuntimeError):
    """Raised when a Fabric access token cannot be obtained via the Azure CLI."""


def _resolve_az_executable() -> str:
    # On Windows, "az" is a .cmd batch file. subprocess.run(["az", ...]) with
    # shell=False does not apply PATHEXT resolution the way cmd.exe does, so a
    # bare "az" raises FileNotFoundError even when it's on PATH. shutil.which
    # does honor PATHEXT and resolves to the real "az.cmd"/"az" path.
    resolved = shutil.which("az")
    if resolved is None:
        raise FabricAuthError(
            "Azure CLI ('az') was not found on PATH. Install Azure CLI and run "
            "'az login', then retry."
        )
    return resolved


def _parse_expiry(token_info: dict) -> float:
    # Newer az CLI versions emit "expires_on" as a unix epoch int - unambiguous.
    if "expires_on" in token_info:
        return float(token_info["expires_on"])
    # Older versions only emit "expiresOn" as a local-naive timestamp string.
    expires_on = token_info.get("expiresOn")
    if expires_on:
        dt = datetime.strptime(expires_on, "%Y-%m-%d %H:%M:%S.%f")
        return dt.timestamp()
    # No expiry info at all - treat as already expired so we refetch next call.
    return 0.0


def get_fabric_token(resource: str = DEFAULT_RESOURCE) -> str:
    """Return a cached or freshly-fetched Azure AD access token for ``resource``."""
    cached = _token_cache.get(resource)
    if cached is not None:
        token, expires_at = cached
        if time.time() < expires_at - _EXPIRY_SAFETY_BUFFER_SECONDS:
            return token

    az_executable = _resolve_az_executable()
    try:
        result = subprocess.run(
            [az_executable, "account", "get-access-token", "--resource", resource, "--output", "json"],
            capture_output=True,
            text=True,
            timeout=15,
        )
    except FileNotFoundError as exc:
        raise FabricAuthError(
            "Azure CLI ('az') was not found on PATH. Install Azure CLI and run "
            "'az login', then retry."
        ) from exc
    except subprocess.TimeoutExpired as exc:
        raise FabricAuthError(
            "Timed out waiting for 'az account get-access-token'. "
            "Check your network/az CLI installation and retry."
        ) from exc

    if result.returncode != 0:
        raise FabricAuthError(
            "'az account get-access-token' failed (are you logged in? run "
            f"'az login'). stderr: {result.stderr.strip()}"
        )

    try:
        token_info = json.loads(result.stdout)
        access_token = token_info["accessToken"]
    except (json.JSONDecodeError, KeyError) as exc:
        raise FabricAuthError(
            f"Could not parse 'az account get-access-token' output: {result.stdout.strip()}"
        ) from exc

    expires_at = _parse_expiry(token_info)
    _token_cache[resource] = (access_token, expires_at)
    return access_token


def token_status(resource: str = DEFAULT_RESOURCE) -> dict:
    """Report cached-token expiry for ``resource`` without leaking the token value."""
    cached = _token_cache.get(resource)
    if cached is None:
        return {"resource": resource, "cached": False}
    _, expires_at = cached
    return {
        "resource": resource,
        "cached": True,
        "expires_at_epoch": expires_at,
        "expires_at_iso": datetime.fromtimestamp(expires_at).isoformat() if expires_at else None,
        "seconds_remaining": max(0.0, expires_at - time.time()),
    }
