"""Build Fabric item-definition ``parts[]`` payloads from local files.

Mirrors the base64-part shape ``fabric/deploy/deploy_rm_fraud.ps1`` already sends
to ``POST /items/{itemId}/updateDefinition``.
"""

from __future__ import annotations

import base64
from pathlib import Path
from typing import Iterable, Optional


def _encode_part(rel_path: str, data: bytes) -> dict:
    return {
        "path": rel_path,
        "payload": base64.b64encode(data).decode("ascii"),
        "payloadType": "InlineBase64",
    }


def build_definition_from_folder(folder: Path, format: Optional[str] = None) -> dict:
    folder = Path(folder)
    if not folder.exists():
        raise FileNotFoundError(f"Definition folder does not exist: {folder}")
    if not folder.is_dir():
        raise NotADirectoryError(f"Definition path is not a directory: {folder}")

    parts = []
    for file in sorted(p for p in folder.rglob("*") if p.is_file()):
        rel_path = file.relative_to(folder).as_posix()
        parts.append(_encode_part(rel_path, file.read_bytes()))

    if not parts:
        raise FileNotFoundError(f"Definition folder contains no files: {folder}")

    definition: dict = {"parts": parts}
    if format is not None:
        definition["format"] = format
    return definition


def build_definition_from_files(
    file_map: Iterable[tuple[str, Path]], format: Optional[str] = None
) -> dict:
    parts = []
    for rel_path, local_file in file_map:
        local_file = Path(local_file)
        if not local_file.exists():
            raise FileNotFoundError(f"Local file does not exist: {local_file}")
        if not local_file.is_file():
            raise IsADirectoryError(f"Expected a file, got a directory: {local_file}")
        parts.append(_encode_part(rel_path, local_file.read_bytes()))

    if not parts:
        raise ValueError("No files provided to build a definition from")

    definition: dict = {"parts": parts}
    if format is not None:
        definition["format"] = format
    return definition


def summarize_definition(definition: dict) -> dict:
    """Small, dry-run-safe summary: part paths and sizes, not full base64 payloads."""
    summary_parts = []
    for part in definition.get("parts", []):
        payload = part.get("payload", "")
        summary_parts.append(
            {
                "path": part.get("path"),
                "payloadType": part.get("payloadType"),
                "encoded_size_bytes": len(payload),
            }
        )
    result = {"parts": summary_parts}
    if "format" in definition:
        result["format"] = definition["format"]
    return result
