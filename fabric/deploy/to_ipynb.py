"""Convert Fabric git-source notebook-content.py files into importable .ipynb.

Reads fabric_workspace/*.Notebook/notebook-content.py and writes
fabric/ipynb/<name>.ipynb (nbformat 4) ready for Fabric 'Import notebook'.
"""
import json
import os
import re

REPO = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SRC = os.path.join(REPO, "fabric_workspace")
OUT = os.path.join(REPO, "fabric", "ipynb")
os.makedirs(OUT, exist_ok=True)

CELL = "# CELL ********************"
MD = "# MARKDOWN ********************"
META = "# METADATA ********************"


def strip_meta_trailer(lines):
    """Drop a trailing '# METADATA' + '# META ...' block from a cell."""
    out = []
    for ln in lines:
        if ln.strip() == META or ln.strip().startswith("# META"):
            continue
        out.append(ln)
    # trim trailing blank lines
    while out and out[-1].strip() == "":
        out.pop()
    return out


def to_cells(text):
    # Normalise line endings, drop the leading header block up to first marker.
    text = text.replace("\r\n", "\n")
    # Tokenise by markers while remembering the marker type.
    parts = re.split(r"(?m)^(# CELL \*+|# MARKDOWN \*+)\s*$", text)
    cells = []
    i = 1
    while i < len(parts):
        marker = parts[i]
        body = parts[i + 1] if i + 1 < len(parts) else ""
        lines = body.split("\n")
        lines = strip_meta_trailer(lines)
        if lines and lines[0].strip() == "":
            lines = lines[1:]
        if marker.startswith("# MARKDOWN"):
            md = [re.sub(r"^# ?", "", ln) for ln in lines]
            src = "\n".join(md).strip("\n")
            if src:
                cells.append({"cell_type": "markdown", "metadata": {}, "source": src.splitlines(keepends=True)})
        else:
            src = "\n".join(lines).strip("\n")
            if src:
                cells.append({"cell_type": "code", "metadata": {}, "execution_count": None,
                              "outputs": [], "source": src.splitlines(keepends=True)})
        i += 2
    return cells


nb_meta = {
    "language_info": {"name": "python"},
    "kernelspec": {"name": "synapse_pyspark", "display_name": "Synapse PySpark"},
    "microsoft": {"language": "python", "language_group": "synapse_pyspark"},
}

count = 0
for folder in sorted(os.listdir(SRC)):
    fpath = os.path.join(SRC, folder, "notebook-content.py")
    if not os.path.isfile(fpath):
        continue
    name = folder.replace(".Notebook", "")
    with open(fpath, encoding="utf-8") as fh:
        text = fh.read()
    nb = {"nbformat": 4, "nbformat_minor": 5, "metadata": nb_meta, "cells": to_cells(text)}
    out_path = os.path.join(OUT, f"{name}.ipynb")
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(nb, fh, indent=1)
    print(f"wrote {name}.ipynb  ({len(nb['cells'])} cells)")
    count += 1

print(f"\n{count} notebooks -> {OUT}")
