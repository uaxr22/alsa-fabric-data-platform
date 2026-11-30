"""CI gate: validate Fabric Git-integration item folders before they can be deployed.

Checks: every item folder has a valid .platform; logicalIds are unique; pipelines only reference
notebooks that exist in the repo; notebooks have a parameters cell and do not hard-code secrets.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

SECRET_PATTERNS = [re.compile(p, re.I) for p in [r"client_secret\s*=\s*['\"][^'\"]+['\"]",
                                                 r"AccountKey=", r"SharedAccessKey="]]


def validate(root: Path) -> list[str]:
    errors: list[str] = []
    logical_ids: dict[str, str] = {}
    items = [p for p in root.iterdir() if p.is_dir() and "." in p.name]
    for item in items:
        plat = item / ".platform"
        if not plat.exists():
            errors.append(f"{item.name}: missing .platform")
            continue
        meta = json.loads(plat.read_text())
        name, typ = item.name.rsplit(".", 1)
        if meta["metadata"]["displayName"] != name or meta["metadata"]["type"] != typ:
            errors.append(f"{item.name}: .platform displayName/type mismatch")
        lid = meta["config"]["logicalId"]
        if lid in logical_ids:
            errors.append(f"{item.name}: duplicate logicalId with {logical_ids[lid]}")
        logical_ids[lid] = item.name
        if typ == "Notebook":
            src = (item / "notebook-content.py").read_text()
            if "# PARAMETERS CELL" not in src:
                errors.append(f"{item.name}: no parameters cell")
            errors += [f"{item.name}: possible hard-coded secret" for p in SECRET_PATTERNS if p.search(src)]
    for pl in root.glob("*.DataPipeline/pipeline-content.json"):
        for act in json.loads(pl.read_text())["properties"]["activities"]:
            nb = act.get("typeProperties", {}).get("notebookId")
            if nb and nb not in logical_ids:
                errors.append(f"{pl.parent.name}: activity {act['name']} references unknown notebook {nb}")
    return errors


if __name__ == "__main__":
    root = Path(sys.argv[1] if len(sys.argv) > 1 else "workspace")
    errs = validate(root)
    for e in errs:
        print(f"ERROR {e}")
    print(f"{'FAILED' if errs else 'OK'}: validated {root}")
    sys.exit(1 if errs else 0)
