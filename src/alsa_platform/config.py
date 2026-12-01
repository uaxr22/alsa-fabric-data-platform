"""Configuration loading: metadata-driven source definitions, DQ rule sets and environment overlays.

Environment is selected with ``ALSA_ENV`` (dev | test | prod). Secrets are NEVER held in config;
config only holds Key Vault secret *names*, resolved at runtime.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = Path(os.environ.get("ALSA_CONFIG_DIR", Path(__file__).resolve().parent / "conf"))


def load_yaml(path: str | Path) -> dict[str, Any]:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh) or {}


def deep_merge(base: dict, overlay: dict) -> dict:
    """Recursively merge ``overlay`` into a copy of ``base`` (overlay wins)."""
    out = dict(base)
    for key, value in overlay.items():
        if isinstance(value, dict) and isinstance(out.get(key), dict):
            out[key] = deep_merge(out[key], value)
        else:
            out[key] = value
    return out


@dataclass(frozen=True)
class EntityConfig:
    """One Dataverse table / enterprise source entity as described in config/sources/*.yml."""

    name: str
    entity_set: str
    ingestion_mode: str  # web_api_delta | fabric_link | event_stream
    keys: list[str]
    order_by: str
    select: list[str]
    silver_table: str
    column_map: dict[str, str] = field(default_factory=dict)
    types: dict[str, str] = field(default_factory=dict)
    option_sets: dict[str, dict[int, str]] = field(default_factory=dict)
    scd2: dict[str, Any] | None = None

    @classmethod
    def from_dict(cls, name: str, d: dict) -> EntityConfig:
        return cls(
            name=name,
            entity_set=d["entity_set"],
            ingestion_mode=d.get("ingestion_mode", "web_api_delta"),
            keys=list(d["keys"]),
            order_by=d.get("order_by", "versionnumber"),
            select=list(d.get("select", [])),
            silver_table=d["silver_table"],
            column_map=dict(d.get("column_map", {})),
            types=dict(d.get("types", {})),
            option_sets={c: {int(k): v for k, v in m.items()} for c, m in d.get("option_sets", {}).items()},
            scd2=d.get("scd2"),
        )


def environment() -> str:
    return os.environ.get("ALSA_ENV", "dev").lower()


def load_environment(env: str | None = None, config_dir: Path = CONFIG_DIR) -> dict[str, Any]:
    env = env or environment()
    base = load_yaml(config_dir / "environments" / "base.yml")
    overlay_path = config_dir / "environments" / f"{env}.yml"
    overlay = load_yaml(overlay_path) if overlay_path.exists() else {}
    return deep_merge(base, overlay) | {"env": env}


def load_entities(config_dir: Path = CONFIG_DIR, source_file: str = "dataverse.yml") -> dict[str, EntityConfig]:
    raw = load_yaml(config_dir / "sources" / source_file)
    return {name: EntityConfig.from_dict(name, spec) for name, spec in raw["entities"].items()}


def load_dq_rules(table: str, config_dir: Path = CONFIG_DIR) -> list[dict[str, Any]]:
    raw = load_yaml(config_dir / "dq" / "silver_rules.yml")
    return list(raw.get("tables", {}).get(table, {}).get("rules", []))
