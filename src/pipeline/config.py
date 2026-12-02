"""Load the YAML pipeline config and resolve relative paths."""

from __future__ import annotations

from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def _resolve(path: str | Path) -> Path:
    p = Path(path)
    return p if p.is_absolute() else PROJECT_ROOT / p


def load_config(path: str | Path = "config/pipeline.yaml") -> dict:
    """Read the config file; every entry under `paths` becomes an absolute path."""
    with open(_resolve(path), encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)

    cfg.setdefault("spark", {})
    cfg.setdefault("quality", {})
    cfg["paths"] = {key: str(_resolve(value)) for key, value in cfg["paths"].items()}
    return cfg
