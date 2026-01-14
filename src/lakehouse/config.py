from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Paths:
    project_root: Path
    data_root: Path
    landing: Path
    reference: Path
    lakehouse_root: Path
    bronze: Path
    silver: Path
    gold: Path
    checkpoints: Path
    logs: Path


def get_paths() -> Paths:
    # assumes repo root is current working directory when running
    project_root = Path.cwd()
    data_root = project_root / "data"
    landing = data_root / "landing"
    reference = data_root / "reference"
    lakehouse_root = data_root / "lakehouse"
    bronze = lakehouse_root / "bronze"
    silver = lakehouse_root / "silver"
    gold = lakehouse_root / "gold"
    checkpoints = lakehouse_root / "_checkpoints"
    logs = project_root / "logs"

    for p in [landing, reference, bronze, silver, gold, checkpoints, logs]:
        p.mkdir(parents=True, exist_ok=True)

    return Paths(
        project_root=project_root,
        data_root=data_root,
        landing=landing,
        reference=reference,
        lakehouse_root=lakehouse_root,
        bronze=bronze,
        silver=silver,
        gold=gold,
        checkpoints=checkpoints,
        logs=logs,
    )
