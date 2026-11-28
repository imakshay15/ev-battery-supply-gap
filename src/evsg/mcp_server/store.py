"""Read-only access to the gold tables and the event files. The serving layer needs no Spark."""
from __future__ import annotations

import json
from functools import lru_cache
from pathlib import Path

import pandas as pd

from evsg import config


class GoldStore:
    def __init__(self, gold_dir: Path | None = None, output_dir: Path | None = None, events_dir: Path | None = None):
        self.gold_dir = Path(gold_dir or config.GOLD_DIR)
        self.output_dir = Path(output_dir or config.OUTPUT_DIR)
        self.events_dir = Path(events_dir or config.EVENTS_DIR)
        self._cache: dict[str, pd.DataFrame] = {}

    def table(self, name: str) -> pd.DataFrame:
        if name not in self._cache:
            path = self.gold_dir / name
            if not path.exists():
                raise FileNotFoundError(f"Gold table '{name}' not found in {self.gold_dir}. Run: python -m evsg.pipeline all")
            self._cache[name] = pd.read_parquet(path)
        return self._cache[name].copy()

    def meta(self) -> dict:
        path = self.gold_dir / "_meta.json"
        return json.loads(path.read_text()) if path.exists() else {}

    def validation_report(self) -> dict | None:
        path = self.output_dir / "validation_report.json"
        return json.loads(path.read_text()) if path.exists() else None

    def events(self) -> list[dict]:
        """All disruption events found under events_dir (*.json / *.jsonl, one JSON object per line)."""
        rows: list[dict] = []
        if not self.events_dir.exists():
            return rows
        for path in sorted(self.events_dir.rglob("*")):
            if path.is_file() and path.suffix in (".json", ".jsonl") and not path.name.startswith(("_", ".")):
                for line in path.read_text().splitlines():
                    line = line.strip()
                    if line:
                        rows.append(json.loads(line))
        return rows


@lru_cache(maxsize=1)
def default_store() -> GoldStore:
    return GoldStore()
