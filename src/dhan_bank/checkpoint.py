"""Durable JSON checkpoint manager for interrupted-download recovery."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


class CheckpointManager:
    def __init__(self, path: Path) -> None:
        self.path = path
        self._state: dict[str, Any] = {}
        if path.exists():
            self._state = json.loads(path.read_text(encoding="utf-8"))

    def is_done(self, key: str) -> bool:
        return self._state.get(key, {}).get("status") == "done"

    def mark_done(self, key: str, metadata: dict[str, Any] | None = None) -> None:
        self._state[key] = {"status": "done", **(metadata or {})}
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.write_text(json.dumps(self._state, indent=2, sort_keys=True), encoding="utf-8")
