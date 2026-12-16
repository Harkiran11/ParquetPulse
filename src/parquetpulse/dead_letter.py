import json
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


@dataclass
class DeadLetter:
    source: str
    line_number: int | None
    error: str
    record: dict[str, Any] | None


def append_dead_letters(dead_letters: Iterable[DeadLetter], path: Path) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("a", encoding="utf-8") as f:
        for item in dead_letters:
            payload = {
                "ts": datetime.now(UTC).isoformat(),
                "source": item.source,
                "line_number": item.line_number,
                "error": item.error,
                "record": item.record,
            }
            f.write(json.dumps(payload, default=str, ensure_ascii=False) + "\n")
            count += 1
    return count


def read_dead_letters(path: str | Path) -> list[dict[str, Any]]:
    file_path = Path(path)
    if not file_path.exists():
        return []
    items: list[dict[str, Any]] = []
    with file_path.open("r", encoding="utf-8") as f:
        for line in f:
            text = line.strip()
            if not text:
                continue
            items.append(json.loads(text))
    return items
