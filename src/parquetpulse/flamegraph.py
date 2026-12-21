from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any


@dataclass
class FlameNode:
    id: str
    name: str
    category: str
    track: str
    depth: int
    start_ms: float
    end_ms: float
    inclusive_ms: float
    exclusive_ms: float
    flops: float
    bytes_moved: int
    copy_bytes: int
    copy_direction: str | None
    children: list["FlameNode"] = field(default_factory=list)
    own_flops: float = 0.0
    own_bytes_moved: int = 0
    own_copy_bytes: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "id": self.id,
            "name": self.name,
            "category": self.category,
            "track": self.track,
            "depth": self.depth,
            "start_ms": round(self.start_ms, 4),
            "duration_ms": round(self.inclusive_ms, 4),
            "exclusive_ms": round(self.exclusive_ms, 4),
            "flops": self.flops,
            "bytes_moved": self.bytes_moved,
            "copy_bytes": self.copy_bytes,
            "copy_direction": self.copy_direction,
            "children": [child.to_dict() for child in self.children],
        }


def build_flamegraph(
    rows: list[dict[str, Any]],
    *,
    root_name: str = "trace",
    max_nodes: int = 600,
) -> dict[str, Any]:
    if not rows:
        return {
            "name": root_name,
            "event_count": 0,
            "total_ms": 0.0,
            "max_depth": 0,
            "root": None,
            "tracks": [],
        }

    parsed = [_parse_event(row, index) for index, row in enumerate(rows)]
    origin = min(item["start_ms"] for item in parsed)
    nodes: dict[str, FlameNode] = {}
    for item in parsed:
        start = round(item["start_ms"] - origin, 4)
        duration = round(max(item["duration_ms"], 0.0), 4)
        node_key = str(item["node_key"])
        nodes[node_key] = FlameNode(
            id=node_key,
            name=str(item["event_name"]),
            category=str(item.get("kernel_category") or item.get("stage") or "event"),
            track=str(item.get("track") or item.get("stage") or "cpu"),
            depth=1,
            start_ms=start,
            end_ms=start + duration,
            inclusive_ms=duration,
            exclusive_ms=duration,
            flops=float(item.get("flops") or 0),
            bytes_moved=int(item.get("bytes_moved") or 0),
            copy_bytes=int(item.get("copy_bytes") or 0),
            copy_direction=item.get("copy_direction"),
            own_flops=float(item.get("flops") or 0),
            own_bytes_moved=int(item.get("bytes_moved") or 0),
            own_copy_bytes=int(item.get("copy_bytes") or 0),
        )

    root = FlameNode(
        id="__root__",
        name=root_name,
        category="root",
        track="all",
        depth=0,
        start_ms=0.0,
        end_ms=max(node.end_ms for node in nodes.values()),
        inclusive_ms=0.0,
        exclusive_ms=0.0,
        flops=0.0,
        bytes_moved=0,
        copy_bytes=0,
        copy_direction=None,
    )

    grouped: dict[str, list[FlameNode]] = {}
    has_links = any(item.get("parent_key") in nodes for item in parsed)
    for item in parsed:
        node = nodes[str(item["node_key"])]
        parent_key = item.get("parent_key")
        if parent_key in nodes and parent_key != node.id:
            nodes[str(parent_key)].children.append(node)
        elif not has_links:
            grouped.setdefault(node.track, []).append(node)
        else:
            root.children.append(node)

    if grouped:
        for track_name, children in sorted(grouped.items()):
            group = FlameNode(
                id=f"__track__{track_name}",
                name=track_name,
                category="track",
                track=track_name,
                depth=1,
                start_ms=min(child.start_ms for child in children),
                end_ms=max(child.end_ms for child in children),
                inclusive_ms=0.0,
                exclusive_ms=0.0,
                flops=0.0,
                bytes_moved=0,
                copy_bytes=0,
                copy_direction=None,
                children=children,
            )
            root.children.append(group)

    _finalize(root, 0, set())
    _prune(root, max_nodes)
    _finalize(root, 0, set())

    return {
        "name": root_name,
        "event_count": len(parsed),
        "total_ms": round(root.inclusive_ms, 4),
        "max_depth": _max_depth(root),
        "root": root.to_dict(),
        "tracks": timeline_tracks(parsed),
    }


def timeline_tracks(parsed: list[dict[str, Any]], *, max_events: int = 400) -> list[dict[str, Any]]:
    if not parsed:
        return []
    origin = min(item["start_ms"] for item in parsed)
    grouped: dict[str, list[dict[str, Any]]] = {}
    for item in parsed:
        track = str(item.get("track") or item.get("stage") or "cpu")
        grouped.setdefault(track, []).append(
            {
                "id": str(item["event_id"]),
                "name": str(item["event_name"]),
                "category": str(item.get("kernel_category") or item.get("stage") or "event"),
                "start_ms": round(item["start_ms"] - origin, 4),
                "duration_ms": round(max(float(item.get("duration_ms") or 0), 0.0), 4),
                "bytes_moved": int(item.get("bytes_moved") or 0),
                "copy_bytes": int(item.get("copy_bytes") or 0),
                "copy_direction": item.get("copy_direction"),
            }
        )

    tracks: list[dict[str, Any]] = []
    for name in sorted(grouped):
        events = sorted(grouped[name], key=lambda e: (e["start_ms"], e["name"]))
        tracks.append(
            {
                "name": name,
                "event_count": len(events),
                "total_ms": round(sum(e["duration_ms"] for e in events), 4),
                "events": events[:max_events],
            }
        )
    return tracks


def _parse_event(row: dict[str, Any], index: int) -> dict[str, Any]:
    item = dict(row)
    run_id = str(row.get("run_id") or "")
    raw_id = str(row.get("event_id") or f"evt-{index}")
    item["run_id"] = run_id
    item["event_id"] = raw_id
    item["node_key"] = f"{run_id}::{raw_id}" if run_id else raw_id
    parent = row.get("parent_id")
    item["parent_key"] = f"{run_id}::{parent}" if run_id and parent is not None else parent
    item["duration_ms"] = float(row.get("duration_ms") or 0)
    item["start_ms"] = _relative_ms(row.get("ts_start"), item["duration_ms"])
    return item


def _relative_ms(value: Any, duration_ms: float) -> float:
    if value is None or value == "":
        return 0.0
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
        return dt.timestamp() * 1000.0
    if isinstance(value, (int, float)):
        return float(value)
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        return datetime.fromisoformat(text).timestamp() * 1000.0
    except ValueError:
        return 0.0


def _finalize(node: FlameNode, depth: int, seen: set[str]) -> None:
    if node.id in seen:
        node.children = []
        node.exclusive_ms = 0.0
        return
    seen.add(node.id)
    node.depth = depth
    for child in node.children:
        _finalize(child, depth + 1, set(seen))
    if node.children:
        node.start_ms = min([node.start_ms] + [child.start_ms for child in node.children])
        node.end_ms = max([node.end_ms] + [child.end_ms for child in node.children])
        node.inclusive_ms = round(node.end_ms - node.start_ms, 4)
        child_total = sum(child.inclusive_ms for child in node.children)
        node.exclusive_ms = round(max(node.inclusive_ms - child_total, 0.0), 4)
        node.flops = round(node.own_flops + sum(child.flops for child in node.children), 2)
        node.bytes_moved = node.own_bytes_moved + sum(child.bytes_moved for child in node.children)
        node.copy_bytes = node.own_copy_bytes + sum(child.copy_bytes for child in node.children)
    else:
        node.inclusive_ms = round(max(node.end_ms - node.start_ms, 0.0), 4)
        node.exclusive_ms = node.inclusive_ms


def _prune(node: FlameNode, budget: int) -> int:
    if budget <= 1:
        node.children = []
        return 1
    used = 1
    ranked = sorted(node.children, key=lambda child: child.inclusive_ms, reverse=True)
    kept: list[FlameNode] = []
    for child in ranked:
        if used >= budget:
            break
        child_used = _count_nodes(child)
        if used + child_used <= budget:
            kept.append(child)
            used += child_used
        else:
            remaining = budget - used
            if remaining > 1:
                child.children = []
                kept.append(child)
                used += 1
    node.children = kept
    return used


def _count_nodes(node: FlameNode) -> int:
    return 1 + sum(_count_nodes(child) for child in node.children)


def _max_depth(node: FlameNode) -> int:
    if not node.children:
        return node.depth
    return max(_max_depth(child) for child in node.children)
