from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class EventStatus(StrEnum):
    OK = "ok"
    ERROR = "error"
    SKIPPED = "skipped"


class EventRecord(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    run_id: str = Field(min_length=1)
    event_id: str = Field(min_length=1)
    parent_id: str | None = None
    event_name: str = Field(min_length=1)
    stage: str = Field(default="unknown", min_length=1)
    status: EventStatus = EventStatus.OK
    ts_start: datetime
    ts_end: datetime | None = None
    duration_ms: float = Field(ge=0)
    rows_in: int | None = Field(default=None, ge=0)
    rows_out: int | None = Field(default=None, ge=0)
    bytes_in: int | None = Field(default=None, ge=0)
    bytes_out: int | None = Field(default=None, ge=0)
    error_code: str | None = None
    error_message: str | None = None
    host: str | None = None
    device: str | None = None
    source: str = Field(default="unknown", min_length=1)
    track: str | None = None
    kernel_category: str | None = None
    flops: float | None = Field(default=None, ge=0)
    bytes_moved: int | None = Field(default=None, ge=0)
    copy_bytes: int | None = Field(default=None, ge=0)
    copy_direction: str | None = None

    @field_validator("ts_start", "ts_end", mode="before")
    @classmethod
    def _coerce_datetime(cls, value: Any) -> Any:
        if value is None or isinstance(value, datetime):
            return value
        if isinstance(value, (int, float)):
            raw = float(value)
            if raw > 3e17:
                return datetime.fromtimestamp(raw / 1_000_000_000, tz=UTC)
            if raw > 3e14:
                return datetime.fromtimestamp(raw / 1_000_000, tz=UTC)
            if raw > 3e11:
                return datetime.fromtimestamp(raw / 1_000, tz=UTC)
            return datetime.fromtimestamp(raw, tz=UTC)
        if isinstance(value, str):
            text = value.strip()
            if not text:
                return None
            if text.endswith("Z"):
                text = text[:-1] + "+00:00"
            return datetime.fromisoformat(text)
        return value

    @field_validator("ts_start")
    @classmethod
    def _require_tzaware_start(cls, value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @field_validator("ts_end")
    @classmethod
    def _normalize_end(cls, value: datetime | None) -> datetime | None:
        if value is None:
            return None
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value.astimezone(UTC)

    @field_validator("status", mode="before")
    @classmethod
    def _normalize_status(cls, value: Any) -> Any:
        if isinstance(value, str):
            normalized = value.strip().lower()
            if normalized in {"success", "succeeded", "pass", "passed"}:
                return "ok"
            if normalized in {"fail", "failed", "failure"}:
                return "error"
            if normalized == "skip":
                return "skipped"
            return normalized
        return value

    @model_validator(mode="after")
    def _fill_and_validate(self) -> "EventRecord":
        if self.ts_end is None:
            self.ts_end = self.ts_start
        if self.ts_end < self.ts_start:
            raise ValueError("ts_end must be >= ts_start")
        computed = (self.ts_end - self.ts_start).total_seconds() * 1000
        if self.duration_ms == 0 and computed > 0:
            self.duration_ms = round(computed, 3)
        return self

    def partition_date(self) -> str:
        return self.ts_start.date().isoformat()


class DriftIssue(BaseModel):
    kind: str
    message: str
    column: str | None = None
    severity: str = "warning"


class SchemaDriftReport(BaseModel):
    run_id: str | None = None
    reference_columns: list[str]
    observed_columns: list[str]
    added_columns: list[str]
    missing_columns: list[str]
    type_mismatches: dict[str, str] = Field(default_factory=dict)
    issues: list[DriftIssue] = Field(default_factory=list)

    @property
    def has_drift(self) -> bool:
        return bool(self.added_columns or self.missing_columns or self.type_mismatches)


CANONICAL_COLUMNS: list[str] = [
    "run_id",
    "event_id",
    "parent_id",
    "event_name",
    "stage",
    "status",
    "ts_start",
    "ts_end",
    "duration_ms",
    "rows_in",
    "rows_out",
    "bytes_in",
    "bytes_out",
    "error_code",
    "error_message",
    "host",
    "device",
    "source",
    "track",
    "kernel_category",
    "flops",
    "bytes_moved",
    "copy_bytes",
    "copy_direction",
]

CANONICAL_TYPES: dict[str, str] = {
    "run_id": "string",
    "event_id": "string",
    "parent_id": "string",
    "event_name": "string",
    "stage": "string",
    "status": "string",
    "ts_start": "datetime",
    "ts_end": "datetime",
    "duration_ms": "float",
    "rows_in": "int",
    "rows_out": "int",
    "bytes_in": "int",
    "bytes_out": "int",
    "error_code": "string",
    "error_message": "string",
    "host": "string",
    "device": "string",
    "source": "string",
    "track": "string",
    "kernel_category": "string",
    "flops": "float",
    "bytes_moved": "int",
    "copy_bytes": "int",
    "copy_direction": "string",
}


def infer_logical_type(value: Any) -> str:
    if value is None:
        return "null"
    if isinstance(value, bool):
        return "bool"
    if isinstance(value, int):
        return "int"
    if isinstance(value, float):
        return "float"
    if isinstance(value, datetime):
        return "datetime"
    if isinstance(value, str):
        text = value.strip()
        if text.endswith("Z") or ("T" in text and ":" in text):
            try:
                EventRecord._coerce_datetime(text)
                return "datetime"
            except Exception:
                return "string"
        return "string"
    return type(value).__name__


def detect_drift(
    records: list[dict[str, Any]],
    *,
    reference_columns: list[str] | None = None,
    reference_types: dict[str, str] | None = None,
    run_id: str | None = None,
) -> SchemaDriftReport:
    ref_cols = list(reference_columns or CANONICAL_COLUMNS)
    ref_types = dict(reference_types or CANONICAL_TYPES)
    observed: set[str] = set()
    observed_types: dict[str, set[str]] = {}

    for record in records:
        for key, value in record.items():
            if str(key).startswith("__"):
                continue
            observed.add(key)
            observed_types.setdefault(key, set()).add(infer_logical_type(value))

    observed_columns = sorted(observed)
    added = sorted(observed - set(ref_cols))
    missing = sorted(set(ref_cols) - observed)

    mismatches: dict[str, str] = {}
    issues: list[DriftIssue] = []
    for col, types in observed_types.items():
        non_null = sorted(t for t in types if t != "null")
        if len(non_null) > 1:
            mismatches[col] = ",".join(non_null)
            issues.append(
                DriftIssue(
                    kind="mixed_types",
                    column=col,
                    message=f"Column '{col}' has mixed types: {', '.join(non_null)}",
                    severity="error",
                )
            )
            continue
        if col in ref_types and non_null:
            actual = non_null[0]
            expected = ref_types[col]
            if not _types_compatible(expected, actual):
                mismatches[col] = actual
                issues.append(
                    DriftIssue(
                        kind="type_mismatch",
                        column=col,
                        message=f"Column '{col}' expected {expected} but observed {actual}",
                        severity="warning",
                    )
                )

    for col in added:
        issues.append(
            DriftIssue(
                kind="added_column", column=col, message=f"Observed unexpected column '{col}'"
            )
        )
    for col in missing:
        severity = "error" if col in {"run_id", "event_id", "event_name", "ts_start"} else "warning"
        issues.append(
            DriftIssue(
                kind="missing_column",
                column=col,
                message=f"Missing expected column '{col}'",
                severity=severity,
            )
        )

    return SchemaDriftReport(
        run_id=run_id,
        reference_columns=ref_cols,
        observed_columns=observed_columns,
        added_columns=added,
        missing_columns=missing,
        type_mismatches=mismatches,
        issues=issues,
    )


def _types_compatible(expected: str, actual: str) -> bool:
    return (
        expected == actual
        or (expected == "float" and actual == "int")
        or (expected == "datetime" and actual == "string")
    )
