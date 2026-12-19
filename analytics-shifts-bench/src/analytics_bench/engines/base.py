"""Abstract pluggable query engine interface and SQL interval timing helpers."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


def merge_intervals_seconds(intervals: list[tuple[float, float]]) -> float:
    """Return total duration of the union of [start, end] intervals.

    Overlapping SQL executions (e.g. concurrent `sql "..." & sql "..." & wait`)
    are merged so parallel queries are never double-counted.
    """
    if not intervals:
        return 0.0
    normalized = sorted((min(s, e), max(s, e)) for s, e in intervals)
    total = 0.0
    cur_s, cur_e = normalized[0]
    for s, e in normalized[1:]:
        if s <= cur_e:
            if e > cur_e:
                cur_e = e
        else:
            total += cur_e - cur_s
            cur_s, cur_e = s, e
    total += cur_e - cur_s
    return total


@dataclass
class QueryResult:
    """Result of executing a single SQL statement through a QueryEngine."""

    columns: list[str] = field(default_factory=list)
    rows: list[tuple[Any, ...]] = field(default_factory=list)
    row_count: int = 0
    truncated: bool = False
    error: str | None = None
    t_start: float = 0.0
    t_end: float = 0.0
    bytes_returned: int = 0
    status_message: str | None = None

    @property
    def duration_s(self) -> float:
        return max(0.0, self.t_end - self.t_start)


class QueryEngine(ABC):
    """Pluggable storage/query engine interface (Postgres, DataFusion, DuckDB, etc.)."""

    name: str = "base"

    @abstractmethod
    def execute_readonly(
        self,
        sql: str,
        *,
        timeout_s: float = 30.0,
        max_rows: int = 2000,
    ) -> QueryResult:
        """Execute a read-only SQL query and return rows + timing metadata."""

    def execute_readwrite(
        self,
        sql: str,
        *,
        timeout_s: float = 30.0,
        max_rows: int = 2000,
    ) -> QueryResult:
        """Execute a read/write SQL statement or transaction (DML/DDL/SELECT)."""
        raise NotImplementedError(f"{self.name} engine does not support read-write execution")

    @abstractmethod
    def close(self) -> None:
        """Release engine resources."""
