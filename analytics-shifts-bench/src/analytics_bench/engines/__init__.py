"""Pluggable query engine abstractions for analytics-shifts-bench."""

from .base import QueryEngine, QueryResult, merge_intervals_seconds
from .postgres import PostgresEngine

__all__ = ["QueryEngine", "QueryResult", "PostgresEngine", "merge_intervals_seconds"]
