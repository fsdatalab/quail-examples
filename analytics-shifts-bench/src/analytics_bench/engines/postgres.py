"""PostgreSQL implementation of the pluggable QueryEngine interface."""

from __future__ import annotations

import time
from typing import Any

import psycopg

from .base import QueryEngine, QueryResult


class PostgresEngine(QueryEngine):
    """Thread-safe read-only PostgreSQL query engine.

    Opens one short-lived read-only connection per query (or reuses via psycopg)
    so parallel SQL calls from the bash agent run concurrently on Postgres without
    blocking each other on a single connection lock.
    """

    name = "postgres"

    def __init__(self, dsn: str, default_timeout_s: float = 30.0) -> None:
        self.dsn = dsn
        self.default_timeout_s = default_timeout_s

    def execute_readonly(
        self,
        sql: str,
        *,
        timeout_s: float | None = None,
        max_rows: int = 2000,
    ) -> QueryResult:
        effective_timeout = timeout_s if timeout_s is not None else self.default_timeout_s
        timeout_ms = max(100, int(effective_timeout * 1000))
        t_start = time.monotonic()
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
                    cur.execute(f"SET statement_timeout = {timeout_ms}")
                    cur.execute(sql)
                    if cur.description is None:
                        t_end = time.monotonic()
                        return QueryResult(
                            columns=[],
                            rows=[],
                            row_count=0,
                            truncated=False,
                            error=None,
                            t_start=t_start,
                            t_end=t_end,
                        )
                    columns = [desc.name for desc in cur.description]
                    fetched: list[tuple[Any, ...]] = cur.fetchmany(max_rows + 1)
                    truncated = len(fetched) > max_rows
                    if truncated:
                        fetched = fetched[:max_rows]
                    t_end = time.monotonic()
                    return QueryResult(
                        columns=columns,
                        rows=fetched,
                        row_count=len(fetched),
                        truncated=truncated,
                        error=None,
                        t_start=t_start,
                        t_end=t_end,
                    )
        except Exception as exc:  # noqa: BLE001
            t_end = time.monotonic()
            return QueryResult(
                error=str(exc).strip(),
                t_start=t_start,
                t_end=t_end,
            )

    def execute_readwrite(
        self,
        sql: str,
        *,
        timeout_s: float | None = None,
        max_rows: int = 2000,
    ) -> QueryResult:
        """Execute DML/DDL/SELECT/transactions on a writable PostgreSQL database."""
        effective_timeout = timeout_s if timeout_s is not None else self.default_timeout_s
        timeout_ms = max(100, int(effective_timeout * 1000))
        t_start = time.monotonic()
        try:
            with psycopg.connect(self.dsn, autocommit=True) as conn:
                with conn.cursor() as cur:
                    cur.execute(f"SET statement_timeout = {timeout_ms}")
                    cur.execute(sql)
                    # Advance to the last result set if a multi-statement script ran
                    last_desc = cur.description
                    last_status = cur.statusmessage
                    last_rowcount = cur.rowcount
                    if last_desc is None:
                        while cur.nextset():
                            if cur.description is not None:
                                last_desc = cur.description
                            if cur.statusmessage:
                                last_status = cur.statusmessage
                            last_rowcount = cur.rowcount
                    if last_desc is None:
                        t_end = time.monotonic()
                        return QueryResult(
                            columns=[],
                            rows=[],
                            row_count=max(0, last_rowcount if last_rowcount is not None else 0),
                            truncated=False,
                            error=None,
                            t_start=t_start,
                            t_end=t_end,
                            status_message=last_status or "OK",
                        )
                    columns = [desc.name for desc in last_desc]
                    fetched: list[tuple[Any, ...]] = cur.fetchmany(max_rows + 1)
                    truncated = len(fetched) > max_rows
                    if truncated:
                        fetched = fetched[:max_rows]
                    t_end = time.monotonic()
                    return QueryResult(
                        columns=columns,
                        rows=fetched,
                        row_count=len(fetched),
                        truncated=truncated,
                        error=None,
                        t_start=t_start,
                        t_end=t_end,
                        status_message=last_status,
                    )
        except Exception as exc:  # noqa: BLE001
            t_end = time.monotonic()
            return QueryResult(
                error=str(exc).strip(),
                t_start=t_start,
                t_end=t_end,
            )

    def close(self) -> None:
        return None


def clone_postgres_db(admin_dsn: str, template_db: str, target_db: str) -> None:
    """Clone a PostgreSQL template database into an isolated per-rollout writable database."""
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (target_db,),
            )
            cur.execute(f"DROP DATABASE IF EXISTS {target_db}")
            cur.execute(f"CREATE DATABASE {target_db} TEMPLATE {template_db}")


def drop_postgres_db(admin_dsn: str, target_db: str) -> None:
    """Drop an isolated per-rollout writable database cleanly."""
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = %s AND pid <> pg_backend_pid()
                """,
                (target_db,),
            )
            cur.execute(f"DROP DATABASE IF EXISTS {target_db}")
