"""Pluggable Quail AI-SQL QueryEngine adapter backed by live PostgreSQL via ADBC.

Quail (`fsdatalab/quail`) natively queries existing PostgreSQL databases over
Arrow ADBC (`quail.Session.attach(catalog, quail.ADBC(driver=..., uri=...))`),
reading live rows on demand with column projection, simple filter pushdown, and
unfiltered `LIMIT` pushdown (`DatabaseScanExec`), while executing semantic SQL
operators (`AI.IF`, `AI.CLASSIFY`, `AI.EXTRACT`, `AI.EXTRACT_SPAN`, `AI.MAP`,
`AI.SCORE`) on local CUDA GPUs or a remote Quail Server (`grpc://...`).

This adapter lets `analytics-shifts-bench` benchmark Quail AI-SQL head-to-head
against plain PostgreSQL + parallel `subagent` CLI on the exact same PostgreSQL
warehouse and XFS CoW branches with identical metering.
"""

from __future__ import annotations

import os
import re
import shlex
import threading
import time
from importlib import resources as importlib_resources
from typing import Any
from urllib.parse import quote, urlencode

from .base import QueryEngine, QueryResult

DEFAULT_QUAIL_MODEL = "qwen4-35b-a3b-fp8"
DEFAULT_QUAIL_DEVICE = "h100-sxm"
DEFAULT_QUAIL_CATALOG = "pg"
DEFAULT_QUAIL_DIALECT = "snowflake"

_AI_FUNC_RE = re.compile(r"\bAI\.(?:IF|CLASSIFY|EXTRACT|EXTRACT_SPAN|MAP|SCORE|SAE_FEATURES|PARSE_DOCUMENT)\b", re.IGNORECASE)
_READ_PREFIX_RE = re.compile(r"^\s*(?:SELECT|WITH|VALUES|EXPLAIN)\b", re.IGNORECASE)
_EXPLAIN_STRIP_RE = re.compile(r"^\s*EXPLAIN(?:\s*\([^)]*\))?\s+", re.IGNORECASE)


def pg_dsn_to_uri(dsn: str) -> str:
    """Convert a libpq keyword DSN into a standard `postgresql://` URI for ADBC.

    URIs already starting with `postgresql://`, `postgres://`, or `profile://`
    are returned unchanged.
    """
    stripped = dsn.strip()
    if stripped.startswith(("postgresql://", "postgres://", "profile://")):
        return stripped

    kv: dict[str, str] = {}
    for token in shlex.split(stripped):
        if "=" in token:
            k, v = token.split("=", 1)
            kv[k.strip().lower()] = v

    host = kv.pop("host", "127.0.0.1")
    port = kv.pop("port", "")
    dbname = kv.pop("dbname", kv.pop("database", "postgres"))
    user = kv.pop("user", "")
    password = kv.pop("password", "")

    auth = ""
    if user:
        auth = quote(user, safe="")
        if password:
            auth += ":" + quote(password, safe="")
        auth += "@"

    query_params: dict[str, str] = {}
    if host.startswith("/"):
        # Unix domain socket path
        query_params["host"] = host
        if port:
            query_params["port"] = port
        netloc = auth
    else:
        netloc = f"{auth}{host}"
        if port:
            netloc += f":{port}"

    for extra_k, extra_v in kv.items():
        query_params[extra_k] = extra_v

    uri = f"postgresql://{netloc}/{quote(dbname, safe='')}"
    if query_params:
        uri += "?" + urlencode(query_params)
    return uri


def resolve_postgres_adbc_driver(explicit_driver: str | None = None) -> str:
    """Resolve the PostgreSQL ADBC driver shared library or `dbc` driver name.

    Resolution order:
    1. Explicit `explicit_driver` argument or `QUAIL_ADBC_DRIVER` environment variable.
    2. Bundled shared library from the `adbc_driver_postgresql` Python package if installed.
    3. `"postgresql"` (resolved by `dbc install --level user postgresql` / system ADBC search path).
    """
    chosen = explicit_driver or os.environ.get("QUAIL_ADBC_DRIVER")
    if chosen:
        return chosen
    try:
        pkg_dir = importlib_resources.files("adbc_driver_postgresql")
        for lib_name in ("libadbc_driver_postgresql.so", "libadbc_driver_postgresql.dylib"):
            candidate = pkg_dir / lib_name
            if candidate.is_file():
                return str(candidate)
    except Exception:  # noqa: BLE001
        pass
    return "postgresql"


def _extract_report_totals(report: Any) -> dict[str, float | int]:
    """Extract wall_s, boot_s, fresh_tokens, cached_tokens, and usd from a Quail report."""
    if not isinstance(report, dict):
        return {"wall_s": 0.0, "boot_s": 0.0, "fresh_tokens": 0, "cached_tokens": 0, "usd": 0.0}
    regions = report.get("regions")
    if isinstance(regions, list) and regions:
        regs = [r for r in regions if isinstance(r, dict)]
        return {
            "wall_s": sum(float(r.get("wall_s") or 0.0) for r in regs),
            "boot_s": sum(float(r.get("boot_s") or 0.0) for r in regs),
            "fresh_tokens": sum(int(r.get("fresh_tokens") or 0) for r in regs),
            "cached_tokens": sum(int(r.get("cached_tokens") or 0) for r in regs),
            "usd": sum(float(r.get("usd_per_query") or 0.0) for r in regs),
        }
    return {
        "wall_s": float(report.get("wall_s") or 0.0),
        "boot_s": float(report.get("boot_s") or 0.0),
        "fresh_tokens": int(report.get("fresh_tokens") or 0),
        "cached_tokens": int(report.get("cached_tokens") or 0),
        "usd": float(report.get("usd_per_query") or 0.0),
    }


def _strip_sql_for_quail(sql: str) -> str:
    return sql.strip().rstrip(";").strip()


class QuailEngine(QueryEngine):
    """QueryEngine backend that runs Quail AI-SQL directly over PostgreSQL via ADBC.

    Attaches the benchmark PostgreSQL database (or writable CoW branch) using
    `session.attach(catalog, quail.ADBC(driver=..., uri=...))`. Tables are
    referenced in SQL as `<catalog>.<schema>.<table>` (e.g. `pg.prod.dim_accounts`,
    `pg.revops.deal_communications`, `pg.arena.audit_sessions`).

    Supports both:
    - Local GPU execution (`endpoint=None`), and
    - Remote Quail Server execution (`endpoint="grpc://host:50051"` or `$QUAIL_ENDPOINT`).

    For writable tasks (`execute_readwrite`), DML/DDL statements execute directly
    against PostgreSQL via an internal `PostgresEngine` while `SELECT`/`EXPLAIN`
    queries using `AI.*` execute via Quail ADBC against the live committed state.
    """

    name: str = "quail"

    def __init__(
        self,
        *,
        pg_dsn: str | None = None,
        catalog: str | None = None,
        model: str | None = None,
        device: str | None = None,
        gpus: int | None = None,
        endpoint: str | None = None,
        dialect: str | None = None,
        adbc_driver: str | None = None,
        adbc_profile_uri: str | None = None,
        default_timeout_s: float = 120.0,
    ) -> None:
        self.pg_dsn = pg_dsn or os.environ.get("QUAIL_PG_DSN") or os.environ.get("QUAIL_DSN")
        self.catalog = catalog or os.environ.get("QUAIL_PG_CATALOG") or DEFAULT_QUAIL_CATALOG
        self.model = model or os.environ.get("QUAIL_MODEL") or DEFAULT_QUAIL_MODEL
        self.device = device or os.environ.get("QUAIL_DEVICE") or DEFAULT_QUAIL_DEVICE
        self.gpus = int(gpus if gpus is not None else os.environ.get("QUAIL_GPUS", "1"))
        self.endpoint = endpoint if endpoint is not None else os.environ.get("QUAIL_ENDPOINT")
        self.dialect = dialect or os.environ.get("QUAIL_DIALECT") or DEFAULT_QUAIL_DIALECT
        self.adbc_driver = resolve_postgres_adbc_driver(adbc_driver)
        self.adbc_profile_uri = adbc_profile_uri or os.environ.get("QUAIL_ADBC_PROFILE")
        self.default_timeout_s = default_timeout_s

        self._lock = threading.Lock()
        self._session: Any = None
        self._pg_writer: Any = None
        self._secret_tokens: list[str] = self._extract_secrets(self.pg_dsn)

        # Cumulative Quail inference report metrics across the task session
        self._quail_queries = 0
        self._ai_wall_s = 0.0
        self._boot_s = 0.0
        self._fresh_tokens = 0
        self._cached_tokens = 0
        self._usd = 0.0

    def __repr__(self) -> str:
        return (
            f"QuailEngine(catalog={self.catalog!r}, model={self.model!r}, "
            f"device={self.device!r}, gpus={self.gpus}, endpoint={self.endpoint!r}, "
            f"dialect={self.dialect!r})"
        )

    @staticmethod
    def _extract_secrets(dsn: str | None) -> list[str]:
        if not dsn:
            return []
        secrets: list[str] = []
        m = re.search(r"password=([^\s']+)|password='([^']+)'", dsn, flags=re.IGNORECASE)
        if m:
            pw = m.group(1) or m.group(2)
            if pw:
                secrets.append(pw)
        m_uri = re.search(r"postgres(?:ql)?://[^:/@\s]+:([^/@\s]+)@", dsn, flags=re.IGNORECASE)
        if m_uri and m_uri.group(1):
            secrets.append(m_uri.group(1))
        return secrets

    def _scrub_error(self, msg: str) -> str:
        out = msg
        for secret in self._secret_tokens:
            if secret:
                out = out.replace(secret, "[REDACTED]")
                out = out.replace(quote(secret, safe=""), "[REDACTED]")
        return out

    def _adbc_source_spec(self) -> tuple[str | None, str]:
        """Return `(driver, uri)` for `quail.ADBC(...)`."""
        if self.adbc_profile_uri:
            return (None, self.adbc_profile_uri)
        if not self.pg_dsn:
            raise RuntimeError(
                "QuailEngine requires a PostgreSQL DSN/URI (`pg_dsn` / `QUAIL_PG_DSN`) "
                "or an ADBC profile (`QUAIL_ADBC_PROFILE=profile://...toml`) to attach via ADBC."
            )
        uri = pg_dsn_to_uri(self.pg_dsn)
        if uri.startswith("profile://"):
            return (None, uri)
        return (self.adbc_driver, uri)

    def _ensure_session(self) -> Any:
        if self._session is not None:
            return self._session
        try:
            import quail  # type: ignore[import-not-found]
        except ModuleNotFoundError as exc:
            raise RuntimeError(
                "Quail Python package (`quail-engine`) is not installed in this environment. "
                "Install it with `uv pip install quail-engine` and install the PostgreSQL ADBC driver "
                "(`dbc install --level user postgresql` or `uv pip install adbc-driver-postgresql`), "
                "or point `QUAIL_ENDPOINT=grpc://<host>:50051` at a running `quail-server`."
            ) from exc

        driver, uri = self._adbc_source_spec()
        source = quail.ADBC(uri=uri) if driver is None else quail.ADBC(driver=driver, uri=uri)
        config = quail.EngineConfig(model=self.model, device=self.device, gpus=self.gpus)
        session = quail.Session(config=config, endpoint=self.endpoint)
        try:
            session.attach(self.catalog, source)
        except Exception:
            session.close()
            raise
        self._session = session
        return self._session

    def _ensure_pg_writer(self) -> Any:
        if self._pg_writer is not None:
            return self._pg_writer
        if not self.pg_dsn:
            raise RuntimeError("QuailEngine write fallback requires `pg_dsn`.")
        from .postgres import PostgresEngine

        self._pg_writer = PostgresEngine(self.pg_dsn, default_timeout_s=self.default_timeout_s)
        return self._pg_writer

    def execute_readonly(
        self,
        sql: str,
        *,
        timeout_s: float = 120.0,
        max_rows: int = 2000,
    ) -> QueryResult:
        cleaned = _strip_sql_for_quail(sql)
        t_start = time.monotonic()
        with self._lock:
            try:
                session = self._ensure_session()
                if cleaned.upper().startswith("EXPLAIN"):
                    inner = _EXPLAIN_STRIP_RE.sub("", cleaned, count=1).strip()
                    plan_text = session.sql(inner, dialect=self.dialect).explain()
                    t_end = time.monotonic()
                    lines = [(line,) for line in str(plan_text).splitlines()]
                    truncated = len(lines) > max_rows
                    sliced = lines[:max_rows]
                    return QueryResult(
                        columns=["QUERY PLAN"],
                        rows=sliced,
                        row_count=len(sliced),
                        truncated=truncated,
                        t_start=t_start,
                        t_end=t_end,
                    )

                query = session.sql(cleaned, dialect=self.dialect)
                if self.endpoint:
                    run = query.submit(timeout_s=timeout_s)
                    res = run.result()
                    table = res.collect()
                    report = run.report() if hasattr(run, "report") else getattr(res, "report", None)
                else:
                    res = query.run()
                    table = res.collect()
                    report = getattr(res, "report", None)
                t_end = time.monotonic()

                totals = _extract_report_totals(report)
                self._quail_queries += 1
                self._ai_wall_s += float(totals["wall_s"])
                self._boot_s += float(totals["boot_s"])
                self._fresh_tokens += int(totals["fresh_tokens"])
                self._cached_tokens += int(totals["cached_tokens"])
                self._usd += float(totals["usd"])

                cols = list(table.column_names)
                total_rows = int(table.num_rows)
                truncated = total_rows > max_rows
                sliced_table = table.slice(0, max_rows) if truncated else table
                py_rows = sliced_table.to_pylist()
                rows = [tuple(r.get(c) for c in cols) for r in py_rows]
                return QueryResult(
                    columns=cols,
                    rows=rows,
                    row_count=len(rows),
                    truncated=truncated,
                    t_start=t_start,
                    t_end=t_end,
                )
            except Exception as exc:  # noqa: BLE001
                t_end = time.monotonic()
                return QueryResult(
                    error=self._scrub_error(str(exc)),
                    t_start=t_start,
                    t_end=t_end,
                )

    def execute_readwrite(
        self,
        sql: str,
        *,
        timeout_s: float = 120.0,
        max_rows: int = 2000,
    ) -> QueryResult:
        """Route `AI.*` read queries through Quail ADBC and DML/DDL writes through PostgreSQL."""
        cleaned = _strip_sql_for_quail(sql)
        if _READ_PREFIX_RE.match(cleaned) and _AI_FUNC_RE.search(cleaned):
            return self.execute_readonly(cleaned, timeout_s=timeout_s, max_rows=max_rows)
        writer = self._ensure_pg_writer()
        return writer.execute_readwrite(sql, timeout_s=timeout_s, max_rows=max_rows)

    def quail_metrics(self) -> dict[str, Any]:
        """Return cumulative Quail AI-SQL execution & token metrics for this engine."""
        with self._lock:
            return {
                "catalog": self.catalog,
                "model": self.model,
                "device": self.device,
                "gpus": self.gpus,
                "endpoint": self.endpoint,
                "dialect": self.dialect,
                "adbc_driver": self.adbc_driver,
                "quail_queries": self._quail_queries,
                "ai_wall_s": round(self._ai_wall_s, 4),
                "boot_s": round(self._boot_s, 4),
                "fresh_tokens": self._fresh_tokens,
                "cached_tokens": self._cached_tokens,
                "usd": round(self._usd, 6),
            }

    def close(self) -> None:
        with self._lock:
            if self._session is not None:
                try:
                    self._session.close()
                finally:
                    self._session = None
            if self._pg_writer is not None:
                try:
                    self._pg_writer.close()
                finally:
                    self._pg_writer = None
