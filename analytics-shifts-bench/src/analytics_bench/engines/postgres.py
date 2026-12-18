"""PostgreSQL implementation of the pluggable QueryEngine interface.

Includes 100% open-source Copy-on-Write (CoW) PostgreSQL branching using stock
PostgreSQL 16 + Linux kernel OverlayFS (`PostgresCoWBrancher`) so writable
rollouts branch the full ~15M-row database in ~115 ms with zero duplicate disk
copies, plus standard `CREATE DATABASE ... TEMPLATE` cloning as a portable fallback.
"""

from __future__ import annotations

import os
import shutil
import subprocess
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

from .base import QueryEngine, QueryResult

DEFAULT_COW_BASE_DIR = Path("/var/tmp/asbench_pg_cow_base")
DEFAULT_COW_BRANCHES_ROOT = Path("/tmp/asbench_pg_cow_branches")


def find_pg_bin_dir() -> Path:
    """Locate stock PostgreSQL binary directory (`pg_ctl`, `initdb`)."""
    for candidate in (
        Path("/usr/lib/postgresql/16/bin"),
        Path("/usr/lib/postgresql/17/bin"),
        Path("/usr/lib/postgresql/15/bin"),
    ):
        if (candidate / "pg_ctl").exists():
            return candidate
    found = shutil.which("pg_ctl")
    if found:
        return Path(found).parent
    raise RuntimeError("Could not locate PostgreSQL `pg_ctl` binary on this host.")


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
                    # Walk all result sets in a multi-statement script (e.g. BEGIN; ... SELECT ...; COMMIT;)
                    # and capture rows immediately while each result set is active.
                    columns: list[str] = []
                    fetched: list[tuple[Any, ...]] = []
                    truncated = False
                    last_status = cur.statusmessage or "OK"
                    last_rowcount = cur.rowcount if cur.rowcount is not None else 0
                    while True:
                        if cur.statusmessage:
                            last_status = cur.statusmessage
                        if cur.rowcount is not None and cur.rowcount >= 0:
                            last_rowcount = cur.rowcount
                        if cur.description is not None:
                            columns = [desc.name for desc in cur.description]
                            rows_now = cur.fetchmany(max_rows + 1)
                            truncated = len(rows_now) > max_rows
                            fetched = rows_now[:max_rows] if truncated else rows_now
                        if not cur.nextset():
                            break
                    t_end = time.monotonic()
                    if not columns:
                        return QueryResult(
                            columns=[],
                            rows=[],
                            row_count=max(0, last_rowcount),
                            truncated=False,
                            error=None,
                            t_start=t_start,
                            t_end=t_end,
                            status_message=last_status,
                        )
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


@dataclass
class PostgresBranchHandle:
    """Handle for an active open-source OverlayFS CoW PostgreSQL branch."""

    branch_id: str
    branch_dir: Path
    merged_dir: Path
    socket_dir: Path
    dsn: str
    admin_dsn: str
    branch_ms: float


def overlayfs_cow_available(base_dir: Path | None = None) -> bool:
    """Return True if stock PostgreSQL + Linux kernel OverlayFS CoW branching is supported.

    When `base_dir` is provided, also requires `(base_dir / 'PG_VERSION').exists()`.
    """
    if base_dir is not None and not (Path(base_dir) / "PG_VERSION").exists():
        return False
    try:
        fs = Path("/proc/filesystems").read_text()
        if "overlay" not in fs:
            return False
        res = subprocess.run(["sudo", "-n", "true"], capture_output=True, timeout=5)
        return res.returncode == 0
    except Exception:  # noqa: BLE001
        return False


class PostgresCoWBrancher:
    """100% open-source Copy-on-Write PostgreSQL 16 brancher via Linux OverlayFS.

    Mounts a per-rollout OverlayFS upperdir over an immutable, cleanly-stopped
    stock PostgreSQL PGDATA directory (`base_dir`) and starts an ephemeral
    socket-only `postgres` process in ~115 ms — O(1) regardless of DB size
    (works on the full ~15M-row / 5 GB warehouse with zero file copying and full
    parallelism across concurrent branches).
    """

    def __init__(
        self,
        base_dir: Path = DEFAULT_COW_BASE_DIR,
        branches_root: Path = DEFAULT_COW_BRANCHES_ROOT,
    ) -> None:
        self.base_dir = Path(base_dir)
        self.branches_root = Path(branches_root)
        self.pg_bin = find_pg_bin_dir()

    def create_branch(
        self,
        *,
        db_name: str,
        user: str = "analyst_rw",
        password: str = "asbench_readwrite_pw",
        branch_id: str | None = None,
    ) -> PostgresBranchHandle:
        t0 = time.perf_counter()
        bid = branch_id or f"br_{uuid.uuid4().hex[:10]}"
        bdir = self.branches_root / bid
        upper = bdir / "upper"
        work = bdir / "work"
        merged = bdir / "merged"
        sock = bdir / "sock"
        for d in (upper, work, merged, sock):
            d.mkdir(parents=True, mode=0o700, exist_ok=True)
        os.chmod(upper, 0o700)
        os.chmod(merged, 0o700)

        subprocess.run(
            [
                "sudo",
                "-n",
                "mount",
                "-t",
                "overlay",
                "overlay",
                "-o",
                f"lowerdir={self.base_dir},upperdir={upper},workdir={work}",
                str(merged),
            ],
            check=True,
            capture_output=True,
        )
        try:
            subprocess.run(
                [
                    str(self.pg_bin / "pg_ctl"),
                    "-D",
                    str(merged),
                    "-o",
                    f"-k {sock}",
                    "-l",
                    str(bdir / "pg.log"),
                    "-w",
                    "start",
                ],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE,
            )
        except Exception:
            subprocess.run(["sudo", "-n", "umount", str(merged)], capture_output=True)
            subprocess.run(["sudo", "-n", "rm", "-rf", str(bdir)], capture_output=True)
            raise

        branch_ms = round((time.perf_counter() - t0) * 1000.0, 1)
        dsn = f"host={sock} dbname={db_name} user={user} password={password}"
        admin_dsn = f"host={sock} dbname={db_name} user=ubuntu"
        return PostgresBranchHandle(
            branch_id=bid,
            branch_dir=bdir,
            merged_dir=merged,
            socket_dir=sock,
            dsn=dsn,
            admin_dsn=admin_dsn,
            branch_ms=branch_ms,
        )

    def drop_branch(self, handle: PostgresBranchHandle) -> None:
        """Stop the ephemeral postgres process, unmount OverlayFS, and clean upperdir."""
        subprocess.run(
            [
                str(self.pg_bin / "pg_ctl"),
                "-D",
                str(handle.merged_dir),
                "-m",
                "immediate",
                "stop",
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(["sudo", "-n", "umount", str(handle.merged_dir)], capture_output=True)
        subprocess.run(["sudo", "-n", "rm", "-rf", str(handle.branch_dir)], capture_output=True)


def init_cow_base_pgdata(base_dir: Path = DEFAULT_COW_BASE_DIR) -> tuple[Path, Path]:
    """Initialize a clean stock PostgreSQL 16 PGDATA directory tuned for fast CoW branching.

    Starts the server on a temporary socket so the caller can populate the full
    warehouse, then call `seal_cow_base_pgdata(base_dir)` to CHECKPOINT and stop cleanly.
    """
    pg_bin = find_pg_bin_dir()
    base_dir = Path(base_dir)
    if base_dir.exists():
        # Stop if a prior server is still running in base_dir
        subprocess.run(
            [str(pg_bin / "pg_ctl"), "-D", str(base_dir), "-m", "immediate", "stop"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        subprocess.run(["sudo", "-n", "rm", "-rf", str(base_dir)], check=True)
    base_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    os.chmod(base_dir, 0o700)

    subprocess.run(
        [str(pg_bin / "initdb"), "-D", str(base_dir), "--auth=trust", "-U", "ubuntu"],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    with open(base_dir / "postgresql.conf", "a") as f:
        f.write(
            "\n# analytics-shifts-bench open-source CoW branch tuning\n"
            "listen_addresses = ''\n"
            "fsync = off\n"
            "synchronous_commit = off\n"
            "full_page_writes = off\n"
            "max_connections = 32\n"
            "shared_buffers = 128MB\n"
            "work_mem = 32MB\n"
            "maintenance_work_mem = 256MB\n"
            "max_parallel_workers_per_gather = 0\n"
            "logging_collector = off\n"
            "autovacuum = off\n"
        )
    sock_dir = base_dir.parent / f".{base_dir.name}_build_sock"
    sock_dir.mkdir(parents=True, mode=0o700, exist_ok=True)
    subprocess.run(
        [
            str(pg_bin / "pg_ctl"),
            "-D",
            str(base_dir),
            "-o",
            f"-k {sock_dir}",
            "-l",
            str(base_dir.parent / f".{base_dir.name}_build.log"),
            "-w",
            "start",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    return base_dir, sock_dir


def seal_cow_base_pgdata(base_dir: Path, sock_dir: Path, db_name: str) -> None:
    """Run CHECKPOINT and cleanly stop the base PGDATA so it is immutable for OverlayFS."""
    pg_bin = find_pg_bin_dir()
    with psycopg.connect(f"host={sock_dir} dbname={db_name} user=ubuntu", autocommit=True) as conn:
        with conn.cursor() as cur:
            cur.execute("VACUUM ANALYZE")
            cur.execute("CHECKPOINT")
    subprocess.run(
        [str(pg_bin / "pg_ctl"), "-D", str(base_dir), "-m", "fast", "-w", "stop"],
        check=True,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
    )
    shutil.rmtree(sock_dir, ignore_errors=True)
