"""Isolated per-task bash workspace with metered `sql` CLI on PATH."""

from __future__ import annotations

import os
import shutil
import stat
import subprocess
import tempfile
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from .sql_proxy import MeteredSqlProxy


class BashWorkspace:
    """Manages an isolated temporary workspace and bash execution for one task run."""

    def __init__(
        self,
        proxy: MeteredSqlProxy,
        *,
        context_dir: Path | None = None,
        command_timeout_s: float = 120.0,
        max_output_chars: int = 24000,
        exec_lock: Any | None = None,
        subagent_proxy: Any | None = None,
        sim_proxy: Any | None = None,
    ) -> None:
        self.proxy = proxy
        self.subagent_proxy = subagent_proxy
        self.sim_proxy = sim_proxy
        self.command_timeout_s = command_timeout_s
        self.max_output_chars = max_output_chars
        self._exec_lock = exec_lock
        self._tmpdir = Path(tempfile.mkdtemp(prefix="asbench_ws_"))
        self.workdir = self._tmpdir / "workspace"
        self.bindir = self._tmpdir / "bin"
        self.workdir.mkdir(parents=True)
        self.bindir.mkdir(parents=True)

        # Install the metered `sql` CLI shim into bindir
        cli_src = Path(__file__).with_name("sql_cli.py")
        cli_dst = self.bindir / "sql"
        shutil.copy2(cli_src, cli_dst)
        cli_dst.chmod(cli_dst.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        if self.subagent_proxy is not None:
            sub_src = Path(__file__).with_name("subagent_cli.py")
            sub_dst = self.bindir / "subagent"
            shutil.copy2(sub_src, sub_dst)
            sub_dst.chmod(sub_dst.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        if self.sim_proxy is not None:
            sim_src = Path(__file__).with_name("sim_cli.py")
            sim_dst = self.bindir / "sim"
            shutil.copy2(sim_src, sim_dst)
            sim_dst.chmod(sim_dst.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)

        if context_dir is not None and context_dir.exists():
            shutil.copytree(context_dir, self.workdir / "context")

    def _env(self) -> dict[str, str]:
        # Strip sensitive environment variables (like API keys or PG credentials)
        allowed_keys = ("HOME", "USER", "LANG", "LC_ALL", "TERM", "TZ")
        env = {k: os.environ[k] for k in allowed_keys if k in os.environ}
        base_path = os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")
        env["PATH"] = f"{self.bindir}:{base_path}"
        env["ASBENCH_SQL_URL"] = self.proxy.url
        env["ASBENCH_SQL_TOKEN"] = self.proxy.token
        if self.subagent_proxy is not None:
            env["ASBENCH_SUBAGENT_URL"] = self.subagent_proxy.url
            env["ASBENCH_SUBAGENT_TOKEN"] = self.subagent_proxy.token
        if self.sim_proxy is not None:
            env["ASBENCH_SIM_URL"] = self.sim_proxy.url
            env["ASBENCH_SIM_TOKEN"] = self.sim_proxy.token
        return env

    def run_bash(self, command: str) -> dict[str, object]:
        lock_ctx = self._exec_lock if self._exec_lock is not None else nullcontext()
        with lock_ctx:
            try:
                proc = subprocess.run(
                    ["bash", "-c", command],
                    cwd=str(self.workdir),
                    env=self._env(),
                    capture_output=True,
                    text=True,
                    timeout=self.command_timeout_s,
                )
                stdout = proc.stdout
                stderr = proc.stderr
                exit_code = proc.returncode
            except subprocess.TimeoutExpired as exc:
                stdout = (exc.stdout or "") if isinstance(exc.stdout, str) else ""
                stderr = ((exc.stderr or "") if isinstance(exc.stderr, str) else "") + (
                    f"\n[command timed out after {self.command_timeout_s:.0f}s]"
                )
                exit_code = 124

        combined = stdout
        if stderr:
            combined = f"{stdout}\n[stderr]\n{stderr}" if stdout else f"[stderr]\n{stderr}"
        if len(combined) > self.max_output_chars:
            half = self.max_output_chars // 2
            combined = (
                combined[:half]
                + f"\n... [truncated {len(combined) - self.max_output_chars} chars] ...\n"
                + combined[-half:]
            )
        return {
            "exit_code": exit_code,
            "output": combined or "(no output)",
        }

    def read_answer_json(self) -> tuple[dict | None, str | None]:
        ans_path = self.workdir / "answer.json"
        if not ans_path.exists():
            return None, "answer.json not found"
        try:
            import json

            data = json.loads(ans_path.read_text(encoding="utf-8"))
            if not isinstance(data, dict):
                return None, "answer.json root must be a JSON object"
            return data, None
        except Exception as exc:  # noqa: BLE001
            return None, f"Invalid JSON in answer.json: {exc}"

    def cleanup(self) -> None:
        shutil.rmtree(self._tmpdir, ignore_errors=True)
