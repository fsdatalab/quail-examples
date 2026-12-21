"""Isolated per-task bash workspace with metered `sql` CLI on PATH."""

from __future__ import annotations

import functools
import os
import shutil
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import urllib.parse
from contextlib import nullcontext
from pathlib import Path
from typing import Any

from .sql_proxy import MeteredSqlProxy

_WORKSPACE_PARENT = Path("/tmp")
_HIDDEN_SCRATCH_DIRS = (Path("/tmp"), Path("/var/tmp"))
# Host dirs holding agent transcripts, stores, and user caches; covered with an empty tmpfs.
_HOST_PRIVATE_DIRS = (Path("/home"), Path("/cursor"))
_SYSTEM_DIRS = tuple(
    Path(p) for p in ("/usr", "/bin", "/sbin", "/lib", "/lib64", "/etc", "/dev", "/proc", "/sys", "/run")
)

# Runs inside `unshare -rmn` (private mount + network namespaces: no route to the internet or
# to host loopback; the CLIs reach the host proxies through AF_UNIX sockets in the workspace).
# argv: $1 = dir to keep visible under /tmp (contains a persistent per-session `tmp/` subdir
# bind-mounted onto `/tmp` so scratch files survive across turns without exposing host `/tmp`),
# $2 = N, $3..$(N+2) = extra dirs to hide, then the agent command as a single argv element.
_SANDBOX_SETUP = r"""
set -u
fail() { echo "asbench sandbox: $*" >&2; exit 125; }
keep=$1; n=$2; shift 2
stage=/var/tmp/.asbench_keep
mount -t tmpfs -o mode=1777,size=1g tmpfs /var/tmp || fail "cannot hide /var/tmp"
mkdir "$stage" && mount --bind "$keep" "$stage" || fail "cannot stage workspace"
mount --bind "$stage/tmp" /tmp || fail "cannot mount session /tmp"
mkdir -p "$keep" && mount --bind "$stage" "$keep" || fail "cannot restore workspace"
umount "$stage" && rmdir "$stage" || fail "cannot unstage workspace"
i=0
while [ "$i" -lt "$n" ]; do
  mount -t tmpfs -o mode=755,size=1m tmpfs "$1" || fail "cannot hide $1"
  shift; i=$((i + 1))
done
cd "$PWD" 2>/dev/null || fail "workspace not visible"
exec bash -c "$1"
"""


@functools.lru_cache(maxsize=1)
def sandbox_available() -> bool:
    """Whether unprivileged mount + network namespaces (`unshare -rmn`) work on this host."""
    if not sys.platform.startswith("linux") or shutil.which("unshare") is None:
        return False
    try:
        proc = subprocess.run(
            ["unshare", "-rmn", "bash", "-c", "mount -t tmpfs tmpfs /var/tmp"],
            capture_output=True,
            timeout=10,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return proc.returncode == 0


def _repo_root() -> Path:
    """Git checkout containing analytics_bench, else the project root (parent of `src/`)."""
    here = Path(__file__).resolve()
    for parent in here.parents:
        if (parent / ".git").exists():
            return parent
    return here.parents[3]


def _is_within(path: Path, root: Path) -> bool:
    return path == root or root in path.parents


def _pump(src: socket.socket, dst: socket.socket) -> None:
    try:
        while data := src.recv(65536):
            dst.sendall(data)
    except OSError:
        pass
    finally:
        try:
            dst.shutdown(socket.SHUT_WR)
        except OSError:
            pass


class _UnixToTcpForwarder:
    """Relays connections accepted on an AF_UNIX socket to a host-side TCP proxy. Filesystem
    Unix sockets are not scoped by network namespaces, so CLIs inside `unshare -n` can use them."""

    def __init__(self, sock_path: Path, target_url: str) -> None:
        parts = urllib.parse.urlsplit(target_url)
        self.sock_path = sock_path
        self.http_path = parts.path or "/"
        self._target = (parts.hostname or "127.0.0.1", parts.port or 80)
        self._stop = threading.Event()
        self._conns: set[socket.socket] = set()
        self._conns_lock = threading.Lock()
        self._listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._listener.bind(str(sock_path))
        self._listener.listen(128)
        self._listener.settimeout(0.2)
        self._thread = threading.Thread(target=self._accept_loop, name=f"asbench-fwd-{sock_path.name}", daemon=True)
        self._thread.start()

    @property
    def url(self) -> str:
        return f"unix://{self.sock_path}|{self.http_path}"

    def _accept_loop(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                return
            client.settimeout(None)
            threading.Thread(target=self._relay, args=(client,), daemon=True).start()

    def _relay(self, client: socket.socket) -> None:
        try:
            upstream = socket.create_connection(self._target, timeout=10)
        except OSError:
            client.close()
            return
        upstream.settimeout(None)
        with self._conns_lock:
            self._conns.update((client, upstream))
        back = threading.Thread(target=_pump, args=(upstream, client), daemon=True)
        back.start()
        _pump(client, upstream)
        back.join()
        with self._conns_lock:
            self._conns.difference_update((client, upstream))
        client.close()
        upstream.close()

    def close(self) -> None:
        self._stop.set()
        self._thread.join(timeout=2)
        self._listener.close()
        with self._conns_lock:
            for conn in self._conns:
                try:
                    conn.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass
        self.sock_path.unlink(missing_ok=True)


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
        # Always under /tmp (ignoring TMPDIR): the sandbox rebinds exactly this dir into an
        # otherwise-empty /tmp, and /var/tmp plus the repo are hidden entirely.
        self._tmpdir = Path(tempfile.mkdtemp(prefix="asbench_ws_", dir=str(_WORKSPACE_PARENT))).resolve()
        self.workdir = self._tmpdir / "workspace"
        self.bindir = self._tmpdir / "bin"
        self._session_tmp = self._tmpdir / "tmp"
        self.workdir.mkdir(parents=True)
        self.bindir.mkdir(parents=True)
        self._session_tmp.mkdir(parents=True)
        self._session_tmp.chmod(0o777)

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

        self.sandboxed = sandbox_available()
        self._hidden_dirs = self._select_hidden_dirs() if self.sandboxed else []
        self._forwarders: dict[str, _UnixToTcpForwarder] = {}
        self._forwarders_lock = threading.Lock()
        if not self.sandboxed:
            print(
                "[asbench] WARNING: `unshare -rmn` unavailable; agent bash runs WITHOUT filesystem "
                "or network sandboxing (oracle caches, the benchmark repo, and the internet are reachable).",
                file=sys.stderr,
            )

    def _select_hidden_dirs(self) -> list[Path]:
        """Extra dirs (beyond /tmp and /var/tmp) to cover with an empty tmpfs: /home and /cursor,
        plus the repo's parent when safe (so the checkout is not even listed), else the repo root."""
        must_stay_visible = [self.workdir, self.bindir, *_SYSTEM_DIRS]
        hidden: list[Path] = []

        def covered(path: Path) -> bool:
            return any(_is_within(path, d) for d in (*_HIDDEN_SCRATCH_DIRS, *hidden))

        def hideable(candidate: Path) -> bool:
            if candidate == Path(candidate.anchor) or not candidate.is_dir() or covered(candidate):
                return False
            if any(_is_within(keep, candidate) for keep in must_stay_visible):
                return False
            extra = [*hidden, candidate]
            return self._tool_outside("python3", extra) and self._tool_outside("bash", extra)

        hidden.extend(d for d in _HOST_PRIVATE_DIRS if hideable(d))

        repo = _repo_root()
        if repo.is_dir() and not covered(repo):
            candidates = [repo.parent] if len(repo.parent.parts) >= 3 else []
            for candidate in (*candidates, repo):
                if hideable(candidate):
                    hidden.append(candidate)
                    break
        return hidden

    def _sandbox_path(self, hidden: list[Path]) -> str:
        base_path = os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")
        entries = [
            e
            for e in base_path.split(os.pathsep)
            if e and not any(_is_within(Path(e).resolve(), h) for h in hidden)
        ]
        return os.pathsep.join([str(self.bindir), *entries])

    def _tool_outside(self, tool: str, extra_hidden: list[Path]) -> bool:
        hidden = [*_HIDDEN_SCRATCH_DIRS, *extra_hidden]
        found = shutil.which(tool, path=self._sandbox_path(hidden))
        if found is None:
            return False
        real = Path(found).resolve()
        return not any(_is_within(real, h) for h in hidden)

    def _proxy_url(self, name: str, proxy: Any) -> str:
        """Proxy URL as seen from inside the sandbox: `unix://<sock>|<http_path>` under network
        isolation (forwarder started on first use), else the proxy's plain loopback URL."""
        if not self.sandboxed:
            return proxy.url
        with self._forwarders_lock:
            fwd = self._forwarders.get(name)
            if fwd is None:
                fwd = _UnixToTcpForwarder(self.bindir / f"{name}.sock", proxy.url)
                self._forwarders[name] = fwd
        return fwd.url

    def _env(self) -> dict[str, str]:
        # Strip sensitive environment variables (like API keys or PG credentials)
        allowed_keys = ("USER", "LANG", "LC_ALL", "TERM", "TZ")
        env = {k: os.environ[k] for k in allowed_keys if k in os.environ}
        if self.sandboxed:
            env["PATH"] = self._sandbox_path([*_HIDDEN_SCRATCH_DIRS, *self._hidden_dirs])
        else:
            env["PATH"] = f"{self.bindir}:{os.environ.get('PATH', '/usr/local/bin:/usr/bin:/bin')}"
        env["HOME"] = str(self.workdir)
        env["PYTHONPATH"] = ""
        env["PYTHONNOUSERSITE"] = "1"
        env["ASBENCH_SQL_URL"] = self._proxy_url("sql", self.proxy)
        env["ASBENCH_SQL_TOKEN"] = self.proxy.token
        if self.subagent_proxy is not None:
            env["ASBENCH_SUBAGENT_URL"] = self._proxy_url("subagent", self.subagent_proxy)
            env["ASBENCH_SUBAGENT_TOKEN"] = self.subagent_proxy.token
        if self.sim_proxy is not None:
            env["ASBENCH_SIM_URL"] = self._proxy_url("sim", self.sim_proxy)
            env["ASBENCH_SIM_TOKEN"] = self.sim_proxy.token
        return env

    def _argv(self, command: str) -> list[str]:
        if not self.sandboxed:
            return ["bash", "-c", command]
        return [
            "unshare",
            "-rmn",
            "--",
            "bash",
            "-c",
            _SANDBOX_SETUP,
            "asbench-sandbox",
            str(self._tmpdir),
            str(len(self._hidden_dirs)),
            *(str(d) for d in self._hidden_dirs),
            command,
        ]

    def run_bash(self, command: str) -> dict[str, object]:
        lock_ctx = self._exec_lock if self._exec_lock is not None else nullcontext()
        with lock_ctx:
            try:
                proc = subprocess.run(
                    self._argv(command),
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
        with self._forwarders_lock:
            forwarders = list(self._forwarders.values())
            self._forwarders.clear()
        for fwd in forwarders:
            fwd.close()
        shutil.rmtree(self._tmpdir, ignore_errors=True)
