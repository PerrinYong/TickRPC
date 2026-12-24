"""Device port-forwarding tunnel manager for adb, hdc, and iproxy."""

from __future__ import annotations

import contextlib
import socket
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Self

from .protocol import DEFAULT_TCP_PORT, TunnelError, TunnelMode

_VALID_MODES: frozenset[str] = frozenset(("none", "adb", "hdc", "iproxy"))


@dataclass(frozen=True)
class TunnelHandle:
    """Handle describing an opened local-to-device TCP port tunnel."""

    mode: TunnelMode
    local_host: str
    local_port: int
    remote_port: int
    device_id: str | None = None


def _allocate_free_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _wait_for_port_ready(
    host: str,
    port: int,
    timeout: float = 5.0,
    proc: Any = None,
) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc is not None and hasattr(proc, "poll") and proc.poll() is not None:
            return False
        try:
            with socket.create_connection((host, port), timeout=0.2):
                return True
        except OSError:
            time.sleep(0.05)
    return False


def _extract_command_result(result: Any) -> tuple[int, str, str]:
    if isinstance(result, str):
        return 0, result, ""
    returncode = int(getattr(result, "returncode", 0))
    stdout = str(getattr(result, "stdout", "") or "")
    stderr = str(getattr(result, "stderr", "") or "")
    return returncode, stdout, stderr


def _parse_adb_port(stdout: str, requested_local_port: int) -> int:
    for line in stdout.splitlines():
        token = line.strip()
        if token.isdigit():
            port = int(token)
            if 1 <= port <= 65535:
                return port
    if requested_local_port > 0:
        return requested_local_port
    raise TunnelError(f"Unable to parse dynamic local port from adb output: {stdout!r}")


class PortTunnelManager:
    """Manage local-to-device port forwards across ``none``, ``adb``, ``hdc``, and ``iproxy``."""

    def __init__(
        self,
        *,
        adb_bin: str = "adb",
        hdc_bin: str = "hdc",
        iproxy_bin: str = "iproxy",
        command_timeout: float = 15.0,
        command_runner: Callable[..., Any] | None = None,
    ) -> None:
        self._adb_bin = adb_bin
        self._hdc_bin = hdc_bin
        self._iproxy_bin = iproxy_bin
        self._command_timeout = float(command_timeout)
        self._command_runner = command_runner
        self._lock = threading.Lock()
        self._active: dict[TunnelHandle, Any] = {}

    def _run_command(self, cmd: list[str], *, timeout: float | None = None) -> tuple[int, str, str]:
        if self._command_runner is not None:
            result = self._command_runner(cmd)
            return _extract_command_result(result)
        cmd_timeout = self._command_timeout if timeout is None else float(timeout)
        try:
            completed = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=cmd_timeout,
                encoding="utf-8",
                errors="replace",
                check=False,
            )
        except subprocess.TimeoutExpired as exc:
            raise TunnelError(f"Command {cmd!r} timed out after {cmd_timeout}s") from exc
        except OSError as exc:
            raise TunnelError(f"Failed to execute command {cmd!r}: {exc}") from exc
        return completed.returncode, completed.stdout or "", completed.stderr or ""

    def open_tunnel(
        self,
        mode: TunnelMode,
        *,
        remote_port: int = DEFAULT_TCP_PORT,
        device_id: str | None = None,
        local_port: int = 0,
    ) -> TunnelHandle:
        """Open a forwarding tunnel and return its :class:`TunnelHandle`."""
        if mode not in _VALID_MODES:
            raise TunnelError(f"Unsupported tunnel mode: {mode!r}")
        if remote_port <= 0 or remote_port > 65535:
            raise TunnelError(f"Invalid remote_port: {remote_port}")
        if local_port < 0 or local_port > 65535:
            raise TunnelError(f"Invalid local_port: {local_port}")

        if mode == "none":
            return TunnelHandle(
                mode="none",
                local_host="127.0.0.1",
                local_port=local_port or remote_port,
                remote_port=remote_port,
                device_id=device_id,
            )

        if mode == "adb":
            return self._open_adb(
                remote_port=remote_port, device_id=device_id, local_port=local_port
            )
        if mode == "hdc":
            return self._open_hdc(
                remote_port=remote_port, device_id=device_id, local_port=local_port
            )
        return self._open_iproxy(
            remote_port=remote_port, device_id=device_id, local_port=local_port
        )

    def _open_adb(
        self,
        *,
        remote_port: int,
        device_id: str | None,
        local_port: int,
    ) -> TunnelHandle:
        cmd = [self._adb_bin]
        if device_id:
            cmd.extend(["-s", device_id])
        cmd.extend(["forward", f"tcp:{local_port}", f"tcp:{remote_port}"])
        returncode, stdout, stderr = self._run_command(cmd)
        if returncode != 0:
            raise TunnelError(f"adb forward failed (rc={returncode}): {(stderr or stdout).strip()}")
        resolved_port = _parse_adb_port(stdout, local_port)
        handle = TunnelHandle(
            mode="adb",
            local_host="127.0.0.1",
            local_port=resolved_port,
            remote_port=remote_port,
            device_id=device_id,
        )
        with self._lock:
            self._active[handle] = None
        return handle

    def _open_hdc(
        self,
        *,
        remote_port: int,
        device_id: str | None,
        local_port: int,
    ) -> TunnelHandle:
        resolved_port = local_port or _allocate_free_local_port()
        cmd = [self._hdc_bin]
        if device_id:
            cmd.extend(["-t", device_id])
        cmd.extend(["fport", f"tcp:{resolved_port}", f"tcp:{remote_port}"])
        returncode, stdout, stderr = self._run_command(cmd)
        if returncode != 0 or "[fail]" in stdout.lower():
            raise TunnelError(f"hdc fport failed (rc={returncode}): {(stderr or stdout).strip()}")
        handle = TunnelHandle(
            mode="hdc",
            local_host="127.0.0.1",
            local_port=resolved_port,
            remote_port=remote_port,
            device_id=device_id,
        )
        with self._lock:
            self._active[handle] = None
        return handle

    def _open_iproxy(
        self,
        *,
        remote_port: int,
        device_id: str | None,
        local_port: int,
    ) -> TunnelHandle:
        resolved_port = local_port or _allocate_free_local_port()
        cmd = [self._iproxy_bin]
        if device_id:
            cmd.extend(["-u", device_id])
        cmd.append(f"{resolved_port}:{remote_port}")

        if self._command_runner is not None:
            proc = self._command_runner(cmd)
            if proc is not None and not hasattr(proc, "terminate"):
                returncode, stdout, stderr = _extract_command_result(proc)
                if returncode != 0:
                    raise TunnelError(
                        f"iproxy failed (rc={returncode}): {(stderr or stdout).strip()}"
                    )
                proc = None
            elif proc is not None and hasattr(proc, "poll"):
                exit_code = proc.poll()
                if exit_code is not None:
                    raise TunnelError(f"iproxy exited prematurely with code {exit_code}")
        else:
            with tempfile.TemporaryFile() as err_file:
                try:
                    proc = subprocess.Popen(
                        cmd,
                        stdout=subprocess.DEVNULL,
                        stderr=err_file,
                    )
                except OSError as exc:
                    raise TunnelError(f"Failed to start iproxy {cmd!r}: {exc}") from exc
                if not _wait_for_port_ready("127.0.0.1", resolved_port, timeout=5.0, proc=proc):
                    self._terminate_process(proc)
                    detail = ""
                    try:
                        err_file.seek(0)
                        detail = err_file.read().decode("utf-8", errors="replace").strip()
                    except OSError:
                        detail = ""
                    raise TunnelError(
                        f"iproxy tunnel did not become ready on 127.0.0.1:{resolved_port}: {detail}"
                    )

        handle = TunnelHandle(
            mode="iproxy",
            local_host="127.0.0.1",
            local_port=resolved_port,
            remote_port=remote_port,
            device_id=device_id,
        )
        with self._lock:
            self._active[handle] = proc
        return handle

    @staticmethod
    def _terminate_process(proc: Any) -> None:
        if proc is None:
            return
        try:
            if hasattr(proc, "poll") and proc.poll() is not None:
                return
            if hasattr(proc, "terminate"):
                proc.terminate()
            if hasattr(proc, "wait"):
                try:
                    proc.wait(timeout=3.0)
                except subprocess.TimeoutExpired:
                    if hasattr(proc, "kill"):
                        proc.kill()
                        proc.wait(timeout=3.0)
        except OSError:
            pass
        finally:
            for stream_attr in ("stdout", "stderr", "stdin"):
                stream = getattr(proc, stream_attr, None)
                if stream is not None and hasattr(stream, "close"):
                    with contextlib.suppress(OSError):
                        stream.close()

    def close_tunnel(self, handle: TunnelHandle) -> None:
        """Tear down a previously opened tunnel handle (idempotent)."""
        if handle.mode == "none":
            return
        with self._lock:
            if handle not in self._active:
                return
            resource = self._active.pop(handle)

        if handle.mode == "adb":
            cmd = [self._adb_bin]
            if handle.device_id:
                cmd.extend(["-s", handle.device_id])
            cmd.extend(["forward", "--remove", f"tcp:{handle.local_port}"])
            with contextlib.suppress(TunnelError):
                self._run_command(cmd)
        elif handle.mode == "hdc":
            cmd = [self._hdc_bin]
            if handle.device_id:
                cmd.extend(["-t", handle.device_id])
            cmd.extend(["fport", "rm", f"tcp:{handle.local_port}", f"tcp:{handle.remote_port}"])
            with contextlib.suppress(TunnelError):
                self._run_command(cmd)
        elif handle.mode == "iproxy":
            self._terminate_process(resource)

    def close_all(self) -> None:
        """Close all tracked tunnels in reverse creation order."""
        with self._lock:
            handles = list(reversed(list(self._active.keys())))
        for handle in handles:
            self.close_tunnel(handle)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close_all()
