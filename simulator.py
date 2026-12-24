"""Tick-aligned in-process simulator host for testing TickRPC workflows."""

from __future__ import annotations

import contextlib
import math
import os
import socket
import threading
import time
from collections import deque
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Self

from .protocol import (
    ERR_INTERNAL_ERROR,
    ERR_INVALID_PARAMS,
    ERR_INVALID_REQUEST,
    ERR_METHOD_NOT_FOUND,
    ERR_OPERATION_FAILED,
    ERR_PARSE_ERROR,
    METHOD_CALL,
    METHOD_ENSURE_READY,
    METHOD_HELLO,
    METHOD_QUIESCE,
    METHOD_SCHEDULE_TERMINAL,
    PROTOCOL_VERSION,
    CallResult,
    HelloResult,
    ObservedEvent,
    RpcTimeoutError,
    TerminalScheduleAck,
    TickRpcError,
    TransportClosedError,
    build_error,
    build_notification,
    build_result,
)
from .transport import FrameTransport, TcpFrameTransport, WsClientTransport, _safe_close_socket


@dataclass(frozen=True)
class _OperationEntry:
    handler: Callable[[dict[str, Any], dict[str, Any]], Any]
    ticks: int


@dataclass
class _ActiveJob:
    transport: FrameTransport
    request_id: Any
    has_id: bool
    operation: str
    entry: _OperationEntry
    args: dict[str, Any]
    context: dict[str, Any]
    started_mono_ms: float
    remaining_ticks: int


def _is_valid_jsonrpc_id(raw_id: Any) -> bool:
    if raw_id is None or isinstance(raw_id, str):
        return True
    if isinstance(raw_id, bool):
        return False
    if isinstance(raw_id, int):
        return True
    if isinstance(raw_id, float):
        return math.isfinite(raw_id)
    return False


def _normalize_call_result(
    operation: str,
    raw: Any,
    started_mono_ms: float,
    completed_mono_ms: float,
) -> CallResult:
    if isinstance(raw, CallResult):
        start_ms = raw.started_mono_ms if raw.started_mono_ms > 0.0 else started_mono_ms
        end_ms = raw.completed_mono_ms if raw.completed_mono_ms > 0.0 else completed_mono_ms
        return CallResult(
            status=raw.status,
            operation=raw.operation or operation,
            started_mono_ms=start_ms,
            completed_mono_ms=end_ms,
            expected_input=raw.expected_input,
            observed_events=raw.observed_events,
            return_data=dict(raw.return_data),
        )

    if raw is None:
        return CallResult(
            status="COMPLETED",
            operation=operation,
            started_mono_ms=started_mono_ms,
            completed_mono_ms=completed_mono_ms,
        )

    if isinstance(raw, Mapping):
        reserved = {"status", "operation", "expected_input", "observed_events", "return_data"}
        if any(key in raw for key in reserved):
            raw_events = raw.get("observed_events", ())
            events = tuple(
                item if isinstance(item, ObservedEvent) else ObservedEvent.from_dict(item)
                for item in (raw_events or ())
            )
            raw_return = raw.get("return_data")
            return_data = dict(raw_return) if isinstance(raw_return, Mapping) else {}
            expected_raw = raw.get("expected_input")
            return CallResult(
                status=str(raw.get("status", "COMPLETED")),
                operation=str(raw.get("operation", operation)),
                started_mono_ms=started_mono_ms,
                completed_mono_ms=completed_mono_ms,
                expected_input=None if expected_raw is None else str(expected_raw),
                observed_events=events,
                return_data=return_data,
            )
        return CallResult(
            status="COMPLETED",
            operation=operation,
            started_mono_ms=started_mono_ms,
            completed_mono_ms=completed_mono_ms,
            return_data=dict(raw),
        )

    return CallResult(
        status="COMPLETED",
        operation=operation,
        started_mono_ms=started_mono_ms,
        completed_mono_ms=completed_mono_ms,
        return_data={"value": raw},
    )


class SimulatedTickHost:
    """Simulated game-engine runtime with a background tick thread and dual transport modes."""

    def __init__(
        self,
        *,
        engine: str = "simulator",
        engine_version: str = "1.0.0",
        platform: str = "desktop",
        session_id: str = "",
        pid: int | None = None,
        ready: bool = True,
        tick_interval_ms: float = 16.0,
        metadata: Mapping[str, Any] | None = None,
        ensure_ready_handler: Callable[[dict[str, Any]], Mapping[str, Any] | None] | None = None,
        on_terminal_trigger: Callable[[str, dict[str, Any], dict[str, Any]], None] | None = None,
    ) -> None:
        self._engine = engine
        self._engine_version = engine_version
        self._platform = platform
        self._session_id = session_id
        self._pid = os.getpid() if pid is None else int(pid)
        self._ready = bool(ready)
        self._tick_interval_s = max(0.001, float(tick_interval_ms) / 1000.0)
        self._metadata = dict(metadata or {})
        self._ensure_ready_handler = ensure_ready_handler
        self._on_terminal_trigger = on_terminal_trigger

        self._lock = threading.Lock()
        self._operations: dict[str, _OperationEntry] = {}
        self._pending_jobs: deque[_ActiveJob] = deque()
        self._active_jobs: list[_ActiveJob] = []
        self._transports: list[FrameTransport] = []
        self._threads: list[threading.Thread] = []
        self._timers: list[threading.Timer] = []
        self._server_sock: socket.socket | None = None
        self._stop_event = threading.Event()
        self._tick_thread: threading.Thread | None = None
        self._tick_count = 0
        self._quiesce_until_mono_ms = 0.0
        self._last_ready_config: dict[str, Any] = {}
        self._stopped = False

    @property
    def pid(self) -> int:
        return self._pid

    @property
    def session_id(self) -> str:
        return self._session_id

    @property
    def tick_count(self) -> int:
        with self._lock:
            return self._tick_count

    @property
    def ready(self) -> bool:
        with self._lock:
            return self._ready

    @property
    def is_running(self) -> bool:
        return self._tick_thread is not None and self._tick_thread.is_alive() and not self._stopped

    @property
    def last_ready_config(self) -> dict[str, Any]:
        with self._lock:
            return dict(self._last_ready_config)

    @property
    def quiesce_until_mono_ms(self) -> float:
        with self._lock:
            return self._quiesce_until_mono_ms

    def set_ready(self, ready: bool) -> None:
        with self._lock:
            self._ready = bool(ready)

    def set_ensure_ready_handler(
        self,
        handler: Callable[[dict[str, Any]], Mapping[str, Any] | None] | None,
    ) -> None:
        """Set or clear the custom ``rpc.ensure_ready`` callback."""
        with self._lock:
            self._ensure_ready_handler = handler

    def register_operation(
        self,
        name: str,
        handler: Callable[[dict[str, Any], dict[str, Any]], Any],
        *,
        ticks: int = 1,
    ) -> None:
        """Register a sync or multi-tick operation invoked on the simulated tick thread."""
        with self._lock:
            self._operations[name] = _OperationEntry(handler=handler, ticks=max(1, int(ticks)))

    def build_hello(self) -> HelloResult:
        """Build the current :class:`HelloResult` snapshot."""
        with self._lock:
            return HelloResult(
                protocol=PROTOCOL_VERSION,
                engine=self._engine,
                engine_version=self._engine_version,
                platform=self._platform,
                session_id=self._session_id,
                pid=self._pid,
                ready=self._ready,
                operations=tuple(sorted(self._operations.keys())),
                metadata=dict(self._metadata),
            )

    def _ensure_tick_thread(self) -> None:
        with self._lock:
            if self._tick_thread is not None and self._tick_thread.is_alive():
                return
            self._stopped = False
            self._stop_event.clear()
            self._tick_thread = threading.Thread(
                target=self._tick_loop,
                name="tickrpc-sim-tick",
                daemon=True,
            )
            self._tick_thread.start()

    def start_tcp(self, host: str = "127.0.0.1", port: int = 0) -> tuple[str, int]:
        """Start listening for TCP TickRPC connections and return ``(host, port)``."""
        self._ensure_tick_thread()
        family = socket.AF_INET6 if ":" in host else socket.AF_INET
        server_sock = socket.socket(family, socket.SOCK_STREAM)
        server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_sock.bind((host, int(port)))
        server_sock.listen(16)
        server_sock.settimeout(0.2)
        bound_host, bound_port = server_sock.getsockname()[:2]
        with self._lock:
            self._server_sock = server_sock
        accept_thread = threading.Thread(
            target=self._tcp_accept_loop,
            args=(server_sock,),
            name="tickrpc-sim-accept",
            daemon=True,
        )
        with self._lock:
            self._threads.append(accept_thread)
        accept_thread.start()
        return str(bound_host), int(bound_port)

    def connect_ws(self, ws_url: str, *, connect_timeout: float = 5.0) -> None:
        """Connect outbound to a :class:`ReverseWsHub` and push ``rpc.hello``."""
        self._ensure_tick_thread()
        transport = WsClientTransport.connect(ws_url, connect_timeout=connect_timeout)
        transport.send_message(build_notification(METHOD_HELLO, self.build_hello().to_dict()))
        with self._lock:
            self._transports.append(transport)
        reader = threading.Thread(
            target=self._reader_loop,
            args=(transport,),
            name="tickrpc-sim-ws-reader",
            daemon=True,
        )
        with self._lock:
            self._threads.append(reader)
        reader.start()

    def _tcp_accept_loop(self, server_sock: socket.socket) -> None:
        while not self._stop_event.is_set():
            try:
                client_sock, _addr = server_sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            transport = TcpFrameTransport(client_sock)
            with self._lock:
                self._transports.append(transport)
            reader = threading.Thread(
                target=self._reader_loop,
                args=(transport,),
                name="tickrpc-sim-tcp-reader",
                daemon=True,
            )
            with self._lock:
                self._threads.append(reader)
            reader.start()

    def _reader_loop(self, transport: FrameTransport) -> None:
        try:
            while not self._stop_event.is_set():
                try:
                    message = transport.recv_message(timeout=0.2)
                except RpcTimeoutError:
                    continue
                except TransportClosedError:
                    break
                except TickRpcError as exc:
                    if transport.is_closed:
                        break
                    err_text = str(exc)
                    if "Invalid JSON frame payload" in err_text:
                        self._send_safe(
                            transport,
                            build_error(None, ERR_PARSE_ERROR, f"Parse error: {err_text}"),
                        )
                        continue
                    if "JSON-RPC message must be an object" in err_text:
                        self._send_safe(
                            transport,
                            build_error(None, ERR_INVALID_REQUEST, err_text),
                        )
                        continue
                    break
                self._dispatch_incoming_message(transport, message)
        finally:
            transport.close()
            with self._lock:
                if transport in self._transports:
                    self._transports.remove(transport)

    @staticmethod
    def _send_safe(transport: FrameTransport, payload: dict[str, Any]) -> None:
        with contextlib.suppress(TransportClosedError, TickRpcError):
            transport.send_message(payload)

    def _reply_result(
        self,
        transport: FrameTransport,
        req_id: Any,
        result: dict[str, Any],
        *,
        has_id: bool,
    ) -> None:
        if not has_id:
            return
        self._send_safe(transport, build_result(req_id, result))

    def _reply_error(
        self,
        transport: FrameTransport,
        req_id: Any,
        code: int,
        message: str,
        data: dict[str, Any] | None = None,
        *,
        has_id: bool,
    ) -> None:
        if not has_id:
            return
        self._send_safe(transport, build_error(req_id, code, message, data))

    def _dispatch_incoming_message(
        self,
        transport: FrameTransport,
        message: dict[str, Any],
    ) -> None:
        has_id = "id" in message
        raw_id = message.get("id")
        if has_id and not _is_valid_jsonrpc_id(raw_id):
            self._send_safe(
                transport,
                build_error(None, ERR_INVALID_REQUEST, "Invalid JSON-RPC id"),
            )
            return

        req_id: Any = raw_id if has_id else None
        method = message.get("method")
        if not isinstance(method, str) or not method:
            self._send_safe(
                transport,
                build_error(req_id, ERR_INVALID_REQUEST, "Missing or invalid JSON-RPC 'method'"),
            )
            return

        self._handle_request(transport, message, has_id=has_id)

    def _handle_request(
        self,
        transport: FrameTransport,
        message: dict[str, Any],
        *,
        has_id: bool = True,
    ) -> None:
        req_id = message.get("id")
        method = message.get("method")
        params = message.get("params")
        if params is None:
            params = {}
        if not isinstance(params, dict):
            self._reply_error(
                transport,
                req_id,
                ERR_INVALID_PARAMS,
                "params must be a JSON object",
                has_id=has_id,
            )
            return

        if method == METHOD_HELLO:
            self._reply_result(
                transport,
                req_id,
                self.build_hello().to_dict(),
                has_id=has_id,
            )
            return

        if method == METHOD_ENSURE_READY:
            raw_cfg = params.get("config")
            cfg = dict(raw_cfg) if isinstance(raw_cfg, Mapping) else {}
            with self._lock:
                if isinstance(raw_cfg, Mapping):
                    self._last_ready_config = dict(raw_cfg)
                handler = self._ensure_ready_handler
                current_ready = self._ready
                session_id = self._session_id
                pid = self._pid

            if handler is None:
                self._reply_result(
                    transport,
                    req_id,
                    {
                        "ready": current_ready,
                        "protocol": PROTOCOL_VERSION,
                        "session_id": session_id,
                        "pid": pid,
                    },
                    has_id=has_id,
                )
                return

            try:
                raw_res = handler(cfg)
            except Exception as exc:  # noqa: BLE001
                self._reply_error(
                    transport,
                    req_id,
                    ERR_OPERATION_FAILED,
                    str(exc),
                    has_id=has_id,
                )
                return

            res_dict = dict(raw_res) if isinstance(raw_res, Mapping) else {}
            ready_val = res_dict.get("ready")
            if isinstance(ready_val, bool):
                new_ready = ready_val
            elif "ready" not in res_dict or ready_val is None:
                new_ready = True
                res_dict["ready"] = True
            else:
                new_ready = bool(ready_val)
                res_dict["ready"] = new_ready

            with self._lock:
                self._ready = new_ready
            self._reply_result(transport, req_id, res_dict, has_id=has_id)
            return

        if method == METHOD_QUIESCE:
            duration_ms = int(params.get("duration_ms", 0))
            until_ms = time.monotonic() * 1000.0 + max(0, duration_ms)
            with self._lock:
                self._quiesce_until_mono_ms = max(self._quiesce_until_mono_ms, until_ms)
            self._reply_result(
                transport,
                req_id,
                {
                    "status": "QUIESCED",
                    "duration_ms": duration_ms,
                    "until_mono_ms": until_ms,
                },
                has_id=has_id,
            )
            return

        if method == METHOD_CALL:
            op_name = params.get("operation")
            if not isinstance(op_name, str) or not op_name:
                self._reply_error(
                    transport,
                    req_id,
                    ERR_INVALID_PARAMS,
                    "Missing or invalid 'operation'",
                    has_id=has_id,
                )
                return
            with self._lock:
                entry = self._operations.get(op_name)
            if entry is None:
                self._reply_error(
                    transport,
                    req_id,
                    ERR_METHOD_NOT_FOUND,
                    f"Unknown operation: {op_name}",
                    has_id=has_id,
                )
                return
            raw_args = params.get("args")
            raw_context = params.get("context")
            if (raw_args is not None and not isinstance(raw_args, Mapping)) or (
                raw_context is not None and not isinstance(raw_context, Mapping)
            ):
                self._reply_error(
                    transport,
                    req_id,
                    ERR_INVALID_PARAMS,
                    "'args' and 'context' must be JSON objects",
                    has_id=has_id,
                )
                return
            args = dict(raw_args or {})
            context = dict(raw_context or {})
            job = _ActiveJob(
                transport=transport,
                request_id=req_id,
                has_id=has_id,
                operation=op_name,
                entry=entry,
                args=args,
                context=context,
                started_mono_ms=0.0,
                remaining_ticks=entry.ticks,
            )
            with self._lock:
                self._pending_jobs.append(job)
            return

        if method == METHOD_SCHEDULE_TERMINAL:
            op_name = params.get("operation")
            if not isinstance(op_name, str) or not op_name:
                self._reply_error(
                    transport,
                    req_id,
                    ERR_INVALID_PARAMS,
                    "Missing or invalid 'operation'",
                    has_id=has_id,
                )
                return
            with self._lock:
                entry = self._operations.get(op_name)
            if entry is None:
                self._reply_error(
                    transport,
                    req_id,
                    ERR_METHOD_NOT_FOUND,
                    f"Unknown operation: {op_name}",
                    has_id=has_id,
                )
                return
            delay_ms = max(0, int(params.get("delay_ms", 20)))
            args = dict(params.get("args") or {})
            context = dict(params.get("context") or {})
            ack = TerminalScheduleAck(
                status="TRIGGER_SCHEDULED",
                operation=op_name,
                pid=self._pid,
                delay_ms=delay_ms,
                metadata={"session_id": self._session_id},
            )
            # Phase 1: synchronously flush the pre-confirmation before scheduling termination.
            self._reply_result(transport, req_id, ack.to_dict(), has_id=has_id)

            def _trigger() -> None:
                with contextlib.suppress(Exception):
                    entry.handler(args, context)
                if self._on_terminal_trigger is not None:
                    with contextlib.suppress(Exception):
                        self._on_terminal_trigger(op_name, args, context)
                transport.close()

            timer = threading.Timer(delay_ms / 1000.0, _trigger)
            timer.daemon = True
            with self._lock:
                self._timers.append(timer)
            timer.start()
            return

        self._reply_error(
            transport,
            req_id,
            ERR_METHOD_NOT_FOUND,
            f"Unknown RPC method: {method}",
            has_id=has_id,
        )

    def _tick_loop(self) -> None:
        while not self._stop_event.is_set():
            tick_start = time.monotonic()
            with self._lock:
                self._tick_count += 1
                while self._pending_jobs:
                    job = self._pending_jobs.popleft()
                    job.started_mono_ms = tick_start * 1000.0
                    self._active_jobs.append(job)
                current_jobs = list(self._active_jobs)

            completed_jobs: list[_ActiveJob] = []
            for job in current_jobs:
                job.remaining_ticks -= 1
                if job.remaining_ticks > 0:
                    continue
                completed_jobs.append(job)
                try:
                    raw = job.entry.handler(job.args, job.context)
                    completed_ms = time.monotonic() * 1000.0
                    result = _normalize_call_result(
                        job.operation,
                        raw,
                        job.started_mono_ms,
                        completed_ms,
                    )
                    self._reply_result(
                        job.transport,
                        job.request_id,
                        result.to_dict(),
                        has_id=job.has_id,
                    )
                except Exception as exc:  # noqa: BLE001 - map handler failures to JSON-RPC error
                    self._reply_error(
                        job.transport,
                        job.request_id,
                        ERR_OPERATION_FAILED
                        if not isinstance(exc, TickRpcError)
                        else ERR_INTERNAL_ERROR,
                        str(exc),
                        {"operation": job.operation, "error_type": type(exc).__name__},
                        has_id=job.has_id,
                    )

            if completed_jobs:
                with self._lock:
                    for job in completed_jobs:
                        if job in self._active_jobs:
                            self._active_jobs.remove(job)

            elapsed = time.monotonic() - tick_start
            wait_s = max(0.0, self._tick_interval_s - elapsed)
            self._stop_event.wait(timeout=wait_s)

    def stop(self) -> None:
        """Stop the tick loop, listeners, timers, and active connections (idempotent)."""
        with self._lock:
            if self._stopped:
                return
            self._stopped = True
            self._stop_event.set()
            server_sock = self._server_sock
            self._server_sock = None
            transports = list(self._transports)
            self._transports.clear()
            timers = list(self._timers)
            self._timers.clear()
            tick_thread = self._tick_thread
            threads = list(self._threads)
            self._threads.clear()

        for timer in timers:
            timer.cancel()
        if server_sock is not None:
            _safe_close_socket(server_sock)
        for transport in transports:
            transport.close()
        current = threading.current_thread()
        if tick_thread is not None and tick_thread is not current:
            tick_thread.join(timeout=2.0)
        for thread in threads:
            if thread is not current:
                thread.join(timeout=1.0)

    def close(self) -> None:
        """Alias for :meth:`stop`."""
        self.stop()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.stop()
