"""Thread-safe JSON-RPC 2.0 client for TickRPC runtimes."""

from __future__ import annotations

import contextlib
import threading
import time
from typing import Any, Self

from .protocol import (
    DEFAULT_TCP_PORT,
    METHOD_CALL,
    METHOD_ENSURE_READY,
    METHOD_HELLO,
    METHOD_QUIESCE,
    METHOD_SCHEDULE_TERMINAL,
    CallResult,
    HelloResult,
    RpcTimeoutError,
    TerminalScheduleAck,
    TickRpcError,
    TransportClosedError,
    build_request,
    is_jsonrpc_notification,
    parse_jsonrpc_response,
)
from .transport import FrameTransport, TcpFrameTransport


class TickRpcClient:
    """Thread-safe client issuing JSON-RPC 2.0 calls over a :class:`FrameTransport`."""

    def __init__(
        self,
        transport: FrameTransport,
        *,
        default_timeout: float = 30.0,
        initial_hello: HelloResult | None = None,
    ) -> None:
        self._transport = transport
        self._default_timeout = float(default_timeout)
        self._last_hello: HelloResult | None = initial_hello
        self._id_lock = threading.Lock()
        self._io_lock = threading.Lock()
        self._next_id = 0
        self._closed = False
        self._disconnected = threading.Event()

    @classmethod
    def connect_tcp(
        cls,
        host: str = "127.0.0.1",
        port: int = DEFAULT_TCP_PORT,
        *,
        connect_timeout: float = 5.0,
        default_timeout: float = 30.0,
    ) -> TickRpcClient:
        """Connect to a TickRPC runtime listening on TCP."""
        transport = TcpFrameTransport.connect(
            host=host,
            port=port,
            connect_timeout=connect_timeout,
        )
        return cls(transport, default_timeout=default_timeout)

    @property
    def last_hello(self) -> HelloResult | None:
        """Return the latest :class:`HelloResult` observed from the runtime."""
        return self._last_hello

    def _allocate_id(self) -> str:
        with self._id_lock:
            self._next_id += 1
            return f"tickrpc-{self._next_id}"

    def _request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout: float | None = None,
    ) -> Any:
        eff_timeout = self._default_timeout if timeout is None else float(timeout)
        deadline = time.monotonic() + eff_timeout
        request_id = self._allocate_id()
        envelope = build_request(request_id, method, params)

        with self._io_lock:
            if self._closed:
                raise TransportClosedError("TickRpcClient is closed")
            try:
                self._transport.send_message(envelope)
            except TransportClosedError:
                self._disconnected.set()
                raise

            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RpcTimeoutError(f"RPC call '{method}' timed out after {eff_timeout:.2f}s")
                try:
                    message = self._transport.recv_message(timeout=remaining)
                except TransportClosedError:
                    self._disconnected.set()
                    raise

                if is_jsonrpc_notification(message):
                    if message.get("method") == METHOD_HELLO:
                        raw_params = message.get("params")
                        if isinstance(raw_params, dict):
                            with contextlib.suppress(TickRpcError):
                                self._last_hello = HelloResult.from_dict(raw_params)
                    continue

                if message.get("id") != request_id:
                    continue

                return parse_jsonrpc_response(message, expected_id=request_id)

    def hello(
        self,
        *,
        client_meta: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> HelloResult:
        """Query runtime identity, readiness state, and registered operations."""
        params: dict[str, Any] = {}
        if client_meta is not None:
            params["client_meta"] = dict(client_meta)
        raw = self._request(METHOD_HELLO, params, timeout=timeout)
        result = HelloResult.from_dict(raw)
        self._last_hello = result
        return result

    def ensure_ready(
        self,
        *,
        config: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Ask the runtime to initialize or wait until ready."""
        params: dict[str, Any] = {}
        if config is not None:
            params["config"] = dict(config)
        raw = self._request(METHOD_ENSURE_READY, params, timeout=timeout)
        if not isinstance(raw, dict):
            raise TickRpcError(
                f"Expected object from {METHOD_ENSURE_READY}, got {type(raw).__name__}"
            )
        return dict(raw)

    def call(
        self,
        operation: str,
        *,
        args: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        timeout: float | None = None,
    ) -> CallResult:
        """Invoke a registered runtime operation aligned with the host tick loop."""
        params = {
            "operation": operation,
            "args": dict(args or {}),
            "context": dict(context or {}),
        }
        raw = self._request(METHOD_CALL, params, timeout=timeout)
        return CallResult.from_dict(raw)

    def schedule_terminal(
        self,
        operation: str,
        *,
        args: dict[str, Any] | None = None,
        context: dict[str, Any] | None = None,
        delay_ms: int = 20,
        timeout: float | None = None,
    ) -> TerminalScheduleAck:
        """Request two-phase scheduling for a destructive terminal operation."""
        params = {
            "operation": operation,
            "args": dict(args or {}),
            "context": dict(context or {}),
            "delay_ms": int(delay_ms),
        }
        raw = self._request(METHOD_SCHEDULE_TERMINAL, params, timeout=timeout)
        return TerminalScheduleAck.from_dict(raw)

    def quiesce(
        self,
        duration_ms: int,
        *,
        timeout: float | None = None,
    ) -> dict[str, Any]:
        """Instruct the runtime to enter a quiet sampling window."""
        params = {"duration_ms": int(duration_ms)}
        raw = self._request(METHOD_QUIESCE, params, timeout=timeout)
        if not isinstance(raw, dict):
            raise TickRpcError(f"Expected object from {METHOD_QUIESCE}, got {type(raw).__name__}")
        return dict(raw)

    def wait_for_disconnect(self, *, timeout: float = 5.0) -> bool:
        """Block until the peer closes the transport or ``timeout`` elapses."""
        if self._closed or self._disconnected.is_set():
            return True
        deadline = time.monotonic() + float(timeout)
        while True:
            if self._closed or self._disconnected.is_set():
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            slice_timeout = min(remaining, 0.25)
            acquired = self._io_lock.acquire(timeout=slice_timeout)
            if not acquired:
                continue
            try:
                if self._closed or self._disconnected.is_set():
                    return True
                inner_remaining = deadline - time.monotonic()
                if inner_remaining <= 0:
                    return False
                try:
                    self._transport.recv_message(timeout=inner_remaining)
                except TransportClosedError:
                    self._disconnected.set()
                    return True
                except RpcTimeoutError:
                    return False
            finally:
                self._io_lock.release()

    def close(self) -> None:
        """Close the client and its underlying transport (idempotent)."""
        self._closed = True
        self._disconnected.set()
        self._transport.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()
