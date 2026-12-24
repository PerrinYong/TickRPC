"""Core protocol constants, exceptions, data models, and JSON-RPC 2.0 helpers."""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

PROTOCOL_VERSION = "tickrpc/v1"
DEFAULT_TCP_PORT = 15009
DEFAULT_WS_PATH = "/tickrpc"
MAX_FRAME_BYTES = 4 * 1024 * 1024

JSONRPC_VERSION = "2.0"

METHOD_HELLO = "rpc.hello"
METHOD_ENSURE_READY = "rpc.ensure_ready"
METHOD_CALL = "rpc.call"
METHOD_SCHEDULE_TERMINAL = "rpc.schedule_terminal"
METHOD_QUIESCE = "rpc.quiesce"

ERR_PARSE_ERROR = -32700
ERR_INVALID_REQUEST = -32600
ERR_METHOD_NOT_FOUND = -32601
ERR_INVALID_PARAMS = -32602
ERR_INTERNAL_ERROR = -32603
ERR_OPERATION_FAILED = -32000

TunnelMode = Literal["none", "adb", "hdc", "iproxy"]


class TickRpcError(Exception):
    """Base exception for all TickRPC protocol, transport, and tunnel errors."""


class RemoteExecutionError(TickRpcError):
    """Raised when the remote runtime returns a JSON-RPC 2.0 error object."""

    def __init__(self, code: int, message: str, data: Any = None) -> None:
        self.code = int(code)
        self.message = str(message)
        self.data = data
        super().__init__(f"RPC error {self.code}: {self.message}")


class TransportClosedError(TickRpcError):
    """Raised when the underlying transport closes or hits EOF."""


class RpcTimeoutError(TickRpcError):
    """Raised when a transport read, connect, or RPC call exceeds its deadline."""


class TunnelError(TickRpcError):
    """Raised when opening or managing a device port-forwarding tunnel fails."""


def _require_mapping(raw: Any, label: str) -> Mapping[str, Any]:
    if not isinstance(raw, Mapping):
        raise TickRpcError(f"Expected mapping for {label}, got {type(raw).__name__}")
    return raw


def _copy_dict(raw: Any, label: str) -> dict[str, Any]:
    if raw is None:
        return {}
    if not isinstance(raw, Mapping):
        raise TickRpcError(f"Expected mapping for {label}, got {type(raw).__name__}")
    return dict(raw)


@dataclass(frozen=True)
class ObservedEvent:
    """Structured event captured by an independent runtime hook during a call."""

    hook: str
    count: int = 1
    kind: str = ""
    frames: int = 0
    message: str = ""
    extra: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "hook": self.hook,
            "count": self.count,
            "kind": self.kind,
            "frames": self.frames,
            "message": self.message,
            "extra": dict(self.extra),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> ObservedEvent:
        data = _require_mapping(raw, "ObservedEvent")
        if "hook" not in data:
            raise TickRpcError("ObservedEvent missing required field 'hook'")
        return cls(
            hook=str(data["hook"]),
            count=int(data.get("count", 1)),
            kind=str(data.get("kind", "")),
            frames=int(data.get("frames", 0)),
            message=str(data.get("message", "")),
            extra=_copy_dict(data.get("extra"), "ObservedEvent.extra"),
        )


@dataclass(frozen=True)
class HelloResult:
    """Identity and capability handshake payload returned by a TickRPC runtime."""

    protocol: str = PROTOCOL_VERSION
    engine: str = "unknown"
    engine_version: str = ""
    platform: str = ""
    session_id: str = ""
    pid: int = 0
    ready: bool = True
    operations: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "protocol": self.protocol,
            "engine": self.engine,
            "engine_version": self.engine_version,
            "platform": self.platform,
            "session_id": self.session_id,
            "pid": self.pid,
            "ready": self.ready,
            "operations": list(self.operations),
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> HelloResult:
        data = _require_mapping(raw, "HelloResult")
        raw_ops = data.get("operations", ())
        if raw_ops is None:
            ops: tuple[str, ...] = ()
        elif isinstance(raw_ops, (list, tuple)):
            ops = tuple(str(item) for item in raw_ops)
        else:
            raise TickRpcError(
                f"Expected sequence for HelloResult.operations, got {type(raw_ops).__name__}"
            )
        return cls(
            protocol=str(data.get("protocol", PROTOCOL_VERSION)),
            engine=str(data.get("engine", "unknown")),
            engine_version=str(data.get("engine_version", "")),
            platform=str(data.get("platform", "")),
            session_id=str(data.get("session_id", "")),
            pid=int(data.get("pid", 0)),
            ready=bool(data.get("ready", True)),
            operations=ops,
            metadata=_copy_dict(data.get("metadata"), "HelloResult.metadata"),
        )


@dataclass(frozen=True)
class CallResult:
    """Structured outcome of an executed ``rpc.call`` operation."""

    status: str = "COMPLETED"
    operation: str = ""
    started_mono_ms: float = 0.0
    completed_mono_ms: float = 0.0
    expected_input: str | None = None
    observed_events: tuple[ObservedEvent, ...] = ()
    return_data: dict[str, Any] = field(default_factory=dict)

    @property
    def duration_ms(self) -> float:
        return max(0.0, self.completed_mono_ms - self.started_mono_ms)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "operation": self.operation,
            "started_mono_ms": self.started_mono_ms,
            "completed_mono_ms": self.completed_mono_ms,
            "expected_input": self.expected_input,
            "observed_events": [event.to_dict() for event in self.observed_events],
            "return_data": dict(self.return_data),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> CallResult:
        data = _require_mapping(raw, "CallResult")
        raw_events = data.get("observed_events", ())
        if raw_events is None:
            events: tuple[ObservedEvent, ...] = ()
        elif isinstance(raw_events, (list, tuple)):
            events = tuple(
                item if isinstance(item, ObservedEvent) else ObservedEvent.from_dict(item)
                for item in raw_events
            )
        else:
            raise TickRpcError(
                f"Expected sequence for CallResult.observed_events, got {type(raw_events).__name__}"
            )
        raw_expected = data.get("expected_input")
        expected_input = None if raw_expected is None else str(raw_expected)
        return cls(
            status=str(data.get("status", "COMPLETED")),
            operation=str(data.get("operation", "")),
            started_mono_ms=float(data.get("started_mono_ms", 0.0)),
            completed_mono_ms=float(data.get("completed_mono_ms", 0.0)),
            expected_input=expected_input,
            observed_events=events,
            return_data=_copy_dict(data.get("return_data"), "CallResult.return_data"),
        )


@dataclass(frozen=True)
class TerminalScheduleAck:
    """Phase-1 acknowledgement sent before a destructive operation executes."""

    status: Literal["TRIGGER_SCHEDULED"] = "TRIGGER_SCHEDULED"
    operation: str = ""
    pid: int = 0
    delay_ms: int = 20
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "operation": self.operation,
            "pid": self.pid,
            "delay_ms": self.delay_ms,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> TerminalScheduleAck:
        data = _require_mapping(raw, "TerminalScheduleAck")
        status = data.get("status")
        if status != "TRIGGER_SCHEDULED":
            raise TickRpcError(
                f"Invalid TerminalScheduleAck status: expected 'TRIGGER_SCHEDULED', got {status!r}"
            )
        return cls(
            status="TRIGGER_SCHEDULED",
            operation=str(data.get("operation", "")),
            pid=int(data.get("pid", 0)),
            delay_ms=int(data.get("delay_ms", 20)),
            metadata=_copy_dict(data.get("metadata"), "TerminalScheduleAck.metadata"),
        )


def build_request(
    request_id: str | int,
    method: str,
    params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 request envelope."""
    payload: dict[str, Any] = {
        "jsonrpc": JSONRPC_VERSION,
        "id": request_id,
        "method": method,
    }
    if params is not None:
        payload["params"] = dict(params)
    return payload


def build_notification(
    method: str,
    params: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 notification envelope (no ``id``)."""
    payload: dict[str, Any] = {
        "jsonrpc": JSONRPC_VERSION,
        "method": method,
    }
    if params is not None:
        payload["params"] = dict(params)
    return payload


def build_result(request_id: str | int | None, result: Any) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 success response envelope."""
    return {
        "jsonrpc": JSONRPC_VERSION,
        "id": request_id,
        "result": result,
    }


def build_error(
    request_id: str | int | None,
    code: int,
    message: str,
    data: Any = None,
) -> dict[str, Any]:
    """Construct a JSON-RPC 2.0 error response envelope."""
    error_obj: dict[str, Any] = {
        "code": int(code),
        "message": str(message),
    }
    if data is not None:
        error_obj["data"] = data
    return {
        "jsonrpc": JSONRPC_VERSION,
        "id": request_id,
        "error": error_obj,
    }


def encode_json_message(payload: Mapping[str, Any]) -> bytes:
    """Serialize a JSON-RPC mapping to compact UTF-8 bytes."""
    if not isinstance(payload, Mapping):
        raise TickRpcError(f"Expected mapping payload, got {type(payload).__name__}")
    try:
        return json.dumps(
            payload,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise TickRpcError(f"Failed to serialize JSON-RPC message: {exc}") from exc


def decode_json_message(raw_bytes: bytes) -> dict[str, Any]:
    """Decode strict UTF-8 bytes into a JSON object dictionary."""
    try:
        text = raw_bytes.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise TickRpcError(f"Invalid UTF-8 frame payload: {exc}") from exc
    try:
        parsed = json.loads(text)
    except ValueError as exc:
        raise TickRpcError(f"Invalid JSON frame payload: {exc}") from exc
    if not isinstance(parsed, dict):
        raise TickRpcError(f"JSON-RPC message must be an object, got {type(parsed).__name__}")
    return parsed


def is_jsonrpc_notification(message: Mapping[str, Any]) -> bool:
    """Return True when ``message`` is a JSON-RPC 2.0 notification."""
    return (
        message.get("jsonrpc") == JSONRPC_VERSION
        and isinstance(message.get("method"), str)
        and "id" not in message
    )


def is_jsonrpc_request(message: Mapping[str, Any]) -> bool:
    """Return True when ``message`` is a JSON-RPC 2.0 request."""
    return (
        message.get("jsonrpc") == JSONRPC_VERSION
        and isinstance(message.get("method"), str)
        and "id" in message
    )


def parse_jsonrpc_response(
    message: Mapping[str, Any],
    expected_id: str | int | None = None,
) -> Any:
    """Validate a JSON-RPC 2.0 response and return ``result`` or raise on error."""
    data = _require_mapping(message, "JSON-RPC response")
    if data.get("jsonrpc") != JSONRPC_VERSION:
        raise TickRpcError(f"Invalid jsonrpc version: {data.get('jsonrpc')!r}")
    if expected_id is not None and data.get("id") != expected_id:
        raise TickRpcError(
            f"Mismatched JSON-RPC response id: expected {expected_id!r}, got {data.get('id')!r}"
        )
    has_error = "error" in data
    has_result = "result" in data
    if has_error and has_result:
        raise TickRpcError("Invalid JSON-RPC response containing both 'result' and 'error'")
    if has_error:
        err = _require_mapping(data["error"], "JSON-RPC error")
        raw_code = err.get("code")
        try:
            code = ERR_INTERNAL_ERROR if raw_code is None else int(raw_code)
        except (TypeError, ValueError) as exc:
            raise TickRpcError(f"Invalid JSON-RPC error code: {raw_code!r}") from exc
        raw_msg = err.get("message")
        msg = "Unknown remote error" if raw_msg is None else str(raw_msg)
        raise RemoteExecutionError(code=code, message=msg, data=err.get("data"))
    if not has_result:
        raise TickRpcError("Invalid JSON-RPC response missing 'result' and 'error'")
    return data["result"]
