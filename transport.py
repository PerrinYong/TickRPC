"""Pure-stdlib TCP length-prefixed and RFC 6455 WebSocket transports for TickRPC."""

from __future__ import annotations

import base64
import contextlib
import hashlib
import hmac
import os
import select
import socket
import ssl
import struct
import threading
import time
from typing import TYPE_CHECKING, Any, Protocol, Self, runtime_checkable
from urllib.parse import urlsplit

from .protocol import (
    DEFAULT_TCP_PORT,
    DEFAULT_WS_PATH,
    MAX_FRAME_BYTES,
    METHOD_HELLO,
    HelloResult,
    RpcTimeoutError,
    TickRpcError,
    TransportClosedError,
    build_request,
    decode_json_message,
    encode_json_message,
    is_jsonrpc_notification,
    parse_jsonrpc_response,
)

if TYPE_CHECKING:
    from .client import TickRpcClient

_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
_MAX_HTTP_HEADER_BYTES = 64 * 1024
_READ_CHUNK_SIZE = 16 * 1024

_OP_CONTINUATION = 0x0
_OP_TEXT = 0x1
_OP_BINARY = 0x2
_OP_CLOSE = 0x8
_OP_PING = 0x9
_OP_PONG = 0xA


@runtime_checkable
class FrameTransport(Protocol):
    """Abstract bidirectional JSON-RPC message frame transport."""

    def send_message(self, payload: dict[str, Any]) -> None: ...

    def recv_message(self, timeout: float | None = None) -> dict[str, Any]: ...

    def close(self) -> None: ...


def _xor_mask(data: bytes, mask: bytes) -> bytes:
    """Apply RFC 6455 4-byte repeating XOR mask to ``data``."""
    length = len(data)
    if length == 0:
        return b""
    full_mask = (mask * ((length + 3) // 4))[:length]
    return (int.from_bytes(data, "big") ^ int.from_bytes(full_mask, "big")).to_bytes(length, "big")


def _compute_ws_accept(sec_websocket_key: str) -> str:
    digest = hashlib.sha1((sec_websocket_key.strip() + _WS_GUID).encode("ascii")).digest()
    return base64.b64encode(digest).decode("ascii")


def encode_tcp_frame(
    payload: dict[str, Any],
    *,
    max_frame_bytes: int = MAX_FRAME_BYTES,
) -> bytes:
    """Encode a JSON-RPC object as a 4-byte big-endian length-prefixed UTF-8 frame."""
    body = encode_json_message(payload)
    if len(body) > max_frame_bytes:
        raise TickRpcError(
            f"Frame payload exceeds MAX_FRAME_BYTES ({len(body)} > {max_frame_bytes})"
        )
    return struct.pack("!I", len(body)) + body


def encode_ws_frame(opcode: int, payload: bytes, *, masked: bool) -> bytes:
    """Encode a single unfragmented RFC 6455 frame."""
    length = len(payload)
    first_byte = 0x80 | (opcode & 0x0F)
    mask_bit = 0x80 if masked else 0x00

    header = bytearray()
    header.append(first_byte)
    if length < 126:
        header.append(mask_bit | length)
    elif length <= 0xFFFF:
        header.append(mask_bit | 126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(mask_bit | 127)
        header.extend(struct.pack("!Q", length))

    if masked:
        mask_key = os.urandom(4)
        header.extend(mask_key)
        return bytes(header) + _xor_mask(payload, mask_key)
    return bytes(header) + payload


def _wait_socket(sock: socket.socket, *, write: bool, deadline: float | None) -> None:
    """Wait for ``sock`` readability/writability without mutating ``sock.settimeout``."""
    if deadline is None:
        timeout: float | None = None
    else:
        timeout = deadline - time.monotonic()
        if timeout <= 0:
            raise RpcTimeoutError(
                "Timed out while writing to socket"
                if write
                else "Timed out while reading from socket"
            )
    try:
        if hasattr(select, "poll"):
            poller = select.poll()
            event_mask = select.POLLOUT if write else select.POLLIN
            poller.register(sock, event_mask)
            timeout_ms = None if timeout is None else max(1, int(timeout * 1000))
            ready: object = poller.poll(timeout_ms)
        else:
            rlist = [] if write else [sock]
            wlist = [sock] if write else []
            r_ready, w_ready, _ = select.select(rlist, wlist, [], timeout)
            ready = w_ready if write else r_ready
    except (OSError, ValueError) as exc:
        raise TransportClosedError(f"Socket closed during I/O wait: {exc}") from exc
    if not ready:
        raise RpcTimeoutError(
            "Timed out while writing to socket" if write else "Timed out while reading from socket"
        )


def _sendall_nonblocking(
    sock: socket.socket,
    data: bytes,
    *,
    deadline: float | None = None,
) -> None:
    """Send all bytes over a non-blocking socket without touching ``sock.settimeout``."""
    view = memoryview(data)
    sent_total = 0
    total_len = len(data)
    while sent_total < total_len:
        try:
            sent = sock.send(view[sent_total:])
        except ssl.SSLWantReadError:
            _wait_socket(sock, write=False, deadline=deadline)
            continue
        except (BlockingIOError, ssl.SSLWantWriteError):
            _wait_socket(sock, write=True, deadline=deadline)
            continue
        except OSError as exc:
            raise TransportClosedError(f"Socket send failed: {exc}") from exc
        if sent <= 0:
            raise TransportClosedError("Socket connection broken during send")
        sent_total += sent


def _ensure_buffered(
    sock: socket.socket,
    buf: bytearray,
    needed: int,
    deadline: float | None,
) -> None:
    """Read from non-blocking ``sock`` until ``len(buf) >= needed`` without popping bytes."""
    while len(buf) < needed:
        try:
            chunk = sock.recv(max(_READ_CHUNK_SIZE, min(needed - len(buf), 65536)))
        except ssl.SSLWantWriteError:
            _wait_socket(sock, write=True, deadline=deadline)
            continue
        except (BlockingIOError, ssl.SSLWantReadError):
            _wait_socket(sock, write=False, deadline=deadline)
            continue
        except OSError as exc:
            raise TransportClosedError(f"Socket read failed: {exc}") from exc
        if not chunk:
            raise TransportClosedError("Transport closed by peer (EOF)")
        buf.extend(chunk)


def _read_until_bytes(
    sock: socket.socket,
    buf: bytearray,
    needed: int,
    deadline: float | None,
) -> bytes:
    """Read until ``buf`` holds at least ``needed`` bytes, then pop and return them."""
    _ensure_buffered(sock, buf, needed, deadline)
    out = bytes(buf[:needed])
    del buf[:needed]
    return out


def _read_http_head(
    sock: socket.socket,
    deadline: float,
) -> tuple[bytes, bytes]:
    """Read an HTTP header block ending in ``\\r\\n\\r\\n`` and return ``(head, leftover)``."""
    buf = bytearray()
    marker = b"\r\n\r\n"
    while True:
        idx = buf.find(marker)
        if idx != -1:
            end = idx + len(marker)
            return bytes(buf[:idx]), bytes(buf[end:])
        if len(buf) > _MAX_HTTP_HEADER_BYTES:
            raise TickRpcError("HTTP handshake headers exceeded maximum size")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RpcTimeoutError("Timed out during WebSocket handshake")
        sock.settimeout(remaining)
        try:
            chunk = sock.recv(4096)
        except TimeoutError as exc:
            raise RpcTimeoutError("Timed out during WebSocket handshake") from exc
        except OSError as exc:
            raise TransportClosedError(f"Handshake socket read failed: {exc}") from exc
        if not chunk:
            raise TransportClosedError("Peer closed socket during WebSocket handshake")
        buf.extend(chunk)


def _parse_http_headers(raw_lines: list[str]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for line in raw_lines:
        if ":" not in line:
            continue
        name, value = line.split(":", 1)
        key = name.strip().lower()
        val = value.strip()
        if key in headers:
            headers[key] = f"{headers[key]}, {val}"
        else:
            headers[key] = val
    return headers


def _header_contains_token(value: str | None, token: str) -> bool:
    if not value:
        return False
    target = token.lower()
    return any(part.strip().lower() == target for part in value.split(","))


def _safe_close_socket(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.shutdown(socket.SHUT_RDWR)
    with contextlib.suppress(OSError):
        sock.close()


def _set_tcp_nodelay(sock: socket.socket) -> None:
    with contextlib.suppress(OSError):
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)


def _format_host_for_url(host: str) -> str:
    if ":" in host and not host.startswith("["):
        return f"[{host}]"
    return host


class TcpFrameTransport:
    """Length-prefixed TCP transport (``4B-BE uint32 length + UTF-8 JSON``)."""

    def __init__(
        self,
        sock: socket.socket,
        *,
        max_frame_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        self._sock = sock
        self._max_frame_bytes = int(max_frame_bytes)
        self._read_buf = bytearray()
        self._pending_length: int | None = None
        self._send_lock = threading.Lock()
        self._recv_lock = threading.Lock()
        self._closed = False
        _set_tcp_nodelay(self._sock)
        self._sock.setblocking(False)

    @classmethod
    def connect(
        cls,
        host: str = "127.0.0.1",
        port: int = DEFAULT_TCP_PORT,
        *,
        connect_timeout: float = 5.0,
        max_frame_bytes: int = MAX_FRAME_BYTES,
    ) -> TcpFrameTransport:
        """Connect to a remote TCP TickRPC listener."""
        try:
            sock = socket.create_connection((host, int(port)), timeout=float(connect_timeout))
        except TimeoutError as exc:
            raise RpcTimeoutError(f"Timed out connecting to tcp://{host}:{port}") from exc
        except OSError as exc:
            raise TransportClosedError(f"Failed connecting to tcp://{host}:{port}: {exc}") from exc
        return cls(sock, max_frame_bytes=max_frame_bytes)

    @property
    def is_closed(self) -> bool:
        return self._closed

    def send_message(self, payload: dict[str, Any]) -> None:
        frame = encode_tcp_frame(payload, max_frame_bytes=self._max_frame_bytes)
        with self._send_lock:
            if self._closed:
                raise TransportClosedError("TCP transport is closed")
            try:
                _sendall_nonblocking(self._sock, frame)
            except TickRpcError:
                self.close()
                raise

    def recv_message(self, timeout: float | None = None) -> dict[str, Any]:
        deadline = None if timeout is None else time.monotonic() + max(0.0, float(timeout))
        with self._recv_lock:
            if self._closed:
                raise TransportClosedError("TCP transport is closed")
            if self._pending_length is None:
                header = _read_until_bytes(self._sock, self._read_buf, 4, deadline)
                (length,) = struct.unpack("!I", header)
                if length <= 0 or length > self._max_frame_bytes:
                    self.close()
                    raise TickRpcError(
                        f"Invalid TCP frame length {length} (max {self._max_frame_bytes})"
                    )
                self._pending_length = length
            length = self._pending_length
            body = _read_until_bytes(self._sock, self._read_buf, length, deadline)
            self._pending_length = None
            return decode_json_message(body)

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        _safe_close_socket(self._sock)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()


class _WsBaseTransport:
    """Shared RFC 6455 frame reader/writer supporting fragmentation and control frames."""

    def __init__(
        self,
        sock: socket.socket,
        *,
        is_client: bool,
        max_frame_bytes: int = MAX_FRAME_BYTES,
        initial_buffer: bytes = b"",
    ) -> None:
        self._sock = sock
        self._is_client = is_client
        self._max_frame_bytes = int(max_frame_bytes)
        self._read_buf = bytearray(initial_buffer)
        self._fragments: list[bytes] = []
        self._fragments_bytes = 0
        self._assembling_text = False
        self._send_lock = threading.Lock()
        self._recv_lock = threading.Lock()
        self._closed = False
        _set_tcp_nodelay(self._sock)
        self._sock.setblocking(False)

    @property
    def is_closed(self) -> bool:
        return self._closed

    def _send_raw_frame(self, opcode: int, payload: bytes) -> None:
        frame = encode_ws_frame(opcode, payload, masked=self._is_client)
        with self._send_lock:
            if self._closed:
                raise TransportClosedError("WebSocket transport is closed")
            try:
                _sendall_nonblocking(self._sock, frame)
            except TickRpcError:
                self.close()
                raise

    def _send_close_best_effort(self, code: int = 1000) -> None:
        try:
            payload = struct.pack("!H", code)
            frame = encode_ws_frame(_OP_CLOSE, payload, masked=self._is_client)
            with self._send_lock:
                if not self._closed:
                    _sendall_nonblocking(
                        self._sock,
                        frame,
                        deadline=time.monotonic() + 0.5,
                    )
        except (TickRpcError, OSError):
            pass

    def send_ping(self, payload: bytes = b"") -> None:
        """Send an RFC 6455 Ping control frame."""
        if len(payload) > 125:
            raise TickRpcError("WebSocket control frame payload must be <= 125 bytes")
        self._send_raw_frame(_OP_PING, payload)

    def send_message(self, payload: dict[str, Any]) -> None:
        body = encode_json_message(payload)
        if len(body) > self._max_frame_bytes:
            raise TickRpcError(
                f"WebSocket message exceeds MAX_FRAME_BYTES ({len(body)} > {self._max_frame_bytes})"
            )
        self._send_raw_frame(_OP_TEXT, body)

    def _read_single_frame(self, deadline: float | None) -> tuple[bool, int, bytes]:
        # Peek at increasing offsets into _read_buf without popping until the entire frame
        # is buffered, guaranteeing zero byte loss on mid-frame RpcTimeoutError.
        _ensure_buffered(self._sock, self._read_buf, 2, deadline)
        b0 = self._read_buf[0]
        b1 = self._read_buf[1]
        offset = 2

        fin = bool(b0 & 0x80)
        opcode = b0 & 0x0F
        masked = bool(b1 & 0x80)
        length = b1 & 0x7F

        if length == 126:
            _ensure_buffered(self._sock, self._read_buf, offset + 2, deadline)
            (length,) = struct.unpack("!H", self._read_buf[offset : offset + 2])
            offset += 2
        elif length == 127:
            _ensure_buffered(self._sock, self._read_buf, offset + 8, deadline)
            (length,) = struct.unpack("!Q", self._read_buf[offset : offset + 8])
            offset += 8

        if opcode >= 0x8 and length > 125:
            self._send_close_best_effort(1002)
            self.close()
            raise TickRpcError(f"Invalid control frame payload length: {length}")
        if length > self._max_frame_bytes:
            self._send_close_best_effort(1009)
            self.close()
            raise TickRpcError(
                f"WebSocket frame exceeds MAX_FRAME_BYTES ({length} > {self._max_frame_bytes})"
            )

        if self._is_client and masked:
            self._send_close_best_effort(1002)
            self.close()
            raise TickRpcError("RFC 6455 violation: server sent masked WebSocket frame")
        if not self._is_client and not masked:
            self._send_close_best_effort(1002)
            self.close()
            raise TickRpcError("RFC 6455 violation: client sent unmasked WebSocket frame")

        if masked:
            _ensure_buffered(self._sock, self._read_buf, offset + 4, deadline)
            mask_key = bytes(self._read_buf[offset : offset + 4])
            offset += 4
        else:
            mask_key = b""

        if length > 0:
            _ensure_buffered(self._sock, self._read_buf, offset + length, deadline)
            payload = bytes(self._read_buf[offset : offset + length])
            offset += length
        else:
            payload = b""

        del self._read_buf[:offset]
        if masked:
            payload = _xor_mask(payload, mask_key)
        return fin, opcode, payload

    def recv_message(self, timeout: float | None = None) -> dict[str, Any]:
        deadline = None if timeout is None else time.monotonic() + max(0.0, float(timeout))

        with self._recv_lock:
            if self._closed:
                raise TransportClosedError("WebSocket transport is closed")
            while True:
                fin, opcode, payload = self._read_single_frame(deadline)

                if opcode == _OP_PING:
                    with contextlib.suppress(TransportClosedError):
                        self._send_raw_frame(_OP_PONG, payload)
                    continue
                if opcode == _OP_PONG:
                    continue
                if opcode == _OP_CLOSE:
                    self._send_close_best_effort(1000)
                    self.close()
                    raise TransportClosedError("WebSocket closed by peer")

                if opcode == _OP_TEXT:
                    if self._assembling_text:
                        self._send_close_best_effort(1002)
                        self.close()
                        raise TickRpcError("Unexpected TEXT frame during fragmented message")
                    if len(payload) > self._max_frame_bytes:
                        self._send_close_best_effort(1009)
                        self.close()
                        raise TickRpcError("Fragmented WebSocket message exceeds MAX_FRAME_BYTES")
                    if fin:
                        return decode_json_message(payload)
                    self._assembling_text = True
                    self._fragments = [payload]
                    self._fragments_bytes = len(payload)
                    continue

                if opcode == _OP_CONTINUATION:
                    if not self._assembling_text:
                        self._send_close_best_effort(1002)
                        self.close()
                        raise TickRpcError("Unexpected CONTINUATION frame")
                    self._fragments_bytes += len(payload)
                    if self._fragments_bytes > self._max_frame_bytes:
                        self._fragments.clear()
                        self._fragments_bytes = 0
                        self._assembling_text = False
                        self._send_close_best_effort(1009)
                        self.close()
                        raise TickRpcError("Fragmented WebSocket message exceeds MAX_FRAME_BYTES")
                    self._fragments.append(payload)
                    if fin:
                        joined = b"".join(self._fragments)
                        self._fragments.clear()
                        self._fragments_bytes = 0
                        self._assembling_text = False
                        return decode_json_message(joined)
                    continue

                if opcode == _OP_BINARY:
                    self._send_close_best_effort(1003)
                    self.close()
                    raise TickRpcError("Unsupported WebSocket BINARY opcode (expected TEXT)")

                self._send_close_best_effort(1002)
                self.close()
                raise TickRpcError(f"Unsupported WebSocket opcode: 0x{opcode:x}")

    def close(self) -> None:
        if self._closed:
            return
        self._send_close_best_effort(1000)
        self._closed = True
        _safe_close_socket(self._sock)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()


class WsClientTransport(_WsBaseTransport):
    """Pure-stdlib RFC 6455 WebSocket client transport."""

    def __init__(
        self,
        sock: socket.socket,
        *,
        max_frame_bytes: int = MAX_FRAME_BYTES,
        initial_buffer: bytes = b"",
    ) -> None:
        super().__init__(
            sock,
            is_client=True,
            max_frame_bytes=max_frame_bytes,
            initial_buffer=initial_buffer,
        )

    @classmethod
    def connect(
        cls,
        ws_url: str,
        *,
        connect_timeout: float = 5.0,
        max_frame_bytes: int = MAX_FRAME_BYTES,
    ) -> WsClientTransport:
        """Perform an RFC 6455 HTTP/1.1 Upgrade handshake and return a client transport."""
        parsed = urlsplit(ws_url)
        if parsed.scheme not in ("ws", "wss"):
            raise TickRpcError(f"Unsupported WebSocket URL scheme: {ws_url!r}")
        if not parsed.hostname:
            raise TickRpcError(f"WebSocket URL missing host: {ws_url!r}")

        host = parsed.hostname
        use_tls = parsed.scheme == "wss"
        port = parsed.port or (443 if use_tls else 80)
        target = parsed.path or "/"
        if parsed.query:
            target = f"{target}?{parsed.query}"

        host_header = _format_host_for_url(host)
        if (use_tls and port != 443) or (not use_tls and port != 80):
            host_header = f"{host_header}:{port}"

        deadline = time.monotonic() + max(0.0, float(connect_timeout))
        try:
            raw_sock = socket.create_connection(
                (host, port), timeout=max(0.01, float(connect_timeout))
            )
            if use_tls:
                context = ssl.create_default_context()
                sock: socket.socket = context.wrap_socket(raw_sock, server_hostname=host)
            else:
                sock = raw_sock
        except TimeoutError as exc:
            raise RpcTimeoutError(f"Timed out connecting to {ws_url}") from exc
        except OSError as exc:
            raise TransportClosedError(f"Failed connecting to {ws_url}: {exc}") from exc

        try:
            sec_key = base64.b64encode(os.urandom(16)).decode("ascii")
            req = (
                f"GET {target} HTTP/1.1\r\n"
                f"Host: {host_header}\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Key: {sec_key}\r\n"
                "Sec-WebSocket-Version: 13\r\n"
                "\r\n"
            ).encode("ascii")
            sock.settimeout(max(0.01, deadline - time.monotonic()))
            sock.sendall(req)

            head, leftover = _read_http_head(sock, deadline)
            lines = head.decode("iso-8859-1").split("\r\n")
            if not lines:
                raise TickRpcError("Empty WebSocket handshake response")
            status_parts = lines[0].split(" ", 2)
            if len(status_parts) < 2 or status_parts[1] != "101":
                raise TickRpcError(f"WebSocket handshake failed: {lines[0]!r}")

            headers = _parse_http_headers(lines[1:])
            if not _header_contains_token(headers.get("upgrade"), "websocket"):
                raise TickRpcError("WebSocket handshake missing 'Upgrade: websocket'")
            if not _header_contains_token(headers.get("connection"), "upgrade"):
                raise TickRpcError("WebSocket handshake missing 'Connection: Upgrade'")
            expected_accept = _compute_ws_accept(sec_key)
            actual_accept = headers.get("sec-websocket-accept", "")
            if not hmac.compare_digest(actual_accept, expected_accept):
                raise TickRpcError("Invalid Sec-WebSocket-Accept value in handshake response")
        except Exception:
            _safe_close_socket(sock)
            raise

        return cls(sock, max_frame_bytes=max_frame_bytes, initial_buffer=leftover)


class _WsServerTransport(_WsBaseTransport):
    """Server-side RFC 6455 WebSocket transport created by :class:`ReverseWsHub`."""

    def __init__(
        self,
        sock: socket.socket,
        *,
        max_frame_bytes: int = MAX_FRAME_BYTES,
        initial_buffer: bytes = b"",
    ) -> None:
        super().__init__(
            sock,
            is_client=False,
            max_frame_bytes=max_frame_bytes,
            initial_buffer=initial_buffer,
        )


def _send_http_error(sock: socket.socket, status: str, message: str) -> None:
    body = message.encode("utf-8")
    resp = (
        f"HTTP/1.1 {status}\r\n"
        "Content-Type: text/plain; charset=utf-8\r\n"
        f"Content-Length: {len(body)}\r\n"
        "Connection: close\r\n"
        "\r\n"
    ).encode("ascii") + body
    try:
        sock.settimeout(1.0)
        sock.sendall(resp)
    except OSError:
        pass


class ReverseWsHub:
    """Pure-stdlib RFC 6455 server accepting outbound connections from sandbox runtimes."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        path: str = DEFAULT_WS_PATH,
        max_frame_bytes: int = MAX_FRAME_BYTES,
    ) -> None:
        self._host = host
        self._configured_port = int(port)
        self._bound_port: int | None = None
        self._path = "/" + path.lstrip("/")
        self._max_frame_bytes = int(max_frame_bytes)
        self._server_sock: socket.socket | None = None
        self._accept_thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._cond = threading.Condition()
        self._pending: list[tuple[_WsServerTransport, HelloResult]] = []
        self._all_transports: list[_WsServerTransport] = []
        self._active_sockets: set[socket.socket] = set()
        self._workers: list[threading.Thread] = []
        self._started = False
        self._closed = False

    @property
    def host(self) -> str:
        return self._host

    @property
    def port(self) -> int:
        return self._configured_port if self._bound_port is None else self._bound_port

    @property
    def ws_url(self) -> str:
        return f"ws://{_format_host_for_url(self._host)}:{self.port}{self._path}"

    def start(self) -> None:
        """Bind the listening socket and start accepting incoming WebSocket peers."""
        with self._cond:
            if self._started and not self._closed:
                return
            self._closed = False
            self._stop_event.clear()
            family = socket.AF_INET6 if ":" in self._host else socket.AF_INET
            server_sock = socket.socket(family, socket.SOCK_STREAM)
            server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            server_sock.bind((self._host, self._configured_port))
            server_sock.listen(64)
            server_sock.settimeout(0.25)
            self._bound_port = int(server_sock.getsockname()[1])
            self._server_sock = server_sock
            self._started = True
            self._accept_thread = threading.Thread(
                target=self._accept_loop,
                name="tickrpc-ws-hub-accept",
                daemon=True,
            )
            self._accept_thread.start()

    def _accept_loop(self) -> None:
        while not self._stop_event.is_set():
            sock = self._server_sock
            if sock is None:
                break
            try:
                client_sock, _addr = sock.accept()
            except TimeoutError:
                continue
            except OSError:
                break

            worker = threading.Thread(
                target=self._handle_inbound,
                args=(client_sock,),
                name="tickrpc-ws-hub-handshake",
                daemon=True,
            )
            with self._cond:
                if self._closed or self._stop_event.is_set():
                    _safe_close_socket(client_sock)
                    break
                self._active_sockets.add(client_sock)
                self._workers = [t for t in self._workers if t.is_alive()]
                self._workers.append(worker)
            worker.start()

    def _handle_inbound(self, client_sock: socket.socket) -> None:
        transport: _WsServerTransport | None = None
        try:
            deadline = time.monotonic() + 5.0
            head, leftover = _read_http_head(client_sock, deadline)
            lines = head.decode("iso-8859-1").split("\r\n")
            if not lines:
                _send_http_error(client_sock, "400 Bad Request", "Empty request")
                _safe_close_socket(client_sock)
                return

            req_parts = lines[0].split(" ", 2)
            if len(req_parts) < 3 or req_parts[0] != "GET":
                _send_http_error(client_sock, "400 Bad Request", "Invalid HTTP method")
                _safe_close_socket(client_sock)
                return

            req_path = urlsplit(req_parts[1]).path
            if req_path != self._path:
                _send_http_error(client_sock, "404 Not Found", f"Unknown path: {req_path}")
                _safe_close_socket(client_sock)
                return

            headers = _parse_http_headers(lines[1:])
            sec_key = headers.get("sec-websocket-key")
            if (
                not sec_key
                or headers.get("sec-websocket-version") != "13"
                or not _header_contains_token(headers.get("upgrade"), "websocket")
                or not _header_contains_token(headers.get("connection"), "upgrade")
            ):
                _send_http_error(
                    client_sock, "400 Bad Request", "Invalid WebSocket upgrade headers"
                )
                _safe_close_socket(client_sock)
                return

            accept_value = _compute_ws_accept(sec_key)
            response = (
                "HTTP/1.1 101 Switching Protocols\r\n"
                "Upgrade: websocket\r\n"
                "Connection: Upgrade\r\n"
                f"Sec-WebSocket-Accept: {accept_value}\r\n"
                "\r\n"
            ).encode("ascii")
            client_sock.settimeout(max(0.1, deadline - time.monotonic()))
            client_sock.sendall(response)

            transport = _WsServerTransport(
                client_sock,
                max_frame_bytes=self._max_frame_bytes,
                initial_buffer=leftover,
            )
            with self._cond:
                self._active_sockets.discard(client_sock)
                if self._closed or self._stop_event.is_set():
                    transport.close()
                    return
                self._all_transports = [t for t in self._all_transports if not t.is_closed]
                self._all_transports.append(transport)

            hello = self._obtain_hello(transport)
            with self._cond:
                if self._closed or self._stop_event.is_set():
                    transport.close()
                    return
                self._pending.append((transport, hello))
                self._cond.notify_all()
        except (TickRpcError, OSError):
            if transport is not None:
                transport.close()
            else:
                _safe_close_socket(client_sock)
        finally:
            with self._cond:
                self._active_sockets.discard(client_sock)

    def _obtain_hello(self, transport: _WsServerTransport) -> HelloResult:
        # Prefer a client-initiated rpc.hello notification; fall back to active rpc.hello query.
        first: dict[str, Any] | None = None
        with contextlib.suppress(RpcTimeoutError):
            first = transport.recv_message(timeout=0.5)

        if (
            first is not None
            and is_jsonrpc_notification(first)
            and first.get("method") == METHOD_HELLO
        ):
            return HelloResult.from_dict(first.get("params", {}))

        req_id = "tickrpc-hub-hello"
        transport.send_message(build_request(req_id, METHOD_HELLO, {}))
        deadline = time.monotonic() + 5.0
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise RpcTimeoutError("Timed out waiting for rpc.hello response")
            msg = transport.recv_message(timeout=remaining)
            if is_jsonrpc_notification(msg) and msg.get("method") == METHOD_HELLO:
                return HelloResult.from_dict(msg.get("params", {}))
            if msg.get("id") == req_id:
                return HelloResult.from_dict(parse_jsonrpc_response(msg, expected_id=req_id))

    @staticmethod
    def _matches_session(hello: HelloResult, session_id: str | None) -> bool:
        if session_id is None:
            return True
        if hello.session_id == session_id:
            return True
        return hello.metadata.get("session_id") == session_id

    def accept_client(
        self,
        *,
        session_id: str | None = None,
        timeout: float = 30.0,
        default_call_timeout: float = 30.0,
    ) -> tuple[TickRpcClient, HelloResult]:
        """Wait for a connected peer matching ``session_id`` and return ``(client, hello)``."""
        from .client import TickRpcClient

        deadline = time.monotonic() + max(0.0, float(timeout))
        with self._cond:
            if not self._started or self._closed:
                raise TickRpcError("ReverseWsHub is not running")
            while True:
                for idx, (transport, hello) in enumerate(self._pending):
                    if transport.is_closed:
                        self._pending.pop(idx)
                        break
                    if self._matches_session(hello, session_id):
                        self._pending.pop(idx)
                        client = TickRpcClient(
                            transport,
                            default_timeout=default_call_timeout,
                            initial_hello=hello,
                        )
                        return client, hello
                else:
                    if self._closed or self._stop_event.is_set():
                        raise TransportClosedError("ReverseWsHub closed while waiting for client")
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        target = f"session_id={session_id!r}" if session_id is not None else "any"
                        raise RpcTimeoutError(
                            f"Timed out waiting for WebSocket client ({target}) after {timeout:.2f}s"
                        )
                    self._cond.wait(timeout=remaining)

    def close(self) -> None:
        """Stop listening and close all in-flight and accepted child transports (idempotent)."""
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._stop_event.set()
            server_sock = self._server_sock
            self._server_sock = None
            pending = list(self._pending)
            self._pending.clear()
            all_transports = list(self._all_transports)
            self._all_transports.clear()
            active_sockets = list(self._active_sockets)
            self._active_sockets.clear()
            accept_thread = self._accept_thread
            self._accept_thread = None
            workers = list(self._workers)
            self._workers.clear()
            self._cond.notify_all()

        if server_sock is not None:
            _safe_close_socket(server_sock)
        for sock in active_sockets:
            _safe_close_socket(sock)
        for transport, _hello in pending:
            transport.close()
        for transport in all_transports:
            transport.close()
        current = threading.current_thread()
        if accept_thread is not None and accept_thread is not current:
            accept_thread.join(timeout=2.0)
        join_deadline = time.monotonic() + 2.0
        for worker in workers:
            if worker is current or not worker.is_alive():
                continue
            worker.join(timeout=max(0.01, join_deadline - time.monotonic()))

    def __enter__(self) -> Self:
        self.start()
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()
