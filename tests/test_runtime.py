"""Comprehensive unit tests and static decoupling gates for TickRPC."""

from __future__ import annotations

import ast
import base64
import hashlib
import json
import os
import re
import shutil
import socket
import struct
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from types import SimpleNamespace

import pytest

from tickrpc import (
    DEFAULT_TCP_PORT,
    DEFAULT_WS_PATH,
    ERR_INVALID_REQUEST,
    ERR_METHOD_NOT_FOUND,
    ERR_OPERATION_FAILED,
    ERR_PARSE_ERROR,
    MAX_FRAME_BYTES,
    PROTOCOL_VERSION,
    CallResult,
    HelloResult,
    ObservedEvent,
    PortTunnelManager,
    RemoteExecutionError,
    ReverseWsHub,
    RpcTimeoutError,
    SimulatedTickHost,
    TcpFrameTransport,
    TerminalScheduleAck,
    TickRpcClient,
    TickRpcError,
    TransportClosedError,
    TunnelError,
    TunnelHandle,
    WsClientTransport,
    build_error,
    build_notification,
    build_request,
    build_result,
    decode_json_message,
    encode_json_message,
    is_jsonrpc_notification,
    is_jsonrpc_request,
    parse_jsonrpc_response,
)
from tickrpc.transport import encode_tcp_frame, encode_ws_frame

_TICKRPC_ROOT = Path(__file__).resolve().parent.parent
_WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"


def _ws_server_handshake(conn: socket.socket, *, bad_accept: bool = False) -> bytes:
    buf = bytearray()
    while b"\r\n\r\n" not in buf:
        chunk = conn.recv(4096)
        assert chunk
        buf.extend(chunk)
    idx = buf.index(b"\r\n\r\n")
    head = bytes(buf[:idx]).decode("iso-8859-1")
    leftover = bytes(buf[idx + 4 :])
    key = ""
    for line in head.split("\r\n")[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            if k.strip().lower() == "sec-websocket-key":
                key = v.strip()
    accept = base64.b64encode(hashlib.sha1((key + _WS_GUID).encode("ascii")).digest()).decode(
        "ascii"
    )
    if bad_accept:
        accept = "invalid-accept-token=="
    resp = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n"
        "\r\n"
    ).encode("ascii")
    conn.sendall(resp)
    return leftover


def _recv_raw_ws_frame(conn: socket.socket, buf: bytearray) -> tuple[bool, int, bool, bytes]:
    def read_n(n: int) -> bytes:
        while len(buf) < n:
            chunk = conn.recv(65536)
            if not chunk:
                raise EOFError("socket closed")
            buf.extend(chunk)
        out = bytes(buf[:n])
        del buf[:n]
        return out

    b0, b1 = read_n(2)
    fin = bool(b0 & 0x80)
    opcode = b0 & 0x0F
    masked = bool(b1 & 0x80)
    length = b1 & 0x7F
    if length == 126:
        (length,) = struct.unpack("!H", read_n(2))
    elif length == 127:
        (length,) = struct.unpack("!Q", read_n(8))
    mask_key = read_n(4) if masked else b""
    payload = read_n(length) if length > 0 else b""
    if masked:
        payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
    return fin, opcode, masked, payload


def _start_raw_ws_server(handler):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    srv.listen(4)
    port = srv.getsockname()[1]

    def runner() -> None:
        try:
            conn, _ = srv.accept()
            with conn:
                handler(conn)
        finally:
            srv.close()

    thread = threading.Thread(target=runner, daemon=True)
    thread.start()
    return port, thread


def test_protocol_constants_and_models_roundtrip() -> None:
    assert PROTOCOL_VERSION == "tickrpc/v1"
    assert DEFAULT_TCP_PORT == 15009
    assert DEFAULT_WS_PATH == "/tickrpc"
    assert MAX_FRAME_BYTES == 4 * 1024 * 1024

    event = ObservedEvent(
        hook="engine.log",
        count=2,
        kind="Error",
        frames=7,
        message="boom",
        extra={"tag": "alpha"},
    )
    assert ObservedEvent.from_dict(event.to_dict()) == event

    hello = HelloResult(
        engine="unity",
        engine_version="2022.3",
        platform="Android",
        session_id="sess-01",
        pid=4321,
        ready=True,
        operations=("op.a", "op.b"),
        metadata={"branch": "main"},
    )
    assert HelloResult.from_dict(hello.to_dict()) == hello

    call_res = CallResult(
        status="COMPLETED",
        operation="op.a",
        started_mono_ms=100.5,
        completed_mono_ms=145.75,
        expected_input="marker-123",
        observed_events=(event,),
        return_data={"ok": True},
    )
    assert call_res.duration_ms == pytest.approx(45.25)
    assert CallResult.from_dict(call_res.to_dict()) == call_res
    assert CallResult(started_mono_ms=50.0, completed_mono_ms=10.0).duration_ms == 0.0

    ack = TerminalScheduleAck(operation="crash.now", pid=999, delay_ms=25, metadata={"k": "v"})
    assert TerminalScheduleAck.from_dict(ack.to_dict()) == ack
    with pytest.raises(TickRpcError):
        TerminalScheduleAck.from_dict({"status": "COMPLETED", "operation": "crash.now"})

    err = RemoteExecutionError(-32001, "failed", {"detail": 1})
    assert err.code == -32001
    assert err.message == "failed"
    assert err.data == {"detail": 1}

    req = build_request("r1", "rpc.hello", {"a": 1})
    notif = build_notification("rpc.hello", {"session_id": "s1"})
    assert is_jsonrpc_request(req)
    assert not is_jsonrpc_notification(req)
    assert is_jsonrpc_notification(notif)
    assert not is_jsonrpc_request(notif)
    assert parse_jsonrpc_response(build_result("r1", {"ok": 1}), expected_id="r1") == {"ok": 1}
    with pytest.raises(RemoteExecutionError) as exc_info:
        parse_jsonrpc_response(build_error("r1", ERR_OPERATION_FAILED, "boom", {"x": 2}), "r1")
    assert exc_info.value.code == ERR_OPERATION_FAILED
    assert exc_info.value.data == {"x": 2}
    assert decode_json_message(encode_json_message({"text": "中文-测试"})) == {"text": "中文-测试"}


def test_tcp_sticky_half_frames_timeout_and_oversize() -> None:
    s_client, s_server = socket.socketpair()
    t_client = TcpFrameTransport(s_client)
    t_server = TcpFrameTransport(s_server)
    try:
        # Sticky frames: send 3 length-prefixed frames in one sendall call.
        msgs = [{"idx": i, "text": f"消息-{i}"} for i in range(3)]
        combined = b"".join(encode_tcp_frame(m) for m in msgs)
        s_server.sendall(combined)
        assert [t_client.recv_message(timeout=1.0) for _ in range(3)] == msgs

        # Half frame: send header byte-by-byte and body split mid UTF-8 sequence.
        utf8_frame = encode_tcp_frame({"payload": "多字节中文边界验证🚀"})
        header, body = utf8_frame[:4], utf8_frame[4:]
        s_server.sendall(header[:2])
        with pytest.raises(RpcTimeoutError):
            t_client.recv_message(timeout=0.05)

        def trickle() -> None:
            for b in header[2:]:
                time.sleep(0.01)
                s_server.sendall(bytes([b]))
            for pos in range(0, len(body), 3):
                time.sleep(0.01)
                s_server.sendall(body[pos : pos + 3])

        feeder = threading.Thread(target=trickle, daemon=True)
        feeder.start()
        assert t_client.recv_message(timeout=2.0) == {"payload": "多字节中文边界验证🚀"}
        feeder.join(timeout=1.0)

        # Oversized outgoing payload rejected before sending.
        with pytest.raises(TickRpcError):
            t_client.send_message({"blob": "x" * (MAX_FRAME_BYTES + 16)})

        # Oversized incoming header rejected immediately without buffering body.
        s_server.sendall(struct.pack("!I", MAX_FRAME_BYTES + 1))
        with pytest.raises(TickRpcError, match="Invalid TCP frame length"):
            t_client.recv_message(timeout=1.0)
    finally:
        t_client.close()
        t_server.close()

    # EOF raises TransportClosedError.
    a, b = socket.socketpair()
    transport = TcpFrameTransport(a)
    b.close()
    with pytest.raises(TransportClosedError):
        transport.recv_message(timeout=1.0)
    transport.close()


def test_ws_rfc6455_masking_sizes_fragmentation_and_ping_pong() -> None:
    observed_client_masks: list[bool] = []
    observed_lengths: list[int] = []
    pong_received: list[bytes] = []

    def server(conn: socket.socket) -> None:
        leftover = _ws_server_handshake(conn)
        buf = bytearray(leftover)

        # Expect 3 client messages: <=125B, >126B, >65535B.
        for _ in range(3):
            fin, opcode, masked, payload = _recv_raw_ws_frame(conn, buf)
            assert fin is True
            assert opcode == 0x1
            observed_client_masks.append(masked)
            observed_lengths.append(len(payload))
            # Reply unmasked echoing decoded message.
            conn.sendall(encode_ws_frame(0x1, payload, masked=False))

        # Send a Ping before a fragmented TEXT message (2 chunks + continuation).
        conn.sendall(encode_ws_frame(0x9, b"hb-1", masked=False))
        fin, opcode, masked, payload = _recv_raw_ws_frame(conn, buf)
        assert fin is True and opcode == 0xA and masked is True
        pong_received.append(payload)

        part1 = b'{"frag":"he'
        part2 = b'llo-world"}'
        conn.sendall(bytes([0x01, len(part1)]) + part1)  # FIN=0, TEXT
        conn.sendall(bytes([0x80, len(part2)]) + part2)  # FIN=1, CONTINUATION

        # Send Close frame to trigger TransportClosedError on client.
        conn.sendall(encode_ws_frame(0x8, struct.pack("!H", 1000), masked=False))

    port, thread = _start_raw_ws_server(server)
    with WsClientTransport.connect(f"ws://127.0.0.1:{port}/tickrpc", connect_timeout=2.0) as ws:
        for size in (32, 300, 70_000):
            payload = {"size": size, "data": "A" * size}
            ws.send_message(payload)
            assert ws.recv_message(timeout=3.0) == payload

        # Client receives fragmented text after auto-replying Pong to Ping.
        assert ws.recv_message(timeout=2.0) == {"frag": "hello-world"}

        with pytest.raises(TransportClosedError):
            ws.recv_message(timeout=2.0)

    thread.join(timeout=2.0)
    assert observed_client_masks == [True, True, True]
    assert observed_lengths[0] <= 125
    assert 126 <= observed_lengths[1] <= 65535
    assert observed_lengths[2] > 65535
    assert pong_received == [b"hb-1"]


def test_ws_rejects_bad_accept_and_masked_server_frame() -> None:
    def bad_handshake_server(conn: socket.socket) -> None:
        _ws_server_handshake(conn, bad_accept=True)

    port, thread = _start_raw_ws_server(bad_handshake_server)
    with pytest.raises(TickRpcError, match="Sec-WebSocket-Accept"):
        WsClientTransport.connect(f"ws://127.0.0.1:{port}/tickrpc", connect_timeout=2.0)
    thread.join(timeout=2.0)

    def masked_server(conn: socket.socket) -> None:
        _ws_server_handshake(conn)
        conn.sendall(encode_ws_frame(0x1, b'{"bad":true}', masked=True))

    port2, thread2 = _start_raw_ws_server(masked_server)
    with (
        WsClientTransport.connect(f"ws://127.0.0.1:{port2}/tickrpc", connect_timeout=2.0) as ws,
        pytest.raises(TickRpcError, match="masked"),
    ):
        ws.recv_message(timeout=2.0)
    thread2.join(timeout=2.0)


def test_reverse_ws_hub_session_pairing_and_pull_hello() -> None:
    with ReverseWsHub("127.0.0.1", 0, path="/tickrpc") as hub:
        host_a = SimulatedTickHost(engine="cocos", session_id="sess-a", pid=101, tick_interval_ms=5)
        host_b = SimulatedTickHost(
            engine="laya",
            session_id="",
            pid=202,
            tick_interval_ms=5,
            metadata={"session_id": "sess-b"},
        )
        host_a.register_operation("ping", lambda args, ctx: {"who": "a", "echo": args.get("v")})
        host_b.register_operation("ping", lambda args, ctx: {"who": "b", "echo": args.get("v")})

        # Connect A first, then B, but accept B first to prove session routing never drops A.
        host_a.connect_ws(hub.ws_url)
        host_b.connect_ws(hub.ws_url)
        try:
            client_b, hello_b = hub.accept_client(session_id="sess-b", timeout=3.0)
            client_a, hello_a = hub.accept_client(session_id="sess-a", timeout=3.0)
            with client_a, client_b:
                assert hello_b.pid == 202
                assert hello_b.metadata["session_id"] == "sess-b"
                assert hello_a.pid == 101
                assert hello_a.session_id == "sess-a"
                assert client_b.call("ping", args={"v": 2}).return_data == {"who": "b", "echo": 2}
                assert client_a.call("ping", args={"v": 1}).return_data == {"who": "a", "echo": 1}
        finally:
            host_a.stop()
            host_b.stop()

        # Pull-hello fallback: peer connects without proactive notification.
        def passive_peer() -> None:
            with WsClientTransport.connect(hub.ws_url, connect_timeout=2.0) as ws:
                req = ws.recv_message(timeout=2.0)
                assert req["method"] == "rpc.hello"
                hello_dict = HelloResult(engine="passive", session_id="sess-c", pid=303).to_dict()
                ws.send_message(build_result(req["id"], hello_dict))
                time.sleep(0.2)

        t = threading.Thread(target=passive_peer, daemon=True)
        t.start()
        client_c, hello_c = hub.accept_client(session_id="sess-c", timeout=3.0)
        assert hello_c.engine == "passive" and hello_c.pid == 303
        client_c.close()
        t.join(timeout=2.0)

        # Bad path receives HTTP 404.
        with pytest.raises(TickRpcError, match="404"):
            WsClientTransport.connect(f"ws://127.0.0.1:{hub.port}/wrong", connect_timeout=2.0)


def test_simulated_host_tcp_multitick_and_errors() -> None:
    host = SimulatedTickHost(
        engine="unity",
        engine_version="2022.3",
        platform="WindowsPlayer",
        session_id="tcp-1",
        pid=5001,
        ready=False,
        tick_interval_ms=8.0,
    )

    def sync_op(args: dict, ctx: dict) -> dict:
        return {
            "expected_input": args.get("marker"),
            "observed_events": [
                ObservedEvent(
                    hook="log.callback",
                    count=1,
                    kind="Exception",
                    frames=5,
                    message=str(args.get("marker")),
                ).to_dict()
            ],
            "return_data": {"tag": ctx.get("tag")},
        }

    def multi_tick_op(args: dict, _ctx: dict) -> dict:
        return {"ticks_done": True, "val": args.get("n")}

    def failing_op(_args: dict, _ctx: dict) -> None:
        raise ValueError("bad input value")

    host.register_operation("emit.error", sync_op, ticks=1)
    host.register_operation("async.step", multi_tick_op, ticks=4)
    host.register_operation("boom", failing_op, ticks=1)

    bind_host, bind_port = host.start_tcp("127.0.0.1", 0)
    try:
        with TickRpcClient.connect_tcp(bind_host, bind_port) as client:
            hello = client.hello(client_meta={"runner": "pytest"})
            assert hello.engine == "unity"
            assert hello.pid == 5001
            assert hello.ready is False
            assert client.last_hello == hello

            ready_info = client.ensure_ready(config={"mode": "fast"})
            assert ready_info["ready"] is False
            assert host.last_ready_config == {"mode": "fast"}
            assert client.hello().ready is False

            host.set_ensure_ready_handler(lambda cfg: {"applied_mode": cfg.get("mode")})
            ready_info2 = client.ensure_ready(config={"mode": "fast-2"})
            assert ready_info2 == {"applied_mode": "fast-2", "ready": True}
            assert host.last_ready_config == {"mode": "fast-2"}
            assert client.hello().ready is True

            host.set_ensure_ready_handler(lambda _cfg: {"ready": False, "reason": "cooldown"})
            ready_info3 = client.ensure_ready(config={"mode": "pause"})
            assert ready_info3 == {"ready": False, "reason": "cooldown"}
            assert client.hello().ready is False
            host.set_ready(True)

            sync_res = client.call(
                "emit.error",
                args={"marker": "M-1"},
                context={"tag": "ctx-a"},
            )
            assert sync_res.status == "COMPLETED"
            assert sync_res.expected_input == "M-1"
            assert sync_res.return_data == {"tag": "ctx-a"}
            assert len(sync_res.observed_events) == 1
            assert sync_res.observed_events[0].frames == 5

            ticks_before = host.tick_count
            async_res = client.call("async.step", args={"n": 42})
            ticks_after = host.tick_count
            assert async_res.return_data == {"ticks_done": True, "val": 42}
            assert ticks_after - ticks_before >= 3
            assert async_res.duration_ms >= 15.0

            quiesce_ack = client.quiesce(200)
            assert quiesce_ack["status"] == "QUIESCED"
            assert quiesce_ack["duration_ms"] == 200

            with pytest.raises(RemoteExecutionError) as err_op:
                client.call("boom")
            assert err_op.value.code == ERR_OPERATION_FAILED
            assert "bad input value" in err_op.value.message

            with pytest.raises(RemoteExecutionError) as err_missing:
                client.call("does.not.exist")
            assert err_missing.value.code == ERR_METHOD_NOT_FOUND

            assert client.wait_for_disconnect(timeout=0.1) is False
    finally:
        host.stop()


def test_schedule_terminal_two_phase_and_pid_reconnect() -> None:
    events: list[tuple[str, float]] = []
    triggered = threading.Event()

    def on_trigger(op: str, _args: dict, _ctx: dict) -> None:
        events.append((f"triggered:{op}", time.monotonic()))
        triggered.set()

    host1 = SimulatedTickHost(pid=1111, tick_interval_ms=5.0, on_terminal_trigger=on_trigger)
    host1.register_operation("crash.native", lambda args, ctx: {"kind": args.get("kind")})
    h1, p1 = host1.start_tcp("127.0.0.1", 0)
    try:
        with TickRpcClient.connect_tcp(h1, p1) as client1:
            ack = client1.schedule_terminal("crash.native", args={"kind": "segv"}, delay_ms=40)
            events.append(("ack_received", time.monotonic()))
            assert ack.status == "TRIGGER_SCHEDULED"
            assert ack.pid == 1111
            assert ack.delay_ms == 40
            assert not triggered.is_set()
            assert client1.wait_for_disconnect(timeout=2.0) is True
            assert triggered.wait(timeout=1.0)
    finally:
        host1.stop()

    ack_ts = dict(events)["ack_received"]
    trig_ts = dict(events)["triggered:crash.native"]
    assert ack_ts <= trig_ts

    # Simulate cold-start respawn with a new PID.
    host2 = SimulatedTickHost(pid=2222, tick_interval_ms=5.0)
    h2, p2 = host2.start_tcp("127.0.0.1", 0)
    try:
        with TickRpcClient.connect_tcp(h2, p2) as client2:
            hello2 = client2.hello()
            assert hello2.pid == 2222
    finally:
        host2.stop()

    # Verify the same two-phase flow over reverse WebSocket.
    ws_triggered = threading.Event()
    with ReverseWsHub("127.0.0.1", 0, path="/tickrpc") as hub:
        ws_host = SimulatedTickHost(
            engine="webgl",
            session_id="ws-term",
            pid=3333,
            tick_interval_ms=5.0,
            on_terminal_trigger=lambda _op, _args, _ctx: ws_triggered.set(),
        )
        ws_host.register_operation("abort.now", lambda _args, _ctx: None)
        ws_host.connect_ws(hub.ws_url)
        try:
            with hub.accept_client(session_id="ws-term", timeout=3.0)[0] as ws_client:
                ws_ack = ws_client.schedule_terminal("abort.now", delay_ms=30)
                assert ws_ack.status == "TRIGGER_SCHEDULED"
                assert ws_ack.pid == 3333
                assert not ws_triggered.is_set()
                assert ws_client.wait_for_disconnect(timeout=2.0) is True
                assert ws_triggered.wait(timeout=1.0)
        finally:
            ws_host.stop()


def test_port_tunnel_manager_adb_hdc_iproxy_and_errors() -> None:
    recorded_cmds: list[list[str]] = []
    terminated: list[str] = []

    class FakeProc:
        def __init__(self, label: str) -> None:
            self.label = label
            self._alive = True

        def poll(self):
            return None if self._alive else 0

        def terminate(self) -> None:
            self._alive = False
            terminated.append(self.label)

        def wait(self, timeout: float | None = None) -> int:
            return 0

    def fake_runner(cmd: list[str]):
        recorded_cmds.append(list(cmd))
        if cmd[0] == "adb" and "forward" in cmd and "--remove" not in cmd:
            return SimpleNamespace(returncode=0, stdout="45123\n", stderr="")
        if cmd[0] == "hdc":
            return SimpleNamespace(returncode=0, stdout="Forwardport result:OK\n", stderr="")
        if cmd[0] == "iproxy":
            return FakeProc("iproxy-1")
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    with PortTunnelManager(command_runner=fake_runner) as mgr:
        h_none = mgr.open_tunnel("none", remote_port=15009)
        assert h_none == TunnelHandle("none", "127.0.0.1", 15009, 15009, None)
        assert recorded_cmds == []

        h_adb = mgr.open_tunnel("adb", remote_port=15009, device_id="emulator-5554")
        assert h_adb.local_port == 45123
        assert recorded_cmds[-1] == ["adb", "-s", "emulator-5554", "forward", "tcp:0", "tcp:15009"]

        h_hdc = mgr.open_tunnel("hdc", remote_port=15010, device_id="utid-9")
        assert h_hdc.local_port > 0
        assert recorded_cmds[-1] == [
            "hdc",
            "-t",
            "utid-9",
            "fport",
            f"tcp:{h_hdc.local_port}",
            "tcp:15010",
        ]

        h_iproxy = mgr.open_tunnel("iproxy", remote_port=15011, device_id="udid-xyz")
        assert h_iproxy.local_port > 0
        assert recorded_cmds[-1] == ["iproxy", "-u", "udid-xyz", f"{h_iproxy.local_port}:15011"]

    # LIFO teardown verified.
    assert terminated == ["iproxy-1"]
    assert ["hdc", "-t", "utid-9", "fport", "rm", f"tcp:{h_hdc.local_port}", "tcp:15010"] in (
        recorded_cmds
    )
    assert ["adb", "-s", "emulator-5554", "forward", "--remove", "tcp:45123"] in recorded_cmds

    # Error cases.
    def fail_runner(_cmd: list[str]):
        return SimpleNamespace(returncode=1, stdout="", stderr="device offline")

    mgr_fail = PortTunnelManager(command_runner=fail_runner)
    with pytest.raises(TunnelError, match="device offline"):
        mgr_fail.open_tunnel("adb", remote_port=15009)

    mgr_bad_adb = PortTunnelManager(
        command_runner=lambda _cmd: SimpleNamespace(returncode=0, stdout="not-a-port", stderr="")
    )
    with pytest.raises(TunnelError, match="Unable to parse"):
        mgr_bad_adb.open_tunnel("adb", remote_port=15009)

    with pytest.raises(TunnelError, match="Unsupported tunnel mode"):
        mgr_fail.open_tunnel("invalid")  # type: ignore[arg-type]


def test_tickrpc_static_decoupling_and_runtime_hygiene() -> None:
    stdlib_names = set(sys.stdlib_module_names)

    # Only production modules must be free of third-party dependencies.
    py_files = sorted(_TICKRPC_ROOT.glob("*.py"))
    assert len(py_files) >= 6
    for py_path in py_files:
        tree = ast.parse(py_path.read_text(encoding="utf-8"), filename=str(py_path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    top = alias.name.split(".")[0]
                    assert top in stdlib_names or top == "tickrpc", (
                        f"Non-stdlib import '{alias.name}' in {py_path}"
                    )
            elif isinstance(node, ast.ImportFrom):
                if node.level > 0:
                    continue
                if node.module:
                    top = node.module.split(".")[0]
                    assert top in stdlib_names or top == "tickrpc", (
                        f"Non-stdlib import '{node.module}' in {py_path}"
                    )

    # Runtime error-log self-pollution gate.
    for runtime_file in (_TICKRPC_ROOT / "runtimes").rglob("*"):
        if not runtime_file.is_file():
            continue
        text = runtime_file.read_text(encoding="utf-8")
        assert "Debug.LogError" not in text, f"Debug.LogError in {runtime_file}"
        assert "Debug.LogException" not in text, f"Debug.LogException in {runtime_file}"
        assert "console.error" not in text, f"console.error in {runtime_file}"
        assert (
            "UE_LOG" not in text
            or "Error" not in text
            or not re.search(r"UE_LOG\s*\([^)]*(Error|Fatal)", text)
        ), f"Error/Fatal UE_LOG in {runtime_file}"

    unity_cs = (_TICKRPC_ROOT / "runtimes" / "unity" / "TickRpcHost.cs").read_text(encoding="utf-8")
    assert "Volatile.Read(ref _pendingCount) == 0 && _activeCoroutines == 0" in unity_cs

    # Verify Emscripten __deps & stale-socket guards in Unity WebGL .jslib (TRPC-REV-003).
    jslib_src = (_TICKRPC_ROOT / "runtimes" / "unity" / "TickRpcWebSocket.jslib").read_text(
        encoding="utf-8"
    )
    for fn_name in ("TickRpcWsConnect", "TickRpcWsSend", "TickRpcWsClose", "TickRpcWsGetState"):
        assert f'{fn_name}__deps: ["$TickRpcWsState"]' in jslib_src
    assert "state.socket !== ws" in jslib_src

    # Verify Lua cjson.empty_array_mt metatable binding & stale-socket guard (TRPC-REV-004/009).
    lua_src = (_TICKRPC_ROOT / "runtimes" / "lua" / "tickrpc.lua").read_text(encoding="utf-8")
    assert lua_src.rstrip().endswith("return tickrpc")
    assert "cc.exports" not in lua_src
    assert "cjson_mod.empty_array_mt" in lua_src
    assert lua_src.index('pcall(require, "cjson.safe")') < lua_src.index("local ARRAY_MT =")
    assert "if self._socket ~= ws then" in lua_src

    # Verify Unreal C++ runtime eliminates raw FSocket* in FPendingRequest & tracks terminal tickers (TRPC-REV-002).
    ue_h = (_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.h").read_text(encoding="utf-8")
    ue_cpp = (_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.cpp").read_text(
        encoding="utf-8"
    )
    assert "ReplySocket" not in ue_h
    assert "ReplySocket" not in ue_cpp
    assert "uint64 ConnectionId = 0;" in ue_h
    assert "TerminalTickerHandles" in ue_h
    assert "ServerAliveFlag" in ue_cpp

    # Verify TypeScript delay_ms=0 handling & stale-socket guard (TRPC-REV-009).
    ts_src = (_TICKRPC_ROOT / "runtimes" / "typescript" / "TickRpcAgent.ts").read_text(
        encoding="utf-8"
    )
    assert "Number.isFinite(rawDelay)" in ts_src
    assert "this.socket !== currentSocket" in ts_src

    assert os.path.isfile(_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.h")
    assert os.path.isfile(_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.cpp")
    assert os.path.isfile(_TICKRPC_ROOT / "runtimes" / "typescript" / "TickRpcAgent.ts")
    assert os.path.isfile(_TICKRPC_ROOT / "runtimes" / "unity" / "TickRpcWebSocket.jslib")


def test_ws_partial_frame_and_fragment_timeout_preserve_bytes() -> None:
    """Regression for TRPC-REV-001: mid-frame and inter-fragment timeouts must never drop bytes."""
    from tickrpc.protocol import encode_json_message
    from tickrpc.transport import _OP_CONTINUATION, _OP_TEXT, _WsServerTransport, encode_ws_frame

    s_peer, s_srv = socket.socketpair()
    ws_srv = _WsServerTransport(s_srv)
    try:
        # 1) Mid-frame timeout after receiving only the first 10 bytes of a masked client frame.
        msg1 = {"jsonrpc": "2.0", "id": 101, "result": {"hello": "partial-frame-ok"}}
        full_frame = encode_ws_frame(_OP_TEXT, encode_json_message(msg1), masked=True)
        assert len(full_frame) > 20
        s_peer.sendall(full_frame[:10])
        with pytest.raises(RpcTimeoutError):
            ws_srv.recv_message(timeout=0.05)

        # Send remaining tail bytes — must decode msg1 cleanly with zero stream corruption.
        s_peer.sendall(full_frame[10:])
        assert ws_srv.recv_message(timeout=1.0) == msg1

        # 2) Multi-frame RFC 6455 fragmented message with a timeout between fragment 1 and fragment 2.
        msg2 = {"jsonrpc": "2.0", "id": 102, "result": {"frag": "reassembled-after-timeout"}}
        body2 = encode_json_message(msg2)
        mid = len(body2) // 2
        mask1 = b"\x11\x22\x33\x44"
        mask2 = b"\x55\x66\x77\x88"

        def _masked_frag(fin_bit: int, opcode: int, chunk: bytes, mask: bytes) -> bytes:
            assert len(chunk) < 126
            masked_bytes = bytes(b ^ mask[i % 4] for i, b in enumerate(chunk))
            return bytes([fin_bit | opcode, 0x80 | len(chunk)]) + mask + masked_bytes

        frag1 = _masked_frag(0x00, _OP_TEXT, body2[:mid], mask1)
        frag2 = _masked_frag(0x80, _OP_CONTINUATION, body2[mid:], mask2)

        s_peer.sendall(frag1)
        with pytest.raises(RpcTimeoutError):
            ws_srv.recv_message(timeout=0.05)

        s_peer.sendall(frag2)
        assert ws_srv.recv_message(timeout=1.0) == msg2
    finally:
        ws_srv.close()
        s_peer.close()


def test_reverse_ws_hub_close_tears_down_accepted_and_handshake_sockets() -> None:
    """Regression for TRPC-REV-005 & TRPC-REV-007: hub cleanup, non-blocking duplex, iproxy early exit."""
    from tickrpc.protocol import encode_json_message
    from tickrpc.tunnels import _wait_for_port_ready

    # 1) NaN rejection in encode_json_message.
    with pytest.raises(TickRpcError):
        encode_json_message({"jsonrpc": "2.0", "id": 1, "result": {"bad": float("nan")}})

    # 2) ReverseWsHub.close() closes accepted child transports and aborts stalled handshakes promptly.
    hub = ReverseWsHub(host="127.0.0.1", port=0)
    hub.start()
    stalled_sock: socket.socket | None = None
    ws_client: WsClientTransport | None = None
    try:
        ws_client = WsClientTransport.connect(hub.ws_url)
        ws_client.send_message(
            build_notification(
                "rpc.hello",
                HelloResult(engine="cocos", session_id="hub-close-test").to_dict(),
            )
        )
        accepted_client, _ = hub.accept_client(session_id="hub-close-test", timeout=2.0)

        # Also open a raw TCP connection that stalls mid-HTTP handshake.
        stalled_sock = socket.create_connection(("127.0.0.1", hub.port), timeout=1.0)
        stalled_sock.sendall(b"GET /tickrpc HTTP/1.1\r\nHost: 127.0.0.1\r\n")
        time.sleep(0.05)

        t0 = time.monotonic()
        hub.close()
        close_elapsed = time.monotonic() - t0
        assert close_elapsed < 1.0
        assert accepted_client._transport.is_closed is True  # type: ignore[attr-defined]
        handshake_threads = [
            t.name
            for t in threading.enumerate()
            if t.name == "tickrpc-ws-hub-handshake" and t.is_alive()
        ]
        assert handshake_threads == []
    finally:
        if ws_client is not None:
            ws_client.close()
        if stalled_sock is not None:
            stalled_sock.close()
        hub.close()

    # 3) Concurrent duplex send_message + recv_message(timeout=0.08) never hangs reader.
    s_a, s_b = socket.socketpair()
    t_a = TcpFrameTransport(s_a)
    t_b = TcpFrameTransport(s_b)
    try:
        reader_done = threading.Event()
        reader_err: list[BaseException] = []

        def _reader() -> None:
            try:
                t_a.recv_message(timeout=0.08)
            except BaseException as exc:  # noqa: BLE001
                reader_err.append(exc)
            finally:
                reader_done.set()

        rt = threading.Thread(target=_reader, daemon=True)
        rt.start()
        for idx in range(10):
            t_a.send_message({"jsonrpc": "2.0", "method": "ping", "params": {"i": idx}})
        assert reader_done.wait(timeout=0.8)
        assert len(reader_err) == 1 and isinstance(reader_err[0], RpcTimeoutError)

        # Invalid TCP frame length immediately closes the transport.
        s_b.sendall(struct.pack("!I", 0))
        with pytest.raises(TickRpcError):
            t_a.recv_message(timeout=0.5)
        assert t_a.is_closed is True
    finally:
        t_a.close()
        t_b.close()

    # 4) _wait_for_port_ready exits immediately when iproxy subprocess has already exited.
    dead_proc = SimpleNamespace(poll=lambda: 1)
    t_start = time.monotonic()
    assert _wait_for_port_ready("127.0.0.1", 65530, timeout=5.0, proc=dead_proc) is False
    assert (time.monotonic() - t_start) < 0.5


def test_port_tunnel_manager_subprocess_timeout_and_utf8_encoding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Regression for ARCH-003: explicit timeout=15.0 and UTF-8 replace decoding in _run_command."""
    captured_kwargs: list[dict[str, object]] = []

    def fake_subprocess_run(cmd: list[str], **kwargs: object) -> SimpleNamespace:
        captured_kwargs.append({"cmd": list(cmd), **kwargs})
        return SimpleNamespace(returncode=0, stdout="51234\n", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_subprocess_run)
    mgr_default = PortTunnelManager()
    handle = mgr_default.open_tunnel("adb", remote_port=15009)
    assert handle.local_port == 51234
    assert len(captured_kwargs) == 1
    assert captured_kwargs[0]["timeout"] == 15.0
    assert captured_kwargs[0]["encoding"] == "utf-8"
    assert captured_kwargs[0]["errors"] == "replace"
    monkeypatch.undo()

    # Real executable timeout converts subprocess.TimeoutExpired into TunnelError promptly.
    mgr_timeout = PortTunnelManager(command_timeout=0.2)
    t0 = time.monotonic()
    with pytest.raises(TunnelError, match="timed out"):
        mgr_timeout._run_command([sys.executable, "-c", "import time; time.sleep(5)"])
    assert (time.monotonic() - t0) < 2.0

    # Real executable emitting UTF-8 Chinese + non-UTF-8 bytes never raises UnicodeDecodeError.
    py_snippet = (
        "import sys; "
        "sys.stdout.buffer.write('中文隧道输出:'.encode('utf-8') + b'\\xff\\xfe\\n'); "
        "sys.stderr.buffer.write('设备离线-中文诊断:'.encode('utf-8') + b'\\x80\\xfe\\n'); "
        "sys.exit(1)"
    )
    rc, out, err = mgr_default._run_command([sys.executable, "-c", py_snippet])
    assert rc == 1
    assert "中文隧道输出:" in out
    assert "\ufffd" in out
    assert "设备离线-中文诊断:" in err
    assert "\ufffd" in err


def _send_raw_tcp_bytes(sock: socket.socket, payload: bytes) -> None:
    sock.sendall(struct.pack("!I", len(payload)) + payload)


def _recv_raw_tcp_json(sock: socket.socket, timeout: float = 2.0) -> dict[str, object]:
    sock.settimeout(timeout)
    header = bytearray()
    while len(header) < 4:
        chunk = sock.recv(4 - len(header))
        assert chunk, "Unexpected EOF reading TCP frame header"
        header.extend(chunk)
    (frame_len,) = struct.unpack("!I", bytes(header))
    body = bytearray()
    while len(body) < frame_len:
        chunk = sock.recv(frame_len - len(body))
        assert chunk, "Unexpected EOF reading TCP frame body"
        body.extend(chunk)
    return json.loads(body.decode("utf-8"))


def test_simulator_jsonrpc_error_compliance_and_idle_connection() -> None:
    """Regression for QA-008 & QA-011 on SimulatedTickHost."""
    host = SimulatedTickHost(engine="simulator", session_id="sim-err-1", pid=7777, ready=False)
    host.register_operation("echo", lambda args, _ctx: {"v": args.get("v")})
    bind_host, bind_port = host.start_tcp("127.0.0.1", 0)
    idle_sock: socket.socket | None = None
    raw_sock: socket.socket | None = None
    try:
        # 1) Idle half-open TCP socket never blocks subsequent TickRpcClient connections.
        idle_sock = socket.create_connection((bind_host, bind_port), timeout=1.0)
        with TickRpcClient.connect_tcp(bind_host, bind_port) as client:
            hello = client.hello(timeout=1.0)
            assert hello.pid == 7777
            assert hello.ready is False
            assert client.call("echo", args={"v": "ok"}, timeout=1.0).return_data == {"v": "ok"}

        # 2) Strict JSON-RPC 2.0 error responses (-32700 & -32600) and silent notifications.
        raw_sock = socket.create_connection((bind_host, bind_port), timeout=1.0)

        _send_raw_tcp_bytes(raw_sock, b"{broken-json")
        err_parse = _recv_raw_tcp_json(raw_sock)
        assert err_parse["id"] is None
        assert err_parse["error"]["code"] == ERR_PARSE_ERROR  # type: ignore[index]

        for non_obj in (b"[1, 2, 3]", b"123", b"null"):
            _send_raw_tcp_bytes(raw_sock, non_obj)
            err_non_obj = _recv_raw_tcp_json(raw_sock)
            assert err_non_obj["id"] is None
            assert err_non_obj["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        _send_raw_tcp_bytes(
            raw_sock,
            b'{"jsonrpc":"2.0","id":[1,2],"method":"rpc.hello"}',
        )
        err_bad_id = _recv_raw_tcp_json(raw_sock)
        assert err_bad_id["id"] is None
        assert err_bad_id["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b'{"jsonrpc":"2.0","id":"bad-1"}')
        err_no_method = _recv_raw_tcp_json(raw_sock)
        assert err_no_method["id"] == "bad-1"
        assert err_no_method["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b'{"jsonrpc":"2.0","id":"bad-empty","method":""}')
        err_empty_method = _recv_raw_tcp_json(raw_sock)
        assert err_empty_method["id"] == "bad-empty"
        assert err_empty_method["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b'{"jsonrpc":"2.0"}')
        err_bare = _recv_raw_tcp_json(raw_sock)
        assert err_bare["id"] is None
        assert err_bare["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        # Valid notification (no "id" key) executes silently without emitting a reply frame.
        _send_raw_tcp_bytes(
            raw_sock,
            b'{"jsonrpc":"2.0","method":"rpc.quiesce","params":{"duration_ms":80}}',
        )
        _send_raw_tcp_bytes(
            raw_sock,
            b'{"jsonrpc":"2.0","id":"after-notif","method":"rpc.hello"}',
        )
        after_notif = _recv_raw_tcp_json(raw_sock)
        assert after_notif["id"] == "after-notif"
        assert host.quiesce_until_mono_ms > 0.0
    finally:
        if raw_sock is not None:
            raw_sock.close()
        if idle_sock is not None:
            idle_sock.close()
        host.stop()


def test_unity_csharp_dotnet_build_and_clr_runtime_end_to_end(tmp_path: Path) -> None:
    """Real .NET compilation & CLR E2E gate for TickRpcHost.cs (QA-001, QA-008, QA-010, QA-011)."""
    dotnet_bin = shutil.which("dotnet")
    assert dotnet_bin is not None, "dotnet SDK is required for real C# TickRpcHost compilation gate"

    ver_proc = subprocess.run(
        [dotnet_bin, "--version"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        timeout=15.0,
        check=True,
    )
    major_ver = int(ver_proc.stdout.strip().split(".")[0])
    tfm = f"net{major_ver}.0"

    cs_source = _TICKRPC_ROOT / "runtimes" / "unity" / "TickRpcHost.cs"
    csproj_path = tmp_path / "TickRpcUnityHostGate.csproj"
    harness_path = tmp_path / "UnityRuntimeStubsAndProgram.cs"

    csproj_path.write_text(
        f"""<Project Sdk="Microsoft.NET.Sdk">
  <PropertyGroup>
    <OutputType>Exe</OutputType>
    <TargetFramework>{tfm}</TargetFramework>
    <Nullable>disable</Nullable>
    <ImplicitUsings>disable</ImplicitUsings>
    <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
    <WarningLevel>4</WarningLevel>
    <EnableDefaultCompileItems>false</EnableDefaultCompileItems>
  </PropertyGroup>
  <ItemGroup>
    <Compile Include="{cs_source}" Link="TickRpcHost.cs" />
    <Compile Include="UnityRuntimeStubsAndProgram.cs" />
  </ItemGroup>
</Project>
""",
        encoding="utf-8",
    )

    harness_path.write_text(
        r"""using System;
using System.Collections;
using System.Collections.Generic;
using System.Diagnostics;
using System.Reflection;
using System.Threading;
using TickRpc;
using UnityEngine;

namespace UnityEngine
{
    public enum RuntimePlatform
    {
        WindowsPlayer,
        Android
    }

    public static class Application
    {
        public static string unityVersion => "2022.3.55f1c1";
        public static RuntimePlatform platform => RuntimePlatform.WindowsPlayer;
    }

    public static class Time
    {
        internal static readonly Stopwatch Clock = Stopwatch.StartNew();
        public static int frameCount { get; internal set; }
        public static float realtimeSinceStartup => (float)Clock.Elapsed.TotalSeconds;
    }

    public sealed class Coroutine
    {
    }

    public sealed class WaitForSeconds
    {
        public float Seconds { get; }
        public WaitForSeconds(float seconds)
        {
            Seconds = seconds;
        }
    }

    public sealed class WaitForSecondsRealtime
    {
        public float waitTime { get; }
        public WaitForSecondsRealtime(float time)
        {
            waitTime = time;
        }
    }

    public class MonoBehaviour
    {
        private sealed class ScheduledRoutine
        {
            public IEnumerator Routine;
            public double ResumeAtMs;
            public int ResumeAfterFrame;
        }

        private readonly List<ScheduledRoutine> _routines = new List<ScheduledRoutine>();

        public Coroutine StartCoroutine(IEnumerator routine)
        {
            var handle = new Coroutine();
            if (routine == null)
            {
                return handle;
            }
            var item = new ScheduledRoutine
            {
                Routine = routine,
                ResumeAtMs = 0.0,
                ResumeAfterFrame = 0
            };
            if (AdvanceItem(item))
            {
                _routines.Add(item);
            }
            return handle;
        }

        internal void StepCoroutines()
        {
            double nowMs = Time.Clock.Elapsed.TotalMilliseconds;
            int count = _routines.Count;
            for (int i = 0; i < count && i < _routines.Count; i++)
            {
                ScheduledRoutine item = _routines[i];
                if (nowMs < item.ResumeAtMs || Time.frameCount <= item.ResumeAfterFrame)
                {
                    continue;
                }
                if (!AdvanceItem(item))
                {
                    _routines.RemoveAt(i);
                    i--;
                    count--;
                }
            }
        }

        private static bool AdvanceItem(ScheduledRoutine item)
        {
            if (!item.Routine.MoveNext())
            {
                return false;
            }
            object yielded = item.Routine.Current;
            double nowMs = Time.Clock.Elapsed.TotalMilliseconds;
            if (yielded is WaitForSecondsRealtime wfr)
            {
                item.ResumeAtMs = nowMs + Math.Max(0.0, wfr.waitTime * 1000.0);
                item.ResumeAfterFrame = Time.frameCount;
            }
            else if (yielded is WaitForSeconds wfs)
            {
                item.ResumeAtMs = nowMs + Math.Max(0.0, wfs.Seconds * 1000.0);
                item.ResumeAfterFrame = Time.frameCount;
            }
            else
            {
                item.ResumeAtMs = 0.0;
                item.ResumeAfterFrame = Time.frameCount;
            }
            return true;
        }
    }
}

public static class Program
{
    private static volatile bool _exitRequested;

    public static int Main()
    {
        Console.OutputEncoding = System.Text.Encoding.UTF8;
        int mainTid = Thread.CurrentThread.ManagedThreadId;
        var host = new TickRpcHost();

        MethodInfo awakeMethod = typeof(TickRpcHost).GetMethod(
            "Awake",
            BindingFlags.Instance | BindingFlags.NonPublic);
        MethodInfo updateMethod = typeof(TickRpcHost).GetMethod(
            "Update",
            BindingFlags.Instance | BindingFlags.NonPublic);
        MethodInfo onDestroyMethod = typeof(TickRpcHost).GetMethod(
            "OnDestroy",
            BindingFlags.Instance | BindingFlags.NonPublic);

        awakeMethod?.Invoke(host, null);
        host.Configure(
            sessionId: "unity-clr-session",
            ready: false,
            metadata: new Dictionary<string, object> { { "main_tid", mainTid } });

        host.RegisterOperation("sync.echo", ctx =>
        {
            string msg = ctx.Args.TryGetValue("msg", out object m) && m != null ? m.ToString() : "";
            ctx.ExpectedInput = msg;
            ctx.RecordObservedEvent("unity.log", 1, "Log", 3, msg);
            ctx.ReturnData["echo"] = msg;
            ctx.ReturnData["tid"] = Thread.CurrentThread.ManagedThreadId;
            ctx.ReturnData["main_tid"] = mainTid;
            ctx.ReturnData["frame"] = Time.frameCount;
        });

        host.RegisterOperation("test.configure_ensure_ready", ctx =>
        {
            string mode = ctx.Args.TryGetValue("mode", out object m) && m != null ? m.ToString() : "";
            if (mode == "clear")
            {
                host.SetEnsureReadyHandler(null);
            }
            else if (mode == "false_explicit")
            {
                host.SetEnsureReadyHandler(cfg => new Dictionary<string, object>
                {
                    { "ready", false },
                    { "reason", "warming_up" }
                });
            }
            else if (mode == "omit_ready_key")
            {
                host.SetEnsureReadyHandler(cfg => new Dictionary<string, object>
                {
                    { "booted", true },
                    { "cfg_count", cfg != null ? cfg.Count : 0 }
                });
            }
            ctx.ReturnData["configured_mode"] = mode;
        });

        host.RegisterCoroutine("coro.multi_frame", ctx => MultiFrameRoutine(ctx, mainTid));
        host.RegisterCoroutine("terminal.coro_exit", ctx => TerminalCoroRoutine(ctx, mainTid));

        host.StartTcp("127.0.0.1", 0);
        Console.WriteLine("LISTENING_PORT=" + host.ListeningPort);
        Console.Out.Flush();

        Stopwatch exitWatch = null;
        while (true)
        {
            Time.frameCount++;
            updateMethod?.Invoke(host, null);
            host.StepCoroutines();

            if (_exitRequested)
            {
                if (exitWatch == null)
                {
                    exitWatch = Stopwatch.StartNew();
                }
                else if (exitWatch.ElapsedMilliseconds >= 40)
                {
                    break;
                }
            }
            Thread.Sleep(4);
        }

        onDestroyMethod?.Invoke(host, null);
        return 0;
    }

    private static IEnumerator MultiFrameRoutine(RpcContext ctx, int mainTid)
    {
        int startFrame = Time.frameCount;
        var tids = new List<object> { Thread.CurrentThread.ManagedThreadId };
        yield return null;
        tids.Add(Thread.CurrentThread.ManagedThreadId);
        yield return new WaitForSeconds(0.008f);
        tids.Add(Thread.CurrentThread.ManagedThreadId);
        yield return new WaitForSecondsRealtime(0.008f);
        tids.Add(Thread.CurrentThread.ManagedThreadId);

        string marker = ctx.Args.TryGetValue("marker", out object mk) && mk != null ? mk.ToString() : "co";
        ctx.ExpectedInput = marker;
        ctx.RecordObservedEvent("unity.coroutine", 1, "Coroutine", Time.frameCount - startFrame, marker);
        ctx.ReturnData["frames_elapsed"] = Time.frameCount - startFrame;
        ctx.ReturnData["tids"] = tids;
        ctx.ReturnData["main_tid"] = mainTid;
    }

    private static IEnumerator TerminalCoroRoutine(RpcContext ctx, int mainTid)
    {
        ctx.ReturnData["tid"] = Thread.CurrentThread.ManagedThreadId;
        ctx.ReturnData["main_tid"] = mainTid;
        yield return null;
        _exitRequested = true;
    }
}
""",
        encoding="utf-8",
    )

    build_proc = subprocess.run(
        [dotnet_bin, "build", str(csproj_path), "-c", "Release", "--nologo"],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=60.0,
        check=False,
    )
    combined_build_out = f"{build_proc.stdout}\n{build_proc.stderr}"
    assert build_proc.returncode == 0, f"dotnet build failed:\n{combined_build_out}"
    assert "error CS" not in combined_build_out
    assert "warning CS" not in combined_build_out

    dll_path = tmp_path / "bin" / "Release" / tfm / "TickRpcUnityHostGate.dll"
    assert dll_path.is_file()

    proc = subprocess.Popen(
        [dotnet_bin, str(dll_path)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
    )
    idle_sock1: socket.socket | None = None
    half_sock2: socket.socket | None = None
    raw_sock: socket.socket | None = None
    try:
        assert proc.stdout is not None
        port_line = proc.stdout.readline().strip()
        assert port_line.startswith("LISTENING_PORT="), f"Unexpected startup line: {port_line!r}"
        port = int(port_line.split("=", 1)[1])
        assert 1 <= port <= 65535

        # 1) QA-008: Idle and half-header TCP connections must NOT block subsequent TickRpcClient.
        idle_sock1 = socket.create_connection(("127.0.0.1", port), timeout=1.0)
        time.sleep(0.03)
        half_sock2 = socket.create_connection(("127.0.0.1", port), timeout=1.0)
        half_sock2.sendall(b"\x00\x00")
        time.sleep(0.03)

        t_connect = time.monotonic()
        with TickRpcClient.connect_tcp("127.0.0.1", port, connect_timeout=1.0) as client:
            hello = client.hello(timeout=1.5)
            assert (time.monotonic() - t_connect) < 1.0
            assert hello.protocol == PROTOCOL_VERSION
            assert hello.engine == "unity"
            assert hello.pid == proc.pid
            assert hello.ready is False
            main_tid = int(hello.metadata["main_tid"])

            # 2) QA-010: rpc.ensure_ready state contract with and without custom handler.
            r_unset = client.ensure_ready(config={"step": 1}, timeout=1.5)
            assert r_unset["ready"] is False
            assert client.hello(timeout=1.5).ready is False

            client.call("test.configure_ensure_ready", args={"mode": "false_explicit"}, timeout=1.5)
            r_false = client.ensure_ready(config={"step": 2}, timeout=1.5)
            assert r_false == {"ready": False, "reason": "warming_up"}
            assert client.hello(timeout=1.5).ready is False

            client.call("test.configure_ensure_ready", args={"mode": "omit_ready_key"}, timeout=1.5)
            r_true = client.ensure_ready(config={"step": 3, "extra": "v"}, timeout=1.5)
            assert r_true == {"booted": True, "cfg_count": 2, "ready": True}
            assert client.hello(timeout=1.5).ready is True

            # 3) Sync operation on main thread.
            sync_res = client.call("sync.echo", args={"msg": "同步帧调用-🚀"}, timeout=1.5)
            assert sync_res.status == "COMPLETED"
            assert sync_res.expected_input == "同步帧调用-🚀"
            assert sync_res.return_data["echo"] == "同步帧调用-🚀"
            assert sync_res.return_data["tid"] == main_tid
            assert len(sync_res.observed_events) == 1
            assert sync_res.observed_events[0].frames == 3

            # 4) Multi-frame IEnumerator coroutine operation on main thread.
            coro_res = client.call("coro.multi_frame", args={"marker": "CORO-4F"}, timeout=3.0)
            assert coro_res.expected_input == "CORO-4F"
            assert int(coro_res.return_data["frames_elapsed"]) >= 3
            assert coro_res.return_data["tids"] == [main_tid, main_tid, main_tid, main_tid]

            # 5) Multi-threaded concurrent calls serialized safely onto C# main thread.
            def _invoke_one(idx: int) -> tuple[int, str, int]:
                res = client.call("sync.echo", args={"msg": f"并发-{idx}-🧪"}, timeout=3.0)
                return idx, str(res.return_data["echo"]), int(res.return_data["tid"])

            with ThreadPoolExecutor(max_workers=12) as pool:
                futures = [pool.submit(_invoke_one, i) for i in range(60)]
                for i, fut in enumerate(futures):
                    got_idx, got_echo, got_tid = fut.result(timeout=5.0)
                    assert got_idx == i
                    assert got_echo == f"并发-{i}-🧪"
                    assert got_tid == main_tid

        # 6) Raw TCP sticky frames, UTF-8 Emoji 3-byte split frames, and QA-011 JSON-RPC 2.0 errors.
        raw_sock = socket.create_connection(("127.0.0.1", port), timeout=1.5)

        sticky_frames = b"".join(
            encode_tcp_frame(
                build_request(
                    f"st-{i}", "rpc.call", {"operation": "sync.echo", "args": {"msg": f"S{i}"}}
                )
            )
            for i in range(5)
        )
        raw_sock.sendall(sticky_frames)
        sticky_replies = [_recv_raw_tcp_json(raw_sock, timeout=2.0) for _ in range(5)]
        assert [r["id"] for r in sticky_replies] == [f"st-{i}" for i in range(5)]
        assert [r["result"]["return_data"]["echo"] for r in sticky_replies] == [  # type: ignore[index]
            f"S{i}" for i in range(5)
        ]

        emoji_text = "跨UTF8中文与Emoji四字节拆包边界🚀🎯🧪🎉"
        split_frame = encode_tcp_frame(
            build_request(
                "split-utf8", "rpc.call", {"operation": "sync.echo", "args": {"msg": emoji_text}}
            )
        )
        for offset in range(0, len(split_frame), 3):
            raw_sock.sendall(split_frame[offset : offset + 3])
            time.sleep(0.001)
        split_reply = _recv_raw_tcp_json(raw_sock, timeout=3.0)
        assert split_reply["id"] == "split-utf8"
        assert split_reply["result"]["return_data"]["echo"] == emoji_text  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b"{malformed-json")
        cs_parse_err = _recv_raw_tcp_json(raw_sock, timeout=2.0)
        assert cs_parse_err["id"] is None
        assert cs_parse_err["error"]["code"] == ERR_PARSE_ERROR  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b"[1, 2]")
        cs_arr_err = _recv_raw_tcp_json(raw_sock, timeout=2.0)
        assert cs_arr_err["id"] is None
        assert cs_arr_err["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        _send_raw_tcp_bytes(raw_sock, b'{"jsonrpc":"2.0","id":"cs-missing-method"}')
        cs_method_err = _recv_raw_tcp_json(raw_sock, timeout=2.0)
        assert cs_method_err["id"] == "cs-missing-method"
        assert cs_method_err["error"]["code"] == ERR_INVALID_REQUEST  # type: ignore[index]

        # Valid notification without "id" key must not emit any response frame.
        _send_raw_tcp_bytes(
            raw_sock,
            b'{"jsonrpc":"2.0","method":"rpc.quiesce","params":{"duration_ms":30}}',
        )
        _send_raw_tcp_bytes(
            raw_sock, b'{"jsonrpc":"2.0","id":"cs-after-notif","method":"rpc.hello"}'
        )
        cs_after_notif = _recv_raw_tcp_json(raw_sock, timeout=2.0)
        assert cs_after_notif["id"] == "cs-after-notif"
        raw_sock.close()
        raw_sock = None

        # 7) Two-phase schedule_terminal (exercising ExecuteTerminalAfterDelay coroutine path).
        with TickRpcClient.connect_tcp("127.0.0.1", port, connect_timeout=1.0) as term_client:
            ack = term_client.schedule_terminal("terminal.coro_exit", delay_ms=30, timeout=2.0)
            assert ack.status == "TRIGGER_SCHEDULED"
            assert ack.operation == "terminal.coro_exit"
            assert ack.pid == proc.pid
            assert term_client.wait_for_disconnect(timeout=3.0) is True

        assert proc.wait(timeout=5.0) == 0
    finally:
        for s in (raw_sock, half_sock2, idle_sock1):
            if s is not None:
                s.close()
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=3.0)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()


def test_typescript_tsc_strict_nodom_dom_and_node_reverse_ws_end_to_end(tmp_path: Path) -> None:
    """Real tsc (no-DOM & DOM) + Node v22 E2E gate for TickRpcAgent.ts (QA-007, QA-010, QA-011)."""
    tsc_bin = shutil.which("tsc")
    node_bin = shutil.which("node")
    assert tsc_bin is not None, "tsc is required for TypeScript strict compilation gate"
    assert node_bin is not None, "node is required for TypeScript runtime E2E gate"

    ts_source = _TICKRPC_ROOT / "runtimes" / "typescript" / "TickRpcAgent.ts"

    # 1) Strict typecheck WITHOUT DOM library (MiniGame / JSB standard config) and WITH DOM library.
    for label, libs in (("nodom", ["es2022"]), ("dom", ["es2022", "dom"])):
        tsconfig_check = tmp_path / f"tsconfig_{label}.json"
        tsconfig_check.write_text(
            json.dumps(
                {
                    "compilerOptions": {
                        "noEmit": True,
                        "strict": True,
                        "target": "es2022",
                        "module": "es2022",
                        "lib": libs,
                        "types": [],
                    },
                    "files": [str(ts_source)],
                }
            ),
            encoding="utf-8",
        )
        res = subprocess.run(
            [tsc_bin, "-p", str(tsconfig_check)],
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=30.0,
            check=False,
        )
        assert res.returncode == 0, f"tsc ({label}) failed:\n{res.stdout}\n{res.stderr}"
        assert res.stdout.strip() == ""

    # 2) Compile TickRpcAgent.ts to ES2022 JS module in tmp_path (strict, zero DOM).
    out_dir = tmp_path / "dist"
    tsconfig_emit = tmp_path / "tsconfig_emit.json"
    tsconfig_emit.write_text(
        json.dumps(
            {
                "compilerOptions": {
                    "noEmit": False,
                    "outDir": str(out_dir),
                    "strict": True,
                    "target": "es2022",
                    "module": "es2022",
                    "lib": ["es2022"],
                    "types": [],
                },
                "files": [str(ts_source)],
            }
        ),
        encoding="utf-8",
    )
    emit_res = subprocess.run(
        [tsc_bin, "-p", str(tsconfig_emit)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=30.0,
        check=False,
    )
    assert emit_res.returncode == 0, f"tsc emit failed:\n{emit_res.stdout}\n{emit_res.stderr}"
    compiled_mjs = out_dir / "TickRpcAgent.mjs"
    (out_dir / "TickRpcAgent.js").replace(compiled_mjs)

    # 3) Run real Node v22 subprocess verifying binary UTF-8 decoding (TextDecoder + fallback) & ReverseWsHub E2E.
    runner_mjs = tmp_path / "run_agent.mjs"
    runner_mjs.write_text(
        """import assert from "node:assert/strict";
import process from "node:process";
import { TickRpcAgent, CocosTickRpcAgent, LayaTickRpcAgent, decodeIncomingData } from "./dist/TickRpcAgent.mjs";

// Exercise both adapters without loading either engine. Frame callbacks remain queued
// until the host advances, and a replaced connection must discard its queued work.
for (const engine of ["cocos", "laya"]) {
  const frames = [];
  const timers = [];
  const sent = [];
  let socket;
  const previous = globalThis.wx;
  globalThis.wx = {
    connectSocket() {
      socket = {
        onOpen(cb) { this.open = cb; }, onMessage(cb) { this.receive = cb; },
        onClose(cb) { this.end = cb; }, onError() {}, close() { this.end(); },
        send({ data }) { sent.push(JSON.parse(data)); }
      };
      return socket;
    }
  };
  const host = engine === "cocos" ? new CocosTickRpcAgent({
    scheduleOnce(fn, seconds) {
      if (!seconds) frames.push(fn);
      else timers.push([seconds * 1000, fn]);
    }
  }) : new LayaTickRpcAgent({
    frameOnce(n, caller, fn) { assert.equal(n, 1); frames.push(fn); },
    once(ms, caller, fn) { timers.push([ms, fn]); }
  });
  let calls = 0;
  host.registerOperation("play", () => ({ calls: ++calls }));
  const connect = () => { host.connect("ws://local"); socket.open(); };
  const request = method => socket.receive({ data: JSON.stringify({
    jsonrpc: "2.0", id: 1, method, params: { operation: "play", delay_ms: 25 }
  })});
  connect();
  assert.equal(sent.at(-1).params.engine, engine);
  request("rpc.call");
  connect();
  assert.equal(frames.length, 1);
  frames.shift()();
  assert.equal(calls, 0);
  request("rpc.call");
  assert.equal(calls, 0);
  frames.shift()();
  await Promise.resolve();
  assert.equal(sent.at(-1).result.return_data.calls, 1);
  request("rpc.schedule_terminal");
  frames.shift()();
  assert.equal(sent.at(-1).result.status, "TRIGGER_SCHEDULED");
  assert.equal(calls, 1);
  const [delay, fire] = timers.shift();
  assert.equal(delay, 25);
  fire();
  await new Promise(resolve => setTimeout(resolve, 0));
  assert.equal(calls, 2);
  assert.equal(host.isConnected, false);
  if (previous === undefined) delete globalThis.wx;
  else globalThis.wx = previous;
}

const sample = "小游戏二进制帧UTF8解码验证-🚀🎯🧪";
const rawBytes = Buffer.from(sample, "utf8");
const padded = new Uint8Array(rawBytes.length + 6);
padded.set(rawBytes, 3);
const slicedView = padded.subarray(3, 3 + rawBytes.length);
const exactAb = rawBytes.buffer.slice(rawBytes.byteOffset, rawBytes.byteOffset + rawBytes.byteLength);
const dataView = new DataView(padded.buffer, 3, rawBytes.length);

// Verify with globalThis.TextDecoder present.
assert.equal(decodeIncomingData(sample), sample);
assert.equal(decodeIncomingData(exactAb), sample);
assert.equal(decodeIncomingData(slicedView), sample);
assert.equal(decodeIncomingData(dataView), sample);
assert.equal(decodeIncomingData(12345), null);

// Verify pure-TypeScript UTF-8 fallback when globalThis.TextDecoder is absent.
const savedDecoder = globalThis.TextDecoder;
delete globalThis.TextDecoder;
try {
  assert.equal(decodeIncomingData(exactAb), sample);
  assert.equal(decodeIncomingData(slicedView), sample);
  assert.equal(decodeIncomingData(dataView), sample);
} finally {
  globalThis.TextDecoder = savedDecoder;
}

const wsUrl = process.argv[2];
const agent = new TickRpcAgent({
  engine: "cocos",
  engineVersion: "3.8.7",
  platform: "wechat-minigame",
  sessionId: "ts-node-e2e",
  pid: process.pid,
  ready: false,
  metadata: { runtime: "node22" },
});

agent.registerOperation("sync.ping", (ctx) => {
  const text = String(ctx.args.text ?? "");
  ctx.expectedInput = text;
  ctx.recordObservedEvent({ hook: "js.console", count: 1, kind: "Error", frames: 2, message: text });
  return { echoed: text };
});

agent.registerOperation("async.delay", async (ctx) => {
  await new Promise((resolve) => setTimeout(resolve, 15));
  return { done: true, n: ctx.args.n };
});

agent.registerOperation("test.set_ensure_ready", (ctx) => {
  const mode = String(ctx.args.mode ?? "");
  if (mode === "false") {
    agent.setEnsureReadyHandler(async () => ({ ready: false, stage: "loading" }));
  } else if (mode === "omit_ready") {
    agent.setEnsureReadyHandler(async (cfg) => ({ initialized: true, env: cfg.env ?? null }));
  } else {
    agent.setEnsureReadyHandler(undefined);
  }
  return { mode };
});

let shouldExit = false;
agent.registerOperation("terminal.exit", () => {
  shouldExit = true;
});

agent.connect(wsUrl);

const timer = setInterval(() => {
  if (shouldExit && !agent.isConnected) {
    clearInterval(timer);
    process.exit(0);
  }
}, 10);
""",
        encoding="utf-8",
    )

    with ReverseWsHub("127.0.0.1", 0, path="/tickrpc") as hub:
        node_proc = subprocess.Popen(
            [node_bin, str(runner_mjs), hub.ws_url],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        try:
            client, hello = hub.accept_client(session_id="ts-node-e2e", timeout=5.0)
            with client:
                assert hello.engine == "cocos"
                assert hello.engine_version == "3.8.7"
                assert hello.pid == node_proc.pid
                assert hello.ready is False

                # QA-010: ensure_ready without custom handler does NOT flip ready=false to true.
                er0 = client.ensure_ready(config={"env": "dev"}, timeout=2.0)
                assert er0["ready"] is False
                assert client.hello(timeout=2.0).ready is False

                client.call("test.set_ensure_ready", args={"mode": "false"}, timeout=2.0)
                er1 = client.ensure_ready(config={"env": "dev"}, timeout=2.0)
                assert er1 == {"ready": False, "stage": "loading"}
                assert client.hello(timeout=2.0).ready is False

                client.call("test.set_ensure_ready", args={"mode": "omit_ready"}, timeout=2.0)
                er2 = client.ensure_ready(config={"env": "staging"}, timeout=2.0)
                assert er2 == {"initialized": True, "env": "staging", "ready": True}
                assert client.hello(timeout=2.0).ready is True

                # Sync & async operations.
                ping_res = client.call("sync.ping", args={"text": "小游戏端到端-🚀"}, timeout=2.0)
                assert ping_res.expected_input == "小游戏端到端-🚀"
                assert ping_res.return_data == {"echoed": "小游戏端到端-🚀"}
                assert len(ping_res.observed_events) == 1

                async_res = client.call("async.delay", args={"n": 99}, timeout=2.0)
                assert async_res.return_data == {"done": True, "n": 99}

                # Binary WebSocket frame (opcode 0x2) decoded via decodeIncomingData in live Node agent.
                ws_transport = client._transport  # type: ignore[attr-defined]
                raw_ws_sock: socket.socket = ws_transport._sock
                bin_req = encode_json_message(
                    build_request(
                        "bin-frame-1",
                        "rpc.call",
                        {"operation": "sync.ping", "args": {"text": "二进制WS帧-🎯"}},
                    )
                )
                raw_ws_sock.sendall(encode_ws_frame(0x2, bin_req, masked=False))
                bin_resp = ws_transport.recv_message(timeout=2.0)
                assert bin_resp["id"] == "bin-frame-1"
                assert bin_resp["result"]["return_data"] == {"echoed": "二进制WS帧-🎯"}

                # QA-011: JSON-RPC 2.0 error responses (-32700 & -32600) and silent notifications.
                raw_ws_sock.sendall(encode_ws_frame(0x1, b"{bad-ws-json", masked=False))
                ts_parse_err = ws_transport.recv_message(timeout=2.0)
                assert ts_parse_err["id"] is None
                assert ts_parse_err["error"]["code"] == ERR_PARSE_ERROR

                raw_ws_sock.sendall(encode_ws_frame(0x1, b"[1, 2, 3]", masked=False))
                ts_arr_err = ws_transport.recv_message(timeout=2.0)
                assert ts_arr_err["id"] is None
                assert ts_arr_err["error"]["code"] == ERR_INVALID_REQUEST

                raw_ws_sock.sendall(
                    encode_ws_frame(0x1, b'{"jsonrpc":"2.0","id":"ts-bad-1"}', masked=False)
                )
                ts_method_err = ws_transport.recv_message(timeout=2.0)
                assert ts_method_err["id"] == "ts-bad-1"
                assert ts_method_err["error"]["code"] == ERR_INVALID_REQUEST

                raw_ws_sock.sendall(
                    encode_ws_frame(
                        0x1,
                        b'{"jsonrpc":"2.0","method":"rpc.quiesce","params":{"duration_ms":25}}',
                        masked=False,
                    )
                )
                raw_ws_sock.sendall(
                    encode_ws_frame(
                        0x1,
                        b'{"jsonrpc":"2.0","id":"ts-after-notif","method":"rpc.hello"}',
                        masked=False,
                    )
                )
                ts_after_notif = ws_transport.recv_message(timeout=2.0)
                assert ts_after_notif["id"] == "ts-after-notif"

                # Two-phase terminal scheduling & clean Node exit.
                ack = client.schedule_terminal("terminal.exit", delay_ms=25, timeout=2.0)
                assert ack.status == "TRIGGER_SCHEDULED"
                assert ack.pid == node_proc.pid
                assert client.wait_for_disconnect(timeout=3.0) is True

            assert node_proc.wait(timeout=5.0) == 0
        finally:
            if node_proc.poll() is None:
                node_proc.kill()
                node_proc.wait(timeout=3.0)
            if node_proc.stdout is not None:
                node_proc.stdout.close()
            if node_proc.stderr is not None:
                node_proc.stderr.close()


def test_lua_and_unreal_hardening_contracts() -> None:
    """Contract gate for Unreal C++ thread decoupling & Lua UTF-8 / JSON-RPC 2.0 compliance."""
    ue_h = (_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.h").read_text(encoding="utf-8")
    ue_cpp = (_TICKRPC_ROOT / "runtimes" / "unreal" / "TickRpcServer.cpp").read_text(
        encoding="utf-8"
    )
    assert "class FClientReaderRunnable;" in ue_h
    assert "ReaderSessions" in ue_h
    assert "bool bHasId = false;" in ue_h
    assert "bool bAllowNullId = false" in ue_h
    assert "ErrParseError = -32700" in ue_cpp
    assert 'TEXT("TickRpc-Recv-%llu")' in ue_cpp
    assert "Reader->Thread->WaitForCompletion();" in ue_cpp
    assert "SendError(BadReq, ErrParseError," in ue_cpp
    assert "SendError(MissingMethodReq, ErrInvalidRequest," in ue_cpp
    assert "ReadyField->Type == EJson::Boolean" in ue_cpp

    lua_src = (_TICKRPC_ROOT / "runtimes" / "lua" / "tickrpc.lua").read_text(encoding="utf-8")
    assert 'code < 128 and string_char(code) or "?"' not in lua_src
    assert "local function codepoint_to_utf8(cp)" in lua_src
    assert "0x10000 + (code - 0xD800) * 0x400 + (low - 0xDC00)" in lua_src
    assert "local ERR_PARSE_ERROR = -32700" in lua_src
    assert "local JSON_NULL =" in lua_src
    assert "self:_send_error(JSON_NULL, ERR_PARSE_ERROR," in lua_src
    assert (
        "self:_send_error(req_id, ERR_INVALID_REQUEST, \"Missing or invalid JSON-RPC 'method'\", nil, true)"
        in lua_src
    )
    assert 'if type(ready_val) == "boolean" then' in lua_src

    # CR-007: Unreal C++ Start/StopServer lifecycle ordering & atomic increment-before-enqueue invariants.
    start_body = ue_cpp.split("bool FTickRpcServer::Start(", 1)[1].split(
        "void FTickRpcServer::StopServer()", 1
    )[0]
    assert "if (AcceptThread == nullptr)" in start_body
    assert "StopServer();" in start_body
    assert start_body.index("if (AcceptThread == nullptr)") < start_body.index("LISTENING tcp://")

    stop_body = ue_cpp.split("void FTickRpcServer::StopServer()", 1)[1].split(
        "void FTickRpcServer::Stop()", 1
    )[0]
    idx_running_false = stop_body.index("bRunning.exchange(false")
    idx_join_accept = stop_body.index("AcceptThread->WaitForCompletion();")
    idx_delete_accept = stop_body.index("delete AcceptThread;")
    idx_close_listen = stop_body.index("ListenSocket->Close();")
    idx_destroy_listen = stop_body.index("SocketSub->DestroySocket(ListenSocket);")
    assert (
        idx_running_false
        < idx_join_accept
        < idx_delete_accept
        < idx_close_listen
        < idx_destroy_listen
    )

    recv_body = ue_cpp.split("void FTickRpcServer::ReceiveClientLoop(", 1)[1].split(
        "bool FTickRpcServer::OnGameThreadTick(", 1
    )[0]
    assert recv_body.index(
        "PendingCount.fetch_add(1, std::memory_order_relaxed);"
    ) < recv_body.index("InboundQueue.Enqueue(MoveTemp(Req));")

    unity_cs = (_TICKRPC_ROOT / "runtimes" / "unity" / "TickRpcHost.cs").read_text(encoding="utf-8")
    cs_enqueue_body = unity_cs.split("public void EnqueueJsonMessage(", 1)[1].split(
        "private static void SendResult(", 1
    )[0]
    assert cs_enqueue_body.index("Interlocked.Increment(ref _pendingCount);") < (
        cs_enqueue_body.index("_inboundQueue.Enqueue(")
    )


@pytest.mark.parametrize("symbol", ["TICKRPC_CORE_ONLY", "UNITY_WEBGL"])
def test_csharp_session_build_variants(tmp_path: Path, symbol: str) -> None:
    """No Unity assembly in a custom host, no TCP transport required for WebGL."""
    sdk = subprocess.check_output(["dotnet", "--version"], text=True, timeout=15).split(".")[0]
    shutil.copyfile(_TICKRPC_ROOT / "runtimes/unity/TickRpcHost.cs", tmp_path / "TickRpcHost.cs")
    (tmp_path / "Adapter.csproj").write_text(
        f"""<Project Sdk="Microsoft.NET.Sdk">
      <PropertyGroup>
        <TargetFramework>net{sdk}.0</TargetFramework>
        <OutputType>Exe</OutputType>
        <TreatWarningsAsErrors>true</TreatWarningsAsErrors>
        <DefineConstants>{symbol}</DefineConstants>
      </PropertyGroup>
    </Project>""",
        encoding="utf8",
    )
    (tmp_path / "Adapter.cs").write_text(
        r"""
using System;
using System.Collections;
using System.Text.Json;
using TickRpc;
#if UNITY_WEBGL
namespace UnityEngine {
    public class MonoBehaviour {
        public MonoBehaviour gameObject => this;
        public string name => "host";
        public void StartCoroutine(IEnumerator routine) {}
    }
    public class WaitForSecondsRealtime { public WaitForSecondsRealtime(float s) {} }
    public static class Application {
        public static string unityVersion => "test";
        public static string platform => "webgl";
    }
}
#endif

sealed class TestSession : TickRpcSession {
    protected override string EngineName => "headless";
    protected override string EngineVersion => "1";
    protected override string PlatformName => "local";
    protected override object WaitForDelay(int ms) => ms;
    protected override void StartRoutine(IEnumerator task) => throw new Exception();
    public override void StopTransport() {}

    public static void Main() {
        var session = new TestSession();
        session.Configure("isolated");
        var hello = JsonDocument.Parse(session.BuildHelloNotification()).RootElement;
        if (hello.GetProperty("params").GetProperty("engine").GetString() != "headless")
            throw new Exception("hello");
        int calls = 0;
        string result = null;
        session.RegisterOperation("step", ctx => ctx.ReturnData["count"] = ++calls);
        session.EnqueueJsonMessage(@"{""jsonrpc"":""2.0"",""id"":1,""method"":""rpc.call"",""params"":{""operation"":""step""}}", text => result = text);
        if (calls != 0 || result != null) throw new Exception("early dispatch");
        session.Tick();
        session.Tick();
        var data = JsonDocument.Parse(result).RootElement.GetProperty("result").GetProperty("return_data");
        if (calls != 1 || data.GetProperty("count").GetInt32() != 1) throw new Exception("dispatch");
    }
}
""",
        encoding="utf8",
    )
    result = subprocess.run(
        ["dotnet", "run", "--project", "Adapter.csproj"],
        cwd=tmp_path,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf8",
        errors="replace",
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_lua_session_adapters(tmp_path: Path) -> None:
    lua = os.environ.get("TICKRPC_LUA") or shutil.which("luajit") or shutil.which("lua")
    if not lua:
        pytest.skip("Set TICKRPC_LUA to run the Lua adapter test")
    shutil.copyfile(_TICKRPC_ROOT / "runtimes/lua/tickrpc.lua", tmp_path / "tickrpc.lua")
    (tmp_path / "adapter.lua").write_text(
        r"""
local rpc = dofile("tickrpc.lua")
local Custom = rpc.AgentBase:extend()
Custom.engine_name = "headless"
local function new_socket()
    return {
        on_open = function(self, cb) self.open = cb end,
        on_message = function(self, cb) self.message = cb end,
        on_close = function(self, cb) self.finish = cb end,
        send = function(self, value) print(value) end,
        close = function(self) self.finish() end
    }
end
local socket
function Custom:create_socket(url)
    socket = new_socket()
    return socket
end
local timer
local host = Custom:new({schedule_once=function(delay,cb) assert(delay == 0.025); timer = cb end})
local calls = 0
host:register_operation("play", function(ctx) calls = calls + 1; return { count=calls } end)
assert(host:connect("test"))
local stale = socket
assert(host:connect("test"))
stale.open()
assert(not host:is_connected())
socket.open()
local request = [[{"jsonrpc":"2.0","id":1,"method":"rpc.call","params":{"operation":"play"}}]]
stale.message(request)
assert(calls == 0)
socket.message(request)
assert(calls == 1)
socket.message([[{"jsonrpc":"2.0","id":2,"method":"rpc.schedule_terminal","params":{"operation":"play","delay_ms":25}}]])
assert(calls == 1)
timer()
assert(calls == 2 and not host:is_connected())

local events = {}
local cocos = rpc.new_agent({ws_factory=function()
    return {
        registerScriptHandler = function(self,cb,event) events[event] = cb end,
        sendString = function(self,text) print(text) end,
        close = function(self) events[2]() end
    }
end})
assert(cocos:connect("test"))
events[0]()
assert(cocos:is_connected())
cocos:close()
""",
        encoding="utf8",
    )
    out = subprocess.check_output(
        [lua, "adapter.lua"], cwd=tmp_path, text=True, encoding="utf8", timeout=15
    )
    hello, reply, ack, cocos = map(json.loads, out.splitlines())
    assert hello["params"]["engine"] == "headless"
    assert reply["result"]["return_data"] == {"count": 1}
    assert ack["result"]["status"] == "TRIGGER_SCHEDULED"
    assert cocos["params"]["engine"] == "cocos2dx-lua" and cocos["params"]["operations"] == []
