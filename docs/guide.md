# TickRPC guide

[Home](../README.md) · **English** · [简体中文](guide.zh-CN.md)

TickRPC lets Python call operations inside a running game. The host registers named operations, runs them on the engine's schedule, and reports what it observed. A call can finish in one frame or span several ticks.

The Python 3.12+ controller uses only the standard library. Unity, Unreal Engine, TypeScript, and Lua hosts share the same JSON-RPC 2.0 protocol, `tickrpc/v1`.

[Quick start](#quick-start) · [Transports](#transports) · [Host SDKs](#host-sdks) · [Protocol](#protocol) · [Tests](#tests)

## Quick start

Install from a clone in a virtual environment.

```shell
git clone https://github.com/PerrinYong/TickRPC.git
cd TickRPC
python -m pip install .
python -c "from tickrpc import TickRpcClient, SimulatedTickHost"
```

This example starts a local simulator on a free TCP port, registers an operation that takes three ticks, and calls it from Python. You can run it without an engine, device, or tunnel.

```python
from tickrpc import CallResult, ObservedEvent, SimulatedTickHost, TickRpcClient

with SimulatedTickHost(ready=False) as host:
    host.set_ensure_ready_handler(lambda cfg: {"boot_mode": cfg.get("mode", "default")})
    host.register_operation(
        "physics.warmup",
        lambda args, ctx: CallResult(
            operation="physics.warmup",
            observed_events=(ObservedEvent(hook="physics.step", count=3, kind="tick"),),
            return_data={"frames": args["frames"]},
        ),
        ticks=3,
    )
    addr, port = host.start_tcp("127.0.0.1", 0)
    with TickRpcClient.connect_tcp(addr, port) as client:
        assert "physics.warmup" in client.hello().operations
        state = client.ensure_ready(config={"mode": "fast"})
        assert state["ready"] is True
        result = client.call("physics.warmup", args={"frames": 3})
        print(result.status, result.return_data["frames"], result.observed_events[0].hook)
```

Expected output is `COMPLETED 3 physics.step`. The simulator supplies the observation here. In a game, capture events from an independent engine callback so the caller can compare the requested input with what actually happened.

For a Git submodule, run `git submodule add https://github.com/PerrinYong/TickRPC.git tickrpc` in a directory on the Python import path. Keep the lowercase name so `import tickrpc` works directly.

## Transports

Choose a transport based on which side can accept incoming connections. Both carry the same JSON-RPC messages.

| Mode | Who listens | Typical hosts |
|---|---|---|
| `tcp-listen` | The game listens on `127.0.0.1:15009` by default. Python connects directly or through a device tunnel. | Native Unity and Unreal builds on desktop or mobile |
| `ws-reverse` | Python starts a `ReverseWsHub`. The game opens an outbound WebSocket to the hub. | Unity WebGL, Cocos, LayaAir, browsers, and mini games |

```mermaid
flowchart TB
    subgraph HOST["Controller · Python 3.12+ standard library"]
        CLI["TickRpcClient<br/>(hello / ensure_ready / call / schedule_terminal / quiesce)"]
        TUN["PortTunnelManager<br/>(none / adb forward / hdc fport / iproxy)"]
        HUB["ReverseWsHub<br/>(RFC 6455 · ws://host:port/tickrpc)"]
        SIM["SimulatedTickHost<br/>(Multi-tick simulator)"]
        CLI --> TUN
        CLI --> HUB
    end

    subgraph TARGET["Game hosts · runtimes/"]
        UNITY["Unity C# + .jslib<br/>TickRpcHost.cs / TickRpcWebSocket.jslib"]
        UE["Unreal 4.26 / 4.27 / 5.4 / OHOS C++<br/>TickRpcServer.h / TickRpcServer.cpp"]
        TS["TypeScript · Cocos / Laya / mini games<br/>TickRpcAgent.ts"]
        LUA["Cocos2d-x Lua<br/>tickrpc.lua"]
    end

    TUN <-->|"4-byte BE length + UTF-8 JSON<br/>127.0.0.1:15009"| UNITY
    TUN <-->|"4-byte BE length + UTF-8 JSON<br/>127.0.0.1:15009"| UE
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>Outbound from game"| UNITY
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>Outbound from game"| TS
    HUB <-->|"RFC 6455 UTF-8 Text Frame<br/>Outbound from game"| LUA
    CLI -.->|"Loopback test"| SIM
```

### TCP and device tunnels

The following Android example requires `adb` on `PATH` and a listening host that has registered `log.exception`. Replace the device ID and operation with your own. For a game on the same computer, use `TickRpcClient.connect_tcp()` directly.

```python
from tickrpc import DEFAULT_TCP_PORT, PortTunnelManager, TickRpcClient

with PortTunnelManager(command_timeout=15.0) as tunnels:
    handle = tunnels.open_tunnel("adb", remote_port=DEFAULT_TCP_PORT, device_id="emulator-5554")
    with TickRpcClient.connect_tcp(
        handle.local_host,
        handle.local_port,
        connect_timeout=5.0,
        default_timeout=30.0,
    ) as client:
        hello = client.hello(client_meta={"controller": "python"})
        if "log.exception" not in hello.operations:
            raise RuntimeError(hello.operations)
        if client.ensure_ready(config={}).get("ready") is not True:
            raise RuntimeError("Host is not ready")

        res = client.call(
            "log.exception",
            args={"message": "hello tickrpc"},
            context={"iteration": 1},
        )
        print(res.status, res.duration_ms, res.observed_events)

        client.quiesce(500)
```

`PortTunnelManager` cleans up tunnels in reverse order. External commands use a configurable timeout and decode output as UTF-8 with replacement for malformed bytes.

| Mode | Behavior |
|---|---|
| `none` | Uses `local_port or remote_port` without starting a subprocess. |
| `adb` | Runs `adb [-s <id>] forward tcp:0 tcp:<remote>` for a dynamic local port and removes the mapping on exit. |
| `hdc` | Selects a free local port on loopback and runs `hdc [-t <id>] fport tcp:<local> tcp:<remote>`. |
| `iproxy` | Starts an iOS forwarding process, waits for its port, and fails early if the process exits. |

### Reverse WebSocket

This loopback example runs both sides in Python. To use a real game, replace the simulator with a host configured with the same session ID. Pass it a reachable hub URL through launch arguments or a URL query parameter. On a physical device, `127.0.0.1` refers to the device itself.

```python
from tickrpc import DEFAULT_WS_PATH, ReverseWsHub, SimulatedTickHost

with ReverseWsHub(host="127.0.0.1", port=0, path=DEFAULT_WS_PATH) as hub:
    with SimulatedTickHost(session_id="session-001") as host:
        host.register_operation("scene.load", lambda args, ctx: {"scene": args["name"]})
        host.connect_ws(hub.ws_url)
        client, hello = hub.accept_client(
            session_id="session-001", timeout=30.0, default_call_timeout=30.0
        )
        with client:
            result = client.call("scene.load", args={"name": "arena"})
            print(hello.session_id, result.status, result.return_data["scene"])
```

Expected output is `session-001 COMPLETED arena`.

## Host SDKs

The [host sources](../runtimes/) ship in the repository and in the Python wheel. Choose the adapter for your engine, register your operations, then start the transport. Names such as `scene.load` and `log.exception` in this guide are examples that each game defines.

Each language keeps its base classes and adapters together for easy copying. The base handles registration, handshake, readiness, dispatch, errors, and results. Adapters supply scheduling, timing, transport lifecycle, and engine identity.

| Language | Reusable types | Adapter | What to implement for a new host |
|---|---|---|---|
| C# | `TickRpcSession`, `TickRpcTcpSession` | `TickRpcHost` wraps `UnitySession` | Engine identity, main-thread ticks, coroutines, delays, and shutdown. The TCP subclass already handles listening and reading. |
| TypeScript | `TickRpcAgentBase`, `TickRpcAgent`, `FrameTickRpcAgent` | WebSocket, Cocos Creator, LayaAir | Supply a scheduler to reuse WebSocket. For another transport, implement `sendText` and `close` and pass messages to `handleRawMessage`. |
| Lua | `AgentBase:extend()` | `CocosAgent` | Socket creation, event binding, sending, and scheduling. |
| C++ | `FTickRpcSession` | `FTickRpcServer` | Host details, clock, process ID, replies, and delayed execution. The base uses Unreal Core and Json types. |

For a new operation, register a handler on an existing host. For a new adapter, check advertised operations, thread affinity, delay units, event capture, errors, and reconnect behavior. Keep diagnostics out of the engine's error log so the SDK cannot create events the test is trying to measure.

### Unity

Copy [TickRpcHost.cs](../runtimes/unity/TickRpcHost.cs) into the project and attach `TickRpc.TickRpcHost` as a component. Use `RegisterOperation` for synchronous handlers, `RegisterCoroutine` for multi-frame `IEnumerator` handlers, and `SetReady` or `SetEnsureReadyHandler` for readiness.

- **Native builds** use `StartTcp()`. On Android, iOS, Windows, macOS, and OpenHarmony, the accept thread and per-connection readers run separately so idle peers do not block new connections. `Update()` calls `Tick()`. Its idle path checks the pending count and active coroutines without locking or allocating.
- **WebGL and mini games** also need [TickRpcWebSocket.jslib](../runtimes/unity/TickRpcWebSocket.jslib). Call `StartReverseWs(url)`. The bridge uses the available socket API, declares the Emscripten dependency `__deps: ["$TickRpcWsState"]`, and ignores callbacks from replaced sockets.
- **Other C# hosts** can define `TICKRPC_CORE_ONLY` to exclude Unity references. Derive from `TickRpcTcpSession` and call `Tick()` once per frame on the main thread. With a custom transport, derive from `TickRpcSession` and feed each complete message to `EnqueueJsonMessage(json, reply)`.

Protocol errors travel in JSON-RPC responses. The runtime does not call `Debug.LogError` or `Debug.LogException`.

### TypeScript

[TickRpcAgent.ts](../runtimes/typescript/TickRpcAgent.ts) is a standalone module for Cocos Creator 2.x/3.x, LayaAir 3.x, browsers, and mini games. It compiles with `tsc --strict` both with and without DOM types (`lib: ["es2022"]`, `types: []`).

- The transport selects `wx.connectSocket`, `tt.connectSocket`, or standard `WebSocket` and ignores callbacks from replaced sockets.
- `decodeIncomingData` handles text, `Uint8Array`, `ArrayBuffer`, and `DataView`. It uses `TextDecoder` when available and falls back to a TypeScript UTF-8 decoder.
- Handlers can return values or promises. Use `setReady` and `setEnsureReadyHandler` to control readiness.

`TickRpcAgent` dispatches messages immediately. For frame-aligned dispatch, pass a component to `CocosTickRpcAgent` or a timer to `LayaTickRpcAgent`. The example assumes the game supplies `currentSceneName()` and `wsUrl`.

```ts
// Cocos Creator uses this.scheduleOnce with delays in seconds.
const agent = new CocosTickRpcAgent(this, { engineVersion: "3.8.7" });
// For LayaAir, use new LayaTickRpcAgent(Laya.timer).
// Laya uses frameOnce for the next frame and once for delays in milliseconds.
agent.registerOperation("scene.name", () => ({ name: currentSceneName() }));
agent.connect(wsUrl);
// Call agent.close() before destroying the component.
```

For other engines, extend `FrameTickRpcAgent` and implement `schedule(callback, delayMs)`. Queue zero-delay callbacks for the next frame. Pausing the component or timer delays requests waiting on it.

### Unreal Engine

Use [TickRpcServer.h](../runtimes/unreal/TickRpcServer.h) and [TickRpcServer.cpp](../runtimes/unreal/TickRpcServer.cpp). The adapter targets UE 4.26, 4.27, 5.4, and OpenHarmony branches.

- `FTickRpcServer` implements transport and scheduling. `FScopedTickLogObserver` uses `FOutputDevice` to capture log events in a limited scope.
- The accept loop and each `FClientReaderRunnable` run independently. Responses use a `uint64 ConnectionId` so queued requests need no raw socket pointers. `ServerAliveFlag` and `TerminalTickerHandles` protect deferred work during shutdown.
- The game thread checks atomic counters before dispatching. UE4 uses `FTicker` and UE5 uses `FTSTicker`.

### Cocos2d-x Lua

[tickrpc.lua](../runtimes/lua/tickrpc.lua) returns a module without writing globals, including under `CC_DISABLE_GLOBAL`. It uses `cjson.safe` when available, including `cjson.empty_array_mt` and `cjson.null`. The built-in Lua codec handles Unicode surrogate pairs and UTF-8.

`tickrpc.new_agent(opts)` creates a Cocos2d-x adapter. It connects to `ReverseWsHub` through `cc.WebSocket`, ignores stale callbacks, and supports asynchronous handlers.

For another Lua host, create a subclass with `local Host = tickrpc.AgentBase:extend()`, set `Host.engine_name`, and override `create_socket`, `bind_socket`, and `send_text` as needed. Instantiate it with `Host:new(opts)`. The defaults use `ws_factory(url)` and the socket methods `on_open/on_message/on_close/send/close`. Supply `opts.schedule_once(delay_s, fn)` in seconds and `opts.clock_ms()` in milliseconds.

## Protocol

### Framing and error codes

| Constant | Value | Meaning |
|---|---|---|
| `PROTOCOL_VERSION` | `"tickrpc/v1"` | Protocol identifier |
| `DEFAULT_TCP_PORT` | `15009` | Default native TCP port |
| `DEFAULT_WS_PATH` | `"/tickrpc"` | Default path for `ReverseWsHub` |
| `MAX_FRAME_BYTES` | `4 * 1024 * 1024` (4 MiB) | Default Python payload limit |
| `ERR_PARSE_ERROR` | `-32700` | Malformed JSON. The response has `"id": null`. |
| `ERR_INVALID_REQUEST` | `-32600` | Invalid request object, batch array, invalid ID, or missing or empty method |
| `ERR_METHOD_NOT_FOUND` | `-32601` | Unknown method or unregistered operation |
| `ERR_INVALID_PARAMS` | `-32602` | Invalid parameters |
| `ERR_INTERNAL_ERROR` | `-32603` | Internal JSON-RPC error |
| `ERR_OPERATION_FAILED` | `-32000` | Host operation or readiness handler failed |

TCP prefixes each UTF-8 JSON payload with its length in bytes as an unsigned 32-bit big-endian integer. WebSocket uses RFC 6455 framing. The Python transport handles continuation frames, client masking, length encodings 125/126/127, and Ping/Pong/Close. It retains partial frames across read timeouts.

A valid notification omits `id` and receives no response. An explicit `"id": null` is different from an absent ID.

### Methods

| Method | Direction | Behavior |
|---|---|---|
| `rpc.hello` | Both | Query host identity, protocol, readiness, process, session, registered operations, and metadata. A reverse WebSocket host can announce itself with a notification. |
| `rpc.ensure_ready` | Controller → host | Pass optional `config` to initialize the host or check its state. |
| `rpc.call` | Controller → host | Invoke a registered operation. The reply includes timing, `expected_input`, `observed_events`, and `return_data`. |
| `rpc.schedule_terminal` | Controller → host | Acknowledge an operation that may terminate the process, then run it after `delay_ms` (default 20 ms). |
| `rpc.quiesce` | Controller → host | Request a quiet sampling window for `duration_ms`. The host can use this state to suppress extra activity. |

Without a custom `ensure_ready` handler, the host reports its current state, including `false`. A handler that returns a boolean `ready` updates that state. A successful handler that omits the field defaults to `ready: true`. Check the result before sending operations.

### Example request

```json
{
  "jsonrpc": "2.0",
  "id": "rpc-0001",
  "method": "rpc.call",
  "params": {
    "operation": "log.exception",
    "args": { "message": "sample exception text", "frames": 5 },
    "context": { "run_id": "demo-run-01", "iteration": 1 }
  }
}
```

### Example response

```json
{
  "jsonrpc": "2.0",
  "id": "rpc-0001",
  "result": {
    "status": "COMPLETED",
    "operation": "log.exception",
    "started_mono_ms": 8420.5,
    "completed_mono_ms": 8421.1,
    "expected_input": "sample exception text",
    "observed_events": [
      {
        "hook": "engine.log_callback",
        "count": 1,
        "kind": "Exception",
        "frames": 5,
        "message": "Exception: sample exception text",
        "extra": {}
      }
    ],
    "return_data": {}
  }
}
```

### Operations that can end the process

`TRIGGER_SCHEDULED` confirms that the host accepted the request. A disconnect alone cannot establish that the process exited. Use a process monitor to confirm that the game exited. Restart it, then check the new PID and readiness.

The following snippet assumes a connected `client` and a deliberately registered test operation. Run it only on a disposable test instance.

```python
ack = client.schedule_terminal("crash.native", delay_ms=20)
assert ack.status == "TRIGGER_SCHEDULED"
disconnected = client.wait_for_disconnect(timeout=5.0)
print(ack.pid, disconnected)
```

```mermaid
sequenceDiagram
    participant C as Python controller
    participant H1 as Game (PID 18420)
    participant OS as Process manager
    participant H2 as Game (PID 19105)
    C->>H1: rpc.schedule_terminal(operation="crash.native", delay_ms=20)
    H1-->>C: TRIGGER_SCHEDULED (pid=18420)
    Note over H1: Execute the operation after the delay
    H1--xC: Connection closed
    C->>OS: Verify exit and request a cold start
    OS->>H2: Start new process
    C->>H2: Reconnect, rpc.hello, rpc.ensure_ready
```

### Python models and errors

The four protocol models are frozen dataclasses with `to_dict()` and `from_dict()`. `TunnelHandle` is a separate local record for a port mapping.

| Type | Fields and properties |
|---|---|
| `ObservedEvent` | `hook: str`, `count: int = 1`, `kind: str = ""`, `frames: int = 0`, `message: str = ""`, `extra: dict[str, Any]` |
| `HelloResult` | `protocol`, `engine`, `engine_version`, `platform`, `session_id`, `pid`, `ready`, `operations: tuple[str, ...]`, `metadata: dict[str, Any]` |
| `CallResult` | `status`, `operation`, `started_mono_ms`, `completed_mono_ms`, `expected_input`, `observed_events: tuple[ObservedEvent, ...]`, `return_data`, read-only property `duration_ms` |
| `TerminalScheduleAck` | `status: Literal["TRIGGER_SCHEDULED"]`, `operation`, `pid`, `delay_ms`, `metadata` |
| `TunnelHandle` | `mode: Literal["none", "adb", "hdc", "iproxy"]`, `local_host`, `local_port`, `remote_port`, `device_id` |

`TickRpcError` is the base exception. `RemoteExecutionError` carries `code`, `message`, and `data`. Handle `TransportClosedError`, `RpcTimeoutError`, and `TunnelError` separately when the recovery steps differ.

## Tests

For development, use an isolated Python environment. The full suite also requires the .NET SDK, `tsc`, and Node.js 22+. Install `luajit` or `lua` on `PATH` or point `TICKRPC_LUA` to an interpreter to run the Lua adapter test. That test is skipped if no interpreter is found.

```shell
python -m pip install -e ".[test]"
python -m pytest -q
```

The [test suite](../tests/test_runtime.py) exercises loopback connections, simulated ticks, tunnel behavior, C# test hosts, and Node.js adapters. It checks source contracts for Unreal. Validate each game build separately on its target platform.

## Repository layout

```text
tickrpc/
├── __init__.py                 # Public Python API
├── protocol.py                 # tickrpc/v1 constants, errors, models, and message validation
├── transport.py                # FrameTransport, TcpFrameTransport, WsClientTransport, ReverseWsHub
├── tunnels.py                  # TunnelHandle, PortTunnelManager (none/adb/hdc/iproxy)
├── client.py                   # TickRpcClient JSON-RPC 2.0 client
├── simulator.py                # SimulatedTickHost local host for multi-tick and terminal operations
├── runtimes/
│   ├── unity/
│   │   ├── TickRpcHost.cs
│   │   └── TickRpcWebSocket.jslib
│   ├── typescript/
│   │   └── TickRpcAgent.ts
│   ├── unreal/
│   │   ├── TickRpcServer.h
│   │   └── TickRpcServer.cpp
│   └── lua/
│       └── tickrpc.lua
├── tests/test_runtime.py       # Protocol, transport, simulator, tunnel, and SDK tests
├── docs/
│   ├── guide.md
│   └── guide.zh-CN.md
├── pyproject.toml
├── README.md
└── README.zh-CN.md
```

## Deployment boundaries

Use TickRPC on trusted test systems. Keep native TCP listeners on loopback and use separate forwarded ports for concurrent devices. Use reverse WebSocket on loopback or a controlled test network. Keep these endpoints out of public production builds.

Encode JSON as UTF-8, avoid `NaN` and `Infinity`, and respect the configured payload limit. Python defaults to 4 MiB.
