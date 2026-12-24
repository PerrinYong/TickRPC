# TickRPC 使用指南

[首页](../README.zh-CN.md) · [English](guide.md) · **简体中文**

TickRPC 让 Python 调用运行中游戏的操作。宿主注册操作，在引擎调度下执行，并返回实际观测结果。一次调用可以在当前帧结束，也可以跨多帧完成。

Python 控制端仅依赖 Python 3.12+ 标准库。Unity、Unreal Engine、TypeScript 和 Lua 宿主共用基于 JSON-RPC 2.0 的 `tickrpc/v1` 协议。

[快速上手](#快速上手) · [传输方式](#传输方式) · [宿主 SDK](#宿主-sdk) · [协议](#协议) · [测试](#测试)

## 快速上手

在虚拟环境中从源码安装。

```shell
git clone https://github.com/PerrinYong/TickRPC.git
cd TickRPC
python -m pip install .
python -c "from tickrpc import TickRpcClient, SimulatedTickHost"
```

下面的示例在本机空闲 TCP 端口启动模拟器，注册一个跨三帧完成的操作，再从 Python 调用。无需安装游戏引擎、连接设备或建立隧道。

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

预期输出为 `COMPLETED 3 physics.step`。此处的观测值由模拟器提供。接入真实游戏时，应从独立的引擎回调采集事件，让调用方能对照请求输入和实际行为。

也可以在 Python 导入路径下执行 `git submodule add https://github.com/PerrinYong/TickRPC.git tickrpc`。保留小写目录名即可直接 `import tickrpc`。

## 传输方式

根据哪一端可以监听端口来选择传输方式。两种方式共用相同的 JSON-RPC 消息。

| 模式 | 监听端 | 适用宿主 |
|---|---|---|
| `tcp-listen` | 游戏默认监听 `127.0.0.1:15009`，Python 直接连接或通过设备隧道连接 | Unity 和 Unreal 的桌面、移动原生应用 |
| `ws-reverse` | Python 启动 `ReverseWsHub`，游戏主动建立出站 WebSocket 连接 | Unity WebGL、Cocos、LayaAir、浏览器和小游戏 |

```mermaid
flowchart TB
    subgraph HOST["控制端（Python 3.12+ · 零第三方依赖）"]
        CLI["TickRpcClient<br/>(hello / ensure_ready / call / schedule_terminal / quiesce)"]
        TUN["PortTunnelManager<br/>(none / adb forward / hdc fport / iproxy)"]
        HUB["ReverseWsHub<br/>(RFC 6455 · ws://host:port/tickrpc)"]
        SIM["SimulatedTickHost<br/>(多帧步进测试模拟器)"]
        CLI --> TUN
        CLI --> HUB
    end

    subgraph TARGET["被测引擎运行时（runtimes/）"]
        UNITY["Unity C# + .jslib<br/>TickRpcHost.cs / TickRpcWebSocket.jslib"]
        UE["Unreal 4.26 / 4.27 / 5.4 / OHOS C++<br/>TickRpcServer.h / TickRpcServer.cpp"]
        TS["TypeScript（Cocos / Laya / 小游戏）<br/>TickRpcAgent.ts"]
        LUA["Cocos2d-x Lua<br/>tickrpc.lua"]
    end

    TUN <-->|"4-byte BE length + UTF-8 JSON<br/>127.0.0.1:15009"| UNITY
    TUN <-->|"4-byte BE length + UTF-8 JSON<br/>127.0.0.1:15009"| UE
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>出站反向连接"| UNITY
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>出站反向连接"| TS
    HUB <-->|"RFC 6455 UTF-8 Text Frame<br/>出站反向连接"| LUA
    CLI -.->|"本地回环测试"| SIM
```

### TCP 与设备隧道

此 Android 示例要求 `PATH` 中有 `adb`，游戏已监听端口并注册 `log.exception`。请按实际设备和操作修改示例。同机连接可以直接使用 `TickRpcClient.connect_tcp()`。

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

`PortTunnelManager` 按创建顺序的逆序清理隧道。外部命令支持配置超时，输出使用 UTF-8 解码，非法字节用替代字符处理。

| 模式 | 行为 |
|---|---|
| `none` | 直接使用 `local_port or remote_port`，不启动子进程。 |
| `adb` | 通过 `adb [-s <id>] forward tcp:0 tcp:<remote>` 获取动态本地端口，退出时移除映射。 |
| `hdc` | 在回环地址选择空闲端口，再执行 `hdc [-t <id>] fport tcp:<local> tcp:<remote>`。 |
| `iproxy` | 启动 iOS 端口转发进程并等待端口就绪。进程提前退出时立即报错。 |

### 反向 WebSocket

以下示例在本机用 Python 运行两端。接入真实游戏时，用具有相同会话 ID 的宿主替换模拟器，通过启动参数或 URL 查询参数传入可访问的 Hub 地址。真机上的 `127.0.0.1` 指向设备自身。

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

预期输出为 `session-001 COMPLETED arena`。

## 宿主 SDK

[宿主源码](../runtimes/) 随仓库和 Python wheel 交付。选用对应引擎的适配器，注册操作后启动传输。文中的 `scene.load`、`log.exception` 等名称为示例，具体操作由游戏定义。

各语言的基类与适配器放在同一源码文件中，方便复制接入。基类维护操作注册表、握手、就绪状态、请求分派、错误和回执。引擎适配层提供帧调度、计时、连接生命周期和引擎信息。

| 语言 | 复用入口 | 现有实现 | 新宿主需要提供 |
|---|---|---|---|
| C# | `TickRpcSession`、`TickRpcTcpSession` | `TickRpcHost` 组合内部 `UnitySession` | 引擎信息、主线程 Tick、协程启动、延时和连接关闭。TCP 子类自带监听与收包 |
| TypeScript | `TickRpcAgentBase`、`TickRpcAgent`、`FrameTickRpcAgent` | 通用 WebSocket、Cocos Creator、LayaAir | 已有 WebSocket 时只需实现调度。自有通道实现 `sendText`、`close`，并调用 `handleRawMessage` |
| Lua | `AgentBase:extend()` | `CocosAgent` | 连接创建、事件绑定、发送和延时回调 |
| C++ | `FTickRpcSession` | `FTickRpcServer` | 提供宿主信息、时钟、进程号、回包和延时执行。基类依赖 Unreal Core 与 Json 类型 |

新增操作时，在现有宿主上注册处理函数即可。开发新适配器时，核对握手操作列表、执行线程、延时单位、事件采集、异常回执与重连隔离。SDK 诊断信息应避开引擎错误日志通道，防止干扰测试观测。

### Unity

将 [TickRpcHost.cs](../runtimes/unity/TickRpcHost.cs) 复制到工程，挂载 `TickRpc.TickRpcHost` 组件。用 `RegisterOperation` 注册同步操作，用 `RegisterCoroutine` 注册跨帧 `IEnumerator` 协程，通过 `SetReady` 或 `SetEnsureReadyHandler` 管理就绪状态。

- **原生应用**调用 `StartTcp()`。Android、iOS、Windows、macOS 和 OpenHarmony 上的监听线程与各连接的读取线程分离，空闲连接不会阻塞新连接。`Update()` 调用 `Tick()`，空闲时只检查待处理请求数和活跃协程数，无需加锁或分配内存。
- **WebGL 和小游戏**还需引入 [TickRpcWebSocket.jslib](../runtimes/unity/TickRpcWebSocket.jslib)，调用 `StartReverseWs(url)`。桥接代码选用可用的 WebSocket 接口，声明 Emscripten 依赖 `__deps: ["$TickRpcWsState"]` 并忽略旧连接的回调。
- **其他 C# 宿主**可定义 `TICKRPC_CORE_ONLY` 排除 Unity 引用，继承 `TickRpcTcpSession` 并在主线程每帧调用 `Tick()`。自带传输时继承 `TickRpcSession`，收到完整消息后调用 `EnqueueJsonMessage(json, reply)`。

协议错误通过 JSON-RPC 响应返回。运行时不调用 `Debug.LogError` 或 `Debug.LogException`。

### TypeScript

[TickRpcAgent.ts](../runtimes/typescript/TickRpcAgent.ts) 是独立模块，面向 Cocos Creator 2.x/3.x、LayaAir 3.x、浏览器和小游戏。支持有 DOM 类型与无 DOM 类型（`lib: ["es2022"]`、`types: []`）两种 `tsc --strict` 编译环境。

- 传输层自动选择 `wx.connectSocket`、`tt.connectSocket` 或标准 `WebSocket`，忽略旧连接的回调。
- `decodeIncomingData` 支持文本、`Uint8Array`、`ArrayBuffer` 与 `DataView`。优先使用 `TextDecoder`，缺失时使用内置的 TypeScript UTF-8 解码器。
- 处理函数可以同步返回，也可以返回 Promise。使用 `setReady` 和 `setEnsureReadyHandler` 管理就绪状态。

`TickRpcAgent` 收到消息后立即派发。需要按帧派发时，将组件传入 `CocosTickRpcAgent`，或将计时器传入 `LayaTickRpcAgent`。示例中的 `currentSceneName()` 和 `wsUrl` 由游戏提供。

```ts
// Cocos Creator 组件中使用 this.scheduleOnce，单位为秒
const agent = new CocosTickRpcAgent(this, { engineVersion: "3.8.7" });
// LayaAir 中改用 new LayaTickRpcAgent(Laya.timer)
// 普通请求走 frameOnce，延时操作走 once，单位为毫秒
agent.registerOperation("scene.name", () => ({ name: currentSceneName() }));
agent.connect(wsUrl);
// 组件销毁前调用 agent.close()
```

自定义帧驱动宿主可继承 `FrameTickRpcAgent` 并实现 `schedule(callback, delayMs)`。零延时排到下一帧。组件或计时器暂停期间，等待该调度器的请求会延后。

### Unreal Engine

接入 [TickRpcServer.h](../runtimes/unreal/TickRpcServer.h) 和 [TickRpcServer.cpp](../runtimes/unreal/TickRpcServer.cpp)。适配器面向 UE 4.26、4.27、5.4 和 OpenHarmony 分支。

- `FTickRpcServer` 实现传输与调度。`FScopedTickLogObserver` 基于 `FOutputDevice` 在指定作用域内观测日志。
- 监听循环与各连接的 `FClientReaderRunnable` 独立运行。响应按 `uint64 ConnectionId` 路由，队列无需保存裸套接字指针。`ServerAliveFlag` 与 `TerminalTickerHandles` 用于关闭时清理延时任务。
- 游戏线程先检查原子计数再派发。UE4 使用 `FTicker`，UE5 使用 `FTSTicker`。

### Cocos2d-x Lua

[tickrpc.lua](../runtimes/lua/tickrpc.lua) 返回独立模块，不写入全局变量，兼容 `CC_DISABLE_GLOBAL`。优先使用 `cjson.safe`、`cjson.empty_array_mt` 与 `cjson.null`。内置的 Lua 编解码器支持 Unicode 代理对和 UTF-8。

`tickrpc.new_agent(opts)` 创建 Cocos2d-x 适配器，通过 `cc.WebSocket` 连接 `ReverseWsHub`，忽略旧连接的回调，并支持异步处理函数。

其他 Lua 宿主可以用 `local Host = tickrpc.AgentBase:extend()` 创建子类，设置 `Host.engine_name`，按需覆盖 `create_socket`、`bind_socket` 和 `send_text`，再通过 `Host:new(opts)` 创建实例。基类默认使用 `ws_factory(url)` 与 socket 的 `on_open/on_message/on_close/send/close` 方法。通过 `opts.schedule_once(delay_s, fn)` 提供秒级调度，通过 `opts.clock_ms()` 提供毫秒时钟。

## 协议

### 帧格式与错误码

| 常量 | 默认值 | 说明 |
|---|---|---|
| `PROTOCOL_VERSION` | `"tickrpc/v1"` | 协议版本标识 |
| `DEFAULT_TCP_PORT` | `15009` | 原生端默认本地回环监听端口 |
| `DEFAULT_WS_PATH` | `"/tickrpc"` | `ReverseWsHub` 默认 WebSocket 路径 |
| `MAX_FRAME_BYTES` | `4 * 1024 * 1024`（4 MiB） | Python 端默认载荷上限 |
| `ERR_PARSE_ERROR` | `-32700` | JSON 语法错误，响应带有 `"id": null` |
| `ERR_INVALID_REQUEST` | `-32600` | 非 JSON 对象（含数组批请求）、非法 `id` 类型或缺失/空字符串 `method` |
| `ERR_METHOD_NOT_FOUND` | `-32601` | 未知 JSON-RPC 方法或未注册的 `operation` |
| `ERR_INVALID_PARAMS` | `-32602` | `params` 结构或字段类型不合法 |
| `ERR_INTERNAL_ERROR` | `-32603` | JSON-RPC 内部错误 |
| `ERR_OPERATION_FAILED` | `-32000` | 宿主操作或就绪处理函数执行失败 |

TCP 在 UTF-8 JSON 载荷前写入 4 字节无符号大端整数，表示载荷字节数。WebSocket 使用 RFC 6455 帧。Python 传输层支持分片重组、客户端掩码、125/126/127 长度编码以及 Ping/Pong/Close 控制帧。读取超时后保留已收到的半帧数据。

合法通知省略 `id`，接收方执行后无需回复。显式传入 `"id": null` 与省略 ID 的含义不同。

### 方法

| 方法 | 方向 | 行为 |
|---|---|---|
| `rpc.hello` | 双向 | 查询宿主身份、协议、就绪状态、进程、会话、已注册操作和元数据。反向 WebSocket 宿主可以主动发送握手通知。 |
| `rpc.ensure_ready` | 控制端 → 宿主 | 传入可选的 `config`，初始化宿主或查询状态。 |
| `rpc.call` | 控制端 → 宿主 | 调用已注册操作，返回计时信息、`expected_input`、`observed_events` 和 `return_data`。 |
| `rpc.schedule_terminal` | 控制端 → 宿主 | 先确认接收可能终止进程的操作，再延迟 `delay_ms` 毫秒执行，默认 20 毫秒。 |
| `rpc.quiesce` | 控制端 → 宿主 | 申请持续 `duration_ms` 毫秒的安静采样窗口，宿主可据此暂停额外活动。 |

未注册 `ensure_ready` 处理函数时，宿主如实返回当前状态，包括 `false`。自定义处理函数返回布尔字段 `ready` 时，宿主同步更新就绪状态。若处理函数成功返回但省略该字段，则默认为 `ready: true`。调用操作前应检查返回值。

### 请求示例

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

### 响应示例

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

### 可能终止进程的操作

`TRIGGER_SCHEDULED` 只表明宿主已接受调度请求。连接断开本身不能证明进程已退出。用进程监控器确认退出，再冷启动游戏、核对新进程的 PID 和就绪状态。

以下片段假设 `client` 已连接，且宿主专门注册了该测试操作。仅在可随时重启的测试实例上运行。

```python
ack = client.schedule_terminal("crash.native", delay_ms=20)
assert ack.status == "TRIGGER_SCHEDULED"
disconnected = client.wait_for_disconnect(timeout=5.0)
print(ack.pid, disconnected)
```

```mermaid
sequenceDiagram
    participant C as Python 控制端
    participant H1 as 游戏进程（PID 18420）
    participant OS as 进程管理器
    participant H2 as 游戏进程（PID 19105）
    C->>H1: rpc.schedule_terminal(operation="crash.native", delay_ms=20)
    H1-->>C: TRIGGER_SCHEDULED (pid=18420)
    Note over H1: 延时后执行操作
    H1--xC: 连接断开
    C->>OS: 确认退出并请求冷启动
    OS->>H2: 启动新进程
    C->>H2: 重连，调用 rpc.hello 和 rpc.ensure_ready
```

### Python 数据模型与异常

四个协议模型均为冻结的数据类，提供 `to_dict()` 和 `from_dict()`。`TunnelHandle` 单独记录本地端口映射。

| 类型 | 关键字段 / 属性 |
|---|---|
| `ObservedEvent` | `hook: str`、`count: int = 1`、`kind: str = ""`、`frames: int = 0`、`message: str = ""`、`extra: dict[str, Any]` |
| `HelloResult` | `protocol`、`engine`、`engine_version`、`platform`、`session_id`、`pid`、`ready`、`operations: tuple[str, ...]`、`metadata: dict[str, Any]` |
| `CallResult` | `status`、`operation`、`started_mono_ms`、`completed_mono_ms`、`expected_input`、`observed_events: tuple[ObservedEvent, ...]`、`return_data`、只读属性 `duration_ms` |
| `TerminalScheduleAck` | `status: Literal["TRIGGER_SCHEDULED"]`、`operation`、`pid`、`delay_ms`、`metadata` |
| `TunnelHandle` | `mode: Literal["none", "adb", "hdc", "iproxy"]`、`local_host`、`local_port`、`remote_port`、`device_id` |

异常基类为 `TickRpcError`。`RemoteExecutionError` 携带 `code`、`message` 和 `data`。可分别捕获 `TransportClosedError`、`RpcTimeoutError` 和 `TunnelError`，处理连接断开、调用超时与隧道异常。

## 测试

开发时使用独立的 Python 环境。完整测试还需要 .NET SDK、TypeScript 编译器 `tsc` 和 Node.js 22+。Lua 适配器测试从 `PATH` 查找 `luajit` 或 `lua`，也可设置 `TICKRPC_LUA` 指向解释器。找不到解释器时跳过该项。

```shell
python -m pip install -e ".[test]"
python -m pytest -q
```

[测试套件](../tests/test_runtime.py) 覆盖本机回环连接、模拟帧、隧道、C# 测试宿主和 Node.js 适配器，并对 Unreal 源码进行契约检查。游戏构建仍需在目标平台单独验证。

## 目录结构

```text
tickrpc/
├── __init__.py                 # 公共常量、模型、异常、传输、隧道、客户端与模拟器导出
├── protocol.py                 # tickrpc/v1 常量、错误码、异常类、不可变数据模型与报文校验
├── transport.py                # FrameTransport、TcpFrameTransport、WsClientTransport、ReverseWsHub
├── tunnels.py                  # TunnelHandle、PortTunnelManager (none/adb/hdc/iproxy · 超时与UTF-8防护)
├── client.py                   # TickRpcClient JSON-RPC 2.0 客户端
├── simulator.py                # SimulatedTickHost 多帧步进与两阶段自毁模拟器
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
├── tests/test_runtime.py       # 协议、传输、模拟器、隧道与跨语言测试
├── docs/
│   ├── guide.md
│   └── guide.zh-CN.md
├── pyproject.toml
├── README.md
└── README.zh-CN.md
```

## 部署边界

仅在可信测试环境使用 TickRPC。原生 TCP 监听端口保留在本机回环地址，多设备并发时分配独立转发端口。反向 WebSocket 用于本机或受控测试内网。不要在公开发布的游戏中启用这些端点。

JSON 使用 UTF-8 编码，避免 `NaN` 和 `Infinity`，并遵守载荷大小限制。Python 端默认上限为 4 MiB。
