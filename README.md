# TickRPC (`tickrpc`)

轻量、零第三方依赖、面向跨游戏引擎实时自动化控制与测试编排的 **JSON-RPC 2.0** 协议库（协议标识：`tickrpc/v1`）。

TickRPC 将控制端（Python 3.12+）与被测游戏进程解耦，通过**帧循环对齐派发**、**空闲零 GC 扰动**、**原生 TCP + 沙箱反向 WebSocket 双模穿透**、**跨帧异步协程回执**与**两阶段自毁预确认**，同时覆盖原生桌面/移动端（Android、iOS、Windows、macOS、OpenHarmony）以及禁止监听端口的浏览器 WebGL / 小游戏沙箱环境。

> 本库保持零业务前缀、零外部运行时依赖与零反向宿主耦合，可直接作为独立开源包集成至任意游戏引擎或跨进程帧驱动宿主。

## 安装与测试

Python 控制端使用 Python 3.12+ 标准库。仓库根目录也是 Python 包目录，克隆后可直接安装。

```shell
git clone https://github.com/PerrinYong/TickRPC.git
cd TickRPC
python -m pip install .
python -c "from tickrpc import TickRpcClient, SimulatedTickHost"
```

宿主 SDK 源码位于 [runtimes](runtimes/)，也随 wheel 交付。按引擎选用 [Unity](runtimes/unity/)、[Unreal](runtimes/unreal/)、[TypeScript](runtimes/typescript/) 或 [Lua](runtimes/lua/)。宿主负责注册业务操作和采集实际输入，Python 端按操作名发起调用。

也可以在使用方的 Python 导入根目录执行 `git submodule add https://github.com/PerrinYong/TickRPC.git tickrpc`。保留小写目录名即可直接 `import tickrpc`。

开发时使用独立虚拟环境，执行 `python -m pip install -e ".[test]"` 和 `python -m pytest -q`。完整测试还需要 .NET SDK、TypeScript 编译器和 Node.js 22+。测试使用本机回环连接、C# 测试宿主和 Node.js，不依赖真机。Lua 动态测试从 PATH 查找 `luajit` 或 `lua`，也可以设置 `TICKRPC_LUA` 指向解释器。未安装时跳过该项。

## 核心特性

- **帧循环对齐与跨帧协程（Tick-Aligned Dispatch）**：后台读取线程独立收包，主线程帧步进（Tick）安全派发，原生支持同步调用与跨多帧协程 / `Promise` / 定时器异步回执。
- **零空闲观测扰动（Zero Idle Perturbation）**：原生端空闲帧仅执行一次原子计数读取（`0` 锁、`0 B/tick` GC），接收缓冲启动期预分配；运行时内部严禁调用引擎错误日志接口，避免污染被测异常采集通道。
- **双模沙箱穿透与半开连接隔离（Dual-Mode Transport）**：
  - `tcp-listen`：原生端仅监听 `127.0.0.1:15009`，采用 `4B-BE uint32 Length + UTF-8 JSON` 分帧；监听 `Accept` 线程与每连接读取线程完全解耦，空闲或半开 TCP 连接绝不阻塞后续客户端接入；宿主机经 `adb forward` / `hdc fport` / `iproxy`（内置命令超时与 UTF-8 容错解码）或本地回环连接。
  - `ws-reverse`：无监听 Socket 能力的 WebGL / 小游戏 / 跨端脚本宿主主动出站连入宿主机 RFC 6455 `ReverseWsHub`（默认路径 `/tickrpc`），上层 JSON-RPC 2.0 报文 100% 同构。
- **五端统一的协议状态与错误码契约**：Python 模拟器、Unity C#、TypeScript、Unreal C++ 与 Cocos2d-x Lua 五端统一 `rpc.ensure_ready` 就绪状态语义、JSON-RPC 2.0 标准错误响应（`-32700` Parse error / `-32600` Invalid Request）及无 `id` Notification 静默处理。
- **结构化观测回执与两阶段自毁预确认**：`rpc.call` 返回单调时钟耗时与独立钩子捕获的 `observed_events`；破坏性崩溃/强退动作走 `rpc.schedule_terminal`，先刷出 `TRIGGER_SCHEDULED`（含 `pid`）再延迟触发致命操作，支持上层监控进程退出与冷启动重连。
- **Python 端零第三方依赖**：仅使用 Python 3.12+ 标准库（`socket`、`selectors`、`struct`、`hashlib`、`base64`、`json`、`threading`、`subprocess`、`time`、`dataclasses`）。

## 整体架构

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

    subgraph TARGET["被测引擎运行时（tickrpc/runtimes/）"]
        UNITY["Unity C# + .jslib<br/>TickRpcHost.cs / TickRpcWebSocket.jslib"]
        UE["Unreal 4.26~5.4 / OHOS C++<br/>TickRpcServer.h / TickRpcServer.cpp"]
        TS["TypeScript（Cocos / Laya / 小游戏）<br/>TickRpcAgent.ts"]
        LUA["Cocos2d-x Lua<br/>tickrpc.lua"]
    end

    TUN <-->|"4B-BE Length + UTF-8 JSON<br/>127.0.0.1:15009"| UNITY
    TUN <-->|"4B-BE Length + UTF-8 JSON<br/>127.0.0.1:15009"| UE
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>出站反向连接"| UNITY
    HUB <-->|"RFC 6455 Text/Binary Frame<br/>出站反向连接"| TS
    HUB <-->|"RFC 6455 UTF-8 Text Frame<br/>出站反向连接"| LUA
    CLI -.->|"本地回环测试"| SIM
```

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
├── pyproject.toml
└── README.md
```

## 协议规范（`tickrpc/v1`）

### 常量、帧格式与标准错误码

| 常量 | 默认值 | 说明 |
|---|---|---|
| `PROTOCOL_VERSION` | `"tickrpc/v1"` | 协议版本标识 |
| `DEFAULT_TCP_PORT` | `15009` | 原生端默认本地回环监听端口 |
| `DEFAULT_WS_PATH` | `"/tickrpc"` | `ReverseWsHub` 默认 WebSocket 路径 |
| `MAX_FRAME_BYTES` | `4 * 1024 * 1024`（4 MiB） | 单帧最大字节数上限（防畸形包内存溢出） |
| `ERR_PARSE_ERROR` | `-32700` | JSON 语法损坏或非法 UTF-8 帧负载（返回 `"id": null`） |
| `ERR_INVALID_REQUEST` | `-32600` | 非 JSON 对象（含数组批请求）、非法 `id` 类型或缺失/空字符串 `method` |
| `ERR_METHOD_NOT_FOUND` | `-32601` | 未知 JSON-RPC 方法或未注册的 `operation` |
| `ERR_INVALID_PARAMS` | `-32602` | `params` 结构或字段类型不合法 |
| `ERR_OPERATION_FAILED` | `-32000` | 宿主执行 `operation` 或 `ensure_ready` 回调时抛出运行期异常 |

- **TCP 分帧（`tcp-listen`）**：`[4 字节无符号大端整数 Length (uint32 BE)] + [Length 字节 UTF-8 JSON]`。
- **WebSocket 分帧（`ws-reverse`）**：标准 RFC 6455 Frame（支持分片续帧重组、客户端 4 字节掩码、`125 / 126 / 127` 长度编码与 Ping/Pong/Close 控制帧；读超时不丢弃半帧字节），负载 JSON 与 TCP 模式字节级完全一致。
- **Notification 静默契约**：凡是不携带 `"id"` 键的合法 JSON-RPC Notification（如客户端连入后的主动 `rpc.hello` 或单向 `rpc.quiesce`），宿主执行后不发送任何响应帧。

### 5 个标准 JSON-RPC 2.0 方法

| 方法名 | 方向 | 说明 |
|---|---|---|
| `rpc.hello` | 双向（WS 连入后客户端可主动推 Notification；TCP 连入后控制端发起 Request） | 汇报或查询协议版本、引擎名与版本、平台、`session_id`、`pid`、`ready` 状态、已注册 `operations` 与扩展 `metadata` |
| `rpc.ensure_ready` | 控制端 → 宿主 | 传入可选 `config` 触发或轮询宿主就绪状态（五端统一状态机语义见下文） |
| `rpc.call` | 控制端 → 宿主 | 在主线程 Tick（或跨帧协程/Timer/Promise）执行指定 `operation`，返回单调时钟耗时、`expected_input`、独立钩子捕获的 `observed_events` 与 `return_data` |
| `rpc.schedule_terminal` | 控制端 → 宿主 | **破坏性/自毁操作两阶段预确认**：注册延迟 `delay_ms`（默认 `20` ms）后的致命动作，立即刷出 `TRIGGER_SCHEDULED`（含 `pid`）后执行并断开连接 |
| `rpc.quiesce` | 控制端 → 宿主 | 声明进入持续 `duration_ms` 的安静观察/性能基准采样窗口，期间宿主禁止输出额外辅助日志或主动刺激 |

#### 五端统一的 `rpc.ensure_ready` 状态语义

1. **未注册自定义 `ensure_ready` 处理函数时**：宿主如实返回当前 `{"ready": <当前布尔值>}`，绝不将初始 `ready=false` 静默翻转为 `true`。
2. **已注册自定义 `ensure_ready(config)` 处理函数时**：
   - 若返回字典显式包含布尔字段 `"ready": false` 或 `"ready": true`，宿主内部 `ready` 状态同步更新为该布尔值并原样返回结果字典；
   - 若处理函数正常返回字典但省略了 `"ready"` 键，宿主自动将自身标记为 `ready=true`，并在响应字典中补齐 `"ready": true`。

#### `rpc.call` 请求与响应示例

```json
// Request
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

// Response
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

#### 两阶段自毁预确认时序（`rpc.schedule_terminal`）

```mermaid
sequenceDiagram
    participant C as "TickRpcClient"
    participant H1 as "宿主进程 #1 (PID=18420)"
    participant OS as "设备/进程管理器"
    participant H2 as "宿主进程 #2 (PID=19105)"

    C->>H1: rpc.schedule_terminal(operation="crash.native", delay_ms=20)
    Note over H1: 注册 +20ms 延迟触发器<br/>立即序列化并 Flush 底层 Socket
    H1-->>C: { status: "TRIGGER_SCHEDULED", operation: "crash.native", pid: 18420, delay_ms: 20 }
    Note over H1: +20ms 后执行致命动作并退出
    H1--xC: 连接断开（wait_for_disconnect() 返回 True）
    C->>OS: 确认进程退出并触发冷启动重拉
    OS->>H2: 启动新进程 (PID=19105)
    C->>H2: 重建连接并调用 rpc.hello() + rpc.ensure_ready() 确认新 PID 就绪
```

### Python 核心数据模型与异常

全部数据模型为 `@dataclass(frozen=True)`，提供 `to_dict() -> dict[str, Any]` 与 `from_dict(raw: Mapping[str, Any])`：

| 类型 | 关键字段 / 属性 |
|---|---|
| `ObservedEvent` | `hook: str`、`count: int = 1`、`kind: str = ""`、`frames: int = 0`、`message: str = ""`、`extra: dict[str, Any]` |
| `HelloResult` | `protocol`、`engine`、`engine_version`、`platform`、`session_id`、`pid`、`ready`、`operations: tuple[str, ...]`、`metadata: dict[str, Any]` |
| `CallResult` | `status`、`operation`、`started_mono_ms`、`completed_mono_ms`、`expected_input`、`observed_events: tuple[ObservedEvent, ...]`、`return_data`、只读属性 `duration_ms` |
| `TerminalScheduleAck` | `status: Literal["TRIGGER_SCHEDULED"]`、`operation`、`pid`、`delay_ms`、`metadata` |
| `TunnelHandle` | `mode: Literal["none", "adb", "hdc", "iproxy"]`、`local_host`、`local_port`、`remote_port`、`device_id` |

异常层次：`TickRpcError` 为基类，下设 `RemoteExecutionError`（含 `code: int`、`message: str`、`data: Any`）、`TransportClosedError`、`RpcTimeoutError` 与 `TunnelError`。

## Python 快速上手

### 1. 原生 TCP + 端口隧道（`TickRpcClient` + `PortTunnelManager`）

```python
from tickrpc import DEFAULT_TCP_PORT, PortTunnelManager, TickRpcClient

with PortTunnelManager(command_timeout=15.0) as tunnels:
    # mode 可选 "none" | "adb" | "hdc" | "iproxy"
    handle = tunnels.open_tunnel("adb", remote_port=DEFAULT_TCP_PORT, device_id="emulator-5554")
    with TickRpcClient.connect_tcp(
        handle.local_host,
        handle.local_port,
        connect_timeout=5.0,
        default_timeout=30.0,
    ) as client:
        hello = client.hello(client_meta={"controller": "python"})
        ready_state = client.ensure_ready(config={})
        assert ready_state["ready"] is True

        res = client.call(
            "log.exception",
            args={"message": "hello tickrpc"},
            context={"iteration": 1},
        )
        print(res.status, res.duration_ms, res.observed_events)

        client.quiesce(500)

        # 两阶段自毁预确认
        ack = client.schedule_terminal("crash.native", delay_ms=20)
        assert ack.status == "TRIGGER_SCHEDULED"
        assert client.wait_for_disconnect(timeout=5.0)
```

隧道行为说明（所有外部子进程均带 `command_timeout` 超时保护与 UTF-8 `errors="replace"` 解码）：
- `none`：直接返回 `local_port or remote_port`，不启动外部进程。
- `adb`：执行 `adb [-s <id>] forward tcp:0 tcp:<remote>` 并解析动态分配的本地端口，退出时按 LIFO 顺序 `--remove`。
- `hdc`：先绑定内核 `127.0.0.1:0` 分配空闲端口，再调用 `hdc [-t <id>] fport tcp:<local> tcp:<remote>`。
- `iproxy`：拉起后台 `iproxy` 子进程并轮询本地端口就绪（若子进程提前退出则立即快速失败，不空等超时）。

### 2. 反向 WebSocket（`ReverseWsHub`）

```python
from tickrpc import DEFAULT_WS_PATH, ReverseWsHub

with ReverseWsHub(host="127.0.0.1", port=0, path=DEFAULT_WS_PATH) as hub:
    print("将此地址通过启动参数/URL Query 注入客户端:", hub.ws_url)
    client, hello = hub.accept_client(
        session_id="session-001",
        timeout=30.0,
        default_call_timeout=30.0,
    )
    with client:
        res = client.call("scene.load", args={"name": "arena"})
        print(hello.engine, res.status, res.duration_ms)
```

### 3. 本地多帧步进模拟器（`SimulatedTickHost`）

无需真机或真实引擎进程，即可在单元测试中验证 `ensure_ready` 状态切换、跨帧异步调用、JSON-RPC 错误响应与崩溃断连流程：

```python
from tickrpc import CallResult, ObservedEvent, SimulatedTickHost, TickRpcClient

host = SimulatedTickHost(engine="sim", engine_version="1.0", platform="desktop", ready=False)
host.set_ensure_ready_handler(lambda cfg: {"boot_mode": cfg.get("mode", "default")})
host.register_operation(
    "physics.warmup",
    lambda args, ctx: CallResult(
        status="COMPLETED",
        operation="physics.warmup",
        observed_events=(ObservedEvent(hook="physics.step", count=3, kind="tick"),),
        return_data={"frames": args.get("frames", 3)},
    ),
    ticks=3,  # 模拟跨 3 帧异步完成
)

# 模式 A：TCP 监听（Accept 与读取线程解耦，半开连接不阻塞）
addr, port = host.start_tcp("127.0.0.1", 0)
with TickRpcClient.connect_tcp(addr, port) as client:
    assert client.ensure_ready(config={"mode": "fast"})["ready"] is True
    result = client.call("physics.warmup", args={"frames": 3})
    print(result.observed_events)
host.close()

# 模式 B：也可调用 host.connect_ws(hub.ws_url) 连接 ReverseWsHub
```

## 如何复用宿主 SDK

各语言共享 `tickrpc/v1` 协议。同一语言内，基类维护操作注册表、握手、就绪状态、请求分派、错误和回执。引擎适配层提供帧调度、计时、连接生命周期和引擎信息。游戏代码在实例上注册操作。

| 语言 | 复用入口 | 现有实现 | 新宿主需要提供 |
|---|---|---|---|
| C# | `TickRpcSession`、`TickRpcTcpSession` | `TickRpcHost` 组合内部 `UnitySession` | 引擎信息、主线程 Tick、协程启动、延时和连接关闭。TCP 子类自带监听与收包 |
| TypeScript | `TickRpcAgentBase`、`TickRpcAgent`、`FrameTickRpcAgent` | 通用 WebSocket、Cocos Creator、LayaAir | 已有 WebSocket 时只需实现调度。自有通道实现 `sendText`、`close`，并调用 `handleRawMessage` |
| Lua | `AgentBase:extend()` | `CocosAgent` | 连接创建、事件绑定、发送和延时回调 |
| C++ | `FTickRpcSession` | `FTickRpcServer` | 提供宿主信息、时钟、进程号、回包和延时执行。基类依赖 Unreal Core 与 Json 类型 |

只增加游戏操作时，复用现有宿主即可。新增引擎适配时，测试握手操作列表、执行线程、延时单位、独立观测、异常回执与重连隔离。终止类操作先回传 `TRIGGER_SCHEDULED`，再交给宿主调度。该确认只表示已接受调度。

为保留单文件复制方式，各基类与对应适配器放在同一个源码文件。Python 调用和协议字段保持不变。

## 多引擎运行时接入指南

所有客户端运行时均坚持：**显式操作注册表（避免重型反射）**、**空闲帧零锁零分配**、**完整的 `-32700` / `-32600` 错误响应**与**严禁内部调用引擎错误日志接口**。

### Unity（`runtimes/unity/TickRpcHost.cs` + `TickRpcWebSocket.jslib`）

- 命名空间：`namespace TickRpc`。Unity 继续使用 `TickRpcHost` 组件，公开注册与启动方法不变。WebGL 另带 `TickRpcWebSocket.jslib`。
- 其他 C# 宿主可在编译时定义 `TICKRPC_CORE_ONLY` 排除 Unity 引用，继承 `TickRpcTcpSession` 并在主线程每帧调用 `Tick()`。自带传输时改为继承 `TickRpcSession`，收到完整消息后调用 `EnqueueJsonMessage(json, reply)`。
- 原生平台（Android / iOS / Windows / macOS / OpenHarmony）将监听 `_acceptThread` 与每连接 `ClientSession` 读取线程解耦，半开或空闲 TCP 连接绝不阻塞新客户端接入；主线程 `Update()` 调用 `Tick()`，通过 `Volatile.Read(ref _pendingCount) == 0 && _activeCoroutines == 0` 短路，空闲帧 `0` 锁、`0 B` GC。
- 同时支持同步委托（`RegisterOperation`）、`IEnumerator` 多帧协程（`RegisterCoroutine`）、`SetReady` / `SetEnsureReadyHandler` 以及两阶段延迟触发的 `rpc.schedule_terminal`。
- WebGL 与微信/抖音小游戏通过 `TickRpcWebSocket.jslib`（显式声明 Emscripten `__deps: ["$TickRpcWsState"]` 与旧连接回调隔离守卫）桥接浏览器 `WebSocket` 或 `wx.connectSocket`，主动连入宿主机 `ReverseWsHub`。
- 内部不调用 `Debug.LogError` / `Debug.LogException`，协议或参数错误统一通过 JSON-RPC `error` 字段回传。

### TypeScript（`runtimes/typescript/TickRpcAgent.ts`）

- 零第三方依赖单文件模块，同时通过**无 `DOM` 类型库（`lib: ["es2022"]`, `types: []`，契合小游戏与 JSB 标准配置）**与含 `DOM` 环境的 `tsc --strict` 编译门禁。
- 兼容 **Cocos Creator 2.x / 3.x**、**LayaAir 3.x**、标准 Web 浏览器及微信/抖音小游戏（自动适配 `WebSocket` / `wx.connectSocket` / `tt.connectSocket`），内置旧 Socket 回调隔离守卫。
- 导出 `decodeIncomingData`，原生支持文本帧与二进制 WebSocket 帧（`Uint8Array` / `ArrayBuffer` / `DataView`）解码：优先使用 `globalThis.TextDecoder`，在缺失 `TextDecoder` 的精简运行时自动切换纯 TypeScript UTF-8 解码回退。
- 支持同步返回值、`Promise` 异步步骤及 `setReady` / `setEnsureReadyHandler`。

`TickRpcAgent` 沿用收到消息后立即派发的行为。需要在引擎帧中派发时，按目标选择一个适配器。传入当前组件或计时器，无需引入引擎类型包。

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

### Unreal Engine（`runtimes/unreal/TickRpcServer.h` + `TickRpcServer.cpp`）

- 核心类：`FTickRpcServer` 与栈上日志观察器 `FScopedTickLogObserver`（基于 `FOutputDevice`），面向 **UE 4.26 / 4.27 / 5.4 与 OpenHarmony 分支**设计，仅依赖引擎内置基础模块。
- 将 `FSocket` 监听 `Accept` 循环与每客户端 `FClientReaderRunnable` 读取线程完全解耦（通过 `uint64 ConnectionId` 路由响应，消除请求队列悬挂裸指针，配合 `ServerAliveFlag` 与 `TerminalTickerHandles` 安全回收生命周期），防止半开连接阻塞后续握手。
- 使用 `std::atomic<int32>` 原子计数短路主线程回调，并通过宏兼容 UE4 `FTicker` 与 UE5 `FTSTicker`。

### Cocos2d-x Lua（`runtimes/lua/tickrpc.lua`）

- 采用纯模块化 `return tickrpc` 导出，**不写入全局命名空间**，完全兼容 `CC_DISABLE_GLOBAL` 严格模式。
- 优先复用 `cjson.safe`（绑定 `cjson.empty_array_mt` 与 `cjson.null`，确保空数组稳定序列化为 `[]`），并在无 `cjson` 环境下内置完整支持 Unicode 代理对（Surrogate Pair）转 UTF-8（`codepoint_to_utf8`）的纯 Lua JSON 编解码器。
- 适配 `cc.WebSocket` 出站连接 `ReverseWsHub`（含旧连接实例隔离守卫），支持跨帧/定时异步步骤与五端统一的 `ensure_ready` 及 JSON-RPC 2.0 错误响应语义。

`tickrpc.new_agent(opts)` 仍返回 Cocos2d-x 适配器。其他 Lua 宿主可以用 `local Host = tickrpc.AgentBase:extend()` 创建子类，设置 `Host.engine_name`，按需覆盖 `create_socket`、`bind_socket` 和 `send_text`，再通过 `Host:new(opts)` 创建实例。基类默认使用 `ws_factory(url)` 与 socket 的 `on_open/on_message/on_close/send/close` 方法。通过 `opts.schedule_once(delay_s, fn)` 提供秒级调度，通过 `opts.clock_ms()` 提供毫秒时钟。

## 传输安全与工程边界

- 原生 TCP 宿主默认只绑定 `127.0.0.1` 回环地址，避免暴露局域网监听端口或触发系统防火墙弹窗；多设备并发测试由 `PortTunnelManager` 动态分配本地端口隔离。
- 单帧长度强制受 `MAX_FRAME_BYTES`（4 MiB）保护；编码统一强制 UTF-8（拒绝 `NaN` / `Infinity` 非标准 JSON 数值），杜绝跨区域 Windows / Android 默认字符集导致的乱码。
- `ws-reverse` 面向受控本地回环或测试内网调试环境（小游戏开发调试模式下可直接连接 `ws://<host>:<port>/tickrpc`）；公网生产环境请勿挂载本运行时。
