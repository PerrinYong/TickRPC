# TickRPC

**English** · [简体中文](README.zh-CN.md)

**Control a running game from Python.** TickRPC lets a test script call operations registered by the game, such as reading the current scene, moving a character, or waiting for a level to load.

## Why TickRPC?

- **One Python API across engines.** Reuse a test script across Unity, Unreal Engine, Cocos, and LayaAir when the games expose the same operations.
- **Work on the game loop.** Dispatch on the engine thread and let a handler finish over several frames. The caller gets the result, elapsed time, and any events captured by the host.
- **Run on devices or in a browser.** Use TCP for native builds and reverse WebSocket for WebGL and mini games. The Python controller has no third-party runtime dependencies.

## Try it locally

Install with Python 3.12+ and Git.

```shell
python -m pip install git+https://github.com/PerrinYong/TickRPC.git
```

Run this example without a game or device. The simulator registers `scene.name` and replies after two ticks.

```python
from tickrpc import SimulatedTickHost, TickRpcClient

with SimulatedTickHost() as host:
    host.register_operation("scene.name", lambda args, ctx: {"name": "Arena"}, ticks=2)
    with TickRpcClient.connect_tcp(*host.start_tcp()) as client:
        result = client.call("scene.name")
        print(result.return_data["name"])  # Arena
```

## Connect to a game

For a native Unity build, attach [TickRpcHost](runtimes/unity/TickRpcHost.cs) to a GameObject. In another component on the same object, register the operation in `Start()`.

```csharp
var host = GetComponent<TickRpc.TickRpcHost>();
host.RegisterOperation("scene.name", ctx =>
{
    ctx.ReturnData["name"] = UnityEngine.SceneManagement.SceneManager.GetActiveScene().name;
});
host.StartTcp();
```

Start the game, then run this on the same computer to read the actual scene name.

```python
from tickrpc import TickRpcClient

with TickRpcClient.connect_tcp() as client:
    print(client.call("scene.name").return_data["name"])
```

Enable TickRPC only in trusted test environments.

[Host SDKs](docs/guide.md#host-sdks) · [Device tunnels and WebSocket](docs/guide.md#transports) · [Protocol](docs/guide.md#protocol) · [Tests](docs/guide.md#tests)
