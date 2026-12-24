# TickRPC

[English](README.md) · **简体中文**

**用 Python 控制正在运行的游戏。** TickRPC 让自动化测试脚本直接调用游戏注册的操作，例如读取当前场景、移动角色或等待关卡加载完成。

## 为什么用 TickRPC？

- **一套脚本覆盖多个引擎。** Unity、Unreal Engine、Cocos 和 LayaAir 游戏只要提供相同的操作，就能复用同一套 Python 测试脚本。
- **按游戏帧执行。** 操作可在引擎主线程派发，跨多帧完成。调用方能拿到返回值、耗时和宿主采集的事件。
- **兼顾原生和浏览器环境。** 原生应用可用 TCP，WebGL 和小游戏可用反向 WebSocket。Python 控制端没有第三方运行时依赖。

## 本地试用

使用 Python 3.12+ 和 Git 安装。

```shell
python -m pip install git+https://github.com/PerrinYong/TickRPC.git
```

无需游戏或设备即可运行下面的示例。模拟器注册 `scene.name` 操作，两帧后返回场景名。

```python
from tickrpc import SimulatedTickHost, TickRpcClient

with SimulatedTickHost() as host:
    host.register_operation("scene.name", lambda args, ctx: {"name": "Arena"}, ticks=2)
    with TickRpcClient.connect_tcp(*host.start_tcp()) as client:
        result = client.call("scene.name")
        print(result.return_data["name"])  # Arena
```

## 接入游戏

以 Unity 原生应用为例，给一个游戏对象挂载 [TickRpcHost](runtimes/unity/TickRpcHost.cs)，在同一对象的另一个组件的 `Start()` 中注册操作。

```csharp
var host = GetComponent<TickRpc.TickRpcHost>();
host.RegisterOperation("scene.name", ctx =>
{
    ctx.ReturnData["name"] = UnityEngine.SceneManagement.SceneManager.GetActiveScene().name;
});
host.StartTcp();
```

启动游戏后，在同一台电脑上运行以下代码，读取游戏当前的场景名。

```python
from tickrpc import TickRpcClient

with TickRpcClient.connect_tcp() as client:
    print(client.call("scene.name").return_data["name"])
```

仅在可信测试环境启用 TickRPC。

[宿主 SDK](docs/guide.zh-CN.md#宿主-sdk) · [设备隧道与 WebSocket](docs/guide.zh-CN.md#传输方式) · [协议](docs/guide.zh-CN.md#协议) · [测试](docs/guide.zh-CN.md#测试)
