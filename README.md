# Edge-Collector V2

C++17 / Linux 工业边缘数据采集网关，包含设备模拟器、边缘网关与中心服务。V2 在 V1 可靠持久化与补传的基础上改造网关网络层。V1 的 ARM 实机记录与 V2 的 x86-64 测试应区分，不能直接比较性能。

```mermaid
flowchart LR
  D[Device simulator] -->|TCP framed messages| G[Gateway Reactor]
  G -->|bounded tasks| W[DatabaseWriter]
  W --> S[(SQLite Outbox)]
  W -->|bounded results + eventfd| G
  S --> R[Retry thread]
  R -->|TCP| C[Center]
  C --> T[(SQLite)]
```

## 构建运行

Linux、支持 C++17 的编译器、CMake 3.16+、SQLite3 开发库。

```bash
sudo apt install build-essential cmake libsqlite3-dev
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
mkdir -p data
```

在项目根目录分别启动 `./build/center`、`./build/gateway`、`./build/device_sim`，设备端输入 `dev1|evt1|1|1700000000000|25.3`，预期返回 `GATEWAY_STORED`。五个字段依次为设备 ID、事件 ID、序号、毫秒时间戳、温度；输入 `quit` 退出。服务使用回环地址和固定端口 9000/9001。

## 实现

- 单 EventLoop、epoll LT、非阻塞 Socket、RAII、长度帧、动态 EPOLLOUT。
- DatabaseWriter 串行管理写事务；任务入队时预留完成结果槽位，防止停止事件循环后写线程因结果队列满而死锁；eventfd 通知合并。
- 数据库队列与全局输出水位独立判断；单连接输出水位独立于全局暂停。限制连接数量及逻辑待发送字节数。超限断开时设备需重传未确认消息。
- TCP FIN 后追踪在途写任务，待响应交给内核后结束发送方向；30 秒收尾期限、60 秒暂停期限；timerfd 超时扫描，signalfd 接收退出信号。
- 本地事务提交后返回 GATEWAY_STORED；只有中心明确返回 CENTER_STORED 才提交 delivered 状态更新，其他响应保留待转发记录。

## 参数（实验初值）

| 环境变量 | 默认值 |
|---|---:|
| EC_TASK_QUEUE_CAP | 1024 |
| EC_RESULT_QUEUE_CAP | 2048 |
| EC_DB_HIGH_WM / EC_DB_LOW_WM | 768 / 256 |
| EC_CONN_OUTPUT_WM | 262144 |
| EC_GLOBAL_OUTPUT_LIMIT | 16777216 |
| EC_MAX_CONNECTIONS | 128 |
| EC_IDLE_TIMEOUT_S / EC_WRITE_TIMEOUT_S | 60 / 30 |
| EC_WRITE_DELAY_MS | 0（测试注入） |

单连接应用输出硬上限为高水位的两倍，低水位为高水位的一半。实际可接受在途任务数同时受任务队列与完成结果槽位限制。队列满时明确返回 STORE_FAILED，不确认未提交数据。

## 回归测试

确保 9000/9001 端口未被占用，在项目根目录运行：

```bash
python3 tests/regression_v2.py build
```

使用临时数据库，验证负向中心 ACK 保留 Outbox、重复上传、非法消息拒绝、ACK 丢失补传、三条在途任务半关闭、极小结果队列满载 SIGTERM 退出。当前本地 Linux Release 构建与这三组回归通过。

## 边界

- V2 尚未重新在 i.MX6ULL 旧版 SDK 上编译部署；尚无 V1/V2 同负载性能对照。
- 字节上限针对应用层待发送数据，不等同于 RSS 硬限制；输入帧有 1 MiB 长度上限，任务队列按条数限制。尚未完成长时间慢客户端与全局内存压力测试。
- 网关停止时确保已接受的任务排空并提交，网络 ACK 尽力发送；不能保证对端已经收到，仍依赖重试与幂等。Center 本身未改造为同样的优雅退出架构。
- 现有设备模拟器采用逐条请求—响应模式；流水线混合失败与成功响应缺少逐请求 ACK ID，暂不宣称支持任意乱序 ACK。中心拒绝/未知错误保留记录等待重试，永久错误分类仍可完善。
