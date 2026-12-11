// V2.2 网络 I/O 与数据库解耦（阶段三）
//
// 架构：
//   EventLoop 线程（Reactor）：收发、帧解析、连接管理、ACK 回传
//   DatabaseWriter 线程：唯一写库线程，串行执行 INSERT / mark_delivered /
//                        mark_quarantined（SQLite WAL 单写事务）
//   retry 线程：只负责 Outbox 扫描（读）与 Center 网络转发，
//               写库动作统一投递到 DatabaseWriter
//
// 关键语义（保持不变）：
//   设备消息 -> 投递 Writer -> COMMIT 成功 -> 才回 GATEWAY_STORED
//   入队成功 != 持久化成功；Center 确认 != 网关本地确认。
//
// 结果回传：Writer 完成后通过 result_notify_ -> loop.queueInLoop，
// 在 EventLoop 线程 drain 结果队列，按 request_id 查找连接回 ACK。

#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/signalfd.h>
#include <sys/timerfd.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <iostream>
#include <memory>
#include <algorithm>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "device_message.h"
#include "net_timeout.h"
#include "net/EventLoop.hpp"
#include "net/TcpServer.hpp"
#include "protocol/FrameCodec.hpp"
#include "protocol.h"
#include "storage/DatabaseWriter.hpp"
#include "storage/StoreTask.hpp"
#include "common/ShutdownController.hpp"

namespace {
constexpr uint16_t kGatewayPort = 9000;
constexpr uint16_t kCenterPort = 9001;

// V2.2 资源初始配置（V2.3 扩展为完整背压参数）
constexpr size_t kTaskQueueCapacity = 1024;
constexpr size_t kResultQueueCapacity = 2048;

// V2.3 背压水位（实验初始值，正式参数需实测）
constexpr size_t kDbHighWatermark = 768;
constexpr size_t kDbLowWatermark = 256;
constexpr size_t kPerConnOutputHighWatermark = 256 * 1024; // 256 KiB
constexpr size_t kGlobalOutputLimit = 16 * 1024 * 1024;   // 16 MiB

// V2.4 超时默认值（秒）。可用环境变量覆盖，便于测试。
constexpr int64_t kDefaultIdleTimeoutS = 60;
constexpr int64_t kDefaultWriteTimeoutS = 30;

static int64_t envInt64(const char* name, int64_t fallback) {
    const char* v = std::getenv(name);
    if (!v) return fallback;
    try { return std::stoll(v); } catch (...) { return fallback; }
}

static size_t envSizeT(const char* name, size_t fallback) {
    const auto v = envInt64(name, static_cast<int64_t>(fallback));
    return v > 0 && v <= 1024LL * 1024 * 1024 ? static_cast<size_t>(v) : fallback;
}

// 数据库队列背压状态机（仅 EventLoop 线程访问）。
class DbBackpressure {
public:
    DbBackpressure(size_t high, size_t low) : high_(high), low_(low) {}

    // 返回 true 表示暂停状态发生变化，调用方应 pause/resume 所有连接。
    bool update(size_t pending, bool& paused) {
        if (!paused && pending >= high_) {
            paused = true;
            return true;
        }
        if (paused && pending <= low_) {
            paused = false;
            return true;
        }
        return false;
    }

private:
    size_t high_;
    size_t low_;
};

// 待确认请求：记录 connId 与连接弱引用。仅在 EventLoop 线程访问。
struct PendingRequest {
    uint64_t conn_id = 0;
    std::weak_ptr<net::TcpConnection> conn;
};

// 与 V1 相同的 Center 转发实现（阻塞式，仅在补传线程使用）。
bool forward_to_center(const std::string& message_id,
                      const std::string& raw,
                      std::string& center_response) {
    const int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return false;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(kCenterPort);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    bool ok = set_io_timeout(fd, 2000) &&
              connect_with_timeout(
                  fd, reinterpret_cast<sockaddr*>(&addr),
                  sizeof(addr), 2000);

    if (ok) {
        const std::string envelope = message_id + "\n" + raw;
        ok = tcp::send_message(fd, envelope) &&
             tcp::recv_message(fd, center_response);
    }

    if (!ok) {
        const int saved_errno = errno;
        std::cerr << "[network] center communication failed: "
                  << std::strerror(saved_errno) << '\n';
        close(fd);
        errno = saved_errno;
        return false;
    }

    close(fd);
    return true;
}

} // namespace

int main() {
    // 信号屏蔽必须在创建任何线程之前完成。
    sigset_t signal_mask;
    sigemptyset(&signal_mask);
    sigaddset(&signal_mask, SIGINT);
    sigaddset(&signal_mask, SIGTERM);
    if (pthread_sigmask(SIG_BLOCK, &signal_mask, nullptr) != 0) {
        std::cerr << "[gateway] pthread_sigmask failed\n";
        return 1;
    }

    int signal_fd = signalfd(-1, &signal_mask, SFD_CLOEXEC | SFD_NONBLOCK);
    if (signal_fd < 0) {
        std::cerr << "[gateway] signalfd failed: " << std::strerror(errno) << '\n';
        return 1;
    }

    std::atomic<bool> running{true};
    std::atomic<uint64_t> next_request_id{1};

    // V2.4/V2.5 资源参数：默认值来自方案，可用环境变量覆盖以便实测调参。
    const size_t task_queue_capacity =
        envSizeT("EC_TASK_QUEUE_CAP", kTaskQueueCapacity);
    const size_t result_queue_capacity =
        envSizeT("EC_RESULT_QUEUE_CAP", kResultQueueCapacity);
    const size_t db_high_wm = std::min(task_queue_capacity, envSizeT("EC_DB_HIGH_WM", kDbHighWatermark));
    const size_t db_low_wm = std::min(db_high_wm - 1, envSizeT("EC_DB_LOW_WM", kDbLowWatermark));
    const size_t per_conn_out_wm =
        envSizeT("EC_CONN_OUTPUT_WM", kPerConnOutputHighWatermark);
    const size_t global_out_limit =
        envSizeT("EC_GLOBAL_OUTPUT_LIMIT", kGlobalOutputLimit);

    net::EventLoop loop;

    // DatabaseWriter：唯一写库线程。
    storage::DatabaseWriter writer(task_queue_capacity, result_queue_capacity);
    // TcpServer 提前声明，供下方 drain/背压 lambda 捕获。
    net::TcpServer server(&loop, kGatewayPort);
    server.setPerConnectionOutputHighWatermark(per_conn_out_wm);
    server.setGlobalOutputLimit(global_out_limit);
    server.setMaxConnections(envSizeT("EC_MAX_CONNECTIONS", 128));

    // 待确认请求表（仅 EventLoop 线程读写）。
    std::unordered_map<uint64_t, PendingRequest> pending;

    // 数据库队列背压状态机。
    DbBackpressure db_backpressure(db_high_wm, db_low_wm);
    bool db_paused = false;
    bool global_out_paused = false;
    std::atomic<bool> drain_queued{false};

    // 依据数据库队列积压与全局输出缓冲，更新读取暂停状态。
    auto update_backpressure = [&]() {
        const size_t pending_tasks = writer.pendingTasks();
        db_backpressure.update(pending_tasks, db_paused);
        const size_t out_bytes = server.totalOutputBytes();
        if (out_bytes >= global_out_limit) global_out_paused = true;
        else if (out_bytes <= global_out_limit / 2) global_out_paused = false;
        if (db_paused || global_out_paused) server.pauseAllReading();
        else server.resumeAllReading();
    };

    // 结果消费：在 EventLoop 线程 drain 结果队列并回 ACK。
    auto drain_results = [&]() {
        drain_queued.store(false);
        while (auto result = writer.pollResult()) {
            if (result->op == storage::StoreOp::kInsertMessage) {
                auto it = pending.find(result->request_id);
                if (it == pending.end()) {
                    continue; // 连接已关闭或请求已被清理
                }
                const uint64_t conn_id = it->second.conn_id;
                auto conn = it->second.conn.lock();
                pending.erase(it);

                // 优先按 connId 从服务器表查找（防止 fd 复用误响应），
                // weak_ptr 作为兜底。
                if (!conn) conn = server.findConnection(conn_id);
                if (!conn || conn->state() == net::ConnectionState::kDisconnected) {
                    // 连接已断开：数据已落库，Outbox 会负责补传，无需 ACK。
                    continue;
                }

                if (result->ok) {
                    conn->send(protocol::encodeFrame("GATEWAY_STORED"));
                } else {
                    std::cerr << "[gateway] insert failed req="
                              << result->request_id << ": "
                              << result->error << '\n';
                    conn->send(protocol::encodeFrame("STORE_FAILED"));
                }
                conn->taskFinished();
            } else {
                // mark_delivered / mark_quarantined 结果：失败时记录，
                // 补传线程下一轮会重新扫描到未送达记录并重试。
                if (!result->ok) {
                    std::cerr << "[writer] mark op failed op="
                              << static_cast<int>(result->op)
                              << " row=" << result->row_id
                              << ": " << result->error << '\n';
                }
            }
        }
        update_backpressure();
    };

    // Writer 线程完成结果后，把 drain_results 投递回 EventLoop。
    writer.setResultNotify([&] {
        if (!drain_queued.exchange(true)) loop.queueInLoop(drain_results);
    });
    std::string db_error;
    if (!writer.start("data/gateway.db", db_error)) {
        std::cerr << "[gateway] DatabaseWriter init failed: " << db_error << '\n';
        ::close(signal_fd);
        return 1;
    }



    // 设备消息回调（EventLoop 线程）。
    server.setMessageCallback(
        [&](const std::shared_ptr<net::TcpConnection>& conn) {
            auto& in = conn->inputBuffer();
            std::vector<std::string> frames;
            std::string codec_error;
            if (!protocol::decode(in, frames, codec_error)) {
                std::cerr << "[gateway] frame codec error: " << codec_error << '\n';
                conn->send(protocol::encodeFrame("REJECTED: invalid frame"));
                conn->shutdown();
                return;
            }

            for (const std::string& raw : frames) {
                if (conn->state() == net::ConnectionState::kDisconnected) break;
                DeviceMessage msg;
                std::string parse_error;
                if (!parse_device_message(raw, msg, parse_error)) {
                    conn->send(protocol::encodeFrame("REJECTED: " + parse_error));
                    continue;
                }
                if (msg.event_id.empty()) {
                    conn->send(protocol::encodeFrame("EVENT_ID_REQUIRED"));
                    continue;
                }

                const uint64_t request_id =
                    next_request_id.fetch_add(1, std::memory_order_relaxed);

                // 记录待确认请求（connId + 弱引用，连接销毁后不会悬空）。
                pending[request_id] = PendingRequest{conn->connId(), conn};

                storage::StoreTask task;
                task.op = storage::StoreOp::kInsertMessage;
                task.request_id = request_id;
                task.message = msg;
                task.raw = raw;

                if (!writer.submit(std::move(task))) {
                    // 任务队列已满：移除 pending，回 STORE_FAILED。
                    pending.erase(request_id);
                    conn->send(protocol::encodeFrame("STORE_FAILED"));
                    std::cerr << "[gateway] task queue full, rejected req="
                              << request_id << '\n';
                } else {
                    conn->taskAccepted();
                }
                update_backpressure();
                // 注意：此处不立即回 GATEWAY_STORED，等 Writer COMMIT 结果。
            }
        });

    server.start();
    std::cout << "[gateway] V2.3 Reactor+Writer+backpressure listening on 127.0.0.1:"
              << kGatewayPort << '\n';

    // 补传线程：只做读扫描 + Center 转发；写库统一投递 Writer。
    std::thread retry_thread([&]() {
        sqlite3_int64 cursor = 0;
        while (running.load(std::memory_order_acquire)) {
            // 直接用 LocalStore 的只读接口需要一个 store 实例；
            // 为避免与 Writer 内部 store 竞争，这里通过 Writer 暴露的
            // 只读快照接口读取待传记录。
            std::vector<PendingMessage> messages;
            std::string error;
            if (!writer.loadPendingAfter(cursor, messages, error)) {
                std::cerr << "[retry] load pending failed: " << error << '\n';
                cursor = 0;
                std::this_thread::sleep_for(std::chrono::seconds(2));
                continue;
            }

            if (messages.empty()) {
                cursor = 0;
                std::this_thread::sleep_for(std::chrono::seconds(2));
                continue;
            }

            bool failed = false;
            for (const auto& item : messages) {
                if (!running.load(std::memory_order_acquire)) break;
                cursor = item.id;

                DeviceMessage parsed;
                std::string parse_error;
                if (!parse_device_message(item.payload, parsed, parse_error)) {
                    storage::StoreTask q;
                    q.op = storage::StoreOp::kMarkQuarantined;
                    q.row_id = item.id;
                    q.reason = "invalid payload: " + parse_error;
                    writer.submit(std::move(q));
                    std::cerr << "[retry] quarantined id=" << item.id << '\n';
                    continue;
                }

                const std::string message_id =
                    "gateway01:" + std::to_string(item.id);
                std::string response;
                if (!forward_to_center(message_id, item.payload, response) || response != "CENTER_STORED") {
                    std::cerr << "[retry] center unavailable\n";
                    failed = true;
                    break;
                }

                // Center 确认成功：投递 mark_delivered 到 Writer 串行写库。
                storage::StoreTask d;
                d.op = storage::StoreOp::kMarkDelivered;
                d.row_id = item.id;
                if (!writer.submit(std::move(d))) {
                    failed = true; // Outbox remains pending; retry idempotently.
                    break;
                }
                std::cout << "[retry] center confirmed id=" << item.id << '\n';
            }

            if (failed || messages.size() < 100) {
                cursor = 0;
                std::this_thread::sleep_for(std::chrono::seconds(2));
            }
        }
    });

    // signalfd 通道（回调在下方 ShutdownController 之后统一设置）。
    net::Channel signal_channel(&loop, signal_fd);
    signal_channel.enableReading();

    // V2.4 超时参数（可由环境变量覆盖，便于测试）。
    const int64_t idle_timeout_s = envInt64("EC_IDLE_TIMEOUT_S", kDefaultIdleTimeoutS);
    const int64_t write_timeout_s = envInt64("EC_WRITE_TIMEOUT_S", kDefaultWriteTimeoutS);

    // 优雅退出协调器（分阶段关闭，幂等）。
    common::ShutdownController shutdown(running);
    shutdown.onStopAccepting([&] {
        // 停止接受新连接：关闭监听 fd（Acceptor 随 server 析构，这里先停读）。
        server.stopAccepting();
    });
    shutdown.onStopRetry([&] {
        running.store(false, std::memory_order_release);
        if (retry_thread.joinable()) retry_thread.join();
    });
    shutdown.onStopWriter([&] {
        // 关闭任务队列并排空剩余写任务（COMMIT 落盘）。
        writer.stop();
    });
    shutdown.onDrainResults([&] {
        // Writer 停止后，把残留结果在当前线程 drain 一次（尽量发出 ACK）。
        drain_results();
    });
    shutdown.onCloseConnections([&] {
        // 关闭所有连接并回收 fd。
        server.closeAllConnections();
    });
    shutdown.onStopLoop([&] {
        loop.quit();
    });

    // signalfd 监听退出信号。
    // 注意：此处运行在 EventLoop 事件分发栈中，不能同步销毁仍在本轮
    // active 列表里的 Channel（会导致悬空/对已关 fd  epoll_ctl）。
    // 只请求停止并让 loop 退出；真正的分阶段关闭在 loop.loop() 返回后执行。
    signal_channel.setReadCallback([&] {
        struct signalfd_siginfo siginfo{};
        while (::read(signal_fd, &siginfo, sizeof(siginfo)) == sizeof(siginfo)) {
            std::cout << "[gateway] signal " << siginfo.ssi_signo
                      << " received, stopping loop\n";
        }
        shutdown.requestStop();
        loop.quit();
    });

    // 周期 timerfd：每 500ms 做背压检查；每 1s 做连接超时扫描。
    // timer_channel 必须与 loop 同生命周期（声明在 main 作用域），
    // 不能放在 if 块内，否则块结束即析构而 epoll 仍持有其指针。
    int timer_fd = ::timerfd_create(CLOCK_MONOTONIC, TFD_NONBLOCK | TFD_CLOEXEC);
    std::unique_ptr<net::Channel> timer_channel;
    if (timer_fd >= 0) {
        itimerspec ts{};
        ts.it_interval.tv_sec = 0;
        ts.it_interval.tv_nsec = 500 * 1000 * 1000; // 500ms 周期
        ts.it_value.tv_sec = 0;
        ts.it_value.tv_nsec = 500 * 1000 * 1000;
        ::timerfd_settime(timer_fd, 0, &ts, nullptr);

        timer_channel = std::make_unique<net::Channel>(&loop, timer_fd);
        timer_channel->setReadCallback([&] {
            uint64_t expirations = 0;
            while (::read(timer_fd, &expirations, sizeof(expirations)) ==
                   sizeof(expirations)) {
                // 排空计数
            }
            update_backpressure();
            // 每 2 个 tick（约 1s）扫描一次超时连接。
            static int tick = 0;
            if (++tick % 2 == 0) {
                server.checkTimeouts(idle_timeout_s, write_timeout_s);
            }
        });
        timer_channel->enableReading();
    } else {
        std::cerr << "[gateway] timerfd create failed: "
                  << std::strerror(errno) << '\n';
    }

    loop.loop();

    // loop 退出后执行完整分阶段关闭（signal 回调只请求停止，
    // 避免在事件分发中途销毁仍在 active 列表中的 Channel）。
    if (!shutdown.triggered()) {
        shutdown.shutdown();
    }

    signal_channel.removeFromLoop();
    if (timer_channel) timer_channel->removeFromLoop();
    if (timer_fd >= 0) ::close(timer_fd);
    ::close(signal_fd);
    std::cout << "[gateway] shutdown complete\n";
    return 0;
}
