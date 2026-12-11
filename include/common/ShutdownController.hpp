#pragma once

#include <atomic>
#include <functional>
#include <iostream>

namespace common {

// 优雅退出协调器（V2.4）。
//
// 分阶段关闭，避免“直接 close 导致在途任务/ACK 丢失”：
//   1. 停止接受新连接（TcpServer/Acceptor 停止监听）；
//   2. 停止补传线程（不再发起新的 Center 转发）；
//   3. 停止 DatabaseWriter：关闭任务队列并排空剩余写任务（COMMIT 落盘）；
//   4. drain 剩余结果，尽量把已提交消息的 ACK 发出；
//   5. 关闭所有连接并回收 fd；
//   6. 停止 EventLoop。
//
// 各阶段动作由 Gateway 注入，Controller 只负责顺序与一次性触发。
class ShutdownController {
public:
    explicit ShutdownController(std::atomic<bool>& running)
        : running_(running) {}

    // 注册各阶段回调（按关闭顺序调用）。
    void onStopAccepting(std::function<void()> fn) { stop_accepting_ = std::move(fn); }
    void onStopRetry(std::function<void()> fn) { stop_retry_ = std::move(fn); }
    void onStopWriter(std::function<void()> fn) { stop_writer_ = std::move(fn); }
    void onDrainResults(std::function<void()> fn) { drain_results_ = std::move(fn); }
    void onCloseConnections(std::function<void()> fn) { close_connections_ = std::move(fn); }
    void onStopLoop(std::function<void()> fn) { stop_loop_ = std::move(fn); }

    // 第一阶段：仅请求停止（可在 signal 回调 / loop 线程内调用）。
    // 只置标志，不销毁任何 Channel/连接，避免在 epoll 事件分发中途
    // 释放仍在本轮 active 列表中的 Channel。
    void requestStop() noexcept {
        running_.store(false, std::memory_order_release);
        requested_.store(true, std::memory_order_release);
    }

    bool stopRequested() const noexcept {
        return requested_.load(std::memory_order_acquire);
    }

    // 第二阶段：执行完整关闭流程（应在 loop.loop() 返回后、无事件分发时调用）。
    // 幂等，只执行一次。
    void shutdown() {
        bool expected = false;
        if (!triggered_.compare_exchange_strong(expected, true)) {
            return;
        }
        running_.store(false, std::memory_order_release);

        auto stage = [](const char* name, const std::function<void()>& fn) {
            try {
                if (fn) fn();
            } catch (const std::exception& e) {
                std::cerr << "[Shutdown] stage '" << name
                          << "' threw: " << e.what() << '\n';
            } catch (...) {
                std::cerr << "[Shutdown] stage '" << name
                          << "' threw unknown\n";
            }
        };
        // 1. 停止接受新连接
        stage("stop_accepting", stop_accepting_);
        // 2. 停止补传线程
        stage("stop_retry", stop_retry_);
        // 3. 停止 Writer 并排空写任务
        stage("stop_writer", stop_writer_);
        // 4. 处理残留结果（尽量发出 ACK）
        stage("drain_results", drain_results_);
        // 5. 关闭所有连接
        stage("close_connections", close_connections_);
        // 6. 停止 EventLoop
        stage("stop_loop", stop_loop_);
    }

    bool triggered() const noexcept { return triggered_.load(std::memory_order_acquire); }

private:
    std::atomic<bool>& running_;
    std::atomic<bool> requested_{false};
    std::atomic<bool> triggered_{false};

    std::function<void()> stop_accepting_;
    std::function<void()> stop_retry_;
    std::function<void()> stop_writer_;
    std::function<void()> drain_results_;
    std::function<void()> close_connections_;
    std::function<void()> stop_loop_;
};

} // namespace common
