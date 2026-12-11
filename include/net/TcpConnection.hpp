#pragma once

#include <netinet/in.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <iostream>
#include <memory>
#include <string>

#include "net/Buffer.hpp"
#include "net/Channel.hpp"
#include "net/UniqueFd.hpp"

namespace net {

class EventLoop;

// 连接状态。
enum class ConnectionState {
    kConnected,
    kDisconnecting, // 已收到 FIN / 主动关闭，等待发送缓冲排空
    kDisconnected,
};

// 单个 TCP 连接。由 TcpServer 以 shared_ptr 管理，
// 回调中使用 weak_ptr 观察，避免连接销毁后访问失效对象。
class TcpConnection : public std::enable_shared_from_this<TcpConnection> {
public:
    using MessageCallback =
        std::function<void(const std::shared_ptr<TcpConnection>&)>;
    using CloseCallback =
        std::function<void(const std::shared_ptr<TcpConnection>&)>;
    // 输出缓冲水位变化回调：over_limit=true 表示超过单连接硬上限。
    using WriteWatermarkCallback =
        std::function<void(const std::shared_ptr<TcpConnection>&, bool over_limit)>;
    // 输出缓冲字节数变化回调（追加为正、消费为负），用于全局统计。
    using OutputBytesCallback = std::function<void(uint64_t conn_id, ssize_t delta)>;

    TcpConnection(EventLoop* loop, int fd, const sockaddr_in& peer, uint64_t conn_id);
    ~TcpConnection();

    TcpConnection(const TcpConnection&) = delete;
    TcpConnection& operator=(const TcpConnection&) = delete;

    void setMessageCallback(MessageCallback cb) { message_cb_ = std::move(cb); }
    void setCloseCallback(CloseCallback cb) { close_cb_ = std::move(cb); }
    void setWriteWatermarkCallback(WriteWatermarkCallback cb) {
        write_watermark_cb_ = std::move(cb);
    }
    void setOutputBytesCallback(OutputBytesCallback cb) {
        output_bytes_cb_ = std::move(cb);
    }

    int fd() const noexcept { return fd_.get(); }
    uint64_t connId() const noexcept { return conn_id_; }
    EventLoop* loop() const noexcept { return loop_; }
    ConnectionState state() const noexcept { return state_.load(); }

    // 在所属 loop 线程发送数据（线程安全：内部会 queueInLoop）。
    void send(const std::string& data);

    // 主动关闭：若发送缓冲仍有数据，进入半关闭等待排空；否则直接关闭。
    void shutdown();

    // 强制关闭：立即关闭 fd 并回收（用于空闲/写超时等异常连接）。
    // 跳过 SHUT_WR，丢弃积压发送缓冲，内核通常回 RST，对端立即感知。
    void forceClose();

    // 暂停/恢复读取（由背压控制器在 loop 线程调用）。
    enum PauseReason : unsigned { Global = 1, Output = 2 };
    void pauseReading(unsigned reason = Global);
    void resumeReading(unsigned reason = Global);
    bool readingPaused() const noexcept { return pause_reasons_ != 0; }
    void taskAccepted() { ++in_flight_; }
    void taskFinished() { if (in_flight_) --in_flight_; maybeFinishShutdown(); }
    void setOutputAdmission(std::function<bool(size_t)> cb) { output_admission_ = std::move(cb); }

    // 由 TcpServer 在 loop 线程调用，从 poller 移除（幂等）。
    void destroy();

    const sockaddr_in& peerAddress() const noexcept { return peer_; }

    Buffer& inputBuffer() noexcept { return input_buffer_; }
    Buffer& outputBuffer() noexcept { return output_buffer_; }

    // 输出缓冲当前字节数。
    size_t outputBytes() const noexcept { return output_buffer_.readableBytes(); }

    void setPerConnectionOutputHighWatermark(size_t bytes) noexcept {
        output_high_watermark_ = bytes;
    }

    // ---- V2.4 空闲 / 写超时检测 ----
    // 每次收到有效字节或成功发送时刷新活动时间。
    void touchActivity() noexcept { last_activity_ = std::chrono::steady_clock::now(); }
    void touchWrite() noexcept { last_write_progress_ = std::chrono::steady_clock::now(); }

    // 空闲时长（秒）：自上次活动以来。
    int64_t idleSeconds() const noexcept {
        return std::chrono::duration_cast<std::chrono::seconds>(
                   std::chrono::steady_clock::now() - last_activity_)
            .count();
    }

    // 读取内核发送队列字节数（SIOCOUTQ：已发送未 ACK + 未发送）。
    // 失败返回 -1。
    int kernelSendQ() const noexcept;

    // 由定时器周期调用：返回 true 表示应关闭（空闲超时或写超时）。
    // 写超时覆盖两种积压：
    //   1) 应用层 OutputBuffer 持续非空（send 短写、EPOLLOUT 不可写）；
    //   2) 数据已进入内核 Send-Q，但对端零窗口/慢，Send-Q 长时间不下降。
    bool checkTimeout(int64_t idle_timeout_s, int64_t write_timeout_s) {
        const auto st = state_.load();
        if (st == ConnectionState::kDisconnected) return false;

        // A half-close has a fixed drain deadline, even if writes keep progressing.
        const auto now_close = std::chrono::steady_clock::now();
        if (st == ConnectionState::kDisconnecting &&
            now_close - close_started_ >= std::chrono::seconds(30)) return true;
        if (!readingPaused() && st == ConnectionState::kConnected &&
            idle_timeout_s > 0 && idleSeconds() >= idle_timeout_s) return true;
        // Bound server-imposed pauses as well.
        if (readingPaused() && now_close - pause_started_ >= std::chrono::seconds(60)) return true;
        if (write_timeout_s <= 0) return false;

        const auto now = std::chrono::steady_clock::now();

        // 情况 1：应用层输出缓冲非空，且自上次成功写以来已超过阈值。
        if (output_buffer_.readableBytes() > 0) {
            const int64_t blocked = std::chrono::duration_cast<std::chrono::seconds>(
                                         now - last_write_progress_)
                                         .count();
            if (blocked >= write_timeout_s) {
                std::cerr << "[TcpConnection] conn=" << conn_id_
                          << " write timeout (app buffer) " << blocked
                          << "s, closing\n";
                return true;
            }
            return false;
        }

        // 情况 2：应用层缓冲为空，但内核 Send-Q 持续积压且无进展。
        const int sendq = kernelSendQ();
        if (sendq > 0) {
            if (sendq < last_kernel_sendq_) {
                // Send-Q 下降，说明有 ACK/发送进展，刷新计时。
                last_kernel_sendq_ = sendq;
                last_sendq_progress_ = now;
            } else if (last_kernel_sendq_ < 0) {
                // 首次采样，初始化基线。
                last_kernel_sendq_ = sendq;
                last_sendq_progress_ = now;
            } else {
                const int64_t stalled =
                    std::chrono::duration_cast<std::chrono::seconds>(
                        now - last_sendq_progress_)
                        .count();
                if (stalled >= write_timeout_s) {
                    std::cerr << "[TcpConnection] conn=" << conn_id_
                              << " write timeout (kernel Send-Q=" << sendq
                              << ") stalled " << stalled << "s, closing\n";
                    return true;
                }
            }
        } else {
            // 内核队列已排空，重置基线。
            last_kernel_sendq_ = 0;
            last_sendq_progress_ = now;
        }
        return false;
    }

private:
    void handleRead();
    void handleWrite();
    void handleClose();
    void handleError();

    void sendInLoop(const std::string& data);
    void shutdownInLoop();
    void forceCloseInLoop();
    void updateWriteWatermark();
    void maybeFinishShutdown();

    EventLoop* loop_;
    UniqueFd fd_;
    Channel channel_;
    sockaddr_in peer_;
    uint64_t conn_id_;

    Buffer input_buffer_;
    Buffer output_buffer_;

    std::atomic<ConnectionState> state_{ConnectionState::kConnected};
    unsigned pause_reasons_ = 0;
    size_t in_flight_ = 0;
    std::chrono::steady_clock::time_point close_started_{}, pause_started_{};
    std::function<bool(size_t)> output_admission_;
    bool write_over_limit_ = false;
    // 对端已 SHUT_WR / 收到 FIN：读方向关闭，写方向保留等待异步 ACK。
    bool read_closed_ = false;

    // 单连接输出硬上限（字节），超过后触发水位回调并暂停读取。
    size_t output_high_watermark_ = 256 * 1024; // 256 KiB

    // V2.4 超时检测时间点。
    std::chrono::steady_clock::time_point last_activity_{
        std::chrono::steady_clock::now()};
    std::chrono::steady_clock::time_point last_write_progress_{
        std::chrono::steady_clock::now()};

    // V2.4 内核 Send-Q 停滞检测基线。
    int last_kernel_sendq_ = -1;
    std::chrono::steady_clock::time_point last_sendq_progress_{
        std::chrono::steady_clock::now()};

    MessageCallback message_cb_;
    CloseCallback close_cb_;
    WriteWatermarkCallback write_watermark_cb_;
    OutputBytesCallback output_bytes_cb_;
};

} // namespace net
