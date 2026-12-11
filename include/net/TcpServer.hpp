#pragma once

#include <atomic>
#include <map>
#include <memory>
#include <string>

#include "net/Acceptor.hpp"
#include "net/EventLoop.hpp"
#include "net/TcpConnection.hpp"

namespace net {

// 单 EventLoop 的 TCP 服务器（V2.3：连接管理 + 背压 + connId）。
class TcpServer {
public:
    using MessageCallback = TcpConnection::MessageCallback;

    TcpServer(EventLoop* loop, uint16_t port);
    ~TcpServer();

    TcpServer(const TcpServer&) = delete;
    TcpServer& operator=(const TcpServer&) = delete;

    void setMessageCallback(MessageCallback cb) { message_cb_ = std::move(cb); }

    void start();

    // V2.4：停止接受新连接（关闭监听 fd）。
    void stopAccepting();

    // ---- 背压控制（必须在 loop 线程调用）----
    // 暂停/恢复所有连接的读取（数据库队列高/低水位触发）。
    void pauseAllReading();
    void resumeAllReading();
    bool allReadingPaused() const noexcept { return all_reading_paused_; }

    // 全局输出缓冲字节数（所有连接之和）。
    size_t totalOutputBytes() const noexcept { return total_output_bytes_; }

    // 连接数。
    size_t connectionCount() const noexcept { return connections_.size(); }

    // 按 connId 查找连接（供结果回传，避免 fd 复用误响应）。
    std::shared_ptr<TcpConnection> findConnection(uint64_t conn_id) const;

    void setMaxConnections(size_t n) { max_connections_ = n; }
    // 配置阈值。
    void setPerConnectionOutputHighWatermark(size_t bytes) {
        per_conn_output_high_watermark_ = bytes;
    }
    void setGlobalOutputLimit(size_t bytes) {
        global_output_limit_ = bytes;
    }

    // V2.4：扫描所有连接，关闭空闲/写超时的连接。必须在 loop 线程调用。
    void checkTimeouts(int64_t idle_timeout_s, int64_t write_timeout_s);

    // V2.4：优雅关闭所有连接（loop 线程）。
    void closeAllConnections();

private:
    void onNewConnection(int fd, const sockaddr_in& peer);
    void onConnectionClose(const std::shared_ptr<TcpConnection>& conn);
    void onWriteWatermark(const std::shared_ptr<TcpConnection>& conn, bool over);

    EventLoop* loop_;
    Acceptor acceptor_;
    MessageCallback message_cb_;

    std::atomic<uint64_t> next_conn_id_{1};
    std::map<uint64_t, std::shared_ptr<TcpConnection>> connections_;

    size_t max_connections_ = 128;
    bool all_reading_paused_ = false;
    size_t total_output_bytes_ = 0;
    size_t per_conn_output_high_watermark_ = 256 * 1024; // 256 KiB
    size_t global_output_limit_ = 16 * 1024 * 1024;      // 16 MiB
};

} // namespace net
