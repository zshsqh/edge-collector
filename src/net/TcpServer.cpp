#include "net/TcpServer.hpp"

#include <iostream>
#include <vector>
#include <unistd.h>

namespace net {

TcpServer::TcpServer(EventLoop* loop, uint16_t port)
    : loop_(loop), acceptor_(loop, port) {
    acceptor_.setNewConnectionCallback(
        [this](int fd, const sockaddr_in& peer) {
            onNewConnection(fd, peer);
        });
}

TcpServer::~TcpServer() {
    loop_->runInLoop([this] {
        for (auto& [id, conn] : connections_) {
            conn->destroy();
        }
        connections_.clear();
        total_output_bytes_ = 0;
    });
}

void TcpServer::start() {
    acceptor_.listen();
}

void TcpServer::stopAccepting() {
    acceptor_.stop();
}

void TcpServer::onNewConnection(int fd, const sockaddr_in& peer) {
    if (connections_.size() >= max_connections_) { ::close(fd); return; }
    const uint64_t conn_id = next_conn_id_.fetch_add(1, std::memory_order_relaxed);
    auto conn = std::make_shared<TcpConnection>(loop_, fd, peer, conn_id);
    conn->setMessageCallback(message_cb_);
    conn->setCloseCallback(
        [this](const std::shared_ptr<TcpConnection>& c) {
            onConnectionClose(c);
        });
    conn->setWriteWatermarkCallback(
        [this](const std::shared_ptr<TcpConnection>& c, bool over) {
            onWriteWatermark(c, over);
        });
    conn->setOutputBytesCallback(
        [this](uint64_t /*conn_id*/, ssize_t delta) {
            if (delta >= 0) total_output_bytes_ += static_cast<size_t>(delta);
            else {
                const size_t dec = static_cast<size_t>(-delta);
                total_output_bytes_ = (total_output_bytes_ >= dec)
                                          ? total_output_bytes_ - dec
                                          : 0;
            }
        });
    conn->setPerConnectionOutputHighWatermark(per_conn_output_high_watermark_);
    conn->setOutputAdmission([this](size_t n) {
        return n <= global_output_limit_ && total_output_bytes_ <= global_output_limit_ - n;
    });
    connections_[conn_id] = conn;
    if (all_reading_paused_) conn->pauseReading();
    std::cout << "[TcpServer] new connection connId=" << conn_id
              << " fd=" << fd << '\n';
}

void TcpServer::onConnectionClose(const std::shared_ptr<TcpConnection>& conn) {
    if (!loop_->isInLoopThread()) {
        loop_->queueInLoop([this, conn] { onConnectionClose(conn); });
        return;
    }
    const uint64_t id = conn->connId();
    if (!connections_.count(id)) return;
    // 连接销毁时，若仍有未发送缓冲，从全局统计中扣除。
    const size_t leftover = conn->outputBytes();
    if (leftover > 0) {
        total_output_bytes_ = (total_output_bytes_ >= leftover)
                                  ? total_output_bytes_ - leftover
                                  : 0;
    }
    // 先从连接表移除，但不立即析构：本轮 epoll active 列表可能仍持有
    // 该 Channel 指针，同步 erase 释放 shared_ptr 会导致 Connection/Channel
    // 析构，后续 handleEvent 访问已释放对象（use-after-free）。
    // 改为把 destroy 投递到 loop，延迟到本轮事件分发结束后执行；
    // lambda 捕获 conn 使对象存活到销毁任务运行。
    connections_.erase(id);
    std::cout << "[TcpServer] connection closed connId=" << id
              << " fd=" << conn->fd() << '\n';
    loop_->queueInLoop([conn] { conn->destroy(); });
}

void TcpServer::onWriteWatermark(const std::shared_ptr<TcpConnection>& conn,
                                 bool over) {
    // 单连接输出水位：超限暂停该连接读取；回落恢复（若全局未暂停）。
    if (over) {
        conn->pauseReading(TcpConnection::Output);
        std::cerr << "[TcpServer] connId=" << conn->connId()
                  << " output over high watermark, pause reading\n";
    } else {
        conn->resumeReading(TcpConnection::Output);
    }
}

void TcpServer::pauseAllReading() {
    if (all_reading_paused_) return;
    all_reading_paused_ = true;
    for (auto& [id, conn] : connections_) {
        conn->pauseReading();
    }
}

void TcpServer::resumeAllReading() {
    if (!all_reading_paused_) return;
    all_reading_paused_ = false;
    for (auto& [id, conn] : connections_) {
        conn->resumeReading();
    }
}

std::shared_ptr<TcpConnection> TcpServer::findConnection(uint64_t conn_id) const {
    auto it = connections_.find(conn_id);
    if (it == connections_.end()) return nullptr;
    return it->second;
}

void TcpServer::checkTimeouts(int64_t idle_timeout_s, int64_t write_timeout_s) {
    // 收集需要关闭的连接，避免在遍历 map 时修改。
    std::vector<std::shared_ptr<TcpConnection>> to_close;
    for (auto& [id, conn] : connections_) {
        if (conn->checkTimeout(idle_timeout_s, write_timeout_s)) {
            to_close.push_back(conn);
        }
    }
    for (auto& conn : to_close) {
        // 空闲/写超时属于异常连接：强制关闭并回收（RST），
        // 避免对端零窗口时 SHUT_WR 的 FIN 长期发不出去。
        conn->forceClose();
    }
}

void TcpServer::closeAllConnections() {
    std::vector<std::shared_ptr<TcpConnection>> all;
    all.reserve(connections_.size());
    for (auto& [id, conn] : connections_) all.push_back(conn);
    for (auto& conn : all) {
        conn->shutdown();
    }
}

} // namespace net
