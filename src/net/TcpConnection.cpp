#include "net/TcpConnection.hpp"

#include <sys/ioctl.h>
#include <sys/socket.h>
#include <unistd.h>
#include <linux/sockios.h>

#include <cerrno>
#include <cstring>
#include <iostream>

#include "net/EventLoop.hpp"

namespace net {

TcpConnection::TcpConnection(EventLoop* loop, int fd, const sockaddr_in& peer,
                             uint64_t conn_id)
    : loop_(loop),
      fd_(fd),
      channel_(loop, fd),
      peer_(peer),
      conn_id_(conn_id) {
    channel_.setReadCallback([this] { handleRead(); });
    channel_.setWriteCallback([this] { handleWrite(); });
    channel_.setCloseCallback([this] { handleClose(); });
    channel_.setErrorCallback([this] { handleError(); });
    channel_.enableReading();
}

TcpConnection::~TcpConnection() {
    // fd_ 由 UniqueFd 关闭；Channel 已在 destroy() 中 disableAll。
}

void TcpConnection::send(const std::string& data) {
    if (loop_->isInLoopThread()) {
        sendInLoop(data);
    } else {
        auto self = shared_from_this();
        loop_->queueInLoop([self, data] { self->sendInLoop(data); });
    }
}

void TcpConnection::sendInLoop(const std::string& data) {
    if (state_.load() == ConnectionState::kDisconnected) {
        return;
    }

    if (data.empty()) return;
    ssize_t nwrote = 0;
    size_t remaining = data.size();
    bool fault = false;

    // 输出缓冲为空时尝试直接写，减少一次拷贝。
    if (output_buffer_.readableBytes() == 0) {
        do { nwrote = ::send(fd_.get(), data.data(), data.size(), MSG_NOSIGNAL); } while (nwrote < 0 && errno == EINTR);
        if (nwrote >= 0) {
            remaining = data.size() - static_cast<size_t>(nwrote);
            touchActivity();
            touchWrite();
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                nwrote = 0;
            } else {
                fault = true;
                std::cerr << "[TcpConnection] send error: "
                          << std::strerror(errno) << '\n';
            }
        }
    }

    if (fault) { forceCloseInLoop(); return; }
    if (remaining > 0) {
        // Reject before appending; already persisted messages can be replayed.
        const size_t hard = output_high_watermark_ * 2;
        if (remaining > hard || outputBytes() > hard - remaining ||
            (output_admission_ && !output_admission_(remaining))) {
            forceCloseInLoop();
            return;
        }
        if (outputBytes() == 0) touchWrite();
        output_buffer_.append(data.data() + nwrote, remaining);
        if (!channel_.isWriting()) {
            channel_.enableWriting();
        }
        if (output_bytes_cb_) output_bytes_cb_(conn_id_, static_cast<ssize_t>(remaining));
    }

    updateWriteWatermark();
}

void TcpConnection::updateWriteWatermark() {
    const bool over = write_over_limit_ ? outputBytes() > output_high_watermark_ / 2 : outputBytes() >= output_high_watermark_;
    if (over != write_over_limit_) {
        write_over_limit_ = over;
        if (write_watermark_cb_) {
            write_watermark_cb_(shared_from_this(), over);
        }
    }
}

void TcpConnection::handleWrite() {
    if (state_.load() == ConnectionState::kDisconnected) return;

    if (outputBytes() == 0) return;
    errno = 0;
    const ssize_t n = output_buffer_.writeFd(fd_.get(), std::min<size_t>(outputBytes(), 65536));
    if (n < 0) {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) {
            return;
        }
        handleError();
        return;
    }

    if (n > 0) {
        touchActivity();
        touchWrite();
        if (output_bytes_cb_) {
            output_bytes_cb_(conn_id_, -n);
        }
    }
    updateWriteWatermark();

    if (output_buffer_.readableBytes() == 0) {
        channel_.disableWriting();
        maybeFinishShutdown();
    }
}

void TcpConnection::handleRead() {
    if (state() != ConnectionState::kConnected || readingPaused()) return;
    errno = 0;
    const ssize_t n = input_buffer_.readFd(fd_.get(), 65536);
    if (n > 0) {
        touchActivity();
        if (message_cb_) {
            message_cb_(shared_from_this());
        }
    } else if (n == 0) {
        handleClose();
    } else {
        if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR) return;
        handleError();
    }
}

void TcpConnection::handleClose() {
    if (state_.load() == ConnectionState::kDisconnected) return;

    if (read_closed_) return;
    read_closed_ = true;
    channel_.disableReading();
    close_started_ = std::chrono::steady_clock::now();
    state_.store(ConnectionState::kDisconnecting);
    maybeFinishShutdown();
}

void TcpConnection::handleError() {
    if (state() == ConnectionState::kDisconnected) return;
    int error = 0; socklen_t len = sizeof(error);
    if (::getsockopt(fd_.get(), SOL_SOCKET, SO_ERROR, &error, &len) != 0 || !error) error = errno;
    std::cerr << "[TcpConnection] socket error " << error << '\n';
    forceCloseInLoop();
}

void TcpConnection::shutdown() {
    if (loop_->isInLoopThread()) {
        shutdownInLoop();
    } else {
        auto self = shared_from_this();
        loop_->queueInLoop([self] { self->shutdownInLoop(); });
    }
}

void TcpConnection::shutdownInLoop() {
    if (state() == ConnectionState::kDisconnected) return;
    if (state() == ConnectionState::kConnected) {
        close_started_ = std::chrono::steady_clock::now();
        state_.store(ConnectionState::kDisconnecting);
        channel_.disableReading();
    }
    maybeFinishShutdown();
}

void TcpConnection::maybeFinishShutdown() {
    if (state() != ConnectionState::kDisconnecting || in_flight_ || outputBytes()) return;
    ::shutdown(fd_.get(), SHUT_WR);
    state_.store(ConnectionState::kDisconnected);
    channel_.removeFromLoop();
    if (close_cb_) close_cb_(shared_from_this());
}

void TcpConnection::forceClose() {
    if (loop_->isInLoopThread()) {
        forceCloseInLoop();
    } else {
        auto self = shared_from_this();
        loop_->queueInLoop([self] { self->forceCloseInLoop(); });
    }
}

void TcpConnection::forceCloseInLoop() {
    if (state_.load() == ConnectionState::kDisconnected) return;
    state_.store(ConnectionState::kDisconnected);
    // 先从 poller 移除，再关闭 fd，避免后续事件访问已关 fd。
    channel_.removeFromLoop();
    // 强制 RST：SO_LINGER(linger=0) 让 close 立即丢弃积压并回 RST。
    // 默认优雅关闭会把 FIN 排在未确认数据之后，对端零窗口时 FIN 长期
    // 发不出去，客户端无法感知关闭。
    struct linger lng{};
    lng.l_onoff = 1;
    lng.l_linger = 0;
    ::setsockopt(fd_.get(), SOL_SOCKET, SO_LINGER, &lng, sizeof(lng));
    fd_.reset();
    if (close_cb_) close_cb_(shared_from_this());
}

void TcpConnection::pauseReading(unsigned reason) {
    if (pause_reasons_ & reason) return;
    if (!pause_reasons_) {
        pause_started_ = std::chrono::steady_clock::now();
        if (state() == ConnectionState::kConnected) channel_.disableReading();
    }
    pause_reasons_ |= reason;
}

void TcpConnection::resumeReading(unsigned reason) {
    if (!(pause_reasons_ & reason)) return;
    pause_reasons_ &= ~reason;
    if (!pause_reasons_ && state() == ConnectionState::kConnected) {
        touchActivity();
        channel_.enableReading();
    }
}

void TcpConnection::destroy() {
    state_.store(ConnectionState::kDisconnected);
    // 幂等注销：forceClose/正常回收可能已经移除，removeFromLoop 内部
    // 用 removed_ 标志去重，避免重复 disableAll 触发对已关 fd 的 ADD。
    channel_.removeFromLoop();
}

int TcpConnection::kernelSendQ() const noexcept {
    int bytes = 0;
    if (::ioctl(fd_.get(), SIOCOUTQ, &bytes) < 0) {
        return -1;
    }
    return bytes;
}

} // namespace net
