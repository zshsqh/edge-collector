#pragma once

#include <sys/epoll.h>

#include <functional>

namespace net {

class EventLoop;

// Channel：一个 fd 及其关心的事件、事件回调。
// 不拥有 fd（fd 所有权归 TcpConnection / Acceptor），只负责事件分发。
class Channel {
public:
    using EventCallback = std::function<void()>;

    Channel(EventLoop* loop, int fd);
    ~Channel();

    // 显式从 EventLoop/Poller 注销（析构时自动调用，幂等）。
    void removeFromLoop();

    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;

    int fd() const noexcept { return fd_; }

    void setReadCallback(EventCallback cb) { read_cb_ = std::move(cb); }
    void setWriteCallback(EventCallback cb) { write_cb_ = std::move(cb); }
    void setCloseCallback(EventCallback cb) { close_cb_ = std::move(cb); }
    void setErrorCallback(EventCallback cb) { error_cb_ = std::move(cb); }

    // 当前关心的 epoll 事件集合（EPOLLIN / EPOLLOUT ...）。
    uint32_t events() const noexcept { return events_; }
    // epoll_wait 返回的实际事件。
    void setRevents(uint32_t revents) noexcept { revents_ = revents; }

    bool isReading() const noexcept { return events_ & EPOLLIN; }
    bool isWriting() const noexcept { return events_ & EPOLLOUT; }

    void enableReading();
    void disableReading();
    void enableWriting();
    void disableWriting();
    void disableAll();

    // 由 EventLoop 在 epoll_wait 返回后调用，按 revents 分发。
    void handleEvent();

    // 标记该 Channel 已从 poller 移除（避免重复更新）。
    bool removed() const noexcept { return removed_; }

private:
    void update();

    EventLoop* loop_;
    const int fd_;
    uint32_t events_ = 0;
    uint32_t revents_ = 0;
    bool removed_ = false;

    EventCallback read_cb_;
    EventCallback write_cb_;
    EventCallback close_cb_;
    EventCallback error_cb_;
};

} // namespace net
