#pragma once

#include <netinet/in.h>

#include <functional>

#include "net/Channel.hpp"
#include "net/UniqueFd.hpp"

namespace net {

class EventLoop;

// 监听 socket，接受新连接。
// 新连接到达时调用 new_connection_cb_，参数为已 accept 的 fd 与对端地址。
class Acceptor {
public:
    using NewConnectionCallback =
        std::function<void(int fd, const sockaddr_in& peer)>;

    Acceptor(EventLoop* loop, uint16_t port);
    ~Acceptor();

    Acceptor(const Acceptor&) = delete;
    Acceptor& operator=(const Acceptor&) = delete;

    void setNewConnectionCallback(NewConnectionCallback cb) {
        new_connection_cb_ = std::move(cb);
    }

    void listen();

    // 停止接受新连接（关闭监听 fd）。幂等。
    void stop();

private:
    void handleRead();

    EventLoop* loop_;
    UniqueFd listen_fd_;
    Channel channel_;
    NewConnectionCallback new_connection_cb_;
    bool listening_ = false;
};

} // namespace net
