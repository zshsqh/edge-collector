#include "net/Acceptor.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <iostream>
#include <stdexcept>

#include "net/EventLoop.hpp"

namespace net {

namespace {

int createListenFd(uint16_t port) {
    const int fd = ::socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (fd < 0) {
        throw std::runtime_error(
            std::string("socket failed: ") + std::strerror(errno));
    }

    int reuse = 1;
    if (::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) < 0) {
        ::close(fd);
        throw std::runtime_error("setsockopt SO_REUSEADDR failed");
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

    if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        const int saved = errno;
        ::close(fd);
        throw std::runtime_error(
            std::string("bind failed: ") + std::strerror(saved));
    }
    return fd;
}

} // namespace

Acceptor::Acceptor(EventLoop* loop, uint16_t port)
    : loop_(loop),
      listen_fd_(createListenFd(port)),
      channel_(loop, listen_fd_.get()) {
    channel_.setReadCallback([this] { handleRead(); });
}

Acceptor::~Acceptor() {
    // 幂等注销：若 stop() 已移除则此处 no-op；不能用 disableAll()，
    // 因为 stop() 关闭 listen_fd 后 channel 已从 poller 移除，
    // disableAll 会走 ADD 分支对已关闭 fd 操作而抛 EBADF。
    channel_.removeFromLoop();
    // listen_fd_ 由 UniqueFd 关闭。
}

void Acceptor::listen() {
    if (::listen(listen_fd_.get(), 16) < 0) {
        throw std::runtime_error(
            std::string("listen failed: ") + std::strerror(errno));
    }
    listening_ = true;
    channel_.enableReading();
}

void Acceptor::stop() {
    if (!listening_) return;
    listening_ = false;
    // 先从 poller 注销（若仍注册则 EPOLL_CTL_DEL），再关闭监听 fd。
    channel_.removeFromLoop();
    listen_fd_.reset(); // 关闭监听 fd，不再 accept
}

void Acceptor::handleRead() {
    while (true) {
        sockaddr_in peer{};
        socklen_t len = sizeof(peer);
        const int conn_fd = ::accept4(
            listen_fd_.get(), reinterpret_cast<sockaddr*>(&peer), &len,
            SOCK_NONBLOCK | SOCK_CLOEXEC);

        if (conn_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break; // 所有连接已取完
            }
            if (errno == EINTR) {
                continue;
            }
            // EMFILE / ENFILE 等资源不足：暂时停止本轮 accept。
            std::cerr << "[Acceptor] accept failed: "
                      << std::strerror(errno) << '\n';
            break;
        }

        // 关闭 Nagle，与原 V1 行为保持一致（低 ACK 时延）。
        int nodelay = 1;
        ::setsockopt(conn_fd, IPPROTO_TCP, TCP_NODELAY,
                     &nodelay, sizeof(nodelay));

        if (new_connection_cb_) {
            new_connection_cb_(conn_fd, peer);
        }
    }
}

} // namespace net
