#include "net/EpollPoller.hpp"

#include <cerrno>
#include <cstring>
#include <stdexcept>

#include "net/Channel.hpp"

namespace net {

constexpr int kInitialEventSize = 16;

EpollPoller::EpollPoller(int epoll_fd)
    : epoll_fd_(epoll_fd), events_(kInitialEventSize) {
    if (epoll_fd_ < 0) {
        throw std::runtime_error("EpollPoller: invalid epoll fd");
    }
}

EpollPoller::~EpollPoller() {
    // epoll_fd 由 EventLoop 的 UniqueFd 管理，这里不 close。
}

void EpollPoller::poll(int timeout_ms,
                       std::vector<Channel*>& active_channels) {
    const int n = ::epoll_wait(
        epoll_fd_, events_.data(),
        static_cast<int>(events_.size()), timeout_ms);

    if (n < 0) {
        if (errno == EINTR) return;
        throw std::runtime_error(
            std::string("epoll_wait failed: ") + std::strerror(errno));
    }

    active_channels.clear();
    fillActiveChannels(n, active_channels);

    // 事件数组扩容，避免高并发下一次取不完。
    if (static_cast<size_t>(n) == events_.size()) {
        events_.resize(events_.size() * 2);
    }
}

void EpollPoller::fillActiveChannels(
    int num_events, std::vector<Channel*>& active_channels) const {
    for (int i = 0; i < num_events; ++i) {
        Channel* channel = static_cast<Channel*>(events_[i].data.ptr);
        channel->setRevents(events_[i].events);
        active_channels.push_back(channel);
    }
}

void EpollPoller::updateChannel(Channel* channel) {
    const int fd = channel->fd();
    const auto it = channels_.find(fd);

    struct epoll_event ev{};
    ev.events = channel->events();
    ev.data.ptr = channel;

    if (it == channels_.end()) {
        if (channel->events() == 0) return;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
            throw std::runtime_error(
                std::string("epoll_ctl ADD failed: ") + std::strerror(errno));
        }
        channels_[fd] = channel;
    } else {
        if (channel->events() == 0) {
            if (::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr) < 0) {
                throw std::runtime_error(
                    std::string("epoll_ctl DEL failed: ") + std::strerror(errno));
            }
            channels_.erase(it);
        } else {
            if (::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev) < 0) {
                throw std::runtime_error(
                    std::string("epoll_ctl MOD failed: ") + std::strerror(errno));
            }
        }
    }
}

void EpollPoller::removeChannel(Channel* channel) {
    const int fd = channel->fd();
    const auto it = channels_.find(fd);
    if (it == channels_.end() || it->second != channel) return;

    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    channels_.erase(it);
}

} // namespace net
