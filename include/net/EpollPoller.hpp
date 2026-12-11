#pragma once

#include <sys/epoll.h>

#include <map>
#include <vector>

namespace net {

class Channel;

// 封装 epoll 实例。只负责注册/更新/移除 Channel 与等待事件，
// 不持有 Channel 的所有权。
class EpollPoller {
public:
    explicit EpollPoller(int epoll_fd);
    ~EpollPoller();

    EpollPoller(const EpollPoller&) = delete;
    EpollPoller& operator=(const EpollPoller&) = delete;

    // 等待事件，返回就绪 Channel 列表。timeout_ms < 0 表示永久阻塞。
    void poll(int timeout_ms, std::vector<Channel*>& active_channels);

    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);

private:
    void fillActiveChannels(int num_events,
                            std::vector<Channel*>& active_channels) const;

    int epoll_fd_;
    std::vector<struct epoll_event> events_;
    // fd -> Channel*，用于校验与查找。
    std::map<int, Channel*> channels_;
};

} // namespace net
