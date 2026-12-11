#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "net/UniqueFd.hpp"

namespace net {

class Channel;
class EpollPoller;

// 单线程事件循环（one loop per thread）。
// 负责 epoll_wait、分发 Channel 事件、执行跨线程投递的 pending functors。
class EventLoop {
public:
    using Functor = std::function<void()>;

    EventLoop();
    ~EventLoop();

    EventLoop(const EventLoop&) = delete;
    EventLoop& operator=(const EventLoop&) = delete;

    // 进入循环，直到 quit() 被调用。必须在所属线程调用。
    void loop();

    void quit() noexcept;

    bool isInLoopThread() const noexcept {
        return thread_id_ == std::this_thread::get_id();
    }

    // 在 loop 线程执行 fn：
    //  - 若当前就在 loop 线程，立即执行；
    //  - 否则放入 pending 队列并唤醒 loop。
    void runInLoop(Functor fn);

    // 仅投递到 pending 队列（不立即执行），必要时唤醒。
    void queueInLoop(Functor fn);

    // 唤醒阻塞在 epoll_wait 的 loop。
    void wakeup();

    void updateChannel(Channel* channel);
    void removeChannel(Channel* channel);

private:
    void abortIfNotInLoopThread() const;
    void handleWakeup();
    void doPendingFunctors();

    std::atomic<bool> looping_{false};
    std::atomic<bool> quit_{false};
    const std::thread::id thread_id_;

    UniqueFd epoll_fd_;
    std::unique_ptr<EpollPoller> poller_;

    UniqueFd wakeup_fd_;
    std::unique_ptr<Channel> wakeup_channel_;

    std::mutex mutex_;
    std::vector<Functor> pending_functors_;
    bool calling_pending_ = false;
};

} // namespace net
