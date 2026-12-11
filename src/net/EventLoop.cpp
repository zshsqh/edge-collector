#include "net/EventLoop.hpp"

#include <sys/eventfd.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <iostream>
#include <stdexcept>

#include "net/Channel.hpp"
#include "net/EpollPoller.hpp"

namespace net {

namespace {
// 每个线程最多一个 EventLoop（调试/断言用）。
thread_local EventLoop* t_loop_in_this_thread = nullptr;

int createWakeupFd() {
    const int fd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (fd < 0) {
        throw std::runtime_error(
            std::string("eventfd failed: ") + std::strerror(errno));
    }
    return fd;
}
} // namespace

EventLoop::EventLoop()
    : thread_id_(std::this_thread::get_id()),
      epoll_fd_(::epoll_create1(EPOLL_CLOEXEC)),
      poller_(std::make_unique<EpollPoller>(epoll_fd_.get())),
      wakeup_fd_(createWakeupFd()),
      wakeup_channel_(std::make_unique<Channel>(this, wakeup_fd_.get())) {
    if (t_loop_in_this_thread != nullptr) {
        throw std::runtime_error("another EventLoop exists in this thread");
    }
    t_loop_in_this_thread = this;

    wakeup_channel_->setReadCallback([this] { handleWakeup(); });
    wakeup_channel_->enableReading();
}

EventLoop::~EventLoop() {
    wakeup_channel_->disableAll();
    if (t_loop_in_this_thread == this) {
        t_loop_in_this_thread = nullptr;
    }
}

void EventLoop::abortIfNotInLoopThread() const {
    if (!isInLoopThread()) {
        throw std::runtime_error("EventLoop method called from wrong thread");
    }
}

void EventLoop::loop() {
    abortIfNotInLoopThread();
    looping_.store(true, std::memory_order_release);
    quit_.store(false, std::memory_order_release);

    std::vector<Channel*> active;
    while (!quit_.load(std::memory_order_acquire)) {
        active.clear();
        poller_->poll(-1, active);
        for (Channel* ch : active) {
            ch->handleEvent();
        }
        doPendingFunctors();
    }

    looping_.store(false, std::memory_order_release);
}

void EventLoop::quit() noexcept {
    quit_.store(true, std::memory_order_release);
    if (!isInLoopThread()) {
        wakeup();
    }
}

void EventLoop::runInLoop(Functor fn) {
    if (isInLoopThread()) {
        fn();
    } else {
        queueInLoop(std::move(fn));
    }
}

void EventLoop::queueInLoop(Functor fn) {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        pending_functors_.push_back(std::move(fn));
    }
    // 若不在 loop 线程，或当前正在执行 pending 队列（新任务需要下一轮处理），
    // 都要唤醒，确保新任务能被及时看到。
    if (!isInLoopThread() || calling_pending_ || !looping_.load()) {
        wakeup();
    }
}

void EventLoop::wakeup() {
    uint64_t one = 1;
    ssize_t n;
    do { n = ::write(wakeup_fd_.get(), &one, sizeof(one)); } while (n < 0 && errno == EINTR);
    if (n != sizeof(one)) {
        // EAGAIN 表示计数器已满，无需重复写。
        if (errno != EAGAIN) {
            std::cerr << "[EventLoop] wakeup write failed: "
                      << std::strerror(errno) << '\n';
        }
    }
}

void EventLoop::handleWakeup() {
    uint64_t value = 0;
    while (true) {
        const ssize_t n = ::read(wakeup_fd_.get(), &value, sizeof(value));
        if (n == sizeof(value)) {
            continue; // 清空所有累积计数
        }
        if (n < 0 && errno == EINTR) continue;
        if (n < 0 && errno == EAGAIN) {
            break;
        }
        if (n < 0) {
            std::cerr << "[EventLoop] wakeup read failed: "
                      << std::strerror(errno) << '\n';
            break;
        }
        break;
    }
}

void EventLoop::doPendingFunctors() {
    std::vector<Functor> functors;
    calling_pending_ = true;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        functors.swap(pending_functors_);
    }

    for (Functor& fn : functors) {
        try {
            fn();
        } catch (const std::exception& e) {
            std::cerr << "[EventLoop] pending functor exception: "
                      << e.what() << '\n';
        } catch (...) {
            std::cerr << "[EventLoop] pending functor unknown exception\n";
        }
    }

    calling_pending_ = false;
}

void EventLoop::updateChannel(Channel* channel) {
    abortIfNotInLoopThread();
    poller_->updateChannel(channel);
}

void EventLoop::removeChannel(Channel* channel) {
    abortIfNotInLoopThread();
    poller_->removeChannel(channel);
}

} // namespace net
