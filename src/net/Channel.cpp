#include "net/Channel.hpp"

#include <sys/epoll.h>

#include <iostream>

#include "net/EventLoop.hpp"

namespace net {

Channel::Channel(EventLoop* loop, int fd)
    : loop_(loop), fd_(fd) {}

Channel::~Channel() {
    // RAII：对象销毁前必须从 poller 注销，否则 epoll 仍可能回传该 fd，
    // EventLoop 会持有悬空 Channel 指针导致段错误。
    removeFromLoop();
}

void Channel::removeFromLoop() {
    if (removed_) return;
    removed_ = true;
    if (loop_) loop_->removeChannel(this);
}

void Channel::update() {
    if (removed_) return;
    loop_->updateChannel(this);
}

void Channel::enableReading() {
    events_ |= EPOLLIN;
    update();
}

void Channel::disableReading() {
    events_ &= ~EPOLLIN;
    update();
}

void Channel::enableWriting() {
    events_ |= EPOLLOUT;
    update();
}

void Channel::disableWriting() {
    events_ &= ~EPOLLOUT;
    update();
}

void Channel::disableAll() {
    events_ = 0;
    update();
}

void Channel::handleEvent() {
    if (removed_) return;
    // 对端关闭 / 错误优先通知。
    if ((revents_ & EPOLLHUP) && !(revents_ & EPOLLIN)) {
        if (close_cb_) close_cb_();
        return;
    }
    if (revents_ & EPOLLERR) {
        if (error_cb_) error_cb_();
        return;
    }
    if (revents_ & (EPOLLIN | EPOLLRDHUP)) {
        if (read_cb_) read_cb_();
    }
    if (!removed_ && (revents_ & EPOLLOUT)) {
        if (write_cb_) write_cb_();
    }
}

} // namespace net
