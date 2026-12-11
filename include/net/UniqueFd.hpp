#pragma once

#include <unistd.h>
#include <utility>

namespace net {

// RAII 管理一个文件描述符。
// 独占所有权：不可拷贝，可移动；析构时自动 close。
class UniqueFd {
public:
    UniqueFd() = default;

    explicit UniqueFd(int fd) noexcept : fd_(fd) {}

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;

    UniqueFd(UniqueFd&& other) noexcept : fd_(other.fd_) {
        other.fd_ = -1;
    }

    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset();
            fd_ = other.fd_;
            other.fd_ = -1;
        }
        return *this;
    }

    ~UniqueFd() { reset(); }

    int get() const noexcept { return fd_; }

    // 释放所有权，返回原 fd，调用方负责 close。
    int release() noexcept {
        int fd = fd_;
        fd_ = -1;
        return fd;
    }

    // 关闭当前 fd（若有效），可同时接管新 fd。
    void reset(int new_fd = -1) noexcept {
        if (fd_ >= 0) ::close(fd_);
        fd_ = new_fd;
    }

    bool valid() const noexcept { return fd_ >= 0; }

private:
    int fd_ = -1;
};

} // namespace net
