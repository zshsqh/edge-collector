#include "net/Buffer.hpp"

#include <errno.h>
#include <sys/uio.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>

namespace net {

ssize_t Buffer::readFd(int fd, size_t len) {
    // 使用两块 iovec：一块写入当前可写区间，另一块作为栈上临时缓冲，
    // 这样在可写空间不足时也能一次 recv 更多数据，避免频繁扩容。
    char extra[65536];
    struct iovec vec[2];
    const size_t writable = std::min(writableBytes(), len);
    vec[0].iov_base = buffer_.data() + write_index_;
    vec[0].iov_len = writable;
    vec[1].iov_base = extra;
    vec[1].iov_len = std::min(sizeof(extra), len - writable);

    const int iovcnt = vec[1].iov_len ? 2 : 1;
    const ssize_t n = ::readv(fd, vec, iovcnt);
    if (n < 0) {
        return -1;
    }
    if (static_cast<size_t>(n) <= writable) {
        write_index_ += static_cast<size_t>(n);
    } else {
        write_index_ += writable;
        append(extra, static_cast<size_t>(n) - writable);
    }
    (void)len;
    return n;
}

ssize_t Buffer::writeFd(int fd, size_t len) {
    const size_t avail = std::min(len, readableBytes());
    const ssize_t n = ::send(fd, peek(), avail, MSG_NOSIGNAL);
    if (n > 0) {
        retrieve(static_cast<size_t>(n));
    }
    return n;
}

} // namespace net
