#pragma once

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace net {

// 应用层字节缓冲区。
//
// 采用「前置可读区间 + 后置可写区间」的简单布局：
//   [0, read_index_)        已消费
//   [read_index_, write_index_)  可读数据
//   [write_index_, size_)        可写空间
//
// 写入时若前置空洞足够大，会先 compact 搬移，避免无限增长。
class Buffer {
public:
    static constexpr size_t kInitialSize = 1024;
    static constexpr size_t kCheapPrepend = 8;

    explicit Buffer(size_t initial_size = kInitialSize)
        : buffer_(kCheapPrepend + initial_size),
          read_index_(kCheapPrepend),
          write_index_(kCheapPrepend) {}

    size_t readableBytes() const noexcept { return write_index_ - read_index_; }
    size_t writableBytes() const noexcept { return buffer_.size() - write_index_; }
    size_t prependableBytes() const noexcept { return read_index_; }

    const char* peek() const noexcept { return buffer_.data() + read_index_; }

    // 消费 len 字节（len 不得超过 readableBytes）。
    void retrieve(size_t len) {
        if (len >= readableBytes()) {
            retrieveAll();
        } else {
            read_index_ += len;
        }
    }

    void retrieveAll() noexcept {
        read_index_ = kCheapPrepend;
        write_index_ = kCheapPrepend;
    }

    // 取出全部可读数据并清空。
    std::string retrieveAllAsString() {
        return retrieveAsString(readableBytes());
    }

    std::string retrieveAsString(size_t len) {
        std::string result(peek(), len);
        retrieve(len);
        return result;
    }

    // 确保至少有 len 字节可写空间。
    void ensureWritableBytes(size_t len) {
        if (writableBytes() < len) {
            makeSpace(len);
        }
    }

    // 在可写区间追加数据。
    void append(const char* data, size_t len) {
        ensureWritableBytes(len);
        std::copy(data, data + len, buffer_.begin() + write_index_);
        write_index_ += len;
    }

    void append(const std::string& s) {
        append(s.data(), s.size());
    }

    // 从 fd 读取最多 len 字节到缓冲区。
    // 返回读取字节数；0 表示对端关闭；-1 表示错误（errno 已设置，EAGAIN 由调用方判断）。
    ssize_t readFd(int fd, size_t len);

    // 向 fd 写出可读区间数据，返回写出字节数。
    // 短写时保留剩余数据；EAGAIN 返回 -1 且 errno=EAGAIN。
    ssize_t writeFd(int fd, size_t len);

private:
    void makeSpace(size_t len) {
        if (writableBytes() + prependableBytes() < len + kCheapPrepend) {
            buffer_.resize(write_index_ + len);
        } else {
            // 前置空洞足够：把可读数据搬到开头。
            size_t readable = readableBytes();
            std::copy(buffer_.begin() + read_index_,
                      buffer_.begin() + write_index_,
                      buffer_.begin() + kCheapPrepend);
            read_index_ = kCheapPrepend;
            write_index_ = kCheapPrepend + readable;
        }
    }

    std::vector<char> buffer_;
    size_t read_index_;
    size_t write_index_;
};

} // namespace net
