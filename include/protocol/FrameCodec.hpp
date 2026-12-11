#pragma once

#include "net/Buffer.hpp"

#include <arpa/inet.h>
#include <cstdint>
#include <string>
#include <vector>

namespace protocol {

// 与原项目完全一致的帧格式：
//   4 字节大端长度 (uint32) + N 字节 payload
// 不改变线上协议，device_sim / center 无需修改。
constexpr uint32_t kMaxMessageSize = 1024 * 1024; // 1 MiB
constexpr size_t kHeaderSize = sizeof(uint32_t);

// 把一条消息编码为完整帧（含长度头），追加到 out。
inline void encode(const std::string& message, net::Buffer& out) {
    const uint32_t len = htonl(static_cast<uint32_t>(message.size()));
    out.append(reinterpret_cast<const char*>(&len), sizeof(len));
    out.append(message);
}

// 便捷重载：返回编码后的完整帧字节串。
inline std::string encodeFrame(const std::string& message) {
    net::Buffer buf;
    encode(message, buf);
    return buf.retrieveAllAsString();
}

// 从 InputBuffer 中提取所有完整帧。
//
// 返回值：成功提取的消息体列表（已从 buffer 中消费对应字节）。
// 若遇到非法长度（超过 kMaxMessageSize），返回 false 并设置 error，
// 调用方应关闭连接（协议不可恢复）。
// 不完整的帧保留在 buffer 中，等待后续数据。
inline bool decode(net::Buffer& buffer,
                   std::vector<std::string>& messages,
                   std::string& error) {
    messages.clear();
    while (buffer.readableBytes() >= kHeaderSize) {
        uint32_t network_len = 0;
        std::copy(buffer.peek(), buffer.peek() + kHeaderSize,
                  reinterpret_cast<char*>(&network_len));
        const uint32_t length = ntohl(network_len);

        if (length > kMaxMessageSize) {
            error = "frame length exceeds limit";
            return false;
        }

        // 载荷尚未到齐，等待更多字节。
        if (buffer.readableBytes() < kHeaderSize + length) {
            break;
        }

        buffer.retrieve(kHeaderSize);
        std::string payload(buffer.peek(), length);
        buffer.retrieve(length);
        messages.push_back(std::move(payload));
    }
    return true;
}

} // namespace protocol
