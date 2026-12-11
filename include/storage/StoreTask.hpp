#pragma once

#include <sqlite3.h>

#include <cstdint>
#include <string>

#include "device_message.h"

namespace storage {

// 数据库写操作类型。
enum class StoreOp {
    kInsertMessage,   // 设备消息本地持久化（INSERT ... ON CONFLICT DO NOTHING）
    kMarkDelivered,   // Center 确认后更新 delivered=1
    kMarkQuarantined, // 永久错误记录隔离
};

// 投递到 DatabaseWriter 的写任务。
// 所有字段独立拥有，避免异步执行时引用已销毁的栈/连接数据。
struct StoreTask {
    StoreOp op = StoreOp::kInsertMessage;

    // 关联标识：
    //  - kInsertMessage: 由 Gateway 分配的请求 id（用于回传 ACK），
    //    同时携带 device_id/event_id 用于幂等。
    //  - kMarkDelivered / kMarkQuarantined: row_id 为 outbox 主键。
    uint64_t request_id = 0;
    sqlite3_int64 row_id = 0;

    // kInsertMessage 使用
    DeviceMessage message;
    std::string raw;

    // kMarkQuarantined 使用
    std::string reason;

    // 可选：完成结果回传到哪个 EventLoop（由 Gateway 填充）。
    // 用裸指针是因为 Writer 生命周期与 loop 一致，关闭时先停 Writer。
    void* loop = nullptr;
};

// DatabaseWriter 执行完任务后的结果。
struct StoreResult {
    StoreOp op = StoreOp::kInsertMessage;
    uint64_t request_id = 0;
    sqlite3_int64 row_id = 0; // Insert 成功后返回的 outbox 主键
    bool ok = false;
    std::string error;
};

} // namespace storage
