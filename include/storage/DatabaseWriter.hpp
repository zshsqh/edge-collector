#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <optional>
#include <thread>

#include "common/BoundedQueue.hpp"
#include "storage/StoreTask.hpp"
#include "local_store.h"

#include <vector>

class LocalStore;

namespace storage {

// 独立数据库写入线程。
//
// 设计要点：
//  - 所有写库操作（设备 INSERT、mark_delivered、mark_quarantined）
//    都通过 task_queue_ 投递到本线程串行执行；
//  - SQLite WAL 下同一数据库仍只允许一个写事务，单 Writer 线程天然保证；
//  - 任务结果写入 result_queue_，并通过 result_notify_ 回调通知
//    （Gateway 用它把 drainResults 投递回 EventLoop，内部经 eventfd 唤醒）；
//  - 不直接持有 TcpConnection，结果回传由 EventLoop 线程根据 request_id
//    查找连接完成，避免跨线程访问连接对象。
class DatabaseWriter {
public:
    using ResultNotify = std::function<void()>;

    DatabaseWriter(size_t task_queue_capacity,
                   size_t result_queue_capacity);
    ~DatabaseWriter();

    DatabaseWriter(const DatabaseWriter&) = delete;
    DatabaseWriter& operator=(const DatabaseWriter&) = delete;

    // 打开数据库并启动写入线程。
    bool start(const std::string& db_path, std::string& error);

    // 投递写任务（非阻塞）。队列满返回 false，调用方负责背压/拒绝。
    bool submit(StoreTask task);

    // 取出一个完成结果（由 EventLoop 线程调用）。
    std::optional<StoreResult> pollResult();

    // 设置结果到达通知回调（在 Writer 线程调用，内部应 queueInLoop）。
    void setResultNotify(ResultNotify cb) { result_notify_ = std::move(cb); }

    // 停止：关闭任务队列，等待线程排空剩余任务后退出。
    void stop();

    size_t pendingTasks() const;

    // 只读：扫描待补传记录（委托 LocalStore，内部加锁，可与写线程并发）。
    bool loadPendingAfter(sqlite3_int64 after_id,
                          std::vector<PendingMessage>& messages,
                          std::string& error);

private:
    void run();

    std::unique_ptr<LocalStore> store_;
    common::BoundedQueue<StoreTask> task_queue_;
    common::BoundedQueue<StoreResult> result_queue_;
    ResultNotify result_notify_;

    std::thread thread_;
    std::atomic<bool> running_{false};
    std::atomic<size_t> outstanding_{0};
};

} // namespace storage
