#include "storage/DatabaseWriter.hpp"

#include <chrono>
#include <cstdlib>
#include <iostream>
#include <thread>

#include "local_store.h"

// sqlite3_int64 类型来自 sqlite3.h，local_store.h 已间接包含。

namespace {
// 测试注入：EC_WRITE_DELAY_MS>0 时，每条 INSERT 前 sleep，模拟慢磁盘/锁等待。
int writeDelayMs() {
    const char* v = std::getenv("EC_WRITE_DELAY_MS");
    if (!v) return 0;
    try { return std::max(0, std::stoi(v)); } catch (...) { return 0; }
}
} // namespace

namespace storage {

DatabaseWriter::DatabaseWriter(size_t task_queue_capacity,
                               size_t result_queue_capacity)
    : store_(std::make_unique<LocalStore>()),
      task_queue_(task_queue_capacity),
      result_queue_(result_queue_capacity) {}

DatabaseWriter::~DatabaseWriter() {
    stop();
}

bool DatabaseWriter::start(const std::string& db_path, std::string& error) {
    if (!store_->open(db_path, error)) {
        return false;
    }
    running_.store(true, std::memory_order_release);
    thread_ = std::thread([this] { run(); });
    return true;
}

bool DatabaseWriter::submit(StoreTask task) {
    size_t n = outstanding_.load();
    do {
        if (n >= result_queue_.capacity()) return false;
    } while (!outstanding_.compare_exchange_weak(n, n + 1));
    if (task_queue_.tryPush(std::move(task))) return true;
    outstanding_.fetch_sub(1);
    return false;
}

std::optional<StoreResult> DatabaseWriter::pollResult() {
    auto result = result_queue_.tryPop();
    if (result) outstanding_.fetch_sub(1);
    return result;
}

size_t DatabaseWriter::pendingTasks() const {
    return task_queue_.size();
}

bool DatabaseWriter::loadPendingAfter(sqlite3_int64 after_id,
                                      std::vector<PendingMessage>& messages,
                                      std::string& error) {
    return store_->load_pending_after(after_id, messages, error);
}

void DatabaseWriter::stop() {
    if (!running_.exchange(false, std::memory_order_acq_rel)) {
        return;
    }
    // 关闭任务队列，让 run() 在排空剩余任务后退出。
    task_queue_.close();
    if (thread_.joinable()) {
        thread_.join();
    }
    result_queue_.close();
}

void DatabaseWriter::run() {
    while (true) {
        auto task = task_queue_.pop();
        if (!task.has_value()) {
            break; // 队列关闭且已排空
        }

        const StoreTask& t = *task;
        StoreResult result;
        result.op = t.op;
        result.request_id = t.request_id;
        result.row_id = t.row_id;

        std::string error;
        bool ok = false;

        switch (t.op) {
            case StoreOp::kInsertMessage: {
                const int delay = writeDelayMs();
                if (delay > 0) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(delay));
                }
                sqlite3_int64 row_id = 0;
                ok = store_->append(t.message, t.raw, row_id, error);
                result.row_id = row_id;
                break;
            }
            case StoreOp::kMarkDelivered: {
                ok = store_->mark_delivered(t.row_id, error);
                break;
            }
            case StoreOp::kMarkQuarantined: {
                ok = store_->mark_quarantined(t.row_id, t.reason, error);
                break;
            }
        }

        result.ok = ok;
        result.error = error;

        // Admission reserves one completion slot per accepted task.
        // Thus shutdown can drain writes even when the loop is no longer polling.
        if (!result_queue_.tryPush(std::move(result))) std::terminate();
        if (result_notify_) {
            result_notify_();
        }
    }
}

} // namespace storage
