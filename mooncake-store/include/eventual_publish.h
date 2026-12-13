#pragma once
#include <algorithm>
#include "memory_fresh_scope.h"
#include <condition_variable>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <thread>
#include <vector>

namespace mooncake::memory_ha {
// Tickets cover the in-flight group as well as the FIFO. A reservation RPC
// can release the mutation lock, then wait for its ticket before exposing RAM.
template <typename Batch>
class EventualPublisher {
 public:
    using Sink = std::function<bool(std::vector<Batch>&)>;
    EventualPublisher(uint64_t limit, Sink sink,
                      bool export_read_receipt = false)
        : limit_(limit),
          sink_(std::move(sink)),
          export_read_receipt_(export_read_receipt),
          worker_([this] { Run(); }) {}
    ~EventualPublisher() {
        { std::lock_guard lock(mu_); stopping_ = true; }
        work_available_.notify_one();
        cv_.notify_all();
        worker_.join();
    }
    uint64_t Submit(Batch batch, uint64_t weight, int kind) {
        if (!weight || weight > limit_) return 0;
        std::unique_lock lock(mu_);
        cv_.wait(lock, [&] { return broken_ || stopping_ || weight <= limit_ - used_; });
        if (broken_ || stopping_) return 0;
        auto ticket = ++submitted_;
        pending_.push_back({ticket, weight, kind, std::move(batch)});
        used_ += weight;
        work_available_.notify_one();
        return ticket;
    }
    bool Wait(uint64_t ticket) {
        std::unique_lock lock(mu_);
        cv_.wait(lock, [&] { return broken_ || applied_ >= ticket; });
        return !broken_;
    }
    bool WaitCommitted(uint64_t ticket) {
        std::unique_lock lock(mu_);
        cv_.wait(lock, [&] { return broken_ || committed_ >= ticket; });
        return !broken_;
    }
    // Called only by the publishing thread after the last frame of this group has a durable cursor.
    void ConfirmGroup() {
        std::lock_guard lock(mu_);
        committed_ = active_ticket_;
        if (export_read_receipt_)
            read_receipt_cursor.store(committed_, std::memory_order_release);
        cv_.notify_all();
    }
    uint64_t Outstanding() const {
        std::lock_guard lock(mu_);
        return used_;
    }
 private:
    struct Item { uint64_t ticket, weight; int kind; Batch batch; };
    void Run() {
        std::unique_lock lock(mu_);
        for (;;) {
            work_available_.wait(lock, [&] { return stopping_ || !pending_.empty(); });
            if (pending_.empty()) return;
            uint64_t ticket = 0, weight = 0;
            const int kind = pending_.front().kind;
            // Amortize one authority update across a short burst. Neither
            // snapshots nor isolated barriers are delayed, and the bound on
            // outstanding, potentially lost mutations stays unchanged.
            if (export_read_receipt_ && kind && used_ < 4096) {
                work_available_.wait_for(lock, std::chrono::microseconds(1500), [&] {
                    return stopping_ || broken_ || used_ >= 4096 ||
                           pending_.back().kind != kind;
                });
            }
            std::vector<Batch> group;
            do {
                auto& item = pending_.front();
                group.push_back(std::move(item.batch));
                ticket = item.ticket;
                weight += item.weight;
                pending_.pop_front();
            } while (kind && !pending_.empty() && pending_.front().kind == kind &&
                     weight + pending_.front().weight <= std::min<uint64_t>(limit_,8192));
            active_ticket_ = ticket;
            lock.unlock();
            bool ok = sink_(group);
            lock.lock();
            if (!ok) { broken_ = true; cv_.notify_all(); return; }
            used_ -= weight;
            committed_ = applied_ = ticket;
            if (export_read_receipt_)
                read_receipt_cursor.store(committed_,
                                          std::memory_order_release);
            cv_.notify_all();
        }
    }
    const uint64_t limit_;
    Sink sink_;
    const bool export_read_receipt_;
    mutable std::mutex mu_;
    std::condition_variable cv_;
    std::condition_variable work_available_;
    std::deque<Item> pending_;
    uint64_t submitted_{}, applied_{}, committed_{}, active_ticket_{}, used_{};
    bool stopping_{}, broken_{};
    std::thread worker_;
};
}  // namespace mooncake::memory_ha
