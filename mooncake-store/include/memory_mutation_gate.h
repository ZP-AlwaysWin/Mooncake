#pragma once
#include "memory_mirror_image.h"
#include <condition_variable>
#include <cstdint>
#include <exception>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <vector>
#include <utility>

namespace mooncake::memory_ha {
// Only the synchronous RAM reclaimer may defer its intermediate publication
// barriers. The exclusive transaction still owns allocator admission until
// its final ordered ticket is fully applied and the leadership check passes.
class RamEvictionPublicationScope {
   public:
    explicit RamEvictionPublicationScope(bool enabled)
        : previous_(active_) { active_ = enabled; }
    ~RamEvictionPublicationScope() { active_ = previous_; }
    RamEvictionPublicationScope(const RamEvictionPublicationScope&) = delete;
    RamEvictionPublicationScope& operator=(const RamEvictionPublicationScope&) = delete;
    static bool Active() { return active_; }

   private:
    bool previous_;
    static inline thread_local bool active_ = false;
};

// Orders allocation, mutation capture, replication commit and RPC visibility.
// It intentionally serializes the first implementation. Batch RPCs amortize
// commits; performance must be measured before choosing a less restrictive
// concurrency scheme.
class MutationGate {
   public:
    // FIFO admission prevents an eviction worker immediately reacquiring the
    // gate for its next chunk ahead of an already waiting client. Nested
    // guards on the same thread must remain recursive.
   private:
    class OrderedMutex {
       public:
        void lock() {
            std::unique_lock lock(state_);
            const auto self = std::this_thread::get_id();
            if (owner_ != self) {
                const auto ticket = next_++;
                changed_.wait(lock, [&] { return serving_ == ticket; });
                owner_ = self;
            }
            ++depth_;
        }
        void unlock() {
            std::unique_lock lock(state_);
            if (--depth_ != 0) return;
            owner_ = {};
            ++serving_;
            const bool waiting = next_ != serving_;
            lock.unlock();
            if (waiting) changed_.notify_all();
        }

       private:
        std::mutex state_;
        std::condition_variable changed_;
        std::thread::id owner_;
        unsigned depth_{};
        uint64_t next_{}, serving_{};
    };

   public:
    using Commit = std::function<bool(std::vector<ObjectImage>&)>;
    using Fence = std::function<bool()>;
    using FailStop = std::function<void(const std::string&)>;
    MutationGate(Commit commit, Fence fence, FailStop fail_stop,
                 size_t chunk_entries = 128)
        : commit_(std::move(commit)),
          fence_(std::move(fence)),
          fail_stop_(std::move(fail_stop)),
          chunk_entries_(chunk_entries) {
        if (!chunk_entries_) throw std::invalid_argument("zero chunk entries");
    }
    static inline thread_local std::function<void()> after_unlock;
    class Scope {
       public:
        explicit Scope(MutationGate& owner)
            : owner_(&owner),
              lock_(owner.mutex_),
              exceptions_(std::uncaught_exceptions()) {
            if (owner.depth_ == 0) {
                if (!owner.fence_())
                    owner.Fail("leadership is not authoritative");
                owner.owner_thread_ = std::this_thread::get_id();
            }
            ++owner.depth_;
        }
        Scope(const Scope&) = delete;
        Scope& operator=(const Scope&) = delete;
        Scope(Scope&& other) noexcept
            : owner_(std::exchange(other.owner_, nullptr)),
              lock_(std::move(other.lock_)),
              exceptions_(other.exceptions_) {}
        ~Scope() noexcept(false) {
            if (!owner_) return;
            if (std::uncaught_exceptions() > exceptions_)
                owner_->Fail("exception in a mutation transaction");
            if (--owner_->depth_ == 0) {
                owner_->Flush();
                owner_->owner_thread_ = {};
                if (after_unlock) {
                    auto check=std::exchange(after_unlock,{});
                    lock_.unlock();
                    check();
                }
            }
        }

       private:
        MutationGate* owner_;
        std::unique_lock<OrderedMutex> lock_;
        int exceptions_;
    };
    bool ClosingOuterScope() const { return depth_==0; } // inspected by this gate owner only
    Scope Enter() { return Scope(*this); }
    bool Active() {
        std::lock_guard lock(mutex_);
        return depth_ && owner_thread_ == std::this_thread::get_id();
    }
    void Record(ObjectImage image) {
        std::lock_guard lock(mutex_);
        if (!depth_ || owner_thread_ != std::this_thread::get_id())
            Fail("uncovered mutation outside replication barrier");
        pending_.push_back(std::move(image));
        if (pending_.size() >= chunk_entries_) Flush();
    }
    [[noreturn]] void Fail(const std::string& message) {
        fail_stop_(message);
        std::terminate();  // never resume serving if the failure hook returns
    }

   private:
    void Flush() {
        // Empty transactions may contain catalog/session changes. The adapter
        // captures them here and can avoid a no-change commit after comparison.
        if (!commit_(pending_))
            Fail("replication commit not confirmed; success reply forbidden");
        pending_.clear();
    }
    OrderedMutex mutex_;
    Commit commit_;
    Fence fence_;
    FailStop fail_stop_;
    const size_t chunk_entries_;
    std::vector<ObjectImage> pending_;
    size_t depth_{};
    std::thread::id owner_thread_;
};
}  // namespace mooncake::memory_ha
