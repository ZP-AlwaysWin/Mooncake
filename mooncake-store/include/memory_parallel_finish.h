#pragma once
#include "memory_mirror_image.h"
#include "memory_fresh_scope.h"
#include "memory_burst_scope.h"
#include "memory_range_allocator.h"
#include <array>
#include <atomic>
#include <functional>
#include <shared_mutex>
#include <mutex>
#include <deque>
#include <thread>
#include <condition_variable>
#include <algorithm>
#include <boost/container/small_vector.hpp>
#include <string_view>
namespace mooncake::memory_ha {
// Completion never allocates another RAM address. Hold the shared admission
// lock across validation, mutation and enqueue; starts, evictions, mounts,
// disk reports and all unclassified operations take exclusive admission.
// Allocator retirement and timeout cleanup need an exclusive turn even at
// continuous open-loop load. No reader of this gate is recursive.
class AdmissionMutex {
    pthread_rwlock_t lock_;
    const bool adaptive_ = [] {
        const char* value=std::getenv("MC_MEMORY_HA_ADAPTIVE_ADMISSION");
        return value && std::string_view(value)=="1";
    }();
    std::atomic<unsigned> urgent_{};
   public:
    AdmissionMutex() {
        pthread_rwlockattr_t attr;
        if (pthread_rwlockattr_init(&attr) ||
            pthread_rwlockattr_setkind_np(&attr, adaptive_ ? PTHREAD_RWLOCK_PREFER_READER_NP : PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP) ||
            pthread_rwlock_init(&lock_, &attr) || pthread_rwlockattr_destroy(&attr))
            std::terminate();
    }
    AdmissionMutex(const AdmissionMutex&) = delete;
    void lock() {
        if (!adaptive_) { if (pthread_rwlock_wrlock(&lock_)) std::terminate(); return; }
        if (pthread_rwlock_trywrlock(&lock_)==0) return;
        timespec end{};
        if (clock_gettime(CLOCK_MONOTONIC,&end)) std::terminate();
        end.tv_nsec+=1500000;
        if(end.tv_nsec>=1000000000) {end.tv_nsec-=1000000000;++end.tv_sec;}
        const int rc=pthread_rwlock_clockwrlock(&lock_,CLOCK_MONOTONIC,&end);
        if(!rc) return;
        if(rc!=ETIMEDOUT) std::terminate();
        urgent_.fetch_add(1,std::memory_order_acq_rel);
        if(pthread_rwlock_wrlock(&lock_)) std::terminate();
        if(urgent_.fetch_sub(1,std::memory_order_acq_rel)==1) urgent_.notify_all();
    }
    void lock_shared() {
        if(adaptive_) {
            for(auto count=urgent_.load(std::memory_order_acquire);count;
                count=urgent_.load(std::memory_order_acquire))
                urgent_.wait(count,std::memory_order_relaxed);
        }
        if (pthread_rwlock_rdlock(&lock_)) std::terminate();
    }
    void unlock() { if (pthread_rwlock_unlock(&lock_)) std::terminate(); }
    void unlock_shared() { unlock(); }
    ~AdmissionMutex() { pthread_rwlock_destroy(&lock_); }
};
inline AdmissionMutex finish_admission;
inline std::array<std::mutex,1048576> finish_stripes;
inline std::function<bool(std::vector<ObjectImage>&)> finish_commit;
inline std::function<bool()> finish_leader;
inline std::atomic<uint64_t> parallel_finishes{};
inline std::atomic<uint64_t> direct_reads{};
inline std::function<bool()> finish_covered_read;
// Each item owns the physical allocations until their exact invalidation is
// acknowledged. Never discard unreleased handles to relieve queue pressure.
struct RetirementChunk {
    uint64_t ticket;
    std::vector<Replica> handles;
    std::vector<std::function<void()>> extra;
    void Free() {
        handles.clear();
        for (auto& free : extra) free();
        extra.clear();
    }
};
class RetirementQueue {
    std::mutex mutex_;
    std::condition_variable cv_;
    std::deque<RetirementChunk> queue_;
    size_t outstanding_ = 0;
    bool closing_ = false;
    const std::function<bool(uint64_t)> confirm_;
    std::thread worker_;
    void Run() {
        for (;;) {
            std::unique_lock lock(mutex_);
            cv_.wait(lock,[&]{return closing_ || !queue_.empty();});
            if (queue_.empty()) return;
            RetirementChunk chunk=std::move(queue_.front());
            queue_.pop_front();
            lock.unlock();
            if (!confirm_(chunk.ticket)) std::_Exit(70);
            chunk.Free();
            lock.lock();
            --outstanding_;
            cv_.notify_all();
        }
    }
   public:
    explicit RetirementQueue(std::function<bool(uint64_t)> confirm)
        : confirm_(std::move(confirm)), worker_([this]{Run();}) {}
    void Submit(RetirementChunk chunk) {
        std::unique_lock lock(mutex_);
        cv_.wait(lock,[&]{return outstanding_<3 || closing_;});
        if (closing_) std::_Exit(70);
        queue_.push_back(std::move(chunk));
        ++outstanding_;
        cv_.notify_all();
    }
    ~RetirementQueue() {
        {std::lock_guard lock(mutex_);closing_=true;}
        cv_.notify_all();worker_.join();
    }
};
// The caller holds shared allocator admission while the cursor is active.
struct RetainedEviction {
    static inline thread_local RetainedEviction* current = nullptr;
    static inline std::function<bool(uint64_t)> confirm;
    static inline std::function<void(RetirementChunk)> submit;
    using ReplyFence = std::function<bool(uint64_t)>;
    static inline std::function<ReplyFence()> begin_disk_eviction;
    bool include_prior_ticket = false;
    uint64_t ticket = 0;
    std::vector<Replica> buffers;
    std::vector<std::function<void()>> ancillary;
    uint64_t retained_bytes = 0;
    size_t Held() const { return ancillary.size() + buffers.size(); }
    RetainedEviction() {
        if (current || deferred_ram_release) std::_Exit(70);
        current = this;
        deferred_ram_release = &ancillary;
    }
    void Release() {
        if (std::uncaught_exceptions() || (Held() && !ticket)) std::_Exit(70);
        deferred_ram_release = nullptr;
        if (ticket && submit && Held()) {
            submit({ticket, std::move(buffers), std::move(ancillary)});
        } else {
            if (ticket && !confirm(ticket)) std::_Exit(70);
            buffers.clear();
            for (auto& release : ancillary) release();
            ancillary.clear();
        }
        deferred_ram_release = &ancillary;
        retained_bytes = 0;
        ticket = 0;
    }
    // Move physical ownership, never just its cursor. Parent and worker both
    // live inside the same allocator admission epoch. The greatest ordered
    // receipt covers all the detached replicas collected in this wave.
    RetirementChunk HandOff() {
        if (Held() && !ticket) std::_Exit(70);
        return {std::exchange(ticket,0),std::exchange(buffers,{}),std::exchange(ancillary,{})};
    }
    void Accept(RetirementChunk item) {
        ticket=std::max(ticket,item.ticket);
        buffers.insert(buffers.end(),std::make_move_iterator(item.handles.begin()),
                       std::make_move_iterator(item.handles.end()));
        ancillary.insert(ancillary.end(),std::make_move_iterator(item.extra.begin()),
                         std::make_move_iterator(item.extra.end()));
    }
    void Checkpoint(uint64_t bytes) {
        retained_bytes += bytes;
        if (retained_bytes >= (32u << 20) || ancillary.size() >= 128) Release();
    }
    ~RetainedEviction() {
        Release();
        deferred_ram_release = nullptr;
        current = nullptr;
    }
};
// Account for indirect frees against the actual key, including batches in
// which another key also produced a receipt. The view is compared only
// inside Record, while the current write guard or request key is alive.
struct RetirementWitness {
    static inline thread_local RetirementWitness* current = nullptr;
    const std::string_view key;
    RetainedEviction& retirement;
    const size_t before;
    bool recorded = false;
    RetirementWitness(std::string_view name, RetainedEviction& r)
        : key(name),retirement(r),before(r.Held()) {
        if(current) std::_Exit(70);
        current=this;
    }
    ~RetirementWitness() {
        if(retirement.Held()>before && !recorded) std::_Exit(70);
        current=nullptr;
    }
};
class FinishBatch {
    std::shared_lock<AdmissionMutex> admitted_{finish_admission, std::defer_lock};
    // Most SDK and SSD reports contain at most 128 keys. Keep their ordering
    // and locks inline, sorted once. Larger internal batches can still grow.
    struct Key {
        size_t stripe;
        std::string_view name;
        bool operator<(const Key& other) const {
            return stripe < other.stripe ||
                   (stripe == other.stripe && name < other.name);
        }
    };
    static Key Identify(std::string_view name) {
        return {std::hash<std::string_view>{}(name) % finish_stripes.size(), name};
    }
    boost::container::small_vector<std::unique_lock<std::mutex>, 128> locked_;
    size_t held_before_ = RetainedEviction::current ? RetainedEviction::current->Held() : 0;
    uint64_t ticket_before_ = RetainedEviction::current ? RetainedEviction::current->ticket : 0;
    bool armed_=true;
    boost::container::small_vector<Key, 128> keys_; // borrows RPC arguments until the outer handler returns
    std::string tenant_;
    std::vector<ObjectImage> pending_;
    struct OwnerProtections {
        std::shared_ptr<MemoryRangeAllocator> owner;
        std::vector<MemoryRangeAllocator::Protection> changes;
    };
    boost::container::small_vector<OwnerProtections,4> protections_;

public:
    static inline thread_local FinishBatch* current=nullptr;
    template<class Objects>
    FinishBatch(const Objects& objects,const std::string& tenant):tenant_(tenant) {
        if (!RetainedEviction::current) admitted_.lock();
        if (current || !finish_leader()) std::_Exit(70);
        keys_.reserve(objects.size());
        locked_.reserve(objects.size());
        for (const auto& object : objects) {
            if constexpr (requires { object.key; })
                keys_.push_back(Identify(object.key));
            else
                keys_.push_back(Identify(object));
        }
        std::sort(keys_.begin(), keys_.end());
        keys_.erase(std::unique(keys_.begin(), keys_.end(),
            [](const Key& a, const Key& b) { return a.name == b.name; }),
            keys_.end());
        size_t previous = finish_stripes.size();
        for (const Key& key : keys_) {
            if (key.stripe != previous)
                locked_.emplace_back(finish_stripes[key.stripe]);
            previous = key.stripe;
        }
        current=this;
    }
    void CancelBeforeMutation() {
        if (!pending_.empty()) std::_Exit(70);
        armed_=false;
    }
    // A non-fresh key is retried after releasing parallel admission, before
    // the caller sees a result. No cleanup or mutation has occurred on it.
    bool only_fresh=false;
    bool completing_unique_ram=false;
    void StageProtection(std::shared_ptr<MemoryRangeAllocator> owner,
                         MemoryRangeAllocator::Protection change) {
        for (auto& group : protections_) {
            if (group.owner.get() == owner.get()) {
                group.changes.push_back(change);
                return;
            }
        }
        auto& group=protections_.emplace_back();
        group.owner=std::move(owner);
        group.changes.reserve(keys_.size());
        group.changes.push_back(change);
    }

    std::vector<std::string> deferred;
    bool Distinct(size_t count) const {return keys_.size()==count;}
    void Record(ObjectImage image) {
        if (auto* witness=RetirementWitness::current;witness && witness->key==image.object.key)
            witness->recorded=true;
        if (image.object.tenant_id!=tenant_ || !std::binary_search(keys_.begin(), keys_.end(), Identify(image.object.key))) std::_Exit(70);
        if (pending_.capacity() == 0) pending_.reserve(keys_.size());
        pending_.push_back(std::move(image));
        // Batch scope covers up to 128 requested keys. Publish the usual one image per
        // key after native object guards release; retain a bound for exceptional paths.
        if (pending_.size()==512) Flush();
    }
    void Flush() {
        for (auto& group : protections_)
            if (!group.owner->ProtectBatch(group.changes)) std::_Exit(70);
        protections_.clear();
        if (!finish_commit(pending_)) std::_Exit(70);
        pending_.clear();
    }
    ~FinishBatch() {
        if (std::uncaught_exceptions()) std::_Exit(70);
        if (armed_) {Flush();++parallel_finishes;}
        if (auto* retiring = RetainedEviction::current;
            retiring && retiring->Held() > held_before_ && retiring->ticket <= ticket_before_)
            std::_Exit(70);
        current=nullptr;
    }
};
}
