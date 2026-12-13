#pragma once
#include <atomic>
#include <functional>
#include <vector>
#include <cstdint>
#include <ctime>
#include <memory>
#include <limits>
namespace mooncake::memory_ha {
// A cleanup path can release a RAM handle besides the one explicitly
// detached by the reclaimer. Retain ownership until its index receipt too.
inline thread_local std::vector<std::function<void()>>* deferred_ram_release = nullptr;
// A native accessor holds the key for the lifetime of an admit attempt.
inline bool fresh_capture_enabled = false;
inline bool shadow_read_credit = false;
struct ReadPublication {
    std::atomic<uint64_t> ticket{std::numeric_limits<uint64_t>::max()};
};
inline thread_local std::shared_ptr<ReadPublication> capturing_read_publication;
inline std::atomic<uint64_t> read_receipt_cursor{};
inline thread_local bool read_credit_scope = false;
inline std::atomic<uint64_t> covered_reads{};
inline int64_t ReadCreditClockMs() {
    timespec t{};
    if (clock_gettime(CLOCK_BOOTTIME, &t) != 0) return 0;
    return int64_t(t.tv_sec) * 1000 + t.tv_nsec / 1000000;
}
// Set only around positive, default-tenant SSD replica registration.
// A skipped eviction guard only refiles the native eviction index. It has
// never passed into the reclaimer and cannot have changed the object.
struct UnchangedEvictionGuard {
    static inline thread_local const void* metadata = nullptr;
    const void* previous = metadata;
    explicit UnchangedEvictionGuard(const void* current) { metadata = current; }
    ~UnchangedEvictionGuard() { metadata = previous; }
};
struct AddingDiskReplica {
    static inline thread_local bool active = false;
    const bool previous = active;
    AddingDiskReplica() { active = true; }
    ~AddingDiskReplica() { active = previous; }
};
struct ReadCreditScope {
    bool previous = read_credit_scope;
    ReadCreditScope() { read_credit_scope = true; }
    ~ReadCreditScope() { read_credit_scope = previous; }
};
// This policy must match on every member of an isolated HA group.
inline bool discard_ram_on_failover = false;
inline std::atomic<uint64_t> skipped_ram_images{0};
inline thread_local const void* fresh_object = nullptr;
inline std::atomic<uint64_t> omitted_fresh{0};
struct FreshScope {
    const void* previous = fresh_object;
    FreshScope() { fresh_object=nullptr; }
    ~FreshScope() { fresh_object=previous; }
};
}
