#pragma once
#include <atomic>
#include <cstdint>
namespace mooncake::memory_ha {
// A native accessor holds the key for the lifetime of an admit attempt.
inline bool fresh_capture_enabled = false;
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
