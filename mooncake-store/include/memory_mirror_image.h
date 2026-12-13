#pragma once
#include "metadata_store.h"
#include <optional>
#include <ylt/struct_pack.hpp>

namespace mooncake::memory_ha {
struct PendingTagImage {
    std::string tag;
    std::vector<ReplicaID> replicas;
};
struct PendingPinImage {
    SoftPinAction action;
    int64_t ttl_ms{};
    std::vector<ReplicaID> replicas;
};
struct OffloadImage {
    ReplicaID source_id{};
    int64_t started_ms{};
    std::vector<UUID> clients;
};
// Logical state only: no shared_ptr, allocator pointer or absolute local clock.
// Wall-clock deadlines are conservative inputs; the adapter must bound clock
// skew and extend the promotion read-protection interval accordingly.
// Compatibility versions must exceed every version in the nested upstream
// descriptors: reusing their versions can shift the extension payload.
struct ObjectImage {
    StandbyObjectEntry object;
    uint64_t write_generation{};
    bool removed{false};
    bool processing{false};
    int64_t put_started_ms{};
    int64_t read_deadline_ms{};
    std::optional<int64_t> pin_deadline_ms;
    std::optional<PendingTagImage> pending_tag;
    std::optional<PendingPinImage> pending_pin;
    std::optional<OffloadImage> offload;
    struct_pack::compatible<int64_t, 100> captured_ms;
    struct_pack::compatible<std::string, 101> operation_id;
};
// Recognize only a pure primary-write completion. New replicas, changed
// addresses/generations, session/pin transitions and existing offload tasks
// retain the general replacement path.
inline bool IsMemoryCompletionUpdate(const ObjectImage& previous,
                                     const ObjectImage& next) {
    if (previous.removed || next.removed || !previous.processing || next.processing ||
        previous.offload || previous.pending_tag || next.pending_tag ||
        (previous.pending_pin &&
         previous.pending_pin->action != SoftPinAction::PRESERVE) ||
        next.pending_pin || previous.pin_deadline_ms || next.pin_deadline_ms ||
        previous.object.metadata.replicas.empty() ||
        previous.object.metadata.replicas.size() !=
            next.object.metadata.replicas.size())
        return false;
    auto prior = previous;
    for (size_t i = 0; i < prior.object.metadata.replicas.size(); ++i) {
        auto& old = prior.object.metadata.replicas[i];
        const auto& fresh = next.object.metadata.replicas[i];
        if (!old.is_memory_replica() || !fresh.is_memory_replica() ||
            old.status != ReplicaStatus::PROCESSING ||
            fresh.status != ReplicaStatus::COMPLETE)
            return false;
        old.status = ReplicaStatus::COMPLETE;
    }
    // The foreground operation identifier is retired when a reservation
    // completes. It may never be introduced or changed by a completion.
    if (next.operation_id && !next.operation_id->empty()) return false;
    prior.operation_id = next.operation_id;
    prior.processing = false;
    prior.pending_pin.reset();  // PRESERVE with no deadline has no pin effect.
    prior.offload = next.offload;
    prior.read_deadline_ms = next.read_deadline_ms;
    prior.captured_ms = next.captured_ms;
    prior.object.metadata.object_checksum =
        next.object.metadata.object_checksum;
    return struct_pack::serialize<std::string>(prior) ==
           struct_pack::serialize<std::string>(next);
}
struct RegionImage {
    Segment segment;
    UUID owner;
};
struct DiskImage {
    UUID owner;
    int64_t capacity{};
};
struct CatalogImage {
    std::vector<RegionImage> regions;
    std::vector<DiskImage> disks;
    struct_pack::compatible<uint64_t, 200> next_replica_id;
};
struct QuarantineImage {
    RegionImage region;
    uintptr_t address{};
    size_t size{};
    ReplicaID replica_id{};
};
struct TransactionImage {
    CatalogImage catalog;
    std::vector<ObjectImage> objects;
};
}  // namespace mooncake::memory_ha
