#include "master_service.h"
#include "memory_range_allocator.h"
#include <set>
namespace mooncake {
// The catalog only needs a read lock. Restore the exact range and bind to
// its current segment lifetime while unmount/replacement is excluded.
std::unique_ptr<AllocatedBuffer> SegmentManager::BindRestoredRam(std::string_view endpoint,
        uintptr_t address,size_t size,uint64_t generation,bool pending) {
    std::shared_lock lock(segment_mutex_);
    for (const auto& [id,mounted]:mounted_segments_) {
        const auto& s=mounted.segment;
        if (s.te_endpoint!=endpoint || address<s.base || address-s.base>=s.size) continue;
        if (size>s.size-(address-s.base) || !mounted.allocator_registration) return {};
        auto allocator=std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(mounted.buf_allocator);
        if (!allocator) return {};
        auto buffer=allocator->Adopt(address,size,generation);
        if(!buffer || !allocator->Protect(address,generation,pending)) return {};
        mounted.allocator_registration->BindBuffer(*buffer);
        return buffer;
    }
    return {};
}
bool MasterService::BeginMemoryReplica() {
    auto expected = RestoreLifecycleState::kConstructed;
    return lifecycle_state_.compare_exchange_strong(
        expected, RestoreLifecycleState::kRecovering);
}
tl::expected<void, ErrorCode> MasterService::InstallMemoryMirrorSegment(
    const Segment& segment, const UUID& owner) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    {
        auto access = segment_manager_.getSegmentAccess();
        auto existing = access.GetAllocator(segment.id);
        if (existing) {
            auto exact =
                std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(
                    existing);
            if (!exact || exact->base() != segment.base ||
                exact->capacity() != segment.size ||
                exact->getTransportEndpoint() != segment.te_endpoint)
                return tl::unexpected(ErrorCode::INVALID_PARAMS);
            return {};
        }
    }
    auto mounted = MountSegment(segment, owner);
    if (!mounted) return mounted;
    auto replacement = std::make_shared<memory_ha::MemoryRangeAllocator>(
        segment.name, segment.base, segment.size, segment.te_endpoint,
        segment.protocol);
    auto access = segment_manager_.getSegmentAccess();
    auto old = access.GetAllocator(segment.id);
    if (!old || old->size()) return tl::unexpected(ErrorCode::INVALID_PARAMS);
    if (!access.ReplaceAllocators({{segment.id, old, replacement}}))
        return tl::unexpected(ErrorCode::INTERNAL_ERROR);
    return {};
}
tl::expected<void, ErrorCode> MasterService::ApplyMemoryMirrorObject(
    const StandbyObjectEntry& entry, bool remove) {
    return ApplyMemoryMirrorObjectImpl(entry,remove,nullptr);
}
tl::expected<void,ErrorCode> MasterService::ApplyMemoryMirrorObjectImpl(
    const StandbyObjectEntry& entry,bool remove,const memory_ha::ObjectImage* envelope) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    auto reject = [&](ErrorCode error) -> tl::expected<void, ErrorCode> {
        lifecycle_state_.store(RestoreLifecycleState::kFailed);
        return tl::unexpected(error);
    };
    const TenantId tenant(entry.tenant_id);
    if (!tenant.IsValid() || entry.key.empty())
        return reject(ErrorCode::INVALID_PARAMS);
    // MemoryMirrorImage carries the write reservation and runtime envelope.
    // Unsupported replica families remain fail-closed.
    if (!remove) {
        if (!entry.metadata.size || entry.metadata.replicas.empty())
            return reject(ErrorCode::INVALID_PARAMS);
        std::set<ReplicaID> ids;
        for (const auto& desc : entry.metadata.replicas) {
            if ((desc.status != ReplicaStatus::COMPLETE &&
                 desc.status != ReplicaStatus::PROCESSING) ||
                (!desc.is_memory_replica() && !desc.is_local_disk_replica()))
                return reject(ErrorCode::NOT_SUPPORTED);
            if (!desc.id || desc.id == UINT64_MAX ||
                !ids.insert(desc.id).second)
                return reject(ErrorCode::INVALID_PARAMS);
            auto bytes =
                desc.is_memory_replica()
                    ? desc.get_memory_descriptor().buffer_descriptor.size_
                    : desc.get_local_disk_descriptor().object_size;
            if (bytes != entry.metadata.size)
                return reject(ErrorCode::INVALID_PARAMS);
        }
    }
    std::shared_lock lock(master_state_mutex_);
    MetadataAccessorRW accessor(
        this, {tenant, entry.key},
        MetadataAccessorRW::CreateKey{.cleanup_invalid = false});
    if (accessor.IsPublished()) accessor.Erase();
    if (remove) return {};
    std::vector<Replica> replicas;
    auto fail = [&]() -> tl::expected<void, ErrorCode> {
        lifecycle_state_.store(RestoreLifecycleState::kFailed);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    };
    try {
        for (const auto& desc : entry.metadata.replicas) {
            if (desc.is_memory_replica()) {
                const auto& d = desc.get_memory_descriptor().buffer_descriptor;
                auto buffer=segment_manager_.BindRestoredRam(d.transport_endpoint_,d.buffer_address_,
                    d.size_,desc.id,desc.status==ReplicaStatus::PROCESSING);
                if (!buffer) return fail();
                replicas.push_back(
                    Replica(desc.id, std::move(buffer), desc.status));
            } else {
                const auto& d = desc.get_local_disk_descriptor();
                auto owner =
                    client_sessions_.TryAcquireRetainingSession(d.client_id);
                if (!owner) return fail();
                replicas.push_back(Replica(desc.id, d.client_id, d.object_size,
                                           d.transport_endpoint, desc.status,
                                           owner->Session()));
            }
            auto current = Replica::next_id_.load();
            if (!desc.id || desc.id == UINT64_MAX) return fail();
            while (current <= desc.id &&
                   !Replica::next_id_.compare_exchange_weak(current,
                                                            desc.id + 1)) {
            }
        }
        const auto& m = entry.metadata;
        accessor.Publish(m.client_id, std::chrono::system_clock::now(), m.size,
                         std::move(replicas), std::nullopt,
                         m.hard_pinned.value_or(false), m.data_type, m.group_id,
                         m.residency_affinity_id.value_or(""),
                         m.kv_cache_kind.value_or(KVCacheKind::UNSPECIFIED));
        accessor.Get().MutablePart(0).SetChecksum(m.object_checksum);
        accessor.Get().session_id = m.session_id.value_or("");
        for (const auto& desc : m.replicas) {
            if (desc.is_local_disk_replica()) {
                const auto& d = desc.get_local_disk_descriptor();
                if (!local_ssd_manager_.AdjustUsedBytes(d.client_id,
                                                        d.object_size))
                    return fail();
            }
            if (desc.status == ReplicaStatus::PROCESSING)
                accessor.GetState().is_processing = true;
        }
        SyncCacheTotalAccounting(accessor.Get());
        if(envelope) return RestoreMemoryEnvelope(accessor,tenant,*envelope);
    } catch (...) {
        lifecycle_state_.store(RestoreLifecycleState::kFailed);
        throw;
    }
    return {};
}
bool MasterService::ActivateMemoryReplica(ViewVersionId term) {
    // Deliberately not exposed as an RPC. This is NOT an election/fencing
    // check. The runtime calls this after acquiring and rechecking the leader
    // lease.
    if (!term || enable_oplog_) return false;
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering)
        return false;
    std::set<UUID> owners;
    {
        auto access = segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        if (access.GetAllSegments(segments) != ErrorCode::OK) return false;
        for (const auto& [segment, owner] : segments) {
            auto allocator =
                std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(
                    access.GetAllocator(segment.id));
            if (!allocator || !allocator->Healthy()) return false;
            owners.insert(owner);
        }
    }
    for (const auto& owner : local_ssd_manager_.GetClientIds())
        owners.insert(owner);
    for (const auto& owner : owners) {
        auto registration = client_sessions_.BeginRegistration(owner);
        if (!registration) return false;
        registration->Commit();
    }
    auto expected = RestoreLifecycleState::kRecovering;
    if (!lifecycle_state_.compare_exchange_strong(
            expected, RestoreLifecycleState::kReady))
        return false;
    view_version_ = term;
    ActivateServing();
    return true;
}
}  // namespace mooncake

namespace mooncake {
bool MasterService::InstallMemoryQuarantine(
    const memory_ha::QuarantineImage& image) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_)
        return false;
    auto access = segment_manager_.getSegmentAccess();
    auto allocator = std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(
        access.GetAllocator(image.region.segment.id));
    if (!allocator || allocator->base() != image.region.segment.base ||
        allocator->getTransportEndpoint() != image.region.segment.te_endpoint)
        return false;
    auto buffer = allocator->Adopt(image.address, image.size, image.replica_id);
    if (!buffer || !allocator->Protect(image.address, image.replica_id, true))
        return false;
    if (!image.replica_id || image.replica_id == UINT64_MAX) return false;
    auto next = Replica::next_id_.load();
    while (next <= image.replica_id && !Replica::next_id_.compare_exchange_weak(
                                           next, image.replica_id + 1)) {
    }
    buffer.reset();  // pending allocation becomes quarantined, never free
    return allocator->Healthy();
}
}  // namespace mooncake
