#include "master_service.h"
#include "memory_fresh_scope.h"
#include "memory_parallel_finish.h"
#include "memory_mirror_image.h"
#include "memory_range_allocator.h"

namespace mooncake {
namespace {
int64_t ToMs(std::chrono::system_clock::time_point t) {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               t.time_since_epoch())
        .count();
}
auto FromMs(int64_t t) {
    return std::chrono::system_clock::time_point(std::chrono::milliseconds(t));
}
auto ReadLeaseTarget(const memory_ha::ObjectImage& image) {
    if (!image.captured_ms)
        return FromMs(image.read_deadline_ms);  // legacy migration only
    // Receiver-relative conservative lease: delayed delivery extends
    // protection, never shortens it. This avoids depending on cross-node
    // wall-clock offsets.
    const auto remaining =
        std::max<int64_t>(0, image.read_deadline_ms - *image.captured_ms);
    if (remaining > 3600000)
        throw std::runtime_error(
            "unbounded replicated read lease key=" + image.object.key +
            " deadline=" + std::to_string(image.read_deadline_ms) +
            " captured=" + std::to_string(*image.captured_ms));
    return std::chrono::system_clock::now() +
           std::chrono::milliseconds(remaining + 1);
}
}  // namespace
tl::expected<memory_ha::ObjectImage, ErrorCode>
MasterService::ExportMemoryMirrorObject(const std::string& key,
                                        const TenantId& tenant) {
    if (!tenant.IsValid() || key.empty())
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    std::shared_lock lock(master_state_mutex_);
    MetadataAccessorRO accessor(this, tenant, key);
    memory_ha::ObjectImage image;
    image.object.tenant_id = tenant.value();
    image.object.key = key;
    if (!accessor.IsPublished()) {
        image.removed = true;
        return image;
    }
    return MakeMemoryImage(tenant, key, accessor.Get(), accessor.GetState());
}
memory_ha::ObjectImage MasterService::MakeMemoryImage(
    const TenantId& tenant, const std::string& key,
    const ObjectMetadata& metadata, const route::ObjectState& state) const {
    memory_ha::ObjectImage image;
    image.object.tenant_id = tenant.value();
    image.object.key = key;
    // Do not silently discard an unsupported in-flight transfer state.
    if (state.replication_task || state.promotion_task ||
        state.dynamic_replication_pending || state.promotion_candidate)
        throw std::runtime_error("unsupported memory replication task state");
    auto& out=image.object.metadata;
    out.client_id=metadata.client_id;
    out.size=metadata.TotalLength();
    out.replicas.reserve(metadata.GetAllReplicas().size());
    for (const auto& replica:metadata.GetAllReplicas())
        out.replicas.push_back(replica.get_descriptor());
    out.group_id=metadata.group_id;
    out.session_id=metadata.session_id;
    out.data_type=metadata.data_type;
    out.kv_cache_kind = metadata.kv_cache_kind;
    out.hard_pinned=metadata.IsHardPinned();
    out.object_checksum=metadata.GetPart(0).checksum();
    out.residency_affinity_id=metadata.residency_affinity_id;
    image.write_generation = metadata.memory_ha_write_generation;
    // PutStart consults the idempotency token only while processing.
    // A completed write is fenced by client identity and replica generation.
    if (state.is_processing) image.operation_id = metadata.memory_ha_operation_id;
    image.processing = state.is_processing;
    image.put_started_ms = ToMs(metadata.put_start_time);
    image.captured_ms = ToMs(std::chrono::system_clock::now());
    {
        SpinLocker lease_lock(&metadata.lock);
        image.read_deadline_ms =
            std::chrono::ceil<std::chrono::milliseconds>(
                metadata.lease_->ExpiresAt().time_since_epoch())
                .count();
        if (metadata.soft_pin_timeout)
            image.pin_deadline_ms = ToMs(*metadata.soft_pin_timeout);
    }
    if (metadata.pending_session_tag) {
        const auto& p = *metadata.pending_session_tag;
        image.pending_tag = memory_ha::PendingTagImage{
            p.session_id,
            {p.eligible_replica_ids.begin(), p.eligible_replica_ids.end()}};
    }
    if (metadata.pending_soft_pin_action) {
        const auto& p = *metadata.pending_soft_pin_action;
        image.pending_pin = memory_ha::PendingPinImage{
            p.action,
            p.ttl.count(),
            {p.eligible_replica_ids.begin(), p.eligible_replica_ids.end()}};
    }
    if (state.offloading_task) {
        const auto& task = *state.offloading_task;
        image.offload = memory_ha::OffloadImage{
            task.source_id, ToMs(task.start_time), task.mirror_clients};
    }
    return image;
}

tl::expected<void, ErrorCode> MasterService::ApplyMemoryMirrorImage(
    const memory_ha::ObjectImage& image, bool completion_only) {
    // The replication adapter keeps this instance unservable until the full
    // transaction applies. Applying only the object list is not a commit.
    if (!completion_only) return ApplyMemoryMirrorObjectImpl(image.object,image.removed,&image);
    auto applied=ApplyMemoryCompletion(image);
    if (!applied || image.removed) return applied;
    std::shared_lock lock(master_state_mutex_);
    const TenantId tenant(image.object.tenant_id);
    MetadataAccessorRW accessor(this, {tenant, image.object.key},
                                MetadataAccessorRW::AsIs{});
    return RestoreMemoryEnvelope(accessor,tenant,image);
}
tl::expected<void,ErrorCode> MasterService::RestoreMemoryEnvelope(MetadataAccessorRW& accessor,
        const TenantId& tenant,const memory_ha::ObjectImage& image) {
    auto fail = [&]() -> tl::expected<void, ErrorCode> {
        lifecycle_state_.store(RestoreLifecycleState::kFailed);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    };
    if (!accessor.IsPublished()) return fail();
    auto& metadata = accessor.Get();
    metadata.memory_ha_write_generation = image.write_generation;
    metadata.memory_ha_operation_id =
        image.operation_id ? *image.operation_id : std::string{};
    metadata.put_start_time = FromMs(image.put_started_ms);
    accessor.GetState().is_processing = image.processing;
    {
        SpinLocker lease_lock(&metadata.lock);
        metadata.lease_->ExtendTo(ReadLeaseTarget(image));
        if (image.pin_deadline_ms) {
            metadata.soft_pin_timeout = FromMs(*image.pin_deadline_ms);
            MasterMetricManager::instance().inc_soft_pin_key_count(1);
            soft_pin_deadline_index_.Upsert(
                tenant.MakeScopedKey(image.object.key),
                *metadata.soft_pin_timeout);
        }
    }
    if (image.pending_tag) {
        const auto& p = *image.pending_tag;
        metadata.BeginSessionTag(p.tag, {p.replicas.begin(), p.replicas.end()});
    }
    if (image.pending_pin) {
        const auto& p = *image.pending_pin;
        if (p.ttl_ms < 0) return fail();
        metadata.BeginSoftPinAction(
            {p.action, std::chrono::milliseconds(p.ttl_ms)},
            {p.replicas.begin(), p.replicas.end()});
    }
    if (image.offload) {
        const auto& p = *image.offload;
        auto* source = metadata.GetReplicaByID(p.source_id);
        if (!source || !source->is_completed() || !source->is_memory_replica())
            return fail();
        accessor.GetState().offloading_task =
            OffloadingTask{.source_id = p.source_id,
                           .start_time = FromMs(p.started_ms),
                           .mirror_clients = p.clients,
                           .source_pin = source->Pin(),
                           .weight_operation_id = {}};
        for (const auto& owner : p.clients) {
            auto result = local_ssd_manager_.RestoreCommittedOffload(
                owner,
                {tenant.value(), image.object.key,
                 static_cast<int64_t>(metadata.TotalLength())});
            if (result != ErrorCode::OK) {
                LOG(ERROR) << "Mirror offload enqueue failed key="
                           << image.object.key << " rc=" << int(result);
                return fail();
            }
        }
    }
    return {};
}
}  // namespace mooncake

namespace mooncake {
void MasterService::ConfigureMemoryReplication(
    std::shared_ptr<memory_ha::MutationGate> gate, bool has_history) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_)
        throw std::runtime_error(
            "configure memory replication before serving only");
    // A promoted/recovered catalog may predate this sampler. Force its
    // first pressure sweep. Fresh empty generations can start with no work.
    oldest_ha_task_ms_.store(has_history ? INT64_MIN : INT64_MAX);
    memory_replication_enabled_ = true;
    memory_mutation_gate_ = std::move(gate);
}
std::optional<memory_ha::MutationGate::Scope>
MasterService::EnterMemoryTransaction() const {
    if (memory_ha::FinishBatch::current) return std::nullopt;
    if (memory_mutation_gate_) return memory_mutation_gate_->Enter();
    return std::nullopt;
}
void MasterService::ObserveHaTaskStart(const ObjectMetadata& metadata,
                                       const route::ObjectState& state) const {
    int64_t start = INT64_MAX;
    auto observe = [&](auto when) {
        start = std::min<int64_t>(start, std::chrono::floor<
            std::chrono::milliseconds>(when.time_since_epoch()).count());
    };
    if (state.is_processing) {
        if (!metadata.IsValid() || metadata.AllReplicas(&Replica::fn_is_completed))
            start = INT64_MIN;
        else
            observe(metadata.put_start_time);
    }
    if (state.replication_task) observe(state.replication_task->start_time);
    if (state.offloading_task) observe(state.offloading_task->start_time);
    if (state.promotion_task) observe(state.promotion_task->start_time);
    if (start == INT64_MAX) return;
    auto prior = oldest_ha_task_ms_.load(std::memory_order_relaxed);
    while (start < prior && !oldest_ha_task_ms_.compare_exchange_weak(
               prior, start, std::memory_order_relaxed)) {}
}
void MasterService::CaptureMemoryImage(const TenantId& tenant,
                                       const std::string& key,
                                       const ObjectMetadata& metadata,
                                       const route::ObjectState& state) const {
    if (!memory_mutation_gate_) return;
    ObserveHaTaskStart(metadata, state);
    bool only_pending=!metadata.GetAllReplicas().empty();
    for (const auto& replica:metadata.GetAllReplicas()) {
        if (!replica.is_memory_replica()) {only_pending=false;continue;}
        const auto& buf=std::get<MemoryReplicaData>(replica.data_).buffer;
        auto owner=buf?std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(buf->getAllocator()):nullptr;
        auto* batch=memory_ha::FinishBatch::current;
        const bool fresh = batch && batch->only_fresh &&
            memory_ha::fresh_object==&metadata && replica.is_processing();
        const bool completed = batch && batch->completing_unique_ram &&
            replica.status()==ReplicaStatus::COMPLETE && !state.is_processing;
        // Only the single-RAM, fresh/finished case retains exclusive ownership
        // of this key through batch flush. All other mutations protect inline.
        if (owner && (fresh || completed) && metadata.GetAllReplicas().size()==1) {
            batch->StageProtection(std::move(owner),
                {reinterpret_cast<uintptr_t>(buf->data()),replica.id(),replica.is_processing()});
            only_pending &= replica.is_processing();
            continue;
        }
        if (!owner || !owner->Protect(reinterpret_cast<uintptr_t>(buf->data()),
                                      replica.id(),replica.is_processing()))
            memory_mutation_gate_->Fail("cannot protect owned RAM address");
        only_pending &= replica.is_processing();
    }
    if (memory_ha::fresh_object==&metadata && state.is_processing && only_pending &&
        !state.replication_task && !state.promotion_task && !state.dynamic_replication_pending &&
        !state.promotion_candidate && !state.offloading_task && !metadata.pending_session_tag) {
        ++memory_ha::omitted_fresh;
        return;
    }
    // The previous loop still protects native Store addresses, including pending
    // RDMA writes. Only the standby projection changes; the leader retains RAM.
    if (memory_ha::discard_ram_on_failover) {
        bool has_non_ram = false;
        for (const auto& r : metadata.GetAllReplicas())
            if (!r.is_memory_replica()) { has_non_ram = true; break; }
        if (!has_non_ram && memory_ha::FinishBatch::current) {
            // This scoped path is used exclusively by fresh PutStart and PutEnd.
            // PutEnd completes a write, never removes an existing disk replica.
            // Explicit erasures still go through OnKvBeforeTearDown.
            ++memory_ha::skipped_ram_images;
            return;
        }
    }
    const auto issued =
        memory_ha::shadow_read_credit ? memory_ha::ReadCreditClockMs() : 0;
    auto image = MakeMemoryImage(tenant, key, metadata, state);
    if (issued && !state.is_processing && !image.removed && image.captured_ms &&
        !image.pin_deadline_ms && !image.object.metadata.replicas.empty()) {
        // The follower extends relative to receipt of this image. Only its
        // shadow lease gets extra time. Steady-state primary eviction uses
        // the ordinary native lease. A read still waits for the FIFO receipt.
        const int64_t span = int64_t(default_kv_lease_ttl_) + 10000;
        image.read_deadline_ms = std::max<int64_t>(image.read_deadline_ms,
                                                   *image.captured_ms + span);
        SpinLocker lock(&metadata.lock);
        uint64_t ram_id = 0;
        for (const auto& replica : image.object.metadata.replicas) {
            if (!replica.is_memory_replica() ||
                replica.status != ReplicaStatus::COMPLETE)
                continue;
            if (ram_id) {
                ram_id = 0;
                break;
            }
            ram_id = replica.id;
        }
        // An SSD addition cannot alter this RAM generation. Its existing,
        // acknowledged lease remains usable while the new disk image is in
        // flight. Only that one RAM descriptor may use the older proof.
        if (ram_id && ram_id == metadata.shadow_ram_id &&
            memory_ha::AddingDiskReplica::active) {
            if (metadata.shadow_publication &&
                metadata.shadow_publication->ticket.load(
                    std::memory_order_acquire) <=
                    memory_ha::read_receipt_cursor.load(
                        std::memory_order_acquire)) {
                metadata.confirmed_ram_until_ms =
                    std::max(metadata.confirmed_ram_until_ms,
                             metadata.shadow_read_until_ms);
            }
        } else {
            metadata.confirmed_ram_until_ms = 0;
        }
        metadata.shadow_ram_id = ram_id;
        if (!memory_ha::capturing_read_publication)
            memory_ha::capturing_read_publication =
                std::make_shared<memory_ha::ReadPublication>();
        metadata.shadow_publication = memory_ha::capturing_read_publication;
        metadata.shadow_read_until_ms = issued + span;
    } else if (memory_ha::shadow_read_credit) {
        SpinLocker lock(&metadata.lock);
        metadata.shadow_read_until_ms = 0;
        metadata.shadow_publication.reset();
        metadata.confirmed_ram_until_ms = 0;
        metadata.shadow_ram_id = 0;
    }
    if (memory_ha::discard_ram_on_failover) {
        auto& replicas = image.object.metadata.replicas;
        std::erase_if(replicas, [](const auto& r) {
            return r.is_memory_replica() || r.status != ReplicaStatus::COMPLETE;
        });
        image.removed = replicas.empty() || state.is_processing;
        if (image.removed) replicas.clear();
        image.processing = false;
        image.operation_id = std::string{};
        image.offload.reset();
        image.pending_pin.reset();
        image.pending_tag.reset();
    }
    if (auto* batch=memory_ha::FinishBatch::current) batch->Record(std::move(image));
        else memory_mutation_gate_->Record(std::move(image));
}
uint64_t MasterService::MemoryReplicaIdFloor() const {return Replica::next_id_.load();}
memory_ha::CatalogImage MasterService::ExportMemoryCatalog() {
    memory_ha::CatalogImage catalog;
    catalog.next_replica_id = Replica::next_id_.load();
    {
        auto access = segment_manager_.getSegmentAccess();
        std::vector<std::pair<Segment, UUID>> segments;
        if (access.GetAllSegments(segments) != ErrorCode::OK)
            throw std::runtime_error("catalog export");
        for (const auto& [segment, owner] : segments)
            catalog.regions.push_back({segment, owner});
    }
    for (const auto& owner : local_ssd_manager_.GetClientIds()) {
        auto usage = local_ssd_manager_.GetUsage(owner);
        if (usage)
            catalog.disks.push_back({owner, usage->total_capacity_bytes});
    }
    std::sort(catalog.regions.begin(), catalog.regions.end(),
              [](const auto& a, const auto& b) {
                  return a.segment.id < b.segment.id;
              });
    std::sort(catalog.disks.begin(), catalog.disks.end(),
              [](const auto& a, const auto& b) { return a.owner < b.owner; });
    return catalog;
}
bool MasterService::AdvanceMirrorFloor(const memory_ha::CatalogImage& catalog) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        memory_mutation_gate_)
        return false;
    if (catalog.next_replica_id) {
        auto floor = *catalog.next_replica_id;
        if (!floor || floor == UINT64_MAX) return false;
        auto next = Replica::next_id_.load();
        while (next < floor &&
               !Replica::next_id_.compare_exchange_weak(next, floor)) {
        }
    }
    return true;
}
bool MasterService::ApplyMemoryCatalog(const memory_ha::CatalogImage& catalog) {
    if (!AdvanceMirrorFloor(catalog)) return false;
    auto old = ExportMemoryCatalog();
    // Never revive an owner that vanished from the authoritative catalog.
    for (const auto& disk : old.disks) {
        if (std::none_of(catalog.disks.begin(), catalog.disks.end(),
                         [&](const auto& d) { return d.owner == disk.owner; }))
            if (!UnmountLocalDiskSegment(disk.owner)) return false;
    }
    for (const auto& region : old.regions) {
        if (std::none_of(catalog.regions.begin(), catalog.regions.end(),
                         [&](const auto& r) {
                             return r.segment.id == region.segment.id;
                         }))
            if (!UnmountSegment(region.segment.id, region.owner)) return false;
    }
    for (const auto& region : catalog.regions)
        if (!InstallMemoryMirrorSegment(region.segment, region.owner))
            return false;
    for (const auto& disk : catalog.disks) {
        if (!HasMountedLocalDiskSegment(disk.owner) &&
            !MountLocalDiskSegment(disk.owner, true))
            return false;
        if (!ReportSsdCapacity(disk.owner, disk.capacity)) return false;
    }
    return true;
}
}  // namespace mooncake

namespace mooncake {
tl::expected<void, ErrorCode> MasterService::ValidateMemoryWrite(
    const UUID& writer, const std::string& key, const TenantId& tenant,
    uint64_t generation) {
    auto transaction = EnterMemoryTransaction();
    std::shared_lock lock(master_state_mutex_);
    MetadataAccessorRO object(this, tenant, key);
    if (!object.IsPublished())
        return tl::unexpected(ErrorCode::OBJECT_NOT_FOUND);
    if (object.Get().client_id != writer)
        return tl::unexpected(ErrorCode::ILLEGAL_CLIENT);
    if (!generation || object.Get().memory_ha_write_generation != generation)
        return tl::unexpected(ErrorCode::INVALID_WRITE);
    return {};
}
}  // namespace mooncake

namespace mooncake {
bool MasterService::ApplyMemoryReadLease(const memory_ha::ObjectImage& image) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_ || image.removed)
        return false;
    std::shared_lock lock(master_state_mutex_);
    MetadataAccessorRO object(this, TenantId(image.object.tenant_id),
                              image.object.key);
    if (!object.IsPublished() ||
        object.Get().memory_ha_write_generation != image.write_generation ||
        object.Get().client_id != image.object.metadata.client_id ||
        object.Get().TotalLength() != image.object.metadata.size)
        return false;
    SpinLocker lease_lock(&object.Get().lock);
    object.Get().lease_->ExtendTo(ReadLeaseTarget(image));
    return true;
}
}  // namespace mooncake

namespace mooncake {
tl::expected<void, ErrorCode> MasterService::ApplyMemoryCompletion(
    const memory_ha::ObjectImage& image) {
    if (GetRestoreLifecycleState() != RestoreLifecycleState::kRecovering ||
        enable_oplog_)
        return tl::unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    std::shared_lock lock(master_state_mutex_);
    const TenantId tenant(image.object.tenant_id);
    MetadataAccessorRW accessor(this, {tenant, image.object.key},
                                MetadataAccessorRW::AsIs{});
    auto fail = [&]() -> tl::expected<void, ErrorCode> {
        lifecycle_state_.store(RestoreLifecycleState::kFailed);
        return tl::unexpected(ErrorCode::INVALID_PARAMS);
    };
    if (!accessor.IsPublished()) return fail();
    auto& metadata = accessor.Get();
    // Check against live native state before mutating. In particular this
    // optimization must never turn a stale completion into a different write.
    auto prior = MakeMemoryImage(tenant, image.object.key, metadata,
                                 accessor.GetState());
    if (!memory_ha::IsMemoryCompletionUpdate(prior, image)) {
        LOG(ERROR) << "Completion fast path native mismatch key="
                   << image.object.key
                   << " prior_processing=" << prior.processing
                   << " next_processing=" << image.processing
                   << " prior_generation=" << prior.write_generation
                   << " next_generation=" << image.write_generation
                   << " prior_pin=" << bool(prior.pending_pin)
                   << " next_pin=" << bool(image.pending_pin)
                   << " prior_offload=" << bool(prior.offload)
                   << " next_offload=" << bool(image.offload)
                   << " prior_start=" << prior.put_started_ms
                   << " next_start=" << image.put_started_ms;
        return fail();
    }
    auto access = segment_manager_.getSegmentAccess();
    std::vector<std::pair<Segment, UUID>> segments;
    if (access.GetAllSegments(segments) != ErrorCode::OK) return fail();
    for (const auto& desc : image.object.metadata.replicas) {
        auto* replica = metadata.GetReplicaByID(desc.id);
        if (!replica || !replica->is_processing()) return fail();
        const auto& d = desc.get_memory_descriptor().buffer_descriptor;
        bool found = false;
        for (const auto& [segment, owner] : segments) {
            if (segment.te_endpoint != d.transport_endpoint_ ||
                d.buffer_address_ < segment.base ||
                d.buffer_address_ - segment.base >= segment.size)
                continue;
            auto allocator =
                std::dynamic_pointer_cast<memory_ha::MemoryRangeAllocator>(
                    access.GetAllocator(segment.id));
            if (!allocator ||
                !allocator->Protect(d.buffer_address_, desc.id, false))
                return fail();
            found = true;
            break;
        }
        if (!found) return fail();
        replica->mark_complete();
    }
    metadata.MutablePart(0).SetChecksum(image.object.metadata.object_checksum);
    metadata.ClearPendingSoftPinAction();
    accessor.GetState().is_processing = false;
    SyncCacheTotalAccounting(metadata);
    return {};
}
}  // namespace mooncake
