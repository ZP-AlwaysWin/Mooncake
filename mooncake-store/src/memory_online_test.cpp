#include "memory_native_applier.h"
#include "master_service.h"
#include "memory_bootstrap.h"
#include "volatile_etcd_authority.h"
#include "ha/leadership/leader_coordinator_factory.h"
#include "random.h"
#include <iostream>
#include <cstring>
using namespace mooncake;
using namespace mooncake::memory_ha;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
struct LegacyObjectImage {
    StandbyObjectEntry object;
    uint64_t write_generation{};
    bool removed{}, processing{};
    int64_t put_started_ms{}, read_deadline_ms{};
    std::optional<int64_t> pin_deadline_ms;
    std::optional<PendingTagImage> pending_tag;
    std::optional<PendingPinImage> pending_pin;
    std::optional<OffloadImage> offload;
};
struct LegacyCatalogImage {
    std::vector<RegionImage> regions;
    std::vector<DiskImage> disks;
};
int main(int argc, char** argv) {
    setenv("MC_MEMORY_HA_READ_LEASE_RESERVE_MS", "1000", 1);
    {
        LegacyObjectImage old;
        old.object.key = "legacy";
        old.object.metadata.hard_pinned = true;
        old.object.metadata.session_id = "nonempty-session";
        old.object.metadata.object_checksum = 123456789ULL;
        old.object.metadata.residency_affinity_id = "affinity";
        old.read_deadline_ms = 1796359000000LL;
        auto modern =
            struct_pack::deserialize<ObjectImage>(struct_pack::serialize(old));
        VERIFY(modern && !modern->captured_ms && !modern->operation_id);
        VERIFY(modern->object.metadata.session_id &&
               *modern->object.metadata.session_id == "nonempty-session");
        modern->captured_ms = 1796358999000LL;
        modern->operation_id = "operation";
        auto reverse = struct_pack::deserialize<LegacyObjectImage>(
            struct_pack::serialize(*modern));
        VERIFY(reverse && reverse->object.metadata.object_checksum &&
               *reverse->object.metadata.object_checksum == 123456789ULL);
        auto restored = struct_pack::deserialize<ObjectImage>(
            struct_pack::serialize(*modern));
        VERIFY(restored && restored->operation_id &&
               *restored->operation_id == "operation");
    }
    {
        CatalogImage modern;
        modern.next_replica_id = 1000000000000ULL;
        Segment nested;
        nested.id = {1, 2};
        nested.locality = SegmentLocality{0, {"mlx5_0"}};
        modern.regions.push_back({nested, {3, 4}});
        auto legacy = struct_pack::deserialize<LegacyCatalogImage>(
            struct_pack::serialize(modern));
        VERIFY(legacy);
        auto recovered = struct_pack::deserialize<CatalogImage>(
            struct_pack::serialize(*legacy));
        VERIFY(recovered && !recovered->next_replica_id);
        auto roundtrip = struct_pack::deserialize<CatalogImage>(
            struct_pack::serialize(modern));
        VERIFY(roundtrip && roundtrip->next_replica_id &&
               *roundtrip->next_replica_id == 1000000000000ULL);
    }
    VERIFY(argc == 2);
    ha::HABackendSpec spec;
    spec.type = ha::HABackendType::ETCD;
    spec.connstring = argv[1];
    spec.cluster_namespace =
        "memory-ha-online-test-" + UuidToString(generate_uuid());
    spec.leader_lease_ttl_sec = 5;
    auto election = ha::CreateLeaderCoordinator(spec);
    VERIFY(election);
    EtcdCommitAuthority authority(spec);
    VERIFY(authority.InitializeEmptyGeneration("test") == CommitResult::Ok);
    auto lease = (*election)->TryAcquireLeadership("127.0.0.1:45195");
    VERIFY(lease && lease->session);
    auto term = lease->session->view.view_version;
    VERIFY((*election)->RenewLeadership(*lease->session).value());
    MasterServiceConfig config;
    config.default_kv_lease_ttl = 1000;
    config.enable_oplog = false;
    config.enable_ha = false;
    config.offload_config.enable_offload = true;
    config.client_active_ttl_sec = 600;
    MasterService a(config), b(config), c(config);
    VERIFY(a.BeginMemoryReplica() && b.BeginMemoryReplica() &&
           c.BeginMemoryReplica());
    // Exhaustion of unissued bytes is definitive for this term. Malformed
    // requests and uncertain etcd results must not poison the local bound.
    std::optional<uint64_t> unissued;
    auto grant = authority.Grant("bounded-test", 1600, 100, term, true, &unissued);
    VERIFY(grant && grant->first == 0 && grant->second == 1500);
    VERIFY(unissued && *unissued == 0);
    VERIFY(!authority.Grant("bounded-test", 1600, 8, term, true, &unissued));
    VERIFY(unissued && *unissued == 0);
    VERIFY(!authority.Grant("bounded-test", 1600, 0, term, true, &unissued));
    VERIFY(!unissued);
    size_t optimized_completions = 0;
    CommittedImageIndex b_index, c_index;
    NativeImageApplier b_applier(b, 4), c_applier(c, 1);
    auto apply = [&](MasterService& target, const CommitFrame& f) {
        auto tx = struct_pack::deserialize<TransactionImage>(f.payload);
        if (!tx) return false;
        for (const auto& image : tx->objects) {
            auto previous = target.ExportMemoryMirrorObject(
                image.object.key, TenantId(image.object.tenant_id));
            const bool fast = &target == &b && previous &&
                              IsMemoryCompletionUpdate(*previous, image);
            if (fast) {
                auto stale = image;
                ++stale.write_generation;
                VERIFY(!IsMemoryCompletionUpdate(*previous, stale));
                auto resized = image;
                ++resized.object.metadata.size;
                VERIFY(!IsMemoryCompletionUpdate(*previous, resized));
                auto pin_change = *previous;
                pin_change.pending_pin =
                    PendingPinImage{SoftPinAction::ENABLE, 1000, {}};
                VERIFY(!IsMemoryCompletionUpdate(pin_change, image));
                ++optimized_completions;
            }
        }
        auto& local_index = &target == &b ? b_index : c_index;
        auto& applier = &target == &b ? b_applier : c_applier;
        return applier.Apply(*tx, local_index) && local_index.Apply(*tx);
    };
    CommittedImageIndex index;
    VolatileReplica ra(
        authority,
        [&](const CommitFrame& f) {
            auto tx = struct_pack::deserialize<TransactionImage>(f.payload);
            return tx && index.Apply(*tx);
        },
        FrameDigest);
    VolatileReplica rb(
        authority, [&](const CommitFrame& f) { return apply(b, f); },
        FrameDigest);
    VolatileReplica rc(
        authority, [&](const CommitFrame& f) { return apply(c, f); },
        FrameDigest);
    auto base = *authority.ReadCommitted();
    for (auto* r : {&ra, &rb, &rc})
        VERIFY(r->InstallBaseline(base) == CommitResult::Ok);
    VolatileCommitCoordinator writer(authority, ra, "a", {"a", "b", "c"});
    std::vector<ReplicaPeer> peers{
        {"b", [&](const auto& f) { return rb.Prepare(f); },
         [&] { return rb.ApplyCommitted(); }},
        {"c", [&](const auto& f) { return rc.Prepare(f); },
         [&] { return rc.ApplyCommitted(); }}};
    std::string last_catalog;
    auto gate = std::make_shared<MutationGate>(
        [&](const auto& images) {
            auto catalog = a.ExportMemoryCatalog();
            auto bytes = struct_pack::serialize<std::string>(catalog);
            if (images.empty() && bytes == last_catalog) return true;
            CommitFrame f;
            f.previous = ra.Cursor();
            f.next = {f.previous.generation, f.previous.sequence + 1,
                      static_cast<uint64_t>(term), ""};
            f.payload = struct_pack::serialize<std::string>(
                TransactionImage{catalog, images});
            f.next.digest = FrameDigest(f);
            auto result = writer.Commit(f, peers);
            if (result != CommitResult::Ok) {
                std::cerr << "commit failed " << int(result) << std::endl;
                return false;
            }
            last_catalog = bytes;
            return true;
        },
        [&] { return authority.CheckLeader(term) == FenceResult::Valid; },
        [](const auto& why) {
            std::cerr << why << std::endl;
            std::_Exit(70);
        });
    a.ConfigureMemoryReplication(gate);
    VERIFY(a.ActivateMemoryReplica(term));
    void* memory = nullptr;
    VERIFY(posix_memalign(&memory, 4096, 16 * 1024 * 1024) == 0);
    Segment region;
    region.id = generate_uuid();
    region.name = "native-online";
    region.base = reinterpret_cast<uintptr_t>(memory);
    region.size = 16 * 1024 * 1024;
    region.te_endpoint = "127.0.0.1:45299";
    region.protocol = "tcp";
    auto owner = generate_uuid();
    auto client = generate_uuid();
    VERIFY(a.MountSegment(region, owner));
    ReplicateConfig replication;
    replication.replica_num = 1;
    for (int i = 0; i < 32; ++i) {
        std::string key = "online/" + std::to_string(i);
        auto started =
            a.PutStart(client, key, TenantId("default"), 65536, replication);
        VERIFY(started);
        auto remote = b.ExportMemoryMirrorObject(key, TenantId("default"));
        VERIFY(remote && remote->processing);
        auto d = started->front().get_memory_descriptor().buffer_descriptor;
        std::memset(reinterpret_cast<void*>(d.buffer_address_), i, 65536);
        VERIFY(a.PutEnd(client, key, TenantId("default"), ReplicaType::MEMORY));
        auto read = a.GetReplicaList(key, TenantId("default"));
        VERIFY(read);
    }
    {
        auto batch = a.EnterMemoryTransaction();
        for (int i = 0; i < 64; ++i) {
            const auto key = "parallel/" + std::to_string(i);
            VERIFY(a.PutStart(client, key, TenantId("default"), 4096,
                              replication));
        }
    }
    {
        auto batch = a.EnterMemoryTransaction();
        for (int i = 0; i < 64; ++i)
            VERIFY(a.PutEnd(client, "parallel/" + std::to_string(i),
                            TenantId("default"), ReplicaType::MEMORY));
    }
    VERIFY(b_index.objects.Digest() ==
           c_index.objects.Digest());
    // Duplicate-key transitions must preserve their order, including a return
    // to the state already present in the committed index.
    {
        auto original =
            b.ExportMemoryMirrorObject("online/0", TenantId("default"));
        VERIFY(original);
        auto pinned = *original;
        pinned.object.metadata.hard_pinned = true;
        TransactionImage changes{a.ExportMemoryCatalog(), {pinned, *original}};
        VERIFY(b_applier.Apply(changes, b_index));
        auto restored =
            b.ExportMemoryMirrorObject("online/0", TenantId("default"));
        VERIFY(restored &&
               !restored->object.metadata.hard_pinned.value_or(false));
    }
    // ExistKey builds a temporary ObjectIdentity. Its long heap-backed key
    // must remain alive until the read guard captures the renewed lease.
    // The former reference fields produced a freed-string prefix in both
    // followers and made a legitimate SGLang warmup poison the quorum.
    for (int i = 0; i < 8; ++i) {
        const std::string key = "sglang_mooncake_store_warmup_key_regression_" +
                                std::string(64, 'x') + std::to_string(i);
        VERIFY(a.PutStart(client, key, TenantId("default"), 4096, replication));
        VERIFY(a.PutEnd(client, key, TenantId("default"), ReplicaType::MEMORY));
        auto exists = a.ExistKey(key, TenantId("default"));
        VERIFY(exists && *exists);
        auto mirrored = b.ExportMemoryMirrorObject(key, TenantId("default"));
        VERIFY(mirrored && !mirrored->removed && mirrored->object.key == key);
        VERIFY(b_index.objects.Digest() ==
               c_index.objects.Digest());
    }
    std::cout
        << "PASS temporary ObjectIdentity lifetime in ExistKey lease capture\n";
    // Repeated hot reads reuse only an already committed covering lease.
    VERIFY(a.GetReplicaList("online/0", TenantId("default")));
    auto read_cursor = ra.Cursor();
    VERIFY(a.GetReplicaList("online/0", TenantId("default")));
    VERIFY(ra.Cursor() == read_cursor);
    auto lease_image =
        b.ExportMemoryMirrorObject("online/0", TenantId("default"));
    VERIFY(lease_image && lease_image->captured_ms);
    lease_image->read_deadline_ms = *lease_image->captured_ms + 1000;
    *lease_image->captured_ms += 3600000;
    lease_image->read_deadline_ms += 3600000;
    VERIFY(b.ApplyMemoryReadLease(*lease_image));
    auto shifted = b.ExportMemoryMirrorObject("online/0", TenantId("default"));
    VERIFY(shifted);
    auto now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::system_clock::now().time_since_epoch())
                      .count();
    VERIFY(shifted->read_deadline_ms >= now_ms + 900 &&
           shifted->read_deadline_ms < now_ms + 5000);
    std::cout << "PASS compatible catalog floor, covering read-lease reuse, "
                 "receiver-relative clock-safe lease"
              << std::endl;
    // An abandoned transfer must remain unavailable even after full bootstrap.
    auto abandoned = a.PutStart(client, "abandoned", TenantId("default"), 65536,
                                replication);
    VERIFY(abandoned);
    auto abandoned_address = abandoned->front()
                                 .get_memory_descriptor()
                                 .buffer_descriptor.buffer_address_;
    VERIFY(a.PutRevoke(client, "abandoned", TenantId("default"),
                       ReplicaType::MEMORY));
    VERIFY(PersistentIndex::Count(index.quarantine) == 1);
    BaselineSource source(ra, index);
    auto header = source.Begin("receiver-2", "boot-1");
    VERIFY(header.ok && header.quarantines == 1);
    auto lost_begin_ack = source.Begin("receiver-2", "boot-1");
    VERIFY(lost_begin_ack.ok && lost_begin_ack.session == header.session &&
           lost_begin_ack.cursor == header.cursor);
    VERIFY(!source.Begin("receiver-1", "other-boot").ok);
    auto abandoned_session = header.session;
    header = source.Begin("receiver-2", "boot-2");
    VERIFY(header.ok && header.session != abandoned_session);
    VERIFY(!source.Read(abandoned_session, 0).ok);
    std::cout << "PASS lost bootstrap Begin ACK is idempotent; receiver "
                 "reincarnation fences abandoned stream"
              << std::endl;
    MasterService cold(config);
    VERIFY(cold.BeginMemoryReplica());
    VERIFY(cold.ApplyMemoryCatalog(header.catalog));
    // Mutate live state AFTER capturing the root. The retained stream must
    // still have its original hash; use the committed tail to catch up
    // afterwards.
    auto during = a.PutStart(client, "during-copy", TenantId("default"), 65536,
                             replication);
    VERIFY(during);
    VERIFY(a.PutEnd(client, "during-copy", TenantId("default"),
                    ReplicaType::MEMORY));
    FlatImageIndex object_stream;
    PersistentIndex::SortedBuilder quarantine_stream;
    uint64_t offset = 0;
    while (true) {
        auto chunk = source.Read(header.session, offset);
        VERIFY(chunk.ok && chunk.digest == ChunkDigest(chunk));
        auto retry = source.Read(header.session, offset);
        VERIFY(retry.digest == chunk.digest);
        for (const auto& bytes : chunk.objects) {
            auto image = struct_pack::deserialize<ObjectImage>(bytes);
            VERIFY(image && cold.ApplyMemoryMirrorImage(*image));
            const auto key = CommittedImageIndex::ObjectKey(*image);
            VERIFY(!object_stream.Find(key));
            object_stream.Set(key, PersistentIndex::MakeValue(key, bytes));
        }
        for (const auto& bytes : chunk.quarantines) {
            auto q = struct_pack::deserialize<QuarantineImage>(bytes);
            VERIFY(q && cold.InstallMemoryQuarantine(*q));
            quarantine_stream.Append(CommittedImageIndex::QuarantineKey(*q),
                                     bytes);
        }
        offset += chunk.objects.size() + chunk.quarantines.size();
        if (chunk.done) break;
    }
    auto retired = quarantine_stream.Finish();
    VERIFY(IndexHex(object_stream.Digest()) == header.object_hash);
    VERIFY(IndexHex(PersistentIndex::Digest(retired)) ==
           header.quarantine_hash);
    VolatileReplica rd(
        authority, [&](const CommitFrame& f) { return apply(cold, f); },
        FrameDigest);
    VERIFY(rd.InstallVerifiedBaseline(header.cursor) == CommitResult::Ok);
    VERIFY(!rd.Eligible());
    VERIFY(rd.CatchUpCommitted(ra.HistoryAfter(header.cursor)) ==
           CommitResult::Ok);
    VERIFY(rd.Eligible());
    VERIFY(source.End(header.session));
    auto high_catalog = cold.ExportMemoryCatalog();
    high_catalog.next_replica_id = 1000000000000ULL;
    VERIFY(cold.ApplyMemoryCatalog(high_catalog));
    VERIFY(cold.ActivateMemoryReplica(term));
    auto cold_new = cold.PutStart(client, "cold-new", TenantId("default"),
                                  65536, replication);
    VERIFY(cold_new);
    VERIFY(cold_new->front().id >= 1000000000000ULL);
    VERIFY(cold_new->front()
               .get_memory_descriptor()
               .buffer_descriptor.buffer_address_ != abandoned_address);
    std::cout << "PASS full bootstrap + concurrent mutation tail + idempotent "
                 "chunks + abandoned address quarantine"
              << std::endl;
    const auto operation = UuidToString(generate_uuid());
    auto pending = a.PutStart(client, "pending", TenantId("default"), 65536,
                              replication, operation);
    VERIFY(pending);
    auto retry = a.PutStart(client, "pending", TenantId("default"), 65536,
                            replication, operation);
    VERIFY(retry && retry->front().id == pending->front().id);
    auto conflict = a.PutStart(client, "pending", TenantId("default"), 65536,
                               replication, "different-operation");
    VERIFY(!conflict);
    auto pending_address = pending->front()
                               .get_memory_descriptor()
                               .buffer_descriptor.buffer_address_;
    auto mirrored_pending =
        b.ExportMemoryMirrorObject("pending", TenantId("default"));
    VERIFY(mirrored_pending && mirrored_pending->operation_id &&
           *mirrored_pending->operation_id == operation);
    VERIFY(rb.Eligible() && rc.Eligible());
    // Controlled handoff after detaching native source calls. Actual automatic
    // election and network transport are separate integration tests.
    VERIFY((*election)->ReleaseLeadership(*lease->session) == ErrorCode::OK);
    auto elected = (*election)->TryAcquireLeadership("127.0.0.1:45196");
    VERIFY(elected && elected->session);
    VERIFY(b.ActivateMemoryReplica(elected->session->view.view_version));
    auto recovered_start = b.PutStart(client, "pending", TenantId("default"),
                                      65536, replication, operation);
    VERIFY(recovered_start &&
           recovered_start->front().id == pending->front().id);
    VERIFY(recovered_start->front()
               .get_memory_descriptor()
               .buffer_descriptor.buffer_address_ == pending_address);
    std::cout << "PASS lost Start ACK: same operation restores exact "
                 "reservation after election; other writer rejected"
              << std::endl;
    auto next =
        b.PutStart(client, "next", TenantId("default"), 65536, replication);
    VERIFY(next);
    VERIFY(next->front()
               .get_memory_descriptor()
               .buffer_descriptor.buffer_address_ != pending_address);
    const auto old_generation = pending->front().id;
    VERIFY(b.ValidateMemoryWrite(client, "pending", TenantId("default"),
                                 old_generation));
    VERIFY(!b.ValidateMemoryWrite(client, "pending", TenantId("default"),
                                  old_generation + 1000000));
    VERIFY(
        b.PutEnd(client, "pending", TenantId("default"), ReplicaType::MEMORY));
    VERIFY(b.Remove("pending", TenantId("default"), true));
    auto replacement =
        b.PutStart(client, "pending", TenantId("default"), 65536, replication);
    VERIFY(replacement);
    VERIFY(replacement->front().id != old_generation);
    VERIFY(!b.ValidateMemoryWrite(client, "pending", TenantId("default"),
                                  old_generation));
    VERIFY(b.ValidateMemoryWrite(client, "pending", TenantId("default"),
                                 replacement->front().id));

    for (int i = 0; i < 32; ++i) {
        auto r = b.GetReplicaList("online/" + std::to_string(i),
                                  TenantId("default"));
        VERIFY(r);
        const auto* data = reinterpret_cast<const unsigned char*>(
            r->replicas.front()
                .get_memory_descriptor()
                .buffer_descriptor.buffer_address_);
        for (int n = 0; n < 65536; ++n) VERIFY(data[n] == i);
    }
    VERIFY(optimized_completions > 0);
    VERIFY(b_applier.CompletionCount() > 0);
    VERIFY(c_applier.CompletionCount() > 0);
    std::cout << "PASS optimized native completions=" << optimized_completions
              << "\n";
    std::cout << "PASS native capture + quorum acknowledgement + in-flight "
                 "reservation + RAM bytes; commits="
              << rb.Cursor().sequence << std::endl;
    // Source has active worker threads: exit after explicit lease cleanup
    // rather than permitting an intentionally fenced source to run maintenance.
    VERIFY((*election)->ReleaseLeadership(*elected->session) == ErrorCode::OK);
    auto backend = CreateHaKvBackend(spec);
    VERIFY(backend);
    const auto key = "/memory_ha/" + spec.cluster_namespace + "/commit_cursor";
    VERIFY((*backend)->DeleteRange(key, key + std::string(1, '\0')) ==
           ErrorCode::OK);
    std::_Exit(0);
}
