#include "master_service.h"
#include "metadata_store.h"
#include <chrono>
#include <iostream>
#include <sys/resource.h>
using namespace mooncake;
using Clock = std::chrono::steady_clock;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
int main(int argc, char** argv) {
    uint64_t n = argc > 1 ? std::stoull(argv[1]) : 100000;
    auto cfg = MasterServiceConfig::builder()
                   .set_memory_allocator(BufferAllocatorType::OFFSET)
                   .build();
    cfg.enable_oplog = false;
    cfg.offload_config.enable_offload = true;
    cfg.cluster_id = "isolated-memory-ha-shadow-test";
    MasterService service(cfg);
    VERIFY(service.BeginMemoryReplica());
    const UUID owner{123, 456};
    const uintptr_t base = 0x10000000000ull;
    const uint64_t object_size = 256 * 1024;
    Segment ram;
    ram.id = {111, 222};
    ram.name = "192.0.2.1:43001";
    ram.te_endpoint = ram.name;
    ram.base = base;
    ram.size = (((n + 9) / 10) * 3 / 2 + 1024) * object_size;
    ram.protocol = "tcp";
    VERIFY(service.InstallMemoryMirrorSegment(ram, owner));
    VERIFY(service.MountLocalDiskSegment(owner, true));
    VERIFY(service.ReportSsdCapacity(owner, n * object_size));
    auto begin = Clock::now();
    uint64_t ram_count = 0;
    for (uint64_t i = 0; i < n; ++i) {
        StandbyObjectEntry e;
        e.key = "memory-ha/native/" + std::to_string(i);
        e.metadata.client_id = owner;
        e.metadata.size = object_size;
        Replica::Descriptor d;
        d.id = i + 1;
        d.status = ReplicaStatus::COMPLETE;
        if (i % 10 == 0) {
            AllocatedBuffer::Descriptor b;
            b.buffer_address_ = base + ram_count++ * object_size;
            b.size_ = object_size;
            b.transport_endpoint_ = ram.name;
            b.protocol_ = "tcp";
            d.descriptor_variant = MemoryDescriptor{b, std::nullopt};
        } else {
            LocalDiskDescriptor disk;
            disk.client_id = owner;
            disk.object_size = object_size;
            disk.transport_endpoint = "192.0.2.1:43002";
            d.descriptor_variant = disk;
        }
        e.metadata.replicas.push_back(std::move(d));
        VERIFY(service.ApplyMemoryMirrorObject(e));
    }
    auto applied = Clock::now();
    VERIFY(service.ActivateMemoryReplica(100));
    auto activated = Clock::now();
    auto ram_read =
        service.GetReplicaList("memory-ha/native/0", TenantId::Default());
    auto ssd_read =
        service.GetReplicaList("memory-ha/native/1", TenantId::Default());
    auto hb = service.OffloadObjectHeartbeat(owner, true);
    ReplicateConfig replication;
    auto write_begin = Clock::now();
    auto put = service.PutStart(owner, "memory-ha/new-after-activation",
                                TenantId::Default(), object_size, replication);
    VERIFY(put && !put->empty());
    VERIFY(put->front()
               .get_memory_descriptor()
               .buffer_descriptor.buffer_address_ >=
           base + ram_count * object_size);
    VERIFY(service.PutEnd(owner, "memory-ha/new-after-activation",
                          TenantId::Default(), ReplicaType::MEMORY));
    VERIFY(service.GetReplicaList("memory-ha/new-after-activation",
                                  TenantId::Default()));
    auto write_end = Clock::now();
    rusage ru{};
    getrusage(RUSAGE_SELF, &ru);
    VERIFY(ram_read && ssd_read && hb);
    std::cout << "{\"kind\":\"native_warm_index_experiment_only\",\"records\":"
              << n << ",\"ram_records\":" << ram_count << ",\"apply_s\":"
              << std::chrono::duration<double>(applied - begin).count()
              << ",\"activate_s\":"
              << std::chrono::duration<double>(activated - applied).count()
              << ",\"new_write_metadata_s\":"
              << std::chrono::duration<double>(write_end - write_begin).count()
              << ",\"maxrss_kib\":" << ru.ru_maxrss
              << ",\"ram_descriptor_ok\":true,\"ssd_descriptor_ok\":true,\"ssd_"
                 "heartbeat_ok\":true"
              << ",\"network_replication_tested\":false,\"actual_kv_io_"
                 "tested\":false}"
              << std::endl;
}
