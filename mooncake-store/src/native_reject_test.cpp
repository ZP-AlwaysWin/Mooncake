#include "master_service.h"
#include "metadata_store.h"
#include <iostream>
using namespace mooncake;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
int main() {
    for (int test = 0; test < 4; ++test) {
        auto cfg = MasterServiceConfig::builder()
                       .set_memory_allocator(BufferAllocatorType::OFFSET)
                       .build();
        cfg.enable_oplog = false;
        MasterService service(cfg);
        VERIFY(service.BeginMemoryReplica());
        StandbyObjectEntry entry;
        entry.key = "rejected-object";
        entry.metadata.size = 1024;
        Replica::Descriptor desc;
        desc.id = 1;
        desc.status = ReplicaStatus::COMPLETE;
        LocalDiskDescriptor disk;
        disk.client_id = {1, 2};
        disk.object_size = 1024;
        disk.transport_endpoint = "192.0.2.1:1";
        desc.descriptor_variant = disk;
        if (test == 0) entry.metadata.size = 0;
        if (test == 1) desc.id = 0;
        if (test == 2) disk.object_size = 2048;
        desc.descriptor_variant = disk;
        if (test != 3) entry.metadata.replicas.push_back(desc);
        VERIFY(!service.ApplyMemoryMirrorObject(entry));
        VERIFY(!service.ActivateMemoryReplica(2));
        VERIFY(service.GetRestoreLifecycleState() ==
               MasterService::RestoreLifecycleState::kFailed);
    }
    std::cout << "PASS zero-length / zero-replica-id / size-mismatch / "
                 "empty-replicas prevent activation\n";
}
