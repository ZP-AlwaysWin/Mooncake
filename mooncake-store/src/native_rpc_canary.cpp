// Isolated, quiescent handoff experiment. NOT an HA implementation.
// No elections, consensus, online mutation capture or crash safety is claimed.
#include "rpc_service.h"
#include "metadata_store.h"
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <iostream>
#include <set>
#include <thread>

using namespace mooncake;
using async_simple::coro::syncAwait;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)

struct CanaryRegion {
    Segment segment;
    UUID owner;
};
struct CanaryExport {
    std::vector<CanaryRegion> regions;
    std::vector<StandbyObjectEntry> objects;
};
class CanaryControl {
   public:
    explicit CanaryControl(WrappedMasterService& service) : service_(service) {}
    CanaryExport ExportQuiescentCanary() {
        CanaryExport result;
        auto segments = service_.GetSegmentsDetailForAdmin();
        VERIFY(segments);
        for (const auto& d : *segments) {
            Segment s;
            s.id = d.segment_id;
            s.name = d.segment_name;
            s.base = d.base_address;
            s.size = d.size_bytes;
            s.te_endpoint = d.te_endpoint;
            s.protocol = d.protocol;
            result.regions.push_back({s, d.client_id});
        }
        auto keys = service_.GetAllKeysForAdmin();
        VERIFY(keys &&
               keys->size() <= 256);  // prevent use on populated clusters
        for (const auto& key : *keys) {
            VERIFY(key.starts_with("memory-ha-canary/"));
            auto replicas = service_.GetReplicaListForAdmin(key, "default");
            VERIFY(replicas);
            StandbyObjectEntry entry;
            entry.key = key;
            // Preserve only the requested tier, so a successful SSD get cannot
            // be a RAM hit. Source must have finished offloading first.
            const bool disk = key.find("/ssd/") != std::string::npos;
            for (const auto& replica : replicas->replicas) {
                if (replica.status != ReplicaStatus::COMPLETE) continue;
                if (disk && replica.is_local_disk_replica()) {
                    entry.metadata.size =
                        replica.get_local_disk_descriptor().object_size;
                    entry.metadata.client_id =
                        replica.get_local_disk_descriptor().client_id;
                    entry.metadata.replicas.push_back(replica);
                } else if (!disk && replica.is_memory_replica()) {
                    entry.metadata.size =
                        replica.get_memory_descriptor().buffer_descriptor.size_;
                    entry.metadata.replicas.push_back(replica);
                }
            }
            VERIFY(!entry.metadata.replicas.empty());
            result.objects.push_back(std::move(entry));
        }
        return result;
    }

   private:
    WrappedMasterService& service_;
};

int main(int argc, char** argv) {
    VERIFY(argc >= 4 && std::string(argv[1]) == "--isolated-canary");
    const std::string mode = argv[2];
    const uint16_t port = std::stoi(argv[3]);
    VERIFY(port >= 45000 && port <= 45999);
    WrappedMasterServiceConfig config;
    config.default_kv_lease_ttl = 1000;
    config.enable_metric_reporting = false;
    config.enable_oplog = false;
    config.enable_offload = true;
    config.offload_cap_ratio = 1.0;
    config.client_active_ttl_sec =
        600;  // source store stays connected to source
    config.cluster_id = "isolated-memory-ha-rpc-canary";
    WrappedMasterService service(config);
    auto& native = service.MemoryHaService();
    CanaryControl control(service);
    if (mode == "shadow") {
        VERIFY(argc == 5);
        VERIFY(native.BeginMemoryReplica());
        coro_rpc::coro_rpc_client client;
        VERIFY(!syncAwait(client.connect("127.0.0.1", argv[4])));
        auto exported =
            syncAwait(client.call<&CanaryControl::ExportQuiescentCanary>());
        VERIFY(exported && !exported->objects.empty());
        for (const auto& region : exported->regions)
            VERIFY(native.InstallMemoryMirrorSegment(region.segment,
                                                     region.owner));
        std::set<UUID> owners;
        for (const auto& object : exported->objects)
            for (const auto& r : object.metadata.replicas)
                if (r.is_local_disk_replica())
                    owners.insert(r.get_local_disk_descriptor().client_id);
        for (const auto& owner : owners) {
            VERIFY(native.MountLocalDiskSegment(owner, true));
            VERIFY(native.ReportSsdCapacity(owner, 1024ull * 1024 * 1024));
        }
        for (const auto& object : exported->objects)
            VERIFY(native.ApplyMemoryMirrorObject(object));
        VERIFY(native.ActivateMemoryReplica(1));
        std::cout << "IMPORTED_QUIESCENT_OBJECTS=" << exported->objects.size()
                  << std::endl;
    } else {
        VERIFY(mode == "source");
        service.MarkReadyForServing();
        service.ActivateServing();
    }
    coro_rpc::coro_rpc_server server(4, port, "127.0.0.1",
                                     std::chrono::seconds(0), true);
    RegisterRpcService(server, service);
    server.register_handler<&CanaryControl::ExportQuiescentCanary>(&control);
    auto started = server.async_start();
    VERIFY(!started.hasResult());
    std::cout << "CANARY_READY port=" << port << std::endl;
    while (true) std::this_thread::sleep_for(std::chrono::seconds(1));
}
