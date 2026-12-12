#include "memory_ha_config.h"
#include <iostream>
using namespace mooncake::memory_ha;
RuntimeConfig Parse(std::vector<std::string> args) {
    std::vector<char*> pointers;
    for (auto& arg : args) pointers.push_back(arg.data());
    return RuntimeConfig::Parse(pointers.size(), pointers.data());
}
int main() {
    std::vector<std::string> valid{"master",
                                   "--enable_memory_ha=true",
                                   "--memory_ha_member_id=1",
                                   "--cluster_id=custom-cluster",
                                   "--etcd_endpoints=etcd://127.0.0.1:2379",
                                   "--memory_ha_peers=host1,host2,host3",
                                   "--metrics_port=42213"};
    auto config = Parse(valid);
    if (config.member != 1 || config.lease_seconds != 5 ||
        config.cluster != "custom-cluster")
        return 1;
    for (const auto& bad :
         {"--unknown=1", "--enable_oplog=true", "--enable_oplog_snapshot=true",
          "--replication_port_base=42151", "--ha_leader_lease_ttl_sec=0",
          "--offload_cap_ratio=nan", "--eviction_ratio=0",
          "--offloading_queue_limit=0",
          "--eviction_high_watermark_ratio=1.1"}) {
        auto args = valid;
        args.push_back(bad);
        bool rejected = false;
        try {
            Parse(args);
        } catch (const std::invalid_argument&) {
            rejected = true;
        }
        if (!rejected) return 2;
    }
    auto tuned = valid;
    tuned.insert(
        tuned.end(),
        {"--offload_cap_ratio=0.025", "--offloading_queue_limit=1000000",
         "--eviction_high_watermark_ratio=0.8", "--memory_ha_apply_workers=1"});
    auto settings = Parse(tuned);
    if (settings.offload_cap_ratio != 0.025 ||
        settings.offloading_queue_limit != 1000000 ||
        settings.eviction_high_watermark_ratio != 0.8 ||
        settings.apply_workers != 1)
        return 4;
    auto bad = valid;
    bad[5] = "--memory_ha_peers=host1,host2";
    try {
        Parse(bad);
        return 3;
    } catch (const std::invalid_argument&) {
    }
    std::cout << "PASS runtime configuration, fixed membership, bounds, "
                 "conflicting ports, unknown flags, durable-mode rejection\n";
}
