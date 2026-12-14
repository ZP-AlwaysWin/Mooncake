#pragma once
#include <charconv>
#include <cmath>
#include <cstdlib>
#include <map>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace mooncake::memory_ha {
struct RuntimeConfig {
    static constexpr int kMaxProofMs = 80;
    int proof_ms = 20;
    int member = -1, rpc_base = 42151, replication_base = 42651,
        metrics_port = 0;
    int lease_seconds = 5, kv_lease_ms = 1000, client_ttl_seconds = 600;
    int peer_timeout_ms = 500, ack_timeout_ms = 2000, apply_workers = 4;
    int quorum_grace_ms = 30000;
    int rpc_threads = 16;
    int bootstrap_timeout_seconds = 300, bootstrap_tail_mib = 256;
    int offloading_queue_limit = 50000;
    double offload_cap_ratio = 1.0, eviction_high_watermark_ratio = 0.9,
           eviction_ratio = 0.05;
    std::string cluster, etcd, bind = "0.0.0.0";
    std::vector<std::string> hosts;
    static int Number(const std::string& value, int minimum, int maximum) {
        int n = 0;
        auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), n);
        if (error != std::errc{} || end != value.data() + value.size() ||
            n < minimum || n > maximum)
            throw std::invalid_argument("invalid numeric option: " + value);
        return n;
    }
    static double Ratio(const std::string& value, double minimum,
                        double maximum) {
        double n = 0;
        auto [end, error] =
            std::from_chars(value.data(), value.data() + value.size(), n);
        if (error != std::errc{} || end != value.data() + value.size() ||
            !std::isfinite(n) || n < minimum || n > maximum)
            throw std::invalid_argument("invalid ratio option: " + value);
        return n;
    }
    static std::vector<std::string> Hosts(const std::string& value) {
        std::vector<std::string> hosts;
        std::stringstream input(value);
        std::string host;
        while (std::getline(input, host, ',')) {
            if (host.empty() ||
                host.find_first_of(":/ \t") != std::string::npos)
                throw std::invalid_argument(
                    "peers must be three IPv4 addresses or hostnames, without "
                    "ports");
            hosts.push_back(host);
        }
        if (hosts.size() != 3 || value.back() == ',')
            throw std::invalid_argument(
                "exactly three voting members required");
        return hosts;
    }
    // Order is material: peer indices identify voters in quorum certificates.
    std::string Membership() const {
        return hosts.at(0) + "," + hosts.at(1) + "," + hosts.at(2) + ":" +
               std::to_string(rpc_base) + ":" + std::to_string(replication_base);
    }
    static RuntimeConfig Parse(int argc, char** argv) {
        RuntimeConfig c;
        if (const char* ttl = std::getenv("MC_MEMORY_HA_PROOF_TTL_MS"))
            c.proof_ms = Number(ttl, 20, kMaxProofMs);
        if (argc == 6 && std::string(argv[1]) == "--isolated-memory-ha") {
            c.member = Number(argv[2], 0, 2);
            c.cluster = argv[3];
            c.etcd = argv[4];
            c.rpc_base = Number(argv[5], 1, 65503);
            c.replication_base = c.rpc_base + 10;
            c.metrics_port = c.rpc_base + 20 + c.member;
            c.hosts = Hosts(std::getenv("MC_MEMORY_HA_PEERS")
                                ? std::getenv("MC_MEMORY_HA_PEERS")
                                : "127.0.0.1,127.0.0.1,127.0.0.1");
            c.bind = std::getenv("MC_MEMORY_HA_BIND")
                         ? std::getenv("MC_MEMORY_HA_BIND")
                         : "127.0.0.1";
        } else {
            std::map<std::string, std::string> options;
            for (int i = 1; i < argc; ++i) {
                std::string key = argv[i], value;
                auto equal = key.find('=');
                if (equal != std::string::npos) {
                    value = key.substr(equal + 1);
                    key.resize(equal);
                } else {
                    if (i + 1 >= argc)
                        throw std::invalid_argument("missing value for " + key);
                    value = argv[++i];
                }
                if (!options.emplace(key, value).second)
                    throw std::invalid_argument("duplicate option: " + key);
            }
            auto take = [&](const std::string& key, std::string fallback = {}) {
                auto it = options.find(key);
                if (it == options.end()) return fallback;
                auto value = it->second;
                options.erase(it);
                return value;
            };
            if (take("--enable_memory_ha") != "true")
                throw std::invalid_argument(
                    "explicit --enable_memory_ha=true required");
            if (take("--enable_oplog", "false") != "false" ||
                take("--enable_oplog_snapshot", "false") != "false")
                throw std::invalid_argument(
                    "volatile HA cannot run with durable OpLog or snapshots "
                    "enabled");
            c.member = Number(take("--memory_ha_member_id"), 0, 2);
            c.cluster = take("--cluster_id");
            c.etcd = take("--etcd_endpoints");
            c.hosts = Hosts(take("--memory_ha_peers"));
            if (c.hosts[0] == c.hosts[1] || c.hosts[0] == c.hosts[2] ||
                c.hosts[1] == c.hosts[2])
                throw std::invalid_argument("voting peers must be distinct");
            c.bind = take("--rpc_address", c.bind);
            c.rpc_base = Number(take("--rpc_port_base", "42151"), 1, 65533);
            c.replication_base =
                Number(take("--replication_port_base", "42651"), 1, 65533);
            c.metrics_port = Number(take("--metrics_port", "0"), 0, 65535);
            c.lease_seconds =
                Number(take("--ha_leader_lease_ttl_sec", "5"), 3, 60);
            c.kv_lease_ms =
                Number(take("--default_kv_lease_ttl", "1000"), 100, 600000);
            c.client_ttl_seconds =
                Number(take("--client_active_ttl_sec", "600"), 10, 86400);
            c.offloading_queue_limit =
                Number(take("--offloading_queue_limit", "50000"), 1, 10000000);
            c.offload_cap_ratio =
                Ratio(take("--offload_cap_ratio", "1.0"), 0.0, 1.0);
            c.eviction_high_watermark_ratio = Ratio(
                take("--eviction_high_watermark_ratio", "0.9"), 0.01, 1.0);
            c.eviction_ratio =
                Ratio(take("--eviction_ratio", "0.05"), 0.001, 1.0);
            c.rpc_threads = Number(take("--rpc_thread_num", "16"), 1, 256);
            c.apply_workers =
                Number(take("--memory_ha_apply_workers", "4"), 1, 8);
            c.peer_timeout_ms =
                Number(take("--replication_rpc_timeout_ms", "500"), 10, 10000);
            c.ack_timeout_ms = Number(
                take("--replication_ack_timeout_ms", "2000"), 100, 30000);
            c.quorum_grace_ms = Number(
                take("--replication_quorum_grace_ms", "30000"), 0, 120000);
            c.bootstrap_timeout_seconds = Number(
                take("--memory_ha_bootstrap_timeout_sec", "300"), 30, 7200);
            c.bootstrap_tail_mib = Number(
                take("--memory_ha_bootstrap_tail_mib", "256"), 64, 16384);
            if (!options.empty())
                throw std::invalid_argument("unknown option: " +
                                            options.begin()->first);
        }
        // SDK discovery URLs carry an etcd:// scheme. The embedded Go etcd
        // client expects a list of actual network endpoints, including the first.
        for (size_t at = 0; at < c.etcd.size();) {
            if (c.etcd.compare(at, 7, "etcd://") == 0)
                c.etcd.erase(at, 7);
            auto delimiter = c.etcd.find_first_of(";,", at);
            if (delimiter == std::string::npos) break;
            at = delimiter + 1;
        }
        if (c.cluster.empty() || c.cluster.size() > 128 ||
            c.cluster.find('/') != std::string::npos || c.etcd.empty() ||
            c.bind.empty())
            throw std::invalid_argument(
                "explicit valid cluster, etcd endpoints and bind address "
                "required");
        for (int i = 0; i < 3; ++i)
            for (int j = 0; j < 3; ++j)
                if (c.rpc_base + i == c.replication_base + j)
                    throw std::invalid_argument(
                        "RPC and replication ports overlap");
        if (c.metrics_port && (c.metrics_port == c.rpc_base + c.member ||
                               c.metrics_port == c.replication_base + c.member))
            throw std::invalid_argument("metrics port overlaps RPC port");
        return c;
    }
};
}  // namespace mooncake::memory_ha
