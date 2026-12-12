#pragma once
#include <functional>
#include <string>
#include <string_view>
#include <utility>

namespace mooncake::memory_ha {
// '_' cannot begin a public TenantId. Legacy unversioned disk keys remain readable.
inline constexpr std::string_view disk_scope_prefix = "_mc_ha_v1/";
inline std::string DiskScope(const std::string& tenant, const std::string& generation) {
    return generation.empty() ? tenant : std::string(disk_scope_prefix) + generation + "/" + tenant;
}
inline std::pair<std::string, std::string> DecodeDiskScope(const std::string& scope) {
    if (scope.compare(0, disk_scope_prefix.size(), disk_scope_prefix) != 0)
        return {scope, {}};
    const auto end = scope.find('/', disk_scope_prefix.size());
    if (end == std::string::npos || end == disk_scope_prefix.size()) return {{}, {}};
    return {scope.substr(end + 1), scope.substr(disk_scope_prefix.size(), end - disk_scope_prefix.size())};
}
// Only generation-specific endpoints have this suffix. RPC connections always use the plain address.
inline constexpr std::string_view disk_endpoint_marker = "#mc-ssd-gen=";
inline std::pair<std::string, std::string> DecodeDiskEndpoint(const std::string& address) {
    auto mark = address.find(disk_endpoint_marker);
    if (mark == std::string::npos) return {address, {}};
    return {address.substr(0, mark), address.substr(mark + disk_endpoint_marker.size())};
}
inline std::function<std::string(const std::string&,const std::string&)> disk_generation;
inline std::function<bool(const std::string&,const std::string&)> retire_disk_generation;
}

