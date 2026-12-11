#include "storage_backend.h"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>
#include <random>
#include <thread>
using namespace mooncake;
using Clock = std::chrono::steady_clock;
constexpr int bytes = 44 * 1024;
struct ReadBuffer {
    std::vector<char> storage = std::vector<char>(bytes + 3 * 4096);
    char* data() {
        auto addr = reinterpret_cast<uintptr_t>(storage.data());
        return reinterpret_cast<char*>((addr + 4095) & ~uintptr_t(4095));
    }
    bool matches(const Slice& result, const std::vector<char>& ref) {
        auto pos = reinterpret_cast<uintptr_t>(result.ptr);
        auto origin = reinterpret_cast<uintptr_t>(storage.data());
        return result.size == bytes && pos >= origin &&
               pos - origin <= storage.size() - bytes &&
               std::memcmp(result.ptr, ref.data(), bytes) == 0;
    }
};
#include <atomic>
#include <mutex>
#include <numeric>
#include <unordered_set>
#include <map>
constexpr int size = 44 * 1024, width = 64, read_n = 13;
static std::string key(int i) { return "full/" + std::to_string(i); }
static int id(const std::string& k) { return std::stoi(k.substr(5)); }
static double elapsed(Clock::duration d) {
    return std::chrono::duration<double, std::milli>(d).count();
}
// Every block includes both the complete object ID and its block offset.
static void pattern(int i, char* p) {
    for (int off = 0; off < size; off += 8) {
        uint64_t v = (uint64_t(i) << 32) | unsigned(off);
        v = (v ^ 0x9e3779b97f4a7c15ULL) * 0xbf58476d1ce4e5b9ULL;
        memcpy(p + off, &v, 8);
    }
}
struct Row {
    int phase, keys, status;
    double ms;
};
extern "C" int run(int seconds, int seed, const char* path) {
    auto config = FileStorageConfig::FromEnvironment();
    auto backend = CreateStorageBackend(config);
    if (!backend || !(*backend)->Init()) return 10;
    auto store = *backend;
    std::mutex m;
    std::vector<int> live;
    std::unordered_set<int> evicted, published;
    int base = 0, writes = 0, we = 0, mismatch = 0, badmiss = 0,
        allowedmiss = 0, checkok = 0, autherrors = 0, victim_reads = 0;
    auto retire = [&](const std::vector<std::string>& keys)
        -> tl::expected<void, ErrorCode> {
        std::lock_guard<std::mutex> lock(m);
        for (const auto& k : keys) evicted.insert(id(k));
        live.erase(std::remove_if(live.begin(), live.end(),
                                  [&](int b) { return evicted.count(b) != 0; }),
                   live.end());
        return {};
    };
    auto ok = [](const auto&, auto&) { return ErrorCode::OK; };
    std::vector<std::vector<char>> payload(width, std::vector<char>(size));
    auto write = [&]() {
        int b = base;
        base += width;
        std::unordered_map<std::string, std::vector<Slice>> group;
        for (int j = 0; j < width; j++) {
            pattern(b + j, payload[j].data());
            group[key(b + j)] = {{payload[j].data(), size}};
        }
        auto a = Clock::now();
        auto rc = store->BatchOffload(group, ok, retire);
        double ms = elapsed(Clock::now() - a);
        if (rc) {
            std::lock_guard<std::mutex> lock(m);
            live.push_back(b);
            for (int j = 0; j < width; j++) published.insert(b + j);
            ++writes;
        } else
            ++we;
        return Row{0, width, rc ? 0 : int(rc.error()), ms};
    };
    for (int i = 0; i < 180 && evicted.size() < width * 3; i++) write();
    if (evicted.size() < width * 3 || live.empty()) return 11;
    std::ofstream csv(std::string(path) + ".csv");
    csv << "phase,op,keys,status,service_ms\n";
    std::ofstream phases(std::string(path) + ".phases.csv");
    phases << "phase,lanes,wall_s,reads,writes,retired_keys\n";
    for (int phase = 0; phase < 5; phase++) {
        const bool scatter = std::getenv("FULL_SCATTER") != nullptr;
        const int n = std::array<int, 5>{4, 16, 48, 96, 192}[phase];
        auto start = Clock::now();
        auto end = start + std::chrono::seconds(seconds);
        std::vector<std::vector<Row>> rows(n + 1);
        using Targets = std::array<int, read_n>;
        std::vector<std::vector<std::pair<Targets, int>>> missing(n);
        size_t before = evicted.size();
        int initwrites = writes;
        std::thread writer([&] {
            while (Clock::now() < end) rows[n].push_back(write());
        });
        std::vector<std::thread> threads;
        for (int lane = 0; lane < n; lane++)
            threads.emplace_back([&, lane] {
                std::mt19937 rng(seed + lane + phase * 997);
                std::vector<ReadBuffer> buffers(read_n);
                std::vector<char> expected(size);
                while (Clock::now() < end) {
                    int offset = rng() % width;
                    Targets targets{};
                    {
                        std::lock_guard<std::mutex> lock(m);
                        if (live.empty()) continue;
                        int b = live[rng() % live.size()];
                        for (int j = 0; j < read_n; j++)
                            targets[j] =
                                (scatter ? live[rng() % live.size()] : b) +
                                (offset + j) % width;
                    }
                    std::unordered_map<std::string, Slice> slices;
                    for (int j = 0; j < read_n; j++)
                        slices[key(targets[j])] = {buffers[j].data(), size};
                    auto a = Clock::now();
                    auto rc = store->BatchLoad(slices);
                    auto ms = elapsed(Clock::now() - a);
                    int status = rc ? 0 : int(rc.error());
                    if (rc) {
                        for (int j = 0; j < read_n; j++) {
                            int k = targets[j];
                            pattern(k, expected.data());
                            if (!buffers[j].matches(slices.at(key(k)),
                                                    expected)) {
                                status = 1;
                                break;
                            }
                        }
                    } else
                        missing[lane].push_back({targets, status});
                    rows[lane].push_back({phase, read_n, status, ms});
                }
            });
        for (auto& t : threads) t.join();
        writer.join();
        double wall = elapsed(Clock::now() - start) / 1000;
        int reads = 0;
        for (int lane = 0; lane <= n; lane++)
            for (const auto& r : rows[lane]) {
                csv << phase << ',' << (lane == n ? "write" : "read") << ','
                    << r.keys << ',' << r.status << ',' << r.ms << '\n';
                if (lane < n) {
                    ++reads;
                    if (r.status == 1) ++mismatch;
                }
            }
        for (auto& list : missing)
            for (const auto& [targets, err] : list) {
                if (std::any_of(targets.begin(), targets.end(),
                                [&](int k) { return evicted.count(k) > 0; }) &&
                    (err == int(ErrorCode::INVALID_KEY) ||
                     err == int(ErrorCode::OBJECT_NOT_FOUND)))
                    ++allowedmiss;
                else
                    ++badmiss;
            }
        phases << phase << ',' << n << ',' << wall << ',' << reads << ','
               << (writes - initwrites) << ',' << (evicted.size() - before)
               << std::endl;
    }
    // Verify every still-live key byte-for-byte and verify every evicted key is
    // absent from metadata.
    std::vector<char> expected(size);
    ReadBuffer dest;
    for (auto k : published) {
        auto len = store->GetObjectDataSize(key(k));
        if (evicted.count(k)) {
            if (len) ++autherrors;
            continue;
        }
        if (!len || *len != size) {
            ++autherrors;
            continue;
        }
        pattern(k, expected.data());
        std::unordered_map<std::string, Slice> b{{key(k), {dest.data(), size}}};
        if (!store->BatchLoad(b) || !dest.matches(b.begin()->second, expected))
            ++mismatch;
        else
            ++checkok;
    }
    // Probe physically retired replicas through the same batch-read entry point
    // as serving.
    int samples = 0;
    for (int k : evicted) {
        if (samples++ >= 128) break;
        std::unordered_map<std::string, Slice> b{{key(k), {dest.data(), size}}};
        auto rc = store->BatchLoad(b);
        if (rc || (rc.error() != ErrorCode::INVALID_KEY &&
                   rc.error() != ErrorCode::OBJECT_NOT_FOUND))
            ++autherrors;
        else
            ++victim_reads;
    }
    if (published.size() != evicted.size() + checkok) ++autherrors;
    std::ofstream out(std::string(path) + ".json");
    out << "{\"published\":" << published.size()
        << ",\"evicted\":" << evicted.size()
        << ",\"final_live_verified\":" << checkok
        << ",\"retired_read_probes\":" << victim_reads
        << ",\"eviction_misses\":" << allowedmiss
        << ",\"unexpected_read_errors\":" << badmiss
        << ",\"write_errors\":" << we << ",\"byte_mismatches\":" << mismatch
        << ",\"index_errors\":" << autherrors << "}\n";
    return we || badmiss || mismatch || autherrors ? 12 : 0;
}
