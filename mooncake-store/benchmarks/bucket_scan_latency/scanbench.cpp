#include "storage_backend.h"
#include <algorithm>
#include <chrono>
#include <cstring>
#include <fstream>
#include <random>
#include <thread>
using namespace mooncake;
using Clock = std::chrono::steady_clock;
constexpr int bytes = 44 * 1024, pool = 4096, per_read = 13, lanes = 12;
struct Record {
    int id;
    double service, response;
    int error;
};
static std::vector<char> value(int id, size_t length = bytes) {
    std::mt19937_64 rng(id);
    std::vector<char> buf(length);
    for (size_t offset = 0; offset < length; offset += 8) {
        auto word = rng();
        std::memcpy(buf.data() + offset, &word, 8);
    }
    return buf;
}
// The bucket io_uring API reads aligned blocks before compacting the logical
// slice.
struct ReadBuffer {
    explicit ReadBuffer(size_t length = bytes) : storage(length + 3 * 4096) {}
    std::vector<char> storage;
    char* data() {
        auto addr = reinterpret_cast<uintptr_t>(storage.data());
        return reinterpret_cast<char*>((addr + 4095) & ~uintptr_t(4095));
    }
    bool matches(const Slice& result, const std::vector<char>& ref) {
        auto pos = reinterpret_cast<uintptr_t>(result.ptr);
        auto origin = reinterpret_cast<uintptr_t>(storage.data());
        return result.size == ref.size() && ref.size() <= storage.size() &&
               pos >= origin && pos - origin <= storage.size() - ref.size() &&
               std::memcmp(result.ptr, ref.data(), ref.size()) == 0;
    }
};
static std::string key(int id) { return "scanbench/" + std::to_string(id); }
static double ms(Clock::duration d) {
    return std::chrono::duration<double, std::milli>(d).count();
}
extern "C" int bench(int seconds, int seed, int rate, int large_writes,
                     const char* output) {
    auto cfg = FileStorageConfig::FromEnvironment();
    auto created = CreateStorageBackend(cfg);
    if (!created || !(*created)->Init()) return 10;
    auto store = *created;
    std::vector<std::vector<char>> expected;
    for (int i = 0; i < pool; ++i) expected.push_back(value(i));
    std::vector<std::vector<char>> larger_values;
    if (large_writes) {
        for (int i = 0; i < pool; ++i)
            larger_values.push_back(value(pool + i, bytes * 2));
    }
    auto& write_values = large_writes ? larger_values : expected;
    const size_t write_bytes = write_values.front().size();
    auto ok = [](const auto&, auto&) { return ErrorCode::OK; };
    for (int base = 0; base < pool; base += 64) {
        std::unordered_map<std::string, std::vector<Slice>> group;
        for (int i = base; i < base + 64; ++i)
            group[key(i)] = {{expected[i].data(), bytes}};
        if (!store->BatchOffload(group, ok)) return 11;
    }
    std::atomic<int> write_errors{0}, writes{0};
    std::vector<std::thread> workers;
    std::vector<std::vector<Record>> samples(lanes);
    auto start = Clock::now() + std::chrono::milliseconds(200);
    for (int lane = 0; lane < lanes; ++lane)
        workers.emplace_back([&, lane] {
            std::vector<ReadBuffer> dest(per_read);
            std::mt19937 rng(seed + lane);
            for (int id = lane; id < seconds * rate; id += lanes) {
                int first = rng() % pool;
                std::unordered_map<std::string, Slice> slices;
                for (int j = 0; j < per_read; ++j)
                    slices[key((first + j * 97) % pool)] = {dest[j].data(),
                                                            bytes};
                auto scheduled =
                    start + std::chrono::microseconds(1000000LL * id / rate);
                std::this_thread::sleep_until(scheduled);
                auto begin = Clock::now();
                auto rc = store->BatchLoad(slices);
                auto end = Clock::now();
                int error = rc ? 0 : 1;
                if (rc)
                    for (int j = 0; j < per_read; ++j)
                        if (!dest[j].matches(
                                slices.at(key((first + j * 97) % pool)),
                                expected[(first + j * 97) % pool])) {
                            error = 2;
                            break;
                        }
                samples[lane].push_back(
                    {id, ms(end - begin), ms(end - scheduled), error});
            }
        });
    const int write_rate = large_writes ? 2 : 24;
    const int write_keys = large_writes ? 384 : 64;
    std::thread writer([&] {
        for (int batch = 0; batch < seconds * write_rate; ++batch) {
            std::this_thread::sleep_until(
                start +
                std::chrono::microseconds(1000000LL * batch / write_rate));
            std::unordered_map<std::string, std::vector<Slice>> group;
            int base = pool + batch * write_keys;
            for (int j = 0; j < write_keys; ++j)
                group[key(base + j)] = {
                    {write_values[(batch + j) % pool].data(), write_bytes}};
            if (!store->BatchOffload(group, ok)) {
                ++write_errors;
                continue;
            }
            ++writes;
            ReadBuffer out(write_bytes);
            int j = batch % write_keys;
            std::unordered_map<std::string, Slice> readback{
                {key(base + j), {out.data(), write_bytes}}};
            if (!store->BatchLoad(readback) ||
                !out.matches(readback.at(key(base + j)),
                             write_values[(batch + j) % pool]))
                ++write_errors;
        }
    });
    for (auto& w : workers) w.join();
    auto reads_end = Clock::now();
    writer.join();
    auto finish = Clock::now();
    std::ofstream out(std::string(output) + ".csv");
    out << "id,service_ms,scheduled_ms,error\n";
    int errors = 0;
    for (auto& v : samples)
        for (auto& r : v) {
            out << r.id << ',' << r.service << ',' << r.response << ','
                << r.error << '\n';
            errors += r.error != 0;
        }
    std::ofstream meta(std::string(output) + ".json");
    meta << "{\"read_wall_s\":" << ms(reads_end - start) / 1000
         << ",\"wall_s\":" << ms(finish - start) / 1000
         << ",\"write_batches\":" << writes
         << ",\"write_errors\":" << write_errors
         << ",\"read_errors\":" << errors << "}\n";
    return (errors || write_errors) ? 12 : 0;
}
