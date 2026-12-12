#include "memory_persistent_index.h"
#include <algorithm>
#include <iostream>
#include <random>
#include <thread>
using namespace mooncake::memory_ha;
#define CHECK(x)                                \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
int main() {
    CHECK(IndexHex(IndexHash("abc")) ==
          "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
    PersistentIndex::Root root, reverse;
    std::vector<IndexDigest> keys;
    for (int i = 0; i < 10000; ++i)
        keys.push_back(IndexHash(std::to_string(i)));
    for (int i = 0; i < 10000; ++i)
        root = PersistentIndex::Put(root, keys[i], std::to_string(i));
    for (int i = 9999; i >= 0; --i)
        reverse = PersistentIndex::Put(reverse, keys[i], std::to_string(i));
    CHECK(PersistentIndex::Count(root) == 10000);
    CHECK(PersistentIndex::Digest(root) == PersistentIndex::Digest(reverse));
    auto snapshot = root;
    auto digest = PersistentIndex::Digest(snapshot);
    for (int i = 0; i < 10000; ++i) {
        if (i % 2)
            root = PersistentIndex::Put(root, keys[i], "updated");
        else
            root = PersistentIndex::Erase(root, keys[i]);
    }
    CHECK(PersistentIndex::Count(root) == 5000 &&
          PersistentIndex::Count(snapshot) == 10000);
    CHECK(PersistentIndex::Digest(snapshot) == digest);
    for (int i = 0; i < 10000; ++i) {
        CHECK(PersistentIndex::Find(snapshot, keys[i])->payload ==
              std::to_string(i));
        if (i % 2)
            CHECK(PersistentIndex::Find(root, keys[i])->payload == "updated");
        else
            CHECK(!PersistentIndex::Find(root, keys[i]));
    }
    PersistentIndex::Cursor cursor(snapshot);
    size_t n = 0;
    while (cursor.Next()) ++n;
    CHECK(n == 10000);
    PersistentIndex::Root restored;
    PersistentIndex::Cursor source(snapshot);
    while (auto e = source.Next())
        restored =
            PersistentIndex::Put(restored, e->key, e->payload, e->processing);
    CHECK(PersistentIndex::Digest(restored) == digest);
    PersistentIndex::SortedBuilder builder;
    PersistentIndex::Cursor ordered(snapshot);
    while (auto e = ordered.Next())
        builder.Append(e->key, e->payload, e->processing);
    auto linear = builder.Finish();
    CHECK(PersistentIndex::Count(linear) == 10000 &&
          PersistentIndex::Digest(linear) == digest);
    PersistentIndex::SortedBuilder empty;
    CHECK(!empty.Finish());
    bool duplicate_rejected = false;
    try {
        PersistentIndex::SortedBuilder bad;
        bad.Append(keys[0], "a");
        bad.Append(keys[0], "b");
    } catch (const std::invalid_argument&) {
        duplicate_rejected = true;
    }
    CHECK(duplicate_rejected);
    // Compare every batch against the independent sequential implementation,
    // including absent deletion, duplicate updates, reinsertions, and retained
    // snapshots. Canonical roots must remain identical across mixed versions.
    std::mt19937_64 rng(20261204);
    auto batched = snapshot;
    auto sequential = snapshot;
    std::jthread patch_thread;
    size_t submitted_patches = 0;
    const PersistentIndex::SubmitPatch submit = [&](std::function<void()> task) {
        ++submitted_patches;
        patch_thread = std::jthread(std::move(task));
    };
    for (int round = 0; round < 300; ++round) {
        const auto retained = batched;
        const auto retained_digest = PersistentIndex::Digest(retained);
        PersistentIndex::Changes changes;
        for (int j = 0; j < 128; ++j) {
            const auto key = IndexHash(std::to_string(rng() % 14000));
            if (rng() % 4 == 0) {
                changes[key] = {};
                sequential = PersistentIndex::Erase(sequential, key);
            } else {
                auto payload = std::to_string(rng());
                const bool pending = rng() % 2;
                changes[key] =
                    PersistentIndex::MakeValue(key, payload, pending);
                sequential =
                    PersistentIndex::Put(sequential, key, payload, pending);
            }
        }
        batched = PersistentIndex::ApplyBatch(batched, changes, &submit);
        CHECK(PersistentIndex::Digest(batched) ==
              PersistentIndex::Digest(sequential));
        CHECK(PersistentIndex::Count(batched) ==
              PersistentIndex::Count(sequential));
        CHECK(PersistentIndex::Digest(retained) == retained_digest);
        for (const auto& [key, expected] : changes) {
            const auto actual = PersistentIndex::Find(batched, key);
            CHECK(bool(actual) == bool(expected));
            if (expected)
                CHECK(actual->payload == expected->payload &&
                      actual->processing == expected->processing);
        }
    }
    CHECK(PersistentIndex::ApplyBatch(batched, {}) == batched);
    CHECK(submitted_patches > 0);
    std::cout << "PASS 300 randomized batches with parallel patches, updates/deletes, "
                 "immutable snapshots, canonical roots, and processing flags\n";
    std::cout << "PASS persistent snapshot O(1) root retention, immutable old "
                 "values, insert/delete, order-independent Merkle root, "
                 "streaming reconstruction\n";
}
