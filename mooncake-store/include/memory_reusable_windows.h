#pragma once
#include "memory_range_allocator.h"
#include "volatile_etcd_authority.h"
#include <atomic>
#include <chrono>
#include <mutex>

namespace mooncake::memory_ha {
// An etcd owner is a durable warning that a client may hold an unreported
// RDMA write address. A successor may claim only zero-owner slots. Returning
// a slot requires stopping new allocations, proving all old writes settled,
// then reaching a quorum receipt for their last metadata changes.
class ReusableWindows {
    using Clock = std::chrono::steady_clock;
    struct Window {
        size_t first, last, begin, end;
        std::atomic<bool> open{true};
        bool exhausted = false;
        Window(size_t f, size_t l, size_t b, size_t e)
            : first(f), last(l), begin(b), end(e) {}
    };
    struct Region {
        std::string id;
        std::weak_ptr<MemoryRangeAllocator> allocator;
        std::mutex mu;
        std::vector<std::shared_ptr<Window>> windows;
        EtcdCommitAuthority::Owners owners{};
        bool loaded = false;
        size_t cursor = 0;
    };
    struct Hint {
        MemoryRangeAllocator* identity = nullptr;
        std::weak_ptr<MemoryRangeAllocator> allocator;
        std::shared_ptr<Region> region;
        std::shared_ptr<Window> window;
        uint64_t term = 0;
    };
    EtcdCommitAuthority& authority_;
    std::mutex regions_mu_;
    std::map<MemoryRangeAllocator*, std::shared_ptr<Region>> regions_;
    std::atomic<bool> work_{false};

   public:
    std::atomic<uint64_t> grants{}, seals{}, blocked{}, allocations{};
    explicit ReusableWindows(EtcdCommitAuthority& authority)
        : authority_(authority) {}
    std::unique_ptr<AllocatedBuffer> Allocate(MemoryRangeAllocator& a,
                                              size_t size, uint64_t term) {
        if (!size || !term || size > a.capacity()) return {};
        // Placement rotates between Store segments even within one batch.
        // Retain a bounded, per-worker hint for each active allocator. The
        // weak control block distinguishes reuse of an allocator address.
        static thread_local std::array<Hint, 8> cache;
        static thread_local size_t next_hint = 0;
        auto found =
            std::find_if(cache.begin(), cache.end(), [&](const Hint& entry) {
                return entry.identity == &a && entry.term == term &&
                       !entry.allocator.expired();
            });
        Hint& hint =
            found == cache.end() ? cache[next_hint++ % cache.size()] : *found;
        if (found == cache.end()) {
            std::lock_guard lock(regions_mu_);
            auto& slot = regions_[&a];
            if (!slot || slot->allocator.expired()) {
                slot = std::make_shared<Region>();
                slot->allocator = a.shared_from_this();
                slot->id =
                    IndexHex(IndexHash(struct_pack::serialize<std::string>(
                        a.getSegmentName(), a.base(), a.capacity())));
            }
            hint = {&a, a.shared_from_this(), slot, nullptr, term};
        }
        if (hint.window && hint.window->open.load()) {
            if (auto buf = a.AllocateInWindow(hint.window->begin,
                                              hint.window->end, size)) {
                ++allocations;
                return buf;
            }
        }
        auto& r = *hint.region;
        std::lock_guard lock(r.mu);
        if (!r.loaded) {
            if (!authority_.LoadOwners(r.id, r.owners)) return {};
            r.loaded = true;
        }
        for (auto it = r.windows.rbegin(); it != r.windows.rend(); ++it) {
            auto& w = *it;
            if (!w->open.load()) continue;
            if (auto buf = a.AllocateInWindow(w->begin, w->end, size)) {
                hint.window = w;
                ++allocations;
                return buf;
            }
            w->exhausted = true;
            work_ = true;
        }
        const size_t grain = a.HaSlotSize();
        const size_t slots = 1 + (a.capacity() - 1) / grain;
        // A timed-out seal may already have reached etcd. Keep the full
        // local slot excluded until its closing record is reconciled. This
        // prevents a retry from sealing a newer grant to the same term.
        auto unavailable = [&](size_t slot) {
            if (r.owners[slot]) return true;
            for (const auto& w : r.windows)
                if (slot >= w->first && slot <= w->last) return true;
            return false;
        };
        for (size_t i = 0; i < slots; ++i) {
            const size_t f = (r.cursor + i) % slots;
            if (unavailable(f)) continue;
            const size_t begin = f * grain;
            for (size_t l = f; l < slots && !unavailable(l); ++l) {
                const size_t end =
                    l + 1 == slots ? a.capacity() : (l + 1) * grain;
                if (end - begin < size) continue;
                if (!a.HasSpaceInWindow(begin, end, size)) {
                    // For small objects, advance to the next slot. Large
                    // requests may span more slots when one is fragmented.
                    if (size <= grain) break;
                    continue;
                }
                if (!authority_.ChangeOwners(r.id, r.owners, f, l, 0, term,
                                             term)) {
                    r.loaded = false;
                    return {};
                }
                auto w = std::make_shared<Window>(f, l, begin, end);
                r.windows.push_back(w);
                hint.window = w;
                r.cursor = (l + 1) % slots;
                ++grants;
                auto result = a.AllocateInWindow(begin, end, size);
                if (result) ++allocations;
                return result;
            }
        }
        ++blocked;
        return {};
    }
    template <class Receipt>
    void Retire(uint64_t term, std::shared_mutex& admission, Receipt receipt) {
        if (!work_.exchange(false) || !term) return;
        std::vector<std::shared_ptr<Region>> regions;
        {
            std::lock_guard lock(regions_mu_);
            for (auto& [_, r] : regions_) regions.push_back(r);
        }
        using Item =
            std::pair<std::shared_ptr<Region>, std::shared_ptr<Window>>;
        std::vector<Item> retiring;
        uint64_t ticket = 0;
        {
            // FinishBatch and MutationGate keep this lock from allocation
            // until Protect and enqueue. No unprotected in-flight address
            // can slip through the test. Never hold admission during etcd IO.
            std::unique_lock lock(admission);
            for (auto& r : regions) {
                auto a = r->allocator.lock();
                if (!a) continue;
                std::lock_guard region_lock(r->mu);
                for (auto& w : r->windows) {
                    if (!w->exhausted) continue;
                    if (a->HasUnsettledHaSlot(w->first, w->last)) {
                        work_ = true;
                        continue;
                    }
                    w->open = false;
                    retiring.emplace_back(r, w);
                }
            }
            if (!retiring.empty()) ticket = receipt(false, 0);
        }
        if (retiring.empty() || !receipt(true, ticket)) return;
        for (auto& [r, w] : retiring) {
            std::lock_guard lock(r->mu);
            if (!r->loaded && !authority_.LoadOwners(r->id, r->owners)) {
                work_ = true;
                continue;
            }
            r->loaded = true;
            const bool already_free = std::all_of(
                r->owners.begin() + w->first, r->owners.begin() + w->last + 1,
                [](uint64_t owner) { return owner == 0; });
            if (already_free ||
                authority_.ChangeOwners(r->id, r->owners, w->first, w->last,
                                        term, 0, term)) {
                std::erase(r->windows, w);
                ++seals;
            } else {
                r->loaded = false;
                work_ = true;
            }
        }
    }
};
}  // namespace mooncake::memory_ha
