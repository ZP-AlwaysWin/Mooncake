#pragma once
#include "allocator.h"
#include <array>
#include <vector>
namespace mooncake::memory_ha {
// A slot cannot change owner while the calling FinishBatch holds admission.
// Cache only inside a single RPC lane. Spare handles never cross an election,
// request, size or allocator boundary.
struct AllocationBurstScope {
    struct Entry {
        const void* allocator = nullptr;
        const void* window = nullptr;
        size_t size = 0;
        std::vector<std::unique_ptr<AllocatedBuffer>> spare;
    };
    std::array<Entry, 4> entries;
    static inline thread_local AllocationBurstScope* active = nullptr;
    AllocationBurstScope() { if(active) std::terminate(); active=this; }
    ~AllocationBurstScope() { active=nullptr; }
    template<class Allocator, class Window>
    static std::unique_ptr<AllocatedBuffer> Take(Allocator& a, const Window& w, size_t bytes) {
        if (!active || !bytes || bytes>(256u<<10))
            return a.AllocateInWindow(w.begin,w.end,bytes);
        for (auto& e:active->entries) {
            if (e.allocator && (e.allocator!=&a || e.window!=&w || e.size!=bytes))
                continue;
            e.allocator=&a;e.window=&w;e.size=bytes;
            if (e.spare.empty()) {
                // A 128-key RPC may rotate between Stores. Keep at most 32
                // objects and 512 KiB per slot.
                e.spare=a.AllocateBurst(w.begin,w.end,bytes,
                    std::min<size_t>(32,(512u<<10)/bytes));
            }
            if(e.spare.empty()) return {};
            auto result=std::move(e.spare.back());e.spare.pop_back();return result;
        }
        return a.AllocateInWindow(w.begin,w.end,bytes);
    }
};
}
