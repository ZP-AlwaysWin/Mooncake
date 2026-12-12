#include "memory_range_allocator.h"
#include <iostream>
#include <vector>
using namespace mooncake;
using namespace mooncake::memory_ha;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
int main() {
    auto alloc = std::make_shared<MemoryRangeAllocator>(
        "test", 0x100000, 1024 * 1024, "192.0.2.1:43001", "rdma");
    auto a = alloc->Adopt(0x100080, 200);
    VERIFY(a && a->size() == 200);
    VERIFY(a->get_descriptor().protocol_ == "rdma");
    VERIFY(!alloc->Adopt(0x100081, 1));
    VERIFY(!alloc->Adopt(0x100000 - 1, 1));
    VERIFY(!alloc->Adopt(0x200000, 1));
    VERIFY(!alloc->Adopt(0x100000, UINT64_MAX));
    auto b = alloc->allocate(128);
    VERIFY(b && b->get_descriptor().buffer_address_ == 0x100000);
    VERIFY(alloc->size() == 328);
    b.reset();
    a.reset();
    VERIFY(alloc->size() == 0 && alloc->getLargestFreeRegion() == 1024 * 1024);
    std::vector<std::unique_ptr<AllocatedBuffer>> handles;
    for (size_t i = 0; i < 1024; ++i)
        handles.push_back(alloc->Adopt(0x100000 + i * 1024, 1024));
    VERIFY(alloc->size() == 1024 * 1024 && !alloc->allocate(1));
    for (size_t i = 0; i < handles.size(); i += 2) handles[i].reset();
    VERIFY(alloc->size() == 512 * 1024);
    VERIFY(!alloc->allocate(2048));
    for (size_t i = 0; i < handles.size(); i += 2)
        handles[i] = alloc->allocate(1024);
    VERIFY(alloc->size() == 1024 * 1024);
    handles.clear();
    VERIFY(alloc->getLargestFreeRegion() == 1024 * 1024);
    auto full = alloc->allocate(1024 * 1024);
    VERIFY(full && !alloc->allocate(1));
    full.reset();
    auto pending = alloc->Adopt(0x100000, 4096, 77);
    VERIFY(pending && alloc->Protect(0x100000, 77, true));
    pending.reset();
    VERIFY(alloc->QuarantinedBytes() == 4096 && alloc->size() == 4096);
    VERIFY(!alloc->Adopt(0x100000, 4096, 78));
    VERIFY(!alloc->Adopt(0x100000, 4096));
    auto other = alloc->allocate(4096);
    VERIFY(other && other->get_descriptor().buffer_address_ != 0x100000);
    pending = alloc->Adopt(0x100000, 4096, 77);
    VERIFY(pending && alloc->QuarantinedBytes() == 0);
    VERIFY(!alloc->Protect(0x100000, 78, false));
    VERIFY(alloc->Protect(0x100000, 77, false));
    pending.reset();
    other.reset();
    VERIFY(alloc->size() == 0 && alloc->Healthy());
    std::cout << "PASS native allocator boundaries, reuse, abandoned-write "
                 "quarantine, replica identity and delayed completion\n";
}
