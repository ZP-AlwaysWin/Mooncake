#include <future>
#include <sys/wait.h>
#include <unistd.h>
#include "master_service.h"
#include "memory_mirror_image.h"
#include "memory_range_allocator.h"
#include "memory_parallel_finish.h"
#include <cstdlib>
#include <cstring>
#include <iostream>
using namespace mooncake;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
// Closing a range must never return bytes still writable by a paused client.
void TestPendingWindowHandback() {
    constexpr uintptr_t base = 0x80000000;
    constexpr size_t size = 64 * 4096;
    auto alloc = std::make_shared<memory_ha::MemoryRangeAllocator>(
        "rdma-test", base, size, "127.0.0.1:1", "rdma");
    auto buf = alloc->AllocateInWindow(4096, 8192, 4096);
    VERIFY(buf && reinterpret_cast<uintptr_t>(buf->data()) == base + 4096);
    VERIFY(alloc->Protect(base + 4096, 39, true));
    VERIFY(alloc->Protect(base + 4096, 39, true));
    VERIFY(!alloc->Protect(base + 4096, 40, false));
    VERIFY(alloc->HasUnsettledHaSlot(1, 1));
    VERIFY(!alloc->HasUnsettledHaSlot(0, 0));
    buf.reset();
    VERIFY(alloc->QuarantinedBytes() == 4096);
    VERIFY(!alloc->HasSpaceInWindow(4096, 8192, 1));
    VERIFY(!alloc->Adopt(base + 4096, 4096, 40));
    VERIFY(!alloc->Adopt(base + 4096, 2048, 39));
    buf = alloc->Adopt(base + 4096, 4096, 39);
    VERIFY(buf && alloc->QuarantinedBytes() == 0);
    VERIFY(alloc->HasUnsettledHaSlot(1, 1));
    VERIFY(alloc->Protect(base + 4096, 39, false));
    VERIFY(!alloc->HasUnsettledHaSlot(1, 1));
    buf.reset();
    VERIFY(alloc->HasSpaceInWindow(4096, 8192, 4096));
    VERIFY(alloc->Healthy());
}
void TestRetireUnlistedBuffer() {
    auto alloc = std::make_shared<memory_ha::MemoryRangeAllocator>(
        "detached", 0x80000000, 64 * 4096, "local:1", "rdma");
    auto buf = alloc->AllocateInWindow(4096, 8192, 4096);
    VERIFY(buf);
    bool receipt = false;
    memory_ha::RetainedEviction::confirm = [&](uint64_t ticket) {
        VERIFY(ticket == 41 && !alloc->HasSpaceInWindow(4096,8192,1));
        receipt = true;
        return true;
    };
    {
        memory_ha::RetainedEviction retire;
        buf.reset();
        VERIFY(!alloc->AllocateInWindow(4096,8192,4096));
        retire.ticket = 41;
        retire.Checkpoint(32u << 20);
        VERIFY(receipt && alloc->HasSpaceInWindow(4096,8192,4096));
    }
    memory_ha::RetainedEviction::confirm = {};
    VERIFY(alloc->Healthy());
}
// A coalesced address grant is retired as a unit. Settling an adjacent
// slot or a previous generation cannot release the writer in the last slot.
void TestMultiSlotHandback() {
    constexpr uintptr_t base = 0x81000000;
    constexpr size_t grain = 4096;
    auto allocator = std::make_shared<memory_ha::MemoryRangeAllocator>(
        "four-slots", base, 64 * grain, "local:1", "rdma");
    auto first = allocator->AllocateInWindow(0, grain, grain);
    auto last = allocator->AllocateInWindow(3 * grain, 4 * grain, grain);
    VERIFY(first && last);
    VERIFY(allocator->Protect(base, 101, true));
    VERIFY(allocator->Protect(base + 3 * grain, 102, true));
    VERIFY(allocator->HasUnsettledHaSlot(0, 3));
    VERIFY(!allocator->HasUnsettledHaSlot(4, 7));
    VERIFY(allocator->Protect(base, 101, false));
    VERIFY(!allocator->Protect(base + 3 * grain, 101, false));
    VERIFY(allocator->HasUnsettledHaSlot(0, 3));
    VERIFY(allocator->Protect(base + 3 * grain, 102, false));
    VERIFY(!allocator->HasUnsettledHaSlot(0, 3));
    VERIFY(allocator->Healthy());
}
int main() {
    TestMultiSlotHandback();
    {
        using namespace memory_ha;
        // The witness must fail closed when reclamation frees an incidental
        // allocation with no image for that key, even if another key has a ticket.
        pid_t child=fork();
        VERIFY(child>=0);
        if(child==0) {
            RetainedEviction r;
            r.ticket=24;
            {RetirementWitness witness("missing",r);r.ancillary.emplace_back([]{});}
            std::_Exit(1);
        }
        int status=0;
        VERIFY(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==70);
        std::atomic<unsigned> released=0;
        {
            RetainedEviction parent;
            for(uint64_t ticket:{uint64_t{23},uint64_t{21}}) {
                auto future=std::async(std::launch::async,[&,ticket]{
                    RetainedEviction worker;worker.ticket=ticket;
                    worker.ancillary.emplace_back([&]{++released;});
                    return worker.HandOff();
                });
                parent.Accept(future.get());
            }
            VERIFY(parent.ticket==23 && released==0);
            RetainedEviction::confirm=[&](uint64_t ticket){return ticket==23 && released==0;};
        }
        VERIFY(released==2);
        RetainedEviction::confirm={};
    }
    {
        auto allocator=std::make_shared<memory_ha::MemoryRangeAllocator>(
            "bulk-protection",0x80000000,64*4096,"local:1","rdma");
        auto a=allocator->AllocateInWindow(0,4096,4096);
        auto b=allocator->AllocateInWindow(4096,8192,4096);
        VERIFY(a && b);
        VERIFY(allocator->ProtectBatch({{0x80000000,41,true},{0x80001000,42,true}}));
        VERIFY(!allocator->ProtectBatch({{0x80000000,41,false},{0x80001000,41,false}}));
        VERIFY(!allocator->HasUnsettledHaSlot(0,0));
        VERIFY(allocator->HasUnsettledHaSlot(1,1));
        b.reset();
        VERIFY(allocator->QuarantinedBytes()==4096);
        VERIFY(!allocator->AllocateInWindow(4096,8192,4096));
    }
    {
        std::promise<void> ack, waiting;
        auto unblock=ack.get_future();
        std::atomic<bool> released{false};
        {
            memory_ha::RetirementQueue q([&](uint64_t t){
                if(t!=17) return false;
                waiting.set_value(); unblock.wait(); return true;
            });
            q.Submit({17,{}, {[&]{released.store(true);}}});
            waiting.get_future().wait(); VERIFY(!released.load()); ack.set_value();
        }
        VERIFY(released.load());
    }
    {
        auto alloc=std::make_shared<memory_ha::MemoryRangeAllocator>(
            "burst",0x80000000,64*4096,"local:1","rdma");
        auto held=alloc->AllocateBurst(4096,5*4096,4096,32);
        VERIFY(held.size()==4 && !alloc->HasSpaceInWindow(4096,5*4096,1));
        VERIFY(alloc->Protect(0x80001000,89,true));
        held.clear();
        VERIFY(alloc->QuarantinedBytes()==4096 && alloc->Healthy());
        auto spare=alloc->AllocateBurst(4096,5*4096,4096,32);
        VERIFY(spare.size()==3 && !alloc->Adopt(0x80001000,4096,90));
    }
    TestRetireUnlistedBuffer();
    TestPendingWindowHandback();
    constexpr size_t capacity = 16 * 1024 * 1024;
    auto region = std::unique_ptr<void, decltype(&free)>(
        std::aligned_alloc(4096, capacity), free);
    VERIFY(region);
    auto cfg = MasterServiceConfig::builder()
                   .set_memory_allocator(BufferAllocatorType::OFFSET)
                   .build();
    cfg.enable_oplog = false;
    cfg.offload_config.enable_offload = false;
    MasterService primary(cfg), standby(cfg);
    primary.MarkReadyForServing();
    primary.ActivateServing();
    VERIFY(standby.BeginMemoryReplica());
    UUID store{1, 2}, writer{3, 4};
    Segment segment;
    segment.id = {5, 6};
    segment.name = "192.0.2.1:43001";
    segment.te_endpoint = segment.name;
    segment.base = reinterpret_cast<uintptr_t>(region.get());
    segment.size = capacity;
    segment.protocol = "tcp";
    VERIFY(primary.MountSegment(segment, store));
    VERIFY(standby.InstallMemoryMirrorSegment(segment, store));
    ReplicateConfig config;
    auto start = primary.PutStart(writer, "inflight", TenantId::Default(),
                                  256 * 1024, config);
    VERIFY(start && start->size() == 1);
    const auto address = start->front()
                             .get_memory_descriptor()
                             .buffer_descriptor.buffer_address_;
    auto image =
        primary.ExportMemoryMirrorObject("inflight", TenantId::Default());
    VERIFY(image && image->processing &&
           image->object.metadata.client_id == writer);
    VERIFY(image->object.metadata.replicas.front().status ==
           ReplicaStatus::PROCESSING);
    VERIFY(standby.ApplyMemoryMirrorImage(*image));
    // Repeated state updates must preserve the same reservation, not allocate
    // an unrelated address or make a PROCESSING replica readable.
    VERIFY(standby.ApplyMemoryMirrorImage(*image));
    VERIFY(!standby.GetReplicaList("inflight", TenantId::Default()));
    VERIFY(standby.ActivateMemoryReplica(10));
    auto other = standby.PutStart(writer, "after-promotion",
                                  TenantId::Default(), 256 * 1024, config);
    VERIFY(other);
    const auto other_address = other->front()
                                   .get_memory_descriptor()
                                   .buffer_descriptor.buffer_address_;
    VERIFY(address + 256 * 1024 <= other_address ||
           other_address + 256 * 1024 <= address);
    // Simulate the in-flight Store write completing after metadata handoff.
    std::memset(reinterpret_cast<void*>(address), 0x5a, 256 * 1024);
    VERIFY(!standby.PutEnd(UUID{99, 99}, "inflight", TenantId::Default(),
                           ReplicaType::MEMORY));
    VERIFY(standby.PutEnd(writer, "inflight", TenantId::Default(),
                          ReplicaType::MEMORY));
    auto ready = standby.GetReplicaList("inflight", TenantId::Default());
    VERIFY(ready && ready->replicas.size() == 1);
    auto read_address = ready->replicas.front()
                            .get_memory_descriptor()
                            .buffer_descriptor.buffer_address_;
    VERIFY(read_address == address);
    for (size_t i = 0; i < 256 * 1024; ++i)
        VERIFY(reinterpret_cast<unsigned char*>(read_address)[i] == 0x5a);
    std::cout << "PASS pending PutStart reservation survives warm handoff; "
                 "wrong writer rejected; late completion preserves payload; no "
                 "address overlap\n";
}
