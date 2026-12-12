#pragma once
#include "memory_native_applier.h"
#include <chrono>
#include <condition_variable>
#include <deque>
#include <unordered_map>

namespace mooncake::memory_ha {
// Save only the immediate preimages needed by a batch, never a copy of the full
// table. Images and old entries stay owned until native replay finishes.
class NativeReplayQueue {
    struct PriorEntries {
        std::vector<PersistentIndex::Value> entries;
    };
    struct Prior {PriorEntries objects;};
    struct Item {TransactionImage tx;Prior prior;size_t slots{},bytes{};bool known_new=false;};
    NativeImageApplier& applier_;
    std::mutex mu_;
    std::condition_variable cv_;
    std::deque<Item> work_;
    size_t slots_=0,bytes_=0;
    uint64_t high_=0,native_us_=0,applied_=0;
    bool stop_=false;
    std::thread worker_;
    void Run() {
        std::unique_lock lock(mu_);
        for (;;) {
            cv_.wait(lock,[&]{return stop_ || !work_.empty();});
            if (work_.empty()) return;
            auto item=std::move(work_.front());work_.pop_front();
            lock.unlock();
            const auto start=std::chrono::steady_clock::now();
            if (!applier_.Apply(item.tx,item.prior,item.known_new)) {
                std::cerr<<"NATIVE_REPLAY_FAILED"<<std::endl;
                std::_Exit(70);
            }
            auto us=std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::steady_clock::now()-start).count();
            lock.lock();
            slots_-=item.slots;bytes_-=item.bytes;native_us_+=us;++applied_;
            cv_.notify_all();
        }
    }
public:
    explicit NativeReplayQueue(NativeImageApplier& a):applier_(a),worker_([this]{Run();}) {}
    ~NativeReplayQueue(){
        {std::lock_guard l(mu_);stop_=true;}cv_.notify_all();worker_.join();
    }
    void Submit(TransactionImage tx,const CommittedImageIndex& index,bool known_new=false) {
        Item item{std::move(tx),{},0,0,known_new};
        item.slots=std::max<size_t>(1,item.tx.objects.size());
        item.bytes=struct_pack::get_needed_size(item.tx).size()+sizeof(Item);
        auto& entries=item.prior.objects.entries;
        if(!known_new) entries.reserve(item.tx.objects.size());
        if(!known_new) for(const auto& obj:item.tx.objects) {
            auto entry=!obj.removed?index.objects.Find(CommittedImageIndex::ObjectKey(obj)):nullptr;
            if(entry) item.bytes+=entry->payload.size()+sizeof(PersistentIndex::Entry);
            entries.push_back(std::move(entry));
        }
        std::unique_lock l(mu_);
        // One oversized transaction can run alone; no independent arbitrary
        // RPC can feed this queue, every frame already passed its wire bound.
        cv_.wait(l,[&]{return !slots_ || (slots_+item.slots<=32768 && bytes_+item.bytes<=32ULL*1024*1024);});
        slots_+=item.slots;bytes_+=item.bytes;high_=std::max<uint64_t>(high_,slots_);
        work_.push_back(std::move(item));cv_.notify_all();
    }
    void Drain(){std::unique_lock l(mu_);cv_.wait(l,[&]{return slots_==0;});}
    void Metrics(std::ostream& o){
        std::lock_guard l(mu_);
        o<<"\nmemory_ha_native_replay_slots "<<slots_
         <<"\nmemory_ha_native_replay_bytes "<<bytes_
         <<"\nmemory_ha_native_replay_high_slots "<<high_
         <<"\nmemory_ha_native_replay_seconds_total "<<native_us_/1e6
         <<"\nmemory_ha_native_replay_transactions_total "<<applied_<<"\n";
    }
};
}

