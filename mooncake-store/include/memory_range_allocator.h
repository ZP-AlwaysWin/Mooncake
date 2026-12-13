#pragma once
#include "allocator.h"
#include <array>
#include <vector>
#include <map>
#include <unordered_map>
#include <mutex>
#include <stdexcept>

namespace mooncake::memory_ha {
// Experimental native standby allocator. Free space is maintained on each
// update, not rebuilt at promotion. The caller must capture primary in-flight
// reservations and fence writers; this allocator alone does neither.
class MemoryRangeAllocator final
    : public BufferAllocatorBase,
      public std::enable_shared_from_this<MemoryRangeAllocator> {
    using SizeIndex = std::multimap<size_t, uintptr_t>;
    struct FreeRange {
        size_t size;
        SizeIndex::iterator by_size;
    };
    using FreeRanges = std::map<uintptr_t, FreeRange>;

   public:
    MemoryRangeAllocator(std::string name, uintptr_t base, size_t capacity,
                         std::string endpoint, std::string protocol)
        : name_(std::move(name)),
          base_(base),
          capacity_(capacity),
          endpoint_(std::move(endpoint)),
          protocol_(std::move(protocol)) {
        if (!capacity_ || base_ > UINTPTR_MAX - capacity_)
            throw std::invalid_argument("invalid region");
        pages_.resize((capacity_ - 1) / kPageSpan + 1);
        AddFree(base_, capacity_);
    }
    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override {
        std::lock_guard lock(mu_);
        if (!size || faulted_) return nullptr;
        auto fit = by_size_.lower_bound(size);
        if (fit == by_size_.end()) return nullptr;
        return ReserveLocked(fit->second, size, free_.find(fit->second));
    }
    // offsets are relative to this registered region. Only a grant owned by
    // the current election term may be handed to AllocateInWindow.
    std::unique_ptr<AllocatedBuffer> AllocateInWindow(size_t first, size_t end,
                                                      size_t size) {
        std::lock_guard lock(mu_);
        if (faulted_ || !size || first >= end || end > capacity_) return nullptr;
        const uintptr_t limit = base_ + end, start = base_ + first;
        auto it = free_.upper_bound(start);
        if (it != free_.begin()) --it;
        for (; it != free_.end() && it->first < limit; ++it) {
            const auto lo = std::max(it->first, start);
            const auto hi = std::min(it->first + it->second.size, limit);
            if (hi > lo && size <= hi - lo)
                return ReserveLocked(lo, size, it);
        }
        return nullptr;
    }
    std::unique_ptr<AllocatedBuffer> Adopt(uintptr_t address, size_t size,
                                           uint64_t replica_id = 0) {
        std::lock_guard lock(mu_);
        if (faulted_ || !size || address < base_ ||
            address - base_ >= capacity_ ||
            size > capacity_ - (address - base_))
            return nullptr;
        if (auto retired = quarantine_.find(address);
            retired != quarantine_.end()) {
            if (!replica_id || retired->second.first != replica_id ||
                retired->second.second != size)
                return nullptr;
            if (!InsertAllocation(address, size, replica_id)) { faulted_ = true; return nullptr; }
            quarantine_.erase(retired);
            return std::make_unique<AllocatedBuffer>(
                shared_from_this(), reinterpret_cast<void*>(address), size);
        }
        auto next = free_.upper_bound(address);
        if (next == free_.begin()) return nullptr;
        auto it = std::prev(next);
        if (address - it->first > it->second.size ||
            size > it->second.size - (address - it->first))
            return nullptr;
        return ReserveLocked(address, size, it);
    }
    void deallocate(AllocatedBuffer* buffer) override {
        std::lock_guard lock(mu_);
        if (faulted_)
            return;  // retain uncertain space; a faulted replica cannot promote
        auto address = reinterpret_cast<uintptr_t>(buffer->data());
        Allocation* record = FindAllocation(address);
        if (!record || record->length != buffer->size()) {
            faulted_ = true;
            return;
        }
        auto size = record->length;
        if (record->pending_generation) {
            quarantine_.emplace(address, std::make_pair(record->pending_generation, size));
            EraseAllocation(address);
            return;
        }
        try {
            EraseAllocation(address);
            RecordDeallocation(size);
            auto next = free_.lower_bound(address);
            if (next != free_.begin()) {
                auto prev = std::prev(next);
                if (prev->first + prev->second.size == address) {
                    address = prev->first;
                    size += prev->second.size;
                    EraseFree(prev);
                }
            }
            if (next != free_.end() && address + size == next->first) {
                size += next->second.size;
                EraseFree(next);
            }
            AddFree(address, size);
        } catch (...) {
            faulted_ = true;
        }  // destructor path must not throw
    }
    size_t HaSlotSize() const {
        const size_t raw = 1 + (capacity_ - 1) / 64;
        return (1 + (raw - 1) / 4096) * 4096;
    }
    bool HasSpaceInWindow(size_t first, size_t end, size_t size) const {
        std::lock_guard lock(mu_);
        if (faulted_ || !size || first >= end || end > capacity_) return false;
        const auto lo = base_ + first, hi = base_ + end;
        auto it = free_.upper_bound(lo);
        if (it != free_.begin()) --it;
        for (; it != free_.end() && it->first < hi; ++it) {
            const auto a = std::max(it->first, lo),
                       b = std::min(it->first + it->second.size, hi);
            if (b > a && b - a >= size) return true;
        }
        return false;
    }
    bool HasUnsettledHaSlot(size_t first, size_t last) const {
        std::lock_guard lock(mu_);
        if (faulted_ || first > last || last >= uncertain_.size()) return true;
        for (size_t i = first; i <= last; ++i)
            if (uncertain_[i]) return true;
        return false;
    }
    bool Protect(uintptr_t address, uint64_t replica_id, bool pending) {
        std::lock_guard lock(mu_);
        Allocation* record = FindAllocation(address);
        if (!record || !replica_id) return false;
        if (record->pending_generation && record->pending_generation != replica_id)
            return false;
        auto& count = uncertain_[(address - base_) / HaSlotSize()];
        // A quarantined allocation retains its count across deallocate/Adopt.
        if (!record->pending_generation && pending) ++count;
        if (record->pending_generation && !pending) {
            if (!count) {
                faulted_ = true;
                return false;
            }
            --count;
        }
        record->pending_generation = pending ? replica_id : 0;
        return true;
    }
    size_t QuarantinedBytes() const {
        std::lock_guard lock(mu_);
        size_t n = 0;
        for (const auto& [address, record] : quarantine_) n += record.second;
        return n;
    }
    bool Healthy() const {
        std::lock_guard lock(mu_);
        return !faulted_;
    }
    size_t capacity() const override { return capacity_; }
    size_t size() const override { return GetUsageBytes(); }
    uintptr_t base() const override { return base_; }
    std::string getSegmentName() const override { return name_; }
    std::string getTransportEndpoint() const override { return endpoint_; }
    std::string getTransportProtocol() const override { return protocol_; }
    size_t getLargestFreeRegion() const override {
        std::lock_guard lock(mu_);
        return faulted_ || by_size_.empty() ? 0 : by_size_.rbegin()->first;
    }

   private:
    void AddFree(uintptr_t address, size_t size) {
        auto index = by_size_.emplace(size, address);
        if (!free_.emplace(address, FreeRange{size, index}).second)
            throw std::logic_error("duplicate free range");
    }
    void EraseFree(FreeRanges::iterator it) {
        by_size_.erase(it->second.by_size);
        free_.erase(it);
    }
    std::unique_ptr<AllocatedBuffer> ReserveLocked(uintptr_t address,
                                                   size_t size,
                                                   FreeRanges::iterator it) {
        const auto start = it->first, length = it->second.size;
        try {
            if (!InsertAllocation(address, size, 0))
                throw std::logic_error("duplicate allocation");
            if (address==start && size<length) {
                auto by_size=by_size_.extract(it->second.by_size);
                auto by_address=free_.extract(it);
                by_size.key()=length-size;
                by_size.mapped()=address+size;
                by_address.key()=address+size;
                by_address.mapped()=FreeRange{length-size,by_size_.insert(std::move(by_size))};
                if(!free_.insert(std::move(by_address)).inserted)
                    throw std::logic_error("duplicate free tail");
            } else {
                EraseFree(it);
                if (address > start) AddFree(start, address - start);
                if (address + size < start + length)
                    AddFree(address + size, start + length - address - size);
            }
            RecordAllocation(size);
            return std::make_unique<AllocatedBuffer>(
                shared_from_this(), reinterpret_cast<void*>(address), size);
        } catch (...) {
            faulted_ = true;
            throw;
        }
    }
    const std::string name_;
    const uintptr_t base_;
    const size_t capacity_;
    const std::string endpoint_, protocol_;
    mutable std::mutex mu_;
    FreeRanges free_;
    SizeIndex by_size_;
    // FreeRanges remains authoritative for interval overlap and quarantine.
    // Co-locate length and writer generation for every live allocation. An
    // aligned start uses one lazy page lookup; irregular starts use a hash map.
    struct Allocation { size_t length{}; uint64_t pending_generation{}; };
    static constexpr size_t kAlignment = 4096, kSlots = 1024;
    static constexpr size_t kPageSpan = kAlignment * kSlots;
    using Page = std::array<Allocation, kSlots>;
    std::vector<std::unique_ptr<Page>> pages_;
    std::unordered_map<uintptr_t, Allocation> irregular_;
    Allocation* FindAllocation(uintptr_t address) {
        if (address < base_ || address - base_ >= capacity_) return nullptr;
        auto offset = address - base_;
        if (offset % kAlignment) {
            auto it = irregular_.find(address);
            return it == irregular_.end() ? nullptr : &it->second;
        }
        auto& page = pages_[offset / kPageSpan];
        if (!page) return nullptr;
        auto& record = (*page)[offset % kPageSpan / kAlignment];
        return record.length ? &record : nullptr;
    }
    bool InsertAllocation(uintptr_t address, size_t length, uint64_t generation) {
        auto offset = address - base_;
        if (offset % kAlignment)
            return irregular_.emplace(address, Allocation{length,generation}).second;
        auto& page = pages_[offset / kPageSpan];
        if (!page) page = std::make_unique<Page>();
        auto& record = (*page)[offset % kPageSpan / kAlignment];
        if (record.length) return false;
        record = {length, generation};
        return true;
    }
    void EraseAllocation(uintptr_t address) {
        auto offset = address - base_;
        if (offset % kAlignment) irregular_.erase(address);
        else (*pages_[offset / kPageSpan])[offset % kPageSpan / kAlignment] = {};
    }
    std::map<uintptr_t, std::pair<uint64_t, size_t>> quarantine_;
    std::array<size_t, 64> uncertain_{};
    bool faulted_{false};
};
}  // namespace mooncake::memory_ha
