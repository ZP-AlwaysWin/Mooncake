#pragma once
#include "master_service.h"
#include "memory_bootstrap.h"
#include <unordered_set>
#include <string_view>
#include <atomic>
#include <exception>
#include <iostream>

namespace mooncake::memory_ha {
// The enclosing VolatileReplica commit mutex orders frames and protects index.
// Only distinct objects within ONE frame may apply in parallel. Catalog changes
// precede every object; no ACK or index root update occurs until all workers
// join.
class NativeImageApplier {
   public:
    explicit NativeImageApplier(MasterService& target, size_t workers = 4)
        : target_(target), workers_(workers), executor_(workers) {}
    uint64_t CompletionCount() const { return completion_count_.load(); }
    template<class PriorIndex>
    bool Apply(const TransactionImage& tx, const PriorIndex& index,bool known_new=false) {
        auto topology=struct_pack::serialize<std::string>(tx.catalog.regions,tx.catalog.disks);
        bool same=last_topology_ && *last_topology_==topology;
        if (!(same ? target_.AdvanceMirrorFloor(tx.catalog) : target_.ApplyMemoryCatalog(tx.catalog))) {
            std::cerr << "NATIVE_CATALOG_APPLY_FAILED lifecycle="
                      << int(target_.GetRestoreLifecycleState())
                      << " regions=" << tx.catalog.regions.size()
                      << " disks=" << tx.catalog.disks.size() << std::endl;
            return false;
        }
        last_topology_=std::move(topology);
        bool unique = true;
        if (!known_new) {
            std::unordered_set<std::string_view> seen;
            seen.reserve(tx.objects.size());
            for (const auto& image:tx.objects)
                unique=seen.insert(image.object.key).second && unique;
        }
        const PersistentIndex::Value empty;
        auto prior = [&](size_t i) -> PersistentIndex::Value {
            if (known_new) return empty;
            if constexpr (requires { index.objects.entries.at(i); }) {
                return index.objects.entries.at(i);
            } else {
                return index.objects.Find(CommittedImageIndex::ObjectKey(tx.objects.at(i)));
            }
        };
        if (!unique) {
            // A later state of the same key must not compare against the OLD
            // committed root and incorrectly take a lease-only shortcut.
            for (const auto& image : tx.objects)
                if (!target_.ApplyMemoryMirrorImage(image)) return false;
            return true;
        }
        if (workers_ == 1 || tx.objects.size() < 32) {
            for (size_t i=0;i<tx.objects.size();++i)
                if (!ApplyOne(tx.objects[i], prior(i))) return false;
            return true;
        }
        std::vector<std::future<CommitResult>> futures;
        std::exception_ptr failure;
        try {
            for (size_t lane = 0; lane < workers_; ++lane)
                futures.push_back(executor_.Submit([&, lane] {
                    for (size_t i = lane; i < tx.objects.size(); i += workers_)
                        if (!ApplyOne(tx.objects[i], prior(i)))
                            return CommitResult::NotReady;
                    return CommitResult::Ok;
                }));
        } catch (...) {
            failure = std::current_exception();
        }
        bool ok = true;
        // Even an exception must join already submitted work before tx/index
        // references can leave scope. Partial apply is never acknowledged.
        for (auto& future : futures) {
            try {
                ok = future.get() == CommitResult::Ok && ok;
            } catch (...) {
                if (!failure) failure = std::current_exception();
            }
        }
        if (failure) std::rethrow_exception(failure);
        return ok;
    }

   private:
    bool ApplyOne(const ObjectImage& image, const PersistentIndex::Value& old) {
        bool lease_only = false, completion_only = false;
        if (!image.removed) {
            if (old) {
                auto prior =
                    struct_pack::deserialize<ObjectImage>(old->payload);
                if (!prior) return false;
                completion_only = IsMemoryCompletionUpdate(*prior, image);
                if (!completion_only && prior->processing == image.processing) {
                    prior->read_deadline_ms = image.read_deadline_ms;
                    prior->captured_ms = image.captured_ms;
                    lease_only = struct_pack::serialize<std::string>(*prior) ==
                                 struct_pack::serialize<std::string>(image);
                }
            }
        }
        if (lease_only) return bool(target_.ApplyMemoryReadLease(image));
        const auto result =
            target_.ApplyMemoryMirrorImage(image, completion_only);
        if (!result)
            std::cerr << "NATIVE_OBJECT_APPLY_FAILED key=" << image.object.key
                      << " error=" << int(result.error())
                      << " completion=" << completion_only
                      << " removed=" << image.removed
                      << " offload=" << bool(image.offload) << std::endl;
        if (result && completion_only) ++completion_count_;
        return bool(result);
    }
    std::optional<std::string> last_topology_;
    MasterService& target_;
    const size_t workers_;
    ReplicaExecutor executor_;
    std::atomic<uint64_t> completion_count_{0};
};
}  // namespace mooncake::memory_ha
