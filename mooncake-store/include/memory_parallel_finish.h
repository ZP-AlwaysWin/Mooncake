#pragma once
#include "memory_mirror_image.h"
#include "memory_fresh_scope.h"
#include <array>
#include <atomic>
#include <functional>
#include <shared_mutex>
#include <mutex>
#include <algorithm>
#include <unordered_set>
namespace mooncake::memory_ha {
// Completion never allocates another RAM address. Hold the shared admission
// lock across validation, mutation and enqueue; starts, evictions, mounts,
// disk reports and all unclassified operations take exclusive admission.
inline std::shared_mutex finish_admission;
inline std::array<std::mutex,1048576> finish_stripes;
inline std::function<bool(std::vector<ObjectImage>&)> finish_commit;
inline std::function<bool()> finish_leader;
inline std::atomic<uint64_t> parallel_finishes{};
inline std::atomic<uint64_t> direct_reads{};
inline std::function<bool()> finish_covered_read;
class FinishBatch {
    std::shared_lock<std::shared_mutex> admitted_{finish_admission};
    std::vector<std::unique_lock<std::mutex>> locked_;
    bool armed_=true;
    std::unordered_set<std::string_view> keys_; // borrows RPC arguments until the outer handler returns
    std::string tenant_;
    std::vector<ObjectImage> pending_;
public:
    static inline thread_local FinishBatch* current=nullptr;
    template<class Objects>
    FinishBatch(const Objects& objects,const std::string& tenant):tenant_(tenant) {
        if (current || !finish_leader()) std::_Exit(70);
        std::vector<size_t> stripes;
        stripes.reserve(objects.size());
        keys_.reserve(objects.size());pending_.reserve(objects.size());
        locked_.reserve(objects.size());
        for (const auto& o:objects) {
            const auto& key=[&]() -> const std::string& {
                if constexpr(requires {o.key;}) return o.key;
                else return o;
            }();
            keys_.insert(key);
            stripes.push_back(std::hash<std::string>{}(key)%finish_stripes.size());
        }
        std::sort(stripes.begin(),stripes.end());
        stripes.erase(std::unique(stripes.begin(),stripes.end()),stripes.end());
        for (auto i:stripes) locked_.emplace_back(finish_stripes[i]);
        current=this;
    }
    void CancelBeforeMutation() {
        if (!pending_.empty()) std::_Exit(70);
        armed_=false;
    }
    // A non-fresh key is retried after releasing parallel admission, before
    // the caller sees a result. No cleanup or mutation has occurred on it.
    bool only_fresh=false;
    std::vector<std::string> deferred;
    bool Distinct(size_t count) const {return keys_.size()==count;}
    void Record(ObjectImage image) {
        if (image.object.tenant_id!=tenant_ || !keys_.contains(image.object.key)) std::_Exit(70);
        pending_.push_back(std::move(image));
        // Batch scope covers up to 128 requested keys. Publish the usual one image per
        // key after native object guards release; retain a bound for exceptional paths.
        if (pending_.size()==512) Flush();
    }
    void Flush() { if (!finish_commit(pending_)) std::_Exit(70);pending_.clear(); }
    ~FinishBatch() {
        if (std::uncaught_exceptions()) std::_Exit(70);
        if (armed_) {Flush();++parallel_finishes;}
        current=nullptr;
    }
};
}
