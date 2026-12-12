#pragma once
#include "memory_persistent_index.h"
#include <unordered_map>
namespace mooncake::memory_ha {
// The replica commit mutex serializes mutation and snapshot capture. A pinned
// baseline shares each bucket; live changes detach only the touched buckets.
class FlatImageIndex {
    struct Hash {
        size_t operator()(const IndexDigest& k) const noexcept {
            size_t v;
            std::memcpy(&v,k.data()+4,sizeof(v));
            return v;
        }
    };
    using Value=PersistentIndex::Value;
    struct Bucket {
        std::unordered_map<IndexDigest,Value,Hash> data;
        IndexDigest digest{};
    };
    std::vector<std::shared_ptr<Bucket>> buckets_{4096};
    size_t count_{};
    static size_t Slot(const IndexDigest& k) { return (size_t(k[0])<<4)|(k[1]>>4); }
    static void Toggle(IndexDigest& target,const IndexDigest& d) {
        for (size_t i=0;i<target.size();++i) target[i]^=d[i];
    }
public:
    Value Find(const IndexDigest& k) const {
        const auto& b=buckets_[Slot(k)];
        if (!b) return {};
        const auto it=b->data.find(k);
        return it==b->data.end()?Value{}:it->second;
    }
    void Set(const IndexDigest& k,Value value) {
        auto& b=buckets_[Slot(k)];
        if (!b) { if (!value) return; b=std::make_shared<Bucket>(); }
        else if (!b.unique()) b=std::make_shared<Bucket>(*b);
        auto it=b->data.find(k);
        if (it!=b->data.end()) {
            Toggle(b->digest,it->second->value_digest);
            if (!value) {b->data.erase(it);--count_;return;}
            it->second=value;
        } else if (value) {b->data.emplace(k,value);++count_;}
        if (value) Toggle(b->digest,value->value_digest);
    }
    // The enclosing commit mutex owns the directory. Within a fresh bulk
    // apply exactly one worker is assigned each bucket. Publish count only
    // after all workers have joined; baseline holders retain their COW bucket.
    static size_t Lane(const IndexDigest& k,size_t lanes) {return Slot(k)%lanes;}
    bool InsertFreshOwned(const IndexDigest& k,Value v) {
        auto& b=buckets_[Slot(k)];
        if(!b) b=std::make_shared<Bucket>();
        else if(!b.unique()) b=std::make_shared<Bucket>(*b);
        if(!b->data.emplace(k,v).second) return false;
        Toggle(b->digest,v->value_digest);
        return true;
    }
    void FinishFresh(size_t n){count_+=n;}
    size_t Count() const {return count_;}
    IndexDigest Digest() const {
        std::string bytes="MCFLAT01";
        for (const auto& b:buckets_) {
            const uint64_t n=b?b->data.size():0;
            for (unsigned i=0;i<8;++i) bytes.push_back(char(n>>(8*i)));
            const auto hash=b?b->digest:IndexDigest{};
            bytes.append(reinterpret_cast<const char*>(hash.data()),hash.size());
        }
        return IndexHash(bytes);
    }
    class Cursor {
        std::vector<std::shared_ptr<Bucket>> buckets_;
        size_t bucket_=0,pos_=0;
        std::vector<Value> sorted_;
        void NextBucket() {
            sorted_.clear();pos_=0;
            while (bucket_<buckets_.size()) {
                auto b=buckets_[bucket_++];
                if (!b || b->data.empty()) continue;
                for (const auto& item:b->data) sorted_.push_back(item.second);
                std::sort(sorted_.begin(),sorted_.end(),[](const Value& a,const Value& b){return a->key<b->key;});
                break;
            }
        }
    public:
        explicit Cursor(const FlatImageIndex& root):buckets_(root.buckets_) {NextBucket();}
        bool Empty() const {return sorted_.empty();}
        Value Next() {
            auto v=sorted_.at(pos_++);
            if (pos_==sorted_.size()) NextBucket();
            return v;
        }
    };
};
}

