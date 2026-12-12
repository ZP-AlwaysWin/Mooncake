#pragma once
#include "memory_flat_index.h"
#include "memory_mirror_image.h"
#include "volatile_commit.h"
#include <ylt/struct_pack.hpp>
#include <chrono>
#include <mutex>
namespace mooncake::memory_ha {
// Replica apply invokes this mirror while holding its commit mutex. Only
// committed records enter these immutable roots, including retired addresses.
class CommittedImageIndex {
   public:
    FlatImageIndex objects;
    PersistentIndex::Root quarantine;
    std::shared_ptr<const CatalogImage> catalog =
        std::make_shared<CatalogImage>();
    static IndexDigest ObjectKey(const ObjectImage& image) {
        return IndexHash(struct_pack::serialize<std::string>(
            std::make_pair(image.object.tenant_id, image.object.key)));
    }
    static IndexDigest QuarantineKey(const QuarantineImage& q) {
        return IndexHash(struct_pack::serialize<std::string>(
            std::make_pair(q.region.segment.id, q.address)));
    }
    static bool HasPendingRam(const ObjectImage& image) {
        return std::any_of(image.object.metadata.replicas.begin(),
                           image.object.metadata.replicas.end(), [](const auto& r) {
                               return r.status == ReplicaStatus::PROCESSING &&
                                      r.is_memory_replica();
                           });
    }
    bool Apply(const TransactionImage& tx,
               const PersistentIndex::SubmitPatch* submit = nullptr) {
        (void)submit;
        for (const auto& image : tx.objects) {
            auto key = ObjectKey(image);
            auto old = objects.Find(key);
            if (old && old->processing) {
                auto previous =
                    struct_pack::deserialize<ObjectImage>(old->payload);
                if (!previous) return false;
                for (const auto& r : previous->object.metadata.replicas) {
                    if (!r.is_memory_replica() ||
                        r.status != ReplicaStatus::PROCESSING)
                        continue;
                    bool retained =
                        !image.removed &&
                        std::any_of(
                            image.object.metadata.replicas.begin(),
                            image.object.metadata.replicas.end(),
                            [&](const auto& n) { return n.id == r.id; });
                    if (retained) continue;
                    const auto& d = r.get_memory_descriptor().buffer_descriptor;
                    for (const auto& region : catalog->regions)
                        if (region.segment.te_endpoint ==
                                d.transport_endpoint_ &&
                            d.buffer_address_ >= region.segment.base &&
                            d.buffer_address_ - region.segment.base <
                                region.segment.size) {
                            QuarantineImage q{region, d.buffer_address_,
                                              d.size_, r.id};
                            quarantine = PersistentIndex::Put(
                                quarantine, QuarantineKey(q),
                                struct_pack::serialize<std::string>(q));
                            break;
                        }
                }
            }
            if (image.removed)
                objects.Set(key,{});
            else {
                // Re-adoption by the SAME reservation supersedes its retired
                // record.
                for (const auto& r : image.object.metadata.replicas)
                    if (quarantine && r.is_memory_replica()) {
                        const auto& d =
                            r.get_memory_descriptor().buffer_descriptor;
                        for (const auto& region : tx.catalog.regions)
                            if (region.segment.te_endpoint ==
                                    d.transport_endpoint_ &&
                                d.buffer_address_ >= region.segment.base &&
                                d.buffer_address_ - region.segment.base <
                                    region.segment.size) {
                                QuarantineImage q{region, d.buffer_address_,
                                                  d.size_, r.id};
                                auto qkey = QuarantineKey(q);
                                auto prior =
                                    PersistentIndex::Find(quarantine, qkey);
                                if (prior) {
                                    auto saved = struct_pack::deserialize<
                                        QuarantineImage>(prior->payload);
                                    if (!saved || saved->replica_id != r.id ||
                                        saved->size != d.size_)
                                        return false;
                                    quarantine = PersistentIndex::Erase(
                                        quarantine, qkey);
                                }
                                break;
                            }
                    }
                bool pending = HasPendingRam(image);
                auto payload = struct_pack::serialize<std::string>(image);
                auto entry=std::make_shared<PersistentIndex::Entry>();
                entry->key=key;
                entry->value_digest=IndexHash(payload);
                entry->processing=pending;
                entry->payload=std::move(payload);
                objects.Set(key,std::move(entry));
            }
        }
        catalog = std::make_shared<CatalogImage>(tx.catalog);
        return true;
    }
};
struct BaselineHeader {
    bool ok{};
    uint64_t session{};
    CommitCursor cursor;
    CatalogImage catalog;
    uint64_t objects{}, quarantines{};
    std::string object_hash, quarantine_hash;
};
struct BaselineChunk {
    bool ok{};
    uint64_t session{}, offset{};
    bool done{};
    std::vector<std::string> objects, quarantines;
    std::string digest;
};
inline std::string ChunkDigest(const BaselineChunk& chunk) {
    return IndexHex(IndexHash(struct_pack::serialize<std::string>(
        std::make_tuple(chunk.session, chunk.offset, chunk.done, chunk.objects,
                        chunk.quarantines))));
}
// One bounded session per source. Chunk retry is idempotent; an old response
// cannot advance a receiver. Sessions expire rather than pinning memory
// forever.
class BaselineSource {
   public:
    BaselineSource(VolatileReplica& replica, CommittedImageIndex& index,
                   std::chrono::seconds timeout = std::chrono::seconds(300))
        : replica_(replica), index_(index), timeout_(timeout) {}
    std::function<void()> drain_projection;
    BaselineHeader Begin(std::string receiver = {}, std::string request = {}) {
        std::lock_guard lock(mu_);
        BaselineHeader header;
        if (receiver.size() > 64 || request.size() > 64 ||
            receiver.empty() != request.empty())
            return {};
        if (active_) {
            const bool live = std::chrono::steady_clock::now() < expires_;
            // A lost Begin response must not lock its caller out for the full
            // TTL.
            if (live && !receiver.empty() && receiver == receiver_ &&
                request == request_)
                return header_;
            if (live && (receiver.empty() || receiver != receiver_)) return {};
            // A new process incarnation of the same receiver replaces its
            // abandoned stream. Old chunks remain fenced by the monotonically
            // increasing session.
            replica_.ReleaseBaselinePin();
            objects_.reset();
            quarantine_.reset();
            active_ = false;
            last_ = {};
        }
        CommittedImageIndex snapshot;
        bool captured = replica_.CaptureBaseline([&](const auto& cursor) {
            if (drain_projection) drain_projection();
            snapshot = index_;
            header.cursor = cursor;
        });
        if (!captured) return {};
        // Hash and walk retained roots outside the commit mutex. The
        // baseline pin preserves the corresponding sequence and its tail.
        header = {true, ++session_, header.cursor, *snapshot.catalog,
                  snapshot.objects.Count(),
                  PersistentIndex::Count(snapshot.quarantine),
                  IndexHex(snapshot.objects.Digest()),
                  IndexHex(PersistentIndex::Digest(snapshot.quarantine))};
        objects_ = std::make_unique<FlatImageIndex::Cursor>(snapshot.objects);
        quarantine_ =
            std::make_unique<PersistentIndex::Cursor>(snapshot.quarantine);
        pinned_sequence_ = header.cursor.sequence;
        receiver_ = std::move(receiver);
        request_ = std::move(request);
        header_ = header;
        offset_ = 0;
        active_ = true;
        expires_ = std::chrono::steady_clock::now() + timeout_;
        last_ = {};
        return header;
    }
    BaselineChunk Read(uint64_t session, uint64_t offset) {
        std::lock_guard lock(mu_);
        if (!active_ || session != session_ ||
            std::chrono::steady_clock::now() >= expires_ ||
            !replica_.BaselinePinned(pinned_sequence_))
            return {};
        if (last_.ok && last_.offset == offset) return last_;
        if (offset != offset_) return {};
        BaselineChunk chunk;
        chunk.ok = true;
        chunk.session = session;
        chunk.offset = offset;
        constexpr size_t max_entries = 2048;
        size_t bytes = 0;
        while (!objects_->Empty() && chunk.objects.size() < max_entries &&
               bytes < 1024 * 1024) {
            auto entry = objects_->Next();
            bytes += entry->payload.size();
            chunk.objects.push_back(entry->payload);
        }
        if (objects_->Empty())
            while (!quarantine_->Empty() && chunk.objects.size() + chunk.quarantines.size() < max_entries &&
                   bytes < 1024 * 1024) {
                auto entry = quarantine_->Next();
                bytes += entry->payload.size();
                chunk.quarantines.push_back(entry->payload);
            }
        chunk.done = objects_->Empty() && quarantine_->Empty();
        chunk.digest = ChunkDigest(chunk);
        offset_ += chunk.objects.size() + chunk.quarantines.size();
        last_ = chunk;
        return chunk;
    }
    bool End(uint64_t session) {
        std::lock_guard lock(mu_);
        if (session != session_) return false;
        active_ = false;
        replica_.ReleaseBaselinePin();
        objects_.reset();
        quarantine_.reset();
        last_ = {};
        return true;
    }

   private:
    VolatileReplica& replica_;
    CommittedImageIndex& index_;
    std::mutex mu_;
    bool active_{};
    uint64_t session_{}, offset_{}, pinned_sequence_{};
    std::string receiver_, request_;
    BaselineHeader header_;
    std::chrono::seconds timeout_;
    std::chrono::steady_clock::time_point expires_{};
    std::unique_ptr<FlatImageIndex::Cursor> objects_;
    std::unique_ptr<PersistentIndex::Cursor> quarantine_;
    BaselineChunk last_;
};
}  // namespace mooncake::memory_ha
