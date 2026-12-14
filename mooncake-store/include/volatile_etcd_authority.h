#pragma once
#include "volatile_commit.h"
#include "memory_persistent_index.h"
#include <limits>
#include "ha/kv/ha_kv_backend_factory.h"
#include "etcd_helper.h"
#include <openssl/sha.h>
#include <ylt/struct_pack.hpp>

namespace mooncake::memory_ha {
inline std::string FrameDigest(const CommitFrame& frame) {
    // Length-prefixed canonical fields; do not hash the digest into itself.
    auto encoded = struct_pack::serialize(
        frame.previous, frame.next.generation, frame.next.sequence,
        frame.next.producer_term, frame.payload);
    return IndexHex(
        IndexHash(std::string_view(encoded.data(), encoded.size())));
}
class EtcdCommitAuthority final : public CommitAuthority {
   public:
    explicit EtcdCommitAuthority(const ha::HABackendSpec& spec)
        : leader_key_("mooncake-store/" + spec.cluster_namespace +
                      "/master_view"),
          cursor_key_("/memory_ha/" + spec.cluster_namespace +
                      "/commit_cursor") {
        if (spec.cluster_namespace.empty() ||
            spec.cluster_namespace.find('/') != std::string::npos)
            throw std::invalid_argument(
                "memory HA requires an explicit simple cluster namespace");
        auto backend = CreateHaKvBackend(spec);
        if (!backend) throw std::runtime_error("cannot connect HA authority");
        backend_ = *backend;
    }
    // Only at startup. Never rewrite an established three-voter mapping, even
    // when the outcome of the create transaction is unknown to this process.
    bool CheckMembership(const std::string& membership) {
        const auto key = cursor_key_ + "_membership_v1";
        KvTxn txn;
        txn.compares.push_back({key, KvCompareKind::kKeyNotExists, "", 0});
        txn.puts.push_back({key, membership});
        if (backend_->TxnWithResult(txn).status == KvWriteStatus::kCommitted)
            return true;
        std::string saved;
        return backend_->Get(key, saved) == ErrorCode::OK && saved == membership;
    }
    CommitResult InitializeEmptyGeneration(const std::string& generation) {
        if (generation.empty()) return CommitResult::Invalid;
        CommitCursor initial{generation, 0, 0, ""};
        KvTxn txn;
        txn.compares.push_back(
            {cursor_key_, KvCompareKind::kKeyNotExists, "", 0});
        txn.puts.push_back({cursor_key_, Encode(initial)});
        auto result = backend_->TxnWithResult(txn);
        if (result.status == KvWriteStatus::kCommitted) return CommitResult::Ok;
        // Do not reset somebody else's nonempty generation on startup.
        auto current = ReadCommitted();
        return current && current->sequence == 0 &&
                       current->generation == generation
                   ? CommitResult::Duplicate
                   : CommitResult::NotReady;
    }
    using Owners = std::array<uint64_t, 64>;
    bool LoadOwners(const std::string& id, Owners& owners) {
        const auto key = cursor_key_ + "_window_owners/" + id;
        std::string bytes;
        EtcdRevisionId revision{};
        const auto rc =
            EtcdHelper::Get(key.data(), key.size(), bytes, revision);
        if (rc == ErrorCode::ETCD_KEY_NOT_EXIST) {
            owners.fill(0);
            return true;
        }
        if (rc != ErrorCode::OK) return false;
        auto decoded = struct_pack::deserialize<Owners>(bytes);
        if (!decoded) return false;
        owners = *decoded;
        return true;
    }
    bool ChangeOwners(const std::string& id, Owners& owners, size_t f, size_t l,
                      uint64_t from, uint64_t to, uint64_t epoch) {
        if (!epoch || f > l || l >= owners.size()) return false;
        const auto key = cursor_key_ + "_window_owners/" + id;
        const auto original = owners;
        Owners next = original;
        for (size_t i = f; i <= l; ++i) {
            if (original[i] != from) return false;
            next[i] = to;
        }
        KvTxn txn;
        txn.compares.push_back({leader_key_,
                                KvCompareKind::kCreateRevisionEquals, "",
                                static_cast<EtcdRevisionId>(epoch)});
        // A zero table is represented only by a missing key or by an explicit
        // zero table. Compare the observed MVCC revision to cover both.
        if (original != Owners{}) {
            txn.compares.push_back(
                {key, KvCompareKind::kValueEquals,
                 struct_pack::serialize<std::string>(original), 0});
        } else {
            std::string bytes;
            EtcdRevisionId rev{};
            auto rc = EtcdHelper::Get(key.data(), key.size(), bytes, rev);
            if (rc == ErrorCode::ETCD_KEY_NOT_EXIST)
                txn.compares.push_back(
                    {key, KvCompareKind::kKeyNotExists, "", 0});
            else if (rc == ErrorCode::OK &&
                     bytes == struct_pack::serialize<std::string>(original))
                txn.compares.push_back(
                    {key, KvCompareKind::kValueEquals, bytes, 0});
            else
                return false;
        }
        txn.puts.push_back({key, struct_pack::serialize<std::string>(next)});
        if (backend_->TxnWithResult(txn).status != KvWriteStatus::kCommitted)
            return false;
        owners = next;
        return true;
    }
    using Window = std::pair<uint64_t,uint64_t>;
    std::optional<Window> Grant(const std::string& identity, uint64_t capacity,
                                uint64_t need, uint64_t term, bool reserve_for_successor = false,
                                std::optional<uint64_t>* unissued = nullptr) {
        if (unissued) unissued->reset();
        if (!term || !need || need > capacity) return {};
        const auto key = cursor_key_ + "_address_grants/" + identity;
        std::string prior;
        EtcdRevisionId rev{};
        const auto rc = EtcdHelper::Get(key.data(),key.size(),prior,rev);
        uint64_t begin = 0;
        if (rc == ErrorCode::OK) {
            auto state = struct_pack::deserialize<Window>(prior);
            if (!state || state->first != capacity) return {};
            begin = state->second;
        } else if (rc != ErrorCode::ETCD_KEY_NOT_EXIST) return {};
        // A grant that was returned before a leader died can still be the
        // target of a delayed RDMA WRITE. A successor must not recycle it.
        // Keep the last 1/16 of a new segment unissued in the first term.
        // Install the first-term marker atomically with its first grant.
        KvTxn txn;
        uint64_t limit = capacity;
        if (reserve_for_successor) {
            const auto origin_key = key + "/initial-term";
            std::string origin;
            EtcdRevisionId origin_rev{};
            auto result = EtcdHelper::Get(origin_key.data(), origin_key.size(),
                                          origin, origin_rev);
            if (result == ErrorCode::ETCD_KEY_NOT_EXIST) {
                if (begin != 0) return {};  // unknown grant history
                origin = std::to_string(term);
                txn.compares.push_back({origin_key, KvCompareKind::kKeyNotExists, "", 0});
                txn.puts.push_back({origin_key, origin});
            } else if (result != ErrorCode::OK) {
                return {};
            }
            if (origin == std::to_string(term)) limit -= capacity / 16;
        }
        if (begin > limit) return {};
        if (need > limit - begin) {
            if (unissued) *unissued = limit - begin;
            return {};
        }
        const auto end = begin + std::min(limit - begin,
                                          std::max<uint64_t>(need, 64ULL << 20));
        txn.compares.push_back({leader_key_, KvCompareKind::kCreateRevisionEquals,
                                 "",static_cast<EtcdRevisionId>(term)});
        txn.compares.push_back({key,rc == ErrorCode::OK ? KvCompareKind::kValueEquals :
                                 KvCompareKind::kKeyNotExists,prior,0});
        txn.puts.push_back({key,struct_pack::serialize<std::string>(Window{capacity,end})});
        if (backend_->TxnWithResult(txn).status != KvWriteStatus::kCommitted) return {};
        if (unissued) *unissued = limit - end;
        return Window{begin,end};
    }
    bool LoadDiskGenerations(std::unordered_map<std::string,std::string>& output) {
        const auto prefix = cursor_key_ + "_ssd_generations/";
        const auto end = cursor_key_ + "_ssd_generations0";
        std::string first = prefix;
        for (;;) {
            std::vector<KvPair> rows;
            if (backend_->Range(first, end, 256, rows) != ErrorCode::OK) return false;
            if (rows.empty()) return true;
            for (const auto& row : rows) {
                if (!row.key.starts_with(prefix) || row.value.empty()) return false;
                output.emplace(row.key.substr(prefix.size()), row.value);
            }
            first = rows.back().key;
            first.push_back(char(0));
        }
    }
    bool RetireDiskGeneration(const std::string& scoped_key,
                              const std::string& generation, uint64_t epoch) {
        KvTxn txn;
        txn.compares.push_back({leader_key_, KvCompareKind::kCreateRevisionEquals,
                                "", static_cast<EtcdRevisionId>(epoch)});
        txn.puts.push_back({cursor_key_ + "_ssd_generations/" + scoped_key, generation});
        return backend_->TxnWithResult(txn).status == KvWriteStatus::kCommitted;
    }
    bool ElectionKeyAbsent() {
        std::string value;
        EtcdRevisionId revision = 0;
        return EtcdHelper::Get(leader_key_.data(), leader_key_.size(), value,
                               revision) == ErrorCode::ETCD_KEY_NOT_EXIST;
    }
    FenceResult CheckLeader(uint64_t term) override {
        std::string value;
        EtcdRevisionId revision = 0;
        auto rc = EtcdHelper::Get(leader_key_.data(), leader_key_.size(), value,
                                  revision);
        if (rc == ErrorCode::ETCD_KEY_NOT_EXIST) return FenceResult::Stale;
        if (rc != ErrorCode::OK) return FenceResult::Unavailable;
        return revision > 0 && term == static_cast<uint64_t>(revision)
                   ? FenceResult::Valid
                   : FenceResult::Stale;
    }
    std::optional<CommitCursor> ReadCommitted() override {
        std::string bytes;
        if (backend_->Get(cursor_key_, bytes) != ErrorCode::OK)
            return std::nullopt;
        auto decoded = struct_pack::deserialize<CommitCursor>(bytes);
        if (!decoded) return std::nullopt;
        return *decoded;
    }
    CasResult CompareAndCommit(const CommitFrame& frame) override {
        if (!frame.next.producer_term ||
            frame.next.producer_term >
                static_cast<uint64_t>(
                    std::numeric_limits<EtcdRevisionId>::max()) ||
            frame.next.digest != FrameDigest(frame))
            return CasResult::Rejected;
        KvTxn txn;
        txn.compares.push_back(
            {leader_key_, KvCompareKind::kCreateRevisionEquals, "",
             static_cast<EtcdRevisionId>(frame.next.producer_term)});
        txn.compares.push_back({cursor_key_, KvCompareKind::kValueEquals,
                                Encode(frame.previous), 0});
        txn.puts.push_back({cursor_key_, Encode(frame.next)});
        auto result = backend_->TxnWithResult(txn);
        if (result.status == KvWriteStatus::kCommitted)
            return CasResult::Committed;
        if (result.status == KvWriteStatus::kCompareFailed)
            return CasResult::Rejected;
        return CasResult::Unknown;
    }

   private:
    static std::string Encode(const CommitCursor& cursor) {
        auto bytes = struct_pack::serialize(cursor);
        return {bytes.begin(), bytes.end()};
    }
    std::string leader_key_, cursor_key_;
    std::shared_ptr<HaKvBackend> backend_;
};
}  // namespace mooncake::memory_ha
