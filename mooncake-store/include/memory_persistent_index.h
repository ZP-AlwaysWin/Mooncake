#pragma once
#include <array>
#include <cstring>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include <stdexcept>
#include <openssl/sha.h>
#include <openssl/evp.h>
#include <string_view>
#include <algorithm>
#include <map>
namespace mooncake::memory_ha {
using IndexDigest = std::array<unsigned char, 32>;
inline IndexDigest IndexHash(std::string_view bytes) {
    struct Context {
        EVP_MD_CTX* value = EVP_MD_CTX_new();
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
        EVP_MD* algorithm = EVP_MD_fetch(nullptr, "SHA256", nullptr);
#else
        const EVP_MD* algorithm = EVP_sha256();
#endif
        Context() {
            if (!value || !algorithm) {
                EVP_MD_CTX_free(value);
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
                EVP_MD_free(algorithm);
#endif
                throw std::bad_alloc();
            }
        }
        ~Context() {
            EVP_MD_CTX_free(value);
#if OPENSSL_VERSION_NUMBER >= 0x30000000L
            EVP_MD_free(algorithm);
#endif
        }
    };
    thread_local Context context;
    IndexDigest digest{};
    unsigned int length = 0;
    if (EVP_DigestInit_ex(context.value, context.algorithm, nullptr) != 1 ||
        EVP_DigestUpdate(context.value, bytes.data(), bytes.size()) != 1 ||
        EVP_DigestFinal_ex(context.value, digest.data(), &length) != 1 ||
        length != digest.size())
        throw std::runtime_error("SHA256 failed");
    return digest;
}
inline std::string IndexHex(const IndexDigest& d) {
    static constexpr char h[] = "0123456789abcdef";
    std::string s;
    for (auto b : d) {
        s += h[b >> 4];
        s += h[b & 15];
    }
    return s;
}
// A deterministic persistent treap. A snapshot retains ONE root in O(1);
// updates copy only their search path. Snapshot creation never walks all keys
// or blocks the live writer for an O(N) copy.
class PersistentIndex {
   public:
    struct Entry {
        IndexDigest key{}, value_digest{}, priority{};
        std::string payload;
        bool processing{};
    };
    struct Node;
    using Root = std::shared_ptr<const Node>;
    using Value = std::shared_ptr<const Entry>;
    struct Node {
        Value value;
        Root left, right;
        uint64_t count{};
        Node(Value v, Root l, Root r, bool deferred = false)
            : value(std::move(v)), left(std::move(l)), right(std::move(r)) {
            if (!deferred) FinalizeCount();
        }
        void FinalizeCount() {
            count = 1 + Count(left) + Count(right);
        }
        const IndexDigest& Hash() const {
            // Published nodes are immutable. Only bootstrap consumes the
            // Merkle digest; obsolete paths can die without being hashed.
            std::call_once(hash_once_, [this] {
                std::array<IndexDigest, 4> data{
                    value->key, value->value_digest, Digest(left), Digest(right)};
                static_assert(sizeof(data) == 128);
                digest_ = IndexHash(std::string_view(
                    reinterpret_cast<const char*>(data.data()), sizeof(data)));
            });
            return digest_;
        }

       private:
        mutable std::once_flag hash_once_;
        mutable IndexDigest digest_{};
    };
    static uint64_t Count(const Root& root) { return root ? root->count : 0; }
    static IndexDigest Digest(const Root& root) {
        return root ? root->Hash() : IndexDigest{};
    }
    static Value Find(const Root& root, const IndexDigest& key) {
        // The caller retains the root for this lookup. Child ownership does
        // not change so descent needs no shared-pointer reference counts.
        const auto* node = root.get();
        while (node) {
            if (key == node->value->key) return node->value;
            node = (key < node->value->key ? node->left : node->right).get();
        }
        return {};
    }
    static Value MakeValue(IndexDigest key, std::string payload,
                           bool processing = false) {
        auto value = std::make_shared<Entry>();
        value->key = key;
        value->priority = Priority(key);
        value->value_digest = IndexHash(payload);
        value->payload = std::move(payload);
        value->processing = processing;
        return value;
    }
    static Value ReplaceValue(const Value& previous, std::string payload,
                              bool processing) {
        auto value = std::make_shared<Entry>();
        value->key = previous->key;
        value->priority = previous->priority;
        value->value_digest = IndexHash(payload);
        value->payload = std::move(payload);
        value->processing = processing;
        return value;
    }
    static Root Put(const Root& root, IndexDigest key, std::string payload,
                    bool processing = false) {
        return Insert(root, MakeValue(key, std::move(payload), processing), 0);
    }
    // Mutations are collapsed ONLY after the caller has processed every
    // intermediate reservation transition. Null values mean deletion. Copy
    // shared ancestor paths once per transaction; retained baseline roots are
    // immutable and keep their original Merkle digest.
    using Changes = std::map<IndexDigest, Value>;
    using SubmitPatch = std::function<void(std::function<void()>)>;
    static Root ApplyBatch(const Root& root, const Changes& changes,
                           const SubmitPatch* submit = nullptr) {
        std::vector<std::pair<IndexDigest, Value>> ordered(changes.begin(),
                                                           changes.end());
        for (const auto& [key, value] : ordered)
            if (value && key != value->key)
                throw std::invalid_argument("batch index key mismatch");
        return ApplyOrdered(root, ordered.begin(), ordered.end(), 0, submit);
    }
    static Root Erase(const Root& root, const IndexDigest& key) {
        return EraseAt(root, key, 0);
    }
    // Baselines arrive in increasing key order. Build their Cartesian tree in
    // O(N), retaining only its right spine while construction is incomplete.
    // No partially mutable root escapes; Finish returns the immutable tree.
    class SortedBuilder {
       public:
        void Append(IndexDigest key, std::string payload,
                    bool processing = false) {
            if (finished_ || (previous_ && !(*previous_ < key)))
                throw std::invalid_argument("unordered baseline keys");
            auto value = std::make_shared<Entry>();
            value->key = key;
            value->priority = Priority(key);
            value->value_digest = IndexHash(payload);
            value->payload = std::move(payload);
            value->processing = processing;
            auto node =
                std::make_shared<Node>(std::move(value), Root{}, Root{}, true);
            Root last;
            while (!spine_.empty() &&
                   Higher(node->value, spine_.back()->value)) {
                spine_.back()->FinalizeCount();
                spine_.back()->Hash();
                last = spine_.back();
                spine_.pop_back();
            }
            node->left = std::move(last);
            if (spine_.empty())
                root_ = node;
            else
                spine_.back()->right = node;
            spine_.push_back(node);
            previous_ = key;
            if (spine_.size() > 256)
                throw std::runtime_error("baseline tree depth limit");
        }
        Root Finish() {
            if (finished_) throw std::logic_error("baseline already finalized");
            while (!spine_.empty()) {
                spine_.back()->FinalizeCount();
                spine_.back()->Hash();
                spine_.pop_back();
            }
            finished_ = true;
            return std::move(root_);
        }

       private:
        Root root_;
        std::vector<std::shared_ptr<Node>> spine_;
        std::optional<IndexDigest> previous_;
        bool finished_ = false;
    };
    class Cursor {
       public:
        explicit Cursor(Root root) : root_(std::move(root)) { Descend(root_); }
        bool Empty() const { return stack_.empty(); }
        Value Next() {
            if (Empty()) return {};
            auto node = stack_.back();
            stack_.pop_back();
            Descend(node->right);
            return node->value;
        }

       private:
        void Descend(Root node) {
            while (node) {
                stack_.push_back(node);
                node = node->left;
            }
        }
        Root root_;
        std::vector<Root> stack_;
    };

   private:
    // A separate hash-derived priority keeps sorted keys from degenerating into
    // a chain. Tie-breaking uses the full key, so replicas have the same shape.
    static IndexDigest Priority(const IndexDigest& key) {
        std::array<char, 40> bytes{};
        std::memcpy(bytes.data(), "priority", 8);
        std::memcpy(bytes.data() + 8, key.data(), 32);
        return IndexHash(std::string_view(bytes.data(), bytes.size()));
    }
    static bool Higher(const Value& a, const Value& b) {
        const auto& pa = a->priority;
        const auto& pb = b->priority;
        return pa != pb ? pa > pb : a->key > b->key;
    }
    static Root Make(Value v, Root l, Root r) {
        return std::make_shared<Node>(std::move(v), std::move(l), std::move(r));
    }
    static void Bound(size_t depth) {
        if (depth > 256)
            throw std::runtime_error("persistent index depth limit");
    }
    static Root Insert(const Root& root, Value value, size_t depth) {
        Bound(depth);
        if (!root) return Make(std::move(value), {}, {});
        if (value->key == root->value->key)
            return Make(std::move(value), root->left, root->right);
        if (value->key < root->value->key) {
            auto left = Insert(root->left, value, depth + 1);
            if (Higher(left->value, root->value))
                return Make(left->value, left->left,
                            Make(root->value, left->right, root->right));
            return Make(root->value, left, root->right);
        }
        auto right = Insert(root->right, value, depth + 1);
        if (Higher(right->value, root->value))
            return Make(right->value,
                        Make(root->value, root->left, right->left),
                        right->right);
        return Make(root->value, root->left, right);
    }
    static Root Merge(const Root& a, const Root& b, size_t depth) {
        Bound(depth);
        if (!a) return b;
        if (!b) return a;
        if (Higher(a->value, b->value))
            return Make(a->value, a->left, Merge(a->right, b, depth + 1));
        return Make(b->value, Merge(a, b->left, depth + 1), b->right);
    }
    using ChangeIterator =
        std::vector<std::pair<IndexDigest, Value>>::const_iterator;
    static Root JoinValue(const Root& left, Value value, const Root& right,
                          size_t depth) {
        Bound(depth);
        const bool lift_left = left && Higher(left->value, value);
        const bool lift_right = right && Higher(right->value, value);
        if (!lift_left && !lift_right) return Make(value, left, right);
        if (lift_left && (!lift_right || Higher(left->value, right->value)))
            return Make(left->value, left->left,
                        JoinValue(left->right, value, right, depth + 1));
        return Make(right->value,
                    JoinValue(left, value, right->left, depth + 1),
                    right->right);
    }
    static Root ApplyOrdered(const Root& root, ChangeIterator begin,
                             ChangeIterator end, size_t depth,
                             const SubmitPatch* submit) {
        Bound(depth);
        if (begin == end) return root;
        if (!root) {
            Root result;
            for (auto it = begin; it != end; ++it)
                if (it->second) result = Insert(result, it->second, 0);
            return result;
        }
        auto split = std::lower_bound(begin, end, root->value->key,
                                      [](const auto& change, const auto& key) {
                                          return change.first < key;
                                      });
        const bool replace = split != end && split->first == root->value->key;
        auto value = replace ? split->second : root->value;
        const auto right_begin = replace ? split + 1 : split;
        const auto left_count = split - begin;
        const auto right_count = end - right_begin;
        Root left, right;
        // Each frame can submit at most one task. Both branches use the
        // existing ordered patch and rejoin in the original canonical shape.
        if (submit && end - begin >= 64 &&
            std::min(left_count, right_count) >= 16) {
            auto task = std::make_shared<std::packaged_task<Root()>>(
                [branch = root->left, begin, split, depth] {
                    return ApplyOrdered(branch, begin, split, depth + 1, nullptr);
                });
            auto result = task->get_future();
            (*submit)([task] { (*task)(); });
            try {
                right = ApplyOrdered(root->right, right_begin, end, depth + 1,
                                     nullptr);
            } catch (...) {
                result.wait();  // The task still references the ordered changes.
                throw;
            }
            left = result.get();
        } else {
            left = ApplyOrdered(root->left, begin, split, depth + 1,
                                left_count >= right_count ? submit : nullptr);
            right = ApplyOrdered(root->right, right_begin, end, depth + 1,
                                 left_count < right_count ? submit : nullptr);
        }
        if (!value) return Merge(left, right, depth + 1);
        if (value == root->value && left == root->left && right == root->right)
            return root;
        return JoinValue(left, std::move(value), right, depth);
    }
    static Root EraseAt(const Root& root, const IndexDigest& key,
                        size_t depth) {
        Bound(depth);
        if (!root) return {};
        if (key == root->value->key)
            return Merge(root->left, root->right, depth + 1);
        if (key < root->value->key)
            return Make(root->value, EraseAt(root->left, key, depth + 1),
                        root->right);
        return Make(root->value, root->left,
                    EraseAt(root->right, key, depth + 1));
    }
};
}  // namespace mooncake::memory_ha
