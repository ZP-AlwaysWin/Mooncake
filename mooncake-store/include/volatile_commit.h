#pragma once
#include <iostream>
#include <condition_variable>
#include <atomic>
#include <deque>
#include <future>
#include <map>
#include <memory>
#include <thread>

// Bounded, non-persistent replication protocol. The adapter is responsible for
// authenticating peers and linearizable leader/cursor transactions. No method
// below treats an RPC's claimed term as proof of leadership.
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>
#include <vector>
#include <deque>
#include <chrono>

namespace mooncake::memory_ha {

struct CommitCursor {
    std::string generation;
    uint64_t sequence{};
    uint64_t producer_term{};
    std::string digest;
    bool operator==(const CommitCursor&) const = default;
};
struct CommitFrame {
    CommitCursor previous;
    CommitCursor next;
    std::string payload;
    bool operator==(const CommitFrame&) const = default;
};
enum class CommitResult {
    Ok,
    Duplicate,
    NotReady,
    Fenced,
    Gap,
    Conflict,
    TooLarge,
    NoQuorum,
    CommitUnknown,
    ApplyFailed,
    Invalid
};
enum class FenceResult { Valid, Stale, Unavailable };
enum class CasResult { Committed, Rejected, Unknown };

// A live adapter must compare the actual lease-owned leader key and expected
// cursor in the SAME etcd transaction. CheckLeader followed by an unfenced Put
// is not an implementation of CompareAndCommit.
struct CommitAuthority {
    virtual ~CommitAuthority() = default;
    virtual FenceResult CheckLeader(uint64_t term) = 0;
    virtual std::optional<CommitCursor> ReadCommitted() = 0;
    virtual CasResult CompareAndCommit(const CommitFrame&) = 0;
};

struct RecoveryLimits {
    std::chrono::seconds timeout{300};
    size_t tail_bytes = 256ULL * 1024 * 1024;
};
class VolatileReplica {
   public:
    using Apply = std::function<bool(const CommitFrame&)>;
    using Digest = std::function<std::string(const CommitFrame&)>;
    VolatileReplica(CommitAuthority& authority, Apply apply, Digest digest,
                    size_t max_payload_bytes = 1024 * 1024,
                    RecoveryLimits recovery = {})
        : authority_(authority),
          apply_(std::move(apply)),
          digest_(std::move(digest)),
          max_payload_bytes_(max_payload_bytes),
          recovery_(recovery) {
        if (recovery_.timeout.count() <= 0 ||
            recovery_.tail_bytes < max_payload_bytes_)
            throw std::invalid_argument("invalid recovery limits");
    }

    // Invoke ONLY after an application baseline was atomically installed.
    // Initial empty state must use a newly created generation, never erase a
    // nonempty committed generation merely because this process restarted.
    CommitResult InstallBaseline(const CommitCursor& cursor) {
        std::lock_guard lock(mu_);
        if (ready_ || faulted_ || cursor.generation.empty())
            return CommitResult::Invalid;
        auto committed = authority_.ReadCommitted();
        if (!committed || *committed != cursor) return CommitResult::NotReady;
        cursor_ = cursor;
        ready_ = true;
        return CommitResult::Ok;
    }

    // Capture application roots and their exact cursor under the apply mutex.
    // The callback must be O(1), and must not call back into this replica.
    bool CaptureBaseline(
        const std::function<void(const CommitCursor&)>& capture) {
        std::lock_guard lock(mu_);
        if (!ready_ || faulted_) return false;
        capture(cursor_);
        pinned_sequence_ = cursor_.sequence;
        pin_expires_ = std::chrono::steady_clock::now() + recovery_.timeout;
        return true;
    }
    struct BufferStats {
        size_t frames, bytes;
        bool baseline_pin;
    };
    BufferStats Buffers() const {
        std::lock_guard lock(mu_);
        return {history_.size(), history_bytes_,
                pinned_sequence_.has_value() &&
                    std::chrono::steady_clock::now() < pin_expires_};
    }
    bool BaselinePinned(uint64_t sequence) const {
        std::lock_guard lock(mu_);
        return pinned_sequence_ && *pinned_sequence_ == sequence &&
               std::chrono::steady_clock::now() < pin_expires_;
    }
    void ReleaseBaselinePin() {
        std::lock_guard lock(mu_);
        pinned_sequence_.reset();
    }
    // A verified full snapshot may lag the authority. It stays ineligible until
    // its subsequent digest chain reaches the linearizable committed cursor.
    CommitResult InstallVerifiedBaseline(
        const CommitCursor& cursor, const std::function<bool()>& install = {}) {
        std::lock_guard lock(mu_);
        if (ready_ || faulted_ || cursor.generation.empty())
            return CommitResult::Invalid;
        auto current = authority_.ReadCommitted();
        if (!current || current->generation != cursor.generation ||
            current->sequence < cursor.sequence ||
            (current->sequence == cursor.sequence && *current != cursor))
            return CommitResult::Conflict;
        if (install && !install()) {
            faulted_ = true;
            return CommitResult::ApplyFailed;
        }
        cursor_ = cursor;
        ready_ = true;
        prepared_.reset();
        last_applied_.reset();
        history_.clear();
        history_bytes_ = 0;
        return CommitResult::Ok;
    }

    CommitResult Prepare(const CommitFrame& frame) {
        return Stage(frame, true);
    }

   private:
    friend class VolatileCommitCoordinator;
    // Local staging grants no write address, successful reply or eligibility.
    // The coordinator subsequently proves leadership AND the previous cursor
    // in one CAS. Peer preparations keep their independent authority check.
    CommitResult Stage(const CommitFrame& frame, bool verify_leader) {
        std::lock_guard lock(mu_);
        if (!ready_ || faulted_) return CommitResult::NotReady;
        if (frame.payload.size() > max_payload_bytes_)
            return CommitResult::TooLarge;
        if (!frame.next.producer_term ||
            frame.next.generation != cursor_.generation ||
            frame.previous.sequence == UINT64_MAX ||
            frame.next.sequence != frame.previous.sequence + 1 ||
            frame.next.digest.empty() || digest_(frame) != frame.next.digest)
            return CommitResult::Invalid;
        if (verify_leader && authority_.CheckLeader(frame.next.producer_term) !=
            FenceResult::Valid)
            return CommitResult::Fenced;
        if (last_applied_ && frame.next == cursor_)
            return frame == *last_applied_ ? CommitResult::Duplicate
                                           : CommitResult::Conflict;
        if (frame.previous != cursor_) return CommitResult::Gap;
        if (prepared_) {
            if (*prepared_ == frame) return CommitResult::Duplicate;
            if (prepared_->next.producer_term == frame.next.producer_term)
                return CommitResult::Conflict;
            // A new lease may supersede an uncommitted old-term proposal, but
            // never a proposal already covered by the authoritative cursor.
            auto current = authority_.ReadCommitted();
            if (!current || *current != cursor_) return CommitResult::NotReady;
        }
        prepared_ = frame;
        return CommitResult::Ok;
    }

   public:
    CommitResult ApplyCommitted() {
        std::lock_guard lock(mu_);
        if (!ready_ || faulted_) return CommitResult::NotReady;
        const auto committed = authority_.ReadCommitted();
        return committed ? ApplyCursorLocked(*committed) : CommitResult::CommitUnknown;
    }

   private:
    // Called only after this coordinator proved the exact etcd CAS. This is
    // not an RPC. A follower always independently reads the authority cursor.
    CommitResult ApplyLocalReceipt(const CommitCursor& committed) {
        std::lock_guard lock(mu_);
        if (!ready_ || faulted_) return CommitResult::NotReady;
        return ApplyCursorLocked(committed);
    }
    CommitResult ApplyCursorLocked(const CommitCursor& committed) {
        if (committed == cursor_) return CommitResult::Duplicate;
        if (!prepared_ || prepared_->next != committed ||
            prepared_->previous != cursor_)
            return CommitResult::Gap;
        try {
            if (!apply_(*prepared_)) {
                faulted_ = true;
                return CommitResult::ApplyFailed;
            }
        } catch (const std::exception& e) {
            std::cerr << "REPLICA_APPLY_EXCEPTION seq="
                      << prepared_->next.sequence << " error=" << e.what()
                      << std::endl;
            faulted_ = true;
            return CommitResult::ApplyFailed;
        } catch (...) {
            std::cerr << "REPLICA_APPLY_UNKNOWN_EXCEPTION seq="
                      << prepared_->next.sequence << std::endl;
            faulted_ = true;
            return CommitResult::ApplyFailed;
        }
        cursor_ = prepared_->next;
        Remember(*prepared_);
        last_applied_ = std::move(prepared_);
        prepared_.reset();
        return CommitResult::Ok;
    }

    // Freeze a locally verified catch-up target before fetching a bounded tail.
    // The authority may advance while that tail is in flight. An earlier target
    // obtained here remains a proof of commitment, not a peer's claimed index.
   public:
    std::optional<CommitCursor> BeginCatchUp() {
        std::lock_guard lock(mu_);
        if (!ready_ || faulted_) return std::nullopt;
        auto target = authority_.ReadCommitted();
        if (!target || target->generation != cursor_.generation ||
            target->sequence < cursor_.sequence)
            return std::nullopt;
        catchup_target_ = target;
        return target;
    }

    // A bounded committed tail permits a lagging member to catch up. The
    // final SHA256 chain anchor must equal the linearizable authority cursor;
    // a sender's claimed commit index is never sufficient proof.
    CommitResult CatchUpCommitted(const std::vector<CommitFrame>& frames,
                                  bool cold = false) {
        std::lock_guard lock(mu_);
        if (faulted_ || (cold && ready_) || (!cold && !ready_))
            return CommitResult::NotReady;
        auto committed = authority_.ReadCommitted();
        if (!committed) return CommitResult::CommitUnknown;
        if (frames.empty())
            return !cold && cursor_ == *committed ? CommitResult::Duplicate
                                                  : CommitResult::Gap;
        if (frames.size() > 1048576) return CommitResult::TooLarge;
        auto previous =
            cold ? CommitCursor{committed->generation, 0, 0, ""} : cursor_;
        size_t bytes = 0;
        for (const auto& f : frames) {
            bytes += f.payload.size();
            if (bytes > recovery_.tail_bytes ||
                f.payload.size() > max_payload_bytes_)
                return CommitResult::TooLarge;
            if (f.previous != previous ||
                f.next.generation != previous.generation ||
                f.next.sequence != previous.sequence + 1 ||
                f.next.digest != digest_(f))
                return CommitResult::Conflict;
            previous = f.next;
        }
        const bool verified_prefix =
            !cold && catchup_target_ && previous == *catchup_target_ &&
            previous.generation == committed->generation &&
            previous.sequence <= committed->sequence;
        if (previous != *committed && !verified_prefix)
            return CommitResult::NotReady;
        if (cold) {
            cursor_ = {committed->generation, 0, 0, ""};
            ready_ = true;
        }
        for (const auto& f : frames) {
            try {
                if (!apply_(f)) {
                    faulted_ = true;
                    return CommitResult::ApplyFailed;
                }
            } catch (...) {
                faulted_ = true;
                return CommitResult::ApplyFailed;
            }
            cursor_ = f.next;
            Remember(f);
            last_applied_ = f;
        }
        prepared_.reset();
        catchup_target_.reset();
        return CommitResult::Ok;
    }
    std::vector<CommitFrame> HistoryAfter(const CommitCursor& after) const {
        std::lock_guard lock(mu_);
        std::vector<CommitFrame> result;
        if (!ready_ || faulted_ || after == cursor_) return result;
        if (history_.empty() || after.sequence < history_.front().previous.sequence) return result;
        const auto offset = after.sequence - history_.front().previous.sequence;
        if (offset >= history_.size()) return result;
        auto cursor = after;
        for (size_t i = static_cast<size_t>(offset); i < history_.size(); ++i) {
            const auto& frame = history_[i];
            if (frame.previous != cursor) return {};
            result.push_back(frame);
            cursor = frame.next;
        }
        if (cursor != cursor_) result.clear();
        return result;
    }

    std::vector<CommitFrame> HistorySlice(const CommitCursor& after) const {
        std::lock_guard lock(mu_);
        std::vector<CommitFrame> result;
        size_t bytes = 0;
        if (!ready_ || faulted_) return result;
        if (history_.empty() || after.sequence < history_.front().previous.sequence) return result;
        const auto offset = after.sequence - history_.front().previous.sequence;
        if (offset >= history_.size()) return result;
        auto cursor = after;
        for (size_t i = static_cast<size_t>(offset); i < history_.size(); ++i) {
            const auto& frame = history_[i];
            if (frame.previous != cursor) return {};
            if (!result.empty() &&
                bytes + frame.payload.size() > 4 * 1024 * 1024)
                break;
            result.push_back(frame);
            bytes += frame.payload.size();
            cursor = frame.next;
        }
        return result;
    }
    template <class Inspect>
    auto InspectApplication(Inspect inspect) const {
        std::lock_guard lock(mu_);
        return inspect();  // read-only, O(1), return values rather than
                           // references
    }
    bool Ready() const {
        std::lock_guard lock(mu_);
        return ready_ && !faulted_;
    }
    bool SetColdGeneration(const std::string& generation) {
        std::lock_guard lock(mu_);
        if (ready_ || faulted_ || generation.empty()) return false;
        cursor_ = {generation, 0, 0, ""};
        return true;
    }
    bool Eligible() {
        std::lock_guard lock(mu_);
        auto committed = authority_.ReadCommitted();
        return ready_ && !faulted_ && committed && *committed == cursor_;
    }
    CommitCursor Cursor() const {
        std::lock_guard lock(mu_);
        return cursor_;
    }
    bool Faulted() const {
        std::lock_guard lock(mu_);
        return faulted_;
    }

   private:
    void Remember(const CommitFrame& frame) {
        history_bytes_ += frame.payload.size();
        history_.push_back(frame);
        if (pinned_sequence_ &&
            (std::chrono::steady_clock::now() >= pin_expires_ ||
             history_bytes_ > recovery_.tail_bytes ||
             history_.size() > 1048576))
            pinned_sequence_.reset();
        while (history_.size() > 65536 || history_bytes_ > 64 * 1024 * 1024) {
            if (pinned_sequence_ &&
                history_.front().previous.sequence >= *pinned_sequence_)
                break;
            history_bytes_ -= history_.front().payload.size();
            history_.pop_front();
        }
    }
    std::deque<CommitFrame> history_;
    size_t history_bytes_{};
    std::optional<uint64_t> pinned_sequence_;
    std::chrono::steady_clock::time_point pin_expires_{};
    CommitAuthority& authority_;
    Apply apply_;
    Digest digest_;
    const size_t max_payload_bytes_;
    const RecoveryLimits recovery_;
    mutable std::mutex mu_;
    CommitCursor cursor_;
    std::optional<CommitFrame> prepared_, last_applied_;
    std::optional<CommitCursor> catchup_target_;
    bool ready_{false}, faulted_{false};
};

struct ReplicaPeer {
    // ID MUST identify a configured voting member, not an arbitrary connection.
    std::string id;
    std::function<CommitResult(const CommitFrame&)> prepare;
    std::function<CommitResult()> apply;
};

// Fixed workers avoid creating operating-system threads for every replicated
// batch. The queue is bounded; saturation cannot be mistaken for an ACK.
class ReplicaExecutor {
   public:
    explicit ReplicaExecutor(size_t workers = 2) {
        if (!workers || workers > 16)
            throw std::invalid_argument("invalid replica worker count");
        try {
            for (size_t i = 0; i < workers; ++i)
                workers_.emplace_back([this] { Run(); });
        } catch (...) {
            Stop();
            throw;
        }
    }
    ~ReplicaExecutor() { Stop(); }
    std::future<CommitResult> Submit(std::function<CommitResult()> call) {
        std::packaged_task<CommitResult()> task(std::move(call));
        auto result = task.get_future();
        {
            std::lock_guard lock(mutex_);
            if (stopping_ || tasks_.size() >= 64)
                throw std::runtime_error("replication executor unavailable");
            tasks_.push_back(std::move(task));
        }
        cv_.notify_one();
        return result;
    }

   private:
    void Stop() {
        {
            std::lock_guard lock(mutex_);
            stopping_ = true;
        }
        cv_.notify_all();
        for (auto& worker : workers_)
            if (worker.joinable()) worker.join();
    }
    void Run() {
        while (true) {
            std::packaged_task<CommitResult()> task;
            {
                std::unique_lock lock(mutex_);
                cv_.wait(lock, [this] { return stopping_ || !tasks_.empty(); });
                if (tasks_.empty()) return;
                task = std::move(tasks_.front());
                tasks_.pop_front();
            }
            task();
        }
    }
    std::mutex mutex_;
    std::condition_variable cv_;
    bool stopping_ = false;
    std::deque<std::packaged_task<CommitResult()>> tasks_;
    std::vector<std::thread> workers_;
};

// One transaction at a time. The application holds its mutation/visibility
// barrier through this function; no successful RPC response or address may
// escape before Ok. Failure after local mutation requires fencing the local
// service, NOT replying with the locally computed successful result.
class VolatileCommitCoordinator {
   public:
    VolatileCommitCoordinator(
        CommitAuthority& authority, VolatileReplica& local, std::string self,
        std::vector<std::string> voters,
        std::chrono::milliseconds ack_timeout = std::chrono::milliseconds(2000),
        std::chrono::milliseconds recovery_grace = std::chrono::milliseconds(0))
        : authority_(authority),
          local_(local),
          self_(std::move(self)),
          voters_(std::move(voters)),
          ack_timeout_(ack_timeout), recovery_grace_(recovery_grace) {}
    CommitResult Commit(const CommitFrame& frame,
                        const std::vector<ReplicaPeer>& peers);
    CommitResult CommitQuorum(CommitFrame frame, const std::vector<ReplicaPeer>& peers);
    CommitResult CommitQuorum(CommitFrame frame, const std::vector<ReplicaPeer>& peers,
                              std::chrono::milliseconds hedge_delay);
    CommitResult CommitWithReceipt(CommitFrame frame, const std::vector<ReplicaPeer>& peers,
        std::chrono::milliseconds hedge_delay, const std::function<void()>& on_committed);
    // Explicit barrier for users tearing down transports supplied to CommitQuorum.
    void DrainQuorum() {
        std::lock_guard guard(mu_);
        for (const auto& [id, slot] : slots_) slot->wait(true);
    }
    bool WaitingForQuorum() const { return waiting_for_quorum_.load(); }
    uint64_t EarlyReturns() const { return early_returns_.load(); }
    struct TimingCounters {
        uint64_t prepare_us, authority_us, apply_us;
    };
    TimingCounters Timings() const {
        return {prepare_us_.load(), authority_us_.load(), apply_us_.load()};
    }

   private:
    CommitAuthority& authority_;
    VolatileReplica& local_;
    std::string self_;
    std::vector<std::string> voters_;
    std::chrono::milliseconds ack_timeout_, recovery_grace_;
    std::atomic<bool> waiting_for_quorum_{false};
    std::atomic<uint64_t> prepare_us_{0}, authority_us_{0}, apply_us_{0};
    std::map<std::string, std::shared_ptr<std::atomic<bool>>> slots_;
    std::atomic<uint64_t> early_returns_{0};
    ReplicaExecutor executor_;
    std::mutex mu_;
};
}  // namespace mooncake::memory_ha
