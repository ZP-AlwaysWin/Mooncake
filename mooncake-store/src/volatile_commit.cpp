#include "volatile_commit.h"
#include <set>
#include <thread>
#include <iostream>
#include <future>

namespace mooncake::memory_ha {
namespace {
bool Ack(CommitResult result) {
    return result == CommitResult::Ok || result == CommitResult::Duplicate;
}
}  // namespace
CommitResult VolatileCommitCoordinator::Commit(
    const CommitFrame& frame, const std::vector<ReplicaPeer>& peers) {
    std::lock_guard lock(mu_);
    std::set<std::string> membership(voters_.begin(), voters_.end());
    if (membership.size() != voters_.size() || membership.size() < 3 ||
        !membership.contains(self_))
        return CommitResult::Invalid;
    const auto quorum = membership.size() / 2 + 1;
    auto phase_start = std::chrono::steady_clock::now();
    auto account = [&](std::atomic<uint64_t>& counter) {
        auto now = std::chrono::steady_clock::now();
        counter += std::chrono::duration_cast<std::chrono::microseconds>(
                       now - phase_start)
                       .count();
        phase_start = now;
    };
    // Prepare validates the live leader term before admitting the frame.
    // CompareAndCommit independently fences the publication transaction.
    auto local_ready = local_.Prepare(frame);
    if (!Ack(local_ready)) return local_ready;
    std::set<std::string> prepared{self_};
    std::vector<const ReplicaPeer*> acknowledgers;
    std::vector<std::pair<const ReplicaPeer*, std::future<CommitResult>>>
        pending_prepare;
    std::set<std::string> contacted{self_};
    for (const auto& peer : peers) {
        if (!membership.contains(peer.id) || !contacted.insert(peer.id).second)
            continue;
        try {
            pending_prepare.emplace_back(
                &peer, executor_.Submit([target = &peer, &frame] {
                    return target->prepare(frame);
                }));
        } catch (...) { /* Cannot start transport is not an ACK. */
        }
    }
    for (auto& [peer, result] : pending_prepare) try {
            if (Ack(result.get())) {
                prepared.insert(peer->id);
                acknowledgers.push_back(peer);
            }
        } catch (...) { /* Lost transport is not an ACK. */
        }
    const auto prepare_deadline =
        std::chrono::steady_clock::now() + ack_timeout_;
    if (prepared.size() < quorum)
        std::cerr << "VOLATILE_PREPARE_RETRY seq=" << frame.next.sequence
                  << " acks=" << prepared.size() << std::endl;
    while (prepared.size() < quorum &&
           std::chrono::steady_clock::now() < prepare_deadline) {
        if (authority_.CheckLeader(frame.next.producer_term) !=
            FenceResult::Valid)
            return CommitResult::Fenced;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        for (const auto& peer : peers) {
            if (!membership.contains(peer.id) || prepared.contains(peer.id))
                continue;
            try {
                if (Ack(peer.prepare(frame))) {
                    prepared.insert(peer.id);
                    acknowledgers.push_back(&peer);
                }
            } catch (...) {
            }
        }
    }
    if (prepared.size() < quorum) return CommitResult::NoQuorum;
    account(prepare_us_);
    const auto committed = authority_.CompareAndCommit(frame);
    if (committed == CasResult::Rejected) return CommitResult::Fenced;
    if (committed == CasResult::Unknown) {
        auto cursor = authority_.ReadCommitted();
        if (!cursor || *cursor != frame.next)
            return CommitResult::CommitUnknown;
    }
    account(authority_us_);
    // The commit cursor already fences this frame. Apply it on independent
    // replicas concurrently, but still wait for actual apply acknowledgements.
    std::vector<std::pair<const ReplicaPeer*, std::future<CommitResult>>>
        pending_apply;
    for (const auto* peer : acknowledgers) try {
            pending_apply.emplace_back(
                peer, executor_.Submit([peer] { return peer->apply(); }));
        } catch (...) {
        }
    if (!Ack(local_.ApplyCommitted())) return CommitResult::ApplyFailed;
    std::set<std::string> applied{self_};
    for (auto& [peer, result] : pending_apply) try {
            if (Ack(result.get())) applied.insert(peer->id);
        } catch (...) { /* Retry the same committed frame below. */
        }
    // A timeout is not a negative replication ACK: the follower may already
    // have applied this exact committed cursor. Retry that idempotent apply,
    // without issuing another CAS or admitting the next native mutation.
    const auto deadline = std::chrono::steady_clock::now() + ack_timeout_;
    if (applied.size() < quorum)
        std::cerr << "VOLATILE_APPLY_RETRY seq=" << frame.next.sequence
                  << " acks=" << applied.size() << std::endl;
    while (applied.size() < quorum &&
           std::chrono::steady_clock::now() < deadline) {
        if (authority_.CheckLeader(frame.next.producer_term) !=
            FenceResult::Valid)
            return CommitResult::Fenced;
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        for (const auto* peer : acknowledgers) {
            if (applied.contains(peer->id)) continue;
            try {
                if (Ack(peer->apply())) applied.insert(peer->id);
            } catch (...) {
            }
        }
    }
    account(apply_us_);
    return applied.size() >= quorum ? CommitResult::Ok
                                    : CommitResult::CommitUnknown;
}
namespace {
// The producer holds its native mutation lock through CommitQuorum. A lagging RPC
// can outlive that call, so all per-frame data used by a worker is owned here.
struct QuorumRound {
    explicit QuorumRound(CommitFrame value) : frame(std::move(value)) {}
    const CommitFrame frame;
    std::mutex mutex;
    std::condition_variable changed;
    size_t prepared = 0, applied = 0;
    // Updated only for failed attempts. Successful commits allocate no entries.
    std::map<std::pair<std::string, int>, unsigned> failures;

    bool published = false, closed = false;

    void Close() {
        std::lock_guard lock(mutex);
        closed = true;
        changed.notify_all();
    }
};

// A slot is held through prepare and apply. An occupied slot never accumulates
// obsolete frames. A skipped frame is fetched by the receiver's existing
// bounded, hash-anchored history synchronizer.
void ReplicateRound(const std::shared_ptr<QuorumRound>& round,
                    const ReplicaPeer& peer,
                    const std::shared_ptr<std::atomic<bool>>& occupied) {
    std::unique_lock lock(round->mutex);
    auto attempt = [&](auto&& call) {
        lock.unlock();
        int code = -1;
        bool success = false;
        try {
            auto result = call();
            code = static_cast<int>(result);
            success = Ack(result);
        } catch (...) {}
        lock.lock();
        if (!success) ++round->failures[{peer.id, code}];
        return success;
    };
    auto retry = [&] {
        round->changed.wait_for(lock, std::chrono::milliseconds(10),
                                [&] { return round->closed; });
        return !round->closed;
    };
    bool prepared = false;
    do {
        prepared = attempt([&] { return peer.prepare(round->frame); });
    } while (!prepared && retry());
    bool applied = false;
    if (prepared) {
        ++round->prepared;
        round->changed.notify_all();
        round->changed.wait(lock, [&] { return round->published || round->closed; });
        if (round->published) {
            do {
                applied = attempt(peer.apply);
            } while (!applied && retry());
        }
    }
    // Reuse the transport only after its last call has returned. Publish this
    // before the waiter can submit a new frame on the successful fast peer.
    occupied->store(false);
    occupied->notify_all();
    if (applied) ++round->applied;
    round->changed.notify_all();
}
}  // namespace

CommitResult VolatileCommitCoordinator::CommitQuorum(
    CommitFrame frame, const std::vector<ReplicaPeer>& peers) {
    return CommitQuorum(std::move(frame), peers, std::chrono::milliseconds(0));
}

CommitResult VolatileCommitCoordinator::CommitQuorum(
    CommitFrame frame, const std::vector<ReplicaPeer>& peers,
    std::chrono::milliseconds hedge_delay) {
    return CommitWithReceipt(std::move(frame), peers, hedge_delay, {});
}

CommitResult VolatileCommitCoordinator::CommitWithReceipt(
    CommitFrame frame, const std::vector<ReplicaPeer>& peers,
    std::chrono::milliseconds hedge_delay, const std::function<void()>& on_committed) {
    std::lock_guard serialize(mu_);
    const std::set<std::string> voters(voters_.begin(), voters_.end());
    if (voters.size() != 3 || voters_.size() != 3 || !voters.contains(self_))
        return CommitResult::Invalid;
    auto start = std::chrono::steady_clock::now();
    auto account = [&](std::atomic<uint64_t>& counter) {
        auto now = std::chrono::steady_clock::now();
        counter += std::chrono::duration_cast<std::chrono::microseconds>(now - start).count();
        start = now;
    };
    auto local = local_.Stage(frame, false);
    if (!Ack(local)) return local;
    auto round = std::make_shared<QuorumRound>(std::move(frame));
    struct CloseOnExit {
        QuorumRound& round;
        ~CloseOnExit() { round.Close(); }
    } close{*round};
    std::vector<const ReplicaPeer*> pending;
    std::set<std::string> seen{self_};
    for (const auto& peer : peers)
        if (voters.contains(peer.id) && seen.insert(peer.id).second)
            pending.push_back(&peer);
    // One local vote plus one distinct remote vote. If both lanes are busy
    // from an earlier round, retry admission rather than losing a quorum.
    auto wait_remote = [&](size_t QuorumRound::*count) {
        auto deadline = std::chrono::steady_clock::now() + ack_timeout_;
        const auto final_deadline = deadline + recovery_grace_;
        const auto hedge_at = std::chrono::steady_clock::now() + hedge_delay;
        std::unique_lock lock(round->mutex);
        for (;;) {
            if (round.get()->*count != 0) return true;
            for (auto it = pending.begin(); it != pending.end();) {
                const auto& peer = **it;
                if (hedge_delay.count() && peer.id != peers.front().id &&
                    std::chrono::steady_clock::now() < hedge_at) {
                    ++it;
                    continue;
                }
                auto& slot = slots_[peer.id];
                if (!slot) slot = std::make_shared<std::atomic<bool>>(false);
                if (slot->exchange(true)) { ++it; continue; }
                try {
                    executor_.Submit([round, peer, slot] {
                        ReplicateRound(round, peer, slot);
                        return CommitResult::Ok;
                    });
                } catch (...) {
                    slot->store(false);
                    throw;
                }
                it = pending.erase(it);
            }
            if (round.get()->*count != 0) return true;
            auto now = std::chrono::steady_clock::now();
            if (now >= deadline || seen.size() == 1) {
                std::cerr << "QUORUM_TIMEOUT seq=" << round->frame.next.sequence
                          << " phase=" << (count == &QuorumRound::prepared ? "prepare" : "apply")
                          << " occupied_previous=" << pending.size();
                for (const auto& [failure, attempts] : round->failures)
                    std::cerr << " peer=" << failure.first << " result=" << failure.second
                              << " attempts=" << attempts;
                std::cerr << std::endl;
                if (seen.size() == 1 || now >= final_deadline)
                    return false;
                // An RPC timeout is not a negative vote. Keep this SAME
                // frame and its in-flight calls, strictly under the native
                // writer gate. Do not ACK, advance, or create a new sequence.
                const auto expected = count == &QuorumRound::prepared
                                          ? round->frame.previous
                                          : round->frame.next;
                lock.unlock();
                const bool valid =
                    authority_.CheckLeader(round->frame.next.producer_term) ==
                        FenceResult::Valid &&
                    authority_.ReadCommitted() == expected;
                lock.lock();
                if (!valid) return false;
                waiting_for_quorum_.store(true);
                deadline = std::min(final_deadline, std::chrono::steady_clock::now() + ack_timeout_);
                continue;
            }
            auto next = pending.empty() ? deadline :
                std::min(deadline, now + std::chrono::milliseconds(2));
            round->changed.wait_until(lock, next, [&] { return round.get()->*count != 0; });
        }
    };
    struct ClearWaitStatus {
        std::atomic<bool>& flag;
        ~ClearWaitStatus() { flag.store(false); }
    } clear_wait{waiting_for_quorum_};
    if (!wait_remote(&QuorumRound::prepared)) return CommitResult::NoQuorum;
    account(prepare_us_);
    const auto published = authority_.CompareAndCommit(round->frame);
    if (published == CasResult::Rejected) return CommitResult::Fenced;
    if (published == CasResult::Unknown) {
        const auto actual = authority_.ReadCommitted();
        if (!actual || *actual != round->frame.next) return CommitResult::CommitUnknown;
    }
    account(authority_us_);
    // The exact reservation frame is now prepared by a quorum and proven committed.
    // Eligibility still requires applying this cursor before a successor can expose addresses.
    if (on_committed) on_committed();
    {
        std::lock_guard lock(round->mutex);
        round->published = true;
        round->changed.notify_all();
    }
    if (!Ack(local_.ApplyLocalReceipt(round->frame.next))) return CommitResult::ApplyFailed;
    if (!wait_remote(&QuorumRound::applied)) return CommitResult::CommitUnknown;
    if (waiting_for_quorum_.load() &&
        authority_.CheckLeader(round->frame.next.producer_term) != FenceResult::Valid)
        return CommitResult::Fenced;
    {
        std::lock_guard lock(round->mutex);
        if (round->applied == 1 && seen.size() == 3) ++early_returns_;
    }
    account(apply_us_);
    return CommitResult::Ok;
}
}  // namespace mooncake::memory_ha
