#include "volatile_commit.h"
#include <iostream>
#include <map>
#include <stdexcept>
using namespace mooncake::memory_ha;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
// Deterministic fake hash and authority ONLY for protocol fault tests.
std::string Digest(const CommitFrame& f) {
    return f.previous.generation + ":" + std::to_string(f.next.sequence) + ":" +
           std::to_string(f.next.producer_term) + ":" + f.payload;
}
struct Authority final : CommitAuthority {
    CommitCursor cursor{"g", 0, 0, ""};
    uint64_t term = 1;
    bool unknown = false, readable = true, revoke_on_commit = false;
    FenceResult CheckLeader(uint64_t t) override {
        return t == term && t ? FenceResult::Valid : FenceResult::Stale;
    }
    std::optional<CommitCursor> ReadCommitted() override {
        return readable ? std::optional(cursor) : std::nullopt;
    }
    CasResult CompareAndCommit(const CommitFrame& f) override {
        if (revoke_on_commit) ++term;
        if (term != f.next.producer_term || f.previous != cursor)
            return CasResult::Rejected;
        cursor = f.next;
        return unknown ? CasResult::Unknown : CasResult::Committed;
    }
};
CommitFrame Next(const Authority& a, std::string payload) {
    CommitFrame f{
        a.cursor, {"g", a.cursor.sequence + 1, a.term, ""}, std::move(payload)};
    f.next.digest = Digest(f);
    return f;
}
struct Rig {
    Authority a;
    std::vector<std::string> applied[3];
    VolatileReplica r0{a,
                       [&](const CommitFrame& f) {
                           applied[0].push_back(f.payload);
                           return true;
                       },
                       Digest};
    VolatileReplica r1{a,
                       [&](const CommitFrame& f) {
                           applied[1].push_back(f.payload);
                           return true;
                       },
                       Digest};
    VolatileReplica r2{a,
                       [&](const CommitFrame& f) {
                           applied[2].push_back(f.payload);
                           return true;
                       },
                       Digest};
    VolatileCommitCoordinator leader{a, r0, "a", {"a", "b", "c"}};
    Rig() {
        for (auto* r : {&r0, &r1, &r2})
            VERIFY(r->InstallBaseline(a.cursor) == CommitResult::Ok);
    }
    std::vector<ReplicaPeer> Peers() {
        return {{"b", [&](const CommitFrame& f) { return r1.Prepare(f); },
                 [&] { return r1.ApplyCommitted(); }},
                {"c", [&](const CommitFrame& f) { return r2.Prepare(f); },
                 [&] { return r2.ApplyCommitted(); }}};
    }
};
int main() {
    // Healthy direct fanout is one. The third voter must independently
    // verify the exact authority-anchored chain served by the other standby.
    {
        Rig r;
        auto peers = r.Peers();
        std::atomic<int> redundant_prepares{0};
        peers[1].prepare = [&](const CommitFrame& f) {
            ++redundant_prepares;
            return r.r2.Prepare(f);
        };
        for (const auto& value : {"reservation", "completion"}) {
            auto f = Next(r.a, value);
            VERIFY(r.leader.CommitQuorum(f, peers, std::chrono::seconds(1)) == CommitResult::Ok);
        }
        r.leader.DrainQuorum();
        VERIFY(redundant_prepares == 0 && !r.r2.Eligible());
        auto target = r.r2.BeginCatchUp();
        VERIFY(target && target->sequence == 2);
        auto tail = r.r1.HistorySlice(r.r2.Cursor());
        VERIFY(tail.size() == 2);
        auto bad = tail;
        bad[1].payload += "wrong";
        VERIFY(r.r2.CatchUpCommitted(bad) == CommitResult::Conflict);
        VERIFY(r.r2.Cursor().sequence == 0 && r.applied[2].empty());
        VERIFY(r.r2.CatchUpCommitted(tail) == CommitResult::Ok);
        VERIFY(r.r2.Eligible() && r.applied[2] == r.applied[0]);
    }
    {
        Rig r;
        auto peers = r.Peers();
        peers[0].prepare = [](const CommitFrame&) { return CommitResult::NotReady; };
        VERIFY(r.leader.CommitQuorum(Next(r.a, "hedged"), peers,
                                    std::chrono::milliseconds(3)) == CommitResult::Ok);
        r.leader.DrainQuorum();
        VERIFY(r.r2.Eligible() && !r.r1.Eligible());
    }
    // Block one replica deterministically. A prepare vote alone cannot ACK a
    // write. After fast apply the next frame must also progress while the
    // other transport is still blocked. Pull its missing hash chain on release.
    for (bool block_prepare : {true, false}) {
        Rig r;
        std::promise<void> slow_enter, slow_release, fast_enter, fast_release;
        auto slow_gate = slow_release.get_future().share();
        auto fast_gate = fast_release.get_future().share();
        auto peers = r.Peers();
        auto slow_wait = [&] { slow_enter.set_value(); slow_gate.wait(); };
        peers[0].prepare = [&](const CommitFrame& f) {
            if (block_prepare) slow_wait();
            return r.r1.Prepare(f);
        };
        peers[0].apply = [&] {
            if (!block_prepare) slow_wait();
            return r.r1.ApplyCommitted();
        };
        peers[1].apply = [&] {
            fast_enter.set_value(); fast_gate.wait();
            return r.r2.ApplyCommitted();
        };
        auto f = Next(r.a, "reserved");
        auto job = std::async(std::launch::async, [&] { return r.leader.CommitQuorum(f, peers); });
        slow_enter.get_future().wait();
        fast_enter.get_future().wait();
        const bool premature = job.wait_for(std::chrono::milliseconds(15)) == std::future_status::ready;
        fast_release.set_value();
        bool returned = job.wait_for(std::chrono::seconds(1)) == std::future_status::ready;
        CommitResult second = CommitResult::Invalid;
        if (returned) {
            auto next = Next(r.a, "completed");
            second = r.leader.CommitQuorum(next, r.Peers());
        }
        slow_release.set_value();
        VERIFY(!premature && returned && job.get() == CommitResult::Ok);
        VERIFY(second == CommitResult::Ok && r.r2.Eligible());
        // The slow transport may still be completing frame 1. Quiesce it
        // before destroying test callbacks or checking the catch-up suffix.
        r.leader.DrainQuorum();
        auto tail = r.r0.HistoryAfter(r.r1.Cursor());
        VERIFY(r.r1.CatchUpCommitted(tail) == CommitResult::Ok);
        VERIFY(r.r1.Eligible() && r.applied[1] == r.applied[2]);
    }
    {
        Rig r;
        auto peers = r.Peers(); peers.resize(1);
        int tries = 0;
        peers[0].apply = [&] {
            auto applied = r.r1.ApplyCommitted();
            return ++tries == 1 ? CommitResult::NotReady : applied;
        };
        VERIFY(r.leader.CommitQuorum(Next(r.a,"lost ACK"), peers) == CommitResult::Ok);
        VERIFY(tries == 2 && r.applied[1].size() == 1);
        VERIFY(r.leader.CommitQuorum(Next(r.a,"no quorum"), {}) == CommitResult::NoQuorum);
        r.leader.DrainQuorum();
    }
    {
        Rig r;
        r.a.revoke_on_commit = true;
        VERIFY(r.leader.CommitQuorum(Next(r.a,"fence"), r.Peers()) == CommitResult::Fenced);
        r.leader.DrainQuorum();
        VERIFY(r.a.cursor.sequence == 0);
    }
    std::cout << "PASS quorum prepare/apply races, two consecutive frames, slow replica catch-up, lost ACK, fencing and no quorum" << std::endl;
    int n = 0;
    {
        Rig r;
        auto f = Next(r.a, "lost apply acknowledgement");
        auto peers = r.Peers();
        peers.resize(1);
        int calls = 0;
        peers[0].apply = [&] {
            auto result = r.r1.ApplyCommitted();
            return ++calls == 1 ? CommitResult::NotReady : result;
        };
        VERIFY(r.leader.Commit(f, peers) == CommitResult::Ok);
        VERIFY(calls == 2);
        VERIFY(r.applied[1].size() == 1 && r.a.cursor.sequence == 1);
        ++n;
    }

    {
        Rig r;
        auto f = Next(r.a, "reserve address A for key1");
        VERIFY(r.leader.Commit(f, r.Peers()) == CommitResult::Ok);
        VERIFY(r.r1.Eligible() && r.r2.Eligible() &&
               r.applied[1] == r.applied[0]);
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "reserve");
        auto peers = r.Peers();
        peers.resize(1);
        VERIFY(r.leader.Commit(f, peers) == CommitResult::Ok);
        VERIFY(!r.r2.Eligible());
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "unacknowledged");
        VERIFY(r.leader.Commit(f, {}) == CommitResult::NoQuorum);
        VERIFY(r.a.cursor.sequence == 0);
        VERIFY(r.applied[0].empty());
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "duplicate connection is not quorum");
        auto peers = r.Peers();
        peers[0].id = "a";
        peers[1].id = "outsider";
        VERIFY(r.leader.Commit(f, peers) == CommitResult::NoQuorum);
        ++n;
    }
    {
        Rig r;
        r.a.revoke_on_commit = true;
        auto f = Next(r.a, "old leader");
        VERIFY(r.leader.Commit(f, r.Peers()) == CommitResult::Fenced);
        VERIFY(r.a.cursor.sequence == 0 && r.applied[1].empty());
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "prepared only");
        VERIFY(r.r1.Prepare(f) == CommitResult::Ok);
        VERIFY(r.r1.ApplyCommitted() == CommitResult::Duplicate);
        VERIFY(r.applied[1].empty());
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "committed, primary crashed before apply");
        VERIFY(r.r1.Prepare(f) == CommitResult::Ok);
        VERIFY(r.a.CompareAndCommit(f) == CasResult::Committed);
        VERIFY(!r.r1.Eligible());
        VERIFY(r.r1.ApplyCommitted() == CommitResult::Ok);
        VERIFY(r.r1.Eligible());
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "lost commit response");
        r.a.unknown = true;
        VERIFY(r.leader.Commit(f, r.Peers()) == CommitResult::Ok);
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "old prepared");
        VERIFY(r.r1.Prepare(f) == CommitResult::Ok);
        ++r.a.term;
        auto g = Next(r.a, "new term replacement");
        VERIFY(r.r1.Prepare(f) == CommitResult::Fenced);
        VERIFY(r.r1.Prepare(g) == CommitResult::Ok);
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "bad hash");
        f.payload = "corrupt";
        VERIFY(r.r1.Prepare(f) == CommitResult::Invalid);
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, std::string(1024 * 1024 + 1, 'x'));
        VERIFY(r.leader.Commit(f, r.Peers()) == CommitResult::TooLarge);
        ++n;
    }
    {
        Rig r;
        auto f = Next(r.a, "exact retry");
        VERIFY(r.r1.Prepare(f) == CommitResult::Ok);
        VERIFY(r.r1.Prepare(f) == CommitResult::Duplicate);
        auto g = f;
        g.payload = "different";
        g.next.digest = Digest(g);
        VERIFY(r.r1.Prepare(g) == CommitResult::Conflict);
        ++n;
    }
    {
        Rig r;
        VolatileReplica failing(
            r.a, [](const CommitFrame&) { return false; }, Digest);
        VERIFY(failing.InstallBaseline(r.a.cursor) == CommitResult::Ok);
        auto f = Next(r.a, "apply fails");
        VERIFY(failing.Prepare(f) == CommitResult::Ok);
        VERIFY(r.a.CompareAndCommit(f) == CasResult::Committed);
        VERIFY(failing.ApplyCommitted() == CommitResult::ApplyFailed);
        VERIFY(!failing.Eligible() && failing.Faulted());
        ++n;
    }
    {
        Rig r;
        auto genesis = r.a.cursor;
        auto peers = r.Peers();
        peers.resize(1);
        for (int i = 0; i < 5; ++i)
            VERIFY(r.leader.Commit(Next(r.a, "delta" + std::to_string(i)),
                                   peers) == CommitResult::Ok);
        auto history = r.r0.HistoryAfter(genesis);
        VERIFY(history.size() == 5);
        auto damaged = history;
        damaged[2].payload = "bad";
        VERIFY(r.r2.CatchUpCommitted(damaged) == CommitResult::Conflict);
        VERIFY(r.applied[2].empty());
        VERIFY(r.r2.CatchUpCommitted(history) == CommitResult::Ok);
        VERIFY(r.r2.Eligible() && r.applied[2] == r.applied[0]);
        ++n;
    }
    {
        Rig r;
        auto genesis = r.a.cursor;
        VERIFY(r.leader.Commit(Next(r.a, "initial"), r.Peers()) ==
               CommitResult::Ok);
        std::vector<std::string> recovered;
        VolatileReplica cold(
            r.a,
            [&](const CommitFrame& f) {
                recovered.push_back(f.payload);
                return true;
            },
            Digest);
        VERIFY(cold.CatchUpCommitted(r.r0.HistoryAfter(genesis), true) ==
               CommitResult::Ok);
        VERIFY(cold.Eligible() && recovered.size() == 1);
        ++n;
    }
    {
        Rig r;
        auto genesis = r.a.cursor;
        auto peers = r.Peers();
        peers.resize(1);
        VERIFY(r.leader.Commit(Next(r.a, "one"), peers) == CommitResult::Ok);
        auto stale = r.r0.HistoryAfter(genesis);
        VERIFY(r.leader.Commit(Next(r.a, "two"), peers) == CommitResult::Ok);
        VERIFY(r.r2.CatchUpCommitted(stale) == CommitResult::NotReady);
        VERIFY(r.applied[2].empty());
        ++n;
    }
    {
        Rig r;
        auto genesis = r.a.cursor;
        auto peers = r.Peers();
        peers.resize(1);
        VERIFY(r.leader.Commit(Next(r.a, "prefix-one"), peers) ==
               CommitResult::Ok);
        VERIFY(r.leader.Commit(Next(r.a, "prefix-two"), peers) ==
               CommitResult::Ok);
        auto prefix = r.r0.HistoryAfter(genesis);
        auto target = r.r2.BeginCatchUp();
        VERIFY(target && target->sequence == 2);
        VERIFY(r.leader.Commit(Next(r.a, "live-write-during-fetch"), peers) ==
               CommitResult::Ok);
        VERIFY(r.r2.CatchUpCommitted(prefix) == CommitResult::Ok);
        VERIFY(r.r2.Cursor().sequence == 2 && !r.r2.Eligible());
        VERIFY(r.r2.CatchUpCommitted(r.r0.HistoryAfter(*target)) ==
               CommitResult::Ok);
        VERIFY(r.r2.Eligible() && r.applied[2] == r.applied[0]);
        ++n;
    }
    {
        Rig r;
        auto lease = Next(r.a, "read lease for RAM address");
        auto peers = r.Peers();
        peers.resize(1);
        bool receipt = false;
        VERIFY(r.leader.CommitWithReceipt(lease, peers, std::chrono::milliseconds(1), [&] {
            // Both copies prepared, neither apply is required to have run.
            // A process missing the committed lease must not be eligible.
            VERIFY(r.a.cursor == lease.next);
            VERIFY(!r.r1.Eligible() && !r.r2.Eligible());
            receipt = true;
        }) == CommitResult::Ok);
        VERIFY(receipt && r.r1.Eligible() && !r.r2.Eligible());
        VERIFY(r.applied[1].back() == lease.payload);
        ++n;
    }
    std::cout << "PASS " << n
              << " volatile commit fault groups; protocol tests, not full HA "
                 "acceptance\n";
}
