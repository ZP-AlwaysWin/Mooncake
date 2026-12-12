#include "volatile_etcd_authority.h"
#include "ha/leadership/leader_coordinator_factory.h"
#include "random.h"
#include <iostream>
using namespace mooncake;
using namespace mooncake::memory_ha;
#define VERIFY(x)                               \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
int main(int argc, char** argv) {
    VERIFY(argc == 2);
    ha::HABackendSpec spec;
    spec.type = ha::HABackendType::ETCD;
    spec.connstring = argv[1];
    spec.cluster_namespace =
        "memory-ha-fence-test-" + UuidToString(generate_uuid());
    spec.leader_lease_ttl_sec = 5;
    auto election = ha::CreateLeaderCoordinator(spec);
    VERIFY(election);
    EtcdCommitAuthority authority(spec);
    VERIFY(authority.InitializeEmptyGeneration("isolated-test-generation") ==
           CommitResult::Ok);
    auto cursor = authority.ReadCommitted();
    VERIFY(cursor);
    auto elected = (*election)->TryAcquireLeadership("127.0.0.1:45191");
    VERIFY(elected && elected->session);
    auto first = *elected->session;
    VERIFY((*election)->RenewLeadership(first).value());
    VERIFY((*election)->PublishServiceReady(first) == ErrorCode::OK);
    std::string values[3];
    VolatileReplica a(
        authority,
        [&](const CommitFrame& f) {
            values[0] = f.payload;
            return true;
        },
        FrameDigest);
    VolatileReplica b(
        authority,
        [&](const CommitFrame& f) {
            values[1] = f.payload;
            return true;
        },
        FrameDigest);
    VolatileReplica c(
        authority,
        [&](const CommitFrame& f) {
            values[2] = f.payload;
            return true;
        },
        FrameDigest);
    for (auto* r : {&a, &b, &c})
        VERIFY(r->InstallBaseline(*cursor) == CommitResult::Ok);
    VolatileCommitCoordinator writer(authority, a, "a", {"a", "b", "c"});
    CommitFrame frame{*cursor,
                      {cursor->generation, 1, first.view.view_version, ""},
                      "reservation-committed-to-memory"};
    frame.next.digest = FrameDigest(frame);
    std::vector<ReplicaPeer> peers{
        {"b", [&](const CommitFrame& f) { return b.Prepare(f); },
         [&] { return b.ApplyCommitted(); }},
        {"c", [&](const CommitFrame& f) { return c.Prepare(f); },
         [&] { return c.ApplyCommitted(); }}};
    VERIFY(writer.Commit(frame, peers) == CommitResult::Ok);
    VERIFY(values[0] == values[1] && values[1] == values[2]);
    auto stale = frame;
    stale.previous = frame.next;
    stale.next.sequence = 2;
    stale.payload = "stale-primary-write";
    stale.next.digest = FrameDigest(stale);
    // Prepare while valid, then revoke the lease before the commit CAS.
    VERIFY(a.Prepare(stale) == CommitResult::Ok);
    VERIFY(b.Prepare(stale) == CommitResult::Ok);
    VERIFY((*election)->ReleaseLeadership(first) == ErrorCode::OK);
    VERIFY(authority.CompareAndCommit(stale) == CasResult::Rejected);
    VERIFY(authority.ReadCommitted()->sequence == 1);
    auto second = (*election)->TryAcquireLeadership("127.0.0.1:45192");
    VERIFY(second && second->session &&
           second->session->view.view_version != first.view.view_version);
    VERIFY((*election)->RenewLeadership(*second->session).value());
    VERIFY((*election)->PublishServiceReady(*second->session) == ErrorCode::OK);
    VERIFY(authority.CheckLeader(first.view.view_version) ==
           FenceResult::Stale);
    auto next = stale;
    next.next.producer_term = second->session->view.view_version;
    next.payload = "new-primary-write";
    next.next.digest = FrameDigest(next);
    VolatileCommitCoordinator replacement(authority, b, "b", {"a", "b", "c"});
    VERIFY(replacement.Commit(
               next, {{"c", [&](const CommitFrame& f) { return c.Prepare(f); },
                       [&] { return c.ApplyCommitted(); }}}) ==
           CommitResult::Ok);
    VERIFY(values[1] == "new-primary-write" && values[2] == values[1]);
    VERIFY(!a.Eligible());
    VERIFY((*election)->ReleaseLeadership(*second->session) == ErrorCode::OK);
    // Remove only this uniquely generated test cursor; no production keys.
    auto backend = CreateHaKvBackend(spec);
    VERIFY(backend);
    std::string key = "/memory_ha/" + spec.cluster_namespace + "/commit_cursor";
    VERIFY((*backend)->DeleteRange(key, key + std::string(1, '\0')) ==
           ErrorCode::OK);
    std::cout << "PASS actual etcd lease/create-revision fenced CAS, "
                 "prepare-before-revocation rejection, replacement leader "
                 "commit; cluster="
              << spec.cluster_namespace << "\n";
}
