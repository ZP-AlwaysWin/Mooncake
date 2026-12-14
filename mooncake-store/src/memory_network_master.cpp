#include <charconv>
#include "eventual_publish.h"
#include "memory_fresh_scope.h"
#include "memory_native_replay_queue.h"
#include <zstd.h>
// Volatile metadata HA runtime. No durable object log.
// A process with lost leadership exits; it never resumes serving stale state.
#include "rpc_service.h"
#include <time.h>
#include "rpc_worker_pool.h"
#include "thread_pool.h"
#include "volatile_etcd_authority.h"
#include "memory_reusable_windows.h"
#include "ha_ssd_generation.h"
#include "epoch_address_hook.h"
#include "memory_range_allocator.h"
#include "memory_bootstrap.h"
#include "memory_ha_config.h"
#include "random.h"
#include "master_metric_manager.h"
#include <ylt/coro_http/coro_http_server.hpp>
#include "ha/leadership/leader_coordinator_factory.h"
#include <async_simple/coro/SyncAwait.h>
#include <ylt/coro_rpc/coro_rpc_client.hpp>
#include <chrono>
#include <condition_variable>
#include <csignal>
#include <iostream>
#include <thread>
#include <atomic>
#include <sstream>
#include <map>
#include <random>
using namespace mooncake;
using namespace mooncake::memory_ha;
using async_simple::coro::syncAwait;
#define REQUIRE(x)                              \
    do {                                        \
        if (!(x)) throw std::runtime_error(#x); \
    } while (0)
static_assert(std::atomic<bool>::is_always_lock_free);
static std::atomic<bool> shutdown_requested{false};

static void OnTermination(int) {
    shutdown_requested.store(true, std::memory_order_relaxed);
}

static int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}
struct ApplyMetrics {
    std::atomic<uint64_t> frames{0}, images{0}, decode_us{0}, native_us{0},
        index_us{0}, wall_us{0};

    void Append(std::ostream& out, std::string_view role) const {
        const auto label = "{role=\"" + std::string(role) + "\"} ";
        out << "\nmemory_ha_frame_apply_total" << label << frames.load()
            << "\nmemory_ha_frame_apply_images_total" << label << images.load()
            << "\nmemory_ha_frame_decode_seconds_total" << label
            << decode_us.load() / 1e6
            << "\nmemory_ha_frame_native_apply_seconds_total" << label
            << native_us.load() / 1e6
            << "\nmemory_ha_frame_index_apply_seconds_total" << label
            << index_us.load() / 1e6
            << "\nmemory_ha_frame_apply_wall_seconds_total" << label
            << wall_us.load() / 1e6 << "\n";
    }
};
struct MemberState {
    bool ready{};
    bool eligible{};
    bool leader{};
    CommitCursor cursor;
    struct_pack::compatible<bool, 300> owned_baselines;
};
// A peer advertises its applied digest and optionally serves committed history.
// The receiver independently authenticates the chain against its etcd cursor.
struct GossipReply {
    int source;
    bool leader;
    CommitCursor cursor;
    std::vector<CommitFrame> frames;
};
class ReplicationEndpoint {
   public:
    int member_id = -1;
    std::atomic<uint64_t> gossip_exchanges{0}, gossip_served_frames{0};
    VolatileReplica* replica{};
    std::atomic<bool>* leader{};
    BaselineSource* baseline{};
    std::mutex role_mutex;
    CommitResult Prepare(const CommitFrame& frame) {
        std::lock_guard lock(role_mutex);
        return leader->load() ? CommitResult::NotReady
                              : replica->Prepare(frame);
    }
    CommitResult Apply() {
        std::lock_guard lock(role_mutex);
        return leader->load() ? CommitResult::NotReady
                              : replica->ApplyCommitted();
    }
    CommitResult CatchUp(const std::vector<CommitFrame>& frames) {
        std::lock_guard lock(role_mutex);
        return !leader->load() && replica->Ready()
                   ? replica->CatchUpCommitted(frames, false)
                   : CommitResult::NotReady;
    }
    std::vector<CommitFrame> History(const CommitCursor& after) {
        return replica->HistorySlice(after);
    }
    GossipReply ExchangeDigest(const CommitCursor& after, bool request_delta) {
        ++gossip_exchanges;
        GossipReply reply{member_id, leader->load(), replica->Cursor(), {}};
        if (request_delta && reply.cursor.generation == after.generation &&
            reply.cursor.sequence > after.sequence) {
            reply.frames = replica->HistorySlice(after);
            gossip_served_frames += reply.frames.size();
        }
        return reply;
    }
    BaselineHeader BeginBaseline() { return baseline->Begin(); }
    BaselineHeader BeginOwnedBaseline(const std::string& receiver,
                                      const std::string& request) {
        return baseline->Begin(receiver, request);
    }
    BaselineChunk ReadBaseline(uint64_t session, uint64_t offset) {
        return baseline->Read(session, offset);
    }
    bool EndBaseline(uint64_t session) { return baseline->End(session); }
    MemberState State() {
        return {replica->Ready(), replica->Eligible(), leader->load(),
                replica->Cursor(), true};
    }
};
class PeerConnection {
   public:
    explicit PeerConnection(std::string host, int port, int timeout_ms = 100)
        : host_(std::move(host)), port_(port), timeout_ms_(timeout_ms) {}
    template <auto Method, class... Args>
    auto Call(Args&&... args) {
        return CallFor<Method>(std::chrono::milliseconds(timeout_ms_),
                               std::forward<Args>(args)...);
    }

    template <auto Method, class... Args>
    auto CallFor(std::chrono::milliseconds timeout, Args&&... args) {
        if (std::chrono::steady_clock::now() < retry_at_)
            throw std::runtime_error("peer backoff");
        if (!client_) {
            client_ = std::make_unique<coro_rpc::coro_rpc_client>();
            auto connected = syncAwait(client_->connect(
                host_, std::to_string(port_), std::chrono::milliseconds(150)));
            if (connected) {
                client_.reset();
                retry_at_ = std::chrono::steady_clock::now() +
                            std::chrono::milliseconds(500);
                throw std::runtime_error("peer connect");
            }
        }
        auto result = syncAwait(
            client_->call_for<Method>(timeout, std::forward<Args>(args)...));
        if (!result) {
            client_.reset();
            retry_at_ = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(500);
        }
        return result;
    }

   private:
    std::string host_;
    int port_, timeout_ms_;
    std::unique_ptr<coro_rpc::coro_rpc_client> client_;
    std::chrono::steady_clock::time_point retry_at_{};
};
static BaselineChunk ReadBaselineChunk(PeerConnection& connection,
                                       uint64_t session, uint64_t offset) {
    constexpr auto kChunkRpcTimeout = std::chrono::milliseconds(2000);
    constexpr auto kRetryDelay = std::chrono::milliseconds(550);
    constexpr int kMaxAttempts = 4;
    for (int attempt = 1; attempt <= kMaxAttempts; ++attempt) {
        try {
            auto result = connection.CallFor<&ReplicationEndpoint::ReadBaseline>(
                kChunkRpcTimeout, session, offset);
            if (result) {
                // The source caches its last chunk. Repeat only the same
                // offset after a transport failure, even if it processed it.
                return std::move(*result);
            }
            std::cerr << "BASELINE_CHUNK_RETRY session=" << session
                      << " offset=" << offset << " attempt=" << attempt
                      << " error=" << result.error().msg << std::endl;
        } catch (const std::exception& error) {
            std::cerr << "BASELINE_CHUNK_RETRY session=" << session
                      << " offset=" << offset << " attempt=" << attempt
                      << " error=" << error.what() << std::endl;
        }
        if (attempt < kMaxAttempts) std::this_thread::sleep_for(kRetryDelay);
    }
    throw std::runtime_error("baseline chunk transport retries exhausted at " +
                             std::to_string(offset));
}
// These are the KV-cache protocol methods supported by this runtime. Advanced
// weight, copy/move, NoF and in-place upsert routes are deliberately absent:
// accepting unreplicated writes to another metadata family would be unsafe.
template <auto... Methods>
static void Pooled(coro_rpc::coro_rpc_server& server,
                   WrappedMasterService& service, RpcWorkerPool& pool) {
    (pool.Register<Methods>(server, service), ...);
}
struct MemoryHeartbeat {
    MasterService& native;
    EtcdCommitAuthority& authority;
    uint64_t term;
    std::atomic<bool>& ready;
    tl::expected<PingResponse, ErrorCode> Ping(const UUID& id) {
        MasterMetricManager::instance().inc_ping_requests();
        if (!ready.load() || authority.CheckLeader(term) != FenceResult::Valid)
            return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
        return PingResponse(term, native.RefreshMemoryHaHeartbeat(id));
    }
};
static void RegisterCacheRpc(coro_rpc::coro_rpc_server& server,
                             WrappedMasterService& service, RpcWorkerPool& pool,
                             RpcWorkerPool& reports) {
    // Do not expose legacy allocation RPCs: they cannot be paired with a
    // generation-fenced completion and would strand reserved RAM.
    Pooled<&WrappedMasterService::ServiceReady,
           &WrappedMasterService::ExistKey, &WrappedMasterService::ProbeKey,
           &WrappedMasterService::BatchProbeKey,
           &WrappedMasterService::BatchQueryIp,
           &WrappedMasterService::BatchReplicaClear,
           &WrappedMasterService::GetReplicaListForAdmin,
           &WrappedMasterService::BatchGetReplicaListForAdmin,
           &WrappedMasterService::PutRevokeFenced,
           &WrappedMasterService::BatchPutRevokeFenced,
           &WrappedMasterService::Remove, &WrappedMasterService::BatchRemove,
           &WrappedMasterService::BatchUpdateSoftPin,
           &WrappedMasterService::MountSegment,
           &WrappedMasterService::ReMountSegment,
           &WrappedMasterService::UnmountSegment,
           &WrappedMasterService::GracefulUnmountSegment,
           &WrappedMasterService::GetFsdir,
           &WrappedMasterService::GetStorageConfig,
           &WrappedMasterService::QuerySegmentStatus,
           &WrappedMasterService::QuerySegmentStatusById,
           &WrappedMasterService::MountLocalDiskSegment,
           &WrappedMasterService::UnmountLocalDiskSegment,
           &WrappedMasterService::OffloadObjectHeartbeat,
           &WrappedMasterService::ReportSsdCapacity,
           &WrappedMasterService::EvictDiskReplica,
           &WrappedMasterService::EvictDiskReplicaIfCurrent,
           &WrappedMasterService::PollRemoveAll,
           &WrappedMasterService::FetchTasks,
           &WrappedMasterService::MarkTaskToComplete,
           &WrappedMasterService::PromotionObjectHeartbeat>(server, service,
                                                            pool);
    pool.Register<&WrappedMasterService::BatchExistKey, true, rpc_worker_pool_detail::PublishKind::Existence>(server,service);
    pool.Register<&WrappedMasterService::GetReplicaList, true, rpc_worker_pool_detail::PublishKind::ReadLease>(server, service);
    pool.Register<&WrappedMasterService::BatchGetReplicaList, true, rpc_worker_pool_detail::PublishKind::ReadLease>(server, service);
    pool.Register<&WrappedMasterService::PutStartFenced, true, rpc_worker_pool_detail::PublishKind::Reservation>(server, service);
    pool.Register<&WrappedMasterService::BatchPutStartFenced, true, rpc_worker_pool_detail::PublishKind::Reservation>(server, service);
    pool.Register<&WrappedMasterService::PutEndFenced, true, rpc_worker_pool_detail::PublishKind::Completion>(server, service);
    pool.Register<&WrappedMasterService::BatchPutEndFenced, true, rpc_worker_pool_detail::PublishKind::Completion>(server, service);
    reports.Register<&WrappedMasterService::NotifyOffloadSuccess, true,
                     rpc_worker_pool_detail::PublishKind::DiskReport>(server,
                                                                      service);
    // This RPC fences and commits each bounded chunk in MasterService. An
    // outer handler scope would recreate the full watermark-eviction lock.
    pool.Register<&WrappedMasterService::BatchEvictDiskReplica, false>(
        server, service);
}
int main(int argc, char** argv) {
    if (argc == 3 && std::string(argv[1]) == "--status") {
        coro_rpc::coro_rpc_client client;
        REQUIRE(!syncAwait(client.connect("127.0.0.1", argv[2])));
        auto state = syncAwait(client.call<&ReplicationEndpoint::State>());
        REQUIRE(state);
        std::cout << "ready=" << state->ready << " eligible=" << state->eligible
                  << " leader=" << state->leader
                  << " sequence=" << state->cursor.sequence
                  << " digest=" << state->cursor.digest << std::endl;
        return 0;
    }
    if (argc >= 4 && std::string(argv[1]) == "--inspect") {
        coro_rpc::coro_rpc_client client;
        REQUIRE(!syncAwait(client.connect("127.0.0.1", argv[2])));
        for (int n = 3; n < argc; ++n) {
            auto reply = syncAwait(
                client.call<&WrappedMasterService::GetReplicaListForAdmin>(
                    std::string(argv[n]), std::string("default")));
            int ram = 0, disk = 0;
            uint64_t bytes = 0;
            if (reply && *reply)
                for (const auto& r : (**reply).replicas) {
                    if (r.is_memory_replica()) {
                        ++ram;
                        bytes =
                            r.get_memory_descriptor().buffer_descriptor.size_;
                    }
                    if (r.is_local_disk_replica()) {
                        ++disk;
                        bytes = r.get_local_disk_descriptor().object_size;
                    }
                }
            std::cout << "KEY " << argv[n] << " ram=" << ram << " ssd=" << disk
                      << " bytes=" << bytes << std::endl;
        }
        return 0;
    }
    if (argc == 2 && std::string(argv[1]) == "--help") {
        std::cout << "Volatile RAM/SSD metadata HA (three fixed voters)\n"
                  << "--enable_memory_ha=true --memory_ha_member_id=0 "
                     "--cluster_id=<namespace>\n"
                  << "--etcd_endpoints=etcd://IP:PORT;IP:PORT;IP:PORT "
                     "--memory_ha_peers=IP,IP,IP\n"
                  << "--rpc_port_base=42151 --replication_port_base=42651 "
                     "--rpc_address=0.0.0.0\n"
                  << "--metrics_port=42213 --ha_leader_lease_ttl_sec=5\n"
                  << "--enable_oplog=false --enable_oplog_snapshot=false\n"
                  << "--memory_ha_bootstrap_timeout_sec=300 "
                     "--memory_ha_bootstrap_tail_mib=256\n"
                  << "SDK writes require MC_MEMORY_HA=1. All-Master memory "
                     "loss is not recoverable without rescanning.\n";
        return 0;
    }
    RuntimeConfig runtime;
    try {
        runtime = RuntimeConfig::Parse(argc, argv);
    } catch (const std::invalid_argument& error) {
        std::cerr << "HA_CONFIG_ERROR " << error.what() << std::endl;
        return 2;
    }
    const int member = runtime.member, base_port = runtime.rpc_base,
              replication_base = runtime.replication_base;
    const auto& ns = runtime.cluster;
    const auto& hosts = runtime.hosts;
    const auto& bind_address = runtime.bind;
    ha::HABackendSpec spec;
    spec.type = ha::HABackendType::ETCD;
    spec.connstring = runtime.etcd;
    spec.cluster_namespace = ns;
    spec.leader_lease_ttl_sec = runtime.lease_seconds;
    auto election = ha::CreateLeaderCoordinator(spec);
    REQUIRE(election);
    EtcdCommitAuthority authority(spec);
    const char* raw_mode = std::getenv("MC_MEMORY_HA_ADDRESS_MODE");
    const std::string address_mode = raw_mode ? raw_mode : "wait";
    if (address_mode != "wait" && address_mode != "range") {
        std::cerr << "Unsupported MC_MEMORY_HA_ADDRESS_MODE" << std::endl;
        return 2;
    }
    const std::string fold_setting = std::getenv("MC_MEMORY_HA_FOLD") ?
        std::getenv("MC_MEMORY_HA_FOLD") : "0";
    REQUIRE(fold_setting=="0" || fold_setting=="1" || fold_setting=="2");
    const bool fold = fold_setting!="0";
    REQUIRE(!fold || address_mode=="range");
    const char* retention = std::getenv("MC_MEMORY_HA_DISCARD_RAM");
    if (retention && std::string_view(retention) != "0" &&
        std::string_view(retention) != "1") {
        std::cerr << "Invalid MC_MEMORY_HA_DISCARD_RAM" << std::endl;
        return 2;
    }
    discard_ram_on_failover = retention && std::string_view(retention) == "1";
    if (discard_ram_on_failover && (!fold || address_mode != "range" ||
        !std::getenv("MC_MEMORY_HA_EVENTUAL") ||
        std::string_view(std::getenv("MC_MEMORY_HA_EVENTUAL")) != "1")) {
        std::cerr << "Discard-RAM requires folded eventual range allocation" << std::endl;
        return 2;
    }
    // A serving member with a cached lease proof requires a handover delay
    // on every eligible successor. Pin the protocol cluster-wide.
    const char* proof_mode = std::getenv("MC_MEMORY_HA_SHORT_PROOF_V1");
    if (proof_mode && std::string_view(proof_mode) != "0" &&
        std::string_view(proof_mode) != "1") {
        std::cerr << "Invalid MC_MEMORY_HA_SHORT_PROOF_V1" << std::endl;
        return 2;
    }
    const bool short_proofs = proof_mode && std::string_view(proof_mode) == "1";
    // Legacy masters require generation == cluster namespace. The '/' cannot
    // occur in a valid namespace, so old binaries also reject guarded groups.
    const char* credit = std::getenv("MC_MEMORY_HA_SHADOW_READ_CREDIT");
    if (credit && std::string_view(credit) != "0" &&
        std::string_view(credit) != "1")
        return 2;
    shadow_read_credit = credit && std::string_view(credit) == "1";
    if (shadow_read_credit && (!short_proofs || discard_ram_on_failover ||
                               !fold || address_mode != "range"))
        return 2;
    const char* recycling = std::getenv("MC_MEMORY_HA_RETURN_WINDOWS");
    if (recycling && std::string_view(recycling) != "0" &&
        std::string_view(recycling) != "1")
        return 2;
    const bool reusable = recycling && std::string_view(recycling) == "1";
    if (reusable && (!shadow_read_credit || !fold || address_mode != "range"))
        return 2;
    const std::string generation =
        (reusable             ? "ha-sealed-v1/"
         : shadow_read_credit ? "ha-credit-v1/"
                              : "ha-v3/") +
        address_mode + "/" + (fold ? "fold/" : "full/") +
        (discard_ram_on_failover ? "discard/" : "retain/") +
        (short_proofs ? "bounded-proof/" : "exact-proof/") + ns;
    auto initial = authority.InitializeEmptyGeneration(generation);
    REQUIRE(initial == CommitResult::Ok || initial == CommitResult::Duplicate ||
            initial == CommitResult::NotReady);
    auto cursor = authority.ReadCommitted();
    if (!cursor || cursor->generation != generation) {
        std::cerr << "HA generation missing or incompatible with configured "
                     "address/retention policy; refusing to join cluster "
                  << ns << std::endl;
        return 2;
    }
    if (!authority.CheckMembership(runtime.Membership())) {
        std::cerr << "HA_MEMBERSHIP_REJECTED cluster=" << ns
                  << " configured=" << runtime.Membership()
                  << " reason=mismatch_or_etcd_unavailable" << std::endl;
        return 78;
    }
    WrappedMasterServiceConfig config;
    config.enable_oplog = false;
    config.enable_metric_reporting = false;
    config.enable_offload = true;
    config.offload_cap_ratio = runtime.offload_cap_ratio;
    config.offloading_queue_limit = runtime.offloading_queue_limit;
    config.eviction_high_watermark_ratio =
        runtime.eviction_high_watermark_ratio;
    config.eviction_ratio = runtime.eviction_ratio;
    config.client_active_ttl_sec = runtime.client_ttl_seconds;
    config.default_kv_lease_ttl = runtime.kv_lease_ms;
    config.cluster_id = ns;
    WrappedMasterService service(config);
    auto& native = service.MemoryHaService();
    REQUIRE(native.BeginMemoryReplica());
    std::atomic<bool> is_leader{false};
    std::atomic<bool> service_ready{false};
    std::atomic<uint64_t> rejected_io{0};
    std::atomic<uint64_t> term{0};
    std::atomic<uint64_t> generation_limit{0};
    auto get_ids = [&](uint64_t need) {
        return authority.Grant("writer-generation",UINT64_MAX-1,need,term.load());
    };
    std::atomic<uint64_t> elided{}, merged_batches{}, merged_images{};
    struct Grants {
        uint64_t term = 0;
        std::vector<EtcdCommitAuthority::Window> windows;
        std::optional<uint64_t> unissued;
    };
    struct GrantLane {std::mutex mu; std::map<std::string,Grants> grants;};
    std::array<GrantLane,128> grant_lanes;
    struct RegionRef { std::weak_ptr<MemoryRangeAllocator> region; std::string id; uint64_t term=0; EtcdCommitAuthority::Window w{}; };
    std::atomic<uint64_t> range_grants{}, range_allocs{}, skipped_waits{}, exhausted_grants_skipped{};
    if (address_mode == "range") {
        allocate_epoch = [&](BufferAllocatorBase& base, size_t size) -> std::unique_ptr<AllocatedBuffer> {
            auto* a = dynamic_cast<MemoryRangeAllocator*>(&base);
            const auto epoch = term.load();
            if (!a || !epoch || !is_leader.load() || !size) return {};
            // Registered Store segment name and base remain stable across
            // Master failover. No grant may expire or move to a different term.
            thread_local std::map<MemoryRangeAllocator*,RegionRef> local_refs;
            auto& ref=local_refs[a];
            if (ref.region.expired()) {
                ref.term=0; ref.region=a->shared_from_this();
                ref.id=IndexHex(IndexHash(struct_pack::serialize<std::string>(a->getSegmentName(),a->base())));
            }
            // The shared allocator still checks its free and quarantine maps
            // under its lock; this hint only avoids the outer per-region lock.
            if (ref.term==epoch) {
                if (auto buf=a->AllocateInWindow(ref.w.first,ref.w.second,size)) {
                    ++range_allocs;return buf;
                }
            }
            const auto& id=ref.id;
            auto& lane=grant_lanes[std::hash<std::string>{}(id)%grant_lanes.size()];
            std::lock_guard lock(lane.mu);
            auto& local=lane.grants[id];
            if (local.term != epoch) local = Grants{epoch, {}, {}};
            for (auto it=local.windows.rbegin(); it!=local.windows.rend(); ++it) {
                if (auto buf = a->AllocateInWindow(it->first,it->second,size)) {
                    ref.term=epoch;ref.w=*it;
                    ++range_allocs;
                    return buf;
                }
            }
            // This bound only covers never-issued bytes. Holes in this term's
            // existing windows were checked above and remain reusable.
            if (local.unissued && size > *local.unissued) {
                ++exhausted_grants_skipped;
                return {};
            }
            std::optional<uint64_t> remaining;
            auto w = authority.Grant(id, a->capacity(), size, epoch, true, &remaining);
            if (remaining) local.unissued = remaining;
            if (!w) return {};
            local.windows.push_back(*w);ref.term=epoch;ref.w=*w;
            ++range_grants;
            LOG(INFO) << "epoch_grant region=" << id << " term=" << epoch
                      << " base=" << a->base() << " from=" << w->first << " end=" << w->second;
            auto buf = a->AllocateInWindow(w->first,w->second,size);
            if (buf) ++range_allocs;
            return buf;
        };
    }
    ReusableWindows reusable_windows(authority);
    if (reusable) {
        allocate_epoch = [&](BufferAllocatorBase& base,
                             size_t size) -> std::unique_ptr<AllocatedBuffer> {
            auto* a = dynamic_cast<MemoryRangeAllocator*>(&base);
            if (!a || !is_leader.load()) return {};
            return reusable_windows.Allocate(*a, size, term.load());
        };
    }
    CommittedImageIndex committed_index;
    NativeImageApplier native_applier(native, runtime.apply_workers);
    NativeReplayQueue materializer(native_applier);
    ApplyMetrics leader_apply, follower_apply;
    ReplicaExecutor index_worker(1);
    ThreadPool patch_worker(1);
    const PersistentIndex::SubmitPatch submit_patch =
        [&](std::function<void()> task) {
            patch_worker.enqueue(std::move(task));
        };
    auto apply_tx = [&](const TransactionImage& transaction, uint64_t sequence) {
        using Clock = std::chrono::steady_clock;
        const auto micros = [](Clock::duration elapsed) {
            return std::chrono::duration_cast<std::chrono::microseconds>(
                       elapsed).count();
        };
        const bool leader = is_leader.load();
        auto& timings = leader ? leader_apply : follower_apply;
        const auto started = Clock::now();
        auto* tx = &transaction;
        const auto decoded = Clock::now();

        auto apply_index = [&](CommittedImageIndex& index) {
            const auto start = Clock::now();
            const bool ok = index.Apply(
                *tx, runtime.apply_workers > 1 ? &submit_patch : nullptr);
            timings.index_us += micros(Clock::now() - start);
            return ok;
        };
        // Readers of the previous image finish before mutating the live hash buckets.
        if (!leader) materializer.Submit(*tx,committed_index);
        if (!apply_index(committed_index)) return false;
        timings.decode_us += micros(decoded - started);
        timings.wall_us += micros(Clock::now() - started);
        timings.images += tx->objects.size();
        ++timings.frames;
        return true;
    };
    // A packed frame carries ordered subtransactions. Keep each native
    // transition intact, including intermediate address ownership and catalog
    // changes; eligibility advances only after the complete frame applies.
    constexpr std::string_view pack_tag{"MCPACK01"};
    constexpr std::string_view compressed_tag{"MCZSTD01"};
    std::atomic<uint64_t> wire_before{},wire_after{};
    ReplicaExecutor fresh_workers(runtime.apply_workers);
    std::atomic<uint64_t> fresh_applied{},fresh_runs{};
    auto apply_packed=[&](std::vector<TransactionImage>& list,uint64_t sequence) {
        struct Hash {size_t operator()(const IndexDigest& k) const {
            size_t v;std::memcpy(&v,k.data(),sizeof(v));return v;
        }};
        TransactionImage joined;
        std::vector<IndexDigest> keys;
        std::unordered_set<IndexDigest,Hash> seen;
        std::string topology;
        auto flush=[&] {
            if (keys.empty()) return true;
            const size_t lanes=runtime.apply_workers;
            std::vector<std::vector<size_t>> bins(lanes);
            for(size_t i=0;i<keys.size();++i) bins[FlatImageIndex::Lane(keys[i],lanes)].push_back(i);
            std::vector<std::future<CommitResult>> futures;
            bool ok=true;
            // References remain valid until all tasks have returned.
            try {
                for(size_t l=0;l<lanes;++l) if(!bins[l].empty())
                    futures.push_back(fresh_workers.Submit([&,l]{
                        for (auto i:bins[l]) {
                            auto entry=std::make_shared<PersistentIndex::Entry>();
                            entry->key=keys[i];
                            entry->payload=struct_pack::serialize<std::string>(joined.objects[i]);
                            entry->value_digest=IndexHash(entry->payload);
                            if(!committed_index.objects.InsertFreshOwned(keys[i],std::move(entry)))
                                return CommitResult::Conflict;
                        }
                        return CommitResult::Ok;
                    }));
            } catch(...) {ok=false;}
            for(auto& task:futures) try {if(task.get()!=CommitResult::Ok)ok=false;}
                                    catch(...){ok=false;}
            if(!ok)return false;
            committed_index.objects.FinishFresh(keys.size());
            committed_index.catalog=std::make_shared<CatalogImage>(joined.catalog);
            fresh_applied+=keys.size();++fresh_runs;
            if(!is_leader.load()) materializer.Submit(std::move(joined),committed_index,true);
            joined=TransactionImage{};keys.clear();seen.clear();topology.clear();
            return true;
        };
        for (auto& tx:list) {
            auto top=struct_pack::serialize<std::string>(tx.catalog.regions,tx.catalog.disks);
            if(!keys.empty() && (top!=topology || keys.size()+tx.objects.size()>8192) && !flush())return false;
            bool candidate=!committed_index.quarantine && !tx.objects.empty();
            std::vector<IndexDigest> additions;
            if(candidate) for(const auto& obj:tx.objects) {
                if(obj.removed || obj.processing || obj.object.metadata.replicas.empty() ||
                   CommittedImageIndex::HasPendingRam(obj)) {candidate=false;break;}
                auto k=CommittedImageIndex::ObjectKey(obj);
                if(committed_index.objects.Find(k) || !seen.insert(k).second){candidate=false;break;}
                additions.push_back(k);
            }
            if(!candidate) {
                if(!flush() || !apply_tx(tx,sequence)) return false;
                seen.clear();
                continue;
            }
            topology=std::move(top);
            if (joined.catalog.next_replica_id && tx.catalog.next_replica_id &&
                *joined.catalog.next_replica_id>*tx.catalog.next_replica_id) return false;
            joined.catalog=std::move(tx.catalog);
            keys.insert(keys.end(),additions.begin(),additions.end());
            joined.objects.insert(joined.objects.end(),std::make_move_iterator(tx.objects.begin()),
                                  std::make_move_iterator(tx.objects.end()));
        }
        return flush();
    };
    // Only the synchronous publisher thread can borrow this vector. A follower,
    // recovery replay, or a different cursor always decodes the sealed frame.
    struct BorrowedLocalFrame {const CommitCursor* cursor;std::vector<TransactionImage>* txs;};
    static thread_local BorrowedLocalFrame borrowed{};
    struct ProjectionItem {std::vector<TransactionImage> list;uint64_t sequence;};
    constexpr size_t projection_limit=16*1024*1024;
    std::atomic<uint64_t> projection_ticket{}, projected_frames{};
    EventualPublisher<ProjectionItem> projection(projection_limit,[&](auto& work) {
        for(auto& item:work) {
            if(!apply_packed(item.list,item.sequence)) {
                std::cerr<<"LEADER_PROJECTION_FAILED sequence="<<item.sequence<<std::endl;
                std::_Exit(70);
            }
            ++projected_frames;
        }
        return true;
    });
    auto drain_projection=[&] {
        if(!projection.Wait(projection_ticket.load())) std::_Exit(70);
    };
    std::atomic<uint64_t> borrowed_frames{};
    auto apply = [&](const CommitFrame& frame) {
        if (borrowed.cursor && borrowed.txs && is_leader.load() &&
            *borrowed.cursor == frame.next) {
            ++borrowed_frames;
            size_t size=sizeof(ProjectionItem);
            for(const auto& tx:*borrowed.txs)size+=struct_pack::get_needed_size(tx).size()+sizeof(TransactionImage);
            if(size<=projection_limit){
                auto ticket=projection.Submit({std::move(*borrowed.txs),frame.next.sequence},size,0);
                if(!ticket) return false;
                projection_ticket.store(ticket);
                return true;
            }
            drain_projection();
            return apply_packed(*borrowed.txs,frame.next.sequence);
        }
        std::string inflated;
        std::string_view encoded=frame.payload;
        if (encoded.starts_with(compressed_tag)) {
            encoded.remove_prefix(compressed_tag.size());
            auto size=ZSTD_getFrameContentSize(encoded.data(),encoded.size());
            if (size==0 || size>3*1024*1024) return false;
            inflated.resize(size);
            if (ZSTD_decompress(inflated.data(),size,encoded.data(),encoded.size())!=size) return false;
            encoded=inflated;
            if (!encoded.starts_with(pack_tag)) return false;
        }
        if (encoded.starts_with(pack_tag)) {
            auto body = encoded.substr(pack_tag.size());
            auto packed = struct_pack::deserialize<std::vector<TransactionImage>>(body);
            if (!packed || packed->empty()) return false;
            // The exact quorum frame is already retained by VolatileReplica.
            // Queue a structurally validated batch; require full ordered projection
            // before baseline capture, direct fallback, or opening a business port.
            size_t weight = sizeof(ProjectionItem);
            for (const auto& tx : *packed)
                weight += sizeof(TransactionImage) + struct_pack::get_needed_size(tx).size();
            if (weight <= projection_limit) {
                auto ticket = projection.Submit({std::move(*packed),frame.next.sequence},weight,0);
                if (!ticket) return false;
                projection_ticket.store(ticket);
                return true;
            }
            drain_projection();
            return apply_packed(*packed,frame.next.sequence);
        }
        drain_projection();
        auto tx = struct_pack::deserialize<TransactionImage>(frame.payload);
        return tx && apply_tx(*tx, frame.next.sequence);
    };
    const RecoveryLimits recovery{
        std::chrono::seconds(runtime.bootstrap_timeout_seconds),
        size_t(runtime.bootstrap_tail_mib) * 1024 * 1024};
    VolatileReplica replica(authority, apply, FrameDigest, 3 * 1024 * 1024,
                            recovery);
    if (cursor->sequence == 0) {
        REQUIRE(replica.InstallBaseline(*cursor) == CommitResult::Ok);
    } else {
        REQUIRE(replica.SetColdGeneration(cursor->generation));
    }
    VolatileCommitCoordinator writer(
        authority, replica, std::to_string(member), {"0", "1", "2"},
        std::chrono::milliseconds(runtime.ack_timeout_ms),
        std::chrono::milliseconds(runtime.quorum_grace_ms));
    BaselineSource baseline(replica, committed_index, recovery.timeout);
    baseline.drain_projection=drain_projection;
    ReplicationEndpoint endpoint;
    endpoint.member_id = member;
    endpoint.replica = &replica;
    const auto mode = std::getenv("MC_MEMORY_HA_GOSSIP");
    const bool gossip = mode && std::string(mode) == "1";
    std::atomic<int> preferred_voter{(member + 1) % 3};
    std::array<std::atomic<uint64_t>, 3> gossip_from_follower{}, gossip_from_leader{}, direct_prepares{};
    std::atomic<uint64_t> gossip_digest_conflicts{0};
    std::array<uint64_t, 3> staged_follower{}, staged_leader{};
    endpoint.leader = &is_leader;
    endpoint.baseline = &baseline;
    // A replacement hostNetwork Pod can overlap the retiring listener. Never
    // campaign until we own the replication port. YLT cannot restart an
    // acceptor after a failed listen, so each retry uses a fresh server.
    std::unique_ptr<coro_rpc::coro_rpc_server> replication_server;
    const auto bind_deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(20);
    for (unsigned attempt = 1;; ++attempt) {
        replication_server = std::make_unique<coro_rpc::coro_rpc_server>(
            4, replication_base + member, bind_address, std::chrono::seconds(0),
            true);
        replication_server->register_handler<
            &ReplicationEndpoint::Prepare, &ReplicationEndpoint::Apply,
            &ReplicationEndpoint::State, &ReplicationEndpoint::History,
            &ReplicationEndpoint::CatchUp, &ReplicationEndpoint::BeginBaseline,
            &ReplicationEndpoint::BeginOwnedBaseline,
            &ReplicationEndpoint::ReadBaseline, &ReplicationEndpoint::EndBaseline,
            &ReplicationEndpoint::ExchangeDigest>(&endpoint);
        auto started = replication_server->async_start();
        if (!started.hasResult()) break;
        const bool expired = std::chrono::steady_clock::now() >= bind_deadline;
        if (expired || attempt % 10 == 1)
            std::cerr << "HA_LISTEN_FAILED role=replication member=" << member
                      << " address=" << bind_address
                      << " port=" << replication_base + member
                      << " attempt=" << attempt << " exhausted=" << expired
                      << std::endl;
        if (expired) std::_Exit(78);
        replication_server.reset();
        std::this_thread::sleep_for(std::chrono::milliseconds(250));
    }
    std::vector<std::shared_ptr<PeerConnection>> connections;
    std::vector<ReplicaPeer> peers;
    for (int i = 0; i < 3; ++i)
        if (i != member) {
            connections.emplace_back(std::make_shared<PeerConnection>(
                hosts[i], replication_base + i, runtime.peer_timeout_ms));
            auto connection = connections.back();
            peers.push_back(
                {std::to_string(i),
                 [connection, i, &direct_prepares](const auto& frame) {
                     ++direct_prepares[i];
                     auto r =
                         connection->Call<&ReplicationEndpoint::Prepare>(frame);
                     // Catch-up belongs to the receiver's background loop.
                     // Performing a large bootstrap/tail replay inside a live
                     // commit causes head-of-line blocking and can turn one
                     // rejoining peer into a cluster outage.
                     if (r && *r == CommitResult::Gap) {
                         // A cold voter can install this already-published
                         // frame by baseline without having last_applied_.
                         // Require its exact authoritative cursor. Apply()
                         // must still respond successfully on this voter.
                         auto state = connection->Call<&ReplicationEndpoint::State>();
                         if (state && state->ready && state->eligible &&
                             state->cursor == frame.next)
                             return CommitResult::Duplicate;
                     }
                     return r ? *r : CommitResult::NotReady;
                 },
                 [connection, i, &preferred_voter] {
                     auto r = connection->Call<&ReplicationEndpoint::Apply>();
                     if (r && (*r == CommitResult::Ok || *r == CommitResult::Duplicate))
                         preferred_voter.store(i);
                     return r ? *r : CommitResult::NotReady;
                 }});
        }
    std::string last_catalog;
    std::atomic<uint64_t> commits{0}, commit_ms{0}, visited_images{0},
        replicated_images{0};
    auto commit_payload = [&](std::string payload, size_t changed_count, size_t visited, std::vector<TransactionImage>* origin=nullptr, const std::function<void()>& receipt={}) {
            auto before = NowMs();
            CommitFrame frame;
            frame.previous = replica.Cursor();
            frame.next = {frame.previous.generation,
                          frame.previous.sequence + 1, term.load(), ""};
            frame.payload = std::move(payload);
            frame.next.digest = FrameDigest(frame);
            const auto sequence = frame.next.sequence;
            const auto local_cursor=frame.next;
            if (borrowed.cursor) std::_Exit(70);
            struct ClearBorrow {BorrowedLocalFrame& b;~ClearBorrow(){b={};}} clear{borrowed};
            if (origin) borrowed={&local_cursor,origin};
            auto result = [&] {
                if (!gossip) return writer.CommitQuorum(std::move(frame), peers);
                auto targets = peers;
                if (targets.back().id == std::to_string(preferred_voter.load()))
                    std::swap(targets.front(), targets.back());
                // One direct follower ordinarily receives the frame. Hedge on
                // the other if preparation or application stalls.
                return writer.CommitWithReceipt(std::move(frame), targets, std::chrono::milliseconds(8), receipt);
            }();
            if (result != CommitResult::Ok) {
                std::cerr << "COMMIT_FAILURE time_ms=" << NowMs()
                          << " result=" << int(result)
                          << " seq=" << sequence << std::endl;
                return false;
            }
            ++commits;
            commit_ms += NowMs() - before;
            visited_images += visited;
            replicated_images += changed_count;
            if (commits.load() % 100 == 0)
                std::cout << "COMMIT time_ms=" << NowMs()
                          << " seq=" << sequence
                          << " latency_ms=" << NowMs() - before
                          << " images=" << changed_count
                          << " visited=" << visited << std::endl;
            return true;
    };
    auto publish = [&](const CatalogImage& catalog, const std::vector<ObjectImage>& images) {
            drain_projection();
            auto bytes = struct_pack::serialize<std::string>(catalog);
            // Write guards also visit unchanged objects during maintenance.
            // Filter only identical consecutive states; retain every real
            // transition (especially pending -> complete -> removed) so address
            // quarantine stays exact.
            std::vector<ObjectImage> changed;
            // All input images live until the gate returns. Keep their addresses
            // for repeated keys without copying replica lists and strings.
            std::map<IndexDigest, const ObjectImage*> overlay;
            for (const auto& image : images) {
                const auto key = CommittedImageIndex::ObjectKey(image);
                const ObjectImage* prior = nullptr;
                std::optional<ObjectImage> stored;
                bool exists = false;
                if (auto it = overlay.find(key); it != overlay.end()) {
                    prior = it->second;
                    exists = true;
                } else if (auto old = committed_index.objects.Find(key)) {
                    exists = true;
                    // A processing RAM replica flag is derived from the image.
                    // If it differs the serialized images cannot be equal.
                    if (!image.removed &&
                        old->processing == CommittedImageIndex::HasPendingRam(image)) {
                        auto decoded =
                            struct_pack::deserialize<ObjectImage>(old->payload);
                        REQUIRE(decoded);
                        stored.emplace(std::move(*decoded));
                        prior = &*stored;
                    }
                }
                if (prior && prior->removed == image.removed &&
                    prior->processing == image.processing) {
                    auto comparable = stored ? std::move(*stored) : *prior;
                    comparable.captured_ms = image.captured_ms;
                    if (struct_pack::serialize<std::string>(comparable) ==
                        struct_pack::serialize<std::string>(image))
                        continue;
                } else if (!exists && image.removed) {
                    continue;
                }
                changed.push_back(image);
                overlay[key] = &image;
            }
            if (changed.empty() && bytes == last_catalog)
                return authority.CheckLeader(term.load()) == FenceResult::Valid;
            const auto count = changed.size();
            auto payload = struct_pack::serialize<std::string>(
                TransactionImage{catalog, std::move(changed)});
            if (!commit_payload(std::move(payload), count, images.size())) return false;
            last_catalog = std::move(bytes);
            return true;
    };
    using Kind = rpc_worker_pool_detail::PublishKind;
    const auto option = std::getenv("MC_MEMORY_HA_EVENTUAL");
    const bool eventual = option && std::string(option) == "1";
    std::atomic<uint64_t> async_images{0}, reservation_groups{0};
    std::atomic<uint64_t> grouped_tickets{0};
    auto publish_or_stop = [&](const TransactionImage& tx) {
        if (publish(tx.catalog, tx.objects)) return;
        std::cerr << "FENCED eventual publisher failed" << std::endl;
        std::_Exit(70);
    };
    const auto packing_option = std::getenv("MC_MEMORY_HA_PACK_COMMITS");
    const bool pack_commits = eventual && gossip && packing_option &&
                              std::string_view(packing_option) == "1";
    std::atomic<uint64_t> packed_frames{}, packed_transactions{};
    // The frame size and the maximum acknowledged-but-unmirrored backlog
    // are separate limits. A larger bounded queue absorbs short SSD-report
    // bursts without permitting a larger RPC or relaxing reuse barriers.
    uint64_t pending_images = 8192;
    if (const char* setting = std::getenv("MC_MEMORY_HA_MAX_PENDING_IMAGES")) {
        const std::string_view value(setting);
        const auto [end, error] = std::from_chars(
            value.data(), value.data() + value.size(), pending_images);
        if (error != std::errc{} || end != value.data() + value.size() ||
            pending_images < 8192 || pending_images > 65536) {
            std::cerr << "MC_MEMORY_HA_MAX_PENDING_IMAGES must be 8192..65536"
                      << std::endl;
            return 2;
        }
    }
    EventualPublisher<TransactionImage> publisher(
        pending_images,
        [&](auto& group) {
            if (fold || (address_mode == "wait" && pack_commits)) {
                // Every nontrivial mutation that survives fresh-create capture
                // stays in original transaction order. The consensus cursor
                // moves once for the complete wire frame, including disk-report
                // barriers.
                std::vector<TransactionImage> packed;
                size_t weight = 0, estimated = 64;
                auto send = [&](bool last) {
                    if (packed.empty()) return;
                    std::string wire(pack_tag);
                    wire += struct_pack::serialize<std::string>(packed);
                    if (wire.size() > 3 * 1024 * 1024) {
                        for (const auto& tx : packed) publish_or_stop(tx);
                    } else {
                        wire_before += wire.size();
                        if (wire.size() >= 8192) {
                            std::string compressed(compressed_tag);
                            compressed.resize(compressed_tag.size() +
                                              ZSTD_compressBound(wire.size()));
                            auto n = ZSTD_compress(
                                compressed.data() + compressed_tag.size(),
                                compressed.size() - compressed_tag.size(),
                                wire.data(), wire.size(), -3);
                            if (!ZSTD_isError(n) && n + compressed_tag.size() <
                                                        wire.size() * 7 / 8) {
                                compressed.resize(compressed_tag.size() + n);
                                wire.swap(compressed);
                            }
                        }
                        wire_after += wire.size();
                        auto end_catalog = struct_pack::serialize<std::string>(
                            packed.back().catalog);
                        const std::function<void()> receipt =
                            last ? std::function<void()>(
                                       [&] { publisher.ConfirmGroup(); })
                                 : std::function<void()>{};
                        if (!commit_payload(std::move(wire), weight, weight,
                                            &packed, receipt))
                            std::_Exit(70);
                        last_catalog = std::move(end_catalog);
                        ++packed_frames;
                        packed_transactions += packed.size();
                    }
                    packed.clear();
                    weight = 0;
                    estimated = 64;
                };
                for (auto& tx : group) {
                    const size_t cost =
                        struct_pack::get_needed_size(tx).size() + 16;
                    if (estimated + cost > 3 * 1024 * 1024) send(false);
                    estimated += cost;
                    weight += tx.objects.size();
                    packed.push_back(std::move(tx));
                }
                send(true);
                return true;
            }
            if (pack_commits && group.size() > 1) {
                std::string payload(pack_tag);
                payload += struct_pack::serialize<std::string>(group);
                if (payload.size() <= 1024 * 1024) {
                    size_t images = 0;
                    for (const auto& tx : group) images += tx.objects.size();
                    if (!commit_payload(std::move(payload), images, images))
                        std::_Exit(70);
                    last_catalog = struct_pack::serialize<std::string>(
                        group.back().catalog);
                    ++packed_frames;
                    packed_transactions += group.size();
                    return true;
                }
                // Preserve the per-frame wire limit even for large metadata.
                for (const auto& tx : group) publish_or_stop(tx);
                return true;
            }
            // Combining frames permits parallel replay of distinct keys. Only
            // new pending allocations may be combined: a replacement can
            // release a range subsequently used by another key, so preserve its
            // frame order.
            bool independent = group.size() > 1;
            if (independent) {
                std::set<IndexDigest> keys;
                for (const auto& tx : group) {
                    for (const auto& image : tx.objects) {
                        const auto key = CommittedImageIndex::ObjectKey(image);
                        if (image.removed || !image.processing ||
                            !CommittedImageIndex::HasPendingRam(image) ||
                            committed_index.objects.Find(key) ||
                            !keys.insert(key).second) {
                            independent = false;
                            break;
                        }
                    }
                    if (!independent) break;
                }
            }
            if (!independent) {
                for (const auto& tx : group) publish_or_stop(tx);
                return true;
            }
            grouped_tickets += group.size();
            auto& first = group.front();
            // The foreground splits groups at every catalog topology change.
            // Only contiguous reservation-only or completion-only groups merge.
            for (size_t i = 1; i < group.size(); ++i) {
                first.catalog = std::move(group[i].catalog);
                first.objects.insert(
                    first.objects.end(),
                    std::make_move_iterator(group[i].objects.begin()),
                    std::make_move_iterator(group[i].objects.end()));
            }
            publish_or_stop(first);
            return true;
        },
        shadow_read_credit);
    uint64_t submitted = 0;
    std::jthread window_retirement([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            if (reusable && service_ready.load() && is_leader.load())
                reusable_windows.Retire(
                    term.load(), finish_admission,
                    [&](bool wait, uint64_t ticket) -> uint64_t {
                        return wait ? uint64_t(publisher.Wait(ticket))
                                    : submitted;
                    });
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });
    std::string prior_catalog, prior_topology;
    std::optional<CatalogImage> admitted_catalog;
    std::atomic<uint64_t> deferrals{},deferred_ns{},serial_ns{};
    std::shared_ptr<MutationGate> gate;
    auto since=[](auto t){return std::chrono::duration_cast<std::chrono::nanoseconds>(
        std::chrono::steady_clock::now()-t).count();};
    // All voting members must use the same admission protocol. Positive
    // business-RPC proofs are bounded from the START of a linearizable Get.
    // Acquirers wait 200 ms before enabling native allocation/business RPC.
    // Keep the linearizable CAS for replication and durable range grants.
    auto boot_ns=[]() -> uint64_t {
        timespec ts{};
        if (::clock_gettime(CLOCK_BOOTTIME,&ts)!=0) std::_Exit(70);
        return uint64_t(ts.tv_sec)*1000000000ULL+ts.tv_nsec;
    };
    std::atomic<uint64_t> reused_proofs{}, slow_proofs{}, slow_uncached{};
    struct Proof { uint64_t epoch = 0, expires = 0; };
    std::mutex proof_mutex;
    Proof shared_proof;
    bool refresh_in_flight = false;
    std::condition_variable proof_refreshed;
    std::atomic<uint64_t> proof_reads{}, joined_refreshes{};
    // one term per serving process: even after a failed etcd read no proof
    // outlives its BOOTTIME deadline. Never spend time holding proof_mutex on IO.
    // All short-proof versions wait at least 200 ms after election. Limit
    // the longest proof to 80 ms, retaining 120 ms of separation even
    // with mixed 20/80 ms members. CLOCK_BOOTTIME includes suspend time.
    constexpr uint64_t activation_grace_ns = 200000000;
    static_assert(RuntimeConfig::kMaxProofMs * 1000000ULL <
                  activation_grace_ns / 2);
    const unsigned proof_ms = runtime.proof_ms;
    const uint64_t proof_ttl_ns = uint64_t(proof_ms) * 1000000ULL;
    const auto refresh_interval = std::chrono::milliseconds(proof_ms * 3 / 5);
    std::atomic<bool> epoch_revoked{};
    auto refresh_proof = [&](uint64_t epoch, bool proactive) {
        {
            std::unique_lock lock(proof_mutex);
            if (!epoch || epoch_revoked.load() || epoch != term.load()) return false;
            if (refresh_in_flight) {
                if (proactive) return false;
                ++joined_refreshes;
                proof_refreshed.wait_for(lock, std::chrono::milliseconds(20), [&] {
                    return !refresh_in_flight || epoch_revoked.load();
                });
                return shared_proof.epoch == epoch && boot_ns() < shared_proof.expires &&
                       !epoch_revoked.load();
            }
            if (!proactive && shared_proof.epoch == epoch && boot_ns() < shared_proof.expires)
                return true;
            refresh_in_flight = true;
        }
        ++proof_reads;
        const uint64_t start = boot_ns();
        auto fence = authority.CheckLeader(epoch);
        if (fence == FenceResult::Stale) epoch_revoked.store(true);
        bool valid;
        {
            std::lock_guard lock(proof_mutex);
            valid = fence == FenceResult::Valid && boot_ns() < start + proof_ttl_ns &&
                    epoch == term.load() && !epoch_revoked.load();
            if (valid) shared_proof = {epoch, start + proof_ttl_ns};
            refresh_in_flight = false;
        }
        proof_refreshed.notify_all();
        return valid;
    };
    // A cold group has no business replies to authorize. Keep the quorum
    // proof warm only after real demand. An idle-to-active transition still
    // performs the original linearizable refresh before issuing a reply.
    std::atomic<uint64_t> last_reply_activity_ns{};
    std::jthread proof_refresher([&](std::stop_token stop) {
        while (!stop.stop_requested()) {
            const uint64_t last = last_reply_activity_ns.load(std::memory_order_relaxed);
            const uint64_t now = boot_ns();
            if (last && now >= last && now - last <= 100000000ULL &&
                short_proofs && service_ready.load() && !epoch_revoked.load())
                refresh_proof(term.load(), true);
            std::this_thread::sleep_for(refresh_interval);
        }
    });
    auto may_reply = [&](uint64_t epoch) {
        if (!short_proofs) return authority.CheckLeader(epoch) == FenceResult::Valid;
        thread_local uint64_t activity_update = 0;
        const uint64_t access = boot_ns();
        if (access - activity_update >= 5000000ULL) {
            last_reply_activity_ns.store(access, std::memory_order_relaxed);
            activity_update = access;
        }
        thread_local Proof cached;
        auto valid = [&](const Proof& p) {
            return epoch && p.epoch == epoch && boot_ns() < p.expires &&
                   !epoch_revoked.load();
        };
        if (valid(cached)) { ++reused_proofs; return true; }
        for (unsigned attempt = 0; attempt < 3; ++attempt) {
            {
                std::lock_guard lock(proof_mutex);
                cached = shared_proof;
            }
            if (valid(cached)) { ++reused_proofs; return true; }
            if (epoch_revoked.load() || epoch != term.load()) break;
            ++slow_proofs;
            refresh_proof(epoch, false);
        }
        std::lock_guard lock(proof_mutex);
        cached = shared_proof;
        return valid(cached);
    };
    auto submit_mutations = [&](auto& images) {
            const auto image_count = images.size();
            CatalogImage catalog;
            if (FinishBatch::current && admitted_catalog) {
                catalog=*admitted_catalog;
                catalog.next_replica_id=native.MemoryReplicaIdFloor();
            } else {
                catalog=native.ExportMemoryCatalog();
                admitted_catalog=catalog;
            }
            if (!eventual) return publish(catalog, images);
            auto* scope = rpc_worker_pool_detail::PublishScope::current;
            const auto kind = scope ? scope->kind : Kind::Barrier;
            if (fold && catalog.next_replica_id && *catalog.next_replica_id > generation_limit) {
                auto w=get_ids(*catalog.next_replica_id-generation_limit);
                if (!w || w->first!=generation_limit || w->second<*catalog.next_replica_id) return false;
                generation_limit=w->second;
            }
            const auto bytes = struct_pack::serialize<std::string>(catalog);
            const bool fresh_start=fold && kind==Kind::Reservation && images.empty() &&
                struct_pack::serialize<std::string>(catalog.regions,catalog.disks)==prior_topology;
            bool unchanged=images.empty() && bytes==prior_catalog;
            const bool ram_eviction = !scope && !FinishBatch::current &&
                RamEvictionPublicationScope::Active();
            if (!ram_eviction && !scope && !FinishBatch::current && unchanged && gate->ClosingOuterScope()) {
                const uint64_t ticket=submitted, epoch=term.load();
                if (MutationGate::after_unlock) std::_Exit(70);
                MutationGate::after_unlock=[&,ticket,epoch] {
                    auto t=std::chrono::steady_clock::now();
                    if (!publisher.Wait(ticket) || authority.CheckLeader(epoch)!=FenceResult::Valid)
                        std::_Exit(70);
                    ++deferrals;deferred_ns+=since(t);
                };
                return true;
            }
            if (!fresh_start && (!images.empty() || bytes != prior_catalog)) {
                const auto topology = struct_pack::serialize<std::string>(catalog.regions, catalog.disks);
                const auto group = pack_commits && (scope || ram_eviction)
                    ? 1
                    : (topology == prior_topology && kind == Kind::Reservation ? int(kind) : 0);
                const auto ticket = publisher.Submit({std::move(catalog), std::move(images)},
                    std::max<size_t>(1, image_count), group);
                if (!ticket) return false;
                submitted = ticket;
                if (capturing_read_publication) {
                    capturing_read_publication->ticket.store(
                        ticket, std::memory_order_release);
                    capturing_read_publication.reset();
                }
                prior_catalog = bytes;
                prior_topology = topology;
            }
            if (ram_eviction && !gate->ClosingOuterScope()) return true;
            if (kind == Kind::Reservation || kind == Kind::DiskReport || kind == Kind::Completion || kind == Kind::ReadLease) {
                const auto ticket = submitted;
                const auto reply_epoch = term.load();
                scope->before_reply = [&, kind, ticket, reply_epoch] {
                    const bool skip_address = kind == Kind::Reservation && address_mode != "wait";
                    if (skip_address) ++skipped_waits;
                    // A read exposes an address only until its replicated lease
                    // deadline. A quorum already holds the exact frame at the
                    // committed receipt. Election drains that frame into native
                    // state before exposing allocation or business RPCs.
                    const bool receipt_suffices =
                        kind == Kind::Reservation || kind == Kind::ReadLease;
                    if (kind != Kind::Completion && !skip_address &&
                        !(receipt_suffices ? publisher.WaitCommitted(ticket)
                                          : publisher.Wait(ticket))) {
                        std::cerr << "REQUEST_FENCED reason=publisher ticket=" << ticket << std::endl; std::_Exit(70);
                    }
                    if (!may_reply(reply_epoch)) {
                        throw rpc_worker_pool_detail::ReplyNotAuthorized{};
                    }
                };
                if (kind == Kind::Reservation) ++reservation_groups;
                if (kind == Kind::Completion) async_images += image_count;
                return true;
            }
            auto t=std::chrono::steady_clock::now();
            bool ok=publisher.Wait(submitted) && authority.CheckLeader(term.load()) == FenceResult::Valid;
            serial_ns+=since(t);return ok;
        };
    RetainedEviction::confirm = [&](uint64_t ticket) {
        return publisher.WaitCommitted(ticket) && may_reply(term.load());
    };
    // The worker is joined before the publisher and the election client.
    std::optional<RetirementQueue> retirement_queue;
    const char* async_reclaim = std::getenv("MC_MEMORY_HA_ASYNC_RETIRE");
    if (async_reclaim && std::string_view(async_reclaim)=="1" && fold && reusable) {
        retirement_queue.emplace(RetainedEviction::confirm);
        RetainedEviction::submit = [&](RetirementChunk chunk) {
            retirement_queue->Submit(std::move(chunk));
        };
    }
    const char* striped_disk = std::getenv("MC_MEMORY_HA_STRIPED_DISK_EVICTION");
    if (striped_disk && std::string_view(striped_disk)=="1" && fold && reusable) {
        RetainedEviction::begin_disk_eviction = [&] {
            auto epoch=term.load();
            return [&,epoch](uint64_t ticket) {
                return publisher.WaitCommitted(ticket) && may_reply(epoch);
            };
        };
    }
    std::mutex finish_publish_mutex;
    finish_covered_read = [&] {
        auto* scope = rpc_worker_pool_detail::PublishScope::current;
        if (!scope || (scope->kind != Kind::ReadLease && scope->kind != Kind::Existence) || !eventual) return false;
        const uint64_t epoch = term.load();
        scope->before_reply = [&, epoch] {
            if (!may_reply(epoch))
                throw rpc_worker_pool_detail::ReplyNotAuthorized{};
        };
        return true;
    };
    finish_leader=[&] {return is_leader.load();};
    finish_commit=[&](auto& images) {
        auto* scope = rpc_worker_pool_detail::PublishScope::current;
        auto* batch = FinishBatch::current;
        // Only fresh reservations under unchanged shared admission. Their
        // addresses and generation range have already been fenced by durable
        // term grants. There is no object mutation to enqueue.
        if (eventual && fold && address_mode == "range" && images.empty() &&
            scope && batch &&
            ((scope->kind == Kind::Reservation && batch->only_fresh) ||
             (discard_ram_on_failover && scope->kind == Kind::Completion)) &&
            batch->deferred.empty() && native.MemoryReplicaIdFloor() <= generation_limit.load()) {
            const auto epoch = term.load();
            scope->before_reply = [&,epoch] {
                ++skipped_waits;
                if (!may_reply(epoch))
                    throw rpc_worker_pool_detail::ReplyNotAuthorized{};
            };
            ++reservation_groups;
            return true;
        }
        std::lock_guard lock(finish_publish_mutex);
        if (auto* eviction = RetainedEviction::current) {
            if (images.empty()) {
                // An already-deleted disk key may have an earlier tombstone
                // queued by a different handler. Cover it before bucket reuse.
                if (eviction->include_prior_ticket) eviction->ticket = submitted;
                return true;
            }
            // Each key stripe remains held until its removal is in the FIFO.
            // A later incarnation of this key cannot overtake this enqueue.
            rpc_worker_pool_detail::PublishScope publication(Kind::Completion);
            if (!submit_mutations(images)) return false;
            eviction->ticket = submitted;
            return true;
        }
        if (shadow_read_credit && scope && scope->kind == Kind::ReadLease &&
            batch && images.empty() && eventual) {
            const uint64_t ticket = submitted, epoch = term.load();
            scope->before_reply = [&, ticket, epoch] {
                if (!publisher.WaitCommitted(ticket)) std::_Exit(70);
                if (!may_reply(epoch))
                    throw rpc_worker_pool_detail::ReplyNotAuthorized{};
            };
            return true;
        }
        return submit_mutations(images);
    };
    gate=std::make_shared<MutationGate>(
        [&](auto& images) {
            const bool closing=gate->ClosingOuterScope();
            const bool ok=submit_mutations(images);
            if (closing) finish_admission.unlock();
            return ok;
        },
        [&] { finish_admission.lock(); return is_leader.load(); },
        [](const auto& why) {
            std::cerr << "FENCED time_ms=" << NowMs() << " reason=" << why
                      << std::endl;
            std::_Exit(70);
        });
    std::unique_ptr<coro_http::coro_http_server> metrics;
    if (runtime.metrics_port) {
        metrics = std::make_unique<coro_http::coro_http_server>(
            1, runtime.metrics_port, bind_address);
        metrics->set_http_handler<coro_http::GET>(
            "/healthz", [](coro_http::coro_http_request&,
                           coro_http::coro_http_response& response) {
                response.set_status_and_content(coro_http::status_type::ok,
                                                "alive\n");
            });
        metrics->set_http_handler<coro_http::GET>(
            "/leader-readyz", [&](coro_http::coro_http_request&,
                                  coro_http::coro_http_response& response) {
                const auto epoch = term.load();
                auto serving = [&] {
                    return epoch != 0 && term.load() == epoch && is_leader.load() &&
                           service_ready.load() && !epoch_revoked.load() &&
                           !shutdown_requested.load() && !writer.WaitingForQuorum();
                };
                const bool ready = serving() &&
                    authority.CheckLeader(epoch) == FenceResult::Valid && serving();
                response.set_status_and_content(
                    ready ? coro_http::status_type::ok
                          : coro_http::status_type::service_unavailable,
                    ready ? "serving leader\n" : "not serving leader\n");
            });
        metrics->set_http_handler<coro_http::GET>(
            "/readyz", [&](coro_http::coro_http_request&,
                           coro_http::coro_http_response& response) {
                const bool ready = replica.Eligible() && !writer.WaitingForQuorum();
                response.set_status_and_content(
                    ready ? coro_http::status_type::ok
                          : coro_http::status_type::service_unavailable,
                    ready ? "ready\n" : "recovering\n");
            });
        metrics->set_http_handler<coro_http::GET>(
            "/metrics", [&](coro_http::coro_http_request&,
                            coro_http::coro_http_response& response) {
                const auto applied = replica.Cursor();
                auto committed = authority.ReadCommitted();
                const bool eligible =
                    replica.Ready() && committed && applied == *committed;
                const bool serving =
                    service_ready.load() && !writer.WaitingForQuorum() &&
                    authority.CheckLeader(term.load()) == FenceResult::Valid;
                auto counts = replica.InspectApplication([&] {
                    drain_projection();
                    return std::make_pair(
                        committed_index.objects.Count(),
                        PersistentIndex::Count(committed_index.quarantine));
                });
                MasterMetricManager::instance().project_storage_usage(
                    service.GetStorageUsageSnapshot());
                const auto timings = writer.Timings();
                const auto buffers = replica.Buffers();
                std::ostringstream text;
                text << MasterMetricManager::instance().serialize_metrics()
                     << "\nmemory_ha_parallel_finish_batches_total " << parallel_finishes.load()
                     << "\nmemory_ha_foreground_omitted_total " << omitted_fresh.load()
                     << "\nmemory_ha_elided_pending_total " << elided.load()
                     << "\nmemory_ha_merged_batches_total " << merged_batches.load()
                     << "\nmemory_ha_merged_images_total " << merged_images.load()
                     << "\nmemory_ha_range_grants_total " << range_grants.load()
                     << "\nmemory_ha_exhausted_grants_skipped_total " << exhausted_grants_skipped.load()
                     << "\nmemory_ha_range_allocations_total " << range_allocs.load()
                     << "\nmemory_ha_address_waits_skipped_total " << skipped_waits.load()
                     << "\nmemory_ha_packed_frames_total " << packed_frames.load()
                     << "\nmemory_ha_packed_transactions_total " << packed_transactions.load()
                     << "\nmemory_ha_eventual_batched_tickets_total " << grouped_tickets.load()
                     << "\nmemory_ha_eventual_enabled " << eventual
                     << "\nmemory_ha_eventual_outstanding_image_slots " << publisher.Outstanding()
                     << "\nmemory_ha_eventual_completion_images_total " << async_images.load()
                     << "\nmemory_ha_eventual_reservation_flushes_total " << reservation_groups.load()
                     << "\nmemory_ha_native_completion_applies_total "
                     << native_applier.CompletionCount()
                     << "\nmemory_ha_native_apply_workers "
                     << runtime.apply_workers << "\nmemory_ha_replica_ready "
                     << replica.Ready() << "\nmemory_ha_replica_eligible "
                     << eligible << "\nmemory_ha_is_leader " << is_leader.load()
                     << "\nmemory_ha_service_ready " << serving
                     << "\nmemory_ha_rejected_io_total " << rejected_io.load()
                     << "\nmemory_ha_waiting_for_quorum " << writer.WaitingForQuorum()
                     << "\nmemory_ha_retained_frames " << buffers.frames
                     << "\nmemory_ha_retained_bytes " << buffers.bytes
                     << "\nmemory_ha_bootstrap_pin_active "
                     << buffers.baseline_pin
                     << "\nmemory_ha_bootstrap_tail_limit_bytes "
                     << recovery.tail_bytes << "\nmemory_ha_applied_sequence "
                     << applied.sequence << "\nmemory_ha_committed_sequence "
                     << (committed ? std::to_string(committed->sequence)
                                   : "NaN")
                     << "\nmemory_ha_replication_lag "
                     << (committed && committed->sequence >= applied.sequence
                             ? std::to_string(committed->sequence -
                                              applied.sequence)
                             : "NaN")
                     << "\nmemory_ha_skipped_ram_images_total " << skipped_ram_images.load()
                     << "\nmemory_ha_object_count " << counts.first
                     << "\nmemory_ha_quarantine_count " << counts.second
                     << "\nmemory_ha_commit_total " << commits.load()
                     << "\nmemory_ha_commit_seconds_total "
                     << commit_ms.load() / 1000.0
                     << "\nmemory_ha_quorum_early_return_total " << writer.EarlyReturns()
                     << "\nmemory_ha_prepare_seconds_total "
                     << timings.prepare_us / 1e6
                     << "\nmemory_ha_authority_commit_seconds_total "
                     << timings.authority_us / 1e6
                     << "\nmemory_ha_apply_seconds_total "
                     << timings.apply_us / 1e6
                     << "\nmemory_ha_images_visited_total "
                     << visited_images.load()
                     << "\nmemory_ha_images_replicated_total "
                     << replicated_images.load() << "\n";
                text << "memory_ha_gossip_enabled " << gossip << "\n"
                     << "memory_ha_gossip_exchanges_total " << endpoint.gossip_exchanges.load() << "\n"
                     << "memory_ha_gossip_served_frames_total " << endpoint.gossip_served_frames.load() << "\n"
                     << "memory_ha_gossip_conflicts_total " << gossip_digest_conflicts.load() << "\n";
                for (int i = 0; i < 3; ++i) {
                    text << "memory_ha_gossip_applied_from_follower_" << i << "_total " << gossip_from_follower[i].load() << "\n"
                         << "memory_ha_gossip_applied_from_leader_" << i << "_total " << gossip_from_leader[i].load() << "\n"
                         << "memory_ha_direct_prepare_to_" << i << "_total " << direct_prepares[i].load() << "\n";
                }
                text<<"\nmemory_ha_frame_raw_bytes_total "<<wire_before.load()<<"\nmemory_ha_frame_wire_bytes_total "<<wire_after.load()<<"\n";
                text<<"\nmemory_ha_fresh_bulk_images_total "<<fresh_applied.load()
                    <<"\nmemory_ha_fresh_bulk_runs_total "<<fresh_runs.load()<<"\n";
                text<<"\nmemory_ha_nochange_deferrals_total "<<deferrals.load()
                    <<"\nmemory_ha_nochange_deferred_seconds_total "<<deferred_ns.load()/1e9
                    <<"\nmemory_ha_internal_locked_seconds_total "<<serial_ns.load()/1e9<<"\n";
                text << "\nmemory_ha_slow_uncached_reply_proofs_total "
                     << slow_uncached.load()
                     << "\nmemory_ha_cached_reply_proofs_total "
                     << reused_proofs.load()
                     << "\nmemory_ha_covered_reads_total "
                     << covered_reads.load()
                     << "\nmemory_ha_direct_reads_total " << direct_reads.load()
                     << "\nmemory_ha_reusable_grants_total "
                     << reusable_windows.grants.load()
                     << "\nmemory_ha_returned_windows_total "
                     << reusable_windows.seals.load()
                     << "\nmemory_ha_reusable_allocations_total "
                     << reusable_windows.allocations.load()
                     << "\nmemory_ha_no_window_total "
                     << reusable_windows.blocked.load()
                     << "\nmemory_ha_linearizable_reply_proofs_total "
                     << slow_proofs.load() << "\n"
                     << "memory_ha_authority_refresh_reads_total "
                     << proof_reads.load() << "\n"
                     << "memory_ha_authority_refresh_joins_total "
                     << joined_refreshes.load() << "\n";
                text<<"\nmemory_ha_borrowed_local_frames_total "<<borrowed_frames.load()<<"\n";
                text<<"\nmemory_ha_leader_projected_frames_total "<<projected_frames.load()<<"\nmemory_ha_leader_projection_bytes "<<projection.Outstanding()<<"\n";
                materializer.Metrics(text);
                leader_apply.Append(text, "leader");
                follower_apply.Append(text, "follower");
                response.add_header("Content-Type",
                                    "text/plain; version=0.0.4");
                response.set_status_and_content(coro_http::status_type::ok,
                                                text.str());
            });
        auto started = metrics->async_start();
        if (started.hasResult()) {
            std::cerr << "HA_LISTEN_FAILED role=metrics port="
                      << runtime.metrics_port << std::endl;
            std::_Exit(78);
        }
    }
    // All three cold-start replicas must install the empty generation before
    // initial writes. This startup pause does not run on promotion of a hot
    // peer.
    std::cout << "REPLICA_READY time_ms=" << NowMs() << " member=" << member
              << std::endl;
    if (cursor->sequence == 0)
        std::this_thread::sleep_for(std::chrono::seconds(8));
    const std::string bootstrap_request = UuidToString(generate_uuid());
    PeerConnection* baseline_connection = nullptr;
    uint64_t baseline_session = 0;
    std::vector<CommitFrame> catchup_frames;
    size_t catchup_bytes = 0;
    std::optional<CommitCursor> catchup_target;
    auto stale_since = std::chrono::steady_clock::now();
    auto history_progress = stale_since;
    std::mt19937 gossip_random(std::random_device{}());
    auto gossip_at = stale_since;
    auto gossip_peers = connections;
    auto reset_staged = [&] { staged_follower.fill(0); staged_leader.fill(0); };

    while (true) {
        replica.ApplyCommitted();
        if (!replica.Ready()) {
            bool installing = false;
            for (auto& connection : connections) try {
                    auto remote_state =
                        connection->Call<&ReplicationEndpoint::State>();
                    if (!remote_state || !remote_state->ready || !remote_state->eligible) continue;
                    auto header =
                        remote_state->owned_baselines.value_or(false)
                            ? connection->CallFor<
                                  &ReplicationEndpoint::BeginOwnedBaseline>(
                                  std::chrono::seconds(5),
                                  std::to_string(member), bootstrap_request)
                            : connection
                                  ->Call<&ReplicationEndpoint::BeginBaseline>();
                    if (!header || !header->ok) continue;
                    REQUIRE(header->cursor.generation == generation);
                    installing = true;
                    baseline_connection = connection.get();
                    baseline_session = header->session;
                    std::cout << "BASELINE_BEGIN time_ms=" << NowMs()
                              << " seq=" << header->cursor.sequence
                              << " objects=" << header->objects << std::endl;
                    REQUIRE(native.ApplyMemoryCatalog(header->catalog));
                    CommittedImageIndex incoming;
                    incoming.catalog =
                        std::make_shared<CatalogImage>(header->catalog);
                    std::optional<IndexDigest> last_object;
                    PersistentIndex::SortedBuilder quarantine_stream;
                    uint64_t offset = 0;
                    bool done = false;
                    while (!done) {
                        const auto chunk = ReadBaselineChunk(
                            *connection, header->session, offset);
                        if (!chunk.ok) {
                            throw std::runtime_error(
                                "baseline source no longer owns session " +
                                std::to_string(header->session) + " at offset " +
                                std::to_string(offset));
                        }
                        REQUIRE(chunk.session == header->session &&
                                chunk.offset == offset &&
                                chunk.digest == ChunkDigest(chunk));
                        for (const auto& bytes : chunk.objects) {
                            auto object =
                                struct_pack::deserialize<ObjectImage>(bytes);
                            REQUIRE(object && !object->removed);
                            REQUIRE(native.ApplyMemoryMirrorImage(*object));
                            bool pending = std::any_of(
                                object->object.metadata.replicas.begin(),
                                object->object.metadata.replicas.end(),
                                [](const auto& r) {
                                    return r.is_memory_replica() &&
                                           r.status ==
                                               ReplicaStatus::PROCESSING;
                                });
                            const auto key = CommittedImageIndex::ObjectKey(*object);
                            REQUIRE(!last_object || *last_object<key);
                            incoming.objects.Set(key,PersistentIndex::MakeValue(key,bytes,pending));
                            last_object=key;
                        }
                        for (const auto& bytes : chunk.quarantines) {
                            auto q = struct_pack::deserialize<QuarantineImage>(
                                bytes);
                            REQUIRE(q);
                            quarantine_stream.Append(
                                CommittedImageIndex::QuarantineKey(*q), bytes);
                            bool active = std::any_of(
                                header->catalog.regions.begin(),
                                header->catalog.regions.end(),
                                [&](const auto& r) {
                                    return r.segment.id ==
                                               q->region.segment.id &&
                                           r.owner == q->region.owner &&
                                           r.segment.te_endpoint ==
                                               q->region.segment.te_endpoint;
                                });
                            if (active)
                                REQUIRE(native.InstallMemoryQuarantine(*q));
                        }
                        offset +=
                            chunk.objects.size() + chunk.quarantines.size();
                        done = chunk.done;
                        REQUIRE(done || !chunk.objects.empty() ||
                                !chunk.quarantines.empty());
                    }

                    incoming.quarantine = quarantine_stream.Finish();
                    REQUIRE(incoming.objects.Count() ==
                                header->objects &&
                            PersistentIndex::Count(incoming.quarantine) ==
                                header->quarantines);
                    REQUIRE(
                        IndexHex(incoming.objects.Digest()) ==
                            header->object_hash &&
                        IndexHex(PersistentIndex::Digest(
                            incoming.quarantine)) == header->quarantine_hash);
                    REQUIRE(
                        replica.InstallVerifiedBaseline(header->cursor, [&] {
                            drain_projection();
                            materializer.Drain();
                            committed_index = std::move(incoming);
                            return true;
                        }) == CommitResult::Ok);
                    baseline_connection = connection.get();
                    baseline_session = header->session;
                    history_progress = std::chrono::steady_clock::now();
                    std::cout << "BASELINE_INSTALLED time_ms=" << NowMs()
                              << " seq=" << header->cursor.sequence
                              << std::endl;
                    break;
                } catch (const std::exception& error) {
                    std::cerr << "BASELINE_FAILURE time_ms=" << NowMs()
                              << " error=" << error.what() << std::endl;
                    if (installing) {
                        if (baseline_connection) try {
                                baseline_connection
                                    ->Call<&ReplicationEndpoint::EndBaseline>(
                                        baseline_session);
                            } catch (...) {
                            }
                        std::_Exit(75);  // never reuse partially installed
                                         // native state
                    }
                }
        }
        if (replica.Ready() && !replica.Eligible()) {
            // A lost apply RPC can leave the exact durably committed frame
            // prepared locally. ApplyCommitted verifies predecessor and the
            // authoritative full digest before exposing it.
            replica.ApplyCommitted();
        }
        if (gossip && std::chrono::steady_clock::now() >= gossip_at) {
            std::shuffle(gossip_peers.begin(), gossip_peers.end(), gossip_random);
            gossip_at = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(80 + gossip_random() % 41);
            try {
                const auto local = replica.Cursor();
                auto reply = gossip_peers.front()->Call<&ReplicationEndpoint::ExchangeDigest>(local, false);
                if (reply && reply->cursor.generation == local.generation &&
                    reply->cursor.sequence == local.sequence && reply->cursor != local)
                    ++gossip_digest_conflicts;
            } catch (const std::exception&) {}
        }
        bool fetched_history = false;
        if (replica.Ready() && !replica.Eligible()) {
            for (auto& connection : (gossip ? gossip_peers : connections)) try {
                    if (!catchup_frames.empty() &&
                        catchup_frames.front().previous != replica.Cursor()) {
                        catchup_frames.clear();
                        reset_staged();
                        catchup_bytes = 0;
                    }
                    if (catchup_frames.empty())
                        catchup_target = replica.BeginCatchUp();
                    if (!catchup_target) continue;
                    auto after = catchup_frames.empty()
                                     ? replica.Cursor()
                                     : catchup_frames.back().next;
                    std::vector<CommitFrame> history;
                    int donor = -1;
                    bool donor_is_leader = false;
                    if (gossip) {
                        auto reply = connection->Call<&ReplicationEndpoint::ExchangeDigest>(after, true);
                        if (!reply || reply->source < 0 || reply->source >= 3 || reply->source == member ||
                            reply->cursor.generation != after.generation) continue;
                        donor = reply->source;
                        donor_is_leader = reply->leader;
                        history = std::move(reply->frames);
                    } else {
                        auto reply = connection->Call<&ReplicationEndpoint::History>(after);
                        if (reply) history = std::move(*reply);
                    }
                    if (!history.empty()) {
                        REQUIRE(history.front().previous == after);
                        for (auto& frame : history) {
                            if (frame.next.sequence > catchup_target->sequence)
                                break;
                            if (donor >= 0) ++(donor_is_leader ? staged_leader : staged_follower)[donor];
                            catchup_bytes += frame.payload.size();
                            catchup_frames.push_back(std::move(frame));
                            fetched_history = true;
                            history_progress = std::chrono::steady_clock::now();
                        }
                        if (catchup_bytes > recovery.tail_bytes) std::_Exit(75);
                        // Only a complete chain to the pinned authority target
                        // can be installed. Hash and verify it once, in full.
                        if (catchup_frames.empty() ||
                            catchup_frames.back().next != *catchup_target)
                            continue;
                        auto result = replica.CatchUpCommitted(catchup_frames);
                        if (result == CommitResult::Ok ||
                            result == CommitResult::Duplicate) {
                            if (gossip && result == CommitResult::Ok) {
                                for (int n = 0; n < 3; ++n) {
                                    gossip_from_leader[n] += staged_leader[n];
                                    gossip_from_follower[n] += staged_follower[n];
                                }
                            }
                            reset_staged();
                            catchup_frames.clear();
                            catchup_bytes = 0;
                        }
                    }
                    if (replica.Eligible()) break;
                } catch (...) {
                }
        }
        if (!replica.Eligible()) {
            // A previous source can disappear after exporting its baseline.
            // A live exact peer may have trimmed the required successor. Do
            // not wait for a 2-hour stream deadline in that case. Only retire
            // stale local state if another voter is at the authority cursor.
            if (replica.Ready() && !fetched_history &&
                std::chrono::steady_clock::now() - history_progress >
                    std::chrono::seconds(20)) {
                const auto local_cursor = replica.Cursor();
                for (auto& connection : connections) try {
                    auto state = connection->Call<&ReplicationEndpoint::State>();
                    if (state && state->ready && state->eligible &&
                        state->cursor.generation == local_cursor.generation &&
                        state->cursor.sequence > local_cursor.sequence &&
                        authority.ReadCommitted() == state->cursor) {
                        std::cerr << "REJOIN_RESTART reason=trimmed_tail local="
                                  << local_cursor.sequence << " source="
                                  << state->cursor.sequence << std::endl;
                        std::_Exit(75);
                    }
                } catch (const std::exception&) {}
                history_progress = std::chrono::steady_clock::now();
            }
            if (std::chrono::steady_clock::now() - stale_since >
                recovery.timeout) {
                std::cerr << "REJOIN_RESTART reason=catchup_window_lost"
                          << std::endl;
                std::_Exit(75);
            }
            if (!fetched_history)
                std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        history_progress = std::chrono::steady_clock::now();
        if (baseline_connection) {
            try {
                baseline_connection->Call<&ReplicationEndpoint::EndBaseline>(
                    baseline_session);
            } catch (...) {
            }
            baseline_connection = nullptr;
            std::cout << "REJOIN_READY time_ms=" << NowMs()
                      << " member=" << member
                      << " sequence=" << replica.Cursor().sequence << std::endl;
        }
        stale_since = std::chrono::steady_clock::now();
        // Avoid allocating and revoking an etcd lease on every polling tick
        // while another voter owns the election key, including during warmup.
        // TryAcquireLeadership still compares key absence atomically.
        if (!authority.ElectionKeyAbsent()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        // A lone up-to-date copy can export a baseline, but cannot confirm a
        // write. Keep it alive as a source until a distinct voter can follow.
        // Otherwise promotion itself may execute maintenance, fail quorum,
        // and discard the last usable in-memory index in the fail-stop path.
        const auto candidate_cursor = replica.Cursor();
        bool has_voting_peer = false;
        for (auto& connection : connections) {
            try {
                auto peer = connection->Call<&ReplicationEndpoint::State>();
                if (peer && peer->ready && peer->eligible &&
                    peer->cursor == candidate_cursor) {
                    has_voting_peer = true;
                    break;
                }
            } catch (const std::exception&) {
                // Other members may still be installing their baseline.
            }
        }
        if (!has_voting_peer) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        auto acquired = (*election)->TryAcquireLeadership(
            hosts[member] + ":" + std::to_string(base_port + member));
        if (!acquired || !acquired->session) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
            continue;
        }
        auto lease = *acquired->session;
        if (short_proofs) {
            const uint64_t guard_end = boot_ns() + activation_grace_ns;
            while(boot_ns()<guard_end) std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
        // Recheck after winning: a cursor advancement immediately before
        // acquisition must be applied before any application RPC can become
        // visible.
        replica.ApplyCommitted();
        if (!replica.Eligible()) {
            (*election)->ReleaseLeadership(lease);
            continue;
        }
        auto renewed = (*election)->RenewLeadership(lease);
        REQUIRE(renewed && *renewed);
        std::signal(SIGTERM, OnTermination);
        {
            // Drain peer apply handlers before switching to native leader
            // ownership. A paused former leader must never ACK a new leader's
            // replication while its native index is still in serving mode.
            std::lock_guard lock(endpoint.role_mutex);
            drain_projection();
            materializer.Drain();
            // New replication handlers cannot enter while the native index
            // and the authoritative cursor are checked together. A superseded
            // lease can never open the business listener.
            if (!replica.Eligible() ||
                authority.CheckLeader(lease.view.view_version)!=FenceResult::Valid) {
                (*election)->ReleaseLeadership(lease);
                continue;
            }
            term = lease.view.view_version;
            is_leader = true;
        }
        // Every destructive namespace change is fenced in etcd. Only deletes grow this table.
        // No application listener has opened while the new leader loads its authoritative view.
        std::unordered_map<std::string,std::string> generations;
        REQUIRE(authority.LoadDiskGenerations(generations));
        std::shared_mutex generation_mutex;
        memory_ha::disk_generation = [&](const std::string& tenant, const std::string& key) {
            std::shared_lock lock(generation_mutex);
            auto it=generations.find(TenantId(tenant).MakeScopedKey(key));
            return it == generations.end() ? std::string{} : it->second;
        };
        memory_ha::retire_disk_generation = [&](const std::string& tenant,const std::string& key) {
            const auto scoped = TenantId(tenant).MakeScopedKey(key);
            auto version = UuidToString(generate_uuid());
            if (!authority.RetireDiskGeneration(scoped,version,term.load())) {
                // An unknown commit is not safe to serve through. Reload from authority.
                std::_Exit(70);
            }
            std::unique_lock lock(generation_mutex);
            generations[scoped]=std::move(version);
            return true;
        };
        if (fold) {
            auto c = native.ExportMemoryCatalog();
            const uint64_t old_next = c.next_replica_id.value_or(1);
            auto window = get_ids(std::max<uint64_t>(1,old_next));
            REQUIRE(window);
            auto first = std::max<uint64_t>(old_next,window->first + 1);
            generation_limit = window->second;
            REQUIRE(first <= generation_limit);
            c.next_replica_id = first;
            REQUIRE(native.ApplyMemoryCatalog(c));
        }
        fresh_capture_enabled=fold;
        native.ConfigureMemoryReplication(gate, replica.Cursor().sequence != 0);
        REQUIRE(native.ActivateMemoryReplica(term.load()));
        {
            auto initial_barrier = native.EnterMemoryTransaction();
        }
        coro_rpc::coro_rpc_server business_server(
            runtime.rpc_threads, base_port + member, bind_address, std::chrono::seconds(0), true);
        RpcWorkerPool pool(16);
        RpcWorkerPool reports(3);
        rpc_worker_pool_detail::cache_requests_available = [&] {
            if (service_ready.load() && !writer.WaitingForQuorum() &&
                !shutdown_requested.load() && !epoch_revoked.load())
                return true;
            const auto n = ++rejected_io;
            if ((n & (n - 1)) == 0)
                std::cerr << "HA_IO_NOT_READY rejected=" << n
                          << " waiting_for_quorum=" << writer.WaitingForQuorum()
                          << std::endl;
            return false;
        };
        RegisterCacheRpc(business_server, service, pool, reports);
        RpcWorkerPool heartbeat_pool(2);
        MemoryHeartbeat heartbeat{native, authority, term.load(), service_ready};
        if (gossip) {
            heartbeat_pool.Register<&MemoryHeartbeat::Ping, false,
                rpc_worker_pool_detail::PublishKind::Barrier,
                &WrappedMasterService::Ping>(business_server, heartbeat);
        } else {
            pool.Register<&WrappedMasterService::Ping>(business_server, service);
        }
        business_server.register_handler<&store::GatherReadDirectory::Publish,
                                         &store::GatherReadDirectory::Resolve>(
            &service.gather_directory);
        auto started = business_server.async_start();
        if (started.hasResult() ||
            (*election)->PublishServiceReady(lease) != ErrorCode::OK) {
            service_ready.store(false);
            std::cerr << "HA_ACTIVATION_FAILED member=" << member
                      << " port=" << base_port + member
                      << " stage=" << (started.hasResult() ? "listen" : "publish")
                      << std::endl;
            (*election)->ReleaseLeadership(lease);
            std::_Exit(70);
        }
        service_ready.store(true);
        std::cout << "LEADER_READY time_ms=" << NowMs() << " member=" << member
                  << " term=" << term.load()
                  << " cursor=" << replica.Cursor().sequence << std::endl;
        while (true) {
            if (shutdown_requested.load(std::memory_order_relaxed)) {
                service_ready.store(false);
                // The lease revocation fences outstanding commits through the
                // same etcd compare used at every quorum commit.
                const auto released = (*election)->ReleaseLeadership(lease);
                std::cout << "LEADER_RELEASE time_ms=" << NowMs()
                          << " member=" << member
                          << " result=" << static_cast<int>(released)
                          << std::endl;
                std::_Exit(released == ErrorCode::OK ? 0 : 70);
            }
            const auto fence = authority.CheckLeader(term.load());
            if (fence != FenceResult::Valid) {
                service_ready.store(false);
                std::cerr << "FENCED time_ms=" << NowMs()
                          << " term=" << term.load() << " reason="
                          << (fence == FenceResult::Stale ? "lease_lost"
                                                         : "authority_unavailable")
                          << std::endl;
                std::_Exit(70);
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
    }
}
