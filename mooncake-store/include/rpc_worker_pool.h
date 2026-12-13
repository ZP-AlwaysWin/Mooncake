#pragma once

#include <algorithm>
#include "memory_parallel_finish.h"
#include "ha_ssd_generation.h"
#include "types.h"
#include "memory_fresh_scope.h"
#include <cstddef>
#include <memory>
#include <functional>
#include <tuple>
#include <type_traits>
#include <utility>
#include <vector>

#include <asio/thread_pool.hpp>
#include <async_simple/coro/Lazy.h>
#include <ylt/coro_io/coro_io.hpp>
#include <ylt/coro_rpc/coro_rpc_server.hpp>
#include <ylt/util/type_traits.h>
#include <ylt/util/utils.hpp>

namespace mooncake {

namespace rpc_worker_pool_detail {

enum class PublishKind { Barrier, Reservation, Completion, DiskReport, ReadLease };
struct ReplyNotAuthorized {};
struct PublishScope {
    explicit PublishScope(PublishKind kind) : kind(kind), previous(current) { current = this; }
    ~PublishScope() { current = previous; }
    PublishKind kind;
    PublishScope* previous;
    std::function<void()> before_reply;
    static inline thread_local PublishScope* current = nullptr;
};

// ylt reports the parameters of a function that takes none as void.
template <auto Method>
using HandlerParams = std::conditional_t<
    std::is_void_v<::util::function_parameters_t<decltype(Method)>>,
    std::tuple<>, ::util::function_parameters_t<decltype(Method)>>;

// A coroutine handler that runs Method on the pool's worker threads. Its
// parameters are the decayed parameters of Method, which is what coro_rpc
// deserializes the request into, so the coroutine frame owns them.
template <auto Method, typename Service, bool GateWholeRequest, PublishKind Kind,
          typename Params = HandlerParams<Method>>
class PooledHandler;

template <auto Method, typename Service, bool GateWholeRequest, PublishKind Kind, typename... Params>
class PooledHandler<Method, Service, GateWholeRequest, Kind, std::tuple<Params...>> {
    using Result = ::util::function_return_type_t<decltype(Method)>;

   public:
    PooledHandler(Service& service, asio::thread_pool::executor_type executor)
        : service_(service), executor_(executor) {}

    async_simple::coro::Lazy<Result> Handle(Params... params) {
        auto result = co_await coro_io::post(
            [&]() -> Result {
                if constexpr (Kind != PublishKind::Barrier) {
                    PublishScope scope(Kind);
                    Result reply = [&]() -> Result {
                        if constexpr (Kind == PublishKind::ReadLease && sizeof...(Params) == 2) {
                            const auto args = std::tie(params...);
                            if constexpr (requires { std::get<0>(args).front().c_str(); }) {
                                const auto& keys = std::get<0>(args);
                                const auto& tenant = std::get<1>(args);
                                if (memory_ha::finish_commit && !keys.empty() &&
                                    keys.size() <= 128 && tenant == "default" &&
                                    !memory_ha::discard_ram_on_failover &&
                                    service_.MemoryHaService().CanParallelizeMemoryReads()) {
                                    // Hold the same sorted key stripes as concurrent
                                    // starts/completions until lease images are enqueued.
                                    // before_reply still fences and confirms the ticket.
                                    if (memory_ha::shadow_read_credit) {
                                        if (auto result =
                                                service_.MemoryHaService()
                                                    .TryCoveredBatchRead(keys))
                                            return std::move(*result);
                                    }
                                    memory_ha::ReadCreditScope credit;
                                    memory_ha::FinishBatch batch(keys, tenant);
                                    return (service_.*Method)(params...);
                                }
                            }
                        }
                        if constexpr (Kind==PublishKind::Reservation && sizeof...(Params)==6) {
                            auto args=std::tie(params...);
                            if constexpr (requires { std::get<1>(args).front().c_str(); }) {
                                const auto& conf=std::get<3>(args);
                                const auto& keys=std::get<1>(args);
                                const auto& tenant=std::get<5>(args);
                                if (memory_ha::finish_commit && tenant=="default" && keys.size()<=128 &&
                                    !conf.group_ids && !conf.session_ids && conf.replica_num==1 &&
                                    !conf.dfs_replica_num && !conf.nof_replica_num) {
                                    std::optional<Result> items;
                                    std::vector<std::string> deferred;
                                    {
                                        memory_ha::FinishBatch batch(keys,tenant);
                                        if (batch.Distinct(keys.size())) {
                                            batch.only_fresh=true;
                                            items.emplace((service_.*Method)(params...));
                                            deferred=std::move(batch.deferred);
                                        } else
                                            batch.CancelBeforeMutation();
                                    }
                                    if (items) {
                                        if (!deferred.empty()) {
                                            auto guard=service_.EnterMemoryTransaction();
                                            auto config=conf;
                                            size_t j=0;
                                            for (size_t i=0;i<keys.size() && j<deferred.size();++i) {
                                                if (keys[i] != deferred[j])
                                                    continue;
                                                config.SetKeyIds(conf,i);
                                                (*items)[i]=service_.PutStartFenced(std::get<0>(args),keys[i],std::get<2>(args)[i],config,std::get<4>(args)[i],tenant);
                                                ++j;
                                            }
                                            if (j != deferred.size())
                                                std::_Exit(70);
                                        }
                                        return std::move(*items);
                                    }
                                }
                            }
                        }
                        // Ordinary SSD completions change only the named
                        // objects. Each bounded chunk retains session,
                        // generation and mount checks. The last reply barrier
                        // covers all preceding chunk tickets.
                        if constexpr (Kind == PublishKind::DiskReport &&
                                      sizeof...(Params) == 3) {
                            const auto args = std::tie(params...);
                            const auto& tasks = std::get<1>(args);
                            const auto& metadata = std::get<2>(args);
                            if (memory_ha::finish_commit && !tasks.empty() &&
                                tasks.size() == metadata.size() &&
                                std::all_of(metadata.begin(), metadata.end(),
                                            [](const auto& v) {
                                                return v.data_size >= 0;
                                            }) &&
                                std::all_of(
                                    tasks.begin(), tasks.end(),
                                    [](const auto& task) {
                                        return memory_ha::DecodeDiskScope(
                                                   task.tenant_id)
                                                   .first == "default";
                                    })) {
                                memory_ha::AddingDiskReplica adding_disk;
                                constexpr size_t chunk = 128;
                                bool unmounted = false;
                                for (size_t offset = 0; offset < tasks.size();
                                     offset += chunk) {
                                    const auto end =
                                        std::min(tasks.size(), offset + chunk);
                                    std::vector group(tasks.begin() + offset,
                                                      tasks.begin() + end);
                                    std::vector rows(metadata.begin() + offset,
                                                     metadata.begin() + end);
                                    memory_ha::FinishBatch batch(group,
                                                                 "default");
                                    auto partial = (service_.*Method)(
                                        std::get<0>(args), group, rows);
                                    if (!partial) {
                                        if (partial.error() !=
                                            ErrorCode::SEGMENT_NOT_FOUND)
                                            return partial;
                                        unmounted = true;
                                    }
                                }
                                if (unmounted)
                                    return tl::make_unexpected(
                                        ErrorCode::SEGMENT_NOT_FOUND);
                                return {};
                            }
                        }
                        if constexpr (Kind==PublishKind::Completion && sizeof...(Params)==5) {
                            auto args=std::tie(params...);
                            if constexpr (requires {std::get<1>(args).front().key;}) {
                                if (memory_ha::finish_commit && std::get<4>(args)=="default" && std::get<1>(args).size()<=128) {
                                    memory_ha::FinishBatch batch(std::get<1>(args),std::get<4>(args));
                                    return (service_.*Method)(std::move(params)...);
                                }
                            }
                        }
                        auto guard = service_.EnterMemoryTransaction();
                        return (service_.*Method)(std::move(params)...);
                    }();
                    if (scope.before_reply) {
                        try {
                            scope.before_reply();
                        } catch (const ReplyNotAuthorized&) {
                            // Never return a descriptor without a current term
                            // proof. A transient etcd delay need not kill a
                            // healthy leader, nor grant extra lease time.
                            if constexpr (requires {
                                              reply.begin();
                                              reply.end();
                                          }) {
                                for (auto& item : reply)
                                    item = tl::unexpected(
                                        ErrorCode::
                                            UNAVAILABLE_IN_CURRENT_STATUS);
                            } else
                                reply = tl::unexpected(
                                    ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
                        }
                    }
                    return reply;
                } else if constexpr (GateWholeRequest && requires { service_.EnterMemoryTransaction(); }) {
                    auto memory_transaction = service_.EnterMemoryTransaction();
                    return (service_.*Method)(std::move(params)...);
                } else {
                    return (service_.*Method)(std::move(params)...);
                }
            },
            executor_);
        co_return std::move(result).value();
    }

   private:
    Service& service_;
    asio::thread_pool::executor_type executor_;
};

}  // namespace rpc_worker_pool_detail

// Runs RPC handlers on worker threads, apart from the server's io threads.
// coro_rpc binds every connection to one io thread and runs a plain handler
// inline on it, so a slow handler stops that thread from reading any other
// connection bound to it -- the Ping of a healthy client included. A handler
// registered here only queues the call on a worker thread, and the io thread
// goes back to reading.
class RpcWorkerPool {
   public:
    // asio starts no threads for a count of 0, which would leave every
    // pooled call queued forever, so at least one worker is started.
    explicit RpcWorkerPool(size_t thread_count)
        : threads_(std::max<size_t>(thread_count, 1)) {}
    // Waits for the calls already queued. Destroy it after the server has
    // stopped and before the service the handlers call into.
    ~RpcWorkerPool() { threads_.join(); }

    RpcWorkerPool(const RpcWorkerPool&) = delete;
    RpcWorkerPool& operator=(const RpcWorkerPool&) = delete;

    // Registers Method under the route key coro_rpc derives from its name,
    // so clients call it exactly as before.
    template <auto Method, bool GateWholeRequest = true, rpc_worker_pool_detail::PublishKind Kind = rpc_worker_pool_detail::PublishKind::Barrier, auto Route = Method, typename Service>
    void Register(coro_rpc::coro_rpc_server& server, Service& service) {
        using Handler = rpc_worker_pool_detail::PooledHandler<Method, Service, GateWholeRequest, Kind>;
        auto handler =
            std::make_shared<Handler>(service, threads_.get_executor());
        server.register_handler<&Handler::Handle>(handler.get(),
                                                  coro_rpc::func_id<Route>());
        handlers_.push_back(std::move(handler));
    }

   private:
    asio::thread_pool threads_;
    std::vector<std::shared_ptr<void>> handlers_;
};

}  // namespace mooncake
