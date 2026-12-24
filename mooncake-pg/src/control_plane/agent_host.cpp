#include "control_plane/agent_host.h"

#include <algorithm>
#include <chrono>
#include <unistd.h>

#include <glog/logging.h>

#include "mooncake_communicator.h"
#include "control_plane/link_manager.h"
#include "control_plane/rpc_runtime.h"
#include "device_comm/device_collective/device_collective_feature.h"
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
#include "device_comm/device_collective/device_collective_workspace.h"
#include "device_comm/device_transfer/transfer_service.h"
#endif
#include "pg_utils.h"

namespace mooncake {

namespace {

// Generate a process-unique key for one logical registration.
uint64_t generateInitialAgentSessionId() {
    auto now = std::chrono::steady_clock::now().time_since_epoch().count();
    uint64_t pid = static_cast<uint64_t>(getpid());
    uint64_t base = (pid << 32) ^ static_cast<uint64_t>(now);
    return base == 0 ? 1 : base;
}

template <auto Func, typename Request>
PGResult<void> callAndCheck(RpcClient& client, const std::string& addr,
                            Request request) {
    PG_TRY(auto response, client.call<Func>(addr, std::move(request)));
    if (!response.success) {
        return makePGError(PGErrorCode::InvalidState,
                           std::string(coro_rpc::get_func_name<Func>()) +
                               " rejected: " + response.reject_reason);
    }
    return {};
}

// Runs on the installation executor with no access to AgentHost state.
PGResult<DeviceTransferInstallResult> installTransferEndpoints(
    DeviceTransferService* service, const InstallTransferEndpoints& effect) {
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    PG_VALIDATE_STATE(service, "device endpoint service is missing");
    return service->installEndpoints(effect.snapshot,
                                     effect.reclaim_before_version);
#else
    (void)service;
    (void)effect;
    return makePGError(PGErrorCode::NotSupported,
                       "device endpoints require CUDA");
#endif
}

}  // namespace

void AgentRpcServiceImpl::onPeerJoined(PeerJoinedPush push) {
    host_.postPeerJoined(std::move(push));
}

void AgentRpcServiceImpl::onRankStateUpdate(RankStatePush push) {
    host_.postRankStateUpdate(std::move(push));
}

void AgentRpcServiceImpl::onViewUpdate(coro_rpc::context<ViewUpdateAck> ctx,
                                       ViewUpdatePush push) {
    host_.postViewUpdate(std::move(ctx), std::move(push));
}

void AgentRpcServiceImpl::onTransferEndpointUpdate(
    coro_rpc::context<TransferEndpointUpdateAck> ctx,
    TransferEndpointUpdatePush push) {
    host_.postTransferEndpointUpdate(std::move(ctx), std::move(push));
}

AgentHost::AgentHost(std::string coordinator_addr, const std::string& host_ip,
                     GlobalRank rank, int max_world_size,
                     DeviceTransferService* device_transfer_service,
                     DeviceCollectiveWorkspace* device_collective_workspace,
                     LinkManager& link_manager,
                     int64_t fault_reconciliation_window_us)
    : agent_(rank, max_world_size),
      executor_("AgentHost"),
      device_transfer_service_(device_transfer_service),
      device_collective_workspace_(device_collective_workspace),
      link_manager_(link_manager),
      host_ip_(host_ip),
      rank_(rank),
      max_world_size_(max_world_size),
      coordinator_addr_(std::move(coordinator_addr)),
      fault_reconciliation_window_us_(fault_reconciliation_window_us),
      agent_session_id_(generateInitialAgentSessionId()),
      rpc_client_(std::make_unique<RpcClient>()) {}

AgentHost::~AgentHost() { shutdown(); }

void AgentHost::setFaultReconciliationWindow(int64_t timeout_us) {
    fault_reconciliation_window_us_.store(timeout_us,
                                          std::memory_order_relaxed);
}

PGResult<void> AgentHost::start() {
    PG_VALIDATE_ARG(!coordinator_addr_.empty(),
                    "AgentHost coordinator address must not be empty");

    PG_VALIDATE_STATE(!shutdown_requested_.load(std::memory_order_acquire),
                      "AgentHost cannot start after shutdown");

    link_manager_.setEventCallback([this](TELinkUpEvent event) {
        if (shutdown_requested_.load(std::memory_order_acquire)) return;
        if (event.peer < 0 || event.peer >= max_world_size_) return;
        LinkEvent link_event;
        link_event.events.assign(max_world_size_, LinkEvent::EventType::None);
        link_event.target_rank_epochs.assign(max_world_size_, 0);
        link_event.events[event.peer] = LinkEvent::EventType::Success;
        link_event.target_rank_epochs[event.peer] = event.target_rank_epoch;
        pushLinkEvent(link_event);
    });

    rpc_server_ = std::make_unique<RpcServer>(/*port=*/0, /*thread_num=*/2);
    rpc_impl_ = std::make_unique<AgentRpcServiceImpl>(*this);
    rpc_server_->registerHandler<&AgentRpcService::onPeerJoined,
                                 &AgentRpcService::onRankStateUpdate,
                                 &AgentRpcService::onViewUpdate,
                                 &AgentRpcService::onTransferEndpointUpdate>(
        rpc_impl_.get());
    bool server_started = rpc_server_->start();
    if (!server_started) {
        link_manager_.setEventCallback(nullptr);
        rpc_impl_.reset();
        rpc_server_.reset();
        return makePGError(PGErrorCode::SystemError,
                           "AgentHost failed to start RPC server for rank " +
                               std::to_string(rank_));
    }

    transfer_endpoint_installer_.start();
    executor_.setTickCallback([this]() { tick(); });
    executor_.start();

    return executor_.post([this]() { startAgentRegistration(); });
}

void AgentHost::shutdown() {
    if (shutdown_requested_.exchange(true, std::memory_order_acq_rel)) return;

    link_manager_.setEventCallback(nullptr);
    executor_.shutdown();
    transfer_endpoint_installer_.shutdown();
    if (rpc_server_) rpc_server_->shutdown();
    link_manager_.stop();
    unregisterAgent();
    if (rpc_client_) {
        rpc_client_->shutdown();
        rpc_client_.reset();
    }
}

void AgentHost::unregisterAgent() {
    if (!rpc_client_ || coordinator_addr_.empty()) return;

    const auto agent_session_id = agent_.getAgentSessionId();
    if (agent_session_id == 0) return;

    UnregisterAgentRequest req;
    req.rank = rank_;
    req.agent_session_id = agent_session_id;
    auto result = rpc_client_->call<&CoordinatorRpcService::unregisterAgent>(
        coordinator_addr_, std::move(req));
    if (!result.has_value()) {
        LOG(WARNING) << "AgentHost: unregisterAgent RPC failed, rank=" << rank_
                     << ": " << result.error().message;
        return;
    }
    const auto& response = result.value();
    if (!response.success) {
        LOG(WARNING) << "AgentHost: unregisterAgent rejected, rank=" << rank_
                     << ": " << response.reject_reason;
    }
}

PGResult<void> AgentHost::waitUntilRegistered(
    std::chrono::milliseconds timeout) {
    auto promise = std::make_shared<std::promise<void>>();
    auto future = promise->get_future();

    PG_TRY(executor_.post([this, promise]() {
        if (agent_registration_done_) {
            promise->set_value();
        } else {
            agent_registration_promises_.push_back(promise);
        }
    }));

    if (future.wait_for(timeout) != std::future_status::ready) {
        // Timeout: remove the dangling promise on the executor thread.
        executor_.post([this, promise]() {
            std::erase(agent_registration_promises_, promise);
        });
        return makePGError(PGErrorCode::Timeout,
                           "timed out waiting for agent registration");
    }
    return {};
}

// Block until the group reaches Ready status (all active ranks ACKed the
// bootstrap ViewUpdate). Returns a timeout error if the deadline expires.
//
// Note: if a peer dies during the BootstrapSyncing phase, the Coordinator
// will not transition the group to Ready, and this call will hang until
// the timeout expires.  The caller should handle this as a bootstrap failure.
PGResult<GroupView> AgentHost::waitUntilGroupReady(
    GroupId group_id, std::chrono::milliseconds timeout) {
    auto promise = std::make_shared<std::promise<PGResult<GroupView>>>();
    auto future = promise->get_future();

    PG_TRY(executor_.post([this, group_id, promise]() {
        auto failed = group_view_errors_.find(group_id);
        if (failed != group_view_errors_.end()) {
            promise->set_value(makePGError(failed->second));
            return;
        }
        auto view = agent_.getGroupView(group_id);
        if (view.status == GroupStatus::Failed) {
            promise->set_value(makePGError(PGErrorCode::InvalidState,
                                           "group view installation failed"));
        } else if (view.status == GroupStatus::Ready) {
            promise->set_value(view);
        } else {
            group_ready_promises_[group_id].push_back(promise);
        }
    }));

    if (future.wait_for(timeout) != std::future_status::ready) {
        // Clean up the dangling promise before returning the timeout.
        executor_.post([this, group_id, promise]() {
            auto it = group_ready_promises_.find(group_id);
            if (it != group_ready_promises_.end()) {
                auto& vec = it->second;
                vec.erase(std::remove(vec.begin(), vec.end(), promise),
                          vec.end());
                if (vec.empty()) group_ready_promises_.erase(it);
            }
        });
        return makePGError(
            PGErrorCode::Timeout,
            "waitUntilGroupReady timed out for group " + group_id);
    }
    return future.get();
}

PGResult<void> AgentHost::waitUntilRankActive(
    GroupId group_id, GlobalRank rank, std::chrono::milliseconds timeout) {
    auto promise = std::make_shared<std::promise<PGResult<void>>>();
    auto future = promise->get_future();

    PG_TRY(executor_.post([this, group_id, rank, promise]() {
        auto failed = group_view_errors_.find(group_id);
        if (failed != group_view_errors_.end()) {
            promise->set_value(makePGError(failed->second));
            return;
        }
        auto view = agent_.getGroupView(group_id);
        if (view.status == GroupStatus::Failed || rank < 0 ||
            static_cast<size_t>(rank) >= view.members.size()) {
            promise->set_value(makePGError(PGErrorCode::InvalidState,
                                           "group or rank is unavailable"));
        } else if (view.members[rank].isActive()) {
            promise->set_value(PGResult<void>{});
        } else {
            rank_active_promises_[group_id][rank].push_back(promise);
        }
    }));

    if (future.wait_for(timeout) != std::future_status::ready) {
        executor_.post([this, group_id, rank, promise]() {
            auto it = rank_active_promises_.find(group_id);
            if (it != rank_active_promises_.end()) {
                auto rit = it->second.find(rank);
                if (rit != it->second.end()) {
                    auto& vec = rit->second;
                    vec.erase(std::remove(vec.begin(), vec.end(), promise),
                              vec.end());
                    if (vec.empty()) it->second.erase(rit);
                }
                if (it->second.empty()) rank_active_promises_.erase(it);
            }
        });
        return makePGError(PGErrorCode::Timeout,
                           "waitUntilRankActive timed out for rank " +
                               std::to_string(rank) + " in group " + group_id);
    }
    return future.get();
}

PGResult<GroupId> AgentHost::registerGroup(
    GroupBootstrapId group_bootstrap_id, int32_t max_group_size,
    std::vector<GlobalRank> rank_order,
    std::optional<GpuCollectiveBackend> preferred_gpu_collective_backend,
    GroupBootstrapIdResolvePolicy resolve_policy, bool auto_deactivate,
    MooncakeCommunicator* communicator) {
    return executor_.postAndWait(
        [this, group_bootstrap_id = std::move(group_bootstrap_id),
         max_group_size, rank_order = std::move(rank_order),
         preferred_gpu_collective_backend, resolve_policy, auto_deactivate,
         communicator]() mutable -> PGResult<GroupId> {
            RegisterGroupRequest req;
            req.rank = rank_;
            req.agent_session_id = agent_.getAgentSessionId();
            req.group_bootstrap_id = std::move(group_bootstrap_id);
            req.max_group_size = max_group_size;
            req.rank_order = std::move(rank_order);
            req.preferred_gpu_collective_backend =
                preferred_gpu_collective_backend;
            req.resolve_policy = resolve_policy;
            req.auto_deactivate = auto_deactivate;

            PG_TRY(auto resp,
                   rpc_client_->call<&CoordinatorRpcService::registerGroup>(
                       coordinator_addr_, std::move(req)));

            if (!resp.success) {
                // A rejected group must not affect the process-scoped Agent.
                // Return an empty id so this communicator can remain
                // group-scoped and execute local-only collectives.
                LOG(WARNING)
                    << "AgentHost: registerGroup rejected for rank=" << rank_
                    << ": " << resp.reject_reason
                    << "; leaving this group out of Agent state and falling "
                       "back to local-only execution";
                return GroupId{};
            }

            const auto& group_id = resp.view.group_id;
            communicators_.insert_or_assign(group_id, communicator);
            group_view_errors_.erase(group_id);
            auto applied = runEffects(agent_.registerGroup(resp.view));
            if (!applied) {
                // initialize() has not yet received group_id; clean up the
                // registry and remote membership here rather than its
                // destructor.
                communicators_.erase(group_id);
                agent_.unregisterGroup(group_id);
                group_view_errors_.erase(group_id);
                UnregisterGroupRequest cleanup;
                cleanup.group_id = group_id;
                cleanup.rank = rank_;
                cleanup.agent_session_id = agent_.getAgentSessionId();
                auto removed =
                    callAndCheck<&CoordinatorRpcService::unregisterGroup>(
                        *rpc_client_, coordinator_addr_, std::move(cleanup));
                if (!removed) LOG(WARNING) << removed.error().message;
                return makePGError(std::move(applied).error());
            }
            return group_id;
        });
}

void AgentHost::detachCommunicator(GroupId group_id) {
    executor_.postAndWait(
        [this, group_id]() { communicators_.erase(group_id); });
}

PGResult<void> AgentHost::unregisterGroup(GroupId group_id) {
    return executor_.postAndWait([this, group_id]() -> PGResult<void> {
        agent_.unregisterGroup(group_id);
        group_view_errors_.erase(group_id);

        UnregisterGroupRequest req;
        req.group_id = group_id;
        req.rank = rank_;
        req.agent_session_id = agent_.getAgentSessionId();
        return callAndCheck<&CoordinatorRpcService::unregisterGroup>(
            *rpc_client_, coordinator_addr_, std::move(req));
    });
}

PGResult<void> AgentHost::confirmReadyForActivation(GroupId group_id) {
    ConfirmReadyForActivationRequest req;
    req.group_id = std::move(group_id);
    req.rank = rank_;
    req.agent_session_id = agent_.getAgentSessionId();
    return callAndCheck<&CoordinatorRpcService::confirmReadyForActivation>(
        *rpc_client_, coordinator_addr_, std::move(req));
}

PGResult<void> AgentHost::sendPublishEndpointRpc(
    GroupEndpointPublication endpoint) {
    PublishEndpointRequest req;
    req.rank = rank_;
    req.agent_session_id = agent_.getAgentSessionId();
    req.endpoints.push_back(std::move(endpoint));
    return callAndCheck<&CoordinatorRpcService::publishEndpoint>(
        *rpc_client_, coordinator_addr_, std::move(req));
}

PGResult<void> AgentHost::publishLocalEndpoint(
    GroupEndpointPublication endpoint) {
    return executor_.postAndWait(
        [this, endpoint = std::move(endpoint)]() mutable {
            return sendPublishEndpointRpc(std::move(endpoint));
        });
}

void AgentHost::sendLinkEventReport(LinkEventReport report) {
    if (!rpc_client_ || coordinator_addr_.empty()) return;

    const auto request_session = report.agent_session_id;
    rpc_client_->callAsync<&CoordinatorRpcService::reportLinkEvent>(
        coordinator_addr_, std::move(report),
        [this, request_session](PGResult<LinkEventReportAck> result) {
            if (!result.has_value()) return;
            auto ack = std::move(result).value();
            executor_.post([this, request_session, ack = std::move(ack)]() {
                if (shutdown_requested_.load(std::memory_order_acquire)) return;
                if (request_session != agent_.getAgentSessionId()) return;
                agent_.handleLinkEventReportAck(ack);
            });
        });
}

PGResult<ProposeViewUpdateResponse> AgentHost::proposeViewUpdateInternal(
    GroupId group_id, const std::vector<InGroupRank>& ranks,
    bool is_activation) {
    ProposeViewUpdateRequest req;
    req.group_id = group_id;
    req.source_rank = rank_;
    req.agent_session_id = agent_.getAgentSessionId();
    req.requested_ranks = ranks;
    req.is_activation = is_activation;

    const auto coordinator_timeout =
        kProposalAdmissionTimeout + kViewUpdateAckTimeout;
    const auto rpc_timeout =
        std::max(RpcClient::kDefaultRequestTimeout,
                 std::chrono::duration_cast<std::chrono::milliseconds>(
                     2 * coordinator_timeout));
    return rpc_client_->call<&CoordinatorRpcService::proposeViewUpdate>(
        coordinator_addr_, std::move(req), rpc_timeout);
}

PGResult<ProposeViewUpdateResponse> AgentHost::proposeActivate(
    GroupId group_id, const std::vector<InGroupRank>& ranks) {
    return proposeViewUpdateInternal(group_id, ranks, /*is_activation=*/true);
}

PGResult<ProposeViewUpdateResponse> AgentHost::proposeDeactivate(
    GroupId group_id, const std::vector<InGroupRank>& ranks) {
    return proposeViewUpdateInternal(group_id, ranks, /*is_activation=*/false);
}

void AgentHost::pushLinkEvent(const LinkEvent& event) {
    executor_.post(
        [this, event]() { runEffects(agent_.pushLinkEvent(event)); });
}

PGResult<SyncAfterFailureResponse> AgentHost::syncAfterFailure(
    GroupId group_id) {
    SyncAfterFailureRequest req;
    req.group_id = group_id;

    PG_TRY(executor_.postAndWait([this, &req]() {
        req.reporter_rank = rank_;
        req.agent_session_id = agent_.getAgentSessionId();
        req.link_event_report = agent_.getLinkEventReport();
        req.current_epoch = agent_.getGroupView(req.group_id).epoch;
    }));

    // Synchronous RPC should be issued outside the executor.
    // Blocking the serialized executor would stall all local state-machine
    // tasks.
    const auto reconciliation_window = std::chrono::microseconds(
        fault_reconciliation_window_us_.load(std::memory_order_relaxed));
    const auto reconciliation_timeout =
        std::chrono::ceil<std::chrono::milliseconds>(reconciliation_window);
    const auto rpc_timeout =
        std::max(RpcClient::kDefaultRequestTimeout, 2 * reconciliation_timeout);
    PG_TRY(auto response,
           rpc_client_->call<&CoordinatorRpcService::syncAfterFailure>(
               coordinator_addr_, req, rpc_timeout));

    PG_TRY(executor_.postAndWait([this, request_session = req.agent_session_id,
                                  &response]() -> PGResult<void> {
        PG_VALIDATE_STATE(request_session == agent_.getAgentSessionId(),
                          "agent session changed while syncing");

        if (response.link_event_report_ack.has_value()) {
            agent_.handleLinkEventReportAck(*response.link_event_report_ack);
        }

        if (response.status != SyncAfterFailureStatus::Rejected) {
            PG_TRY(auto effects, agent_.applyGroupView(response.view));
            PG_TRY(runEffects(effects));
        }
        return {};
    }));
    return response;
}

void AgentHost::postPeerJoined(PeerJoinedPush push) {
    executor_.post([this, push = std::move(push)]() {
        runEffects(agent_.handlePeerJoined(push));
    });
}

void AgentHost::postRankStateUpdate(RankStatePush push) {
    executor_.post([this, push = std::move(push)]() {
        runEffects(agent_.handleRankStateUpdate(push));
    });
}

void AgentHost::postViewUpdate(coro_rpc::context<ViewUpdateAck> ctx,
                               ViewUpdatePush push) {
    auto group_id = push.view.group_id;
    auto epoch = push.view.epoch;

    executor_.post([this, ctx = std::move(ctx), push = std::move(push),
                    group_id, epoch]() mutable {
        ViewUpdateAck ack{.rank = rank_,
                          .group_id = group_id,
                          .epoch = epoch,
                          .applied = false,
                          .error_msg = ""};
        try {
            // A detached communicator is on its unregister path. Let that
            // existing path retire its barrier participation, rather than
            // falsely acknowledging installation or failing its peers.
            if (!communicators_.contains(group_id)) {
                ctx.response_msg(std::move(ack));
                return;
            }
            auto failed = group_view_errors_.find(group_id);
            if (failed != group_view_errors_.end() &&
                push.view.status != GroupStatus::Failed) {
                ack.error_msg = failed->second.message;
                ctx.response_msg(std::move(ack));
                return;
            }
            auto apply_result = agent_.handleViewUpdate(push);
            if (apply_result.has_value()) {
                auto applied = runEffects(std::move(apply_result).value());
                ack.applied = applied.has_value();
                if (!applied) ack.error_msg = applied.error().message;
            } else {
                ack.error_msg = std::move(apply_result).error().message;
            }
        } catch (const std::exception& e) {
            ack.error_msg = e.what();
        } catch (...) {
            ack.error_msg = "unknown exception while applying ViewUpdate";
        }
        ctx.response_msg(std::move(ack));
    });
}

void AgentHost::postTransferEndpointUpdate(
    coro_rpc::context<TransferEndpointUpdateAck> ctx,
    TransferEndpointUpdatePush push) {
    executor_.post([this, ctx = std::move(ctx),
                    push = std::move(push)]() mutable {
        uint64_t request_id = next_transfer_endpoint_request_id_++;
        auto apply_result =
            agent_.handleTransferEndpointUpdate(request_id, push);
        if (apply_result.has_value()) {
            pending_transfer_endpoint_resps_.emplace(request_id,
                                                     std::move(ctx));
            runEffects(std::move(apply_result).value());
        } else {
            LOG(ERROR) << apply_result.error().message;
            TransferEndpointUpdateAck ack{.rank = rank_,
                                          .rank_epoch = agent_.getRankEpoch(),
                                          .version = push.snapshot.version,
                                          .applied = false,
                                          .updated_endpoint = std::nullopt};
            ctx.response_msg(std::move(ack));
        }
    });
}

void AgentHost::enqueueTransferEndpointInstallation(
    const InstallTransferEndpoints& effect,
    coro_rpc::context<TransferEndpointUpdateAck> ctx) {
    TransferEndpointUpdateAck ack{
        .rank = rank_,
        .rank_epoch = effect.snapshot.rank_epochs[rank_],
        .version = effect.snapshot.version,
        .applied = false,
        .updated_endpoint = std::nullopt};
    auto submitted = transfer_endpoint_installer_.post(
        [service = device_transfer_service_, effect, ctx, ack]() mutable {
            auto result = installTransferEndpoints(service, effect);
            if (result.has_value()) {
                ack.applied = true;
                auto installed = std::move(result).value();
                ack.updated_endpoint = std::move(installed.updated_endpoint);
                ack.routes = std::move(installed.routes);
            } else {
                LOG(ERROR) << "Device endpoint installation failed: "
                           << result.error().message;
            }
            ctx.response_msg(std::move(ack));
        });
    if (!submitted.has_value()) {
        LOG(ERROR) << "Cannot submit device endpoint installation: "
                   << submitted.error().message;
        ctx.response_msg(std::move(ack));
    }
}

void AgentHost::startAgentRegistration(bool start_new_session) {
    if (shutdown_requested_.load(std::memory_order_acquire)) return;

    // Avoid duplicate registration RPCs.  This also covers the case where a
    // heartbeat response callback asks for re-registration while another
    // registration is already in flight.
    if (agent_.getCoordinatorConnection() ==
        AgentStateMachine::CoordinatorConnection::AgentRegistering) {
        return;
    }
    if (start_new_session) {
        link_manager_.stop();
        ++agent_session_id_;
        agent_session_initialized_ = false;
    }
    if (!agent_session_initialized_) {
        runEffects(agent_.reset(agent_session_id_));
        agent_session_initialized_ = true;
    }

    agent_.setCoordinatorConnection(
        AgentStateMachine::CoordinatorConnection::AgentRegistering);

    RegisterAgentRequest req;
    req.rank = rank_;
    req.agent_addr = rpc_server_->getListenAddr(host_ip_);
    req.te_server_name = link_manager_.localServerName();
    req.warmup_recv_addr = link_manager_.getWarmupRecvAddr();
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
    if (device_transfer_service_) {
        req.transfer_service_endpoint =
            device_transfer_service_->localEndpoint();
    }
    if (device_collective_workspace_) {
        req.collective_workspace_endpoint =
            device_collective_workspace_->localEndpoint();
    }
#endif
    req.agent_session_id = agent_session_id_;
    const uint64_t request_session_id = req.agent_session_id;

    rpc_client_->callAsync<&CoordinatorRpcService::registerAgent>(
        coordinator_addr_, std::move(req),
        [this, request_session_id](PGResult<RegisterAgentResponse> result) {
            executor_.post([this, request_session_id,
                            result = std::move(result)]() mutable {
                if (shutdown_requested_.load(std::memory_order_acquire)) return;
                if (request_session_id != agent_.getAgentSessionId()) return;

                if (!result.has_value()) {
                    agent_.setCoordinatorConnection(
                        AgentStateMachine::CoordinatorConnection::Disconnected);
                    if (shouldLogAgentRegistrationError()) {
                        LOG(ERROR) << "AgentHost: registerAgent RPC failed: "
                                   << result.error().message << "; will retry";
                    }
                    return;
                }

                auto resp = std::move(result).value();
                if (!resp.success) {
                    agent_.setCoordinatorConnection(
                        AgentStateMachine::CoordinatorConnection::Disconnected);
                    if (shouldLogAgentRegistrationError()) {
                        LOG(ERROR) << "AgentHost: registerAgent rejected: "
                                   << resp.reject_reason << "; will retry";
                    }
                    if (resp.require_new_session) {
                        startAgentRegistration(/*start_new_session=*/true);
                    }
                    return;
                }

                auto effects = agent_.applyRegisterAgentResponse(resp);
                // A failed group is terminal for that communicator, not for
                // the process-scoped Agent or the other restored groups.
                auto applied = runEffects(effects);
                if (!applied) {
                    LOG(ERROR) << applied.error().message;
                }
                if (agent_.getCoordinatorConnection() !=
                    AgentStateMachine::CoordinatorConnection::Connected)
                    return;

                link_manager_.start(agent_.getRankEpoch());

                if (!agent_registration_done_) {
                    agent_registration_done_ = true;
                    for (auto& p : agent_registration_promises_) {
                        p->set_value();
                    }
                    agent_registration_promises_.clear();
                }

                // Re-publish all local communicators' endpoints after (re-)reg.
                // Old session endpoints were cleared by Coordinator.
                forEachCommunicator([&](auto communicator) {
                    auto result = sendPublishEndpointRpc(
                        communicator->buildEndpointMetadata());
                    if (!result.has_value()) {
                        LOG(ERROR) << "AgentHost: failed to re-publish "
                                      "communicator endpoint: "
                                   << result.error().message;
                    }
                });
            });
        });
}

bool AgentHost::shouldLogAgentRegistrationError() {
    const auto now = std::chrono::steady_clock::now();
    if (last_agent_register_error_log_time_.time_since_epoch() !=
            std::chrono::steady_clock::duration{} &&
        now - last_agent_register_error_log_time_ <
            kAgentRegisterErrorLogInterval) {
        return false;
    }
    last_agent_register_error_log_time_ = now;
    return true;
}

void AgentHost::tick() {
    if (shutdown_requested_.load(std::memory_order_acquire)) return;
    if (!rpc_client_) return;

    if (agent_.getCoordinatorConnection() ==
        AgentStateMachine::CoordinatorConnection::Disconnected) {
        if (rpc_client_->tryReconnect(coordinator_addr_)) {
            startAgentRegistration();
        }
        return;
    }

    if (agent_.getCoordinatorConnection() ==
        AgentStateMachine::CoordinatorConnection::AgentRegistering) {
        return;
    }

    auto now = std::chrono::steady_clock::now();
    if (now < next_heartbeat_at_) return;
    next_heartbeat_at_ = now + kHeartbeatInterval;

    // Link reports are idempotent by report_id. Retry the latest unacknowledged
    // snapshot with the heartbeat cadence when the request or its response is
    // lost.
    if (auto report = agent_.getLinkEventReport()) {
        sendLinkEventReport(std::move(*report));
    }

    auto req = agent_.buildHeartbeat();
    req.agent_session_id = agent_.getAgentSessionId();
    auto request_session = req.agent_session_id;

    rpc_client_->callAsync<&CoordinatorRpcService::heartbeat>(
        coordinator_addr_, std::move(req),
        [this, request_session](PGResult<HeartbeatResponse> result) {
            if (!result.has_value()) return;
            auto resp = std::move(result).value();
            executor_.post([this, request_session, resp]() {
                if (shutdown_requested_.load(std::memory_order_acquire)) return;
                if (request_session != agent_.getAgentSessionId()) return;
                if (resp.require_new_session) {
                    // The current session is no longer valid.
                    startAgentRegistration(/*start_new_session=*/true);
                }
            });
        });
}

void AgentHost::failGroupWaiters(GroupId group_id, const PGError& error) {
    group_view_errors_.try_emplace(group_id, error);
    auto ready = group_ready_promises_.find(group_id);
    if (ready != group_ready_promises_.end()) {
        for (auto& promise : ready->second)
            promise->set_value(makePGError(error));
        group_ready_promises_.erase(ready);
    }
    auto active = rank_active_promises_.find(group_id);
    if (active != rank_active_promises_.end()) {
        for (auto& [_, promises] : active->second)
            for (auto& promise : promises)
                promise->set_value(makePGError(error));
        rank_active_promises_.erase(active);
    }
}

PGResult<void> AgentHost::runEffects(const AgentApplyResult& effects) {
    std::optional<PGError> first_error;
    for (const auto& effect : effects) {
        std::visit(
            overloaded{
                [this](const InstallTransferEndpoints& e) {
                    auto it =
                        pending_transfer_endpoint_resps_.find(e.request_id);
                    if (it != pending_transfer_endpoint_resps_.end()) {
                        auto ctx = std::move(it->second);
                        pending_transfer_endpoint_resps_.erase(it);
                        enqueueTransferEndpointInstallation(e, std::move(ctx));
                    }
                },
                [this](const InstallDeviceCollectiveWorkspaceEndpoint& e) {
#if MOONCAKE_PG_HAS_COLLECTIVE_V2
                    PG_ASSERT_OK(
                        device_collective_workspace_->installPeerEndpoint(
                            e.rank, e.endpoint));
#else
                    (void)e;
#endif
                },
                [this](const EnablePeerProbe& e) {
                    link_manager_.enablePeerProbe(e.rank, e.rank_epoch,
                                                  e.te_server_name,
                                                  e.warmup_recv_addr);
                },
                [this](const DisconnectLink& e) {
                    link_manager_.disconnect(e.peer);
                },
                [this](const RequestLinkHealthCheck& e) {
                    link_manager_.requestHealthCheck(e.peer);
                },
                [this](const SendLinkEventReport& e) {
                    sendLinkEventReport(e.report);
                },
                [this](const StopReconnect& e) {
                    link_manager_.stopReconnect(e.peer);
                },
                [this](const RefreshPeerLink& e) {
                    link_manager_.refreshPeerSegment(e.peer);
                },
                [this](const ResetPeerState& e) {
                    for (auto& [group_id, communicator] : communicators_) {
                        if (group_view_errors_.contains(group_id)) continue;
                        auto view = agent_.getGroupView(group_id);
                        for (int lr = 0;
                             lr < static_cast<int>(view.rank_order.size());
                             ++lr) {
                            if (view.rank_order[lr] == e.peer) {
                                communicator->onPeerLinkReset(lr);
                                break;
                            }
                        }
                    }
                },
                [this](const NotifyLinkRefreshed& e) {
                    for (auto& [group_id, communicator] : communicators_) {
                        if (group_view_errors_.contains(group_id)) continue;
                        auto view = agent_.getGroupView(group_id);
                        for (int lr = 0;
                             lr < static_cast<int>(view.rank_order.size());
                             ++lr) {
                            if (view.rank_order[lr] == e.peer) {
                                communicator->refreshSegmentID(lr);
                                break;
                            }
                        }
                    }
                },
                [this](const DisconnectAllLinks&) {
                    for (int i = 0; i < max_world_size_; ++i) {
                        if (i != rank_) {
                            link_manager_.disconnect(i);
                        }
                    }
                },
                [this](const ClearAllPeerMetadata&) {
                    for (int i = 0; i < max_world_size_; ++i) {
                        if (i != rank_) {
                            link_manager_.publishLinkDown(i);
                        }
                    }
                },
                [this, &first_error](const ApplyGroupStateToCommunicator& e) {
                    const auto& group_id = e.view.group_id;
                    auto comm = communicators_.find(group_id);
                    if (comm == communicators_.end()) {
                        // A detached communicator can no longer apply the view.
                        PGError error{
                            PGErrorCode::InvalidState,
                            "communicator not found for group " + group_id};
                        if (!first_error) first_error = error;
                        failGroupWaiters(group_id, error);
                        return;
                    }
                    PGResult<void> applied;
                    try {
                        applied = comm->second->applyGroupState(
                            e.view, e.rank_states, e.rank_epochs,
                            e.activatable);
                    } catch (const std::exception& ex) {
                        applied =
                            makePGError(PGErrorCode::InternalError, ex.what());
                    } catch (...) {
                        applied =
                            makePGError(PGErrorCode::InternalError,
                                        "unknown view installation error");
                    }
                    if (!applied) {
                        auto error = std::move(applied).error();
                        LOG(ERROR) << "[AGENT] View installation failed group="
                                   << group_id << ": " << error.message;
                        auto invalidated = comm->second->failGroupView();
                        if (!invalidated)
                            LOG(ERROR) << invalidated.error().message;
                        failGroupWaiters(group_id, error);
                        if (!first_error) first_error = std::move(error);
                        return;
                    }
                    // Only publish the Agent's authoritative state after the
                    // communicator has installed it successfully.
                    agent_.commitGroupView(e.view);
                    if (e.view.status == GroupStatus::Failed) {
                        failGroupWaiters(group_id,
                                         {PGErrorCode::InvalidState,
                                          e.view.failure_reason.value_or(
                                              "coordinator rejected group view "
                                              "installation")});
                    }
                },
                [this](const ApplyRankStateToCommunicator& e) {
                    if (group_view_errors_.contains(e.group_id)) return;
                    withCommunicator(e.group_id, [&](auto communicator) {
                        communicator->applyRankStateUpdate(
                            e.rank, e.in_group_rank, e.state, e.rank_epoch,
                            e.activatable);
                    });
                },
                [this](const NotifyGroupReady& e) {
                    if (group_view_errors_.contains(e.group_id)) return;
                    auto it = group_ready_promises_.find(e.group_id);
                    if (it == group_ready_promises_.end()) return;
                    auto view = agent_.getGroupView(e.group_id);
                    for (auto& p : it->second) p->set_value(view);
                    group_ready_promises_.erase(it);
                },
                [this](const NotifyRanksActivated& e) {
                    if (group_view_errors_.contains(e.group_id)) return;
                    auto it = rank_active_promises_.find(e.group_id);
                    if (it == rank_active_promises_.end()) return;
                    for (GlobalRank gr : e.ranks) {
                        auto rit = it->second.find(gr);
                        if (rit != it->second.end()) {
                            for (auto& p : rit->second)
                                p->set_value(PGResult<void>{});
                            it->second.erase(rit);
                        }
                    }
                    if (it->second.empty()) rank_active_promises_.erase(it);
                },
            },
            effect);
    }
    if (first_error) return makePGError(std::move(*first_error));
    return {};
}

}  // namespace mooncake
