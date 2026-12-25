#include "client/data_manager/movement_consumers.h"

#include <algorithm>
#include <utility>

#include <glog/logging.h>

namespace mooncake {
namespace {

/** Usage as a fraction of capacity; 0 for a tier with no capacity. */
double UsageRatioOf(const TilerManager& tiler) {
    const size_t capacity = tiler.capacity();
    if (capacity == 0) return 0.0;
    return static_cast<double>(tiler.usage()) / static_cast<double>(capacity);
}

/**
 * @brief Build the placement context.
 *
 * The two callbacks are the whole reason the policy can be stateless: it asks
 * for live usage and live presence at the moment it decides, instead of
 * holding a copy that was true when some earlier event arrived.
 */
PlacementContext MakeContext(const MovementConsumerDeps& deps,
                             std::string_view key, const UUID& source,
                             MovementDirection direction, size_t size_bytes,
                             double frequency,
                             const BlockRegistrationHandle& registration) {
    PlacementContext context;
    context.key = key;
    context.source_tiler = source;
    context.direction = direction;
    context.size_bytes = size_bytes;
    context.frequency = frequency;
    context.usage_ratio = [deps](const UUID& tiler_id) -> double {
        TilerManager* tiler = deps.tilers->find(tiler_id);
        return tiler == nullptr ? 1.0 : UsageRatioOf(*tiler);
    };
    context.already_present = [deps, &registration](const UUID& tiler_id) {
        TilerManager* tiler = deps.tilers->find(tiler_id);
        // Only the destination's own index can answer this. A cached answer
        // would be a second source of truth about what exists, and the
        // executor re-checks it under the guard anyway -- this pre-check only
        // avoids proposing a copy that is certainly redundant.
        return tiler != nullptr && tiler->match(registration).has_value();
    };
    return context;
}

/** Claim, build and hand over one command. Returns what to report. */
ConsumeResult Propose(const MovementConsumerDeps& deps,
                      const MovementConsumerConfig& config,
                      const PlacementDecision& decision,
                      const BlockEvent& event,
                      const BlockRegistrationHandle& registration,
                      const BlockId& block_id, MovementDirection direction) {
    MovementDedupKey dedup;
    dedup.registration_id = registration.id();
    dedup.source_block_id = block_id;
    dedup.source_tiler = event.tiler_id;
    dedup.destination_tiler = decision.destination_tiler;

    auto lease = deps.movement->try_acquire(event.key, dedup, direction);
    if (!lease) {
        // In flight, cooling down or too freshly arrived. All three are the
        // policy working, not a failure, so the fact was still applied.
        return ConsumeResult::IGNORED;
    }

    MovementRequest request;
    request.kind = decision.kind;
    request.key = event.key;
    request.registration = registration.downgrade();
    request.source_tiler = event.tiler_id;
    request.destination_tiler = decision.destination_tiler;
    request.source_block_id = block_id;
    request.route = decision.route;
    request.length = event.size_bytes;
    // Neither direction has a caller blocked on it: offload is speculative
    // capacity work and onboard is speculative warming. Reclamation is what
    // runs in the foreground, and it does not travel this pipeline at all.
    request.priority = MovementPriority::BACKGROUND;
    request.deadline = deps.clock->now() + config.movement_deadline;

    if (!deps.sink->enqueue(std::move(request), std::move(lease.value()))) {
        return ConsumeResult::IGNORED;
    }
    return ConsumeResult::COMMAND_ENQUEUED;
}

/**
 * @class OffloadConsumer
 */
class OffloadConsumer final : public EventConsumer {
   public:
    OffloadConsumer(const MovementConsumerConfig& config,
                    const MovementConsumerDeps& deps)
        : config_(config), deps_(deps) {}

    Subscription subscription_info() const override {
        Subscription subscription;
        subscription.name = "offload";
        subscription.event_mask = SubscriptionMask({EventType::COMMIT});
        return subscription;
    }

    ConsumeResult consume(const BlockEvent& event, DeliveryMode mode) override {
        // Inline means a writer's thread. Offload is speculative; dropping the
        // decision costs a delayed copy, while making it here would put a
        // queue push into the write path.
        if (mode == DeliveryMode::INLINE) return ConsumeResult::APPLIED;

        TilerManager* source = deps_.tilers->find(event.tiler_id);
        if (source == nullptr) return ConsumeResult::IGNORED;
        if (UsageRatioOf(*source) < source->offload_high_watermark()) {
            return ConsumeResult::IGNORED;
        }

        // The block that arrived is not the one that should leave: what to
        // shed is a property of the tier's contents, and its block index is
        // what orders them. The index bounds the candidate window; skip
        // temporarily ineligible entries and enqueue at most one command.
        auto victims = source->index()->select_victims(source->capacity());
        for (const BlockToken& victim : victims) {
            auto registration = victim.registration.lock();
            if (!registration.has_value() || registration->is_retired()) {
                continue;
            }
            if (!deps_.registry->is_canonical(*registration)) {
                continue;
            }

            const FrequencySnapshot heat =
                deps_.frequency->get(registration->id(), victim.key);
            BlockEvent subject = event;
            subject.key = victim.key;
            subject.size_bytes = victim.size_bytes;

            PlacementContext context = MakeContext(
                deps_, victim.key, event.tiler_id, MovementDirection::OFFLOAD,
                victim.size_bytes, heat.read_heat, *registration);
            auto decision = deps_.placement->select(context);
            if (!decision.has_value()) {
                // The executor can release a fast replica already backed by the
                // selected slow tier without allocating or copying again.
                context.already_present = [](const UUID&) { return false; };
                decision = deps_.placement->select(context);
            }
            if (!decision.has_value()) continue;

            const auto result =
                Propose(deps_, config_, *decision, subject, *registration,
                        victim.block_id, MovementDirection::OFFLOAD);
            if (result == ConsumeResult::COMMAND_ENQUEUED) return result;
        }
        return ConsumeResult::IGNORED;
    }

   private:
    MovementConsumerConfig config_;
    MovementConsumerDeps deps_;
};

/**
 * @class OnboardConsumer
 */
class OnboardConsumer final : public EventConsumer {
   public:
    OnboardConsumer(const MovementConsumerConfig& config,
                    const MovementConsumerDeps& deps)
        : config_(config), deps_(deps) {}

    Subscription subscription_info() const override {
        Subscription subscription;
        subscription.name = "onboard";
        subscription.event_mask = SubscriptionMask({EventType::ACCESS});
        return subscription;
    }

    ConsumeResult consume(const BlockEvent& event, DeliveryMode mode) override {
        if (mode == DeliveryMode::INLINE) return ConsumeResult::APPLIED;
        if (config_.onboard_min_read_heat <= 0.0) {
            return ConsumeResult::IGNORED;  // onboarding disabled
        }
        if (!event.registration.has_value() || !event.block_id.has_value()) {
            return ConsumeResult::IGNORED;
        }

        auto registration = event.registration->lock();
        if (!registration.has_value() || registration->is_retired()) {
            return ConsumeResult::IGNORED;
        }
        if (!deps_.registry->is_canonical(*registration)) {
            return ConsumeResult::IGNORED;
        }

        // Only reads contribute to promotion demand.
        const FrequencySnapshot heat =
            deps_.frequency->get(registration->id(), event.key);
        if (heat.read_heat < config_.onboard_min_read_heat) {
            return ConsumeResult::IGNORED;
        }

        const PlacementContext context = MakeContext(
            deps_, event.key, event.tiler_id, MovementDirection::ONBOARD,
            event.size_bytes, heat.read_heat, *registration);
        auto decision = deps_.placement->select(context);
        if (!decision.has_value()) return ConsumeResult::IGNORED;

        return Propose(deps_, config_, *decision, event, *registration,
                       *event.block_id, MovementDirection::ONBOARD);
    }

   private:
    MovementConsumerConfig config_;
    MovementConsumerDeps deps_;
};

tl::expected<void, ErrorCode> ValidateDeps(const MovementConsumerDeps& deps) {
    if (deps.tilers == nullptr || deps.registry == nullptr ||
        deps.placement == nullptr || deps.frequency == nullptr ||
        deps.movement == nullptr || deps.sink == nullptr ||
        deps.clock == nullptr) {
        LOG(ERROR) << "A movement consumer needs tilers, a registry, a "
                      "placement policy, both trackers, a sink and a clock";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

}  // namespace

tl::expected<void, ErrorCode> ValidateMovementConsumerConfig(
    const MovementConsumerConfig& config) {
    if (!(config.offload_high_watermark > 0.0) ||
        !(config.offload_high_watermark < 1.0)) {
        LOG(ERROR) << "movement.offload_high_watermark must be in (0, 1), got "
                   << config.offload_high_watermark;
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.onboard_min_read_heat < 0.0) {
        LOG(ERROR) << "movement.onboard_min_read_heat must not be negative";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (config.movement_deadline <= std::chrono::milliseconds::zero()) {
        LOG(ERROR) << "movement.movement_deadline_ms must be greater than "
                      "zero";
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    return {};
}

tl::expected<std::unique_ptr<EventConsumer>, ErrorCode> CreateOffloadConsumer(
    const MovementConsumerConfig& config, const MovementConsumerDeps& deps) {
    auto valid = ValidateMovementConsumerConfig(config);
    if (!valid) return tl::make_unexpected(valid.error());
    auto deps_valid = ValidateDeps(deps);
    if (!deps_valid) return tl::make_unexpected(deps_valid.error());
    return std::make_unique<OffloadConsumer>(config, deps);
}

tl::expected<std::unique_ptr<EventConsumer>, ErrorCode> CreateOnboardConsumer(
    const MovementConsumerConfig& config, const MovementConsumerDeps& deps) {
    auto valid = ValidateMovementConsumerConfig(config);
    if (!valid) return tl::make_unexpected(valid.error());
    auto deps_valid = ValidateDeps(deps);
    if (!deps_valid) return tl::make_unexpected(deps_valid.error());
    return std::make_unique<OnboardConsumer>(config, deps);
}

}  // namespace mooncake
