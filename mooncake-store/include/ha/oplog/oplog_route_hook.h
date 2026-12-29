#pragma once

// OpLogRouteHook: the OpLog as one more hook on a namespace's write chain,
// registered only where the OpLog is enabled. It is what RFC #4955 asks the
// write paths to become: the hook reserves under the key's lock in begin, so
// the order the lock enforces is the order the records take, and commits at
// release from the state the write actually left.
//
// The reservation lives in the guard, which owns it: a write that is refused
// in begin never changed anything, and a guard released without a commit
// hands its reservation back unused.
// The final payload is only known at release. A rejected entry (including
// an oversized payload) or a stopped/terminal writer can leave a committed
// mutation unlogged. Notify the owner because release cannot roll it back.

#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <variant>

#include <glog/logging.h>

#include "ha/oplog/ordered_oplog_writer.h"
#include "metadata/namespace.h"
#include "types.h"

namespace mooncake {

class OpLogRouteHook : public metadata::WriteHook {
   public:
    // Skip cannot hide a replaced generation or an in-place update that
    // makes the last complete replica unreadable.
    // A string, including an empty one, records PUT_END.
    struct Skip {};
    struct Remove {};
    using Record = std::variant<Skip, Remove, std::string>;
    using Serializer = std::function<Record(const metadata::WriteGuard&)>;

    // Called synchronously under the key lock. Signal the HA owner to fence
    // the primary without blocking, throwing or re-entering the route.
    using CommitFailure = std::function<void(const std::string&, ErrorCode)>;

    // `writer` must outlive every write the namespace this hook is registered
    // on serves; `tenant_id` is the namespace's own, so the entries name it
    // without a lookup under the key's lock.
    OpLogRouteHook(const TenantId& tenant_id, OrderedOpLogWriter* writer,
                   Serializer serializer, CommitFailure on_failure)
        : tenant_id_(tenant_id.value()),
          writer_(writer),
          serializer_(std::move(serializer)),
          on_failure_(std::move(on_failure)) {
        CHECK(on_failure_);
    }

    // Validates what the record will name and holds a slot for it, before the
    // write changes anything. A key too long for the OpLog is refused here,
    // which the master itself does not check, along with an invalid tenant or
    // an unknown operation; backpressure and a stopped writer are refused the
    // same way, so the write fails before it began.
    [[nodiscard]] tl::expected<void, ErrorCode> OnWriteBegin(
        const metadata::WriteGuard& guard, metadata::WriteChange change,
        std::unique_ptr<metadata::WriteReservation>& reservation) override {
        OpLogEntry entry;
        entry.op_type = change == metadata::WriteChange::kKeyRemoved
                            ? OpType::REMOVE
                            : OpType::PUT_END;
        entry.tenant_id = tenant_id_;
        entry.object_key = guard.key();
        auto reserved = writer_->ReserveFor(entry);
        if (!reserved) {
            return tl::make_unexpected(reserved.error());
        }
        reservation =
            std::make_unique<Reservation>(this, guard, std::move(*reserved));
        return {};
    }

    // Attach once before mutation. The callback runs on the writer's
    // callback thread after durability. Capture an ObjectRef by value,
    // never the guard, and keep the namespace alive until the writer stops.
    // A skipped record cannot become durable and reports INVALID_PARAMS.
    [[nodiscard]] bool AttachDurableCallback(
        const metadata::WriteGuard& guard,
        OrderedOpLogWriter::DurableCallback callback) const {
        if (!callback) return false;
        for (const auto& slot : guard.reservations()) {
            auto* held = dynamic_cast<Reservation*>(slot.get());
            if (!held || held->owner_ != this) continue;
            if (held->on_durable_) return false;
            held->on_durable_ = std::move(callback);
            return true;
        }
        return false;
    }

    // Records what the write left, into the slot its begin reserved. Only a
    // committed write gets here, and the reservation it held is this hook's
    // own, so the entry is committed in the order the key's lock allowed the
    // writes to begin.
    void OnWriteRelease(
        const metadata::WriteGuard& guard, metadata::WriteChange change,
        std::unique_ptr<metadata::WriteReservation>& reservation) override {
        auto* held = static_cast<Reservation*>(reservation.get());
        if (held == nullptr || held->owner_ != this) {
            return;
        }
        Record record = Remove{};
        if (change != metadata::WriteChange::kKeyRemoved) {
            record = serializer_(guard);
            if (std::holds_alternative<Skip>(record)) {
                if (change == metadata::WriteChange::kNewWrite &&
                    !held->NeedsRemove(guard)) {
                    if (held->on_durable_) {
                        on_failure_(guard.key(), ErrorCode::INVALID_PARAMS);
                    }
                    return;
                }
                record = Remove{};
            }
        }
        OpLogEntry entry;
        entry.tenant_id = tenant_id_;
        entry.object_key = guard.key();
        if (auto* payload = std::get_if<std::string>(&record)) {
            entry.op_type = OpType::PUT_END;
            entry.payload = std::move(*payload);
        } else {
            entry.op_type = OpType::REMOVE;
        }
        auto committed =
            writer_->Commit(std::move(held->reservation_), std::move(entry),
                            std::move(held->on_durable_));
        if (!committed) {
            LOG(ERROR) << "OpLog hook: commit failed for key=" << guard.key()
                       << ", err=" << static_cast<int>(committed.error());
            on_failure_(guard.key(), committed.error());
        }
    }

   private:
    // The reservation the guard carries for this hook. Given back unused when
    // the guard dies without a commit, which aborts the slot.
    struct Reservation final : metadata::WriteReservation {
        Reservation(const OpLogRouteHook* owner,
                    const metadata::WriteGuard& guard,
                    OrderedOpLogWriter::Reservation&& reservation)
            : owner_(owner), reservation_(std::move(reservation)) {
            if (guard.change() == metadata::WriteChange::kNewWrite &&
                guard.has_object()) {
                original_ = guard.generation();
                had_complete_ =
                    guard.metadata().HasReplica(Replica::fn_is_completed);
            }
        }
        ~Reservation() override = default;

        bool NeedsRemove(const metadata::WriteGuard& guard) const {
            if (!original_) return false;
            if (!guard.has_object() || guard.generation() != *original_)
                return true;
            return had_complete_ &&
                   !guard.metadata().HasReplica(Replica::fn_is_completed);
        }

        const OpLogRouteHook* owner_;
        std::optional<route::Generation> original_;
        bool had_complete_ = false;
        OrderedOpLogWriter::DurableCallback on_durable_;
        OrderedOpLogWriter::Reservation reservation_;
    };

    const std::string tenant_id_;
    OrderedOpLogWriter* const writer_;
    const Serializer serializer_;
    const CommitFailure on_failure_;
};

}  // namespace mooncake
