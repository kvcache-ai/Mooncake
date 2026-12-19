#pragma once

#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include <ylt/util/tl/expected.hpp>

#include "common/p2p_rpc_types.h"

namespace mooncake {

class P2PKvcsDriver;
class P2PMasterClient;
struct P2PKvcsDriverConfig;

class P2PKvcsPeer {
    struct Impl;

   public:
    using DriverFactory =
        std::function<tl::expected<std::unique_ptr<P2PKvcsDriver>, ErrorCode>(
            const P2PKvcsDriverConfig&)>;

    // The master and the state observed by online must outlive the peer. The
    // online predicate must be safe to call concurrently from worker threads.
    explicit P2PKvcsPeer(P2PMasterClient& master, std::function<bool()> online);
    P2PKvcsPeer(P2PMasterClient& master, std::function<bool()> online,
                DriverFactory driver_factory);
    ~P2PKvcsPeer();

    [[nodiscard]] ErrorCode SetEnabled(bool enabled);
    [[nodiscard]] bool IsEnabled() const;

    // Host memory only. All retained bytes are copied before returning.
    void OfferWrite(std::string_view key,
                    std::span<const Slice> slices) noexcept;

    struct ReadRequest {
        P2PKvcsLayout layout;
        std::vector<Slice> slices;
    };

    class ReadLease {
       public:
        ReadLease(ReadLease&& other) noexcept;
        ReadLease& operator=(ReadLease&& other) noexcept;
        ~ReadLease();

        // Destinations must remain valid until Read returns.
        [[nodiscard]] std::vector<ErrorCode> Read(
            const std::vector<ReadRequest>& requests) const;

       private:
        friend class P2PKvcsPeer;
        explicit ReadLease(Impl& impl) : impl_(&impl) {}
        Impl* impl_;
    };

    // Hold across synchronous Master lookup (or a cold business Query) and
    // any subsequent Read. Release before disabling on this same thread.
    [[nodiscard]] std::optional<ReadLease> AdmitRead();
    [[nodiscard]] std::vector<ErrorCode> Read(
        const std::vector<ReadRequest>& requests);

   private:
    std::unique_ptr<Impl> impl_;
};

}  // namespace mooncake
