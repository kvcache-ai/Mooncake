#pragma once

#include <cstdint>
#include <memory>
#include <string>

#include <ylt/util/tl/expected.hpp>

#include "segment/usage.h"
#include "types.h"

namespace mooncake {

class KvcsDriver;
struct KvcsEfcTarget;

class KvcsCapacityProvider {
   public:
    KvcsCapacityProvider(uint32_t mountpoint_index, std::string mountpoint_id,
                         std::unique_ptr<KvcsDriver> driver);
    // Standard mode accounts capacity per namespace, so there is no mountpoint
    // to select; `mountpoint_index_ == 0` selects that path.
    explicit KvcsCapacityProvider(std::unique_ptr<KvcsDriver> driver);
    ~KvcsCapacityProvider();

    tl::expected<DfsUsageSnapshot, ErrorCode> GetCapacity();
    tl::expected<void, ErrorCode> DeleteObject(const std::string& logical_key);

   private:
    uint32_t mountpoint_index_;
    std::string mountpoint_id_;
    std::unique_ptr<KvcsDriver> driver_;
};

tl::expected<std::unique_ptr<KvcsCapacityProvider>, ErrorCode>
CreateKvcsCapacityProvider(const KvcsEfcTarget& target);

tl::expected<std::unique_ptr<KvcsCapacityProvider>, ErrorCode>
CreateKvcsStandardCapacityProvider();

}  // namespace mooncake
