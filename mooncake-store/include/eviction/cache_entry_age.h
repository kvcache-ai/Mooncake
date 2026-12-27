#pragma once

namespace mooncake {

struct ObjectMetadata;

namespace eviction {

// Used around a single eviction with the key exclusively locked. Observe
// only after a successful removal and before tearing down the metadata.
class CacheEntryAge {
   public:
    CacheEntryAge(const ObjectMetadata& metadata, double sample_rate);
    void ObserveIfEvicted() const;

   private:
    const ObjectMetadata* const resident_;
    const double sample_rate_;
};

}  // namespace eviction
}  // namespace mooncake
