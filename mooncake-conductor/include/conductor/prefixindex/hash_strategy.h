#pragma once

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "conductor/prefixindex/types.h"

namespace mooncake::conductor::prefixindex {

// Producer hash namespaces are independent of the cache recovery policy.
enum class HashDomain { kRaw, kSglangStorage, kSglangEvent, kSglangDynamo };

struct HashBlock {
    std::array<uint8_t, 32> digest{};
    ProjectedPrefix projected;

    bool operator==(const HashBlock&) const = default;
};

// A lazily-evaluated block-hash chain. Blocks are hashed on demand: asking
// for block i hashes (and caches) every block up to i, so a caller that
// stops early — e.g. a prefix-index walk whose cursors have all stalled —
// never pays for the untouched tail.
class HashChain {
   public:
    virtual ~HashChain() = default;

    // Number of logical blocks the chain can produce. The SGLang strategies
    // include their final partial block; vLLM keeps its complete-block rule.
    virtual size_t BlockCount() const = 0;

    // Number of blocks hashed so far (observability/testing hook).
    virtual size_t ComputedCount() const = 0;

    // Returns block index, hashing any uncomputed prefix first. Returns
    // nullptr and sets error on failure; the error is sticky across calls.
    virtual const HashBlock* At(size_t index, std::string* error) = 0;
};

class HashStrategy {
   public:
    virtual ~HashStrategy() = default;

    // Computes hashes for the blocks defined by the selected engine strategy.
    // Returns an empty string on success and leaves out empty on failure.
    virtual std::string Compute(const ContextKey& context,
                                std::span<const int32_t> token_ids,
                                std::optional<std::string> cache_salt,
                                std::vector<HashBlock>* out) const = 0;

    // Creates a lazy hash chain over the same inputs as Compute. The chain
    // borrows token_ids; the caller must keep it alive for the chain's
    // lifetime. Returns nullptr and sets error when the inputs are invalid.
    virtual std::unique_ptr<HashChain> CreateChain(
        const ContextKey& context, std::span<const int32_t> token_ids,
        std::optional<std::string> cache_salt, std::string* error) const = 0;
};

// Returns true when strategy is supported for the given publisher kind:
// vLLM -> "vllm_v1"; SGLang -> "sglang" or "sglang_bigram";
// Mooncake -> "vllm_v1", "sglang", or "sglang_bigram".
bool IsStrategyCompatibleWithPublisher(common::PublisherKind publisher_kind,
                                       std::string_view strategy);

// Applies publisher-aware defaults for empty fields in config, enforces
// publisher-strategy compatibility, and resolves the resulting profile via
// ResolveHashProfile. Returns an empty string on success.
std::string ResolveHashProfileForPublisher(
    common::PublisherKind publisher_kind,
    const common::HashProfileConfig& config, HashProfile* out,
    std::string* error_field = nullptr);

// Resolves a supported source profile and derives its root digest. Returns an
// empty string on success. When provided, error_field identifies an invalid
// configuration field and is cleared on success or non-field errors.
std::string ResolveHashProfile(const common::HashProfileConfig& config,
                               HashProfile* out,
                               std::string* error_field = nullptr);

// Returns an empty string when the resolved profile is supported, well formed,
// and its root digest matches a fresh derivation from python_hash_seed.
std::string ValidateHashProfile(const HashProfile& profile);

// Returns nullptr and sets error when the resolved profile shape is invalid or
// unsupported. This consumes the derived root without hashing the seed again.
// The default preserves native hashes. SGLang storage/event namespaces select
// their producer's root/projection rules; they do not depend on cache layout.
// True when extra_key_format changes the hashes for this query: a non-empty
// cache_salt on a vllm_v1 context without LoRA.
bool DependsOnExtraKeyFormat(const HashProfile& profile,
                             const ContextKey& context,
                             const std::optional<std::string>& cache_salt);

std::unique_ptr<HashStrategy> CreateHashStrategy(
    const HashProfile& profile, std::string* error,
    HashDomain domain = HashDomain::kRaw,
    std::optional<std::string> extra_key = std::nullopt,
    VllmExtraKeyFormat extra_key_format = VllmExtraKeyFormat::kUntagged,
    size_t hash_lookahead_tokens = 0);

std::string DigestToHex(const std::array<uint8_t, 32>& digest);

}  // namespace mooncake::conductor::prefixindex
