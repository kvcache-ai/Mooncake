#ifndef MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H
#define MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <optional>

namespace mooncake {

struct CollectiveChunk {
    size_t offset;
    size_t size;
    int half;
};

// Both schedules reserve halves here. The cursor counts reservations, not
// completions. Retire a chunk with copy-out and readDone on the pack stream
// before packing into its half again. A failed transfer still retires every
// submitted chunk, including a successor that was already packed.
template <typename Pack, typename Submit, typename Retire>
void enqueueCollectiveChunks(size_t bytes, size_t chunk_size, unsigned& cursor,
                             bool pipeline, Pack pack, Submit submit,
                             Retire retire) {
    assert(chunk_size > 0);
    std::optional<CollectiveChunk> pending;
    for (size_t offset = 0; offset < bytes;) {
        const CollectiveChunk chunk{offset,
                                    std::min(bytes - offset, chunk_size),
                                    static_cast<int>(cursor++ % 2)};
        pack(chunk);
        if (pending) retire(*pending);
        submit(chunk);
        if (pipeline) {
            pending = chunk;
        } else {
            retire(chunk);
        }
        offset += chunk.size;
    }
    if (pending) retire(*pending);
}

}  // namespace mooncake

#endif  // MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H
