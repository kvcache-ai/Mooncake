#ifndef MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H
#define MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H

#include <algorithm>
#include <cassert>
#include <cstddef>

namespace mooncake {

struct CollectiveChunk {
    size_t offset;
    size_t size;
    int half;
};

// Pack and copy out on one ordered stream. Packing the next chunk before
// waiting to copy out the current one overlaps the pack with the transfer.
// The next reuse of a half is after its copy-out on that same stream.
// Submit runs on a separate ordered stream and waits for each pack. Copy-out
// waits for each submit to finish, including the worker's flag exchange.
template <typename Pack, typename Submit, typename CopyOut>
void enqueueTwoHalfPipeline(size_t bytes, size_t chunk_size, int first_half,
                            Pack pack, Submit submit, CopyOut copy_out) {
    if (bytes == 0) {
        return;
    }
    assert(chunk_size > 0 && (first_half == 0 || first_half == 1));
    CollectiveChunk current{0, std::min(bytes, chunk_size), first_half};
    pack(current);
    for (size_t offset = current.size; offset < bytes;) {
        submit(current);
        const CollectiveChunk next{offset, std::min(bytes - offset, chunk_size),
                                   1 - current.half};
        pack(next);
        copy_out(current);
        current = next;
        offset += next.size;
    }
    submit(current);
    copy_out(current);
}

}  // namespace mooncake

#endif  // MOONCAKE_PG_COLLECTIVE_CHUNK_PIPELINE_H
