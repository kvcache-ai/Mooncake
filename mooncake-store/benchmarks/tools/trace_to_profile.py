import argparse
import hashlib
import itertools
import json
import math
import random
import statistics
import subprocess
import sys
from collections import Counter, OrderedDict
from contextlib import contextmanager
from pathlib import Path

CONVERTER_VERSION = "3"
FORMAT = "mooncake-master-profile-v1"
# Same bin ceiling as the C++ WeightedSampler receives.
MAX_BINS = 32


def fail(message):
    print(f"trace_to_profile: {message}", file=sys.stderr)
    raise SystemExit(2)


def parse_read_share(text):
    # Review tables write Put:Get (45:55); the profile stores the read share.
    try:
        put, get = text.split(":")
        total = int(put) + int(get)
    except ValueError:
        fail(f"expected a Put:Get ratio such as 45:55, got {text!r}")
    if total <= 0:
        fail(f"ratio {text!r} has zero total")
    return int(get) / total


@contextmanager
def open_trace(path):
    if path.suffix == ".zst":
        try:
            process = subprocess.Popen(
                ["zstdcat", str(path)],
                stdout=subprocess.PIPE,
                text=True,
            )
        except FileNotFoundError:
            fail(f"{path} is compressed but zstdcat is not on PATH")
        returncode = None
        try:
            yield process.stdout
        finally:
            process.stdout.close()
            process.terminate()
            returncode = process.wait()
        # A truncated stream parses as a short trace, so a failed decompressor
        # has to abort the conversion instead of shortening the profile.
        if returncode not in (0, -15):
            fail(f"zstdcat failed on {path} with exit {returncode}")
        return
    handle = path.open("r", encoding="utf-8")
    try:
        yield handle
    finally:
        handle.close()


def collect_requests(node, session_id, out):
    # A session nests its own requests; subagents hang off a request's tool calls.
    for request in node.get("requests") or []:
        blocks = request.get("block_ids")
        if not isinstance(blocks, list) or not blocks:
            fail(f"{session_id}: block_ids must be a non-empty list")
        out.append(
            (
                request.get("start_ms"),
                session_id,
                [int(block) for block in blocks],
            )
        )
        for call in request.get("tool_calls") or []:
            subagent = call.get("subagent")
            if isinstance(subagent, dict):
                collect_requests(subagent, session_id, out)


def read_rows(path, input_format, session_field, limit):
    # Yields (row, blocks): one request per row, blocks in trace-block units.
    with open_trace(path) as handle:
        if input_format == "freeinference":
            # Inter-arrival is a property of the cluster, so the requests of
            # every session are merged before any gap is measured: sorting one
            # session at a time reports turn think time instead.
            collected = []
            sessions = 0
            for number, line in enumerate(handle, 1):
                line = line.strip()
                if not line:
                    continue
                try:
                    row = json.loads(line)
                except json.JSONDecodeError as error:
                    fail(f"{path}:{number}: invalid JSON: {error}")
                requests = []
                collect_requests(row, row.get(session_field), requests)
                if not requests:
                    fail(f"{path}:{number}: session has no requests")
                collected.extend(requests)
                sessions += 1
                if limit and sessions >= limit:
                    break
            collected.sort(key=lambda entry: (entry[0] is None, entry[0] or 0))
            for stamp, session_id, blocks in collected:
                yield {"timestamp": stamp, "session": session_id}, blocks
            return
        for number, line in enumerate(handle, 1):
            line = line.strip()
            if not line:
                continue
            try:
                row = json.loads(line)
            except json.JSONDecodeError as error:
                fail(f"{path}:{number}: invalid JSON: {error}")
            blocks = row.get("hash_ids")
            if not isinstance(blocks, list) or not blocks:
                fail(f"{path}:{number}: hash_ids must be a non-empty list")
            row = dict(row)
            row["session"] = row.get(session_field) if session_field else None
            yield row, [int(block) for block in blocks]


def count_distinct(rows):
    seen = set()
    for _, blocks in rows:
        seen.update(blocks)
    return len(seen)


def file_sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


class Lru:
    # Bounded LRU; a hit refreshes the entry and an insert returns what it evicted.
    def __init__(self, capacity):
        self.capacity = max(1, capacity)
        self.entries = OrderedDict()

    def touch(self, key):
        if key in self.entries:
            self.entries.move_to_end(key)
            return True
        return False

    def insert(self, key):
        if key in self.entries:
            self.entries.move_to_end(key)
            return None
        self.entries[key] = True
        if len(self.entries) > self.capacity:
            evicted, _ = self.entries.popitem(last=False)
            return evicted
        return None


def prefix_len(blocks, cache):
    # A request hits only as far as the cache holds a contiguous prefix.
    length = 0
    for block in blocks:
        if block not in cache:
            break
        length += 1
    return length


class GatewayReplay:
    # Gateway view: one shared LRU, so prefix reuse survives until it is evicted.
    def __init__(self, global_share, distinct):
        self.cache = None
        self.seen = set()
        if global_share < 1.0:
            self.cache = Lru(int(distinct * global_share))
        self.entries = self.cache.entries if self.cache is not None else self.seen

    def resolve(self, blocks, session, index):
        hits = prefix_len(blocks, self.entries)
        miss = blocks[hits:]
        if self.cache is None:
            self.seen.update(miss)
        else:
            for block in blocks[:hits]:
                self.cache.touch(block)
            for block in miss:
                self.cache.insert(block)
        return blocks[:hits], len(miss)


class FilteredReplay:
    # N node-local L1/L2 LRUs in front of one global L3 LRU.
    def __init__(self, nodes, local_share, sticky, global_share, distinct, seed):
        self.nodes = [Lru(int(distinct * local_share)) for _ in range(nodes)]
        self.l3 = Lru(int(distinct * global_share))
        self.sticky = sticky
        self.rng = random.Random(seed)
        self.owner = {}

    def node_for(self, session, index):
        nodes = len(self.nodes)
        if session is None or nodes == 1:
            return index % nodes
        if session in self.owner and self.rng.random() < self.sticky:
            return self.owner[session]
        # A session that misses the sticky roll moves to some other node, so a
        # non-sticky deployment spreads one conversation over several L2
        # caches instead of pinning it to the first node it touched.
        if session in self.owner:
            previous = self.owner[session]
            node = (previous + 1 + self.rng.randrange(nodes - 1)) % nodes
        else:
            node = self.rng.randrange(nodes)
        self.owner[session] = node
        return node

    def resolve(self, blocks, session, index):
        local = self.nodes[self.node_for(session, index)]
        # 1. Local L1/L2 prefix: absorbed before the request ever reaches L3.
        local_hits = prefix_len(blocks, local.entries)
        for block in blocks[:local_hits]:
            local.touch(block)
        tail = blocks[local_hits:]
        if not tail:
            return [], 0

        # 2. Global L3 prefix on what the node could not serve.
        l3_hits = prefix_len(tail, self.l3.entries)
        for block in tail[:l3_hits]:
            self.l3.touch(block)

        # 3. The uncached suffix becomes an L3 Put.
        miss = tail[l3_hits:]
        for block in miss:
            self.l3.insert(block)

        # 4. The node keeps whatever it served or computed.
        for block in tail:
            local.insert(block)
        return tail[:l3_hits], len(miss)


def to_pages(count, scale):
    # Trace blocks are larger or smaller than a KV page; scale every batch length.
    if count <= 0:
        return 0
    return max(1, round(count * scale))


def split_batches(total, max_batch):
    # One request may need more than one batch; keep each within the bound.
    if not max_batch or total <= max_batch:
        return [total]
    batches = [max_batch] * (total // max_batch)
    if total % max_batch:
        batches.append(total % max_batch)
    return batches


def summarize(rows, replay, timestamp_scale, max_keys, max_batch, page_scale):
    read_sizes = []
    write_sizes = []
    read_keys = 0
    write_keys = 0
    read_requests = 0
    write_requests = 0
    read_access = Counter()
    whole_pages = page_scale == int(page_scale)
    gaps_us = []
    previous_ms = None
    count = 0
    for index, (row, blocks) in enumerate(rows):
        hits, new_keys = replay.resolve(blocks, row.get("session"), index)
        if hits:
            read_requests += 1
            pages = to_pages(len(hits), page_scale)
            read_sizes.extend(split_batches(pages, max_batch))
            read_keys += pages
            if whole_pages:
                # Block IDs are opaque and may lose precision as floats.
                read_access.update(hits)
            else:
                # Preserve the existing bucketing heuristic for fractional scales.
                read_access.update(int(block * page_scale) for block in hits)
        if new_keys:
            write_requests += 1
            pages = to_pages(new_keys, page_scale)
            write_sizes.extend(split_batches(pages, max_batch))
            write_keys += pages
        stamp = row.get("timestamp")
        if stamp is not None and previous_ms is not None:
            gaps_us.append(
                max(0.0, float(stamp) - float(previous_ms)) * timestamp_scale
            )
        if stamp is not None:
            previous_ms = stamp
        count = index + 1
        if max_keys and write_keys >= max_keys:
            break
    return {
        "requests": count,
        "read_sizes": read_sizes,
        "write_sizes": write_sizes,
        "read_keys": read_keys,
        "write_keys": write_keys,
        "read_requests": read_requests,
        "write_requests": write_requests,
        "read_access": read_access,
        "gaps_us": gaps_us,
    }


def hot_page_count(access, page_scale):
    total = sum(access.values())
    if total == 0:
        return 0
    if page_scale == int(page_scale):
        pages = int(page_scale)
        remaining = (4 * total * pages + 4) // 5
    else:
        pages = 1
        remaining = math.ceil(0.8 * total)

    # Each page in a fully hit block has the same frequency. Only the last
    # block may contribute fewer pages than a whole block.
    count = 0
    for frequency in sorted(access.values(), reverse=True):
        if remaining <= frequency * pages:
            return count + (remaining + frequency - 1) // frequency
        remaining -= frequency * pages
        count += pages
    return 0


def hot_fraction(access, written_keys, page_scale=1):
    # GeneratePlan sizes the hot window from the keys already written.
    count = hot_page_count(access, page_scale)
    if count == 0 or written_keys <= 0:
        return 0.15
    return max(0.0001, min(1.0, round(count / written_keys, 4)))


def histogram(sizes):
    # Merge neighbouring batch sizes into at most MAX_BINS weighted bins.
    counts = Counter(sizes)
    if not counts:
        return [{"size": 1, "weight": 1}]
    ordered = sorted(counts.items())
    if len(ordered) <= MAX_BINS:
        return [{"size": size, "weight": count} for size, count in ordered]
    per_bin = -(-len(ordered) // MAX_BINS)
    out = []
    for start in range(0, len(ordered), per_bin):
        chunk = ordered[start : start + per_bin]
        weight = sum(count for _, count in chunk)
        mean_size = round(sum(size * count for size, count in chunk) / weight)
        out.append({"size": max(1, mean_size), "weight": weight})
    return out


def percentile(values, q):
    ordered = sorted(values)
    if not ordered:
        return 0.0
    if len(ordered) == 1:
        return ordered[0]
    position = (len(ordered) - 1) * q
    low = int(position)
    high = min(low + 1, len(ordered) - 1)
    fraction = position - low
    return ordered[low] * (1.0 - fraction) + ordered[high] * fraction


def arrival(gaps_us):
    positive = [gap for gap in gaps_us if gap > 0]
    if not positive:
        return {
            "intra_burst_p50": 1000,
            "intra_burst_p99": 10000,
            "burst_gap_prob": 0.0,
            "burst_gap_us": 10000,
        }
    p50 = percentile(positive, 0.5)
    p99 = percentile(positive, 0.99)
    gaps = 0
    for previous, current in itertools.pairwise(positive):
        if current > 4.0 * max(p50, 1.0):
            gaps += 1
    return {
        "intra_burst_p50": max(1, round(p50)),
        "intra_burst_p99": max(1, round(max(p99, p50))),
        "burst_gap_prob": round(gaps / len(positive), 4),
        "burst_gap_us": max(1, round(p99)),
    }


def measure_trace_block_tokens(args):
    # Counting a partial final block, N IDs for L tokens imply
    # (N - 1) * size < L <= N * size. Intersect the integer bounds.
    lower, upper = 1, None
    ratios = []
    for row, blocks in read_rows(
        args.trace, args.format, args.session_field, args.limit_sessions
    ):
        length = row.get("input_length")
        if isinstance(length, int) and blocks:
            count = len(blocks)
            ratios.append(length / count)
            lower = max(lower, (length + count - 1) // count)
            if length <= 0 or isinstance(length, bool):
                upper = 0  # Invalid sample, keep the median fallback.
            elif count > 1:
                bound = (length - 1) // (count - 1)
                upper = bound if upper is None else min(upper, bound)
        if len(ratios) >= 2000:
            break
    if not ratios:
        fail("--trace-block-tokens is required: the trace has no input_length field")
    if lower == upper:
        return lower
    # Keep the previous estimate for ambiguous or inconsistent samples.
    return max(1, round(statistics.median(ratios)))


def build_profile(args, stats):
    read_keys = stats["read_keys"]
    write_keys = stats["write_keys"]
    total_keys = read_keys + write_keys
    read_batches = len(stats["read_sizes"])
    write_batches = len(stats["write_sizes"])
    # read_hit_ratio is a per-batch probability in GeneratePlan, so it has to be
    # the batch share: batch_ratio * mean_get : (1 - batch_ratio) * mean_put
    # reproduces the trace's key share as a consequence.
    batch_ratio = read_batches / (read_batches + write_batches)
    # The loader compares the rounded value it reads back, so the check has to
    # run on the rounded value as well.
    stored_ratio = round(batch_ratio, 4)
    if stored_ratio >= 0.95:
        fail(f"batch read share {stored_ratio:.4f} leaves too few writes in the plan")
    keys_per_clone = args.keys_per_clone or write_keys
    if keys_per_clone <= 0:
        fail("trace produced no write keys")
    profile = {
        "format": FORMAT,
        "model": args.name,
        "desensitized": True,
        "source": args.source,
        "key_bytes": args.key_bytes,
        "object_bytes": args.object_bytes or round(24576 * args.page_tokens / 64),
        "keys_per_clone": keys_per_clone,
        "amplify_for_100m": max(1, round(100_000_000 / keys_per_clone)),
        "read_hit_ratio": stored_ratio,
        # A trace records the requests that happened, so it carries no
        # prefix-probe traffic of its own; the replay puts every batch into the
        # read or the write branch.
        "prefix_probe_ratio": 0.0,
        "prefix_probe_hit_ratio": 0.0,
        "hot_key_fraction": hot_fraction(
            stats["read_access"], write_keys, args.page_scale
        ),
        "hot_access_prob": 0.8,
        "put_batch_pmf": histogram(stats["write_sizes"]),
        "get_batch_pmf": histogram(stats["read_sizes"]),
        "prefix_probe_pmf": [{"size": 1, "weight": 1}],
        "arrival_us": arrival(stats["gaps_us"]),
        "block_tokens": args.page_tokens,
        "provenance": {
            "converter": "trace_to_profile.py",
            "version": CONVERTER_VERSION,
            "trace": args.trace.name,
            "trace_url": args.trace_url,
            "licence": args.licence,
            "trace_sha256": args.trace_sha256,
            "rows": args.rows,
            "format": args.format,
            "timestamp_unit": args.timestamp_unit,
            "session_limit": args.limit_sessions or None,
            "max_batch_keys": args.max_batch_keys or None,
            "trace_block_tokens": args.trace_block_tokens,
            "page_tokens": args.page_tokens,
            "page_scale": round(args.page_scale, 4),
            "keys_per_clone": args.keys_per_clone or None,
            "replay_write_keys": write_keys,
            "read_batches": read_batches,
            "write_batches": write_batches,
            "read_share_key": round(read_keys / total_keys, 4) if total_keys else 0.0,
            "read_share_batch": round(batch_ratio, 4),
            "read_share_req": round(
                stats["read_requests"]
                / (stats["read_requests"] + stats["write_requests"]),
                4,
            )
            if stats["read_requests"] + stats["write_requests"]
            else 0.0,
            "mean_get_batch": round(statistics.fmean(stats["read_sizes"]), 2)
            if stats["read_sizes"]
            else 0.0,
            "mean_put_batch": round(statistics.fmean(stats["write_sizes"]), 2)
            if stats["write_sizes"]
            else 0.0,
            "session_field": args.session_field or None,
            "replay": "l3-filter" if args.l3_filter else "gateway",
            "nodes": args.nodes if args.l3_filter else None,
            "local_share": args.local_share if args.l3_filter else None,
            "sticky": args.sticky if args.l3_filter else None,
            "global_share": args.global_share,
            "seed": args.seed,
        },
    }
    if args.model_config:
        profile["model_config"] = args.model_config
    return profile


def describe(args, profile):
    provenance = profile["provenance"]
    fit = {
        "requests": provenance["rows"],
        "read_batches": provenance["read_batches"],
        "read_share_req": provenance["read_share_req"],
        "read_share_key": provenance["read_share_key"],
        "read_hit_ratio": profile["read_hit_ratio"],
        "mean_get_batch": provenance["mean_get_batch"],
        "mean_put_batch": provenance["mean_put_batch"],
        "keys_per_clone": profile["keys_per_clone"],
    }
    ratio = profile["read_hit_ratio"]
    if ratio > 0 and ratio < 1:
        implied = ratio * fit["mean_get_batch"] / ((1 - ratio) * fit["mean_put_batch"])
        fit["implied_get_put"] = round(implied, 4)
    return fit


def check_expectation(label, actual, text, tolerance):
    if text is None:
        return
    expected = parse_read_share(text)
    delta = abs(actual - expected)
    if delta > tolerance:
        fail(
            f"{label} read share {actual:.3f} differs from {expected:.3f} "
            f"by {delta:.3f}"
        )


def main():
    parser = argparse.ArgumentParser(
        description="Convert a public KV-cache trace into a Mooncake Master profile"
    )
    parser.add_argument("--trace", type=Path, required=True)
    parser.add_argument("--name", required=True, help="profile name, used as the stem")
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--source", default="public trace")
    parser.add_argument("--trace-url", default="")
    parser.add_argument("--licence", default="")
    parser.add_argument(
        "--format",
        choices=["flat", "freeinference"],
        default="flat",
        help="flat: one request per row; freeinference: one session per row",
    )
    parser.add_argument(
        "--trace-block-tokens",
        type=int,
        default=0,
        help="tokens per trace block (0 measures a flat trace from input_length)",
    )
    parser.add_argument(
        "--page-tokens",
        type=int,
        default=64,
        help="KV page granularity the profile targets",
    )
    parser.add_argument(
        "--keys-per-clone",
        type=int,
        default=0,
        help="override the distinct write keys of one clone (0 = the trace value)",
    )
    parser.add_argument("--key-bytes", type=int, default=64)
    parser.add_argument(
        "--object-bytes",
        type=int,
        default=0,
        help="allocated bytes per object (0 = 24576 scaled by --page-tokens)",
    )
    parser.add_argument("--model-config", type=Path, default=None)
    parser.add_argument(
        "--l3-filter",
        action="store_true",
        help="model node-local L1/L2 caches in front of the global L3",
    )
    parser.add_argument("--nodes", type=int, default=8)
    parser.add_argument("--local-share", type=float, default=0.03)
    parser.add_argument("--sticky", type=float, default=0.65)
    parser.add_argument(
        "--global-share",
        type=float,
        default=0.5,
        help="shared cache or global L3 LRU share of distinct keys; 1.0 is unbounded",
    )
    parser.add_argument(
        "--l3-capacity",
        type=int,
        default=0,
        help="distinct keys the filter sizes itself from; 0 counts them from the trace",
    )
    parser.add_argument(
        "--session-field",
        default="",
        help="flat traces only: row field holding the session id",
    )
    parser.add_argument(
        "--timestamp-unit",
        choices=["s", "ms", "us"],
        default="ms",
        help="unit of the trace timestamps",
    )
    parser.add_argument("--limit-sessions", type=int, default=0)
    parser.add_argument("--max-keys", type=int, default=0)
    parser.add_argument(
        "--max-batch-keys",
        type=int,
        default=0,
        help="split a request into batches of at most this many pages (0 = keep it)",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--expect-req", default=None, help="expected request Put:Get")
    parser.add_argument("--expect-key", default=None, help="expected key Put:Get")
    parser.add_argument("--max-mix-delta", type=float, default=0.05)
    args = parser.parse_args()

    if not args.name or args.name != Path(args.name).stem:
        fail("--name must be a plain file stem")
    if args.key_bytes < 24:
        fail("--key-bytes must be at least 24")
    if not args.trace.is_file():
        fail(f"trace not found: {args.trace}")
    if args.page_tokens <= 0:
        fail("--page-tokens must be positive")
    if args.trace_block_tokens < 0:
        fail("--trace-block-tokens must be zero or positive")
    if args.keys_per_clone < 0:
        fail("--keys-per-clone must be zero or positive")
    if args.max_batch_keys < 0:
        fail("--max-batch-keys must be zero or positive")
    if args.l3_filter and args.format == "flat" and not args.session_field:
        fail("--l3-filter needs --session-field on a flat trace")
    if args.format == "freeinference" and not args.session_field:
        # The session record names its own id field; the filter and the arrival
        # ordering both key on it.
        args.session_field = "session_id"
    if args.l3_filter and args.nodes < 1:
        fail("--nodes must be positive")
    if args.l3_filter and not 0.0 < args.local_share < 1.0:
        fail("--local-share must be inside (0, 1)")
    if not 0.0 < args.global_share <= 1.0:
        fail("--global-share must be inside (0, 1]")
    if args.l3_filter and not 0.0 <= args.sticky <= 1.0:
        fail("--sticky must be inside [0, 1]")

    if args.model_config:
        args.model_config = json.loads(args.model_config.read_text(encoding="utf-8"))
    else:
        args.model_config = None
    args.trace_sha256 = file_sha256(args.trace)
    if args.trace_block_tokens == 0:
        args.trace_block_tokens = measure_trace_block_tokens(args)
    args.page_scale = args.trace_block_tokens / args.page_tokens
    # The L3 filter needs a capacity for its LRUs even at --global-share 1.0,
    # where the gateway view would be unbounded.
    if (args.l3_filter or args.global_share < 1.0) and not args.l3_capacity:
        args.l3_capacity = count_distinct(
            read_rows(args.trace, args.format, args.session_field, args.limit_sessions)
        )
    replay = GatewayReplay(args.global_share, args.l3_capacity)
    if args.l3_filter:
        replay = FilteredReplay(
            args.nodes,
            args.local_share,
            args.sticky,
            args.global_share,
            args.l3_capacity,
            args.seed,
        )
    scale = {"s": 1_000_000.0, "ms": 1_000.0, "us": 1.0}[args.timestamp_unit]
    stats = summarize(
        read_rows(args.trace, args.format, args.session_field, args.limit_sessions),
        replay,
        scale,
        args.max_keys,
        args.max_batch_keys,
        args.page_scale,
    )
    args.rows = stats["requests"]
    profile = build_profile(args, stats)
    fit = describe(args, profile)
    check_expectation(
        "request", fit["read_share_req"], args.expect_req, args.max_mix_delta
    )
    check_expectation("key", fit["read_share_key"], args.expect_key, args.max_mix_delta)

    args.out.mkdir(parents=True, exist_ok=True)
    path = args.out / f"{args.name}.json"
    path.write_text(json.dumps(profile, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {path}")
    for key, value in fit.items():
        print(f"  {key}: {value}")


if __name__ == "__main__":
    main()
