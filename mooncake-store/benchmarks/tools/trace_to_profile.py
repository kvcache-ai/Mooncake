import argparse
import hashlib
import json
import statistics
import sys
from collections import Counter, OrderedDict
from pathlib import Path

CONVERTER_VERSION = "1"
FORMAT = "mooncake-master-profile-v1"

# 与 master_trace_bench.cpp 的 LoadProfile 校验保持一致
MAX_BINS = 32


def fail(message):
    print(f"trace_to_profile: {message}", file=sys.stderr)
    raise SystemExit(2)


def parse_read_share(text):
    # 评论里的比例写作 Put:Get，例如 45:55，这里换成读占比
    try:
        put, get = text.split(":")
        total = int(put) + int(get)
    except ValueError:
        fail(f"expected a Put:Get ratio such as 45:55, got {text!r}")
    if total <= 0:
        fail(f"ratio {text!r} has zero total")
    return int(get) / total


def read_rows(path):
    with path.open("r", encoding="utf-8") as handle:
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
            yield row, [int(block) for block in blocks]


class Lru:
    # 有界 LRU；命中刷新顺序，插入返回被淘汰的键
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


class GatewayReplay:
    # 网关视角：任何请求写过的块，后续请求都算命中
    def __init__(self):
        self.seen = set()

    def resolve(self, blocks, session, index):
        hits = []
        new_keys = 0
        for block in blocks:
            if block in self.seen:
                hits.append(block)
            else:
                self.seen.add(block)
                new_keys += 1
        return hits, new_keys


class FilteredReplay:
    # 多节点本地 LRU 加全局 L3 LRU 的两级过滤
    def __init__(self, nodes, local_share, sticky, global_share, distinct, seed):
        self.nodes = [Lru(int(distinct * local_share)) for _ in range(nodes)]
        self.l3 = Lru(int(distinct * global_share))
        self.sticky = sticky
        self.seed = seed
        self.owner = {}

    def node_for(self, session, index):
        if session is None:
            return index % len(self.nodes)
        owner = self.owner.get(session)
        if owner is not None:
            return owner
        # 会话粘性：按 seed 与 session 的稳定摘要把一部分会话固定到同一节点
        digest = hashlib.blake2b(
            f"{self.seed}:{session}".encode(), digest_size=8
        ).digest()
        value = int.from_bytes(digest, "big")
        ratio = value / (1 << 64)
        if ratio < self.sticky:
            node = value % len(self.nodes)
        else:
            node = index % len(self.nodes)
        self.owner[session] = node
        return node

    def resolve(self, blocks, session, index):
        local = self.nodes[self.node_for(session, index)]
        hits = []
        new_keys = 0
        for block in blocks:
            if local.touch(block):
                hits.append(block)
                continue
            if self.l3.touch(block):
                hits.append(block)
                local.insert(block)
                continue
            # L3 也淘汰了，才算一次新的写入
            new_keys += 1
            self.l3.insert(block)
            local.insert(block)
        return hits, new_keys


def histogram(sizes):
    # 相邻的批次大小合并成不超过 MAX_BINS 的加权分箱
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
    index = q * (len(ordered) - 1)
    lower = int(index)
    upper = min(lower + 1, len(ordered) - 1)
    weight = index - lower
    return ordered[lower] * (1 - weight) + ordered[upper] * weight


def summarize(rows, replay, session_field):
    read_sizes = []
    write_sizes = []
    read_keys = 0
    write_keys = 0
    read_access = Counter()
    gaps_us = []
    previous_ms = None
    for index, (row, blocks) in enumerate(rows):
        session = row.get(session_field) if session_field else None
        hits, new_keys = replay.resolve(blocks, session, index)
        if hits:
            read_sizes.append(len(hits))
            read_keys += len(hits)
            read_access.update(hits)
        if new_keys:
            write_sizes.append(new_keys)
            write_keys += new_keys
        stamp = row.get("timestamp")
        if stamp is not None and previous_ms is not None:
            gaps_us.append(max(0.0, float(stamp) - float(previous_ms)) * 1000.0)
        if stamp is not None:
            previous_ms = stamp
    return {
        "read_sizes": read_sizes,
        "write_sizes": write_sizes,
        "read_keys": read_keys,
        "write_keys": write_keys,
        "read_access": read_access,
        "gaps_us": gaps_us,
    }


def hot_fraction(access):
    # 覆盖 80% 读命中的最小键占比
    total = sum(access.values())
    if total == 0:
        return 0.15
    ordered = sorted(access.values(), reverse=True)
    running = 0
    for index, count in enumerate(ordered, 1):
        running += count
        if running >= 0.8 * total:
            return round(index / len(ordered), 4)
    return 1.0


def arrival(gaps_us):
    if not gaps_us:
        return {
            "intra_burst_p50": 1,
            "intra_burst_p99": 1,
            "burst_gap_prob": 0.0,
            "burst_gap_us": 1,
        }
    p50 = max(1, round(percentile(gaps_us, 0.50)))
    p99 = max(p50, round(percentile(gaps_us, 0.99)))
    threshold = max(1_000_000.0, p50 * 20.0)
    bursts = [gap for gap in gaps_us if gap > threshold]
    if bursts:
        gap_prob = round(len(bursts) / len(gaps_us), 4)
        gap_us = max(1, round(statistics.median(bursts)))
    else:
        gap_prob = 0.0
        gap_us = p99
    return {
        "intra_burst_p50": p50,
        "intra_burst_p99": p99,
        "burst_gap_prob": gap_prob,
        "burst_gap_us": gap_us,
    }


def build_profile(args, stats):
    read_batches = len(stats["read_sizes"])
    read_keys = stats["read_keys"]
    write_keys = stats["write_keys"]
    if read_batches == 0 or write_keys == 0:
        fail("trace produced no read or no write keys; a profile needs both")
    read_ratio = read_keys / (read_keys + write_keys)
    if read_ratio >= 0.95:
        fail(f"read share {read_ratio:.3f} leaves no room under the 0.95 ceiling")
    batch_ratio = read_batches / (read_batches + len(stats["write_sizes"]))
    object_bytes = args.object_bytes
    if not object_bytes:
        object_bytes = max(24, round(24576 * args.block_tokens / 64))
    profile = {
        "format": FORMAT,
        "model": args.name,
        "source": args.source,
        "desensitized": True,
        "key_bytes": args.key_bytes,
        "object_bytes": object_bytes,
        "keys_per_clone": write_keys,
        "amplify_for_100m": max(1, round(100_000_000 / write_keys)),
        "read_hit_ratio": round(read_ratio, 4),
        "prefix_probe_ratio": 0.0,
        "prefix_probe_hit_ratio": 0.0,
        "hot_key_fraction": hot_fraction(stats["read_access"]),
        "hot_access_prob": 0.8,
        "put_batch_pmf": histogram(stats["write_sizes"]),
        "get_batch_pmf": histogram(stats["read_sizes"]),
        "prefix_probe_pmf": [{"size": 1, "weight": 1}],
        "arrival_us": arrival(stats["gaps_us"]),
        "block_tokens": args.block_tokens,
        "provenance": {
            "converter": "trace_to_profile.py",
            "version": CONVERTER_VERSION,
            "trace": args.trace.name,
            "trace_url": args.trace_url,
            "licence": args.licence,
            "trace_sha256": args.trace_sha256,
            "rows": args.rows,
            "read_share_key": round(read_ratio, 4),
            "read_share_batch": round(batch_ratio, 4),
            "session_field": args.session_field or None,
            "replay": "l3-filter" if args.l3_filter else "gateway",
            "nodes": args.nodes if args.l3_filter else None,
            "local_share": args.local_share if args.l3_filter else None,
            "sticky": args.sticky if args.l3_filter else None,
            "global_share": args.global_share if args.l3_filter else None,
            "seed": args.seed,
        },
    }
    if args.model_config:
        profile["model_config"] = args.model_config
    return profile


def describe(rows, profile, stats):
    read_keys = stats["read_keys"]
    write_keys = stats["write_keys"]
    total = read_keys + write_keys
    read_batches = len(stats["read_sizes"])
    write_batches = len(stats["write_sizes"])
    fit = {
        "requests": rows,
        "read_batches": read_batches,
        "write_batches": write_batches,
        "read_share_req": round(read_batches / (read_batches + write_batches), 4),
        "read_share_key": round(read_keys / total, 4) if total else 0.0,
        "mean_get_batch": round(statistics.fmean(stats["read_sizes"]), 2),
        "keys_per_clone": profile["keys_per_clone"],
    }
    if write_batches:
        fit["mean_put_batch"] = round(statistics.fmean(stats["write_sizes"]), 2)
    else:
        fit["mean_put_batch"] = 0.0
    return fit


def check_expectation(label, actual, text, tolerance):
    if text is None:
        return
    expected = parse_read_share(text)
    delta = abs(actual - expected)
    if delta > tolerance:
        message = f"{label} read share {actual:.3f} differs from {expected:.3f}"
        fail(f"{message} by {delta:.3f}")


def main():
    parser = argparse.ArgumentParser(
        description="convert a public hash_ids trace into a master trace profile"
    )
    parser.add_argument("--trace", type=Path, required=True, help="hash_ids JSONL")
    parser.add_argument("--name", required=True, help="profile name and file stem")
    parser.add_argument("--out", type=Path, required=True, help="output directory")
    parser.add_argument("--source", default="public_trace", help="source label")
    parser.add_argument("--trace-url", default="", help="download URL for provenance")
    parser.add_argument("--licence", default="", help="licence for provenance")
    parser.add_argument(
        "--block-tokens", type=int, default=64, help="tokens per hash_ids block"
    )
    parser.add_argument("--key-bytes", type=int, default=64, help="bytes per key")
    parser.add_argument(
        "--object-bytes",
        type=int,
        default=0,
        help="bytes per object; 0 scales 24 KiB by block size",
    )
    parser.add_argument(
        "--model-config",
        type=Path,
        default=None,
        help="model_config copied from an existing profile",
    )
    parser.add_argument(
        "--l3-filter", action="store_true", help="apply the node-local to L3 filter"
    )
    parser.add_argument("--nodes", type=int, default=8, help="nodes in the filter")
    parser.add_argument(
        "--local-share",
        type=float,
        default=0.03,
        help="per-node local LRU share of distinct keys",
    )
    parser.add_argument(
        "--sticky", type=float, default=0.65, help="session-sticky routing share"
    )
    parser.add_argument(
        "--global-share",
        type=float,
        default=0.5,
        help="global L3 LRU share of distinct keys",
    )
    parser.add_argument(
        "--session-field", default="", help="row field holding the session id"
    )
    parser.add_argument("--seed", type=int, default=0, help="replay seed")
    parser.add_argument("--expect-req", default=None, help="expected request Put:Get")
    parser.add_argument("--expect-key", default=None, help="expected key Put:Get")
    parser.add_argument(
        "--max-mix-delta",
        type=float,
        default=0.05,
        help="allowed deviation from the expected mix",
    )
    args = parser.parse_args()

    if not args.name or args.name != Path(args.name).stem:
        fail("--name must be a plain file stem")
    if args.block_tokens <= 0 or args.key_bytes < 24:
        fail("--block-tokens must be > 0 and --key-bytes must be at least 24")
    if not args.trace.is_file():
        fail(f"trace not found: {args.trace}")
    if args.l3_filter and not args.session_field:
        fail("--l3-filter needs --session-field so node routing comes from data")
    if args.l3_filter and not 0.0 < args.local_share < 1.0:
        fail("--local-share must be inside (0, 1)")

    if args.model_config:
        args.model_config = json.loads(args.model_config.read_text(encoding="utf-8"))
    else:
        args.model_config = None
    args.trace_sha256 = hashlib.sha256(args.trace.read_bytes()).hexdigest()

    rows = list(read_rows(args.trace))
    args.rows = len(rows)
    if args.l3_filter:
        distinct = len({block for _, blocks in rows for block in blocks})
        replay = FilteredReplay(
            args.nodes,
            args.local_share,
            args.sticky,
            args.global_share,
            distinct,
            args.seed,
        )
    else:
        replay = GatewayReplay()
    stats = summarize(rows, replay, args.session_field)
    profile = build_profile(args, stats)
    fit = describe(args.rows, profile, stats)
    check_expectation(
        "request", fit["read_share_req"], args.expect_req, args.max_mix_delta
    )
    check_expectation("key", fit["read_share_key"], args.expect_key, args.max_mix_delta)

    args.out.mkdir(parents=True, exist_ok=True)
    target = args.out / f"{args.name}.json"
    target.write_text(
        json.dumps(profile, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    report = {"profile": str(target), "fit": fit, "arrival_us": profile["arrival_us"]}
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
