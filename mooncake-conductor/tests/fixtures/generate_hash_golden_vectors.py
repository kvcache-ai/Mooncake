#!/usr/bin/env python3
"""Generates hash_golden_vectors_sha256.json from the vLLM `sha256` recipe and
adds the tagged cache-salt and lookahead vectors to hash_golden_vectors.json
(sha256_cbor).

The `sha256` vLLM prefix-cache hash is SHA-256 over
``pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)``; for the supported
Python range (3.10-3.14) HIGHEST_PROTOCOL is protocol 5.  This script uses the
real CPython pickler as the normative oracle and replicates
vLLM's ``hash_block_tokens`` value shapes:

    root  = sha256(pickle(seed_string))
    block = sha256(pickle((parent_digest_bytes, tuple(block_token_ids),
                           extra_keys)))

with ``extra_keys`` equal to None, or the tuple ``(lora_name,)`` /
``(lora_name, cache_salt)`` (salt only on the first block), matching
vLLM's ``lora + mm + cache_salt + prompt_embeds`` ordering for the subset the
Conductor query contract can express.

vLLM 0.31.0rc3 and later hashes the salt as the tagged tuple
``(("cache_salt", cache_salt),)``.  Cases with a non-empty salt and no LoRA
also record ``expected_tagged``; the other cases hash the same either way.
For the sha256_cbor fixture this script checks the legacy vectors with cbor2
(``canonical=True``) and rewrites only their ``expected_tagged`` values and
``lookahead_cases``.

vLLM 0.33.0 and later can hash each block together with the L tokens after it
(``get_request_block_hasher`` with ``num_hash_lookahead_tokens`` > 0).  Only the
first ``(len(tokens) - L) // block_size`` blocks are hashed, and the extra keys
become ``(extra_keys, *next_L_tokens)``.  ``lookahead_cases`` records these.

The checked-in fixture pins the generator environment below.  Regenerate with
(cbor2 required):

    python3 generate_hash_golden_vectors.py

from this directory and diff the result; only regenerate intentionally.
"""

import hashlib
import json
import pickle
import platform
import re
import sys
from pathlib import Path

import cbor2

PROTOCOL = pickle.HIGHEST_PROTOCOL
assert PROTOCOL == 5, f"expected Pickle protocol 5, got {PROTOCOL}"

# Pinned reference: vLLM v1 kv_cache_utils.hash_block_tokens +
# utils/hashing.py sha256, verified against checkout
# v0.22.1rc0-459-g462ef83d5 (commit 462ef83d58e6fadeb6e216dc583554a6980a0af9).
VLLM_REFERENCE = (
    "vLLM v0.22.1rc0-459-g462ef83d5 hash_block_tokens value shapes with "
    "utils/hashing.py sha256 = SHA256(pickle.dumps(value, protocol=5))"
)

# Serialized block bytes are recorded in full for every case small enough to
# keep the fixture reviewable.  Cases that must cross CPython's 64 KiB frame
# target (frame boundary and large-payload paths) record pickle_len instead;
# their digest is still the SHA-256 of the exact serialized bytes, so a digest
# match certifies byte equality.
PICKLE_HEX_SIZE_LIMIT = 8192

SEEDS = ["0", "00", "random", "4294967295", "vllm-none-hash"]


def sha256_pickle(value) -> bytes:
    return hashlib.sha256(pickle.dumps(value, protocol=PROTOCOL)).digest()


def extras_for(lora_name: str, cache_salt, block_index: int, tagged=False):
    keys = []
    if lora_name:
        keys.append(lora_name)
    if block_index == 0 and cache_salt:
        keys.append(("cache_salt", cache_salt) if tagged else cache_salt)
    return tuple(keys) if keys else None


def has_tagged_vectors(lora_name: str, cache_salt) -> bool:
    return not lora_name and bool(cache_salt)


def chain(
    root: bytes, tokens, block_size, lora_name, cache_salt, dumps, tagged, lookahead=0
):
    serialized_blocks = []
    parent = root
    for block_index in range((len(tokens) - lookahead) // block_size):
        block_end = (block_index + 1) * block_size
        block_tokens = tokens[block_index * block_size : block_end]
        extras = extras_for(lora_name, cache_salt, block_index, tagged)
        if lookahead:
            extras = (extras, *tokens[block_end : block_end + lookahead])
        value = (parent, tuple(block_tokens), extras)
        serialized = dumps(value)
        serialized_blocks.append(serialized)
        parent = hashlib.sha256(serialized).digest()
    return serialized_blocks


def block_entry(pickle_bytes: bytes) -> dict:
    digest = hashlib.sha256(pickle_bytes).digest()
    entry = {
        "digest": digest.hex(),
        "projected_hex": digest[-8:].hex(),
        "projected_decimal": str(int.from_bytes(digest[-8:], "big")),
    }
    if len(pickle_bytes) <= PICKLE_HEX_SIZE_LIMIT:
        entry["pickle_hex"] = pickle_bytes.hex()
    else:
        entry["pickle_len"] = len(pickle_bytes)
    return entry


def expand_tokens(case: dict):
    if "token_ids_repeat" in case:
        spec = case["token_ids_repeat"]
        return [spec["value"]] * spec["count"]
    return list(case["token_ids"])


CASES = [
    {
        "name": "spec_unsalted",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4, 5, 6, 7, 8],
    },
    {
        "name": "single_token_tuple",
        "block_size": 1,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [7],
    },
    {
        "name": "two_token_tuple",
        "block_size": 2,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [7, 8],
    },
    {
        "name": "three_token_tuple",
        "block_size": 3,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [7, 8, 9],
    },
    {
        "name": "empty_extras_encode_as_none",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [10, 20, 30, 40],
    },
    {
        "name": "signed_integer_boundaries",
        "block_size": 8,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [-2147483648, -1, 0, 255, 256, 65535, 65536, 2147483647],
    },
    {
        "name": "utf8_multibyte",
        "block_size": 4,
        "lora_name": "模型-适配器",
        "cache_salt": "盐值-🚀",
        "token_ids": [1, 2, 3, 4],
    },
    {
        "name": "lora_length_255",
        "block_size": 4,
        "lora_name": "a" * 255,
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4],
    },
    {
        "name": "lora_length_256",
        "block_size": 4,
        "lora_name": "a" * 256,
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4],
    },
    {
        "name": "salt_length_255",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": "s" * 255,
        "token_ids": [1, 2, 3, 4],
    },
    {
        "name": "salt_length_256",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": "s" * 256,
        "token_ids": [1, 2, 3, 4],
    },
    {
        "name": "lora_every_block",
        "block_size": 4,
        "lora_name": "adapter-A",
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4, 5, 6, 7, 8],
    },
    {
        "name": "salt_first_block_only",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": "tenant-salt",
        "token_ids": [1, 2, 3, 4, 5, 6, 7, 8],
    },
    {
        "name": "lora_then_salt",
        "block_size": 4,
        "lora_name": "adapter-A",
        "cache_salt": "tenant-salt",
        "token_ids": [1, 2, 3, 4, 5, 6, 7, 8],
    },
    {
        "name": "multi_block_chain",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": list(range(1, 17)),
    },
    {
        "name": "incomplete_tail",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4, 5, 6],
    },
    {
        "name": "no_complete_block",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": None,
        "token_ids": [1, 2, 3],
    },
    {
        # 22000 BININT2 tokens serialize to ~66 KiB inside the token tuple,
        # forcing CPython's _Framer to commit a frame mid-value.
        "name": "frame_boundary_token_stream",
        "block_size": 22000,
        "lora_name": "",
        "cache_salt": None,
        "token_ids_repeat": {"value": 256, "count": 22000},
    },
    {
        # A >= 64 KiB extra-key string takes CPython's write_large_bytes path:
        # the pending frame is force-committed and the string is written
        # without a frame opcode.
        "name": "large_lora_large_payload",
        "block_size": 4,
        "lora_name": "a" * 70000,
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4],
    },
    {
        # The same large-payload path inside the nested tagged tuple.
        "name": "large_salt_large_payload",
        "block_size": 4,
        "lora_name": "",
        "cache_salt": "s" * 70000,
        "token_ids": [1, 2, 3, 4],
    },
]


# Lookahead hashes exist only in vLLM versions that tag the salt.
LOOKAHEAD_CASES = [
    {
        "name": "one_token",
        "lookahead_tokens": 1,
        "block_size": 4,
        "cache_salt": None,
        "token_ids": list(range(1, 14)),
    },
    {
        # The third block is complete, but the token after it is not known yet.
        "name": "last_block_lacks_lookahead",
        "lookahead_tokens": 1,
        "block_size": 4,
        "cache_salt": None,
        "token_ids": list(range(1, 13)),
    },
    {
        "name": "shorter_than_lookahead",
        "lookahead_tokens": 3,
        "block_size": 1,
        "cache_salt": None,
        "token_ids": [1, 2],
    },
    {
        "name": "two_tokens",
        "lookahead_tokens": 2,
        "block_size": 4,
        "cache_salt": None,
        "token_ids": [1, 2, 3, 4, 255, 256, 65535, 65536, 151643, 24],
    },
    {
        "name": "three_tokens",
        "lookahead_tokens": 3,
        "block_size": 4,
        "cache_salt": None,
        "token_ids": list(range(1, 14)),
    },
    {
        "name": "salt_first_block_only",
        "lookahead_tokens": 1,
        "block_size": 4,
        "cache_salt": "tenant-salt",
        "token_ids": list(range(1, 14)),
    },
    {
        "name": "frame_boundary_token_stream",
        "lookahead_tokens": 4,
        "block_size": 22000,
        "cache_salt": None,
        "token_ids_repeat": {"value": 256, "count": 22004},
    },
]


def lookahead_cases(root: bytes, dumps, entry_for) -> list:
    return [
        {
            **case,
            "expected": [
                entry_for(block)
                for block in chain(
                    root,
                    expand_tokens(case),
                    case["block_size"],
                    "",
                    case["cache_salt"],
                    dumps,
                    tagged=True,
                    lookahead=case["lookahead_tokens"],
                )
            ],
        }
        for case in LOOKAHEAD_CASES
    ]


def pickle_dumps(value) -> bytes:
    return pickle.dumps(value, protocol=PROTOCOL)


def cbor_dumps(value) -> bytes:
    return cbor2.dumps(value, canonical=True)


def cbor_entry(serialized: bytes) -> dict:
    digest = hashlib.sha256(serialized).digest()
    return {
        "digest": digest.hex(),
        "projected_hex": digest[-8:].hex(),
        "projected_decimal": str(int.from_bytes(digest[-8:], "big")),
    }


def format_cbor_fixture(fixture: dict) -> str:
    # Matches the checked-in layout: integer arrays that fit in 80 columns
    # stay on one line.
    text = json.dumps(fixture, indent=2, ensure_ascii=True) + "\n"

    def collapse(match):
        line = match.group(1) + "[" + re.sub(r",\n\s+", ", ", match.group(2)) + "]"
        return line if len(line) <= 80 else match.group(0)

    return re.sub(
        r'(?m)^( *"[^"]+": )\[\n\s+(-?\d+(?:,\n\s+-?\d+)*)\n\s+\]',
        collapse,
        text,
    )


def update_cbor_fixture() -> None:
    path = Path(__file__).with_name("hash_golden_vectors.json")
    fixture = json.loads(path.read_text(encoding="utf-8"))
    root = bytes.fromhex(fixture["profile"]["root_digest"])
    cases = []
    for case in fixture["cases"]:
        case = {key: value for key, value in case.items() if key != "expected_tagged"}
        args = (
            root,
            list(case["token_ids"]),
            case["block_size"],
            case["lora_name"],
            case["cache_salt"],
            cbor_dumps,
        )
        legacy = [cbor_entry(block) for block in chain(*args, tagged=False)]
        expected = [
            {
                key: entry[key]
                for key in ("digest", "projected_hex", "projected_decimal")
            }
            for entry in case["expected"]
        ]
        assert legacy == expected, f"legacy CBOR vectors changed: {case['name']}"
        rebuilt = {}
        for key, value in case.items():
            rebuilt[key] = value
            if key == "expected" and has_tagged_vectors(
                case["lora_name"], case["cache_salt"]
            ):
                rebuilt["expected_tagged"] = [
                    cbor_entry(block) for block in chain(*args, tagged=True)
                ]
        cases.append(rebuilt)
    fixture["cases"] = cases
    fixture["lookahead_cases"] = lookahead_cases(root, cbor_dumps, cbor_entry)
    path.write_text(format_cbor_fixture(fixture), encoding="utf-8", newline="\n")
    print(f"wrote {path}")


def main() -> None:
    seed_root_vectors = []
    for seed in SEEDS:
        serialized = pickle.dumps(seed, protocol=PROTOCOL)
        seed_root_vectors.append(
            {
                "python_hash_seed": seed,
                "pickle_hex": serialized.hex(),
                "root_digest": hashlib.sha256(serialized).hexdigest(),
            }
        )

    root_digest = sha256_pickle("0")
    cases = []
    for case in CASES:
        tokens = expand_tokens(case)
        block_size = case["block_size"]
        lora_name = case["lora_name"]
        cache_salt = case["cache_salt"]

        args = (root_digest, tokens, block_size, lora_name, cache_salt, pickle_dumps)
        expected = [block_entry(block) for block in chain(*args, tagged=False)]

        large_salt = cache_salt is not None and len(cache_salt) > 512
        entry = {
            "name": case["name"],
            "block_size": block_size,
            "lora_name": lora_name if len(lora_name) <= 512 else "",
            "cache_salt": "" if large_salt else cache_salt,
            "expected": expected,
        }
        if has_tagged_vectors(lora_name, cache_salt):
            entry["expected_tagged"] = [
                block_entry(block) for block in chain(*args, tagged=True)
            ]
        if len(lora_name) > 512:
            entry["lora_name_repeat"] = {"value": "a", "count": len(lora_name)}
        if large_salt:
            entry["cache_salt_repeat"] = {"value": "s", "count": len(cache_salt)}
        if "token_ids_repeat" in case:
            entry["token_ids_repeat"] = case["token_ids_repeat"]
        else:
            entry["token_ids"] = tokens

        if case["name"] == "spec_unsalted":
            # Digest of the second block when the low-64 projection is
            # incorrectly reused as the parent instead of the full digest.
            first_digest = bytes.fromhex(expected[0]["digest"])
            wrong_value = (
                first_digest[-8:],
                tuple(tokens[4:8]),
                None,
            )
            entry["incorrect_low64_parent_digest"] = hashlib.sha256(
                pickle.dumps(wrong_value, protocol=PROTOCOL)
            ).hexdigest()

        cases.append(entry)

    fixture = {
        "description": (
            "Golden vectors for the supported vLLM v1 sha256 (CPython Pickle "
            "protocol 5) seed-derived root and block-hash profile.  pickle_hex "
            "records the exact serialized bytes hashed for small values; large "
            "frame-boundary values record pickle_len and are certified by "
            "their digest."
        ),
        "generator": VLLM_REFERENCE,
        "generator_metadata": {
            "python_version": platform.python_version(),
            "pickle_protocol": PROTOCOL,
            "pickle_highest_protocol": pickle.HIGHEST_PROTOCOL,
        },
        "profile": {
            "strategy": "vllm_v1",
            "algorithm": "sha256",
            "python_hash_seed": "0",
            "root_digest": root_digest.hex(),
            "index_projection": "low64_be",
        },
        "seed_root_vectors": seed_root_vectors,
        "cases": cases,
        "lookahead_cases": lookahead_cases(root_digest, pickle_dumps, block_entry),
    }

    out = Path(__file__).with_name("hash_golden_vectors_sha256.json")
    # ensure_ascii=False keeps the non-ASCII cache-salt cases readable, so both
    # the encoding and the line ending are explicit rather than
    # platform-dependent: the default encoding is not guaranteed to represent
    # those characters, and LF keeps regeneration byte-identical everywhere so
    # the "regenerate and diff" check above reports only real changes.
    out.write_text(
        json.dumps(fixture, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
        newline="\n",
    )
    print(f"wrote {out}")
    update_cbor_fixture()


if __name__ == "__main__":
    sys.exit(main())
