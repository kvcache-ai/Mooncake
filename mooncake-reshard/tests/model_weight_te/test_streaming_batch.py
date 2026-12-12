from unittest.mock import patch

import pytest

from mooncake.reshard.weight.streaming import WeightStreamCoordinator
from mooncake.reshard.weight import TiledCOOLayout, streaming
from .test_streaming import coordinator, publish


def vector_coordinator(record_table=None):
    control = WeightStreamCoordinator()
    control.configure(["target-a", "target-b"], writer_world_size=2)
    for writer in (0, 1):
        control.begin_source(1, writer)
        control.stream_header(
            1,
            writer,
            dict(writer_rank=writer, writer_world_size=2, chunks=3, payload_bytes=3),
        )
        key = f"writer-{writer}"
        control.publish(
            key,
            dict(
                metadata=dict(
                    generation=1,
                    writer_rank=writer,
                    writer_world_size=2,
                    static_digest="geometry",
                    value_dtype="float32",
                    coord_dtype="int32",
                    is_full_sync=True,
                    dense_records=[0],
                    counters={},
                    record_table=[1, 2] if record_table is None else record_table,
                )
            ),
        )
        control.publish_chunk(1, writer, 0, "token-0", key)
    return control


def test_vector_order_digest_missing_and_all_consumer_release():
    control = vector_coordinator()
    values = control.get_chunks(1, [(1, 0, "geometry"), (0, 0, None)])
    assert [value["metadata"]["writer_rank"] for value in values] == [1, 0]
    assert "record_table" not in values[0]["metadata"]
    assert control.get_chunk(1, 1, 0)["metadata"]["record_table"] == [1, 2]
    assert control.get_chunks(1, [(0, 1, None)]) == [None]
    completions = [(1, 0, "token-0"), (0, 0, "token-0")]
    assert control.ack_chunks(1, completions, "target-a")
    assert all(not control.reusable(1, writer, 2) for writer in (0, 1))
    assert control.ack_chunks(1, completions, "target-b")
    assert all(control.reusable(1, writer, 2) for writer in (0, 1))


def test_known_digest_omits_record_table_before_deepcopy():
    table = TiledCOOLayout.build(["weight"], [(3, 7)], [(0, 0)]).to_dict()
    control = vector_coordinator(record_table=table)
    with patch.object(streaming.copy, "deepcopy", wraps=streaming.copy.deepcopy) as spy:
        result = control.get_chunk(1, 0, 0, "geometry")
    assert "record_table" not in result["metadata"]
    assert "record_table" not in spy.call_args_list[0].args[0]["metadata"]
    assert control.get_chunk(1, 0, 0)["metadata"]["record_table"] == table


@pytest.mark.parametrize("digest", [None, "unknown", "geometry"])
def test_chunk_digest_preserves_nested_isolation(digest):
    control = coordinator(chunks=1)
    table = TiledCOOLayout.build(["weight"], [(3, 7)], [(0, 0)]).to_dict()
    control.publish(
        "nested",
        {
            "metadata": {
                "generation": 1,
                "writer_rank": 0,
                "static_digest": "geometry",
                "record_table": table,
                "other": {"values": [1]},
            },
            "payload": {"values": [2]},
        },
    )
    control.publish_chunk(1, 0, 0, "token-0", "nested")
    result = control.get_chunk(1, 0, 0, digest)
    if digest == "geometry":
        assert "record_table" not in result["metadata"]
    else:
        assert result["metadata"]["record_table"] == table
        result["metadata"]["record_table"]["shapes"].append(99)
    result["metadata"]["other"]["values"].append(99)
    result["payload"]["values"].append(99)
    result["bounded"]["token"] = "changed"
    cold = control.get_chunk(1, 0, 0)
    assert cold["metadata"]["record_table"] == table
    assert cold["metadata"]["other"] == {"values": [1]}
    assert cold["payload"] == {"values": [2]}
    assert cold["bounded"]["token"] == "token-0"


def test_batch_mixed_digest_deepcopies_only_returned_metadata():
    table = TiledCOOLayout.build(["weight"], [(3, 7)], [(0, 0)]).to_dict()
    control = vector_coordinator(record_table=table)
    with patch.object(streaming.copy, "deepcopy", wraps=streaming.copy.deepcopy) as spy:
        values = control.get_chunks(1, [(1, 0, "geometry"), (0, 0, "mismatch")])
    copied = [call.args[0] for call in spy.call_args_list]
    assert len(copied) == 2
    assert "record_table" not in copied[0]["metadata"]
    assert copied[1]["metadata"]["record_table"] == table
    assert "record_table" not in values[0]["metadata"]
    values[1]["metadata"]["record_table"]["shapes"].append(99)
    assert control.get_chunk(1, 0, 0)["metadata"]["record_table"] == table


def test_known_digest_with_missing_static_digest_returns_full_table():
    control = coordinator(chunks=1)
    table = TiledCOOLayout.build(["weight"], [(3, 7)], [(0, 0)]).to_dict()
    control.publish(
        "unknown",
        {"metadata": {"generation": 1, "writer_rank": 0, "record_table": table}},
    )
    control.publish_chunk(1, 0, 0, "token-0", "unknown")
    assert control.get_chunk(1, 0, 0, "geometry")["metadata"]["record_table"] == table


def test_vector_partial_ack_and_existing_failure_guards():
    control = vector_coordinator()
    with pytest.raises(ValueError, match="Stale or duplicate"):
        control.ack_chunks(1, [(0, 0, "token-0"), (1, 0, "stale")], "target-a")
    assert control.ack_chunks(1, [(0, 0, "token-0")], "target-b")
    assert control.reusable(1, 0, 2)
    assert not control.reusable(1, 1, 2)
    for generation, target in ((1, "target-a"), (0, "target-a"), (1, "unknown")):
        with pytest.raises(ValueError):
            control.ack_chunks(generation, [(0, 0, "token-0")], target)
    publish(control, 2)
    with pytest.raises(ValueError, match="retired"):
        control.get_chunks(1, [(0, 0, None)])
    with pytest.raises(ValueError, match="Retired"):
        control.get_chunks(0, [(1, 0, None)])
    control.fail_source(1, 1, "uncertain completion")
    for operation in (
        lambda: control.get_chunks(1, [(1, 0, None)]),
        lambda: control.ack_chunks(1, [(1, 0, "token-0")], "target-a"),
    ):
        with pytest.raises(RuntimeError, match="uncertain completion"):
            operation()


@pytest.mark.parametrize(
    "batch",
    [
        None,
        "bad",
        [],
        [(0, 0, None), (0, 0, None)],
        [(0, 0, None), (1, 1, None)],
        [(0, 0, "token-0"), (1, 1, "token-0")],
        [(0, 0)],
        [None],
        [([], 0, None)],
        [(0, -1, None)],
        [(True, 0, None)],
        [(0, True, None)],
        [(-1, 0, None)],
    ],
)
def test_vector_shape_validation_precedes_any_ack(batch):
    control = vector_coordinator()
    with pytest.raises(ValueError):
        control.get_chunks(1, batch)
    with pytest.raises(ValueError):
        control.ack_chunks(1, batch, "target-a")
    assert control.ack_chunks(1, [(0, 0, "token-0")], "target-a")
    assert not control.reusable(1, 0, 2)
