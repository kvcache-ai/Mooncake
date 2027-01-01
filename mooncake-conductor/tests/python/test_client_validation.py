"""Run against an installed wheel to exercise native register validation."""

import array

import pytest

from mooncake import _conductor
from mooncake.conductor import ConductorClient


@pytest.fixture(params=[ConductorClient, _conductor.ConductorClient])
def client(request):
    instance = request.param()
    yield instance
    instance.close()


@pytest.mark.parametrize("config", [None, [], "config", 1])
def test_register_requires_dict(client, config):
    with pytest.raises(ValueError, match="dict"):
        client.register(config)


@pytest.mark.parametrize(
    "field",
    [
        "instance_id",
        "endpoint",
        "replay_endpoint",
        "publisher_type",
        "model_name",
        "lora_name",
        "tenant_id",
    ],
)
def test_register_string_fields(client, field):
    with pytest.raises(ValueError, match=field):
        client.register({field: 123})


@pytest.mark.parametrize("field", ["block_size", "dp_rank", "cache_group"])
@pytest.mark.parametrize("value", ["4", 4.5, True, [], 2**100])
def test_register_integer_fields(client, field, value):
    with pytest.raises(ValueError, match=field):
        client.register({field: value})


@pytest.mark.parametrize("profile", [None, [], "profile", 123])
def test_hash_profile_requires_dict(client, profile):
    with pytest.raises(ValueError, match="hash_profile"):
        client.register({"hash_profile": profile})


@pytest.mark.parametrize(
    "field", ["strategy", "algorithm", "python_hash_seed", "index_projection"]
)
def test_hash_profile_field_types(client, field):
    with pytest.raises(ValueError, match=field):
        client.register({"hash_profile": {field: 123}})


@pytest.mark.parametrize("key", ["unknown", "root_digest", 123])
def test_hash_profile_rejects_unknown_keys(client, key):
    with pytest.raises(ValueError, match="hash_profile"):
        client.register({"hash_profile": {key: "value"}})


@pytest.mark.parametrize("key", ["unknown", 123])
def test_register_rejects_unknown_keys(client, key):
    with pytest.raises(ValueError, match="register config"):
        client.register({key: "value"})


def test_valid_types_reach_uninitialized_client(client):
    # None is a valid optional cache_group. No RPC server is needed to prove
    # conversion succeeds: the native client returns an error code instead.
    result = client.register(
        {
            "instance_id": "test",
            "endpoint": "tcp://127.0.0.1:12345",
            "model_name": "model",
            "block_size": 4,
            "dp_rank": 0,
            "cache_group": None,
            "hash_profile": {
                "strategy": "vllm_v1",
                "algorithm": "sha256_cbor",
                "python_hash_seed": "0",
                "index_projection": "low64_be",
            },
        }
    )
    assert isinstance(result, int)
    assert result < 0


def test_query_token_container_validation(client):
    class SubArray(array.array):
        def __iter__(self):
            return iter([2**31])

        def __getitem__(self, idx):
            return 2**31

    for token_ids in (
        [],
        [1, 2, 3],
        (1, 2, 3),
        [-(2**31), 0, 2**31 - 1],
        range(4),
        array.array("i", [1, 2, 3]),
        array.array("q", [-(2**31), 0, 2**31 - 1]),
        memoryview(array.array("i", [1, 2, 3])),
        memoryview(bytearray(17))[1:].cast("q"),
        bytearray(b"\x01\x02\x03\x04"),
        [True, False],
    ):
        assert client.query(model_name="model", block_size=16, token_ids=token_ids) == {
            "ret": -2000,
            "hits": {},
        }

    for bad in (
        b"\x01\x02\x03\x04",
        "123",
        None,
        42,
        [1.5],
        [2**31],
        [-(2**31) - 1],
        (2**31,),
        array.array("q", [2**31]),
        memoryview(bytearray(b"\xff" + array.array("q", [2**31]).tobytes()))[1:].cast(
            "q"
        ),
        SubArray("i", [1, 2]),
    ):
        with pytest.raises(TypeError):
            client.query(model_name="model", block_size=16, token_ids=bad)


def test_query_numpy_token_containers(client):
    np = pytest.importorskip("numpy")
    for arr in (
        np.array([], dtype=np.int32),
        np.array([1, 2, 3], dtype=np.int32),
        np.array([-(2**31), 0, 2**31 - 1], dtype=np.int64),
        np.array([1, 2, 3], dtype=">i4"),
        np.array([1, 2, 3, 4, 5, 6], dtype=np.int32)[::2],
        np.array([1, 2, 3], dtype=np.int32)[::-1],
        np.array([True, False], dtype=np.bool_),
    ):
        assert client.query(model_name="model", block_size=16, token_ids=arr) == {
            "ret": -2000,
            "hits": {},
        }

    for bad in (
        np.array([2**31], dtype=np.int64),
        np.array([-(2**31) - 1], dtype=np.int64),
        np.array([1.5, 2.5], dtype=np.float64),
        np.array([[1, 2], [3, 4]], dtype=np.int32),
        np.ma.masked_array([1, 2, 3], mask=[False, True, False], dtype=np.int32),
    ):
        with pytest.raises(TypeError):
            client.query(model_name="model", block_size=16, token_ids=bad)
