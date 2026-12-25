"""Store API compatibility and MoonIndex's two-server Python data path.

For the network case, build store and _moonindex_test, add both output
directories to the Python package search path and set MOONINDEX_TEST_ETCD
to a local etcd executable. Only temporary loopback endpoints are used.
"""

import base64
import ctypes
import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request
from contextlib import contextmanager

import pytest

from mooncake.store import (
    ClientOptions,
    DfsAllocatorType,
    DfsOptions,
    DistributedStorageConfig,
    ExistOptions,
    MooncakeDistributedStore as Store,
    ReplicateConfig,
)
from mooncake.store.routing import build_route_hints


MIB = 1024 * 1024
INVALID = -600
CLUSTER = "routing-test"
ETCD = os.getenv("MOONINDEX_TEST_ETCD")
EPOCHS = [f"550e8400-e29b-41d4-a716-44665544000{i}" for i in range(2)]


def test_engine_windows():
    chain = [f"K{i}" for i in range(1, 261)]
    assert build_route_hints(chain, range(2, 260)) == [
        (126, "K1"),
        (128, "K129"),
        (4, "K257"),
    ]
    chain[128] = None
    chain[256] = b"k\0\xff"
    assert build_route_hints(chain, [257, 129, 2, 2, 259]) == [
        (1, b"k\0\xff"),
        (1, None),
        (2, "K1"),
        (1, b"k\0\xff"),
    ]
    assert build_route_hints(chain, []) == []
    assert build_route_hints([]) == []
    with pytest.raises(ValueError):
        build_route_hints(chain, [-1])
    with pytest.raises(ValueError):
        build_route_hints(chain, [len(chain)])


@pytest.mark.parametrize(
    "bad",
    ["x", {}, [None], [("x",)], [(True, "k")], [(1.0, None)], [(1, 2)]],
)
def test_invalid_type(bad):
    with pytest.raises(TypeError):
        Store().batch_is_exist(["k"], route_hints=bad)


@pytest.mark.parametrize("count", [-1, 2**32, 2**128])
def test_count_rejected_before_narrowing(count):
    with pytest.raises(ValueError):
        Store().batch_is_exist(["k"], route_hints=[(count, "k")])


def calls(store):
    keys = ["unused"]
    args = (keys, [[0]], [[0]])
    config = ReplicateConfig()
    return [
        (store.batch_is_exist, (keys, ExistOptions())),
        (store.batch_get_session_start, (keys,)),
        (store.batch_get_session_start_with_sources, (keys,)),
        (store.batch_get_session_start_with_policy, (keys, 0)),
        (store.batch_get_into_multi_buffers, (*args, False)),
        (store.batch_put_from_multi_buffers, (*args, config)),
        (store.batch_put_from_multi_buffers_with_policy, (*args, config)),
    ]


def assert_unsupported(store):
    assert not store.moonindex_enabled()
    for call, args in calls(store):
        with pytest.raises(RuntimeError, match="MoonIndex"):
            call(*args, route_hints=[(1, b"head")])
        with pytest.raises(TypeError):
            call(*args, [(1, "head")])


def test_uninitialized_and_dummy():
    store = Store()
    assert_unsupported(store)
    with pytest.raises(ValueError):
        store.batch_is_exist([], route_hints=[(1, None)])
    daemon = os.getenv("MOONINDEX_TEST_DAEMON")
    if daemon:
        assert store.setup_dummy(0, 0, daemon) == 0
        try:
            assert_unsupported(store)
            keys = ["absent"]
            assert store.batch_is_exist(keys) == [0]
            assert store.batch_is_exist(keys, route_hints=[]) == [0]
            assert store.batch_is_exist(keys, route_hints=None) == [0]
        finally:
            store.close()
        return
    # Bind without listening. Dummy mode has no embedded RealClient,
    # even when its daemon is unavailable.
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        assert store.setup_dummy(0, 0, f"127.0.0.1:{port}") != 0
        assert_unsupported(store)
    store.close()


def setup(store, options=None, *, as_dict=False):
    dfs = DfsOptions()
    dfs.local_buffer_size = MIB
    dfs.unified_buffer_size = MIB if options else 0
    dfs.read_chunk_size = dfs.write_chunk_size = 4096
    kwargs = dict(client_options=options, dfs_options=dfs)
    if as_dict:
        return store.setup(
            dict(
                local_hostname="127.0.0.1",
                metadata_server="P2PHANDSHAKE",
                global_segment_size=16 * MIB,
                local_buffer_size=MIB,
                protocol="tcp",
                enable_embedded_master="1",
            ),
            **kwargs,
        )
    return store.setup(
        "127.0.0.1",
        "P2PHANDSHAKE",
        16 * MIB,
        MIB,
        "tcp",
        "",
        "",
        enable_embedded_master=True,
        enable_dfs_prefetch=bool(options),
        **kwargs,
    )


@contextmanager
def buffers(store):
    data = ctypes.create_string_buffer(b"abcxyz", 6)
    out = ctypes.create_string_buffer(6)
    src, dst = map(ctypes.addressof, (data, out))
    assert store.register_buffer(src, 6) == 0
    assert store.register_buffer(dst, 6) == 0
    try:
        yield [[src], [src + 3]], [[dst], [dst + 3]], out
    finally:
        store.unregister_buffer(dst)
        store.unregister_buffer(src)


def test_master_compatibility():
    store = Store()
    assert setup(store) == 0
    try:
        assert_unsupported(store)
        keys = ["old", "new"]
        sizes = [[3], [3]]
        with buffers(store) as (src, dst, out):
            assert store.batch_put_from_multi_buffers(keys, src, sizes) == [
                0,
                0,
            ]
            for hints in (None, [], ()):
                opts = dict(route_hints=hints)
                assert store.batch_is_exist(keys, **opts) == [1, 1]
                assert store.batch_get_session_start(keys, **opts) == [0, 0]
                assert store.batch_get_session_end(keys) == 0
                result = store.batch_get_into_multi_buffers(
                    keys, dst, sizes, False, **opts
                )
                assert result == [3, 3] and out.raw == b"abcxyz"
    finally:
        store.close()
    assert_unsupported(store)


def test_setup_capability():
    config = DistributedStorageConfig()
    error = ValueError if Store.supports_moonindex_routing() else RuntimeError
    with pytest.raises(error):
        ClientOptions().enable_moonindex(config, CLUSTER, "127.0.0.1:1")


@contextmanager
def local_etcd(binary, root):
    with socket.socket() as a, socket.socket() as b:
        a.bind(("127.0.0.1", 0))
        b.bind(("127.0.0.1", 0))
        url = f"http://127.0.0.1:{a.getsockname()[1]}"
        other = f"http://127.0.0.1:{b.getsockname()[1]}"
    process = subprocess.Popen(
        [
            binary,
            "--data-dir",
            str(root / "etcd"),
            "--listen-client-urls",
            url,
            "--advertise-client-urls",
            url,
            "--listen-peer-urls",
            other,
            "--initial-advertise-peer-urls",
            other,
            "--initial-cluster",
            f"default={other}",
        ],
        stdout=subprocess.DEVNULL,
    )
    try:
        for _ in range(100):
            assert process.poll() is None
            try:
                with urllib.request.urlopen(url + "/health", timeout=1) as r:
                    if str(json.load(r)["health"]).lower() == "true":
                        break
            except OSError:
                pass
            time.sleep(0.1)
        else:
            pytest.fail("local etcd did not become ready")
        yield url
    finally:
        process.terminate()
        process.wait(timeout=10)


def publish(url, address, epoch):
    def encode(s):
        return base64.b64encode(s.encode()).decode()

    member = dict(server_epoch=epoch, state="READY")
    data = json.dumps(
        {
            "key": encode(f"/moonindex/{CLUSTER}/servers/{address}"),
            "value": encode(json.dumps(member)),
        }
    ).encode()
    for path in ("/v3/kv/put", "/v3beta/kv/put"):
        try:
            with urllib.request.urlopen(url + path, data, timeout=5) as r:
                assert "header" in json.load(r)
                return
        except urllib.error.HTTPError as error:
            if error.code != 404:
                raise
    pytest.fail("etcd v3 gateway unavailable")


def pick_heads(store, peers):
    # The test binds ephemeral ports. Discover one binary head per server.
    heads = {}
    for i in range(128):
        head = b"\xff\0" + str(i).encode()
        before = [p.counts()[3] for p in peers]
        flags = store.batch_is_exist(
            ["probe"], ExistOptions(False, 2), route_hints=[(1, head)]
        )
        assert flags == [0]
        changed = [p.counts()[3] - n for p, n in zip(peers, before)]
        assert sorted(changed) == [0, 1]
        heads[changed.index(1)] = head
        if len(heads) == 2:
            return heads[0], heads[1]
    pytest.fail("both targets must be reachable")


def check_data_path(writer, reader, peers):
    left, right = pick_heads(writer, peers)
    chain = [None] * 130
    chain[0], chain[128] = left, right
    chain[2], chain[129] = "K3", "K130"
    positions = [2, 129]
    keys = [chain[i] for i in positions]
    hints = build_route_hints(chain, positions)
    cfg = ReplicateConfig()
    cfg.replica_num = 0
    cfg.dfs_replica_num = 1
    sizes = [[3], [3]]
    ok = [0, 0]
    with buffers(writer) as (src, _, _out), buffers(reader) as (_, dst, out):
        before = [p.counts() for p in peers]
        for bad in ([(0, left)], [(2, "")], [(1, left)], [(3, right)]):
            assert (
                writer.batch_put_from_multi_buffers(
                    keys, src, sizes, cfg, route_hints=bad
                )
                == [INVALID] * 2
            )
            assert writer.batch_get_session_start_with_sources(
                keys, route_hints=bad
            ) == ([INVALID] * 2, ["unknown"] * 2)
        conflict = writer.batch_is_exist(["dup", "dup"], route_hints=hints)
        assert conflict == [INVALID] * 2
        assert [p.counts() for p in peers] == before

        assert (
            writer.batch_put_from_multi_buffers_with_policy(
                keys, src, sizes, cfg, route_hints=hints
            )
            == ok
        )
        for _ in range(100):
            if all(p.published() for p in peers):
                break
            time.sleep(0.05)
        assert [p.published() for p in peers] == [["K3"], ["K130"]]
        assert [p.counts()[:2] for p in peers] == [(1, 1), (1, 1)]
        assert reader.batch_is_exist(keys, route_hints=hints) == [1, 1]
        assert reader.batch_is_exist(keys) == reader.batch_is_exist(
            keys, route_hints=[(2, None)]
        )
        # Both objects occupy 4096-byte slots on disk, but only three
        # bytes each in the generic temporary buffer allocator.
        get = reader.batch_get_into_multi_buffers
        for _ in range(32):
            out.raw = bytes(6)
            assert get(keys, dst, sizes, False, route_hints=hints) == [3, 3]
            assert out.raw == b"abcxyz"

        assert reader.batch_get_session_start(keys, route_hints=hints) == ok
        assert reader.batch_get_session_end(keys) == 0
        expected = (ok, ["dfs"] * 2)
        start = reader.batch_get_session_start_with_sources
        assert start(keys, route_hints=hints) == expected
        assert reader.batch_get_session_end(keys) == 0
        start = reader.batch_get_session_start_with_policy
        assert start(keys, 2, route_hints=hints) == expected
        hints.clear()
        reordered = ["K130", "K3", "K3"]
        assert reader.batch_get_session_refresh(reordered, 2) == [0] * 3
        counts = [p.counts() for p in peers]
        assert reader.batch_get_session_prefetch(keys) == ok
        out.raw = bytes(6)
        assert reader.batch_get_into_multi_buffer_ranges(
            keys, dst, sizes, [[0], [0]]
        ) == [3, 3]
        assert out.raw == b"abcxyz"
        assert [p.counts() for p in peers] == counts
        assert reader.batch_get_session_end(keys) == 0

        # A missing window head falls back to the full binary-safe key.
        extra = ["K5", "K131"]
        partial = [(1, left), (1, None)]
        assert (
            writer.batch_put_from_multi_buffers(
                extra, src, sizes, cfg, route_hints=partial
            )
            == ok
        )
        for _ in range(100):
            if reader.batch_is_exist(extra, route_hints=partial) == [1, 1]:
                break
            time.sleep(0.05)
        else:
            pytest.fail("ordinary routed put never became visible")
        assert reader.batch_is_exist(["K131"]) == [1]


def check_namespace(first, second, peers):
    def owner(store, head):
        before = peers[0].counts()[3]
        hints = [(1, head)]
        assert store.batch_is_exist(["probe"], route_hints=hints) == [0]
        return peers[0].counts()[3] - before

    for i in range(128):
        head = f"namespace-{i}"
        node = owner(first, head)
        if node != owner(second, head):
            assert owner(first, head) == node
            return
    pytest.fail("routing namespace was ignored")


@pytest.mark.skipif(
    not Store.supports_moonindex_routing() or not ETCD,
    reason="requires MoonIndex, the test extension and a local etcd binary",
)
def test_two_servers(tmp_path):
    import _moonindex_test as rpc

    rpc.enable_host_buffers()
    peers = [rpc.Peer(), rpc.Peer()]
    config = DistributedStorageConfig()
    config.fsdir = str(tmp_path)
    config.fs_adapter_type = "posix"
    config.allocator_type = DfsAllocatorType.BUCKET
    config.bucket_capacity = MIB
    config.direct_read_enabled = False
    marker = tmp_path / ".mooncake_dfs_root_identity"
    marker.write_text(f"mooncake-dfs-root-identity-v1\n{CLUSTER}\n11-22\n")
    with local_etcd(ETCD, tmp_path) as url:
        for peer, epoch in zip(peers, EPOCHS):
            folder = tmp_path / ("epoch_" + epoch)
            folder.mkdir()
            with (folder / "bucket_000007.data").open("wb") as file:
                file.truncate(MIB)
            publish(url, peer.listen(epoch), epoch)
        options = ClientOptions()
        options.enable_moonindex(config, CLUSTER, url, namespace="test")
        config.direct_read_enabled = True
        other = ClientOptions()
        other.enable_moonindex(config, CLUSTER, url)
        config.fsdir = "/unused-after-configuration"
        writer, reader = Store(), Store()
        try:
            assert setup(writer, options) == 0
            assert setup(reader, options, as_dict=True) == 0
            assert writer.moonindex_enabled() and reader.moonindex_enabled()
            check_data_path(writer, reader, peers)
            assert writer.close() == 0
            assert reader.batch_is_exist(["K131"]) == [1]
            probe = Store()
            try:
                assert setup(probe, other) == 0
                check_namespace(reader, probe, peers)
                with buffers(probe) as (_, dst, out):
                    direct = probe.batch_get_into_multi_buffers
                    keys = ["K131", "K131"]
                    # K131 was written with a missing head in "test".
                    # Use a known head for the physical owner in "default".
                    a, b = pick_heads(probe, peers)
                    head = a if "K131" in peers[0].published() else b
                    hints = [(2, head)]
                    sizes = [[3], [3]]
                    got = direct(keys, dst, sizes, route_hints=hints)
                    assert got == [3, 3]
                    assert out.raw == b"xyzxyz"
                assert reader.batch_is_exist(["K131"]) == [1]
            finally:
                probe.close()
            assert not rpc.failed()
        finally:
            reader.close()
            writer.close()
        assert not reader.moonindex_enabled()
