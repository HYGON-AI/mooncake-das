"""Exercise the same public setup calls used by the storage adapter."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

import pytest

from mooncake.store import (
    ClientOptions,
    DfsOptions,
    ExistOptions,
    MooncakeDistributedStore as Store,
    ReplicateConfig,
)

MIB = 1024 * 1024
PREFIX = "MOONCAKE_MOONINDEX_"


@pytest.fixture(autouse=True)
def isolated_options(monkeypatch):
    for name in os.environ.copy():
        if name.startswith(PREFIX):
            monkeypatch.delenv(name)
    for name in (
        "MOONCAKE_ENABLE_EMBEDDED_MASTER",
        "MOONCAKE_MASTER",
        "MOONCAKE_TE_META_DATA_SERVER",
    ):
        monkeypatch.delenv(name, raising=False)


def config(**extra):
    return dict(
        local_hostname="127.0.0.1",
        metadata_server="P2PHANDSHAKE",
        global_segment_size=0,
        local_buffer_size=MIB,
        protocol="tcp",
        rdma_devices="",
        **extra,
    )


@pytest.mark.parametrize("as_dict", [True, False])
@pytest.mark.parametrize("source", ["partial", "empty", "malformed"])
def test_invalid_config_never_uses_legacy_master(monkeypatch, as_dict, source):
    opts = config()
    if source == "partial":
        monkeypatch.setenv(PREFIX + "CLUSTER", "unfinished")
    elif source == "empty":
        opts["moonindex"] = {}
    else:
        opts["moonindex"] = {
            "cluster": "incomplete",
            "etcd_endpoints": "127.0.0.1:1",
            "fsdir": "/missing",
            "alignment": "4096x",
        }
    # Even the legacy embedded option cannot bypass startup validation.
    opts["enable_embedded_master"] = True
    store = Store()
    try:
        rc = store.setup(opts) if as_dict else store.setup(**opts)
        assert rc != 0
        assert not store.moonindex_enabled()
    finally:
        store.close()


def test_fd_cache_settings_do_not_change_legacy_validation(monkeypatch):
    monkeypatch.setenv(PREFIX + "FD_READ_CAPACITY", "100")
    opts = config()
    del opts["metadata_server"]
    store = Store()
    try:
        assert store.setup(opts) != 0
        assert not store.moonindex_enabled()
    finally:
        store.close()


@pytest.mark.parametrize(
    "fields",
    [
        {"moonindex": None, "metadata_server": None},
        {"moonindex": {"namespace": None}},
        {"moonindex": {"unknown_option": "test"}},
        {"moonindex": {"timeout_ms": True}},
        {"moonindex": {"fd_read_capacity": False}},
        {"moonindex": {"fd_idle_timeout_ms": 1.5}},
        {"moonindex": {"etcd_poll_interval_ms": None}},
        {
            "moonindex": {"retry_interval_ms": 12},
            "moonindex.retry_interval_ms": 1,
        },
        {"moonindex": {"alignment": 4096}, "moonindex.alignment": 8192},
        {"master_server_address": "", "master_server_addr": "other:1"},
    ],
)
def test_invalid_or_conflicting_fields(fields):
    store = Store()
    try:
        assert store.setup({**config(), **fields}) != 0
        assert not store.moonindex_enabled()
    finally:
        store.close()


@pytest.mark.parametrize("as_dict", [True, False])
def test_close_during_setup(monkeypatch, as_dict):
    monkeypatch.setenv("MC_STORE_CLIENT_SETUP_RETRIES", "1")
    store = Store()
    with ThreadPoolExecutor(1) as pool, socket.socket() as master_socket:
        master_socket.settimeout(8)
        master_socket.bind(("127.0.0.1", 0))
        master_socket.listen()
        address = f"127.0.0.1:{master_socket.getsockname()[1]}"
        opts = config(master_server_addr=address)
        if as_dict:
            setup = pool.submit(store.setup, opts)
        else:
            setup = pool.submit(store.setup, **opts)
        # Keep the Master handshake in flight while another thread
        # attempts to use, replace, or release the initializing client.
        connection, _ = master_socket.accept()
        with connection:
            assert store.health_check() == 1
            assert store.setup(opts) == -600
            assert store.close() == -600
        master_socket.close()
        assert setup.result(timeout=15) != 0
    assert store.close() == 0


def small_dfs():
    dfs = DfsOptions()
    dfs.local_buffer_size = dfs.unified_buffer_size = MIB
    dfs.read_chunk_size = dfs.write_chunk_size = 4096
    return dfs


def wait_visible(store, keys, **kwargs):
    deadline = time.monotonic() + 8
    expected = [1] * len(keys)
    while time.monotonic() < deadline:
        flags = store.batch_is_exist(keys, ExistOptions(False, 2), **kwargs)
        if flags == expected:
            return
        time.sleep(0.02)
    pytest.fail("L4 publication timed out")


def bucket_flags():
    # Inspect the real bucket descriptors used by this isolated process.
    root = Path(os.environ[PREFIX + "ROOT_DIR"]).resolve()
    found = []
    for fd in Path("/proc/self/fd").iterdir():
        try:
            path = fd.readlink()
            if root not in path.parents or path.suffix != ".data":
                continue
            info = Path("/proc/self/fdinfo", fd.name).read_text()
        except FileNotFoundError:
            continue
        flags = next(s for s in info.splitlines() if s.startswith("flags:"))
        found.append(int(flags.split()[1], 8))
    return found


def check_buffered_read_and_expiry():
    if not sys.platform.startswith("linux"):
        return
    flags = bucket_flags()
    reads = [f for f in flags if f & os.O_ACCMODE == os.O_RDONLY]
    assert reads and all(not f & os.O_DIRECT for f in reads)
    deadline = time.monotonic() + 4
    while bucket_flags():
        assert time.monotonic() < deadline, "idle bucket still open"
        time.sleep(0.02)


def standalone():
    from mooncake.engine import TransferEngine

    store = Store()
    dfs = small_dfs()
    opts = config()
    del opts["metadata_server"]
    os.environ["MOONCAKE_ENABLE_EMBEDDED_MASTER"] = "1"
    os.environ["MC_STORE_CLIENT_SETUP_RETRIES"] = "1"
    with tempfile.TemporaryDirectory(
        dir=os.getenv("MOONINDEX_TEST_DFS_PARENT")
    ) as path:
        marker = Path(path) / ".mooncake_dfs_root_identity"
        marker.write_text("mooncake-dfs-root-identity-v1\nempty\n11-22\n")
        # A live cluster pointed at the wrong marker, then a valid
        # marker for a cluster without members. Both must fail.
        for cluster in (os.environ[PREFIX + "CLUSTER"], "empty"):
            mi = dict(cluster=cluster, fsdir=path)
            try:
                args = {**opts, "moonindex": mi}
                assert store.setup(args, dfs_options=dfs) != 0
                assert not store.moonindex_enabled()
            finally:
                store.close()
    try:
        # Both master and metadata_server omitted, cluster from env.
        assert store.setup(opts, dfs_options=dfs) == 0
        assert store.moonindex_enabled() and store.health_check() == 0
        assert store.put("single", b"stored") == 0
        wait_visible(store, ["single"])
        assert store.is_exist("single") == 1
        assert store.is_exist("single", ExistOptions(False, 1)) == -1012
        assert store.get("single") == b"stored"
    finally:
        assert store.close() == 0
    assert not store.moonindex_enabled()

    engine = TransferEngine()
    assert engine.initialize("127.0.0.1", "P2PHANDSHAKE", "tcp", "") == 0
    port = engine.get_rpc_port()
    shared = engine.get_engine()
    opts.update(config(master_server_addr=""))
    opts["global_segment_size"] = 16 * MIB
    with socket.socket() as trap:
        trap.bind(("127.0.0.1", 0))
        trap.listen()
        trap.setblocking(False)
        addr = f"127.0.0.1:{trap.getsockname()[1]}"
        os.environ["MOONCAKE_MASTER"] = addr
        cluster = os.environ.pop(PREFIX + "CLUSTER")
        os.environ[PREFIX + "CLUSTER"] = "wrong"
        # Override invalid environment values on a per-client basis.
        knobs = dict(
            fd_read_capacity=2,
            fd_write_capacity=1,
            fd_idle_timeout_ms=500,
            fd_sweep_interval_ms=50,
            etcd_poll_interval_ms=200,
            retry_interval_ms=100,
        )
        for field in knobs:
            os.environ[PREFIX + field.upper()] = "0"
        opts["moonindex"] = dict(cluster=cluster, **knobs)
        dfs.direct_read_enabled = False
        os.environ["MOONCAKE_DFS_DIRECT_READ_ENABLED"] = "1"
        try:
            explicit = ClientOptions.from_environment()
            extra = dict(engine=shared, dfs_options=dfs)
            extra["client_options"] = explicit
            assert store.setup(opts, **extra) != 0
            explicit.transfer_engine = None
            assert store.setup(**opts, **extra) == 0
            assert store.health_check() == 0
            assert store.get("single") == b"stored"
            check_buffered_read_and_expiry()
            assert store.batch_get_session_start(["single"]) == [0]
            assert store.batch_get_session_prefetch(["single"]) == [0]
            assert store.batch_get_session_end(["single"]) == 0
        finally:
            assert store.close() == 0
        assert engine.get_rpc_port() == port > 0
        with pytest.raises(BlockingIOError):
            trap.accept()

        # Dotted dictionary fields can complement the nested block.
        # The old direct-read override still wins over DfsOptions.
        dfs.direct_read_enabled = True
        fields = {"moonindex." + k: str(v) for k, v in knobs.items()}
        fields["moonindex"] = dict(cluster=cluster, direct_read_enabled=False)
        try:
            assert store.setup({**opts, **fields}, dfs_options=dfs) == 0
            assert store.get("single") == b"stored"
            check_buffered_read_and_expiry()
        finally:
            assert store.close() == 0
        for field in knobs:
            del os.environ[PREFIX + field.upper()]
        # A configured but unreachable Master must never downgrade.
        trap.close()
        opts["master_server_addr"] = addr
        try:
            assert store.setup(opts, dfs_options=dfs) != 0
            assert not store.moonindex_enabled()
        finally:
            store.close()


@contextmanager
def master():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        address = sock.getsockname()
    cmd = [
        os.environ["MOONINDEX_TEST_MASTER"],
        "--rpc_address=127.0.0.1",
        f"--rpc_port={address[1]}",
        "--rpc_thread_num=2",
        "--enable_metric_reporting=false",
    ]
    with subprocess.Popen(cmd) as proc:
        try:
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                assert proc.poll() is None
                try:
                    socket.create_connection(address, timeout=1).close()
                    break
                except OSError:
                    time.sleep(0.05)
            else:
                pytest.fail("Master startup timed out")
            yield f"{address[0]}:{address[1]}"
        finally:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()


def check_backfill(store):
    from test_moonindex_routing import buffers

    memory = ExistOptions(False, 1)
    disk = ExistOptions(False, 2)
    keys = ["only-memory", "only-disk"]
    routes = ["head", None]
    sizes = [[3], [3]]
    put = store.batch_put_from_multi_buffers
    explicit = store.batch_put_from_multi_buffers_with_policy
    with buffers(store) as (src, dst, out):
        cfg = ReplicateConfig()
        assert explicit(keys[:1], src[:1], sizes[:1], cfg) == [0]
        cfg.replica_num, cfg.dfs_replica_num = 0, 1
        assert explicit(keys[1:], src[1:], sizes[1:], cfg) == [0]
        wait_visible(store, keys[1:])
        assert store.batch_is_exist(keys, memory, route_keys=routes) == [1, 0]
        assert store.batch_is_exist(keys, disk, route_keys=routes) == [0, 1]
        assert store.batch_is_exist(keys, route_keys=routes) == [1, 1]
        mixed = keys + ["neither"]
        start = store.batch_get_session_start_with_sources
        codes, sources = start(mixed, route_keys=routes + ["head"])
        assert codes == [0, 0, -704]
        assert sources == ["memory", "dfs", "unknown"]
        assert store.batch_get_session_end(keys) == 0
        get = store.batch_get_into_multi_buffers
        assert get(keys, dst, sizes, route_keys=routes) == [3, 3]
        assert out.raw == b"abcxyz"

        # Model the engine's optional two-tier filter. Only the last
        # object may be skipped. Default Exist would drop all three.
        assert store.put("both-hit", b"abc") == 0
        wait_visible(store, ["both-hit"])
        batch = keys + ["both-hit"]
        heads = routes + [None]
        hot = store.batch_is_exist(batch, memory, route_keys=heads)
        cold = store.batch_is_exist(batch, disk, route_keys=heads)
        assert hot == [1, 0, 1] and cold == [0, 1, 1]
        active = [i for i in range(len(batch)) if not (hot[i] and cold[i])]
        assert active == [0, 1]

        def select(values):
            return [values[i] for i in active]

        result = put(
            select(batch),
            select(src + src[:1]),
            select(sizes + sizes[:1]),
            route_keys=select(heads),
        )
        assert result == [0, 0]
        wait_visible(store, keys, route_keys=routes)
        assert store.batch_is_exist(keys, memory) == [1, 1]
        check = store.batch_get_session_start_with_policy
        for policy in (1, 2):
            codes, _ = check(keys, policy, route_keys=routes)
            assert codes == [0, 0]
            out.raw = bytes(6)
            read = store.batch_get_into_multi_buffer_ranges
            assert read(keys, dst, sizes, [[0], [0]]) == [3, 3]
            assert out.raw == b"abcxyz"
            assert store.batch_get_session_end(keys) == 0


def hybrid():
    from test_moonindex_routing import buffers

    store = Store()
    opts = config()
    opts["global_segment_size"] = 16 * MIB
    dfs = small_dfs()
    # No ready member for this cluster. L3 must still work.
    with tempfile.TemporaryDirectory(
        dir=os.getenv("MOONINDEX_TEST_DFS_PARENT")
    ) as path:
        marker = Path(path) / ".mooncake_dfs_root_identity"
        marker.write_text("mooncake-dfs-root-identity-v1\nempty\n11-22\n")
        try:
            mi = dict(cluster="empty", fsdir=path)
            assert store.setup(**opts, moonindex=mi, dfs_options=dfs) == 0
            assert store.health_check() == 2
            assert store.put("hot", b"hot") == 0
            assert store.get("hot") == b"hot"
            assert store.is_exist("hot", ExistOptions(False, 1)) == 1
            assert store.is_exist("hot", ExistOptions(False, 2)) < 0
        finally:
            store.close()

    # Default writes must work with Store's normal TCP local memcpy.
    try:
        assert store.setup(opts, dfs_options=dfs) == 0
        assert store.moonindex_enabled()
        assert store.put("both", b"stored") == 0
        memory = ExistOptions(False, 1)
        assert store.is_exist("both", memory) == 1
        wait_visible(store, ["both"])
        with buffers(store) as (src, dst, out):
            keys = ["slot-a", "slot-b"]
            options = {"route_keys": ["outer", None]}
            put = store.batch_put_from
            get = store.batch_get_into
            assert put(keys, [row[0] for row in src], [3, 3], **options) == [
                0,
                0,
            ]
            assert store.batch_is_exist(keys, memory) == [1, 1]
            wait_visible(store, keys, **options)
            got = get(keys, [row[0] for row in dst], [3, 3], **options)
            assert got == [3, 3] and out.raw == b"abcxyz"
    finally:
        store.close()

    # Explicit policy writes use the remote transfer path. A legacy DFS
    # override must not redirect either L3 request back into Master DFS.
    dfs.force_dfs_one_replica = True
    client = ClientOptions()
    client.memcpy_enabled = False
    try:
        extra = dict(client_options=client, dfs_options=dfs)
        assert store.setup(**opts, **extra) == 0
        check_backfill(store)
    finally:
        store.close()


@pytest.mark.parametrize("mode", ["standalone", "hybrid"])
@pytest.mark.skipif(
    not Store.supports_moonindex_routing()
    or not os.getenv("MOONINDEX_TEST_SERVER")
    or not os.getenv("MOONINDEX_TEST_ETCD"),
    reason="requires the test extension, MoonIndex server and etcd",
)
def test_standalone(monkeypatch, mode):
    if mode == "hybrid" and not os.getenv("MOONINDEX_TEST_MASTER"):
        pytest.skip("needs a Master binary for hybrid mode")
    tests = Path(__file__).resolve().parents[3]
    monkeypatch.syspath_prepend(str(tests / "mooncake-store-moonindex/tests"))
    from server_process_test import isolated_etcd, server

    # Store's process-wide etcd connection cannot be rebound between tests.
    with isolated_etcd(os.environ["MOONINDEX_TEST_ETCD"]) as url:
        with server(os.environ["MOONINDEX_TEST_SERVER"], url, 4 * MIB) as info:
            _, root, cluster, *_ = info
            env = dict(os.environ)
            for name, value in {
                "CLUSTER": cluster,
                "ROOT_DIR": str(root),
                "ETCD_ENDPOINTS": url,
                "BUCKET_CAPACITY": str(4 * MIB),
            }.items():
                env[PREFIX + name] = value
            cmd = [sys.executable, __file__, mode]
            if mode == "standalone":
                subprocess.run(cmd, env=env, check=True, timeout=100)
            else:
                with master() as address:
                    env["MOONCAKE_MASTER"] = address
                    subprocess.run(cmd, env=env, check=True, timeout=100)


if __name__ == "__main__":
    from test_moonindex_routing import enable_host_buffers

    rpc = enable_host_buffers()
    if sys.argv[1] == "standalone":
        standalone()
    else:
        hybrid()
    assert not rpc.failed()
