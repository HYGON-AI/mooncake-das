#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""mcs-ctl -- Mooncake Store multi-node test orchestrator (only entry to the suite).

Design notes
============

1. **The driver is a pure client**: it runs on any machine that can already
   reach every node (host, login node, CI runner, your laptop). It only uses the
   operator's own identity (~/.ssh/config, ssh-agent, Kerberos, a scheduler --
   all fine); the driver never reads, stores or forwards any private key.

2. **Cross-machine = ssh to host + docker exec into container + bash -lc**
   (with access=exec use the template you supply, e.g. srun / kubectl exec):

       driver --ssh--> host sshd --docker exec--> container --bash -lc--> cmd

   The driver copies no scripts into the container; it only runs the program
   under test and the bench. Note: access means "how the machine is reached",
   unrelated to mooncake's transfer engine / transport (the RDMA layer); the
   naming keeps them apart on purpose.

3. **Three config layers, all INI (stdlib configparser is enough, no PyYAML)**:
       conf/     machines + processes (how to get in, what to run)
       cases/    one case (how to run it, how to judge it)
       presets/  which cases this run picks (selection + parameter overrides)

4. **No shared filesystem assumed**: remote artifacts always come back via cat
   into the driver's local .mn_runs/<run_id>/; on NFS you can also just look.

5. **Python 3.6 compatible**: the python3 on hosts is often old, so no
   PEP 585/604 annotations, no capture_output, no walrus.

Common usage
============

    mcs-ctl check                         env health check (starts nothing)
    mcs-ctl cases list                    see which cases exist
    mcs-ctl run                           default preset=smoke
    mcs-ctl run --preset nightly          expensive cases, scheduled separately
    mcs-ctl run --cases ST001_concurrency_ladder_zcopy --duration 30
    mcs-ctl run --dry-run                 rehearse only, run nothing
"""

import argparse
import configparser
import glob
import json
import os
import re
import shlex
import socket
import subprocess
import sys
import threading
import time

if sys.version_info < (3, 6):
    sys.stderr.write("mcs-ctl needs python 3.6+, current is %s\n" % (sys.version.split()[0],))
    sys.exit(9)

# --------------------------------------------------------------------------- constants

C_OK, C_BAD, C_WARN, C_DIM = "\033[32m", "\033[31m", "\033[33m", "\033[2m"
C_END = "\033[0m"

# pkill must run on its own: if the pkill pattern and the real launch command
# share one command line, pkill -f matches the bash running it (seen: rc=-15).
PKILL_MASTER = "pkill -f '[m]ooncake_master --rpc_address' || true"
PKILL_HOLDER = ("pkill -f '[m]ooncake_holder|[h]older.py --master|"
                "mooncake_store_multinode_test\\.runtime\\.[h]older' || true")
PKILL_CLIENT = "pkill -f '[s]tore_kv_bench' || true"
PKILL_SAMPLER = "pkill -f '[m]etrics_sampler' || true"

# Minimum options only: jump hosts (ProxyJump) are picky about extras, and the
# rest comes from ~/.ssh/config.
# accept-new: after a node changes machine its new IP is not in known_hosts and
# BatchMode would fail outright; inside the cluster we accept new host keys so
# nobody has to ssh in by hand after a machine swap.
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
            "-o", "StrictHostKeyChecking=accept-new"]

# The container needs only the installed toolkit package, never a repo checkout:
# node commands are module invocations (`python3 -m mooncake_store_multinode_test...`).
try:
    from mooncake_store_multinode_test import __version__ as TOOLKIT_VERSION
except Exception:  # noqa: BLE001  (running straight from a source checkout)
    TOOLKIT_VERSION = "0.3.14"

PKG_NAME = "mooncake_store_multinode_test"


def _xdg_base(env_name, fallback):
    return os.environ.get(env_name) or os.path.join(os.path.expanduser("~"), fallback)


def config_dir():
    """Writable directory for nodes.conf; MCS_CONF_DIR overrides."""
    explicit = os.environ.get("MCS_CONF_DIR")
    if explicit:
        return explicit
    return os.path.join(_xdg_base("XDG_CONFIG_HOME", ".config"),
                        "mooncake", "multinode_test")


def out_dir():
    """Default result directory; MCS_OUT overrides."""
    explicit = os.environ.get("MCS_OUT")
    if explicit:
        return explicit
    return os.path.join(_xdg_base("XDG_DATA_HOME", os.path.join(".local", "share")),
                        "mooncake", "multinode_test", "runs")


def package_data_dir():
    """Directory holding cases/, presets/ and conf/nodes.conf.template.

    Same relative layout whether the package is installed in a container
    (site-packages) or copied to the runner host (<share>/<pkg>).
    """
    here = os.path.abspath(__file__)
    return os.path.join(os.path.dirname(os.path.dirname(here)), "data")


def c(text, color):
    return "%s%s%s" % (color, text, C_END) if sys.stdout.isatty() else text


def die(msg, rc=2):
    print(c("[mcs-ctl] FATAL: " + str(msg), C_BAD), file=sys.stderr)
    sys.exit(rc)


def human(n):
    for unit in ("B", "KiB", "MiB", "GiB", "TiB"):
        if n < 1024:
            return "%.0f%s" % (n, unit)
        n /= 1024.0
    return "%.1fPiB" % n


def parse_size(text):
    units = {"B": 1, "K": 1000, "KB": 1000, "KI": 1024, "KIB": 1024,
             "M": 1000 ** 2, "MB": 1000 ** 2, "MI": 1024 ** 2, "MIB": 1024 ** 2,
             "G": 1000 ** 3, "GB": 1000 ** 3, "GI": 1024 ** 3, "GIB": 1024 ** 3}
    raw = str(text).strip()
    if raw in ("", "-"):
        return 0
    upper = raw.upper()
    for suffix in sorted(units.keys(), key=lambda x: -len(x)):
        if upper.endswith(suffix):
            num = raw[: -len(suffix)].strip()
            if num:
                return int(float(num) * units[suffix])
    return int(raw, 0)


# --------------------------------------------------------------------------- INI

def read_ini(path):
    if not os.path.exists(path):
        die("config file not found: " + path)
    cp = configparser.ConfigParser(
        inline_comment_prefixes=("#",), interpolation=None, strict=False)
    cp.optionxform = str  # keep case (ids / paths are case-sensitive)
    # utf-8-sig: files edited on Windows often carry a BOM, which makes
    # configparser read the first line as a key with no section and fail (with a
    # message that rarely points at the BOM).
    with open(path, "r", encoding="utf-8-sig") as f:
        cp.read_file(f)
    return cp


def as_int(v, default=0):
    try:
        return int(str(v).strip())
    except (TypeError, ValueError):
        return default


def parse_secs(text, default=0.0):
    """Parse 30 / 30s / 2m / 1h / 500ms into seconds."""
    raw = str(text or "").strip().lower()
    if not raw:
        return default
    for suffix, scale in (("ms", 0.001), ("s", 1.0), ("m", 60.0), ("h", 3600.0)):
        if raw.endswith(suffix):
            try:
                return float(raw[: -len(suffix)].strip()) * scale
            except ValueError:
                break
    try:
        return float(raw)
    except ValueError:
        die("cannot parse time format: %r (supported: 30 / 30s / 2m / 1h)" % text)


def _posix_rel(path, base):
    return os.path.relpath(os.path.abspath(path), os.path.abspath(base)).replace("\\", "/")


def _join(base, rel):
    base = base.rstrip("/")
    if rel in ("", "."):
        return base
    return base + "/" + rel.lstrip("/")


_SAFE_CONF_VALUE = re.compile(r"^[A-Za-z0-9_.@/:-]+$")


def _render_nodes_conf(nodes, container, repo, access, python):
    """Render conf/nodes.conf: one machine inventory, no process layout."""
    out = [
        "# Mooncake Store multi-node test -- node inventory",
        "# Generated by `mcs-ctl conf ensure`; process layouts live in cases/*.case.",
        "",
        "[env]",
        "access    = %s" % access,
        "python    = %s" % python,
        "container = %s" % container,
        "repo      = %s" % repo,
        "",
    ]
    for i, addr in enumerate(nodes, 1):
        out.append("[node%d %s]" % (i, addr))
        out.append("container = -")
        out.append("repo      = -")
        out.append("")
    return "\n".join(out).rstrip() + "\n"


def cmd_conf_ensure(args, stability_dir):
    """Write the single node inventory (conf/nodes.conf) from --nodes.

    There are no tiers and no process layouts here: every case carries its own
    [proc] sections and names the node aliases it needs.
    """
    nodes = [x.strip() for x in (args.nodes or "").split(",") if x.strip()]
    if not nodes:
        die("conf ensure needs --nodes, e.g. "
            "--nodes 10.0.0.1,10.0.0.2,10.0.0.3")
    seen = set()
    uniq = []
    for name in nodes:
        if not _SAFE_CONF_VALUE.match(name):
            die("invalid node %r (allowed: letters, digits, . _ @ / : -)" % name)
        if name not in seen:
            seen.add(name)
            uniq.append(name)
    if not (args.container or "").strip() or not _SAFE_CONF_VALUE.match(args.container):
        die("--container is required and must be a plain container name")
    if not (args.repo or "").strip() or not _SAFE_CONF_VALUE.match(args.repo):
        die("--repo is required and must be an absolute in-container path")

    conf_dir = config_dir()
    os.makedirs(conf_dir, exist_ok=True)
    path = os.path.join(conf_dir, "nodes.conf")
    text = _render_nodes_conf(uniq, args.container, args.repo,
                              args.access, args.python)

    print("conf ensure: %d machine(s), container=%s, repo=%s"
          % (len(uniq), args.container, args.repo))
    old = ""
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            old = f.read()

    same = False
    if old:
        try:
            ns = NodeSet(path)
            same = ([n.addr for n in ns.nodes.values()] == uniq
                    and ns.env.get("access") == args.access
                    and ns.env.get("python") == args.python
                    and all(n.container == args.container for n in ns.nodes.values())
                    and all(n.workdir.rstrip("/") == args.repo.rstrip("/")
                            for n in ns.nodes.values()))
        except SystemExit:
            same = False
    if same:
        print("  ok      nodes.conf (matches the requested node inventory)")
    elif args.dry_run:
        print("  would   write nodes.conf")
    else:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8", newline="\n") as f:
            f.write(text)
        os.replace(tmp, path)
        print("  wrote   nodes.conf")

    for name in ("s1", "s2", "s3", "meta3"):
        legacy = os.path.join(conf_dir, "nodes.%s.conf" % name)
        if os.path.exists(legacy):
            print("  note    legacy tier conf %s is ignored; remove it "
                  "(processes now live in cases)" % os.path.basename(legacy))
    print("nodes  : %s" % ", ".join(
        "node%d=%s" % (i, n) for i, n in enumerate(uniq, 1)))
    return 0


def _find_repo_root(start):
    """Walk up from a directory to the repo root (the level with
    mooncake-store/benchmarks)."""
    d = os.path.abspath(start)
    while True:
        if os.path.isdir(os.path.join(d, "mooncake-store", "benchmarks")):
            return d
        parent = os.path.dirname(d)
        if parent == d:
            break
        d = parent
    return os.path.abspath(os.path.join(start, "..", "..", "..", ".."))


# --------------------------------------------------------------------------- topology

def _is_ip(text):
    """Whether the node name is a dotted-decimal IPv4; then addr can be left out."""
    parts = str(text).split(".")
    if len(parts) != 4:
        return False
    for p in parts:
        if not p.isdigit() or not (0 <= int(p) <= 255):
            return False
    return True


class Node(object):
    """One machine: how to reach it and where the repo/container live.

    The node name is an alias (node1, node2, ...); the address after it in the
    section header is the real host. Cases reference the alias, while ssh/docker
    always use the address.
    """

    def __init__(self, name, raw, env=None):
        env = env or {}
        self.name = name
        addr = (raw.get("addr") or "").strip()
        if not addr and _is_ip(name):
            addr = name
        if not addr:
            die("[%s] has no address; use [node1 10.0.0.1]" % name)
        self.addr = addr
        self.ssh_host = (raw.get("ssh") or self.addr).strip()
        raw_ctr = (raw.get("container") or "").strip()
        env_ctr = (env.get("container") or "").strip()
        ctr = env_ctr if raw_ctr in ("", "-") else raw_ctr
        self.container = "" if ctr in ("-", "") else ctr
        raw_repo = (raw.get("repo") or raw.get("workdir") or "").strip()
        env_repo = (env.get("repo") or env.get("workdir") or "").strip()
        wd = env_repo if raw_repo in ("", "-") else raw_repo
        wd = (wd or "/").strip()
        if wd != "/":
            wd = wd.rstrip("/")
        self.workdir = wd or "/"

    def __repr__(self):
        return "<node %s %s ctr=%s>" % (self.name, self.addr, self.container or "-")


class NodeSet(object):
    """Machine inventory from conf/nodes.conf.

    It deliberately has no process layout: each case declares its own [proc]
    sections. This object only answers "which machines are available" and owns
    the path derivation used by every remote command.
    """

    def __init__(self, conf_path):
        cp = read_ini(conf_path)
        self.path = conf_path
        self.env = dict(cp["env"]) if cp.has_section("env") else {}
        self.name = os.path.basename(conf_path)
        if self.name.endswith(".conf"):
            self.name = self.name[:-5]

        # Installed toolkit: node-side commands are module invocations, so no
        # repo path is derived from the conf location.
        self.suite_local = os.path.dirname(os.path.dirname(os.path.abspath(conf_path)))
        self.repo_local = ""
        self.rel_suite = ""
        self.rel_bench = ""

        raw_nodes = {}
        for sec in cp.sections():
            low = sec.lower()
            if low.startswith("node "):
                die("%s uses the old [node <address>] format; use "
                    "[node1 10.0.0.1] (run `conf ensure` to regenerate)"
                    % conf_path)
            parts = sec.split()
            if low.startswith("node") and len(parts) == 2:
                alias, addr = parts
                if not re.match(r"^node\d+$", alias):
                    die("%s: node alias %r must look like node1/node2/..."
                        % (conf_path, alias))
                raw = dict(cp[sec])
                raw.setdefault("addr", addr)
                if alias in raw_nodes:
                    die("%s: duplicate node alias %s" % (conf_path, alias))
                raw_nodes[alias] = raw
        if not raw_nodes:
            die("%s has no [nodeN <address>] section" % conf_path)

        idxs = sorted(int(re.match(r"^node(\d+)$", n).group(1)) for n in raw_nodes)
        if idxs != list(range(1, len(idxs) + 1)):
            die("%s: node aliases must be contiguous node1..nodeN, got %s"
                % (conf_path, ", ".join(sorted(raw_nodes))))
        self.nodes = {}
        for alias in sorted(raw_nodes, key=lambda n: int(n[4:])):
            self.nodes[alias] = Node(alias, raw_nodes[alias], self.env)
        self._validate_layout()

    @property
    def machines(self):
        return sorted(set(n.addr for n in self.nodes.values()))

    @staticmethod
    def _find_repo_root(start):
        return _find_repo_root(start)

    def _validate_layout(self):
        data = package_data_dir()
        for need in ("cases", "presets"):
            if not os.path.exists(os.path.join(data, need)):
                die("toolkit data missing: %s/%s (reinstall mooncake-store-multinode-test)"
                    % (data, need))

    def repo(self, node):
        return node.workdir

    def stability(self, node):
        return PKG_NAME + ".runtime"

    def bench(self, node):
        return PKG_NAME + ".bench.store_kv_bench"


class Proc(object):
    """A process to run: role + which machine it lives on + listen address."""

    def __init__(self, name, role, raw, node):
        self.name = name
        self.role = role
        self.node = node
        raw_listen = (raw.get("listen") or "").strip()
        if not raw_listen or ":" not in raw_listen:
            die("[proc %s] missing listen (node:port)" % name)
        host, port = raw_listen.rsplit(":", 1)
        host = host.strip()
        try:
            port_i = int(port)
        except ValueError:
            die("[proc %s] listen port is not a number: %r" % (name, port))
        if not 1 <= port_i <= 65535:
            die("[proc %s] listen port out of range: %d" % (name, port_i))
        if host not in (node.name, node.addr):
            die("[proc %s] listen host %r must be node alias %s or address %s"
                % (name, host, node.name, node.addr))
        self.listen = "%s:%d" % (node.addr, port_i)
        self.raw_listen = raw_listen
        self.segment = (raw.get("segment") or "-").strip()
        self.devices = (raw.get("devices") or "-").strip()
        self.extra = (raw.get("extra") or "").strip()

    @property
    def ip(self):
        return self.node.addr

    @property
    def port(self):
        return as_int(self.listen.rsplit(":", 1)[-1])

    def __repr__(self):
        return "<%s %s %s>" % (self.role, self.name, self.listen)


class Cluster(object):
    """Nodes from conf/nodes.conf + the [proc] sections of one case."""

    def __init__(self, nodeset, raw_procs, case_id=""):
        self.nodeset = nodeset
        self.path = nodeset.path
        self.env = nodeset.env
        self.nodes = nodeset.nodes
        self.suite_local = nodeset.suite_local
        self.repo_local = nodeset.repo_local
        self.rel_suite = nodeset.rel_suite
        self.rel_bench = nodeset.rel_bench
        self.name = nodeset.name
        self.case_id = case_id

        self.procs = []
        for pname, raw in raw_procs:
            role = (raw.get("role") or pname.split("-")[0]).strip().lower()
            node_name = (raw.get("node") or "").strip()
            if node_name not in self.nodes:
                die("%s [proc %s] references unknown node '%s'; "
                    "declare it in [case] nodes and conf/nodes.conf"
                    % (case_id or "case", pname, node_name))
            self.procs.append(Proc(pname, role, raw, self.nodes[node_name]))

        if not self.procs:
            die("%s has no [proc ...] sections" % (case_id or "case"))
        if sum(1 for p in self.procs if p.role == "master") != 1:
            die("%s must have exactly one proc with role=master" % (case_id or "case"))
        if not any(p.role.startswith("holder") for p in self.procs):
            die("%s needs at least one holder proc (clients add no storage)"
                % (case_id or "case"))
        if not any(p.role.startswith("client") for p in self.procs):
            die("%s needs at least one client proc" % (case_id or "case"))
        seen = set()
        for p in self.procs:
            if p.listen in seen:
                die("%s duplicate listen address: %s (%s)"
                    % (case_id or "case", p.listen, p.name))
            seen.add(p.listen)

    @property
    def master(self):
        return [p for p in self.procs if p.role == "master"][0]

    @property
    def holders(self):
        return [p for p in self.procs if p.role.startswith("holder")]

    @property
    def machines(self):
        return self.nodeset.machines

    @property
    def clients(self):
        return [p for p in self.procs if p.role.startswith("client")]

    def repo(self, node):
        return self.nodeset.repo(node)

    def stability(self, node):
        return self.nodeset.stability(node)

    def bench(self, node):
        return self.nodeset.bench(node)


class Ctx(object):
    """Deliver one command into a container on a given machine."""

    def __init__(self, args, cluster):
        self.args = args
        self.cluster = cluster
        env = cluster.env
        self.access = (env.get("access") or "ssh").strip().lower()
        self.ssh_user = (env.get("ssh_user") or "").strip()
        self.exec_cmd = (env.get("exec_cmd") or "").strip()
        if self.access not in ("ssh", "exec"):
            die("[env] access must be ssh or exec, got %s" % self.access)
        if self.access == "exec" and not self.exec_cmd:
            die("[env] access=exec requires an exec_cmd template")
        self.python = (env.get("python") or "python3").strip()
        self.local_names = set([socket.gethostname().split(".")[0]])
        for ip in self._local_ips():
            self.local_names.add(ip)

    @staticmethod
    def _local_ips():
        ips = set()
        try:
            for info in socket.getaddrinfo(socket.gethostname(), None):
                ips.add(info[4][0])
        except OSError:
            pass
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("10.255.255.255", 1))
            ips.add(s.getsockname()[0])
            s.close()
        except OSError:
            pass
        return ips

    def is_local(self, node):
        return node.name in self.local_names or node.ssh_host in self.local_names

    def wrap(self, node, cmd):
        """Wrap a command so it runs in the target container's workdir."""
        if not node.container:
            return cmd
        return "docker exec -w %s %s bash -lc %s" % (
            shlex.quote(node.workdir), shlex.quote(node.container), shlex.quote(cmd))

    def argv(self, node, cmd):
        if self.is_local(node):
            if not node.container:
                return ["bash", "-lc", cmd]
            return ["docker", "exec", "-w", node.workdir, node.container, "bash", "-lc", cmd]
        if self.access == "exec":
            line = self.exec_cmd.format(
                addr=node.addr, ssh=node.ssh_host, node=node.name,
                container=node.container or "-", workdir=node.workdir,
                repo=node.workdir,
                cmd=cmd, qcmd=shlex.quote(cmd), python=self.python)
            return shlex.split(line)
        target = "%s@%s" % (self.ssh_user, node.ssh_host) if self.ssh_user else node.ssh_host
        return ["ssh"] + SSH_OPTS + [target, self.wrap(node, cmd)]

    # ---- synchronous execution
    def _exec(self, node, cmd, timeout):
        try:
            p = subprocess.Popen(self.argv(node, cmd), stdout=subprocess.PIPE,
                                 stderr=subprocess.PIPE, universal_newlines=True,
                                 encoding="utf-8", errors="replace")
            try:
                out, err = p.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                p.kill()
                p.communicate()
                return 124, "timeout after %ss: %s" % (timeout, cmd)
            return p.returncode, (out or "") + (err or "")
        except FileNotFoundError as e:
            return 127, "%s (check ssh/docker on the driver machine)" % e

    # Retry only when the connection never came up or the handshake broke; a
    # failing command (an import error, say) is not retried, else retries drown
    # the real error. Jump hosts (ProxyJump) are a common source of flakiness.
    TRANSIENT = (
        "banner exchange", "Connection closed", "Connection reset",
        "Connection timed out", "Broken pipe", "kex_exchange_identification",
        "ssh_exchange_identification", "pam_slurm_adopt",
    )

    @classmethod
    def _transient(cls, out):
        for t in cls.TRANSIENT:
            if t in out:
                return True
        return False

    def run(self, node, cmd, timeout=120, retries=3):
        rc, out = self._exec(node, cmd, timeout)
        for i in range(1, retries):
            if rc == 0 or not self._transient(out):
                return rc, out
            time.sleep(2.0 * i)
            rc, out = self._exec(node, cmd, timeout)
        return rc, out

    def ensure_link(self, node, attempts=4):
        """Run `true` to confirm the channel; absorb jump-host flakiness here."""
        rc, out = 1, ""
        for i in range(attempts):
            rc, out = self._exec(node, "true", timeout=60)
            if rc == 0:
                return True, ""
            time.sleep(min(10.0, 3.0 * (i + 1)))
        return False, out

    # ---- asynchronous execution (start several clients at once)
    def spawn(self, node, cmd):
        return subprocess.Popen(self.argv(node, cmd), stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, universal_newlines=True,
                                encoding="utf-8", errors="replace")

    # ---- fetch files (no shared filesystem required)
    def read(self, node, path):
        rc, out = self.run(node, "cat " + shlex.quote(path), timeout=120)
        return out if rc == 0 else None

    # ---- port probe: issued from the node itself, avoiding NAT / firewall differences
    def port_open(self, probe, ip, port, timeout=2):
        cmd = "timeout %g bash -c '</dev/tcp/%s/%s' 2>/dev/null" % (timeout, ip, port)
        rc, _ = self.run(probe, cmd, timeout=timeout + 20)
        return rc == 0

    def wait_port(self, probe, ip, port, total=60):
        end = time.time() + total
        while time.time() < end:
            if self.port_open(probe, ip, port):
                return True
            time.sleep(0.5)
        return False


# --------------------------------------------------------------------------- cases

# Every check type evaluate() understands. Validate against it at load time: a
# missing type silently drops the whole check (the case still runs and may even
# PASS), and a typo only shows up as unknown after the run -- both too late.
KNOWN_CHECKS = (
    "zero_error",
    "max_p99",
    "key_count_plateau",
    "key_count_ceiling",
    "eviction_rounds",
    "rss_limit",
    "error_budget",
    "capacity_drop",
    "throughput_scaling",
    "latency_per_lane",
)

# Allowed keys per check type: a typo such as `limit` instead of `limit_ms` used to
# fall back to the default threshold and quietly weaken the check.
CHECK_KEYS = {
    "zero_error": set(),
    "max_p99": {"limit_ms"},
    "key_count_plateau": {"window", "stability", "expect", "tolerance"},
    "key_count_ceiling": {"expect", "expect_per_gib", "expect_per_segment", "tolerance"},
    "eviction_rounds": {"min_rounds", "min_drop", "gap_sec"},
    "rss_limit": {"max_mb", "max_growth", "max_kb_per_key"},
    "error_budget": {"allow", "forbid", "max_failed_ratio"},
    "capacity_drop": {"target", "within", "tolerance"},
    "throughput_scaling": {"min_speedup", "max_regression"},
    "latency_per_lane": {"max_growth"},
}

# The suite has three top-level case categories. The category is a directory,
# and the id carries a short two-letter code so it stays unique when quoted
# outside the directory (reports, presets).
CASE_DIRS = {"function": "FT", "stress": "ST", "reliability": "RT"}
CASE_ID_RE = re.compile(r"^(FT|ST|RT)\d{3}_[a-z0-9_]+$")
CASE_ORDER = {"FT": 0, "ST": 1, "RT": 2}

# Functional-domain tags: the Store capability a case exercises. Orthogonal to
# the directory (category) and the gate (when it runs); one case may carry
# several. Valid values are the nine domains of the coverage plan.
KNOWN_TAGS = (
    "data-io", "data-protection", "metadata", "capacity-eviction",
    "tiered-storage", "liveness-fault", "ha", "elasticity", "multi-tenancy",
)


def case_sort_key(cid):
    """function -> stress -> reliability, then by number inside a category."""
    prefix = cid[:2]
    num = as_int(cid[2:5], 999)
    return (CASE_ORDER.get(prefix, 99), num, cid)

KNOWN_SCENARIOS = (
    "verify_write", "fill", "write_perf", "read_perf", "mixed_rw",
    "metadata_smoke", "mixed_metadata", "remove_perf", "replay", "shared_verify",
    "metadata_chain",
)


def load_cases(stability_dir):
    out = {}
    # Cases live in cases/{function,stress,reliability}/FTNNN_name.case.
    paths = sorted(glob.glob(os.path.join(stability_dir, "cases", "**", "*.case"), recursive=True) +
                   glob.glob(os.path.join(stability_dir, "cases", "**", "*.ini"), recursive=True))
    for path in paths:
        cp = read_ini(path)
        if not cp.has_section("case"):
            die("%s is missing the [case] section" % path)
        head = dict(cp["case"])
        cid = (head.get("id") or os.path.splitext(os.path.basename(path))[0]).strip()

        rounds = []
        for sec in cp.sections():
            low = sec.lower()
            if low.startswith("matrix"):
                die("%s [%s]: [matrix.*] was renamed to [round-*] "
                    "(one section = one round, and the cluster is restarted "
                    "before every round)" % (path, sec))
            if not low.startswith("round"):
                continue
            r = dict(cp[sec])
            slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", sec.strip().lower()).strip("-")
            rounds.append({
                "section": sec,
                "name": (r.get("name") or sec).strip(),
                "slug": slug or "round",
                "numjobs": as_int(r.get("numjobs"), 1),
                "iodepth": as_int(r.get("iodepth"), 1),
            })
        seen_names, seen_slugs = {}, {}
        for rd in rounds:
            if rd["name"] in seen_names:
                die("%s: two rounds share the name %r ([%s] and [%s]); "
                    "round names are used in reports and must be unique"
                    % (path, rd["name"], seen_names[rd["name"]], rd["section"]))
            seen_names[rd["name"]] = rd["section"]
            if rd["slug"] in seen_slugs:
                die("%s: rounds [%s] and [%s] map to the same result directory %r"
                    % (path, seen_slugs[rd["slug"]], rd["section"], rd["slug"]))
            seen_slugs[rd["slug"]] = rd["section"]
            if rd["numjobs"] < 1 or rd["iodepth"] < 1:
                die("%s [%s] needs numjobs >= 1 and iodepth >= 1"
                    % (path, rd["section"]))

        params = dict(cp["params"]) if cp.has_section("params") else {}

        checks = []
        for sec in cp.sections():
            if sec.lower().startswith("check"):
                chk = dict(cp[sec])
                t = (chk.get("type") or "").strip()
                if not t:
                    die("%s [%s] missing type. Valid: %s"
                        % (path, sec, ", ".join(KNOWN_CHECKS)))
                if t not in KNOWN_CHECKS:
                    die("%s [%s] unknown type=%r. Valid: %s"
                        % (path, sec, t, ", ".join(KNOWN_CHECKS)))
                unknown = set(chk) - CHECK_KEYS.get(t, set()) - {"type"}
                if unknown:
                    die("%s [%s] unknown key(s) for check %s: %s (allowed: %s)"
                        % (path, sec, t, ", ".join(sorted(unknown)),
                           ", ".join(sorted(CHECK_KEYS.get(t, set()))) or "-"))
                checks.append(chk)

        # Fault injection: the driver signals a given client at a given moment
        # (P0 only does kill / stop). The moment is relative to when this round's
        # clients all started, not to the whole run.
        faults = []
        for sec in cp.sections():
            if not sec.lower().startswith("fault"):
                continue
            f = dict(cp[sec])
            action = (f.get("action") or "").strip().lower()
            if action not in ("kill", "stop"):
                die("%s [%s] action must be kill / stop, got %r" % (path, sec, action))
            target = (f.get("target") or "").strip()
            if not target:
                die("%s [%s] missing target (client process name to inject into)" % (path, sec))
            signal = (f.get("signal") or "KILL").strip().upper()
            if action == "kill" and signal not in ("KILL", "TERM", "INT", "HUP"):
                die("%s [%s] signal supports only KILL / TERM / INT / HUP" % (path, sec))
            at = parse_secs(f.get("at"), -1)
            if at < 0:
                die("%s [%s] missing at (seconds into the round, e.g. 30 / 30s)" % (path, sec))
            faults.append({
                "section": sec, "at": at, "action": action, "target": target,
                "signal": signal, "duration": parse_secs(f.get("duration"), 0),
            })
        faults.sort(key=lambda x: x["at"])

        # Metric sampling: starts only when [metrics] is present; absent = no cost.
        metrics_cfg = None
        if cp.has_section("metrics"):
            m = dict(cp["metrics"])
            try:
                interval = float(m.get("interval") or 1.0)
            except ValueError:
                die("%s [metrics] interval is not a number: %r" % (path, m.get("interval")))
            metrics_cfg = {"interval": max(0.1, interval),
                           "max_seconds": as_int(m.get("max_seconds"), 21600)}

        # After grouping by directory, the same id easily appears in two of them.
        # A dict overwrite would silently drop a case (with no hint at all), so
        # fail while loading.
        if cid in out:
            die("duplicate case id: %s\n  existing: %s\n  now: %s\n  "
                "pick another id; ids must be globally unique."
                % (cid, out[cid]["path"], path))

        engine = (head.get("engine") or "store_kv_bench").strip()
        scenario = (head.get("scenario") or "mixed_rw").strip()
        keyspace = (head.get("keyspace") or "client").strip()
        if engine == "bench":
            die("%s: engine = bench was renamed to store_kv_bench "
                "(the load engine is benchmarks/store_kv_bench.py)" % path)
        if engine != "store_kv_bench":
            die("%s: engine=%r is not supported (only store_kv_bench)"
                % (path, engine))
        if scenario not in KNOWN_SCENARIOS:
            die("%s: unknown scenario=%r. Valid: %s"
                % (path, scenario, ", ".join(KNOWN_SCENARIOS)))
        if keyspace not in ("client", "shared"):
            die("%s: keyspace must be client or shared, got %r" % (path, keyspace))
        if (scenario == "shared_verify") != (keyspace == "shared"):
            die("%s: scenario shared_verify and keyspace = shared must be used "
                "together (scenario=%s, keyspace=%s)"
                % (path, scenario, keyspace))
        area = os.path.basename(os.path.dirname(path))
        if area not in CASE_DIRS:
            die("%s: cases must live in one of cases/%s/"
                % (path, " / cases/".join(sorted(CASE_DIRS))))
        expected = os.path.splitext(os.path.basename(path))[0]
        if cid != expected:
            die("%s: [case] id %r must equal the file name %r"
                % (path, cid, expected))
        if not CASE_ID_RE.match(cid):
            die("%s: id %r must look like FT001_put_get_verify_zcopy "
                "(FT|ST|RT + three digits + _ + lower_snake_case name)"
                % (path, cid))
        if not cid.startswith(CASE_DIRS[area]):
            die("%s: id %r must start with %s (directory %s/)"
                % (path, cid, CASE_DIRS[area], area))

        declared = [x.strip() for x in (head.get("nodes") or "").split(",")
                    if x.strip()]
        if not declared:
            die("%s: missing `nodes = node1,node2,...` in [case]" % path)
        if len(set(declared)) != len(declared):
            die("%s: duplicate node alias in nodes = %s"
                % (path, ", ".join(declared)))
        for n in declared:
            if not re.match(r"^node\d+$", n):
                die("%s: node %r must look like node1/node2/..." % (path, n))
        if (head.get("conf") or "").strip():
            die("%s: `conf = ...` was removed. Put [proc ...] sections in the "
                "case and declare `nodes = ...` instead." % path)
        procs = []
        for sec in cp.sections():
            if not sec.lower().startswith("proc "):
                continue
            pname = sec.split(None, 1)[1].strip()
            raw = dict(cp[sec])
            pnode = (raw.get("node") or "").strip()
            if pnode not in declared:
                die("%s [%s] node=%r is not in nodes=%s"
                    % (path, sec, pnode, ", ".join(declared)))
            procs.append((pname, raw))
        if not procs:
            die("%s: no [proc ...] sections; every case defines its own layout"
                % path)

        tags = [t.strip() for t in (head.get("tags") or "").split(",") if t.strip()]
        unknown = [t for t in tags if t not in KNOWN_TAGS]
        if unknown:
            die("%s: unknown tag(s) %s; valid tags: %s"
                % (path, ", ".join(unknown), ", ".join(KNOWN_TAGS)))

        out[cid] = {
            "id": cid,
            "title": head.get("title", ""),
            "description": head.get("description", "").strip(),
            "tags": tags,
            "gates": [g.strip() for g in (head.get("gates") or "").split(",") if g.strip()],
            "nodes": declared,
            "procs": procs,
            "engine": engine,
            "scenario": scenario,
            "keyspace": keyspace,
            "rounds": rounds,
            "params": params,
            "checks": checks,
            "faults": faults,
            "metrics": metrics_cfg,
            "path": path,
        }
    return out


def load_preset(stability_dir, name):
    for ext in (".preset", ".ini"):
        path = os.path.join(stability_dir, "presets", name + ext)
        if os.path.exists(path):
            cp = read_ini(path)
            head = dict(cp["preset"]) if cp.has_section("preset") else {}
            overrides = {}
            for sec in cp.sections():
                if sec.startswith("override "):
                    overrides[sec.split(None, 1)[1].strip()] = dict(cp[sec])
            explicit = [x.strip() for x in (head.get("cases") or "").split(",") if x.strip()]
            gates = [g.strip() for g in (head.get("gates") or "").split(",") if g.strip()]
            if explicit and gates:
                die("preset %s sets both cases and gates; pick one:\n"
                    "  cases = fixed list (use when a release must be reproducible)\n"
                    "  gates = dynamic by tag (e.g. release; grows with new cases)" % path)
            return {
                "name": head.get("name", name),
                "description": head.get("description", ""),
                "cases": explicit,
                "gates": gates,
                "duration": as_int(head.get("duration"), 0),
                "overrides": overrides,
            }
    return None


def select_cases(all_cases, args, preset):
    """Return (picked, skipped).

    Node requirements are checked later, against the single conf/nodes.conf. A
    case that needs a node the current inventory does not have is reported as a
    SKIP by the caller, not dropped here.
    """
    # Selection order: explicit --cases > filters (--gate/--tag) > preset > all.
    explicit = bool(args.cases)
    gates = set([t.strip() for t in (args.gate or "").split(",") if t.strip()])
    tags = set([t.strip() for t in (getattr(args, "tag", "") or "").split(",") if t.strip()])
    if not gates and not tags and not explicit and preset:
        gates = set(preset["gates"])

    if explicit:
        wanted = [x.strip() for x in args.cases.split(",") if x.strip()]
    elif gates or tags:
        wanted = sorted(all_cases, key=case_sort_key)
    elif preset and preset["cases"]:
        wanted = list(preset["cases"])
    else:
        wanted = sorted(all_cases, key=case_sort_key)

    picked, skipped = [], []
    for cid in wanted:
        case = all_cases.get(cid)
        if case is None:
            die("case %s does not exist; try `mcs-ctl cases list`" % cid)
        if not explicit:
            if gates and not (gates & set(case["gates"])):
                continue
            if tags and not (tags & set(case["tags"])):
                continue
        picked.append(case)
    return picked, skipped


# --------------------------------------------------------------------------- check

def _layout_text(cl):
    total = sum(parse_size(p.segment) for p in cl.holders)
    return ("1 master(%s) / %d holder(s) (%s) / %d client(s)"
            % (cl.master.listen, len(cl.holders), human(total), len(cl.clients)))


def cmd_check(stability_dir, args):
    """Check the node inventory, then every case's process layout."""
    nodeset = load_nodeset(stability_dir, getattr(args, "nodes_file", ""))
    ctx = Ctx(args, nodeset)
    nodes = list(nodeset.nodes.values())
    print("checking %d machine(s) (access=%s)\n" % (len(nodes), ctx.access))
    ok = True
    versions = {}
    toolkits = {}

    for node in nodes:
        tag = ("%-12s" % node.name) if node.addr == node.name \
            else ("%-12s%-16s" % (node.name, node.addr))
        up, err = ctx.ensure_link(node)
        if not up:
            ok = False
            print("  %s %s channel down (ssh / jump host / container / work dir)"
                  % (c("FAIL", C_BAD), tag))
            for line in err.strip().splitlines()[-2:]:
                print("        %s" % c(line.strip(), C_DIM))
            print("        remediation: try `ssh %s \"docker exec -w %s %s "
                  "bash -lc true\"` by hand"
                  % (node.ssh_host, node.workdir, node.container or "-"))
            continue

        cmd = (
            "%s -c 'import mooncake;print(\"VER=\"+mooncake.__version__)' 2>&1; "
            "%s -c 'import mooncake_store_multinode_test as m;"
            "print(\"TOOLKIT=\"+m.__version__)' 2>&1; "
            "command -v mooncake_master >/dev/null || echo MISS=mooncake_master; "
            "%s -c 'import mooncake_store_multinode_test.runtime.holder, "
            "mooncake_store_multinode_test.bench.store_kv_bench' 2>/dev/null "
            "|| echo MISS=toolkit-modules"
        ) % (ctx.python, ctx.python, ctx.python)
        rc, out = ctx.run(node, cmd, timeout=90)
        ver = ""
        toolkit = ""
        missing = []
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("VER="):
                ver = line[4:]
            elif line.startswith("TOOLKIT="):
                toolkit = line[8:]
            elif line.startswith("MISS="):
                missing.append(line[5:])
        if not ver:
            ok = False
            print("  %s %s import mooncake failed" % (c("FAIL", C_BAD), tag))
            for line in out.strip().splitlines()[-3:]:
                print("        " + line)
            continue
        if not toolkit:
            missing.append("mooncake_store_multinode_test")
        if missing:
            ok = False
        versions[node.name] = ver
        toolkits[node.name] = toolkit
        flag = c("OK", C_OK) if not missing else c("FAIL", C_BAD)
        print("  %s   %s mooncake %s toolkit %s%s"
              % (flag, tag, ver, toolkit or "-",
                 ("  missing: " + ", ".join(missing)) if missing else ""))
        if missing:
            print("        remediation: install the mooncake-store-multinode-test wheel "
                  "(version %s) into this container's python3" % TOOLKIT_VERSION)

    if len(set(versions.values())) > 1:
        ok = False
        print("\n  %s mooncake version mismatch across nodes: %s"
              % (c("FAIL", C_BAD), versions))
    elif versions:
        print("\n  mooncake versions consistent: %s" % list(versions.values())[0])

    bad_tk = dict((n, v) for n, v in toolkits.items() if v != TOOLKIT_VERSION)
    if bad_tk:
        ok = False
        print("  %s toolkit version mismatch: expected %s, nodes: %s "
              "(re-install the wheel in those containers)"
              % (c("FAIL", C_BAD), TOOLKIT_VERSION, bad_tk))
    elif toolkits:
        print("  toolkit versions consistent: %s" % TOOLKIT_VERSION)

    print("\n  case layouts:")
    cases = load_cases(stability_dir)
    for cid in sorted(cases, key=case_sort_key):
        case = cases[cid]
        missing_nodes = [n for n in case["nodes"] if n not in nodeset.nodes]
        if missing_nodes:
            print("  %s   %-32s needs %s; nodes.conf has %s"
                  % (c("SKIP", C_DIM), cid, ", ".join(missing_nodes),
                     ", ".join(sorted(nodeset.nodes)) or "none"))
            continue
        try:
            cl = Cluster(nodeset, case["procs"], cid)
        except SystemExit:
            ok = False
            continue
        print("  %s   %-32s %s" % (c("OK", C_OK), cid, _layout_text(cl)))
    return 0 if ok else 5


# --------------------------------------------------------------------------- listing

def cmd_conf_list(stability_dir, nodes_file=""):
    """Show the single node inventory (conf/nodes.conf or --nodes-file)."""
    path = nodes_file or os.path.join(config_dir(), "nodes.conf")
    if not os.path.isabs(path):
        for cand in (os.path.abspath(path),
                     os.path.join(config_dir(), path),
                     os.path.join(stability_dir, path)):
            if os.path.isfile(cand):
                path = cand
                break
    if not os.path.isfile(path):
        print("(no conf; run `mcs-ctl conf ensure --nodes ... --container ...`)")
        return 0
    ns = NodeSet(os.path.abspath(path))
    print("%-8s%-18s%-24s%s" % ("NODE", "ADDRESS", "CONTAINER", "REPO"))
    for name, node in ns.nodes.items():
        print("%-8s%-18s%-24s%s"
              % (name, node.addr, node.container or "-", node.workdir))
    print("\nfile: %s" % path)
    return 0


def _case_layout_text(case):
    counts = {"master": 0, "holder": 0, "client": 0}
    seg = 0
    for pname, raw in case["procs"]:
        role = (raw.get("role") or pname.split("-")[0]).strip().lower()
        if role == "master":
            counts["master"] += 1
        elif role.startswith("holder"):
            counts["holder"] += 1
            seg += parse_size(raw.get("segment"))
        elif role.startswith("client"):
            counts["client"] += 1
    txt = "%dM/%dH/%dC" % (counts["master"], counts["holder"], counts["client"])
    if seg:
        txt += "/%.0fGiB" % (seg / float(1024 ** 3))
    return txt


def cmd_cases(stability_dir):
    cases = load_cases(stability_dir)
    if not cases:
        print("(no cases)")
        return 0
    print("%-32s%-24s%-18s%-32s%-6s%-15s%-16s%s"
          % ("ID", "NODES", "GATES", "TAGS", "FAULT", "ENGINE", "LAYOUT", "TITLE"))
    for cid in sorted(cases, key=case_sort_key):
        case = cases[cid]
        print("%-32s%-24s%-18s%-32s%-6s%-15s%-16s%s"
              % (cid,
                 ",".join(case["nodes"]),
                 ",".join(case["gates"]) or "-",
                 ",".join(case["tags"]) or "-",
                 str(len(case["faults"])) if case["faults"] else "-",
                 case["engine"],
                 _case_layout_text(case), case["title"]))
        if case.get("description"):
            print("  %s" % case["description"])
    return 0


# --------------------------------------------------------------------------- start / stop

def _env_prefix(ctx, node):
    return ". <(%s -m mooncake_store_multinode_test.runtime.env); " % ctx.python


RUN_DIR = "/tmp/mcs-multinode-test"


def run_root(node, run_id, case_id=None, round_slug=None):
    # Under /tmp: outside the repo and independent of any shared filesystem. One
    # level per case and one per round, else the next round's master.log overwrites
    # the previous one (losing the failure scene outright).
    base = "%s/%s" % (RUN_DIR, run_id)
    if case_id:
        base = "%s/%s" % (base, case_id)
    if round_slug:
        base = "%s/%s" % (base, round_slug)
    return "%s/%s" % (base, node.name)


def _pid_alive(pid):
    try:
        os.kill(pid, 0)
        return True
    except Exception:  # noqa: BLE001
        return False


def _lock_entries(path):
    """Read the lock file; also accepts the old format {"pid": ...}."""
    if not os.path.exists(path):
        return []
    try:
        with open(path, "r", encoding="utf-8") as f:
            data = json.load(f)
    except Exception:  # noqa: BLE001
        return []
    if isinstance(data, dict) and isinstance(data.get("runs"), list):
        return data["runs"]
    if isinstance(data, dict) and data.get("pid"):
        return [data]
    return []


def acquire_lock(out_dir, run_id, nodes):
    """Several runs on one machine may go in parallel while their node sets do
    not overlap.

    The lock lives at a fixed shared location (the default result root on the
    shared mount) and compares node sets regardless of which host started the run:
    a per-`--out` file or a host filter let two drivers pkill each other.
    """
    path = os.path.join(DEF_OUT, ".run.lock")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    host = socket.gethostname()
    mine = set(nodes)
    now = time.time()

    entries = []
    for e in _lock_entries(path):
        if e.get("host") == host and not _pid_alive(e.get("pid")):
            continue  # stale entry on this host whose process already exited
        if now - float(e.get("ts") or 0) > 86400:
            continue  # nothing sane runs for a day; drop it instead of blocking forever
        entries.append(e)

    for e in entries:
        nodes_e = e.get("nodes")
        # Old format carries no node info: which machines it holds is unknown,
        # so assume a conflict.
        common = mine if nodes_e is None else (set(nodes_e) & mine)
        if common:
            die("another run is using node(s) %s (pid=%s run_id=%s).\n"
                "       wait for it; if it is definitely stale, delete %s and retry."
                % (", ".join(sorted(common)), e.get("pid"), e.get("run_id"), path))

    entries.append({"pid": os.getpid(), "host": host, "run_id": run_id,
                    "nodes": sorted(mine), "ts": time.time()})
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"runs": entries}, f)
    os.replace(tmp, path)
    return path


def release_lock(path, run_id):
    """Drop only our own entry; other runs may still be going, so keep the file."""
    entries = _lock_entries(path)
    mine = os.getpid()
    keep = [e for e in entries
            if not (e.get("pid") == mine and e.get("run_id") == run_id)]
    try:
        if keep:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8") as f:
                json.dump({"runs": keep}, f)
            os.replace(tmp, path)
        else:
            os.remove(path)
    except OSError:
        pass


def start_master(ctx, run_id, case_id, extra_args, round_slug=None):
    cl = ctx.cluster
    m = cl.master
    node = m.node
    root = run_root(node, run_id, case_id, round_slug)
    up, err = ctx.ensure_link(node)
    if not up:
        die("channel to master machine %s is down: %s"
            % (node.name, err.strip().splitlines()[-1] if err.strip() else ""))
    ctx.run(node, "mkdir -p " + shlex.quote(root), timeout=60)
    ctx.run(node, PKILL_MASTER, timeout=60)
    time.sleep(0.5)
    extra = " ".join(extra_args)
    cmd = (_env_prefix(ctx, node) +
           "setsid nohup mooncake_master --rpc_address=%s --rpc_port=%s "
           "--enable_http_metadata_server=false --logtostderr=true %s "
           "> %s 2>&1 < /dev/null & echo started"
           % (m.ip, m.port, extra, shlex.quote(root + "/master.log")))
    rc, out = ctx.run(node, cmd, timeout=90, retries=1)
    print("  master  %-12s %s  rc=%s" % (node.name, m.listen, rc))
    if rc != 0 or not ctx.wait_port(node, m.ip, m.port, total=60):
        log = ctx.read(node, root + "/master.log") or ""
        print(c("  start failed, tail of master.log:", C_BAD))
        for line in log.strip().splitlines()[-15:]:
            print("    " + line)
        die("master failed to start", 6)
    return m


def _master_capacity(ctx, cl, attempts=10):
    """Read master_total_capacity_bytes from the master's local /metrics."""
    last = None
    for _ in range(attempts):
        rc, out = ctx.run(cl.master.node,
                          "curl -s 127.0.0.1:9003/metrics", timeout=30, retries=1)
        if rc == 0:
            for line in out.splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0] == "master_total_capacity_bytes":
                    try:
                        return float(parts[1])
                    except ValueError:
                        last = parts[1]
        time.sleep(2)
    return None


def start_holders(ctx, run_id, case_id, round_slug=None):
    cl = ctx.cluster
    # pkills must run once per node *before* any holder on that node starts:
    # doing it inside the per-holder loop killed the holders started a moment
    # earlier (meta3 runs two per node, so only the last one survived).
    by_node = {}
    for p in cl.holders:
        by_node.setdefault(p.node.name, (p.node, []))[1].append(p)

    for _name, (node, procs) in by_node.items():
        up, err = ctx.ensure_link(node)
        if not up:
            die("channel to holder machine %s is down: %s"
                % (node.name, err.strip().splitlines()[-1] if err.strip() else ""))
        root = run_root(node, run_id, case_id, round_slug)
        ctx.run(node, "mkdir -p " + shlex.quote(root), timeout=60)
        ctx.run(node, PKILL_HOLDER, timeout=60)
        time.sleep(0.2)
        for p in procs:
            dev = "--devices %s " % p.devices if p.devices not in ("-", "") else ""
            log = root + "/holder-" + p.name + ".log"
            cmd = (_env_prefix(ctx, node) +
                   "setsid nohup %s -m mooncake_store_multinode_test.runtime.holder "
                   "--master %s:%s --local-hostname %s "
                   "--size %s %s%s "
                   "> %s 2>&1 < /dev/null & echo started"
                   % (ctx.python,
                      cl.master.ip, cl.master.port, p.listen, p.segment, dev, p.extra,
                      shlex.quote(log)))
            ctx.run(node, cmd, timeout=90, retries=1)
            print("  holder  %-12s %s  %s" % (node.name, p.listen, p.segment))
    time.sleep(8)

    # A holder that died during setup must stop the run here: the capacity check
    # below would otherwise blame the store for a topology that was never built.
    for p in cl.holders:
        root = run_root(p.node, run_id, case_id, round_slug)
        log = root + "/holder-" + p.name + ".log"
        rc, txt = ctx.run(p.node, "grep -c 'setup rc=0' " + shlex.quote(log),
                          timeout=30, retries=1)
        if rc != 0 or not txt.strip().isdigit() or int(txt.strip()) < 1:
            die("holder %s (%s) did not report setup rc=0; see %s"
                % (p.name, p.listen, log))

    want = float(sum(parse_size(p.segment) for p in cl.holders))
    got = _master_capacity(ctx, cl)
    if got is None:
        die("master /metrics did not expose master_total_capacity_bytes; "
            "cannot verify that all holders mounted")
    if abs(got - want) > max(1.0, want * 0.001):
        die("master mounted %.1f GiB of segments but the conf asks for %.1f GiB: "
            "a holder failed to mount (check holder-*.log)" %
            (got / float(1024 ** 3), want / float(1024 ** 3)))
    return cl.holders


def stop_all(ctx, hard=False):
    cl = ctx.cluster
    flag = "-9 " if hard else ""
    # Stop by process class, not by the current case's proc list: a previous
    # case may have used different ports/processes on the same machines.
    for node in cl.nodes.values():
        ctx.run(node, PKILL_SAMPLER.replace("pkill ", "pkill " + flag), timeout=60)
    for node in cl.nodes.values():
        ctx.run(node, PKILL_CLIENT.replace("pkill ", "pkill " + flag), timeout=60)
    for node in cl.nodes.values():
        ctx.run(node, PKILL_HOLDER.replace("pkill ", "pkill " + flag), timeout=60)
    for node in cl.nodes.values():
        ctx.run(node, PKILL_MASTER.replace("pkill ", "pkill " + flag), timeout=60)


def listening_on(ctx, node, ports):
    """Ports still LISTENing on that node (one ssh call, no per-port round trips)."""
    if not ports:
        return set()
    probe = "; ".join(
        "(timeout 1 bash -c '</dev/tcp/%s/%s' >/dev/null 2>&1 && echo BUSY:%d)"
        % (node.addr, p, p) for p in sorted(ports))
    rc, out = ctx.run(node, probe + "; true", timeout=40)
    return set(int(tok.split(":")[1]) for tok in out.split() if tok.startswith("BUSY:"))


def busy_ports(ctx):
    """{node: [port]}: process ports still LISTENing."""
    cl = ctx.cluster
    want = {}
    for p in cl.procs:
        want.setdefault(p.node.name, set()).add(p.port)
    busy = {}
    for name, ports in want.items():
        hit = listening_on(ctx, cl.nodes[name], ports)
        if hit:
            busy[name] = sorted(hit)
    return busy


def stray_procs(ctx):
    """Master / holder / client processes still alive.

    Ports alone are not enough: a process may be stuck without listening yet
    still hold memory and segment registrations.
    """
    out = {}
    pat = "'[m]ooncake_master|[h]older.py --master|[s]tore_kv_bench.py'"
    for name, node in ctx.cluster.nodes.items():
        rc, text = ctx.run(node, "pgrep -af %s || true" % pat, timeout=40)
        lines = [x.strip() for x in text.splitlines() if x.strip()]
        if lines:
            out[name] = lines
    return out


def ensure_clean(ctx, label, timeout=25):
    """Confirm the environment is really empty: ports released, processes gone.

    A process does not vanish the instant it gets SIGTERM; it exits gracefully
    (a holder also runs UnmountSegment), so poll. If the grace period expires,
    kill hard once and only then report an error. stop_all used to return right
    after pkill, and a dirty port made the next case fail somewhere unrelated.
    """
    deadline = time.time() + timeout
    busy, stray = {}, {}
    while True:
        busy = busy_ports(ctx)
        stray = stray_procs(ctx)
        if not busy and not stray:
            return
        if time.time() >= deadline:
            break
        time.sleep(1.0)

    stop_all(ctx, hard=True)
    deadline = time.time() + 10
    while time.time() < deadline:
        busy = busy_ports(ctx)
        stray = stray_procs(ctx)
        if not busy and not stray:
            return
        time.sleep(1.0)
    die("%s: leftovers remain after a hard kill (ports %s / procs %s); "
        "refusing to continue on a dirty environment"
        % (label, busy, stray))


# --------------------------------------------------------------------------- run cases

def pick_phase(summary):
    phases = summary.get("phases") or {}
    if isinstance(phases, dict):
        if not phases:
            return {}
        return max(phases.values(), key=lambda p: float(p.get("duration_sec") or 0))
    if isinstance(phases, list):
        cand = [p for p in phases if isinstance(p, dict)]
        return max(cand, key=lambda p: float(p.get("duration_sec") or 0), default={})
    return {}


def _client_pids(ctx, proc):
    """Find processes by --local-hostname exactly (each client listen is unique
    in the conf).

    The pattern starts with [l] so pgrep does not match the bash running it --
    that command line contains the same text.
    """
    pat = "[l]ocal-hostname %s" % proc.listen
    rc, out = ctx.run(proc.node, "pgrep -f %s || true" % shlex.quote(pat), timeout=30)
    return [int(x) for x in out.split() if x.strip().isdigit()]


def _fault_worker(ctx, fault, round_name, by_name, stop_event, results, stopped):
    """Inject one fault when the time comes.

    kill: send a signal once (KILL by default) and the process disappears --
    that models a "disconnect".
    stop: freeze with SIGSTOP, then SIGCONT automatically after duration;
    duration=0 means frozen until the round ends.
    """
    if stop_event.wait(fault["at"]):
        # The round ended before `at`: the fault was never injected. Record a
        # failure, never pass silently (a "fault case" that did nothing would
        # otherwise show PASS).
        base = {"round": round_name, "action": fault["action"],
                "target": fault["target"], "at": fault["at"], "ok": False,
                "detail": "round ended before %gs; fault not injected" % fault["at"]}
        results.append(base)
        return
    base = {"round": round_name, "action": fault["action"],
            "target": fault["target"], "at": fault["at"], "ts": time.time()}
    proc = by_name.get(fault["target"])
    if proc is None:
        base.update(ok=False, detail="no such client in the conf")
        results.append(base)
        return
    pids = _client_pids(ctx, proc)
    if not pids:
        base.update(ok=False, detail="process not found (it may have exited)")
        results.append(base)
        return

    if fault["action"] == "kill":
        rc, out = ctx.run(proc.node, "kill -%s %s"
                          % (fault["signal"], " ".join(map(str, pids))), timeout=30)
        base.update(ok=(rc == 0),
                    detail=("pid=%s signal=%s" % (pids, fault["signal"])) if rc == 0
                    else out.strip()[:200])
        results.append(base)
        return

    rc, out = ctx.run(proc.node, "kill -STOP %s" % " ".join(map(str, pids)), timeout=30)
    if rc != 0:
        base.update(ok=False, detail=out.strip()[:200])
        results.append(base)
        return
    stopped.extend((proc.node, pid) for pid in pids)
    if fault["duration"] > 0 and not stop_event.wait(fault["duration"]):
        ctx.run(proc.node, "kill -CONT %s" % " ".join(map(str, pids)), timeout=30)
        base.update(ok=True, detail="pid=%s STOP %ss" % (pids, int(fault["duration"])))
    else:
        base.update(ok=True, detail="pid=%s STOP (not resumed before round end; "
                                    "cleanup handles it)" % pids)
    results.append(base)


def _resume_stopped(ctx, stopped):
    """Safety net: every frozen process must be resumed when the round ends,
    otherwise the next case sees a zombie."""
    for node, pid in stopped:
        ctx.run(node, "kill -CONT %d" % pid, timeout=30)


def run_case(ctx, case, params, run_id, local_dir=None, master_args=None,
             keep_remote=False):
    """Run every [round-*] of one case, each on a freshly restarted cluster.

    A round is the unit of isolation: stop everything, wipe the remote run tree,
    start master + holders, run the bench clients, stop, collect. There is no
    repeat knob -- if the same configuration must run twice, write two rounds.
    """
    cl = ctx.cluster
    master = cl.master
    clients = cl.clients
    cparams = dict(params)
    # Case (and preset override) parameters win over the run-level defaults;
    # otherwise a per-case duration_sec was silently replaced by the preset value.
    cparams.update(case["params"])

    # Fault victims are excluded from metric aggregation: they were killed or
    # frozen, so their numbers say nothing about throughput.
    # The target may be a client or a holder -- holder.py handles SIGTERM
    # (close -> UnmountSegment), so "kill holder TERM" is a true graceful unmount;
    # a bench client has no handler, where TERM equals a hard kill.
    faults = case.get("faults") or []
    by_name = dict((p.name, p) for p in cl.procs)
    victims = set(f["target"] for f in faults)
    unknown = sorted(victims - set(by_name))
    if unknown:
        die("%s has [fault] entries pointing at unknown processes: %s "
            "(the conf only has %s)"
            % (case["id"], ", ".join(unknown), ", ".join(sorted(by_name))))
    survivors = [p for p in clients if p.name not in victims]
    if faults and not survivors:
        die("%s sets faults, but the victims cover every client; no survivor "
            "left to judge" % case["id"])
    fault_log = []

    rounds_cfg = case["rounds"] or [{"section": "round", "name": "default",
                                     "slug": "round", "numjobs": 1, "iodepth": 1}]
    duration = as_int(cparams.get("duration_sec"), 20)
    metrics_cfg = case.get("metrics")

    # Clock offset for fault timelines: the fault timestamps use the driver's
    # clock, the metrics sampler uses the master's. Comparing them directly
    # shifts the capacity-drop window on a host with a different clock. The
    # master machine does not change between rounds, so measure it once.
    clock_offset = 0.0
    rc, out = ctx.run(master.node, "date +%s.%N", timeout=30, retries=1)
    if rc == 0:
        try:
            clock_offset = float(out.strip().splitlines()[-1]) - time.time()
        except (ValueError, IndexError):
            clock_offset = 0.0

    shared = (case.get("keyspace") or "client") == "shared"
    if case["scenario"] == "shared_verify" and not shared:
        # A typo in `keyspace` used to degrade this into "everyone writes, nobody
        # reads" and still PASS; refuse to start instead.
        die("%s: scenario shared_verify requires keyspace = shared (got %r)"
            % (case["id"], case.get("keyspace")))
    shared_roles = {}
    shared_total = 0
    if shared:
        if case["scenario"] != "shared_verify":
            die("%s sets keyspace = shared but scenario = %s; only shared_verify "
                "supports a shared keyspace" % (case["id"], case["scenario"]))
        if faults:
            die("%s sets keyspace = shared together with [fault.*]; the shared run "
                "is two-phase (write, then read) and has no fault timeline"
                % case["id"])
        # Reader on a machine without a holder: then every read has to cross the
        # network, so "cross-node" is guaranteed by topology instead of claimed.
        holder_nodes = set(p.node.name for p in cl.holders)
        readers = [p for p in clients if p.node.name not in holder_nodes]
        if not readers:
            die("%s needs a client on a machine without a holder so every read "
                "crosses the network; the case layout (%s) has no such client"
                % (case["id"], ", ".join(case["nodes"])))
        writers = [p for p in clients if p not in readers]
        if not writers:
            die("%s needs at least one writer and one reader" % case["id"])
        shared_total = as_int(cparams.get("nr_objects"), 1000000)
        chunk = shared_total // len(writers)
        if chunk <= 0:
            die("%s: nr_objects=%d is too small for %d writers"
                % (case["id"], shared_total, len(writers)))
        for i, p in enumerate(writers):
            start = i * chunk
            count = chunk if i < len(writers) - 1 else shared_total - start
            shared_roles[p.name] = ("writer", start, count)
        for p in readers:
            shared_roles[p.name] = ("reader", 0, shared_total)
        print("    shared   : " + ", ".join(
            "%s=%s[%d,+%d)" % (n, r, s, c)
            for n, (r, s, c) in sorted(shared_roles.items())))

    rounds = []
    for round_no, entry in enumerate(rounds_cfg, 1):
        name = entry["name"]
        # The slug is derived from the section name and was checked for
        # uniqueness at load time; it is the per-round directory name on the
        # remote host and under mcs_run_result/.
        slug = entry["slug"]
        lanes = entry["numjobs"] * entry["iodepth"]
        value_size = as_int(cparams.get("value_size"), 65536)
        batch = as_int(cparams.get("batch_size"), 1)
        buf = max(64 * 1024 * 1024, value_size * batch * lanes * 4)
        print("    round %d/%d %-14s lanes=%d (fresh master + holders)"
              % (round_no, len(rounds_cfg), name, lanes))

        # Every round is an independent experiment. Nothing may survive from the
        # previous one: data, metadata, allocator state or a killed holder all
        # change what the next round would measure.
        stop_all(ctx)
        ensure_clean(ctx, "%s/%s before start" % (case["id"], slug))
        start_master(ctx, run_id, case["id"], master_args or [], round_slug=slug)
        start_holders(ctx, run_id, case["id"], round_slug=slug)

        # Metric sampling starts after the master is up and before the clients,
        # so the baseline and the whole round land in this round's file.
        metrics_proc = None
        if metrics_cfg:
            mnode = cl.master.node
            mpath = run_root(mnode, run_id, case["id"], slug) + "/metrics.jsonl"
            # The sampling cap is only a safety net; normally the pkill below
            # stops it. Never derive it from the preset's --duration: budget-
            # driven scenarios such as fill/remove run for tens of minutes.
            max_seconds = as_int(metrics_cfg.get("max_seconds"), 21600)
            cmd = ("exec %s -m mooncake_store_multinode_test.runtime.metrics_sampler "
                   "--out %s --interval %g --max-seconds %d"
                   % (ctx.python, shlex.quote(mpath),
                      metrics_cfg["interval"], max_seconds))
            metrics_proc = ctx.spawn(mnode, cmd)

        def launch(p, role, ostart, onr):
            node = p.node
            up, err = ctx.ensure_link(node)
            if not up:
                die("channel to client machine %s is down: %s"
                    % (node.name, err.strip().splitlines()[-1] if err.strip() else ""))
            root = run_root(node, run_id, case["id"], slug)
            out = "%s/%s.json" % (root, p.name)
            # The key prefix must stay whole: bench's make_key only takes
            # key_size-16 characters, so with default key_size=20 the prefix
            # keeps 4 chars (all clients in a run share one prefix and really
            # write the same keys). Hence derive key_size from the prefix
            # length and assert it here.
            # Shared keyspace: one prefix for every process, so a key computed
            # on one node addresses the object written on another. Per-client
            # prefixes stay the default because they isolate the throughput
            # cases from each other.
            if shared:
                prefix = "%s.%s" % (run_id, case["id"])
                role_arg = " --shared-role %s" % role
            else:
                prefix = "%s.%s.%s" % (run_id, case["id"], p.name)
                role_arg = ""
            key_size = 16 + len(prefix)
            if key_size > 200:
                die("key prefix too long (%d chars): %s" % (len(prefix), prefix))
            ctx.run(node, "mkdir -p " + shlex.quote(os.path.dirname(out)), timeout=60)
            cmd = (
                _env_prefix(ctx, node) +
                "exec %s -m mooncake_store_multinode_test.bench.store_kv_bench "
                "--scenario %s "
                "--master-server %s:%s --metadata-server P2PHANDSHAKE "
                "--local-hostname %s "
                "--protocol %s "
                "--global-segment-size %s "
                "--local-buffer-size %d "
                "--io-api %s "
                "--batch-size %d "
                "--numjobs %d --iodepth %d "
                "--value-size %d --runtime %d "
                "--memory-replica-num %d "
                "--rwmixread %s "
                "--nr-objects %d "
                "--prepare-objects %s "
                "--rand-seed %s "
                "--key-prefix %s --key-size %d --object-id-start %d"
                "%s "
                "--summary-json %s > %s 2>&1"
            ) % (
                ctx.python,
                case["scenario"],
                master.ip, master.port,
                p.listen,
                cparams.get("protocol", "tcp"),
                parse_size(cparams.get("global_segment_size", 0)),
                buf,
                cparams.get("io_api", "plain"),
                batch,
                entry["numjobs"], entry["iodepth"],
                value_size, duration,
                as_int(cparams.get("memory_replica_num"), 1),
                cparams.get("rwmixread", 70),
                onr,
                cparams.get("prepare_objects", 50000),
                cparams.get("rand_seed", 1),
                shlex.quote(prefix), key_size, ostart,
                role_arg,
                shlex.quote(out), shlex.quote(out + ".log"),
            )
            return (p, out, ctx.spawn(node, cmd))

        procs = []
        if shared:
            # Two phases, synchronized by process exit: every writer must be
            # done before the reader starts. No barrier files, no shared disk.
            writers = [p for p in clients if shared_roles[p.name][0] == "writer"]
            readers = [p for p in clients if shared_roles[p.name][0] == "reader"]
            for p in writers:
                _role, ostart, onr = shared_roles[p.name]
                procs.append(launch(p, "writer", ostart, onr))
            for _p, _out, proc in procs:
                proc.wait()
            if all(proc.returncode == 0 for _p, _out, proc in procs):
                for p in readers:
                    procs.append(launch(p, "reader", 0, shared_total))
            else:
                print("    %s writer phase failed; reader phase skipped"
                      % c("SKIP", C_DIM))
        else:
            default_nr = as_int(cparams.get("nr_objects"), 1000000)
            for p in clients:
                procs.append(launch(p, "client", 0, default_nr))

        # Fault timeline: relative to when this round's clients all started.
        # Every round restarts the victims, so the same fault fires once per
        # round and always hits a process that was healthy at round start.
        stop_event = threading.Event()
        stopped = []
        fthreads = []
        round_faults = []
        for f in faults:
            t = threading.Thread(target=_fault_worker,
                                 args=(ctx, f, name, by_name, stop_event,
                                       round_faults, stopped))
            t.daemon = True
            t.start()
            fthreads.append(t)

        for _p, _out, proc in procs:
            proc.wait()

        stop_event.set()
        for t in fthreads:
            t.join(timeout=5)
        _resume_stopped(ctx, stopped)
        fault_log.extend(round_faults)
        for fl in round_faults:
            print("    fault    %-8s %-4s %-10s %s"
                  % ("%gs" % fl["at"], fl["action"], fl["target"],
                     fl["detail"] if fl["ok"] else c("FAILED " + fl["detail"], C_BAD)))

        total_req = total_kv = 0
        total_mib = 0.0
        total_kvs = total_failed = 0
        p99 = 0.0
        errs = {}
        missing = []
        ok_all = True
        ks_seen = {}
        misses = 0
        verify_fail = 0
        for p, out, proc in procs:
            if p.name in victims:
                continue
            rc = proc.poll()
            if rc is not None and rc != 0:
                ok_all = False
                missing.append("%s: rc=%s" % (p.name, rc))
            text = ctx.read(p.node, out)
            try:
                s = json.loads(text) if text else {}
                if not s:
                    raise ValueError("empty")
            except Exception as e:  # noqa: BLE001
                ok_all = False
                missing.append("%s: %s" % (p.name, type(e).__name__))
                continue
            if s.get("keyspace"):
                ks_seen[p.name] = s["keyspace"]
            # Judge on `overall`, not on the longest phase: verify_write is
            # write + read-back and remove_perf is write + remove, so picking
            # "the phase that took longest" silently dropped the half that the
            # case exists to check (read-back misses / failed removes).
            overall = s.get("overall") or {}
            total_req += float(overall.get("req_per_sec") or 0)
            total_kv += int(overall.get("kv_per_sec") or 0)
            total_mib += float(overall.get("MiB_per_sec") or 0)
            total_kvs += int(overall.get("kvs") or 0)
            total_failed += int(overall.get("failed_kvs") or 0)
            p99 = max(p99, float(overall.get("lat_p99_ms") or 0))
            misses += int(overall.get("misses") or 0)
            verify_fail += int(overall.get("verify_failures") or 0)
            for k, v in (overall.get("error_counts") or {}).items():
                errs[k] = errs.get(k, 0) + int(v)
            ok_all = ok_all and bool(s.get("ok"))
            if not overall:
                ok_all = False
                missing.append("%s: no overall block" % p.name)

        if metrics_proc is not None:
            ctx.run(cl.master.node, PKILL_SAMPLER, timeout=30)
            try:
                metrics_proc.wait(timeout=15)
            except Exception:  # noqa: BLE001
                metrics_proc.kill()

        rd = {
            "round": name, "slug": slug, "lanes": lanes, "clients": len(survivors),
            "req_per_sec": round(total_req, 1), "kv_per_sec": total_kv,
            "MiB_per_sec": round(total_mib, 1), "max_p99_ms": round(p99, 2),
            "p99_per_lane": round(p99 / lanes, 3) if lanes else 0.0,
            "kvs": total_kvs, "failed_kvs": total_failed,
            "misses": misses, "verify_failures": verify_fail,
            "error_counts": errs, "ok": ok_all, "missing": missing,
            "faults": round_faults,
            "keyspace_problems": (_shared_key_problems(
                shared_roles, ks_seen, shared_total) if shared else []),
        }
        if metrics_cfg and local_dir:
            rd["metrics_local"] = os.path.join(
                local_dir, case["id"], slug,
                "%s-metrics.jsonl" % cl.master.node.name)
        rounds.append(rd)
        print("    %-12s req/s=%-9s kv/s=%-9s MiB/s=%-9s p99=%-8s p99/lane=%-7s errors=%s%s"
              % (name, rd["req_per_sec"], rd["kv_per_sec"], rd["MiB_per_sec"],
                 str(rd["max_p99_ms"]) + "ms", rd["p99_per_lane"], errs,
                 c("  MISSING=%s" % missing, C_BAD) if missing else ""))

        # The round is over: collect its logs and wipe the cluster before the
        # next round starts from a truly empty store.
        stop_all(ctx)
        collect(ctx, run_id, local_dir, case_id=case["id"],
                purge=not keep_remote, round_slug=slug)
        ensure_clean(ctx, "%s/%s after cleanup" % (case["id"], slug))

    # Capacity accounting: checks must scale with segments, so carry "how big each
    # segment is and how many there are" into the result instead of hard-coding
    # topology numbers inside cases.
    procs_info = {}
    total_seg = 0
    for p in cl.procs:
        seg = parse_size(p.segment)
        if p.role.startswith("client"):
            seg = parse_size(cparams.get("global_segment_size", 0))
        procs_info[p.name] = {"role": p.role, "segment_bytes": seg}
        total_seg += seg
    segments = sum(1 for v in procs_info.values() if v["segment_bytes"] > 0)

    return {"id": case["id"], "rounds": rounds, "faults": fault_log,
            "metrics": bool(metrics_cfg), "clock_offset": clock_offset,
            "procs": procs_info, "segments": segments,
            "total_gib": total_seg / float(1024 ** 3)}


def load_metrics(path):
    """Read the jsonl written by the sampler; a missing file yields [] (not an error)."""
    if not path or not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except ValueError:
                continue
    return out


def _shared_key_problems(shared_roles, ks_seen, total_objects):
    """Validate the shared-keyspace evidence each client wrote into its summary.

    The driver computed the ranges, so this is really an end-to-end check that the
    arguments actually reached the bench: a silently wrong range would otherwise
    show up as "reader finished early" with a healthy-looking throughput number.
    """
    problems = []
    if not ks_seen:
        return ["no client reported a keyspace block (arguments did not reach bench?)"]

    fingerprint = set()
    for name, ks in ks_seen.items():
        fingerprint.add((ks.get("key_prefix"), ks.get("key_size"),
                         ks.get("tenant")))
    if len(fingerprint) != 1:
        problems.append("clients disagree on prefix/key_size/tenant: %s"
                        % sorted([tuple(map(str, f)) for f in fingerprint]))

    covered = []
    for name, (role, start, count) in sorted(shared_roles.items()):
        ks = ks_seen.get(name)
        if ks is None:
            problems.append("%s: no keyspace block (client produced no summary)" % name)
            continue
        if ks.get("role") != role:
            problems.append("%s: ran as %s, expected %s"
                            % (name, ks.get("role"), role))
        if int(ks.get("object_id_start") or 0) != start:
            problems.append("%s: start=%s, expected %d"
                            % (name, ks.get("object_id_start"), start))
        if int(ks.get("nr_objects") or 0) != count:
            problems.append("%s: nr_objects=%s, expected %d"
                            % (name, ks.get("nr_objects"), count))
        if role == "writer":
            covered.append((start, count, name))

    covered.sort()
    cursor = 0
    for start, count, name in covered:
        if start != cursor:
            problems.append("%s starts at %d, previous writer ended at %d"
                            % (name, start, cursor))
        cursor = start + count
    if cursor != total_objects:
        problems.append("writers cover [0,%d), expected [0,%d)"
                        % (cursor, total_objects))

    readers = [n for n, (r, _s, _c) in shared_roles.items() if r == "reader"]
    for name in readers:
        ks = ks_seen.get(name)
        if ks and (int(ks.get("object_id_start") or 0) != 0
                   or int(ks.get("nr_objects") or 0) != total_objects):
            problems.append("%s: reader covers [%s,+%s), expected the whole range"
                            % (name, ks.get("object_id_start"),
                               ks.get("nr_objects")))
    return problems


def _codes(text):
    """'MISS,-800' / 'MISS, -800' -> {'MISS', '-800'}"""
    raw = str(text or "").replace(" ", ",")
    return set(c.strip() for c in raw.split(",") if c.strip())


def _expected_keys(chk, result):
    """Convert expect / expect_per_gib / expect_per_segment to absolute values.

    Cases should not hard-code "how many segments": the count comes from the conf
    (holders + clients with a segment), and so does the size; checks only state
    "how many per GiB / per segment".
    """
    if chk.get("expect"):
        return float(chk["expect"]), "absolute"
    if chk.get("expect_per_gib"):
        return float(chk["expect_per_gib"]) * float(result.get("total_gib") or 0), "per_gib"
    if chk.get("expect_per_segment"):
        return (float(chk["expect_per_segment"])
                * float(result.get("segments") or 0)), "per_segment"
    return 0.0, None


def _metric_rounds(result):
    """Per-round (round record, samples) pairs.

    Each round restarts the master, so key counts and RSS start from zero again;
    samples must never be spliced across rounds.
    """
    return [(rd, load_metrics(rd.get("metrics_local"))) for rd in result["rounds"]]


def _aggregate_metric(per_round):
    """Merge per-round metric verdicts; a single round keeps the old shape."""
    ok = all(row[1] for row in per_round)
    if len(per_round) == 1:
        return ok, per_round[0][2]
    rows = []
    for name, row_ok, detail in per_round:
        row = dict(detail) if isinstance(detail, dict) else {"detail": detail}
        row["round"] = name
        row["ok"] = row_ok
        rows.append(row)
    return ok, rows


def evaluate(case, result):
    rounds = result["rounds"]
    checks = []

    all_errs = {}
    for rd in rounds:
        for k, v in rd["error_counts"].items():
            all_errs[k] = all_errs.get(k, 0) + v

    # Precondition: without data there is nothing to judge (a case once passed
    # silently because its result could not be read)
    broken = ["%s: %s" % (rd["round"], rd["missing"]) for rd in rounds if rd["missing"]]
    dead = [rd["round"] for rd in rounds if not rd["req_per_sec"]]
    checks.append({"type": "bench_ran", "ok": not broken and not dead,
                   "missing": broken, "zero_throughput_rounds": dead})

    # A fault that never fired means the case verified nothing and cannot PASS
    # (a hard precondition on par with bench_ran).
    injected = result.get("faults") or []
    if injected:
        bad_faults = [x for x in injected if not x.get("ok")]
        checks.append({"type": "fault_executed", "ok": not bad_faults,
                       "injected": len(injected), "failed": bad_faults[:5]})

    # Shared keyspace: the reader wrote nothing, so the run only means something if
    # every process agreed on prefix/key_size and the written ranges tile [0, nr).
    if case.get("scenario") == "shared_verify":
        bad_ks = []
        for rd in rounds:
            bad_ks.extend(rd.get("keyspace_problems") or [])
        checks.append({"type": "shared_keyspace", "ok": not bad_ks,
                       "problems": bad_ks[:5]})

    for chk in case["checks"]:
        t = (chk.get("type") or "").strip()
        if t == "zero_error":
            checks.append({"type": t, "ok": not all_errs, "detail": all_errs})

        elif t == "key_count_plateau":
            per = []
            for rd, samples in _metric_rounds(result):
                series = [s["metrics"]["master_key_count"] for s in samples
                          if s.get("metrics") and "master_key_count" in s["metrics"]]
                if len(series) < 10:
                    per.append((rd["round"], False,
                                "too few samples (%d); check for [metrics]"
                                % len(series)))
                    continue
                n = max(5, int(len(series) * float(chk.get("window", 0.2))))
                tail = series[-n:]
                mean = sum(tail) / len(tail)
                stable = (max(tail) - min(tail)) / max(1.0, mean)
                limit_stable = float(chk.get("stability", 0.01))
                grew = max(series) > min(series)
                ok = stable <= limit_stable and grew
                detail = {"plateau": int(mean), "stability": round(stable, 4),
                          "stability_limit": limit_stable, "samples": len(series),
                          "grew": grew}
                if chk.get("expect"):
                    expect = float(chk["expect"])
                    diff = abs(mean - expect) / expect
                    tol = float(chk.get("tolerance", 0.05))
                    detail.update(expect=int(expect), diff=round(diff, 4),
                                  tolerance=tol)
                    ok = ok and diff <= tol
                per.append((rd["round"], ok, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "key_count_ceiling":
            per = []
            expect, basis = _expected_keys(chk, result)
            for rd, samples in _metric_rounds(result):
                series = [s["metrics"]["master_key_count"] for s in samples
                          if s.get("metrics") and "master_key_count" in s["metrics"]]
                if len(series) < 5:
                    per.append((rd["round"], False,
                                "too few samples (%d); check for [metrics]"
                                % len(series)))
                    continue
                if not expect:
                    per.append((rd["round"], False,
                                "no expect / expect_per_gib / expect_per_segment"))
                    continue
                peak = max(series)
                tol = float(chk.get("tolerance", 0.02))
                diff = abs(peak - expect) / expect
                per.append((rd["round"], diff <= tol, {
                    "peak": int(peak), "expect": int(round(expect)),
                    "diff": round(diff, 4), "tolerance": tol, "basis": basis,
                    "segments": result.get("segments"),
                    "total_gib": round(float(result.get("total_gib") or 0), 2),
                    "samples": len(series)}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "eviction_rounds":
            per = []
            need = as_int(chk.get("min_rounds"), 1)
            for rd, samples in _metric_rounds(result):
                rows = []
                for s in samples:
                    m = s.get("metrics") or {}
                    ev_k = m.get("master_evicted_key_count")
                    keys = m.get("master_key_count")
                    if ev_k is None or keys is None:
                        continue
                    rows.append((s.get("elapsed", 0.0), ev_k, keys,
                                 m.get("master_evicted_size_bytes") or 0,
                                 m.get("master_successful_evictions_total")))
                if len(rows) < 5:
                    per.append((rd["round"], False,
                                "too few samples (%d); check for [metrics]"
                                % len(rows)))
                    continue
                peak = max(r[2] for r in rows)
                ev = [r[1] for r in rows]
                ts = [r[0] for r in rows]
                total = max(ev) - min(ev)
                # Prefer the master's own eviction counter: on a multi-holder
                # layout the key-count drops arrive every few seconds and a
                # time-gap heuristic merged a whole run into one "round".
                succ = [r[4] for r in rows if r[4] is not None]
                if succ and max(succ) > min(succ):
                    eviction_count = int(max(succ) - min(succ))
                    basis = "successful_evictions_total"
                    biggest = 0
                    min_drop = 0
                else:
                    min_drop = float(chk.get("min_drop", 0.05)) * max(1.0, peak)
                    gap = float(chk.get("gap_sec", 30))
                    groups = []
                    cur = 0.0
                    last_t = None
                    for i in range(1, min(len(ev), len(ts))):
                        d = ev[i] - ev[i - 1]
                        if d <= 0:
                            continue
                        if last_t is not None and (ts[i] - last_t) > gap:
                            groups.append(cur)
                            cur = 0.0
                        cur += d
                        last_t = ts[i]
                    if cur:
                        groups.append(cur)
                    eviction_count = sum(1 for g in groups if g >= min_drop)
                    biggest = max(groups) if groups else 0.0
                    basis = "key_count_drops"
                # "When and how much": the detail carries the window, the
                # cumulative bytes and the rate, which is what a metadata-
                # capacity run is asked for.
                first_t = next((r[0] for r in rows if r[1] > 0), None)
                last_elapsed = ts[-1] if ts else 0.0
                window = max(1.0, last_elapsed - (first_t if first_t is not None
                                                  else last_elapsed))
                evicted_bytes = rows[-1][3]
                per.append((rd["round"], eviction_count >= need, {
                    "rounds": eviction_count, "min_rounds": need, "basis": basis,
                    "total_evicted": int(total), "biggest_round": int(biggest),
                    "min_drop": int(min_drop), "peak_keys": int(peak),
                    "first_evict_s": round(first_t, 1) if first_t is not None else None,
                    "evict_window_s": round(window, 1),
                    "evicted_gib": round(evicted_bytes / float(1024 ** 3), 2),
                    "kvs_per_s": int(total / window)}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "error_budget":
            allow = _codes(chk.get("allow"))
            forbid = _codes(chk.get("forbid"))
            allowed = dict((k, v) for k, v in all_errs.items() if k in allow)
            forbidden = dict((k, v) for k, v in all_errs.items() if k in forbid)
            unexpected = dict((k, v) for k, v in all_errs.items()
                              if k not in allow and k not in forbid)
            ok = not forbidden and not unexpected
            detail = {"allowed_seen": allowed, "forbidden_seen": forbidden,
                      "unexpected": unexpected}
            limit = chk.get("max_failed_ratio")
            if limit:
                tot = sum(int(r.get("kvs") or 0) for r in rounds)
                bad = sum(int(r.get("failed_kvs") or 0) for r in rounds)
                ratio = (bad / float(tot)) if tot else 0.0
                detail.update(failed_kvs=bad, total_kvs=tot,
                              failed_ratio=round(ratio, 5),
                              max_failed_ratio=float(limit))
                ok = ok and ratio <= float(limit)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_drop":
            target = (chk.get("target") or "").strip()
            within = parse_secs(chk.get("within"), 30)
            tol = float(chk.get("tolerance") or 0.0)
            seg = ((result.get("procs") or {}).get(target) or {}).get("segment_bytes", 0)
            per = []
            for rd, samples in _metric_rounds(result):
                cap = [(s.get("t"), (s.get("metrics") or {}).get("master_total_capacity_bytes"))
                       for s in samples]
                cap = [(a, b) for a, b in cap if a and b]
                done = [f for f in (rd.get("faults") or [])
                        if f.get("target") == target and f.get("ok") and f.get("ts")]
                if not cap or not done or not seg:
                    per.append((rd["round"], False, {
                        "target": target, "samples": len(cap),
                        "fault_seen": bool(done), "segment_bytes": seg}))
                    continue
                ts = done[-1]["ts"] + float(result.get("clock_offset") or 0)
                before = [c for c in cap if c[0] <= ts]
                if not before:
                    per.append((rd["round"], False, {
                        "target": target,
                        "detail": "no capacity sample before the fault"}))
                    continue
                cap_before = before[-1][1]
                expect = cap_before - seg
                limit = max(1.0, seg * tol)
                # Segment release happens in steps: unmount, reclaim when the
                # TTL expires, drop again when the client exits. So check "did
                # capacity show exactly one segment less within `within` after
                # the fault", not "what is capacity at one fixed moment".
                hit = None
                for at, val in cap:
                    if at <= ts:
                        continue
                    if abs(val - expect) <= limit:
                        hit = (at, val)
                        break
                tail = [c for c in cap if c[0] > ts]
                last_v = tail[-1][1] if tail else cap_before
                per.append((rd["round"], hit is not None and (hit[0] - ts) <= within, {
                    "target": target,
                    "before_gib": round(cap_before / 2.0 ** 30, 2),
                    "expect_gib": round(expect / 2.0 ** 30, 2),
                    "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                    "hit_after_s": round(hit[0] - ts, 1) if hit else None,
                    "last_gib": round(last_v / 2.0 ** 30, 2),
                    "segment_gib": round(seg / 2.0 ** 30, 2),
                    "within": within}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "rss_limit":
            per = []
            if not any(chk.get(k) for k in ("max_mb", "max_growth", "max_kb_per_key")):
                checks.append({"type": t, "ok": False,
                               "detail": "no limit parameter (max_mb / max_growth / "
                                         "max_kb_per_key)"})
                continue
            for rd, samples in _metric_rounds(result):
                rss = [s.get("rss_mb") for s in samples if s.get("rss_mb")]
                if not rss:
                    per.append((rd["round"], False,
                                "no RSS samples (master process not found?)"))
                    continue
                ok = True
                detail = {"peak_mb": max(rss), "first_mb": rss[0], "last_mb": rss[-1],
                          "samples": len(rss)}
                if chk.get("max_mb"):
                    limit = float(chk["max_mb"])
                    detail["max_mb"] = limit
                    ok = ok and max(rss) <= limit
                if chk.get("max_growth"):
                    growth = (rss[-1] - rss[0]) / max(1.0, rss[0])
                    detail["growth"] = round(growth, 4)
                    detail["max_growth"] = float(chk["max_growth"])
                    ok = ok and growth <= float(chk["max_growth"])
                if chk.get("max_kb_per_key"):
                    keys = [s["metrics"]["master_key_count"] for s in samples
                            if s.get("metrics") and "master_key_count" in s["metrics"]]
                    peak_keys = max(keys) if keys else 0
                    if peak_keys:
                        kb_per_key = max(rss) * 1024.0 / peak_keys
                        detail["peak_keys"] = int(peak_keys)
                        detail["kb_per_key"] = round(kb_per_key, 2)
                        detail["max_kb_per_key"] = float(chk["max_kb_per_key"])
                        ok = ok and kb_per_key <= float(chk["max_kb_per_key"])
                per.append((rd["round"], ok, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "throughput_scaling":
            if len(rounds) < 2:
                checks.append({"type": t, "ok": False,
                               "detail": "needs at least 2 rounds to compare; "
                                         "add a [round-N] section"})
                continue
            first = rounds[0]["req_per_sec"]
            peak = max(r["req_per_sec"] for r in rounds)
            last = rounds[-1]["req_per_sec"]
            regress = last / peak if peak else 0.0
            speedup = peak / first if first else 0.0
            min_speedup = float(chk.get("min_speedup", 1.5))
            max_regress = float(chk.get("max_regression", 0.85))
            checks.append({"type": t, "ok": speedup >= min_speedup and regress >= max_regress,
                           "speedup_vs_first": round(speedup, 2), "min_speedup": min_speedup,
                           "last_over_peak": round(regress, 3), "max_regression": max_regress})

        elif t == "latency_per_lane":
            norm = [r["p99_per_lane"] for r in rounds if r["lanes"]]
            if len(norm) < 2:
                checks.append({"type": t, "ok": False,
                               "detail": "needs at least 2 rounds to compare; "
                                         "add a [round-N] section"})
                continue
            growth = norm[-1] / norm[0] if norm[0] else 0.0
            limit = float(chk.get("max_growth", 3.0))
            checks.append({"type": t, "ok": growth <= limit, "growth": round(growth, 2),
                           "limit": limit, "series": norm})

        elif t == "max_p99":
            worst = max(r["max_p99_ms"] for r in rounds)
            limit = float(chk.get("limit_ms", 5000))
            checks.append({"type": t, "ok": worst <= limit, "worst_ms": worst, "limit_ms": limit})

        else:
            checks.append({"type": t, "ok": False, "detail": "unknown check type"})

    passed = all(x["ok"] for x in checks)
    return {"id": case["id"], "verdict": "pass" if passed else "fail",
            "checks": checks, "rounds": rounds}


# --------------------------------------------------------------------------- run

# --------------------------------------------------------------------------- report

# Reports live under mcs_run_result/ (outside the repo) and are read by humans, so
# the default is Chinese; summary.json stays the machine-readable source of truth.
REPORT_LABELS = {
    "zh": {
        "title": "Mooncake Store 多机测试报告", "field": "项目", "value": "内容",
        "time": "运行时间", "tier": "节点清单", "topology": "拓扑",
        "preset": "选择方式", "version": "mooncake 版本", "segments": "段大小",
        "verdict": "总体结果", "elapsed": "总耗时",
        "cases": "用例结果", "id": "用例", "case_title": "标题", "result": "结果",
        "kv": "吞吐 (kv/s)", "p99": "p99 (ms)", "errors": "错误码", "cost": "耗时 (s)",
        "detail": "判据明细", "check": "判据", "measured": "实测 / 详情",
        "rounds": "轮次", "round": "轮次", "lanes": "lanes", "mib": "MiB/s",
        "skipped": "跳过的用例", "reason": "原因", "artifacts": "附件",
        "pass": "通过", "fail": "失败", "skip": "跳过", "none": "无", "no_error": "无错误码",
        "scene": "场景", "gate": "门禁", "tag": "功能域", "produced": "产物",
        "desc": "说明", "env": "环境", "no_preset": "按用例直接运行",
        "restarted": "每轮前重建 master / holder / client",
    },
    "en": {
        "title": "Mooncake Store multi-node test report", "field": "Field", "value": "Value",
        "time": "Started", "tier": "Nodes", "topology": "Topology",
        "preset": "Selection", "version": "mooncake", "segments": "Segments",
        "verdict": "Verdict", "elapsed": "Duration",
        "cases": "Cases", "id": "Case", "case_title": "Title", "result": "Result",
        "kv": "Throughput (kv/s)", "p99": "p99 (ms)", "errors": "Errors", "cost": "Cost (s)",
        "detail": "Checks", "check": "Check", "measured": "Measured / detail",
        "rounds": "Rounds", "round": "Round", "lanes": "lanes", "mib": "MiB/s",
        "skipped": "Skipped", "reason": "Reason", "artifacts": "Artifacts",
        "pass": "PASS", "fail": "FAIL", "skip": "SKIP", "none": "none", "no_error": "no error codes",
        "scene": "Scenario", "gate": "Gate", "tag": "Domain", "produced": "Artifacts",
        "desc": "What it does", "env": "Environment", "no_preset": "cases (no preset)",
        "restarted": "cluster rebuilt before every round",
    },
}


def _fmt_check_measured(chk, L):
    """One line a human can read: the number that decided the verdict."""
    t = chk.get("type") or "?"
    detail = chk.get("detail")
    if t == "bench_ran":
        miss = chk.get("missing") or []
        dead = chk.get("zero_throughput_rounds") or []
        return "missing=%s, zero-throughput=%s" % (
            len(miss) if miss else L["none"], len(dead) if dead else L["none"])
    if t == "zero_error":
        errs = detail if isinstance(detail, dict) else {}
        if not errs:
            return L["no_error"]
        return ", ".join("%s×%s" % (k, v) for k, v in sorted(errs.items()))
    if t == "max_p99":
        return "%s ms (limit %s ms)" % (chk.get("worst_ms"), chk.get("limit_ms"))
    if t == "key_count_ceiling" and isinstance(detail, dict):
        return "peak %s, expect %s (diff %.2f%%, tol %.0f%%), %s seg / %.1f GiB" % (
            "{:,}".format(int(detail.get("peak") or 0)),
            "{:,}".format(int(detail.get("expect") or 0)),
            100.0 * float(detail.get("diff") or 0),
            100.0 * float(detail.get("tolerance") or 0),
            detail.get("segments"), float(detail.get("total_gib") or 0))
    if t == "eviction_rounds" and isinstance(detail, dict):
        return ("rounds %s (need %s), evicted %s keys / %s GiB, first %s s, "
                "window %s s, %s keys/s" % (
                    detail.get("rounds"), detail.get("min_rounds"),
                    "{:,}".format(int(detail.get("total_evicted") or 0)),
                    detail.get("evicted_gib", "-"),
                    detail.get("first_evict_s", "-"),
                    detail.get("evict_window_s", "-"),
                    "{:,}".format(int(detail.get("kvs_per_s") or 0))))
    if t == "rss_limit" and isinstance(detail, dict):
        return "peak %s MB (limit %s MB)" % (
            "{:,}".format(int(detail.get("peak_mb") or 0)),
            detail.get("max_mb") or "-")
    if t == "shared_keyspace":
        problems = chk.get("problems") or []
        return L["none"] if not problems else "; ".join(str(x) for x in problems[:3])
    if isinstance(detail, list):
        # Multi-round metric checks: one row per round.
        rows = []
        for row in detail:
            if not isinstance(row, dict):
                rows.append(str(row))
                continue
            rows.append("%s: %s" % (
                row.get("round", "?"),
                ", ".join("%s=%s" % (k, v) for k, v in row.items()
                          if k not in ("round", "ok"))))
        return " | ".join(rows)
    if isinstance(detail, dict):
        return ", ".join("%s=%s" % (k, v) for k, v in detail.items())
    if detail not in (None, ""):
        return str(detail)
    extra = [(k, v) for k, v in chk.items() if k not in ("type", "ok")]
    return ", ".join("%s=%s" % (k, v) for k, v in extra) or "-"


def render_report(plan, summary, lang="zh"):
    L = REPORT_LABELS.get(lang) or REPORT_LABELS["zh"]
    topo = plan.get("topology") or {}
    cases = summary.get("cases") or []
    passed = [c for c in cases if c.get("verdict") == "pass"]
    failed = [c for c in cases if c.get("verdict") == "fail"]
    skipped = [c for c in cases if c.get("verdict") == "skip"]
    meta = plan.get("case_meta") or {}
    params = plan.get("params") or {}

    out = []
    out.append("# %s — %s" % (L["title"], plan.get("run_id", "")))
    out.append("")
    out.append("| %s | %s |" % (L["field"], L["value"]))
    out.append("|---|---|")
    out.append("| %s | %s |" % (L["time"], plan.get("started_at", "-")))
    sel = []
    if plan.get("preset"):
        sel.append("preset=%s" % plan["preset"])
        sel.append("duration=%ss" % int(params.get("duration_sec") or 0))
    if plan.get("gate"):
        sel.append("gate=%s" % plan["gate"])
    out.append("| %s | %s |" % (L["preset"], ", ".join(sel) or L["no_preset"]))
    versions = plan.get("versions") or {}
    if versions:
        uniq = sorted(set(versions.values()))
        out.append("| %s | %s |" % (L["version"], ", ".join(uniq)))
    seg_values = sorted(set(
        float((m.get("topology") or {}).get("segments_gib") or 0)
        for m in meta.values() if (m.get("topology") or {})))
    if len(seg_values) == 1:
        seg = "%.1f GiB" % seg_values[0]
    elif len(seg_values) > 1:
        seg = "per case"
    else:
        seg = "%.1f GiB" % float(topo.get("segments_gib") or 0) if topo else "-"
    if plan.get("segment_override"):
        seg += " (override %s)" % plan["segment_override"]
    out.append("| %s | %s |" % (L["segments"], seg))
    out.append("| %s | %s %d / %s %d / %s %d |" % (
        L["verdict"], L["pass"], len(passed), L["fail"], len(failed),
        L["skip"], len(skipped)))
    total_elapsed = sum(float(c.get("elapsed_sec") or 0) for c in cases)
    out.append("| %s | %.1f s |" % (L["elapsed"], total_elapsed))
    out.append("")

    out.append("## %s" % L["cases"])
    out.append("")
    out.append("| %s | %s | %s | %s | %s | %s | %s | %s |" % (
        L["id"], L["case_title"], L["desc"], L["result"], L["kv"], L["p99"],
        L["errors"], L["cost"]))
    out.append("|---|---|---|---|---|---|---|---|")
    for c in cases:
        rv = c.get("verdict")
        rounds = c.get("rounds") or []
        desc = (meta.get(c.get("id")) or {}).get("description", "")
        if rv == "skip":
            out.append("| %s | %s | %s | %s | - | - | - | - |"
                       % (c.get("id"), c.get("title", ""), desc, L["skip"]))
            continue
        kv = max([float(r.get("kv_per_sec") or 0) for r in rounds] or [0])
        p99 = max([float(r.get("max_p99_ms") or 0) for r in rounds] or [0])
        errs = {}
        for r in rounds:
            for k, v in (r.get("error_counts") or {}).items():
                errs[k] = errs.get(k, 0) + int(v)
        out.append("| %s | %s | %s | %s | %s | %.2f | %s | %s |" % (
            c.get("id"), c.get("title", ""), desc,
            L["pass"] if rv == "pass" else L["fail"],
            "{:,.0f}".format(kv), p99,
            ", ".join("%s×%s" % (k, v) for k, v in sorted(errs.items())) or L["none"],
            c.get("elapsed_sec", "-")))
    out.append("")

    out.append("## %s" % L["detail"])
    for c in cases:
        if c.get("verdict") == "skip":
            continue
        m = meta.get(c.get("id")) or {}
        out.append("")
        out.append("### %s — %s" % (
            c.get("id"), L["pass"] if c.get("verdict") == "pass" else L["fail"]))
        if m:
            out.append("")
            if m.get("description"):
                out.append("- %s: %s" % (L["desc"], m["description"]))
            case_topo = m.get("topology") or topo
            if case_topo:
                nodes_txt = (", ".join(m.get("nodes") or [])
                             or plan.get("nodes_name")
                             or plan.get("conf_name", "-"))
                out.append("- %s: %s (1 master / %d holders / %.1f GiB / %d clients)" % (
                    L["env"], nodes_txt,
                    case_topo.get("holders", 0),
                    float(case_topo.get("segments_gib") or 0),
                    case_topo.get("clients", 0)))
            out.append("- %s: %s, %s: %s" % (
                L["scene"], m.get("scenario", "-"), L["gate"],
                ", ".join(m.get("gates") or []) or "-"))
            out.append("- %s: %s" % (
                L["tag"], ", ".join(m.get("tags") or []) or "-"))
            out.append("- %s: %d (%s)" % (
                L["rounds"], len(c.get("rounds") or []), L["restarted"]))
        out.append("")
        out.append("| %s | %s | %s |" % (L["check"], L["result"], L["measured"]))
        out.append("|---|---|---|")
        for chk in c.get("checks") or []:
            out.append("| %s | %s | %s |" % (
                chk.get("type"), L["pass"] if chk.get("ok") else L["fail"],
                _fmt_check_measured(chk, L)))
        out.append("")
        out.append("| %s | %s | %s | %s | %s |" % (
            L["round"], L["lanes"], L["kv"], L["mib"], L["p99"]))
        out.append("|---|---|---|---|---|")
        for r in c.get("rounds") or []:
            out.append("| %s | %s | %s | %s | %s |" % (
                r.get("round"), r.get("lanes"),
                "{:,.0f}".format(float(r.get("kv_per_sec") or 0)),
                r.get("MiB_per_sec"), r.get("max_p99_ms")))
        out.append("")
        out.append("- %s: `%s/`" % (L["produced"], c.get("id")))
    out.append("")

    if skipped:
        out.append("## %s" % L["skipped"])
        out.append("")
        out.append("| %s | %s |" % (L["id"], L["reason"]))
        out.append("|---|---|")
        for c in skipped:
            out.append("| %s | %s |" % (c.get("id"), c.get("reason", "")))
        out.append("")

    out.append("## %s" % L["artifacts"])
    out.append("")
    out.append("- `summary.json` — machine-readable verdicts and checks")
    out.append("- `plan.json` — case snapshot, versions, nodes, per-case topology, segment override")
    return "\n".join(out) + "\n"


def write_report(run_dir, lang="zh"):
    plan_path = os.path.join(run_dir, "plan.json")
    summary_path = os.path.join(run_dir, "summary.json")
    if not (os.path.exists(plan_path) and os.path.exists(summary_path)):
        die("%s needs both plan.json and summary.json (was the run finished?)"
            % run_dir)
    with open(plan_path, encoding="utf-8") as f:
        plan = json.load(f)
    with open(summary_path, encoding="utf-8") as f:
        summary = json.load(f)
    text = render_report(plan, summary, lang)
    path = os.path.join(run_dir, "report.md")
    with open(path, "w", encoding="utf-8") as f:
        f.write(text)
    return path


def cmd_report(args):
    root = args.out
    if args.run_id:
        run_dir = os.path.join(root, args.run_id)
    else:
        if not os.path.isdir(root):
            die("no result directory: %s" % root)
        cands = [os.path.join(root, d) for d in os.listdir(root)
                 if os.path.isdir(os.path.join(root, d))]
        cands = [d for d in cands
                 if os.path.exists(os.path.join(d, "summary.json"))]
        if not cands:
            die("no finished run under %s" % root)
        run_dir = max(cands, key=os.path.getmtime)
    path = write_report(run_dir, args.lang)
    print(path)
    return 0


def probe_versions(ctx, cl):
    """Best-effort mooncake version per machine; recorded in plan.json so a report
    can state what it ran against even after the nodes are upgraded."""
    out = {}
    for node in cl.nodes.values():
        rc, txt = ctx.run(node,
                          "%s -c 'import mooncake;print(mooncake.__version__)' 2>/dev/null"
                          % ctx.python, timeout=60, retries=1)
        if rc == 0 and txt.strip():
            out[node.name] = txt.strip().splitlines()[-1].strip()
    return out


def _preset_for_run(stability_dir, args):
    """Resolve the preset and apply the 'plain run defaults to smoke' rule.

    `--gate` / `--cases` / `--tag` select cases, they do not imply the smoke
    preset's 10s budget -- using that number made a fault case end before the
    injection. Explicit --preset wins; plain `run` keeps the smoke default.
    """
    if args.preset is None:
        args.preset = "" if (args.cases or args.gate or args.tag) else "smoke"
    if not args.preset:
        return None
    preset = load_preset(stability_dir, args.preset)
    if preset is None:
        die("preset %s does not exist (%s/presets/)" % (args.preset, stability_dir))
    return preset


def cmd_run_entry(stability_dir, args):
    """Resolve selection and the single node inventory, then run each case."""
    preset = _preset_for_run(stability_dir, args)
    all_cases = load_cases(stability_dir)
    candidates, _ = select_cases(all_cases, args, preset)
    if not candidates:
        die("no cases matched the given selection")
    nodeset = load_nodeset(stability_dir, getattr(args, "nodes_file", ""))
    return cmd_run(nodeset, stability_dir, args, preset=preset,
                   all_cases=all_cases)


def cmd_run(nodeset, stability_dir, args, preset=None, all_cases=None):
    if preset is None:
        preset = _preset_for_run(stability_dir, args)

    params = {}
    if preset:
        params["duration_sec"] = preset["duration"] or 20
    if args.duration:
        params["duration_sec"] = args.duration

    if all_cases is None:
        all_cases = load_cases(stability_dir)
    cases, _ = select_cases(all_cases, args, preset)
    if not cases:
        die("no cases matched the given selection")

    for case in cases:
        if preset and case["id"] in preset["overrides"]:
            merged = dict(case["params"])
            merged.update(preset["overrides"][case["id"]])
            case["params"] = merged

    runnable, skipped = [], []
    for case in cases:
        missing = [n for n in case["nodes"] if n not in nodeset.nodes]
        if missing:
            skipped.append((case["id"],
                            "needs %s; nodes.conf has %s"
                            % (", ".join(missing),
                               ", ".join(sorted(nodeset.nodes)) or "none")))
        else:
            runnable.append(case)

    # Bind each case to its own process layout. Every runnable case gets a fresh
    # cluster built from its [proc] sections; conf only supplies the machines.
    clusters = {}
    for case in runnable:
        clusters[case["id"]] = Cluster(nodeset, case["procs"], case["id"])

    if args.segment_size:
        for case in runnable:
            cl = clusters[case["id"]]
            before = sorted(set(p.segment for p in cl.holders))
            for p in cl.holders:
                p.segment = args.segment_size
            print("segments: %s: override %s (layout: %s) -- trial run only"
                  % (case["id"], args.segment_size, ", ".join(before)))

    # The estimate is only meaningful for scenarios the driver can time-box.
    WORK_BOUNDED = ("fill", "verify_write", "metadata_smoke", "mixed_metadata",
                    "metadata_chain", "remove_perf", "replay", "shared_verify")
    timed = [x for x in runnable if x["scenario"] not in WORK_BOUNDED]
    work = [x for x in runnable if x["scenario"] in WORK_BOUNDED]
    est = 0.0
    for case in timed:
        # Every round pays for a full cluster restart on top of its runtime.
        est += len(case["rounds"] or [1]) * (as_int(params.get("duration_sec"), 20) + 30)
    est += 15.0 * len(timed)

    print("nodes  : %s (%d machine(s) / %d container(s))  access=%s"
          % (nodeset.name, len(nodeset.machines), len(nodeset.nodes),
             Ctx(args, nodeset).access))
    print("cases  : %s (%d)" % (", ".join([x["id"] for x in runnable]),
                                len(runnable)))
    for cid, why in skipped:
        print("         %s %s: %s" % (c("SKIP", C_DIM), cid, why))
    if work and timed:
        print("eta    : about %.1f min for %d timed case(s); %s bounded "
              "by object count, not duration"
              % (est / 60.0, len(timed),
                 ",".join([x["id"] for x in work])))
    elif work:
        print("eta    : not estimated: %s bounded by object count, not duration"
              % ",".join([x["id"] for x in work]))
    else:
        print("eta    : about %.1f min" % (est / 60.0))

    if args.dry_run:
        for case in runnable:
            cl = clusters[case["id"]]
            print("\n  %s  %s" % (case["id"], case["title"]))
            print("    nodes: %s" % ", ".join(case["nodes"]))
            for p in cl.procs:
                seg = ("  segment=%s" % p.segment) if p.segment not in ("", "-") else ""
                print("    - %-10s %-8s %-24s%s"
                      % (p.name, p.role, p.listen, seg))
            for round_no, entry in enumerate(case["rounds"] or [], 1):
                print("    round %d: %-14s numjobs=%d iodepth=%d (lanes=%d), "
                      "fresh cluster"
                      % (round_no, entry["name"], entry["numjobs"],
                         entry["iodepth"], entry["numjobs"] * entry["iodepth"]))
            print("    checks: %s" % ", ".join([x["type"] for x in case["checks"]]))
            if case.get("metrics"):
                print("    metrics: master /metrics sampled every %gs (incl. RSS)"
                      % case["metrics"]["interval"])
            if case.get("keyspace") == "shared":
                print("    keyspace: shared (one prefix for every client; writers run "
                      "first, reader starts after they exit)")
            if case["faults"]:
                print("    faults: %s" % " | ".join(
                    "%gs %s %s%s" % (f["at"], f["action"], f["target"],
                                     (" (%gs)" % f["duration"])
                                     if f["action"] == "stop" and f["duration"] else "")
                    for f in case["faults"]))
        for cid, why in skipped:
            print("\n  %s %s: %s" % (c("SKIP", C_DIM), cid, why))
        return 0

    run_id = args.run_id or time.strftime("%Y%m%d-%H%M%S")
    local_dir = os.path.join(args.out, run_id)
    lock = acquire_lock(args.out, run_id, sorted(nodeset.nodes))
    os.makedirs(local_dir, exist_ok=True)

    def topology(cl):
        return {
            "machines": len(cl.machines),
            "master": cl.master.listen,
            "holders": len(cl.holders),
            "clients": len(cl.clients),
            "segments_gib": round(
                sum(parse_size(p.segment) for p in cl.holders)
                / float(1024 ** 3), 2),
        }

    probe_ctx = Ctx(args, nodeset)
    plan = {
        "run_id": run_id,
        "nodes_file": nodeset.path,
        "nodes_name": nodeset.name,
        "preset": args.preset,
        "gate": args.gate or "",
        "tag": args.tag or "",
        "params": params,
        "cases": [x["id"] for x in runnable],
        "case_meta": dict((c["id"], {
            "title": c["title"], "description": c.get("description", ""),
            "tags": c["tags"], "gates": c["gates"], "scenario": c["scenario"],
            "engine": c["engine"], "keyspace": c.get("keyspace", "client"),
            "nodes": c["nodes"],
            "procs": [{"name": p.name, "role": p.role, "node": p.node.name,
                       "listen": p.listen, "segment": p.segment}
                      for p in clusters[c["id"]].procs],
            "topology": topology(clusters[c["id"]]),
            "params": c["params"], "rounds": c["rounds"], "checks": c["checks"],
        }) for c in runnable),
        "skipped": [{"id": cid, "reason": why} for cid, why in skipped],
        "faults": dict((c["id"], c["faults"]) for c in runnable if c["faults"]),
        "machines": nodeset.machines,
        "nodes": dict([(n, {"addr": v.addr, "container": v.container,
                             "repo": v.workdir})
                       for n, v in nodeset.nodes.items()]),
        "segment_override": args.segment_size or "",
        "master_args": list(args.master_args or []),
        "versions": probe_versions(probe_ctx, nodeset),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    with open(os.path.join(local_dir, "plan.json"), "w", encoding="utf-8") as f:
        json.dump(plan, f, indent=2, ensure_ascii=False)

    sel_gates = set([t.strip() for t in (args.gate or "").split(",") if t.strip()])
    if not sel_gates and preset:
        sel_gates = set(preset["gates"])
    with open(os.path.join(local_dir, "plan.preset"), "w", encoding="utf-8") as f:
        f.write("# snapshot of the cases actually selected "
                "(generated at run time, archive only)\n")
        f.write("# %s  gate=%s  preset=%s\n"
                % (time.strftime("%Y-%m-%d %H:%M:%S"),
                   ",".join(sorted(sel_gates)) or "-", args.preset or "-"))
        f.write("[preset]\n")
        f.write("cases    = %s\n" % ", ".join([x["id"] for x in runnable]))
        f.write("duration = %d\n" % as_int(params.get("duration_sec"), 20))
        for cid, why in skipped:
            f.write("# skip %s: %s\n" % (cid, why))

    for case in runnable:
        cl = clusters[case["id"]]
        seg_bytes = sum(parse_size(p.segment) for p in cl.holders)
        nr = as_int(case["params"].get("nr_objects"), 0)
        vs = as_int(case["params"].get("value_size"), 0)
        if nr and vs and seg_bytes:
            if case.get("keyspace") == "shared":
                need = nr * vs
                scope = "shared keyspace, whole cluster"
            else:
                need = nr * vs * len(cl.clients)
                scope = "%d client(s), %d obj each" % (len(cl.clients), nr)
            warn = ("  <- over segment capacity: eviction / write failures"
                    if need > seg_bytes * 0.8 else "")
            print("cap    : %s: worst dataset %.1f GiB (%d B value, %s)"
                  " / segments %.1f GiB%s"
                  % (case["id"], need / 1073741824.0, vs, scope,
                     seg_bytes / 1073741824.0, warn))

    results = []
    last_ctx = None
    try:
        print("[2/3] running cases")
        for case in runnable:
            cid = case["id"]
            cl = clusters[cid]
            ctx = Ctx(args, cl)
            last_ctx = ctx
            print("  %s %s" % (cid, case["title"]))
            if case.get("description"):
                print("      %s" % case["description"])
            print("      layout: %s" % _layout_text(cl))
            t0 = time.time()
            completed = False
            try:
                raw = run_case(ctx, case, params, run_id, local_dir,
                               master_args=args.master_args,
                               keep_remote=args.keep_remote)
                completed = True
            finally:
                # run_case collects every finished round itself. On a crash the
                # failed round's remote tree was never purged, so fetch whatever
                # exists before the next case wipes the machines.
                stop_all(ctx)
                if not completed:
                    for rd in case["rounds"] or [{"slug": "round"}]:
                        collect(ctx, run_id, local_dir, case_id=cid,
                                purge=not args.keep_remote,
                                round_slug=rd["slug"])
                ensure_clean(ctx, "%s after cleanup" % cid)
            res = evaluate(case, raw)
            res["title"] = case["title"]
            res["elapsed_sec"] = round(time.time() - t0, 1)
            results.append(res)
        for cid, why in skipped:
            results.append({"id": cid, "verdict": "skip", "reason": why,
                            "checks": [], "rounds": [],
                            "title": all_cases[cid]["title"], "elapsed_sec": 0})
    finally:
        print("[3/3] cleanup")
        if last_ctx is not None:
            stop_all(last_ctx)
            collect(last_ctx, run_id, local_dir)
        release_lock(lock, run_id)

    failed = [r["id"] for r in results if r["verdict"] == "fail"]
    skipped_ids = [r["id"] for r in results if r["verdict"] == "skip"]
    summary = {"run_id": run_id,
               "nodes_file": nodeset.path,
               "nodes_name": nodeset.name,
               "preset": args.preset,
               "params": params, "cases": results,
               "verdict": {"passed": not failed, "complete": not skipped_ids,
                           "failed": failed, "skipped": skipped_ids}}
    out = os.path.join(local_dir, "summary.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2, ensure_ascii=False)

    print()
    for r in results:
        if r["verdict"] == "skip":
            print("  %s %s  %s" % (c("SKIP", C_DIM), r["id"], r.get("reason", "")))
            continue
        mark = c("PASS", C_OK) if r["verdict"] == "pass" else c("FAIL", C_BAD)
        bad = [x for x in r["checks"] if not x["ok"]]
        print("  %s %s%s" % (mark, r["id"],
                             ("  failed=%s" % [x["type"] for x in bad]) if bad else ""))
        for x in bad:
            detail = dict([(k, v) for k, v in x.items() if k not in ("type", "ok")])
            print("        %s: %s" % (x["type"], json.dumps(detail, ensure_ascii=False)))
    print("\nsummary -> %s" % out)
    if skipped_ids:
        print("warning : %d case(s) were skipped (not run): %s"
              % (len(skipped_ids), ", ".join(skipped_ids)))
    report = write_report(local_dir, getattr(args, "lang", "zh"))
    print("report  -> %s" % report)
    if failed:
        return 1
    if skipped_ids:
        return 2
    return 0


def collect(ctx, run_id, local_dir, case_id=None, purge=False, round_slug=None):
    """Fetch artifacts from each node's container into the local dir (no shared FS).

    With purge=True a node's remote dir is deleted once everything came back --
    old runs under /tmp never vanish on their own, so not cleaning is a slow disk
    leak (until one day the master cannot start). If even one file fails to come
    back, keep the tree: better to use disk than lose the scene.
    """
    cl = ctx.cluster
    fetched = 0
    seen = set()
    dest = os.path.join(local_dir, case_id) if case_id else local_dir
    if round_slug:
        dest = os.path.join(dest, round_slug)
    os.makedirs(dest, exist_ok=True)
    for p in cl.procs:
        node = p.node
        if node.name in seen:
            continue
        seen.add(node.name)
        root = run_root(node, run_id, case_id, round_slug)
        rc, listing = ctx.run(node, "ls -1 %s 2>/dev/null" % shlex.quote(root), timeout=60)
        if rc != 0:
            continue
        lost = 0
        for name in [x.strip() for x in listing.splitlines() if x.strip()]:
            if name.endswith(".json") or name.endswith(".log") or name.endswith(".jsonl"):
                text = ctx.read(node, root + "/" + name)
                if text is None:
                    lost += 1
                    continue
                with open(os.path.join(dest, "%s-%s" % (node.name, name)),
                          "w", encoding="utf-8") as f:
                    f.write(text)
                fetched += 1
                continue
            rc2, sub = ctx.run(node, "ls -1 %s 2>/dev/null"
                               % shlex.quote(root + "/" + name), timeout=60)
            if rc2 != 0:
                continue
            for fname in [x.strip() for x in sub.splitlines() if x.strip()]:
                text = ctx.read(node, "%s/%s/%s" % (root, name, fname))
                if text is None:
                    lost += 1
                    continue
                dst = os.path.join(dest, name, "%s-%s" % (node.name, fname))
                os.makedirs(os.path.dirname(dst), exist_ok=True)
                with open(dst, "w", encoding="utf-8") as f:
                    f.write(text)
                fetched += 1
        if purge and not lost:
            ctx.run(node, "rm -rf " + shlex.quote(root), timeout=60)
    print("  artifacts %d -> %s" % (fetched, dest))


# --------------------------------------------------------------------------- main

# Installed toolkit: cases/presets come from the package data directory, both
# inside a container and in a package directory copied out to the runner host.
DEF_SUITE = package_data_dir()
DEF_OUT = out_dir()


def detach(args, stability_dir):
    """Relaunch ourselves in a new session so the parent (ssh) returns at once."""
    run_id = args.run_id or time.strftime("%Y%m%d-%H%M%S")
    out_dir = os.path.join(args.out, run_id)
    os.makedirs(out_dir, exist_ok=True)
    log_path = os.path.join(out_dir, "driver.log")

    argv = [arg for arg in sys.argv[1:] if arg != "--detach"]
    if "--run-id" not in argv:
        argv += ["--run-id", run_id]
    env = dict(os.environ)
    env["MCS_DETACHED"] = "1"
    argv0 = sys.argv[0] or ""
    if __package__:
        entry = [sys.executable, "-u", "-m", __package__ + ".mcs_ctl"]
    else:
        entry = [sys.executable, "-u", os.path.abspath(__file__)]
    cmd = entry + argv

    with open(log_path, "ab") as log:
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL, cwd=os.getcwd(),
                             start_new_session=True, env=env)
    print("started in background pid=%d run_id=%s" % (p.pid, run_id))
    print("log: %s" % log_path)
    return 0


def load_nodeset(stability_dir, nodes_file=""):
    """Load the single node inventory, or an explicit --nodes-file override."""
    cands = []
    if nodes_file:
        if os.path.isabs(nodes_file):
            cands.append(nodes_file)
        else:
            cands.extend([
                os.path.abspath(nodes_file),
                os.path.join(config_dir(), nodes_file),
                os.path.join(stability_dir, nodes_file),
            ])
    else:
        cands.append(os.path.join(config_dir(), "nodes.conf"))
        cands.append(os.path.join(stability_dir, "conf", "nodes.conf"))
    for path in cands:
        if os.path.isfile(path):
            return NodeSet(os.path.abspath(path))
    die("no node inventory at %s\n"
        "       run `mcs-ctl conf ensure --nodes ... --container ...` first"
        % (nodes_file or os.path.join(config_dir(), "nodes.conf")))


def main():
    ap = argparse.ArgumentParser(prog="mcs-ctl",
                                 description="Mooncake Store multi-node test orchestrator")
    ap.add_argument("--version", action="version",
                    version="mcs-ctl (mooncake_store_multinode_test) " + TOOLKIT_VERSION)
    ap.add_argument("--suite", default=DEF_SUITE,
                    help="directory holding cases/ and presets/ "
                         "(default: toolkit package data)")
    ap.add_argument("--nodes-file", default="",
                    help="node inventory (default: %s/nodes.conf)" % config_dir())
    ap.add_argument("--out", default=DEF_OUT,
                    help="result dir (default: %s)" % out_dir())

    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("check", help="environment health check (starts no processes)")

    p_cases = sub.add_parser("cases", help="case related")
    p_cases.add_argument("action", choices=["list"])

    p_conf = sub.add_parser("conf", help="node inventory related")
    p_conf.add_argument("action", choices=["list", "ensure"])
    p_conf.add_argument("--nodes", default="",
                        help="comma-separated machine IPs/hostnames (ensure)")
    p_conf.add_argument("--container", default="",
                        help="container name on every machine (ensure)")
    p_conf.add_argument("--repo", default="/",
                        help="working directory inside the container (ensure); "
                             "the toolkit is installed as a package, no repo needed")
    p_conf.add_argument("--access", default="ssh", choices=["ssh", "exec"])
    p_conf.add_argument("--python", default="python3")
    p_conf.add_argument("--dry-run", action="store_true")

    p_run = sub.add_parser("run", help="run one pass")
    p_run.add_argument("--preset", default=None,
                       help="name under presets/ (default: smoke; omitted when "
                            "--cases/--gate are used)")
    p_run.add_argument("--cases", default="",
                       help="comma-separated case ids; takes precedence over preset")
    p_run.add_argument("--gate", default="",
                       help="filter by gate tag (case gates field, e.g. "
                            "release / nightly)")
    p_run.add_argument("--tag", default="",
                       help="filter by functional-domain tag (case tags field, "
                            "comma-separated; valid: %s)" % ", ".join(KNOWN_TAGS))
    p_run.add_argument("--segment-size", default="",
                       help="override holder segment size for this run only "
                            "(e.g. 4GiB); conf stays untouched")
    p_run.add_argument("--duration", type=int, default=0,
                       help="override seconds per round")
    p_run.add_argument("--run-id", default="")
    p_run.add_argument("--master-args", nargs="*", default=[],
                       help="passed through to mooncake_master")
    p_run.add_argument("--dry-run", action="store_true")
    p_run.add_argument("--keep-remote", action="store_true",
                       help="keep remote /tmp artifacts (deleted by default after "
                            "a successful collect)")
    p_run.add_argument("--detach", action="store_true",
                       help="run in background (setsid); log at "
                            "<out>/<run_id>/driver.log")
    p_run.add_argument("--lang", default="zh", choices=["zh", "en"],
                       help="report language written to <out>/<run_id>/report.md")

    p_rep = sub.add_parser("report", help="render report.md for a finished run")
    p_rep.add_argument("run_id", nargs="?", default="",
                       help="run id under --out; omit to use the latest run")
    p_rep.add_argument("--lang", default="zh", choices=["zh", "en"])

    args = ap.parse_args()
    if not args.cmd:
        ap.print_help()
        return 2
    stability_dir = os.path.abspath(args.suite)

    # A long run must not die with the ssh session that started it: --detach
    # re-launches under setsid, the outer ssh returns at once and the log lands in
    # <out>/<run_id>/driver.log; just follow that log.
    if args.cmd == "run" and args.detach and not os.environ.get("MCS_DETACHED"):
        return detach(args, stability_dir)

    if args.cmd == "cases":
        return cmd_cases(stability_dir)

    if args.cmd == "conf":
        if args.action == "ensure":
            return cmd_conf_ensure(args, stability_dir)
        return cmd_conf_list(stability_dir, getattr(args, "nodes_file", ""))

    if args.cmd == "report":
        return cmd_report(args)

    if args.cmd == "run":
        return cmd_run_entry(stability_dir, args)

    if args.cmd == "check":
        return cmd_check(stability_dir, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
