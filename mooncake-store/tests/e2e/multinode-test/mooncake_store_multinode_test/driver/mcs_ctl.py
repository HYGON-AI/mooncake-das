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
import base64
import configparser
import datetime
import glob
import io
import json
import math
import os
import re
import shlex
import socket
import subprocess
import sys
import tarfile
import tempfile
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

# Same process classes as the pkill patterns above, used by the clean/stray
# probes.  Keep the character classes so pgrep never matches the probe shell
# command line itself.  Both the old script names (holder.py / store_kv_bench.py)
# and the module invocations used by this suite must be matched.
STRAY_PAT = ("[m]ooncake_master|[h]older\\.py --master|"
             "mooncake_store_multinode_test\\.runtime\\.[h]older|"
             "mooncake_store_multinode_test\\.bench\\.[s]tore_kv_bench|"
             "[s]tore_kv_bench\\.py|[m]etrics_sampler")

DEFAULT_TC = "/opt/mellanox/iproute2/sbin/tc"
DEFAULT_NET_IFACE = "eno1"
KNOWN_PROTOCOLS = ("rdma", "tcp")

# Minimum options only: jump hosts (ProxyJump) are picky about extras, and the
# rest comes from ~/.ssh/config.
# accept-new: after a node changes machine its new IP is not in known_hosts and
# BatchMode would fail outright; inside the cluster we accept new host keys so
# nobody has to ssh in by hand after a machine swap.
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
            "-o", "StrictHostKeyChecking=accept-new"]
# Cap concurrent short-lived control/data ssh calls.  Long-running workload
# processes are started separately with spawn() and do not take this slot.
_SSH_SEM = threading.Semaphore(12)
_SSH_TRANSPORT_RCS = (255, -1, 4294967295)


def _is_ssh_transport_rc(rc):
    """True for local ssh wrapper failures, not the remote command's status."""
    return rc in _SSH_TRANSPORT_RCS

# The container needs only the installed toolkit package, never a repo checkout:
# node commands are module invocations (`python3 -m mooncake_store_multinode_test...`).
try:
    from mooncake_store_multinode_test import __version__ as TOOLKIT_VERSION
except Exception:  # noqa: BLE001  (running straight from a source checkout)
    TOOLKIT_VERSION = "0.3.14"

PKG_NAME = "mooncake_store_multinode_test"


DEFAULT_CONTAINER_WORK_DIR = "/tmp/mcs-multinode-test"
DEFAULT_DRIVER_WORK_DIR = "~/multinode_test/runs"


def config_dir():
    """Writable directory for nodes.conf; MCS_CONF_DIR overrides."""
    explicit = os.environ.get("MCS_CONF_DIR")
    if explicit:
        return os.path.expanduser(explicit)
    return os.path.join(os.path.expanduser("~"), ".config",
                        "mooncake", "multinode_test")


def drive_out_dir(explicit="", nodeset=None):
    """Resolve the host result root: --out > MCS_OUT > conf > default."""
    raw = (explicit or "").strip()
    if not raw:
        raw = (os.environ.get("MCS_OUT") or "").strip()
    if raw:
        return os.path.abspath(os.path.expanduser(raw))
    if nodeset is not None:
        return nodeset.driver_work_dir
    return os.path.abspath(os.path.expanduser(DEFAULT_DRIVER_WORK_DIR))


def _normalize_container_dir(value, what="container_work_dir"):
    raw = (value or "").strip() or DEFAULT_CONTAINER_WORK_DIR
    if (not raw.startswith("/") or not _SAFE_CONF_VALUE.match(raw)
            or ".." in raw.split("/")):
        die("%s must be an absolute in-container path "
            "(allowed: letters, digits, . _ @ / : + -), got %r" % (what, value))
    return raw if raw == "/" else raw.rstrip("/")


def _expand_abs_path(value, what):
    raw = (value or "").strip()
    if not raw:
        die("%s must not be empty" % what)
    p = os.path.expanduser(raw)
    if not os.path.isabs(p):
        die("%s must be an absolute path (or start with ~), got %r"
            % (what, value))
    return os.path.normpath(p)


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


def _quote_shell_tokens(text):
    """Quote a whitespace-separated extra-args string token by token."""
    raw = str(text or "").strip()
    if not raw:
        return ""
    try:
        tokens = shlex.split(raw)
    except ValueError:
        tokens = [raw]
    return " ".join(shlex.quote(tok) for tok in tokens)


_RUN_ID_RE = re.compile(r"^[A-Za-z0-9_.-]+$")


def validate_run_id(run_id):
    if (not run_id or not _RUN_ID_RE.match(run_id)
            or ".." in run_id or run_id in (".", "..")):
        die("invalid run id %r: allowed characters are letters, digits, "
            "dot, underscore and dash, and '..' is forbidden" % run_id)
    return run_id


class CaseSetupError(RuntimeError):
    """A recoverable case setup failure (master/holder could not start)."""



_SAFE_CONF_VALUE = re.compile(r"^[A-Za-z0-9_.@/:+-]+$")


def _render_nodes_conf(nodes, container, container_work_dir,
                       driver_work_dir, access, python):
    """Render conf/nodes.conf: one machine inventory, no process layout."""
    out = [
        "# Mooncake Store multi-node test -- node inventory",
        "# Generated by `mcs-ctl conf ensure`; process layouts live in cases/*.case.",
        "",
        "[env]",
        "access             = %s" % access,
        "python             = %s" % python,
        "container          = %s" % container,
        "container_work_dir = %s" % container_work_dir,
        "driver_work_dir    = %s" % driver_work_dir,
        "",
    ]
    for i, addr in enumerate(nodes, 1):
        out.append("[node%d %s]" % (i, addr))
        out.append("container          = -")
        out.append("container_work_dir = -")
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
    raw_cwd = (getattr(args, "container_work_dir", "") or "").strip()
    raw_driver = (getattr(args, "driver_work_dir", "") or "").strip()
    if not raw_driver:
        raw_driver = DEFAULT_DRIVER_WORK_DIR
    if not re.match(r"^[A-Za-z0-9_.@~/:+-]+$", raw_driver):
        die("--driver-work-dir contains unsupported characters: %r" % raw_driver)
    if not (raw_cwd or DEFAULT_CONTAINER_WORK_DIR).startswith("/"):
        die("--container-work-dir must be an absolute in-container path")
    cwd = _normalize_container_dir(raw_cwd or DEFAULT_CONTAINER_WORK_DIR)
    expanded_driver = _expand_abs_path(raw_driver, "--driver-work-dir")

    conf_dir = config_dir()
    os.makedirs(conf_dir, exist_ok=True)
    path = os.path.join(conf_dir, "nodes.conf")
    text = _render_nodes_conf(uniq, args.container, cwd, raw_driver,
                              args.access, args.python)

    print("conf ensure: %d machine(s), container=%s, container_work_dir=%s, "
          "driver_work_dir=%s"
          % (len(uniq), args.container, cwd, raw_driver))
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
                    and all(n.container_work_dir == cwd
                            for n in ns.nodes.values())
                    and ns.driver_work_dir == expanded_driver)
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
    """One machine: how to reach it and where the container/results live.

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
        raw_cwd = (raw.get("container_work_dir") or "").strip()
        env_cwd = (env.get("container_work_dir") or "").strip()
        cwd = env_cwd if raw_cwd in ("", "-") else raw_cwd
        self.container_work_dir = _normalize_container_dir(cwd)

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
        raw_driver = (self.env.get("driver_work_dir") or "").strip() \
            or DEFAULT_DRIVER_WORK_DIR
        self.driver_work_dir = _expand_abs_path(
            raw_driver, "[env] driver_work_dir")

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
        self.initial = str(raw.get("initial", "true")).strip().lower() not in (
            "0", "false", "no", "off")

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

    def __init__(self, nodeset, raw_procs, case_id="", declared=None):
        self.nodeset = nodeset
        self.path = nodeset.path
        self.env = nodeset.env
        if declared:
            self.nodes = dict((name, nodeset.nodes[name]) for name in declared
                              if name in nodeset.nodes)
        else:
            self.nodes = nodeset.nodes
        self.suite_local = nodeset.suite_local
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
        return sorted(set(n.addr for n in self.nodes.values()))

    @property
    def clients(self):
        return [p for p in self.procs if p.role.startswith("client")]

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
        # Network faults currently installed (or partially installed) on nodes.
        # stop_all/ensure_clean use this list to remove tc qdiscs even if a
        # fault worker died or a round timed out.
        self.active_net_faults = []
        self._net_lock = threading.Lock()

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
        """Wrap a command so it runs in the target container.

        No `docker exec -w`: the container's own default WorkingDir is used, so
        images without /workspace work too. All business paths are absolute.
        """
        if not node.container:
            return cmd
        return "docker exec %s bash -lc %s" % (
            shlex.quote(node.container), shlex.quote(cmd))

    def argv(self, node, cmd):
        if self.is_local(node):
            if not node.container:
                return ["bash", "-lc", cmd]
            return ["docker", "exec", node.container, "bash", "-lc", cmd]
        if self.access == "exec":
            line = self.exec_cmd.format(
                addr=node.addr, ssh=node.ssh_host, node=node.name,
                container=node.container or "-",
                container_work_dir=node.container_work_dir,
                cmd=cmd, qcmd=shlex.quote(cmd), python=self.python)
            return shlex.split(line)
        target = "%s@%s" % (self.ssh_user, node.ssh_host) if self.ssh_user else node.ssh_host
        return ["ssh"] + SSH_OPTS + [target, self.wrap(node, cmd)]

    # ---- synchronous execution
    def _exec(self, node, cmd, timeout):
        out_f = err_f = None
        _SSH_SEM.acquire()
        try:
            # Do not use PIPE + communicate() here: on Windows a concurrent
            # subprocess can inherit the pipe write end, so the child exits
            # but communicate() blocks forever waiting for EOF.  Temp files
            # plus wait() always return when the process exits.
            out_f = tempfile.TemporaryFile(mode="w+", encoding="utf-8",
                                           errors="replace")
            err_f = tempfile.TemporaryFile(mode="w+", encoding="utf-8",
                                           errors="replace")
            p = subprocess.Popen(self.argv(node, cmd), stdout=out_f,
                                 stderr=err_f, universal_newlines=True,
                                 encoding="utf-8", errors="replace")
            timed_out = False
            try:
                p.wait(timeout=timeout)
            except subprocess.TimeoutExpired:
                timed_out = True
                try:
                    p.kill()
                except Exception:
                    pass
                try:
                    p.wait(timeout=5)
                except Exception:
                    pass
            out_f.flush()
            err_f.flush()
            out_f.seek(0)
            err_f.seek(0)
            out = out_f.read()
            err = err_f.read()
            if timed_out:
                return 124, "timeout after %ss: %s\n%s" % (
                    timeout, cmd, (out or "") + (err or ""))
            return p.returncode, (out or "") + (err or "")
        except FileNotFoundError as e:
            return 127, "%s (check ssh/docker on the driver machine)" % e
        finally:
            for f in (out_f, err_f):
                if f is not None:
                    try:
                        f.close()
                    except Exception:
                        pass
            _SSH_SEM.release()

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
        # Sentinels keep ssh warnings on stderr from corrupting file content
        # (e.g. a JSON summary) when stdout/stderr are combined by _exec.
        cmd = ("printf '__MCS_CAT_BEGIN__\\n'; cat %s; __mcs_rc=$?; "
               "printf '\\n__MCS_CAT_END__\\n'; exit $__mcs_rc"
               % shlex.quote(path))
        rc, out = self.run(node, cmd, timeout=120)
        if rc != 0 or "__MCS_CAT_BEGIN__" not in out \
                or "__MCS_CAT_END__" not in out:
            return None
        body = out.split("__MCS_CAT_BEGIN__", 1)[1].split("__MCS_CAT_END__", 1)[0]
        if body.startswith("\r\n"):
            body = body[2:]
        elif body.startswith("\n"):
            body = body[1:]
        return body


# --------------------------------------------------------------------------- cases

# Every check type evaluate() understands. Validate against it at load time: a
# missing type silently drops the whole check (the case still runs and may even
# PASS), and a typo only shows up as unknown after the run -- both too late.
KNOWN_CHECKS = (
    "zero_error",
    "max_latency",
    "key_count_ceiling",
    "eviction_rounds",
    "rss_limit",
    "error_budget",
    "capacity_drop",
    "capacity_drop_total",
    "capacity_rise",
    "capacity_recovered",
    "capacity_final",
    "throughput_scaling",
    "latency_per_lane",
    "key_count_final",
    "replica_distribution",
    "replica_audit",
    "post_fault_read",
    "no_dirty_read",
    "processing_reaped",
    "used_capacity_recovered",
    "master_alive",
    "fault_survived",
    "namespace_isolation",
    "offload_conservation",
    "offload_scale_in",
    "eviction_tiering",
    "eviction_pressure_relief",
    "post_verify",
    "lease_ttl",
    "lease_partition",
    "replica_verify",
    "session_liveness",
    "reader_activity",
    "qp_reclaim",
    "capacity_stable",
    "client_node_fairness",
    "lease_contention",
    "remote_disk_read",
    "offload_accounting",
    "scale_wave_capacity",
    "client_scale_wave",
    "wave_data_audit",
    "scale_pressure_relief",
)

# Allowed keys per check type: a typo such as `limit` instead of `limit_ms` used to
# fall back to the default threshold and quietly weaken the check.
CHECK_KEYS = {
    "zero_error": set(),
    "max_latency": {"limit_ms"},
    "key_count_ceiling": {"expect", "expect_per_gib", "expect_per_segment", "tolerance"},
    "eviction_rounds": {"min_rounds", "min_drop", "gap_sec"},
    "rss_limit": {"max_mb", "max_growth", "max_kb_per_key"},
    "error_budget": {"allow", "forbid", "max_failed_ratio",
                     "allow_writer", "allow_reader",
                     "forbid_writer", "forbid_reader",
                     "max_failed_ratio_writer",
                     "max_failed_ratio_reader",
                     "non_target_allow", "non_target_forbid",
                     "node_scope_actions",
                     "non_target_pre_sec", "non_target_grace_sec",
                     "transient_allow", "transient_actions",
                     "transient_pre_sec", "transient_grace_sec"},
    "capacity_drop": {"target", "within", "tolerance", "hold_final"},
    "capacity_drop_total": {"targets", "within", "tolerance"},
    "capacity_rise": {"target", "within", "tolerance"},
    "capacity_recovered": {"within", "tolerance", "settle_sec"},
    "capacity_final": {"expect_gib", "tolerance"},
    "throughput_scaling": {"min_speedup", "max_regression"},
    "latency_per_lane": {"max_growth"},
    "key_count_final": {"expect", "tolerance"},
    "replica_distribution": {"expect_replicas", "min_endpoints",
                             "min_share", "max_share"},
    "replica_audit": {"expect_complete", "max_processing", "max_endpoints",
                      "min_endpoints", "max_other",
                      "min_present", "max_present", "match_key_count"},
    "post_fault_read": {"expect", "allow"},
    "no_dirty_read": {"allow"},
    "processing_reaped": {"allow"},
    "used_capacity_recovered": {"within", "tolerance"},
    "master_alive": set(),
    "fault_survived": set(),
    "namespace_isolation": set(),
    "offload_conservation": {"max_final_files"},
    "offload_scale_in": {"target", "within", "tolerance", "allow",
                         "min_offloaded", "max_probe_ms"},
    "eviction_tiering": {"min_offloaded", "min_disk_only", "tolerance",
                         "min_disk_only_ratio"},
    "eviction_pressure_relief": {"target", "min_pre_evicted",
                                 "min_alloc_ratio", "pre_window_sec",
                                 "settle_sec", "max_post_rate_ratio"},
    "post_verify": {"min_verified"},
    "lease_ttl": set(),
    "lease_partition": {"allow"},
    "replica_verify": set(),
    "session_liveness": {"max_remounts", "max_suspected", "max_offline",
                         "min_active"},
    "reader_activity": {"min_probes", "min_active_sec", "max_p99_ms"},
    "qp_reclaim": {"target", "tol_ratio", "tol_abs", "settle_sec",
                   "min_cycles"},
    "capacity_stable": {"expect_gib", "tolerance"},
    "client_node_fairness": {"min_node_ratio"},
    "lease_contention": {"min_private_reject", "min_private_win"},
    "remote_disk_read": {"min_verified"},
    "offload_accounting": {"min_completed"},
    "scale_wave_capacity": {"within", "tolerance"},
    "client_scale_wave": {"initial_clients", "expected"},
    "wave_data_audit": {"min_read_success"},
    "scale_pressure_relief": {"expect_rise_gib", "within", "tolerance",
                              "pre_window_sec", "post_window_sec",
                              "min_pre_evicted", "min_alloc_ratio",
                              "max_post_rate_ratio", "settle_sec"},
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
    "verify_write", "fill", "write_perf", "mixed_rw",
    "mixed_metadata", "remove_perf", "shared_verify",
    "allocation_strategy", "namespace_isolation",
    "offload_conservation", "offload_scale_in",
    "eviction_with_offload_tiering", "lease_ttl", "replica_verify",
    "steady_rw", "write_verify_after_fault",
    "put_crash_after_rdma", "lease_network_partition",
    "byte_watermark_eviction",
    "cross_node_steady_rw", "lease_contention",
    "tiered_cross_node_read",
    "scale_wave_audit",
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
                "master_args": (r.get("master_args") or "").strip(),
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
        fault_actions = ("kill", "stop", "restart", "network_partition",
                         "network_loss", "network_delay", "scale_start",
                         "scale_stop", "grace_close")
        fault_keys = {"action", "target", "at", "at_sync", "signal", "duration",
                      "peers", "loss", "delay_ms", "jitter_ms", "iface",
                      "tc_path", "ssh_port", "barrier_wait"}
        scale_keys = {"action", "target", "at"}
        for sec in cp.sections():
            if not sec.lower().startswith("fault"):
                continue
            f = dict(cp[sec])
            unknown = set(f) - fault_keys
            if unknown:
                die("%s [%s] unknown key(s) for fault: %s (allowed: %s)"
                    % (path, sec, ", ".join(sorted(unknown)),
                       ", ".join(sorted(fault_keys))))
            action = (f.get("action") or "").strip().lower()
            if action not in fault_actions:
                die("%s [%s] action must be one of %s, got %r"
                    % (path, sec, " / ".join(fault_actions), action))
            target = (f.get("target") or "").strip()
            if not target:
                die("%s [%s] missing target (process name to inject into)" % (path, sec))
            signal = (f.get("signal") or "KILL").strip().upper()
            if action == "kill" and signal not in ("KILL", "TERM", "INT", "HUP"):
                die("%s [%s] signal supports only KILL / TERM / INT / HUP" % (path, sec))
            if action == "grace_close":
                # Bench installs a SIGUSR1 handler that stops its lanes at a
                # safe point and calls store.close() explicitly.
                signal = "USR1"
            at_sync = (f.get("at_sync") or "").strip()
            raw_at = (f.get("at") or "").strip()
            if at_sync and raw_at:
                die("%s [%s] set only one of at / at_sync (got at=%r, at_sync=%r)"
                    % (path, sec, raw_at, at_sync))
            at = parse_secs(raw_at, -1) if raw_at else -1
            if at_sync:
                at = 0.0
            elif at < 0:
                die("%s [%s] missing at (seconds into the round, e.g. 30 / 30s) "
                    "or at_sync (sync point name)" % (path, sec))
            duration = parse_secs(f.get("duration"), 0)
            if duration < 0:
                die("%s [%s] duration must be >= 0, got %r" % (path, sec, f.get("duration")))
            if action == "stop" and duration <= 0:
                die("%s [%s] action=stop requires duration > 0 (a frozen client "
                    "with duration=0 can never resume)" % (path, sec))
            barrier_wait = (f.get("barrier_wait") or "").strip().lower()
            if barrier_wait not in ("", "restore", "inject"):
                die("%s [%s] barrier_wait must be restore or inject, got %r"
                    % (path, sec, f.get("barrier_wait")))
            if barrier_wait == "inject":
                if not action.startswith("network_"):
                    die("%s [%s] barrier_wait = inject only supports "
                        "network_* actions, got %r" % (path, sec, action))
                if not at_sync:
                    die("%s [%s] barrier_wait = inject requires at_sync "
                        "(sync-triggered fault)" % (path, sec))
            entry = {
                "section": sec, "at": at, "action": action, "target": target,
                "signal": signal, "duration": duration,
            }
            if barrier_wait:
                entry["barrier_wait"] = barrier_wait
            if at_sync:
                entry["at_sync"] = at_sync
            for key in ("peers", "loss", "delay_ms", "jitter_ms", "iface",
                        "tc_path", "ssh_port"):
                if f.get(key) not in (None, ""):
                    entry[key] = f.get(key).strip()
            faults.append(entry)
        # [scale.N] is the scale-out/in timeline: normalized into the same
        # timed-event list the fault worker drives.
        for sec in cp.sections():
            if not sec.lower().startswith("scale"):
                continue
            f = dict(cp[sec])
            unknown = set(f) - scale_keys
            if unknown:
                die("%s [%s] unknown key(s) for scale: %s (allowed: %s)"
                    % (path, sec, ", ".join(sorted(unknown)),
                       ", ".join(sorted(scale_keys))))
            action = (f.get("action") or "").strip().lower()
            if action not in ("start", "stop"):
                die("%s [%s] scale action must be start / stop, got %r"
                    % (path, sec, action))
            target = (f.get("target") or "").strip()
            if not target:
                die("%s [%s] missing target (holder proc name)" % (path, sec))
            at = parse_secs(f.get("at"), -1)
            if at < 0:
                die("%s [%s] missing at (seconds into the round)" % (path, sec))
            faults.append({
                "section": sec, "at": at, "action": "scale_" + action,
                "target": target, "signal": "TERM", "duration": 0,
            })
        faults.sort(key=lambda x: (x.get("at_sync") is None,
                                   x["at"] if x.get("at") is not None else 0.0,
                                   x.get("at_sync") or ""))

        # Metric sampling: starts only when [metrics] is present; absent = no cost.
        metrics_cfg = None
        if cp.has_section("metrics"):
            m = dict(cp["metrics"])
            try:
                interval = float(m.get("interval") or 1.0)
            except ValueError:
                die("%s [metrics] interval is not a number: %r" % (path, m.get("interval")))
            try:
                settle_sec = float(m.get("settle_sec") or 0.0)
            except ValueError:
                die("%s [metrics] settle_sec is not a number: %r"
                    % (path, m.get("settle_sec")))
            if interval <= 0:
                die("%s [metrics] interval must be > 0, got %r"
                    % (path, m.get("interval")))
            if settle_sec < 0:
                die("%s [metrics] settle_sec must be >= 0, got %r"
                    % (path, m.get("settle_sec")))
            metrics_cfg = {"interval": max(0.1, interval),
                           "max_seconds": as_int(m.get("max_seconds"), 21600),
                           "settle_sec": settle_sec}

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
        protocol = (params.get("protocol") or "").strip().lower()
        if not protocol:
            die("%s: [params] protocol is required and must be explicit "
                "(valid: %s)" % (path, ", ".join(KNOWN_PROTOCOLS)))
        if protocol not in KNOWN_PROTOCOLS:
            die("%s: [params] protocol=%r is not supported (valid: %s)"
                % (path, params.get("protocol"), ", ".join(KNOWN_PROTOCOLS)))
        params = dict(params)
        params["protocol"] = protocol
        if scenario == "shared_verify" and keyspace != "shared":
            die("%s: scenario shared_verify requires keyspace = shared "
                "(scenario=%s, keyspace=%s)" % (path, scenario, keyspace))
        if scenario in ("lease_ttl", "lease_network_partition") and keyspace != "shared":
            die("%s: scenario %s requires keyspace = shared so all "
                "clients address the same keys (scenario=%s, keyspace=%s)"
                % (path, scenario, scenario, keyspace))
        shared_scenarios = ("shared_verify", "lease_ttl",
                            "lease_network_partition", "replica_verify",
                            "write_verify_after_fault", "put_crash_after_rdma",
                            "byte_watermark_eviction", "mixed_rw",
                            "offload_scale_in", "cross_node_steady_rw",
                            "lease_contention", "tiered_cross_node_read",
                            "scale_wave_audit")
        if scenario in ("replica_verify", "write_verify_after_fault",
                        "put_crash_after_rdma",
                        "byte_watermark_eviction", "cross_node_steady_rw",
                        "lease_contention", "tiered_cross_node_read",
                        "scale_wave_audit") and keyspace != "shared":
            die("%s: scenario %s requires keyspace = shared so all clients "
                "address the same keys (scenario=%s, keyspace=%s)"
                % (path, scenario, scenario, keyspace))
        if keyspace == "shared" and scenario not in shared_scenarios:
            die("%s: keyspace = shared is only supported by %s (scenario=%s)"
                % (path, ", ".join(shared_scenarios), scenario))
        if scenario in ("lease_ttl", "lease_network_partition"):
            raw_ttl = str(params.get("lease_ttl_ms") or "").strip()
            if not raw_ttl or as_int(raw_ttl, 0) <= 0:
                die("%s: scenario %s requires a positive integer "
                    "lease_ttl_ms in [params]" % (path, scenario))
        if scenario == "lease_network_partition":
            raw_part = str(params.get("lease_partition_sec") or "").strip()
            try:
                part_sec = float(raw_part) if raw_part else 0.0
            except ValueError:
                part_sec = 0.0
            if part_sec <= 0:
                die("%s: scenario lease_network_partition requires a positive "
                    "lease_partition_sec in [params]" % path)
            raw_margin = str(params.get("lease_recovery_margin_sec") or "").strip()
            if raw_margin:
                try:
                    if float(raw_margin) < 0:
                        raise ValueError
                except ValueError:
                    die("%s: lease_recovery_margin_sec must be >= 0, got %r"
                        % (path, params.get("lease_recovery_margin_sec")))
        if scenario == "put_crash_after_rdma":
            raw_phase = str(params.get("put_crash_phase") or "").strip()
            if raw_phase and raw_phase not in ("after_rdma", "mid_rdma"):
                die("%s: put_crash_phase must be after_rdma or mid_rdma, got %r"
                    % (path, raw_phase))
        if scenario in ("replica_verify", "write_verify_after_fault",
                        "put_crash_after_rdma"):
            writers = [w.strip() for w in
                       str(params.get("shared_writers") or "").split(",")
                       if w.strip()]
            if len(writers) != 1:
                die("%s: scenario %s requires exactly one writer "
                    "in shared_writers (got %r)"
                    % (path, scenario, params.get("shared_writers")))
        if scenario == "byte_watermark_eviction":
            writers = [w.strip() for w in
                       str(params.get("shared_writers") or "").split(",")
                       if w.strip()]
            if not writers:
                die("%s: scenario byte_watermark_eviction requires at least one "
                    "writer in shared_writers (got %r)"
                    % (path, params.get("shared_writers")))
            if len(set(writers)) != len(writers):
                die("%s: shared_writers contains duplicates: %r"
                    % (path, params.get("shared_writers")))
        # Master PutStart reaper timeouts (RT009): allow cases to shorten the
        # 30s/600s defaults; release must be strictly larger than discard.
        p_discard = str(params.get("put_start_discard_timeout_sec") or "").strip()
        p_release = str(params.get("put_start_release_timeout_sec") or "").strip()
        if p_discard or p_release:
            if not p_discard or not p_release:
                die("%s: set both put_start_discard_timeout_sec and "
                    "put_start_release_timeout_sec (release > discard)" % path)
            d_sec = as_int(p_discard, 0)
            r_sec = as_int(p_release, 0)
            if d_sec <= 0 or r_sec <= 0:
                die("%s: put_start_discard_timeout_sec / "
                    "put_start_release_timeout_sec must be positive integers "
                    "(got %r / %r)" % (path, p_discard, p_release))
            if r_sec <= d_sec:
                die("%s: put_start_release_timeout_sec (%d) must be larger "
                    "than put_start_discard_timeout_sec (%d)"
                    % (path, r_sec, d_sec))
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

        proc_roles = {}
        proc_initial = {}
        has_provider = False
        for pname, raw in procs:
            role = (raw.get("role") or pname.split("-")[0]).strip().lower()
            proc_roles[pname] = role
            proc_initial[pname] = str(raw.get("initial", "true")).strip().lower() not in (
                "0", "false", "no", "off")
            if role.startswith("holder"):
                try:
                    seg_bytes = parse_size(raw.get("segment") or "-")
                except (TypeError, ValueError):
                    seg_bytes = 0
                if seg_bytes <= 0:
                    die("%s [proc %s] holder segment must be a positive size, got %r"
                        % (path, pname, raw.get("segment")))
                if proc_initial[pname]:
                    has_provider = True
        if not has_provider:
            try:
                client_seg = parse_size(params.get("global_segment_size") or "0")
            except (TypeError, ValueError):
                client_seg = 0
            if client_seg <= 0:
                die("%s needs at least one holder proc or clients with a positive "
                    "global_segment_size (otherwise nothing provides storage)" % path)
        raw_seg_clients = str(params.get("segment_clients") or "").strip()
        if raw_seg_clients:
            seg_names = [x.strip() for x in raw_seg_clients.split(",") if x.strip()]
            if not seg_names:
                die("%s: segment_clients is empty" % path)
            for n in seg_names:
                if n not in proc_roles or not proc_roles[n].startswith("client"):
                    die("%s: segment_clients entry %r is not a client proc "
                        "(known clients: %s)"
                        % (path, n, ", ".join(
                            sorted(k for k, v in proc_roles.items()
                                   if v.startswith("client"))) or "-"))
            try:
                seg_bytes = parse_size(params.get("global_segment_size") or "0")
            except (TypeError, ValueError):
                seg_bytes = 0
            if seg_bytes <= 0:
                die("%s: segment_clients requires a positive "
                    "global_segment_size in [params]" % path)
        raw_seg_exclude = str(params.get("segment_exclude_nodes") or "").strip()
        if raw_seg_exclude:
            excl = [x.strip() for x in raw_seg_exclude.split(",") if x.strip()]
            if not excl:
                die("%s: segment_exclude_nodes is empty" % path)
            for n in excl:
                if n not in declared:
                    die("%s: segment_exclude_nodes entry %r is not a declared "
                        "node (known: %s)" % (path, n, ", ".join(declared)))
            try:
                seg_bytes = parse_size(params.get("global_segment_size") or "0")
            except (TypeError, ValueError):
                seg_bytes = 0
            if seg_bytes <= 0:
                die("%s: segment_exclude_nodes requires a positive "
                    "global_segment_size in [params]" % path)
        for f in faults:
            target = f["target"]
            if target not in proc_roles:
                die("%s [%s] target=%r is not a declared [proc] name (known: %s)"
                    % (path, f["section"], target,
                       ", ".join(sorted(proc_roles))))
            role = proc_roles[target]
            action = f["action"]
            if action == "restart" and role != "master":
                die("%s [%s] action=restart only supports target=master, got %r (%s)"
                    % (path, f["section"], target, role))
            if action.startswith("scale_"):
                if not (role.startswith("holder") or role.startswith("client")):
                    die("%s [%s] %s only supports a holder/client target, got %r (%s)"
                        % (path, f["section"], action, target, role))
                if action == "scale_start" and proc_initial[target]:
                    die("%s [%s] scale_start target %r must have initial=false "
                        "(otherwise it is already running)" % (path, f["section"], target))
            if action == "stop" and role.startswith("client") and f["duration"] <= 0:
                die("%s [%s] stop on client requires duration > 0"
                    % (path, f["section"]))
            if action == "grace_close" and not role.startswith("client"):
                die("%s [%s] action=grace_close only supports a client target, "
                    "got %r (%s)" % (path, f["section"], target, role))
            if f.get("at_sync"):
                allowed_points = SYNC_POINTS_BY_SCENARIO.get(scenario, ())
                if f["at_sync"] not in allowed_points:
                    die("%s [%s] at_sync=%r is not a sync point of scenario %s "
                        "(valid: %s)"
                        % (path, f["section"], f["at_sync"], scenario,
                           ", ".join(allowed_points) or "-"))
        if scenario == "offload_scale_in":
            gc = [f for f in faults if f["action"] == "grace_close"]
            if len(gc) != 1:
                die("%s: scenario offload_scale_in requires exactly one "
                    "action=grace_close fault (got %d)" % (path, len(gc)))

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

def _layout_text(cl, params=None):
    total = sum(parse_size(p.segment) for p in cl.holders)
    if not cl.holders:
        client_seg = parse_size((params or {}).get("global_segment_size") or "0")
        if client_seg > 0:
            return ("1 master(%s) / %d client(s) with own segments (%s each, %s)"
                    % (cl.master.listen, len(cl.clients), human(client_seg),
                       human(client_seg * len(cl.clients))))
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
            print("        remediation: try `ssh %s \"docker exec %s "
                  "bash -lc true\"` by hand"
                  % (node.ssh_host, node.container or "-"))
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
            cl = Cluster(nodeset, case["procs"], cid, declared=case["nodes"])
        except SystemExit:
            ok = False
            continue
        print("  %s   %-32s %s" % (c("OK", C_OK), cid,
                                   _layout_text(cl, case.get("params"))))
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
    print("%-8s%-18s%-24s%s"
          % ("NODE", "ADDRESS", "CONTAINER", "CONTAINER_WORK_DIR"))
    for name, node in ns.nodes.items():
        print("%-8s%-18s%-24s%s"
              % (name, node.addr, node.container or "-",
                 node.container_work_dir))
    print("\ndriver_work_dir: %s" % ns.driver_work_dir)
    print("file: %s" % path)
    return 0


def _case_layout_text(case):
    counts = {"master": 0, "holder": 0, "client": 0}
    seg = 0
    params = case.get("params") or {}
    raw_seg_clients = str(params.get("segment_clients") or "").strip()
    seg_clients = (set(x.strip() for x in raw_seg_clients.split(",") if x.strip())
                   if raw_seg_clients else None)
    raw_seg_exclude = str(params.get("segment_exclude_nodes") or "").strip()
    seg_exclude_nodes = (set(x.strip() for x in raw_seg_exclude.split(",")
                             if x.strip())
                         if raw_seg_exclude else set())
    client_seg = parse_size(params.get("global_segment_size") or "0")
    for pname, raw in case["procs"]:
        role = (raw.get("role") or pname.split("-")[0]).strip().lower()
        node = (raw.get("node") or "").strip().lower()
        if role == "master":
            counts["master"] += 1
        elif role.startswith("holder"):
            counts["holder"] += 1
            seg += parse_size(raw.get("segment"))
        elif role.startswith("client"):
            counts["client"] += 1
            if seg_clients is not None and pname not in seg_clients:
                continue
            if node in seg_exclude_nodes:
                continue
            seg += client_seg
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


TE_METRIC_PORT_BASE = 19100


def _te_metrics_ports(cl):
    """Deterministic per-process TE /metrics HTTP ports (127.0.0.1 only).

    Every non-master process gets its own port so one node can host several
    clients/holders; the sampler on that node scrapes each target locally and
    the driver can then attribute endpoint/QP counts to each process.
    """
    ports = {}
    idx = 0
    for p in cl.procs:
        if p.role == "master":
            continue
        if p.name in ports:
            continue
        ports[p.name] = TE_METRIC_PORT_BASE + idx
        idx += 1
    return ports


def _te_metric_env(cl, proc):
    port = _te_metrics_ports(cl).get(proc.name)
    if not port:
        return ""
    return ("MC_TE_METRIC=1 MC_TE_METRIC_HTTP_HOST=127.0.0.1 "
            "MC_TE_METRIC_HTTP_PORT=%d " % port)


def run_root(node, run_id, case_id=None, round_slug=None):
    # Under the node's container_work_dir (default /tmp/mcs-multinode-test):
    # outside the repo and independent of any shared filesystem. One level per
    # case and one per round, else the next round's master.log overwrites the
    # previous one (losing the failure scene outright).
    base = "%s/%s" % (node.container_work_dir, run_id)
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
    path = os.path.join(out_dir, ".run.lock")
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


def start_master(ctx, run_id, case_id, extra_args, round_slug=None,
                 extra_env=None):
    cl = ctx.cluster
    m = cl.master
    node = m.node
    root = run_root(node, run_id, case_id, round_slug)
    extra = " ".join(shlex.quote(str(x)) for x in (extra_args or []))
    log_path = root + "/master.log"
    env_piece = ""
    for key, val in (extra_env or {}).items():
        if str(val) != "":
            env_piece += "export %s=%s; " % (key, shlex.quote(str(val)))
    # One ssh round-trip per start: create the run dir, clear any old master,
    # launch the new one and wait for its RPC port in the same remote shell.
    # This matters on jump-host setups where every ssh handshake is expensive
    # and occasionally transiently reset.
    cmd = (
        _env_prefix(ctx, node) + env_piece +
        "mkdir -p %s; %s; sleep 0.5; "
        "BIN=moon\"\"cake_master; setsid nohup \"$BIN\" --rpc_address=%s --rpc_port=%s "
        "--enable_http_metadata_server=false --logtostderr=true %s "
        "> %s 2>&1 < /dev/null & "
        "for i in $(seq 1 120); do "
        "if timeout 0.5 bash -c '</dev/tcp/%s/%s' >/dev/null 2>&1; then "
        "echo MASTER_STARTED; exit 0; fi; sleep 0.5; done; "
        "echo MASTER_PORT_TIMEOUT; exit 7"
        % (shlex.quote(root), PKILL_MASTER, m.ip, m.port, extra,
           shlex.quote(log_path), m.ip, m.port)
    )
    rc, out = ctx.run(node, cmd, timeout=120, retries=5)
    print("  master  %-12s %s  rc=%s" % (node.name, m.listen, rc))
    if rc != 0 or "MASTER_STARTED" not in out:
        log = ctx.read(node, log_path) or ""
        print(c("  start failed, tail of master.log:", C_BAD))
        for line in log.strip().splitlines()[-15:]:
            print("    " + line)
        raise CaseSetupError("master failed to start on %s" % node.name)
    return m


def _master_capacity(ctx, cl, want=None, attempts=15, interval=2.0,
                     tolerance=None):
    """Read master_total_capacity_bytes from the master's local /metrics.

    With ``want`` set, poll until the reported capacity reaches ``want`` (within
    tolerance) or the timeout expires, returning the last value seen (or None).
    """
    last = None
    for attempt in range(attempts):
        rc, out = ctx.run(cl.master.node,
                          "curl -s 127.0.0.1:9003/metrics",
                          timeout=30, retries=1)
        if rc == 0:
            for line in out.splitlines():
                parts = line.split()
                if len(parts) == 2 and parts[0] == "master_total_capacity_bytes":
                    try:
                        val = float(parts[1])
                    except ValueError:
                        break
                    last = val
                    if want is None:
                        return val
                    tol = (float(tolerance) if tolerance is not None
                           else max(1.0, float(want) * 0.001))
                    if abs(val - float(want)) <= tol:
                        return val
                    break
        if attempt < attempts - 1:
            time.sleep(interval)
    return last


def _master_metrics_snapshot(ctx, cl):
    """Read a few master /metrics gauges at the end of a round."""
    keys = ("master_allocated_file_size_bytes",
            "master_total_file_capacity_bytes",
            "master_offload_enqueued_total",
            "master_offload_completed_total",
            "master_offload_failed_total",
            "master_offload_cancelled_total",
            "master_offload_enqueue_rejected_total",
            "master_allocated_bytes",
            "master_total_capacity_bytes",
            "master_stopping",
            "master_key_count",
            "master_client_liveness_active_clients",
            "master_client_liveness_suspected_clients",
            "master_client_liveness_offline_clients",
            "master_client_liveness_suspected_transitions_total",
            "master_client_liveness_recoveries_total",
            "master_client_liveness_offline_transitions_total",
            "master_remount_segment_requests_total",
            "master_remount_segment_failures_total",
            "master_ping_requests_total")
    snap = {}
    rc, out = ctx.run(cl.master.node, "curl -s 127.0.0.1:9003/metrics",
                      timeout=30, retries=2)
    if rc != 0:
        return snap
    for line in (out or "").splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        name = parts[0].split("{", 1)[0]
        if name not in keys:
            continue
        try:
            val = float(parts[1])
        except ValueError:
            continue
        if "{" in parts[0]:
            snap[name] = snap.get(name, 0.0) + val
        else:
            snap[name] = val
    return snap


def _master_log_liveness_summary(ctx, cl, run_id, case_id, slug,
                                 active_start=None, active_end=None,
                                 clock_offset=0.0):
    """Count liveness transition log lines in master.log for one round.

    Metrics carry the cumulative counters; the log is a second source of
    truth (and also catches a build that logs a transition without emitting
    its counter yet).  A missing log must not turn into a false PASS, but it
    also should not hide a clean metrics verdict, so availability is
    recorded alongside the counts.

    Only transitions inside [active_start, active_end] (driver epoch, shifted
    by clock_offset into master epoch) belong to the serving window.  Without
    this filter, clients that normally exit at round end are marked SUSPECTED
    by master ~10s later and look like false liveness blasts on every node.
    """
    path = run_root(cl.master.node, run_id, case_id, slug) + "/master.log"
    # Network-partition runs can make master.log grow to hundreds of MB of
    # repeated replica_not_ready warnings.  Filter on the node and only ship
    # the mount/liveness lines back instead of catting the whole file.
    cmd = (
        'f=%s; if [ ! -r "$f" ]; then echo __MCS_LOG_MISSING__; exit 3; fi; '
        'echo "__MCS_STATS__ $(wc -c < "$f") $(wc -l < "$f")"; '
        'grep -E "action=mount_segment|action=client_liveness_(suspected|offline|recovered)" '
        '"$f" || true; echo __MCS_FILTER_END__'
        % shlex.quote(path))
    try:
        rc, out = ctx.run(cl.master.node, cmd, timeout=180, retries=2)
    except Exception as exc:  # noqa: BLE001
        return {"available": False, "error": repr(exc)[:200]}
    if (rc != 0 or "__MCS_STATS__" not in out
            or "__MCS_FILTER_END__" not in out):
        return {"available": False,
                "error": ("master.log unreadable rc=%s %s"
                          % (rc, (out or "").strip()[-200:]))}
    head, rest = out.split("__MCS_STATS__", 1)
    body, _tail = rest.split("__MCS_FILTER_END__", 1)
    stats_lines = body.splitlines()
    byte_count = 0
    line_count = 0
    if stats_lines:
        parts = stats_lines[0].split()
        try:
            byte_count = int(parts[0])
            line_count = int(parts[1])
        except (IndexError, ValueError):
            pass
        lines = stats_lines[1:]
    else:
        lines = []
    ip_to_node = dict((n.addr, n.name) for n in cl.nodes.values())
    cid_to_node = {}
    for line in lines:
        if "action=mount_segment" not in line:
            continue
        m_id = re.search(r"client_id=([^,\s]+)", line)
        m_seg = re.search(r"segment_name=([^,\s]+)", line)
        if not m_id or not m_seg:
            continue
        ip = m_seg.group(1).rsplit(":", 1)[0]
        node = ip_to_node.get(ip)
        if node:
            cid_to_node.setdefault(m_id.group(1), node)
    totals = {"suspected": 0, "offline": 0, "recovered": 0}
    by_node = dict((name, {"suspected": 0, "offline": 0, "recovered": 0})
                   for name in sorted(ip_to_node.values()))
    unknown_cids = {}

    active_start_m = active_end_m = None
    parse_tz = None
    log_year = time.localtime().tm_year
    if active_start is not None and active_end is not None:
        try:
            rc_tz, out_tz = ctx.run(cl.master.node, 'date "+%Y %z"',
                                    timeout=30, retries=1)
            parts_tz = (out_tz or "").strip().split()
            if rc_tz == 0 and len(parts_tz) >= 2:
                log_year = int(parts_tz[0])
                z = parts_tz[1]
                sign = 1 if z.startswith("+") else -1
                hh = int(z[1:3])
                mm = int(z[3:5])
                parse_tz = datetime.timezone(
                    sign * datetime.timedelta(hours=hh, minutes=mm))
        except Exception:
            parse_tz = None
        active_start_m = float(active_start) + float(clock_offset or 0.0)
        active_end_m = float(active_end) + float(clock_offset or 0.0)

    line_ts_re = re.compile(
        r"^[IWEF](\d{2})(\d{2}) (\d{2}):(\d{2}):(\d{2})(?:\.(\d+))?")

    def _line_epoch(line):
        m = line_ts_re.match(line)
        if not m:
            return None
        mon, day, hh, mm, ss, frac = m.groups()
        usec = int((frac or "0").ljust(6, "0")[:6])
        try:
            return datetime.datetime(
                log_year, int(mon), int(day), int(hh), int(mm), int(ss),
                usec, tzinfo=parse_tz).timestamp()
        except (TypeError, ValueError, OverflowError):
            return None

    # A startup retry can mount a new session on the same segment endpoint
    # (same listen host:port) after killing a process whose old session had
    # already registered.  Later transitions of that superseded old session
    # are not liveness blasts of the node; ignore them once the endpoint was
    # remounted.  Transitions before a fault-recovery remount remain valid.
    superseded_at = {}
    seg_latest = {}
    for line in lines:
        if "action=mount_segment" not in line:
            continue
        m_id = re.search(r"client_id=([^,\s]+)", line)
        m_seg = re.search(r"segment_name=([^,\s]+)", line)
        if not m_id or not m_seg:
            continue
        seg = m_seg.group(1)
        cid = m_id.group(1)
        ip = seg.rsplit(":", 1)[0]
        if ip_to_node.get(ip) is None:
            continue
        mt = _line_epoch(line)
        prev = seg_latest.get(seg)
        if prev and prev != cid:
            superseded_at[prev] = mt if mt is not None else 0.0
        seg_latest[seg] = cid

    filtered_out = 0
    stale_ignored = 0
    for line in lines:
        action = None
        if "action=client_liveness_suspected" in line:
            action = "suspected"
        elif "action=client_liveness_offline" in line:
            action = "offline"
        elif "action=client_liveness_recovered" in line:
            action = "recovered"
        if action is None:
            continue
        mt = _line_epoch(line)
        if active_start_m is not None and mt is not None:
            if (mt < active_start_m - 1.0
                    or mt > active_end_m + 1.0):
                filtered_out += 1
                continue
        m_id = re.search(r"client_id=([^,\s]+)", line)
        cid = m_id.group(1) if m_id else None
        if cid in superseded_at:
            sup = superseded_at[cid]
            if mt is None or mt >= sup - 1e-3:
                stale_ignored += 1
                continue
        totals[action] += 1
        node = cid_to_node.get(cid) if cid else None
        if node is None:
            key = cid if cid else "<missing>"
            unknown_cids[key] = unknown_cids.get(key, 0) + 1
        else:
            by_node.setdefault(node, {"suspected": 0, "offline": 0,
                                       "recovered": 0})[action] += 1
    return {
        "available": True,
        "bytes": byte_count,
        "lines": line_count,
        "suspected": totals["suspected"],
        "offline": totals["offline"],
        "recovered": totals["recovered"],
        "by_node": by_node,
        "mounted_clients": len(seg_latest),
        "unknown_client_transitions": unknown_cids,
        "filtered_out": filtered_out,
        "stale_session_transitions": stale_ignored,
        "active_window": ([active_start_m, active_end_m]
                         if active_start_m is not None else None),
    }


def _holder_protocol_devices(params, proc):
    """Protocol/devices passed to both holder and bench clients.

    The suite runs every case over RDMA, so the protocol is explicit in each
    case.  For RDMA the shca NIC is the default device; cases may override it
    with ``holder_devices`` / ``device_name`` or a per-proc ``devices`` key.
    """
    params = params or {}
    protocol = (params.get("protocol") or "rdma").strip()
    dev = proc.devices if proc.devices not in ("-", "") else ""
    if not dev:
        dev = (params.get("holder_devices") or "").strip()
    if not dev:
        requested = (params.get("device_name") or "").strip()
        if requested:
            dev = requested.split(",")[0].strip()
        elif protocol == "rdma":
            dev = "shca_0"
    return protocol, dev


def _holder_offload(params, proc, root):
    params = params or {}
    enable = str(params.get("enable_ssd_offload") or "").strip().lower() in (
        "1", "true", "yes", "on")
    if not enable:
        return "", "", ""
    offload_dir = root + "/offload-" + proc.name
    env = ""
    hb = str(params.get("offload_heartbeat_interval_sec") or "").strip()
    if hb:
        env += "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=%s " % shlex.quote(hb)
    if str(params.get("offload_flush_partial_buckets") or "").strip().lower() in (
            "1", "true", "yes", "on"):
        env += "MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=true "
    arg = " --enable-ssd-offload --ssd-offload-path %s" % shlex.quote(offload_dir)
    return env, arg, offload_dir


def start_holders(ctx, run_id, case_id, round_slug=None, params=None):
    cl = ctx.cluster
    # pkills must run once per node *before* any holder on that node starts:
    # doing it inside the per-holder loop killed the holders started a moment
    # earlier (meta3 runs two per node, so only the last one survived).
    holders_to_start = [p for p in cl.holders if p.initial]
    if not holders_to_start:
        return []
    by_node = []
    grouped = {}
    for p in holders_to_start:
        entry = grouped.get(p.node.name)
        if entry is None:
            entry = (p.node, [])
            grouped[p.node.name] = entry
            by_node.append((p.node.name, entry))
        entry[1].append(p)

    def launch_node(name, node):
        procs = grouped[name][1]
        root = run_root(node, run_id, case_id, round_slug)
        mkdirs = [root]
        holder_offload = {}
        for p in procs:
            hb_env, hb_arg, off_dir = _holder_offload(params, p, root)
            holder_offload[p.name] = (hb_env, hb_arg)
            if off_dir:
                mkdirs.append(off_dir)
        pieces = [
            _env_prefix(ctx, node),
            "mkdir -p " + " ".join(shlex.quote(x) for x in mkdirs) + "; ",
            PKILL_HOLDER + "; sleep 0.2; ",
        ]
        for p in procs:
            protocol, dev_name = _holder_protocol_devices(params, p)
            dev = "--devices %s " % shlex.quote(dev_name) if dev_name else ""
            extra = _quote_shell_tokens(p.extra)
            extra_part = (" " + extra) if extra else ""
            te_env = _te_metric_env(cl, p)
            hb_env, hb_arg = holder_offload.get(p.name, ("", ""))
            log = root + "/holder-" + p.name + ".log"
            pieces.append(
                "MOD=mooncake_store_multinode_test.runtime.hol\"\"der; "
                + te_env + hb_env +
                "setsid nohup %s -m \"$MOD\" "
                "--master %s:%s --local-hostname %s "
                "--protocol %s --size %s %s%s%s "
                "> %s 2>&1 < /dev/null & "
                % (ctx.python,
                   cl.master.ip, cl.master.port, p.listen,
                   shlex.quote(protocol), shlex.quote(p.segment),
                   dev, extra_part, hb_arg, shlex.quote(log)))
            print("  holder  %-12s %s  %s  protocol=%s"
                  % (node.name, p.listen, p.segment, protocol))
        pieces.append("sleep 0.5; echo HOLDERS_STARTED")
        rc, out = ctx.run(node, "".join(pieces), timeout=90, retries=5)
        return rc, out

    calls = [(name, node) for name, (node, _procs) in by_node]

    def launch_nodes(targets):
        results, errors = _parallel_node_calls(
            ctx, launch_node, nodes=targets, with_errors=True)
        failed = []
        for name, node in targets:
            if name in errors:
                failed.append((name, "%r" % (errors[name],)))
                continue
            rc, out = results.get(name, (1, "no launch result"))
            if rc != 0 or "HOLDERS_STARTED" not in out:
                failed.append((name, "rc=%s out=%s"
                               % (rc, (out or "").strip()[-300:])))
        return failed

    def dump_logs(targets):
        def read_logs(name, node):
            root = run_root(node, run_id, case_id, round_slug)
            rc, txt = ctx.run(
                node,
                "for f in %s/holder-*.log; do echo \"=== $f\"; tail -20 \"$f\"; done"
                % shlex.quote(root), timeout=60, retries=1)
            return txt

        logs, errors = _parallel_node_calls(
            ctx, read_logs, nodes=targets, with_errors=True)
        for name, txt in logs.items():
            print(c("  holder logs on %s:" % name, C_BAD))
            for line in (txt or "").strip().splitlines()[-20:]:
                print("    " + line)
        for name, exc in errors.items():
            print(c("  holder logs on %s unavailable: %r" % (name, exc), C_BAD))

    failed = launch_nodes(calls)
    if failed:
        bad_names = set(name for name, _detail in failed)
        failed_desc = ["%s: %s" % (name, detail) for name, detail in failed]
        print("  %s holder launch failed, retrying failed node(s) once: %s"
              % (c("RETRY", C_DIM), "; ".join(failed_desc)))
        failed = launch_nodes([(name, node) for name, node in calls
                               if name in bad_names])
    if failed:
        failed_desc = ["%s: %s" % (name, detail) for name, detail in failed]
        dump_logs([(name, node) for name, node in calls
                   if name in set(n for n, _d in failed)])
        raise CaseSetupError("holder launch failed on %s"
                             % "; ".join(failed_desc))

    time.sleep(2)
    want = float(sum(parse_size(p.segment) for p in holders_to_start))
    got = _master_capacity(ctx, cl, want=want)
    mismatch = (got is None or abs(got - want) > max(1.0, want * 0.001))
    if mismatch:
        # Holder processes may exist but fail RDMA setup; pkill + relaunch all
        # initial holders once and wait for capacity to reach the target.
        print("  %s master capacity %s GiB != expected %.1f GiB, relaunching "
              "holders once" % (c("RETRY", C_DIM),
                                "unknown" if got is None
                                else "%.1f" % (got / float(1024 ** 3)),
                                want / float(1024 ** 3)))
        failed = launch_nodes(calls)
        if not failed:
            time.sleep(2)
            got = _master_capacity(ctx, cl, want=want)
            mismatch = (got is None
                        or abs(got - want) > max(1.0, want * 0.001))
        else:
            mismatch = True
    if mismatch:
        dump_logs(calls)
        if got is None:
            raise CaseSetupError(
                "master /metrics did not expose master_total_capacity_bytes; "
                "cannot verify that all holders mounted")
        raise CaseSetupError(
            "master mounted %.1f GiB of segments but the conf asks for %.1f GiB: "
            "a holder failed to mount (check holder-*.log)"
            % (got / float(1024 ** 3), want / float(1024 ** 3)))
    return holders_to_start


def _parallel_node_calls(ctx, func, nodes=None, with_errors=False):
    """Run an ssh round-trip per node concurrently.

    On a jump-host setup each ssh handshake costs a couple of seconds;
    sequential polling of every node made ``ensure_clean`` dominate short
    cases.  Each command is independent, so run one thread per node.
    """
    if nodes is None:
        nodes = list(ctx.cluster.nodes.items())
    results = {}
    errors = {}

    def worker(name, node):
        try:
            results[name] = func(name, node)
        except Exception as exc:  # noqa: BLE001
            errors[name] = exc

    threads = []
    for name, node in nodes:
        t = threading.Thread(target=worker, args=(name, node))
        t.daemon = True
        t.start()
        threads.append(t)
    for t in threads:
        t.join()
    if with_errors:
        return results, errors
    return results


def stop_all(ctx, hard=False):
    _cleanup_active_net_faults(ctx)
    flag = "-9 " if hard else ""
    # Stop by process class, not by the current case's proc list: a previous
    # case may have used different ports/processes on the same machines.
    # One combined shell command per node avoids 4 sequential ssh round-trips
    # per node.
    cmds = [
        PKILL_SAMPLER.replace("pkill ", "pkill " + flag),
        PKILL_CLIENT.replace("pkill ", "pkill " + flag),
        PKILL_HOLDER.replace("pkill ", "pkill " + flag),
        PKILL_MASTER.replace("pkill ", "pkill " + flag),
    ]
    cmd = "; ".join(cmds)
    _parallel_node_calls(ctx, lambda _name, node: ctx.run(node, cmd, timeout=90))


def _clean_probe(ctx, timeout=25):
    """Probe every case node for leftover ports/processes.

    Returns (state, problems, reason) where state is one of:
      CLEAN         - all nodes answered with the explicit clean marker
      DIRTY         - at least one node answered with explicit BUSY/STRAY markers
      PROBE_FAILED  - transport error, timeout, malformed/empty answer or a
                      worker exception; callers must not treat this as clean or
                      as proof of leftovers.
    The remote loop has its own wall-clock deadline; transport failures are
    retried per node with backoff before reporting PROBE_FAILED.
    """
    cl = ctx.cluster
    want = {}
    for p in cl.procs:
        want.setdefault(p.node.name, set()).add(p.port)

    def check(name, node):
        ports = sorted(want.get(name, set()))
        port_script = " ".join(str(p) for p in ports)
        loops = max(1, int(timeout * 2))
        # The outer ssh timeout leaves enough room for the remote deadline plus
        # one sequential port sweep; a timeout still becomes PROBE_FAILED.
        outer_timeout = timeout + 25 + max(1, len(ports))
        cmd = (
            "end=$(( $(date +%%s) + %d )); i=0; "
            "while [ $i -lt %d ] && [ $(date +%%s) -lt $end ]; do "
            "b=''; for p in %s; do "
            "(timeout 0.5 bash -c \"</dev/tcp/%s/$p\" >/dev/null 2>&1) && "
            "b=\"$b $p\"; done; "
            "s=$(pgrep -af '%s' 2>/dev/null | head -3); "
            "if [ -z \"$b\" ] && [ -z \"$s\" ]; then "
            "echo __MCS_CLEAN__; exit 0; fi; "
            "i=$((i+1)); sleep 0.5; done; "
            "echo \"__MCS_BUSY__:$b\"; "
            "if [ -n \"$s\" ]; then echo \"$s\" | while IFS= read -r line; do "
            "echo \"__MCS_STRAY__:$line\"; done; fi; exit 3"
            % (int(timeout), loops, port_script, node.addr, STRAY_PAT)
        )

        last_reason = ""
        for attempt in range(3):
            rc, out = ctx.run(node, cmd, timeout=outer_timeout, retries=1)
            clean = False
            busy = []
            stray = []
            saw_busy = False
            saw_stray = False
            for line in out.splitlines():
                st = line.strip()
                if st == "__MCS_CLEAN__":
                    clean = True
                elif st.startswith("__MCS_BUSY__:"):
                    saw_busy = True
                    busy.extend(st[len("__MCS_BUSY__:"):].strip().split())
                elif st.startswith("__MCS_STRAY__:"):
                    saw_stray = True
                    tail = st[len("__MCS_STRAY__:"):].strip()
                    if tail:
                        stray.append(tail)
            if rc == 0 and clean and not busy and not stray:
                return "CLEAN", [], ""
            if rc == 3 and (saw_busy or saw_stray) and (busy or stray):
                return "DIRTY", (busy, stray), ""
            last_reason = ("rc=%s no valid protocol marker (out=%s)"
                           % (rc, (out or "").strip()[-240:]))
            if attempt < 2:
                time.sleep(1.5 * (attempt + 1))
        return "PROBE_FAILED", [], last_reason

    results, errors = _parallel_node_calls(ctx, check, with_errors=True)
    problems = []
    probe_errors = []
    for name in sorted(cl.nodes):
        if name in errors:
            probe_errors.append("%s probe exception: %r" % (name, errors[name]))
            continue
        if name not in results:
            probe_errors.append("%s probe returned no result" % name)
            continue
        status, payload, reason = results[name]
        if status == "PROBE_FAILED":
            probe_errors.append("%s %s" % (name, reason))
        elif status == "DIRTY":
            busy, stray = payload
            if busy:
                problems.append("%s ports %s" % (name, busy))
            if stray:
                problems.append("%s procs %s" % (name, stray[:2]))
    if probe_errors:
        reason = "; ".join(probe_errors + problems)
        return "PROBE_FAILED", problems, reason
    if problems:
        return "DIRTY", problems, ""
    return "CLEAN", [], ""


def ensure_clean(ctx, label, timeout=25):
    """Confirm the environment is really empty: ports released, processes gone.

    A process does not vanish the instant it gets SIGTERM; it exits gracefully
    (a holder also runs UnmountSegment), so the remote probe polls. If the grace
    period expires, kill hard once and only then report an error. A transport
    failure (PROBE_FAILED) is retried inside the probe and reported separately:
    it is neither treated as clean nor as proof that processes remain.
    """
    _cleanup_active_net_faults(ctx)
    state, problems, reason = _clean_probe(ctx, timeout=timeout)
    if state == "CLEAN":
        return
    if state == "PROBE_FAILED":
        die("%s: cleanliness probe failed (transport/timeout, cannot verify "
            "environment): %s" % (label, reason[:600]))
    stop_all(ctx, hard=True)
    state, problems, reason = _clean_probe(ctx, timeout=10)
    if state == "CLEAN":
        return
    if state == "PROBE_FAILED":
        die("%s: cleanliness probe failed after hard cleanup: %s"
            % (label, reason[:600]))
    die("%s: leftovers remain after a hard kill (%s); "
        "refusing to continue on a dirty environment"
        % (label, "; ".join(problems[:6])))


# --------------------------------------------------------------------------- run cases

def _wait_procs(procs, timeout):
    """Wait for local ssh wrappers until deadline; return names still running."""
    deadline = time.time() + max(1.0, float(timeout))
    while True:
        pending = [e for e in procs if e[2].poll() is None]
        if not pending:
            return []
        if time.time() >= deadline:
            return [e[0].name for e in pending]
        time.sleep(0.25)


def _proc_pids(ctx, proc, timeout=30):
    """Find the pid(s) of a proc by its unique listen endpoint or role command.

    The pattern starts with a character class so pgrep does not match the bash
    running it -- that command line contains the pattern text itself.
    """
    if proc.role == "master":
        pat = ("[m]ooncake_master --rpc_address=%s --rpc_port=%s"
               % (proc.ip, proc.port))
    else:
        pat = "[l]ocal-hostname %s" % proc.listen
    rc, out = ctx.run(proc.node, "pgrep -f %s || true" % shlex.quote(pat),
                      timeout=timeout)
    return [int(x) for x in out.split() if x.strip().isdigit()]



def _scale_holder_start(ctx, proc, rctx):
    """Launch one holder on demand (scale-out)."""
    cl = rctx["cluster"]
    params = rctx["params"]
    root = run_root(proc.node, rctx["run_id"], rctx["case_id"], rctx["slug"])
    protocol, dev_name = _holder_protocol_devices(params, proc)
    dev = "--devices %s " % shlex.quote(dev_name) if dev_name else ""
    extra = _quote_shell_tokens(proc.extra)
    extra_part = (" " + extra) if extra else ""
    hb_env, hb_arg, off_dir = _holder_offload(params, proc, root)
    log_path = root + "/holder-" + proc.name + ".log"
    te_env = _te_metric_env(cl, proc)
    mkdirs = [root] + ([off_dir] if off_dir else [])
    cmd = (
        _env_prefix(ctx, proc.node) +
        "mkdir -p %s; MOD=mooncake_store_multinode_test.runtime.hol\"\"der; "
        % " ".join(shlex.quote(x) for x in mkdirs) +
        te_env + hb_env +
        ("setsid nohup %s -m \"$MOD\" --master %s:%s --local-hostname %s "
         "--protocol %s --size %s %s%s%s > %s 2>&1 < /dev/null & "
         "i=0; while [ $i -lt 60 ]; do "
         "if grep -q 'setup rc=0' %s 2>/dev/null; then echo HOLDER_READY; exit 0; fi; "
         "if grep -q 'setup rc=' %s 2>/dev/null; then echo HOLDER_FAILED; "
         "tail -20 %s; exit 1; fi; sleep 0.5; i=$((i+1)); done; "
         "echo HOLDER_TIMEOUT; exit 7"
         % (ctx.python, cl.master.ip, cl.master.port,
            proc.listen, shlex.quote(protocol), shlex.quote(proc.segment),
            dev, extra_part, hb_arg,
            shlex.quote(log_path), shlex.quote(log_path),
            shlex.quote(log_path), shlex.quote(log_path)))
    )
    rc, out = ctx.run(proc.node, cmd, timeout=90, retries=1)
    ok = rc == 0 and "HOLDER_READY" in out
    return ok, ("holder=%s protocol=%s" % (proc.listen, protocol)
                if ok else out.strip()[-300:])


def _scale_holder_stop(ctx, proc):
    pids = _proc_pids(ctx, proc)
    if not pids:
        return True, "holder already gone (%s)" % proc.listen
    cap_before = None
    try:
        cap_before = _master_capacity(ctx, ctx.cluster)
    except Exception:  # noqa: BLE001
        cap_before = None
    rc, out = ctx.run(proc.node, "kill -TERM %s"
                      % " ".join(map(str, pids)), timeout=30)
    if rc != 0:
        return False, out.strip()[:200]
    deadline = time.time() + 20
    while time.time() < deadline:
        if not _proc_pids(ctx, proc):
            break
        time.sleep(0.5)
    else:
        return False, "holder pid=%s did not exit after SIGTERM" % pids
    # A repeated scale cycle must not race the next scale_start: wait until
    # the master's capacity has observed the graceful UnmountSegment too.
    cap_detail = ""
    if cap_before is not None:
        try:
            seg = parse_size(proc.segment)
            want = max(0.0, float(cap_before) - float(seg))
            got = _master_capacity(ctx, ctx.cluster, want=want,
                                   attempts=24, interval=0.5)
            cap_detail = " capacity=%s->%s" % (
                round(float(cap_before) / float(1024 ** 3), 2),
                None if got is None else round(float(got) / float(1024 ** 3), 2))
        except Exception as exc:  # noqa: BLE001
            cap_detail = " capacity_check=%r" % (exc,)
    return True, "pid=%s TERM%s" % (pids, cap_detail)


def _grace_close_client(ctx, proc, run_id, case_id, slug):
    """SIGUSR1 a bench client and wait for its clean exit + summary file."""
    pids = _proc_pids(ctx, proc)
    if not pids:
        return False, "process not found (it may have exited)"
    rc, out = ctx.run(proc.node, "kill -USR1 %s"
                      % " ".join(map(str, pids)), timeout=30)
    if rc != 0:
        return False, "signal USR1 failed: %s" % out.strip()[:200]
    root = run_root(proc.node, run_id, case_id, slug)
    summary_path = root + "/" + proc.name + ".json"
    pat = "[l]ocal-hostname %s" % proc.listen
    cmd = (
        "i=0; while pgrep -f %s >/dev/null 2>&1 && [ $i -lt 120 ]; do "
        "sleep 0.5; i=$((i+1)); done; "
        "if pgrep -f %s >/dev/null 2>&1; then echo STILL_ALIVE; exit 3; fi; "
        "if [ -s %s ]; then echo GRACEFUL_EXIT; exit 0; fi; "
        "echo NO_SUMMARY; exit 4"
        % (shlex.quote(pat), shlex.quote(pat), shlex.quote(summary_path)))
    rc2, out2 = ctx.run(proc.node, cmd, timeout=90, retries=1)
    ok = (rc2 == 0 and "GRACEFUL_EXIT" in (out2 or ""))
    detail = ("pid=%s signal=USR1 graceful_exit=summary_present" % pids
              if ok else
              "pid=%s signal=USR1 graceful exit failed: %s"
              % (pids, (out2 or "").strip()[-200:]))
    return ok, detail


def _detect_network_iface(ctx, node):
    """Pick the control-plane interface for tc netem faults.

    Prefer the historical eno1 name, but on newer hosts the default-route
    interface can be bond1/ethX (e.g. this cluster uses bond1 and has no
    eno1).  Fall back to the interface owning the default route in
    /proc/net/route so RT011 works without per-host case edits.
    """
    rc, out = ctx.run(node, "ls /sys/class/net", timeout=30, retries=1)
    ifaces = out.split() if rc == 0 else []
    if DEFAULT_NET_IFACE in ifaces:
        return DEFAULT_NET_IFACE
    rc, out = ctx.run(node, "cat /proc/net/route", timeout=30, retries=1)
    if rc == 0:
        for line in out.splitlines()[1:]:
            cols = line.split()
            if len(cols) >= 2 and cols[1] == "00000000":
                return cols[0]
    for cand in ("bond1", "eth0", "eth1"):
        if cand in ifaces:
            return cand
    return DEFAULT_NET_IFACE


def _network_tc_path(fault, rctx=None):
    params = (rctx or {}).get("params") or {}
    return (fault.get("tc_path")
            or (params.get("network_tc_path") or "").strip()
            or DEFAULT_TC)


def _network_fault_cmd(fault, cluster, restore=False, iface=None, tc_path=None):
    tc = tc_path or fault.get("tc_path") or DEFAULT_TC
    dev = iface or fault.get("iface") or DEFAULT_NET_IFACE
    if restore:
        return ("if [ ! -x %s ]; then echo __MCS_TC_ERR__:tc-not-executable; exit 4; fi; "
                "%s qdisc del dev %s root 2>/dev/null || true; "
                "%s qdisc show dev %s 2>&1 || true"
                % (shlex.quote(tc), shlex.quote(tc), shlex.quote(dev),
                   shlex.quote(tc), shlex.quote(dev)))
    target_node = fault["_node"]
    peers = []
    raw_peers = fault.get("peers") or ""
    if raw_peers:
        peers = [p.strip() for p in raw_peers.split(",") if p.strip()]
    else:
        # Use only the case's actual nodes (Cluster.nodes is filtered by the
        # case's declared node set), not the whole nodes.conf inventory.
        peers = sorted(set(n.addr for n in cluster.nodes.values()
                           if n.addr != target_node.addr))
    action = fault["action"]
    if action == "network_partition":
        netem = "netem loss 100%"
    elif action == "network_loss":
        loss = fault.get("loss") or "30"
        if not str(loss).endswith("%"):
            loss = str(loss) + "%"
        netem = "netem loss %s" % loss
    else:
        delay = fault.get("delay_ms") or "100"
        jitter = fault.get("jitter_ms")
        netem = "netem delay %sms" % delay
        if jitter:
            netem += " %sms" % jitter
    ssh_port = str(fault.get("ssh_port") or 22)
    if not ssh_port.isdigit():
        ssh_port = "22"
    iface_ok = ("if [ ! -d %s ] && ! ip link show dev %s >/dev/null 2>&1; "
                "then echo __MCS_TC_ERR__:iface-missing; exit 4; fi"
                % (shlex.quote("/sys/class/net/" + dev), shlex.quote(dev)))
    pieces = [
        "set -e",
        "if [ ! -x %s ]; then echo __MCS_TC_ERR__:tc-not-executable; exit 4; fi"
        % shlex.quote(tc),
        iface_ok,
        "%s qdisc del dev %s root 2>/dev/null || true"
        % (shlex.quote(tc), shlex.quote(dev)),
        "%s qdisc add dev %s root handle 1: prio bands 4 priomap 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0 0"
        % (shlex.quote(tc), shlex.quote(dev)),
        "%s qdisc add dev %s parent 1:4 handle 40: %s"
        % (shlex.quote(tc), shlex.quote(dev), netem),
        # Keep the driver's ssh management path alive (port 22 bypass, band 1:1)
        "%s filter add dev %s parent 1: protocol ip prio 1 u32 "
        "match ip dport %s 0xffff flowid 1:1"
        % (shlex.quote(tc), shlex.quote(dev), ssh_port),
        "%s filter add dev %s parent 1: protocol ip prio 1 u32 "
        "match ip sport %s 0xffff flowid 1:1"
        % (shlex.quote(tc), shlex.quote(dev), ssh_port),
    ]
    for ip in peers:
        pieces.append(
            "%s filter add dev %s parent 1: protocol ip prio 2 u32 "
            "match ip dst %s/32 flowid 1:4"
            % (shlex.quote(tc), shlex.quote(dev), shlex.quote(ip)))
        pieces.append(
            "%s filter add dev %s parent 1: protocol ip prio 2 u32 "
            "match ip src %s/32 flowid 1:4"
            % (shlex.quote(tc), shlex.quote(dev), shlex.quote(ip)))
    pieces.append("echo __MCS_TC_INJECTED__")
    return "; ".join(pieces)


def _restore_network_fault(ctx, node, fault, iface=None, tc_path=None,
                           attempts=3):
    """Delete the tc root qdisc and verify it is really gone."""
    tc = tc_path or fault.get("tc_path") or DEFAULT_TC
    dev = iface or fault.get("iface") or DEFAULT_NET_IFACE
    last = ""
    for attempt in range(attempts):
        try:
            rc, out = ctx.run(
                node,
                _network_fault_cmd(fault, ctx.cluster, restore=True,
                                   iface=dev, tc_path=tc),
                timeout=180, retries=3)
            rc2, show = ctx.run(
                node,
                "%s qdisc show dev %s 2>&1 || true"
                % (shlex.quote(tc), shlex.quote(dev)),
                timeout=60, retries=3)
        except Exception as exc:  # noqa: BLE001
            rc, out, rc2, show = 1, repr(exc), 1, ""
        dirty = ("netem" in show or "prio 1:" in show
                 or "handle 40:" in show)
        if rc == 0 and rc2 == 0 and not dirty:
            return True, ""
        last = ("rc=%s/%s qdisc=%s" % (rc, rc2, (show or out).strip()[-240:]))
        if attempt < attempts - 1:
            time.sleep(1.0)
    return False, last


def _cleanup_active_net_faults(ctx):
    """Best-effort cleanup of tc qdiscs left by fault workers or crashes."""
    if not hasattr(ctx, "active_net_faults") or not hasattr(ctx, "_net_lock"):
        return
    with ctx._net_lock:
        items = list(ctx.active_net_faults)
    for item in items:
        node, fault, iface, tc_path = item
        try:
            ok, detail = _restore_network_fault(
                ctx, node, fault, iface=iface, tc_path=tc_path)
        except Exception as exc:  # noqa: BLE001
            ok, detail = False, repr(exc)
        if ok:
            with ctx._net_lock:
                try:
                    ctx.active_net_faults.remove(item)
                except ValueError:
                    pass
        else:
            print(c("  WARN network fault cleanup failed on %s: %s"
                    % (node.name, detail), C_WARN))


def _remember_net_fault(ctx, item):
    with ctx._net_lock:
        if item not in ctx.active_net_faults:
            ctx.active_net_faults.append(item)


def _forget_net_fault(ctx, item):
    with ctx._net_lock:
        try:
            ctx.active_net_faults.remove(item)
        except ValueError:
            pass


def _fault_worker(ctx, fault, round_name, by_name, stop_event, results, stopped,
                  rctx=None):
    """Inject one fault/scale event when the time comes.

    kill: send a signal once (KILL by default) and the process disappears.
    stop: freeze with SIGSTOP, then SIGCONT automatically after duration.
    restart: kill the master and start it again with the same arguments.
    network_*: install a tc filter that impairs only peer-cluster traffic.
    scale_start/scale_stop: add/remove a holder mid-round.
    """
    rctx = rctx or {}
    if stop_event.wait(fault["at"]):
        base = {"round": round_name, "action": fault["action"],
                "target": fault["target"], "at": fault["at"], "ok": False,
                "detail": "round ended before %gs; fault not injected" % fault["at"]}
        results.append(base)
        return
    base = {"round": round_name, "action": fault["action"],
            "target": fault["target"], "at": fault["at"], "ts": time.time(),
            "duration": fault.get("duration") or 0}
    if fault.get("at_sync"):
        base["at_sync"] = fault["at_sync"]
    if stop_event.is_set():
        base.update(ok=False, detail="round ended before %gs; fault not injected"
                    % fault["at"])
        results.append(base)
        return
    proc = by_name.get(fault["target"])
    if proc is None:
        base.update(ok=False, detail="no such proc in the conf")
        results.append(base)
        return

    action = fault["action"]
    if action == "scale_start":
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before scale_start")
        elif proc.role.startswith("client"):
            cb = (rctx or {}).get("client_scale_start")
            ok, detail = (cb(proc) if cb else
                          (False, "no client_scale_start callback"))
            base.update(ok=ok, detail=detail)
        else:
            ok, detail = _scale_holder_start(ctx, proc, rctx)
            base.update(ok=ok, detail=detail)
        results.append(base)
        return
    if action == "scale_stop":
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before scale_stop")
        elif proc.role.startswith("client"):
            cb = (rctx or {}).get("client_scale_stop")
            ok, detail = (cb(proc) if cb else
                          (False, "no client_scale_stop callback"))
            base.update(ok=ok, detail=detail)
        else:
            ok, detail = _scale_holder_stop(ctx, proc)
            base.update(ok=ok, detail=detail)
        results.append(base)
        return

    if action.startswith("network_"):
        fault = dict(fault)
        fault["_node"] = proc.node
        params = rctx.get("params") or {}
        explicit_iface = (fault.get("iface")
                          or (params.get("network_iface") or "").strip())
        iface = (explicit_iface if explicit_iface
                 else _detect_network_iface(ctx, proc.node))
        tc_path = _network_tc_path(fault, rctx=rctx)
        item = (proc.node, fault, iface, tc_path)
        injected_ev = fault.get("_injected_event")
        rc, out = ctx.run(
            proc.node,
            _network_fault_cmd(fault, rctx["cluster"], iface=iface,
                               tc_path=tc_path),
            timeout=180, retries=3)
        if rc != 0 or "__MCS_TC_INJECTED__" not in out:
            # Partial tc configuration may already be active: roll it back.
            rb_ok, rb_detail = _restore_network_fault(
                ctx, proc.node, fault, iface=iface, tc_path=tc_path,
                attempts=2)
            if not rb_ok:
                _remember_net_fault(ctx, item)
            base.update(
                ok=False,
                detail="tc inject failed: %s; rollback=%s %s"
                       % ((out or "").strip()[-240:],
                          "ok" if rb_ok else "FAILED", rb_detail))
            if injected_ev is not None:
                injected_ev.set()
            results.append(base)
            return
        _remember_net_fault(ctx, item)
        base["ts"] = time.time()
        dur = fault.get("duration") or 0
        # A sync fault with barrier_wait = inject releases the barrier once
        # the qdisc is really installed, while this worker keeps the partition
        # active for `duration` and restores it afterwards.
        if injected_ev is not None:
            injected_ev.set()
        # Always restore: even if the round ends while the fault is active.
        if dur > 0:
            stop_event.wait(dur)
        else:
            time.sleep(0.5)
        r_ok, r_detail = _restore_network_fault(
            ctx, proc.node, fault, iface=iface, tc_path=tc_path, attempts=2)
        if r_ok:
            _forget_net_fault(ctx, item)
            base.update(ok=True, detail="node=%s iface=%s %s for %ss" % (
                proc.node.name, iface, action, int(dur)))
        else:
            base.update(ok=False, detail="tc restore failed: %s" % r_detail)
        # fault_survived: network faults must not kill the target process.
        # Check after the qdisc is restored so the ssh path is usable again.
        try:
            after_pids = _proc_pids(ctx, proc, timeout=90)
        except Exception:  # noqa: BLE001
            after_pids = []
        base["alive_after"] = bool(after_pids)
        if after_pids:
            base["alive_pids"] = after_pids
        results.append(base)
        return

    if action == "restart":
        pids = _proc_pids(ctx, proc)
        if proc.role != "master":
            base.update(ok=False, detail="restart only supports the master proc")
            results.append(base)
            return
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before restart")
            results.append(base)
            return
        if pids:
            ctx.run(proc.node, "kill -KILL %s" % " ".join(map(str, pids)),
                    timeout=30)
        time.sleep(1.0)
        try:
            if stop_event.is_set():
                base.update(ok=False,
                            detail="round ended during restart; master not relaunched")
                results.append(base)
                return
            start_master(ctx, rctx["run_id"], rctx["case_id"],
                         rctx.get("master_args") or [],
                         round_slug=rctx.get("slug"),
                         extra_env=rctx.get("master_env"))
            base["ts"] = time.time()
            base.update(ok=True, detail="master killed pid=%s and restarted" % pids)
        except (SystemExit, CaseSetupError):
            base.update(ok=False, detail="master restart failed")
        results.append(base)
        return

    pids = _proc_pids(ctx, proc)
    if not pids:
        base.update(ok=False, detail="process not found (it may have exited)")
        results.append(base)
        return

    if action == "grace_close":
        # Ask the bench to stop its lanes and call store.close() explicitly;
        # never SIGKILL. Wait for the process to exit cleanly and leave a
        # valid summary on disk so a signal that killed the bench by accident
        # (missing handler) cannot be mistaken for a graceful close.
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before grace_close")
            results.append(base)
            return
        rc, out = ctx.run(proc.node, "kill -USR1 %s"
                          % " ".join(map(str, pids)), timeout=30)
        if rc != 0:
            base.update(ok=False,
                        detail="signal USR1 failed: %s" % out.strip()[:200])
            results.append(base)
            return
        base["ts"] = time.time()
        root = run_root(proc.node, rctx["run_id"], rctx["case_id"],
                        rctx.get("slug"))
        summary_path = root + "/" + proc.name + ".json"
        pat = "[l]ocal-hostname %s" % proc.listen
        cmd = (
            "i=0; while pgrep -f %s >/dev/null 2>&1 && [ $i -lt 60 ]; do "
            "sleep 0.5; i=$((i+1)); done; "
            "if pgrep -f %s >/dev/null 2>&1; then echo STILL_ALIVE; exit 3; fi; "
            "if [ -s %s ]; then echo GRACEFUL_EXIT; exit 0; fi; "
            "echo NO_SUMMARY; exit 4"
            % (shlex.quote(pat), shlex.quote(pat), shlex.quote(summary_path)))
        rc2, out2 = ctx.run(proc.node, cmd, timeout=60, retries=1)
        ok = (rc2 == 0 and "GRACEFUL_EXIT" in (out2 or ""))
        if ok:
            detail = ("pid=%s signal=USR1 graceful_exit=summary_present"
                      % pids)
        else:
            detail = ("pid=%s signal=USR1 graceful exit failed: %s"
                      % (pids, (out2 or "").strip()[-200:]))
        base.update(ok=ok, detail=detail)
        results.append(base)
        return

    if action == "kill":
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before kill")
            results.append(base)
            return
        rc, out = ctx.run(proc.node, "kill -%s %s"
                          % (fault["signal"], " ".join(map(str, pids))), timeout=30)
        if rc == 0:
            base["ts"] = time.time()
        base.update(ok=(rc == 0),
                    detail=("pid=%s signal=%s" % (pids, fault["signal"])) if rc == 0
                    else out.strip()[:200])
        results.append(base)
        return

    if action == "stop":
        if stop_event.is_set():
            base.update(ok=False, detail="round ended before stop")
            results.append(base)
            return
        rc, out = ctx.run(proc.node, "kill -STOP %s" % " ".join(map(str, pids)),
                          timeout=30)
        if rc != 0:
            base.update(ok=False, detail=out.strip()[:200])
            results.append(base)
            return
        base["ts"] = time.time()
        stopped.extend((proc.node, pid) for pid in pids)
        if fault["duration"] > 0 and not stop_event.wait(fault["duration"]):
            ctx.run(proc.node, "kill -CONT %s" % " ".join(map(str, pids)),
                    timeout=30)
            for item in list(stopped):
                if item[0] is proc.node and item[1] in pids:
                    try:
                        stopped.remove(item)
                    except ValueError:
                        pass
            base.update(ok=True,
                        detail="pid=%s STOP %ss" % (pids, int(fault["duration"])))
        else:
            base.update(ok=True, detail="pid=%s STOP (not resumed before round end; "
                                        "cleanup handles it)" % pids)
        results.append(base)
        return

    base.update(ok=False, detail="unsupported action %s" % action)
    results.append(base)


def _fault_worker_sync(ctx, fault, round_name, by_name, stop_event, results,
                       stopped, rctx, job):
    """Fault worker for a sync-triggered fault (at_sync).

    The coordinator sets job['trigger'] once every client reached the named
    barrier point, and waits for job['done'] before releasing the barrier, so
    the fault is guaranteed to happen after the pre-fault phase and before the
    post-fault phase starts.
    """
    point = fault.get("at_sync")
    try:
        while not job["trigger"].wait(0.1):
            if stop_event.is_set():
                results.append({
                    "round": round_name, "action": fault["action"],
                    "target": fault["target"], "at": 0.0,
                    "at_sync": point, "ts": time.time(),
                    "duration": fault.get("duration") or 0, "ok": False,
                    "detail": "round ended before sync point %s" % point,
                })
                return
        if job.get("cancelled"):
            results.append({
                "round": round_name, "action": fault["action"],
                "target": fault["target"], "at": 0.0,
                "at_sync": point, "ts": time.time(),
                "duration": fault.get("duration") or 0, "ok": False,
                "detail": "sync point %s aborted before fault injection" % point,
            })
            return
        barrier = job.get("barrier")
        if barrier is not None:
            try:
                barrier.wait(timeout=15.0)
            except threading.BrokenBarrierError:
                pass
        f2 = dict(fault)
        f2["at"] = 0.0
        if f2.get("barrier_wait") == "inject" and f2["action"].startswith("network_"):
            # Release the barrier once the tc qdisc is installed instead of
            # waiting for the whole partition duration. The worker continues in
            # the background, restores the qdisc at duration end and appends its
            # result; run_case joins these threads before collecting faults.
            injected = threading.Event()
            f2["_injected_event"] = injected

            def _run_bg():
                try:
                    _fault_worker(ctx, f2, round_name, by_name, stop_event,
                                  results, stopped, rctx)
                finally:
                    injected.set()

            bg = threading.Thread(target=_run_bg, daemon=True)
            rctx.setdefault("bg_fault_threads", []).append(bg)
            bg.start()
            deadline = time.time() + 180.0
            while not injected.wait(0.1):
                if stop_event.is_set() or time.time() >= deadline:
                    break
            return
        _fault_worker(ctx, f2, round_name, by_name, stop_event, results,
                      stopped, rctx)
    finally:
        job["done"].set()


def _resume_stopped(ctx, stopped):
    """Safety net: every frozen process must be resumed when the round ends,
    otherwise the next case sees a zombie.  Verify the pid still exists before
    signalling and remove entries once handled."""
    items = list(stopped)
    for node, pid in items:
        try:
            ctx.run(node,
                    "if kill -0 %d 2>/dev/null; then kill -CONT %d 2>/dev/null || true; fi"
                    % (pid, pid), timeout=30, retries=1)
        except Exception:  # noqa: BLE001
            pass
        try:
            stopped.remove((node, pid))
        except ValueError:
            pass


# Scenario-internal cross-node sync points. Keep in sync with the bench map
# SYNC_POINTS_BY_SCENARIO (bench/store_kv_bench.py). This is deliberately a
# private map: case files never configure barriers. Sync is enabled only for
# multi-client rounds of these scenarios.
SYNC_POINTS_BY_SCENARIO = {
    "remove_perf": ("start", "remove_start"),
    "mixed_metadata": ("start",),
    "mixed_rw": ("start",),
    "namespace_isolation": ("start", "written"),
    "offload_conservation": ("start", "written", "removed_one",
                             "before_remove_all", "after_remove_all"),
    "offload_scale_in": ("start", "offloaded", "running"),
    "eviction_with_offload_tiering": ("start", "written", "verified"),
    "steady_rw": ("start", "done"),
    "write_perf": ("start",),
    "allocation_strategy": ("start",),
    "lease_ttl": ("start", "basic_written", "basic_done", "expire_written"),
    "lease_network_partition": ("start", "key_written", "lease_acquired",
                                "lease_removed"),
    "replica_verify": ("start", "written"),
    "write_verify_after_fault": ("start", "written"),
    "put_crash_after_rdma": ("start", "during_rdma", "after_rdma"),
    "byte_watermark_eviction": ("start",),
    "cross_node_steady_rw": ("start", "warmed"),
    "lease_contention": ("start", "prefilled"),
    "tiered_cross_node_read": ("start", "done"),
    "scale_wave_audit": ("start", "warmed"),
}
SYNC_TIMEOUT_SEC = 600


def _write_barrier_marker(ctx, point, clients_meta, suffix, attempts=5):
    """Create `<point>.<suffix>` on every client node (go or abort).

    Returns a list of "node:error" strings for nodes where the marker could
    not be created.  A transient ssh failure on one node used to be ignored
    while the coordinator still printed "released", leaving that node's client
    stuck at the barrier until its 120s timeout.
    """
    targets = {}
    for p, _proc, root in clients_meta:
        targets[(p.node.name, root)] = p.node
    threads = []
    failures = []
    lock = threading.Lock()

    def touch(node, root):
        path = "%s/%s.%s" % (root.rstrip("/"), point, suffix)
        cmd = "mkdir -p %s && : > %s" % (
            shlex.quote(root), shlex.quote(path))
        last = ""
        rc = None
        for attempt in range(attempts):
            try:
                rc, out = ctx.run(node, cmd, timeout=180, retries=2)
            except Exception as exc:  # noqa: BLE001
                rc, out = 255, repr(exc)
            if rc == 0:
                return
            last = (out or "").strip()[-200:]
            time.sleep(min(5.0, 1.0 * (attempt + 1)))
        with lock:
            failures.append("%s:rc=%s:%s"
                            % (node.name, rc, last or "write failed"))

    for (_name, root), node in targets.items():
        t = threading.Thread(target=touch, args=(node, root))
        t.daemon = True
        t.start()
        threads.append(t)
    deadline = time.time() + 300
    for t in threads:
        t.join(timeout=max(0.1, deadline - time.time()))
        if t.is_alive():
            with lock:
                failures.append("timeout waiting for marker writer thread")
    return failures


def _barrier_coordinator(ctx, points, clients_meta, stop_event, timeout_sec,
                         sync_faults=None, point_timeouts=None,
                         release_ts=None):
    """Gate scenario-internal cross-node phase barriers.

    Files live in each node's local run directory (no shared disk): bench
    writes `<point>.ready.<client>` and waits for `<point>.go` (or aborts on
    `<point>.abort`); the driver watches ready files over ssh and releases all
    nodes together. If a client fails before reaching the point the driver
    writes `<point>.abort`, so peers fail fast and never run the protected
    phase without that client.

    Faults declared with `at_sync = <point>` are triggered after every client
    is ready at that point and before `go` is written; the barrier release
    waits for those fault workers to finish, so the caller's pre-fault and
    post-fault phases are strictly ordered.
    """
    sync_faults = sync_faults or {}
    point_timeouts = point_timeouts or {}
    if release_ts is None:
        release_ts = {}

    def cancel_jobs(start_point):
        for idx in range(points.index(start_point), len(points)):
            for job in sync_faults.get(points[idx], []):
                job["cancelled"] = True
                job["trigger"].set()

    for point in points:
        if stop_event.is_set():
            return
        point_timeout = float(point_timeouts.get(point, timeout_sec))
        results = {}
        threads = []

        # Group by node: one ssh poll waits for every client marker on that
        # node.  This uses <=10 concurrent ssh sessions instead of one per
        # client (100+), which avoids Windows OpenSSH/control-channel hangs
        # and is much lighter on the login/proxy path.
        groups = {}
        for p, _proc, root in clients_meta:
            key = (p.node.name, root.rstrip("/"))
            if key not in groups:
                groups[key] = {"node": p.node, "root": root.rstrip("/"),
                               "names": []}
            groups[key]["names"].append(p.name)

        def watch(key, group, point=point):
            node = group["node"]
            root = group["root"]
            ready_files = ["%s/%s.ready.%s" % (root, point, name)
                           for name in group["names"]]
            checks = " ".join(shlex.quote(f) for f in ready_files)
            abort = shlex.quote("%s/%s.abort" % (root, point))
            # Short batches (about 15s each) so a stuck local ssh transport
            # is killed by ctx.run timeout and retried instead of freezing
            # the whole round.
            loops = 150
            # 0 = all ready, 2 = aborted, 1 = batch timeout
            cmd = ("i=0; while [ $i -lt %d ]; do "
                   "miss=0; for f in %s; do [ -f \"$f\" ] || { miss=1; break; }; done; "
                   "[ $miss -eq 0 ] && exit 0; "
                   "[ -f %s ] && exit 2; "
                   "sleep 0.1; i=$((i+1)); done; exit 1"
                   % (loops, checks, abort))
            deadline = time.time() + point_timeout
            ok = False
            while time.time() < deadline:
                rc, _out = ctx.run(node, cmd, timeout=25, retries=1)
                if rc == 0:
                    ok = True
                    break
                if rc == 2:
                    break
                time.sleep(0.5)
            results[key] = ok

        for key, group in groups.items():
            t = threading.Thread(target=watch, args=(key, group))
            t.daemon = True
            t.start()
            threads.append(t)
        aborted = False
        deadline = time.time() + point_timeout + 30
        while any(t.is_alive() for t in threads):
            if stop_event.is_set():
                aborted = True
                break
            # A client that already exited can never reach this barrier point.
            if any(proc.poll() is not None for _p, proc, _root in clients_meta):
                aborted = True
                break
            if time.time() >= deadline:
                aborted = True
                break
            time.sleep(0.2)
        all_ready = all(results.get((p.node.name, root.rstrip("/")))
                        for p, _proc, root in clients_meta)
        if aborted or not all_ready:
            # Abort instead of releasing: peers must fail with an explicit
            # barrier error rather than pretending the gate succeeded.  Abort
            # this point and every remaining point so peers that already
            # passed this gate fail fast at the next one.
            cancel_jobs(point)
            for pnt in points[points.index(point):]:
                fails = _write_barrier_marker(ctx, pnt, clients_meta, "abort")
                if fails:
                    print("    sync     %-12s abort-write FAILED: %s"
                          % (pnt, ", ".join(fails)))
            print("    sync     %-12s aborted" % point)
            return
        jobs = sync_faults.get(point) or []
        if jobs:
            print("    sync     %-12s triggering %d sync fault(s)"
                  % (point, len(jobs)))
            for job in jobs:
                job["trigger"].set()
            deadline = time.time() + timeout_sec
            for job in jobs:
                while not job["done"].wait(0.2):
                    if stop_event.is_set() or time.time() >= deadline:
                        break
            print("    sync     %-12s sync fault(s) done" % point)
        go_failed = _write_barrier_marker(ctx, point, clients_meta, "go")
        if go_failed:
            print("    sync     %-12s go-write FAILED: %s; aborting"
                  % (point, ", ".join(go_failed)))
            cancel_jobs(point)
            for pnt in points[points.index(point):]:
                _write_barrier_marker(ctx, pnt, clients_meta, "abort")
            return
        release_ts[point] = time.time()
        print("    sync     %-12s released (%d clients ready)"
              % (point, len(clients_meta)))


def _master_arg_key(token):
    """Flag name used to decide whether a round override replaces a case flag."""
    if not token.startswith("-"):
        return None
    body = token.lstrip("-")
    has_eq = "=" in body
    name = body.split("=", 1)[0]
    if not has_eq and name.startswith("no") and len(name) > 2:
        # gflags boolean negation: --noenable_offload == --enable_offload=false
        return name[2:]
    return name


def _merge_master_args(base_tokens, override_tokens):
    """Replace matching flags in base_tokens with override_tokens.

    A round-level `master_args` is an override layered on the case-level
    `master_args`: flags it names replace the case value (so [round-2] can set
    --offload_on_evict=true while the case keeps common flags such as
    --enable_offload=true); other flags are preserved and appended.
    """
    def groups(tokens):
        out = []
        i = 0
        while i < len(tokens):
            tok = tokens[i]
            if tok.startswith("-"):
                if "=" not in tok and i + 1 < len(tokens) and not tokens[i + 1].startswith("-"):
                    out.append([tok, tokens[i + 1]])
                    i += 2
                else:
                    out.append([tok])
                    i += 1
            else:
                out.append([tok])
                i += 1
        return out

    override_groups = groups(list(override_tokens or []))
    override_keys = set()
    for grp in override_groups:
        key = _master_arg_key(grp[0])
        if key:
            override_keys.add(key)
    merged = [grp for grp in groups(list(base_tokens or []))
              if _master_arg_key(grp[0]) not in override_keys]
    merged.extend(override_groups)
    return [tok for grp in merged for tok in grp]


def _master_flag_bool(args, flag_name, default=False):
    """Last value of a gflags-style boolean flag in a token list."""
    value = default
    for tok in args or []:
        body = tok.lstrip("-")
        if tok.startswith("--no") and body[2:] == flag_name:
            value = False
        elif body.split("=", 1)[0] == flag_name:
            if "=" in body:
                raw = body.split("=", 1)[1].strip().lower()
                value = raw in ("1", "true", "yes", "on")
            else:
                value = True
    return value


def run_case(ctx, case, params, run_id, local_dir=None, master_args=None,
             keep_remote=False, duration_override=None):
    """Run every [round-*] of one case, each on a freshly restarted cluster.

    A round is the unit of isolation: stop everything, wipe the remote run tree,
    start master + holders, run the bench clients, stop, collect. There is no
    repeat knob -- if the same configuration must run twice, write two rounds.
    """
    cl = ctx.cluster
    master = cl.master
    all_clients = cl.clients
    clients = [p for p in all_clients if getattr(p, "initial", True)]
    cparams = dict(params)
    # Case (and preset override) parameters win over the run-level defaults;
    # otherwise a per-case duration_sec was silently replaced by the preset value.
    cparams.update(case["params"])
    # An explicit CLI --duration is the highest-priority override.
    if duration_override:
        cparams["duration_sec"] = duration_override
    # Cross-node phase sync is a scenario-internal behavior; case files never
    # configure it. Enable it only for multi-client rounds of scenarios listed
    # in the private map, so nodes really overlap instead of one node's client
    # finishing before the next node's client starts.
    sync_points = SYNC_POINTS_BY_SCENARIO.get(case["scenario"], ())
    if case["scenario"] == "put_crash_after_rdma":
        # The scenario map lists both pre-PutEnd barrier variants; a round
        # uses exactly one of them depending on put_crash_phase.
        if str(cparams.get("put_crash_phase") or "after_rdma").strip() == "mid_rdma":
            sync_points = ("start", "during_rdma")
        else:
            sync_points = ("start", "after_rdma")
    if len(clients) <= 1:
        sync_points = ()
    sync_timeout_sec = SYNC_TIMEOUT_SEC

    # Fault victims are excluded from metric aggregation: they were killed or
    # frozen, so their numbers say nothing about throughput.
    # The target may be a client or a holder -- holder.py handles SIGTERM
    # (close -> UnmountSegment), so "kill holder TERM" is a true graceful unmount;
    # a bench client has no handler, where TERM equals a hard kill.
    faults = case.get("faults") or []
    by_name = dict((p.name, p) for p in cl.procs)
    unknown = sorted(set(f["target"] for f in faults) - set(by_name))
    if unknown:
        die("%s has [fault] entries pointing at unknown processes: %s "
            "(the conf only has %s)"
            % (case["id"], ", ".join(unknown), ", ".join(sorted(by_name))))
    # Victims are killed/frozen and excluded from aggregation. A grace_close
    # target exits cleanly with a valid summary, so keep it in the metrics.
    victims = set(f["target"] for f in faults
                  if f["action"] not in (
                      "grace_close", "scale_start", "scale_stop"))
    # lease_network_partition: the network-partitioned client is still a live
    # bench process; keep it out of throughput/error aggregation (victim rules)
    # but read its summary so lease_partition can judge its post-recovery read.
    collect_victim_summary = case["scenario"] == "lease_network_partition"
    survivors = [p for p in clients if p.name not in victims]
    if faults and not survivors:
        die("%s sets faults, but the victims cover every client; no survivor "
            "left to judge" % case["id"])
    fault_log = []

    rounds_cfg = case["rounds"] or [{"section": "round", "name": "default",
                                     "slug": "round", "numjobs": 1,
                                     "iodepth": 1, "master_args": ""}]
    duration = as_int(cparams.get("duration_sec"), 20)
    if case["scenario"] in ("mixed_rw", "steady_rw"):
        default_round_max = duration + 300
    else:
        default_round_max = 21600
    round_max = as_int(cparams.get("round_timeout_sec"), 0) or default_round_max
    metrics_cfg = case.get("metrics")
    needs_liveness_log = any(
        (chk.get("type") or "").strip() == "session_liveness"
        for chk in (case.get("checks") or []))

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

    raw_seg_clients = str(cparams.get("segment_clients") or "").strip()
    segment_clients = (set(x.strip() for x in raw_seg_clients.split(",")
                           if x.strip())
                       if raw_seg_clients else None)
    raw_seg_exclude = str(cparams.get("segment_exclude_nodes") or "").strip()
    segment_exclude_nodes = (set(x.strip() for x in raw_seg_exclude.split(",")
                                 if x.strip())
                             if raw_seg_exclude else set())

    def client_segment_bytes(proc):
        """Mounted segment bytes for one proc.

        By default every client mounts params.global_segment_size (existing
        cases). With segment_clients = client-3 only the listed clients mount
        it; all other clients get 0 (RT012: only client-3 owns 8GiB).
        segment_exclude_nodes lets whole nodes run client-only / holder-only
        without enumerating clients (the excluded clients mount no segment,
        register no liveness record and contribute no capacity).
        """
        if not proc.role.startswith("client"):
            return parse_size(proc.segment)
        if segment_clients is not None and proc.name not in segment_clients:
            return 0
        if proc.node.name in segment_exclude_nodes:
            return 0
        return parse_size(cparams.get("global_segment_size", 0))

    shared = (case.get("keyspace") or "client") == "shared"
    shared_verify = case["scenario"] == "shared_verify"
    if shared_verify and not shared:
        # A typo in `keyspace` used to degrade this into "everyone writes, nobody
        # reads" and still PASS; refuse to start instead.
        die("%s: scenario shared_verify requires keyspace = shared (got %r)"
            % (case["id"], case.get("keyspace")))
    shared_roles = {}
    shared_total = 0
    shared_starts = {}
    shared_span = 0
    offload_closing = None
    if case["scenario"] == "offload_scale_in":
        gc_targets = [f["target"] for f in faults
                      if f["action"] == "grace_close"]
        if gc_targets:
            offload_closing = gc_targets[0]
    if shared_verify:
        if sync_points:
            die("%s: keyspace = shared run cannot use scenario-internal "
                "cross-node sync (the shared run is already two-phase: write "
                "then read)" % case["id"])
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
    elif shared and case["scenario"] == "mixed_rw":
        # RT010: all three clients use one key prefix but disjoint id ranges so
        # the surviving client can audit every key after one client closed.
        nr = as_int(cparams.get("nr_objects"), 0)
        if nr <= 0:
            die("%s: shared mixed_rw requires nr_objects > 0" % case["id"])
        raw_prepare = cparams.get("prepare_objects")
        prepare_budget = (as_int(raw_prepare, 0)
                          if str(raw_prepare or "").strip() else 50000)
        if prepare_budget <= 0:
            prepare_budget = nr
        span = prepare_budget + nr
        shared_total = span * len(clients)
        shared_span = span
        for idx, p in enumerate(clients):
            shared_starts[p.name] = idx * span
        print("    shared   : mixed_rw disjoint ranges span=%d total=%d"
              % (span, shared_total))
    elif shared and case["scenario"] == "offload_scale_in":
        # RT017: each client owns an initial offload/read range plus a
        # write-only pool range; the auditor probes the closed client's whole
        # range after it unmounts.
        nr = as_int(cparams.get("nr_objects"), 0)
        if nr <= 0:
            die("%s: shared offload_scale_in requires nr_objects > 0"
                % case["id"])
        raw_wb = cparams.get("write_objects")
        wb = (as_int(raw_wb, 0) if str(raw_wb or "").strip() else nr)
        if wb <= 0:
            die("%s: offload_scale_in write_objects must be > 0, got %r"
                % (case["id"], raw_wb))
        span = nr + wb
        shared_total = span * len(clients)
        shared_span = span
        for idx, p in enumerate(clients):
            shared_starts[p.name] = idx * span
        print("    shared   : offload_scale_in disjoint ranges span=%d total=%d"
              % (span, shared_total))
    elif shared and case["scenario"] in (
            "cross_node_steady_rw", "tiered_cross_node_read",
            "scale_wave_audit"):
        span = as_int(cparams.get("nr_objects"), 0)
        if span <= 0:
            die("%s: shared %s requires nr_objects > 0"
                % (case["id"], case["scenario"]))
        shared_total = span * len(clients)
        shared_span = span
        for idx, p in enumerate(clients):
            shared_starts[p.name] = idx * span
        print("    shared   : %s disjoint ranges span=%d total=%d"
              % (case["scenario"], span, shared_total))
    elif shared and case["scenario"] == "lease_contention":
        priv = as_int(cparams.get("nr_objects"), 64)
        hotspot = as_int(cparams.get("hotspot_objects"), 4096)
        if priv <= 0 or hotspot <= 0:
            die("%s: lease_contention requires nr_objects/hotspot_objects > 0"
                % case["id"])
        shared_total = hotspot + priv * len(clients)
        shared_span = priv
        for idx, p in enumerate(clients):
            shared_starts[p.name] = hotspot + idx * priv
        print("    shared   : lease_contention hotspot=%d private_span=%d total=%d"
              % (hotspot, priv, shared_total))
    elif case["scenario"] == "byte_watermark_eviction":
        writer_names = [w.strip() for w in
                        str(cparams.get("shared_writers") or "").split(",")
                        if w.strip()]
        client_names = set(p.name for p in clients)
        if not writer_names:
            die("%s: byte_watermark_eviction requires shared_writers"
                % case["id"])
        if len(set(writer_names)) != len(writer_names):
            die("%s: shared_writers contains duplicates: %r"
                % (case["id"], cparams.get("shared_writers")))
        missing = [n for n in writer_names if n not in client_names]
        if missing:
            die("%s: shared_writers=%r is not a client proc (known: %s)"
                % (case["id"], missing, ", ".join(sorted(client_names))))
        reader_names = [p.name for p in clients if p.name not in writer_names]
        if not reader_names:
            die("%s: byte_watermark_eviction requires at least one dedicated "
                "reader client (all clients are writers)" % case["id"])
        shared_total = as_int(cparams.get("nr_objects"), 0)
        if shared_total <= 0:
            die("%s: byte_watermark_eviction requires nr_objects > 0"
                % case["id"])
        chunk = shared_total // len(writer_names)
        if chunk <= 0:
            die("%s: nr_objects=%d is too small for %d writers"
                % (case["id"], shared_total, len(writer_names)))
        for i, name in enumerate(writer_names):
            start = i * chunk
            count = (chunk if i < len(writer_names) - 1
                     else shared_total - start)
            shared_roles[name] = ("writer", start, count)
        for name in reader_names:
            shared_roles[name] = ("reader", 0, shared_total)
        print("    shared   : " + ", ".join(
            "%s=%s[%d,+%d)" % (n, r, st, c)
            for n, (r, st, c) in sorted(shared_roles.items())))
    elif case["scenario"] == "replica_verify":
        writer_names = [w.strip() for w in
                        str(cparams.get("shared_writers") or "").split(",")
                        if w.strip()]
        if len(writer_names) != 1:
            die("%s: scenario replica_verify requires exactly one writer in "
                "shared_writers (got %r)"
                % (case["id"], cparams.get("shared_writers")))
        writer_name = writer_names[0]
        client_names = set(p.name for p in clients)
        if writer_name not in client_names:
            die("%s: shared_writers=%r is not a client proc (known: %s)"
                % (case["id"], writer_name, ", ".join(sorted(client_names))))
        shared_total = as_int(cparams.get("nr_objects"), 0)
        if shared_total <= 0:
            die("%s: replica_verify requires nr_objects > 0" % case["id"])
        if faults:
            die("%s: replica_verify does not support fault injection" % case["id"])
        for p in clients:
            role = "writer" if p.name == writer_name else "reader"
            shared_roles[p.name] = (role, 0, shared_total)
        print("    shared   : " + ", ".join(
            "%s=%s[%d,+%d)" % (n, r, s, c)
            for n, (r, s, c) in sorted(shared_roles.items())))
    elif case["scenario"] in ("write_verify_after_fault",
                              "put_crash_after_rdma"):
        writer_names = [w.strip() for w in
                        str(cparams.get("shared_writers") or "").split(",")
                        if w.strip()]
        if len(writer_names) != 1:
            die("%s: scenario %s requires exactly one writer in "
                "shared_writers (got %r)"
                % (case["id"], case["scenario"], cparams.get("shared_writers")))
        writer_name = writer_names[0]
        client_names = set(p.name for p in clients)
        if writer_name not in client_names:
            die("%s: shared_writers=%r is not a client proc (known: %s)"
                % (case["id"], writer_name, ", ".join(sorted(client_names))))
        shared_total = as_int(cparams.get("nr_objects"), 0)
        if shared_total <= 0:
            die("%s: scenario %s requires nr_objects > 0"
                % (case["id"], case["scenario"]))
        if sync_points and len(clients) <= 1:
            die("%s: scenario %s needs at least two clients for its sync "
                "barrier/fault ordering" % (case["id"], case["scenario"]))
        for p in clients:
            role = "writer" if p.name == writer_name else "reader"
            shared_roles[p.name] = (role, 0, shared_total)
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
        round_numjobs = entry["numjobs"]
        round_iodepth = entry["iodepth"]
        lanes = round_numjobs * round_iodepth
        value_size = as_int(cparams.get("value_size"), 65536)
        batch = as_int(cparams.get("batch_size"), 1)
        if cparams.get("local_buffer_size"):
            buf = parse_size(cparams.get("local_buffer_size"))
            if buf <= 0:
                die("%s: local_buffer_size must be > 0, got %r"
                    % (case["id"], cparams.get("local_buffer_size")))
        else:
            buf = max(64 * 1024 * 1024, value_size * batch * lanes * 4)
        protocol = (cparams.get("protocol") or "rdma").strip()
        case_master_args = shlex.split(cparams.get("master_args") or "")
        lease_ttl_arg = (cparams.get("lease_ttl_ms") or "").strip()
        if lease_ttl_arg:
            lease_ttl_arg = str(as_int(lease_ttl_arg, 0))
            if lease_ttl_arg == "0":
                die("%s: lease_ttl_ms must be a positive integer, got %r"
                    % (case["id"], cparams.get("lease_ttl_ms")))
            if not any(a.startswith("--default_kv_lease_ttl")
                       for a in case_master_args):
                case_master_args = case_master_args + [
                    "--default_kv_lease_ttl=%s" % lease_ttl_arg]
        for param_key, flag in (
                ("put_start_discard_timeout_sec",
                 "--put_start_discard_timeout_sec"),
                ("put_start_release_timeout_sec",
                 "--put_start_release_timeout_sec")):
            raw_val = str(cparams.get(param_key) or "").strip()
            if raw_val:
                if as_int(raw_val, 0) <= 0:
                    die("%s: %s must be a positive integer, got %r"
                        % (case["id"], param_key, raw_val))
                if not any(a.startswith(flag) for a in case_master_args):
                    case_master_args = case_master_args + [
                        "%s=%s" % (flag, as_int(raw_val, 0))]
        round_master_raw = (entry.get("master_args") or "").strip()
        if round_master_raw:
            try:
                round_master_tokens = shlex.split(round_master_raw)
            except ValueError as exc:
                die("%s [%s] invalid master_args: %s"
                    % (case["id"], entry.get("section", name), exc))
            case_master_args = _merge_master_args(case_master_args,
                                                  round_master_tokens)
        effective_master_args = list(master_args or []) + case_master_args
        enable_ssd_offload = str(cparams.get("enable_ssd_offload") or "").strip().lower() in (
            "1", "true", "yes", "on")
        offload_hb = (cparams.get("offload_heartbeat_interval_sec") or "").strip()
        master_env = ({"MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS": offload_hb}
                      if offload_hb else None)
        scenario_bench_args = []
        if str(cparams.get("write_wrap") or "").strip().lower() in (
                "1", "true", "yes", "on"):
            scenario_bench_args.append("--write-wrap")
        post_audit_on = str(cparams.get("post_audit") or "").strip().lower() in (
            "1", "true", "yes", "on")
        if post_audit_on:
            scenario_bench_args.append("--post-audit")
        put_crash_phase = str(cparams.get("put_crash_phase") or "").strip()
        if put_crash_phase:
            if put_crash_phase not in ("after_rdma", "mid_rdma"):
                die("%s: put_crash_phase must be after_rdma or mid_rdma, got %r"
                    % (case["id"], put_crash_phase))
            scenario_bench_args.append(
                "--put-crash-phase %s" % put_crash_phase)
        for param_key, flag in (
                ("post_audit_start", "--post-audit-start"),
                ("post_audit_objects", "--post-audit-objects")):
            raw_val = str(cparams.get(param_key) or "").strip()
            if raw_val:
                val = as_int(raw_val, -1)
                if val < 0:
                    die("%s: %s must be a non-negative integer, got %r"
                        % (case["id"], param_key, raw_val))
                scenario_bench_args.append("%s %d" % (flag, val))
        if shared and case["scenario"] == "mixed_rw" and post_audit_on:
            if not str(cparams.get("post_audit_objects") or "").strip():
                scenario_bench_args.extend([
                    "--post-audit-start 0",
                    "--post-audit-objects %d" % shared_total,
                ])
        if str(cparams.get("verify") or "").strip().lower() in (
                "1", "true", "yes", "on"):
            scenario_bench_args.append("--verify")
        raw_write_objects = str(cparams.get("write_objects") or "").strip()
        if raw_write_objects:
            val = as_int(raw_write_objects, -1)
            if val < 0:
                die("%s: write_objects must be a non-negative integer, got %r"
                    % (case["id"], raw_write_objects))
            scenario_bench_args.append("--write-objects %d" % val)
        raw_pv = str(cparams.get("post_verify_keys") or "").strip()
        if raw_pv:
            val = as_int(raw_pv, -1)
            if val <= 0:
                die("%s: post_verify_keys must be a positive integer, got %r"
                    % (case["id"], raw_pv))
            scenario_bench_args.append("--post-verify-keys %d" % val)
        if case["scenario"] == "offload_scale_in" and shared:
            victim_start = shared_starts.get(offload_closing, 0)
            victim_objects = shared_span if shared_span > 0 else as_int(
                cparams.get("nr_objects"), 0)
            scenario_bench_args.extend([
                "--victim-id-start %d" % victim_start,
                "--victim-objects %d" % victim_objects,
            ])
        for param_key, flag in (
                ("post_fault_wait_sec", "--post-fault-wait-sec"),
                ("probe_interval_sec", "--probe-interval-sec"),
                ("post_audit_settle_sec", "--post-audit-settle-sec"),
                ("reader_timeout_sec", "--reader-timeout-sec")):
            raw_val = str(cparams.get(param_key) or "").strip()
            if raw_val:
                try:
                    num = float(raw_val)
                except ValueError:
                    die("%s: %s must be a number, got %r"
                        % (case["id"], param_key, raw_val))
                if num < 0:
                    die("%s: %s must be >= 0, got %r"
                        % (case["id"], param_key, raw_val))
                scenario_bench_args.append("%s %g" % (flag, num))
        scenario_bench_args = (" " + " ".join(scenario_bench_args)
                               if scenario_bench_args else "")
        print("    round %d/%d %-14s lanes=%d protocol=%s (fresh master + holders)"
              % (round_no, len(rounds_cfg), name, lanes, protocol))

        metrics_nodes = []
        for _p in cl.procs:
            if _p.node.name not in [n.name for n in metrics_nodes]:
                metrics_nodes.append(_p.node)

        def make_failed_round(reason):
            rd = {
                "round": name, "slug": slug, "lanes": lanes,
                "clients": len(clients), "req_per_sec": 0.0,
                "kv_per_sec": 0, "MiB_per_sec": 0.0,
                "max_p99_ms": 0.0, "max_latency_ms": 0.0,
                "p99_per_lane": 0.0, "kvs": 0,
                "failed_kvs": 0, "misses": 0, "verify_failures": 0,
                "error_counts": {}, "ok": False, "missing": [reason],
                "faults": [], "scenario_data": {}, "keyspace_problems": [],
                "client_stats": {},
            }
            if metrics_cfg and local_dir:
                rd["metrics_local"] = os.path.join(
                    local_dir, case["id"], slug,
                    "%s-metrics.jsonl" % cl.master.node.name)
                rd["node_metrics_local"] = {
                    n.name: os.path.join(local_dir, case["id"], slug,
                                         "%s-metrics.jsonl" % n.name)
                    for n in metrics_nodes
                }
            return rd

        # Every round is an independent experiment. Nothing may survive from the
        # previous one: data, metadata, allocator state or a killed holder all
        # change what the next round would measure.
        stop_all(ctx)
        ensure_clean(ctx, "%s/%s before start" % (case["id"], slug))
        try:
            start_master(ctx, run_id, case["id"], effective_master_args,
                         round_slug=slug, extra_env=master_env)
            start_holders(ctx, run_id, case["id"], round_slug=slug,
                          params=cparams)
        except CaseSetupError as exc:
            reason = "setup failed before round start: %s" % exc
            print(c("    " + reason, C_BAD))
            rounds.append(make_failed_round(reason))
            try:
                stop_all(ctx)
                collect(ctx, run_id, local_dir, case_id=case["id"],
                        purge=not keep_remote, round_slug=slug)
                ensure_clean(ctx, "%s/%s after setup failure" % (case["id"], slug))
            except (SystemExit, Exception):
                pass
            break

        # Metric sampling starts after the master is up and before the clients,
        # so the baseline and the whole round land in this round's file.  One
        # sampler runs per node: the master node scrapes the master /metrics
        # plus its local TE targets, other nodes scrape only their local
        # client/holder TE /metrics ports.
        metrics_procs = []
        if metrics_cfg:
            te_ports = _te_metrics_ports(cl)
            max_seconds = as_int(metrics_cfg.get("max_seconds"), 21600)
            for mnode in metrics_nodes:
                mpath = run_root(mnode, run_id, case["id"], slug) + "/metrics.jsonl"
                cmd = ("exec %s -m mooncake_store_multinode_test.runtime.metrics_sampler "
                       "--out %s --interval %g --max-seconds %d"
                       % (ctx.python, shlex.quote(mpath),
                          metrics_cfg["interval"], max_seconds))
                if mnode.name == cl.master.node.name:
                    cmd += " --url http://127.0.0.1:9003/metrics"
                for tp in cl.procs:
                    if tp.node.name != mnode.name or tp.role == "master":
                        continue
                    port = te_ports.get(tp.name)
                    if not port:
                        continue
                    cmd += " --te-target %s" % shlex.quote(
                        "%s=http://127.0.0.1:%d/metrics" % (tp.name, port))
                # A transient ssh failure at spawn time used to leave the whole
                # round without metrics.jsonl. Retry until the wrapper stays up.
                proc = None
                for attempt in range(3):
                    proc = ctx.spawn(mnode, cmd)
                    time.sleep(0.5)
                    if proc.poll() is None:
                        break
                    try:
                        out_txt = proc.stdout.read() if proc.stdout else ""
                    except Exception:  # noqa: BLE001
                        out_txt = ""
                    print(c("    WARN metrics sampler spawn failed on %s "
                            "(attempt %d/3): rc=%s %s"
                            % (mnode.name, attempt + 1, proc.returncode,
                               (out_txt or "").strip()[-200:]), C_WARN))
                    time.sleep(0.5)
                    proc = None
                if proc is None:
                    print(c("    WARN metrics sampler unavailable on %s; "
                            "capacity/key/TE checks may fail" % mnode.name,
                            C_WARN))
                else:
                    metrics_procs.append((mnode, proc))

        launch_args = {}
        markers = {}
        launch_seq = [0]
        launch_lock = threading.Lock()

        def launch(p, role, ostart, onr, runtime_override=None,
                   join_running=False):
            node = p.node
            launch_args[p.name] = (role, ostart, onr, runtime_override,
                                   join_running)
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
                role_arg = (
                    " --shared-role %s" % role
                    if case["scenario"] in (
                        "shared_verify", "replica_verify",
                        "write_verify_after_fault", "put_crash_after_rdma",
                        "byte_watermark_eviction")
                    else ""
                )
            else:
                prefix = "%s.%s.%s" % (run_id, case["id"], p.name)
                role_arg = ""
            key_size = 16 + len(prefix)
            if key_size > 200:
                die("key prefix too long (%d chars): %s" % (len(prefix), prefix))
            sync_env = ""
            if sync_points and not join_running:
                sync_env = (
                    "MCS_SYNC_DIR=%s MCS_SYNC_CLIENT_ID=%s"
                    " MCS_SYNC_TIMEOUT_SEC=%d "
                    % (shlex.quote(root), shlex.quote(p.name),
                       sync_timeout_sec)
                )
            stop_env = ""
            stop_path = ""
            if (case["scenario"] == "byte_watermark_eviction"
                    and role == "reader"):
                stop_path = root + "/writers.done"
                stop_env = "MCS_STOP_FILE=%s " % shlex.quote(stop_path)
            device_name = (cparams.get("device_name") or "").strip()
            if not device_name and protocol == "rdma":
                device_name = "shca_0"
            device_arg = ("--device-name %s " % shlex.quote(device_name)
                          if device_name else "")
            offload_env = ""
            offload_arg = ""
            mkdirs = [shlex.quote(root)]
            if enable_ssd_offload:
                # One local offload directory per client, so file counting and
                # cleanup have a clear per-client accounting scope.
                offload_dir = root + "/offload-" + p.name
                mkdirs.append(shlex.quote(offload_dir))
                offload_arg = (
                    " --enable-ssd-offload --ssd-offload-path %s "
                    % shlex.quote(offload_dir)
                )
                if offload_hb:
                    offload_env += (
                        "MOONCAKE_OFFLOAD_HEARTBEAT_INTERVAL_SECONDS=%s "
                        % shlex.quote(offload_hb)
                    )
                if str(cparams.get("offload_flush_partial_buckets") or "").strip().lower() in (
                        "1", "true", "yes", "on"):
                    offload_env += "MOONCAKE_OFFLOAD_FLUSH_PARTIAL_BUCKETS=true "
            if case["scenario"] == "offload_conservation" and clients:
                offload_env += (
                    "MCS_OFFLOAD_REMOVE_ALL_ACTOR=%s "
                    % shlex.quote(clients[0].name)
                )
            audit_env = ""
            post_audit_actor = str(cparams.get("post_audit_actor") or "").strip()
            if post_audit_actor:
                audit_env = ("MCS_POST_AUDIT_ACTOR=%s "
                             % shlex.quote(post_audit_actor))
            if case["scenario"] == "eviction_with_offload_tiering":
                offload_on_evict = _master_flag_bool(
                    effective_master_args, "offload_on_evict", False)
                offload_env += ("MCS_OFFLOAD_ON_EVICT=%s "
                                % ("true" if offload_on_evict else "false"))
            if case["scenario"] == "offload_scale_in":
                auditor_name = (post_audit_actor
                                or (clients[0].name if clients else ""))
                if p.name == offload_closing:
                    osc_role = "closing"
                elif p.name == auditor_name:
                    osc_role = "auditor"
                else:
                    osc_role = "survivor"
                offload_env += ("MCS_OFFLOAD_SCALE_ROLE=%s "
                                % shlex.quote(osc_role))
            lease_env = ""
            lease_bench_args = ""
            if case["scenario"] in ("lease_ttl", "lease_network_partition"):
                client_names = [c.name for c in clients]
                idx = client_names.index(p.name) if p.name in client_names else 0
                if case["scenario"] == "lease_ttl":
                    role_tuple = ("probe_reader", "writer", "reader_batch")
                else:
                    role_tuple = ("probe_remover", "writer", "lease_holder")
                lease_role = role_tuple[idx] if idx < 3 else "observer"
                lease_env = ("MOONCAKE_STORE_CHECKSUM=1 MCS_LEASE_ROLE=%s "
                             % shlex.quote(lease_role))
                if case["scenario"] == "lease_ttl":
                    lease_bench_args = (
                        " --lease-ttl-ms %s --lease-overwrite-gap-ms %s"
                        % (shlex.quote(lease_ttl_arg or "100"),
                           shlex.quote(str(as_int(
                               cparams.get("lease_overwrite_gap_ms"), 50)))))
                else:
                    lease_bench_args = (
                        " --lease-ttl-ms %s --lease-partition-sec %s"
                        " --lease-recovery-margin-sec %s"
                        % (shlex.quote(lease_ttl_arg or "6000"),
                           shlex.quote(str(cparams.get("lease_partition_sec")
                                           or "12")),
                           shlex.quote(str(cparams.get(
                               "lease_recovery_margin_sec") if
                               cparams.get("lease_recovery_margin_sec") not in
                               (None, "") else "2.5"))))
            if case["scenario"] == "lease_contention":
                lease_bench_args = (
                    " --lease-ttl-ms %s --lease-overwrite-gap-ms %s"
                    % (shlex.quote(lease_ttl_arg or "200"),
                       shlex.quote(str(as_int(
                           cparams.get("lease_overwrite_gap_ms"), 50)))))
            shared_extra_args = ""
            if shared_total > 0:
                shared_extra_args += " --shared-total-objects %d" % shared_total
            if case["scenario"] in ("cross_node_steady_rw",
                                    "tiered_cross_node_read"):
                shared_extra_args += " --remote-read-ratio %s" % shlex.quote(
                    str(cparams.get("remote_read_ratio", 0.8)))
            if case["scenario"] == "lease_contention":
                shared_extra_args += " --hotspot-objects %d" % as_int(
                    cparams.get("hotspot_objects"), 4096)
            if join_running:
                shared_extra_args += " --join-running"
            extra_bench_args = _quote_shell_tokens(cparams.get("bench_extra_args") or "")
            if extra_bench_args:
                extra_bench_args = " " + extra_bench_args
            runtime_use = (int(runtime_override) if runtime_override is not None
                           else int(duration))
            te_env = _te_metric_env(cl, p)
            with launch_lock:
                launch_seq[0] += 1
                token = "%d-%d-%d" % (os.getpid(), launch_seq[0],
                                      int(time.time() * 1000))
                marker = out + ".started." + token
                markers[p.name] = marker
            old_marker_glob = shlex.quote(out + ".started") + "*"
            stop_cleanup = ("rm -f %s; " % shlex.quote(stop_path)
                            if stop_path else "")
            cmd = (
                "mkdir -p " + " ".join(mkdirs) + "; " +
                _env_prefix(ctx, node) +
                "rm -f %s; " % old_marker_glob +
                stop_cleanup +
                ": > %s; " % shlex.quote(marker) +
                sync_env + stop_env + offload_env + lease_env + audit_env +
                te_env +
                "exec %s -m mooncake_store_multinode_test.bench.store_kv_bench "
                "--scenario %s "
                "--master-server %s:%s --metadata-server P2PHANDSHAKE "
                "--local-hostname %s "
                "--protocol %s "
                "%s"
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
                "%s%s%s "
                "--summary-json %s > %s 2>&1"
            ) % (
                ctx.python,
                case["scenario"],
                master.ip, master.port,
                p.listen,
                shlex.quote(protocol),
                device_arg,
                client_segment_bytes(p),
                buf,
                cparams.get("io_api", "plain"),
                batch,
                round_numjobs, round_iodepth,
                value_size, runtime_use,
                as_int(cparams.get("memory_replica_num"), 1),
                cparams.get("rwmixread", 70),
                onr,
                cparams.get("prepare_objects", 50000),
                cparams.get("rand_seed", 1),
                shlex.quote(prefix), key_size, ostart,
                role_arg,
                shared_extra_args,
                offload_arg + lease_bench_args + scenario_bench_args
                + extra_bench_args,
                shlex.quote(out), shlex.quote(out + ".log"),
            )
            return (p, out, ctx.spawn(node, cmd))

        def confirm_started(entries):
            """Make sure every spawned client really started this attempt.

            Each launch gets a unique marker path (token); retries remove old
            markers and kill any previous remote process for that listen address
            before relaunching.  After all attempts fail the hung local processes
            are killed and CaseSetupError is raised so the round fails cleanly
            instead of entering an unbounded proc.wait().
            """
            attempts = 3
            done = set()
            bad = []
            last_results = {}
            for attempt in range(attempts):
                pending_idx = [i for i, e in enumerate(entries)
                               if e[0].name not in done]
                if not pending_idx:
                    return entries
                results = {}

                def check(entry):
                    p, out, proc = entry
                    marker = markers[p.name]
                    cmd = (
                        "i=0; while [ ! -f %s ] && [ $i -lt 80 ]; do sleep 0.25; i=$((i+1)); done; "
                        "if [ -f %s ]; then echo __MCS_STARTED__; else echo __MCS_NO_START__; exit 3; fi"
                        % (shlex.quote(marker), shlex.quote(marker)))
                    rc, txt = ctx.run(p.node, cmd, timeout=30, retries=3)
                    alive = proc.poll() is None
                    if rc == 0 and "__MCS_STARTED__" in txt and alive:
                        results[p.name] = (True, "started")
                    else:
                        rc2 = proc.poll()
                        if not alive:
                            results[p.name] = (False, "rc=%s" % rc2)
                        else:
                            results[p.name] = (False, "NO_START")

                threads = []
                for i in pending_idx:
                    t = threading.Thread(target=check, args=(entries[i],))
                    t.daemon = True
                    t.start()
                    threads.append(t)
                for t in threads:
                    t.join()
                bad = []
                last_results = results
                for i in pending_idx:
                    p = entries[i][0]
                    if results.get(p.name, (False, ""))[0]:
                        done.add(p.name)
                    else:
                        bad.append(i)
                if not bad:
                    return entries
                print("    %s client start incomplete: %s (attempt %d/%d)"
                      % (c("RETRY", C_DIM),
                         ", ".join("%s:%s" % (
                             entries[i][0].name,
                             results.get(entries[i][0].name, (False, ""))[1])
                             for i in bad),
                         attempt + 1, attempts))
                if attempt == attempts - 1:
                    break
                for i in bad:
                    p, _out, proc = entries[i]
                    try:
                        if proc.poll() is None:
                            proc.kill()
                    except Exception:  # noqa: BLE001
                        pass
                    try:
                        proc.wait(timeout=5)
                    except Exception:  # noqa: BLE001
                        pass
                    # Best-effort cleanup of a previous remote attempt that may
                    # already have started before its marker check was lost.
                    try:
                        ctx.run(p.node,
                                "pkill -f %s || true"
                                % shlex.quote("[l]ocal-hostname " + p.listen),
                                timeout=30, retries=2)
                    except Exception:  # noqa: BLE001
                        pass
                    entries[i] = launch(p, *launch_args[p.name])
            # Attempts exhausted: kill hung local wrappers (remote cleanup is
            # handled by stop_all in the caller) and fail explicitly.
            for i in bad:
                p, _out, proc = entries[i]
                try:
                    if proc.poll() is None:
                        proc.kill()
                except Exception:  # noqa: BLE001
                    pass
                try:
                    proc.wait(timeout=5)
                except Exception:  # noqa: BLE001
                    pass
            raise CaseSetupError(
                "client start failed after %d attempts: %s"
                % (attempts, ", ".join(
                    "%s:%s" % (entries[i][0].name,
                               last_results.get(entries[i][0].name, (False, ""))[1])
                    for i in bad)))

        round_deadline = time.time() + round_max

        def read_summary(entry, deadline=None):
            p, out, proc = entry
            if p.name in victims and not collect_victim_summary:
                return p, proc, None, None
            end = time.time() + 10.0
            # rc==255 means the local ssh transport dropped; the remote bench
            # may still be running.  Poll the summary until round_deadline
            # instead of declaring it missing after a few seconds.
            if deadline is not None and _is_ssh_transport_rc(proc.poll()):
                end = max(end, deadline)
            last_exc = None
            while True:
                try:
                    text = ctx.read(p.node, out)
                    if text:
                        s = json.loads(text)
                        if isinstance(s, dict) and s:
                            return p, proc, s, None
                        last_exc = ValueError("invalid summary object")
                    else:
                        last_exc = ValueError("empty")
                except Exception as e:  # noqa: BLE001
                    last_exc = e
                if time.time() >= end:
                    return p, proc, None, last_exc
                time.sleep(min(2.0, max(0.25, end - time.time())))

        procs = []
        timed_out_names = set()
        client_error = None
        clients_started_ts = time.time()
        clients_done_ts = None
        master_log_liveness = None
        try:
            if shared_verify:
                # Two phases, synchronized by process exit: every writer must be
                # done before the reader starts. No barrier files, no shared disk.
                writers = [p for p in clients if shared_roles[p.name][0] == "writer"]
                readers = [p for p in clients if shared_roles[p.name][0] == "reader"]
                for p in writers:
                    _role, ostart, onr = shared_roles[p.name]
                    procs.append(launch(p, "writer", ostart, onr))
                    time.sleep(0.12)
                procs = confirm_started(procs)
                writer_timeout = _wait_procs(
                    procs, max(1.0, round_deadline - time.time()))
                timed_out_names.update(writer_timeout)
                writer_ok = not writer_timeout
                if writer_ok:
                    for proc_entry in procs:
                        p, out, proc = proc_entry
                        s = read_summary(
                            proc_entry,
                            round_deadline if _is_ssh_transport_rc(proc.poll()) else None)[2]
                        if (s is None or not s.get("ok")
                                or (proc.returncode != 0
                                    and not _is_ssh_transport_rc(proc.returncode))):
                            writer_ok = False
                            break
                if writer_ok:
                    reader_entries = []
                    for p in readers:
                        reader_entries.append(
                            launch(p, "reader", 0, shared_total))
                        time.sleep(0.12)
                    procs.extend(confirm_started(reader_entries))
                else:
                    print("    %s writer phase failed; reader phase skipped"
                          % c("SKIP", C_DIM))
            elif case["scenario"] == "byte_watermark_eviction":
                # Writers and the dedicated reader run concurrently; the
                # reader is stopped via a per-reader-node stop file only after
                # all writers have exited.
                writer_names = [p.name for p in clients
                                if shared_roles[p.name][0] == "writer"]
                for p in clients:
                    role, ostart, onr = shared_roles[p.name]
                    procs.append(launch(p, role, ostart, onr))
                    time.sleep(0.12)
                procs = confirm_started(procs)
                writer_entries = [e for e in procs
                                  if e[0].name in writer_names]
                reader_entries = [e for e in procs
                                  if e[0].name not in writer_names]

                def release_readers():
                    while time.time() < round_deadline:
                        if all(e[2].poll() is not None
                               for e in writer_entries):
                            break
                        time.sleep(0.2)
                    for p, _out, _proc in reader_entries:
                        stop_path = (run_root(p.node, run_id, case["id"],
                                              slug) + "/writers.done")
                        ctx.run(p.node,
                                "mkdir -p %s && : > %s"
                                % (shlex.quote(os.path.dirname(stop_path)),
                                   shlex.quote(stop_path)),
                                timeout=30, retries=2)

                t = threading.Thread(target=release_readers, daemon=True)
                t.start()
            else:
                default_nr = as_int(cparams.get("nr_objects"), 1000000)
                for p in clients:
                    if case["scenario"] in (
                            "replica_verify", "write_verify_after_fault",
                            "put_crash_after_rdma"):
                        role = shared_roles[p.name][0]
                    else:
                        role = "client"
                    ostart = shared_starts.get(p.name, 0)
                    procs.append(launch(p, role, ostart, default_nr))
                    time.sleep(0.12)
                procs = confirm_started(procs)
        except CaseSetupError as exc:
            client_error = str(exc)

        if client_error:
            print(c("    client setup failed: " + client_error, C_BAD))
            for _mnode, _mproc in metrics_procs:
                try:
                    ctx.run(_mnode, PKILL_SAMPLER, timeout=30, retries=1)
                except Exception:  # noqa: BLE001
                    pass
                try:
                    _mproc.wait(timeout=5)
                except Exception:  # noqa: BLE001
                    _mproc.kill()
            rounds.append(make_failed_round(client_error))
            try:
                stop_all(ctx)
                collect(ctx, run_id, local_dir, case_id=case["id"],
                        purge=not keep_remote, round_slug=slug)
                ensure_clean(ctx, "%s/%s after client setup failure"
                             % (case["id"], slug))
            except (SystemExit, Exception):
                pass
            break

        # Fault timeline: relative to when this round's clients all started.
        # Every round restarts the victims, so the same fault fires once per
        # round and always hits a process that was healthy at round start.
        stop_event = threading.Event()
        round_fault_jobs = []
        sync_faults = {}
        for f in faults:
            if f.get("at_sync"):
                job = {"trigger": threading.Event(),
                       "done": threading.Event(),
                       "cancelled": False}
                sync_faults.setdefault(f["at_sync"], []).append(job)
                round_fault_jobs.append((f, job))
            else:
                round_fault_jobs.append((f, None))
        for jobs in sync_faults.values():
            if len(jobs) > 1:
                barrier = threading.Barrier(len(jobs))
                for job in jobs:
                    job["barrier"] = barrier
        coordinator = None
        barrier_release_ts = {}
        if sync_points and procs:
            clients_meta = []
            for p, _out, proc in procs:
                root = run_root(p.node, run_id, case["id"], slug)
                clients_meta.append((p, proc, root))
            point_timeouts = {}
            if "done" in sync_points:
                # The done barrier fires after the full workload duration
                # (tiered scenarios also spend time in write/offload-wait
                # before the timed read phase).
                point_timeouts["done"] = max(duration + 300, round_max)
            coordinator = threading.Thread(
                target=_barrier_coordinator,
                args=(ctx, sync_points, clients_meta, stop_event,
                      sync_timeout_sec, sync_faults, point_timeouts,
                      barrier_release_ts))
            coordinator.daemon = True
            coordinator.start()
        stopped = []
        fthreads = []
        round_faults = []
        client_events = []
        client_events_lock = threading.Lock()

        def _record_client_event(ev):
            with client_events_lock:
                client_events.append(ev)

        def _client_scale_start_cb(proc):
            ev = {"action": "scale_start", "target": proc.name,
                  "ts": time.time(), "ok": False, "detail": ""}
            try:
                ostart = shared_starts.get(proc.name, 0)
                onr = (shared_span if shared_span > 0
                       else as_int(cparams.get("nr_objects"), 0))
                remaining = max(5, int(round_deadline - time.time() - 2))
                entry = launch(proc, "client", ostart, onr,
                               runtime_override=remaining,
                               join_running=True)
                entry = confirm_started([entry])[0]
                procs.append(entry)
                ev.update(ok=True,
                          detail="pid=%s runtime=%ds" % (
                              entry[2].pid, remaining))
                _record_client_event(ev)
                return True, ev["detail"]
            except Exception as exc:  # noqa: BLE001
                ev["detail"] = ("client scale_start failed: %s"
                                % str(exc)[:200])
                _record_client_event(ev)
                return False, ev["detail"]

        def _client_scale_stop_cb(proc):
            ev = {"action": "scale_stop", "target": proc.name,
                  "ts": time.time(), "ok": False, "detail": "",
                  "graceful_closed": False}
            try:
                root = run_root(proc.node, run_id, case["id"], slug)
                ok, detail = _grace_close_client(
                    ctx, proc, run_id, case["id"], slug)
                summary_path = root + "/" + proc.name + ".json"
                summary = None
                if ok:
                    try:
                        summary = json.loads(ctx.read(proc.node, summary_path))
                    except Exception as exc:  # noqa: BLE001
                        ok = False
                        detail += " summary_read_error=%r" % (exc,)
                graceful = False
                if summary:
                    sd = summary.get("scenario_data") or {}
                    sw = sd.get("scale_wave") or {}
                    gc = sd.get("graceful_close") or {}
                    graceful = bool(sw.get("graceful_closed")
                                    or gc.get("closed"))
                    if not graceful:
                        ok = False
                        detail += " summary_missing_graceful_close"
                ev["graceful_closed"] = graceful
                ev["ok"] = bool(ok)
                ev["detail"] = detail
                _record_client_event(ev)
                return bool(ok), detail
            except Exception as exc:  # noqa: BLE001
                ev["detail"] = ("client scale_stop failed: %s"
                                % str(exc)[:200])
                _record_client_event(ev)
                return False, ev["detail"]

        rctx = {
            "cluster": cl,
            "params": cparams,
            "run_id": run_id,
            "case_id": case["id"],
            "slug": slug,
            "master_args": effective_master_args,
            "master_env": master_env,
            "client_scale_start": _client_scale_start_cb,
            "client_scale_stop": _client_scale_stop_cb,
        }
        for f, job in round_fault_jobs:
            if job is not None:
                t = threading.Thread(
                    target=_fault_worker_sync,
                    args=(ctx, f, name, by_name, stop_event,
                          round_faults, stopped, rctx, job))
            else:
                t = threading.Thread(
                    target=_fault_worker,
                    args=(ctx, f, name, by_name, stop_event,
                          round_faults, stopped, rctx))
            t.daemon = True
            t.start()
            fthreads.append(t)

        # Wait for clients with a round deadline (prevents a frozen/hung client
        # from blocking the driver forever).  Stop the fault timeline and resume
        # stopped processes before collecting summaries/cleaning up.
        timed_out_names.update(_wait_procs(
            procs, max(1.0, round_deadline - time.time())))
        clients_done_ts = time.time()
        serving_start_ts = barrier_release_ts.get("start") or clients_started_ts
        done_rel = barrier_release_ts.get("done")
        serving_end_ts = (min(done_rel + 2.0, clients_done_ts)
                          if done_rel else clients_done_ts)

        stop_event.set()
        if coordinator is not None:
            coordinator.join(timeout=15)
        for t in fthreads:
            t.join(timeout=15)
            if t.is_alive():
                print(c("    WARN fault thread still running at round end", C_WARN))
        for t in rctx.get("bg_fault_threads", []):
            t.join(timeout=240)
            if t.is_alive():
                print(c("    WARN background fault thread still running at round end",
                        C_WARN))
        _resume_stopped(ctx, stopped)
        for _p, _out, proc in procs:
            if proc.poll() is None:
                try:
                    proc.kill()
                except Exception:  # noqa: BLE001
                    pass
        fault_log.extend(round_faults)
        for fl in round_faults:
            when = ("sync:%s" % fl["at_sync"]) if fl.get("at_sync") else (
                "%gs" % fl["at"])
            print("    event    %-8s %-16s %-10s %s"
                  % (when, fl["action"], fl["target"],
                     fl["detail"] if fl["ok"] else c("FAILED " + fl["detail"], C_BAD)))

        if needs_liveness_log:
            # Read before the post-workload settle window: clients that have
            # already exited stop pinging, so a liveness record may age into
            # SUSPECTED after they are gone.  Only transitions while the
            # clients were actually serving belong to session_liveness.
            master_log_liveness = _master_log_liveness_summary(
                ctx, cl, run_id, case["id"], slug,
                active_start=serving_start_ts,
                active_end=serving_end_ts,
                clock_offset=clock_offset)

        if metrics_procs:
            # Let the sampler take a final sample after the last client
            # operation (needed by key_count_final); explicit settle_sec wins.
            interval = float(metrics_cfg.get("interval") or 1.0)
            settle = float(metrics_cfg.get("settle_sec") or 0.0)
            if not settle:
                settle = min(2.0, interval + 0.5)
            if settle > 0:
                time.sleep(settle)

        total_req = total_kv = 0
        total_mib = 0.0
        total_kvs = total_failed = 0
        p99 = 0.0
        max_latency = 0.0
        errs = {}
        missing = []
        nonzero_rc = []
        ok_all = True
        ks_seen = {}
        scenario_data = {}
        client_stats = {}
        misses = 0
        verify_fail = 0
        # Fetch all client summaries concurrently; rc==255 summaries are polled
        # until the round deadline so a dropped ssh transport does not kill a
        # still-running remote workload.
        summary_results = [None] * len(procs)
        threads = []
        for idx, entry in enumerate(procs):
            def worker(i=idx, e=entry):
                summary_results[i] = read_summary(e, round_deadline)
            t = threading.Thread(target=worker)
            t.daemon = True
            t.start()
            threads.append(t)
        for t in threads:
            t.join()

        for p, proc, s, read_exc in summary_results:
            if p.name in victims:
                if collect_victim_summary and s is not None:
                    if s.get("keyspace"):
                        ks_seen[p.name] = s["keyspace"]
                    if s.get("scenario_data"):
                        scenario_data[p.name] = s["scenario_data"]
                continue
            if p.name in timed_out_names:
                ok_all = False
                missing.append("%s: round timeout" % p.name)
                continue
            rc = proc.poll()
            # rc=255 / Windows ssh -1 (0xffffffff) are local ssh transport
            # drops, not the bench exit code.  If the summary file came back
            # complete and valid, the remote workload finished; do not discard
            # it because ssh reset after the fact.
            if (rc is not None and rc != 0
                    and not (_is_ssh_transport_rc(rc) and s is not None)):
                ok_all = False
                nonzero_rc.append("%s: rc=%s" % (p.name, rc))
            if s is None:
                ok_all = False
                missing.append("%s: %s" % (
                    p.name,
                    type(read_exc).__name__ if read_exc else "empty"))
                continue
            if s.get("keyspace"):
                ks_seen[p.name] = s["keyspace"]
            if s.get("scenario_data"):
                scenario_data[p.name] = s["scenario_data"]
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
            max_latency = max(max_latency, float(overall.get("lat_max_ms") or 0))
            misses += int(overall.get("misses") or 0)
            verify_fail += int(overall.get("verify_failures") or 0)
            for k, v in (overall.get("error_counts") or {}).items():
                errs[k] = errs.get(k, 0) + int(v)
            role = (shared_roles.get(p.name) or ("client",))[0]
            client_stats[p.name] = {
                "role": role,
                "kvs": int(overall.get("kvs") or 0),
                "failed_kvs": int(overall.get("failed_kvs") or 0),
                "misses": int(overall.get("misses") or 0),
                "verify_failures": int(overall.get("verify_failures") or 0),
                "latency_p99_ms": float(overall.get("lat_p99_ms") or 0),
                "max_latency_ms": float(overall.get("lat_max_ms") or 0),
                "error_counts": {
                    str(k): int(v)
                    for k, v in (overall.get("error_counts") or {}).items()
                },
                "error_times": {
                    str(sec): {
                        str(k): int(v)
                        for k, v in (row or {}).items()
                    }
                    for sec, row in (overall.get("error_times") or {}).items()
                },
            }
            ok_all = ok_all and bool(s.get("ok"))
            if not overall:
                ok_all = False
                missing.append("%s: no overall block" % p.name)

        if metrics_procs:
            for _mnode, _mproc in metrics_procs:
                try:
                    ctx.run(_mnode, PKILL_SAMPLER, timeout=30, retries=1)
                except Exception:  # noqa: BLE001
                    pass
            for _mnode, _mproc in metrics_procs:
                try:
                    _mproc.wait(timeout=15)
                except Exception:  # noqa: BLE001
                    _mproc.kill()

        try:
            master_metrics_final = _master_metrics_snapshot(ctx, cl)
        except Exception:  # noqa: BLE001
            master_metrics_final = {}

        rd = {
            "round": name, "slug": slug, "lanes": lanes, "clients": len(survivors),
            "req_per_sec": round(total_req, 1), "kv_per_sec": total_kv,
            "MiB_per_sec": round(total_mib, 1), "max_p99_ms": round(p99, 2),
            "max_latency_ms": round(max_latency, 2),
            "p99_per_lane": round(p99 / lanes, 3) if lanes else 0.0,
            "kvs": total_kvs, "failed_kvs": total_failed,
            "misses": misses, "verify_failures": verify_fail,
            "error_counts": errs, "client_stats": client_stats,
            "ok": ok_all, "missing": missing,
            "nonzero_rc": nonzero_rc,
            "faults": round_faults,
            "client_events": list(client_events),
            "scenario_data": scenario_data,
            "master_metrics_final": master_metrics_final,
            "master_log_liveness": master_log_liveness,
            "clients_started_ts": clients_started_ts,
            "clients_done_ts": clients_done_ts,
            "serving_start_ts": serving_start_ts,
            "serving_end_ts": serving_end_ts,
            "barrier_release_ts": dict(barrier_release_ts),
            "keyspace_problems": (_shared_key_problems(
                shared_roles, ks_seen, shared_total, victims)
                if case["scenario"] in (
                    "shared_verify", "replica_verify",
                    "write_verify_after_fault", "put_crash_after_rdma",
                    "byte_watermark_eviction")
                else []),
        }
        if metrics_cfg and local_dir:
            rd["metrics_local"] = os.path.join(
                local_dir, case["id"], slug,
                "%s-metrics.jsonl" % cl.master.node.name)
            rd["node_metrics_local"] = {
                n.name: os.path.join(local_dir, case["id"], slug,
                                     "%s-metrics.jsonl" % n.name)
                for n in metrics_nodes
            }
        rounds.append(rd)
        print("    %-12s req/s=%-9s kv/s=%-9s MiB/s=%-9s p99=%-8s max=%-8s p99/lane=%-7s errors=%s%s%s"
              % (name, rd["req_per_sec"], rd["kv_per_sec"], rd["MiB_per_sec"],
                 str(rd["max_p99_ms"]) + "ms", str(rd["max_latency_ms"]) + "ms",
                 rd["p99_per_lane"], errs,
                 c("  MISSING=%s" % missing, C_BAD) if missing else "",
                 c("  NONZERO_RC=%s" % nonzero_rc, C_BAD) if nonzero_rc else ""))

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
        seg = client_segment_bytes(p)
        # initial=false holders are not mounted at round start (they only exist
        # after a scale_start event), so they must not inflate the baseline
        # total_gib/segments used by capacity/key-count checks.
        active = bool(getattr(p, "initial", True))
        procs_info[p.name] = {"role": p.role, "segment_bytes": seg,
                              "initial": active,
                              "node": p.node.name, "addr": p.node.addr}
        if active:
            total_seg += seg
    segments = sum(1 for v in procs_info.values()
                   if v["segment_bytes"] > 0 and v.get("initial", True))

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


def _shared_key_problems(shared_roles, ks_seen, total_objects, victims=None):
    """Validate the shared-keyspace evidence each client wrote into its summary.

    The driver computed the ranges, so this is really an end-to-end check that the
    arguments actually reached the bench: a silently wrong range would otherwise
    show up as "reader finished early" with a healthy-looking throughput number.
    A killed writer produces no summary; its range cannot be proven by a keyspace
    block, so when a writer is a fault victim only the surviving blocks are
    checked (fingerprint + exact ranges + no overlap), not full tiling.
    """
    victims = set(victims or ())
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
    victim_writer = False
    for name, (role, start, count) in sorted(shared_roles.items()):
        if name in victims:
            if role == "writer":
                victim_writer = True
            continue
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
        if start < 0 or start + count > total_objects:
            problems.append("%s covers [%d,%d) outside [0,%d)"
                            % (name, start, start + count, total_objects))
        if start < cursor:
            problems.append("%s starts at %d, overlapping previous writer ending at %d"
                            % (name, start, cursor))
        cursor = max(cursor, start + count)
    if not victim_writer and cursor != total_objects:
        problems.append("writers cover [0,%d), expected [0,%d)"
                        % (cursor, total_objects))

    readers = [n for n, (r, _s, _c) in shared_roles.items()
               if r == "reader" and n not in victims]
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
    # silently because its result could not be read).  Missing summary,
    # non-zero local ssh/bench exit code and summary.ok=false are kept distinct.
    broken = []
    summary_bad = []
    # Fault scenarios judge transient failed operations via error_budget; their
    # bench summary.ok is necessarily false when an allowed MISS/-800/-900
    # occurs inside the budget.  For those cases bench_ran only requires that
    # no verification (data corruption) failure happened.
    budget_case = any(
        (chk.get("type") == "error_budget")
        for chk in (case.get("checks") or [])
    )
    for rd in rounds:
        if rd.get("missing"):
            broken.append("%s: missing %s" % (rd["round"], rd["missing"]))
        if rd.get("nonzero_rc"):
            broken.append("%s: nonzero_rc %s" % (rd["round"], rd["nonzero_rc"]))
        if not rd.get("ok", True):
            if not budget_case or rd.get("verify_failures"):
                summary_bad.append(rd["round"])
    dead = [rd["round"] for rd in rounds if not rd["req_per_sec"]]
    checks.append({"type": "bench_ran",
                   "ok": not broken and not dead and not summary_bad,
                   "missing": broken, "zero_throughput_rounds": dead,
                   "summary_not_ok": summary_bad})

    # A fault that never fired / failed to restore / was lost at round end means
    # the case verified nothing and cannot PASS.  Check the declared count per
    # round against the results actually produced, not only results present.
    declared_faults = case.get("faults") or []
    injected = result.get("faults") or []
    if declared_faults:
        expected_faults = len(declared_faults) * len(rounds)
        bad_faults = [x for x in injected if not x.get("ok")]
        checks.append({"type": "fault_executed",
                       "ok": (len(injected) == expected_faults and not bad_faults),
                       "expected": expected_faults,
                       "injected": len(injected), "failed": bad_faults[:5]})

    # Shared keyspace: the reader wrote nothing, so the run only means something if
    # every process agreed on prefix/key_size and the written ranges tile [0, nr).
    if case.get("scenario") in ("shared_verify", "replica_verify",
                                "write_verify_after_fault",
                                "put_crash_after_rdma",
                                "byte_watermark_eviction"):
        bad_ks = []
        for rd in rounds:
            bad_ks.extend(rd.get("keyspace_problems") or [])
        checks.append({"type": "shared_keyspace", "ok": not bad_ks,
                       "problems": bad_ks[:5]})

    clock_offset = float(result.get("clock_offset") or 0.0)
    procs_info = result.get("procs") or {}

    def _in_window(rd, sample, skip_start=0.0, end_pad=0.0):
        start_ts = rd.get("clients_started_ts")
        end_ts = rd.get("clients_done_ts")
        at = sample.get("t")
        if at is None or start_ts is None or end_ts is None:
            return True
        try:
            driver_t = float(at) - clock_offset
        except (TypeError, ValueError):
            return True
        if driver_t < float(start_ts) + skip_start:
            return False
        if driver_t > float(end_ts) + end_pad:
            return False
        return True

    for chk in case["checks"]:
        t = (chk.get("type") or "").strip()
        if t == "zero_error":
            checks.append({"type": t, "ok": not all_errs, "detail": all_errs})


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
            role_keys = [k for k in chk
                         if k.startswith(("allow_", "forbid_",
                                          "max_failed_ratio_"))]
            if not role_keys:
                allowed = dict((k, v) for k, v in all_errs.items()
                               if k in allow)
                forbidden = dict((k, v) for k, v in all_errs.items()
                                 if k in forbid)
                transient_allow = _codes(chk.get("transient_allow"))
                transient_actions = _codes(
                    chk.get("transient_actions") or "scale_stop")
                transient_pre = float(chk.get("transient_pre_sec") or 5.0)
                transient_grace = float(
                    chk.get("transient_grace_sec") or 30.0)
                transient_allowed = {}
                transient_outside = {}
                transient_detail = None
                transient_codes = set(
                    k for k in all_errs
                    if k in transient_allow
                    and k not in allow and k not in forbid)
                if transient_codes:
                    windows_by_round = []
                    for rd in rounds:
                        wins = []
                        for f in (rd.get("faults") or []):
                            if not f.get("ok"):
                                continue
                            action = str(f.get("action") or "")
                            if action not in transient_actions:
                                continue
                            try:
                                f_ts = float(f.get("ts"))
                                f_dur = float(f.get("duration") or 0.0)
                            except (TypeError, ValueError):
                                continue
                            wins.append((f_ts - transient_pre,
                                         f_ts + max(0.0, f_dur)
                                         + transient_grace))
                        windows_by_round.append(wins)
                    in_window = {}
                    out_window = {}
                    for rd, wins in zip(rounds, windows_by_round):
                        for _cn, st in (rd.get("client_stats") or {}).items():
                            tl = st.get("error_times") or {}
                            for sec_s, row in tl.items():
                                try:
                                    # error_times uses the client clock; convert to driver time.
                                    sec = float(sec_s) - clock_offset
                                except (TypeError, ValueError):
                                    continue
                                inside = any(a <= sec <= b
                                             for a, b in wins)
                                for code_raw, cnt_raw in (row or {}).items():
                                    code = str(code_raw)
                                    if code not in transient_codes:
                                        continue
                                    cnt = int(cnt_raw)
                                    if cnt <= 0:
                                        continue
                                    if inside:
                                        in_window[code] = (
                                            in_window.get(code, 0) + cnt)
                                    else:
                                        out_window[code] = (
                                            out_window.get(code, 0) + cnt)
                    # Any count not attributed by error_times fails closed:
                    # it is treated as outside the allowed window.
                    for code in sorted(transient_codes):
                        total = int(all_errs.get(code) or 0)
                        ok_cnt = min(total, in_window.get(code, 0))
                        outside_cnt = out_window.get(code, 0)
                        rem = total - ok_cnt - outside_cnt
                        if rem > 0:
                            outside_cnt += rem
                        if ok_cnt > 0:
                            transient_allowed[code] = ok_cnt
                        if outside_cnt > 0:
                            transient_outside[code] = outside_cnt
                    transient_detail = {
                        "allow": sorted(transient_codes),
                        "actions": sorted(transient_actions),
                        "pre_margin_sec": transient_pre,
                        "post_grace_sec": transient_grace,
                        "windows": [[[round(a, 3), round(b, 3)]
                                     for a, b in w]
                                    for w in windows_by_round],
                        "allowed_seen": transient_allowed,
                        "outside_window": transient_outside,
                    }
                unexpected = dict(
                    (k, v) for k, v in all_errs.items()
                    if k not in allow and k not in forbid
                    and k not in transient_codes)
                for code, cnt in transient_outside.items():
                    unexpected[code] = unexpected.get(code, 0) + cnt
                ok = not forbidden and not unexpected
                detail = {"allowed_seen": allowed, "forbidden_seen": forbidden,
                          "unexpected": unexpected}
                if transient_detail is not None:
                    detail["transient"] = transient_detail
                limit = chk.get("max_failed_ratio")
                if limit:
                    tot = sum(int(r.get("kvs") or 0) for r in rounds)
                    bad = sum(int(r.get("failed_kvs") or 0) for r in rounds)
                    ratio = (bad / float(tot)) if tot else 0.0
                    detail.update(failed_kvs=bad, total_kvs=tot,
                                  failed_ratio=round(ratio, 5),
                                  max_failed_ratio=float(limit))
                    ok = ok and ratio <= float(limit)
                if "non_target_allow" in chk:
                    # Tighter fault-isolation verdict: clients on nodes that
                    # were not targeted by the scoped fault must only see the
                    # explicitly allowed baseline errors (e.g. MISS), while
                    # transient isolation errors are tolerated only on target
                    # nodes via the global budget above.
                    nt_allow = _codes(chk.get("non_target_allow"))
                    nt_forbid = forbid | _codes(chk.get("non_target_forbid"))
                    scope_actions = _codes(
                        chk.get("node_scope_actions") or "network_partition")
                    nt_errs = {}
                    nt_by_node = {}
                    nt_total = nt_failed = nt_clients = 0
                    target_nodes_by_round = []
                    nt_problems = []
                    tl_pre = float(chk.get("non_target_pre_sec") or 5.0)
                    tl_grace = float(chk.get("non_target_grace_sec") or 30.0)
                    tl_clients = 0
                    tl_buckets = 0
                    tl_unexpected = {}
                    tl_forbidden = {}
                    tl_by_node = {}
                    for rd in rounds:
                        t_nodes = set()
                        own_windows = {}
                        for f in (rd.get("faults") or []):
                            if not f.get("ok"):
                                continue
                            if str(f.get("action") or "") not in scope_actions:
                                continue
                            tgt = f.get("target")
                            node = (procs_info.get(tgt) or {}).get("node")
                            if node:
                                t_nodes.add(node)
                                try:
                                    f_ts = float(f.get("ts"))
                                    f_dur = float(f.get("duration") or 0.0)
                                except (TypeError, ValueError):
                                    continue
                                own_windows.setdefault(node, []).append(
                                    (f_ts - tl_pre, f_ts + f_dur + tl_grace))
                        target_nodes_by_round.append(sorted(t_nodes))
                        if not t_nodes:
                            nt_problems.append(
                                "round %s: no successful %s target node"
                                % (rd.get("round"),
                                   ",".join(sorted(scope_actions))))
                        for cname, st in (rd.get("client_stats") or {}).items():
                            node = (procs_info.get(cname) or {}).get("node")
                            if not node:
                                nt_problems.append(
                                    "round %s: client %s has no node mapping"
                                    % (rd.get("round"), cname))
                                continue
                            # Per-fault temporal attribution: transient
                            # isolation errors are allowed only on the node
                            # being isolated, during its fault window plus a
                            # bounded recovery grace.  Outside that window
                            # every node (including a future fault target) must
                            # stay on the baseline allow-list.
                            timeline = st.get("error_times") or {}
                            if "error_times" in st:
                                tl_clients += 1
                            for sec_s, row in timeline.items():
                                try:
                                    # error_times uses the client clock; convert to driver time.
                                    sec = float(sec_s) - clock_offset
                                except (TypeError, ValueError):
                                    continue
                                wins = own_windows.get(node) or []
                                in_own = any(a <= sec <= b for a, b in wins)
                                for code_raw, cnt_raw in (row or {}).items():
                                    code = str(code_raw)
                                    cnt = int(cnt_raw)
                                    if cnt <= 0:
                                        continue
                                    tl_buckets += 1
                                    if in_own:
                                        if code in nt_forbid:
                                            tl_forbidden[code] = (
                                                tl_forbidden.get(code, 0) + cnt)
                                            nr = tl_by_node.setdefault(
                                                node, {"unexpected": {},
                                                       "forbidden_seen": {}})
                                            nr["forbidden_seen"][code] = (
                                                nr["forbidden_seen"].get(code, 0)
                                                + cnt)
                                        continue
                                    if code in nt_allow:
                                        continue
                                    if code in nt_forbid:
                                        tl_forbidden[code] = (
                                            tl_forbidden.get(code, 0) + cnt)
                                        nr = tl_by_node.setdefault(
                                            node, {"unexpected": {},
                                                   "forbidden_seen": {}})
                                        nr["forbidden_seen"][code] = (
                                            nr["forbidden_seen"].get(code, 0)
                                            + cnt)
                                    else:
                                        tl_unexpected[code] = (
                                            tl_unexpected.get(code, 0) + cnt)
                                        nr = tl_by_node.setdefault(
                                            node, {"unexpected": {},
                                                   "forbidden_seen": {}})
                                        nr["unexpected"][code] = (
                                            nr["unexpected"].get(code, 0) + cnt)
                            if node in t_nodes:
                                continue
                            nt_clients += 1
                            nt_total += int(st.get("kvs") or 0)
                            nt_failed += int(st.get("failed_kvs") or 0)
                            row = nt_by_node.setdefault(node, {
                                "clients": 0, "kvs": 0, "failed_kvs": 0,
                                "error_counts": {}})
                            row["clients"] += 1
                            row["kvs"] += int(st.get("kvs") or 0)
                            row["failed_kvs"] += int(st.get("failed_kvs") or 0)
                            for k, v in (st.get("error_counts") or {}).items():
                                k = str(k)
                                v = int(v)
                                nt_errs[k] = nt_errs.get(k, 0) + v
                                row["error_counts"][k] = (
                                    row["error_counts"].get(k, 0) + v)
                    if nt_clients == 0:
                        nt_problems.append("no non-target client stats")
                    nt_allowed = dict((k, v) for k, v in nt_errs.items()
                                      if k in nt_allow)
                    nt_forbidden = dict((k, v) for k, v in nt_errs.items()
                                        if k in nt_forbid)
                    nt_unexpected = dict(
                        (k, v) for k, v in nt_errs.items()
                        if k not in nt_allow and k not in nt_forbid)
                    unaccounted = nt_failed - sum(nt_errs.values())
                    if unaccounted > 0:
                        nt_problems.append(
                            "failed_kvs exceeds error_counts by %d"
                            % unaccounted)
                    timeline_ok = (not tl_unexpected and not tl_forbidden)
                    if timeline_ok is False:
                        nt_problems.append(
                            "out-of-window isolation errors: unexpected=%s "
                            "forbidden=%s"
                            % (tl_unexpected, tl_forbidden))
                    nt_ok = (not nt_problems and not nt_forbidden
                             and not nt_unexpected and timeline_ok)
                    detail["non_target"] = {
                        "allow": sorted(nt_allow),
                        "forbid": sorted(nt_forbid),
                        "node_scope_actions": sorted(scope_actions),
                        "target_nodes_by_round": target_nodes_by_round,
                        "clients": nt_clients,
                        "total_kvs": nt_total,
                        "failed_kvs": nt_failed,
                        "allowed_seen": nt_allowed,
                        "forbidden_seen": nt_forbidden,
                        "unexpected": nt_unexpected,
                        "by_node": nt_by_node,
                        "problems": nt_problems[:6],
                        "timeline": {
                            "available": tl_clients > 0,
                            "clients": tl_clients,
                            "error_buckets": tl_buckets,
                            "pre_margin_sec": tl_pre,
                            "post_grace_sec": tl_grace,
                            "unexpected": tl_unexpected,
                            "forbidden_seen": tl_forbidden,
                            "by_node": tl_by_node,
                        },
                    }
                    ok = ok and nt_ok
                checks.append({"type": t, "ok": ok, "detail": detail})
            else:
                # Role-aware budget: per role (writer / reader / ...) collect
                # that role's errors, failures and ratio across all rounds.
                role_names = set()
                for rd in rounds:
                    for _cn, st in (rd.get("client_stats") or {}).items():
                        role_names.add(str(st.get("role") or "client"))
                if not role_names:
                    role_names = {"client"}
                role_details = {}
                all_forbidden = {}
                all_unexpected = {}
                overall_ok = True
                for role in sorted(role_names):
                    role_allow = allow | _codes(chk.get("allow_%s" % role))
                    role_forbid = forbid | _codes(chk.get("forbid_%s" % role))
                    role_errs = {}
                    tot = bad = 0
                    have_client_stats = False
                    for rd in rounds:
                        cs = rd.get("client_stats") or {}
                        if cs:
                            have_client_stats = True
                        for _cn, st in cs.items():
                            if str(st.get("role") or "client") != role:
                                continue
                            tot += int(st.get("kvs") or 0)
                            bad += int(st.get("failed_kvs") or 0)
                            for k, v in (st.get("error_counts") or {}).items():
                                role_errs[str(k)] = (role_errs.get(str(k), 0)
                                                     + int(v))
                        if not cs:
                            for k, v in rd.get("error_counts", {}).items():
                                role_errs[str(k)] = (role_errs.get(str(k), 0)
                                                     + int(v))
                            tot += int(rd.get("kvs") or 0)
                            bad += int(rd.get("failed_kvs") or 0)
                    seen = set(role_errs)
                    allowed = dict((k, v) for k, v in role_errs.items()
                                   if k in role_allow)
                    forbidden = dict((k, v) for k, v in role_errs.items()
                                     if k in role_forbid)
                    unexpected = dict((k, v) for k, v in role_errs.items()
                                      if k not in role_allow
                                      and k not in role_forbid)
                    r_ok = not forbidden and not unexpected
                    row = {"allowed_seen": allowed,
                           "forbidden_seen": forbidden,
                           "unexpected": unexpected,
                           "failed_kvs": bad, "total_kvs": tot}
                    limit = chk.get("max_failed_ratio_%s" % role,
                                    chk.get("max_failed_ratio"))
                    if limit not in (None, ""):
                        ratio = (bad / float(tot)) if tot else 0.0
                        row.update(failed_ratio=round(ratio, 5),
                                   max_failed_ratio=float(limit))
                        r_ok = r_ok and ratio <= float(limit)
                    row["ok"] = r_ok
                    role_details[role] = row
                    for k, v in forbidden.items():
                        all_forbidden[k] = all_forbidden.get(k, 0) + v
                    for k, v in unexpected.items():
                        all_unexpected[k] = all_unexpected.get(k, 0) + v
                    overall_ok = overall_ok and r_ok
                checks.append({"type": t, "ok": overall_ok, "detail": {
                    "roles": role_details,
                    "forbidden_seen": all_forbidden,
                    "unexpected": all_unexpected}})

        elif t == "reader_activity":
            min_probes = as_int(chk.get("min_probes"), 1)
            min_active = float(chk.get("min_active_sec") or 0.0)
            max_p99 = float(chk.get("max_p99_ms") or 0.0)
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("byte_watermark"), dict):
                        b = sd["byte_watermark"]
                        if b.get("role") == "reader":
                            blocks.append(b)
                if not blocks:
                    per.append((rd["round"], False,
                                {"detail": "no byte_watermark reader block"}))
                    continue
                probes = sum(int(b.get("probes") or 0) for b in blocks)
                success = sum(int(b.get("success") or 0) for b in blocks)
                misses = sum(int(b.get("misses") or 0) for b in blocks)
                verify_fail = sum(int(b.get("verify_failures") or 0)
                                  for b in blocks)
                active = max((float(b.get("active_sec") or 0.0)
                              for b in blocks), default=0.0)
                p99 = max((float(b.get("latency_p99_ms") or 0.0)
                           for b in blocks), default=0.0)
                errors = {}
                for b in blocks:
                    for k, v in (b.get("errors") or {}).items():
                        errors[str(k)] = errors.get(str(k), 0) + int(v)
                problems = []
                if probes < min_probes:
                    problems.append("probes=%d < min_probes=%d"
                                    % (probes, min_probes))
                if success + misses <= 0:
                    problems.append("no successful or MISS probes")
                if active < min_active:
                    problems.append("active_sec=%.2f < min_active_sec=%.2f"
                                    % (active, min_active))
                if verify_fail:
                    problems.append("verify_failures=%d" % verify_fail)
                if max_p99 > 0 and p99 > max_p99:
                    problems.append("p99=%.1fms > max_p99_ms=%.1f"
                                    % (p99, max_p99))
                detail = {
                    "readers": len(blocks),
                    "probes": probes,
                    "success": success,
                    "misses": misses,
                    "errors": errors,
                    "active_sec": round(active, 2),
                    "latency_p99_ms": round(p99, 2),
                    "problems": problems[:5],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "qp_reclaim":
            # Verify RDMA endpoint/QP resources in surviving processes return
            # to their pre-churn baseline after each scale_stop, i.e. endpoints
            # / QPs are reclaimed instead of accumulating across scale cycles.
            # Data: per-node metrics.jsonl with rec["te"][proc] scraped from
            # each process's TransferEngine /metrics (MC_TE_METRIC=1).
            tol_ratio = float(chk.get("tol_ratio", 0.15))
            tol_abs = float(chk.get("tol_abs", 1.0))
            settle_sec = float(chk.get("settle_sec", 10.0))
            min_cycles = as_int(chk.get("min_cycles"), 1)
            target_name = str(chk.get("target") or "").strip()
            per = []
            for rd in result["rounds"]:
                problems = []
                node_map = rd.get("node_metrics_local") or {}
                series = {}
                loaded_nodes = 0
                for _node_name, path in sorted(node_map.items()):
                    samples = load_metrics(path)
                    if samples:
                        loaded_nodes += 1
                    for smp in samples:
                        ts = smp.get("t")
                        if ts is None:
                            continue
                        te = smp.get("te") or {}
                        if not isinstance(te, dict):
                            continue
                        for pname, tm in te.items():
                            if not isinstance(tm, dict):
                                continue
                            row = series.setdefault(pname, [])
                            if not tm:
                                continue
                            row.append((
                                float(ts),
                                tm.get("mooncake_te_endpoints_active"),
                                tm.get("mooncake_te_qps_active"),
                                tm.get("mooncake_te_endpoints_waiting"),
                            ))
                for pname in list(series):
                    rows = sorted(series[pname], key=lambda r: r[0])
                    series[pname] = [
                        r for r in rows
                        if r[1] is not None and r[2] is not None
                    ]

                faults = rd.get("faults") or []
                starts = [f for f in faults
                          if f.get("action") in ("scale_start", "scale_up",
                                                 "start") and f.get("ok")]
                stops = [f for f in faults
                         if f.get("action") in ("scale_stop", "scale_down",
                                                "stop") and f.get("ok")]
                stopped_targets = set()
                for f in stops:
                    if f.get("target"):
                        stopped_targets.add(str(f.get("target")))
                if target_name:
                    stopped_targets.add(target_name)
                ts_offset = float(result.get("clock_offset") or 0.0)
                stops_ts = sorted(float(f.get("ts") or 0.0) + ts_offset
                                  for f in stops if f.get("ts"))
                starts_ts = sorted(float(f.get("ts") or 0.0) + ts_offset
                                   for f in starts if f.get("ts"))
                # case["procs"] is a list of (name, raw_dict) tuples, while
                # result["procs"] maps name -> Proc runtime object.  Accept
                # tuple, dict or object entries so evaluate() works on both
                # loaded case data and ad-hoc test results.
                expected = []
                for item in (case.get("procs") or []):
                    if isinstance(item, (tuple, list)) and len(item) >= 2:
                        pname, pr = item[0], item[1]
                    elif isinstance(item, dict):
                        pname = item.get("name")
                        pr = item
                    else:
                        pname = getattr(item, "name", None)
                        pr = item
                    role = (pr.get("role") if isinstance(pr, dict)
                            else getattr(pr, "role", None))
                    if not role and pname:
                        # [proc] sections may omit role and infer it from the
                        # proc name prefix, same as load_cases().
                        role = str(pname).split("-")[0]
                    if not pname or str(role).strip().lower() == "master":
                        continue
                    if str(pname) not in stopped_targets:
                        expected.append(str(pname))
                survivors = sorted(n for n in expected
                                   if series.get(n))
                missing_series = sorted(n for n in expected
                                        if not series.get(n))
                if not node_map:
                    problems.append("no node_metrics_local (per-node TE "
                                    "metrics were not collected)")
                if loaded_nodes == 0:
                    problems.append("no node metrics.jsonl samples loaded")
                if not stops_ts:
                    problems.append("no successful scale_stop event with ts")
                elif len(stops_ts) < min_cycles:
                    problems.append("scale_stop events=%d < min_cycles=%d"
                                    % (len(stops_ts), min_cycles))
                if missing_series:
                    problems.append("missing TE metrics series for survivor "
                                    "proc(s): %s" % ", ".join(missing_series))
                if not survivors and expected:
                    problems.append("no survivor TE series")

                first_scale_ts = min(starts_ts + stops_ts) if (
                    starts_ts or stops_ts) else None
                proc_details = {}
                cycle_trends = []
                for pname in survivors:
                    rows = series[pname]
                    pre = []
                    if first_scale_ts is not None:
                        pre = [r for r in rows if r[0] < first_scale_ts - 0.5]
                    if not pre:
                        problems.append("%s: no baseline samples before first "
                                        "scale event" % pname)
                        continue
                    pre_tail = pre[-5:]
                    base_ep = max(float(r[1]) for r in pre_tail)
                    base_qp = max(float(r[2]) for r in pre_tail)
                    base_wait = max(float(r[3] or 0.0) for r in pre_tail)
                    allow_ep = max(base_ep + tol_abs, base_ep * (1.0 + tol_ratio))
                    allow_qp = max(base_qp + tol_abs, base_qp * (1.0 + tol_ratio))
                    allow_wait = max(base_wait + tol_abs,
                                     base_wait * (1.0 + tol_ratio))
                    cycles = []
                    for idx, stop_ts in enumerate(stops_ts):
                        win_start = stop_ts + settle_sec
                        win_end = None
                        for st in starts_ts:
                            if st > stop_ts:
                                win_end = st
                                break
                        win = [r for r in rows
                               if r[0] >= win_start
                               and (win_end is None or r[0] < win_end)]
                        if not win:
                            cycles.append({
                                "stop_at": round(stop_ts, 1),
                                "samples": 0, "ok": False,
                                "reason": "no samples after settle_sec",
                            })
                            problems.append(
                                "%s cycle-%d: no TE samples in reclaim "
                                "window after settle %.1fs"
                                % (pname, idx + 1, settle_sec))
                            continue
                        max_ep = max(float(r[1]) for r in win)
                        max_qp = max(float(r[2]) for r in win)
                        max_wait = max(float(r[3] or 0.0) for r in win)
                        cyc_ok = (max_ep <= allow_ep + 1e-6
                                  and max_qp <= allow_qp + 1e-6
                                  and max_wait <= allow_wait + 1e-6)
                        cycles.append({
                            "stop_at": round(stop_ts, 1),
                            "samples": len(win),
                            "max_endpoints": max_ep,
                            "max_qps": max_qp,
                            "max_waiting": max_wait,
                            "ok": cyc_ok,
                        })
                        if not cyc_ok:
                            problems.append(
                                "%s cycle-%d after stop: endpoints=%g "
                                "(allow<=%g) qps=%g (allow<=%g) waiting=%g "
                                "(allow<=%g)"
                                % (pname, idx + 1, max_ep, allow_ep,
                                   max_qp, allow_qp, max_wait, allow_wait))
                    peak_ep = max(float(r[1]) for r in rows)
                    peak_qp = max(float(r[2]) for r in rows)
                    tail_rows = rows[-3:]
                    proc_details[pname] = {
                        "baseline_endpoints": base_ep,
                        "baseline_qps": base_qp,
                        "baseline_waiting": base_wait,
                        "allow_endpoints": allow_ep,
                        "allow_qps": allow_qp,
                        "allow_waiting": allow_wait,
                        "peak_endpoints": peak_ep,
                        "peak_qps": peak_qp,
                        "tail_endpoints": float(tail_rows[-1][1]),
                        "tail_qps": float(tail_rows[-1][2]),
                        "cycles": cycles,
                    }
                    cyc_eps = [c.get("max_endpoints") for c in cycles
                               if c.get("max_endpoints") is not None]
                    if (len(cyc_eps) >= 2
                            and all(b >= a for a, b in zip(
                                cyc_eps, cyc_eps[1:]))
                            and any(b > a for a, b in zip(
                                cyc_eps, cyc_eps[1:]))):
                        series = ",".join("%g" % x for x in cyc_eps)
                        cycle_trends.append("%s:%s" % (pname, series))
                        problems.append(
                            "%s endpoints grew monotonically across cycles: %s"
                            % (pname, series))
                detail = {
                    "loaded_nodes": loaded_nodes,
                    "total_nodes": len(node_map),
                    "stops": len(stops_ts),
                    "survivors": survivors,
                    "settle_sec": settle_sec,
                    "tol_ratio": tol_ratio,
                    "tol_abs": tol_abs,
                    "procs": proc_details,
                    "monotonic_endpoint_series": cycle_trends,
                    "problems": problems[:10],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_drop":
            target = (chk.get("target") or "").strip()
            within = parse_secs(chk.get("within"), 30)
            tol = float(chk.get("tolerance") or 0.0)
            hold_final = str(chk.get("hold_final") or "").strip().lower() in (
                "1", "true", "yes", "on")
            seg = ((result.get("procs") or {}).get(target) or {}).get("segment_bytes", 0)
            per = []
            for rd, samples in _metric_rounds(result):
                cap = [(s.get("t"), (s.get("metrics") or {}).get("master_total_capacity_bytes"))
                       for s in samples]
                cap = [(a, b) for a, b in cap if a and b]
                done = sorted(
                    [f for f in (rd.get("faults") or [])
                     if f.get("target") == target and f.get("ok") and f.get("ts")
                     and f.get("action") not in (
                         "scale_start", "scale_up", "start")],
                    key=lambda f: f.get("ts") or 0.0)
                if not cap or not done or not seg:
                    per.append((rd["round"], False, {
                        "target": target, "samples": len(cap),
                        "fault_seen": bool(done), "segment_bytes": seg}))
                    continue
                offset = float(result.get("clock_offset") or 0)
                limit = max(1.0, seg * tol)
                rows = []
                for idx, event in enumerate(done):
                    ts = event["ts"] + offset
                    next_ts = (done[idx + 1]["ts"] + offset
                               if idx + 1 < len(done) else None)
                    before = [c for c in cap if c[0] <= ts]
                    if not before:
                        rows.append((False, {
                            "target": target,
                            "detail": "no capacity sample before the fault"}))
                        continue
                    cap_before = before[-1][1]
                    expect = cap_before - seg
                    # Segment release happens in steps: unmount, reclaim when
                    # the TTL expires, drop again when the client exits. Check
                    # every matching event, bounded by the next event on the
                    # same target so repeated scale cycles stay ordered.
                    hit = None
                    for at, val in cap:
                        if at <= ts:
                            continue
                        if next_ts is not None and at >= next_ts:
                            break
                        if abs(val - expect) <= limit:
                            hit = (at, val)
                            break
                    tail = [c for c in cap if c[0] > ts]
                    last_v = tail[-1][1] if tail else cap_before
                    row_ok = hit is not None and (hit[0] - ts) <= within
                    if hold_final and idx == len(done) - 1:
                        row_ok = (row_ok and bool(tail)
                                  and abs(last_v - expect) <= limit)
                    detail_row = {
                        "target": target,
                        "before_gib": round(cap_before / 2.0 ** 30, 2),
                        "expect_gib": round(expect / 2.0 ** 30, 2),
                        "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                        "hit_after_s": round(hit[0] - ts, 1) if hit else None,
                        "last_gib": round(last_v / 2.0 ** 30, 2),
                        "segment_gib": round(seg / 2.0 ** 30, 2),
                        "within": within, "hold_final": hold_final}
                    if len(done) > 1:
                        detail_row["event_index"] = idx + 1
                        detail_row["at"] = event.get("at")
                    rows.append((row_ok, detail_row))
                if len(rows) == 1:
                    per.append((rd["round"], rows[0][0], rows[0][1]))
                else:
                    event_rows = []
                    for row_ok, row_detail in rows:
                        item = dict(row_detail)
                        item["ok"] = row_ok
                        event_rows.append(item)
                    per.append((rd["round"],
                                all(r[0] for r in rows),
                                {"target": target, "events": event_rows,
                                 "within": within, "hold_final": hold_final}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_drop_total":
            targets = [x.strip() for x in
                       str(chk.get("targets") or "").split(",") if x.strip()]
            within = parse_secs(chk.get("within"), 60)
            tol = float(chk.get("tolerance") or 0.02)
            per = []
            for rd, samples in _metric_rounds(result):
                cap = [(s.get("t"), (s.get("metrics") or {}).get(
                    "master_total_capacity_bytes")) for s in samples]
                cap = [(a, b) for a, b in cap if a and b is not None]
                procs = result.get("procs") or {}
                seg_by_target = {}
                missing = []
                for tgt in targets:
                    seg = (procs.get(tgt) or {}).get("segment_bytes", 0)
                    if not seg:
                        missing.append(tgt)
                    seg_by_target[tgt] = seg
                fault_ts = []
                for tgt in targets:
                    done = [f for f in (rd.get("faults") or [])
                            if f.get("target") == tgt and f.get("ok")
                            and f.get("ts")]
                    if done:
                        fault_ts.append(done[-1]["ts"]
                                        + float(result.get("clock_offset") or 0))
                if not cap or not targets or missing or len(fault_ts) != len(targets):
                    per.append((rd["round"], False, {
                        "targets": targets, "samples": len(cap),
                        "missing_procs": missing,
                        "faults_seen": len(fault_ts),
                        "segments_gib": {
                            k: round(v / 2.0 ** 30, 2)
                            for k, v in seg_by_target.items() if v}}))
                    continue
                t_first = min(fault_ts)
                t_last = max(fault_ts)
                before = [c for c in cap if c[0] <= t_first]
                if not before:
                    per.append((rd["round"], False, {
                        "targets": targets,
                        "detail": "no capacity sample before the fault(s)"}))
                    continue
                cap_before = before[-1][1]
                total_seg = sum(seg_by_target.values())
                expect = cap_before - total_seg
                limit = max(1.0, total_seg * tol)
                hit = None
                for at, val in cap:
                    if at <= t_first:
                        continue
                    if abs(val - expect) <= limit:
                        hit = (at, val)
                        break
                tail = [c for c in cap if c[0] > t_first]
                last_v = tail[-1][1] if tail else cap_before
                ok = (hit is not None
                      and (hit[0] - t_last) <= within
                      and abs(last_v - expect) <= limit)
                per.append((rd["round"], ok, {
                    "targets": targets,
                    "before_gib": round(cap_before / 2.0 ** 30, 2),
                    "expect_gib": round(expect / 2.0 ** 30, 2),
                    "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                    "hit_after_s": round(hit[0] - t_last, 1) if hit else None,
                    "last_gib": round(last_v / 2.0 ** 30, 2),
                    "segment_gib": round(total_seg / 2.0 ** 30, 2),
                    "within": within}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "used_capacity_recovered":
            within = parse_secs(chk.get("within"), 60)
            tol = float(chk.get("tolerance") or 0.05)
            metric = "master_allocated_bytes"
            per = []
            for rd, samples in _metric_rounds(result):
                series = [(s.get("t"), (s.get("metrics") or {}).get(metric))
                          for s in samples]
                series = [(a, b) for a, b in series
                          if a is not None and b is not None]
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok") and f.get("ts")]
                if not series or not events:
                    per.append((rd["round"], False, {
                        "samples": len(series), "event_seen": bool(events)}))
                    continue
                ev = events[-1]
                ts = ev["ts"] + float(result.get("clock_offset") or 0)
                before = [v for at, v in series if at <= ts]
                if not before:
                    per.append((rd["round"], False, {
                        "detail": "no %s sample before the event" % metric}))
                    continue
                baseline = min(before)
                peak = max(v for _at, v in series)
                rise = peak - baseline
                if rise <= 0:
                    per.append((rd["round"], False, {
                        "metric": metric,
                        "baseline_mb": round(baseline / 2.0 ** 20, 3),
                        "peak_mb": round(peak / 2.0 ** 20, 3),
                        "detail": "no allocated-bytes rise observed"}))
                    continue
                limit = max(1.0, rise * tol)
                hit = None
                for at, val in series:
                    if at <= ts:
                        continue
                    if abs(val - baseline) <= limit:
                        hit = (at, val)
                        break
                tail = [v for at, v in series if at > ts]
                last_v = tail[-1] if tail else None
                ok = (hit is not None and (hit[0] - ts) <= within
                      and last_v is not None
                      and abs(last_v - baseline) <= limit)
                per.append((rd["round"], ok, {
                    "metric": metric,
                    "baseline_mb": round(baseline / 2.0 ** 20, 3),
                    "peak_mb": round(peak / 2.0 ** 20, 3),
                    "last_mb": round(last_v / 2.0 ** 20, 3)
                    if last_v is not None else None,
                    "hit_after_s": round(hit[0] - ts, 1) if hit else None,
                    "within": within, "tolerance": tol}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "master_alive":
            per = []
            for rd in rounds:
                mm = rd.get("master_metrics_final") or {}
                have_cap = "master_total_capacity_bytes" in mm
                stopping = mm.get("master_stopping")
                ok = have_cap and (stopping is None or float(stopping) == 0.0)
                per.append((rd["round"], ok, {
                    "metrics_reachable": have_cap,
                    "master_stopping": stopping,
                    "metrics_keys": len(mm)}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "fault_survived":
            per = []
            for rd in rounds:
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok")
                          and str(f.get("action") or "").startswith("network_")]
                problems = []
                targets = []
                if not events:
                    problems.append("no successful network fault in round")
                for f in events:
                    tgt = f.get("target")
                    targets.append(tgt)
                    if f.get("alive_after") is not True:
                        problems.append("%s not alive after network fault" % tgt)
                per.append((rd["round"], not problems, {
                    "targets": targets,
                    "alive_after": (all(f.get("alive_after") is True
                                        for f in events) if events else None),
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_rise":
            target = (chk.get("target") or "").strip()
            within = parse_secs(chk.get("within"), 30)
            tol = float(chk.get("tolerance") or 0.0)
            seg = ((result.get("procs") or {}).get(target) or {}).get(
                "segment_bytes", 0)
            per = []
            for rd, samples in _metric_rounds(result):
                cap = [(s.get("t"), (s.get("metrics") or {}).get(
                    "master_total_capacity_bytes")) for s in samples]
                cap = [(a, b) for a, b in cap if a and b is not None]
                done = sorted(
                    [f for f in (rd.get("faults") or [])
                     if f.get("target") == target and f.get("ok") and f.get("ts")
                     and f.get("action") in ("scale_start", "scale_up", "start")],
                    key=lambda f: f.get("ts") or 0.0)
                if not cap or not done or not seg:
                    per.append((rd["round"], False, {
                        "target": target, "samples": len(cap),
                        "event_seen": bool(done), "segment_bytes": seg}))
                    continue
                offset = float(result.get("clock_offset") or 0)
                limit = max(1.0, seg * tol)
                rows = []
                for idx, event in enumerate(done):
                    ts = event["ts"] + offset
                    next_ts = (done[idx + 1]["ts"] + offset
                               if idx + 1 < len(done) else None)
                    before = [c for c in cap if c[0] <= ts]
                    if not before:
                        rows.append((False, {
                            "target": target,
                            "detail": "no capacity sample before the scale event"}))
                        continue
                    cap_before = before[-1][1]
                    expect = cap_before + seg
                    hit = None
                    for at, val in cap:
                        if at <= ts:
                            continue
                        if next_ts is not None and at >= next_ts:
                            break
                        if abs(val - expect) <= limit:
                            hit = (at, val)
                            break
                    detail_row = {
                        "target": target,
                        "before_gib": round(cap_before / 2.0 ** 30, 2),
                        "expect_gib": round(expect / 2.0 ** 30, 2),
                        "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                        "hit_after_s": round(hit[0] - ts, 1) if hit else None,
                        "segment_gib": round(seg / 2.0 ** 30, 2),
                        "within": within}
                    if len(done) > 1:
                        detail_row["event_index"] = idx + 1
                        detail_row["at"] = event.get("at")
                    rows.append((
                        hit is not None and (hit[0] - ts) <= within,
                        detail_row))
                if len(rows) == 1:
                    per.append((rd["round"], rows[0][0], rows[0][1]))
                else:
                    event_rows = []
                    for row_ok, row_detail in rows:
                        item = dict(row_detail)
                        item["ok"] = row_ok
                        event_rows.append(item)
                    per.append((rd["round"],
                                all(r[0] for r in rows),
                                {"target": target, "events": event_rows,
                                 "within": within}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_recovered":
            within = parse_secs(chk.get("within"), 60)
            tol = float(chk.get("tolerance") or 0.02)
            settle = float(chk.get("settle_sec") or 0.0)
            expected = float(result.get("total_gib") or 0) * float(1024 ** 3)
            per = []
            for rd, samples in _metric_rounds(result):
                cap = [(s.get("t"), (s.get("metrics") or {}).get(
                    "master_total_capacity_bytes")) for s in samples]
                cap = [(a, b) for a, b in cap if a and b is not None]
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok") and f.get("ts")
                          and f.get("action") in (
                              "restart", "stop", "network_partition",
                              "network_loss", "network_delay")]
                if not cap or not events:
                    per.append((rd["round"], False, {
                        "samples": len(cap), "event_seen": bool(events)}))
                    continue
                ev = events[-1]
                end_ts = (ev["ts"] + float(result.get("clock_offset") or 0)
                          + float(ev.get("duration") or 0) + settle)
                if expected <= 0:
                    per.append((rd["round"], False, {
                        "detail": "unknown expected total capacity"}))
                    continue
                limit = max(1.0, expected * tol)
                hit = None
                for at, val in cap:
                    if at < end_ts:
                        continue
                    if abs(val - expected) <= limit:
                        hit = (at, val)
                        break
                tail = [c for c in cap if c[0] >= end_ts]
                last = tail[-1][1] if tail else None
                ok = (hit is not None and (hit[0] - end_ts) <= within
                      and last is not None and abs(last - expected) <= limit)
                per.append((rd["round"], ok, {
                    "expected_gib": round(expected / 2.0 ** 30, 2),
                    "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                    "hit_after_s": round(hit[0] - end_ts, 1) if hit else None,
                    "last_gib": round(last / 2.0 ** 30, 2) if last is not None else None,
                    "within": within}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "capacity_final":
            expect_gib = float(chk.get("expect_gib") or 0)
            tol = float(chk.get("tolerance") or 0.02)
            per = []
            for rd, samples in _metric_rounds(result):
                vals = [(s.get("metrics") or {}).get(
                    "master_total_capacity_bytes") for s in samples]
                vals = [float(v) for v in vals if v is not None]
                if not vals:
                    per.append((rd["round"], False,
                                "no master_total_capacity_bytes samples"))
                    continue
                last = vals[-1]
                expect = expect_gib * float(1024 ** 3)
                if expect <= 0:
                    per.append((rd["round"], False,
                                "expect_gib must be > 0"))
                    continue
                diff = abs(last - expect) / expect
                per.append((rd["round"], diff <= tol, {
                    "last_gib": round(last / 2.0 ** 30, 2),
                    "expect_gib": expect_gib,
                    "diff": round(diff, 4),
                    "tolerance": tol,
                    "samples": len(vals)}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "eviction_pressure_relief":
            target = (chk.get("target") or "").strip()
            min_pre_evicted = float(chk.get("min_pre_evicted", 1))
            min_alloc_ratio = float(chk.get("min_alloc_ratio", 0.5))
            pre_window = parse_secs(chk.get("pre_window_sec"), 20)
            settle = parse_secs(chk.get("settle_sec"), 15)
            max_post_ratio = float(chk.get("max_post_rate_ratio", 0.25))
            seg = ((result.get("procs") or {}).get(target) or {}).get(
                "segment_bytes", 0)
            per = []
            for rd, samples in _metric_rounds(result):
                rows = []
                for s in samples:
                    m = s.get("metrics") or {}
                    if s.get("t") is None:
                        continue
                    rows.append({
                        "t": s.get("t"),
                        "evicted": m.get("master_evicted_key_count"),
                        "eviction_rounds": m.get(
                            "master_successful_evictions_total"),
                        "allocated": m.get("master_allocated_bytes"),
                        "capacity": m.get("master_total_capacity_bytes"),
                        "key_count": m.get("master_key_count"),
                    })
                done = sorted(
                    [f for f in (rd.get("faults") or [])
                     if f.get("target") == target and f.get("ok") and f.get("ts")
                     and f.get("action") in ("scale_start", "scale_up", "start")],
                    key=lambda f: f.get("ts") or 0.0)
                if not rows or not done or not seg:
                    per.append((rd["round"], False, {
                        "target": target, "samples": len(rows),
                        "event_seen": bool(done), "segment_bytes": seg}))
                    continue
                ev_ts = done[-1]["ts"] + float(result.get("clock_offset") or 0)
                series = [(r["t"], r["evicted"]) for r in rows
                          if r.get("evicted") is not None]
                metric = "master_evicted_key_count"
                if len(series) < 3 or max(v for _t, v in series) <= min(
                        v for _t, v in series):
                    series = [(r["t"], r["eviction_rounds"]) for r in rows
                              if r.get("eviction_rounds") is not None]
                    metric = "master_successful_evictions_total"
                pre_rows = [(at, val) for at, val in series if at <= ev_ts]
                pre_win = [(at, val) for at, val in pre_rows
                           if at >= ev_ts - pre_window]
                if len(pre_win) < 2:
                    pre_win = pre_rows
                if len(series) < 3 or len(pre_win) < 2:
                    per.append((rd["round"], False, {
                        "target": target, "metric": metric,
                        "samples": len(series), "problems": [
                            "too few eviction samples around the event"]}))
                    continue
                pre_delta = pre_win[-1][1] - pre_win[0][1]
                pre_span = max(1e-6, pre_win[-1][0] - pre_win[0][0])
                pre_rate = pre_delta / pre_span
                ratios = []
                for r in rows:
                    if (r["t"] <= ev_ts and r.get("capacity")
                            and r.get("allocated") is not None
                            and r["capacity"] > 0):
                        ratios.append(r["allocated"] / float(r["capacity"]))
                pre_peak_ratio = max(ratios) if ratios else 0.0
                late_start = ev_ts + settle
                post_win = [(at, val) for at, val in series
                            if at >= late_start]
                if len(post_win) < 2:
                    per.append((rd["round"], False, {
                        "target": target, "metric": metric,
                        "pre_evicted": int(round(pre_delta)),
                        "post_samples": len(post_win),
                        "problems": [
                            "too few post-scale samples after settle window"]}))
                    continue
                post_delta = post_win[-1][1] - post_win[0][1]
                post_span = max(1e-6, post_win[-1][0] - post_win[0][0])
                post_rate = post_delta / post_span
                rate_ratio = (post_rate / pre_rate) if pre_rate > 0 else None
                cap_pre = [r["capacity"] for r in rows
                           if r["t"] <= ev_ts and r.get("capacity")]
                cap_post = [r["capacity"] for r in rows
                            if r["t"] > ev_ts and r.get("capacity")]
                cap_before = cap_pre[-1] if cap_pre else None
                cap_last = cap_post[-1] if cap_post else None
                cap_ok = (cap_before is not None and cap_last is not None
                          and abs(cap_last - (cap_before + seg))
                          <= max(1.0, seg * 0.02))
                last_alloc = rows[-1].get("allocated")
                last_cap = rows[-1].get("capacity")
                last_keys = rows[-1].get("key_count")
                problems = []
                if pre_delta < min_pre_evicted:
                    problems.append(
                        "pre-scale evicted=%d < min_pre_evicted=%s"
                        % (int(round(pre_delta)), min_pre_evicted))
                if pre_peak_ratio < min_alloc_ratio:
                    problems.append(
                        "pre-scale peak alloc ratio %.3f < %.3f"
                        % (pre_peak_ratio, min_alloc_ratio))
                if rate_ratio is None:
                    problems.append("pre-scale eviction rate is zero")
                elif rate_ratio > max_post_ratio:
                    problems.append(
                        "post-scale late eviction rate ratio %.3f > %.3f"
                        % (rate_ratio, max_post_ratio))
                if not cap_ok:
                    problems.append(
                        "capacity after scale-out %s != before+segment %s"
                        % (cap_last, (cap_before + seg)
                           if cap_before is not None else None))
                if (last_alloc is not None and last_cap
                        and last_alloc > last_cap * 1.02):
                    problems.append(
                        "final allocated bytes exceed capacity (%s > %s)"
                        % (last_alloc, last_cap))
                if not last_keys or last_keys <= 0:
                    problems.append("final master_key_count is zero")
                detail = {
                    "target": target,
                    "metric": metric,
                    "pre_evicted": int(round(pre_delta)),
                    "pre_rate_keys_s": round(pre_rate, 1),
                    "pre_peak_alloc_ratio": round(pre_peak_ratio, 3),
                    "post_evicted": int(round(post_delta)),
                    "post_rate_keys_s": round(post_rate, 1),
                    "post_rate_ratio": (round(rate_ratio, 3)
                                        if rate_ratio is not None else None),
                    "capacity_before_gib": (round(cap_before / 2.0 ** 30, 2)
                                            if cap_before else None),
                    "capacity_last_gib": (round(cap_last / 2.0 ** 30, 2)
                                          if cap_last else None),
                    "last_allocated_gib": (round(last_alloc / 2.0 ** 30, 2)
                                           if last_alloc is not None else None),
                    "last_keys": int(last_keys or 0),
                    "problems": problems[:5],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "post_verify":
            min_verified = int(chk.get("min_verified", 1))
            per = []
            for rd in rounds:
                blocks = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("post_verify"), dict):
                        blocks.append(sd["post_verify"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no post_verify scenario_data"}))
                    continue
                objects = sum(int(b.get("objects") or 0) for b in blocks)
                verified = sum(int(b.get("verified_ok") or 0) for b in blocks)
                missing = sum(int(b.get("missing") or 0) for b in blocks)
                mismatch = sum(int(b.get("mismatch") or 0) for b in blocks)
                short_batch = sum(int(b.get("short_batch") or 0)
                                  for b in blocks)
                read_errors = sum(int(b.get("read_errors") or 0)
                                  for b in blocks)
                codes = {}
                for b in blocks:
                    for k, v in (b.get("error_codes") or {}).items():
                        codes[str(k)] = codes.get(str(k), 0) + int(v)
                bad_codes = sorted(k for k in codes
                                   if k not in ("MISS",))
                problems = []
                if objects <= 0:
                    problems.append("no keys verified")
                if mismatch:
                    problems.append("payload mismatch=%d" % mismatch)
                if short_batch:
                    problems.append("short_batch=%d" % short_batch)
                if read_errors:
                    problems.append("read_errors=%d" % read_errors)
                if bad_codes:
                    problems.append("unexpected codes=%s" % bad_codes)
                if verified < min_verified:
                    problems.append("verified_ok=%d < min_verified=%d"
                                    % (verified, min_verified))
                detail = {
                    "objects": objects,
                    "verified_ok": verified,
                    "missing": missing,
                    "mismatch": mismatch,
                    "short_batch": short_batch,
                    "read_errors": read_errors,
                    "codes": codes,
                    "problems": problems[:5],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "key_count_final":
            expect = float(chk.get("expect") or 0)
            tol = float(chk.get("tolerance") or 0)
            per = []
            for rd, samples in _metric_rounds(result):
                vals = [s["metrics"]["master_key_count"] for s in samples
                        if s.get("metrics")
                        and "master_key_count" in s["metrics"]]
                if not vals:
                    per.append((rd["round"], False,
                                "no master_key_count samples"))
                    continue
                last = float(vals[-1])
                if expect == 0:
                    ok = last <= tol
                    diff = last
                else:
                    diff = abs(last - expect) / expect
                    ok = diff <= tol
                per.append((rd["round"], ok, {
                    "final": int(last), "expect": int(expect),
                    "diff": round(diff, 6), "tolerance": tol,
                    "samples": len(vals)}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "replica_distribution":
            min_endpoints = int(chk.get("min_endpoints") or 2)
            expect_rep = chk.get("expect_replicas")
            min_share = float(chk.get("min_share") or 0.0)
            max_share = float(chk.get("max_share") or 1.0)
            per = []
            for rd in rounds:
                allocs = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("allocation"), dict):
                        allocs.append(sd["allocation"])
                if not allocs:
                    per.append((rd["round"], False, {
                        "detail": "no allocation scenario_data"}))
                    continue
                objects = sum(int(a.get("objects") or 0) for a in allocs)
                bad = sum(int(a.get("bad_count") or 0) for a in allocs)
                shared = sum(int(a.get("shared_endpoint_objects") or 0)
                             for a in allocs)
                expected_vals = set(int(a.get("replicas_expected") or 0)
                                    for a in allocs)
                endpoints = {}
                replica_counts = {}
                for a in allocs:
                    for ep, cnt in (a.get("endpoint_counts") or {}).items():
                        endpoints[ep] = endpoints.get(ep, 0) + int(cnt)
                    for rc, cnt in (a.get("replica_counts") or {}).items():
                        replica_counts[str(rc)] = (replica_counts.get(str(rc), 0)
                                                   + int(cnt))
                total_eps = sum(endpoints.values()) or 1
                shares = dict((ep, round(cnt / float(total_eps), 4))
                              for ep, cnt in endpoints.items())
                exp_ok = (expected_vals == {int(expect_rep)}
                          if expect_rep else len(expected_vals) == 1)
                shares_ok = all(min_share <= v <= max_share
                                for v in shares.values())
                ok = (objects > 0 and bad == 0 and shared == 0 and exp_ok
                      and len(endpoints) >= min_endpoints and shares_ok)
                per.append((rd["round"], ok, {
                    "objects": objects, "bad": bad, "shared_endpoint_objects": shared,
                    "replicas_expected": sorted(expected_vals),
                    "replica_counts": replica_counts,
                    "endpoints": len(endpoints), "shares": shares,
                    "min_endpoints": min_endpoints}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "replica_audit":
            min_present = chk.get("min_present")
            max_present = chk.get("max_present")
            expect_complete = chk.get("expect_complete")
            max_processing = int(chk.get("max_processing") or 0)
            max_endpoints = chk.get("max_endpoints")
            min_endpoints = chk.get("min_endpoints")
            has_max_other = "max_other" in chk
            max_other = int(chk.get("max_other") or 0) if has_max_other else None
            match_key_count = str(chk.get("match_key_count") or "").strip().lower() in (
                "1", "true", "yes", "on")
            metrics_by_round = {}
            if match_key_count:
                for mrd, msamples in _metric_rounds(result):
                    metrics_by_round[mrd["round"]] = msamples
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("replica_audit"), dict):
                        blocks.append(sd["replica_audit"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no replica_audit scenario_data"}))
                    continue
                objects = sum(int(b.get("objects") or 0) for b in blocks)
                present = sum(int(b.get("present") or 0) for b in blocks)
                complete = sum(int(b.get("complete_replicas") or 0)
                               for b in blocks)
                processing = sum(int(b.get("processing_replicas") or 0)
                                 for b in blocks)
                other = sum(int(b.get("other_replicas") or 0)
                            for b in blocks)
                query_errors = sum(int(b.get("query_errors") or 0)
                                   for b in blocks)
                complete_counts = {}
                processing_counts = {}
                endpoints = {}
                examples = []
                for b in blocks:
                    for k, v in (b.get("complete_counts") or {}).items():
                        complete_counts[str(k)] = (complete_counts.get(
                            str(k), 0) + int(v))
                    for k, v in (b.get("processing_counts") or {}).items():
                        processing_counts[str(k)] = (processing_counts.get(
                            str(k), 0) + int(v))
                    for ep, v in (b.get("endpoints_complete") or {}).items():
                        endpoints[str(ep)] = endpoints.get(
                            str(ep), 0) + int(v)
                    examples.extend(b.get("examples") or [])
                problems = []
                if objects <= 0:
                    problems.append("no objects audited")
                if query_errors:
                    problems.append("query_errors=%d" % query_errors)
                if processing > max_processing:
                    problems.append("processing_replicas=%d > %d"
                                    % (processing, max_processing))
                if max_other is not None and other > max_other:
                    problems.append("other_replicas=%d > %d"
                                    % (other, max_other))
                if min_present is not None and present < int(min_present):
                    problems.append("present=%d < min_present=%s"
                                    % (present, min_present))
                if max_present is not None and present > int(max_present):
                    problems.append("present=%d > max_present=%s"
                                    % (present, max_present))
                if expect_complete is not None:
                    exp_c = int(expect_complete)
                    if sum(complete_counts.values()) != objects:
                        problems.append("complete_counts total != objects")
                    bad_keys = sum(v for k, v in complete_counts.items()
                                   if int(k) != exp_c)
                    if bad_keys:
                        problems.append(
                            "complete_replicas!=%d for %d keys"
                            % (exp_c, bad_keys))
                if max_endpoints is not None and len(endpoints) > int(max_endpoints):
                    problems.append("complete endpoints=%d > %s"
                                    % (len(endpoints), max_endpoints))
                if min_endpoints is not None and len(endpoints) < int(min_endpoints):
                    problems.append("complete endpoints=%d < %s"
                                    % (len(endpoints), min_endpoints))
                key_count = None
                if match_key_count:
                    samples = metrics_by_round.get(rd["round"]) or []
                    vals = [s["metrics"]["master_key_count"] for s in samples
                            if s.get("metrics")
                            and "master_key_count" in s["metrics"]]
                    if not vals:
                        problems.append("match_key_count: no master_key_count samples")
                    else:
                        key_count = int(vals[-1])
                        # Keys whose replicas are still PROCESSING are counted
                        # by master_key_count but hidden from
                        # get_replica_desc, so a surplus means processing
                        # residue (or otherwise non-readable metadata).
                        if key_count != present:
                            problems.append(
                                "master_key_count=%d != audit present=%d"
                                % (key_count, present))
                detail_row = {
                    "objects": objects,
                    "present": present,
                    "complete": complete,
                    "processing": processing,
                    "other": other,
                    "complete_counts": complete_counts,
                    "processing_counts": processing_counts,
                    "endpoints": len(endpoints),
                    "query_errors": query_errors,
                    "problems": problems[:6],
                    "examples": examples[:3],
                }
                if match_key_count:
                    detail_row["master_key_count"] = key_count
                per.append((rd["round"], not problems, detail_row))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "post_fault_read":
            expect = str(chk.get("expect") or "present").strip().lower()
            allow_absent = _codes(chk.get("allow") or "MISS,-704")
            if expect not in ("present", "absent"):
                checks.append({"type": t, "ok": False,
                               "detail": "expect must be present or absent"})
                continue
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("post_fault_read"), dict):
                        blocks.append(sd["post_fault_read"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no post_fault_read scenario_data"}))
                    continue
                problems = []
                agg = {"clients": len(blocks), "objects": 0, "success": 0,
                       "verified_ok": 0, "failed": 0, "misses": 0,
                       "verify_failures": 0, "dirty_reads": 0}
                codes_seen = {}
                for i, b in enumerate(blocks):
                    exp_objs = int(b.get("objects_expected") or 0)
                    succ = int(b.get("read_successful") or 0)
                    okc = int(b.get("read_verified_ok") or 0)
                    failed = int(b.get("read_failed") or 0)
                    misses = int(b.get("read_misses") or 0)
                    vfail = int(b.get("read_verify_failures") or 0)
                    dirty = int(b.get("dirty_reads") or 0)
                    r_codes = b.get("read_error_counts") or {}
                    for k, v in r_codes.items():
                        codes_seen[str(k)] = codes_seen.get(
                            str(k), 0) + int(v)
                    agg["objects"] += exp_objs
                    agg["success"] += succ
                    agg["verified_ok"] += okc
                    agg["failed"] += failed
                    agg["misses"] += misses
                    agg["verify_failures"] += vfail
                    agg["dirty_reads"] += dirty
                    who = b.get("role") or ("client%d" % (i + 1))
                    if exp_objs <= 0:
                        problems.append("%s expected objects=0" % who)
                    if expect == "present":
                        if not (succ == exp_objs and okc == exp_objs
                                and failed == 0 and vfail == 0
                                and misses == 0 and dirty == 0
                                and not r_codes):
                            problems.append(
                                "%s present-read: ok=%d verified=%d/%d "
                                "failed=%d misses=%d verify_fail=%d dirty=%d "
                                "codes=%s"
                                % (who, succ, okc, exp_objs, failed,
                                   misses, vfail, dirty, r_codes))
                    else:
                        bad_codes = sorted(k for k in r_codes
                                           if k not in allow_absent)
                        total_codes = sum(int(v) for v in r_codes.values())
                        if not (succ == 0 and okc == 0
                                and failed == exp_objs and vfail == 0
                                and dirty == 0 and not bad_codes
                                and total_codes == exp_objs):
                            problems.append(
                                "%s absent-read: ok=%d failed=%d/%d "
                                "verify_fail=%d dirty=%d bad_codes=%s "
                                "codes=%s"
                                % (who, succ, failed, exp_objs, vfail,
                                   dirty, bad_codes, r_codes))
                detail = dict(agg)
                detail["expect"] = expect
                detail["codes"] = codes_seen
                detail["problems"] = problems[:6]
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "no_dirty_read":
            allow = _codes(chk.get("allow") or "-703,-704,MISS")
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("put_crash"), dict):
                        blocks.append(sd["put_crash"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no put_crash scenario_data"}))
                    continue
                problems = []
                agg = {"clients": len(blocks), "objects": 0,
                       "processing_replicas": 0, "complete_replicas": 0,
                       "read_success": 0, "read_failed": 0,
                       "dirty_reads": 0}
                codes_seen = {}
                for i, b in enumerate(blocks):
                    who = b.get("role") or ("client%d" % (i + 1))
                    d = b.get("during") or {}
                    objs = int(d.get("objects") or 0)
                    proc_n = int(d.get("processing_replicas") or 0)
                    comp_n = int(d.get("complete_replicas") or 0)
                    rs = int(d.get("read_success") or 0)
                    rf = int(d.get("read_failed") or 0)
                    dirty = int(d.get("dirty_reads") or 0)
                    vfail = int(d.get("read_verify_failures") or 0)
                    qerr = int(d.get("query_errors") or 0)
                    r_codes = d.get("read_error_codes") or {}
                    for k, v in r_codes.items():
                        codes_seen[str(k)] = codes_seen.get(
                            str(k), 0) + int(v)
                    agg["objects"] += objs
                    agg["processing_replicas"] += proc_n
                    agg["complete_replicas"] += comp_n
                    agg["read_success"] += rs
                    agg["read_failed"] += rf
                    agg["dirty_reads"] += dirty
                    bad_codes = sorted(k for k in r_codes if k not in allow)
                    total_codes = sum(int(v) for v in r_codes.values())
                    # The product's GetReplicaList rejects PROCESSING objects
                    # with REPLICA_IS_NOT_READY (-703), so get_replica_desc
                    # returns no descriptors for them; -703 read codes are the
                    # direct PROCESSING evidence (descriptor status counts are
                    # still accepted when a build exposes them).
                    processing_evidence = (proc_n
                                           + int(r_codes.get("-703", 0)))
                    if (objs <= 0 or processing_evidence <= 0
                            or comp_n != 0 or qerr
                            or not d.get("after_rdma_barrier")):
                        problems.append(
                            "%s PROCESSING check: objects=%d "
                            "processing_replicas=%d read_-703=%d "
                            "complete_replicas=%d query_errors=%d "
                            "after_rdma_barrier=%s"
                            % (who, objs, proc_n, int(r_codes.get("-703", 0)),
                               comp_n, qerr, d.get("after_rdma_barrier")))
                    if (rs != 0 or dirty != 0 or vfail != 0
                            or rf != objs or bad_codes
                            or total_codes != objs):
                        problems.append(
                            "%s dirty-read check: read_success=%d "
                            "read_failed=%d/%d dirty=%d verify_fail=%d "
                            "bad_codes=%s codes=%s"
                            % (who, rs, rf, objs, dirty, vfail,
                               bad_codes, r_codes))
                detail = dict(agg)
                detail["codes"] = codes_seen
                detail["problems"] = problems[:6]
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "processing_reaped":
            allow = _codes(chk.get("allow") or "-704,MISS")
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("put_crash"), dict):
                        blocks.append(sd["put_crash"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no put_crash scenario_data"}))
                    continue
                problems = []
                agg = {"clients": len(blocks), "objects": 0, "present": 0,
                       "processing_replicas": 0, "complete_replicas": 0,
                       "read_success": 0, "read_failed": 0,
                       "dirty_reads": 0}
                codes_seen = {}
                for i, b in enumerate(blocks):
                    who = b.get("role") or ("client%d" % (i + 1))
                    a = b.get("after") or {}
                    objs = int(a.get("objects") or 0)
                    present = int(a.get("present") or 0)
                    proc_n = int(a.get("processing_replicas") or 0)
                    comp_n = int(a.get("complete_replicas") or 0)
                    rs = int(a.get("read_success") or 0)
                    rf = int(a.get("read_failed") or 0)
                    dirty = int(a.get("dirty_reads") or 0)
                    vfail = int(a.get("read_verify_failures") or 0)
                    qerr = int(a.get("query_errors") or 0)
                    r_codes = a.get("read_error_codes") or {}
                    for k, v in r_codes.items():
                        codes_seen[str(k)] = codes_seen.get(
                            str(k), 0) + int(v)
                    agg["objects"] += objs
                    agg["present"] += present
                    agg["processing_replicas"] += proc_n
                    agg["complete_replicas"] += comp_n
                    agg["read_success"] += rs
                    agg["read_failed"] += rf
                    agg["dirty_reads"] += dirty
                    bad_codes = sorted(k for k in r_codes if k not in allow)
                    total_codes = sum(int(v) for v in r_codes.values())
                    if (objs <= 0 or present != 0 or proc_n != 0
                            or comp_n != 0 or qerr):
                        problems.append(
                            "%s reaped state: objects=%d present=%d "
                            "processing_replicas=%d complete_replicas=%d "
                            "query_errors=%d"
                            % (who, objs, present, proc_n, comp_n, qerr))
                    if (rs != 0 or dirty != 0 or vfail != 0
                            or rf != objs or bad_codes
                            or total_codes != objs):
                        problems.append(
                            "%s post-reap read: read_success=%d "
                            "read_failed=%d/%d dirty=%d verify_fail=%d "
                            "bad_codes=%s codes=%s"
                            % (who, rs, rf, objs, dirty, vfail,
                               bad_codes, r_codes))
                detail = dict(agg)
                detail["codes"] = codes_seen
                detail["problems"] = problems[:6]
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "replica_verify":
            per = []
            for rd in rounds:
                blocks = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("replica_verify"), dict):
                        blocks.append((cname, sd["replica_verify"]))
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no replica_verify scenario_data"}))
                    continue
                problems = []
                expected_total = None
                writers = []
                for cname, block in blocks:
                    total = int(block.get("objects_expected") or 0)
                    if expected_total is None:
                        expected_total = total
                    elif expected_total != total:
                        problems.append("%s expected objects=%s != %s"
                                        % (cname, total, expected_total))
                    if not block.get("read_ok"):
                        problems.append(
                            "%s read failed: ok=%s good=%s/%s misses=%s "
                            "verify_failures=%s"
                            % (cname, block.get("read_ok"),
                               block.get("read_successful"),
                               block.get("objects_expected"),
                               block.get("read_misses"),
                               block.get("read_verify_failures")))
                    if block.get("role") == "writer":
                        writers.append((cname, block))
                        if not block.get("write_ok"):
                            problems.append(
                                "%s write failed: good=%s/%s failed=%s"
                                % (cname, block.get("write_successful"),
                                   block.get("write_expected"),
                                   block.get("write_failed")))
                if len(writers) != 1:
                    problems.append("expected exactly one writer block, got %d"
                                    % len(writers))
                if len(blocks) < 2:
                    problems.append("expected multiple reader blocks, got %d"
                                    % len(blocks))
                detail = {
                    "clients": len(blocks),
                    "objects": expected_total or 0,
                    "readers_ok": sum(1 for _c, b in blocks
                                      if b.get("read_ok")),
                    "writer": writers[0][0] if writers else None,
                    "problems": problems[:6],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "namespace_isolation":
            per = []
            for rd in rounds:
                blocks = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("namespace"), dict):
                        blocks.append(sd["namespace"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no namespace scenario_data"}))
                    continue
                leftover = sum(int(b.get("removed_leftover") or 0)
                               for b in blocks)
                missing = sum(int(b.get("kept_missing") or 0) for b in blocks)
                mismatch = sum(int(b.get("kept_mismatches") or 0)
                               for b in blocks)
                bad_rc = [b.get("remove_rc") for b in blocks
                          if not (b.get("remove_ok") is True
                                  or (b.get("remove_ok") is None
                                      and str(b.get("remove_rc")) == "0"))]
                objects_a = sum(int(b.get("objects_a") or 0) for b in blocks)
                objects_b = sum(int(b.get("objects_b") or 0) for b in blocks)
                ok = (objects_a > 0 and objects_b > 0 and leftover == 0
                      and missing == 0 and mismatch == 0 and not bad_rc)
                per.append((rd["round"], ok, {
                    "clients": len(blocks), "objects_a": objects_a,
                    "objects_b": objects_b, "removed_leftover": leftover,
                    "kept_missing": missing, "kept_mismatches": mismatch,
                    "bad_remove_rc": bad_rc[:3]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "lease_ttl":
            per = []
            for rd in rounds:
                blocks = {}
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(sd.get("lease"), dict):
                        block = sd["lease"]
                        role = str(block.get("role") or "")
                        blocks[role] = block
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no lease scenario_data"}))
                    continue
                problems = []
                probe = blocks.get("probe_reader")
                writer = blocks.get("writer")
                batch_reader = blocks.get("reader_batch")
                if not isinstance(probe, dict):
                    problems.append("missing probe_reader role")
                    probe = {}
                if not isinstance(writer, dict):
                    problems.append("missing writer role")
                    writer = {}
                if not isinstance(batch_reader, dict):
                    problems.append("missing reader_batch role")
                    batch_reader = {}
                if not probe.get("basic_get_ok"):
                    problems.append("basic get_into did not verify payload "
                                    "(rc=%s)" % probe.get("basic_get_rc"))
                if probe.get("basic_remove_rc_inside") != -706 or int(
                        probe.get("basic_inside_exist") or 0) != 1:
                    problems.append(
                        "remove inside lease: rc=%s exist=%s (want -706, 1)"
                        % (probe.get("basic_remove_rc_inside"),
                           probe.get("basic_inside_exist")))
                if probe.get("basic_remove_rc_after") != 0 or int(
                        probe.get("basic_after_exist") or 0) != 0:
                    problems.append(
                        "remove after TTL: rc=%s exist=%s (want 0, 0)"
                        % (probe.get("basic_remove_rc_after"),
                           probe.get("basic_after_exist")))
                lease_codes = (-707, -70701)
                if probe.get("expire_get_rc") not in lease_codes:
                    problems.append(
                        "get_into during expired lease returned %s "
                        "(want -707/-70701, not -801)"
                        % probe.get("expire_get_rc"))
                if batch_reader.get("expire_batch_rc") not in lease_codes:
                    problems.append(
                        "batch_get_into during expired lease returned %s "
                        "(want -707/-70701, not -801)"
                        % batch_reader.get("expire_batch_rc"))
                if writer.get("basic_put_rc") != 0:
                    problems.append("basic put rc=%s" % writer.get("basic_put_rc"))
                if writer.get("big_put_rc") != 0:
                    problems.append("big put rc=%s" % writer.get("big_put_rc"))
                if writer.get("upsert_rc") != 0 or not writer.get("upsert_ok"):
                    problems.append("overwrite upsert rc=%s" % writer.get("upsert_rc"))
                detail = {
                    "ttl_ms": probe.get("ttl_ms") or writer.get("ttl_ms"),
                    "basic_remove_rc_inside": probe.get("basic_remove_rc_inside"),
                    "basic_remove_rc_after": probe.get("basic_remove_rc_after"),
                    "expire_get_rc": probe.get("expire_get_rc"),
                    "expire_batch_rc": batch_reader.get("expire_batch_rc"),
                    "upsert_rc": writer.get("upsert_rc"),
                    "problems": problems[:6],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "lease_partition":
            allow = _codes(chk.get("allow") or "MISS,-704")
            per = []
            for rd in rounds:
                blocks = {}
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("lease_partition"), dict):
                        blk = sd["lease_partition"]
                        role = str(blk.get("role") or "")
                        if role:
                            blocks[role] = blk
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no lease_partition scenario_data"}))
                    continue
                problems = []
                writer = blocks.get("writer")
                probe = blocks.get("probe_remover")
                holder = blocks.get("lease_holder")
                if not isinstance(writer, dict):
                    problems.append("missing writer role")
                    writer = {}
                if not isinstance(probe, dict):
                    problems.append("missing probe_remover role")
                    probe = {}
                if not isinstance(holder, dict):
                    problems.append("missing lease_holder role")
                    holder = {}
                if writer.get("put_rc") != 0:
                    problems.append("writer put rc=%s" % writer.get("put_rc"))
                if not writer.get("read_ok"):
                    problems.append("writer read verify failed (rc=%s)"
                                    % writer.get("read_rc"))
                if probe.get("remove_inside_rc") != -706:
                    problems.append(
                        "remove inside TTL rc=%s (want -706)"
                        % probe.get("remove_inside_rc"))
                if int(probe.get("inside_exist") or 0) != 1:
                    problems.append(
                        "key not present inside TTL (exist=%s, want 1)"
                        % probe.get("inside_exist"))
                if not probe.get("inside_read_ok"):
                    problems.append(
                        "key not readable inside TTL (rc=%s)"
                        % probe.get("inside_get_rc"))
                if probe.get("remove_after_rc") != 0:
                    problems.append(
                        "remove after TTL rc=%s (want 0)"
                        % probe.get("remove_after_rc"))
                if int(probe.get("after_exist") or 0) != 0:
                    problems.append(
                        "key still exists after remove (exist=%s, want 0)"
                        % probe.get("after_exist"))
                after_code = str(probe.get("after_get_code"))
                if (not probe.get("after_get_absent")
                        or after_code not in allow):
                    problems.append(
                        "probe read after remove not absent: rc=%s"
                        % probe.get("after_get_rc"))
                if not holder.get("lease_get_ok"):
                    problems.append("lease holder initial read failed (rc=%s)"
                                    % holder.get("lease_get_rc"))
                if int(holder.get("stale_reads") or 0) > 0:
                    problems.append(
                        "lease holder read resurrected/stale value after "
                        "partition (%d)" % int(holder.get("stale_reads") or 0))
                post_code = str(holder.get("post_recovery_final_code"))
                if (not holder.get("post_recovery_absent")
                        or post_code not in allow):
                    problems.append(
                        "post-recovery read not absent: final_rc=%s codes=%s"
                        % (holder.get("post_recovery_final_rc"),
                           holder.get("post_recovery_codes")))
                detail = {
                    "ttl_ms": (holder.get("ttl_ms") or probe.get("ttl_ms")
                               or writer.get("ttl_ms")),
                    "partition_sec": holder.get("partition_sec"),
                    "remove_inside_rc": probe.get("remove_inside_rc"),
                    "inside_exist": probe.get("inside_exist"),
                    "inside_read_ok": probe.get("inside_read_ok"),
                    "remove_after_rc": probe.get("remove_after_rc"),
                    "after_exist": probe.get("after_exist"),
                    "post_recovery_codes": holder.get("post_recovery_codes"),
                    "post_recovery_final_rc": holder.get("post_recovery_final_rc"),
                    "stale_reads": holder.get("stale_reads"),
                    "writer_read_ok": writer.get("read_ok"),
                    "problems": problems[:8],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "offload_conservation":
            # Ordinary objects are offloaded (LOCAL_DISK replicas + files), but
            # RemoveAll only removes master metadata: the product reclaims the
            # physical SSD buckets later at the disk watermark, not immediately.
            # Accounting conservation is therefore judged on master's
            # master_allocated_file_size_bytes dropping back to zero, plus no
            # key remaining in the store.  max_final_files is an optional cap.
            has_file_cap = "max_final_files" in chk
            max_files = int(chk.get("max_final_files") or 0) if has_file_cap else None
            per = []
            for rd in rounds:
                blocks = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("offload"), dict):
                        blocks.append(sd["offload"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no offload scenario_data"}))
                    continue
                problems = []
                for i, b in enumerate(blocks):
                    if not b.get("offload_ready") or int(
                            b.get("offloaded_keys") or 0) <= 0:
                        problems.append("client%d not offloaded" % (i + 1))
                    if int(b.get("peak_files") or 0) <= 0:
                        problems.append("client%d produced no offload files"
                                        % (i + 1))
                    ra = b.get("remove_all_rc")
                    if ra is not None and int(ra) < 0:
                        problems.append("client%d remove_all rc=%s"
                                        % (i + 1, ra))
                    if int(b.get("read_missing") or 0) or int(
                            b.get("read_mismatch") or 0):
                        problems.append("client%d read mismatch" % (i + 1))
                    if not b.get("upsert_ok"):
                        problems.append("client%d upsert failed" % (i + 1))
                    if not b.get("removed_one_ok") or int(
                            b.get("resurrected") or 0):
                        problems.append("client%d removed key resurrected" % (i + 1))
                    if int(b.get("final_present") or 0):
                        problems.append("client%d keys remain" % (i + 1))
                    if max_files is not None and int(
                            b.get("final_files") or 0) > max_files:
                        problems.append("client%d files remain" % (i + 1))
                mm = rd.get("master_metrics_final") or {}
                alloc_raw = mm.get("master_allocated_file_size_bytes")
                if alloc_raw is None:
                    problems.append("master metrics unavailable (allocated file size)")
                    alloc_file = None
                else:
                    alloc_file = float(alloc_raw)
                    if abs(alloc_file) > 0.5:
                        problems.append(
                            "master_allocated_file_size_bytes=%g after RemoveAll"
                            % alloc_file)
                detail = {
                    "clients": len(blocks),
                    "objects": sum(int(b.get("objects") or 0) for b in blocks),
                    "offloaded": sum(int(b.get("offloaded_keys") or 0)
                                     for b in blocks),
                    "peak_files": sum(int(b.get("peak_files") or 0)
                                      for b in blocks),
                    "final_present": sum(int(b.get("final_present") or 0)
                                         for b in blocks),
                    "final_files": sum(int(b.get("final_files") or 0)
                                       for b in blocks),
                    "master_allocated_file_bytes": alloc_file,
                    "problems": problems[:5],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "eviction_tiering":
            min_offloaded = int(chk.get("min_offloaded", 1))
            min_disk_only = int(chk.get("min_disk_only", 1))
            min_disk_only_ratio = float(chk.get("min_disk_only_ratio", 0.0))
            tol = float(chk.get("tolerance", 0.05))
            cparams = case.get("params") or {}
            value_size = as_int(cparams.get("value_size"), 0)
            memory_rep = max(1, as_int(cparams.get("memory_replica_num"), 1))

            def accounting_problems(who, label, state):
                out = []
                cc = state.get("complete_counts")
                dc = state.get("local_disk_counts")
                pc = state.get("processing_counts")
                mem_keys = int(state.get("memory_keys") or 0)
                disk_keys = int(state.get("local_disk_keys") or 0)
                comp_rep = int(state.get("complete_replicas") or 0)
                disk_rep = int(state.get("local_disk_replicas") or 0)
                if isinstance(cc, dict):
                    try:
                        counts = {int(k): int(v) for k, v in cc.items()}
                    except (TypeError, ValueError):
                        counts = None
                    if counts is None:
                        out.append("%s %s: invalid complete_counts=%r"
                                   % (who, label, cc))
                    else:
                        if sum(k * v for k, v in counts.items()) != comp_rep:
                            out.append(
                                "%s %s: complete_counts total=%d != "
                                "complete_replicas=%d"
                                % (who, label,
                                   sum(k * v for k, v in counts.items()),
                                   comp_rep))
                        hist_mem_keys = sum(
                            v for k, v in counts.items() if k > 0)
                        if hist_mem_keys != mem_keys:
                            out.append(
                                "%s %s: complete_counts keys>0=%d != "
                                "memory_keys=%d"
                                % (who, label, hist_mem_keys, mem_keys))
                        too_many = sorted(k for k, v in counts.items()
                                          if v > 0 and k > memory_rep)
                        if too_many:
                            out.append(
                                "%s %s: complete replica count %s exceeds "
                                "memory_replica_num=%d"
                                % (who, label, too_many, memory_rep))
                else:
                    out.append("%s %s: complete_counts missing" % (who, label))
                if isinstance(dc, dict):
                    try:
                        counts = {int(k): int(v) for k, v in dc.items()}
                    except (TypeError, ValueError):
                        counts = None
                    if counts is None:
                        out.append("%s %s: invalid local_disk_counts=%r"
                                   % (who, label, dc))
                    else:
                        if sum(k * v for k, v in counts.items()) != disk_rep:
                            out.append(
                                "%s %s: local_disk_counts total=%d != "
                                "local_disk_replicas=%d"
                                % (who, label,
                                   sum(k * v for k, v in counts.items()),
                                   disk_rep))
                        hist_disk_keys = sum(
                            v for k, v in counts.items() if k > 0)
                        if hist_disk_keys != disk_keys:
                            out.append(
                                "%s %s: local_disk_counts keys>0=%d != "
                                "local_disk_keys=%d"
                                % (who, label, hist_disk_keys, disk_keys))
                else:
                    out.append("%s %s: local_disk_counts missing"
                               % (who, label))
                if isinstance(pc, dict):
                    try:
                        ptotal = sum(int(k) * int(v) for k, v in pc.items())
                    except (TypeError, ValueError):
                        ptotal = None
                    if ptotal is None or ptotal != int(
                            state.get("processing_replicas") or 0):
                        out.append(
                            "%s %s: processing_counts total=%s != "
                            "processing_replicas=%s"
                            % (who, label, ptotal,
                               state.get("processing_replicas")))
                return out

            per = []
            for rd, samples in _metric_rounds(result):
                blocks = []
                for cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("eviction_tiering"), dict):
                        blocks.append((cname, sd["eviction_tiering"]))
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no eviction_tiering scenario_data"}))
                    continue
                problems = []
                totals = {
                    "objects": 0, "present": 0, "memory_keys": 0,
                    "local_disk_keys": 0, "local_disk_only_keys": 0,
                    "local_disk_replicas": 0, "complete_replicas": 0,
                    "processing_replicas": 0, "other_replicas": 0,
                    "query_errors": 0,
                }
                modes = []
                read_verified = disk_only_verified = 0
                expected_bytes = 0
                for idx, (cname, b) in enumerate(blocks):
                    who = cname or ("client%d" % (idx + 1))
                    mode = str(b.get("mode") or "")
                    modes.append(mode)
                    objs = int(b.get("objects") or 0)
                    if objs <= 0:
                        problems.append("%s objects=0" % who)
                    totals["objects"] += objs
                    fin = b.get("final") or {}
                    post = b.get("post_read") or {}
                    for key in totals:
                        if key != "objects":
                            totals[key] += int(fin.get(key) or 0)
                    vs = value_size or int(b.get("value_size") or 0)
                    fin_disk_replicas = int(
                        fin.get("local_disk_replicas") or 0)
                    fin_offloaded = int(
                        fin.get("local_disk_keys") or 0)
                    expected_bytes += (fin_disk_replicas
                                       or fin_offloaded) * vs

                    if mode not in ("put_end", "eviction"):
                        problems.append("%s missing/invalid mode %r" % (who, mode))
                    if not b.get("wait_ready"):
                        problems.append("%s offload/eviction wait timed out" % who)
                    if mode == "put_end" and int(
                            fin.get("local_disk_keys") or 0) != objs:
                        problems.append(
                            "%s put_end mode: only %s/%d keys have LOCAL_DISK"
                            % (who, fin.get("local_disk_keys"), objs))
                    if int(fin.get("present") or 0) != objs:
                        problems.append("%s present=%s != objects=%d"
                                        % (who, fin.get("present"), objs))
                    if int(fin.get("memory_keys") or 0) + int(
                            fin.get("local_disk_only_keys") or 0) != int(
                            fin.get("present") or 0):
                        problems.append(
                            "%s key accounting: memory=%s disk_only=%s "
                            "present=%s" % (who, fin.get("memory_keys"),
                                            fin.get("local_disk_only_keys"),
                                            fin.get("present")))
                    problems.extend(accounting_problems(who, "final", fin))
                    if (int(fin.get("processing_replicas") or 0)
                            or int(fin.get("other_replicas") or 0)
                            or int(fin.get("query_errors") or 0)):
                        problems.append(
                            "%s final replica residue: processing=%s other=%s "
                            "query_errors=%s"
                            % (who, fin.get("processing_replicas"),
                               fin.get("other_replicas"),
                               fin.get("query_errors")))
                    if (int(post.get("present") or 0) != objs
                            or int(post.get("processing_replicas") or 0)
                            or int(post.get("other_replicas") or 0)
                            or int(post.get("query_errors") or 0)):
                        problems.append(
                            "%s post-read state: present=%s processing=%s "
                            "other=%s query_errors=%s"
                            % (who, post.get("present"),
                               post.get("processing_replicas"),
                               post.get("other_replicas"),
                               post.get("query_errors")))
                    problems.extend(accounting_problems(who, "post_read", post))
                    if (int(b.get("read_objects") or 0) != objs
                            or int(b.get("read_verified") or 0) != objs
                            or int(b.get("read_missing") or 0)
                            or int(b.get("read_mismatch") or 0)
                            or int(b.get("read_short_batch") or 0)):
                        problems.append(
                            "%s read-back verify: verified=%s/%d missing=%s "
                            "mismatch=%s short_batch=%s codes=%s"
                            % (who, b.get("read_verified"), objs,
                               b.get("read_missing"), b.get("read_mismatch"),
                               b.get("read_short_batch"),
                               b.get("read_error_codes")))
                    if int(b.get("disk_only_objects") or 0) != int(
                            fin.get("local_disk_only_keys") or 0):
                        problems.append(
                            "%s disk-only audit mismatch: read_set=%s "
                            "final_disk_only=%s"
                            % (who, b.get("disk_only_objects"),
                               fin.get("local_disk_only_keys")))
                    if (int(b.get("disk_only_missing") or 0)
                            or int(b.get("disk_only_mismatch") or 0)
                            or int(b.get("disk_only_short_batch") or 0)
                            or int(b.get("disk_only_verified") or 0) != int(
                                b.get("disk_only_objects") or 0)):
                        problems.append(
                            "%s disk-only byte verify: verified=%s/%s "
                            "missing=%s mismatch=%s short_batch=%s codes=%s"
                            % (who, b.get("disk_only_verified"),
                               b.get("disk_only_objects"),
                               b.get("disk_only_missing"),
                               b.get("disk_only_mismatch"),
                               b.get("disk_only_short_batch"),
                               b.get("disk_only_error_codes")))
                    if int(b.get("peak_files") or 0) <= 0 or int(
                            b.get("final_files") or 0) <= 0:
                        problems.append(
                            "%s offload files: peak=%s final=%s"
                            % (who, b.get("peak_files"), b.get("final_files")))
                    read_verified += int(b.get("read_verified") or 0)
                    disk_only_verified += int(b.get("disk_only_verified") or 0)

                if totals["local_disk_keys"] < min_offloaded:
                    problems.append(
                        "local_disk_keys=%d < min_offloaded=%d"
                        % (totals["local_disk_keys"], min_offloaded))
                required_disk_only = min_disk_only
                if min_disk_only_ratio > 0:
                    required_disk_only = max(
                        required_disk_only,
                        int(math.ceil(totals["objects"]
                                      * min_disk_only_ratio)))
                if totals["local_disk_only_keys"] < required_disk_only:
                    problems.append(
                        "local_disk_only_keys=%d < required=%d "
                        "(min_disk_only=%d, min_disk_only_ratio=%g; "
                        "memory eviction not proven enough)"
                        % (totals["local_disk_only_keys"], required_disk_only,
                           min_disk_only, min_disk_only_ratio))
                if "eviction" in set(modes) and totals["objects"] > 0                         and totals["memory_keys"] >= totals["objects"]:
                    problems.append(
                        "eviction mode left all keys in memory "
                        "(memory_keys=%d, objects=%d)"
                        % (totals["memory_keys"], totals["objects"]))
                if totals["processing_replicas"] or totals["other_replicas"] \
                        or totals["query_errors"]:
                    problems.append(
                        "aggregate replica residue: processing=%d other=%d "
                        "query_errors=%d"
                        % (totals["processing_replicas"],
                           totals["other_replicas"], totals["query_errors"]))

                enq = comp = failed = rej = canc = None
                alloc_peak = cap_peak = keys_peak = None
                if not samples:
                    problems.append("no metrics samples; add [metrics] to the case")
                else:
                    def _mx(name):
                        vals = []
                        for s in samples:
                            m = s.get("metrics") or {}
                            if name in m and m[name] is not None:
                                try:
                                    vals.append(float(m[name]))
                                except (TypeError, ValueError):
                                    pass
                        return max(vals) if vals else None

                    enq = _mx("master_offload_enqueued_total")
                    comp = _mx("master_offload_completed_total")
                    failed = _mx("master_offload_failed_total")
                    rej = _mx("master_offload_enqueue_rejected_total")
                    canc = _mx("master_offload_cancelled_total")
                    if enq is None or comp is None:
                        problems.append(
                            "offload metrics unavailable (enqueued=%s "
                            "completed=%s)" % (enq, comp))
                    else:
                        if enq < totals["local_disk_keys"]:
                            problems.append(
                                "master_offload_enqueued_total=%g < "
                                "local_disk_keys=%d"
                                % (enq, totals["local_disk_keys"]))
                        if comp < totals["local_disk_keys"]:
                            problems.append(
                                "master_offload_completed_total=%g < "
                                "local_disk_keys=%d"
                                % (comp, totals["local_disk_keys"]))
                    for label, val in (("failed", failed), ("rejected", rej),
                                       ("cancelled", canc)):
                        if val is not None and val != 0:
                            problems.append("master_offload_%s_total=%g"
                                            % (label, val))
                    alloc_peak = _mx("master_allocated_file_size_bytes")
                    cap_peak = _mx("master_total_file_capacity_bytes")
                    if alloc_peak is None:
                        problems.append(
                            "master_allocated_file_size_bytes unavailable")
                    else:
                        tol_bytes = max(1.0, expected_bytes * tol)
                        if abs(alloc_peak - expected_bytes) > tol_bytes:
                            problems.append(
                                "master_allocated_file_size_bytes peak=%.0f "
                                "!= expected offloaded bytes=%.0f (tol=%.0f)"
                                % (alloc_peak, expected_bytes, tol_bytes))
                    if cap_peak is None or cap_peak <= 0:
                        problems.append(
                            "master_total_file_capacity_bytes unavailable/"
                            "non-positive (peak=%s)" % cap_peak)
                    elif alloc_peak is not None and alloc_peak > cap_peak:
                        problems.append(
                            "allocated file bytes (%.0f) exceed file capacity "
                            "(%.0f)" % (alloc_peak, cap_peak))
                    keys_peak = _mx("master_key_count")
                    if keys_peak is None:
                        problems.append("master_key_count unavailable")
                    elif int(round(keys_peak)) != totals["objects"]:
                        problems.append(
                            "master_key_count peak=%d != objects=%d"
                            % (int(round(keys_peak)), totals["objects"]))
                detail = {
                    "modes": sorted(set(modes)),
                    "clients": len(blocks),
                    "objects": totals["objects"],
                    "present": totals["present"],
                    "memory_keys": totals["memory_keys"],
                    "local_disk_keys": totals["local_disk_keys"],
                    "local_disk_only_keys": totals["local_disk_only_keys"],
                    "local_disk_replicas": totals["local_disk_replicas"],
                    "complete_replicas": totals["complete_replicas"],
                    "processing_replicas": totals["processing_replicas"],
                    "other_replicas": totals["other_replicas"],
                    "query_errors": totals["query_errors"],
                    "read_verified": read_verified,
                    "disk_only_verified": disk_only_verified,
                    "expected_file_bytes": expected_bytes,
                    "allocated_file_bytes_peak": alloc_peak,
                    "file_capacity_bytes_peak": cap_peak,
                    "offload_enqueued": enq,
                    "offload_completed": comp,
                    "offload_failed": failed,
                    "offload_rejected": rej,
                    "offload_cancelled": canc,
                    "master_key_count_peak": keys_peak,
                    "problems": problems[:10],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            if len(rounds) > 1:
                seen_modes = set()
                for _rn, _ok, det in per:
                    if isinstance(det, dict):
                        seen_modes.update(str(x) for x in (det.get("modes") or []))
                missing_modes = sorted({"put_end", "eviction"} - seen_modes)
                if missing_modes:
                    per.append(("mode-coverage", False, {
                        "detail": "missing offload modes: %s"
                                  % ", ".join(missing_modes)}))
                    ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "offload_scale_in":
            target = (chk.get("target") or "").strip()
            within = parse_secs(chk.get("within"), 20)
            tol = float(chk.get("tolerance", 0.15))
            allow = _codes(chk.get("allow") or "MISS,-704")
            min_offloaded = int(chk.get("min_offloaded", 1))
            max_probe_ms = float(chk.get("max_probe_ms", 10000))
            value_size = as_int((case.get("params") or {}).get("value_size"), 4096)
            per = []
            for rd, samples in _metric_rounds(result):
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("offload_scale_in"), dict):
                        blocks.append(sd["offload_scale_in"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no offload_scale_in scenario_data"}))
                    continue
                problems = []
                closing_blocks = [b for b in blocks
                                  if b.get("role") == "closing"]
                if len(closing_blocks) != 1:
                    problems.append("expected exactly one closing block, got %d"
                                    % len(closing_blocks))
                closing = closing_blocks[0] if closing_blocks else {}
                if closing:
                    if not closing.get("offload_ready") or int(
                            closing.get("offloaded_keys") or 0) < min_offloaded:
                        problems.append(
                            "closing not offloaded: ready=%s offloaded=%s"
                            % (closing.get("offload_ready"),
                               closing.get("offloaded_keys")))
                    if int(closing.get("local_disk_keys") or 0) < min_offloaded:
                        problems.append(
                            "closing local_disk_keys=%s < %d"
                            % (closing.get("local_disk_keys"), min_offloaded))
                    if int(closing.get("peak_files") or 0) <= 0:
                        problems.append("closing produced no offload files")
                    if not closing.get("pre_read_ok"):
                        problems.append(
                            "closing pre-close read failed: missing=%s mismatch=%s"
                            % (closing.get("pre_read_missing"),
                               closing.get("pre_read_mismatch")))
                    if not closing.get("closed"):
                        problems.append("closing store was not gracefully closed")
                non_closing = [b for b in blocks
                               if b.get("role") != "closing"]
                if not non_closing:
                    problems.append("no surviving client blocks")
                for b in non_closing:
                    who = b.get("role") or "survivor"
                    if not b.get("own_read_ok") or int(
                            b.get("own_read_missing") or 0) or int(
                            b.get("own_read_mismatch") or 0):
                        problems.append(
                            "%s own keys unreadable/mismatch: ok=%s missing=%s "
                            "mismatch=%s verified=%s"
                            % (who, b.get("own_read_ok"),
                               b.get("own_read_missing"),
                               b.get("own_read_mismatch"),
                               b.get("own_read_verified")))
                    if int(b.get("own_processing_replicas") or 0) or int(
                            b.get("own_other_replicas") or 0) or int(
                            b.get("own_query_errors") or 0):
                        problems.append(
                            "%s own metadata residue: processing=%s other=%s "
                            "query_errors=%s"
                            % (who, b.get("own_processing_replicas"),
                               b.get("own_other_replicas"),
                               b.get("own_query_errors")))
                auditor_blocks = [b for b in non_closing
                                  if b.get("role") == "auditor"]
                auditor = auditor_blocks[0] if auditor_blocks else {}
                victim_probe = auditor.get("victim_probe") or {}
                victim_probe_ms = victim_probe.get("max_probe_ms")
                if not auditor:
                    problems.append("no auditor block for closed client range")
                else:
                    v_objects = int(auditor.get("victim_objects") or 0)
                    if v_objects <= 0:
                        problems.append("auditor victim range is empty")
                    if int(auditor.get("victim_present") or 0):
                        problems.append(
                            "victim metadata still present: %s"
                            % auditor.get("victim_present"))
                    if int(auditor.get("victim_local_disk_replicas") or 0):
                        problems.append(
                            "stale LOCAL_DISK replicas=%s remain for closed client"
                            % auditor.get("victim_local_disk_replicas"))
                    if int(auditor.get("victim_processing_replicas") or 0) or \
                            int(auditor.get("victim_other_replicas") or 0) or \
                            int(auditor.get("victim_query_errors") or 0):
                        problems.append(
                            "victim metadata residue: processing=%s other=%s "
                            "query_errors=%s"
                            % (auditor.get("victim_processing_replicas"),
                               auditor.get("victim_other_replicas"),
                               auditor.get("victim_query_errors")))
                    if not victim_probe:
                        problems.append("auditor victim probe missing")
                    else:
                        if int(victim_probe.get("objects") or 0) != v_objects:
                            problems.append(
                                "victim probe objects=%s != victim range=%d"
                                % (victim_probe.get("objects"), v_objects))
                        if int(victim_probe.get("absent_ok") or 0) != v_objects:
                            problems.append(
                                "victim keys not all absent: absent=%s/%s"
                                % (victim_probe.get("absent_ok"), v_objects))
                        if int(victim_probe.get("dirty_reads") or 0):
                            problems.append(
                                "victim read returned stale data: dirty=%s"
                                % victim_probe.get("dirty_reads"))
                        if int(victim_probe.get("error_count") or 0):
                            problems.append(
                                "victim probe unexpected errors=%s codes=%s"
                                % (victim_probe.get("error_count"),
                                   victim_probe.get("codes")))
                        probe_codes = victim_probe.get("codes") or {}
                        bad_probe = sorted(k for k in probe_codes
                                           if str(k) not in allow)
                        if bad_probe:
                            problems.append(
                                "victim probe codes not allowed: %s"
                                % bad_probe)
                        if victim_probe_ms is None or float(
                                victim_probe_ms) > max_probe_ms:
                            problems.append(
                                "victim probe max latency %s ms > %s ms"
                                % (victim_probe_ms, max_probe_ms))
                # Master SSD file-segment accounting: unsubscribe should drop
                # this client's local-disk capacity and file bytes.
                file_cap = [(s.get("t"), (s.get("metrics") or {}).get(
                    "master_total_file_capacity_bytes"))
                    for s in samples]
                file_cap = [(a, b) for a, b in file_cap
                            if a is not None and b is not None]
                file_alloc = [(s.get("t"), (s.get("metrics") or {}).get(
                    "master_allocated_file_size_bytes"))
                    for s in samples]
                file_alloc = [(a, b) for a, b in file_alloc
                              if a is not None and b is not None]
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok") and f.get("ts")
                          and f.get("action") == "grace_close"
                          and (not target or f.get("target") == target)]
                n_clients = sum(
                    1 for v in (result.get("procs") or {}).values()
                    if str(v.get("role") or "").startswith("client"))
                file_before = file_after = None
                alloc_before = alloc_after = None
                expected_file_after = None
                ev_ts = None
                if not events or not file_cap or not file_alloc:
                    problems.append(
                        "file accounting metrics/event unavailable "
                        "(events=%d file_cap=%d file_alloc=%d)"
                        % (len(events), len(file_cap), len(file_alloc)))
                else:
                    ev_ts = events[-1]["ts"] + float(
                        result.get("clock_offset") or 0)
                    pre_cap = [v for at, v in file_cap if at <= ev_ts]
                    after_cap = [(at, v) for at, v in file_cap if at > ev_ts]
                    pre_alloc = [v for at, v in file_alloc if at <= ev_ts]
                    after_alloc = [(at, v) for at, v in file_alloc
                                   if at > ev_ts]
                    if not pre_cap or pre_cap[-1] <= 0:
                        problems.append(
                            "no master_total_file_capacity_bytes before close")
                    elif not after_cap:
                        problems.append(
                            "no master_total_file_capacity_bytes after close")
                    else:
                        file_before = float(pre_cap[-1])
                        if n_clients >= 2:
                            expected_file_after = (
                                file_before * (n_clients - 1) / float(n_clients))
                        else:
                            expected_file_after = 0.0
                        limit = max(1.0, file_before * tol)
                        hit = [item for item in after_cap
                               if item[0] <= ev_ts + within
                               and abs(item[1] - expected_file_after)
                               <= limit]
                        file_after = float(after_cap[-1][1])
                        if not hit:
                            problems.append(
                                "file capacity did not drop to %.3f toward "
                                "%.3f within %ss (last=%.3f)"
                                % (file_before, expected_file_after, within,
                                   file_after))
                        if abs(file_after - expected_file_after) > limit:
                            problems.append(
                                "last file capacity %.3f != expected %.3f"
                                % (file_after, expected_file_after))
                    if not pre_alloc or pre_alloc[-1] <= 0:
                        problems.append(
                            "no master_allocated_file_size_bytes before close")
                    elif not after_alloc:
                        problems.append(
                            "no master_allocated_file_size_bytes after close")
                    else:
                        alloc_before = float(pre_alloc[-1])
                        offloaded_n = int(closing.get("offloaded_keys") or 0)
                        victim_bytes = float(offloaded_n * value_size)
                        if victim_bytes <= 0:
                            victim_bytes = float(
                                int(closing.get("local_disk_keys") or 0)
                                * value_size)
                        after_alloc_vals = [(at, v) for at, v in after_alloc]
                        alloc_after = float(after_alloc_vals[-1][1])
                        hit_alloc = [
                            item for item in after_alloc_vals
                            if item[0] <= ev_ts + within
                            and item[1] <= alloc_before - 0.5 * victim_bytes]
                        if not hit_alloc:
                            problems.append(
                                "allocated file bytes did not drop by half of "
                                "victim %.0f bytes within %ss (before=%.0f "
                                "last=%.0f)"
                                % (victim_bytes, within, alloc_before,
                                   alloc_after))
                        if alloc_after > alloc_before - 0.25 * victim_bytes:
                            problems.append(
                                "last allocated file bytes %.0f not reduced "
                                "vs before %.0f (victim_bytes=%.0f)"
                                % (alloc_after, alloc_before, victim_bytes))
                # Metadata conservation: after the closed client's cleanup,
                # master_key_count must match the survivors' audited present
                # while they are still alive.  Do not use only the last sample:
                # survivors exit after their audit, and their own unmount can
                # drop the key count to 0 before the sampler stops (a race,
                # not a closed-client metadata leak).
                key_samples = []
                for s in samples:
                    m = s.get("metrics") or {}
                    if "master_key_count" in m and m["master_key_count"] is not None:
                        key_samples.append((s.get("t"),
                                            int(m["master_key_count"])))
                after_keys = [(at, v) for at, v in key_samples
                              if ev_ts is not None and at is not None
                              and at > ev_ts]
                key_pool = after_keys if after_keys else key_samples
                last_key_count = key_pool[-1][1] if key_pool else None
                own_present = sum(int(b.get("own_present") or 0)
                                  for b in non_closing)
                if own_present > 0 and last_key_count is None:
                    problems.append(
                        "master_key_count unavailable for survivor check")
                elif (own_present > 0
                      and not any(v == own_present for _at, v in key_pool)):
                    problems.append(
                        "no post-close master_key_count sample equals survivor "
                        "audited present=%d (last=%s; closed-client metadata "
                        "leak?)" % (own_present, last_key_count))
                local_disk_only = int(
                    closing.get("local_disk_only_keys") or 0)
                boundary = (
                    "local_disk_only_keys_probed"
                    if local_disk_only > 0 else
                    "no LOCAL_DISK-only key exposed; verified no stale "
                    "LOCAL_DISK metadata remains and all closed-client keys "
                    "are absent")
                detail = {
                    "target": target or (events[0].get("target")
                                         if events else None),
                    "offloaded_keys": int(closing.get("offloaded_keys") or 0),
                    "local_disk_keys": int(closing.get("local_disk_keys") or 0),
                    "local_disk_only_keys": local_disk_only,
                    "peak_files": int(closing.get("peak_files") or 0),
                    "victim_objects": int(auditor.get("victim_objects") or 0),
                    "victim_present": int(auditor.get("victim_present") or 0),
                    "victim_local_disk_replicas": int(
                        auditor.get("victim_local_disk_replicas") or 0),
                    "victim_probe_absent": int(
                        victim_probe.get("absent_ok") or 0),
                    "victim_probe_codes": victim_probe.get("codes") or {},
                    "max_probe_ms": victim_probe_ms,
                    "survivors": len(non_closing),
                    "file_capacity_before": file_before,
                    "file_capacity_after": file_after,
                    "file_capacity_expected_after": (
                        round(expected_file_after, 2)
                        if expected_file_after is not None else None),
                    "allocated_file_before": alloc_before,
                    "allocated_file_after": alloc_after,
                    "survivor_present": own_present,
                    "master_key_count_final": last_key_count,
                    "boundary": boundary,
                    "problems": problems[:8],
                }
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "session_liveness":
            max_remounts = int(chk.get("max_remounts", 0))
            max_suspected = int(chk.get("max_suspected", 0))
            max_offline = int(chk.get("max_offline", 0))
            expected_sessions = sum(
                1 for v in (result.get("procs") or {}).values()
                if v.get("initial", True)
                and str(v.get("role") or "").startswith(("client", "holder")))
            min_active = int(chk.get("min_active", 0) or 0)
            if min_active <= 0:
                min_active = expected_sessions
            required_metrics = (
                "master_client_liveness_active_clients",
                "master_client_liveness_suspected_clients",
                "master_client_liveness_offline_clients",
                "master_client_liveness_suspected_transitions_total",
                "master_client_liveness_recoveries_total",
                "master_client_liveness_offline_transitions_total",
                "master_remount_segment_requests_total",
                "master_remount_segment_failures_total",
            )
            clock_offset = float(result.get("clock_offset") or 0.0)
            per = []
            for rd, samples in _metric_rounds(result):
                if not samples:
                    per.append((rd["round"], False, {
                        "detail": "no metrics samples; add [metrics] to the case"}))
                    continue
                # Only samples inside the client serving window count.  After a
                # bench client exits it stops pinging while its liveness record
                # can remain until the master's TTL sweep, so post-workload
                # samples would otherwise flag a graceful shutdown as a false
                # liveness transition.
                start_ts = rd.get("serving_start_ts") or rd.get("clients_started_ts")
                end_ts = rd.get("serving_end_ts") or rd.get("clients_done_ts")
                window = []
                for s in samples:
                    m = s.get("metrics") or {}
                    if not m:
                        continue
                    if start_ts is not None and end_ts is not None:
                        try:
                            driver_t = float(s.get("t")) - clock_offset
                        except (TypeError, ValueError):
                            driver_t = None
                        if driver_t is not None:
                            if driver_t < float(start_ts) - 1.0:
                                continue
                            if driver_t > float(end_ts) + 0.5:
                                continue
                    window.append(m)
                if not window:
                    per.append((rd["round"], False, {
                        "detail": "no metrics samples inside the active "
                                  "client window"}))
                    continue

                def _series(name):
                    vals = []
                    for m in window:
                        if name in m:
                            try:
                                vals.append(float(m[name]))
                            except (TypeError, ValueError):
                                pass
                    return vals

                peaks = {}
                problems = []
                for name in required_metrics:
                    vals = _series(name)
                    if not vals:
                        problems.append(
                            "metric %s unavailable in active window" % name)
                        peaks[name] = None
                    else:
                        peaks[name] = max(vals)
                active_peak = peaks["master_client_liveness_active_clients"]
                suspected_peak = peaks["master_client_liveness_suspected_clients"]
                offline_peak = peaks["master_client_liveness_offline_clients"]
                suspected_trans = peaks[
                    "master_client_liveness_suspected_transitions_total"]
                offline_trans = peaks[
                    "master_client_liveness_offline_transitions_total"]
                recoveries = peaks[
                    "master_client_liveness_recoveries_total"]
                remount_requests = peaks[
                    "master_remount_segment_requests_total"]
                remount_failures = peaks[
                    "master_remount_segment_failures_total"]
                # Initial mounting can register as a remount request before the
                # workload starts.  Baseline on the first in-window sample where
                # every expected session is active, then require no increment.
                baseline_remount = None
                baseline_failures = None
                for m in window:
                    try:
                        active_now = float(m.get(
                            "master_client_liveness_active_clients", -1))
                    except (TypeError, ValueError):
                        continue
                    if active_now >= min_active:
                        if "master_remount_segment_requests_total" in m:
                            try:
                                baseline_remount = float(m[
                                    "master_remount_segment_requests_total"])
                            except (TypeError, ValueError):
                                pass
                        if "master_remount_segment_failures_total" in m:
                            try:
                                baseline_failures = float(m[
                                    "master_remount_segment_failures_total"])
                            except (TypeError, ValueError):
                                pass
                        break
                remount_vals = _series("master_remount_segment_requests_total")
                failure_vals = _series("master_remount_segment_failures_total")
                if baseline_remount is None and remount_vals:
                    baseline_remount = min(remount_vals)
                if baseline_failures is None and failure_vals:
                    baseline_failures = min(failure_vals)
                remount_delta = (remount_requests - baseline_remount
                                 if remount_requests is not None
                                 and baseline_remount is not None else None)
                failure_delta = (remount_failures - baseline_failures
                                 if remount_failures is not None
                                 and baseline_failures is not None else None)
                if suspected_peak is not None and suspected_peak > max_suspected:
                    problems.append("suspected_clients peak=%g > %d"
                                    % (suspected_peak, max_suspected))
                if suspected_trans is not None and suspected_trans > max_suspected:
                    problems.append("suspected transitions=%g > %d"
                                    % (suspected_trans, max_suspected))
                if offline_peak is not None and offline_peak > max_offline:
                    problems.append("offline_clients peak=%g > %d"
                                    % (offline_peak, max_offline))
                if offline_trans is not None and offline_trans > max_offline:
                    problems.append("offline transitions=%g > %d"
                                    % (offline_trans, max_offline))
                if recoveries is not None and recoveries > max_suspected:
                    problems.append("liveness recoveries=%g > %d"
                                    % (recoveries, max_suspected))
                if remount_delta is not None and remount_delta > max_remounts:
                    problems.append(
                        "remount requests delta=%g > %d (peak=%g baseline=%g)"
                        % (remount_delta, max_remounts, remount_requests,
                           baseline_remount))
                if failure_delta is not None and failure_delta > max_remounts:
                    problems.append(
                        "remount failures delta=%g > %d (peak=%g baseline=%g)"
                        % (failure_delta, max_remounts, remount_failures,
                           baseline_failures))
                if (baseline_failures is not None and baseline_failures > 0
                        and failure_delta is None):
                    problems.append("remount failures baseline=%g > 0"
                                    % baseline_failures)
                if active_peak is not None and active_peak < min_active:
                    problems.append("active liveness records peak=%g < %d"
                                    % (active_peak, min_active))
                log_summary = rd.get("master_log_liveness") or {}
                log_suspected = log_offline = log_recovered = None
                if log_summary.get("available"):
                    log_suspected = int(log_summary.get("suspected") or 0)
                    log_offline = int(log_summary.get("offline") or 0)
                    log_recovered = int(log_summary.get("recovered") or 0)
                    if log_suspected > max_suspected:
                        problems.append("master.log suspected=%d > %d"
                                        % (log_suspected, max_suspected))
                    if log_offline > max_offline:
                        problems.append("master.log offline=%d > %d"
                                        % (log_offline, max_offline))
                    if log_recovered > max_suspected:
                        problems.append("master.log recovered=%d > %d"
                                        % (log_recovered, max_suspected))
                ping_vals = _series("master_ping_requests_total")
                detail = {
                    "samples": len(samples),
                    "window_samples": len(window),
                    "active_clients_peak": active_peak,
                    "active_clients_expected_min": min_active,
                    "suspected_clients_peak": suspected_peak,
                    "offline_clients_peak": offline_peak,
                    "suspected_transitions": suspected_trans,
                    "offline_transitions": offline_trans,
                    "recoveries": recoveries,
                    "remount_requests_peak": remount_requests,
                    "remount_requests_baseline": baseline_remount,
                    "remount_requests_delta": remount_delta,
                    "remount_failures_peak": remount_failures,
                    "remount_failures_baseline": baseline_failures,
                    "remount_failures_delta": failure_delta,
                    "ping_requests": max(ping_vals) if ping_vals else None,
                    "master_log": log_summary,
                    "log_suspected": log_suspected,
                    "log_offline": log_offline,
                    "log_recovered": log_recovered,
                    "problems": problems[:8],
                }
                per.append((rd["round"], not problems, detail))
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
                    else:
                        detail["peak_keys"] = 0
                        detail["max_kb_per_key"] = float(chk["max_kb_per_key"])
                        detail["kb_per_key_error"] = (
                            "no master_key_count samples; cannot evaluate max_kb_per_key")
                        ok = False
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

        elif t == "max_latency":
            worst = max(r.get("max_latency_ms", 0.0) for r in rounds)
            limit = float(chk.get("limit_ms", 5000))
            checks.append({"type": t, "ok": worst <= limit, "worst_ms": worst, "limit_ms": limit})

        elif t == "capacity_stable":
            expect_gib = float(chk.get("expect_gib") or 0)
            tol = float(chk.get("tolerance", 0.02))
            per = []
            for rd, samples in _metric_rounds(result):
                if expect_gib <= 0:
                    per.append((rd["round"], False,
                                "expect_gib must be > 0"))
                    continue
                expect = expect_gib * float(1024 ** 3)
                win = []
                for s in samples:
                    v = (s.get("metrics") or {}).get(
                        "master_total_capacity_bytes")
                    if v is None or not _in_window(rd, s, skip_start=30.0,
                                                   end_pad=5.0):
                        continue
                    win.append((s.get("t"), float(v)))
                if len(win) < 5:
                    per.append((rd["round"], False, {
                        "detail": "too few capacity samples in active window",
                        "samples": len(win)}))
                    continue
                bad = [{"t": at,
                        "gib": round(v / 2.0 ** 30, 2)}
                       for at, v in win
                       if abs(v - expect) / expect > tol]
                vals = [v for _t, v in win]
                per.append((rd["round"], not bad, {
                    "expect_gib": expect_gib,
                    "min_gib": round(min(vals) / 2.0 ** 30, 2),
                    "max_gib": round(max(vals) / 2.0 ** 30, 2),
                    "tolerance": tol, "samples": len(win),
                    "out_of_band": len(bad), "examples": bad[:3]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "client_node_fairness":
            min_ratio = float(chk.get("min_node_ratio", 0.5))
            per = []
            for rd in rounds:
                node_kvs = {}
                expected_nodes = set()
                for pname, info in procs_info.items():
                    if (str(info.get("role") or "").startswith("client")
                            and info.get("initial", True)):
                        node = info.get("node")
                        if node:
                            expected_nodes.add(node)
                for pname, st in (rd.get("client_stats") or {}).items():
                    info = procs_info.get(pname) or {}
                    if not str(info.get("role") or "").startswith("client"):
                        continue
                    node = info.get("node") or "?"
                    node_kvs[node] = node_kvs.get(node, 0) + int(
                        st.get("kvs") or 0)
                for node in expected_nodes:
                    node_kvs.setdefault(node, 0)
                vals = sorted(node_kvs.values())
                if len(vals) < 2:
                    per.append((rd["round"], False, {
                        "detail": "fewer than two client nodes",
                        "node_kvs": node_kvs}))
                    continue
                mid = len(vals) // 2
                median = (vals[mid] if len(vals) % 2
                          else (vals[mid - 1] + vals[mid]) / 2.0)
                if median <= 0:
                    per.append((rd["round"], False, {
                        "detail": "zero median client node kvs",
                        "node_kvs": node_kvs}))
                    continue
                ratios = dict((n, round(v / median, 3))
                              for n, v in sorted(node_kvs.items()))
                bad = [n for n, v in sorted(node_kvs.items())
                       if v <= 0 or v < median * min_ratio]
                per.append((rd["round"], not bad, {
                    "min_node_ratio": min_ratio,
                    "median_kvs": int(median),
                    "nodes": len(node_kvs),
                    "ratios": ratios,
                    "starved_names": bad[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "lease_contention":
            min_rej = int(chk.get("min_private_reject", 1))
            min_win = int(chk.get("min_private_win", 1))
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("lease_contention"), dict):
                        blocks.append(sd["lease_contention"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no lease_contention scenario_data"}))
                    continue
                numbers = {}
                forbidden = {}
                for b in blocks:
                    for k, v in b.items():
                        if k == "forbidden":
                            if isinstance(v, dict):
                                for fk, fv in v.items():
                                    forbidden[str(fk)] = (
                                        forbidden.get(str(fk), 0) + int(fv))
                        elif isinstance(v, (int, float)):
                            numbers[k] = numbers.get(k, 0) + int(v)
                rej = numbers.get("private_reject_706", 0)
                win = numbers.get("private_win_after_ttl", 0)
                early = numbers.get("private_early_remove", 0)
                pvf = numbers.get("private_verify_failures", 0)
                svf = numbers.get("shared_verify_failures", 0)
                shared_seen = (numbers.get("shared_miss", 0)
                               + numbers.get("shared_706", 0)
                               + numbers.get("shared_win", 0))
                problems = []
                if rej < min_rej:
                    problems.append("private_reject_706=%d < %d"
                                    % (rej, min_rej))
                if win < min_win:
                    problems.append("private_win_after_ttl=%d < %d"
                                    % (win, min_win))
                if early > 0:
                    problems.append("private_early_remove=%d" % early)
                if pvf > 0:
                    problems.append("private_verify_failures=%d" % pvf)
                if svf > 0:
                    problems.append("shared_verify_failures=%d" % svf)
                if forbidden:
                    problems.append("forbidden_codes=%s" % forbidden)
                if shared_seen <= 0:
                    problems.append("shared hotspot path not exercised")
                detail = dict(numbers)
                detail.update(clients=len(blocks), forbidden=forbidden,
                              shared_operations=shared_seen,
                              min_private_reject=min_rej,
                              min_private_win=min_win,
                              problems=problems[:6])
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "remote_disk_read":
            min_verified = int(chk.get("min_verified", 1))
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("tiered_cross_node"), dict):
                        blocks.append(sd["tiered_cross_node"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no tiered_cross_node scenario_data"}))
                    continue
                agg = {"candidate": 0, "verified": 0, "missing": 0,
                       "mismatch": 0, "disk_only": 0, "memory": 0}
                ready_n = 0
                for b in blocks:
                    if b.get("wait_ready"):
                        ready_n += 1
                    agg["candidate"] += int(b.get("remote_candidate") or 0)
                    agg["verified"] += int(b.get("remote_verified") or 0)
                    agg["missing"] += int(b.get("remote_missing") or 0)
                    agg["mismatch"] += int(b.get("remote_mismatch") or 0)
                    agg["disk_only"] += int(b.get("sample_local_disk_only") or 0)
                    agg["memory"] += int(b.get("sample_memory_keys") or 0)
                problems = []
                if ready_n != len(blocks):
                    problems.append("offload wait not ready on %d/%d clients"
                                    % (len(blocks) - ready_n, len(blocks)))
                if agg["disk_only"] <= 0:
                    problems.append("no LOCAL_DISK-only sample observed")
                if agg["candidate"] <= 0:
                    problems.append("no remote LOCAL_DISK-only candidate")
                if agg["verified"] < min_verified:
                    problems.append("remote_verified=%d < %d"
                                    % (agg["verified"], min_verified))
                if agg["missing"] > 0:
                    problems.append("remote_missing=%d" % agg["missing"])
                if agg["mismatch"] > 0:
                    problems.append("remote_mismatch=%d" % agg["mismatch"])
                detail = dict(agg)
                detail.update(clients=len(blocks), wait_ready=ready_n,
                              min_verified=min_verified,
                              problems=problems[:6])
                per.append((rd["round"], not problems, detail))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "offload_accounting":
            min_completed = int(chk.get("min_completed", 1))
            per = []
            for rd, samples in _metric_rounds(result):
                mm = dict(rd.get("master_metrics_final") or {})
                if "master_offload_completed_total" not in mm:
                    for s in reversed(samples):
                        m = s.get("metrics") or {}
                        if "master_offload_completed_total" in m:
                            mm = m
                            break
                if "master_offload_completed_total" not in mm:
                    per.append((rd["round"], False, {
                        "detail": "offload metrics unavailable"}))
                    continue
                def num(name):
                    try:
                        return float(mm.get(name) or 0)
                    except (TypeError, ValueError):
                        return 0.0
                enq = num("master_offload_enqueued_total")
                comp = num("master_offload_completed_total")
                failed = num("master_offload_failed_total")
                cancelled = num("master_offload_cancelled_total")
                rejected = num("master_offload_enqueue_rejected_total")
                alloc = mm.get("master_allocated_file_size_bytes")
                cap = mm.get("master_total_file_capacity_bytes")
                problems = []
                if comp < min_completed:
                    problems.append("completed=%d < %d"
                                    % (int(comp), min_completed))
                if enq < comp:
                    problems.append("enqueued=%d < completed=%d"
                                    % (int(enq), int(comp)))
                if failed > 0:
                    problems.append("offload failed=%d" % int(failed))
                if cancelled > 0:
                    problems.append("offload cancelled=%d" % int(cancelled))
                if rejected > 0:
                    problems.append("enqueue rejected=%d" % int(rejected))
                if alloc is None or float(alloc) <= 0:
                    problems.append("allocated_file_size_bytes=%s" % alloc)
                if cap is None or float(cap) <= 0:
                    problems.append("total_file_capacity_bytes=%s" % cap)
                if (alloc is not None and cap is not None
                        and float(cap) > 0
                        and float(alloc) > float(cap) * 1.01):
                    problems.append("allocated_file_size_bytes %s > capacity %s"
                                    % (alloc, cap))
                per.append((rd["round"], not problems, {
                    "enqueued": int(enq), "completed": int(comp),
                    "failed": int(failed), "cancelled": int(cancelled),
                    "rejected": int(rejected),
                    "allocated_file_size_bytes": alloc,
                    "total_file_capacity_bytes": cap,
                    "min_completed": min_completed,
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "scale_wave_capacity":
            within = parse_secs(chk.get("within"), 30)
            tol = float(chk.get("tolerance", 0.02))
            per = []
            for rd, samples in _metric_rounds(result):
                cap = []
                for s in samples:
                    v = (s.get("metrics") or {}).get(
                        "master_total_capacity_bytes")
                    if v is not None:
                        cap.append((float(s.get("t")), float(v)))
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok") and f.get("ts")
                          and f.get("action") in ("scale_start", "scale_stop")]
                if not cap or not events:
                    per.append((rd["round"], False, {
                        "detail": "capacity samples or scale events missing",
                        "samples": len(cap), "events": len(events)}))
                    continue
                groups = {}
                for f in events:
                    key = round(float(f.get("at") or 0.0), 3)
                    groups.setdefault(key, []).append(f)
                problems = []
                waves = []
                for key in sorted(groups):
                    grp = groups[key]
                    g_ts = min(float(f["ts"]) for f in grp) + clock_offset
                    delta = 0.0
                    for f in grp:
                        seg = float(
                            (procs_info.get(f.get("target")) or {}).get(
                                "segment_bytes") or 0)
                        if f["action"] == "scale_start":
                            delta += seg
                        else:
                            delta -= seg
                    before = [v for at, v in cap if at < g_ts - 1e-6]
                    cap_before = before[-1] if before else None
                    expect = (cap_before + delta
                              if cap_before is not None else None)
                    if cap_before is None:
                        problems.append("no capacity sample before wave @%ss"
                                        % key)
                        waves.append({"at": key, "ok": False,
                                      "delta_gib": round(delta / 2.0 ** 30, 2)})
                        continue
                    limit = (max(1.0, abs(delta) * tol) if delta
                             else max(1.0, cap_before * tol))
                    hit = None
                    for at, val in cap:
                        if at <= g_ts or at > g_ts + within:
                            continue
                        if abs(val - expect) <= limit:
                            hit = (at, val)
                            break
                    row_ok = hit is not None
                    if not row_ok:
                        problems.append(
                            "wave @%ss delta=%.2fGiB not reached within %ss"
                            % (key, delta / 2.0 ** 30, within))
                    waves.append({
                        "at": key, "ts": round(g_ts, 2),
                        "delta_gib": round(delta / 2.0 ** 30, 2),
                        "before_gib": round(cap_before / 2.0 ** 30, 2),
                        "hit_gib": (round(hit[1] / 2.0 ** 30, 2)
                                    if hit else None),
                        "hit_after_s": (round(hit[0] - g_ts, 1)
                                        if hit else None),
                        "ok": row_ok})
                last = cap[-1][1]
                initial_bytes = sum(
                    float(v.get("segment_bytes") or 0)
                    for v in procs_info.values()
                    if v.get("initial", True))
                total_delta = sum(
                    float((procs_info.get(f.get("target")) or {}).get(
                        "segment_bytes") or 0)
                    * (1.0 if f["action"] == "scale_start" else -1.0)
                    for f in events)
                expect_final = initial_bytes + total_delta
                final_ok = abs(last - expect_final) <= max(
                    1.0, expect_final * tol)
                if not final_ok:
                    problems.append(
                        "final capacity %.2fGiB != expected %.2fGiB"
                        % (last / 2.0 ** 30, expect_final / 2.0 ** 30))
                per.append((rd["round"], not problems, {
                    "within": within, "tolerance": tol,
                    "waves": waves,
                    "final_gib": round(last / 2.0 ** 30, 2),
                    "expected_final_gib": round(expect_final / 2.0 ** 30, 2),
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "client_scale_wave":
            initial = int(chk.get("initial_clients") or 0)
            expected = [int(x) for x in str(chk.get("expected") or "")
                        .replace(",", " ").split() if x.strip()]
            per = []
            for rd in rounds:
                faults = rd.get("faults") or []
                procs = procs_info
                cevents = [f for f in faults
                           if str(procs.get(f.get("target"), {}).get(
                               "role") or "").startswith("client")]
                ok_events = [f for f in cevents
                             if f.get("ok") and f.get("ts")
                             and f.get("action") in ("scale_start",
                                                     "scale_stop")]
                bad_events = [f for f in cevents
                              if f.get("action") in ("scale_start",
                                                     "scale_stop")
                              and not f.get("ok")]
                problems = []
                if expected and initial != expected[0]:
                    problems.append("initial_clients=%d != expected[0]=%d"
                                    % (initial, expected[0]))
                if bad_events:
                    problems.append("failed client scale events: %s"
                                    % [(f.get("action"), f.get("target"),
                                        str(f.get("detail"))[:60])
                                       for f in bad_events[:4]])
                groups = {}
                for f in ok_events:
                    key = round(float(f.get("at") or 0.0), 3)
                    groups.setdefault(key, []).append(f)
                active = initial
                seq = [initial] if expected else []
                for key in sorted(groups):
                    grp = groups[key]
                    starts = sum(1 for f in grp
                                 if f["action"] == "scale_start")
                    stops = sum(1 for f in grp
                                if f["action"] == "scale_stop")
                    active += starts - stops
                    seq.append(active)
                if expected and seq != expected:
                    problems.append("active client sequence %s != expected %s"
                                    % (seq, expected))
                started_targets = set(
                    f.get("target") for f in ok_events
                    if f["action"] == "scale_start")
                stopped_targets = set(
                    f.get("target") for f in ok_events
                    if f["action"] == "scale_stop")
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("scale_wave"), dict):
                        blocks.append(sd["scale_wave"])
                joined_blocks = [b for b in blocks
                                 if b.get("joined_running")]
                graceful_blocks = [b for b in blocks
                                   if b.get("graceful_closed")]
                if len(joined_blocks) != len(started_targets):
                    problems.append(
                        "joined_running summaries=%d != dynamic clients "
                        "started=%d" % (len(joined_blocks),
                                        len(started_targets)))
                if len(graceful_blocks) != len(stopped_targets):
                    problems.append(
                        "graceful_closed summaries=%d != dynamic clients "
                        "stopped=%d" % (len(graceful_blocks),
                                        len(stopped_targets)))
                per.append((rd["round"], not problems, {
                    "initial_clients": initial,
                    "active_sequence": seq,
                    "expected": expected,
                    "dynamic_started": len(started_targets),
                    "dynamic_stopped": len(stopped_targets),
                    "joined_running_summaries": len(joined_blocks),
                    "graceful_closed_summaries": len(graceful_blocks),
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "wave_data_audit":
            min_read_success = int(chk.get("min_read_success", 1))
            per = []
            for rd in rounds:
                blocks = []
                for _cname, sd in (rd.get("scenario_data") or {}).items():
                    if isinstance(sd, dict) and isinstance(
                            sd.get("scale_wave"), dict):
                        blocks.append(sd["scale_wave"])
                if not blocks:
                    per.append((rd["round"], False, {
                        "detail": "no scale_wave scenario_data"}))
                    continue
                cstats = rd.get("client_stats") or {}
                total_kvs = sum(int(st.get("kvs") or 0)
                                for st in cstats.values())
                failed_kvs = sum(int(st.get("failed_kvs") or 0)
                                 for st in cstats.values())
                successes = total_kvs - failed_kvs
                verify_failures = sum(int(st.get("verify_failures") or 0)
                                      for st in cstats.values())
                misses = sum(int(st.get("misses") or 0)
                             for st in cstats.values())
                problems = []
                if verify_failures > 0:
                    problems.append("verify_failures=%d" % verify_failures)
                if successes < min_read_success:
                    problems.append("successful_kvs=%d < %d"
                                    % (successes, min_read_success))
                per.append((rd["round"], not problems, {
                    "clients": len(cstats), "blocks": len(blocks),
                    "total_kvs": total_kvs,
                    "successful_kvs": successes,
                    "failed_kvs": failed_kvs, "misses": misses,
                    "verify_failures": verify_failures,
                    "min_read_success": min_read_success,
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "scale_pressure_relief":
            expect_rise_gib = float(chk.get("expect_rise_gib") or 0)
            within = parse_secs(chk.get("within"), 60)
            tol = float(chk.get("tolerance", 0.02))
            pre_window = parse_secs(chk.get("pre_window_sec"), 60)
            post_window = parse_secs(chk.get("post_window_sec"), 300)
            settle = parse_secs(chk.get("settle_sec"), 30)
            min_pre_evicted = float(chk.get("min_pre_evicted", 1))
            min_alloc_ratio = float(chk.get("min_alloc_ratio", 0.5))
            max_post_ratio = float(chk.get("max_post_rate_ratio", 0.25))
            per = []
            for rd, samples in _metric_rounds(result):
                rows = []
                for s in samples:
                    m = s.get("metrics") or {}
                    if s.get("t") is None:
                        continue
                    rows.append({
                        "t": float(s.get("t")),
                        "evicted": m.get("master_evicted_key_count"),
                        "ev_rounds": m.get("master_successful_evictions_total"),
                        "attempted": m.get("master_attempted_evictions_total"),
                        "capacity": m.get("master_total_capacity_bytes"),
                        "allocated": m.get("master_allocated_bytes"),
                    })
                events = [f for f in (rd.get("faults") or [])
                          if f.get("ok") and f.get("ts")
                          and f.get("action") in ("scale_start", "scale_up")]
                if not rows or not events:
                    per.append((rd["round"], False, {
                        "detail": "metrics or scale_start events missing",
                        "samples": len(rows), "events": len(events)}))
                    continue
                groups = {}
                for f in events:
                    key = round(float(f.get("at") or 0.0), 3)
                    groups.setdefault(key, []).append(f)
                groups = dict((k, v) for k, v in groups.items()
                              if sum(float(
                                  (procs_info.get(f.get("target")) or {}).get(
                                      "segment_bytes") or 0)
                                  for f in v) > 0)
                if not groups:
                    per.append((rd["round"], False, {
                        "detail": "no scale_start event with segment"}))
                    continue
                # The expansion wave is the one with the largest positive rise.
                key = max(groups, key=lambda k: sum(
                    float((procs_info.get(f.get("target")) or {}).get(
                        "segment_bytes") or 0) for f in groups[k]))
                grp = groups[key]
                rise_bytes = sum(float(
                    (procs_info.get(f.get("target")) or {}).get(
                        "segment_bytes") or 0) for f in grp)
                ev_ts = min(float(f["ts"]) for f in grp) + clock_offset
                cap_rows = [(r["t"], r["capacity"]) for r in rows
                            if r.get("capacity") is not None]
                before = [v for at, v in cap_rows if at < ev_ts - 1e-6]
                cap_before = before[-1] if before else None
                expect_cap = (cap_before + rise_bytes
                              if cap_before is not None else None)
                cap_ok = False
                hit = None
                if cap_before is not None:
                    limit = max(1.0, rise_bytes * tol)
                    for at, val in cap_rows:
                        if at <= ev_ts or at > ev_ts + within:
                            continue
                        if abs(val - expect_cap) <= limit:
                            hit = (at, val)
                            cap_ok = True
                            break
                candidates = [
                    ("master_evicted_key_count", "evicted"),
                    ("master_successful_evictions_total", "ev_rounds"),
                    ("master_attempted_evictions_total", "attempted"),
                ]
                metric = candidates[0][0]
                series = []
                for metric_name, field in candidates:
                    cand = [(r["t"], r[field]) for r in rows
                            if r.get(field) is not None]
                    if len(cand) < 3:
                        continue
                    cand_pre = [(at, val) for at, val in cand
                                if ev_ts - pre_window <= at <= ev_ts]
                    cand_delta = (cand_pre[-1][1] - cand_pre[0][1]
                                  if len(cand_pre) >= 2 else 0)
                    if not series:
                        metric, series = metric_name, cand
                    if len(cand_pre) >= 2 and cand_delta >= min_pre_evicted:
                        metric, series = metric_name, cand
                        break
                pre = [(at, val) for at, val in series
                       if ev_ts - pre_window <= at <= ev_ts]
                post = [(at, val) for at, val in series
                        if ev_ts + settle <= at <= ev_ts + settle + post_window]
                problems = []
                if cap_before is None:
                    problems.append("no capacity sample before expansion")
                elif not cap_ok:
                    problems.append(
                        "capacity did not rise by %.2fGiB within %ss"
                        % (rise_bytes / 2.0 ** 30, within))
                ratios = [r["allocated"] / float(r["capacity"])
                          for r in rows
                          if r["t"] <= ev_ts and r.get("capacity")
                          and r.get("allocated") is not None
                          and float(r["capacity"]) > 0]
                peak_ratio = max(ratios) if ratios else 0.0
                pre_delta = pre_rate = None
                post_delta = post_rate = rate_ratio = None
                if len(pre) < 2:
                    problems.append("too few pre-expansion eviction samples")
                else:
                    pre_delta = pre[-1][1] - pre[0][1]
                    pre_span = max(1e-6, pre[-1][0] - pre[0][0])
                    pre_rate = pre_delta / pre_span
                if len(post) < 2:
                    problems.append("too few post-expansion eviction samples")
                else:
                    post_delta = post[-1][1] - post[0][1]
                    post_span = max(1e-6, post[-1][0] - post[0][0])
                    post_rate = post_delta / post_span
                if pre_delta is not None and pre_delta < min_pre_evicted:
                    problems.append("pre_expansion evicted=%d < %s"
                                    % (int(round(pre_delta)),
                                       min_pre_evicted))
                if peak_ratio < min_alloc_ratio:
                    problems.append("pre_expansion peak alloc ratio %.3f < %.3f"
                                    % (peak_ratio, min_alloc_ratio))
                if pre_rate is None:
                    problems.append("pre_expansion eviction rate unavailable")
                elif pre_rate <= 0:
                    problems.append("pre_expansion eviction rate is zero")
                elif post_rate is not None:
                    rate_ratio = post_rate / pre_rate
                    if rate_ratio > max_post_ratio:
                        problems.append(
                            "post_expansion eviction rate ratio %.3f > %.3f"
                            % (rate_ratio, max_post_ratio))
                if expect_rise_gib > 0 and abs(
                        rise_bytes / 2.0 ** 30 - expect_rise_gib) > (
                        expect_rise_gib * tol + 0.01):
                    problems.append(
                        "expansion segment sum %.2fGiB != expect_rise_gib %.2f"
                        % (rise_bytes / 2.0 ** 30, expect_rise_gib))
                per.append((rd["round"], not problems, {
                    "event_at": key, "targets": [f.get("target") for f in grp],
                    "rose_gib": round(rise_bytes / 2.0 ** 30, 2),
                    "expect_rise_gib": expect_rise_gib,
                    "capacity_before_gib": (
                        round(cap_before / 2.0 ** 30, 2)
                        if cap_before is not None else None),
                    "capacity_hit_gib": (round(hit[1] / 2.0 ** 30, 2)
                                         if hit else None),
                    "capacity_hit_after_s": (round(hit[0] - ev_ts, 1)
                                             if hit else None),
                    "metric": metric,
                    "pre_evicted": (int(round(pre_delta))
                                    if pre_delta is not None else None),
                    "pre_rate_keys_s": (round(pre_rate, 1)
                                        if pre_rate is not None else None),
                    "pre_peak_alloc_ratio": round(peak_ratio, 3),
                    "post_evicted": (int(round(post_delta))
                                     if post_delta is not None else None),
                    "post_rate_keys_s": (round(post_rate, 1)
                                         if post_rate is not None else None),
                    "post_rate_ratio": (round(rate_ratio, 3)
                                        if rate_ratio is not None else None),
                    "within": within, "settle_sec": settle,
                    "problems": problems[:6]}))
            ok, detail = _aggregate_metric(per)
            checks.append({"type": t, "ok": ok, "detail": detail})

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
        "preset": "选择方式", "version": "mooncake 版本",
        "verdict": "总体结果", "elapsed": "总耗时",
        "cases": "用例结果", "id": "用例", "case_title": "标题", "result": "结果",
        "kv": "吞吐 (kv/s)", "p99": "p99 (ms)", "max": "max (ms)", "errors": "错误码", "cost": "耗时 (s)",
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
        "preset": "Selection", "version": "mooncake",
        "verdict": "Verdict", "elapsed": "Duration",
        "cases": "Cases", "id": "Case", "case_title": "Title", "result": "Result",
        "kv": "Throughput (kv/s)", "p99": "p99 (ms)", "max": "max (ms)", "errors": "Errors", "cost": "Cost (s)",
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
    if t == "max_latency":
        return "%s ms (limit %s ms)" % (chk.get("worst_ms"), chk.get("limit_ms"))
    if t in ("capacity_rise", "capacity_drop") and isinstance(detail, dict) \
            and isinstance(detail.get("events"), list):
        rows = []
        for ev in detail.get("events") or []:
            rows.append("%s%s: %.1f->%.1f GiB in %ss" % (
                "ok " if ev.get("ok") else "FAIL ",
                ev.get("at", ev.get("event_index", "?")),
                float(ev.get("before_gib") or 0),
                float(ev.get("expect_gib") or 0),
                ev.get("hit_after_s")))
        return "; ".join(rows)
    if t == "eviction_pressure_relief" and isinstance(detail, dict):
        return ("pre=%s keys (%s/s, alloc %.2f), post=%s keys (%s/s, rate %.2f)" % (
            detail.get("pre_evicted"), detail.get("pre_rate_keys_s"),
            float(detail.get("pre_peak_alloc_ratio") or 0),
            detail.get("post_evicted"), detail.get("post_rate_keys_s"),
            float(detail.get("post_rate_ratio") or 0)))
    if t == "post_verify" and isinstance(detail, dict):
        return ("verified=%s/%s, missing=%s, mismatch=%s" % (
            detail.get("verified_ok"), detail.get("objects"),
            detail.get("missing"), detail.get("mismatch")))
    if t == "offload_scale_in" and isinstance(detail, dict):
        return ("local_disk=%s, victim_local_disk=%s, probe_absent=%s/%s, "
                "file_bytes %s->%s, file_cap %s->%s" % (
                    detail.get("local_disk_keys"),
                    detail.get("victim_local_disk_replicas"),
                    detail.get("victim_probe_absent"),
                    detail.get("victim_objects"),
                    detail.get("allocated_file_before"),
                    detail.get("allocated_file_after"),
                    detail.get("file_capacity_before"),
                    detail.get("file_capacity_after")))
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
    out.append("| %s | %s %d / %s %d / %s %d |" % (
        L["verdict"], L["pass"], len(passed), L["fail"], len(failed),
        L["skip"], len(skipped)))
    total_elapsed = sum(float(c.get("elapsed_sec") or 0) for c in cases)
    out.append("| %s | %.1f s |" % (L["elapsed"], total_elapsed))
    out.append("")

    out.append("## %s" % L["cases"])
    out.append("")
    out.append("| %s | %s | %s | %s | %s | %s |" % (
        L["id"], L["result"], L["p99"], L["max"], L["errors"], L["cost"]))
    out.append("|---|---|---|---|---|---|")
    for c in cases:
        rv = c.get("verdict")
        rounds = c.get("rounds") or []
        if rv == "skip":
            out.append("| %s | %s | - | - | - | - |" % (c.get("id"), L["skip"]))
            continue
        p99 = max([float(r.get("max_p99_ms") or 0) for r in rounds] or [0])
        max_lat = max([float(r.get("max_latency_ms") or 0) for r in rounds] or [0])
        errs = {}
        for r in rounds:
            for k, v in (r.get("error_counts") or {}).items():
                errs[k] = errs.get(k, 0) + int(v)
        out.append("| %s | %s | %.2f | %.2f | %s | %s |" % (
            c.get("id"),
            L["pass"] if rv == "pass" else L["fail"],
            p99, max_lat,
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
        out.append("| %s | %s | %s | %s | %s | %s |" % (
            L["round"], L["lanes"], L["kv"], L["mib"], L["p99"], L["max"]))
        out.append("|---|---|---|---|---|---|")
        for r in c.get("rounds") or []:
            out.append("| %s | %s | %s | %s | %s | %s |" % (
                r.get("round"), r.get("lanes"),
                "{:,.0f}".format(float(r.get("kv_per_sec") or 0)),
                r.get("MiB_per_sec"), r.get("max_p99_ms"),
                r.get("max_latency_ms")))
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


def cmd_report(args, stability_dir):
    ns = None
    if not ((args.out or "").strip()
            or (os.environ.get("MCS_OUT") or "").strip()):
        ns = load_nodeset(stability_dir, getattr(args, "nodes_file", ""))
    root = drive_out_dir(args.out, ns)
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


def probe_versions(ctx, cl, only_nodes=None):
    """Best-effort mooncake version per machine; recorded in plan.json so a report
    can state what it ran against even after the nodes are upgraded."""
    out = {}
    for name, node in cl.nodes.items():
        if only_nodes is not None and name not in only_nodes:
            continue
        rc, txt = ctx.run(node,
                          "%s -c 'import mooncake;print(mooncake.__version__)' 2>/dev/null"
                          % ctx.python, timeout=60, retries=1)
        if rc == 0 and txt.strip():
            out[node.name] = txt.strip().splitlines()[-1].strip()
    return out


def _preset_for_run(stability_dir, args):
    """Resolve the preset and apply the 'plain run defaults to smoke' rule.

    `--gate` / `--cases` / `--tag` select cases, they do not imply the smoke
    preset's duration budget -- using that number made a fault case end before the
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
    out_root = drive_out_dir(getattr(args, "out", ""), nodeset)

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

    used_nodes = set()
    for case in runnable:
        used_nodes.update(case["nodes"])

    # Bind each case to its own process layout. Every runnable case gets a fresh
    # cluster built from its [proc] sections; conf only supplies the machines.
    clusters = {}
    for case in runnable:
        clusters[case["id"]] = Cluster(nodeset, case["procs"], case["id"],
                                       declared=case["nodes"])

    if args.segment_size:
        for case in runnable:
            cl = clusters[case["id"]]
            before = sorted(set(p.segment for p in cl.holders))
            for p in cl.holders:
                p.segment = args.segment_size
            print("segments: %s: override %s (layout: %s) -- trial run only"
                  % (case["id"], args.segment_size, ", ".join(before)))

    # The estimate is only meaningful for scenarios the driver can time-box.
    WORK_BOUNDED = ("fill", "verify_write", "mixed_metadata",
                    "remove_perf", "shared_verify")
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
    print("dirs   : container_work_dir=%s  driver_work_dir=%s"
          % (", ".join(sorted(set(n.container_work_dir
                                  for n in nodeset.nodes.values()))),
             out_root))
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
                if case["scenario"] == "byte_watermark_eviction":
                    print("    keyspace: shared (one prefix; writers and the "
                          "dedicated reader run concurrently, reader stops on "
                          "writers.done)")
                else:
                    print("    keyspace: shared (one prefix for every client; "
                          "ranges are assigned by the driver for this scenario)")
            if case["faults"]:
                print("    faults: %s" % " | ".join(
                    "%gs %s %s%s" % (f["at"], f["action"], f["target"],
                                     (" (%gs)" % f["duration"])
                                     if f["action"] == "stop" and f["duration"] else "")
                    for f in case["faults"]))
        for cid, why in skipped:
            print("\n  %s %s: %s" % (c("SKIP", C_DIM), cid, why))
        return 0

    run_id = validate_run_id(args.run_id or time.strftime("%Y%m%d-%H%M%S"))
    local_dir = os.path.join(out_root, run_id)
    lock_nodes = sorted(used_nodes & set(nodeset.nodes)) or sorted(nodeset.nodes)
    lock = acquire_lock(out_root, run_id, lock_nodes)
    os.makedirs(local_dir, exist_ok=True)

    def topology(cl):
        return {
            "machines": len(cl.machines),
            "master": cl.master.listen,
            "holders": len(cl.holders),
            "clients": len(cl.clients),
            "segments_gib": round(
                sum(parse_size(p.segment) for p in cl.holders if p.initial)
                / float(1024 ** 3), 2),
        }

    probe_ctx = Ctx(args, nodeset)
    plan = {
        "run_id": run_id,
        "nodes_file": nodeset.path,
        "nodes_name": nodeset.name,
        "driver_work_dir": out_root,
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
        "machines": sorted(set(nodeset.nodes[n].addr for n in used_nodes))
                    if used_nodes else nodeset.machines,
        "nodes": dict([(n, {"addr": v.addr, "container": v.container,
                             "container_work_dir": v.container_work_dir})
                       for n, v in nodeset.nodes.items()
                       if not used_nodes or n in used_nodes]),
        "segment_override": args.segment_size or "",
        "master_args": list(args.master_args or []),
        "versions": probe_versions(probe_ctx, nodeset,
                                   only_nodes=used_nodes or None),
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
            print("      layout: %s" % _layout_text(cl, case.get("params")))
            t0 = time.time()
            completed = False
            try:
                raw = run_case(ctx, case, params, run_id, local_dir,
                               master_args=args.master_args,
                               keep_remote=args.keep_remote,
                               duration_override=args.duration)
                completed = True
            finally:
                # run_case collects and stops every finished round itself. Only
                # on a crash do we need to fetch whatever is left and clean up.
                if not completed:
                    stop_all(ctx)
                    for rd in case["rounds"] or [{"slug": "round"}]:
                        try:
                            collect(ctx, run_id, local_dir, case_id=cid,
                                    purge=not args.keep_remote,
                                    round_slug=rd["slug"])
                        except Exception:  # noqa: BLE001
                            pass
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
    dest = os.path.join(local_dir, case_id) if case_id else local_dir
    if round_slug:
        dest = os.path.join(dest, round_slug)
    os.makedirs(dest, exist_ok=True)
    nodes = []
    for p in cl.procs:
        if p.node.name not in [n.name for n in nodes]:
            nodes.append(p.node)

    def fetch_node(_name, node):
        root = run_root(node, run_id, case_id, round_slug)
        # One ssh round-trip: tar the node-local run directory and ship it as
        # base64 text.  The old ls + cat-per-file loop cost one handshake per
        # artifact and dominated short cases on the jump host.
        # A network-partition master.log can grow to >100MB of repeated
        # replica_not_ready warnings; shipping it whole times out the tar/ssh
        # round-trip and loses every node1 artifact.  Compact only huge
        # master.log files (filtered liveness/mount lines + tail) in place.
        cmd = (
            "root=" + shlex.quote(root) + "; if [ -d \"$root\" ]; then "
            "for f in \"$root\"/*.json.log; do [ -f \"$f\" ] && "
            "tail -n 300 \"$f\" > \"$f.tail\"; done; "
            "big=0; if [ -f \"$root/master.log\" ] && "
            "[ \"$(stat -c %s \"$root/master.log\")\" -gt 20971520 ]; then big=1; "
            "{ echo \"=== master.log compact raw_bytes=$(stat -c %s \"$root/master.log\") ===\"; "
            "grep -E \"action=mount_segment|action=client_liveness_(suspected|offline|recovered)\" \"$root/master.log\" || true; "
            "echo \"=== tail -n 200 ===\"; tail -n 200 \"$root/master.log\"; "
            "} > \"$root/master.log.compact\"; fi; "
            "echo __TAR_BEGIN__; "
            "if [ \"$big\" = 1 ]; then "
            "tar czf - -C \"$root\" --exclude='./offload-*' "
            "--exclude='./*.json.log' --exclude=./master.log . | base64 -w0; "
            "else tar czf - -C \"$root\" --exclude='./offload-*' "
            "--exclude='./*.json.log' . | base64 -w0; fi; "
            "rm -f \"$root\"/*.json.log.tail \"$root/master.log.compact\"; "
            "echo; echo __TAR_END__; "
            "else echo __NO_DIR__; fi"
        )
        rc, out = ctx.run(node, cmd, timeout=180, retries=3)
        if rc != 0 or "__TAR_BEGIN__" not in out:
            return 0, False, root, node
        body = out.split("__TAR_BEGIN__", 1)[1].split("__TAR_END__", 1)[0]
        payload = "".join(body.split())
        if not payload:
            return 0, True, root, node
        try:
            raw = base64.b64decode(payload)
            tf = tarfile.open(fileobj=io.BytesIO(raw), mode="r:gz")
        except Exception:  # noqa: BLE001
            return 0, False, root, node
        count = 0
        ok = True
        for member in tf.getmembers():
            if not member.isfile():
                continue
            rel = member.name.lstrip("./")
            if not rel:
                continue
            data = tf.extractfile(member).read()
            parts = rel.split("/")
            if len(parts) == 1:
                dst = os.path.join(dest, "%s-%s" % (node.name, rel))
            else:
                sub = "/".join(parts[:-1])
                dst = os.path.join(dest, sub, "%s-%s" % (node.name, parts[-1]))
                os.makedirs(os.path.dirname(dst), exist_ok=True)
            with open(dst, "wb") as f:
                f.write(data)
            count += 1
        return count, ok, root, node

    results = _parallel_node_calls(ctx, fetch_node, nodes=[(n.name, n) for n in nodes])
    fetched = sum(r[0] for r in results.values())
    if purge:
        threads = []
        for _name, r in results.items():
            if not r[1]:
                continue
            root_node = r[3]
            root_path = r[2]
            t = threading.Thread(
                target=lambda nd=root_node, rt=root_path: ctx.run(
                    nd, "rm -rf " + shlex.quote(rt), timeout=90, retries=3))
            t.daemon = True
            t.start()
            threads.append(t)
        for t in threads:
            t.join()
    print("  artifacts %d -> %s" % (fetched, dest))


# --------------------------------------------------------------------------- main

# Installed toolkit: cases/presets come from the package data directory, both
# inside a container and in a package directory copied out to the runner host.
DEF_SUITE = package_data_dir()


def detach(args, stability_dir):
    """Relaunch ourselves in a new session so the parent (ssh) returns at once."""
    nodeset = load_nodeset(stability_dir, getattr(args, "nodes_file", ""))
    out_root = drive_out_dir(getattr(args, "out", ""), nodeset)
    run_id = validate_run_id(args.run_id or time.strftime("%Y%m%d-%H%M%S"))
    run_dir = os.path.join(out_root, run_id)
    os.makedirs(run_dir, exist_ok=True)
    log_path = os.path.join(run_dir, "driver.log")

    argv = []
    raw = [arg for arg in sys.argv[1:] if arg != "--detach"]
    i = 0
    while i < len(raw):
        arg = raw[i]
        if arg == "--out":
            i += 2
            continue
        if arg.startswith("--out="):
            i += 1
            continue
        argv.append(arg)
        i += 1
    argv = ["--out", out_root] + argv
    if not any(a == "--run-id" or a.startswith("--run-id=") for a in argv):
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
    ap.add_argument("--out", default="",
                    help="result root (default: [env] driver_work_dir in "
                         "nodes.conf, else %s)" % DEFAULT_DRIVER_WORK_DIR)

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
    p_conf.add_argument("--container-work-dir", default=DEFAULT_CONTAINER_WORK_DIR,
                        help="in-container root for logs/results/offload "
                             "(default: %s)" % DEFAULT_CONTAINER_WORK_DIR)
    p_conf.add_argument("--driver-work-dir", default=DEFAULT_DRIVER_WORK_DIR,
                        help="host-side result root (default: %s); supports ~"
                             % DEFAULT_DRIVER_WORK_DIR)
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
                       help="keep remote container artifacts under "
                            "container_work_dir (deleted by default after "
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
        return cmd_report(args, stability_dir)

    if args.cmd == "run":
        return cmd_run_entry(stability_dir, args)

    if args.cmd == "check":
        return cmd_check(stability_dir, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
