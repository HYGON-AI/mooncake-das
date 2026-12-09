#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""mcs_ctl -- Mooncake Store multi-node test orchestrator (only entry to stability).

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

    mcs_ctl.py check                         env health check (starts nothing)
    mcs_ctl.py cases list                    see which cases exist
    mcs_ctl.py run                           default preset=smoke
    mcs_ctl.py run --preset nightly          expensive cases, scheduled separately
    mcs_ctl.py run --cases TC-CONC-01 --duration 30
    mcs_ctl.py run --dry-run                 rehearse only, run nothing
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
    sys.stderr.write("mcs_ctl needs python 3.6+, current is %s\n" % (sys.version.split()[0],))
    sys.exit(9)

# --------------------------------------------------------------------------- constants

C_OK, C_BAD, C_WARN, C_DIM = "\033[32m", "\033[31m", "\033[33m", "\033[2m"
C_END = "\033[0m"

# pkill must run on its own: if the pkill pattern and the real launch command
# share one command line, pkill -f matches the bash running it (seen: rc=-15).
PKILL_MASTER = "pkill -f '[m]ooncake_master --rpc_address' || true"
PKILL_HOLDER = "pkill -f '[m]ooncake_holder|[h]older.py --master' || true"
PKILL_CLIENT = "pkill -f '[s]tore_kv_bench.py --scenario' || true"
PKILL_SAMPLER = "pkill -f '[m]etrics_sampler.py' || true"

# Minimum options only: jump hosts (ProxyJump) are picky about extras, and the
# rest comes from ~/.ssh/config.
# accept-new: after a node changes machine its new IP is not in known_hosts and
# BatchMode would fail outright; inside the cluster we accept new host keys so
# nobody has to ssh in by hand after a machine swap.
SSH_OPTS = ["-o", "BatchMode=yes", "-o", "ConnectTimeout=20",
            "-o", "StrictHostKeyChecking=accept-new"]

# The directory layout is a hard contract: every in-container path is derived
# from the conf file's own location, so moving suite/conf breaks the derivation;
# validate at startup.
EXPECTED_SUITE_REL = "mooncake-store/tests/e2e/stability"


def c(text, color):
    return "%s%s%s" % (color, text, C_END) if sys.stdout.isatty() else text


def die(msg, rc=2):
    print(c("[mcs_ctl] FATAL: " + str(msg), C_BAD), file=sys.stderr)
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


def _conf_name_from_path(path):
    """Logical conf name: prefer [env] name, else derive it from the file
    name (nodes.s3.conf -> s3)."""
    base = os.path.basename(path)
    if base.endswith(".conf"):
        base = base[:-5]
    if base.startswith("nodes."):
        base = base[len("nodes."):]
    return base


def known_conf_names(stability_dir):
    """Logical name -> path for every tier under conf/. A case's conf field may
    only reference names found here."""
    out = {}
    for path in sorted(glob.glob(os.path.join(stability_dir, "conf", "*.conf"))):
        cp = read_ini(path)
        env = dict(cp["env"]) if cp.has_section("env") else {}
        name = (env.get("name") or "").strip() or _conf_name_from_path(path)
        if name in out:
            die("duplicate conf name: %s appears in\n  %s\n  %s" % (name, out[name], path))
        out[name] = path
    return out


# Canonical tiers the conf generator can build from a plain node list. The value
# is the minimum number of distinct machines; a tier that needs more machines
# than the user provided cannot be generated, and cases bound to it are skipped
# (not failed) with that reason.
TIER_LAYOUTS = {
    "s1": 1,
    "s2": 2,
    "s3": 3,
    "meta3": 3,
}

# Values written into a generated conf never go through a shell, but they do
# become section names / key values, so reject anything that could break INI.
_SAFE_CONF_VALUE = re.compile(r"^[A-Za-z0-9_.@/:-]+$")


def _tier_procs(tier, nodes):
    """(name, node index, listen port, segment) for one canonical layout."""
    if tier == "s1":
        return [("master", 0, 5001, "-"),
                ("holder-a", 0, 17800, "32GiB"),
                ("client-1", 0, 17813, "-")]
    if tier == "s2":
        return [("master", 0, 5001, "-"),
                ("holder-a", 0, 17800, "64GiB"),
                ("holder-b", 1, 17800, "64GiB"),
                ("client-1", 0, 17813, "-"),
                ("client-2", 1, 17813, "-"),
                ("client-3", 1, 17814, "-")]
    if tier == "s3":
        return [("master", 0, 5001, "-"),
                ("holder-a", 1, 17800, "64GiB"),
                ("holder-b", 2, 17800, "64GiB"),
                ("client-1", 0, 17813, "-"),
                ("client-2", 1, 17813, "-"),
                ("client-3", 2, 17813, "-")]
    if tier == "meta3":
        return [("master", 0, 5001, "-"),
                ("holder-a1", 1, 17800, "8GiB"),
                ("holder-a2", 1, 17801, "8GiB"),
                ("holder-b1", 2, 17800, "8GiB"),
                ("holder-b2", 2, 17801, "8GiB"),
                ("client-1", 1, 17813, "-"),
                ("client-2", 1, 17814, "-"),
                ("client-3", 2, 17813, "-"),
                ("client-4", 2, 17814, "-")]
    die("unknown tier layout: %s" % tier)


def _render_conf(tier, nodes, container, repo, access, python):
    """Render one generated conf. The layout is fixed per tier; only the machine
    list, container and in-container repo path come from the user."""
    procs = _tier_procs(tier, nodes)
    used = max(idx for _name, idx, _port, _seg in procs) + 1
    out = [
        "# Mooncake Store stability -- %s tier" % tier,
        "# Generated by `mcs_ctl.py conf ensure`; regenerate it instead of editing.",
        "",
        "[env]",
        "name      = %s" % tier,
        "access    = %s" % access,
        "python    = %s" % python,
        "",
    ]
    for name in nodes[:used]:
        out.append("[node %s]" % name)
        if not _is_ip(name):
            out.append("addr      = %s" % name)
        out.extend(["container = %s" % container, "repo      = %s" % repo, ""])
    for name, idx, port, segment in procs:
        out.extend(["[proc %s]" % name,
                    "node    = %s" % nodes[idx],
                    "listen  = %s:%d" % (nodes[idx], port)])
        if segment != "-":
            out.append("segment = %s" % segment)
        out.append("")
    return "\n".join(out).rstrip() + "\n"


def _conf_matches(cl, tier, nodes, container, repo):
    """Whether an existing conf already describes this tier on these machines.

    `conf ensure` uses this to leave a hand-written conf (and its comments) alone
    when the topology is already right, instead of rewriting it every time.
    """
    if cl.name != tier or len(cl.machines) != TIER_LAYOUTS[tier]:
        return False
    if set(cl.machines) != set(nodes[:TIER_LAYOUTS[tier]]):
        return False
    ctr = container if container != "-" else ""
    for node in cl.nodes.values():
        if node.container != ctr:
            return False
        if node.workdir.rstrip("/") != repo.rstrip("/"):
            return False
    want = {}
    for name, idx, port, segment in _tier_procs(tier, nodes):
        want[name] = (nodes[idx], port,
                      parse_size(segment) if segment != "-" else 0)
    got = {}
    for proc in cl.procs:
        got[proc.name] = (proc.node.addr, proc.port,
                          parse_size(proc.segment) if proc.segment != "-" else 0)
    return want == got


def cmd_conf_ensure(args, stability_dir):
    """Generate every tier the provided machine list can support.

    Tiers that need more machines are not generated; an existing conf for such a
    tier is renamed to `.unavailable` so a later run can never reach the wrong
    cluster. Cases bound to a missing tier are SKIPped by the driver, not failed.
    """
    nodes = [x.strip() for x in (args.nodes or "").split(",") if x.strip()]
    if not nodes:
        die("conf ensure needs --nodes, e.g. "
            "--nodes 10.1.12.70,10.1.12.72,10.1.12.73")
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

    conf_dir = os.path.join(stability_dir, "conf")
    os.makedirs(conf_dir, exist_ok=True)

    # Migration from the old tier name: rename a hand-written conf in place so
    # existing clusters keep their comments and ports.
    legacy = os.path.join(conf_dir, "nodes.s3m.conf")
    target = os.path.join(conf_dir, "nodes.meta3.conf")
    if os.path.exists(legacy) and not os.path.exists(target):
        if args.dry_run:
            print("  would migrate nodes.s3m.conf -> nodes.meta3.conf")
        else:
            with open(legacy, encoding="utf-8") as f:
                text = f.read().replace("s3m", "meta3")
            tmp = target + ".tmp"
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
            os.replace(tmp, target)
            os.remove(legacy)
            print("  migrated nodes.s3m.conf -> nodes.meta3.conf")
    elif os.path.exists(legacy) and os.path.exists(target):
        print("  note: both nodes.s3m.conf and nodes.meta3.conf exist; using meta3")

    print("conf ensure: %d machine(s), container=%s, repo=%s"
          % (len(uniq), args.container, args.repo))
    max_need = max(TIER_LAYOUTS.values())
    if len(uniq) > max_need:
        print("note: %d machine(s) given; the largest tier uses %d, extra nodes are unused"
              % (len(uniq), max_need))

    wrote, skipped = [], []
    for tier in TIER_LAYOUTS:
        need = TIER_LAYOUTS[tier]
        path = os.path.join(conf_dir, "nodes.%s.conf" % tier)
        stale = path + ".unavailable"
        if len(uniq) < need:
            skipped.append((tier, need))
            if os.path.exists(path):
                if args.dry_run:
                    print("  would disable %-4s needs %d machine(s), %d given"
                          % (tier, need, len(uniq)))
                else:
                    os.replace(path, stale)
                    print("  disable %-4s needs %d machine(s), %d given -> %s"
                          % (tier, need, len(uniq), os.path.basename(stale)))
            else:
                print("  skip    %-4s needs %d machine(s), %d given"
                      % (tier, need, len(uniq)))
            continue

        if os.path.exists(path):
            try:
                if _conf_matches(Cluster(path), tier, uniq, args.container, args.repo):
                    print("  ok      %-4s %s (matches the requested topology)"
                          % (tier, os.path.basename(path)))
                    if os.path.exists(stale) and not args.dry_run:
                        os.remove(stale)
                    wrote.append(tier)
                    continue
            except SystemExit:
                pass  # malformed existing conf: fall through and rewrite

        text = _render_conf(tier, uniq, args.container, args.repo,
                            args.access, args.python)
        old = ""
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                old = f.read()
        if old == text:
            print("  ok      %-4s %s (unchanged)" % (tier, os.path.basename(path)))
        elif args.dry_run:
            print("  would   %-4s write %s" % (tier, os.path.basename(path)))
        else:
            tmp = path + ".tmp"
            with open(tmp, "w", encoding="utf-8", newline="\n") as f:
                f.write(text)
            os.replace(tmp, path)
            print("  wrote   %-4s %s" % (tier, os.path.basename(path)))
        if os.path.exists(stale) and not args.dry_run:
            os.remove(stale)
        wrote.append(tier)

    if not wrote:
        die("no tier could be generated from %d machine(s); need at least 1" % len(uniq))
    print("generated: %s" % ", ".join(wrote))
    if skipped:
        print("skipped  : %s" % ", ".join("%s (needs %d)" % (t, n) for t, n in skipped))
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
    """One machine: how to reach it (address / container / work directory).

    When the node name is the IP itself (the recommended form), addr / ssh in
    [node 10.1.12.2] can be omitted: the conf then carries one identifier and
    what you read is what you connect to, with no cross-checking of
    "alias a14r4n11 really connects to 10.1.14.71".

    Only special topologies such as several containers on one machine need an
    explicit addr -- there the node name cannot be the IP (it would repeat), so
    use [node 10.1.12.2-a] + addr = 10.1.12.2.
    """

    def __init__(self, name, raw):
        self.name = name
        addr = (raw.get("addr") or "").strip()
        if not addr and _is_ip(name):
            addr = name
        if not addr:
            die("[node %s] missing addr (required when the node name is not an IP)" % name)
        self.addr = addr
        self.ssh_host = (raw.get("ssh") or self.addr).strip()
        ctr = (raw.get("container") or "-").strip()
        self.container = "" if ctr in ("-", "") else ctr
        self.workdir = (raw.get("repo") or raw.get("workdir") or "/workspace/mooncake-das").strip().rstrip("/") or "/"

    def __repr__(self):
        return "<node %s %s ctr=%s>" % (self.name, self.addr, self.container or "-")


class Proc(object):
    """A process to run: role + which machine it lives on + listen address."""

    def __init__(self, name, role, raw, node):
        self.name = name
        self.role = role
        self.node = node
        self.listen = (raw.get("listen") or "").strip()
        if not self.listen:
            die("[proc %s] missing listen (ip:port)" % name)
        self.segment = (raw.get("segment") or "-").strip()
        self.devices = (raw.get("devices") or "-").strip()
        self.extra = (raw.get("extra") or "").strip()

    @property
    def ip(self):
        return self.listen.rsplit(":", 1)[0]

    @property
    def port(self):
        return as_int(self.listen.rsplit(":", 1)[-1])

    def __repr__(self):
        return "<%s %s %s>" % (self.role, self.name, self.listen)


class Cluster(object):
    def __init__(self, conf_path):
        cp = read_ini(conf_path)
        self.path = conf_path
        self.env = dict(cp["env"]) if cp.has_section("env") else {}
        # Tier logical name: cases use it to declare which tiers they apply to,
        # so the file name itself can change freely.
        self.name = (self.env.get("name") or "").strip() or _conf_name_from_path(conf_path)

        # The conf always sits in <repo>/mooncake-store/tests/e2e/stability/conf/,
        # so both the repo root and the suite dir are derived from the conf's own
        # location, with no extra configuration.
        self.suite_local = os.path.dirname(os.path.dirname(os.path.abspath(conf_path)))
        self.repo_local = self._find_repo_root(self.suite_local)
        self.rel_suite = _posix_rel(self.suite_local, self.repo_local)
        self.rel_bench = _posix_rel(
            os.path.join(self.repo_local, "mooncake-store", "benchmarks", "store_kv_bench.py"),
            self.repo_local)

        raw_nodes = {}
        for sec in cp.sections():
            if sec.lower().startswith("node "):
                raw_nodes[sec.split(None, 1)[1].strip()] = dict(cp[sec])
        self.nodes = {}
        for name, raw in raw_nodes.items():
            self.nodes[name] = Node(name, raw)
        if not self.nodes:
            die("%s has no [node <name>] section" % conf_path)

        self.procs = []
        for sec in cp.sections():
            if not sec.lower().startswith("proc "):
                continue
            pname = sec.split(None, 1)[1].strip()
            raw = dict(cp[sec])
            role = (raw.get("role") or pname.split("-")[0]).strip().lower()
            node_name = (raw.get("node") or "").strip()
            if node_name not in self.nodes:
                die("[proc %s] references unknown node '%s'" % (pname, node_name))
            self.procs.append(Proc(pname, role, raw, self.nodes[node_name]))

        if sum(1 for p in self.procs if p.role == "master") != 1:
            die("%s must have exactly one proc with role=master" % conf_path)
        if not any(p.role.startswith("holder") for p in self.procs):
            die("%s needs at least one holder proc (clients add no storage)" % conf_path)
        if not any(p.role.startswith("client") for p in self.procs):
            die("%s needs at least one client proc" % conf_path)
        seen = set()
        for p in self.procs:
            if p.listen in seen:
                die("duplicate listen address: %s (%s)" % (p.listen, p.name))
            seen.add(p.listen)

        self._validate_layout()

    @property
    def master(self):
        return [p for p in self.procs if p.role == "master"][0]

    @property
    def holders(self):
        return [p for p in self.procs if p.role.startswith("holder")]

    @property
    def machines(self):
        """Number of distinct addr values. With several containers per machine
        the node count exceeds the machine count, and "how many nodes" must count
        machines, else 3 containers on 1 machine would pass for 3 nodes."""
        return sorted(set(n.addr for n in self.nodes.values()))

    @property
    def clients(self):
        return [p for p in self.procs if p.role.startswith("client")]

    @staticmethod
    def _find_repo_root(start):
        """Kept for old call sites: the real implementation is module level."""
        return _find_repo_root(start)

    def _validate_layout(self):
        """The layout is a hard contract: paths come from the conf location, so a
        wrong location must fail right away.

        Exactly one location is allowed:
            <repo>/mooncake-store/tests/e2e/stability/conf/nodes.*.conf
        Moving the suite or the conf makes the derivation produce wrong paths;
        fail here rather than blow up mid-case.
        """
        problems = []
        try:
            rel = _posix_rel(self.suite_local, self.repo_local)
        except ValueError:
            rel = "(outside the repo)"
        if rel != EXPECTED_SUITE_REL:
            problems.append(
                "suite not at the agreed location: expected <repo>/%s, got <repo>/%s"
                % (EXPECTED_SUITE_REL, rel))
        for need in ("driver/mcs_ctl.py", "runtime/holder.py", "runtime/env.sh",
                     "conf", "cases", "presets"):
            if not os.path.exists(os.path.join(self.suite_local, need)):
                problems.append("missing %s" % os.path.join(self.suite_local, need))
        bench_local = os.path.join(self.repo_local, "mooncake-store", "benchmarks",
                                   "store_kv_bench.py")
        if not os.path.exists(bench_local):
            problems.append("load engine not found: %s" % bench_local)
        if problems:
            die("unexpected directory layout (the suite derives paths from a\n"
                "        fixed layout, so it cannot be moved around):\n"
                "        " + "\n        ".join(problems) +
                "\n        expected: <repo>/%s"
                "/{driver,runtime,conf,cases,presets}" % EXPECTED_SUITE_REL)

    # ---- In-container paths: all relative to the repo root inside the container
    #      (node.workdir); the relative parts come from the conf location, so
    #      nothing needs configuring.
    def repo(self, node):
        return node.workdir

    def stability(self, node):
        return _join(node.workdir, self.rel_suite)

    def bench(self, node):
        return _join(node.workdir, self.rel_bench)


# --------------------------------------------------------------------------- access channel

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
    "latency_growth",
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
    "latency_growth": {"max_p99_ratio"},
}

# Directory -> expected id prefix (cases/README numbering rule).
DIR_PREFIX = {
    "B-basic": "BASIC",
    "S-concurrency": "CONC",
    "S-metadata": "META",
    "S-capacity": "CAP",
    "F-client": "CLNT",
    "F-master": "MAST",
    "F-ha": "HA",
}

KNOWN_SCENARIOS = (
    "verify_write", "fill", "write_perf", "read_perf", "mixed_rw",
    "metadata_smoke", "mixed_metadata", "remove_perf", "replay", "shared_verify",
    "metadata_chain",
)


def load_cases(stability_dir):
    out = {}
    # Cases live in per-area subdirs: cases/<area>/TC-XXX-01.case, so recurse.
    paths = sorted(glob.glob(os.path.join(stability_dir, "cases", "**", "*.case"), recursive=True) +
                   glob.glob(os.path.join(stability_dir, "cases", "**", "*.ini"), recursive=True))
    for path in paths:
        cp = read_ini(path)
        if not cp.has_section("case"):
            die("%s is missing the [case] section" % path)
        head = dict(cp["case"])
        cid = (head.get("id") or os.path.splitext(os.path.basename(path))[0]).strip()

        matrix = []
        for sec in cp.sections():
            if sec.lower().startswith("matrix"):
                m = dict(cp[sec])
                matrix.append({
                    "name": m.get("name") or sec,
                    "numjobs": as_int(m.get("numjobs"), 1),
                    "iodepth": as_int(m.get("iodepth"), 1),
                })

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

        engine = (head.get("engine") or "bench").strip()
        scenario = (head.get("scenario") or "mixed_rw").strip()
        keyspace = (head.get("keyspace") or "client").strip()
        if engine != "bench":
            die("%s: engine=%r is not supported (only bench)" % (path, engine))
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
        want_prefix = DIR_PREFIX.get(area)
        if want_prefix and not cid.startswith("TC-%s-" % want_prefix):
            die("%s: id %s must start with TC-%s- (directory %s)"
                % (path, cid, want_prefix, area))
        if not re.match(r"^TC-[A-Z]+-\d{2}$", cid):
            die("%s: id %r must look like TC-<AREA>-<NN>" % (path, cid))

        binding = [c.strip() for c in (head.get("conf") or "").split(",") if c.strip()]
        if len(binding) != 1:
            die("%s: conf must name exactly one tier, got %r.\n"
                "       A case's checks are calibrated for one topology (segment count,\n"
                "       holder/client count, capacity); if a second tier needs permanent\n"
                "       coverage, add a separate case instead of listing tiers."
                % (path, binding))

        out[cid] = {
            "id": cid,
            "title": head.get("title", ""),
            "description": head.get("description", "").strip(),
            "tags": [t.strip() for t in (head.get("tags") or "").split(",") if t.strip()],
            "gates": [g.strip() for g in (head.get("gates") or "").split(",") if g.strip()],
            "conf": binding,
            "engine": engine,
            "scenario": scenario,
            "keyspace": keyspace,
            "matrix": matrix,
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
                "repeat": as_int(head.get("repeat"), 0),
                "overrides": overrides,
            }
    return None


def select_cases(all_cases, args, preset, conf_name=None, known_tiers=None):
    """Return (picked, skipped).

    skipped = [(case_id, reason)]: the environment does not match the case, so it
    is not run and not counted as a failure, but it must reach the report; else
    "release passed" hides "half the cases never ran".
    """
    # Selection order: explicit --cases > filters (--gate/--tags) > preset > all.
    # Filters must apply to all cases: otherwise `--gate release`
    # is first trimmed to the preset's case list, leaving only the smoke entries;
    # it looks like nothing matched, but the set was truncated.
    explicit = bool(args.cases)
    gates = set([t.strip() for t in (args.gate or "").split(",") if t.strip()])
    if not gates and not explicit and preset:
        gates = set(preset["gates"])

    if explicit:
        wanted = [x.strip() for x in args.cases.split(",") if x.strip()]
    elif gates or args.tags:
        wanted = list(all_cases)
    elif preset and preset["cases"]:
        wanted = list(preset["cases"])
    else:
        wanted = list(all_cases)

    tags = set([t.strip() for t in (args.tags or "").split(",") if t.strip()])

    picked, skipped = [], []
    for cid in wanted:
        case = all_cases.get(cid)
        if case is None:
            die("case %s does not exist; try `mcs_ctl.py cases list`" % cid)
        # When a case is named explicitly, gate/tag stop filtering it
        # (only the physical conf constraint still applies).
        if not explicit:
            if gates and not (gates & set(case["gates"])):
                continue
            if tags and not (tags & set(case["tags"])):
                continue
        if conf_name is not None and conf_name not in case["conf"]:
            tier = case["conf"][0]
            if (known_tiers is not None and tier not in known_tiers
                    and tier in TIER_LAYOUTS):
                reason = ("tier %s is not generated (needs %d machine(s); "
                          "run conf ensure with enough nodes)"
                          % (tier, TIER_LAYOUTS[tier]))
            else:
                reason = "applies only to %s; current conf=%s" % (
                    ",".join(case["conf"]) or "(undeclared)", conf_name)
            skipped.append((cid, reason))
            continue
        picked.append(case)
    return picked, skipped


# --------------------------------------------------------------------------- check

def check_bindings(stability_dir, known):
    """Validate every case's tier binding.

    A tier that is a known layout but was not generated (the user provided fewer
    machines) is a SKIP, not a failure: it is exactly the "3 IPs, a tier needs 4"
    case. A tier name that is not a layout at all is config drift and fails.
    """
    cases = load_cases(stability_dir)
    if not cases:
        return True
    ok = True
    print("\n  case bindings (generated: %s):"
          % (", ".join(sorted(known)) or "none"))
    for cid in sorted(cases):
        refs = cases[cid]["conf"]
        if not refs:
            ok = False
            print("  %s   %-12s no conf declared (which tier is this case for?)"
                  % (c("FAIL", C_BAD), cid))
            continue
        missing = [x for x in refs if x not in known]
        unknown = [x for x in missing if x not in TIER_LAYOUTS]
        if unknown:
            ok = False
            print("  %s   %-12s references unknown tier: %s"
                  % (c("FAIL", C_BAD), cid, ", ".join(unknown)))
        elif missing:
            tier = missing[0]
            print("  %s   %-12s tier %s needs %d machine(s); not generated"
                  % (c("SKIP", C_DIM), cid, tier, TIER_LAYOUTS[tier]))
        else:
            print("  OK     %-12s %s" % (cid, ", ".join(refs)))
    return ok


def cmd_check(ctx, bindings=True):
    cl = ctx.cluster
    nodes = list(cl.nodes.values())
    print("checking %d machine(s) (access=%s)\n" % (len(nodes), ctx.access))
    ok = True
    versions = {}

    for node in nodes:
        # When the node name is the IP, do not print the column twice
        # (e.g. "10.1.12.73  10.1.12.73")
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

        bench = cl.bench(node)
        holder = cl.stability(node) + "/runtime/holder.py"
        cmd = (
            "%s -c 'import mooncake;print(\"VER=\"+mooncake.__version__)' 2>&1; "
            "command -v mooncake_master >/dev/null || echo MISS=mooncake_master; "
            "[ -f %s ] || echo MISS=%s; "
            "[ -f %s ] || echo MISS=%s"
        ) % (ctx.python, shlex.quote(bench), bench, shlex.quote(holder), holder)
        rc, out = ctx.run(node, cmd, timeout=90)
        ver = ""
        missing = []
        for line in out.splitlines():
            line = line.strip()
            if line.startswith("VER="):
                ver = line[4:]
            elif line.startswith("MISS="):
                missing.append(line[5:])
        if not ver:
            ok = False
            print("  %s %s import mooncake failed" % (c("FAIL", C_BAD), tag))
            for line in out.strip().splitlines()[-3:]:
                print("        " + line)
            continue
        # Missing bench / holder / runtime means the node cannot run at all, so
        # fail right away instead of a WARN that carries the flaw into a run.
        if missing:
            ok = False
        versions[node.name] = ver
        flag = c("OK", C_OK) if not missing else c("FAIL", C_BAD)
        print("  %s   %s mooncake %s%s" % (flag, tag, ver,
                                           ("  missing: " + ", ".join(missing))
                                           if missing else ""))
        if missing:
            print("        remediation: ensure [node] repo points at the repo "
                  "root and the suite is synced to that node")

    if len(set(versions.values())) > 1:
        ok = False
        print("\n  %s version mismatch across nodes: %s" % (c("FAIL", C_BAD), versions))
    elif versions:
        print("\n  versions consistent: %s" % list(versions.values())[0])

    total = 0
    for p in cl.holders:
        total += parse_size(p.segment)
    print("  topology: 1 master(%s) / %d holder(s) (total %s) / %d client(s)"
          % (cl.master.listen, len(cl.holders), human(total), len(cl.clients)))
    print("  scale: conf=%s (%d machine(s) / %d container(s))"
          % (cl.name, len(cl.machines), len(cl.nodes)))
    for n in nodes:
        roles = sorted(set([p.role for p in cl.procs if p.node.name == n.name]))
        print("        %-12s %s" % (n.name, ", ".join(roles)))

    # Case-to-conf binding: a missing generated tier is a SKIP (the user may have
    # provided fewer machines); an unknown tier name is config drift.
    if bindings:
        ok = check_bindings(cl.suite_local, known_conf_names(cl.suite_local)) and ok
    return 0 if ok else 5


def cmd_check_all(stability_dir, args):
    """`check` without --conf: verify every generated tier, then the bindings."""
    known = known_conf_names(stability_dir)
    if not known:
        die("no generated conf; run `mcs_ctl.py conf ensure --nodes ... "
            "--container ...` first")
    ok = True
    order = dict((t, i) for i, t in enumerate(TIER_LAYOUTS))
    for name, path in sorted(known.items(),
                             key=lambda kv: (order.get(kv[0], 999), kv[0])):
        print("\n=== tier %s (%s) ===" % (name, os.path.basename(path)))
        if cmd_check(Ctx(args, Cluster(path)), bindings=False) != 0:
            ok = False
    ok = check_bindings(stability_dir, known) and ok
    return 0 if ok else 5


# --------------------------------------------------------------------------- listing

def cmd_conf_list(stability_dir):
    """List every tier and its topology.

    The topology is computed from the conf itself (machine count / master /
    holder / client / segment capacity), not a hand-written summary, so it can
    never drift from the conf.
    """
    known = known_conf_names(stability_dir)
    if not known:
        print("(no conf)")
        return 0
    order = dict((t, i) for i, t in enumerate(TIER_LAYOUTS))
    rows = sorted(known.items(), key=lambda kv: (order.get(kv[0], 999), kv[0]))
    print("%-6s%-26s%-9s%-7s%-7s%-7s%-10s%s"
          % ("TIER", "FILE", "MACHINES", "MASTER", "HOLDER", "CLIENT", "SEGMENT", "NODES"))
    present = set()
    for name, p in rows:
        cl = Cluster(p)
        present.add(cl.name)
        seg = sum(parse_size(x.segment) for x in cl.holders)
        print("%-6s%-26s%-9d%-7d%-7d%-7d%-10s%s"
              % (cl.name, os.path.basename(p), len(cl.machines),
                 sum(1 for x in cl.procs if x.role == "master"),
                 len(cl.holders), len(cl.clients),
                 ("%.0f GiB" % (seg / float(1024 ** 3))) if seg else "-",
                 ", ".join(cl.machines)))
    missing = [t for t in TIER_LAYOUTS if t not in present]
    if missing:
        print("\nnot generated (run conf ensure with more machines):")
        for tier in missing:
            print("  %-6s needs %d machine(s)" % (tier, TIER_LAYOUTS[tier]))
    return 0


def cmd_cases(stability_dir):
    cases = load_cases(stability_dir)
    if not cases:
        print("(no cases)")
        return 0
    print("%-12s%-16s%-18s%-6s%-8s%-32s%s"
          % ("ID", "CONF", "GATES", "FAULT", "ENGINE", "TAGS", "TITLE"))
    for cid, case in cases.items():
        print("%-12s%-16s%-18s%-6s%-8s%-32s%s"
              % (cid,
                 ",".join(case["conf"]) or "-",
                 ",".join(case["gates"]) or "-",
                 str(len(case["faults"])) if case["faults"] else "-",
                 case["engine"],
                 ",".join(case["tags"]), case["title"]))
        if case.get("description"):
            print("            %s" % case["description"])
    return 0


# --------------------------------------------------------------------------- start / stop

def _env_prefix(cl, node):
    env_sh = cl.stability(node) + "/runtime/env.sh"
    return "[ -f %s ] && . %s; " % (shlex.quote(env_sh), shlex.quote(env_sh))


RUN_DIR = "/tmp/mcs-stability"


def run_root(node, run_id, case_id=None):
    # Under /tmp: outside the repo and independent of any shared filesystem; one
    # level per case, else the next case's master.log overwrites the previous one
    # (losing the failure scene outright).
    base = "%s/%s" % (RUN_DIR, run_id)
    if case_id:
        base = "%s/%s" % (base, case_id)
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


def start_master(ctx, run_id, case_id, extra_args):
    cl = ctx.cluster
    m = cl.master
    node = m.node
    root = run_root(node, run_id, case_id)
    up, err = ctx.ensure_link(node)
    if not up:
        die("channel to master machine %s is down: %s"
            % (node.name, err.strip().splitlines()[-1] if err.strip() else ""))
    ctx.run(node, "mkdir -p " + shlex.quote(root), timeout=60)
    ctx.run(node, PKILL_MASTER, timeout=60)
    time.sleep(0.5)
    extra = " ".join(extra_args)
    cmd = (_env_prefix(cl, node) +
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


def start_holders(ctx, run_id, case_id):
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
        root = run_root(node, run_id, case_id)
        ctx.run(node, "mkdir -p " + shlex.quote(root), timeout=60)
        ctx.run(node, PKILL_HOLDER, timeout=60)
        time.sleep(0.2)
        for p in procs:
            dev = "--devices %s " % p.devices if p.devices not in ("-", "") else ""
            log = root + "/holder-" + p.name + ".log"
            cmd = (_env_prefix(cl, node) +
                   "setsid nohup %s %s --master %s:%s --local-hostname %s "
                   "--size %s %s%s "
                   "> %s 2>&1 < /dev/null & echo started"
                   % (ctx.python, shlex.quote(cl.stability(node) + "/runtime/holder.py"),
                      cl.master.ip, cl.master.port, p.listen, p.segment, dev, p.extra,
                      shlex.quote(log)))
            ctx.run(node, cmd, timeout=90, retries=1)
            print("  holder  %-12s %s  %s" % (node.name, p.listen, p.segment))
    time.sleep(8)

    # A holder that died during setup must stop the run here: the capacity check
    # below would otherwise blame the store for a topology that was never built.
    for p in cl.holders:
        root = run_root(p.node, run_id, case_id)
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
    # The sampler is read-only; stop it first so it does not sample the cleanup
    ctx.run(cl.master.node, PKILL_SAMPLER.replace("pkill ", "pkill " + flag), timeout=60)
    # Order: client -> holder -> master. Clients die first, else they may still
    # write while holders unmount segments and the master sees a dirty state.
    for p in cl.clients:
        ctx.run(p.node, PKILL_CLIENT.replace("pkill ", "pkill " + flag), timeout=60)
    for p in cl.holders:
        ctx.run(p.node, PKILL_HOLDER.replace("pkill ", "pkill " + flag), timeout=60)
    ctx.run(cl.master.node, PKILL_MASTER.replace("pkill ", "pkill " + flag), timeout=60)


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


def run_case(ctx, case, params, run_id):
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

    matrix = case["matrix"] or [{"name": "default", "numjobs": 1, "iodepth": 1}]
    repeat = max(1, as_int(cparams.get("repeat"), 1))
    duration = as_int(cparams.get("duration_sec"), 20)

    # Metric sampling: start it after the master and before the clients so a
    # baseline is captured.
    metrics_cfg = case.get("metrics")
    metrics_proc = None
    if metrics_cfg:
        mnode = cl.master.node
        mpath = run_root(mnode, run_id, case["id"]) + "/metrics.jsonl"
        sampler = cl.stability(mnode) + "/runtime/metrics_sampler.py"
        # The sampling cap is only a safety net; normally the pkill at case end
        # stops it. Never derive it from the preset's --runtime -- budget-driven
        # scenarios such as fill/remove run for tens of minutes.
        max_seconds = as_int(metrics_cfg.get("max_seconds"), 21600)
        cmd = ("exec %s %s --out %s --interval %g --max-seconds %d"
               % (ctx.python, shlex.quote(sampler), shlex.quote(mpath),
                  metrics_cfg["interval"], max_seconds))
        metrics_proc = ctx.spawn(mnode, cmd)

    # Clock offset for fault timelines: the fault timestamps use the driver's
    # clock, the metrics sampler uses the master's. Comparing them directly
    # shifts the capacity-drop window on a host with a different clock.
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
                "crosses the network; none of the tiers %s qualifies"
                % (case["id"], ", ".join(case["conf"])))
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
    for rep in range(repeat):
        for entry in matrix:
            base = entry["name"]
            name = base if repeat == 1 else "%s r%d" % (base, rep + 1)
            # File names must be shell-safe: spaces get split into two arguments
            # by the remote shell, leaving an empty file named "1" (a silent zero
            # seen before).
            slug = re.sub(r"[^A-Za-z0-9_.-]+", "-", name).strip("-") or "round"
            lanes = entry["numjobs"] * entry["iodepth"]
            value_size = as_int(cparams.get("value_size"), 65536)
            batch = as_int(cparams.get("batch_size"), 1)
            buf = max(64 * 1024 * 1024, value_size * batch * lanes * 4)

            def launch(p, role, ostart, onr):
                node = p.node
                up, err = ctx.ensure_link(node)
                if not up:
                    die("channel to client machine %s is down: %s"
                        % (node.name, err.strip().splitlines()[-1] if err.strip() else ""))
                root = run_root(node, run_id, case["id"])
                out = "%s/%s-%s.json" % (root, slug, p.name)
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
                    _env_prefix(cl, node) +
                    "exec %s %s "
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
                    ctx.python, shlex.quote(cl.bench(node)),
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
            # With repeat / several matrix entries the faults fire again each round.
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

            rd = {
                "round": name, "slug": slug, "lanes": lanes, "clients": len(survivors),
                "req_per_sec": round(total_req, 1), "kv_per_sec": total_kv,
                "MiB_per_sec": round(total_mib, 1), "max_p99_ms": round(p99, 2),
                "p99_per_lane": round(p99 / lanes, 3) if lanes else 0.0,
                "kvs": total_kvs, "failed_kvs": total_failed,
                "misses": misses, "verify_failures": verify_fail,
                "error_counts": errs, "ok": ok_all, "missing": missing,
                "keyspace_problems": (_shared_key_problems(
                    shared_roles, ks_seen, shared_total) if shared else []),
            }
            rounds.append(rd)
            print("    %-12s req/s=%-9s kv/s=%-9s MiB/s=%-9s p99=%-8s p99/lane=%-7s errors=%s%s"
                  % (name, rd["req_per_sec"], rd["kv_per_sec"], rd["MiB_per_sec"],
                     str(rd["max_p99_ms"]) + "ms", rd["p99_per_lane"], errs,
                     c("  MISSING=%s" % missing, C_BAD) if missing else ""))
    if metrics_proc is not None:
        ctx.run(cl.master.node, PKILL_SAMPLER, timeout=30)
        try:
            metrics_proc.wait(timeout=15)
        except Exception:  # noqa: BLE001
            metrics_proc.kill()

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


def evaluate(case, result):
    rounds = result["rounds"]
    samples = load_metrics(result.get("metrics_local"))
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
            series = [s["metrics"]["master_key_count"] for s in samples
                      if s.get("metrics") and "master_key_count" in s["metrics"]]
            if len(series) < 10:
                checks.append({"type": t, "ok": False,
                               "detail": "too few samples (%d); check for [metrics]"
                                         % len(series)})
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
                detail.update(expect=int(expect), diff=round(diff, 4), tolerance=tol)
                ok = ok and diff <= tol
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "key_count_ceiling":
            series = [s["metrics"]["master_key_count"] for s in samples
                      if s.get("metrics") and "master_key_count" in s["metrics"]]
            if len(series) < 5:
                checks.append({"type": t, "ok": False,
                               "detail": "too few samples (%d); check for [metrics]"
                                         % len(series)})
                continue
            peak = max(series)
            expect, basis = _expected_keys(chk, result)
            if not expect:
                checks.append({"type": t, "ok": False,
                               "detail": "no expect / expect_per_gib / expect_per_segment"})
                continue
            tol = float(chk.get("tolerance", 0.02))
            diff = abs(peak - expect) / expect
            checks.append({"type": t, "ok": diff <= tol, "detail": {
                "peak": int(peak), "expect": int(round(expect)), "diff": round(diff, 4),
                "tolerance": tol, "basis": basis,
                "segments": result.get("segments"),
                "total_gib": round(float(result.get("total_gib") or 0), 2),
                "samples": len(series)}})

        elif t == "eviction_rounds":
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
                checks.append({"type": t, "ok": False,
                               "detail": "too few samples (%d); check for [metrics]"
                                         % len(rows)})
                continue
            peak = max(r[2] for r in rows)
            ev = [r[1] for r in rows]
            ts = [r[0] for r in rows]
            total = max(ev) - min(ev)
            need = as_int(chk.get("min_rounds"), 1)
            # Prefer the master's own eviction counter: on a multi-holder tier the
            # key-count drops arrive every few seconds and a time-gap heuristic
            # merged a whole run into one "round".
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
            # "When and how much": the detail carries the window, the cumulative
            # bytes and the rate, which is what a metadata-capacity run is asked for.
            first_t = next((r[0] for r in rows if r[1] > 0), None)
            last_elapsed = ts[-1] if ts else 0.0
            window = max(1.0, last_elapsed - (first_t if first_t is not None
                                              else last_elapsed))
            evicted_bytes = rows[-1][3]
            checks.append({"type": t, "ok": eviction_count >= need, "detail": {
                "rounds": eviction_count, "min_rounds": need, "basis": basis,
                "total_evicted": int(total), "biggest_round": int(biggest),
                "min_drop": int(min_drop), "peak_keys": int(peak),
                "first_evict_s": round(first_t, 1) if first_t is not None else None,
                "evict_window_s": round(window, 1),
                "evicted_gib": round(evicted_bytes / float(1024 ** 3), 2),
                "kvs_per_s": int(total / window)}})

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
            cap = [(s.get("t"), (s.get("metrics") or {}).get("master_total_capacity_bytes"))
                   for s in samples]
            cap = [(a, b) for a, b in cap if a and b]
            done = [f for f in (result.get("faults") or [])
                    if f.get("target") == target and f.get("ok") and f.get("ts")]
            seg = ((result.get("procs") or {}).get(target) or {}).get("segment_bytes", 0)
            if not cap or not done or not seg:
                checks.append({"type": t, "ok": False, "detail": {
                    "target": target, "samples": len(cap),
                    "fault_seen": bool(done), "segment_bytes": seg}})
                continue
            ts = done[-1]["ts"] + float(result.get("clock_offset") or 0)
            before = [c for c in cap if c[0] <= ts]
            if not before:
                checks.append({"type": t, "ok": False,
                               "detail": {"target": target,
                                          "detail": "no capacity sample before the fault"}})
                continue
            cap_before = before[-1][1]
            expect = cap_before - seg
            limit = max(1.0, seg * tol)
            # Segment release happens in steps: unmount, reclaim when the TTL
            # expires, drop again when the client exits. So check "did capacity
            # show exactly one segment less within `within` after the fault",
            # not "what is capacity at one fixed moment".
            hit = None
            for at, val in cap:
                if at <= ts:
                    continue
                if abs(val - expect) <= limit:
                    hit = (at, val)
                    break
            tail = [c for c in cap if c[0] > ts]
            last_v = tail[-1][1] if tail else cap_before
            checks.append({"type": t, "ok": hit is not None and (hit[0] - ts) <= within,
                           "detail": {
                               "target": target,
                               "before_gib": round(cap_before / 2.0 ** 30, 2),
                               "expect_gib": round(expect / 2.0 ** 30, 2),
                               "hit_gib": round(hit[1] / 2.0 ** 30, 2) if hit else None,
                               "hit_after_s": round(hit[0] - ts, 1) if hit else None,
                               "last_gib": round(last_v / 2.0 ** 30, 2),
                               "segment_gib": round(seg / 2.0 ** 30, 2),
                               "within": within}})

        elif t == "rss_limit":
            rss = [s.get("rss_mb") for s in samples if s.get("rss_mb")]
            if not rss:
                checks.append({"type": t, "ok": False,
                               "detail": "no RSS samples (master process not found?)"})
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
            checks.append({"type": t, "ok": ok, "detail": detail})

        elif t == "throughput_scaling":
            if len(rounds) < 2:
                checks.append({"type": t, "ok": False,
                               "detail": "needs at least 2 rounds to compare; "
                                         "check the case matrix"})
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
                                         "check the case matrix"})
                continue
            growth = norm[-1] / norm[0] if norm[0] else 0.0
            limit = float(chk.get("max_growth", 3.0))
            checks.append({"type": t, "ok": growth <= limit, "growth": round(growth, 2),
                           "limit": limit, "series": norm})

        elif t == "latency_growth":
            if len(rounds) < 2:
                checks.append({"type": t, "ok": False,
                               "detail": "needs at least 2 rounds to compare; "
                                         "check the case matrix"})
                continue
            base = max(0.0001, rounds[0]["max_p99_ms"])
            ratio = rounds[-1]["max_p99_ms"] / base
            limit = float(chk.get("max_p99_ratio", 10))
            checks.append({"type": t, "ok": ratio <= limit,
                           "ratio": round(ratio, 2), "limit": limit})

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
        "title": "Mooncake Store 稳定性测试报告", "field": "项目", "value": "内容",
        "time": "运行时间", "tier": "档位", "topology": "拓扑",
        "preset": "选择方式", "version": "mooncake 版本", "segments": "段大小",
        "verdict": "总体结果", "elapsed": "总耗时",
        "cases": "用例结果", "id": "用例", "case_title": "标题", "result": "结果",
        "kv": "吞吐 (kv/s)", "p99": "p99 (ms)", "errors": "错误码", "cost": "耗时 (s)",
        "detail": "判据明细", "check": "判据", "measured": "实测 / 详情",
        "rounds": "轮次", "round": "轮次", "lanes": "lanes", "mib": "MiB/s",
        "skipped": "跳过的用例", "reason": "原因", "artifacts": "附件",
        "pass": "通过", "fail": "失败", "skip": "跳过", "none": "无", "no_error": "无错误码",
        "scene": "场景", "gate": "门禁", "produced": "产物",
        "desc": "说明", "env": "环境", "no_preset": "按用例直接运行",
    },
    "en": {
        "title": "Mooncake Store stability report", "field": "Field", "value": "Value",
        "time": "Started", "tier": "Tier", "topology": "Topology",
        "preset": "Selection", "version": "mooncake", "segments": "Segments",
        "verdict": "Verdict", "elapsed": "Duration",
        "cases": "Cases", "id": "Case", "case_title": "Title", "result": "Result",
        "kv": "Throughput (kv/s)", "p99": "p99 (ms)", "errors": "Errors", "cost": "Cost (s)",
        "detail": "Checks", "check": "Check", "measured": "Measured / detail",
        "rounds": "Rounds", "round": "Round", "lanes": "lanes", "mib": "MiB/s",
        "skipped": "Skipped", "reason": "Reason", "artifacts": "Artifacts",
        "pass": "PASS", "fail": "FAIL", "skip": "SKIP", "none": "none", "no_error": "no error codes",
        "scene": "Scenario", "gate": "Gate", "produced": "Artifacts",
        "desc": "What it does", "env": "Environment", "no_preset": "cases (no preset)",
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
        sel.append("repeat=%d" % int(params.get("repeat") or 1))
        sel.append("duration=%ss" % int(params.get("duration_sec") or 0))
    if plan.get("gate"):
        sel.append("gate=%s" % plan["gate"])
    out.append("| %s | %s |" % (L["preset"], ", ".join(sel) or L["no_preset"]))
    versions = plan.get("versions") or {}
    if versions:
        uniq = sorted(set(versions.values()))
        out.append("| %s | %s |" % (L["version"], ", ".join(uniq)))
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
            if topo:
                out.append("- %s: %s (%d holders / %.1f GiB / %d clients)" % (
                    L["env"], plan.get("conf_name", "-"),
                    topo.get("holders", 0), float(topo.get("segments_gib") or 0),
                    topo.get("clients", 0)))
            out.append("- %s: %s, %s: %s" % (
                L["scene"], m.get("scenario", "-"), L["gate"],
                ", ".join(m.get("gates") or []) or "-"))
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
    out.append("- `plan.json` — case snapshot, versions, topology, segment override")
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

    `--gate` / `--cases` select cases, they do not imply the smoke preset's
    10s/repeat=1 -- using those numbers made a 10s-fault case end before the
    injection. Explicit --preset wins; plain `run` keeps the smoke default.
    """
    if args.preset is None:
        args.preset = "" if (args.cases or args.gate) else "smoke"
    if not args.preset:
        return None
    preset = load_preset(stability_dir, args.preset)
    if preset is None:
        die("preset %s does not exist (%s/presets/)" % (args.preset, stability_dir))
    return preset


def _infer_conf(stability_dir, args, candidates):
    """--conf is optional: use it when given, otherwise derive the one tier the
    selected cases belong to.

    A gate must not silently mix tiers: a run drives one cluster. If the selected
    cases span several *generated* tiers, refuse and ask for a split; if they all
    belong to a tier that could not be generated, report why instead of running.
    """
    if args.conf:
        path = resolve_conf(stability_dir, args.conf)
        return path, Cluster(path).name
    known = known_conf_names(stability_dir)
    tiers = sorted(set(c["conf"][0] for c in candidates))
    available = [t for t in tiers if t in known]
    if len(available) == 1:
        return known[available[0]], available[0]
    if len(available) > 1:
        die("selected cases span tiers %s; a run targets one tier.\n"
            "       split the run by tier, or pass --conf explicitly."
            % ", ".join(available))
    lines = ["none of the selected cases has a generated tier:"]
    for case in candidates:
        tier = case["conf"][0]
        need = TIER_LAYOUTS.get(tier)
        lines.append("  %s: tier %s%s" % (
            case["id"], tier,
            " needs %d machine(s)" % need if need else " has no conf"))
    lines.append("  run `mcs_ctl.py conf ensure --nodes ... --container ...` first")
    die("\n".join(lines))


def cmd_run_entry(stability_dir, args):
    """Resolve selection -> tier -> cluster before the existing run body."""
    preset = _preset_for_run(stability_dir, args)
    all_cases = load_cases(stability_dir)
    candidates, _ = select_cases(all_cases, args, preset, None)
    if not candidates:
        die("no cases matched the given selection")
    conf_path, conf_name = _infer_conf(stability_dir, args, candidates)
    print("conf   : %s (%s)" % (conf_name, "explicit" if args.conf else
                                "inferred from the selected cases"))
    return cmd_run(Ctx(args, Cluster(conf_path)), stability_dir, args,
                   preset=preset, all_cases=all_cases)


def cmd_run(ctx, stability_dir, args, preset=None, all_cases=None):
    cl = ctx.cluster
    # Trial knob: shrink the holder segments for a quick run without editing the
    # conf (a 36GiB dataset needs the real size, so this stays per-run only).
    if args.segment_size:
        before = sorted(set(p.segment for p in cl.holders))
        for p in cl.holders:
            p.segment = args.segment_size
        print("segments: override %s (conf: %s) -- trial run only"
              % (args.segment_size, ", ".join(before)))
    if preset is None:
        preset = _preset_for_run(stability_dir, args)

    params = {}
    if preset:
        params["duration_sec"] = preset["duration"] or 20
        params["repeat"] = preset["repeat"] or 1
    if args.duration:
        params["duration_sec"] = args.duration
    if args.repeat:
        params["repeat"] = args.repeat

    if all_cases is None:
        all_cases = load_cases(stability_dir)
    cases, skipped = select_cases(all_cases, args, preset, cl.name,
                                  known_conf_names(stability_dir))
    if not cases:
        msg = "no runnable cases for conf=%s" % cl.name
        if skipped:
            msg += "\n" + "\n".join("  %s: %s" % (cid, why) for cid, why in skipped)
        die(msg)

    for case in cases:
        if preset and case["id"] in preset["overrides"]:
            merged = dict(case["params"])
            merged.update(preset["overrides"][case["id"]])
            case["params"] = merged

    # The estimate is only meaningful for scenarios the driver can time-box: a
    # `fill` / `verify_write` run stops when the object budget is exhausted, so
    # "duration" says nothing about the run time. Counting those as if they were
    # timed made a 35-minute nightly case advertise itself as 0.9 minutes.
    WORK_BOUNDED = ("fill", "verify_write", "metadata_smoke", "mixed_metadata",
                    "metadata_chain", "remove_perf", "replay", "shared_verify")
    timed = [x for x in cases if x["scenario"] not in WORK_BOUNDED]
    work = [x for x in cases if x["scenario"] in WORK_BOUNDED]
    est = 0.0
    for case in timed:
        est += len(case["matrix"] or [1]) * (as_int(params.get("duration_sec"), 20) + 12)
    # Every case rebuilds a master/holder set; count those 10s too, else the
    # estimate comes out short
    est = est * as_int(params.get("repeat"), 1) + 10.0 * len(timed)

    print("env    : conf=%s (%d machines / %d containers)  master=%s  "
          "holders=%d  clients=%d  access=%s"
          % (cl.name, len(cl.machines), len(cl.nodes), cl.master.listen,
             len(cl.holders), len(cl.clients), ctx.access))
    print("cases  : %s (%d)" % (", ".join([x["id"] for x in cases]), len(cases)))
    for cid, why in skipped:
        print("         %s %s: %s" % (c("SKIP", C_DIM), cid, why))
    if work and timed:
        print("eta    : about %.1f min for %d timed case(s) (repeat %d); %s bounded "
              "by object count, not duration"
              % (est / 60.0, len(timed), as_int(params.get("repeat"), 1),
                 ",".join([x["id"] for x in work])))
    elif work:
        print("eta    : not estimated: %s bounded by object count, not duration"
              % ",".join([x["id"] for x in work]))
    else:
        print("eta    : about %.1f min (repeat %d)"
              % (est / 60.0, as_int(params.get("repeat"), 1)))

    if args.dry_run:
        for case in cases:
            print("\n  %s  %s" % (case["id"], case["title"]))
            for entry in case["matrix"] or []:
                print("    - %-12s numjobs=%d iodepth=%d (lanes=%d)"
                      % (entry["name"], entry["numjobs"], entry["iodepth"],
                         entry["numjobs"] * entry["iodepth"]))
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
                                     (" (%gs)" % f["duration"]) if f["action"] == "stop" and f["duration"] else "")
                    for f in case["faults"]))
        return 0

    run_id = args.run_id or time.strftime("%Y%m%d-%H%M%S")
    local_dir = os.path.join(args.out, run_id)
    lock = acquire_lock(args.out, run_id, sorted(cl.nodes))
    os.makedirs(local_dir, exist_ok=True)
    # The run directory must stay readable six months later: snapshot the case
    # definitions, the versions and the segment override, not just the ids.
    plan = {
        "run_id": run_id, "conf": cl.path, "conf_name": cl.name,
        "preset": args.preset,
        "gate": args.gate or "",
        "params": params, "cases": [x["id"] for x in cases],
        "case_meta": dict((c["id"], {
            "title": c["title"], "description": c.get("description", ""),
            "gates": c["gates"], "scenario": c["scenario"],
            "conf": c["conf"], "keyspace": c.get("keyspace", "client"),
            "params": c["params"], "matrix": c["matrix"], "checks": c["checks"],
        }) for c in cases),
        "skipped": [{"id": cid, "reason": why} for cid, why in skipped],
        "faults": dict((c["id"], c["faults"]) for c in cases if c["faults"]),
        "machines": cl.machines,
        "nodes": dict([(n, {"addr": v.addr, "container": v.container,
                             "repo": v.workdir})
                       for n, v in cl.nodes.items()]),
        "topology": {
            "machines": len(cl.machines),
            "master": cl.master.listen,
            "holders": len(cl.holders),
            "clients": len(cl.clients),
            "segments_gib": round(sum(parse_size(p.segment) for p in cl.holders)
                                  / float(1024 ** 3), 2),
        },
        "segment_override": args.segment_size or "",
        "master_args": list(args.master_args or []),
        "tags": args.tags or "",
        "holders": [{"name": p.name, "node": p.node.name, "segment": p.segment}
                    for p in cl.holders],
        "versions": probe_versions(ctx, cl),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
    }
    with open(os.path.join(local_dir, "plan.json"), "w", encoding="utf-8") as f:
        json.dump(plan, f, indent=2, ensure_ascii=False)

    # The dynamically selected list (--gate / --tags) must be persisted: cases
    # keep growing, and six months later "which cases did that release run" can
    # only be answered from this run's snapshot.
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
        f.write("cases    = %s\n" % ", ".join([x["id"] for x in cases]))
        f.write("duration = %d\n" % as_int(params.get("duration_sec"), 20))
        f.write("repeat   = %d\n" % as_int(params.get("repeat"), 1))
        for cid, why in skipped:
            f.write("# skip %s: %s\n" % (cid, why))

    seg_bytes = sum(parse_size(p.segment) for p in cl.holders)
    for case in cases:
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
            print("cap    : worst dataset %.1f GiB (%d B value, %s)"
                  " / segments %.1f GiB%s"
                  % (need / 1073741824.0, vs, scope,
                     seg_bytes / 1073741824.0, warn))

    results = []
    try:
        print("[2/3] running cases")
        for case in cases:
            cid = case["id"]
            print("  %s %s" % (cid, case["title"]))
            if case.get("description"):
                print("      %s" % case["description"])
            t0 = time.time()
            # Every case gets a fresh set of processes: data written by earlier
            # cases, key metadata in the master and holder allocator fragmentation
            # do not carry over. That is also what lets fault cases (killing the
            # master) finish.
            stop_all(ctx)
            ensure_clean(ctx, "%s before start" % cid)
            start_master(ctx, run_id, cid, args.master_args)
            start_holders(ctx, run_id, cid)
            try:
                raw = run_case(ctx, case, params, run_id)
            finally:
                stop_all(ctx)
                collect(ctx, run_id, local_dir, case_id=cid,
                        purge=not args.keep_remote)
                ensure_clean(ctx, "%s after cleanup" % cid)
            if raw.get("metrics"):
                raw["metrics_local"] = os.path.join(
                    local_dir, cid, "%s-metrics.jsonl" % cl.master.node.name)
            res = evaluate(case, raw)
            res["title"] = case["title"]
            res["elapsed_sec"] = round(time.time() - t0, 1)
            results.append(res)
        # Cases blocked by the conf belong in the results too: "not covered this
        # time", not "nonexistent".
        for cid, why in skipped:
            results.append({"id": cid, "verdict": "skip", "reason": why,
                            "checks": [], "rounds": [],
                            "title": all_cases[cid]["title"], "elapsed_sec": 0})
    finally:
        print("[3/3] cleanup")
        stop_all(ctx)
        collect(ctx, run_id, local_dir)
        release_lock(lock, run_id)

    failed = [r["id"] for r in results if r["verdict"] == "fail"]
    skipped_ids = [r["id"] for r in results if r["verdict"] == "skip"]
    summary = {"run_id": run_id, "conf": cl.path, "conf_name": cl.name,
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
    # A run that silently drops cases is not a green run: exit 2 tells CI/skill
    # "incomplete", distinct from 1 = a case failed.
    if failed:
        return 1
    if skipped_ids:
        return 2
    return 0
    return 0 if not failed else 1


def collect(ctx, run_id, local_dir, case_id=None, purge=False):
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
    os.makedirs(dest, exist_ok=True)
    for p in cl.procs:
        node = p.node
        if node.name in seen:
            continue
        seen.add(node.name)
        root = run_root(node, run_id, case_id)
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

DEF_STABILITY = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Results default to the parent of the repo: the repo stays clean and the tree
# still sits on the shared mount (visible in the container and fetchable)
DEF_OUT = os.path.join(os.path.dirname(_find_repo_root(DEF_STABILITY)), "mcs_run_result")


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
    cmd = [sys.executable, "-u", os.path.abspath(__file__)] + argv

    with open(log_path, "ab") as log:
        p = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT,
                             stdin=subprocess.DEVNULL, cwd=os.getcwd(),
                             start_new_session=True, env=env)
    print("started in background pid=%d run_id=%s" % (p.pid, run_id))
    print("log: %s" % log_path)
    return 0


def resolve_conf(stability_dir, conf_arg):
    """Resolve --conf, which may be a tier name or a path.

    A bare name (`s3`) maps to `conf/nodes.s3.conf`. A relative path is tried
    against cwd first and then against the stability dir, so a command works from
    any directory without a `cd` (the old "no cd needed" claim was only true for
    the driver itself, not for a relative --conf).
    """
    if not conf_arg:
        known = known_conf_names(stability_dir)
        if not known:
            die("no conf under %s/conf/; run `mcs_ctl.py conf ensure --nodes ... "
                "--container ...` first" % stability_dir)
        die("--conf must be given explicitly here (no auto-pick; avoid the wrong "
            "env):\n        "
            + "\n        ".join(["%-10s %s" % (n, p) for n, p in sorted(known.items())]))

    cands = []
    if os.path.isabs(conf_arg):
        cands.append(conf_arg)
    else:
        cands.extend([
            os.path.abspath(conf_arg),
            os.path.join(stability_dir, conf_arg),
            os.path.join(stability_dir, "conf", "nodes.%s.conf" % conf_arg),
            os.path.join(stability_dir, "conf", conf_arg),
        ])
    for path in cands:
        if os.path.isfile(path):
            return os.path.abspath(path)

    known = known_conf_names(stability_dir)
    die("conf %r not found (tried %s)\n  generated tiers: %s"
        % (conf_arg, ", ".join(cands), ", ".join(sorted(known)) or "none"))


def main():
    ap = argparse.ArgumentParser(prog="mcs_ctl",
                                 description="Mooncake Store multi-node test orchestrator")
    ap.add_argument("--stability", default=DEF_STABILITY,
                    help="stability dir (holds conf/cases/presets)")
    ap.add_argument("--conf", default="",
                    help="tier name (s3) or path to a conf file; optional for "
                         "`run` (inferred from the selected cases) and `check` "
                         "(checks every generated tier when omitted)")
    ap.add_argument("--out", default=DEF_OUT,
                    help="local result dir (default <parent of repo>/mcs_run_result, "
                         "outside the repo)")

    sub = ap.add_subparsers(dest="cmd")
    sub.add_parser("check", help="environment health check (starts no processes)")

    p_cases = sub.add_parser("cases", help="case related")
    p_cases.add_argument("action", choices=["list"])

    p_conf = sub.add_parser("conf", help="tier (conf) related")
    p_conf.add_argument("action", choices=["list", "ensure"])
    p_conf.add_argument("--nodes", default="",
                        help="comma-separated machine IPs/hostnames (ensure)")
    p_conf.add_argument("--container", default="",
                        help="container name on every machine (ensure)")
    p_conf.add_argument("--repo", default="/workspace/mooncake-das",
                        help="repo path inside the container (ensure)")
    p_conf.add_argument("--access", default="ssh", choices=["ssh", "exec"])
    p_conf.add_argument("--python", default="python3")
    p_conf.add_argument("--dry-run", action="store_true")

    p_run = sub.add_parser("run", help="run one pass")
    p_run.add_argument("--preset", default=None,
                       help="name under presets/ (default: smoke; omitted when "
                            "--cases/--gate are used)")
    p_run.add_argument("--cases", default="",
                       help="comma-separated case ids; takes precedence over preset")
    p_run.add_argument("--tags", default="", help="filter by tag")
    p_run.add_argument("--gate", default="",
                       help="filter by gate tag (case gates field, e.g. "
                            "release / nightly)")
    p_run.add_argument("--segment-size", default="",
                       help="override holder segment size for this run only "
                            "(e.g. 4GiB); conf stays untouched")
    p_run.add_argument("--duration", type=int, default=0,
                       help="override seconds per round")
    p_run.add_argument("--repeat", type=int, default=0,
                       help="override repeat count")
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
    stability_dir = os.path.abspath(args.stability)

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
        return cmd_conf_list(stability_dir)

    if args.cmd == "report":
        return cmd_report(args)

    if args.cmd == "run":
        return cmd_run_entry(stability_dir, args)

    if args.cmd == "check":
        if args.conf:
            path = resolve_conf(stability_dir, args.conf)
            return cmd_check(Ctx(args, Cluster(path)))
        return cmd_check_all(stability_dir, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())
